#!/usr/bin/env python3
r"""交易所年度休市公告探测（TD-A-11）。

上交所、深交所每年 12 月前后发布下一年度休市安排。本工具每周探测一次官方
页面是否已覆盖目标年度；探测到已发布只做「标记 + 告警 + 提示人工确认替换」，
不抓取公告正文、不改任何交易日历数据——替换仍按数据治理流程
（staging → 校验 → 原子替换）人工确认后执行。

成本控制（文件优先管线，参考 lean-web-extract）：
1. 每个源只抓一次，正文原样落 ``work/exchange_holiday_probe/<日期>/<源>.html``；
2. 解析只从落盘文件里取「是否已发布 / 公告标题 / 发布日期 / 链接」四个字段；
3. 页面正文不进日志、不进返回值；解析失败只记错误类型与字节数。

失败口径：网络不可用 / 页面结构变化 / 解析失败一律记为该源本轮失败，退出码
为 1（告警），不影响日更主流程（``daily_update`` 侧是非致命警告步骤）。同一源
连续失败达到 ``failure_alert_threshold``（默认 3）次即升级为 ``[升级]`` 告警，
但退出码类别不变，仍不阻断日更。

用法::

    python tools/exchange_holiday_probe.py --run --json
    python tools/exchange_holiday_probe.py --check
    python tools/exchange_holiday_probe.py --run --year 2027 --source SSE
"""

from __future__ import annotations

import argparse
import html as html_lib
import json
import re
import sys
from collections.abc import Callable
from datetime import date, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urljoin

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.data.atomic_write import write_text_atomic  # noqa: E402

DEFAULT_CONFIG_REL = 'config/exchange_holiday_probe.json'
DEFAULT_STORE_REL = Path('data') / 'local_store'
STATE_REL = Path('meta') / 'registry' / 'exchange_holiday_probe.json'
DEFAULT_CACHE_REL = Path('work') / 'exchange_holiday_probe'
DEFAULT_FAILURE_THRESHOLD = 3
NEXT_ACTION = ('人工确认交易所公告后，按数据治理流程 staging → 校验 → 原子替换 '
               '更新 official_future；本工具不自动改日历')

USER_AGENT = ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
              '(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36')

_SCRIPT_RE = re.compile(r'<(script|style)\b[^>]*>.*?</\1>', re.I | re.S)
_TAG_RE = re.compile(r'<[^>]+>')
_WS_RE = re.compile(r'\s+')
_ANCHOR_RE = re.compile(r'<a\b[^>]*?href=["\']([^"\']+)["\'][^>]*>(.*?)</a>',
                        re.I | re.S)
_DATE_RE = re.compile(r'(20\d{2})[-/](\d{1,2})[-/](\d{1,2})')
_SSE_YEAR_RE = re.compile(r'(20\d{2})\s*年\s*休市安排')
_SZSE_YEAR_RE = re.compile(r'HolidaySchedule\((\d{4})\)', re.I)


class ProbeError(RuntimeError):
    """探测失败基类；``kind`` 用于落盘归因。"""

    def __init__(self, kind: str, message: str) -> None:
        super().__init__(message)
        self.kind = kind


# ----------------------------------------------------------------------
# 配置
# ----------------------------------------------------------------------
def load_config(path: Path | str) -> dict[str, Any]:
    """读取探测配置；不存在或 JSON 非法时抛 ``ValueError``。"""
    raw = Path(path).read_text(encoding='utf-8')
    try:
        payload = json.loads(raw)
    except ValueError as exc:
        raise ValueError(f'配置 JSON 非法：{exc}') from exc
    if not isinstance(payload, dict):
        raise TypeError('配置根节点必须是对象')
    return payload


def validate_config(config: dict[str, Any]) -> None:
    """校验配置结构与适配器名；不发起任何网络请求。"""
    sources = config.get('sources')
    if not isinstance(sources, list) or not sources:
        raise ValueError('sources 不能为空')
    seen: set[str] = set()
    for index, source in enumerate(sources):
        if not isinstance(source, dict):
            raise TypeError(f'sources[{index}] 必须是对象')
        source_id = source.get('id')
        if not isinstance(source_id, str) or not source_id.strip():
            raise ValueError(f'sources[{index}] 缺少 id')
        if source_id in seen:
            raise ValueError(f'源 id 重复：{source_id}')
        seen.add(source_id)
        adapter = source.get('adapter')
        if adapter not in ADAPTERS:
            raise ValueError(f'{source_id} 适配器未知：{adapter}')
        url = source.get('url')
        if not isinstance(url, str) or not url.startswith(('http://', 'https://')):
            raise ValueError(f'{source_id} url 必须是 http(s) 地址')
    threshold = config.get('failure_alert_threshold', DEFAULT_FAILURE_THRESHOLD)
    if not isinstance(threshold, int) or threshold < 1:
        raise ValueError('failure_alert_threshold 必须是正整数')
    offset = config.get('target_year_offset', 1)
    if not isinstance(offset, int):
        raise TypeError('target_year_offset 必须是整数')


# ----------------------------------------------------------------------
# 抓取（文件优先：正文只落盘）
# ----------------------------------------------------------------------
def _build_fetchers(sources: list[dict[str, Any]],
                    timeout: float) -> dict[str, Callable[[], str]]:
    """构造每个源的抓取器；网络 / HTTP / 空响应都归一为 ``ProbeError``。"""
    import requests  # noqa: PLC0415

    session = requests.Session()
    session.headers.update({
        'User-Agent': USER_AGENT,
        'Accept': 'text/html,application/xhtml+xml,application/json;q=0.9,*/*;q=0.8',
        'Accept-Language': 'zh-CN,zh;q=0.9,en;q=0.8',
    })

    def make(url: str) -> Callable[[], str]:
        def fetch() -> str:
            try:
                response = session.get(url, timeout=timeout)
            except requests.RequestException as exc:
                raise ProbeError(
                    'network', f'{type(exc).__name__}: {exc}') from exc
            if response.status_code >= 400:
                raise ProbeError('http_error', f'HTTP {response.status_code}')
            if not response.encoding or response.encoding.lower() == 'iso-8859-1':
                response.encoding = response.apparent_encoding or 'utf-8'
            text = response.text
            if not text.strip():
                raise ProbeError('empty', 'EMPTY（源端返回空）')
            return text

        return fetch

    return {str(item['id']): make(str(item['url'])) for item in sources}


def _visible_text(fragment: str) -> str:
    text = _SCRIPT_RE.sub(' ', fragment)
    text = _TAG_RE.sub(' ', text)
    return _WS_RE.sub(' ', html_lib.unescape(text)).strip()


def _compact(text: str) -> str:
    return _WS_RE.sub('', text)


# ----------------------------------------------------------------------
# 页面解析：只取「是否已发布 + 标题 + 日期 + 链接」
# ----------------------------------------------------------------------
def _find_sse_announcement(page: str, target_year: int,
                           page_url: str) -> dict[str, Any] | None:
    for match in _ANCHOR_RE.finditer(page):
        title = _visible_text(match.group(2))
        if str(target_year) not in title or '休市' not in title:
            continue
        href = match.group(1).strip()
        if href.startswith(('javascript:', 'mailto:', '#')):
            continue
        window = _visible_text(page[match.start():match.start() + 800])
        date_match = _DATE_RE.search(window)
        day = None
        if date_match:
            day = (f'{date_match.group(1)}-{int(date_match.group(2)):02d}'
                   f'-{int(date_match.group(3)):02d}')
        return {'title': title, 'date': day, 'url': urljoin(page_url, href)}
    return None


def _detect_sse(page: str, target_year: int,
                page_url: str) -> dict[str, Any]:
    """上交所休市安排页：年度标记 ``YYYY年休市安排`` + 公告列表。"""
    visible = _visible_text(page)
    years = [int(value) for value in _SSE_YEAR_RE.findall(visible)]
    coverage_year = max(years) if years else None
    published = coverage_year is not None and coverage_year >= target_year
    item = None
    if published:
        item = _find_sse_announcement(page, target_year, page_url)
        if item is None:
            item = {'title': f'{target_year}年休市安排',
                    'date': None, 'url': page_url}
    return {'coverage_year': coverage_year, 'published': published,
            'item': item}


def _detect_szse(page: str, target_year: int,
                 page_url: str) -> dict[str, Any]:
    """深交所交易日历页：``Holiday Schedule (YYYY)`` 年份标记。"""
    match = _SZSE_YEAR_RE.search(_compact(_visible_text(page)))
    coverage_year = int(match.group(1)) if match else None
    published = coverage_year is not None and coverage_year >= target_year
    item = None
    if published:
        item = {'title': f'Stock Market Holiday Schedule ({target_year})',
                'date': None, 'url': page_url}
    return {'coverage_year': coverage_year, 'published': published,
            'item': item}


ADAPTERS: dict[str, Callable[[str, int, str], dict[str, Any]]] = {
    'sse_closed_page': _detect_sse,
    'szse_calendar_page': _detect_szse,
}


# ----------------------------------------------------------------------
# 探测与状态
# ----------------------------------------------------------------------
def state_path(store_root: Path | str) -> Path:
    return Path(store_root) / STATE_REL


def _load_state(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {}
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return {}
    return payload if isinstance(payload, dict) else {}


def probe_source(source: dict[str, Any], target_year: int, *,
                 fetcher: Callable[[], str], cache_root: Path | str,
                 run_date: str) -> dict[str, Any]:
    """抓取单个源 → 正文落盘 → 只解析四个字段。"""
    source_id = str(source['id'])
    try:
        page = fetcher()
    except ProbeError as exc:
        return {'id': source_id, 'ok': False, 'published': False,
                'coverage_year': None, 'kind': exc.kind,
                'error': str(exc)[:200]}
    except OSError as exc:
        return {'id': source_id, 'ok': False, 'published': False,
                'coverage_year': None, 'kind': 'io_error',
                'error': f'{type(exc).__name__}: {exc}'[:200]}

    out_dir = Path(cache_root) / run_date
    out_dir.mkdir(parents=True, exist_ok=True)
    write_text_atomic(page, out_dir / f'{source_id}.html')

    try:
        detected = ADAPTERS[str(source['adapter'])](page, target_year,
                                                    str(source['url']))
    except (RuntimeError, ValueError, KeyError, TypeError) as exc:
        return {'id': source_id, 'ok': False, 'published': False,
                'coverage_year': None, 'kind': 'parse_error',
                'error': f'{type(exc).__name__}: {exc}'[:200]}

    if detected.get('coverage_year') is None:
        return {'id': source_id, 'ok': False, 'published': False,
                'coverage_year': None, 'kind': 'structure_changed',
                'error': f'未匹配到年度休市标记（{len(page)} 字节）'}

    item = detected.get('item') or {}
    return {
        'id': source_id,
        'ok': True,
        'published': bool(detected.get('published')),
        'coverage_year': detected.get('coverage_year'),
        'title': item.get('title'),
        'date': item.get('date'),
        'url': item.get('url'),
    }


def run_probe(store_root: Path | str, target_year: int,
              config: dict[str, Any], *,
              fetchers: dict[str, Callable[[], str]] | None = None,
              cache_root: Path | str | None = None,
              now: datetime | None = None) -> dict[str, Any]:
    """执行一轮探测并更新状态文件；``fetchers`` 可注入测试替身。"""
    validate_config(config)
    sources = list(config['sources'])
    moment = now or datetime.now()
    stamp = moment.isoformat(timespec='seconds')
    run_date = moment.date().isoformat()
    cache = Path(cache_root) if cache_root is not None else ROOT / DEFAULT_CACHE_REL
    if fetchers is None:
        fetchers = _build_fetchers(
            sources, float(config.get('timeout_seconds', 30)))
    missing = [str(item['id']) for item in sources
               if str(item['id']) not in fetchers]
    if missing:
        raise ValueError(f'缺少抓取器：{missing}')

    results = [probe_source(item, target_year,
                            fetcher=fetchers[str(item['id'])],
                            cache_root=cache, run_date=run_date)
               for item in sources]

    path = state_path(store_root)
    previous = _load_state(path)
    previous_sources = previous.get('sources')
    if not isinstance(previous_sources, dict):
        previous_sources = {}
    threshold = int(config.get('failure_alert_threshold',
                               DEFAULT_FAILURE_THRESHOLD))

    state_sources: dict[str, dict[str, Any]] = {}
    for item in results:
        source_id = str(item['id'])
        before = previous_sources.get(source_id)
        if not isinstance(before, dict):
            before = {}
        streak = 0 if item['ok'] else int(before.get('consecutive_failures') or 0) + 1
        state_sources[source_id] = {
            'ok': item['ok'],
            'consecutive_failures': streak,
            'coverage_year': item.get('coverage_year'),
            'last_checked_at': stamp,
            'last_ok_at': stamp if item['ok'] else before.get('last_ok_at'),
            'last_error': None if item['ok'] else item.get('kind'),
        }

    published_sources = [str(item['id']) for item in results if item['published']]
    published = bool(published_sources)
    failures = sum(1 for item in results if not item['ok'])
    max_streak = max((entry['consecutive_failures']
                      for entry in state_sources.values()), default=0)
    escalated = max_streak >= threshold

    announcement = None
    if published:
        first = next(item for item in results if item['published'])
        announcement = {'source': first['id'], 'title': first.get('title'),
                        'date': first.get('date'), 'url': first.get('url')}
        if not previous.get('announcement'):
            previous['announcement'] = announcement
    first_published_at = previous.get('first_published_at')
    if published and not first_published_at:
        first_published_at = stamp

    state = {
        'version': 1,
        'target_year': target_year,
        'updated_at': stamp,
        'published': published,
        'published_sources': published_sources,
        'first_published_at': first_published_at,
        'last_published_at': stamp if published else previous.get('last_published_at'),
        'announcement': announcement or previous.get('announcement'),
        'acknowledged': bool(previous.get('acknowledged')) and published,
        'next_action': NEXT_ACTION if published else None,
        'escalated': escalated,
        'max_consecutive_failures': max_streak,
        'sources': state_sources,
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    write_text_atomic(json.dumps(state, ensure_ascii=False, indent=2), path)

    return {
        'target_year': target_year,
        'published': published,
        'published_sources': published_sources,
        'announcement': state['announcement'] if published else None,
        'failures': failures,
        'max_consecutive_failures': max_streak,
        'escalated': escalated,
        'sources': [
            {'id': item['id'], 'ok': item['ok'],
             'published': item['published'],
             'coverage_year': item.get('coverage_year'),
             'kind': item.get('kind'),
             'error': item.get('error')}
            for item in results
        ],
        'state_path': str(path),
        'cache_dir': str(cache / run_date),
        'next_action': NEXT_ACTION if published else None,
    }


def _exit_code(payload: dict[str, Any]) -> int:
    """0 = 无需动作；1 = 已发布或探测失败（告警）；2 留给参数 / 配置错误。"""
    if payload.get('published') or int(payload.get('failures') or 0) > 0:
        return 1
    return 0


def _human_line(payload: dict[str, Any]) -> str:
    target = payload.get('target_year')
    if payload.get('published'):
        item = payload.get('announcement') or {}
        sources = '、'.join(payload.get('published_sources') or [])
        return (f'[已发布] {target} 年休市安排（{sources}）：'
                f'{item.get("title") or "标题未解析"} '
                f'{item.get("date") or "日期未发布"} '
                f'{item.get("url") or ""} → 需人工确认替换')
    failures = int(payload.get('failures') or 0)
    if failures:
        prefix = '[升级] ' if payload.get('escalated') else '[告警] '
        return (f'{prefix}{failures} 个源探测失败，连续 '
                f'{payload.get("max_consecutive_failures")} 次')
    return f'[未发布] {target} 年休市安排尚未发布'


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description='交易所年度休市公告探测（TD-A-11）：只标记与告警，不改日历。')
    parser.add_argument('--run', action='store_true', help='执行一轮探测（默认动作）')
    parser.add_argument('--check', action='store_true', help='只校验配置，不联网')
    parser.add_argument('--json', action='store_true', help='stdout 输出 JSON')
    parser.add_argument('--year', type=int, help='目标年度，缺省按配置 offset 推导')
    parser.add_argument('--source', action='append', help='只探测指定源 id，可重复')
    parser.add_argument('--store-root', type=Path,
                        default=ROOT / DEFAULT_STORE_REL, help='数据根目录')
    parser.add_argument('--config', type=Path,
                        default=ROOT / DEFAULT_CONFIG_REL, help='配置文件')
    parser.add_argument('--cache-dir', type=Path,
                        default=ROOT / DEFAULT_CACHE_REL, help='正文落盘根目录')
    parser.add_argument('--timeout', type=float, help='单源抓取超时（秒）')
    args = parser.parse_args(argv)

    try:
        config = load_config(args.config)
        validate_config(config)
    except (OSError, ValueError, TypeError) as exc:
        sys.stderr.write(f'配置错误：{exc}\n')
        return 2

    if args.check:
        sys.stdout.write(f'配置自检通过（{len(config["sources"])} 源）\n')
        return 0

    target_year = args.year
    if target_year is None:
        target_year = date.today().year + int(config.get('target_year_offset', 1))
    sources = list(config['sources'])
    if args.source:
        wanted = set(args.source)
        sources = [item for item in sources if str(item['id']) in wanted]
        if not sources:
            sys.stderr.write(f'未找到指定源：{sorted(wanted)}\n')
            return 2
    config = {**config, 'sources': sources}

    try:
        fetchers = _build_fetchers(
            sources, args.timeout or float(config.get('timeout_seconds', 30)))
        payload = run_probe(args.store_root, target_year, config,
                            fetchers=fetchers, cache_root=args.cache_dir)
    except (OSError, ValueError) as exc:
        sys.stderr.write(f'探测未跑通：{exc}\n')
        return 2

    if args.json:
        sys.stdout.write(json.dumps(payload, ensure_ascii=False) + '\n')
    else:
        sys.stdout.write(_human_line(payload) + '\n')
    return _exit_code(payload)


if __name__ == '__main__':
    raise SystemExit(main())
