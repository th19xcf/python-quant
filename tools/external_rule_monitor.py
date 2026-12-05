#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/daily_update.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md

r"""D8 外部规则变更监控（DP-35）。

监控四类源：上交所 / 深交所 / 北交所交易规则，以及中证指数编制方案。
两种模式：

1. ``--check``（默认，离线）：校验 ``config/external_rule_registry.json``：
   四源齐全、URL 合法、``change_id`` 唯一、日期可解析、``affected_tables``
   均为已登记数据集键、``affected_criteria`` 均在本规则文件内、
   证据至少一项、状态枚举合法。
2. ``--probe``：单连接串行 + 节流抓取四源规则列表，按标题 / 链接 / 日期
   做指纹，与 ``data/local_store/meta/registry/external_rule_watch.json``
   基线比较。新增 / 变更条目写入 open candidates；已在登记表中登记或显式
   ``--dismiss`` 的自动销号。

失败口径：空响应 / 限流 / 连接失败一律记为失败，不得当作「无变更」；
命中限流立即停止后续源并保留既有基线。禁止自动重试与并发。

用法::

    python tools/external_rule_monitor.py --check --strict
    python tools/external_rule_monitor.py --probe --strict
    python tools/external_rule_monitor.py --probe --source SSE --json
    python tools/external_rule_monitor.py --dismiss <id> --reason "导航链接，非规则"
"""

from __future__ import annotations

import argparse
import hashlib
import html as html_lib
import json
import re
import sys
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Callable
from urllib.parse import urljoin, urlsplit, urlunsplit

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.data.atomic_write import write_text_atomic  # noqa: E402

DEFAULT_REGISTRY_REL = 'config/external_rule_registry.json'
WATCH_REL = 'meta/registry/external_rule_watch.json'
RULES_DOC_REL = '.trae/rules/data-governance-detail.md'

REQUIRED_SOURCES = {
    'SSE': 'trading_rule',
    'SZSE': 'trading_rule',
    'BSE': 'trading_rule',
    'CSI': 'index_methodology',
}
STATUSES = {'applied', 'monitoring', 'verified_no_change', 'superseded'}
CHANGE_ID_RE = re.compile(r'^EXT-\d{4}-\d{2}-\d{2}-[A-Z0-9-]{3,}$')
DP_RE = re.compile(r'^DP-\d{2}$')
THROTTLE = 2.0
USER_AGENT = ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
              '(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36')

#: 中证指数公告列表 API（仓库内 rebuild_index_constituents.py 已在用）
CSI_ANN_URL = 'https://www.csindex.com.cn/csindex-home/announcement/queryAnnouncementByVo'
CSI_DETAIL_URL = 'https://www.csindex.com.cn/#/about/newsDetail?id={id}'
CSI_LOOKBACK_DAYS = 400
CSI_THEMES = {'规则变更'}
CSI_TITLE_HINTS = ('编制方案', '指数管理基本规则', '样本调整规则', '计算规则',
                   '指数编制')
ADAPTERS = {'html', 'csi_announcement'}

_RATE_LIMIT_HINTS = ('ratelimit', 'rate limit', '限流', 'too many', '429', '请求过多')
_SOURCE_REFUSAL_HINTS = ('remotedisconnected', 'remote end closed',
                         'connection aborted', 'server closed abruptly',
                         'connection reset', 'broken pipe', 'eof occurred')
_LOCAL_NETWORK_HINTS = ('name resolution', 'getaddrinfo', 'no route to host',
                        'network is unreachable', 'proxyerror', 'proxy error',
                        'connection refused', 'timed out', 'timeout')

_ITEM_KEYWORDS = ('规则', '办法', '细则', '指引', '规定', '通知', '公告', '方案',
                  '编制', '修订')
_ANCHOR_RE = re.compile(r'<a\b[^>]*?href=["\']([^"\']+)["\'][^>]*>(.*?)</a>',
                        re.I | re.S)
_SCRIPT_RE = re.compile(r'<(script|style)\b[^>]*>.*?</\1>', re.I | re.S)
_TAG_RE = re.compile(r'<[^>]+>')
_WS_RE = re.compile(r'\s+')
_DATE_RE = re.compile(r'(20\d{2})\s*[-/年.]\s*(\d{1,2})\s*[-/月.]\s*(\d{1,2})')


class ProbeError(RuntimeError):
    """探测失败基类；``kind`` 用于落盘归因。"""

    kind = 'probe_error'


class RateLimitError(ProbeError):
    kind = 'rate_limited'


class SourceRefusalError(ProbeError):
    kind = 'source_refusal'


class LocalNetworkError(ProbeError):
    kind = 'local_network'


class SourceEmptyError(ProbeError):
    kind = 'source_empty'


# ----------------------------------------------------------------------
# 通用小工具
# ----------------------------------------------------------------------
def _parse_date(value: Any) -> date | None:
    if not isinstance(value, str):
        return None
    try:
        return date.fromisoformat(value.strip())
    except ValueError:
        return None


def _nonempty(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _norm_url(url: str) -> str:
    parts = urlsplit(str(url or '').strip())
    # 普通锚点（#section）去掉；SPA 路由（#/about/...）必须保留，否则详情页会塌成同一 URL。
    fragment = parts.fragment if parts.fragment.startswith('/') else ''
    return urlunsplit((parts.scheme.lower(), parts.netloc.lower(),
                       parts.path, parts.query, fragment))


def _norm_title(text: Any) -> str:
    return _WS_RE.sub('', str(text or '')).lower()


def _issue(level: str, code: str, message: str,
           change_id: str | None = None) -> dict[str, Any]:
    item: dict[str, Any] = {'level': level, 'code': code, 'message': message}
    if change_id:
        item['change_id'] = change_id
    return item


def _is_rate_limited(text: str) -> bool:
    lowered = text.lower()
    return any(hint in lowered for hint in _RATE_LIMIT_HINTS)


def _classified_error(message: str) -> ProbeError:
    lowered = message.lower()
    if _is_rate_limited(message):
        return RateLimitError(message)
    if any(hint in lowered for hint in _SOURCE_REFUSAL_HINTS):
        return SourceRefusalError(message)
    if any(hint in lowered for hint in _LOCAL_NETWORK_HINTS):
        return LocalNetworkError(message)
    return ProbeError(message)


def _code_ref_path(ref: str) -> str:
    text = str(ref or '').strip().split('#', 1)[0]
    return text.split(':', 1)[0]


def _url_ok(value: Any) -> bool:
    if not isinstance(value, str):
        return False
    parts = urlsplit(value.strip())
    return parts.scheme in ('http', 'https') and bool(parts.netloc)


# ----------------------------------------------------------------------
# 登记表校验（离线）
# ----------------------------------------------------------------------
def validate_registry(registry: dict[str, Any], *, table_keys: set[str],
                      dp_ids: set[str], root: Path | str = ROOT
                      ) -> list[dict[str, Any]]:  # noqa: C901
    """返回问题列表；``level=error`` 表示登记表不可用。"""
    issues: list[dict[str, Any]] = []
    if not isinstance(registry, dict):
        return [_issue('error', 'registry_type', '登记表必须是 JSON 对象')]
    if registry.get('schema_version') != 1:
        issues.append(_issue('error', 'schema_version',
                             'schema_version 必须为 1'))
    if _parse_date(registry.get('updated_at')) is None:
        issues.append(_issue('error', 'updated_at',
                             'updated_at 必须是 YYYY-MM-DD'))

    sources = registry.get('sources')
    if not isinstance(sources, list) or not sources:
        issues.append(_issue('error', 'sources', 'sources 必须是非空数组'))
        sources = []
    source_ids: set[str] = set()
    for index, source in enumerate(sources):
        if not isinstance(source, dict):
            issues.append(_issue('error', 'source_type',
                                 f'sources[{index}] 必须是对象'))
            continue
        sid = source.get('id')
        if not _nonempty(sid):
            issues.append(_issue('error', 'source_id',
                                 f'sources[{index}].id 不能为空'))
            continue
        if sid in source_ids:
            issues.append(_issue('error', 'source_duplicate',
                                 f'源 {sid} 重复声明'))
        source_ids.add(sid)
        for field in ('name', 'category', 'scope'):
            if not _nonempty(source.get(field)):
                issues.append(_issue('error', 'source_field',
                                     f'源 {sid}.{field} 不能为空'))
        urls = source.get('list_urls')
        if not isinstance(urls, list) or not urls:
            issues.append(_issue('error', 'source_urls',
                                 f'源 {sid}.list_urls 必须是非空数组'))
        else:
            for url in urls:
                if not _url_ok(url):
                    issues.append(_issue('error', 'source_url',
                                         f'源 {sid} 的 URL 非法: {url!r}'))
        adapter = source.get('adapter', 'html')
        if adapter not in ADAPTERS:
            issues.append(_issue('error', 'source_adapter',
                                 f'源 {sid}.adapter 必须是 {sorted(ADAPTERS)}'))

    for sid, category in REQUIRED_SOURCES.items():
        if sid not in source_ids:
            issues.append(_issue('error', 'source_missing',
                                 f'缺少必需源 {sid}（{category}）'))
            continue
        matched = [s for s in sources if isinstance(s, dict) and s.get('id') == sid]
        if matched and matched[0].get('category') != category:
            issues.append(_issue('error', 'source_category',
                                 f'源 {sid} 的 category 应为 {category}'))

    changes = registry.get('changes')
    if not isinstance(changes, list):
        issues.append(_issue('error', 'changes', 'changes 必须是数组'))
        changes = []
    seen_ids: set[str] = set()
    for index, change in enumerate(changes):
        if not isinstance(change, dict):
            issues.append(_issue('error', 'change_type',
                                 f'changes[{index}] 必须是对象'))
            continue
        cid = change.get('change_id')
        if not _nonempty(cid):
            issues.append(_issue('error', 'change_id',
                                 f'changes[{index}].change_id 不能为空'))
        elif not CHANGE_ID_RE.match(cid):
            issues.append(_issue('error', 'change_id_format',
                                 f'{cid} 不符合 EXT-YYYY-MM-DD-描述', cid))
        elif cid in seen_ids:
            issues.append(_issue('error', 'change_duplicate',
                                 f'change_id {cid} 重复', cid))
        else:
            seen_ids.add(cid)

        sid = change.get('source')
        if not isinstance(sid, str) or sid not in source_ids:
            issues.append(_issue('error', 'change_source',
                                 f'{cid} 的 source 未在 sources 中声明', cid))
        related = change.get('related_sources') or []
        if not isinstance(related, list):
            issues.append(_issue('error', 'change_related',
                                 f'{cid}.related_sources 必须是数组', cid))
        else:
            for rel in related:
                if not isinstance(rel, str) or rel not in source_ids:
                    issues.append(_issue('error', 'change_related',
                                         f'{cid} 的关联源 {rel} 未声明', cid))

        for field in ('rule_title', 'change_type', 'summary'):
            if not _nonempty(change.get(field)):
                issues.append(_issue('error', 'change_field',
                                     f'{cid}.{field} 不能为空', cid))

        published_raw = change.get('published_at')
        published: date | None = None
        if published_raw is None:
            if not _nonempty(change.get('date_note')):
                issues.append(_issue('error', 'published_at',
                                     f'{cid} 缺 published_at 且无 date_note', cid))
        else:
            published = _parse_date(published_raw)
            if published is None:
                issues.append(_issue('error', 'published_at',
                                     f'{cid}.published_at 不是 YYYY-MM-DD', cid))

        effective_raw = change.get('effective_date')
        effective: date | None = None
        if effective_raw is None:
            if not _nonempty(change.get('effective_date_note')):
                issues.append(_issue('error', 'effective_date',
                                     f'{cid} 缺 effective_date 且无说明', cid))
        else:
            effective = _parse_date(effective_raw)
            if effective is None:
                issues.append(_issue('error', 'effective_date',
                                     f'{cid}.effective_date 不是 YYYY-MM-DD', cid))
        if published is not None and effective is not None and effective < published:
            issues.append(_issue('error', 'date_order',
                                 f'{cid} 生效日早于发布日', cid))

        tables = change.get('affected_tables')
        if not isinstance(tables, list):
            issues.append(_issue('error', 'affected_tables',
                                 f'{cid}.affected_tables 必须是数组', cid))
            tables = []
        for table in tables:
            if not isinstance(table, str) or table not in table_keys:
                issues.append(_issue('error', 'unknown_table',
                                     f'{cid} 引用了未登记数据集键 {table!r}', cid))

        criteria = change.get('affected_criteria')
        if not isinstance(criteria, list):
            issues.append(_issue('error', 'affected_criteria',
                                 f'{cid}.affected_criteria 必须是数组', cid))
            criteria = []
        for dp in criteria:
            if not isinstance(dp, str) or not DP_RE.match(dp):
                issues.append(_issue('error', 'criteria_format',
                                     f'{cid} 的判据 {dp!r} 不是 DP-NN', cid))
            elif dp not in dp_ids:
                issues.append(_issue('error', 'unknown_criteria',
                                     f'{cid} 的判据 {dp} 不在规则文件内', cid))
        if not tables and not criteria and not _nonempty(change.get('impact_note')):
            issues.append(_issue('error', 'impact_missing',
                                 f'{cid} 未声明影响表 / 判据，也无 impact_note', cid))

        code_refs = change.get('affected_code') or []
        if not isinstance(code_refs, list):
            issues.append(_issue('error', 'affected_code',
                                 f'{cid}.affected_code 必须是数组', cid))
        else:
            for ref in code_refs:
                path = _code_ref_path(ref)
                if not path or not (Path(root) / path).is_file():
                    issues.append(_issue('error', 'code_ref_missing',
                                         f'{cid} 的代码引用不存在: {ref!r}', cid))

        evidence_urls = change.get('evidence_urls') or []
        evidence_refs = change.get('evidence_refs') or []
        if not isinstance(evidence_urls, list) or not isinstance(evidence_refs, list):
            issues.append(_issue('error', 'evidence_type',
                                 f'{cid} 的 evidence_urls / evidence_refs 必须是数组', cid))
            evidence_urls, evidence_refs = [], []
        for url in evidence_urls:
            if not _url_ok(url):
                issues.append(_issue('error', 'evidence_url',
                                     f'{cid} 的证据 URL 非法: {url!r}', cid))
        for ref in evidence_refs:
            path = _code_ref_path(ref)
            if not path or not (Path(root) / path).is_file():
                issues.append(_issue('error', 'evidence_ref',
                                     f'{cid} 的证据引用不存在: {ref!r}', cid))
        if not evidence_urls and not evidence_refs:
            issues.append(_issue('error', 'evidence_missing',
                                 f'{cid} 必须至少有一项证据', cid))

        if change.get('status') not in STATUSES:
            issues.append(_issue('error', 'status',
                                 f'{cid}.status 必须是 {sorted(STATUSES)}', cid))
        if _parse_date(change.get('registered_at')) is None:
            issues.append(_issue('error', 'registered_at',
                                 f'{cid}.registered_at 必须是 YYYY-MM-DD', cid))
        if change.get('source_url') is not None and not _url_ok(change.get('source_url')):
            issues.append(_issue('error', 'source_url',
                                 f'{cid}.source_url 非法', cid))
    return issues


def load_dp_ids(doc_path: Path | str) -> set[str]:
    text = Path(doc_path).read_text(encoding='utf-8')
    return set(re.findall(r'\bDP-\d{2}\b', text))


def known_table_keys() -> set[str]:
    """已登记的表契约 + 仅有语义规则的表键（如 ``factor_panel``）。"""
    from src.data.dataset_contracts import SEMANTIC_RULES, contract_keys

    return set(contract_keys()) | set(SEMANTIC_RULES)


# ----------------------------------------------------------------------
# 抓取与解析
# ----------------------------------------------------------------------
def _build_fetcher(timeout: float) -> Callable[[str], str]:
    import requests

    session = requests.Session()
    session.headers.update({
        'User-Agent': USER_AGENT,
        'Accept': 'text/html,application/xhtml+xml,application/json;q=0.9,*/*;q=0.8',
        'Accept-Language': 'zh-CN,zh;q=0.9,en;q=0.8',
    })

    def fetch(url: str) -> str:
        try:
            response = session.get(url, timeout=timeout)
        except requests.RequestException as exc:
            message = f'{type(exc).__name__}: {exc}'
            raise _classified_error(message) from exc
        if response.status_code in (403, 418, 429):
            raise RateLimitError(f'HTTP {response.status_code}: {url}')
        if response.status_code >= 400:
            raise SourceRefusalError(f'HTTP {response.status_code}: {url}')
        if not response.encoding or response.encoding.lower() == 'iso-8859-1':
            response.encoding = response.apparent_encoding or 'utf-8'
        text = response.text
        if not text.strip():
            raise SourceEmptyError(f'EMPTY（源端返回空）: {url}')
        return text

    return fetch


def _build_csi_fetcher(timeout: float) -> Callable[[str], str]:
    """中证指数公告 API：一次 POST 取近 400 天公告，返回 JSON 文本。"""
    import requests

    session = requests.Session()
    session.headers.update({
        'User-Agent': USER_AGENT,
        'Accept': 'application/json, text/plain, */*',
        'Content-Type': 'application/json;charset=UTF-8',
        'Referer': 'https://www.csindex.com.cn/',
        'Origin': 'https://www.csindex.com.cn',
    })

    def fetch(url: str) -> str:
        today = date.today()
        payload = {
            'lang': 'cn', 'searchInput': '',
            'startDate': (today - timedelta(days=CSI_LOOKBACK_DAYS)).isoformat(),
            'endDate': today.isoformat(),
            'page': {'key': '', 'order': None, 'page': 1, 'rows': 500,
                     'sortBy': ''},
            'classList': [], 'indexList': [], 'relatedTopics': [], 'typeList': [],
        }
        try:
            response = session.post(url, json=payload, timeout=timeout)
        except requests.RequestException as exc:
            message = f'{type(exc).__name__}: {exc}'
            raise _classified_error(message) from exc
        if response.status_code in (403, 418, 429):
            raise RateLimitError(f'HTTP {response.status_code}: {url}')
        if response.status_code >= 400:
            raise SourceRefusalError(f'HTTP {response.status_code}: {url}')
        try:
            data = response.json()
        except ValueError as exc:
            raise ProbeError(f'JSON 解析失败: {exc}') from exc
        rows = data.get('data') if isinstance(data, dict) else None
        if not rows:
            raise SourceEmptyError(f'EMPTY（公告 API 返回空）: {url}')
        return json.dumps(data, ensure_ascii=False)

    return fetch


def _visible_text(fragment: str) -> str:
    text = _SCRIPT_RE.sub(' ', fragment)
    text = _TAG_RE.sub(' ', text)
    return _WS_RE.sub(' ', html_lib.unescape(text)).strip()


def _first_date(text: str) -> str | None:
    for match in _DATE_RE.finditer(text):
        try:
            return date(int(match.group(1)), int(match.group(2)),
                        int(match.group(3))).isoformat()
        except ValueError:
            continue
    return None


def extract_items(page_html: str, base_url: str) -> list[dict[str, Any]]:
    """从规则列表页提取「标题 + 链接 + 日期」条目；解析不出返回空列表。"""
    items: dict[str, dict[str, Any]] = {}
    for match in _ANCHOR_RE.finditer(page_html):
        title = _visible_text(match.group(2))
        if not 4 <= len(title) <= 200:
            continue
        if not any(keyword in title for keyword in _ITEM_KEYWORDS):
            continue
        href = match.group(1).strip()
        if href.startswith(('javascript:', 'mailto:', '#')):
            continue
        url = _norm_url(urljoin(base_url, href))
        if not _url_ok(url):
            continue
        window = page_html[max(0, match.start() - 200):match.end() + 300]
        day = _first_date(title) or _first_date(_visible_text(window))
        if url not in items:
            items[url] = {'url': url, 'title': title, 'date': day}
    return list(items.values())


def extract_csi_items(payload: str) -> list[dict[str, Any]]:
    """从中证公告 API JSON 取「规则变更 / 编制方案」条目，其余主题忽略。"""
    try:
        data = json.loads(payload)
    except ValueError:
        return []
    rows = data.get('data') if isinstance(data, dict) else None
    if not isinstance(rows, list):
        return []
    items: dict[str, dict[str, Any]] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        title = str(row.get('title') or '').strip()
        theme = str(row.get('theme') or '').strip()
        if not title:
            continue
        if theme not in CSI_THEMES and not any(hint in title
                                              for hint in CSI_TITLE_HINTS):
            continue
        aid = row.get('id')
        if aid in (None, ''):
            continue
        url = CSI_DETAIL_URL.format(id=aid)
        day = str(row.get('publishDate') or '')[:10]
        if day and _parse_date(day) is None:
            day = ''
        items[url] = {'url': url, 'title': title, 'date': day or None}
    return list(items.values())


def _page_sha256(page_html: str) -> str:
    return hashlib.sha256(_visible_text(page_html).encode('utf-8')).hexdigest()


def _candidate_id(source: str, url: str, title: str) -> str:
    raw = f'{source}|{_norm_url(url)}|{_norm_title(title)}'
    return hashlib.sha256(raw.encode('utf-8')).hexdigest()[:12]


def _make_candidate(source: str, kind: str, item: dict[str, Any],
                    moment: datetime) -> dict[str, Any]:
    url = _norm_url(item['url'])
    return {
        'candidate_id': _candidate_id(source, url, item['title']),
        'source': source,
        'kind': kind,
        'title': item['title'],
        'url': url,
        'date': item.get('date'),
        'detected_at': moment.isoformat(timespec='seconds'),
        'status': 'open',
    }


def _matches_registry(candidate: dict[str, Any],
                      changes: list[dict[str, Any]]) -> bool:
    source = candidate.get('source')
    url = _norm_url(candidate.get('url', ''))
    title = _norm_title(candidate.get('title', ''))
    for change in changes:
        if not isinstance(change, dict):
            continue
        related = [change.get('source')]
        if isinstance(change.get('related_sources'), list):
            related.extend(change['related_sources'])
        if source not in related:
            continue
        if change.get('source_url') and _norm_url(change['source_url']) == url:
            return True
        rule = _norm_title(change.get('rule_title', ''))
        if rule and title and rule == title:
            return True
    return False


# ----------------------------------------------------------------------
# 基线读写与探测
# ----------------------------------------------------------------------
def watch_path(store_root: Path | str) -> Path:
    return Path(store_root) / WATCH_REL


def load_watch(store_root: Path | str) -> dict[str, Any]:
    path = watch_path(store_root)
    if not path.is_file():
        return {}
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return {}
    return payload if isinstance(payload, dict) else {}


def _save_watch(store_root: Path | str, watch: dict[str, Any]) -> None:
    path = watch_path(store_root)
    path.parent.mkdir(parents=True, exist_ok=True)
    write_text_atomic(json.dumps(watch, ensure_ascii=False, indent=2), path)


def run_probe(store_root: Path | str, registry: dict[str, Any], *,
              fetch: Callable[[str], str] | None = None,
              throttle: float = THROTTLE,
              sleep: Callable[[float], None] = time.sleep,
              timeout: float = 30.0,
              now: datetime | None = None,
              dry_run: bool = False,
              only_sources: set[str] | None = None
              ) -> dict[str, Any]:  # noqa: C901
    """串行探测四源并更新基线；``fetch`` / ``sleep`` 可注入测试替身。"""
    root = Path(store_root)
    moment = now or datetime.now()
    watch = load_watch(root)
    watch.setdefault('sources', {})
    watch.setdefault('candidates', [])
    fetchers: dict[str, Callable[[str], str]] = {}

    def fetcher_for(adapter: str) -> Callable[[str], str]:
        if fetch is not None:
            return fetch
        if adapter not in fetchers:
            fetchers[adapter] = (_build_csi_fetcher(timeout)
                                 if adapter == 'csi_announcement'
                                 else _build_fetcher(timeout))
        return fetchers[adapter]

    changes = registry.get('changes') or []
    registered_sources = registry.get('sources') or []
    sources = [s for s in registered_sources
               if isinstance(s, dict) and (not only_sources or s.get('id') in only_sources)]

    result: dict[str, Any] = {
        'sources': {}, 'baselined': [], 'candidates_new': 0,
        'candidates_open': 0, 'failures': [], 'removed': [],
        'rate_limited': False, 'stopped': False,
        'watch_path': str(watch_path(root)), 'dry_run': dry_run,
    }
    previous = {c.get('candidate_id'): dict(c) for c in watch['candidates']
                if isinstance(c, dict) and c.get('candidate_id')}
    fresh: list[dict[str, Any]] = []
    failures: list[dict[str, Any]] = []
    stop_reason: str | None = None

    for source in sources:
        sid = source['id']
        adapter = source.get('adapter', 'html')
        source_fetch = fetcher_for(adapter)
        entry = watch['sources'].setdefault(sid, {})
        entry.setdefault('pages', {})
        status = 'ok'
        urls_ok = urls_failed = 0
        for url in source.get('list_urls') or []:
            if stop_reason is not None:
                failures.append({'source': sid, 'url': url,
                                 'cause': stop_reason, 'reason': 'skipped'})
                status = 'partial' if urls_ok else 'failed'
                break
            try:
                page = source_fetch(url)
            except RateLimitError as exc:
                result['rate_limited'] = result['stopped'] = True
                stop_reason = 'rate_limited_stop'
                status = 'rate_limited'
                urls_failed += 1
                failures.append({'source': sid, 'url': url, 'cause': exc.kind,
                                 'reason': str(exc)[:220]})
                break
            except ProbeError as exc:
                status = 'partial' if urls_ok else 'failed'
                urls_failed += 1
                failures.append({'source': sid, 'url': url, 'cause': exc.kind,
                                 'reason': str(exc)[:220]})
                sleep(throttle)
                continue
            except Exception as exc:  # noqa: BLE001 - 未知异常按失败，不当无变更
                status = 'partial' if urls_ok else 'failed'
                urls_failed += 1
                failures.append({'source': sid, 'url': url, 'cause': 'unknown',
                                 'reason': f'{type(exc).__name__}: {exc}'[:220]})
                sleep(throttle)
                continue

            items = (extract_csi_items(page) if adapter == 'csi_announcement'
                     else extract_items(page, url))
            if not items:
                status = 'partial' if urls_ok else 'failed'
                urls_failed += 1
                failures.append({'source': sid, 'url': url, 'cause': 'parse_empty',
                                 'reason': '页面无可用规则条目（不得视为无变更）'})
                sleep(throttle)
                continue

            urls_ok += 1
            current = {_norm_url(item['url']): {'url': item['url'],
                                                'title': item['title'],
                                                'date': item.get('date')}
                       for item in items}
            previous_page = entry['pages'].get(url)
            if previous_page is None:
                entry['baseline_at'] = (entry.get('baseline_at')
                                        or moment.isoformat(timespec='seconds'))
                if sid not in result['baselined']:
                    result['baselined'].append(sid)
            else:
                previous_items = previous_page.get('items') or {}
                for key, item in current.items():
                    old = previous_items.get(key)
                    if old is None:
                        fresh.append(_make_candidate(sid, 'new_item', item, moment))
                    elif (_norm_title(old.get('title')) != _norm_title(item['title'])
                          or old.get('date') != item.get('date')):
                        fresh.append(_make_candidate(sid, 'changed_item', item, moment))
                for key, old in previous_items.items():
                    if key not in current:
                        result['removed'].append({'source': sid, 'url': key,
                                                  'title': old.get('title')})
            entry['pages'][url] = {
                'sha256': _page_sha256(page), 'items': current,
                'fetched_at': moment.isoformat(timespec='seconds')}
            sleep(throttle)

        entry['status'] = status
        entry['last_probe_at'] = moment.isoformat(timespec='seconds')
        result['sources'][sid] = {'status': status, 'urls_ok': urls_ok,
                                  'urls_failed': urls_failed}

    merged: dict[str, dict[str, Any]] = dict(previous)
    for candidate in fresh:
        existing = merged.get(candidate['candidate_id'])
        if existing is not None and existing.get('status') != 'open':
            continue
        merged[candidate['candidate_id']] = candidate
    resolved_at = moment.isoformat(timespec='seconds')
    for candidate in merged.values():
        if candidate.get('status') == 'open' and _matches_registry(candidate, changes):
            candidate['status'] = 'registered'
            candidate['resolved_at'] = resolved_at

    watch['candidates'] = sorted(
        merged.values(),
        key=lambda item: (item.get('status') != 'open',
                          item.get('detected_at', ''),
                          item.get('candidate_id', '')))
    watch['failures'] = failures
    watch['_meta'] = {
        'updated_at': resolved_at,
        'tool': 'tools/external_rule_monitor.py',
        'registry_changes': len(changes),
        'throttle': throttle,
    }
    if not dry_run:
        _save_watch(root, watch)

    result['candidates_new'] = len(fresh)
    result['candidates_open'] = sum(1 for item in watch['candidates']
                                    if item.get('status') == 'open')
    result['failures'] = failures
    return result


def dismiss_candidate(store_root: Path | str, candidate_id: str, reason: str, *,
                      now: datetime | None = None) -> dict[str, Any]:
    reason = (reason or '').strip()
    if not reason:
        raise ValueError('--dismiss 必须同时提供 --reason')
    watch = load_watch(store_root)
    for candidate in watch.get('candidates') or []:
        if isinstance(candidate, dict) and candidate.get('candidate_id') == candidate_id:
            candidate['status'] = 'dismissed'
            candidate['dismissed_at'] = (now or datetime.now()).isoformat(
                timespec='seconds')
            candidate['dismiss_reason'] = reason
            _save_watch(store_root, watch)
            return candidate
    raise KeyError(candidate_id)


# ----------------------------------------------------------------------
# CLI
# ----------------------------------------------------------------------
def format_check_summary(registry: dict[str, Any],
                         issues: list[dict[str, Any]]) -> str:
    errors = sum(1 for item in issues if item['level'] == 'error')
    warnings = sum(1 for item in issues if item['level'] == 'warning')
    sources = registry.get('sources') or []
    changes = registry.get('changes') or []
    return (f'[外部规则] 登记表 {len(changes)} 条 / {len(sources)} 源；'
            f'校验 error {errors} / warning {warnings}')


def format_probe_summary(result: dict[str, Any]) -> str:
    total = len(result['sources'])
    ok = sum(1 for item in result['sources'].values() if item['status'] == 'ok')
    tail = '（限流已停手，基线保留）' if result['rate_limited'] else ''
    return (f"[外部规则] 探测 {ok}/{total} 源正常；建基线 {len(result['baselined'])}；"
            f"未登记候选 {result['candidates_open']}；"
            f"失败 {len(result['failures'])}{tail}")


def _load_registry(path: Path) -> dict[str, Any]:
    payload = json.loads(path.read_text(encoding='utf-8'))
    if not isinstance(payload, dict):
        raise ValueError('登记表必须是 JSON 对象')
    return payload


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description='D8 外部规则变更监控（DP-35，四源：沪/深/北交易规则 + 中证编制方案）')
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--check', action='store_true', help='离线校验登记表（默认）')
    mode.add_argument('--probe', action='store_true', help='串行抓取四源并比对基线')
    parser.add_argument('--dismiss', metavar='CANDIDATE_ID',
                        help='关闭一条误报候选，需配合 --reason')
    parser.add_argument('--reason', default='', help='--dismiss 的原因')
    parser.add_argument('--strict', action='store_true',
                        help='校验失败 / 未登记候选 / 探测失败时非零退出')
    parser.add_argument('--json', action='store_true', help='以 JSON 输出')
    parser.add_argument('--registry', default=None, help='登记表路径')
    parser.add_argument('--store-root', default=None, help='local_store 根')
    parser.add_argument('--source', action='append', default=None,
                        help='只探测指定源，可重复（SSE/SZSE/BSE/CSI）')
    parser.add_argument('--throttle', type=float, default=THROTTLE,
                        help='请求间隔秒数（默认 2.0）')
    parser.add_argument('--timeout', type=float, default=30.0)
    parser.add_argument('--dry-run', action='store_true', help='只计算不落盘')
    args = parser.parse_args(argv)

    if args.store_root:
        store_root = Path(args.store_root)
    else:
        from src.data.local_store.paths import default_store_root

        store_root = default_store_root()

    if args.dismiss:
        try:
            candidate = dismiss_candidate(store_root, args.dismiss, args.reason)
        except (KeyError, ValueError) as exc:
            print(f'[外部规则] dismiss 失败：{exc}')
            return 1
        print(f"[外部规则] 已关闭候选 {candidate['candidate_id']}："
              f"{candidate.get('title', '')}")
        return 0

    registry_path = Path(args.registry) if args.registry else ROOT / DEFAULT_REGISTRY_REL
    try:
        registry = _load_registry(registry_path)
    except (OSError, ValueError) as exc:
        print(f'[外部规则] 登记表读取失败 {registry_path}：{exc}')
        return 2

    try:
        table_keys = known_table_keys()
        dp_ids = load_dp_ids(ROOT / RULES_DOC_REL)
    except (ImportError, OSError) as exc:
        print(f'[外部规则] 依赖加载失败：{exc}')
        return 2

    issues = validate_registry(registry, table_keys=table_keys,
                               dp_ids=dp_ids, root=ROOT)
    errors = [item for item in issues if item['level'] == 'error']
    warnings = [item for item in issues if item['level'] == 'warning']
    probe_result: dict[str, Any] | None = None

    if args.probe:
        known = set(REQUIRED_SOURCES)
        only = set(args.source) if args.source else None
        if only and not only <= known:
            print(f'[外部规则] 未知 --source：{sorted(only - known)}')
            return 2
        probe_result = run_probe(
            store_root, registry, throttle=args.throttle, timeout=args.timeout,
            dry_run=args.dry_run, only_sources=only)

    blocking = bool(errors)
    if args.strict and (warnings or (probe_result and (
            probe_result['candidates_open'] or probe_result['failures']))):
        blocking = True

    if args.json:
        payload = {'issues': issues, 'probe': probe_result,
                   'blocking': blocking}
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        print(format_check_summary(registry, issues))
        for item in issues:
            print(f"[{item['level']}] {item['code']}: {item['message']}")
        if probe_result is not None:
            print(format_probe_summary(probe_result))
            for failure in probe_result['failures']:
                print(f"[失败] {failure['source']} {failure['cause']}: "
                      f"{failure['reason']}")
            for removed in probe_result['removed']:
                print(f"[移除] {removed['source']} {removed['title']}")
        if args.dry_run:
            print('[外部规则] dry-run：未写入基线')

    return 1 if blocking else 0


if __name__ == '__main__':
    raise SystemExit(main())
