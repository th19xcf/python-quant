#!/usr/bin/env python3
r"""外部数据源探活与空返回归因（只读，不抓业务数据入库）。

登记表 ``config/external_sources.json`` 为每个数据域列出 2–3 个独立源。本工具
只做两件事：

1. **端点自检**：按登记表发一次最小请求，判断源是否可达、成功判据是否仍命中、
   必需字段是否齐全、目标期是否已发布；
2. **空返回归因**：把「空」归到 ``docs/外部数据源获取策略.md`` 规定的类别
   （源端确实没有 / 被限流 / 需登录 / 端点错 / 未接线 / 网络失败），禁止把
   「取不到」直接当成「源端没有」。

默认单连接串行、按登记表节流，每个源只请求一次；命中的响应摘要（URL、标题、
日期、关键字段摘录、sha256）落 ``probe_evidence`` 证据仓，正文不入库。
``--check`` 只校验登记表、不联网；``--domain`` / ``--source`` 过滤；``--json``
输出机读结果；``--no-record`` 关闭证据落盘。

用法::

    python tools/source_probe.py --check
    python tools/source_probe.py --domain dividend_rights
    python tools/source_probe.py --domain trading_calendar --json
    python tools/source_probe.py --source em_f10_bonus --no-record
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.data.atomic_write import write_text_atomic  # noqa: E402

DEFAULT_CONFIG_REL = 'config/external_sources.json'
DEFAULT_STORE_REL = Path('data') / 'local_store'
EVIDENCE_REL = Path('meta') / 'registry' / 'probe_evidence'

ALLOWED_SOURCE_STATUS = frozenset({'verified', 'known_broken', 'unverified'})
ALLOWED_DOMAIN_STATUS = frozenset({'covered', 'reserved'})
PROBE_MODES = frozenset({'content', 'reachability'})
FAILURE_CLASSES = frozenset({
    'rate_limited', 'auth_required', 'endpoint_error', 'network_error',
})

RATE_LIMIT_HINTS = ('ratelimit', 'rate limit', 'too many', '429', '限流', '请求过多',
                    '访问频繁', '频繁访问')
AUTH_HINTS = ('请先登录', 'unauthorized', 'login required', 'access denied', '无权限')
_LOGIN_FORM_RE = re.compile(r'<form[^>]*(?:login|signin)|type=["\']password["\']', re.I)
DATE_RE = re.compile(r'(20\d{2})-(\d{2})-(\d{2})')
USER_AGENT = ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
              '(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36')


@dataclass(frozen=True)
class FetchResult:
    """一次请求的最小结果；``error`` 非空表示请求层失败。"""

    status_code: int
    body: str = ''
    url: str = ''
    headers: Mapping[str, str] = field(default_factory=dict)
    error: str = ''


@dataclass(frozen=True)
class SourceRequest:
    """登记表解析出的请求；测试可注入抓取器直接消费。"""

    url: str
    method: str = 'GET'
    headers: Mapping[str, str] = field(default_factory=dict)
    data: Mapping[str, str] | None = None


Fetcher = Callable[[SourceRequest], FetchResult]


# ----------------------------------------------------------------------
# 登记表加载与校验
# ----------------------------------------------------------------------
def load_config(path: Path | str) -> dict[str, Any]:
    """读取登记表；文件缺失或 JSON 非法时抛 ``ValueError`` / ``OSError``。"""
    raw = Path(path).read_text(encoding='utf-8')
    try:
        payload = json.loads(raw)
    except ValueError as exc:
        raise ValueError(f'登记表 JSON 非法：{exc}') from exc
    if not isinstance(payload, dict):
        raise TypeError('登记表根节点必须是对象')
    return payload


def _require_str(value: Any, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f'{label} 必须是非空字符串')
    return value


def _validate_access(source_id: str, access: Any) -> None:
    if not isinstance(access, dict):
        raise TypeError(f'{source_id} 缺少 access')
    if access.get('method') not in ('GET', 'POST'):
        raise ValueError(f'{source_id} access.method 必须是 GET/POST')
    endpoint = _require_str(access.get('endpoint'), f'{source_id}.access.endpoint')
    if not endpoint.startswith(('http://', 'https://')):
        raise ValueError(f'{source_id} endpoint 必须是 http(s) 地址')


def _validate_probe(source_id: str, source: Mapping[str, Any]) -> None:
    mode = source.get('probe_mode', 'content')
    if mode not in PROBE_MODES:
        raise ValueError(f'{source_id} probe_mode 非法：{mode!r}')
    markers = source.get('success_markers') or []
    if not isinstance(markers, list):
        raise TypeError(f'{source_id} success_markers 必须是数组')
    required = source.get('required_fields') or []
    if not isinstance(required, list):
        raise TypeError(f'{source_id} required_fields 必须是数组')
    if mode != 'content':
        return
    if not markers or not all(isinstance(marker, str) and marker for marker in markers):
        raise ValueError(f'{source_id} content 模式必须给出非空 success_markers')
    for marker in markers:
        re.compile(marker)


def _validate_coverage(source_id: str, source: Mapping[str, Any]) -> None:
    regex = source.get('coverage_regex')
    if not regex:
        return
    re.compile(str(regex))
    if not isinstance(source.get('coverage_target_offset'), int):
        raise TypeError(f'{source_id} 有 coverage_regex 时必须给 coverage_target_offset')


def _validate_source(domain_id: str, source: Any, seen: set[str]) -> None:
    if not isinstance(source, dict):
        raise TypeError(f'{domain_id} 的 source 必须是对象')
    source_id = _require_str(source.get('id'), f'{domain_id}.source.id')
    if source_id in seen:
        raise ValueError(f'源 id 重复：{source_id}')
    seen.add(source_id)
    status = source.get('status')
    if status not in ALLOWED_SOURCE_STATUS:
        raise ValueError(f'{source_id} status 非法：{status!r}')
    priority = source.get('priority')
    if not isinstance(priority, int) or priority < 1:
        raise ValueError(f'{source_id} priority 必须是正整数')
    _validate_access(source_id, source.get('access'))
    field_map = source.get('field_map')
    if not isinstance(field_map, dict) or not field_map:
        raise ValueError(f'{source_id} field_map 不能为空')
    _validate_probe(source_id, source)
    _validate_coverage(source_id, source)
    if status == 'verified':
        _require_str(source.get('verified_at'), f'{source_id}.verified_at')
    if status == 'known_broken' and not str(source.get('notes') or '').strip():
        raise ValueError(f'{source_id} 为 known_broken，必须在 notes 说明已知问题')
    resolve_request(source)


def validate_config(config: dict[str, Any]) -> None:
    """校验登记表结构与请求模板；不发起任何网络请求。"""
    if not isinstance(config.get('schema_version'), int):
        raise TypeError('schema_version 必须是整数')
    domains = config.get('domains')
    if not isinstance(domains, list) or not domains:
        raise ValueError('domains 不能为空')
    seen_domains: set[str] = set()
    for domain in domains:
        if not isinstance(domain, dict):
            raise TypeError('domain 必须是对象')
        domain_id = _require_str(domain.get('id'), 'domain.id')
        if domain_id in seen_domains:
            raise ValueError(f'数据域 id 重复：{domain_id}')
        seen_domains.add(domain_id)
        status = domain.get('status')
        if status not in ALLOWED_DOMAIN_STATUS:
            raise ValueError(f'{domain_id} status 非法：{status!r}')
        sources = domain.get('sources')
        if not isinstance(sources, list):
            raise TypeError(f'{domain_id} sources 必须是数组')
        if status == 'covered' and not 2 <= len(sources) <= 3:
            raise ValueError(f'{domain_id} 已覆盖域必须登记 2–3 个独立源')
        if status == 'reserved' and sources:
            raise ValueError(f'{domain_id} 是扩展位，sources 必须为空')
        seen: set[str] = set()
        for source in sources:
            _validate_source(domain_id, source, seen)
    throttle = config.get('default_throttle_seconds', 2.0)
    if not isinstance(throttle, (int, float)) or throttle < 0:
        raise ValueError('default_throttle_seconds 必须是非负数')


# ----------------------------------------------------------------------
# 请求构造与抓取
# ----------------------------------------------------------------------
def _string_map(value: Any, label: str) -> dict[str, str]:
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise TypeError(f'{label} 必须是对象')
    return {str(key): str(item) for key, item in value.items()}


def resolve_request(source: Mapping[str, Any]) -> SourceRequest:
    """把登记表条目解析成一次最小请求（模板参数在 ``access.params``）。"""
    access = source['access']
    params = _string_map(access.get('params'), f'{source["id"]}.access.params')
    endpoint = str(access['endpoint'])
    try:
        url = endpoint.format_map(params)
    except KeyError as exc:
        raise ValueError(f'{source["id"]} endpoint 模板缺少参数：{exc}') from exc
    headers = {'User-Agent': USER_AGENT}
    headers.update(_string_map(access.get('headers'), f'{source["id"]}.access.headers'))
    form = access.get('form')
    data = _string_map(form, f'{source["id"]}.access.form') if form is not None else None
    return SourceRequest(url=url, method=str(access['method']).upper(),
                         headers=headers, data=data)


def build_fetcher(timeout: float) -> Fetcher:
    """构造真实抓取器：单 Session、单连接串行；请求异常归为 ``error``。"""
    import requests

    session = requests.Session()

    def fetch(request: SourceRequest) -> FetchResult:
        try:
            response = session.request(
                request.method, request.url,
                headers=dict(request.headers),
                data=dict(request.data) if request.data else None,
                timeout=timeout,
            )
        except requests.RequestException as exc:
            return FetchResult(status_code=0, url=request.url,
                               error=f'{type(exc).__name__}: {exc}'[:200])
        if not response.encoding or response.encoding.lower() == 'iso-8859-1':
            response.encoding = response.apparent_encoding or 'utf-8'
        return FetchResult(status_code=response.status_code, body=response.text,
                           url=str(response.url), headers=dict(response.headers))

    return fetch


# ----------------------------------------------------------------------
# 空返回归因与响应特征
# ----------------------------------------------------------------------
def _has_hint(text: str, hints: Iterable[str]) -> bool:
    lowered = text.lower()
    return any(hint.lower() in lowered for hint in hints)


def _looks_like_login(body: str) -> bool:
    """登录页特征：密码输入框 / 登录表单 / 明确鉴权文案（避免正文「登录」误伤）。"""
    return bool(_LOGIN_FORM_RE.search(body)) or _has_hint(body, AUTH_HINTS)


def extract_coverage_year(body: str, source: Mapping[str, Any]) -> int | None:
    """从正文抽目标期年份；用于区分「尚未发布」与「源端没有」。"""
    regex = source.get('coverage_regex')
    if not regex:
        return None
    match = re.search(str(regex), body, re.S)
    if not match:
        return None
    raw = match.group(1) if match.groups() else match.group(0)
    try:
        return int(raw)
    except (TypeError, ValueError):
        return None


def coverage_target(source: Mapping[str, Any], today: date | None = None) -> int | None:
    offset = source.get('coverage_target_offset')
    if offset is None:
        return None
    return (today or date.today()).year + int(offset)


def classify_result(result: FetchResult, source: Mapping[str, Any],
                    today: date | None = None) -> tuple[str, str]:
    """按「网络 → HTTP 状态 → 响应体特征 → 成功判据 / 字段 → 目标期」顺序归因。"""
    if result.error:
        return 'network_error', result.error
    code = result.status_code
    if code == 429:
        return 'rate_limited', 'HTTP 429'
    if code in (401, 403):
        if _has_hint(result.body, RATE_LIMIT_HINTS):
            return 'rate_limited', f'HTTP {code} + 限流文案'
        return 'auth_required', f'HTTP {code}'
    if code == 0 or code >= 500:
        return 'network_error', f'HTTP {code}'
    if code >= 400:
        return 'endpoint_error', f'HTTP {code}'
    body = result.body
    if not body.strip():
        return 'endpoint_error', 'HTTP 200 但正文为空（不是有效空返回）'
    if _has_hint(body, RATE_LIMIT_HINTS):
        return 'rate_limited', '响应体含限流文案'
    if _looks_like_login(body):
        return 'auth_required', '响应体含登录 / 鉴权特征'
    markers = [str(marker) for marker in source.get('success_markers') or []]
    if not markers:
        return 'unwired', '无 success_markers，未接线'
    missing = [marker for marker in markers if not re.search(marker, body)]
    if missing:
        return 'endpoint_error', f'成功判据未命中：{missing}'
    required = [str(name) for name in source.get('required_fields') or []]
    absent = [name for name in required if name not in body]
    if absent:
        return 'endpoint_error', f'必需字段缺失：{absent}'
    coverage = extract_coverage_year(body, source)
    target = coverage_target(source, today)
    if coverage is not None and target is not None and coverage < target:
        return 'source_absent', (
            f'not_published_yet: coverage_year={coverage}, target={target}')
    return 'ok', '成功判据与必需字段均命中'


def _decode_json(body: str) -> Any:
    try:
        return json.loads(body)
    except ValueError:
        return None


def _resolve_path(payload: Any, path: str) -> Any:
    current = payload
    for part in [item for item in path.split('.') if item]:
        if isinstance(current, dict):
            current = current.get(part)
        elif isinstance(current, list) and current and isinstance(current[0], dict):
            current = current[0].get(part)
        else:
            return None
    return current


def _records(payload: Any, path: str) -> list[dict[str, Any]]:
    node = _resolve_path(payload, path) if path else payload
    if isinstance(node, dict):
        for key in ('data', 'rows', 'list', 'result'):
            if isinstance(node.get(key), list):
                node = node[key]
                break
        else:
            return [node]
    if isinstance(node, list):
        return [item for item in node if isinstance(item, dict)]
    return []


def _first_text(records: list[dict[str, Any]], name: str) -> str:
    for record in records:
        value = record.get(name)
        if value not in (None, ''):
            return str(value)
    return ''


def _format_date(value: str) -> str:
    """把毫秒时间戳或日期字符串归一成 ``YYYY-MM-DD``。"""
    text = str(value).strip()
    if text.isdigit() and len(text) >= 11:
        try:
            return datetime.fromtimestamp(int(text[:13]) / 1000).date().isoformat()
        except (OverflowError, OSError, ValueError):
            return ''
    match = DATE_RE.search(text)
    return match.group(0) if match else ''


def extract_features(result: FetchResult, source: Mapping[str, Any]) -> dict[str, Any]:
    """抽取证据字段：sha256、标题、日期、关键字段摘录、目标期年份。"""
    body = result.body
    payload = _decode_json(body) if body.strip() else None
    evidence = source.get('evidence') or {}
    record_path = str(evidence.get('record_path') or '')
    records = _records(payload, record_path) if payload is not None else []
    title = ''
    title_regex = evidence.get('title_regex')
    if title_regex:
        match = re.search(str(title_regex), body, re.S)
        if match:
            title = (match.group(1) if match.groups() else match.group(0)).strip()
    title_field = evidence.get('title_field')
    if not title and title_field:
        title = _first_text(records, str(title_field))
    published = ''
    date_field = evidence.get('date_field')
    if date_field:
        published = _format_date(_first_text(records, str(date_field)))
    date_regex = evidence.get('date_regex')
    if not published and date_regex:
        match = re.search(str(date_regex), body, re.S)
        if match:
            published = _format_date(
                match.group(1) if match.groups() else match.group(0))
    key_fields: dict[str, str] = {}
    for name in evidence.get('key_fields') or []:
        value = _first_text(records, str(name))
        if value:
            key_fields[str(name)] = value[:120]
    if not key_fields:
        for marker in source.get('success_markers') or []:
            match = re.search(str(marker), body)
            if match:
                key_fields[str(marker)] = match.group(0)[:120]
    encoded = body.encode('utf-8')
    return {
        'sha256': hashlib.sha256(encoded).hexdigest(),
        'bytes': len(encoded),
        'content_type': str(result.headers.get('Content-Type') or ''),
        'title': title[:200],
        'published_date': published,
        'key_fields': key_fields,
        'coverage_year': extract_coverage_year(body, source),
    }


# ----------------------------------------------------------------------
# 探测、证据与汇总
# ----------------------------------------------------------------------
def probe_source(domain_id: str, source: Mapping[str, Any], fetcher: Fetcher,
                 *, today: date | None = None) -> dict[str, Any]:
    """探测单个源；抓取器异常统一归为 ``network_error``，不向上抛。"""
    request = resolve_request(source)
    try:
        result = fetcher(request)
    except (OSError, RuntimeError, ValueError, TypeError, KeyError) as exc:
        result = FetchResult(status_code=0, url=request.url,
                             error=f'{type(exc).__name__}: {exc}'[:200])
    classification, detail = classify_result(result, source, today)
    features = extract_features(result, source)
    return {
        'domain': domain_id,
        'source': str(source['id']),
        'source_status': str(source['status']),
        'priority': int(source.get('priority') or 0),
        'probe_mode': str(source.get('probe_mode') or 'content'),
        'url': result.url or request.url,
        'status_code': result.status_code,
        'classification': classification,
        'detail': detail,
        **features,
    }


def evidence_path(store_root: Path | str, domain: str, source: str,
                  day: date) -> Path:
    """证据文件位置：同域同源同日一份，覆盖不追加。"""
    name = f'probe_evidence_{domain}_{source}_{day:%Y%m%d}.json'
    return Path(store_root) / EVIDENCE_REL / name


def write_evidence(store_root: Path | str, item: Mapping[str, Any],
                   moment: datetime) -> Path:
    """命中即存响应摘要；正文不入库。"""
    payload = {
        'schema_version': 1,
        'note': '命中即存；空返回按 docs/外部数据源获取策略.md 判定，正文不入库',
        'domain': item['domain'],
        'source': item['source'],
        'source_status': item['source_status'],
        'probed_at': moment.isoformat(timespec='seconds'),
        'url': item['url'],
        'title': item['title'],
        'published_date': item['published_date'],
        'key_fields': item['key_fields'],
        'sha256': item['sha256'],
        'status_code': item['status_code'],
        'bytes': item['bytes'],
        'content_type': item['content_type'],
        'classification': item['classification'],
        'detail': item['detail'],
        'evidence_kind': item['probe_mode'],
        'coverage_year': item.get('coverage_year'),
    }
    path = evidence_path(store_root, str(item['domain']), str(item['source']),
                         moment.date())
    write_text_atomic(json.dumps(payload, ensure_ascii=False, indent=2) + '\n', path)
    return path


def _split_values(values: Iterable[str] | None) -> set[str]:
    out: set[str] = set()
    for value in values or []:
        for part in str(value).split(','):
            part = part.strip()
            if part:
                out.add(part)
    return out


def _select_sources(config: Mapping[str, Any], domains: set[str],
                    sources: set[str]) -> tuple[list[tuple[str, Mapping[str, Any]]],
                                                list[dict[str, Any]]]:
    selected: list[tuple[str, Mapping[str, Any]]] = []
    skipped: list[dict[str, Any]] = []
    for domain in config['domains']:
        domain_id = str(domain['id'])
        if domains and domain_id not in domains:
            continue
        items = list(domain.get('sources') or [])
        if not items:
            skipped.append({'domain': domain_id, 'status': str(domain['status'])})
            continue
        if sources:
            items = [item for item in items if str(item['id']) in sources]
        items.sort(key=lambda item: int(item.get('priority') or 99))
        selected.extend((domain_id, item) for item in items)
    return selected, skipped


def _summarize(results: list[dict[str, Any]]) -> dict[str, Any]:
    counts: dict[str, int] = {}
    for item in results:
        key = str(item['classification'])
        counts[key] = counts.get(key, 0) + 1
    return {
        'probed': len(results),
        'counts': counts,
        'ok': counts.get('ok', 0),
        'source_absent': counts.get('source_absent', 0),
        'unwired': counts.get('unwired', 0),
        'failures': sum(counts.get(key, 0) for key in FAILURE_CLASSES),
        'known_broken_probed': sum(
            1 for item in results if item['source_status'] == 'known_broken'),
    }


def run_probe(config: Mapping[str, Any], *, domains: Iterable[str] | None = None,
              sources: Iterable[str] | None = None, fetcher: Fetcher | None = None,
              store_root: Path | str | None = None, record: bool = True,
              now: datetime | None = None, throttle: float | None = None,
              sleep: Callable[[float], None] | None = None,
              timeout: float = 30.0) -> dict[str, Any]:
    """跑一轮探活；``fetcher`` / ``sleep`` / ``store_root`` 可注入测试替身。"""
    validate_config(dict(config))
    wanted_domains = _split_values(domains)
    wanted_sources = _split_values(sources)
    known_domains = {str(domain['id']) for domain in config['domains']}
    unknown_domains = wanted_domains - known_domains
    if unknown_domains:
        raise ValueError(f'未登记的数据域：{sorted(unknown_domains)}')
    known_sources = {str(source['id']) for domain in config['domains']
                     for source in domain.get('sources') or []}
    unknown_sources = wanted_sources - known_sources
    if unknown_sources:
        raise ValueError(f'未登记的源：{sorted(unknown_sources)}')

    moment = now or datetime.now()
    selected, skipped = _select_sources(config, wanted_domains, wanted_sources)
    fetch = fetcher or build_fetcher(timeout)
    gap = float(config.get('default_throttle_seconds', 2.0)
                if throttle is None else throttle)
    wait = sleep or time.sleep

    results: list[dict[str, Any]] = []
    for index, (domain_id, source) in enumerate(selected):
        results.append(probe_source(domain_id, source, fetch, today=moment.date()))
        if index < len(selected) - 1:
            delay = max(gap, float((source.get('access') or {}).get('throttle_seconds') or 0))
            if delay > 0:
                wait(delay)

    recorded: list[str] = []
    if record and store_root is not None:
        for item in results:
            if item['classification'] == 'network_error':
                continue
            recorded.append(str(write_evidence(store_root, item, moment)))

    return {
        'generated_at': moment.isoformat(timespec='seconds'),
        'domains': sorted({item['domain'] for item in results}),
        'skipped': skipped,
        'recorded': recorded,
        'summary': _summarize(results),
        'results': results,
    }


def _exit_code(payload: Mapping[str, Any]) -> int:
    return 1 if int((payload.get('summary') or {}).get('failures') or 0) > 0 else 0


def _human_line(item: Mapping[str, Any]) -> str:
    tag = item['classification']
    if item['source_status'] == 'known_broken':
        tag = f'{tag}/known_broken'
    head = (f'[{tag}] {item["domain"]}/{item["source"]} '
            f'HTTP {item["status_code"]} bytes={item["bytes"]}')
    extra = f' sha={str(item["sha256"])[:12]}'
    if item.get('coverage_year'):
        extra += f' coverage={item["coverage_year"]}'
    if item.get('detail'):
        extra += f' :: {item["detail"]}'
    return head + extra


def main(argv: list[str] | None = None, *, fetcher: Fetcher | None = None) -> int:
    parser = argparse.ArgumentParser(
        description='外部数据源探活与端点自检：只归因「取不到」，不抓业务数据入库。')
    parser.add_argument('--check', action='store_true', help='只校验登记表，不联网')
    parser.add_argument('--domain', action='append',
                        help='只探测指定数据域，可重复或逗号分隔')
    parser.add_argument('--source', action='append',
                        help='只探测指定源 id，可重复或逗号分隔')
    parser.add_argument('--json', action='store_true', help='stdout 输出 JSON')
    parser.add_argument('--no-record', action='store_true',
                        help='不写 probe_evidence 证据（默认命中即存）')
    parser.add_argument('--config', type=Path, default=ROOT / DEFAULT_CONFIG_REL,
                        help='登记表路径')
    parser.add_argument('--store-root', type=Path, default=ROOT / DEFAULT_STORE_REL,
                        help='数据根目录（证据落 meta/registry/probe_evidence）')
    parser.add_argument('--timeout', type=float, default=30.0,
                        help='单请求超时（秒）')
    parser.add_argument('--throttle', type=float,
                        help='源间最小间隔（秒），缺省取登记表配置')
    args = parser.parse_args(argv)

    try:
        config = load_config(args.config)
        validate_config(config)
    except (OSError, ValueError, TypeError) as exc:
        sys.stderr.write(f'登记表错误：{exc}\n')
        return 2

    if args.check:
        covered = [d for d in config['domains'] if d['status'] == 'covered']
        total = sum(len(d.get('sources') or []) for d in covered)
        sys.stdout.write(
            f'登记表自检通过：覆盖 {len(covered)} 个域 / {total} 个源，'
            f'扩展位 {len(config["domains"]) - len(covered)} 个\n')
        return 0

    try:
        payload = run_probe(
            config, domains=args.domain, sources=args.source, fetcher=fetcher,
            store_root=args.store_root, record=not args.no_record,
            throttle=args.throttle, timeout=args.timeout)
    except (OSError, ValueError) as exc:
        sys.stderr.write(f'探测未跑通：{exc}\n')
        return 2

    if args.json:
        sys.stdout.write(json.dumps(payload, ensure_ascii=False) + '\n')
    else:
        for item in payload['results']:
            sys.stdout.write(_human_line(item) + '\n')
        summary = payload['summary']
        sys.stdout.write(
            f'汇总：探测 {summary["probed"]} 源，ok {summary["ok"]}，'
            f'源端无 {summary["source_absent"]}，未接线 {summary["unwired"]}，'
            f'失败 {summary["failures"]}\n')
    return _exit_code(payload)


if __name__ == '__main__':
    raise SystemExit(main())
