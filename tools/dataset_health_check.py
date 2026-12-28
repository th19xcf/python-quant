#!/usr/bin/env python3

r"""每日数据集体检：按契约注册表扫磁盘，输出一页可读报告。

检查项（与 ``src/data/dataset_contracts.py`` 共用同一份契约）：

1. 文件存在性 / 行数（空表即异常）；
2. schema：列集合、列序、dtype；
3. 日期列：必须存在且为 ``Date``；
4. 空值率：契约声明的关键列（日期、主键）出现任何空值即异常；
5. 新鲜度：频率与滞后窗口统一读 ``config/dataset_freshness_contract.json``；
   日更/周更/月更/季更按日期列滞后判定，按月快照（``month_end``）比「应到月末」，
   事件表按文件刷新日判停摆（声明 ``freshness_manifest`` 的表并取 manifest 构建
   时间，两者取较晚者——幂等写下「流程跑过但内容没变」不算停摆），例外台账按
   manifest 重建时间判；未登记表按最严格日更口径判定并显式告警
   ``unlabeled_freshness``；
6. 登记对账（warn，不计入退出码）：ledger 最近一次写入是否落后于磁盘、
   目录级 manifest 登记行数是否落后于磁盘实测（D-01 类滞后会自动暴露）；
   ``write_mode=standalone`` 的一次性局部重建只登记口径、不判滞后（其
   ``max_date`` 只代表被回写的那个分区）；
7. 外部缺口摘要（advisory，不计入退出码）：汇总「等外部/挂起项」六类计数
   （退市股分红待确认、官方参考价待补、A11 公司行为残留、缺除权日分组、
   2027 provisional 日历、TD-B-22 未验证覆盖率），给出与上次快照的差值；
   计数上升时提示「可能是本地可查项被误归外部」。快照沿用
   ``logs/pending_items_state.json``。

只读：不写 ``data/**``，只写 ``artifacts/dataset_health/`` 下的报告。
异常时退出码为 1，可直接挂日更收尾或 CI。

用法::

    .venv\\Scripts\\python.exe tools/dataset_health_check.py
    .venv\\Scripts\\python.exe tools/dataset_health_check.py --only quotes_stock,st_daily
    .venv\\Scripts\\python.exe tools/dataset_health_check.py --as-of 2026-11-20 --json
"""

from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import sys
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.data.dataset_contracts import (  # noqa: E402
    CONTRACTS,
    DatasetContract,
    contract_keys,
    iter_contracts,
    registration_summary,
    resolve_files,
    validate_schema,
)
from src.data.quality.extended_contracts import (  # noqa: E402
    active_exemption,
    load_exemptions,
)
from src.data.quality.freshness_contract import (  # noqa: E402
    TableFrequency,
    require_entry,
)
from src.data.quality.l0_health import _check_a11  # noqa: E402
from src.data.quality.pending_items import (  # noqa: E402
    COUNTER_LABELS,
    INFORMATIONAL_COUNTERS,
    PendingResult,
    run_pending_state_check,
)
from src.data.quality.pending_items import (  # noqa: E402
    DEFAULT_STATE_PATH as PENDING_STATE_PATH,
)

DEFAULT_ROOT = ROOT / 'data' / 'local_store'
DEFAULT_OUT_DIR = ROOT / 'artifacts' / 'dataset_health'

ERROR = 'error'
WARN = 'warn'
INFO = 'info'


def _parse_date(value: str) -> date:
    for fmt in ('%Y-%m-%d', '%Y%m%d'):
        try:
            return datetime.strptime(value[:10] if '-' in value else value, fmt).date()
        except ValueError:
            continue
    raise argparse.ArgumentTypeError(f'无法解析日期: {value}')


def _as_date(value: Any) -> date | None:
    """把 Date / datetime / ISO 字符串统一成 date（期货日期列是 String）。"""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


def _manifest_stamp(payload: dict[str, Any] | None) -> tuple[date | None, str | None]:
    """取目录 manifest 的生成时间（generated_at 优先，其次 built_at）。"""
    for key in ('generated_at', 'built_at'):
        if isinstance(payload, dict):
            parsed = _as_date(payload.get(key))
            if parsed is not None:
                return parsed, key
    return None, None


def _freshness_manifest_stamp(entry: TableFrequency, root: Path,
                              findings: list[dict[str, str]]
                              ) -> tuple[date | None, str | None]:
    """``freshness_manifest`` 声明的构建时间（快照型表并用的判活来源）。

    快照型表是「内容不变就不落盘」的幂等写：mtime 停在最后一次内容变更日，
    而 manifest 每次构建都刷新，故并取 manifest 时间才能回答「流程有没有跑」。
    声明了却读不到时显式告警，不静默退回 mtime 判活。
    """
    rel = entry.freshness_manifest
    if not rel:
        return None, None
    path = root / rel
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except OSError:
        findings.append({
            'level': WARN, 'kind': 'freshness_manifest_missing',
            'detail': f'新鲜度并用的 manifest 不存在：{rel}'})
        return None, None
    except ValueError as exc:
        findings.append({
            'level': WARN, 'kind': 'freshness_manifest_invalid',
            'detail': f'新鲜度并用的 manifest 无法解析：{rel}（{exc}）'})
        return None, None
    stamp, field = _manifest_stamp(payload)
    if stamp is None:
        findings.append({
            'level': WARN, 'kind': 'freshness_manifest_undated',
            'detail': f'新鲜度并用的 manifest 无 generated_at/built_at：{rel}'})
    return stamp, field


def _manifest_rows(payload: dict[str, Any], contract: DatasetContract) -> int | None:
    """从目录级 manifest 取本数据集的登记行数（取不到返回 None）。"""
    if contract.key.startswith('quotes_'):
        kind = contract.key.split('_', 1)[1]
        universe = payload.get('universe') or {}
        return (universe.get(kind) or {}).get('rows')
    entries = payload.get('files')
    if not isinstance(entries, list):
        return payload.get('rows')
    prefix = contract.manifest_prefix or ''
    total = 0
    hit = False
    for item in entries:
        if not isinstance(item, dict):
            continue
        path = str(item.get('path') or '').replace('\\', '/')
        if prefix and not path.startswith(prefix):
            continue
        rows = item.get('rows')
        if isinstance(rows, int):
            total += rows
            hit = True
    return total if hit else None


def _scan(files: list[Path], contract: DatasetContract) -> dict[str, Any]:
    """一次扫描拿到行数、日期边界与关键列空值数。

    走共享扫描缓存：同一文件集合的逐列空值/日期边界只算一次，
    ``quality_gate`` 里已加载过的整帧（如个股行情）可直接在内存里算完。
    """
    null_cols = [c for c in contract.non_nullable if c != contract.date_column]
    columns = [contract.date_column, *null_cols]
    from src.data.quality.scan_cache import current as _scan_cache  # noqa: PLC0415

    record = _scan_cache().scan_columns(files, columns)
    date_stats = record['cols'][contract.date_column]
    stats: dict[str, Any] = {
        'rows': record['rows'],
        'min_date': date_stats['min'],
        'max_date': date_stats['max'],
        'null_date': date_stats['nulls'],
    }
    for column in null_cols:
        stats[f'null_{column}'] = record['cols'][column]['nulls']
    return stats


def _record_null_rates(contract: DatasetContract, stats: dict[str, Any], rows: int,
                       result: dict[str, Any]) -> list[dict[str, str]]:
    """逐列记录空值率，返回空值类 ERROR finding。"""
    findings: list[dict[str, str]] = []
    for column in contract.non_nullable:
        key = 'null_date' if column == contract.date_column else f'null_{column}'
        nulls = int(stats.get(key) or 0)
        ratio = nulls / rows
        result['null_rates'][column] = round(ratio, 6)
        if nulls:
            findings.append({
                'level': ERROR, 'kind': 'nulls',
                'detail': f'{column} 空值 {nulls:,}/{rows:,}（{ratio:.2%}）'})
    return findings


def _load_manifest(contract: DatasetContract, root: Path,
                   findings: list[dict[str, str]]) -> tuple[dict[str, Any] | None, str]:
    """读目录级 manifest，返回 (payload, absent|invalid|ok)。"""
    if not contract.manifest:
        return None, 'absent'
    manifest_path = root / contract.manifest
    if not manifest_path.is_file():
        return None, 'absent'
    try:
        return json.loads(manifest_path.read_text(encoding='utf-8')), 'ok'
    # 兜底理由：manifest 损坏必须显式告警，不能被当成「未登记」静默跳过
    except (OSError, ValueError) as exc:
        findings.append({
            'level': WARN, 'kind': 'manifest_invalid',
            'detail': f'{contract.manifest} 无法解析：{exc}'})
        return None, 'invalid'


def _due_month_end(today: date, grace_days: int) -> date:
    """最近应到月末：月末后过 ``grace_days`` 天才把该月计入「应到」。

    例：观察日 2026-12-06、宽限 3 天 -> 应到 2026-11-30；观察日 2027-01-02
    仍在宽限内 -> 应到 2026-11-30；2027-01-04 -> 应到 2026-12-31。
    """
    reference = today - timedelta(days=grace_days)
    return reference.replace(day=1) - timedelta(days=1)


def _file_refresh_date(files: list[Path]) -> date | None:
    """表文件最近刷新日（事件表按它判流程是否停摆）。"""
    dates: list[date] = []
    for path in files:
        try:
            dates.append(datetime.fromtimestamp(path.stat().st_mtime).date())
        except OSError:
            continue
    return max(dates) if dates else None


def _judge_type(entry: TableFrequency) -> str | None:
    """判定类型：派生/重建型按内容末日对比，快照型按文件刷新日判活。"""
    if entry.freshness_rule == 'content_ref':
        return 'derived'
    if entry.freshness_rule == 'event_refresh':
        return 'snapshot'
    return None


class ReferenceResolver:
    """按契约解析「数据集[.列]」的日期最大值，带缓存避免重复扫描。"""

    def __init__(self, root: Path, contracts: list[DatasetContract]) -> None:
        self.root = root
        self._by_key = {contract.key: contract for contract in contracts}
        self._cache: dict[tuple[str, str], date | None] = {}

    def seed(self, key: str, column: str, value: date | None) -> None:
        self._cache[(key, column)] = value

    def max_of(self, spec: str | None) -> date | None:
        if not spec:
            return None
        key, _, column = spec.partition('.')
        contract = self._by_key.get(key)
        if contract is None:
            return None
        column = column or contract.date_column
        if (key, column) in self._cache:
            return self._cache[(key, column)]
        value: date | None = None
        files = _contract_files(contract, self.root)
        if files:
            from src.data.quality.scan_cache import current as _scan_cache  # noqa: PLC0415

            def factory() -> date | None:
                frame = pl.scan_parquet([str(p) for p in files]) \
                    .select(pl.col(column).max()).collect()
                return _as_date(frame.row(0, named=False)[0])

            # 兜底理由：参考源取不到时必须落成 freshness_unknown，不能中断体检
            try:
                cache = _scan_cache()
                value = cache.compute('ref_max', cache.signature(files), factory,
                                      extra=(column,))
            except (OSError, pl.exceptions.PolarsError):
                value = None
        self._cache[(key, column)] = value
        return value


def _content_endpoint(contract: DatasetContract, entry: TableFrequency,
                      max_date: date | None,
                      resolver: ReferenceResolver | None) -> date | None:
    """派生表的内容末日：优先 content_ref，其次 content_column，缺省日期列 max。"""
    if entry.content_ref:
        return resolver.max_of(entry.content_ref) if resolver else None
    if entry.content_column and resolver:
        return resolver.max_of(f'{contract.key}.{entry.content_column}')
    return max_date


def _load_member_state(path: Path) -> dict[str, Any]:
    """读取上次快照成员状态；损坏或缺失时按首次基线处理。"""
    if not path.is_file():
        return {}
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    # 兜底理由：状态文件损坏只影响『变化 vs 基线』，不得中断体检
    except (OSError, ValueError):
        return {}
    return payload if isinstance(payload, dict) else {}


def _contract_files(contract: DatasetContract, root: Path) -> list[Path]:
    """契约文件清单：同一轮里按 (数据集, 根) 复用 glob 结果。"""
    from src.data.quality.scan_cache import current as _scan_cache  # noqa: PLC0415

    return list(_scan_cache().files(
        ('contract_files', contract.key, str(root)),
        lambda: resolve_files(contract, root)))


def _member_signature(files: list[Path]) -> tuple[str, int] | None:
    """快照成员签名（成员集合哈希, 成员数）；无 ts_code 时退化为总行数。"""
    from src.data.quality.scan_cache import current as _scan_cache  # noqa: PLC0415

    def factory() -> tuple[str, int] | None:
        try:
            frame = pl.scan_parquet([str(p) for p in files]).select(
                'ts_code').collect() if files else None
        # 兜底理由：成员列读取失败只影响观测，不影响新鲜度主判定
        except (OSError, pl.exceptions.PolarsError):
            frame = None
        if frame is not None and 'ts_code' in frame.columns:
            codes = sorted({str(c) for c in frame['ts_code'].to_list() if c is not None})
            digest = hashlib.sha256('\n'.join(codes).encode('utf-8')).hexdigest()[:16]
            return digest, len(codes)
        try:
            rows = pl.scan_parquet([str(p) for p in files]).select(pl.len()).collect().row(0)[0]
        # 兜底理由：同上，观测失败不阻断主流程
        except (OSError, pl.exceptions.PolarsError):
            return None
        digest = hashlib.sha256(str(rows).encode('utf-8')).hexdigest()[:16]
        return digest, int(rows)

    cache = _scan_cache()
    return cache.compute('member_signature', cache.signature(files), factory)


def _observe_members(key: str, signature: tuple[str, int] | None,
                     state: dict[str, Any] | None, today: date) -> dict[str, Any] | None:
    """快照成员变化观测：与上次快照比对，记录变化与静止天数。"""
    if signature is None:
        return None
    digest, members = signature
    observation: dict[str, Any] = {'members': members, 'signature': digest}
    if state is None:
        observation.update(change='unobserved', last_changed=None, static_days=None)
        return observation
    previous = state.get(key)
    if not previous:
        observation.update(change='baseline', last_changed=today.isoformat(), static_days=0)
        state[key] = {'signature': digest, 'members': members,
                      'last_changed': today.isoformat()}
        return observation
    if previous.get('signature') != digest:
        observation.update(change='changed', last_changed=today.isoformat(), static_days=0)
        state[key] = {'signature': digest, 'members': members,
                      'last_changed': today.isoformat()}
        return observation
    last = _as_date(previous.get('last_changed')) or today
    observation.update(change='unchanged', last_changed=last.isoformat(),
                       static_days=(today - last).days)
    state[key] = {'signature': digest, 'members': members,
                  'last_changed': last.isoformat()}
    return observation


def _lag_exemption(entry: TableFrequency, today: date,
                   exemptions: dict[str, dict[str, Any]] | None
                   ) -> dict[str, Any] | None:
    """按契约 key 读取既有豁免登记；仅放行 ``max_lag`` 类阻塞，过期/未登记返回 None。"""
    if not entry.exemption_key or not exemptions:
        return None
    item = active_exemption(entry.exemption_key, exemptions, today)
    if item is None:
        return None
    if 'max_lag' not in list(item.get('blockers') or []):
        return None
    return item


def _check_content_ref_freshness(entry: TableFrequency, content: date | None,
                                 reference_max: date | None, today: date,
                                 result: dict[str, Any],
                                 findings: list[dict[str, str]],
                                 exemptions: dict[str, dict[str, Any]] | None) -> None:
    """``content_ref`` 口径：内容末日 vs 参考源末日；有效豁免期内只报豁免。"""
    result['content_max'] = content.isoformat() if content else None
    result['reference_max'] = reference_max.isoformat() if reference_max else None
    result['freshness_basis'] = entry.content_ref or entry.content_column or 'max_date'
    result['freshness_date'] = content.isoformat() if content else None
    if content is None or reference_max is None:
        findings.append({
            'level': WARN, 'kind': 'freshness_unknown',
            'detail': (f'派生表按参考源 {entry.reference_ref} 判定，但'
                      f'内容末日={content}、参考源末日={reference_max} 取不全')})
        return
    lag = max(0, (reference_max - content).days)
    result['lag_days'] = lag
    exemption = _lag_exemption(entry, today, exemptions)
    if exemption is not None:
        # 已登记豁免且未过期：只报豁免，不按 stale/freshness_lag 告警；
        # 到期后 _lag_exemption 返回 None，自动恢复原有阈值判定。
        result['exemption'] = {
            'gap_id': exemption.get('gap_id'),
            'reason': exemption.get('reason'),
            'review_by': exemption.get('review_by'),
        }
        findings.append({
            'level': INFO, 'kind': 'freshness_exempted',
            'detail': (f'内容末日={content} 落后参考源 {entry.reference_ref}'
                      f'={reference_max} 共 {lag} 自然日；命中已登记豁免 '
                      f'{exemption.get("gap_id")}（到期 '
                      f'{exemption.get("review_by") or "—"}）：{exemption.get("reason")}')})
        return
    if entry.max_lag_days is not None and lag > entry.max_lag_days:
        findings.append({
            'level': ERROR, 'kind': 'stale',
            'detail': (f'内容末日={content} 落后参考源 {entry.reference_ref}'
                      f'={reference_max} 共 {lag} 自然日'
                      f'（阈值 {entry.max_lag_days}，判定类型 派生/内容对比）')})
    elif entry.warn_lag_days is not None and lag > entry.warn_lag_days:
        findings.append({
            'level': WARN, 'kind': 'freshness_lag',
            'detail': (f'内容末日={content} 落后参考源 {entry.reference_ref}'
                      f'={reference_max} 共 {lag} 自然日'
                      f'（告警阈值 {entry.warn_lag_days}，上限 {entry.max_lag_days}）')})


def _check_freshness(contract: DatasetContract, entry: TableFrequency,
                     payload: dict[str, Any] | None, max_date: date | None,
                     refresh_date: date | None, today: date, result: dict[str, Any],
                     findings: list[dict[str, str]], *,
                     content_max: date | None = None,
                     reference_max: date | None = None,
                     refresh_stamp: date | None = None,
                     refresh_stamp_basis: str | None = None,
                     exemptions: dict[str, dict[str, Any]] | None = None) -> None:
    """按表级频率契约判定新鲜度。

    ``content_ref``：派生/重建型表按「内容末日 vs 参考源末日」判，滞后按参考源
    计算，避免把源端本就稀疏、或内容合法停在旧日的表误判为失鲜；
    ``event_refresh``：快照型表按文件刷新日判活（成员变化观测在 ``check_dataset``
    内另行记录）；声明了 ``freshness_manifest`` 时并取其构建时间，两者取较晚者，
    表达「流程有没有跑过」而不是「内容有没有变过」；其余规则沿用日期列 /
    manifest 生成时间。
    """
    judge = _judge_type(entry)
    result['judge_type'] = judge
    if entry.freshness_rule == 'content_ref':
        content = content_max if content_max is not None else max_date
        _check_content_ref_freshness(entry, content, reference_max, today,
                                     result, findings, exemptions)
        return
    freshness_date = max_date
    freshness_basis = 'max_date'
    if entry.freshness_source == 'manifest_generated_at':
        stamp, field = _manifest_stamp(payload)
        if stamp is None:
            findings.append({
                'level': WARN, 'kind': 'freshness_unknown',
                'detail': f'新鲜度按 {contract.manifest} 生成时间判定，'
                          '但取不到 generated_at/built_at'})
            freshness_date = None
        else:
            freshness_date = stamp
            freshness_basis = f'manifest.{field}'
    elif entry.freshness_source == 'file_mtime':
        # 快照型表是幂等写：内容不变就不落盘，mtime 停在上次内容变更日。
        # 声明了 freshness_manifest 时并取其构建时间，取较晚者判活——流水线跑过
        # 但内容没变，不算停摆；manifest 也查不到时才算无可判据。
        if refresh_stamp is not None and (refresh_date is None or refresh_stamp > refresh_date):
            freshness_date = refresh_stamp
            freshness_basis = refresh_stamp_basis or 'manifest'
            result['reference_max'] = refresh_stamp.isoformat()
        elif refresh_date is None:
            findings.append({
                'level': WARN, 'kind': 'freshness_unknown',
                'detail': '新鲜度按文件刷新日判定，但取不到文件 mtime'})
            freshness_date = None
        else:
            freshness_date = refresh_date
            freshness_basis = 'file_mtime'
            result['reference_max'] = refresh_date.isoformat()
        if refresh_date is not None:
            result['file_refresh_date'] = refresh_date.isoformat()
    result['freshness_date'] = freshness_date.isoformat() if freshness_date else None
    result['freshness_basis'] = freshness_basis
    if freshness_date is None:
        return
    if entry.freshness_rule == 'month_end':
        due = _due_month_end(today, entry.grace_days)
        result['freshness_due'] = due.isoformat()
        # 按月生成的表只比「是否覆盖应到月份」：月末未到不报，缺一整月才报。
        if (freshness_date.year, freshness_date.month) >= (due.year, due.month):
            result['lag_days'] = 0
            return
        lag = (today - freshness_date).days
        result['lag_days'] = lag
        findings.append({
            'level': ERROR, 'kind': 'stale',
            'detail': f'{freshness_basis}={freshness_date} 缺 {due:%Y-%m} 月末快照'
                      f'（应到 {due}，已落后 {lag} 自然日）'})
        return
    if entry.max_lag_days is not None:
        lag = (today - freshness_date).days
        result['lag_days'] = lag
        if lag > entry.max_lag_days:
            findings.append({
                'level': ERROR, 'kind': 'stale',
                'detail': f'{freshness_basis}={freshness_date} 滞后 {lag} 自然日'
                          f'（阈值 {entry.max_lag_days}，频率 {entry.frequency}）'})
        elif judge == 'snapshot' and entry.warn_lag_days is not None \
                and lag > entry.warn_lag_days:
            findings.append({
                'level': WARN, 'kind': 'freshness_lag',
                'detail': f'{freshness_basis}={freshness_date} 滞后 {lag} 自然日'
                          f'（告警阈值 {entry.warn_lag_days}，上限 {entry.max_lag_days}）'})


def _apply_freshness(contract: DatasetContract, entry: TableFrequency,
                     files: list[Path], max_date: date | None,
                     payload: dict[str, Any] | None,
                     resolver: ReferenceResolver | None,
                     member_state: dict[str, Any] | None, today: date,
                     result: dict[str, Any], findings: list[dict[str, str]], *,
                     refresh_stamp: date | None = None,
                     refresh_stamp_basis: str | None = None,
                     exemptions: dict[str, dict[str, Any]] | None = None) -> None:
    """解析内容/参考源末日，交给 ``_check_freshness``，并记录快照成员变化。"""
    if resolver is not None:
        resolver.seed(contract.key, contract.date_column, max_date)
    content_max = None
    reference_max = None
    if entry.freshness_rule == 'content_ref':
        content_max = _content_endpoint(contract, entry, max_date, resolver)
        if entry.reference_ref == '@month_end':
            reference_max = _due_month_end(today, entry.grace_days)
        elif resolver is not None:
            reference_max = resolver.max_of(entry.reference_ref)
    _check_freshness(contract, entry, payload, max_date, _file_refresh_date(files),
                     today, result, findings,
                     content_max=content_max, reference_max=reference_max,
                     refresh_stamp=refresh_stamp,
                     refresh_stamp_basis=refresh_stamp_basis,
                     exemptions=exemptions)
    if entry.freshness_rule == 'event_refresh':
        result['member_observation'] = _observe_members(
            contract.key, _member_signature(files), member_state, today)


def check_dataset(contract: DatasetContract, root: Path, today: date,
                  ledger: dict[str, Any], *,
                  resolver: ReferenceResolver | None = None,
                  member_state: dict[str, Any] | None = None,
                  exemptions: dict[str, dict[str, Any]] | None = None) -> dict[str, Any]:
    findings: list[dict[str, str]] = []
    entry = require_entry(contract.key)
    if exemptions is None:
        exemptions = load_exemptions()
    if not entry.labeled:
        findings.append({
            'level': WARN, 'kind': 'unlabeled_freshness',
            'detail': (f'未在表级频率契约登记（{contract.key}），'
                       f'按最严格口径 daily/{entry.max_lag_days} 天判定')})
    files = _contract_files(contract, root)
    result: dict[str, Any] = {
        'key': contract.key,
        'label': contract.label,
        'category': contract.category,
        'partition': contract.partition,
        'path_pattern': contract.pattern,
        'files': len(files),
        'rows': None,
        'min_date': None,
        'max_date': None,
        'lag_days': None,
        'frequency': entry.frequency,
        'freshness_rule': entry.freshness_rule,
        'judge_type': _judge_type(entry),
        'content_max': None,
        'reference_max': None,
        'reference_ref': entry.reference_ref,
        'member_observation': None,
        'date_column': contract.date_column,
        'null_rates': {},
        'findings': findings,
    }
    if not files:
        findings.append({'level': ERROR, 'kind': 'missing',
                         'detail': f'未找到任何文件：{contract.pattern}'})
        result['status'] = 'missing'
        return result

    try:
        validate_schema(contract, pl.read_parquet_schema(files[0]))
    # 兜底理由：schema 读不出或契约不符都要落成体检项，而不是让整轮中断
    except Exception as exc:  # noqa: BLE001
        findings.append({'level': ERROR, 'kind': 'schema', 'detail': f'{files[0].name}: {exc}'})

    try:
        stats = _scan(files, contract)
    # 兜底理由：单数据集读失败不能让其余数据集失去体检结果
    except Exception as exc:  # noqa: BLE001
        findings.append({'level': ERROR, 'kind': 'scan', 'detail': f'扫描失败: {exc}'})
        result['status'] = 'error'
        return result

    rows = int(stats['rows'])
    min_date = _as_date(stats['min_date'])
    max_date = _as_date(stats['max_date'])
    result['rows'] = rows
    result['min_date'] = min_date.isoformat() if min_date else None
    result['max_date'] = max_date.isoformat() if max_date else None
    if rows == 0:
        findings.append({'level': ERROR, 'kind': 'empty', 'detail': '全表 0 行'})

    if rows:
        findings.extend(_record_null_rates(contract, stats, rows, result))

    payload, manifest_state = _load_manifest(contract, root, findings)
    refresh_stamp, refresh_stamp_basis = _freshness_manifest_stamp(entry, root, findings)
    _apply_freshness(contract, entry, files, max_date, payload, resolver,
                     member_state, today, result, findings,
                     refresh_stamp=refresh_stamp,
                     refresh_stamp_basis=(f'manifest.{refresh_stamp_basis}'
                                          if refresh_stamp_basis else None),
                     exemptions=exemptions)

    ledger_entry = (ledger.get('datasets') or {}).get(contract.key) or {}
    last_write = ledger_entry.get('last_write') or {}
    result['ledger_max_date'] = last_write.get('max_date')
    result['ledger_write_mode'] = last_write.get('write_mode')
    if not last_write:
        findings.append({'level': WARN, 'kind': 'unregistered',
                         'detail': 'ledger 无写入登记（尚未走受控写入或为历史数据）'})
    elif last_write.get('write_mode') == 'standalone':
        # ``standalone`` 是登记在案的一次性局部重建（只回写某个月分区），其
        # ``max_date`` 只代表那个分区，不构成整表覆盖度，拿来和磁盘全表末日比
        # 必然长期告警（limit_daily 停在 2019-12-31 即此类）。整表停摆由上面的
        # 新鲜度判定负责，这里只登记口径、不判滞后。
        result['ledger_lag_basis'] = 'standalone_skipped'
    elif last_write.get('max_date') and result['max_date'] \
            and str(last_write['max_date']) < str(result['max_date']):
        findings.append({
            'level': WARN, 'kind': 'ledger_lag',
            'detail': f'ledger max_date={last_write["max_date"]} < 磁盘 {result["max_date"]}'})

    if contract.manifest:
        if manifest_state == 'ok' and payload is not None:
            declared = _manifest_rows(payload, contract)
            result['manifest_rows'] = declared
            if declared is not None and rows and declared != rows:
                findings.append({
                    'level': WARN, 'kind': 'manifest_lag',
                    'detail': f'{contract.manifest} 登记 {declared:,} 行，磁盘实测 {rows:,} 行'
                              f'（差 {rows - declared:+,}）'})
        elif manifest_state == 'absent':
            findings.append({'level': WARN, 'kind': 'manifest_missing',
                             'detail': f'缺少目录级 manifest：{contract.manifest}'})

    errors = [f for f in findings if f['level'] == ERROR]
    warnings = [f for f in findings if f['level'] == WARN]
    result['status'] = 'error' if errors else ('warn' if warnings else 'ok')
    return result


def _fmt_int(value: Any) -> str:
    return f'{value:,}' if isinstance(value, int) else '—'


def _conclusion(result: dict[str, Any]) -> str:
    kinds = {f['kind'] for f in result.get('findings', [])}
    if result.get('status') == 'missing':
        return '缺文件'
    if 'stale' in kinds:
        return '失鲜'
    if 'freshness_lag' in kinds:
        return '滞后'
    if 'freshness_unknown' in kinds:
        return '未知'
    return 'ok'


def freshness_ranking(results: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """抽取 22 张事件/派生表的滞后排行（派生按内容末日，快照按文件刷新日）。"""
    rows: list[dict[str, Any]] = []
    for result in results:
        judge = result.get('judge_type')
        if judge not in ('derived', 'snapshot'):
            continue
        rows.append({
            'key': result['key'],
            'label': result.get('label', ''),
            'judge_type': judge,
            'judge_label': '派生/内容对比' if judge == 'derived' else '快照/文件刷新',
            'content_max': result.get('content_max'),
            'reference_max': result.get('reference_max'),
            'lag_days': result.get('lag_days'),
            'conclusion': _conclusion(result),
            'member_observation': result.get('member_observation'),
        })
    rows.sort(key=lambda r: (r['lag_days'] is None, -(r['lag_days'] or 0), r['key']))
    return rows


def render_freshness_ranking(rows: list[dict[str, Any]], today: date) -> str:
    lines = [
        f'## 事件/派生表滞后排行（{today.isoformat()}，{len(rows)} 张）',
        '',
        '- 派生表：滞后 = 参考源末日 − 内容末日；快照表：内容末日一列留空，按文件刷新日判活',
        '- 结论口径：`ok`（≤告警阈值）/`滞后`（告警阈值~上限）/`失鲜`（>上限）',
        '',
        '| # | 表名 | 判定类型 | 内容末日 | 参考源末日 | 滞后(天) | 结论 |',
        '|---:|---|---|---|---|---:|---|',
    ]
    for idx, row in enumerate(rows, 1):
        lag = row['lag_days'] if row['lag_days'] is not None else '—'
        lines.append(
            f'| {idx} | {row["key"]} | {row["judge_label"]} '
            f'| {row["content_max"] or "—"} | {row["reference_max"] or "—"} '
            f'| {lag} | {row["conclusion"]} |')
    return '\n'.join(lines) + '\n'


def render_markdown(results: list[dict[str, Any]], today: date,
                    ledger_updated: str | None,
                    pending: PendingResult | None = None) -> str:
    datasets = [r for r in results if not r.get('pseudo')]
    errors = sum(r['status'] == 'error' for r in datasets)
    warns = sum(r['status'] == 'warn' for r in datasets)
    lines = [
        f'# 数据集体检报告 {today.isoformat()}',
        '',
        f'- 覆盖数据集：{len(datasets)}（数据集按契约注册表 CONTRACTS 计，共 {len(CONTRACTS)} 张；'
        f'`code_suffix`（号段-后缀一致性）是只读检查项，不是数据集，不计入）'
        f'；异常 {errors}；仅告警 {warns}；健康 {len(datasets) - errors - warns}',
        f'- 自动登记 ledger 最近更新：{ledger_updated or "（无）"}',
        '- 口径：行数与日期边界按磁盘实测（扫描 parquet），不使用任何人工登记值',
        '- 频率与滞后规则来自 `config/dataset_freshness_contract.json`；'
        '未登记表按日更 5 天最严格口径并显式告警',
        '',
        '| 数据集 | 文件 | 行数 | 频率 | 判定规则 | 日期列 | min_date | max_date '
        '| 滞后(天) | 状态 |',
        '|---|---:|---:|---|---|---|---|---|---:|---|',
    ]
    for r in results:
        lines.append(
            f'| {r["key"]}（{r["label"]}） | {_fmt_int(r["files"])} | {_fmt_int(r["rows"])} '
            f'| {r.get("frequency") or "—"} | {r.get("freshness_rule") or "—"} '
            f'| {r["date_column"]} | {r["min_date"] or "—"} | {r["max_date"] or "—"} '
            f'| {r["lag_days"] if r["lag_days"] is not None else "—"} | {r["status"]} |')
    details = [(r, f) for r in results for f in r['findings']]
    if details:
        lines += ['', '## 异常与告警明细', '']
        for r, f in details:
            lines.append(f'- [{f["level"]}] {r["key"]} · {f["kind"]}：{f["detail"]}')
    ranking = freshness_ranking(results)
    if ranking:
        lines += ['', render_freshness_ranking(ranking, today).rstrip()]
    if pending is not None:
        lines += ['', '## 外部缺口摘要（等外部/挂起项）', '',
                  f'- 结论：{pending.status}；{pending.detail}',
                  f'- 快照：`{pending.state_path}`（任一计数变化或标记解除只告警一次）',
                  '- 口径：每类给当前计数、与上次快照的差值；计数上升标记为'
                  '「本地可查」疑点，先本地复核再判挂起',
                  '',
                  '| 类别 | 当前值 | 与上次快照 | 判定 |',
                  '|---|---:|---:|---|']
        for key, value in pending.counts.items():
            if key in INFORMATIONAL_COUNTERS:
                flag = '—'
            elif key in {c.item for c in pending.changes}:
                flag = '变化告警'
            else:
                flag = '稳定'
            lines.append(
                f'| {COUNTER_LABELS.get(key, key)}（{key}） '
                f'| {value if value is not None else "—"} '
                f'| {pending.diff(key)} | {flag} |')
        if pending.changes:
            lines += ['', '### 本次变化', '']
            for change in pending.changes:
                lines.append(f'- {change.line()}')
        if pending.anomalies:
            lines += ['', '### 异常上升（可能是本地可查项）', '']
            for text in pending.anomalies:
                lines.append(f'- [WARN] {text}')
    return '\n'.join(lines) + '\n'


def _print_baseline_reclaim() -> None:
    """把 ruff / mypy 基线的可回收检测接到体检告警（只提示，不改退出码）。"""
    for label, script in (('ruff', 'ruff_blind_except_check.py'),
                          ('mypy', 'mypy_ratchet.py')):
        cmd = [sys.executable, str(ROOT / 'tools' / script), '--reclaim']
        try:
            proc = subprocess.run(
                cmd, cwd=str(ROOT), capture_output=True, text=True,
                encoding='utf-8', errors='replace')
        except (OSError, subprocess.SubprocessError) as exc:
            print(f'[体检] 基线可回收检测（{label}）跳过：{exc}')
            continue
        lines = [line for line in (proc.stdout or '').splitlines() if line.strip()]
        for line in lines:
            print(f'[体检] {line}')
        if not lines and proc.returncode != 0:
            tail = (proc.stderr or '').strip().splitlines()[-1:]
            print(f'[体检] 基线可回收检测（{label}）未跑通：'
                  f'{tail[0][:200] if tail else "无输出"}')


def _print_adj_dependency(root: Path) -> None:
    """复权因子版本与下游产物记录对不上时提示需重跑（只提示，不改退出码）。"""
    from src.data.adj_factor_dependency import stale_products  # noqa: PLC0415

    if not (root / 'factors' / 'stock_adj_factor.parquet').is_file():
        return
    issues = stale_products(root)
    if not issues:
        print('[体检] 复权因子依赖一致：breadth_daily / breadth_ma_daily 记录版本与当前一致')
        return
    for item in issues:
        if item['state'] == 'stale':
            detail = f'记录 {item["recorded"]} != 当前 {item["current"]}，需重跑'
        else:
            detail = '未记录因子版本，建议重跑以写入指纹'
        print(f'[体检] 下游产物需重跑：{item["product"]}（{item["state"]}，{detail}）')


def _code_suffix_entry(root: Path) -> dict[str, Any]:
    """号段-后缀一致性（92→BJ / 900→SH / 43,83,87→BJ|NQ）只读体检项。"""
    from src.data.quality.code_suffix import scan_store  # noqa: PLC0415

    scan = scan_store(root)
    findings: list[dict[str, str]] = []
    for item in scan['violations']:
        findings.append({
            'level': ERROR, 'kind': 'bse_suffix',
            'detail': (f"{item['path']}:{item['column']} 号段与后缀不匹配 "
                       f"{item['count']} 个，样例 {', '.join(item['codes'][:5])}"),
        })
    return {
        'key': 'code_suffix', 'label': '号段-后缀一致性',
        'pseudo': True,
        'files': scan['checked_files'], 'rows': 0,
        'frequency': None, 'freshness_rule': None, 'date_column': 'ts_code',
        'min_date': None, 'max_date': None, 'lag_days': None,
        'status': 'error' if findings else 'ok',
        'findings': findings,
    }


def _self_consistency_entry(root: Path, out_dir: Path,
                            today: date) -> dict[str, Any]:
    """数值自洽性规则集（advisory）：只写报告，不参与退出码。"""
    from src.data.quality.self_consistency import (  # noqa: PLC0415
        render_markdown,
        run_rules,
        summary_line,
    )

    try:
        results = run_rules(root, today)
        text = render_markdown(results, today)
        out_dir.mkdir(parents=True, exist_ok=True)
        path = out_dir / f'数值自洽体检报告_{today.isoformat()}.md'
        path.write_text(text, encoding='utf-8')
        (out_dir / '数值自洽体检报告_最新.md').write_text(text, encoding='utf-8')
        return {
            'summary': summary_line(results),
            'report': str(path),
            'results': [item.as_dict() for item in results],
        }
    # 兜底理由：自洽规则是 advisory，任何失败都不得阻断既有体检与日更
    except (OSError, ValueError, KeyError, TypeError, RuntimeError,
            pl.exceptions.PolarsError) as exc:
        return {
            'summary': f'数值自洽性：执行失败（{exc}）',
            'error': str(exc),
            'results': [],
        }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog='python tools/dataset_health_check.py',
        description='按数据集契约做每日只读体检（不写 data/**）')
    parser.add_argument('--root', type=Path, default=DEFAULT_ROOT,
                        help='列存根目录，默认 data/local_store')
    parser.add_argument('--as-of', type=_parse_date, default=None,
                        help='观察日（默认系统当天，用于新鲜度判定）')
    parser.add_argument('--only', default=None,
                        help='只查指定数据集，逗号分隔（如 quotes_stock,st_daily）')
    parser.add_argument('--out-dir', type=Path, default=DEFAULT_OUT_DIR,
                        help='报告输出目录，默认 artifacts/dataset_health')
    parser.add_argument('--json', action='store_true', help='同时以 JSON 输出报告')
    parser.add_argument('--pending-state', type=Path, default=PENDING_STATE_PATH,
                        help='待证/挂起项计数快照路径，默认 logs/pending_items_state.json')
    args = parser.parse_args(argv)

    today = args.as_of or date.today()
    keys = [k.strip() for k in args.only.split(',') if k.strip()] if args.only else None
    if keys:
        unknown = [k for k in keys if k not in contract_keys()]
        if unknown:
            print(f'未注册的数据集：{unknown}；可用：{contract_keys()}', file=sys.stderr)
            return 2
    contracts = iter_contracts(keys)
    ledger = registration_summary(args.root)
    member_state_path = args.out_dir / 'member_state.json'
    member_state = _load_member_state(member_state_path)
    resolver = ReferenceResolver(args.root, iter_contracts())

    results = [check_dataset(c, args.root, today, ledger, resolver=resolver,
                             member_state=member_state) for c in contracts]
    results.append(_code_suffix_entry(args.root))
    self_consistency = _self_consistency_entry(args.root, args.out_dir, today)
    print(f'[体检] {self_consistency["summary"]}')
    for item in self_consistency['results']:
        print(f'  {item["key"]}：命中 {item["hits"]} 行/{item["codes"]} 只，'
              f'{item["elapsed_ms"]} ms（{item["status"]}）')
    datasets = [r for r in results if not r.get('pseudo')]
    pseudo = [r for r in results if r.get('pseudo')]
    errors = sum(r['status'] == 'error' for r in datasets)
    warns = sum(r['status'] == 'warn' for r in datasets)
    pseudo_errors = sum(r['status'] == 'error' for r in pseudo)

    # 待证/挂起项只统计计数：A11 复用 l0-health 的同一判据，不另建口径。
    a11_item = _check_a11(args.root, args.out_dir / 'pending_items')
    pending = run_pending_state_check(
        args.root, a11_item.violations, today,
        state_path=args.pending_state, out_dir=args.out_dir)
    print(f'[体检] 外部缺口摘要：{pending.status}；{pending.detail}')
    for line in pending.warning_lines():
        print(f'  {line}')

    print(f'[体检] {today.isoformat()} 覆盖 {len(datasets)} 个数据集'
          f'（数据集按契约注册表 CONTRACTS 计，共 {len(CONTRACTS)} 张；'
          f'code_suffix 号段-后缀一致性为只读检查项，不是数据集，不计入）：'
          f'异常 {errors} / 告警 {warns} / 健康 {len(datasets) - errors - warns}')
    for r in results:
        flag = '' if r['status'] == 'ok' else f' <- {r["status"]}'
        print(f'  {r["key"]:<20} files={_fmt_int(r["files"]):>7} rows={_fmt_int(r["rows"]):>12} '
              f'freq={r.get("frequency") or "—":<9} max_date={r["max_date"] or "—":<10} '
              f'lag={r["lag_days"]}{flag}')
        for finding in r['findings']:
            print(f'      [{finding["level"]}] {finding["kind"]}: {finding["detail"]}')

    args.out_dir.mkdir(parents=True, exist_ok=True)
    ranking = freshness_ranking(results)
    report = {
        'as_of': today.isoformat(),
        'generated_at': datetime.now().isoformat(timespec='seconds'),
        'summary': {'datasets': len(datasets), 'contracts': len(CONTRACTS),
                    'error': errors, 'warn': warns,
                    'ok': len(datasets) - errors - warns,
                    'pseudo_checks': [{'key': r['key'], 'status': r['status']}
                                      for r in pseudo]},
        'ledger_updated_at': ledger.get('updated_at'),
        'pending_items': pending.as_dict(),
        'self_consistency': self_consistency,
        'freshness_ranking': ranking,
        'results': results,
    }
    md_path = args.out_dir / f'数据集体检报告_{today.isoformat()}.md'
    md_path.write_text(
        render_markdown(results, today, ledger.get('updated_at'), pending),
        encoding='utf-8')
    ranking_path = args.out_dir / f'事件派生表滞后排行_{today.isoformat()}.md'
    ranking_path.write_text(
        render_freshness_ranking(ranking, today), encoding='utf-8')
    member_state_path.write_text(
        json.dumps(member_state, ensure_ascii=False, indent=2), encoding='utf-8')
    if args.json:
        json_path = args.out_dir / f'{today.isoformat()}.json'
        json_path.write_text(
            json.dumps(report, ensure_ascii=False, indent=2), encoding='utf-8')
    latest = args.out_dir / 'latest.md'
    latest.write_text(md_path.read_text(encoding='utf-8'), encoding='utf-8')
    with md_path.open('a', encoding='utf-8') as handle:
        handle.write('\n## 数值自洽性（advisory，不阻断退出码）\n\n')
        handle.write(f'- {self_consistency["summary"]}\n')
        for item in self_consistency['results']:
            handle.write(
                f'- {item["key"]}（{item["title"]}）：{item["status"]}，'
                f'命中 {item["hits"]} 行/{item["codes"]} 只，'
                f'{item["elapsed_ms"]} ms\n')
        if self_consistency.get('report'):
            handle.write(f'- 独立报告：`{self_consistency["report"]}`\n')
    latest.write_text(md_path.read_text(encoding='utf-8'), encoding='utf-8')
    print(f'[体检] 报告：{md_path}')
    from src.data.dataset_contracts import unregistered_writers  # noqa: PLC0415

    unregistered = unregistered_writers()
    if unregistered:
        print(f'[体检] 未登记写数据脚本 {len(unregistered)} 个'
              f'（tools/ 下写数据但不在步骤清单）：' + '、'.join(unregistered))
    from src.data.raw_write_scan import scan_raw_writes  # noqa: PLC0415

    raw = scan_raw_writes()
    flag = '告警：新增裸写' if raw['new_writes'] else '未超基线'
    print(f'[体检] 数据集裸写 tools {raw["tools_files"]} 文件/{raw["tools_calls"]} 处，'
          f'src {raw["src_files"]} 文件/{raw["src_calls"]} 处；'
          f'已豁免 {raw["exempt_calls"]} 处；'
          f'清单口径 {raw["doc_scope_calls"]} 处 vs 基线 {raw["baseline"]}，'
          f'差 {raw["delta"]:+d}，{flag}')
    from src.data.quality.fund_price_basis import registry_consistency  # noqa: PLC0415

    pseudo_issues = registry_consistency(args.root)
    if pseudo_issues:
        print('[体检] 基金伪数据台账告警：' + '；'.join(pseudo_issues))
    else:
        print('[体检] 基金伪数据台账一致：段数/行数合计/每基金段数上限均通过')
    _print_adj_dependency(args.root)
    _print_baseline_reclaim()
    return 1 if errors or pseudo_errors or unregistered or pseudo_issues else 0


if __name__ == '__main__':
    raise SystemExit(main())
