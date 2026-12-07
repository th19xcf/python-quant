#!/usr/bin/env python3

r"""每日数据集体检：按契约注册表扫磁盘，输出一页可读报告。

检查项（与 ``src/data/dataset_contracts.py`` 共用同一份契约）：

1. 文件存在性 / 行数（空表即异常）；
2. schema：列集合、列序、dtype；
3. 日期列：必须存在且为 ``Date``；
4. 空值率：契约声明的关键列（日期、主键）出现任何空值即异常；
5. 新鲜度：频率与滞后窗口统一读 ``config/dataset_freshness_contract.json``；
   日更/周更/月更/季更按日期列滞后判定，按月快照（``month_end``）比「应到月末」，
   事件表按文件刷新日判停摆，例外台账按 manifest 重建时间判；未登记表按最严格
   日更口径判定并显式告警 ``unlabeled_freshness``；
6. 登记对账（warn，不计入退出码）：ledger 最近一次写入是否落后于磁盘、
   目录级 manifest 登记行数是否落后于磁盘实测（D-01 类滞后会自动暴露）；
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
    DatasetContract,
    contract_keys,
    iter_contracts,
    registration_summary,
    resolve_files,
    validate_schema,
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
    """一次扫描拿到行数、日期边界与关键列空值数。"""
    null_cols = [c for c in contract.non_nullable if c != contract.date_column]
    exprs = [
        pl.len().alias('rows'),
        pl.col(contract.date_column).min().alias('min_date'),
        pl.col(contract.date_column).max().alias('max_date'),
        pl.col(contract.date_column).null_count().alias('null_date'),
    ]
    exprs += [pl.col(c).null_count().alias(f'null_{c}') for c in null_cols]
    frame = pl.scan_parquet([str(p) for p in files]).select(exprs).collect()
    return frame.row(0, named=True)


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


def _check_freshness(contract: DatasetContract, entry: TableFrequency,
                     payload: dict[str, Any] | None, max_date: date | None,
                     refresh_date: date | None, today: date, result: dict[str, Any],
                     findings: list[dict[str, str]]) -> None:
    """按表级频率契约判定新鲜度：日期列、文件刷新日或 manifest 生成时间。"""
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
        if refresh_date is None:
            findings.append({
                'level': WARN, 'kind': 'freshness_unknown',
                'detail': '新鲜度按文件刷新日判定，但取不到文件 mtime'})
            freshness_date = None
        else:
            freshness_date = refresh_date
            freshness_basis = 'file_mtime'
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


def check_dataset(contract: DatasetContract, root: Path, today: date,
                  ledger: dict[str, Any]) -> dict[str, Any]:
    findings: list[dict[str, str]] = []
    entry = require_entry(contract.key)
    if not entry.labeled:
        findings.append({
            'level': WARN, 'kind': 'unlabeled_freshness',
            'detail': (f'未在表级频率契约登记（{contract.key}），'
                       f'按最严格口径 daily/{entry.max_lag_days} 天判定')})
    files = resolve_files(contract, root)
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
    _check_freshness(contract, entry, payload, max_date, _file_refresh_date(files),
                     today, result, findings)

    ledger_entry = (ledger.get('datasets') or {}).get(contract.key) or {}
    last_write = ledger_entry.get('last_write') or {}
    result['ledger_max_date'] = last_write.get('max_date')
    if not last_write:
        findings.append({'level': WARN, 'kind': 'unregistered',
                         'detail': 'ledger 无写入登记（尚未走受控写入或为历史数据）'})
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
    result['status'] = 'error' if errors else ('warn' if findings else 'ok')
    return result


def _fmt_int(value: Any) -> str:
    return f'{value:,}' if isinstance(value, int) else '—'


def render_markdown(results: list[dict[str, Any]], today: date,
                    ledger_updated: str | None,
                    pending: PendingResult | None = None) -> str:
    errors = sum(r['status'] == 'error' for r in results)
    warns = sum(r['status'] == 'warn' for r in results)
    lines = [
        f'# 数据集体检报告 {today.isoformat()}',
        '',
        f'- 覆盖数据集：{len(results)}；异常 {errors}；仅告警 {warns}；健康 {len(results) - errors - warns}',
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
        path = out_dir / f'self_consistency_{today.isoformat()}.md'
        path.write_text(text, encoding='utf-8')
        (out_dir / 'latest_self_consistency.md').write_text(text, encoding='utf-8')
        return {
            'summary': summary_line(results),
            'report': str(path),
            'results': [item.as_dict() for item in results],
        }
    # 兜底理由：自洽规则是 advisory，任何失败都不得阻断既有体检与日更
    except Exception as exc:  # noqa: BLE001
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

    results = [check_dataset(c, args.root, today, ledger) for c in contracts]
    results.append(_code_suffix_entry(args.root))
    self_consistency = _self_consistency_entry(args.root, args.out_dir, today)
    print(f'[体检] {self_consistency["summary"]}')
    for item in self_consistency['results']:
        print(f'  {item["key"]}：命中 {item["hits"]} 行/{item["codes"]} 只，'
              f'{item["elapsed_ms"]} ms（{item["status"]}）')
    errors = sum(r['status'] == 'error' for r in results)
    warns = sum(r['status'] == 'warn' for r in results)

    # 待证/挂起项只统计计数：A11 复用 l0-health 的同一判据，不另建口径。
    a11_item = _check_a11(args.root, args.out_dir / 'pending_items')
    pending = run_pending_state_check(
        args.root, a11_item.violations, today,
        state_path=args.pending_state, out_dir=args.out_dir)
    print(f'[体检] 外部缺口摘要：{pending.status}；{pending.detail}')
    for line in pending.warning_lines():
        print(f'  {line}')

    print(f'[体检] {today.isoformat()} 覆盖 {len(results)} 个数据集：'
          f'异常 {errors} / 告警 {warns} / 健康 {len(results) - errors - warns}')
    for r in results:
        flag = '' if r['status'] == 'ok' else f' <- {r["status"]}'
        print(f'  {r["key"]:<20} files={_fmt_int(r["files"]):>7} rows={_fmt_int(r["rows"]):>12} '
              f'freq={r.get("frequency") or "—":<9} max_date={r["max_date"] or "—":<10} '
              f'lag={r["lag_days"]}{flag}')
        for finding in r['findings']:
            print(f'      [{finding["level"]}] {finding["kind"]}: {finding["detail"]}')

    args.out_dir.mkdir(parents=True, exist_ok=True)
    report = {
        'as_of': today.isoformat(),
        'generated_at': datetime.now().isoformat(timespec='seconds'),
        'summary': {'datasets': len(results), 'error': errors, 'warn': warns,
                    'ok': len(results) - errors - warns},
        'ledger_updated_at': ledger.get('updated_at'),
        'pending_items': pending.as_dict(),
        'self_consistency': self_consistency,
        'results': results,
    }
    md_path = args.out_dir / f'{today.isoformat()}.md'
    md_path.write_text(
        render_markdown(results, today, ledger.get('updated_at'), pending),
        encoding='utf-8')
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
    return 1 if errors or unregistered or pseudo_issues else 0


if __name__ == '__main__':
    raise SystemExit(main())
