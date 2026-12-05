#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/maintenance_entry.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md

r"""数据资产自动快照（机读表）。

用途：让 ``docs/数据资产主文档.md`` 的「事实部分」自动保持
最新，而不是每天让模型重写整份报告。叙述性判断仍由人工维护，本脚本只产出
一张按契约逐表的机读快照。

口径（写清来源，避免与保鲜体检各写一套）：

- **行**：遍历 :data:`src.data.dataset_contracts.CONTRACTS`，一张契约表一行；
- **最新日期**：优先取 :mod:`src.data.quality.freshness` 登记的权威新鲜度字段
  （与保鲜体检完全同一取数口径）；未登记 freshness 的契约表按契约
  ``date_column`` 实测最大值；
- **行数**：按契约 ``pattern`` 逐 parquet 汇总（磁盘实测；``auto_register.json``
  对分片行情没有条目、对月分区只存单月，不能当全表总量）；
- **滞后交易日数**：``(最新日期, 锚点]`` 的交易日数，锚点默认行情末日
  （与 freshness ``defaults.anchor=quotes_end`` 一致）；
- **cadence**：优先取 :data:`src.data.quality.dataset_cadence.CADENCE` 的登记值，
  否则取契约 ``update_frequency``；
- **是否登记缺口/停更**：``dataset_cadence.STALE`` 停更台账 + freshness 覆盖声明
  校验结果。

只读约束：本脚本不写 ``data/**``，只写目标 markdown。
"""

from __future__ import annotations

import argparse
import re
import sys
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import polars as pl  # noqa: E402
from polars.exceptions import PolarsError  # noqa: E402

from src.data.dataset_contracts import (  # noqa: E402
    CONTRACTS,
    DatasetContract,
    resolve_files,
)
from src.data.local_store.paths import default_store_root  # noqa: E402
from src.data.quality import freshness as fq  # noqa: E402
from src.data.quality.dataset_cadence import CADENCE, STALE  # noqa: E402

#: 默认快照文件（与数据资产报告同目录）。
DEFAULT_OUTPUT = ROOT / 'docs' / '数据快照_auto.md'

#: 契约键与 freshness 键不同名时的显式映射（其余按同名匹配）。
FRESHNESS_ALIASES: dict[str, str] = {
    'limit_daily': 'limit_board_daily',
    'margin_detail': 'stock_margin_detail',
}

#: 契约 update_frequency / dataset_cadence.cadence -> 展示文案。
_FREQ_LABEL = {
    'daily': '每交易日',
    'weekly': '每周',
    'monthly': '每月',
    'quarterly': '每季度',
    'event': '不定期',
}

_READ_ERRORS = (OSError, ValueError, KeyError, TypeError, PolarsError)
_GENERATED_RE = re.compile(r'生成时间：(\d{4}-\d{2}-\d{2})')


@dataclass(frozen=True)
class SnapshotRow:
    """一张契约表的快照行。"""

    key: str
    label: str
    latest_date: date | None
    rows: int
    lag_trading_days: int | None
    cadence: str
    gap_note: str
    read_error: str = ''


def _coerce_date(value: object) -> date | None:
    """把 parquet 读出的 date/datetime/str 统一成 date。"""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value).strip()
    if not text:
        return None
    for fmt in ('%Y-%m-%d', '%Y%m%d'):
        try:
            return datetime.strptime(text[:10] if '-' in text else text, fmt).date()
        except ValueError:
            continue
    return None


def _scan_stats(root: Path, contract: DatasetContract) -> tuple[int, date | None]:
    """按契约 pattern 汇总行数并取日期列最大值。"""
    files = resolve_files(contract, root)
    if not files:
        return 0, None
    frame = pl.scan_parquet(str(root / contract.pattern), extra_columns='ignore')
    rows = int(frame.select(pl.len()).collect().item())
    value = frame.select(pl.col(contract.date_column).max()).collect().item()
    return rows, _coerce_date(value)


def _freshness_specs() -> dict[str, fq.DatasetSpec]:
    """读取 freshness 配置并按 key 建索引（只解析，不执行检查）。"""
    return {spec.key: spec for spec in fq.parse_config(fq.load_config())}


def _freshness_latest(root: Path, spec: fq.DatasetSpec) -> date | None:
    """复用 freshness 的权威取数函数，保证与保鲜体检同一口径。"""
    latest, _source = fq._read_max(root, spec.source)  # noqa: SLF001 - 同仓共用口径
    return latest


def _cadence_text(contract: DatasetContract) -> str:
    entry = CADENCE.get(contract.key)
    frequency = entry.cadence if entry is not None else contract.update_frequency
    return _FREQ_LABEL.get(frequency, frequency)


def _gap_note(
    key: str, spec: fq.DatasetSpec | None, root: Path, anchor: date,
) -> str:
    """登记状态：停更台账优先，其次是 freshness 覆盖声明缺口。"""
    stale = STALE.get(key)
    if stale is not None:
        return f'停更登记（{stale.status}，since {stale.since}）'
    if spec is not None:
        issues = fq._declaration_issues(root, spec.declaration, anchor)  # noqa: SLF001
        if issues:
            return f'缺口登记（{issues[0]}）'
    return '—'


def build_snapshot(root: Path | str, *, as_of: date | None = None) -> list[SnapshotRow]:
    """逐契约表实测，返回快照行（顺序与 :data:`CONTRACTS` 一致）。"""
    base = Path(root)
    as_of = as_of or date.today()
    anchor = fq.quotes_end(base) or as_of
    specs = _freshness_specs()
    from src.data.trading_calendar import count_trading_days  # noqa: PLC0415

    rows: list[SnapshotRow] = []
    for contract in CONTRACTS:
        spec = specs.get(FRESHNESS_ALIASES.get(contract.key, contract.key))
        error = ''
        try:
            count, latest = _scan_stats(base, contract)
        except _READ_ERRORS as exc:
            count, latest, error = 0, None, f'{type(exc).__name__}: {exc}'
        if spec is not None:
            try:
                latest = _freshness_latest(base, spec)
            except _READ_ERRORS as exc:
                error = error or f'freshness: {type(exc).__name__}: {exc}'
        lag = count_trading_days(latest, anchor, base) if latest is not None else None
        rows.append(
            SnapshotRow(
                key=contract.key,
                label=contract.label,
                latest_date=latest,
                rows=count,
                lag_trading_days=lag,
                cadence=_cadence_text(contract),
                gap_note=_gap_note(contract.key, spec, base, anchor),
                read_error=error,
            )
        )
    return rows


def render_markdown(
    rows: list[SnapshotRow],
    *,
    generated_at: datetime,
    root: Path,
    as_of: date,
    anchor: date | None = None,
) -> str:
    """渲染机读快照 markdown（表名 | 最新日期 | 行数 | 滞后交易日数 | cadence | 登记）。"""
    anchor_text = (f'`{anchor.isoformat()}`（行情末日）' if anchor is not None
                   else f'`{as_of.isoformat()}`（as_of；行情末日不可用）')
    lines = [
        '# 数据资产快照（自动生成）',
        '',
        '> 本文件自动生成，勿手改（`python tools/data_asset_snapshot.py`，'
        '日更 `data_snapshot` 步骤按交易日刷新）。',
        f'> 生成时间：{generated_at.isoformat(timespec="seconds")}；'
        f'数据根：`{root}`；滞后锚点：{anchor_text}。',
        f'> 口径：契约表 {len(rows)} 张，每表一行；最新日期优先取 '
        '`src.data.quality.freshness` 的权威字段（未登记的表按契约日期列实测）；'
        '行数为磁盘 parquet 汇总；滞后交易日 = 最新日期到锚点的交易日数。',
        '',
        '| 表名 | 最新日期 | 行数 | 滞后交易日数 | cadence | 是否登记缺口/停更 |',
        '|---|---|---:|---:|---|---|',
    ]
    for row in rows:
        latest = row.latest_date.isoformat() if row.latest_date else '缺失'
        lag = '—' if row.lag_trading_days is None else str(row.lag_trading_days)
        gap = row.gap_note if not row.read_error else f'读取失败：{row.read_error}'
        gap = gap.replace('|', '\\|')
        lines.append(
            f'| `{row.key}` | {latest} | {row.rows:,} | {lag} | {row.cadence} | {gap} |'
        )
    lines.append('')
    return '\n'.join(lines)


def _generated_on(path: Path) -> date | None:
    """读取既有快照文件的生成日期（用于「一天一次」幂等门控）。"""
    try:
        head = path.read_text(encoding='utf-8')[:800]
    except OSError:
        return None
    match = _GENERATED_RE.search(head)
    return date.fromisoformat(match.group(1)) if match else None


def generate_snapshot(
    root: Path | str | None = None,
    *,
    out: Path | str = DEFAULT_OUTPUT,
    as_of: date | None = None,
    skip_if_generated_on: date | None = None,
) -> tuple[Path, list[SnapshotRow], bool]:
    """生成并落盘快照，返回 ``(路径, 行, 是否因已生成而跳过)``。"""
    base = Path(root) if root is not None else Path(default_store_root())
    target = Path(out)
    if skip_if_generated_on is not None and _generated_on(target) == skip_if_generated_on:
        return target, [], True
    as_of = as_of or date.today()
    rows = build_snapshot(base, as_of=as_of)
    anchor = fq.quotes_end(base)
    text = render_markdown(
        rows, generated_at=datetime.now(), root=base, as_of=as_of, anchor=anchor,
    )
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(text, encoding='utf-8')
    return target, rows, False


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='数据资产自动快照（机读表）')
    parser.add_argument('--store-root', default=None, help='local_store 根（默认取项目配置）')
    parser.add_argument('--out', default=str(DEFAULT_OUTPUT), help='快照输出路径')
    parser.add_argument('--as-of', default=None,
                        help='观察日（YYYY-MM-DD，默认今天；仅影响锚点不可用时的回退）')
    parser.add_argument('--skip-if-generated-on', default=None,
                        help='若快照生成日期等于该日（YYYY-MM-DD）则跳过，用于日更幂等')
    args = parser.parse_args(argv)

    as_of = date.fromisoformat(args.as_of) if args.as_of else None
    skip_on = (date.fromisoformat(args.skip_if_generated_on)
               if args.skip_if_generated_on else None)
    path, rows, skipped = generate_snapshot(
        args.store_root, out=args.out, as_of=as_of, skip_if_generated_on=skip_on,
    )
    printed = Path(args.out)
    if skipped:
        print(f'[数据快照] {skip_on} 已生成，跳过：{printed}')
        return 0
    missing = [row.key for row in rows if row.read_error]
    print(f'[数据快照] {len(rows)} 张契约表 -> {printed}'
          + (f' | 读取失败 {len(missing)}：{",".join(missing)}' if missing else ''))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
