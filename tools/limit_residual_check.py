#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：内部辅助脚本，无独立正式入口，不新增功能（缺陷修复除外）。
# 归属：涨跌停残差与缺除权日检测，与 limit-check 同口径，供人工复跑；由 docs/待办台账.md TD-A-10 登记。
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""涨跌停残差与缺除权日检测（只读，可复跑）。

两个子命令：

``check``
    扫描 ``meta/limit/daily`` 与 ``factors/stock_dividend.parquet``，
    报告「basis 置空未重建」「已宣告但缺 ex_date 未登记」两类缺口。
    只报告、不改数据；供日更非致命步骤与人工复核调用。

``rebuild-diff``
    对 ``residual_73.csv`` 的 73 行逐条用 ``src.core.market_rules`` 重算
    候选涨跌停价，输出「当前 / 候选 / 是否采纳 / 依据」差异清单。
    不写 ``data/**``：重建只能在不与当日成交价矛盾时采纳，否则保留置空，
    避免臆造除权参考价（与 ``docs/evidence/limit_fix_20261202/更正记录.md``
    的既定口径一致）。

复跑::

    python tools/limit_residual_check.py check --scope all --strict
    python tools/limit_residual_check.py rebuild-diff --apply-evidence
"""

from __future__ import annotations

import argparse
import glob
import json
import sys
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
for _p in (ROOT, ROOT / 'tools'):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

from src.core.market_rules import ExecutionRules  # noqa: E402
from src.data.quality.limit_residual import (  # noqa: E402
    load_registered_exdate_keys,
    scan_limit_consistency,
    scan_missing_exdate,
)

DEFAULT_RESIDUAL = ROOT / 'docs' / 'evidence' / 'limit_fix_20261202' / 'residual_73.csv'
DEFAULT_REGISTRY = ('meta/registry/stock_dividend_exdate_unresolved_20261130.csv')
PRICE_TOL = 0.005


def _resolve_root(arg: str | None) -> Path:
    if arg:
        return Path(arg)
    from src.data.local_store import resolve_store_root  # noqa: PLC0415
    from src.utils.config import Config  # noqa: PLC0415
    return Path(resolve_store_root(Config()))


def _limit_files(root: Path, scope: str) -> list[str]:
    files = sorted(glob.glob(str(root / 'meta/limit/daily/limit_daily_[0-9]*.parquet')))
    if scope == 'all':
        return files
    return files[-1:] if files else []


def _scan_limit(root: Path, scope: str) -> tuple[int, pl.DataFrame]:
    files = _limit_files(root, scope)
    if not files:
        return 0, scan_limit_consistency(pl.DataFrame(schema={
            'trade_date': pl.Date, 'ts_code': pl.Utf8, 'limit_basis': pl.Utf8,
            'limit_pct': pl.Float64, 'limit_up_price': pl.Float64,
            'limit_down_price': pl.Float64}))
    frame = pl.read_parquet(files, columns=[
        'trade_date', 'ts_code', 'limit_basis', 'limit_pct',
        'limit_up_price', 'limit_down_price'])
    return frame.height, scan_limit_consistency(frame)


def _scan_exdate(root: Path, asof: date) -> tuple[int, pl.DataFrame]:
    div_path = root / 'factors' / 'stock_dividend.parquet'
    if not div_path.is_file():
        return 0, pl.DataFrame()
    div = pl.read_parquet(div_path, columns=[
        'ts_code', 'report_date', 'ex_date', 'progress', 'cash_div', 'share_div'])
    keys = load_registered_exdate_keys(root / DEFAULT_REGISTRY)
    return div.height, scan_missing_exdate(div, keys, asof)


def run_check(root: Path, scope: str, asof: date) -> dict[str, Any]:
    limit_rows, limit_viol = _scan_limit(root, scope)
    div_rows, exdate_viol = _scan_exdate(root, asof)
    by_reason = {}
    if limit_viol.height:
        for reason, count in limit_viol.group_by('violation').len().iter_rows():
            by_reason[str(reason)] = int(count)
    return {
        'generated_at': datetime.now().isoformat(timespec='seconds'),
        'root': str(root),
        'scope': scope,
        'limit_daily': {'rows': limit_rows, 'violations': limit_viol.height,
                        'by_reason': by_reason},
        'stock_dividend': {'rows': div_rows,
                           'missing_exdate_unregistered': exdate_viol.height},
        'limit_violations': limit_viol.to_dicts()[:200],
        'exdate_violations': exdate_viol.to_dicts()[:200],
    }


# --------------------------------------------------------------------------- #
# rebuild-diff：对 73 行重算候选价并解释是否采纳
# --------------------------------------------------------------------------- #
def _load_ctx(root: Path) -> dict[str, Any]:
    from tools.a5_limit_reconcile import _load_context  # noqa: PLC0415
    return _load_context(root)


def _active_gs(name: str | None) -> bool:
    if not name:
        return False
    upper = name.upper()
    return name.startswith('G') or (name.startswith('S') and not upper.startswith('ST')
                                    and not upper.startswith('S*'))


def rebuild_diff(root: Path, residual_csv: Path) -> pl.DataFrame:
    from tools.a5_limit_reconcile import _name_on, _resume_reason  # noqa: PLC0415

    target = pl.read_csv(residual_csv, try_parse_dates=True)
    keys = target.select(['trade_date', 'ts_code'])
    ctx = _load_ctx(root)

    quotes = (pl.scan_parquet(str(root / 'quotes/stock/*/*.parquet'),
                              extra_columns='ignore')
              .select(['date', 'ts_code', 'close', 'pre_close'])
              .sort(['ts_code', 'date'])
              .with_columns(pl.col('date').shift(1).over('ts_code').alias('prev_date'))
              .collect())
    qmap = {(r['trade_date'], r['ts_code']): r for r in
            keys.join(quotes, left_on=['trade_date', 'ts_code'],
                      right_on=['date', 'ts_code'], how='left').to_dicts()}

    parts = [pl.read_parquet(f) for f in sorted(
        glob.glob(str(root / 'meta/limit/daily/limit_daily_[0-9]*.parquet')))]
    limit = pl.concat(parts)
    lmap = {(r['trade_date'], r['ts_code']): r for r in
            keys.join(limit, on=['trade_date', 'ts_code'], how='left').to_dicts()}

    out: list[dict[str, Any]] = []
    for row in target.iter_rows(named=True):
        day, code = row['trade_date'], row['ts_code']
        q = qmap.get((day, code)) or {}
        cur = lmap.get((day, code)) or {}
        pre, close = q.get('pre_close'), q.get('close')
        name = _name_on(ctx, code, day) or row.get('name_at_date')
        is_st = bool(name and 'ST' in name.upper())
        gap = ((day - q['prev_date']).days
               if q.get('prev_date') is not None else None)
        resume = _resume_reason(ctx, code, q.get('prev_date'), day)

        if _active_gs(name):
            basis_rule, reason = 'g_share_reform', '名称当日为 G/S 股改标记'
        elif cur.get('limit_basis') == 'resume_reference_reset' or resume:
            basis_rule, reason = 'resume_reference_reset', '停牌复牌首日参考价重估'
        else:
            basis_rule, reason = 'g_share_unresolved', '参考价与成交价矛盾且无对价数据'

        pct = ExecutionRules.resolve_limit_pct(code, is_st=is_st, trade_date=day)
        cand_up = cand_down = None
        in_band = None
        if pre is not None and pre > 0:
            cand_up = ExecutionRules.resolve_limit_price(pre, pct, 'buy')
            cand_down = ExecutionRules.resolve_limit_price(pre, pct, 'sell')
            in_band = (cand_down - PRICE_TOL) <= close <= (cand_up + PRICE_TOL)
        # 只有「普通口径」且当日价落在带内才可采纳；no-limit 口径保持置空
        adoptable = bool(in_band) and basis_rule not in (
            'g_share_reform', 'resume_reference_reset', 'g_share_unresolved')
        out.append({
            'trade_date': day, 'ts_code': code, 'name': name,
            'category': row.get('category'), 'gap_days': gap,
            'is_st': is_st, 'prev_close': pre, 'close': close,
            'cur_basis': cur.get('limit_basis'),
            'cur_limit_pct': cur.get('limit_pct'),
            'cur_up': cur.get('limit_up_price'),
            'cur_down': cur.get('limit_down_price'),
            'candidate_basis': basis_rule,
            'candidate_limit_pct': pct,
            'candidate_up': cand_up, 'candidate_down': cand_down,
            'in_band': in_band, 'adoptable': adoptable,
            'action': 'rebuilt' if adoptable else 'keep_null',
            'reason': reason,
        })
    return pl.DataFrame(out)


def _write_summary(diff: pl.DataFrame, out_dir: Path) -> dict[str, Any]:
    out_dir.mkdir(parents=True, exist_ok=True)
    diff.write_csv(out_dir / 'rebuild_diff_73.csv')
    return {
        'generated_at': datetime.now().isoformat(timespec='seconds'),
        'targets': diff.height,
        'rebuilt': int(diff['adoptable'].sum()) if diff.height else 0,
        'keep_null': int((~diff['adoptable']).sum()) if diff.height else 0,
        'by_action': {str(k): int(v) for k, v in
                      diff.group_by('action').len().iter_rows()} if diff.height else {},
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description='涨跌停残差 / 缺除权日检测（只读）')
    sub = parser.add_subparsers(dest='cmd', required=True)
    check = sub.add_parser('check', help='扫描缺口并报告')
    check.add_argument('--root', default=None)
    check.add_argument('--scope', choices=['latest', 'all'], default='latest')
    check.add_argument('--asof', default=None, help='缺除权日检查基准日 YYYY-MM-DD')
    check.add_argument('--strict', action='store_true', help='有违规时退出码 1')
    diff = sub.add_parser('rebuild-diff', help='73 行重建差异清单')
    diff.add_argument('--root', default=None)
    diff.add_argument('--residual-csv', default=str(DEFAULT_RESIDUAL))
    diff.add_argument('--output-dir', default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    root = _resolve_root(getattr(args, 'root', None))
    if args.cmd == 'check':
        asof = (date.fromisoformat(args.asof) if args.asof else date.today())
        result = run_check(root, args.scope, asof)
        print(json.dumps(result, ensure_ascii=False, indent=2, default=str))
        violations = (result['limit_daily']['violations']
                      + result['stock_dividend']['missing_exdate_unregistered'])
        return 1 if (args.strict and violations) else 0

    residual = Path(args.residual_csv)
    out_dir = (Path(args.output_dir) if args.output_dir
               else ROOT / 'docs/evidence/limit_residual_2026-12-06')
    diff = rebuild_diff(root, residual)
    summary = _write_summary(diff, out_dir)
    summary['output_dir'] = str(out_dir)
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
