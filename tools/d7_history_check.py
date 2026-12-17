#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/dataset_health_check.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""D7 历史一致性覆盖校验与数据体检。

两部分：
1. 覆盖矩阵自检：``config/d7_coverage.json`` 必须逐表覆盖 49 张契约表，无遗漏/重复；
2. 数据判据：对本轮新增/强化的历史一致性判据跑只读检查，输出 JSON 报告。

用法：
    python tools/d7_history_check.py --check
    python tools/d7_history_check.py --run
    python tools/d7_history_check.py --check --run --strict
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
from pathlib import Path
from typing import Any, Callable

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

DEFAULT_REGISTRY = ROOT / 'config' / 'd7_coverage.json'
DEFAULT_ROOT = ROOT / 'data' / 'local_store'
STATUSES = {'baseline', 'added', 'not_applicable'}
SEVERITIES = {'error', 'warning', 'info'}
SENTINEL = dt.date(9999, 12, 31)
TOL = 1e-9


def _date_expr(column: str, dtype: pl.DataType) -> pl.Expr:
    if dtype == pl.Date:
        return pl.col(column)
    if dtype == pl.Datetime:
        return pl.col(column).dt.date()
    return pl.coalesce(
        pl.col(column).cast(pl.Utf8).str.slice(0, 10).str.to_date('%Y-%m-%d', strict=False),
        pl.col(column).cast(pl.Utf8).str.slice(0, 8).str.to_date('%Y%m%d', strict=False),
    )


def _result(status: str, violations: int, detail: str,
            rows: int | None = None) -> dict[str, Any]:
    """统一结果；rows==0（文件存在但空）不得判 pass，一律降为 degraded。"""
    if rows == 0:
        status = 'degraded'
        detail = f'{detail}；文件存在但 0 行（预期非零），判 degraded'
    return {'status': status, 'violations': violations, 'rows': rows,
            'detail': detail}


def _missing(path: Path) -> dict[str, Any]:
    return _result('degraded', 0, f'缺少文件：{path}')


# ---------------------------------------------------------------------------
# 数据判据
# ---------------------------------------------------------------------------
def check_financials_pit(root: Path) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for table in ('income', 'balance', 'cashflow'):
        key = f'financials_{table}'
        path = root / 'meta' / 'financials' / f'{table}.parquet'
        if not path.is_file():
            out[key] = _missing(path)
            continue
        df = pl.read_parquet(path, columns=['ts_code', 'end_date', 'ann_date', 'fetched_at'])
        null_ann = df['ann_date'].null_count()
        ann_lt_end = df.filter(pl.col('ann_date') < pl.col('end_date')).height
        ann_gt_fetch = df.filter(
            pl.col('ann_date') > pl.col('fetched_at').dt.date()).height
        dup = (df.group_by(['ts_code', 'end_date']).len()
               .filter(pl.col('len') > 1).height)
        violations = null_ann + ann_lt_end + ann_gt_fetch + dup
        out[key] = _result(
            'pass' if violations == 0 else 'violations', violations,
            f'{df.height} 行；ann_date 空 {null_ann}、早于报告期 {ann_lt_end}、'
            f'晚于 fetched_at {ann_gt_fetch}、主键重复组 {dup}', rows=df.height)
    return out


def check_valuation_segments(root: Path) -> dict[str, dict[str, Any]]:
    path = root / 'meta' / 'financials' / 'valuation_daily.parquet'
    if not path.is_file():
        return {'valuation_daily': _missing(path)}
    df = pl.read_parquet(path, columns=['trade_date', 'pb'])
    years = df.select(_date_expr('trade_date', df.schema['trade_date']).dt.year().alias('y'))
    frame = df.hstack(years)
    violations = 0
    parts: list[str] = []
    yearly = frame.group_by('y').agg(
        pl.len().alias('n'), pl.col('pb').null_count().alias('nulls')).sort('y')
    for row in yearly.iter_rows(named=True):
        year = row['y']
        ratio = row['nulls'] / max(row['n'], 1)
        if 2015 <= int(year) <= 2017:
            bad = abs(ratio - 1.0) > TOL
        elif int(year) >= 2018:
            bad = ratio > 0.02
        else:
            bad = False  # 2015 前为历史稀疏段，不纳入本分段判据
        if bad:
            violations += 1
            parts.append(f'{year}:{ratio:.4f}')
    detail = '按年 pb 空值率；分段规则 2015–2017=100%、≥2018≤2%（2015 前不判）'
    if parts:
        detail += '；越界 ' + ','.join(parts)
    return {'valuation_daily': _result(
        'pass' if violations == 0 else 'violations', violations, detail,
        rows=df.height)}


def check_index_valuation(root: Path) -> dict[str, dict[str, Any]]:
    path = root / 'meta' / 'index_valuation' / 'index_valuation.parquet'
    if not path.is_file():
        return {'index_valuation': _missing(path)}
    df = pl.read_parquet(path, columns=['index_code', 'trade_date', 'pe_ttm', 'pb'])
    total = max(df.height, 1)
    null_pe = df['pe_ttm'].null_count() / total
    null_pb = df['pb'].null_count() / total
    nonpos = df.filter((pl.col('pe_ttm') <= 0) | (pl.col('pb') <= 0)).height
    violations = int(null_pe > 0.01) + int(null_pb > 0.01) + nonpos
    detail = (f'{df.height} 行 / {df["index_code"].n_unique()} 条指数；'
              f'pe_ttm 空值率 {null_pe:.4f}、pb 空值率 {null_pb:.4f}、非正值 {nonpos}')
    return {'index_valuation': _result(
        'pass' if violations == 0 else 'violations', violations, detail,
        rows=df.height)}


def check_fund_events(root: Path) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    fd = root / 'factors' / 'fund_dividend.parquet'
    if fd.is_file():
        df = pl.read_parquet(fd, columns=['ex_date', 'cash_amount'])
        violations = df['ex_date'].null_count() + df['cash_amount'].null_count()
        out['fund_dividend'] = _result(
            'pass' if violations == 0 else 'violations', violations,
            f'{df.height} 行；ex_date 空 {df["ex_date"].null_count()}、'
            f'cash_amount 空 {df["cash_amount"].null_count()}', rows=df.height)
    else:
        out['fund_dividend'] = _missing(fd)
    fs = root / 'factors' / 'fund_share_change.parquet'
    if fs.is_file():
        df = pl.read_parquet(fs, columns=['ex_date', 'share_ratio'])
        violations = df['ex_date'].null_count() + df.filter(pl.col('share_ratio') <= 0).height
        out['fund_share_change'] = _result(
            'pass' if violations == 0 else 'violations', violations,
            f'{df.height} 行；ex_date 空 {df["ex_date"].null_count()}、'
            f'share_ratio≤0 {df.filter(pl.col("share_ratio") <= 0).height}',
            rows=df.height)
    else:
        out['fund_share_change'] = _missing(fs)
    return out


def check_fund_factor(root: Path) -> dict[str, dict[str, Any]]:
    path = root / 'factors' / 'fund_adj_factor.parquet'
    if not path.is_file():
        return {'fund_adj_factor': _missing(path)}
    df = pl.read_parquet(path, columns=['ts_code', 'qfq_factor', 'hfq_factor'])
    nulls = df['qfq_factor'].null_count() + df['hfq_factor'].null_count()
    nonpos = df.filter((pl.col('qfq_factor') <= 0) | (pl.col('hfq_factor') <= 0)).height
    last = (df.group_by('ts_code').agg(pl.col('qfq_factor').last().alias('last'))
            .filter((pl.col('last') - 1).abs() > 1e-9).height)
    violations = nulls + nonpos + last
    detail = (f'{df.height} 行 / {df["ts_code"].n_unique()} 只；空值 {nulls}、'
              f'非正 {nonpos}、末行 qfq≠1 {last}')
    return {'fund_adj_factor': _result(
        'pass' if violations == 0 else 'violations', violations, detail,
        rows=df.height)}


def _interval_check(path: Path, key2: str, has_open: bool) -> dict[str, Any]:
    if not path.is_file():
        return _missing(path)
    cols = ['ts_code', 'start_date', 'end_date', key2]
    if has_open:
        cols.append('is_open_ended')
    df = pl.read_parquet(path, columns=cols)
    bad_order = df.filter(
        pl.col('end_date').is_not_null() & (pl.col('start_date') > pl.col('end_date'))).height
    if has_open:
        closed = df.filter(
            pl.col('end_date').is_not_null()
            & (pl.col('end_date') != SENTINEL)
            & ~pl.col('is_open_ended').fill_null(False))
    else:
        closed = df.filter(pl.col('end_date').is_not_null() & (pl.col('end_date') != SENTINEL))
    s = closed.sort(['ts_code', key2, 'start_date']).with_columns(
        pl.col('start_date').shift(-1).over(['ts_code', key2]).alias('next_start'))
    overlap = s.filter(
        pl.col('next_start').is_not_null() & (pl.col('next_start') < pl.col('end_date'))).height
    violations = bad_order + overlap
    sentinel = df.filter(pl.col('end_date') == SENTINEL).height
    detail = f'{df.height} 行；顺序错 {bad_order}、闭合区间重叠 {overlap}、哨兵 {sentinel}'
    return _result('pass' if violations == 0 else 'violations', violations,
                   detail, rows=df.height)


def check_interval_history(root: Path) -> dict[str, dict[str, Any]]:
    return {
        'st_intervals': _interval_check(
            root / 'meta' / 'st' / 'st_intervals.parquet', 'flag', True),
        'st_supplement_intervals': _interval_check(
            root / 'meta' / 'st' / 'supplement' / 'supplement_intervals.parquet', 'flag', True),
        'st_namechange_intervals_tushare': _interval_check(
            root / 'meta' / 'st' / 'raw' / 'tushare_namechange_intervals.parquet', 'st_flag', False),
    }


def _coverage_check(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return _missing(path)
    df = pl.read_parquet(path, columns=['ts_code', 'coverage_start', 'coverage_end'])
    bad_order = df.filter(
        pl.col('coverage_end').is_not_null()
        & (pl.col('coverage_start') > pl.col('coverage_end'))).height
    s = df.filter(pl.col('coverage_end').is_not_null()).sort(
        ['ts_code', 'coverage_start']).with_columns(
        pl.col('coverage_start').shift(-1).over('ts_code').alias('next_start'))
    overlap = s.filter(
        pl.col('next_start').is_not_null() & (pl.col('next_start') < pl.col('coverage_end'))).height
    violations = bad_order + overlap
    return _result('pass' if violations == 0 else 'violations', violations,
                   f'{df.height} 行；顺序错 {bad_order}、覆盖段重叠 {overlap}',
                   rows=df.height)


def check_coverage_history(root: Path) -> dict[str, dict[str, Any]]:
    return {
        'st_coverage': _coverage_check(root / 'meta' / 'st' / 'st_coverage.parquet'),
        'st_supplement_coverage': _coverage_check(
            root / 'meta' / 'st' / 'supplement' / 'supplement_coverage.parquet'),
    }


def check_share_history(root: Path) -> dict[str, dict[str, Any]]:
    path = root / 'meta' / 'factors' / 'stock_shares.parquet'
    if not path.is_file():
        return {'stock_shares': _missing(path)}
    df = pl.read_parquet(path, columns=['ts_code', 'effective_date', 'total_share', 'float_share'])
    null_eff = df['effective_date'].null_count()
    dup = df.group_by(['ts_code', 'effective_date']).len().filter(pl.col('len') > 1).height
    nonpos = df.filter((pl.col('total_share') <= 0) | (pl.col('float_share') < 0)).height
    s = df.sort(['ts_code', 'effective_date']).with_columns(
        pl.col('effective_date').shift(-1).over('ts_code').alias('next_date'))
    reversal = s.filter(
        pl.col('next_date').is_not_null() & (pl.col('next_date') < pl.col('effective_date'))).height
    violations = null_eff + dup + nonpos + reversal
    detail = (f'{df.height} 行；effective_date 空 {null_eff}、主键重复 {dup}、'
              f'非正股本 {nonpos}、日期倒序 {reversal}')
    return {'stock_shares': _result(
        'pass' if violations == 0 else 'violations', violations, detail,
        rows=df.height)}


def check_name_history(root: Path) -> dict[str, dict[str, Any]]:
    path = root / 'meta' / 'name_history.parquet'
    if not path.is_file():
        return {'name_history': _missing(path)}
    df = pl.read_parquet(path, columns=['ts_code', 'start_date', 'end_date', 'ann_date'])
    bad_order = df.filter(
        pl.col('end_date').is_not_null() & (pl.col('start_date') > pl.col('end_date'))).height
    ann_after = df.filter(
        pl.col('ann_date').is_not_null() & (pl.col('ann_date') > pl.col('start_date'))).height
    s = df.sort(['ts_code', 'start_date']).with_columns(
        pl.col('start_date').shift(-1).over('ts_code').alias('next_start'))
    overlap = s.filter(
        pl.col('next_start').is_not_null() & (pl.col('next_start') < pl.col('end_date'))).height
    violations = bad_order + ann_after + overlap
    return {'name_history': _result(
        'pass' if violations == 0 else 'violations', violations,
        f'{df.height} 行；顺序错 {bad_order}、ann_date 晚于 start {ann_after}、区间重叠 {overlap}',
        rows=df.height)}


def check_suspension_history(root: Path) -> dict[str, dict[str, Any]]:
    path = root / 'meta' / 'suspension' / 'suspension_daily.parquet'
    if not path.is_file():
        return {'suspension_daily': _missing(path)}
    df = pl.read_parquet(path, columns=['run_id', 'run_len', 'run_pos'])
    bad_pos = df.filter(
        (pl.col('run_pos') < 1) | (pl.col('run_pos') > pl.col('run_len'))).height
    runs = df.group_by('run_id').agg(
        pl.len().alias('n'), pl.col('run_len').max().alias('max_len'),
        pl.col('run_pos').max().alias('max_pos'))
    len_mismatch = runs.filter(pl.col('max_len') != pl.col('n')).height
    pos_mismatch = runs.filter(pl.col('max_pos') != pl.col('max_len')).height
    violations = bad_pos + len_mismatch + pos_mismatch
    detail = (f'{df.height} 行 / {runs.height} 段；run_pos 越界 {bad_pos}、'
              f'run_len≠段长 {len_mismatch}、末日 run_pos≠run_len {pos_mismatch}')
    return {'suspension_daily': _result(
        'pass' if violations == 0 else 'violations', violations, detail,
        rows=df.height)}


def check_futures_roll(root: Path) -> dict[str, dict[str, Any]]:
    cont_path = root / 'meta' / 'multi_asset' / 'futures_continuous.parquet'
    roll_path = root / 'meta' / 'multi_asset' / 'futures_roll_events.parquet'
    out: dict[str, dict[str, Any]] = {}
    if not cont_path.is_file() or not roll_path.is_file():
        missing = cont_path if not cont_path.is_file() else roll_path
        out['futures_continuous'] = _missing(missing)
        out['futures_roll_events'] = _missing(missing)
        return out
    cont = pl.read_parquet(cont_path, columns=['variety', 'trade_date', 'is_roll', 'ret', 'close_adj'])
    roll = pl.read_parquet(roll_path, columns=['variety', 'trade_date'])
    a = cont.filter(pl.col('is_roll') == True).group_by('variety').len()  # noqa: E712
    b = roll.group_by('variety').len()
    diff = a.join(b, on='variety', how='full', suffix='_roll').select(
        (pl.col('len').fill_null(0) - pl.col('len_roll').fill_null(0)).abs().sum()).item() or 0
    s = cont.sort(['variety', 'trade_date']).with_columns(
        (pl.col('close_adj') / pl.col('close_adj').shift(1).over('variety') - 1).alias('calc_ret'))
    mismatch = s.filter(
        pl.col('ret').is_not_null() & pl.col('calc_ret').is_not_null()
        & ((pl.col('ret') - pl.col('calc_ret')).abs() > 1e-6)).height
    violations = int(diff) + mismatch
    detail = (f'continuous {cont.height} 行 / roll {roll.height} 行；'
              f'is_roll 与事件计数差 {int(diff)}、ret 复算不符 {mismatch}')
    roll_rows = min(cont.height, roll.height)
    out['futures_continuous'] = _result(
        'pass' if violations == 0 else 'violations', violations, detail,
        rows=roll_rows)
    out['futures_roll_events'] = _result(
        'pass' if violations == 0 else 'violations', violations, detail,
        rows=roll_rows)
    return out


def check_futures_contracts(root: Path) -> dict[str, dict[str, Any]]:
    path = root / 'meta' / 'multi_asset' / 'futures_contracts.parquet'
    if not path.is_file():
        return {'futures_contracts': _missing(path)}
    df = pl.read_parquet(path, columns=['list_date', 'delist_date', 'quote_unit'])
    bad = df.filter(
        pl.col('list_date').is_not_null() & pl.col('delist_date').is_not_null()
        & (pl.col('list_date') > pl.col('delist_date'))).height
    null_unit = df['quote_unit'].null_count()
    violations = bad + null_unit
    return {'futures_contracts': _result(
        'pass' if violations == 0 else 'violations', violations,
        f'{df.height} 行；上市晚于退市 {bad}、quote_unit 空 {null_unit}',
        rows=df.height)}


def check_limit_segments(root: Path) -> dict[str, dict[str, Any]]:
    files = sorted((root / 'meta' / 'limit' / 'daily').glob('limit_daily_*.parquet'))
    if not files:
        return {'limit_daily': _missing(root / 'meta' / 'limit' / 'daily')}
    df = pl.read_parquet(files, columns=['trade_date', 'board', 'st_status', 'limit_pct'])
    dates = _date_expr('trade_date', df.schema['trade_date'])
    df = df.with_columns(dates.alias('d'))
    effective = dt.date(2026, 7, 6)
    main_st = df.filter(
        pl.col('board').is_in(['沪市主板', '深市主板']) & (pl.col('st_status') == 'st'))
    before = main_st.filter(pl.col('d') < effective)
    after = main_st.filter(pl.col('d') >= effective)
    bad_before = before.filter(
        pl.col('limit_pct').is_not_null() & ((pl.col('limit_pct') - 0.05).abs() > TOL)).height
    bad_after = after.filter(
        pl.col('limit_pct').is_not_null() & ((pl.col('limit_pct') - 0.10).abs() > TOL)).height
    violations = bad_before + bad_after
    return {'limit_daily': _result(
        'pass' if violations == 0 else 'violations', violations,
        f'主板 ST：生效前 {before.height} 行（越界 {bad_before}）、'
        f'生效后 {after.height} 行（越界 {bad_after}）', rows=df.height)}


def check_index_weight_cap(root: Path) -> dict[str, dict[str, Any]]:
    path = root / 'meta' / 'index_members' / 'index_weight_monthly.parquet'
    if not path.is_file():
        return {'index_weight_monthly': _missing(path)}
    df = pl.read_parquet(path, columns=['index_code', 'trade_date', 'weight'])
    dates = _date_expr('trade_date', df.schema['trade_date'])
    df = df.with_columns(dates.alias('d'))
    after = df.filter(pl.col('d') >= dt.date(2026, 10, 26))
    over = after.filter(pl.col('weight') > 15.0 + TOL).height
    out_of_range = df.filter((pl.col('weight') < 0) | (pl.col('weight') > 100)).height
    violations = over + out_of_range
    return {'index_weight_monthly': _result(
        'pass' if violations == 0 else 'violations', violations,
        f'{df.height} 行；2026-10-26 后 {after.height} 行、越 15% 上限 {over}、'
        f'权重越 [0,100] {out_of_range}', rows=df.height)}


CHECKS: dict[str, Callable[[Path], dict[str, dict[str, Any]]]] = {
    'financials_pit': check_financials_pit,
    'valuation_segments': check_valuation_segments,
    'index_valuation': check_index_valuation,
    'fund_events': check_fund_events,
    'fund_factor': check_fund_factor,
    'interval_history': check_interval_history,
    'coverage_history': check_coverage_history,
    'share_history': check_share_history,
    'name_history': check_name_history,
    'suspension_history': check_suspension_history,
    'futures_roll': check_futures_roll,
    'futures_contracts': check_futures_contracts,
    'limit_segments': check_limit_segments,
    'index_weight_cap': check_index_weight_cap,
}


# ---------------------------------------------------------------------------
# 覆盖矩阵自检
# ---------------------------------------------------------------------------
def validate_registry(registry: dict) -> tuple[list[str], dict[str, int]]:
    errors: list[str] = []
    if registry.get('schema_version') != 1:
        errors.append('schema_version 必须为 1')
    entries = registry.get('entries')
    if not isinstance(entries, list):
        return ['entries 必须是列表'], {}
    from src.data.dataset_contracts import CONTRACTS  # noqa: PLC0415
    expected = {c.key for c in CONTRACTS}
    seen: set[str] = set()
    counts = {'baseline': 0, 'added': 0, 'not_applicable': 0}
    for index, entry in enumerate(entries, 1):
        label = f'entries[{index}]'
        if not isinstance(entry, dict):
            errors.append(f'{label} 不是对象')
            continue
        table = entry.get('table')
        if table not in expected:
            errors.append(f'{label}.table 不是契约表：{table!r}')
        elif table in seen:
            errors.append(f'契约表重复登记：{table}')
        else:
            seen.add(table)
        status = entry.get('status')
        if status not in STATUSES:
            errors.append(f'{label}.status 非法：{status!r}')
        else:
            counts[status] += 1
        if entry.get('severity') not in SEVERITIES:
            errors.append(f'{label}.severity 非法：{entry.get("severity")!r}')
        check = entry.get('check')
        if check is not None and check not in CHECKS:
            errors.append(f'{label}.check 未实现：{check!r}')
        if status == 'not_applicable':
            if not entry.get('reason'):
                errors.append(f'{label} 不适用但未写 reason：{table}')
            if check is not None:
                errors.append(f'{label} 不适用却挂了 check：{table}')
        else:
            if not entry.get('criteria'):
                errors.append(f'{label} 已覆盖但未写 criteria：{table}')
            if not entry.get('location'):
                errors.append(f'{label} 已覆盖但未写 location：{table}')
    missing = sorted(expected - seen)
    if missing:
        errors.append('契约表未登记：' + ','.join(missing))
    declared_coverage = registry.get('coverage') or {}
    if declared_coverage.get('total') != len(expected):
        errors.append(f'coverage.total={declared_coverage.get("total")} 与实际 {len(expected)} 不一致')
    if declared_coverage.get('covered') != counts['baseline'] + counts['added']:
        errors.append(
            f'coverage.covered={declared_coverage.get("covered")} 与登记数 '
            f'{counts["baseline"] + counts["added"]} 不一致')
    if declared_coverage.get('not_applicable') != counts['not_applicable']:
        errors.append(
            f'coverage.not_applicable={declared_coverage.get("not_applicable")} '
            f'与登记数 {counts["not_applicable"]} 不一致')
    if registry.get('baseline_covered') != counts['baseline']:
        errors.append(
            f'baseline_covered={registry.get("baseline_covered")} 与基线登记数 '
            f'{counts["baseline"]} 不一致')
    return errors, counts


def run_checks(root: Path, registry: dict) -> dict[str, dict[str, Any]]:
    result: dict[str, dict[str, Any]] = {}
    groups = sorted({e.get('check') for e in registry.get('entries') or []
                     if e.get('check') in CHECKS})
    for group in groups:
        try:
            result.update(CHECKS[group](root))
        except Exception as exc:  # pragma: no cover - 单组失败不影响其余  # noqa: BLE001
            result[group] = _result('degraded', 0, f'{type(exc).__name__}: {exc}')
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='D7 历史一致性覆盖校验')
    parser.add_argument('--registry', type=Path, default=DEFAULT_REGISTRY)
    parser.add_argument('--root', type=Path, default=DEFAULT_ROOT)
    parser.add_argument('--out', type=Path, default=None)
    parser.add_argument('--check', action='store_true', help='只做覆盖矩阵自检')
    parser.add_argument('--run', action='store_true', help='执行数据判据')
    parser.add_argument('--strict', action='store_true', help='覆盖错误或 error/warning 违规时非零退出')
    args = parser.parse_args(argv)
    do_check = args.check or not args.run
    do_run = args.run or not args.check

    registry = json.loads(args.registry.read_text(encoding='utf-8'))
    errors, counts = validate_registry(registry)
    print(f'D7 覆盖：{counts["baseline"] + counts["added"]}/{sum(counts.values())} 已覆盖'
          f'（基线 {counts["baseline"]} + 新增 {counts["added"]}），'
          f'不适用 {counts["not_applicable"]}')
    for error in errors:
        print(f'ERROR {error}')

    results: dict[str, dict[str, Any]] = {}
    if do_run:
        results = run_checks(args.root, registry)
        severity = {e.get('table'): e.get('severity', 'warning')
                    for e in registry.get('entries') or [] if e.get('table')}
        failed = 0
        for table, item in sorted(results.items()):
            print(f'  {table}: {item["status"]} ({item["violations"]}) {item["detail"]}')
            if item['status'] != 'pass' and severity.get(table, 'warning') != 'info':
                failed += 1
        if args.out:
            args.out.mkdir(parents=True, exist_ok=True)
            payload = {'updated_at': dt.date.today().isoformat(),
                       'coverage': counts, 'errors': errors, 'results': results}
            (args.out / 'report.json').write_text(
                json.dumps(payload, ensure_ascii=False, indent=2), encoding='utf-8')
            print(f'报告：{args.out / "report.json"}')
        if failed:
            errors.append(f'{failed} 个非 info 级判据未通过')

    if do_check:
        print('覆盖矩阵自检通过' if not errors else f'覆盖矩阵自检失败：{len(errors)} 项')
    return 1 if (args.strict and errors) else 0


if __name__ == '__main__':
    sys.exit(main())
