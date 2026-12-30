#!/usr/bin/env python3

"""涨跌停价契约校验（只读）。

不变量
------
``meta/limit/daily`` 每行都同时落地了 ``prev_close``、``limit_pct``、
``limit_up_price``、``limit_down_price``。交易所口径下：

1. ``limit_up_price   == round_half_up(prev_close × (1 + limit_pct), 2)``
2. ``limit_down_price == round_half_up(prev_close × (1 - limit_pct), 2)``
3. ``limit_down_price <= prev_close <= limit_up_price``（涨跌幅非负时的必然顺序）

价格列是 0.01 的整数倍，所以「一致」的定义是：与上式重算值相差不超过
``LIMIT_PRICE_TOLERANCE``。阈值取 0.005（半分），理由：

* 交易所按「四舍五入到分」定价，两个价都恰好落在分位上；
* Float64 存储 2 位小数最大显示误差约 1e-12，远小于 0.005；
* 「错一分」的最小偏差是 0.01，0.005 恰好把浮点噪声与真实错位分开，
  既不会把一分钱错误放过去，也不会因表示误差误报。

只校验 ``prev_close>0``、``limit_pct`` 与两个价格均非空的行；新股首日按
发行价 144%/64% 定价的行 ``limit_pct`` 为空，天然跳过（口径不同，不适用本式）。

复刻生产口径
------------
``limit_board.py`` 批量用整数分计算，前收带 3 位以上小数的行（实测 17,712
行）改用 ``ExecutionRules.resolve_limit_price`` 的 Decimal 四舍五入。本模块
完全复刻这两条路径，否则会在那批历史前收上误报一分钱。

只读：不写 ``data/**``，报告落调用方指定目录。
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any, Iterable, Sequence

import polars as pl

from src.core.market_rules import ExecutionRules
from src.data.interval_semantics import is_open_end_value
from src.data.local_store.paths import scan_quotes
from src.data.quote_schema import quote_symbol_floor

#: 涨跌停价允许偏差（元）；0.005 = 半分，见模块文档
LIMIT_PRICE_TOLERANCE = 0.005
#: 默认扫描全部月分区
DEFAULT_LIMIT_GLOB = 'meta/limit/daily/limit_daily_[0-9]*.parquet'
#: 参与校验的最小列集合
_REQUIRED = ('trade_date', 'ts_code', 'prev_close', 'limit_pct',
             'limit_up_price', 'limit_down_price')

_VIOLATION_SCHEMA = {
    'trade_date': pl.Date,
    'ts_code': pl.Utf8,
    'field': pl.Utf8,
    'value': pl.Float64,
    'expected': pl.Float64,
    'detail': pl.Utf8,
}

#: 收盘价越界（第二类断言）的明细列
_CLOSE_VIOLATION_SCHEMA = {
    'trade_date': pl.Date,
    'ts_code': pl.Utf8,
    'close': pl.Float64,
    'limit_up_price': pl.Float64,
    'limit_down_price': pl.Float64,
    'exempt_reason': pl.Utf8,
}


@dataclass
class LimitBoundsReport:
    """一次涨跌停价契约校验的结果。"""

    files: int
    rows: int
    checked_rows: int
    up_mismatch: int
    down_mismatch: int
    order_violations: int
    elapsed_s: float
    violations: pl.DataFrame = field(
        default_factory=lambda: pl.DataFrame(schema=_VIOLATION_SCHEMA))
    close_checked: int = 0
    close_exempt: int = 0
    close_exempt_by_reason: dict[str, int] = field(default_factory=dict)
    close_violations: pl.DataFrame = field(
        default_factory=lambda: pl.DataFrame(schema=_CLOSE_VIOLATION_SCHEMA))
    residual_violations: pl.DataFrame = field(default_factory=pl.DataFrame)
    report_files: dict[str, str] = field(default_factory=dict)

    @property
    def total_violations(self) -> int:
        return self.violations.height

    def summary(self) -> dict[str, object]:
        return {
            'files': self.files,
            'rows': self.rows,
            'checked_rows': self.checked_rows,
            'up_mismatch': self.up_mismatch,
            'down_mismatch': self.down_mismatch,
            'order_violations': self.order_violations,
            'total_violations': self.total_violations,
            'close_checked': self.close_checked,
            'close_exempt': self.close_exempt,
            'close_exempt_by_reason': self.close_exempt_by_reason,
            'close_violations': self.close_violations.height,
            'tolerance': LIMIT_PRICE_TOLERANCE,
            'elapsed_s': round(self.elapsed_s, 3),
        }


def _resolve_files(root: Path, pattern: str, months: Sequence[str] | None
                   ) -> list[Path]:
    if months:
        base = root / 'meta' / 'limit' / 'daily'
        return [base / f'limit_daily_{month}.parquet' for month in months]
    return sorted(root.glob(pattern))


def expected_limit_prices(frame: pl.DataFrame) -> pl.DataFrame:
    """按生产口径重算涨跌停价，返回追加 ``_expected_up/_expected_down`` 的帧。

    与 ``limit_board._apply_marks`` 完全一致：参考价先按交易所口径四舍五入
    到分（``+0.5001`` 再向下取整，规避 47.145→4714.4999 的二进制截断），
    再乘幅度。此前对带分位小数前收走 ``resolve_limit_price``，会与交易所按
    「分位参考价」定价差一分（2026-12-02 统一为分位参考价）。
    """
    pre_c = ((pl.col('prev_close') * 100) + 0.5001).floor().cast(pl.Int64)
    pct = (pl.col('limit_pct') * 100).round(0).cast(pl.Int64)
    return frame.with_columns([
        (((pre_c * (100 + pct) + 50) // 100) / 100.0).alias('_expected_up'),
        (((pre_c * (100 - pct) + 50) // 100) / 100.0).alias('_expected_down'),
    ])


def evaluate_limit_bounds(frame: pl.DataFrame) -> tuple[int, pl.DataFrame]:
    """对一段涨跌停表校验契约，返回 (参与校验行数, 违规表)。"""
    missing = [column for column in _REQUIRED if column not in frame.columns]
    if missing:
        raise ValueError(f'涨跌停表缺少列: {missing}')
    applicable = frame.filter(
        pl.col('prev_close').is_not_null()
        & pl.col('prev_close').is_finite()
        & (pl.col('prev_close') > 0)
        & pl.col('limit_pct').is_not_null()
        & pl.col('limit_up_price').is_not_null()
        & pl.col('limit_down_price').is_not_null()
    )
    if applicable.is_empty():
        return 0, pl.DataFrame(schema=_VIOLATION_SCHEMA)

    work = expected_limit_prices(applicable)
    tol = LIMIT_PRICE_TOLERANCE
    up_bad = (pl.col('limit_up_price') - pl.col('_expected_up')).abs() > tol
    down_bad = (pl.col('limit_down_price') - pl.col('_expected_down')).abs() > tol
    order_bad = (
        (pl.col('limit_up_price') < pl.col('prev_close') - tol)
        | (pl.col('limit_down_price') > pl.col('prev_close') + tol)
    )

    outputs: list[pl.DataFrame] = []
    if work.filter(up_bad).height:
        bad = work.filter(up_bad)
        outputs.append(bad.select([
            pl.col('trade_date').cast(pl.Date),
            pl.col('ts_code'),
            pl.lit('limit_up_price').alias('field'),
            pl.col('limit_up_price').alias('value'),
            pl.col('_expected_up').alias('expected'),
            pl.concat_str([
                pl.lit('limit_up_price='),
                pl.col('limit_up_price').cast(pl.Utf8),
                pl.lit(' expected='), pl.col('_expected_up').cast(pl.Utf8),
                pl.lit(' prev_close='), pl.col('prev_close').cast(pl.Utf8),
                pl.lit(' limit_pct='), pl.col('limit_pct').cast(pl.Utf8),
            ], separator='').alias('detail'),
        ]))
    if work.filter(down_bad).height:
        bad = work.filter(down_bad)
        outputs.append(bad.select([
            pl.col('trade_date').cast(pl.Date),
            pl.col('ts_code'),
            pl.lit('limit_down_price').alias('field'),
            pl.col('limit_down_price').alias('value'),
            pl.col('_expected_down').alias('expected'),
            pl.concat_str([
                pl.lit('limit_down_price='),
                pl.col('limit_down_price').cast(pl.Utf8),
                pl.lit(' expected='), pl.col('_expected_down').cast(pl.Utf8),
                pl.lit(' prev_close='), pl.col('prev_close').cast(pl.Utf8),
                pl.lit(' limit_pct='), pl.col('limit_pct').cast(pl.Utf8),
            ], separator='').alias('detail'),
        ]))
    if work.filter(order_bad).height:
        bad = work.filter(order_bad)
        outputs.append(bad.select([
            pl.col('trade_date').cast(pl.Date),
            pl.col('ts_code'),
            pl.lit('limit_order').alias('field'),
            pl.col('limit_up_price').alias('value'),
            pl.col('limit_down_price').alias('expected'),
            pl.concat_str([
                pl.lit('prev_close='), pl.col('prev_close').cast(pl.Utf8),
                pl.lit(' down='), pl.col('limit_down_price').cast(pl.Utf8),
                pl.lit(' up='), pl.col('limit_up_price').cast(pl.Utf8),
            ], separator='').alias('detail'),
        ]))
    violations = (
        pl.concat(outputs, how='vertical_relaxed')
        if outputs else pl.DataFrame(schema=_VIOLATION_SCHEMA)
    )
    return work.height, violations


def evaluate_close_bounds(
        frame: pl.DataFrame) -> tuple[int, pl.DataFrame, pl.DataFrame]:
    """校验收盘价落在当日 [limit_down, limit_up] 内（白名单行除外）。

    ``frame`` 需含 ``trade_date/ts_code/close/limit_up_price/limit_down_price``
    与 ``exempt_reason``（白名单原因，空值表示不豁免）。返回
    ``(参与校验行数, 真实违规表, 白名单命中表)``。
    """
    required = ('trade_date', 'ts_code', 'close', 'limit_up_price',
                'limit_down_price', 'exempt_reason')
    missing = [column for column in required if column not in frame.columns]
    if missing:
        raise ValueError(f'收盘价校验缺少列: {missing}')
    applicable = frame.filter(
        pl.col('close').is_not_null() & pl.col('close').is_finite()
        & (pl.col('close') > 0)
        & pl.col('limit_up_price').is_not_null()
        & pl.col('limit_down_price').is_not_null()
        & (pl.col('suspended') != True)  # noqa: E712
    ) if 'suspended' in frame.columns else frame.filter(
        pl.col('close').is_not_null() & (pl.col('close') > 0)
        & pl.col('limit_up_price').is_not_null()
        & pl.col('limit_down_price').is_not_null())
    if applicable.is_empty():
        return 0, pl.DataFrame(schema=_CLOSE_VIOLATION_SCHEMA), \
            pl.DataFrame(schema=_CLOSE_VIOLATION_SCHEMA)
    tol = LIMIT_PRICE_TOLERANCE
    bad = applicable.filter(
        (pl.col('close') > pl.col('limit_up_price') + tol)
        | (pl.col('close') < pl.col('limit_down_price') - tol))
    columns = ['trade_date', 'ts_code', 'close', 'limit_up_price',
               'limit_down_price', 'exempt_reason']
    if bad.is_empty():
        empty = pl.DataFrame(schema=_CLOSE_VIOLATION_SCHEMA)
        return applicable.height, empty, empty
    bad = bad.with_columns(pl.col('exempt_reason').fill_null(''))
    exempt = bad.filter(pl.col('exempt_reason') != '').select(columns)
    violations = bad.filter(pl.col('exempt_reason') == '').select(columns)
    return applicable.height, violations, exempt


def _near_board_boundary(code: str, day: date) -> bool:
    """注册制/北交所分段边界前后 10 个交易日内，限幅口径切换期。"""
    from datetime import timedelta  # noqa: PLC0415

    prefix = code[:3]
    if prefix in ('300', '301') and abs((day - date(2020, 8, 24)).days) <= 10:
        return True
    if prefix in ('688', '689') and abs((day - date(2019, 7, 22)).days) <= 10:
        return True
    return bool((code.endswith('.BJ') or prefix == '920' or code[:1] in ('8', '4')) and abs((day - date(2021, 11, 15)).days) <= 10)


def _close_whitelists(base: Path) -> dict[str, Any]:
    """加载收盘价断言所需的停牌/除权/ST/退市/名称证据。"""
    susp = pl.read_parquet(base / 'meta' / 'suspension' /
                           'suspension_daily.parquet',
                           columns=['ts_code', 'trade_date', 'is_suspended'])
    susp_set = {(row['ts_code'], row['trade_date'])
                for row in susp.filter(pl.col('is_suspended')).iter_rows(named=True)}
    div = pl.read_parquet(base / 'factors' / 'stock_dividend.parquet',
                          columns=['ts_code', 'ex_date']).drop_nulls()
    div_set = set(zip(div['ts_code'].to_list(), div['ex_date'].to_list(), strict=False))
    sti = pl.read_parquet(base / 'meta' / 'st' / 'st_intervals.parquet',
                          columns=['ts_code', 'start_date', 'end_date'])
    st_switch: set[tuple[str, date]] = set()
    for row in sti.iter_rows(named=True):
        if row['start_date']:
            st_switch.add((row['ts_code'], row['start_date']))
        if row['end_date'] and not is_open_end_value(row['end_date']):
            st_switch.add((row['ts_code'], row['end_date']))
    basic = pl.read_parquet(base / 'meta' / 'stock_basic.parquet',
                            columns=['ts_code', 'delist_date'])
    delist = {row['ts_code']: row['delist_date']
              for row in basic.iter_rows(named=True)}
    nh = pl.read_parquet(base / 'meta' / 'name_history.parquet',
                         columns=['ts_code', 'name', 'start_date', 'end_date'])
    g_intervals: dict[str, list[tuple[date, date | None]]] = {}
    for row in nh.iter_rows(named=True):
        if row['start_date'] and row['name'] and row['name'].startswith('G'):
            g_intervals.setdefault(row['ts_code'], []).append(
                (row['start_date'], row['end_date']))
    return {'susp': susp_set, 'div': div_set, 'st_switch': st_switch,
            'delist': delist, 'g': g_intervals}


def _close_scan_quotes(base: Path, min_date: date | None) -> pl.DataFrame:
    """收盘越界扫描用的行情帧。

    ``prev_date`` 在**全量**行情上 shift 计算后再按 ``min_date`` 裁剪，因此范围
    收敛不影响白名单归因，结论与全表口径逐项一致。
    """
    quotes = (scan_quotes(base, 'stock',
                          min_files=quote_symbol_floor(base, 'stock'),
                          context='limit_bounds 收盘越界扫描')
              .select(['date', 'ts_code', 'close', 'pre_close'])
              .sort(['ts_code', 'date'])
              .with_columns(pl.col('date').shift(1).over('ts_code')
                            .alias('prev_date'))
              .collect())
    if min_date is not None:
        quotes = quotes.filter(pl.col('date') >= min_date)
    return quotes


def _close_band_scan(  # noqa: C901 - 边界扫描分支，拆分需单独成单
        base: Path, files: Sequence[Path],
        min_date: date | None = None,
) -> tuple[int, pl.DataFrame, pl.DataFrame, dict[str, int]]:
    """扫描收盘价越界，并按白名单归因。"""
    from datetime import timedelta  # noqa: PLC0415

    quotes = _close_scan_quotes(base, min_date)
    ctx = _close_whitelists(base)
    checked = 0
    detail: list[dict[str, Any]] = []
    for path in files:
        limit = pl.read_parquet(path, columns=[
            'trade_date', 'ts_code', 'prev_close', 'limit_up_price',
            'limit_down_price', 'listing_days', 'suspended'])
        joined = limit.join(quotes, left_on=['trade_date', 'ts_code'],
                            right_on=['date', 'ts_code'], how='inner')
        joined = joined.filter(pl.col('close').is_not_null()
                               & (pl.col('close') > 0)
                               & (pl.col('suspended') != True))  # noqa: E712
        if joined.is_empty():
            continue
        checked += joined.height
        bad = joined.filter(
            (pl.col('close') > pl.col('limit_up_price') + LIMIT_PRICE_TOLERANCE)
            | (pl.col('close') < pl.col('limit_down_price') - LIMIT_PRICE_TOLERANCE))
        if bad.is_empty():
            continue
        for row in bad.to_dicts():
            code, day = row['ts_code'], row['trade_date']
            reason = ''
            if abs((row['pre_close'] or 0) - (row['prev_close'] or 0)) > 0.005:
                reason = 'prev_close_source_mismatch'
            elif (code, day) in ctx['susp']:
                reason = 'suspended'
            elif (code, day) in ctx['div']:
                reason = 'ex_rights'
            elif row['listing_days'] is not None and row['listing_days'] <= 5:
                reason = 'new_listing'
            elif (ctx['delist'].get(code) is not None
                  and day <= ctx['delist'][code] <= day + timedelta(days=30)):
                reason = 'delist_period'
            elif (code, day) in ctx['st_switch']:
                reason = 'st_switch'
            elif (row['prev_date'] is not None
                  and (day - row['prev_date']).days >= 30):
                reason = 'resume_after_long_suspension'
            elif day <= date(2006, 12, 31) and any(
                    start <= day and (end is None or day <= end)
                    for start, end in ctx['g'].get(code, [])):
                reason = 'g_share_reform'
            elif _near_board_boundary(code, day):
                reason = 'board_segment_boundary'
            detail.append({
                'trade_date': day, 'ts_code': code, 'close': row['close'],
                'limit_up_price': row['limit_up_price'],
                'limit_down_price': row['limit_down_price'],
                'exempt_reason': reason,
            })
    frame = (pl.DataFrame(detail, schema=_CLOSE_VIOLATION_SCHEMA)
             if detail else pl.DataFrame(schema=_CLOSE_VIOLATION_SCHEMA))
    violations = frame.filter(pl.col('exempt_reason') == '')
    exempt = frame.filter(pl.col('exempt_reason') != '')
    counts: dict[str, int] = {}
    if not exempt.is_empty():
        for reason, count in exempt.group_by('exempt_reason').len().iter_rows():
            counts[reason] = int(count)
    return checked, violations, exempt, counts


def scan_limit_bounds(root: Path | str,
                      months: Iterable[str] | None = None,
                      pattern: str = DEFAULT_LIMIT_GLOB,
                      check_close: bool = True,
                      min_date: date | None = None) -> LimitBoundsReport:
    """扫描涨跌停表并校验契约。

    ``months`` 缺省为全表（全部月分区）；给定 ``YYYYMM`` 序列时只校验这些分区
    （范围收敛口径，见 ``src/data/quality/limit_contract_scope.py``）。
    ``min_date`` 进一步把收盘价越界扫描的行情裁到该日之后（只影响成本，不影响
    归因：``prev_date`` 仍在全量行情上算）。
    """
    started = time.perf_counter()
    base = Path(root)
    files = _resolve_files(base, pattern, list(months) if months else None)
    if not files:
        raise FileNotFoundError(
            f'未找到涨跌停表: {base / pattern}；请先执行 tools/build_limit_board.py')
    present = [path for path in files if path.is_file()]
    if not present:
        raise FileNotFoundError(f'涨跌停月分区文件均不存在: {files[:3]}')

    frame = (pl.scan_parquet([str(path) for path in present])
             .select(list(_REQUIRED) + ['limit_basis']).collect())
    checked, violations = evaluate_limit_bounds(frame)
    # 残差口径：basis 为空 / 有幅度没价格 / 置空未标依据（只报告，不阻断契约）
    from src.data.quality.limit_residual import scan_limit_consistency  # noqa: PLC0415
    residual_violations = scan_limit_consistency(frame)
    up_mismatch = int((violations['field'] == 'limit_up_price').sum())
    down_mismatch = int((violations['field'] == 'limit_down_price').sum())
    order_violations = int((violations['field'] == 'limit_order').sum())
    close_checked = close_exempt = 0
    close_violations = pl.DataFrame(schema=_CLOSE_VIOLATION_SCHEMA)
    close_counts: dict[str, int] = {}
    if check_close and (base / 'quotes' / 'stock').is_dir():
        close_checked, close_violations, close_exempt_frame, close_counts = \
            _close_band_scan(base, present, min_date=min_date)
        close_exempt = close_exempt_frame.height
    return LimitBoundsReport(
        files=len(present),
        rows=frame.height,
        checked_rows=checked,
        up_mismatch=up_mismatch,
        down_mismatch=down_mismatch,
        order_violations=order_violations,
        elapsed_s=time.perf_counter() - started,
        violations=violations,
        close_checked=close_checked,
        close_exempt=close_exempt,
        close_exempt_by_reason=close_counts,
        close_violations=close_violations,
        residual_violations=residual_violations,
    )


def write_report(report: LimitBoundsReport, output_dir: Path | str,
                 stamp: str | None = None) -> dict[str, str]:
    """把违规明细写成 CSV，返回文件路径。"""
    target = Path(output_dir)
    target.mkdir(parents=True, exist_ok=True)
    stamp = stamp or datetime.now().strftime('%Y%m%d_%H%M%S')
    path = target / f'limit_bounds_{stamp}.csv'
    report.violations.write_csv(path)
    files = {'violations_csv': str(path)}
    if report.close_violations.height:
        close_path = target / f'limit_close_bounds_{stamp}.csv'
        report.close_violations.write_csv(close_path)
        files['close_violations_csv'] = str(close_path)
    report.report_files = files
    return report.report_files


__all__ = [
    'DEFAULT_LIMIT_GLOB',
    'LIMIT_PRICE_TOLERANCE',
    'LimitBoundsReport',
    'evaluate_close_bounds',
    'evaluate_limit_bounds',
    'expected_limit_prices',
    'scan_limit_bounds',
    'write_report',
]
