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
from datetime import datetime
from pathlib import Path
from typing import Iterable, Sequence

import polars as pl

from src.core.market_rules import ExecutionRules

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

    与 ``limit_board._apply_marks`` 完全一致：正常前收走整数分批量公式，
    前收带分位以下小数的行走 ``ExecutionRules.resolve_limit_price``。
    """
    work = frame.with_row_index('_rid')
    pre_c = (pl.col('prev_close') * 100).round(0).cast(pl.Int64)
    pct = (pl.col('limit_pct') * 100).round(0).cast(pl.Int64)
    work = work.with_columns([
        (((pre_c * (100 + pct) + 50) // 100) / 100.0).alias('_expected_up'),
        (((pre_c * (100 - pct) + 50) // 100) / 100.0).alias('_expected_down'),
        ((pl.col('prev_close') * 100 - pre_c).abs() > 1e-6).alias('_odd_pre'),
    ])
    odd = work.filter(pl.col('_odd_pre'))
    if odd.height:
        rows = []
        for rid, prev, pct_value in odd.select(
                ['_rid', 'prev_close', 'limit_pct']).iter_rows():
            limit = float(pct_value)
            rows.append((
                rid,
                ExecutionRules.resolve_limit_price(prev, limit, 'buy'),
                ExecutionRules.resolve_limit_price(prev, limit, 'sell'),
            ))
        fix = pl.DataFrame(
            rows, schema={'_rid': pl.UInt32, '_odd_up': pl.Float64,
                          '_odd_down': pl.Float64}, orient='row')
        work = work.join(fix, on='_rid', how='left').with_columns([
            pl.when(pl.col('_odd_pre')).then(pl.col('_odd_up'))
            .otherwise(pl.col('_expected_up')).alias('_expected_up'),
            pl.when(pl.col('_odd_pre')).then(pl.col('_odd_down'))
            .otherwise(pl.col('_expected_down')).alias('_expected_down'),
        ])
    return work.drop('_rid')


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


def scan_limit_bounds(root: Path | str,
                      months: Iterable[str] | None = None,
                      pattern: str = DEFAULT_LIMIT_GLOB) -> LimitBoundsReport:
    """全量（默认全部月分区）扫描涨跌停表并校验契约。"""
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
             .select(list(_REQUIRED)).collect())
    checked, violations = evaluate_limit_bounds(frame)
    up_mismatch = int((violations['field'] == 'limit_up_price').sum())
    down_mismatch = int((violations['field'] == 'limit_down_price').sum())
    order_violations = int((violations['field'] == 'limit_order').sum())
    return LimitBoundsReport(
        files=len(present),
        rows=frame.height,
        checked_rows=checked,
        up_mismatch=up_mismatch,
        down_mismatch=down_mismatch,
        order_violations=order_violations,
        elapsed_s=time.perf_counter() - started,
        violations=violations,
    )


def write_report(report: LimitBoundsReport, output_dir: Path | str,
                 stamp: str | None = None) -> dict[str, str]:
    """把违规明细写成 CSV，返回文件路径。"""
    target = Path(output_dir)
    target.mkdir(parents=True, exist_ok=True)
    stamp = stamp or datetime.now().strftime('%Y%m%d_%H%M%S')
    path = target / f'limit_bounds_{stamp}.csv'
    report.violations.write_csv(path)
    report.report_files = {'violations_csv': str(path)}
    return report.report_files


__all__ = [
    'DEFAULT_LIMIT_GLOB',
    'LIMIT_PRICE_TOLERANCE',
    'LimitBoundsReport',
    'evaluate_limit_bounds',
    'expected_limit_prices',
    'scan_limit_bounds',
    'write_report',
]
