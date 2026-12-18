#!/usr/bin/env python3

"""核心表级硬不变量守卫：每条不变量一次扫描即可判定，fail 即非零退出。

覆盖的首批核心表（其余表留扩展位，加一条 ``Check`` 即可）::

    quotes_stock        个股日线（quotes/stock/*/*.parquet）
    quotes_index        指数日线（quotes/index/*/*.parquet）
    stock_adj_factor    个股复权因子快照
    stock_dividend      分红送转
    industry_pit_sw     申万行业 PIT 区间表
    financials_income / financials_balance / financials_cashflow  财务三表
    margin_detail       融资融券明细（按月分区）
    suspension_daily    停复牌日表
    trading_calendar    官方未来交易日历

判定口径（与 ``00-core.md`` 决策授权一致，不在此处放宽）::

    - 每条结果只三态：``pass`` / ``unknown`` / ``fail``；
    - **分母为 0 一律 unknown**：表缺失、空表、或判据本身没有可比对的行
      （如停牌表为空时「停牌日正成交量」无从判定），都不算 pass；
    - 只有结构性不该为 0 的量才 fail：阈值写死在 ``CHECKS`` 里，
      违规数默认必须为 0；覆盖率类（下限）阈值为「不低于上一版」基线；
    - 不变量只读 ``data/``，只写 ``logs/table_invariants_baseline.json``
      （覆盖率基线，只增不减：缩小即持续 fail，直到数据恢复或人工确认后重置）。

用法::

    .venv\\Scripts\\python.exe tools/table_invariants.py            # 全量
    .venv\\Scripts\\python.exe tools/table_invariants.py --json     # 机读
    .venv\\Scripts\\python.exe tools/table_invariants.py --only quotes_stock,margin_detail
"""

from __future__ import annotations

import argparse
import json
import operator
import sys
from dataclasses import dataclass, field
from datetime import date
from functools import reduce
from pathlib import Path
from typing import Any, Callable

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_STORE = ROOT / 'data' / 'local_store'
DEFAULT_BASELINE = ROOT / 'logs' / 'table_invariants_baseline.json'

#: 财务三表共用同一组不变量，表名只用于输出定位。
_FINANCIAL_TABLES: tuple[tuple[str, str], ...] = (
    ('financials_income', 'income'),
    ('financials_balance', 'balance'),
    ('financials_cashflow', 'cashflow'),
)

#: 两融明细的六个金额列都必须非负。
_MARGIN_AMOUNTS: tuple[str, ...] = ('rzye', 'rzmre', 'rzche', 'rqye', 'rzrqye', 'rqyl')


@dataclass
class Metric:
    """一张表的扫描结果；``rows`` 兼作该表所有判据的分母。"""

    rows: int = 0
    values: dict[str, int] = field(default_factory=dict)
    detail: str = ''


@dataclass
class _Ctx:
    root: Path
    baseline: dict[str, int]
    cache: dict[str, Metric] = field(default_factory=dict)


@dataclass(frozen=True)
class Check:
    table: str
    key: str
    title: str
    metric: str
    field: str
    mode: str = 'zero'  # zero = 违规数必须为 0；floor = 不得低于基线
    detail_fields: tuple[str, ...] = ()


@dataclass
class Result:
    table: str
    key: str
    title: str
    observed: int
    denominator: int
    threshold: int | None
    status: str
    detail: str = ''

    def as_dict(self) -> dict[str, Any]:
        return {
            'table': self.table,
            'key': self.key,
            'assertion': self.title,
            'observed': self.observed,
            'denominator': self.denominator,
            'threshold': self.threshold,
            'status': self.status,
            'detail': self.detail,
        }

    def render(self) -> str:
        threshold = '—' if self.threshold is None else str(self.threshold)
        line = (f'[{self.status.upper()}] {self.table} | {self.title} | '
                f'实测={self.observed} 阈值={threshold} 分母={self.denominator}')
        return f'{line} | {self.detail}' if self.detail else line


# ----------------------------------------------------------------------
# 扫描实现：一张表一次扫描，结果缓存在 _Ctx.cache
# ----------------------------------------------------------------------
def _files(path: Path, pattern: str) -> list[Path]:
    return sorted(path.rglob(pattern)) if path.is_dir() else []


def _metric_quotes_stock(ctx: _Ctx) -> Metric:
    files = _files(ctx.root / 'quotes' / 'stock', '*.parquet')
    if not files:
        return Metric()
    lf = pl.scan_parquet([str(f) for f in files])
    agg = lf.select(
        pl.len().alias('rows'),
        (pl.col('open').is_null() | pl.col('high').is_null()
         | pl.col('low').is_null() | pl.col('close').is_null()
         | pl.col('volume').is_null()).sum().alias('required_null'),
        ((pl.col('high') < pl.col('low')) | (pl.col('close') <= 0)
         | (pl.col('volume') < 0)).sum().alias('price_bad'),
        (pl.col('qfq_factor').is_null()
         | pl.col('hfq_factor').is_null()).sum().alias('factor_null'),
        (pl.len() - pl.struct(['ts_code', 'date']).n_unique()).alias('dup_key'),
    ).collect()
    rows = int(agg['rows'][0])
    values = {k: int(agg[k][0]) for k in agg.columns if k != 'rows'}
    # 零成交日必须被停牌表 / 隐含停牌表覆盖
    uncovered = -1
    known_frames = []
    for rel in ('meta/suspension/suspension_daily.parquet',
                'meta/suspension/implied_suspension.parquet'):
        path = ctx.root / rel
        if path.is_file():
            known_frames.append(
                pl.scan_parquet(str(path)).select(
                    pl.col('ts_code'),
                    pl.col('trade_date').cast(pl.Utf8).alias('d')))
    if known_frames:
        zero = lf.filter(pl.col('volume') == 0).select(
            pl.col('ts_code'), pl.col('date').cast(pl.Utf8).alias('d'))
        uncovered = int(
            zero.join(pl.concat(known_frames).unique(), on=['ts_code', 'd'],
                      how='anti').select(pl.len()).collect().item())
    values['zero_volume_uncovered'] = uncovered
    return Metric(rows=rows, values=values)


def _metric_quotes_index(ctx: _Ctx) -> Metric:
    files = _files(ctx.root / 'quotes' / 'index', '*.parquet')
    if not files:
        return Metric()
    lf = pl.scan_parquet([str(f) for f in files])
    agg = lf.select(
        pl.len().alias('rows'),
        ((pl.col('high') < pl.col('low')) | (pl.col('close') <= 0)
         | (pl.col('volume') < 0)).sum().alias('price_bad'),
        (pl.col('qfq_factor').is_null()
         | pl.col('hfq_factor').is_null()).sum().alias('factor_null'),
        (pl.len() - pl.struct(['ts_code', 'date']).n_unique()).alias('dup_key'),
    ).collect()
    return Metric(rows=int(agg['rows'][0]),
                  values={k: int(agg[k][0]) for k in agg.columns if k != 'rows'})


def _metric_adj_factor(ctx: _Ctx) -> Metric:
    path = ctx.root / 'factors' / 'stock_adj_factor.parquet'
    if not path.is_file():
        return Metric()
    lf = pl.scan_parquet(str(path))
    agg = lf.select(
        pl.len().alias('rows'),
        (pl.col('qfq_factor').is_null() | (pl.col('qfq_factor') <= 0)
         | pl.col('hfq_factor').is_null()
         | (pl.col('hfq_factor') <= 0)).sum().alias('factor_bad'),
        (pl.len() - pl.struct(['ts_code', 'trade_date']).n_unique()).alias('dup_key'),
    ).collect()
    rows = int(agg['rows'][0])
    factor_codes = set(lf.select(pl.col('ts_code').unique())
                       .collect()['ts_code'].to_list())
    quote_codes = {p.name.split('.parquet')[0]
                   for p in _files(ctx.root / 'quotes' / 'stock', '*.parquet')}
    values = {k: int(agg[k][0]) for k in agg.columns if k != 'rows'}
    values['quotes_codes'] = len(quote_codes)
    values['missing_codes'] = len(quote_codes - factor_codes)
    return Metric(rows=rows, values=values)


def _metric_dividend(ctx: _Ctx) -> Metric:
    path = ctx.root / 'factors' / 'stock_dividend.parquet'
    if not path.is_file():
        return Metric()
    df = pl.read_parquet(str(path))
    if df.height == 0:
        return Metric()
    ex = pl.col('ex_date').cast(pl.Utf8).str.to_date('%Y-%m-%d', strict=False)
    pay = pl.col('pay_date').cast(pl.Utf8).str.to_date('%Y-%m-%d', strict=False)
    implemented = pl.col('progress').fill_null('').str.contains('实施')
    has_rights = ((pl.col('cash_div').fill_null(0) > 0)
                  | (pl.col('share_div').fill_null(0) > 0))
    values = {
        'implemented_no_ex': df.filter(
            implemented & has_rights & ex.is_null()).height,
        'pay_before_ex': df.filter(
            ex.is_not_null() & pay.is_not_null() & (pay < ex)).height,
        'dup_row': df.height - df.unique(
            ['ts_code', 'ex_date', 'cash_div', 'share_div']).height,
    }
    return Metric(rows=df.height, values=values)


def _metric_pit(ctx: _Ctx) -> Metric:
    path = ctx.root / 'meta' / 'industry_pit' / 'industry_pit_sw.parquet'
    if not path.is_file():
        return Metric()
    df = pl.read_parquet(str(path))
    if df.height == 0:
        return Metric()
    ordered = df.sort(['ts_code', 'in_date']).with_columns(
        pl.col('in_date').shift(-1).over('ts_code').alias('next_in'))
    overlap = ordered.filter(
        pl.col('next_in').is_not_null()
        & (pl.col('out_date').fill_null(date(9999, 12, 31))
           > pl.col('next_in'))).height
    values = {
        'in_null': int(df['in_date'].is_null().sum()),
        'range_bad': df.filter(
            pl.col('in_date').is_null()
            | (pl.col('out_date').is_not_null()
               & (pl.col('in_date') > pl.col('out_date')))).height,
        'overlap': overlap,
        'dup_key': df.height - df.unique(['ts_code', 'in_date']).height,
        'codes': df['ts_code'].n_unique(),
    }
    sidecar = path.parent / 'industry_pit_sw_coverage.json'
    values['sidecar_codes'] = 0
    if sidecar.is_file():
        try:
            payload = json.loads(sidecar.read_text(encoding='utf-8'))
            values['sidecar_codes'] = int(payload.get('codes') or 0)
        except (ValueError, OSError):
            values['sidecar_codes'] = 0
    return Metric(rows=df.height, values=values)


def _metric_financials(ctx: _Ctx, table: str) -> Metric:
    path = ctx.root / 'meta' / 'financials' / f'{table}.parquet'
    if not path.is_file():
        return Metric()
    lf = pl.scan_parquet(str(path))
    ann = pl.col('ann_date').cast(pl.Date, strict=False)
    end = pl.col('end_date').cast(pl.Date, strict=False)
    agg = lf.select(
        pl.len().alias('rows'),
        ann.is_null().sum().alias('ann_null'),
        (ann.is_not_null() & (ann < end)).sum().alias('ann_before_period'),
        (ann > pl.lit(date.today())).sum().alias('ann_future'),
        (pl.len() - pl.struct(['ts_code', 'end_date']).n_unique()).alias('dup_key'),
        (end.is_null()
         | ~end.dt.month().is_in([3, 6, 9, 12])).sum().alias('period_bad'),
    ).collect()
    return Metric(rows=int(agg['rows'][0]),
                  values={k: int(agg[k][0]) for k in agg.columns if k != 'rows'})


def _metric_margin(ctx: _Ctx) -> Metric:
    files = _files(ctx.root / 'meta' / 'margin_detail',
                   'margin_detail_[0-9]*.parquet')
    if not files:
        return Metric()
    lf = pl.scan_parquet([str(f) for f in files])
    neg_expr = reduce(operator.add,
                      [(pl.col(col) < 0).sum() for col in _MARGIN_AMOUNTS])
    agg = lf.select(
        pl.len().alias('rows'),
        (pl.len() - pl.struct(['trade_date', 'ts_code']).n_unique()).alias('dup_key'),
        neg_expr.alias('amount_neg'),
    ).collect()
    rows = int(agg['rows'][0])
    values = {k: int(agg[k][0]) for k in agg.columns if k != 'rows'}
    cal_path = ctx.root / 'quotes' / 'index' / 'sh' / '000001.SH.parquet'
    values['dates_not_in_calendar'] = -1
    if cal_path.is_file():
        cal = pl.scan_parquet(str(cal_path)).select(
            pl.col('date').cast(pl.Utf8).alias('d')).unique()
        dates = lf.select(pl.col('trade_date').cast(pl.Utf8).alias('d')).unique()
        values['dates_not_in_calendar'] = int(
            dates.join(cal, on='d', how='anti').select(pl.len()).collect().item())
    return Metric(rows=rows, values=values)


def _metric_suspension(ctx: _Ctx) -> Metric:
    path = ctx.root / 'meta' / 'suspension' / 'suspension_daily.parquet'
    if not path.is_file():
        return Metric()
    lf = pl.scan_parquet(str(path))
    agg = lf.select(
        pl.len().alias('rows'),
        (~pl.col('is_suspended').fill_null(False)).sum().alias('not_suspended'),
        (pl.len() - pl.struct(['ts_code', 'trade_date']).n_unique()).alias('dup_key'),
    ).collect()
    rows = int(agg['rows'][0])
    values = {k: int(agg[k][0]) for k in agg.columns if k != 'rows'}
    values['positive_volume'] = -1
    quotes = _files(ctx.root / 'quotes' / 'stock', '*.parquet')
    if quotes:
        q = pl.scan_parquet([str(f) for f in quotes]).filter(
            pl.col('volume') > 0).select(
            pl.col('ts_code'), pl.col('date').cast(pl.Utf8).alias('d'))
        s = lf.select(pl.col('ts_code'),
                      pl.col('trade_date').cast(pl.Utf8).alias('d'))
        values['positive_volume'] = int(
            s.join(q, on=['ts_code', 'd'], how='inner')
            .select(pl.len()).collect().item())
    return Metric(rows=rows, values=values)


def _metric_calendar(ctx: _Ctx) -> Metric:
    path = ctx.root / 'meta' / 'trading_calendar' / 'official_future.parquet'
    if not path.is_file():
        return Metric()
    lf = pl.scan_parquet(str(path))
    td = pl.col('trade_date').cast(pl.Date, strict=False)
    agg = lf.select(
        pl.len().alias('rows'),
        td.is_null().sum().alias('date_null'),
        (pl.len() - pl.col('trade_date').n_unique()).alias('dup_key'),
        (td.dt.weekday().is_in([6, 7])).sum().alias('weekend'),
    ).collect()
    return Metric(rows=int(agg['rows'][0]),
                  values={k: int(agg[k][0]) for k in agg.columns if k != 'rows'})


_METRICS: dict[str, Callable[[_Ctx], Metric]] = {
    'quotes_stock': _metric_quotes_stock,
    'quotes_index': _metric_quotes_index,
    'stock_adj_factor': _metric_adj_factor,
    'stock_dividend': _metric_dividend,
    'industry_pit_sw': _metric_pit,
    'margin_detail': _metric_margin,
    'suspension_daily': _metric_suspension,
    'trading_calendar': _metric_calendar,
    **{name: (lambda ctx, table=table: _metric_financials(ctx, table))
       for name, table in _FINANCIAL_TABLES},
}


def _metric(ctx: _Ctx, name: str) -> Metric:
    if name not in ctx.cache:
        try:
            ctx.cache[name] = _METRICS[name](ctx)
        except Exception as exc:  # noqa: BLE001 - 扫描失败按 unknown，不冒充 pass
            ctx.cache[name] = Metric(rows=0, detail=f'{type(exc).__name__}: {exc}'[:120])
    return ctx.cache[name]


# ----------------------------------------------------------------------
# 不变量清单（首批核心主表）
# ----------------------------------------------------------------------
CHECKS: tuple[Check, ...] = (
    # 个 股 日 线 ------------------------------------------------------
    Check('quotes_stock', 'quotes_stock.required_not_null',
          '开高低收/成交量不得为空', 'quotes_stock', 'required_null'),
    Check('quotes_stock', 'quotes_stock.price_coherent',
          'high>=low 且 close>0 且 volume>=0', 'quotes_stock', 'price_bad'),
    Check('quotes_stock', 'quotes_stock.factor_present',
          '内嵌复权因子 qfq/hfq 不得为空', 'quotes_stock', 'factor_null'),
    Check('quotes_stock', 'quotes_stock.key_unique',
          '(ts_code, date) 跨分片唯一', 'quotes_stock', 'dup_key'),
    Check('quotes_stock', 'quotes_stock.zero_volume_covered',
          '零成交日必须被停牌表/隐含停牌覆盖', 'quotes_stock',
          'zero_volume_uncovered'),
    # 指 数 日 线 ------------------------------------------------------
    Check('quotes_index', 'quotes_index.price_coherent',
          'high>=low 且 close>0 且 volume>=0', 'quotes_index', 'price_bad'),
    Check('quotes_index', 'quotes_index.factor_present',
          '内嵌复权因子 qfq/hfq 不得为空', 'quotes_index', 'factor_null'),
    Check('quotes_index', 'quotes_index.key_unique',
          '(ts_code, date) 跨分片唯一', 'quotes_index', 'dup_key'),
    # 复 权 因 子 ------------------------------------------------------
    Check('stock_adj_factor', 'stock_adj_factor.factor_positive',
          'qfq/hfq 非空且大于 0', 'stock_adj_factor', 'factor_bad'),
    Check('stock_adj_factor', 'stock_adj_factor.key_unique',
          '(ts_code, trade_date) 唯一', 'stock_adj_factor', 'dup_key'),
    Check('stock_adj_factor', 'stock_adj_factor.covers_quotes',
          '行情分片代码必须有因子记录', 'stock_adj_factor', 'missing_codes'),
    # 分 红 送 转 ------------------------------------------------------
    Check('stock_dividend', 'stock_dividend.implemented_has_ex',
          '已实施方案（有现金/送股）必须有 ex_date', 'stock_dividend',
          'implemented_no_ex'),
    Check('stock_dividend', 'stock_dividend.pay_after_ex',
          'pay_date 不得早于 ex_date', 'stock_dividend', 'pay_before_ex'),
    Check('stock_dividend', 'stock_dividend.no_exact_dup',
          '(ts_code, ex_date, cash, share) 不得完全重复', 'stock_dividend',
          'dup_row'),
    # 行 业 P I T ------------------------------------------------------
    Check('industry_pit_sw', 'industry_pit_sw.range_coherent',
          'in_date 非空且 in_date<=out_date', 'industry_pit_sw', 'range_bad'),
    Check('industry_pit_sw', 'industry_pit_sw.intervals_disjoint',
          '同代码行业区间不得重叠', 'industry_pit_sw', 'overlap'),
    Check('industry_pit_sw', 'industry_pit_sw.key_unique',
          '(ts_code, in_date) 唯一', 'industry_pit_sw', 'dup_key'),
    Check('industry_pit_sw', 'industry_pit_sw.coverage_not_shrink',
          '覆盖个股数不得低于上一版（缩水即 fail）', 'industry_pit_sw',
          'codes', mode='floor'),
    # 财 务 三 表 ------------------------------------------------------
    *(
        Check(table, f'{table}.{field}', title, table, field)
        for table, _ in _FINANCIAL_TABLES
        for field, title in (
            ('ann_null', '公告日 ann_date 不得为空'),
            ('ann_before_period', '公告日不得早于报告期 end_date'),
            ('ann_future', '公告日不得晚于今天'),
            ('dup_key', '(ts_code, end_date) 唯一'),
            ('period_bad', '报告期必须是季末（3/6/9/12 月）'),
        )
    ),
    # 两 融 明 细 ------------------------------------------------------
    Check('margin_detail', 'margin_detail.key_unique',
          '(trade_date, ts_code) 唯一', 'margin_detail', 'dup_key'),
    Check('margin_detail', 'margin_detail.amount_non_negative',
          '融资融券六个金额列不得为负', 'margin_detail', 'amount_neg'),
    Check('margin_detail', 'margin_detail.dates_on_calendar',
          'trade_date 必须是交易日（上证指数 bar 日）', 'margin_detail',
          'dates_not_in_calendar'),
    # 停 复 牌 ---------------------------------------------------------
    Check('suspension_daily', 'suspension_daily.key_unique',
          '(ts_code, trade_date) 唯一', 'suspension_daily', 'dup_key'),
    Check('suspension_daily', 'suspension_daily.only_suspended',
          '表内 is_suspended 必须全为真', 'suspension_daily', 'not_suspended'),
    Check('suspension_daily', 'suspension_daily.no_positive_volume',
          '停牌日不得有正成交量（与行情矛盾）', 'suspension_daily',
          'positive_volume'),
    # 交 易 日 历 ------------------------------------------------------
    Check('trading_calendar', 'trading_calendar.date_not_null',
          '官方未来日历 trade_date 不得为空', 'trading_calendar', 'date_null'),
    Check('trading_calendar', 'trading_calendar.key_unique',
          '官方未来日历 trade_date 唯一', 'trading_calendar', 'dup_key'),
    Check('trading_calendar', 'trading_calendar.no_weekend',
          '官方未来日历不得含周末', 'trading_calendar', 'weekend'),
)


# ----------------------------------------------------------------------
# 判定
# ----------------------------------------------------------------------
def _load_baseline(path: Path | None) -> dict[str, int]:
    if not path or not path.is_file():
        return {}
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except (ValueError, OSError):
        return {}
    return {str(k): int(v) for k, v in (payload or {}).items()
            if isinstance(v, (int, float))}


def _save_baseline(path: Path | None, values: dict[str, int]) -> None:
    if not path:
        return
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(values, ensure_ascii=False, indent=2,
                                   sort_keys=True), encoding='utf-8')
    except OSError:
        pass


def _evaluate_floor(ctx: _Ctx, check: Check, metric: Metric) -> Result:
    observed = metric.values.get(check.field, 0)
    floors = [int(ctx.baseline.get(check.key, 0) or 0)]
    sidecar = metric.values.get('sidecar_codes', 0)
    if sidecar:
        floors.append(int(sidecar))
    floor = max(floors)
    if floor == 0 or metric.rows == 0:
        return Result(check.table, check.key, check.title, observed, 0, None,
                      'unknown', metric.detail or '无上一版基线可比较')
    status = 'pass' if observed >= floor else 'fail'
    detail = (f'基线={floor}（上一版 {ctx.baseline.get(check.key, 0)}'
              f' / 侧车 {sidecar}）')
    return Result(check.table, check.key, check.title, observed, floor, floor,
                  status, detail)


def _evaluate_zero(ctx: _Ctx, check: Check, metric: Metric) -> Result:
    observed = metric.values.get(check.field)
    if observed is None or observed < 0 or metric.rows == 0:
        reason = metric.detail or ('空表/判据分母为 0' if metric.rows == 0 else
                                   '缺可比对的停牌/日历输入')
        return Result(check.table, check.key, check.title,
                      0 if observed is None else observed, 0, 0, 'unknown',
                      reason)
    status = 'pass' if observed == 0 else 'fail'
    return Result(check.table, check.key, check.title, observed, metric.rows, 0,
                  status)


def evaluate(root: Path | str = DEFAULT_STORE, baseline: Path | str | None =
             DEFAULT_BASELINE, only: set[str] | None = None) -> list[Result]:
    """跑全部（或 ``only`` 指定的表）不变量，返回逐条结果。"""
    root = Path(root)
    baseline_path = Path(baseline) if baseline else None
    ctx = _Ctx(root=root, baseline=_load_baseline(baseline_path))
    checks = [c for c in CHECKS if not only or c.table in only]
    results: list[Result] = []
    for check in checks:
        metric = _metric(ctx, check.metric)
        if check.mode == 'floor':
            results.append(_evaluate_floor(ctx, check, metric))
        else:
            results.append(_evaluate_zero(ctx, check, metric))
    # 覆盖率基线只增不减：通过时抬高基线，fail 时保留旧基线继续红
    updated = dict(ctx.baseline)
    for check, result in zip(checks, results, strict=False):
        if check.mode == 'floor' and result.status == 'pass':
            updated[check.key] = max(int(updated.get(check.key, 0)),
                                     result.observed)
    if baseline_path and updated != ctx.baseline:
        _save_baseline(baseline_path, updated)
    return results


def summarise(results: list[Result]) -> dict[str, Any]:
    counts = {'pass': 0, 'unknown': 0, 'fail': 0}
    for item in results:
        counts[item.status] = counts.get(item.status, 0) + 1
    return {
        'total': len(results),
        'pass': counts['pass'],
        'unknown': counts['unknown'],
        'fail': counts['fail'],
        'tables': len({item.table for item in results}),
        'failed': [item.as_dict() for item in results if item.status == 'fail'],
        'unknowns': [item.as_dict() for item in results
                     if item.status == 'unknown'],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='核心表级硬不变量守卫')
    parser.add_argument('--root', default=str(DEFAULT_STORE))
    parser.add_argument('--baseline', default=str(DEFAULT_BASELINE))
    parser.add_argument('--only', default='',
                        help='逗号分隔的表名，只跑这些表')
    parser.add_argument('--json', action='store_true')
    args = parser.parse_args(argv)

    only = {item.strip() for item in args.only.split(',') if item.strip()}
    results = evaluate(args.root, args.baseline, only or None)
    summary = summarise(results)
    if args.json:
        print(json.dumps({'summary': summary,
                          'results': [item.as_dict() for item in results]},
                         ensure_ascii=False, indent=2))
    else:
        for item in results:
            if item.status != 'pass':
                print(item.render())
        print(f'[不变量] {summary["tables"]} 表 / {summary["total"]} 条：'
              f'pass {summary["pass"]} / unknown {summary["unknown"]}'
              f' / fail {summary["fail"]}')
        for item in summary['failed'][:10]:
            print(f'  fail → {item["table"]} | {item["assertion"]}'
                  f' | 实测 {item["observed"]}')
    return 1 if summary['fail'] else 0


if __name__ == '__main__':
    raise SystemExit(main())
