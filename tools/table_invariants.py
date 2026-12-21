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
from functools import partial, reduce
from pathlib import Path
from typing import Any, Callable

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_STORE = ROOT / 'data' / 'local_store'
DEFAULT_BASELINE = ROOT / 'logs' / 'table_invariants_baseline.json'
#: 两融 ``rzche`` 负值放行清单（源端原值为负，非采集翻转；口径见
#: ``docs/数据表不变量清单_2026-12-19.md`` §四）。清单外出现负值仍然 fail。
DEFAULT_MARGIN_ALLOWLIST = (ROOT / 'docs' / 'evidence' / '两融负值_2026-12-19'
                            / 'rzche_negatives.json')
#: 零成交未覆盖放行清单（1991-1992 深市早期源端不可复核行，逐行登记；口径见
#: ``docs/数据表不变量清单_2026-12-19.md`` INV-STOCK-ZVOL-01）。只对
#: ``date < IMPLIED_SUSPENSION_START`` 的行生效，晚于该日的条目在装载时被丢弃。
DEFAULT_ZERO_VOLUME_ALLOWLIST = (ROOT / 'docs' / 'evidence' / '零成交未覆盖_2026-12-21'
                                 / 'zero_volume_uncovered.json')
#: 隐含停牌表最早日期：该日之前零成交行结构上不可能被隐含停牌判据覆盖。
IMPLIED_SUSPENSION_START = date(1992, 10, 4)

#: 财务三表共用同一组不变量，表名只用于输出定位。
_FINANCIAL_TABLES: tuple[tuple[str, str], ...] = (
    ('financials_income', 'income'),
    ('financials_balance', 'balance'),
    ('financials_cashflow', 'cashflow'),
)

#: 两融明细的六个金额列都必须非负。
_MARGIN_AMOUNTS: tuple[str, ...] = ('rzye', 'rzmre', 'rzche', 'rqye', 'rzrqye', 'rqyl')

#: 分红表 ``progress`` 的三种结构性状态，只有「已实施」才该有 ``ex_date``。
#: 用精确取值而非子串匹配：``'未实施（终态）'`` 含 ``'实施'``，子串口径会把它误判为已实施。
_DIV_IMPLEMENTED: tuple[str, ...] = ('实施分配', '实施', '已实施')
#: 排期：方案在路上，按缺口登记口径属「排期」，除权日到点才有。
_DIV_PENDING: tuple[str, ...] = ('预披露', '董事会决议通过', '股东大会决议通过')
#: 终态或已替代：事件已取消/被否/被新方案取代，结构性不该有除权日。
_DIV_CLOSED: tuple[str, ...] = ('取消分配', '取消分配（终态）', '股东大会否决',
                                '股东大会否决（终态）', '未实施（终态）', '已被替代')
#: 状态未标注的存量行只允许停留在该年之前（再往后的新行必须在采集侧带上 progress）。
_DIV_UNLABELED_CUTOFF_YEAR = 2020
#: 前复权偏离阈值：``|qfq_factor − 1|`` 超过即必须能被除权记录解释；
#: 口径见 ``docs/数据表不变量清单_2026-12-19.md`` INV-STOCK-QFQ-01。
QFQ_DEV_TOL = 0.005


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
    margin_allow: pl.DataFrame | None = None
    zero_allow: pl.DataFrame | None = None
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
    allow_hit = 0
    allow_drift = -1
    matched = missing = 0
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
        # 放行清单只减「逐行登记且早于隐含停牌覆盖起点」的行；其余照旧 fail
        if ctx.zero_allow is not None and ctx.zero_allow.height:
            allow = (ctx.zero_allow.with_columns(
                pl.col('trade_date').dt.strftime('%Y-%m-%d').alias('d'))
                .select('ts_code', 'd').lazy())
            allow_hit = int(zero.join(allow, on=['ts_code', 'd'], how='inner')
                            .select(pl.len()).collect().item())
            uncovered = max(uncovered - allow_hit, 0)
            # 清单腐化：登记行仍在行情表却已有成交量（或已不零成交）
            probe = (lf.select(pl.col('ts_code'), pl.col('date').cast(pl.Utf8)
                               .alias('d'), pl.col('volume'))
                     .join(allow, on=['ts_code', 'd'], how='inner')
                     .select(pl.len().alias('matched'),
                             (pl.col('volume') > 0).sum().alias('drift')).collect())
            matched = int(probe['matched'][0])
            missing = ctx.zero_allow.height - matched
            # 一条都没命中（如只读小样本）记 unknown，避免把清单腐化判成 pass
            allow_drift = int(probe['drift'][0]) if matched else -1
    values['zero_volume_allow_hit'] = allow_hit
    values['zero_volume_allow_stale'] = allow_drift
    values['zero_volume_uncovered'] = uncovered
    n_allow = ctx.zero_allow.height if ctx.zero_allow is not None else 0
    return Metric(rows=rows, values=values,
                  detail=(f'放行清单 {n_allow} 行，命中 {allow_hit} 行 / 在行情表 '
                          f'{matched} 行 / 缺席 {missing} 行'))


def _metric_qfq_dev(ctx: _Ctx) -> Metric:
    """前复权偏离与除权记录对账；整只零分红覆盖记 unknown，不记 pass。

    口径（INV-STOCK-QFQ-01）：行源 = ``quotes/stock/*/*.parquet``，偏离 =
    ``|qfq_factor − 1| > 0.005``（等价于 ``|close×qfq_factor / close − 1|``，
    ``close`` 在比值中约掉，故分母取原始价或前复权价结果相同）；行内
    ``qfq_factor`` 非正或为空由复权因子类不变量负责，本条只看 ``>0`` 的行。
    解释条件 = 该行之后（严格 ``>``，除权日当天因子尚未跳变，仍属可解释）
    还存在 ``stock_dividend.ex_date``。
    """
    files = _files(ctx.root / 'quotes' / 'stock', '*.parquet')
    div_path = ctx.root / 'factors' / 'stock_dividend.parquet'
    rows = _metric(ctx, 'quotes_stock').rows
    if not files or not div_path.is_file() or rows == 0:
        return Metric(rows=rows, detail='缺 quotes/stock 或 stock_dividend')
    div = pl.scan_parquet(str(div_path)).select(
        'ts_code',
        pl.col('ex_date').cast(pl.Utf8).str.to_date('%Y-%m-%d', strict=False)
        .alias('ex_date'))
    # 覆盖判定用「整只 0 行」：表内有行但没有 ex_date 不算覆盖豁免
    covered = div.select('ts_code').unique().with_columns(
        pl.lit(True).alias('has_dividend'))
    last_ex = (div.filter(pl.col('ex_date').is_not_null())
               .group_by('ts_code').agg(pl.col('ex_date').max().alias('max_ex')))
    q = (pl.scan_parquet([str(f) for f in files])
         .select('ts_code',
                 pl.col('date').cast(pl.Utf8)
                 .str.to_date('%Y-%m-%d', strict=False).alias('d'),
                 pl.col('qfq_factor').cast(pl.Float64).alias('f')))
    susp = (q.filter((pl.col('f') > 0) & ((pl.col('f') - 1).abs() > QFQ_DEV_TOL))
            .join(last_ex, on='ts_code', how='left')
            .filter(pl.col('max_ex').is_null() | (pl.col('d') > pl.col('max_ex')))
            .join(covered, on='ts_code', how='left'))
    grouped = (susp.group_by(pl.col('has_dividend').fill_null(False).alias('has_div'))
               .agg(pl.len().alias('n'),
                    pl.col('ts_code').unique().sort().alias('codes'))
               .collect())
    bad_rows = bad_codes = zero_rows = 0
    zero_codes: list[str] = []
    for rec in grouped.iter_rows(named=True):
        if rec['has_div']:
            bad_rows, bad_codes = int(rec['n']), len(rec['codes'])
        else:
            zero_rows, zero_codes = int(rec['n']), rec['codes']
    detail = (f'有分红覆盖但无后续除权记录 {bad_rows} 行 / {bad_codes} 只；'
              f'整只零分红覆盖 {zero_rows} 行 / {len(zero_codes)} 只'
              + (f'（{",".join(zero_codes)}）' if zero_codes else ''))
    # 仅有零覆盖标的时记 unknown（-1），不得因「无 fail」冒充 pass
    values = {'unexplained': -1 if bad_rows == 0 and zero_rows > 0 else bad_rows,
              'zero_coverage_rows': zero_rows,
              'zero_coverage_codes': len(zero_codes)}
    return Metric(rows=rows, values=values, detail=detail)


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
    # 精确状态判定：先归一化（去空白、空值折空串），再整值比对，不用子串
    progress = pl.col('progress').fill_null('').str.strip_chars()
    no_ex = ex.is_null()
    has_rights = ((pl.col('cash_div').fill_null(0) > 0)
                  | (pl.col('share_div').fill_null(0) > 0))
    implemented = progress.is_in(list(_DIV_IMPLEMENTED))
    pending = progress.is_in(list(_DIV_PENDING))
    closed = progress.is_in(list(_DIV_CLOSED))
    unlabeled = progress == ''
    year = pl.col('dividend_year').cast(pl.Int32, strict=False)
    values = {
        'implemented_no_ex': df.filter(implemented & has_rights & no_ex).height,
        'unlabeled_no_ex_recent': df.filter(
            unlabeled & has_rights & no_ex
            & (year >= _DIV_UNLABELED_CUTOFF_YEAR)).height,
        'pay_before_ex': df.filter(
            ex.is_not_null() & pay.is_not_null() & (pay < ex)).height,
        'dup_row': df.height - df.unique(
            ['ts_code', 'dividend_year', 'ex_date', 'cash_div', 'share_div']).height,
    }
    # 被排除的类目计数只进 detail，不参与 fail 判定，避免「缺口被静默吞掉」
    excluded = df.filter(no_ex & has_rights & (pending | closed | unlabeled))
    n_pending = excluded.filter(pending).height
    n_closed = excluded.filter(closed).height
    n_unlabeled = excluded.filter(unlabeled).height
    detail = (f'排除 排期 {n_pending} / 终态或替代 {n_closed}；'
              f'状态未标注 {n_unlabeled}（均早于 {_DIV_UNLABELED_CUTOFF_YEAR}，'
              f'已登记 docs/数据缺口登记.md）')
    return Metric(rows=df.height, values=values, detail=detail)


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
           >= pl.col('next_in'))).height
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
        neg_expr.alias('amount_neg_raw'),
    ).collect()
    rows = int(agg['rows'][0])
    values = {'dup_key': int(agg['dup_key'][0])}
    raw_neg = int(agg['amount_neg_raw'][0])
    allowed = drift = matched = 0
    if ctx.margin_allow is not None and ctx.margin_allow.height:
        hit = (lf.select(['trade_date', 'ts_code', 'rzche'])
               .join(ctx.margin_allow.lazy(), on=['trade_date', 'ts_code'],
                     how='inner')
               .select(pl.len().alias('matched'),
                       (pl.col('rzche') < 0).sum().alias('neg'),
                       (pl.col('rzche').is_null() | (pl.col('rzche') >= 0))
                       .sum().alias('drift')).collect())
        matched = int(hit['matched'][0])
        allowed = int(hit['neg'][0])
        drift = int(hit['drift'][0])
    # 放行只减「清单命中的负值格」，其余列/其余负值照旧计入
    values['amount_neg'] = max(raw_neg - allowed, 0)
    values['rzche_neg_allowed'] = allowed
    # 匹配到 0 行时记 unknown（-1），避免清单失效后静默 pass
    values['rzche_allow_drift'] = drift if matched else -1
    detail = (f'rzche 负值放行 {allowed} 行（清单 {ctx.margin_allow.height if ctx.margin_allow is not None else 0} 行，'
              f'命中 {matched}）；源端原值为负，见 docs/数据表不变量清单_2026-12-19.md §四')
    cal_path = ctx.root / 'quotes' / 'index' / 'sh' / '000001.SH.parquet'
    values['dates_not_in_calendar'] = -1
    if cal_path.is_file():
        cal = pl.scan_parquet(str(cal_path)).select(
            pl.col('date').cast(pl.Utf8).alias('d')).unique()
        dates = lf.select(pl.col('trade_date').cast(pl.Utf8).alias('d')).unique()
        values['dates_not_in_calendar'] = int(
            dates.join(cal, on='d', how='anti').select(pl.len()).collect().item())
    return Metric(rows=rows, values=values, detail=detail)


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
    'qfq_dev': _metric_qfq_dev,
    'quotes_index': _metric_quotes_index,
    'stock_adj_factor': _metric_adj_factor,
    'stock_dividend': _metric_dividend,
    'industry_pit_sw': _metric_pit,
    'margin_detail': _metric_margin,
    'suspension_daily': _metric_suspension,
    'trading_calendar': _metric_calendar,
    **{name: partial(_metric_financials, table=table)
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
    Check('quotes_stock', 'quotes_stock.zero_volume_allowlist_not_drift',
          '零成交放行清单内的行若已消失或已非零成交（清单腐化）即 fail',
          'quotes_stock', 'zero_volume_allow_stale'),
    Check('quotes_stock', 'quotes_stock.qfq_dev_explained',
          '前复权偏离>0.5% 的行必须能被该行之后的除权记录解释（整只零分红覆盖记 unknown）',
          'qfq_dev', 'unexplained'),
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
          '已实施（progress 整值∈实施分配/实施/已实施，有现金或送股）必须有 ex_date',
          'stock_dividend', 'implemented_no_ex'),
    Check('stock_dividend', 'stock_dividend.unlabeled_has_ex_recent',
          'progress 空的存量行不得出现在 2020 年及以后（有权益即须带 ex_date）',
          'stock_dividend', 'unlabeled_no_ex_recent'),
    Check('stock_dividend', 'stock_dividend.pay_after_ex',
          'pay_date 不得早于 ex_date', 'stock_dividend', 'pay_before_ex'),
    Check('stock_dividend', 'stock_dividend.no_exact_dup',
          '(ts_code, dividend_year, ex_date, cash, share) 不得完全重复',
          'stock_dividend', 'dup_row'),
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
          '融资融券金额列不得为负（rzche 按放行清单例外）', 'margin_detail',
          'amount_neg'),
    Check('margin_detail', 'margin_detail.rzche_allowlist_not_drift',
          '放行清单内的 rzche 若已非负（清单腐化）即 fail', 'margin_detail',
          'rzche_allow_drift'),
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
def _load_margin_allowlist(path: Path | None) -> pl.DataFrame | None:
    """读两融负值放行清单；文件缺失/损坏返回 None（此时负值一律 fail，不放宽）。"""
    if not path or not Path(path).is_file():
        return None
    try:
        payload = json.loads(Path(path).read_text(encoding='utf-8'))
        rows = payload.get('rows') or []
        frame = pl.DataFrame({
            'trade_date': [str(r['trade_date']) for r in rows],
            'ts_code': [str(r['ts_code']) for r in rows],
        }).with_columns(pl.col('trade_date').str.to_date('%Y-%m-%d'))
    except (ValueError, KeyError, OSError, pl.exceptions.PolarsError):
        return None
    return frame.filter(pl.col('trade_date').is_not_null()).unique()


def _load_zero_volume_allowlist(path: Path | None) -> pl.DataFrame | None:
    """读零成交未覆盖放行清单；缺失/损坏返回 None（此时零成交一律按未覆盖 fail）。

    只接受 ``date < IMPLIED_SUSPENSION_START`` 的条目，更晚的条目直接丢弃，
    防止把逐行登记清单当作通用豁免使用。
    """
    if not path or not Path(path).is_file():
        return None
    try:
        payload = json.loads(Path(path).read_text(encoding='utf-8'))
        rows = payload.get('rows') or []
        frame = pl.DataFrame({
            'ts_code': [str(r['ts_code']) for r in rows],
            'trade_date': [str(r['date']) for r in rows],
        }).with_columns(pl.col('trade_date').str.to_date('%Y-%m-%d'))
    except (ValueError, KeyError, OSError, pl.exceptions.PolarsError):
        return None
    return frame.filter(pl.col('trade_date').is_not_null()
                        & (pl.col('trade_date') < IMPLIED_SUSPENSION_START)).unique()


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
                  status, metric.detail)


def evaluate(root: Path | str = DEFAULT_STORE, baseline: Path | str | None =
             DEFAULT_BASELINE, only: set[str] | None = None,
             margin_allowlist: Path | str | None = DEFAULT_MARGIN_ALLOWLIST,
             zero_volume_allowlist: Path | str | None =
             DEFAULT_ZERO_VOLUME_ALLOWLIST) -> list[Result]:
    """跑全部（或 ``only`` 指定的表）不变量，返回逐条结果。"""
    root = Path(root)
    baseline_path = Path(baseline) if baseline else None
    ctx = _Ctx(root=root, baseline=_load_baseline(baseline_path),
               margin_allow=_load_margin_allowlist(
                   Path(margin_allowlist) if margin_allowlist else None),
               zero_allow=_load_zero_volume_allowlist(
                   Path(zero_volume_allowlist) if zero_volume_allowlist else None))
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
    parser.add_argument('--margin-allowlist', default=str(DEFAULT_MARGIN_ALLOWLIST),
                        help='两融 rzche 负值放行清单（JSON；缺失即按全量负值判 fail）')
    parser.add_argument('--zero-volume-allowlist',
                        default=str(DEFAULT_ZERO_VOLUME_ALLOWLIST),
                        help='零成交未覆盖放行清单（JSON；缺失即按全量未覆盖判 fail）')
    parser.add_argument('--json', action='store_true')
    args = parser.parse_args(argv)

    only = {item.strip() for item in args.only.split(',') if item.strip()}
    results = evaluate(args.root, args.baseline, only or None,
                       margin_allowlist=args.margin_allowlist or None,
                       zero_volume_allowlist=args.zero_volume_allowlist or None)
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
