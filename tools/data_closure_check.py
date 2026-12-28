"""数据收口核查（只读）：逐项核对本地可推进项与等外部件的当前状态。

核查对象与依据：

* ``meta/industry_pit/industry_pit_sw.parquet`` 的全历史覆盖率
  （依据 ``docs/数据缺口登记.md`` §四十六 G-091）；
* 4 组「无公告双真实值」是否已按同日合计合并为单行
  （依据 ``docs/evidence/20261219/无公告四组第二来源取证_2026-12-19.md``）；
* ``001235`` 是否已定性为「IPO 推迟、未上市」并落库
  （依据 ``meta/events/name_list_gap_8.csv`` 与
  ``meta/unavailable_sources.json``）；
* 缺除权日残留行是否已由 140 降到约 127，7 行点名重复行是否已标
  ``已被替代``（依据 ``docs/数据缺口登记.md`` §四十五）；
* ``603435.SH`` / ``688835.SH`` 的 ``ex_date`` 是否仍缺
  （依据 ``docs/数据缺口登记.md`` §三十八）。

只读：不写 ``data/``、不联网、不重建任何派生表。数据缺失时返回
``requires_data``（退出码 3），不把缺件当 0，也不填占位值。
"""
from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path

import numpy as np
import polars as pl

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.data.quality.dividend_superseded import SUPERSEDED  # noqa: E402
from src.data.quality.pending_items import _dividend_group_counts  # noqa: E402
from src.utils.dates import as_date  # noqa: E402

#: 默认数据根（相对仓库根）
DEFAULT_STORE = Path('data') / 'local_store'
#: 报告默认目录（不入库，见 .gitignore）
DEFAULT_REPORT_DIR = Path('reports')

STATUS_OK = '正常'
STATUS_PENDING = '待补'
STATUS_MISSING = '缺件'
STATUS_REQUIRES_DATA = 'requires_data'

EXIT_OK = 0
EXIT_PENDING = 1
EXIT_MISSING = 2
EXIT_REQUIRES_DATA = 3

#: 缺任一项即判 requires_data 的核心表（缺了无法给出任何真实数字）
REQUIRED_TABLES: tuple[str, ...] = (
    'factors/stock_dividend.parquet',
    'meta/industry_pit/industry_pit_sw.parquet',
)
DIVIDEND_REL = 'factors/stock_dividend.parquet'
INDUSTRY_REL = 'meta/industry_pit/industry_pit_sw.parquet'
BASIC_REL = 'meta/stock_basic.parquet'
NAME_GAP_REL = 'meta/events/name_list_gap_8.csv'
UNAVAILABLE_REL = 'meta/unavailable_sources.json'

#: 覆盖率判「正常」的门槛：全期加权覆盖 ≥95%，低覆盖交易日占比 ≤1%
COVERAGE_THRESHOLD = 0.95
LOW_DAY_ALLOWANCE = 0.01

#: 4 组「无公告双真实值」：定版口径为同一 (ts_code, ex_date) 单行、取同日合计
FOUR_GROUPS: tuple[tuple[str, date, float], ...] = (
    ('000738.SZ', date(2013, 6, 14), 0.062),
    ('300760.SZ', date(2025, 5, 29), 1.970),
    ('600015.SH', date(2003, 11, 4), 0.353),
    ('600317.SH', date(2014, 6, 16), 0.529),
)
AMOUNT_TOLERANCE = 1e-6

#: §四十五 点名的 7 行重复行，须标 ``已被替代``（按 ts_code + report_date 定位）
SUPERSEDED_ROWS: tuple[tuple[str, date], ...] = (
    ('000809.SZ', date(2015, 4, 30)),
    ('600316.SH', date(2010, 4, 12)),
    ('603050.SH', date(2017, 6, 2)),
    ('300760.SZ', date(2024, 9, 30)),
    ('300760.SZ', date(2025, 6, 30)),
    ('300664.SZ', date(2024, 6, 30)),
    ('920433.BJ', date(2021, 3, 31)),
)
#: 缺除权日残留行的起点与目标（140 → 约 127）
MISSING_START = 140
MISSING_TARGET = 127

#: §三十八：两只待实施的现金分红，除权日落地窗口
EX_DATE_WATCH: tuple[tuple[str, date], ...] = (
    ('603435.SH', date(2027, 1, 12)),
    ('688835.SH', date(2027, 1, 16)),
)
EX_DATE_WATCH_FROM = date(2026, 1, 1)
#: 001235 的定性命中值（名录漏采已改判）
IPO_POSTPONED = 'ipo_postponed_not_listed'


@dataclass
class ItemResult:
    """单项核查结果：状态 + 实测 + 判据 + 证据位置。"""

    key: str
    title: str
    status: str
    detail: str
    expect: str
    evidence: str


@dataclass
class Coverage:
    """行业 PIT 覆盖率的两个维度统计。"""

    day_weighted: float
    worst_day: float
    days_below: int
    days_total: int
    symbol_weighted: float
    symbol_median: float
    full_share: float
    below_half: int
    symbols: int


@dataclass
class CheckReport:
    """一次核查的整体结果。"""

    asof: date
    store: Path
    items: list[ItemResult] = field(default_factory=list)
    missing_tables: list[str] = field(default_factory=list)
    trading_source: str = ''

    @property
    def counts(self) -> dict[str, int]:
        out = {STATUS_OK: 0, STATUS_PENDING: 0, STATUS_MISSING: 0}
        for item in self.items:
            out[item.status] = out.get(item.status, 0) + 1
        return out

    @property
    def requires_data(self) -> bool:
        return bool(self.missing_tables)

    @property
    def exit_code(self) -> int:
        if self.requires_data:
            return EXIT_REQUIRES_DATA
        counts = self.counts
        if counts.get(STATUS_MISSING):
            return EXIT_MISSING
        if counts.get(STATUS_PENDING):
            return EXIT_PENDING
        return EXIT_OK


def _pct(value: float) -> str:
    return f'{value * 100:.2f}%'


def _day_array(values: pl.Series) -> np.ndarray:
    return values.to_numpy().astype('datetime64[D]')


def industry_coverage(
    pit: pl.DataFrame,
    basic: pl.DataFrame,
    trading_days: list[date],
) -> Coverage | None:
    """按「当日上市标的」口径算行业 PIT 覆盖率（交易日 / 标的两维度）。

    ``pit`` 需含 ``ts_code`` / ``industry_l1`` / ``in_date`` / ``out_date``；
    ``basic`` 需含 ``ts_code`` / ``list_date`` / ``delist_date``。口径为
    ``docs/数据缺口登记.md`` §四十六的「当日活跃标的」：分母取上市区间
    （``list_date`` ~ ``delist_date``）落在交易日内的标的，分子取其中当日
    行业归属非空的标的。返回 ``None`` 表示输入不足以计算（不当作 0）。
    """
    if not trading_days or pit.is_empty() or basic.is_empty():
        return None
    need = {'ts_code', 'industry_l1', 'in_date', 'out_date'}
    if not need.issubset(pit.columns):
        return None
    if not {'ts_code', 'list_date'}.issubset(basic.columns):
        return None
    ordered = sorted(trading_days)
    days = np.array(ordered, dtype='datetime64[D]')
    lo, hi = ordered[0], ordered[-1]

    listed = basic.select(
        'ts_code',
        pl.col('list_date').cast(pl.Date),
        (pl.col('delist_date').cast(pl.Date)
         if 'delist_date' in basic.columns else pl.lit(None, dtype=pl.Date)
         ).alias('delist_date'),
    ).filter(pl.col('ts_code').is_not_null())
    listed = listed.with_columns(
        pl.max_horizontal('list_date', pl.lit(lo).cast(pl.Date)).alias('_ls'),
        pl.min_horizontal(
            pl.col('delist_date').fill_null(pl.lit(hi)), pl.lit(hi)).alias('_le'),
    ).filter(pl.col('list_date').is_not_null() & (pl.col('_ls') <= pl.col('_le')))
    if listed.is_empty():
        return None

    covered = pit.filter(pl.col('industry_l1').is_not_null()).select(
        'ts_code',
        pl.col('in_date').cast(pl.Date),
        pl.col('out_date').cast(pl.Date),
    ).join(listed.select('ts_code', '_ls', '_le'), on='ts_code', how='inner')
    covered = covered.with_columns(
        pl.max_horizontal('in_date', '_ls').alias('_s'),
        pl.min_horizontal(
            pl.col('out_date').fill_null(pl.lit(hi)), '_le').alias('_e'),
    ).filter(pl.col('_s') <= pl.col('_e'))

    def _index(lower: pl.Series, upper: pl.Series) -> tuple[np.ndarray, np.ndarray]:
        start = np.searchsorted(days, _day_array(lower), side='left')
        end = np.searchsorted(days, _day_array(upper), side='right') - 1
        return start, end

    base_start, base_end = _index(listed['_ls'], listed['_le'])
    keep = base_end >= base_start
    base_start, base_end = base_start[keep], base_end[keep]
    base_codes = np.asarray(listed['ts_code'].to_list(), dtype=object)[keep]
    if base_start.size == 0:
        return None

    total_by_day = np.zeros(len(days) + 1, dtype=np.int64)
    np.add.at(total_by_day, base_start, 1)
    np.add.at(total_by_day, base_end + 1, -1)
    denom = np.cumsum(total_by_day[:-1])

    if covered.is_empty():
        cov_start = np.empty(0, dtype=np.int64)
        cov_end = np.empty(0, dtype=np.int64)
        cov_codes = np.empty(0, dtype=object)
    else:
        cov_start, cov_end = _index(covered['_s'], covered['_e'])
        cov_keep = cov_end >= cov_start
        cov_start, cov_end = cov_start[cov_keep], cov_end[cov_keep]
        cov_codes = np.asarray(covered['ts_code'].to_list(), dtype=object)[cov_keep]

    covered_by_day = np.zeros(len(days) + 1, dtype=np.int64)
    if cov_start.size:
        np.add.at(covered_by_day, cov_start, 1)
        np.add.at(covered_by_day, cov_end + 1, -1)
    numer = np.cumsum(covered_by_day[:-1])

    ratio = np.divide(numer, denom, out=np.zeros(len(days)), where=denom > 0)
    live = denom > 0
    day_weighted = float(numer.sum() / denom.sum()) if denom.sum() else 0.0
    worst_day = float(ratio[live].min()) if live.any() else 0.0
    days_below = int((ratio[live] < COVERAGE_THRESHOLD).sum())

    covered_days = cov_end - cov_start + 1
    per_symbol = pl.DataFrame({
        'ts_code': cov_codes,
        'covered': covered_days,
    }).group_by('ts_code').agg(pl.col('covered').sum())
    totals = pl.DataFrame({
        'ts_code': base_codes,
        'days': base_end - base_start + 1,
    }).group_by('ts_code').agg(pl.col('days').sum())
    merged = totals.join(per_symbol, on='ts_code', how='left').with_columns(
        pl.col('covered').fill_null(0))
    symbol_ratio = (merged['covered'] / merged['days']).to_numpy()
    symbol_weighted = (float(merged['covered'].sum()) / float(merged['days'].sum())
                       if merged['days'].sum() else 0.0)
    return Coverage(
        day_weighted=day_weighted,
        worst_day=worst_day,
        days_below=days_below,
        days_total=int(live.sum()),
        symbol_weighted=symbol_weighted,
        symbol_median=float(np.median(symbol_ratio)),
        full_share=float((symbol_ratio >= 1 - 1e-9).mean()),
        below_half=int((symbol_ratio < 0.5).sum()),
        symbols=int(merged.height),
    )


def check_industry(
    pit: pl.DataFrame | None,
    basic: pl.DataFrame | None,
    trading_days: list[date],
    source: str,
) -> ItemResult:
    """核查 1：行业 PIT 全历史覆盖（交易日 / 标的两个维度）。"""
    expect = (f'交易日维度全期加权 ≥{_pct(COVERAGE_THRESHOLD)} 且低于门槛的交易日'
              f' ≤{_pct(LOW_DAY_ALLOWANCE)}；标的多为全覆盖')
    evidence = f'`{INDUSTRY_REL}` 主键 (ts_code, in_date)；分母 `{BASIC_REL}` list_date~delist_date'
    if pit is None or basic is None:
        return ItemResult('industry_pit', '行业 PIT 全历史覆盖率', STATUS_MISSING,
                          '缺 industry_pit_sw.parquet 或 stock_basic.parquet，未计算',
                          expect, evidence)
    coverage = industry_coverage(pit, basic, trading_days)
    if coverage is None:
        return ItemResult('industry_pit', '行业 PIT 全历史覆盖率', STATUS_MISSING,
                          f'无法计算：交易日 {len(trading_days)} 个、'
                          f'pit {pit.height} 行、basic {basic.height} 行', expect, evidence)
    ok = (coverage.day_weighted >= COVERAGE_THRESHOLD
          and coverage.days_below <= max(1, int(coverage.days_total
                                                * LOW_DAY_ALLOWANCE)))
    detail = (f'交易日维度 {_pct(coverage.day_weighted)}（{coverage.days_total} 日，'
              f'最低单日 {_pct(coverage.worst_day)}，低于门槛 {coverage.days_below} 日）；'
              f'标的维度 {_pct(coverage.symbol_weighted)}'
              f'（{coverage.symbols} 只，中位 {_pct(coverage.symbol_median)}，'
              f'全覆盖 {_pct(coverage.full_share)}，<50% 共 {coverage.below_half} 只）；'
              f'交易日源 {source}')
    return ItemResult('industry_pit', '行业 PIT 全历史覆盖率',
                      STATUS_OK if ok else STATUS_PENDING, detail, expect, evidence)


def check_four_groups(dividend: pl.DataFrame) -> ItemResult:
    """核查 2：4 组「无公告双真实值」是否已合并为单行且合计值正确。"""
    title = '4 组无公告双真实值（000738/300760/600015/600317）'
    expect = '每组同一 (ts_code, ex_date) 单行，现金取同日合计（±1e-6）'
    evidence = f'`{DIVIDEND_REL}` 主键 (ts_code, ex_date)，见 docs/evidence/20261219/'
    if 'ex_date' not in dividend.columns:
        return ItemResult('four_groups', title, STATUS_MISSING, '缺 ex_date 列',
                          expect, evidence)
    frame = dividend.select(
        pl.col('ts_code'),
        pl.col('ex_date').cast(pl.Date),
        pl.col('cash_div').fill_null(0).cast(pl.Float64),
    )
    merged, pending, absent = 0, [], []
    details = []
    for code, ex_date, expected in FOUR_GROUPS:
        rows = frame.filter((pl.col('ts_code') == code)
                            & (pl.col('ex_date') == ex_date))
        if rows.is_empty():
            absent.append(code)
            details.append(f'{code} {ex_date} 无行')
            continue
        total = float(rows['cash_div'].sum())
        if rows.height == 1 and abs(total - expected) <= AMOUNT_TOLERANCE:
            merged += 1
            details.append(f'{code} 单行 {total:.3f}')
        else:
            pending.append(code)
            details.append(f'{code} {rows.height} 行合计 {total:.3f}（应 {expected:.3f}）')
    if absent:
        status = STATUS_MISSING
    elif pending:
        status = STATUS_PENDING
    else:
        status = STATUS_OK
    return ItemResult('four_groups', title, status,
                      f'已合并 {merged}/{len(FOUR_GROUPS)} 组：' + '；'.join(details),
                      expect, evidence)


def check_001235(root: Path) -> ItemResult:
    """核查 3：001235 是否已落库为「IPO 推迟、未上市」。"""
    title = '001235 定性（IPO 推迟、未上市）'
    expect = f'名录缺口表与 unavailable_sources 的 status 均为 `{IPO_POSTPONED}`'
    evidence = f'`{NAME_GAP_REL}` 主键 code=001235；`{UNAVAILABLE_REL}` items.events_name_list_8.code_001235'
    gap_path = root / NAME_GAP_REL
    json_path = root / UNAVAILABLE_REL
    if not gap_path.is_file() and not json_path.is_file():
        return ItemResult('code_001235', title, STATUS_MISSING,
                          '名录缺口表与 unavailable_sources 均不存在', expect,
                          evidence)
    csv_status = None
    if gap_path.is_file():
        gap = pl.read_csv(gap_path, columns=['code', 'status'],
                          schema_overrides={'code': pl.Utf8, 'status': pl.Utf8})
        hit = gap.filter(pl.col('code').str.zfill(6) == '001235')
        csv_status = hit['status'][0] if hit.height else 'absent'
    json_status = None
    if json_path.is_file():
        try:
            payload = json.loads(json_path.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            payload = {}
        entry = ((payload.get('items') or {}).get('events_name_list_8') or {})
        json_status = (entry.get('code_001235') or {}).get('status')
    parts = [f'name_list_gap_8={csv_status or "缺件"}',
             f'unavailable_sources={json_status or "缺件"}']
    if csv_status == IPO_POSTPONED and json_status == IPO_POSTPONED:
        status = STATUS_OK
    elif csv_status is None or json_status is None:
        status = STATUS_MISSING
    else:
        status = STATUS_PENDING
    return ItemResult('code_001235', title, status, '；'.join(parts), expect, evidence)


def check_dividend_superseded(dividend: pl.DataFrame, asof: date) -> ItemResult:
    """核查 4：缺除权日残留行 140 → 约 127，且 7 行点名重复行已标终态。"""
    title = '缺除权日残留行（140 → 约 127）与 7 行已被替代'
    expect = f'`dividend_missing_ex_date_rows` ≤{MISSING_TARGET}，7 行点名行均已标「{SUPERSEDED}」'
    evidence = f'`{DIVIDEND_REL}` 主键 (ts_code, report_date)；口径见 src/data/quality/pending_items.py'
    need = {'ts_code', 'report_date', 'ex_date', 'cash_div', 'share_div', 'progress'}
    if not need.issubset(dividend.columns):
        return ItemResult('dividend_superseded', title, STATUS_MISSING,
                          '缺列 ' + ','.join(sorted(need - set(dividend.columns))),
                          expect, evidence)
    counts = _dividend_group_counts(dividend, asof)
    missing = counts.get('dividend_missing_ex_date_rows')
    frame = dividend.select(
        pl.col('ts_code'), pl.col('report_date').cast(pl.Date),
        pl.col('progress').fill_null(''))
    unmarked = []
    for code, report_date in SUPERSEDED_ROWS:
        rows = frame.filter((pl.col('ts_code') == code)
                            & (pl.col('report_date') == report_date))
        if rows.is_empty() or not rows.select(
                (pl.col('progress') == SUPERSEDED).any()).item():
            unmarked.append(f'{code} {report_date}')
    superseded_rows = int((frame['progress'] == SUPERSEDED).sum())
    if missing is None:
        return ItemResult('dividend_superseded', title, STATUS_MISSING,
                          '缺除权日残留行无法计算', expect, evidence)
    ok = missing <= MISSING_TARGET and not unmarked
    detail = (f'残留 {missing} 行（起点 {MISSING_START}、目标 ≤{MISSING_TARGET}）；'
              f'`progress={SUPERSEDED}` 共 {superseded_rows} 行；'
              f'7 行点名未标 {len(unmarked)} 行'
              + (f'（{"、".join(unmarked)}）' if unmarked else ''))
    return ItemResult('dividend_superseded', title,
                      STATUS_OK if ok else STATUS_PENDING, detail, expect, evidence)


def check_ex_date_watch(dividend: pl.DataFrame, asof: date) -> ItemResult:
    """核查 5：603435.SH / 688835.SH 的 ex_date 是否仍缺。"""
    title = '603435.SH / 688835.SH ex_date（待实施）'
    expect = ('未出实施公告前 ex_date 应为空（待补）；落地后立转为正常；'
              f'预计 603435 早于 {EX_DATE_WATCH[0][1]}、688835 早于 {EX_DATE_WATCH[1][1]}')
    evidence = f'`{DIVIDEND_REL}` 主键 (ts_code, report_date)，见 docs/数据缺口登记.md §三十八'
    if 'ex_date' not in dividend.columns or 'report_date' not in dividend.columns:
        return ItemResult('ex_date_watch', title, STATUS_MISSING,
                          '缺 ex_date 或 report_date 列', expect, evidence)
    frame = dividend.select(
        pl.col('ts_code'),
        pl.col('report_date').cast(pl.Date),
        pl.col('ex_date').cast(pl.Date),
        pl.col('cash_div').fill_null(0).cast(pl.Float64),
    ).filter((pl.col('report_date') >= EX_DATE_WATCH_FROM)
             & (pl.col('cash_div') > 0))
    parts, still_missing, absent = [], 0, []
    for code, deadline in EX_DATE_WATCH:
        rows = frame.filter(pl.col('ts_code') == code)
        if rows.is_empty():
            absent.append(code)
            parts.append(f'{code} 无待实施行')
            continue
        nulls = int(rows['ex_date'].is_null().sum())
        still_missing += nulls
        parts.append(f'{code} {rows.height} 行、缺 ex_date {nulls} 行'
                     + ('（已过预计窗口，需催实施公告）' if nulls and asof > deadline else ''))
    if absent and len(absent) == len(EX_DATE_WATCH):
        return ItemResult('ex_date_watch', title, STATUS_MISSING,
                          '；'.join(parts), expect, evidence)
    status = STATUS_PENDING if still_missing else STATUS_OK
    return ItemResult('ex_date_watch', title, status, '；'.join(parts), expect,
                      evidence)


def _trading_days(root: Path) -> tuple[list[date], str]:
    """交易日集合：优先 quotes/day 的 date 列，退化用 limit_daily 分区日期。"""
    quote_files = sorted((root / 'quotes' / 'day').glob('*/*.parquet'))
    if quote_files:
        try:
            frame = pl.scan_parquet(
                [str(p) for p in quote_files]).select('date').unique().collect()
        except (OSError, pl.exceptions.PolarsError):
            frame = pl.DataFrame()
        days = sorted({d for d in (as_date(v) for v in frame['date'].to_list())
                       if d}) if 'date' in frame.columns else []
        if days:
            return days, 'quotes/day'
    limit_files = sorted((root / 'meta' / 'limit' / 'daily')
                         .glob('limit_daily_[0-9]*.parquet'))
    if limit_files:
        try:
            frame = pl.scan_parquet([str(p) for p in limit_files]).select(
                'trade_date').unique().collect()
        except (OSError, pl.exceptions.PolarsError):
            frame = pl.DataFrame()
        days = sorted({d for d in (as_date(v)
                                   for v in frame['trade_date'].to_list()) if d}) \
            if 'trade_date' in frame.columns else []
        if days:
            return days, 'meta/limit/daily'
    return [], ''


def _read_parquet(path: Path, columns: list[str] | None = None) -> pl.DataFrame | None:
    if not path.is_file():
        return None
    try:
        return pl.read_parquet(path, columns=columns)
    except (OSError, pl.exceptions.PolarsError):
        return None


def run_check(store: Path, asof: date) -> CheckReport:
    """执行全部核查项；核心表缺失时直接返回 requires_data，不算任何数字。"""
    report = CheckReport(asof=asof, store=store)
    if not store.is_dir():
        report.missing_tables = [str(store)]
        return report
    missing = [rel for rel in REQUIRED_TABLES if not (store / rel).is_file()]
    if missing:
        report.missing_tables = missing
        return report

    trading_days, source = _trading_days(store)
    report.trading_source = source
    dividend = _read_parquet(store / DIVIDEND_REL)
    pit = _read_parquet(store / INDUSTRY_REL)
    basic = _read_parquet(store / BASIC_REL)
    if dividend is None:
        report.missing_tables = [DIVIDEND_REL]
        return report

    report.items.append(check_industry(pit, basic, trading_days, source or '缺件'))
    report.items.append(check_four_groups(dividend))
    report.items.append(check_001235(store))
    report.items.append(check_dividend_superseded(dividend, asof))
    report.items.append(check_ex_date_watch(dividend, asof))
    return report


def render_report(report: CheckReport) -> str:
    """把核查结果渲染为中文 Markdown。"""
    counts = report.counts
    generated = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    lines = [
        f'# 数据收口核查（{report.asof:%Y-%m-%d}）',
        '',
        f'- 生成时间：{generated}',
        f'- 数据根：`{report.store}`',
        f'- 交易日源：{report.trading_source or "缺件"}',
        '- 口径：只读，不写 `data/`、不联网；缺件不当 0、不填占位值',
    ]
    if report.requires_data:
        lines += [
            f'- 结论：**{STATUS_REQUIRES_DATA}**（退出码 {EXIT_REQUIRES_DATA}）'
            '——缺下列表/目录，本次不产出任何数字',
            '',
        ]
        lines += [f'- `{item}`' for item in report.missing_tables]
        lines += ['', '## 复跑', '', '```bash',
                  '.venv/bin/python tools/data_closure_check.py',
                  '```', '']
        return '\n'.join(lines)
    lines += [
        f'- 结论：正常 {counts.get(STATUS_OK, 0)} 项 / '
        f'待补 {counts.get(STATUS_PENDING, 0)} 项 / '
        f'缺件 {counts.get(STATUS_MISSING, 0)} 项'
        f'（退出码 {report.exit_code}）',
        '',
        '| # | 核查项 | 状态 | 实测 | 预期 / 判据 | 证据（表 + 主键） |',
        '|---|---|---|---|---|---|',
    ]
    for idx, item in enumerate(report.items, start=1):
        lines.append(
            f'| {idx} | {item.title} | {item.status} | {item.detail} | '
            f'{item.expect} | {item.evidence} |')
    lines += [
        '',
        '## 退出码',
        '',
        f'- 0 全部正常；1 有待补；2 有缺件；{EXIT_REQUIRES_DATA} {STATUS_REQUIRES_DATA}',
        '',
        '## 复跑',
        '',
        '```bash',
        '.venv/bin/python tools/data_closure_check.py',
        '```',
        '',
    ]
    return '\n'.join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='数据收口核查（只读）')
    parser.add_argument('--store', default=str(DEFAULT_STORE), help='数据根目录')
    parser.add_argument('--out', default=None, help='报告输出路径')
    parser.add_argument('--asof', default=None, help='观察日 YYYY-MM-DD')
    args = parser.parse_args(argv)
    asof = date.today()
    if args.asof:
        parsed = as_date(args.asof)
        if parsed is None:
            parser.error(f'--asof 无法解析：{args.asof}')
        asof = parsed
    store = Path(args.store)
    report = run_check(store, asof)
    out = Path(args.out) if args.out else (
        DEFAULT_REPORT_DIR / f'数据收口核查_{asof:%Y-%m-%d}.md')
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(render_report(report), encoding='utf-8')
    counts = report.counts
    if report.requires_data:
        summary = (f'{STATUS_REQUIRES_DATA}（缺 {len(report.missing_tables)} 项）'
                   f' → {out}')
    else:
        summary = (f'正常 {counts.get(STATUS_OK, 0)} / 待补 '
                   f'{counts.get(STATUS_PENDING, 0)} / 缺件 '
                   f'{counts.get(STATUS_MISSING, 0)} → {out}')
    print(f'数据收口核查：{summary}')
    return report.exit_code


if __name__ == '__main__':
    raise SystemExit(main())
