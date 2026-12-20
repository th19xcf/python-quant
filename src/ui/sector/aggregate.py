"""板块列表六列聚合与个股 K 线 / 分时数据装配（行业 / 概念 / 地域共用）。

本模块只做两件事，页面与弹窗都不再自算：

1. **板块六列聚合**：把一个交易日的个股快照（涨跌幅 / 成交额 / 总市值 /
   流通市值 / 名称）按板块成分聚合。口径固定为：

   - ``涨跌幅%``：成分股当日 ``pct_chg`` 按**流通市值**加权
     （``Σpct_chg×circ_mv / Σcirc_mv``），停牌与当日无行情（含当日 ``pct_chg``
     为空）的成分为剔除项；
   - ``成交额(亿)``：成分股当日成交额求和（元 → 亿元）；
   - ``换手率%``：``Σ成交额 ÷ Σ流通市值 × 100``（两者同币种，固定这一种，
     不混用 ``Σ成交量 ÷ Σ流通股本``）；
   - ``总市值(亿)``：成分股总市值求和（源表单位万元 → 亿元）；
   - ``涨/跌家数``：当日上涨 / 下跌家数，平盘既不计入上涨也不计入下跌；
   - ``领涨股``：当日涨幅最大的成分「名称 ±x.xx%」，同幅时取流通市值大者。

   任一板块的有效成分全被剔除（全停牌 / 全无当日行情）时，六列整行显示
   ``—``；缺表时把表路径放进 ``requires_data``，不填 0、不用昨日行情顶替。

2. **按交易日缓存**：个股快照按 ``(列存根, 交易日)`` 缓存，切页签或点
   「重新加载」不会重复扫描全市场 parquet。缓存键只用交易日，跨日自然失效。

3. **个股 K 线 / 分时数据**：日线取 ``quotes/stock`` 并按 qfq 因子归一
   （末点 = 最新原始价）；分时只读 ``quotes/minute``，本地没有就返回
   ``minute_available=False`` 与 ``requires_data``，绝不用日线插值冒充分时。
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Iterable

import polars as pl

#: 六列聚合列头（三页同序，页面只引用不再各写一份）
AGGREGATE_HEADERS: tuple[str, ...] = (
    '涨跌幅%', '成交额(亿)', '换手率%', '总市值(亿)', '涨/跌家数', '领涨股',
)
#: 行业页列头：板块名 + 成分家数 + 六列 + 20 日涨跌幅
INDUSTRY_HEADERS: tuple[str, ...] = ('行业名', '成分家数') + AGGREGATE_HEADERS + (
    '20日涨跌幅%',)
#: 概念页列头
CONCEPT_HEADERS: tuple[str, ...] = ('概念名', '成分家数') + AGGREGATE_HEADERS + (
    '20日涨跌幅%',)
#: 地域页列头
REGION_HEADERS: tuple[str, ...] = ('地域', '成分家数') + AGGREGATE_HEADERS + (
    '20日涨跌幅%',)

#: 证券基础信息（名称）
STOCK_BASIC_REL = Path('meta') / 'stock_basic.parquet'
#: 估值日频快照（总市值 / 流通市值，单位万元）
VALUATION_REL = Path('meta') / 'financials' / 'valuation_daily.parquet'
#: 个股日线（按市场分目录）
STOCK_QUOTE_GLOB = 'quotes/stock/**/*.parquet'
#: 个股分钟线（本地通常没有；有才允许打开分时）
MINUTE_QUOTE_REL = Path('quotes') / 'minute'
#: 快照回看窗口：覆盖 20 日收益 + 长假
SNAPSHOT_LOOKBACK_DAYS = 90
#: K 线默认根数
CHART_BARS = 120

_EMPTY_TEXT = '—'

#: (列存根, 交易日) → 快照；跨页复用，最多留 8 个交易日
_SNAPSHOT_CACHE: dict[tuple[str, date], MarketSnapshot] = {}
_SNAPSHOT_LOCK = threading.Lock()


@dataclass(frozen=True)
class MarketSnapshot:
    """一个交易日的个股快照。

    ``rows`` 只含**当日有行情**的个股（``date == trade_date``），列：
    ``ts_code / name / pct_chg / amount / total_mv / circ_mv / ret20``。
    """

    trade_date: date | None
    rows: pl.DataFrame = field(default_factory=pl.DataFrame)
    #: 缺表清单（表不存在，或表在但必需列缺失）
    required_tables: tuple[str, ...] = ()
    notes: tuple[str, ...] = ()

    @property
    def is_empty(self) -> bool:
        return self.rows.height == 0


def default_store_root() -> Path:
    """当前进程的列存根（与 ``assembly`` 共用同一解析入口）。"""
    from src.data.local_store.store import resolve_store_root
    from src.utils.config import get_config

    return resolve_store_root(get_config())


def resolve_store_root_arg(store_root: str | Path | None) -> Path:
    return Path(store_root) if store_root is not None else default_store_root()


# ------------------------------------------------------------------ 快照装载
def _read_stock_quotes(base: Path, target: date) -> tuple[pl.DataFrame, date | None, bool]:
    """扫描个股日线，取「不晚于 target 的最后一个交易日」全部个股一根。

    返回 ``(快照, 交易日, 表是否存在)``。用实际最大交易日而不是 ``date.today()``：
    周末/节假日跑时 target 没有行情，严格按 target 过滤会整表落空。
    """
    import glob

    if not glob.glob(str(base / 'quotes' / 'stock' / '**' / '*.parquet'),
                     recursive=True):
        return pl.DataFrame(), None, False
    start = target - timedelta(days=SNAPSHOT_LOOKBACK_DAYS)
    frame = (
        pl.scan_parquet(str(base / 'quotes' / 'stock' / '**' / '*.parquet'))
        .select(['date', 'ts_code', 'close', 'pct_chg', 'amount', 'hfq_factor'])
        .filter((pl.col('date') <= pl.lit(target)) & (pl.col('date') >= pl.lit(start)))
        .collect()
    )
    if frame.height == 0:
        return pl.DataFrame(), None, True
    latest = frame['date'].max()
    frame = frame.sort(['ts_code', 'date']).with_columns(
        (pl.col('close') * pl.col('hfq_factor')).alias('adj'))
    frame = frame.with_columns(
        (pl.col('adj') / pl.col('adj').shift(20).over('ts_code') - 1).alias('ret20'))
    snapshot = (
        frame.filter(pl.col('date') == pl.lit(latest))
        .select(['ts_code', 'pct_chg', 'amount', 'ret20'])
        .with_columns(pl.col('ts_code').cast(pl.String))
    )
    return snapshot, latest, True


def _read_names(base: Path) -> tuple[pl.DataFrame, bool]:
    path = base / STOCK_BASIC_REL
    if not path.exists():
        return pl.DataFrame(), False
    frame = pl.read_parquet(path)
    if 'ts_code' not in frame.columns or 'name' not in frame.columns:
        return pl.DataFrame(), False
    return frame.select([
        pl.col('ts_code').cast(pl.String).alias('ts_code'),
        pl.col('name').cast(pl.String).alias('name'),
    ]), True


def _read_valuation(base: Path, trade_date: date) -> tuple[pl.DataFrame, bool]:
    path = base / VALUATION_REL
    if not path.exists():
        return pl.DataFrame(), False
    frame = pl.read_parquet(path)
    missing = {'ts_code', 'trade_date'} - set(frame.columns)
    if missing:
        return pl.DataFrame(), False
    columns = ['ts_code', 'trade_date']
    for name in ('total_mv', 'circ_mv'):
        if name in frame.columns:
            columns.append(name)
    frame = frame.select(columns).filter(
        pl.col('trade_date') <= pl.lit(trade_date)).sort('trade_date')
    latest = frame.group_by('ts_code').last()
    for name in ('total_mv', 'circ_mv'):
        if name not in latest.columns:
            latest = latest.with_columns(pl.lit(None, dtype=pl.Float64).alias(name))
    return latest.select([
        pl.col('ts_code').cast(pl.String).alias('ts_code'),
        pl.col('total_mv').cast(pl.Float64).alias('total_mv'),
        pl.col('circ_mv').cast(pl.Float64).alias('circ_mv'),
    ]), True


def _build_snapshot(base: Path, target: date) -> MarketSnapshot:
    quotes, trade_date, has_quotes = _read_stock_quotes(base, target)
    names, has_basic = _read_names(base)
    if quotes.height == 0 or trade_date is None:
        required = [] if has_quotes else [STOCK_QUOTE_GLOB]
        notes = ([] if has_quotes else ['缺个股行情（quotes/stock），六列聚合无法计算。'])
        return MarketSnapshot(trade_date=None, rows=pl.DataFrame(),
                              required_tables=tuple(required), notes=tuple(notes))

    valuation, has_valuation = _read_valuation(base, trade_date)
    rows = quotes
    if has_basic and names.height:
        rows = rows.join(names, on='ts_code', how='left')
    else:
        rows = rows.with_columns(pl.col('ts_code').alias('name'))
    if has_valuation and valuation.height:
        rows = rows.join(valuation, on='ts_code', how='left')
    else:
        rows = rows.with_columns([
            pl.lit(None, dtype=pl.Float64).alias('total_mv'),
            pl.lit(None, dtype=pl.Float64).alias('circ_mv'),
        ])

    required: list[str] = []
    notes: list[str] = []
    if not has_basic:
        required.append(f'{STOCK_BASIC_REL.as_posix()}（ts_code, name）')
        notes.append('缺 meta/stock_basic.parquet，领涨股显示代码而不是名称。')
    if not has_valuation:
        required.append(f'{VALUATION_REL.as_posix()}（ts_code, trade_date, total_mv, circ_mv）')
        notes.append('缺 meta/financials/valuation_daily.parquet：流通市值加权涨跌幅、'
                     '换手率与总市值列显示为空，成交额与涨跌家数照常计算。')
    return MarketSnapshot(trade_date=trade_date, rows=rows,
                          required_tables=tuple(required), notes=tuple(notes))


def load_market_snapshot(store_root: str | Path | None = None,
                         as_of: date | None = None) -> MarketSnapshot:
    """按交易日取个股快照；同一 ``(根目录, as_of)`` 只扫一次盘。

    切页签与「重新加载」都会走到这里，命中缓存直接复用；跨自然日换键，
    下一交易日自然重算。需要强制刷新（如测试或手动改盘）用
    :func:`clear_snapshot_cache`。
    """
    base = resolve_store_root_arg(store_root)
    key = (str(base), as_of or date.today())
    with _SNAPSHOT_LOCK:
        cached = _SNAPSHOT_CACHE.get(key)
    if cached is not None:
        return cached
    snapshot = _build_snapshot(base, key[1])
    with _SNAPSHOT_LOCK:
        if len(_SNAPSHOT_CACHE) >= 8:
            _SNAPSHOT_CACHE.pop(next(iter(_SNAPSHOT_CACHE)))
        _SNAPSHOT_CACHE[key] = snapshot
    return snapshot


def clear_snapshot_cache() -> None:
    """清空按交易日快照缓存（测试与手动刷新用）。"""
    with _SNAPSHOT_LOCK:
        _SNAPSHOT_CACHE.clear()


# ------------------------------------------------------------------ 六列聚合
def aggregate_sector_metrics(members: pl.DataFrame,
                             snapshot: MarketSnapshot) -> pl.DataFrame:
    """成分 ``(group_id, ts_code)`` × 当日快照 → 每板块一行六列原料。

    剔除项：成分股当日无行情（快照里没有该 ``ts_code``）或当日 ``pct_chg``
    为空（停牌）。没有有效成分的板块不会出现在结果里，由调用方整行填 ``—``。
    """
    if members.height == 0 or snapshot.rows.height == 0:
        return pl.DataFrame()
    joined = (
        members.select(['group_id', 'ts_code'])
        .unique(['group_id', 'ts_code'])
        .join(snapshot.rows, on='ts_code', how='inner')
        .filter(pl.col('pct_chg').is_not_null())
    )
    if joined.height == 0:
        return pl.DataFrame()
    weighted_num = (pl.col('pct_chg') * pl.col('circ_mv')).sum()
    circ_sum = pl.col('circ_mv').sum()
    amount_sum = pl.col('amount').sum()
    has_amount = pl.col('amount').is_not_null().any()
    has_total_mv = pl.col('total_mv').is_not_null().any()
    return (
        joined.group_by('group_id')
        .agg(
            pl.len().alias('n_quoted'),
            pl.when(circ_sum > 0).then(weighted_num / circ_sum)
            .otherwise(None).alias('pct_chg'),
            pl.when(has_amount).then(amount_sum).otherwise(None).alias('amount'),
            pl.when((circ_sum > 0) & has_amount)
            .then(amount_sum / (circ_sum * 1e4) * 100)  # circ_mv 源表单位万元
            .otherwise(None).alias('turnover'),
            pl.when(has_total_mv).then(pl.col('total_mv').sum() / 1e4)
            .otherwise(None).alias('total_mv'),
            (pl.col('pct_chg') > 0).sum().alias('up_n'),
            (pl.col('pct_chg') < 0).sum().alias('down_n'),
            (pl.col('pct_chg') == 0).sum().alias('flat_n'),
            pl.col('pct_chg').max().alias('leader_pct'),
            pl.col('name').sort_by(['pct_chg', 'circ_mv']).last().alias('leader_name'),
            pl.col('ret20').mean().alias('ret20'),
        )
    )


def format_metrics(record: dict[str, Any] | None) -> tuple[str, ...]:
    """聚合原料 → 六列显示文本；``record`` 为空表示该板块无有效成分。"""
    if not record:
        return (_EMPTY_TEXT,) * len(AGGREGATE_HEADERS)

    def _pct(value: Any) -> str:
        return _EMPTY_TEXT if value is None else f'{float(value):.2f}%'

    def _yi(value: Any) -> str:
        return _EMPTY_TEXT if value is None else f'{float(value):.2f}'

    pct = record.get('pct_chg')
    amount = record.get('amount')
    turnover = record.get('turnover')
    total_mv = record.get('total_mv')
    up = record.get('up_n')
    down = record.get('down_n')
    leader_pct = record.get('leader_pct')
    leader_name = record.get('leader_name')
    leader = _EMPTY_TEXT
    if leader_pct is not None:
        leader = f'{leader_name or ""} {float(leader_pct):+.2f}%'.strip()
    return (
        _pct(pct),
        _EMPTY_TEXT if amount is None else _yi(float(amount) / 1e8),
        _pct(turnover),
        _yi(total_mv),
        _EMPTY_TEXT if up is None or down is None else f'{int(up)}/{int(down)}',
        leader,
    )


def metrics_by_group(metrics: pl.DataFrame) -> dict[str, dict[str, Any]]:
    """``aggregate_sector_metrics`` 结果 → ``group_id → record`` 便于按行取用。"""
    if metrics.height == 0:
        return {}
    return {str(record['group_id']): record for record in metrics.iter_rows(named=True)}


def group_members(members: pl.DataFrame) -> pl.DataFrame:
    """统一成 ``(group_id, ts_code)``（保存板块归属，供聚合 join 用）。"""
    if members.height == 0:
        return pl.DataFrame()
    return members.select([
        pl.col('group_id').cast(pl.String).alias('group_id'),
        pl.col('ts_code').cast(pl.String).alias('ts_code'),
    ])


# --------------------------------------------------------------- K 线 / 分时
@dataclass(frozen=True)
class StockChartData:
    """单只个股的 K 线与分时数据（绘图只在对话框里做）。"""

    code: str
    name: str = ''
    as_of: str = ''
    dates: tuple[str, ...] = ()
    open: tuple[float, ...] = ()
    high: tuple[float, ...] = ()
    low: tuple[float, ...] = ()
    close: tuple[float, ...] = ()
    minute_times: tuple[str, ...] = ()
    minute_prices: tuple[float, ...] = ()
    minute_available: bool = False
    required_tables: tuple[str, ...] = ()
    notes: tuple[str, ...] = ()

    @property
    def has_daily(self) -> bool:
        return bool(self.dates)


def _stock_quote_path(base: Path, code: str) -> Path:
    from src.data.local_store.store import market_of

    return base / 'quotes' / 'stock' / market_of(code) / f'{code}.parquet'


def _minute_quote_path(base: Path, code: str) -> Path:
    from src.data.local_store.store import market_of

    return base / MINUTE_QUOTE_REL / market_of(code) / f'{code}.parquet'


def _member_name(base: Path, code: str) -> str:
    path = base / STOCK_BASIC_REL
    if not path.exists():
        return ''
    frame = pl.read_parquet(path)
    if 'ts_code' not in frame.columns or 'name' not in frame.columns:
        return ''
    hit = frame.filter(pl.col('ts_code').cast(pl.String) == code)
    if hit.height == 0:
        return ''
    return str(hit['name'][0] or '')


def load_stock_chart(code: str, store_root: str | Path | None = None,
                     as_of: date | None = None,
                     bars: int = CHART_BARS) -> StockChartData:
    """个股 K 线（日线前复权，末点=最新价）与分时；分时缺数据即降级。"""
    base = resolve_store_root_arg(store_root)
    target = as_of or date.today()
    name = _member_name(base, code)
    required: list[str] = []
    notes: list[str] = []

    path = _stock_quote_path(base, code)
    daily = pl.DataFrame()
    if not path.is_file():
        required.append(f'quotes/stock/**/{code}.parquet')
        notes.append('缺该股日线行情，K 线不可用。')
    else:
        frame = pl.read_parquet(path)
        needed = [name_ for name_ in
                  ('date', 'open', 'high', 'low', 'close', 'qfq_factor')
                  if name_ in frame.columns]
        if 'date' not in needed or 'close' not in needed:
            required.append(f'quotes/stock/**/{code}.parquet（date, open, high, low, close）')
        else:
            frame = frame.select(needed).filter(
                pl.col('date') <= pl.lit(target)).sort('date')
            if frame.height:
                adj = pl.col('qfq_factor') if 'qfq_factor' in frame.columns else pl.lit(1.0)
                anchor = frame.select(adj.alias('factor')).to_series()[-1]
                scale = (adj / pl.lit(anchor or 1.0)) if anchor else pl.lit(1.0)
                frame = frame.with_columns([
                    (pl.col('open') * scale).alias('open'),
                    (pl.col('high') * scale).alias('high'),
                    (pl.col('low') * scale).alias('low'),
                    (pl.col('close') * scale).alias('close'),
                ])
                daily = frame.tail(bars)

    minute_times: tuple[str, ...] = ()
    minute_prices: tuple[float, ...] = ()
    minute_available = False
    minute_path = _minute_quote_path(base, code)
    if not minute_path.is_file():
        required.append(f'{MINUTE_QUOTE_REL.as_posix()}/{code.split(".")[-1].lower()}/'
                        f'{code}.parquet')
        notes.append('本地无分钟数据，分时页不可用；不用日线插值冒充分时。')
    else:
        frame = pl.read_parquet(minute_path)
        time_col = next((col for col in ('datetime', 'time', 'datetime_str')
                         if col in frame.columns), None)
        if time_col is None or 'close' not in frame.columns:
            required.append(f'{MINUTE_QUOTE_REL.as_posix()}/{code}.parquet（datetime, close）')
            notes.append('分钟数据缺 datetime / close 列，分时页不可用。')
        else:
            # 时间列可能是 Date/Datetime，也可能是字符串：只有时间类型才按
            # target 过滤（字符串列由源端保证只含当日及以前）
            if frame.schema[time_col].is_temporal():
                frame = frame.filter(pl.col(time_col) <= pl.lit(target))
            frame = frame.sort(time_col)
            frame = frame.filter(pl.col('close').is_not_null()).tail(240)
            if frame.height:
                minute_available = True
                minute_times = tuple(str(value) for value in frame[time_col].to_list())
                minute_prices = tuple(float(value) for value in frame['close'].to_list())

    dates = tuple(str(value) for value in daily['date'].to_list()) if daily.height else ()

    def _column(name_: str) -> tuple[float, ...]:
        if not daily.height or name_ not in daily.columns:
            return ()
        return tuple(float(value) for value in daily[name_].to_list())

    if daily.height:
        notes.insert(0, 'K 线为前复权（末点等于最新原始价），成交量为源端原值；'
                        '数据取自本地列存快照，不自动刷新（重新打开才重读）。')
    return StockChartData(
        code=code,
        name=name,
        as_of=str(daily['date'][-1]) if daily.height else '',
        dates=dates,
        open=_column('open'),
        high=_column('high'),
        low=_column('low'),
        close=_column('close'),
        minute_times=minute_times,
        minute_prices=minute_prices,
        minute_available=minute_available,
        required_tables=tuple(required),
        notes=tuple(notes),
    )


def chart_ohlc(data: StockChartData) -> list[tuple[float, float, float, float, float]]:
    """``StockChartData`` → ``CandleStickItem`` 需要的 ``[(x, open, high, low, close)]``。"""
    return [
        (float(index), o, h, low, c)
        for index, (o, h, low, c)
        in enumerate(zip(data.open, data.high, data.low, data.close, strict=False))
    ]


def iter_codes(codes: Iterable[str]) -> list[str]:
    """去重且保持顺序的成分代码列表。"""
    return list(dict.fromkeys(str(code) for code in codes))
