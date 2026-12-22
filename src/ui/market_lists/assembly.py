"""导航「热点主题 / 新股」两页的只读数据装配（全部取本地列存，缺表即空态）。

口径与来源：

- **涨幅榜 / 成交额榜**：复用「行情」板块页的个股快照
  :func:`src.ui.sector.aggregate.load_market_snapshot`（``quotes/stock`` 最新
  交易日一根 + ``meta/stock_basic`` 名称 + 估值表市值），只在这份快照上排序
  取前 ``RANK_LIMIT`` 行，不另算指标、不改既有口径，因此与板块页同一份数字。
- **新股上市 / 次新股**：上市日取 ``meta/stock_basic.list_date``（名录口径），
  发行价取 ``meta/new_share.price``（2014 年起，``price_is_zero`` 行留空），
  首日表现取该股 ``quotes/stock/<市场>/<ts_code>.parquet`` 上市日首根日线；
  每只只开一次文件、按日期下推过滤，并发上限见 ``FIRST_BAR_WORKERS``。
- **新股申购**：``meta/new_share.parquet`` 的已发行记录（申购日 / 上市日 /
  发行价），只作历史记录展示，本地没有未来待申购日历。
- **港股**：本机无港股名录与行情（``data/`` 只有沪深京三市场，通达信 VIPDOC
  目录不存在），本模块不提供装配入口，导航项固定「暂无数据源」。

本模块只读本地列存、不写盘；所有函数都可用显式 ``store_root`` 指向测试夹具。
"""

from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Iterable

import polars as pl

from src.ui.sector.aggregate import (
    STOCK_BASIC_REL,
    MarketSnapshot,
    load_market_snapshot,
)

#: 证券基础信息（上市日 / 名称）
NEW_SHARE_REL = Path('meta') / 'new_share.parquet'
#: 榜单条数上限（单页最多显示行数）
RANK_LIMIT = 100
#: 新股上市默认回看窗口（自然日）
NEW_LISTING_WINDOW_DAYS = 180
#: 次新股默认窗口：上市满 ``SUB_NEW_MIN_DAYS`` 天且不超过 ``SUB_NEW_WINDOW_DAYS``
SUB_NEW_MIN_DAYS = 30
SUB_NEW_WINDOW_DAYS = 365
#: 新股申购记录默认回看窗口
IPO_RECORD_WINDOW_DAYS = 365
#: 首日行情读取的并发上限（单次任务内生效，不常驻线程池）
FIRST_BAR_WORKERS = 8
#: 首根日线的最大延迟：上市日后超过该天数才出现第一根日线时按缺行情处理
FIRST_BAR_SPAN_DAYS = 15
#: 首日行情只读这几列（按文件实际存在的列取，缺列留空）
FIRST_BAR_COLUMNS: tuple[str, ...] = ('date', 'open', 'close', 'pct_chg', 'amount')

_EMPTY_TEXT = '—'

#: 榜单列头（涨幅榜与成交额榜同列，只在排序口径上不同）
RANK_HEADERS: tuple[str, ...] = (
    '代码', '名称', '最新价', '涨跌幅%', '成交额(亿)', '换手率%', '总市值(亿)')
#: 新股列表列头（上市日 + 发行价 + 首日表现）
NEW_STOCK_HEADERS: tuple[str, ...] = (
    '代码', '名称', '上市日', '发行价', '首日开盘', '首日收盘', '首日较发行价%', '首日成交额(亿)')
#: 新股申购记录列头
IPO_RECORD_HEADERS: tuple[str, ...] = ('代码', '名称', '申购日', '上市日', '发行价')

#: (列存根, 口径键) → 装配结果；切页签不重复读盘，最多留 ``_CACHE_MAX`` 份
_PANEL_CACHE: dict[tuple[str, str], ListPanel] = {}
_PANEL_LOCK = threading.Lock()
_CACHE_MAX = 8


@dataclass(frozen=True)
class ListPanel:
    """一次装配结果：列头 + 数据行（不含序号列，序号由页面收尾时补）。

    ``rows`` 与 ``headers`` 同序；``required_tables`` 只在缺表时非空，
    页面据此显示「所需数据表」，不填 0、不用占位数据顶替。
    """

    headers: tuple[str, ...]
    rows: tuple[tuple[str, ...], ...] = ()
    as_of: str = ''
    empty_message: str = ''
    required_tables: tuple[str, ...] = ()
    notes: tuple[str, ...] = field(default_factory=tuple)

    @property
    def is_empty(self) -> bool:
        return not self.rows


def default_store_root() -> Path:
    from src.ui.sector.aggregate import default_store_root as _default

    return _default()


def _store_root(store_root: str | Path | None) -> Path:
    return Path(store_root) if store_root is not None else default_store_root()


def _text(value: Any, digits: int = 2, suffix: str = '') -> str:
    return _EMPTY_TEXT if value is None else f'{float(value):.{digits}f}{suffix}'


def _cached(key: tuple[str, str], build: Any) -> ListPanel:
    """按 ``(根目录, 口径键)`` 缓存装配结果；跨页复用，容量固定不增长。"""
    with _PANEL_LOCK:
        hit = _PANEL_CACHE.get(key)
    if hit is not None:
        return hit
    panel = build()
    with _PANEL_LOCK:
        if len(_PANEL_CACHE) >= _CACHE_MAX:
            _PANEL_CACHE.pop(next(iter(_PANEL_CACHE)))
        _PANEL_CACHE[key] = panel
    return panel


def clear_panel_cache() -> None:
    """清空装配缓存（测试与手动刷新用）。"""
    with _PANEL_LOCK:
        _PANEL_CACHE.clear()


# --------------------------------------------------------------- 榜单（热点主题）
def _snapshot_panel(snapshot: MarketSnapshot, key: str,
                    limit: int) -> ListPanel:
    if snapshot.is_empty:
        return ListPanel(
            headers=RANK_HEADERS,
            empty_message='缺个股行情（quotes/stock），无法生成榜单',
            required_tables=('quotes/stock/**/*.parquet',),
            notes=tuple(snapshot.notes),
        )
    frame = snapshot.rows.filter(pl.col('pct_chg').is_not_null())
    sort_by = 'amount' if key == 'amount' else 'pct_chg'
    if frame.height:
        frame = frame.sort(sort_by, descending=True, nulls_last=True).head(limit)
    rows: list[tuple[str, ...]] = []
    for record in frame.iter_rows(named=True):
        amount = record.get('amount')
        circ_mv = record.get('circ_mv')
        turnover = None
        if amount is not None and circ_mv:
            # 估值表 total_mv / circ_mv 实际单位是元（2026-12-22 实测：中际旭创
            # circ_mv 4.43e11 × 收盘 401.43 ≈ 11.7 亿股），故成交额÷流通市值即换手率
            turnover = float(amount) / float(circ_mv) * 100
        total_mv = record.get('total_mv')
        rows.append((
            str(record['ts_code']),
            str(record.get('name') or record['ts_code']),
            _text(record.get('close')),
            _text(record.get('pct_chg'), suffix='%'),
            _EMPTY_TEXT if amount is None else f'{float(amount) / 1e8:.2f}',
            _text(turnover, suffix='%'),
            _EMPTY_TEXT if total_mv is None else f'{float(total_mv) / 1e8:.2f}',
        ))
    basis = '成交额' if key == 'amount' else '涨跌幅'
    notes = [
        f'取本地列存最新交易日（{snapshot.trade_date}）一根日线，按{basis}降序取前 {limit} 只；'
        '当日停牌（pct_chg 为空）不参与。',
        '价格为未复权原始价；换手率=成交额÷流通市值；总市值、流通市值取 '
        'meta/financials/valuation_daily.parquet（单位为元，按 1e8 折亿元），'
        '缺该表时对应列显示 —。',
    ]
    notes.extend(snapshot.notes)
    return ListPanel(
        headers=RANK_HEADERS,
        rows=tuple(rows),
        as_of=str(snapshot.trade_date or ''),
        empty_message='最新交易日没有可用行情（全市场停牌或数据未到）',
        required_tables=snapshot.required_tables,
        notes=tuple(notes),
    )


def load_hot_rank_panel(store_root: str | Path | None = None,
                        as_of: date | None = None, *,
                        key: str = 'pct', limit: int = RANK_LIMIT) -> ListPanel:
    """热点主题榜单：``key='pct'`` 涨幅榜 / ``key='amount'`` 成交额榜。"""
    base = _store_root(store_root)
    target = as_of or date.today()
    cache_key = (str(base), f'rank:{key}:{target.isoformat()}:{limit}')
    return _cached(cache_key, lambda: _snapshot_panel(
        load_market_snapshot(base, target), key, limit))


# --------------------------------------------------------------------- 新股
def _first_bar(base: Path, code: str, start: date) -> dict[str, Any] | None:
    """上市日首根日线：单次打开该股分片，按日期下推过滤后取第一根。

    文件不存在、缺列或上市日后 ``FIRST_BAR_SPAN_DAYS`` 天内无行情都返回
    ``None``（页面显示 —），不用次日或占位数据顶替。
    """
    from src.data.local_store.store import market_of

    path = base / 'quotes' / 'stock' / market_of(code) / f'{code}.parquet'
    end = start + timedelta(days=FIRST_BAR_SPAN_DAYS)
    try:
        frame = (
            pl.scan_parquet(path)
            .select([pl.col(name) for name in FIRST_BAR_COLUMNS])
            .filter((pl.col('date') >= pl.lit(start)) & (pl.col('date') <= pl.lit(end)))
            .sort('date')
            .collect()
        )
    except (OSError, pl.exceptions.PolarsError):
        return None
    if frame.height == 0:
        return None
    return frame.row(0, named=True)


def _first_bars(base: Path,
                starts: dict[str, date]) -> dict[str, dict[str, Any]]:
    """批量取首根日线；线程数受 :data:`FIRST_BAR_WORKERS` 限制。"""
    if not starts:
        return {}
    workers = max(1, min(FIRST_BAR_WORKERS, len(starts)))
    items = list(starts.items())
    with ThreadPoolExecutor(max_workers=workers) as pool:
        results = list(pool.map(lambda item: _first_bar(base, item[0], item[1]), items))
    return {code: bar for (code, _), bar in zip(items, results, strict=True) if bar is not None}


def _listing_frame(base: Path, target: date, min_days: int,
                   window_days: int) -> pl.DataFrame:
    """``list_date`` 落在 ``(target-window, target-min]`` 的股票名录行。"""
    basic_path = base / STOCK_BASIC_REL
    if not basic_path.exists():
        return pl.DataFrame()
    basic = pl.read_parquet(basic_path)
    columns = {'ts_code', 'name', 'list_date'} - set(basic.columns)
    if columns:
        return pl.DataFrame()
    lower = target - timedelta(days=window_days)
    upper = target - timedelta(days=min_days)
    return (
        basic.select([
            pl.col('ts_code').cast(pl.String).alias('ts_code'),
            pl.col('name').cast(pl.String).alias('name'),
            pl.col('list_date'),
        ])
        .filter(pl.col('list_date').is_not_null()
                & (pl.col('list_date') > pl.lit(lower))
                & (pl.col('list_date') <= pl.lit(upper)))
        .sort(['list_date', 'ts_code'], descending=[True, False])
    )


def _issue_prices(base: Path) -> dict[str, float]:
    """发行价：``meta/new_share`` 中未标记 ``price_is_zero`` 的价格。"""
    path = base / NEW_SHARE_REL
    if not path.exists():
        return {}
    frame = pl.read_parquet(path)
    if 'ts_code' not in frame.columns or 'price' not in frame.columns:
        return {}
    if 'price_is_zero' in frame.columns:
        frame = frame.filter(~pl.col('price_is_zero').fill_null(False))
    frame = frame.filter(pl.col('price').is_not_null() & (pl.col('price') > 0))
    return {
        str(record['ts_code']): float(record['price'])
        for record in frame.select(['ts_code', 'price']).iter_rows(named=True)
    }


def _new_stock_panel(base: Path, target: date, *, min_days: int,
                     window_days: int,
                     empty_message: str) -> ListPanel:
    listings = _listing_frame(base, target, min_days, window_days)
    required: list[str] = []
    if not (base / STOCK_BASIC_REL).exists():
        return ListPanel(
            headers=NEW_STOCK_HEADERS,
            empty_message='缺证券基础信息表（含 list_date），无法确定上市日',
            required_tables=(f'{STOCK_BASIC_REL.as_posix()}（ts_code, name, list_date）',),
        )
    if listings.height == 0:
        return ListPanel(
            headers=NEW_STOCK_HEADERS,
            empty_message=empty_message,
            required_tables=tuple(required),
        )
    prices = _issue_prices(base)
    has_new_share = (base / NEW_SHARE_REL).exists()
    starts = {
        str(record['ts_code']): record['list_date']
        for record in listings.select(['ts_code', 'list_date']).iter_rows(named=True)
    }
    bars = _first_bars(base, starts)

    rows: list[tuple[str, ...]] = []
    for record in listings.iter_rows(named=True):
        code = str(record['ts_code'])
        bar = bars.get(code) or {}
        price = prices.get(code)
        close = bar.get('close')
        # 上市首根日线的 pct_chg 在源表恒为 0（首日无前收），故用发行价作基准
        vs_issue = (float(close) / float(price) - 1) * 100 if price and close else None
        rows.append((
            code,
            str(record['name'] or code),
            str(record['list_date']),
            _text(price),
            _text(bar.get('open')),
            _text(close),
            _text(vs_issue, suffix='%'),
            _EMPTY_TEXT if bar.get('amount') is None else f'{float(bar["amount"]) / 1e8:.2f}',
        ))

    notes = [
        f'上市日取 meta/stock_basic.parquet 的 list_date（名录口径），区间 ({(target - timedelta(days=window_days))}, '
        f'{(target - timedelta(days=min_days))}]，按上市日倒序。',
        f'首日表现取该股上市日（最多延后 {FIRST_BAR_SPAN_DAYS} 天）首根本地日线，'
        '未复权原始价；上市日无本地行情时该列显示 —，不用次日行情顶替。',
        '上市首根的 pct_chg 在源表恒为 0（首日无前收），故「首日较发行价%」按 '
        '首日收盘 ÷ 发行价 − 1 计算，发行价缺失时显示 —。',
    ]
    if not has_new_share:
        required.append(f'{NEW_SHARE_REL.as_posix()}（ts_code, price）')
        notes.append('缺 meta/new_share.parquet：发行价列留空。')
    missing_bars = len(starts) - len(bars)
    if missing_bars:
        notes.append(f'{missing_bars} 只缺上市日首根行情（本地无该股分片或首根晚于上市日 '
                     f'{FIRST_BAR_SPAN_DAYS} 天），首日各列显示 —。')
    return ListPanel(
        headers=NEW_STOCK_HEADERS,
        rows=tuple(rows),
        as_of=str(target),
        empty_message=empty_message,
        required_tables=tuple(required),
        notes=tuple(notes),
    )


def load_new_listing_panel(store_root: str | Path | None = None,
                           as_of: date | None = None, *,
                           window_days: int = NEW_LISTING_WINDOW_DAYS) -> ListPanel:
    """新股上市：近 ``window_days`` 天上市的新股与首日表现。"""
    base = _store_root(store_root)
    target = as_of or date.today()
    cache_key = (str(base), f'listing:{target.isoformat()}:{window_days}')
    return _cached(cache_key, lambda: _new_stock_panel(
        base, target, min_days=0, window_days=window_days,
        empty_message=f'近 {window_days} 天没有新上市股票（名录 list_date 无该区间记录）'))


def load_sub_new_panel(store_root: str | Path | None = None,
                       as_of: date | None = None, *,
                       min_days: int = SUB_NEW_MIN_DAYS,
                       window_days: int = SUB_NEW_WINDOW_DAYS) -> ListPanel:
    """次新股：上市满 ``min_days`` 天且不超过 ``window_days`` 天的股票。"""
    base = _store_root(store_root)
    target = as_of or date.today()
    cache_key = (str(base), f'sub_new:{target.isoformat()}:{min_days}:{window_days}')
    return _cached(cache_key, lambda: _new_stock_panel(
        base, target, min_days=min_days, window_days=window_days,
        empty_message=f'没有上市满 {min_days} 天且不足 {window_days} 天的次新股'))


def load_ipo_record_panel(store_root: str | Path | None = None,
                          as_of: date | None = None, *,
                          window_days: int = IPO_RECORD_WINDOW_DAYS) -> ListPanel:
    """新股申购：``meta/new_share`` 的近端已发行记录（非未来日历）。"""
    base = _store_root(store_root)
    target = as_of or date.today()
    cache_key = (str(base), f'ipo:{target.isoformat()}:{window_days}')
    return _cached(cache_key, lambda: _ipo_record_panel(base, target, window_days))


def _ipo_record_panel(base: Path, target: date, window_days: int) -> ListPanel:
    path = base / NEW_SHARE_REL
    if not path.exists():
        return ListPanel(
            headers=IPO_RECORD_HEADERS,
            empty_message='缺新股发行记录表（meta/new_share.parquet），无法展示申购记录',
            required_tables=(f'{NEW_SHARE_REL.as_posix()}'
                             '（ts_code, ipo_date, issue_date, price）',),
        )
    frame = pl.read_parquet(path)
    missing = {'ts_code', 'ipo_date'} - set(frame.columns)
    if missing:
        return ListPanel(
            headers=IPO_RECORD_HEADERS,
            empty_message=f'新股发行记录表缺必需列 {sorted(missing)}',
            required_tables=(NEW_SHARE_REL.as_posix(),),
        )
    lower = target - timedelta(days=window_days)
    frame = frame.filter(pl.col('ipo_date').is_not_null()
                         & (pl.col('ipo_date') > pl.lit(lower))
                         & (pl.col('ipo_date') <= pl.lit(target)))
    if frame.height and (base / STOCK_BASIC_REL).exists():
        names = pl.read_parquet(base / STOCK_BASIC_REL)
        if {'ts_code', 'name'} <= set(names.columns):
            frame = frame.join(
                names.select([pl.col('ts_code').cast(pl.String).alias('ts_code'),
                              pl.col('name').cast(pl.String).alias('name')]),
                on='ts_code', how='left')
    if 'name' not in frame.columns:
        frame = frame.with_columns(pl.col('ts_code').alias('name'))
    if 'price' not in frame.columns:
        frame = frame.with_columns(pl.lit(None, dtype=pl.Float64).alias('price'))
    if 'issue_date' not in frame.columns:
        frame = frame.with_columns(pl.lit(None, dtype=pl.Date).alias('issue_date'))
    frame = frame.sort(['ipo_date', 'ts_code'], descending=[True, False])
    rows = tuple(
        (
            str(record['ts_code']),
            str(record.get('name') or record['ts_code']),
            str(record['ipo_date']),
            _EMPTY_TEXT if record.get('issue_date') is None else str(record['issue_date']),
            _text(record.get('price')),
        )
        for record in frame.iter_rows(named=True)
    )
    return ListPanel(
        headers=IPO_RECORD_HEADERS,
        rows=rows,
        as_of=str(target),
        empty_message=f'近 {window_days} 天没有新股发行记录',
        notes=(
            '本地 meta/new_share.parquet 只含已发生的发行记录（tushare new_share），'
            '不含未来待申购日历，本页仅作历史记录展示，不构成申购建议。',
            '申购日=ipo_date（上网发行日）、上市日=issue_date；发行价按源表 price，'
            '源表标记 price_is_zero 的行显示 —。',
        ),
    )


#: 页面可直接复用的装配入口
LOADERS: dict[str, Any] = {
    'rank_pct': load_hot_rank_panel,
    'rank_amount': load_hot_rank_panel,
    'new_listing': load_new_listing_panel,
    'sub_new': load_sub_new_panel,
    'ipo_record': load_ipo_record_panel,
}


def iter_codes(rows: Iterable[tuple[str, ...]]) -> list[str]:
    """行首列代码按出现顺序去重（供双击跳技术分析时复用列表顺序）。"""
    return list(dict.fromkeys(str(row[0]) for row in rows if row and row[0]))
