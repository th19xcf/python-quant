"""「行情」页内三个板块子页签的只读数据装配层（行业 / 概念 / 地域）。

口径与数据来源（见 ``docs`` 下两份核对报告）：

- 行业：申万 PIT 区间表 ``meta/industry_pit/industry_pit_sw.parquet`` 取当前有效
  一级行业与成分家数（剔退市），行情取申万一级行业指数
  ``quotes/index/sh/8010xx.SH.parquet`` 的最新 ``pct_chg`` / ``amount`` 与
  ``close`` 派生的 20 日涨跌。指数口径与「行业热度」页的个股等权口径不同，
  页面脚注必须注明。

  注意：PIT 表的 ``industry_l1`` 是申万 6 位行业代码（如 ``110000`` 农林牧渔），
  不是指数代码；指数分片按 ``SW_L1_INDEX_CODE`` 换算成 ``801xxx.SH`` 后定位。
- 概念：需要 ``meta/concept_members.parquet``（概念成分 PIT），本地不存在时
  直接返回空态并给出所需表名，不用行情页数据冒充、不填 0。
- 地域：``meta/region/area_map.parquet``（area → 省/市映射）优先：个股地域值取
  ``meta/stock_basic.parquet`` 的 ``area`` / ``province`` / ``region`` 等列，经
  映射归一为省；stock_basic 无地域列或映射后为空时，回退
  ``meta/region_members.parquet`` 的地域成分省份（sina ``param=area``，一股一省）。
  两者都缺才空态。``area`` 里被误写成证监会行业门类的值在装配层过滤并计数，
  不回改历史数据。

本模块只读本地列存、不写盘；所有函数都可用显式 ``store_root`` 指向测试夹具。
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Callable, Iterable

import polars as pl

from src.ui.sector.aggregate import (
    CONCEPT_HEADERS as AGGREGATE_CONCEPT_HEADERS,
)
from src.ui.sector.aggregate import (
    INDUSTRY_HEADERS as AGGREGATE_INDUSTRY_HEADERS,
)
from src.ui.sector.aggregate import (
    REGION_HEADERS as AGGREGATE_REGION_HEADERS,
)
from src.ui.sector.aggregate import (
    aggregate_sector_metrics,
    format_metrics,
    load_market_snapshot,
    metrics_by_group,
)

#: 申万 PIT 区间表（L1/L2/L3）
INDUSTRY_PIT_REL = Path('meta') / 'industry_pit' / 'industry_pit_sw.parquet'
#: 证券基础信息（地域字段 area 与退市日期）
STOCK_BASIC_REL = Path('meta') / 'stock_basic.parquet'
#: 概念成分 PIT（本地不存在，缺表即空态）
CONCEPT_MEMBERS_REL = Path('meta') / 'concept_members.parquet'
#: 地域 area → 省/市映射
REGION_MAP_REL = Path('meta') / 'region' / 'area_map.parquet'
#: 地域板块成分快照（sina ``param=area``，一股一省；area_map 覆盖不到时兜底）
REGION_MEMBERS_REL = Path('meta') / 'region_members.parquet'
#: stock_basic 的个股地域列候选（与 ``tools/build_area_map.py`` 同口径，按优先级）
STOCK_AREA_COLUMNS: tuple[str, ...] = ('area', 'province', 'region', 'area_name', '省份', '地区')
#: 地域页两者都缺时的补数顺序提示
REGION_BACKFILL_HINT = ('先跑 python tools/fetch_sector_members.py --scope region --apply，'
                        '再跑 python tools/build_area_map.py --apply')
#: ``region_members`` 地域行判据（缺 ``sector_type`` 时退用 ``sector_id`` 前缀）
REGION_SECTOR_ID_PREFIX = 'region:'
#: 地域映射覆盖率下限（与 ``tools/build_area_map.py`` 默认 ``--min-coverage`` 一致）
REGION_MAP_MIN_COVERAGE = 0.98
#: 地域空态统一下一步命令
REGION_NEXT_STEP = ('python tools/fetch_sector_members.py --scope region --apply '
                    '或 python tools/build_area_map.py --apply')

#: 行业页数据列（六列聚合列头定义在 ``aggregate.AGGREGATE_HEADERS``，此处不再重复）
INDUSTRY_HEADERS: tuple[str, ...] = AGGREGATE_INDUSTRY_HEADERS
#: 概念页数据列
CONCEPT_HEADERS: tuple[str, ...] = AGGREGATE_CONCEPT_HEADERS
#: 地域页数据列
REGION_HEADERS: tuple[str, ...] = AGGREGATE_REGION_HEADERS
#: 成分股行情弹窗列（成交量按手、成交额与总市值按亿元；换手率与总市值取本地因子/估值表）
MEMBER_HEADERS: tuple[str, ...] = (
    '代码', '名称', '最新价', '涨跌幅%', '成交量(万手)', '成交额(亿)', '换手率%', '总市值(亿)',
)
#: 成分股行情只用到的行情列（按存在列读取，缺列留空）
MEMBER_QUOTE_COLUMNS: tuple[str, ...] = ('date', 'close', 'pct_chg', 'volume', 'amount')
#: 换手率事实表（与 ``src.data.local_store.turnover`` 同一路径口径）
TURNOVER_REL = Path('factors') / 'stock_turnover.parquet'
#: 估值日频快照（总市值，单位元，与 ``valuation_daily`` 原值一致）
VALUATION_REL = Path('meta') / 'financials' / 'valuation_daily.parquet'

#: ``area`` 被误写成证监会行业门类的判据（与
#: ``src/data/services/sync_stock.py::_is_industry_category_value`` 同口径：
#: 单门类字母 + 空白 + 门类名，如 ``C 制造业``）。此处复制正则而不 import，
#: 避免 UI 侧加载数据同步业务线（含 akshare / baostock）的整条依赖。
_INDUSTRY_CATEGORY_REGEX = r'^\s*[A-Za-z]\s'
_INDUSTRY_CATEGORY_PATTERN = re.compile(_INDUSTRY_CATEGORY_REGEX)

_EMPTY_TEXT = '—'


@dataclass(frozen=True)
class SectorPanel:
    """一次装配结果：列头 + 数据行 + 空态文案与所需表名。"""

    headers: tuple[str, ...]
    rows: tuple[tuple[str, ...], ...] = ()
    as_of: str = ''
    empty_message: str = ''
    required_tables: tuple[str, ...] = ()
    #: 列可显示但缺源表时的提示（如缺估值表 → 加权涨跌幅/换手率/总市值为空）
    requires_data: tuple[str, ...] = ()
    notes: tuple[str, ...] = field(default_factory=tuple)
    #: 与 ``rows`` 同序的板块键（行业 PIT 行业代码 / ``sector_type:name`` / 省份）
    row_keys: tuple[str, ...] = ()
    #: 板块键 → 当前有效成分 ``ts_code``（双击弹窗直接取用，不再重读成分表）
    member_index: dict[str, tuple[str, ...]] = field(default_factory=dict)

    @property
    def is_empty(self) -> bool:
        return not self.rows


@dataclass(frozen=True)
class SectorMembersPanel:
    """单个板块的成分股行情：列头 + 数据行 + 缺失提示。"""

    headers: tuple[str, ...]
    rows: tuple[tuple[str, ...], ...] = ()
    as_of: str = ''
    notes: tuple[str, ...] = field(default_factory=tuple)
    required_tables: tuple[str, ...] = ()
    #: 无行情（价格列留空）的成分数
    missing_quotes: int = 0

    @property
    def is_empty(self) -> bool:
        return not self.rows

    @property
    def requires_data(self) -> tuple[str, ...]:
        """缺数据时给出所需表路径；数据齐全时为空元组。"""
        return self.required_tables


# --------------------------------------------------------------------- 工具
def _default_store_root() -> Path:
    from src.data.local_store.store import resolve_store_root
    from src.utils.config import get_config

    return resolve_store_root(get_config())


def _store_root(store_root: str | Path | None) -> Path:
    return Path(store_root) if store_root is not None else _default_store_root()


def is_industry_category_value(value: Any) -> bool:
    """``area`` 值是否被误写成行业门类（如 ``C 制造业``）。"""
    return bool(_INDUSTRY_CATEGORY_PATTERN.match(str(value or '')))


def _fmt_pct(value: Any) -> str:
    return _EMPTY_TEXT if value is None else f'{float(value):.2f}%'


def _fmt_amount(value: Any) -> str:
    return _EMPTY_TEXT if value is None else f'{float(value) / 1e8:.2f}'


def _empty_panel(headers: tuple[str, ...], message: str,
                 required: tuple[str, ...] = (),
                 notes: tuple[str, ...] = ()) -> SectorPanel:
    return SectorPanel(headers=headers, empty_message=message,
                       required_tables=required, notes=notes)


def _member_index(members: pl.DataFrame,
                  group_column: str) -> dict[str, tuple[str, ...]]:
    """板块键 → 有效成分代码（升序、去重），供双击成分股弹窗直接取用。"""
    if members.height == 0 or group_column not in members.columns:
        return {}
    grouped = members.group_by(group_column).agg(
        pl.col('ts_code').cast(pl.String).unique().sort().alias('codes'))
    return {
        str(record[group_column]): tuple(record['codes'])
        for record in grouped.iter_rows(named=True)
    }


# --------------------------------------------------------------------- 行业
#: 申万 6 位一级行业代码 → 申万一级行业指数代码（2021 版 31 个，与
#: ``tools/build_sw_industry_index.py::ROSTER`` 的指数名单一一对应）。
#: PIT 表的 ``industry_l1`` 用的是 6 位行业代码，直接加 ``.SH`` 会拼出不存在的
#: ``110000.SH``，页签三列因此全部落空。
SW_L1_INDEX_CODE: dict[str, str] = {
    '110000': '801010', '220000': '801030', '230000': '801040', '240000': '801050',
    '270000': '801080', '330000': '801110', '340000': '801120', '350000': '801130',
    '360000': '801140', '370000': '801150', '410000': '801160', '420000': '801170',
    '430000': '801180', '450000': '801200', '460000': '801210', '480000': '801780',
    '490000': '801790', '510000': '801230', '610000': '801710', '620000': '801720',
    '630000': '801730', '650000': '801740', '710000': '801750', '720000': '801760',
    '730000': '801770', '280000': '801880', '640000': '801890', '740000': '801950',
    '750000': '801960', '760000': '801970', '770000': '801980',
}


def _industry_index_code(industry_l1: str) -> str | None:
    """申万行业代码 → 本地指数分片代码（``110000`` / ``801010.SI`` → ``801010.SH``）。

    6 位行业代码查 :data:`SW_L1_INDEX_CODE`；已是 ``801xxx`` 形态的直接用。
    查不到（旧分类的采掘、交运设备等无对应指数分片）返回 ``None``，行情列留空。
    """
    token = str(industry_l1 or '').split('.')[0].strip()
    if token.startswith('801'):
        return f'{token}.SH'
    code = SW_L1_INDEX_CODE.get(token)
    return f'{code}.SH' if code else None


def _read_index_quote(path: Path) -> dict[str, Any] | None:
    """读单只行业指数：最新涨跌幅/成交额与 20 日涨跌（close 派生）。"""
    if not path.exists():
        return None
    frame = pl.read_parquet(
        path, columns=['date', 'close', 'pct_chg', 'amount']).sort('date')
    if frame.height == 0:
        return None
    last = frame.row(-1, named=True)
    ret20 = None
    closes = frame['close'].drop_nulls()
    if closes.len() >= 21:
        base = closes[-21]
        if base:
            ret20 = (closes[-1] / base - 1) * 100
    return {
        'date': last['date'],
        'pct_chg': last['pct_chg'],
        'amount': last['amount'],
        'ret20': ret20,
    }


def load_industry_panel(store_root: str | Path | None = None,
                        as_of: date | None = None) -> SectorPanel:
    """行业板块：申万一级行业 + 指数行情 + 成分家数（默认涨跌幅降序）。"""
    base = _store_root(store_root)
    pit_path = base / INDUSTRY_PIT_REL
    if not pit_path.exists():
        return _empty_panel(
            INDUSTRY_HEADERS,
            '缺申万行业 PIT 区间表，需先补数',
            (INDUSTRY_PIT_REL.as_posix(), 'quotes/index/sh/801xxx.SH.parquet'),
        )

    pit = pl.read_parquet(
        pit_path,
        columns=['ts_code', 'industry_l1', 'industry_l1_name', 'in_date', 'out_date'],
    )

    # 指数分片按 PIT 行业代码逐个定位，不用通配：申万代码是 801xxx，
    # 通配 ``8010*`` 会漏掉 801710 以后的行业。
    quotes_dir = base / 'quotes' / 'index' / 'sh'
    quotes: dict[str, dict[str, Any]] = {}
    latest_dates: list[date] = []
    for industry_l1 in pit['industry_l1'].drop_nulls().unique().to_list():
        code = _industry_index_code(industry_l1)
        if code is None:
            continue
        quote = _read_index_quote(quotes_dir / f'{code}.parquet')
        if quote is None:
            continue
        quotes[code] = quote
        latest_dates.append(quote['date'])

    target = as_of or (max(latest_dates) if latest_dates else date.today())

    active = pit.filter(
        (pl.col('in_date').is_not_null())
        & (pl.col('in_date') <= pl.lit(target))
        & (pl.col('out_date').is_null() | (pl.col('out_date') >= pl.lit(target)))
    )

    stock_basic_path = base / STOCK_BASIC_REL
    if stock_basic_path.exists():
        basic = pl.read_parquet(stock_basic_path, columns=['ts_code', 'delist_date'])
        alive = basic.filter(
            pl.col('delist_date').is_null() | (pl.col('delist_date') > pl.lit(target)))
        active = active.filter(pl.col('ts_code').is_in(alive['ts_code'].implode()))

    counts = active.group_by('industry_l1').agg(
        pl.col('industry_l1_name').drop_nulls().last().alias('name'),
        pl.len().alias('n_stocks'),
    )
    if counts.height == 0:
        return _empty_panel(
            INDUSTRY_HEADERS,
            f'申万 PIT 区间表在 {target} 无有效一级行业',
            (INDUSTRY_PIT_REL.as_posix(),),
        )

    # 六列聚合按当前有效成分（剔退市）逐日计算，走 aggregate 模块的按交易日缓存
    members = active.select([
        pl.col('industry_l1').cast(pl.String).alias('group_id'),
        pl.col('industry_l1_name').cast(pl.String).alias('group_name'),
        pl.col('ts_code').cast(pl.String).alias('ts_code'),
    ])
    snapshot = load_market_snapshot(base, as_of or target)
    metrics = metrics_by_group(aggregate_sector_metrics(members, snapshot))

    raw_rows = []
    for record in counts.sort('industry_l1').iter_rows(named=True):
        code = _industry_index_code(record['industry_l1'])
        quote = quotes.get(code) if code else None
        key = str(record['industry_l1'])
        raw_rows.append({
            'key': key,
            'name': record['name'] or key,
            'ret20': None if quote is None else quote['ret20'],
            'n_stocks': record['n_stocks'],
            'metrics': metrics.get(key),
        })

    # 默认排序：加权涨跌幅降序，无有效成分行情的行业排最后
    raw_rows.sort(key=lambda row: (
        (row['metrics'] or {}).get('pct_chg') is None,
        -((row['metrics'] or {}).get('pct_chg') or 0.0),
    ))

    rows = tuple(
        (row['name'], str(row['n_stocks']))
        + format_metrics(row['metrics'])
        + (_fmt_pct(row['ret20']),)
        for row in raw_rows
    )
    notes = [
        '每列加权口径：涨跌幅=成分按流通市值加权（Σpct_chg×流通市值÷Σ流通市值，'
        '停牌/当日无行情剔除）；成交额=成分求和；换手率=成分成交额÷成分流通市值；'
        '总市值=成分求和；涨/跌家数为成分计数（平盘不计）；'
        '领涨股=当日涨幅最大者，同幅取流通市值最大；成分家数=当前有效成分计数。',
        '20 日涨跌幅取申万一级行业指数（801xxx）收盘派生，既非流通市值加权也非成分等权，'
        '与其余各列口径不同；也与「行业热度」页的个股等权口径不同。',
        '成分全停牌或全无当日行情时，该行六列显示 —，不填 0、不用昨日行情顶替。',
    ]
    notes.extend(snapshot.notes)
    if not quotes:
        notes.append('缺申万一级行业指数行情（quotes/index/sh/801xxx.SH.parquet），'
                     '20日涨跌幅列显示为空。')
    return SectorPanel(
        headers=INDUSTRY_HEADERS,
        rows=rows,
        as_of=str(snapshot.trade_date or target),
        requires_data=snapshot.required_tables,
        notes=tuple(notes),
        row_keys=tuple(row['key'] for row in raw_rows),
        member_index=_member_index(active, 'industry_l1'),
    )


# --------------------------------------------------------------- 概念 / 地域
def _active_members(members: pl.DataFrame, target: date,
                    name_col: str) -> pl.DataFrame:
    """按 PIT 区间过滤成分，并统一成 ``(group_id, group_name, ts_code)``。

    ``group_name`` 逐行取本行所属板块名：不能用整表聚合（``last()``），
    那会把同一名字广播给全部分组。名字空白或缺失时回退到 ``group_id``。
    """
    columns = set(members.columns)
    frame = members
    if 'in_date' in columns:
        frame = frame.filter(
            pl.col('in_date').is_null() | (pl.col('in_date') <= pl.lit(target)))
    if 'out_date' in columns:
        frame = frame.filter(
            pl.col('out_date').is_null() | (pl.col('out_date') >= pl.lit(target)))
    group = pl.col('sector_id') if 'sector_id' in columns else pl.col('group_id')
    group_expr = group.cast(pl.String)
    if name_col in columns:
        name_expr = pl.col(name_col).cast(pl.String).str.strip_chars()
        name_expr = (pl.when(name_expr.is_null() | (name_expr == ''))
                     .then(group_expr).otherwise(name_expr))
    else:
        name_expr = group_expr
    return frame.select([
        group_expr.alias('group_id'),
        pl.col('ts_code').cast(pl.String).alias('ts_code'),
        name_expr.alias('group_name'),
    ])


def _group_summary(members: pl.DataFrame) -> pl.DataFrame:
    """成分表 → 每板块一行的 ``(group_id, group_name, n_stocks)``。

    家数按**当前有效成分**计（含当日无行情者），六列聚合里无行情的成分
    单独剔除；两者分开，避免缺行情时家数被悄悄改小。
    """
    if members.height == 0:
        return pl.DataFrame()
    return members.group_by('group_id').agg(
        pl.col('group_name').last().alias('group_name'),
        pl.col('ts_code').n_unique().alias('n_stocks'),
    )


def _panel_rows(summary: pl.DataFrame, metrics: dict[str, dict[str, Any]]) -> list[dict]:
    """把板块汇总与六列原料拼成行字典，按加权涨跌幅降序（无数据排最后）。"""
    rows: list[dict[str, Any]] = []
    for record in summary.iter_rows(named=True):
        key = str(record['group_id'])
        metric = metrics.get(key)
        rows.append({
            'key': key,
            'name': record['group_name'] or key,
            'n_stocks': record['n_stocks'],
            'metrics': metric,
            'pct': (metric or {}).get('pct_chg'),
            'ret20': (metric or {}).get('ret20'),
        })
    rows.sort(key=lambda row: (row['pct'] is None, -(row['pct'] or 0.0), row['key']))
    return rows


def _row_text(row: dict[str, Any]) -> tuple[str, ...]:
    ret20 = row['ret20']
    return ((row['name'], str(row['n_stocks']))
            + format_metrics(row['metrics'])
            + (_fmt_pct(None if ret20 is None else ret20 * 100),))


def load_concept_panel(store_root: str | Path | None = None,
                       as_of: date | None = None) -> SectorPanel:
    """概念板块：多对多成分；缺成分表时返回空态并列出所需表。"""
    base = _store_root(store_root)
    target = as_of or date.today()
    members_path = base / CONCEPT_MEMBERS_REL
    if not members_path.exists():
        return _empty_panel(
            CONCEPT_HEADERS,
            '缺概念成分表，需先补数',
            (f'{CONCEPT_MEMBERS_REL.as_posix()}（sector_type, sector_id, sector_name, ts_code, in_date, out_date）',
             'quotes/stock/**/*.parquet'),
        )

    members = _active_members(pl.read_parquet(members_path), target, 'sector_name')
    snapshot = load_market_snapshot(base, as_of)
    if snapshot.is_empty:
        return _empty_panel(
            CONCEPT_HEADERS,
            '缺个股行情（quotes/stock），六列聚合无法计算',
            (CONCEPT_MEMBERS_REL.as_posix(), 'quotes/stock/**/*.parquet'),
        )

    metrics = metrics_by_group(aggregate_sector_metrics(members, snapshot))
    summary = _group_summary(members)
    raw_rows = _panel_rows(summary, metrics)
    rows = tuple(_row_text(row) for row in raw_rows)
    notes = [
        '每列加权口径：涨跌幅=成分按流通市值加权（Σpct_chg×流通市值÷Σ流通市值，'
        '停牌/当日无行情剔除）；成交额=成分求和；换手率=成分成交额÷成分流通市值；'
        '总市值=成分求和；涨/跌家数为成分计数（平盘不计）；'
        '领涨股=当日涨幅最大者，同幅取流通市值最大。',
        '概念为多对多标签：一股可计入多个概念，成分重复计入，合计不等于全市场。',
        '20 日涨跌幅取成分股后复权收盘的简单平均（成分等权），不是指数派生；'
        '成分为当期快照'
        '（in_date 为快照日、out_date 全空），历史成分不可得。',
        '成分全停牌或全无当日行情时，该行六列显示 —，不填 0、不用昨日行情顶替。',
    ]
    notes.extend(snapshot.notes)
    return SectorPanel(
        headers=CONCEPT_HEADERS,
        rows=rows,
        as_of=str(snapshot.trade_date or target),
        empty_message='' if rows else '概念成分表在所选时点无有效成分',
        required_tables=() if rows else (CONCEPT_MEMBERS_REL.as_posix(),),
        requires_data=snapshot.required_tables,
        notes=tuple(notes),
        row_keys=tuple(row['key'] for row in raw_rows),
        member_index=_member_index(members, 'group_id'),
    )


def _stock_area_frame(base: Path) -> tuple[pl.DataFrame | None, str | None]:
    """stock_basic 的 ``(ts_code, area)`` 与命中的地域列名；缺表或无地域列返回空。"""
    path = base / STOCK_BASIC_REL
    if not path.exists():
        return None, None
    basic = pl.read_parquet(path)
    column = next((name for name in STOCK_AREA_COLUMNS if name in basic.columns), None)
    if column is None or 'ts_code' not in basic.columns:
        return None, None
    frame = basic.select([
        pl.col('ts_code').cast(pl.String).alias('ts_code'),
        pl.col(column).cast(pl.String).alias('area'),
    ])
    return frame, column


def _region_members_frame(base: Path, target: date) -> pl.DataFrame | None:
    """地域成分快照的有效 ``(ts_code, area)``；缺表或无法确认地域行返回 ``None``。

    不走 ``_active_members``：那里 ``group_name`` 是整表聚合（末个非空值），
    会把同一省份广播给所有行；地域需要逐行板块名，故在此按行过滤 PIT 区间。
    """
    path = base / REGION_MEMBERS_REL
    if not path.exists():
        return None
    frame = pl.read_parquet(path)
    if 'sector_name' not in frame.columns or 'ts_code' not in frame.columns:
        return None
    if 'sector_type' in frame.columns:
        frame = frame.filter(pl.col('sector_type') == 'region')
    elif 'sector_id' in frame.columns:
        frame = frame.filter(
            pl.col('sector_id').cast(pl.String).str.starts_with(REGION_SECTOR_ID_PREFIX))
    else:
        return None
    if 'in_date' in frame.columns:
        frame = frame.filter(
            pl.col('in_date').is_null() | (pl.col('in_date') <= pl.lit(target)))
    if 'out_date' in frame.columns:
        frame = frame.filter(
            pl.col('out_date').is_null() | (pl.col('out_date') >= pl.lit(target)))
    trimmed = (frame.select([
        pl.col('ts_code').cast(pl.String).alias('ts_code'),
        pl.col('sector_name').cast(pl.String).alias('area'),
    ]).filter(pl.col('area').is_not_null()))
    return trimmed.unique('ts_code', keep='last') if trimmed.height else None


def load_region_panel(store_root: str | Path | None = None,
                      as_of: date | None = None) -> SectorPanel:
    """地域板块：stock_basic 地域列经 area_map 归一，覆盖不到时回退地域成分。

    ``area_map`` 只给 area → province，个股归属仍需一个逐股地域值：优先取
    ``stock_basic`` 的地域列（``area``/``province``/...）经映射归一为省；
    stock_basic 无地域列或映射后为空时，用 ``region_members`` 的地域成分
    兜底（一股一省）。四种空态文案互不相同且都带下一步命令：表不存在 /
    表为空 / 缺必需列 / area_map 覆盖率不足。
    """
    base = _store_root(store_root)
    target = as_of or date.today()
    members_path = base / REGION_MEMBERS_REL
    map_path = base / REGION_MAP_REL
    notes: list[str] = []
    source_table = REGION_MAP_REL.as_posix()

    stock, column = _stock_area_frame(base)
    total = 0
    if stock is not None:
        total = stock.height
        dirty = stock.filter(
            pl.col('area').cast(pl.String).str.contains(_INDUSTRY_CATEGORY_REGEX))
        if dirty.height:
            stock = stock.filter(~pl.col('ts_code').is_in(dirty['ts_code'].implode()))
            notes.append(f'已过滤 {column} 误写为行业门类 {dirty.height} 行（不回改历史数据）。')

    members: pl.DataFrame | None = None
    if stock is not None and map_path.exists():
        mapping = pl.read_parquet(map_path, columns=['area', 'province'])
        if mapping.height == 0:
            return _empty_panel(
                REGION_HEADERS,
                f'地域映射表为 0 行（表存在但无映射）：需先跑 {REGION_NEXT_STEP}',
                (f'{REGION_MAP_REL.as_posix()}（area, province）',),
                tuple(notes))
        mapped = (
            stock.join(mapping, on='area', how='inner')
            .select([
                pl.col('province').cast(pl.String).alias('group_id'),
                pl.col('province').cast(pl.String).alias('group_name'),
                pl.col('ts_code').cast(pl.String),
            ])
        )
        ratio = mapped.height / total if total else 0.0
        if total and ratio < REGION_MAP_MIN_COVERAGE:
            return _empty_panel(
                REGION_HEADERS,
                f'地域映射覆盖率不足（{ratio:.2%} < {REGION_MAP_MIN_COVERAGE:.0%}）：'
                '需先修 area 脏值或跑 python tools/build_area_map.py --apply '
                '--min-coverage 0.98',
                (f'{REGION_MAP_REL.as_posix()}（area, province）',),
                tuple(notes))
        if mapped.height:
            members = mapped
            notes.append('地域映射取自 meta/region/area_map.parquet。')

    if members is None and members_path.exists():
        raw = pl.read_parquet(members_path)
        missing_columns = {'sector_name', 'ts_code'} - set(raw.columns)
        if missing_columns:
            return _empty_panel(
                REGION_HEADERS,
                f'地域成分表缺必需列 {sorted(missing_columns)}：需先跑 {REGION_NEXT_STEP}',
                (f'{REGION_MEMBERS_REL.as_posix()}'
                 '（sector_name, ts_code, in_date, out_date）',))
        if raw.height == 0:
            return _empty_panel(
                REGION_HEADERS,
                f'地域成分表为 0 行（表存在但无成分）：需先跑 {REGION_NEXT_STEP}',
                (REGION_MEMBERS_REL.as_posix(),))
        fallback = _region_members_frame(base, target)
        if fallback is not None:
            province: Any = pl.col('area')
            if map_path.exists():
                mapping = pl.read_parquet(map_path, columns=['area', 'province'])
                fallback = fallback.join(mapping, on='area', how='left')
                province = pl.coalesce([pl.col('province'), pl.col('area')])
            members = fallback.select([
                province.cast(pl.String).alias('group_id'),
                province.cast(pl.String).alias('group_name'),
                pl.col('ts_code').cast(pl.String),
            ])
            source_table = REGION_MEMBERS_REL.as_posix()
            notes.append(f'回退 {REGION_MEMBERS_REL.as_posix()} 成分（一股一省）。')

    if members is None:
        if not (base / STOCK_BASIC_REL).exists():
            return _empty_panel(
                REGION_HEADERS,
                f'缺证券基础信息表（meta/stock_basic.parquet）且无地域成分表：'
                f'需先跑 {REGION_NEXT_STEP}',
                (f'{STOCK_BASIC_REL.as_posix()}（ts_code, area）',
                 f'{REGION_MEMBERS_REL.as_posix()}（sector_name, ts_code）',
                 f'{REGION_MAP_REL.as_posix()}（area, province）'))
        missing = []
        required = []
        if stock is None:
            missing.append(f'{STOCK_BASIC_REL.as_posix()} 地域列')
            required.append(f'{STOCK_BASIC_REL.as_posix()}（ts_code, area/province）')
        if not map_path.exists():
            missing.append(REGION_MAP_REL.as_posix())
            required.append(f'{REGION_MAP_REL.as_posix()}（area, province）')
        missing.append(REGION_MEMBERS_REL.as_posix())
        required.append(
            f'{REGION_MEMBERS_REL.as_posix()}（sector_type=region, sector_name, ts_code）')
        return _empty_panel(
            REGION_HEADERS,
            f'缺地域省市映射表，需先补数（缺 {"、".join(missing)}）',
            tuple(required),
            tuple(notes + [REGION_BACKFILL_HINT]),
        )

    snapshot = load_market_snapshot(base, as_of)
    if snapshot.is_empty:
        return _empty_panel(
            REGION_HEADERS,
            '缺个股行情（quotes/stock），六列聚合无法计算',
            (source_table, 'quotes/stock/**/*.parquet'),
            tuple(notes),
        )

    metrics = metrics_by_group(aggregate_sector_metrics(members, snapshot))
    raw_rows = _panel_rows(_group_summary(members), metrics)
    rows = tuple(_row_text(row) for row in raw_rows)
    return SectorPanel(
        headers=REGION_HEADERS,
        rows=rows,
        as_of=str(snapshot.trade_date or target),
        empty_message='' if rows else (
            f'地域成分在所选时点无有效成分：需先跑 {REGION_NEXT_STEP}'),
        required_tables=() if rows else (source_table,),
        requires_data=snapshot.required_tables,
        notes=tuple(notes + [
            '每列加权口径：涨跌幅=成分按流通市值加权，成交额=成分求和，'
            '换手率=成分成交额÷成分流通市值，总市值=成分求和，'
            '涨/跌家数为成分计数（平盘不计），领涨股=当日涨幅最大者、同幅取流通市值最大。',
            '20 日涨跌幅取成分股后复权收盘的简单平均（成分等权），不是指数派生。',
            '地域为一对一映射（一股一地域），家数可加总并与全市场对账；'
            '成分全停牌时该行六列显示 —。',
        ]),
        row_keys=tuple(row['key'] for row in raw_rows),
        member_index=_member_index(members, 'group_id'),
    )


# ------------------------------------------------------------- 成分股行情
def _last_member_quote(base: Path, code: str,
                       target: date) -> dict[str, Any] | None:
    """读单只成分股不晚于 ``target`` 的最后一根日线（路径口径同 LocalQuoteStore）。"""
    from src.data.local_store.store import market_of

    path = base / 'quotes' / 'stock' / market_of(code) / f'{code}.parquet'
    if not path.is_file():
        return None
    frame = pl.read_parquet(path)
    columns = [name for name in MEMBER_QUOTE_COLUMNS if name in frame.columns]
    if 'date' not in columns:
        return None
    frame = frame.select(columns).filter(pl.col('date') <= pl.lit(target))
    if frame.height == 0:
        return None
    return frame.sort('date').row(-1, named=True)


def _member_names(base: Path, codes: Iterable[str]) -> tuple[dict[str, str], bool]:
    """``ts_code`` → 名称；返回 ``(映射, stock_basic 是否可用)``。"""
    path = base / STOCK_BASIC_REL
    if not path.exists():
        return {}, False
    frame = pl.read_parquet(path)
    if 'name' not in frame.columns or 'ts_code' not in frame.columns:
        return {}, False
    wanted = set(codes)
    frame = frame.filter(pl.col('ts_code').cast(pl.String).is_in(list(wanted)))
    return {
        str(record['ts_code']): str(record['name'])
        for record in frame.select(['ts_code', 'name']).iter_rows(named=True)
        if record['name']
    }, True


def _member_turnover(base: Path, codes: Iterable[str],
                     target: date) -> tuple[dict[str, float], bool]:
    """``ts_code`` → 最新换手率（%）；返回 ``(映射, 换手率表是否可用)``。

    读法复用 :func:`src.data.local_store.turnover.read_turnover`（按票惰性扫描
    + LRU），不整表读入内存。
    """
    if not (base / TURNOVER_REL).exists():
        return {}, False
    from src.data.local_store.turnover import read_turnover

    out: dict[str, float] = {}
    for code in codes:
        try:
            frame = read_turnover(code, base, columns=('trade_date', 'turn'))
        except (OSError, pl.exceptions.PolarsError):
            return {}, False
        if frame is None or frame.height == 0:
            continue
        frame = frame.filter(pl.col('trade_date') <= pl.lit(target))
        if frame.height == 0:
            continue
        value = frame.sort('trade_date').row(-1, named=True)['turn']
        if value is not None:
            out[code] = float(value)
    return out, True


def _member_total_mv(base: Path, codes: Iterable[str],
                     target: date) -> tuple[dict[str, float], bool]:
    """``ts_code`` → 最新总市值（亿元，源表单位元 ÷ 1e8）；返回 ``(映射, 估值表是否可用)``。"""
    path = base / VALUATION_REL
    if not path.exists():
        return {}, False
    wanted = list(dict.fromkeys(codes))
    try:
        frame = (
            pl.scan_parquet(path)
            .select(['ts_code', 'trade_date', 'total_mv'])
            .filter((pl.col('ts_code').is_in(wanted))
                    & (pl.col('trade_date') <= pl.lit(target)))
            .collect()
            .sort('trade_date')
            .group_by('ts_code').last()
        )
    except (OSError, pl.exceptions.PolarsError):
        return {}, False
    return {
        str(record['ts_code']): float(record['total_mv']) / 1e8
        for record in frame.iter_rows(named=True)
        if record['total_mv'] is not None
    }, True


def load_sector_members(codes: Iterable[str], store_root: str | Path | None = None,
                        as_of: date | None = None) -> SectorMembersPanel:
    """单个板块的成分股行情（双击弹窗数据源）。

    成分代码由页面从 ``SectorPanel.member_index`` 直接传入（沿用各板块
    ``in_date`` / ``out_date`` 的 PIT 口径），本函数只补个股行情与名录，
    不再重算成分。行情取本地列存每只标的最新一根日线，换手率取
    ``factors/stock_turnover.parquet``，总市值取 ``meta/financials``
    估值快照；任一表缺失时对应列留空并在 ``required_tables`` 中列出。
    """
    base = _store_root(store_root)
    target = as_of or date.today()
    ordered = list(dict.fromkeys(str(code) for code in codes))
    if not ordered:
        return SectorMembersPanel(headers=MEMBER_HEADERS)

    quotes: dict[str, dict[str, Any]] = {}
    latest: date | None = None
    for code in ordered:
        quote = _last_member_quote(base, code, target)
        if quote is None:
            continue
        quotes[code] = quote
        quote_date = quote['date']
        if latest is None or quote_date > latest:
            latest = quote_date

    names, has_basic = _member_names(base, ordered)
    turnover, has_turnover = _member_turnover(base, ordered, target)
    total_mv, has_valuation = _member_total_mv(base, ordered, target)

    raw_rows: list[dict[str, Any]] = []
    for code in ordered:
        quote = quotes.get(code)
        raw_rows.append({
            'code': code,
            'name': names.get(code, _EMPTY_TEXT),
            'pct_chg': None if quote is None else quote.get('pct_chg'),
            'close': None if quote is None else quote.get('close'),
            'volume': None if quote is None else quote.get('volume'),
            'amount': None if quote is None else quote.get('amount'),
            'turn': turnover.get(code),
            'total_mv': total_mv.get(code),
        })

    # 与板块页一致：涨跌幅降序，无行情的成分排最后
    raw_rows.sort(key=lambda row: (
        row['pct_chg'] is None, -(row['pct_chg'] or 0.0), row['code']))

    rows = tuple(
        (
            row['code'],
            row['name'],
            _EMPTY_TEXT if row['close'] is None else f'{float(row["close"]):.2f}',
            _fmt_pct(row['pct_chg']),
            _EMPTY_TEXT if row['volume'] is None else f'{float(row["volume"]) / 1e4:.2f}',
            _fmt_amount(row['amount']),
            _fmt_pct(row['turn']),
            _EMPTY_TEXT if row['total_mv'] is None else f'{float(row["total_mv"]):.2f}',
        )
        for row in raw_rows
    )

    notes = ['行情取本地列存 quotes/stock 每只标的最新一根日线，不做盘中刷新；'
             '价格为未复权原始价，除权除息日前后不可直接比较。']
    required: list[str] = []
    if not quotes:
        notes.append('缺个股行情（quotes/stock），价格、涨跌幅、成交量与成交额列留空。')
        required.append('quotes/stock/**/*.parquet')
    if not has_basic:
        notes.append('缺 meta/stock_basic.parquet（ts_code, name），名称列留空。')
        required.append(f'{STOCK_BASIC_REL.as_posix()}（ts_code, name）')
    if not has_turnover:
        notes.append('缺 factors/stock_turnover.parquet，换手率列留空。')
        required.append(TURNOVER_REL.as_posix())
    if not has_valuation:
        notes.append('缺 meta/financials/valuation_daily.parquet，总市值列留空。')
        required.append(VALUATION_REL.as_posix())

    return SectorMembersPanel(
        headers=MEMBER_HEADERS,
        rows=rows,
        as_of=str(latest or target),
        notes=tuple(notes),
        required_tables=tuple(required),
        missing_quotes=len(ordered) - len(quotes),
    )


#: 页面可直接复用的装配入口
LOADERS: dict[str, Callable[..., SectorPanel]] = {
    'industry': load_industry_panel,
    'concept': load_concept_panel,
    'region': load_region_panel,
}
