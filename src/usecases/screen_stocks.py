#!/usr/bin/env python3

"""
screen_stocks —— 选股用例（Headless API）。

用法：
    # 方式 1：直接传面板 DataFrame（调用方自己取数）
    screen_stocks(stocks_data=my_df, top_n=10)

    # 方式 2：传 top_n + period，本函数自动取面板数据
    screen_stocks(top_n=10, period='12个月')
"""

from __future__ import annotations

import calendar
from datetime import date, datetime
from typing import Any, Dict, List

import polars as pl
from loguru import logger

from src.data.quality.code_migration import load_entity_index
from src.recommendation.stock_recommender import StockRecommender

# 周期 → 回溯月数（锚点为最新交易日，不再是写死的 2024 年日期）
_PERIOD_MONTHS = {
    '1个月': 1,
    '3个月': 3,
    '6个月': 6,
    '12个月': 12,
}

# 默认股票池候选倍数：先多取候选，经硬约束剔除后再评分，避免过滤后不足 top_n
_CANDIDATE_MULTIPLIER = 6
# 硬约束（与 src/data/universe_filter.py 选股口径一致）：
# 最低股价 = 成本约束（低价股一个最小报价单位 0.01 元占比过高，佣金/滑点吞噬收益）；
# 20 日均成交额 = 流动性约束。
_MIN_PRICE = 1.5
_MIN_AMOUNT = 1.0e7
_AMOUNT_WINDOW = 20


def _months_before(anchor: date, months: int) -> date:
    """按自然月回溯，月末日期自动夹取到目标月最后一天（如 3-31 → 2-28）。"""
    year = anchor.year - (months // 12)
    month = anchor.month - (months % 12)
    if month <= 0:
        month += 12
        year -= 1
    day = min(anchor.day, calendar.monthrange(year, month)[1])
    return date(year, month, day)


def _period_range(period: str, anchor: date) -> tuple[date, date]:
    """把分析周期换算为 [开始日, 结束日]，结束日固定为最新交易日。"""
    months = _PERIOD_MONTHS.get(period, _PERIOD_MONTHS['12个月'])
    return _months_before(anchor, months), anchor


def _coerce_date(value: date | str | None) -> date | None:
    """把可选的 today 参数规范化为 date；无法解析时返回 None（交给 DB 锚点）。"""
    if value is None or isinstance(value, date):
        return value
    if isinstance(value, str):
        try:
            return date.fromisoformat(value[:10])
        except ValueError:
            logger.warning(f"无法解析选股截止日 {value!r}，将使用数据库最新交易日")
    return None


def _local_latest_trade_date(config: Any) -> date | None:
    """从本地 ``meta/daily_index.parquet`` 取最新交易日；本地不可用时返回 None。

    只取 ``data_type == 'stock'`` 的覆盖末日（股票池口径），本地列存未启用、
    文件缺失/为空/不可读时告警并回退数据库。
    """
    from src.data.local_store import (
        local_store_enabled,
        read_parquet_frame,
        resolve_store_root,
    )

    if not local_store_enabled(config):
        return None
    path = resolve_store_root(config) / 'meta' / 'daily_index.parquet'
    if not path.is_file():
        logger.warning(f"本地行情索引缺失，回退数据库取最新交易日: {path}")
        return None
    try:
        frame = read_parquet_frame(path, columns=['ts_code', 'data_type', 'end'])
        stock_rows = frame.filter(
            (pl.col('data_type') == 'stock') & pl.col('end').is_not_null())
    except (OSError, ValueError, TypeError, pl.exceptions.PolarsError) as exc:
        logger.warning(f"本地行情索引不可读，回退数据库取最新交易日: {path}: {exc}")
        return None
    if stock_rows.is_empty():
        logger.warning(f"本地行情索引无 stock 覆盖记录，回退数据库取最新交易日: {path}")
        return None
    latest = stock_rows['end'].max()
    return latest if isinstance(latest, date) else None


def _latest_trade_date(db: Any, config: Any = None) -> date:
    """取最新交易日：本地行情索引优先，其次数据库，最后回退当天。"""
    local = _local_latest_trade_date(config)
    if local is not None:
        return local
    try:
        from sqlalchemy import func

        from src.database.models.stock import StockDaily

        session = db.get_session()
        latest = session.query(func.max(StockDaily.trade_date)).scalar()
        if isinstance(latest, datetime):
            latest = latest.date()
        if isinstance(latest, date):
            return latest
        logger.warning("数据库中没有可用的交易日数据，选股日期回退到当天")
    # 兜底理由：行情库不可达时选股仍需可运行，按当天日期降级
    except Exception as e:  # noqa: BLE001
        logger.warning(f"查询最新交易日失败，选股日期回退到当天: {e}")
    return date.today()


def _is_risk_warning_name(name: Any) -> bool:
    """简称含 ST/*ST 或「退」→ 风险警示 / 退市整理，选股池直接剔除。"""
    text = str(name or '').upper().replace(' ', '')
    return 'ST' in text or '退' in text


def _hard_filter_universe(as_of: date, codes: List[str]) -> List[str]:
    """选池硬约束：剔除规则 / ST / 停牌 / 次新 / 流动性 / 低价，复用现有唯一实现。

    规则本体不在这里复制，统一委托 ``filter_selection_universe``；本地列存
    不可用（离线、缺表）时降级为「只保留已通过简称过滤的候选」并告警，保证
    旧入口仍可运行，也不把异常伪装成空池。
    """
    from src.data.universe_filter import filter_selection_universe

    result = filter_selection_universe(as_of, codes)
    dropped = {rule: len(hit) for rule, hit in result.dropped.items() if hit}
    logger.info(f"选股硬约束：{len(codes)} → {len(result.kept)}"
                + (f"，剔除 {dropped}" if dropped else "，无剔除"))
    # ST 状态未知不改变保留判定，但必须显式暴露，避免「未知」被当成「非 ST」静默放行
    unknown_st = int(result.unknowns.get('st', 0) or 0)
    if unknown_st:
        logger.warning(f"选股硬约束：{unknown_st} 只标的 ST 状态未知（按非 ST 放行，"
                       "消费侧需按 st_unknown 标记处理）")
    return list(result.kept)


def _resolve_universe(data_manager: Any, top_n: int,
                      stock_codes: List[str] | None,
                      as_of: date | None = None) -> tuple[List[str], pl.DataFrame]:
    """确定选股股票池并返回 (代码列表, stock_basic 面板)。

    默认口径：``stock_basic`` 中排除指数/基金/旧码/ST/退市整理后，按 ``ts_code``
    升序取前 ``top_n * 6`` 只候选，再经 ``filter_selection_universe`` 的
    选股硬约束（退市、ST、停牌、次新、低价、流动性）剔除，保留前
    ``top_n * 3`` 只交给评分；硬约束后为空则返回空池（由调用方返回空结果）。
    显式传入 ``stock_codes`` 时按传入顺序去重后使用，不做截断。
    """
    stock_basic = data_manager.get_stock_basic()
    entity_index = load_entity_index()

    if stock_codes:
        normalized = list(dict.fromkeys(code for code in stock_codes if code))
        return [code for code in normalized if not entity_index.is_superseded(code)], stock_basic

    if stock_basic.is_empty() or 'ts_code' not in stock_basic.columns:
        return [], stock_basic

    from src.utils.code_converter import is_fund_code, is_index_code

    records = stock_basic.to_dicts()
    codes = [
        str(row['ts_code']) for row in records
        if row.get('ts_code')
        and not is_index_code(str(row['ts_code']))
        and not is_fund_code(str(row['ts_code']))
        and not entity_index.is_superseded(str(row['ts_code']))
        and not _is_risk_warning_name(row.get('name'))
    ]
    candidates = sorted(set(codes))[:top_n * _CANDIDATE_MULTIPLIER]
    anchor = as_of or date.today()
    try:
        kept = _hard_filter_universe(anchor, candidates)
    # 兜底理由：本地列存缺失时旧入口仍需可用；候选已做简称过滤，降级不静默
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"选股硬约束不可用，仅按简称过滤使用候选池: {exc}")
        kept = candidates
    if not kept:
        logger.warning(f"选股硬约束后股票池为空（候选 {len(candidates)} 只，as_of={anchor}）")
        return [], stock_basic
    return kept[:top_n * 3], stock_basic


def _passes_panel_constraints(frame: pl.DataFrame) -> bool:
    """行情面板级硬约束：最新收盘价 ≥ 1.5 元、20 日均成交额 ≥ 1000 万元。

    与选池过滤重复校验一次是有意为之：选池侧依赖本地列存，取数侧约束只依赖
    本次面板本身，离线/降级时仍能挡住仙股与流动性不足标的。
    """
    ordered = frame.sort('date')
    closes = ordered['close'].drop_nulls()
    if closes.is_empty() or float(closes[-1]) < _MIN_PRICE:
        return False
    window = ordered.tail(_AMOUNT_WINDOW)
    if 'amount' in window.columns:
        values = window['amount'].drop_nulls().to_list()
    elif {'volume', 'close'} <= set(window.columns):
        # volume 单位为手（1 手 = 100 股），与 amount（元）口径换算
        values = (window['volume'] * window['close'] * 100).drop_nulls().to_list()
    else:
        logger.warning("行情面板缺 amount/volume 列，流动性约束跳过")
        return True
    if not values:
        return True
    return sum(float(value) for value in values) / len(values) >= _MIN_AMOUNT


def _fetch_panel(top_n: int, period: str, as_of: date | None = None, *,
                 data_manager: Any = None,
                 stock_codes: List[str] | None = None) -> pl.DataFrame | None:
    """
    取选股面板数据（后复权日线）。

    ``data_manager`` 由调用方注入（UI 传已有 DataManager 实例），本函数不再
    自建 ``Config`` / ``DatabaseManager``，避免每次选股重复建连并绕开依赖注入。

    Args:
        as_of: 分析截止日（最新交易日的显式覆盖，主要供测试固定 today）。
        stock_codes: 显式股票池；None 时按 ``_resolve_universe`` 的默认口径。
    """
    if data_manager is None:
        logger.error("screen_stocks: 未注入 data_manager，无法自动取数"
                     "（请由调用方传入 DataManager 实例）")
        return None

    db = getattr(data_manager, 'db_manager', None)
    anchor = as_of or _latest_trade_date(db, getattr(data_manager, 'config', None))
    start_date, end_date = _period_range(period, anchor)
    start_date_str, end_date_str = start_date.isoformat(), end_date.isoformat()

    codes, stock_basic = _resolve_universe(data_manager, top_n, stock_codes, as_of=anchor)
    if not codes:
        logger.warning("screen_stocks: 股票池为空（硬约束后无可用股票）")
        return None
    logger.info(f"选股股票池 {len(codes)} 只（period={period}, as_of={anchor}）")

    # 批量取数走正式读取入口（DataFetcher.get_stock_batch）；缺失标的由该入口
    # 汇总告警并从结果剔除，不再借用 AsyncDataManager 这一探测适配层。
    frames = data_manager.get_stock_batch(
        codes, start_date_str, end_date_str,
        frequency='1d', adjustment_type='hfq')

    meta: Dict[str, tuple[str | None, str | None]] = {}
    if not stock_basic.is_empty() and 'ts_code' in stock_basic.columns:
        columns = [c for c in ('ts_code', 'name', 'industry') if c in stock_basic.columns]
        for row in stock_basic.select(columns).to_dicts():
            meta[row['ts_code']] = (row.get('name'), row.get('industry'))

    stocks_data_list = []
    dropped_by_panel = 0
    for code, df in frames.items():
        if df is None or df.is_empty() or len(df) < 20:
            continue
        if not _passes_panel_constraints(df):
            dropped_by_panel += 1
            continue
        name, ind = meta.get(code, (None, None))
        stocks_data_list.append(df.with_columns([
            pl.lit(code).alias('stock_code'),
            pl.lit(name or f'股票{code}').alias('stock_name'),
            pl.lit(ind or '未知').alias('industry'),
        ]))

    if dropped_by_panel:
        logger.info(f"行情面板硬约束剔除 {dropped_by_panel} 只"
                    f"（最新价 < {_MIN_PRICE} 元或 20 日均成交额 < {_MIN_AMOUNT:.0f} 元）")
    if not stocks_data_list:
        logger.warning("screen_stocks: 硬约束后无可用行情面板（空池保护）")
        return None
    return pl.concat(stocks_data_list)


def screen_stocks(
    stocks_data: pl.DataFrame | None = None,
    top_n: int = 10,
    algorithm: str = "多因子选股",
    industry: str = "全部行业",
    weights: Dict[str, float] | None = None,
    period: str = "12个月",
    today: date | str | None = None,
    data_manager: Any | None = None,
    stock_codes: List[str] | None = None,
    **params,
) -> List[Dict[str, Any]]:
    """
    选股 —— 返回 top_n 只候选股票的评分详情。

    Args:
        stocks_data: 股票面板 DataFrame。None 时自动取数（走 period 参数）。
        top_n:       返回前 N 只。
        algorithm:   '多因子选股' | '行业轮动' | '动量策略'。
        industry:    '全部行业' 或 具体行业名。
        weights:     因子权重字典。
        period:      自动取数时的分析周期：'1个月' / '3个月' / '6个月' / '12个月'。
        today:       分析截止日（默认取数据库最新交易日）；仅自动取数时生效，
                     显式传入可让选股区间可复现。
        data_manager: 数据管理器实例（自动取数时必填，用于批量取数与元数据查询）。
        stock_codes: 显式股票池；None 时用 stock_basic 升序候选经选股硬约束
                     （ST/退市/停牌/次新/低价/流动性）后的前 top_n*3 只。

    Returns:
        List[Dict] —— 每只股票含 score / risk / industry 等（不提供收益预测）。
    """
    if stocks_data is None:
        anchor = _coerce_date(today)
        panel_kwargs: Dict[str, Any] = {}
        if data_manager is not None:
            panel_kwargs['data_manager'] = data_manager
        if stock_codes is not None:
            panel_kwargs['stock_codes'] = stock_codes
        stocks_data = _fetch_panel(top_n, period, as_of=anchor, **panel_kwargs)
        if stocks_data is None:
            logger.error("screen_stocks: 无法获取面板数据")
            return []

    recommender = StockRecommender()
    results = recommender.recommend_stocks(
        stocks_data=stocks_data,
        top_n=top_n,
        algorithm=algorithm,
        industry=industry,
        weights=weights,
        **params,
    )
    logger.info(f"选股完成: algorithm={algorithm}, top_n={top_n}, 返回 {len(results)} 只")
    return results
