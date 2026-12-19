#!/usr/bin/env python3

"""
Baostock 上游接口契约：字段串、列映射与行→记录转换收口于此。

handler 层不再出现上游字段字面量（preclose/pctChg 等）；
任何上游变更只改本文件，与 akshare_schema 对齐。
"""

import socket
from collections.abc import Callable
from datetime import datetime
from typing import Any, Tuple

import pandas as pd
import polars as pl
from loguru import logger

from src.data.rate_limit import RateLimiter
from src.utils.env_settings import source_min_interval

# Baostock 查询字段串（集中声明，避免多处字面量漂移）
DAILY_FIELDS = (
    "date,code,open,high,low,close,preclose,volume,amount,adjustflag,turn,"
    "tradestatus,pctChg,peTTM,pbMRQ,psTTM,pcfNcfTTM,isST"
)
DAILY_FIELDS_BASIC = "date,code,open,high,low,close,preclose,volume,amount,pctChg"
MINUTE_FIELDS = "date,time,code,open,high,low,close,volume,amount"

# Baostock 上游列名 -> 标准列名（供 _normalize_kline 使用）
BAOSTOCK_KLINE_COLUMN_MAP = {
    'open': 'open', 'high': 'high', 'low': 'low', 'close': 'close',
    'pre_close': 'preclose', 'volume': 'volume', 'amount': 'amount',
    'pct_chg': 'pctChg',
}


def result_to_frame(result: Any) -> pd.DataFrame:
    """把 Baostock 结果集逐页拉全并拼成 pandas DataFrame。

    baostock 0.9.4 的 ResultData.get_data() 内部仍在使用 pandas 已在 2.0 移除的
    DataFrame.append，多页结果（如 query_stock_basic 全市场、跨年日线）必然抛
    AttributeError；这里改走官方推荐的 next()/get_row_data() 逐行拉取，与 pandas
    版本无关。空结果按 fields 建空表，保持调用方 `df.empty` 语义不变。
    """
    if result.error_code != '0':
        # Baostock 把网络失败收敛成 error_code，若不显式告警，
        # 上层只会看到"数据为空"，无法区分网络中断与真的没有数据
        logger.warning(
            f"Baostock 返回错误({result.error_code}): {getattr(result, 'error_msg', '')}")
    rows = []
    while result.error_code == '0' and result.next():
        rows.append(result.get_row_data())
    return pd.DataFrame(rows, columns=result.fields)


#: 重试口径沿用 config.data 既有约定：最多重试 3 次、首次 1.0s、×2 退避、
#: 单次上限 30s。节流间隔取 ``QUANT_SOURCE_MIN_INTERVAL``（默认 0.05s）：
#: 0.05s 是仓库既有全局限速口径（``tencent/client.py`` 默认 min_interval=0.05、
#: ``docs/数据分层与维护说明_2026-11-15.md``「全局限速 min_interval=0.05s 不变」），
#: Baostock 未公开 QPS 上限，故沿用该值而不另猜（单源 ≤20 QPS）；``query()``
#: 仍逐次串行调用，并发不放大对端 QPS。
_QUERY_LIMITER = RateLimiter(
    min_interval=source_min_interval(), max_retries=3, backoff_base=1.0, max_delay=30.0,
    retry_on=(ConnectionError, TimeoutError, OSError, socket.timeout),
    log_prefix='[baostock] ',
)


def query(func: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    """经统一退避重试执行 baostock 查询，并把「链路失败」与「无数据」分开。

    baostock 把网络中断/超时/限流收敛成 ``result.error_code`` 而不是抛异常，
    直接转成空表会让上层把故障当成「该标的没有数据」。这里在重试边界内
    把 ``None`` 或非 ``'0'`` 错误码转成可重试的 ``ConnectionError``：
    - 重试耗尽后仍失败 → 抛 ConnectionError，由调用方按「源故障」记账；
    - 查询成功但零行（error_code == '0'）→ 原样返回，仍按「无数据」处理。
    """
    func_name = getattr(func, '__name__', 'query')

    def _do() -> Any:
        result = func(*args, **kwargs)
        if result is None:
            raise ConnectionError(f'baostock {func_name} 返回 None（未拿到结果集）')
        code = getattr(result, 'error_code', '0')
        if code != '0':
            message = getattr(result, 'error_msg', '')
            raise ConnectionError(
                f'baostock {func_name} 查询失败 error_code={code}: {message}')
        return result

    return _QUERY_LIMITER.call(_do)


def compute_daily_factors(raw_df: pl.DataFrame, hfq_df: pl.DataFrame
                          ) -> Tuple[pl.DataFrame | None, pl.DataFrame | None]:
    """纯计算：由原始价与后复权价求每日 qfq_factor / hfq_factor。"""
    raw = raw_df.select([
        pl.col('date'),
        pl.col('close').cast(pl.Float64).alias('close_raw'),
    ])
    joined = (raw.join(hfq_df, on='date', how='inner')
                 .filter((pl.col('close_raw') > 0)
                         & pl.col('close_hfq').is_not_null())
                 .sort('date'))
    if joined.is_empty():
        return None, None

    factor = joined['close_hfq'] / joined['close_raw']
    anchor = factor[-1]  # 区间末锚点，与 baostock 前复权口径一致
    if anchor is None or anchor <= 0:
        return None, None

    hfq_factor = pl.DataFrame({'date': joined['date'], 'hfq_factor': factor})
    qfq_factor = pl.DataFrame({'date': joined['date'], 'qfq_factor': factor / anchor})
    return qfq_factor, hfq_factor


def daily_row_to_record(row, ts_code):
    """Baostock 日线行 -> 待入库记录；缺失数值统一按 0.0 处理。

    成交量口径：Baostock 上游 volume 单位为「股」，写库契约要求
    stock_daily/index_daily 的 vol 为「手」，这里统一除以 100（1 手=100 股）。
    该函数是日线写库的唯一收口点，调用方（stock/index）不得再换算一次。

    换手率口径：上游 ``turn`` 为**百分数**（``0.1979`` 表示 0.1979%，不是
    19.79%）。实测 2026-09~11：600000.SH 连续 26 个交易日的
    ``volume / (turn / 100)`` 稳定在 3.3304e10±0.03%（流通股本 333.0 亿股），
    300750.SZ 稳定在 4.2606e9±0.01%（42.6 亿股），与公开流通股本一致；
    若按小数解释则反推股本小两个数量级且与公开数据不符。故此处原样保留
    百分数，不做 ×100/÷100 换算。停牌日上游为空串，按 0.0 处理。
    """
    close_val = float(row['close']) if row['close'] else 0.0
    pre_close_val = float(row['preclose']) if row['preclose'] else 0.0
    # 指数/自定义字段串的行可能不带 turn，缺键时按缺失处理
    turn_raw = row.get('turn') if hasattr(row, 'get') else None
    return {
        'ts_code': ts_code,
        'trade_date': datetime.strptime(row['date'], "%Y-%m-%d").date(),
        'open': float(row['open']) if row['open'] else 0.0,
        'high': float(row['high']) if row['high'] else 0.0,
        'low': float(row['low']) if row['low'] else 0.0,
        'close': close_val,
        'pre_close': pre_close_val,
        'change': close_val - pre_close_val,
        'pct_chg': float(row['pctChg']) if row['pctChg'] else 0.0,
        'vol': float(row['volume']) / 100 if row['volume'] else 0.0,
        'amount': float(row['amount']) if row['amount'] else 0.0,
        'turn': float(turn_raw) if turn_raw else 0.0,
    }


def _parse_minute_time(raw_time) -> datetime:
    """解析 Baostock 分钟线时间：``YYYYMMDDHHMMSSmmm`` 或 ISO 字符串。"""
    text = str(raw_time).strip()
    if text.isdigit():
        return datetime.strptime(text, "%Y%m%d%H%M%S%f")
    return datetime.fromisoformat(text)


def minute_row_to_record(row, ts_code):
    """Baostock 分钟线行 -> 待入库记录（与 StockMinute 列一致）。

    成交量口径：上游 volume 为「股」，StockMinute.vol 契约为「手」，
    此处统一除以 100；写入层不再换算。
    """
    return {
        'ts_code': ts_code,
        'trade_time': _parse_minute_time(row['time']),
        'open': float(row['open']) if row['open'] else 0.0,
        'high': float(row['high']) if row['high'] else 0.0,
        'low': float(row['low']) if row['low'] else 0.0,
        'close': float(row['close']) if row['close'] else 0.0,
        'vol': float(row['volume']) / 100 if row['volume'] else 0.0,
        'amount': float(row['amount']) if row['amount'] else 0.0,
    }
