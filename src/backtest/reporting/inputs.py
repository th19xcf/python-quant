"""报告输入归一化：净值曲线与交易记录 → 干净、可复现的 pandas 结构。

支持的输入形态
--------------
净值：``[{date, equity}, ...]``（引擎 ``equity_curve``）、``[[date, equity], ...]``
（runner ``nav``）、带日期索引的 ``pd.Series``、含日期/净值列的 ``DataFrame``。
交易：``[{date, signal, price, shares[, cost, stock_code]}, ...]`` 或等价 DataFrame。

处理口径
--------
- 不补点、不插值、不伪造日期；解析失败的条目剔除并计数，原样记入
  ``diagnostics``，由报告的数据质量段落披露。
- 净值日期重复时保留最后一条（同一交易日多次写入取最终值）并计数。
- 净值必须严格为正；非正净值剔除并计数，报告显式披露，避免除零或掩盖爆仓。
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from src.utils.dates import as_date

TRADE_SIGNALS = ('buy', 'sell')

#: 日历缺口告警阈值（自然日）：超过即计入 ``long_gaps``
LONG_GAP_DAYS = 15


@dataclass(frozen=True)
class EquitySeries:
    """归一化后的净值序列与其数据质量计数。"""

    series: pd.Series
    diagnostics: dict[str, Any]


@dataclass(frozen=True)
class TradeTable:
    """归一化后的交易记录表与其数据质量计数。"""

    frame: pd.DataFrame
    diagnostics: dict[str, Any]


def _equity_frame(records: Any, date_col: str, equity_col: str) -> pd.DataFrame:
    """把四种输入形态统一成含 ``date_col`` / ``equity_col`` 两列的 DataFrame。"""
    if isinstance(records, pd.Series):
        if pd.api.types.is_numeric_dtype(records.index):
            raise ValueError('净值 Series 的索引必须是日期，不能是数值索引')
        return pd.DataFrame({
            date_col: list(records.index),
            equity_col: records.to_numpy(dtype=float),
        })
    if isinstance(records, pd.DataFrame):
        missing = [c for c in (date_col, equity_col) if c not in records.columns]
        if missing:
            raise ValueError(
                f'净值 DataFrame 缺少列 {missing}；实际列 {list(records.columns)}')
        return records[[date_col, equity_col]].copy()
    if not isinstance(records, (list, tuple)):
        raise TypeError(
            '净值曲线必须是 list[dict]、list[(date, equity)]、Series 或 DataFrame，'
            f'实际 {type(records).__name__}')
    if len(records) == 0:
        return pd.DataFrame(columns=[date_col, equity_col])
    first = records[0]
    if isinstance(first, dict):
        frame = pd.DataFrame(list(records))
        missing = [c for c in (date_col, equity_col) if c not in frame.columns]
        if missing:
            raise ValueError(f'净值曲线条目缺少字段 {missing}')
        return frame[[date_col, equity_col]].copy()
    if isinstance(first, (list, tuple)):
        rows = [tuple(item)[:2] for item in records if len(item) >= 2]
        return pd.DataFrame(rows, columns=[date_col, equity_col])
    raise TypeError('净值曲线条目必须是 dict 或 (date, equity) 二元组')


def equity_curve_to_series(records: Any, *, date_col: str = 'date',
                           equity_col: str = 'equity') -> EquitySeries:
    """净值曲线 → 升序、日期唯一、严格为正的 ``pd.Series``（索引 DatetimeIndex）。

    Raises:
        ValueError: 输入形态不受支持，或列/字段缺失（与「无数据」不同，
            「无数据」由报告层判定为 ``requires_data``）。
    """
    frame = _equity_frame(records, date_col, equity_col)
    if not isinstance(frame.index, pd.RangeIndex):
        frame = frame.reset_index(drop=True)
    diagnostics: dict[str, Any] = {
        'input_rows': int(len(frame)),
        'skipped_invalid_date': 0,
        'skipped_invalid_value': 0,
        'skipped_non_positive': 0,
        'duplicate_dates': 0,
        'kept_rows': 0,
        'max_gap_days': 0,
        'long_gaps': 0,
        'start': None,
        'end': None,
    }
    if frame.empty:
        return EquitySeries(pd.Series(dtype=float, name=equity_col), diagnostics)

    parsed_dates = pd.to_datetime(
        pd.Series([as_date(value) for value in frame[date_col].tolist()]),
        errors='coerce')
    parsed_values = pd.to_numeric(frame[equity_col], errors='coerce').astype(float)
    valid = parsed_dates.notna() & parsed_values.notna() & np.isfinite(parsed_values)
    diagnostics['skipped_invalid_date'] = int(parsed_dates.isna().sum())
    diagnostics['skipped_invalid_value'] = int(
        (parsed_dates.notna()
         & (parsed_values.isna() | ~np.isfinite(parsed_values))).sum())

    usable = frame.loc[valid].copy()
    usable['_date'] = parsed_dates[valid].to_numpy()
    usable['_value'] = parsed_values[valid].to_numpy()
    usable = usable.sort_values('_date', kind='stable')
    duplicated = usable['_date'].duplicated(keep='last')
    diagnostics['duplicate_dates'] = int(duplicated.sum())
    usable = usable.loc[~duplicated]
    non_positive = usable['_value'] <= 0
    diagnostics['skipped_non_positive'] = int(non_positive.sum())
    usable = usable.loc[~non_positive]

    series = pd.Series(
        usable['_value'].to_numpy(dtype=float),
        index=pd.DatetimeIndex(usable['_date'].to_numpy(), name='date'),
        name=equity_col,
    )
    diagnostics['kept_rows'] = int(len(series))
    if len(series) >= 2:
        gaps = series.index.to_series().diff().dt.days.dropna()
        diagnostics['max_gap_days'] = int(gaps.max())
        diagnostics['long_gaps'] = int((gaps > LONG_GAP_DAYS).sum())
        diagnostics['start'] = series.index[0].date().isoformat()
        diagnostics['end'] = series.index[-1].date().isoformat()
    return EquitySeries(series, diagnostics)


def trades_to_frame(records: Any) -> TradeTable:
    """交易记录 → 归一化 DataFrame（date/signal/price/shares/cost/stock_code）。

    缺少 ``cost`` 按 0 处理；解析失败的条目剔除并计数，不做任何金额估算。
    """
    diagnostics: dict[str, Any] = {
        'input_rows': 0,
        'kept_rows': 0,
        'skipped_invalid_date': 0,
        'skipped_invalid_fields': 0,
        'skipped_unknown_signal': 0,
        'buy_rows': 0,
        'sell_rows': 0,
    }
    if isinstance(records, pd.DataFrame):
        frame = records.copy()
    elif isinstance(records, (list, tuple)):
        diagnostics['input_rows'] = int(len(records))
        frame = pd.DataFrame(list(records)) if records else pd.DataFrame()
    else:
        raise TypeError(
            f'交易记录必须是 list[dict] 或 DataFrame，实际 {type(records).__name__}')
    if frame.empty:
        return TradeTable(_empty_trade_frame(), diagnostics)
    frame = frame.reset_index(drop=True)
    diagnostics['input_rows'] = int(len(frame))

    missing = [c for c in ('date', 'signal', 'price', 'shares')
               if c not in frame.columns]
    if missing:
        raise ValueError(f'交易记录缺少字段 {missing}')

    parsed_dates = pd.to_datetime(
        pd.Series([as_date(value) for value in frame['date'].tolist()]),
        errors='coerce')
    prices = pd.to_numeric(frame['price'], errors='coerce').astype(float)
    shares = pd.to_numeric(frame['shares'], errors='coerce').astype(float)
    costs = (pd.to_numeric(frame['cost'], errors='coerce').fillna(0.0).astype(float)
             if 'cost' in frame.columns else pd.Series(0.0, index=frame.index))
    advs = (pd.to_numeric(frame['adv'], errors='coerce').astype(float)
            if 'adv' in frame.columns
            else pd.Series(np.nan, index=frame.index))
    signals = frame['signal'].astype(str).str.strip().str.lower()

    valid_date = parsed_dates.notna()
    valid_fields = (prices.notna() & np.isfinite(prices) & (prices > 0)
                    & shares.notna() & np.isfinite(shares) & (shares > 0))
    valid_signal = signals.isin(TRADE_SIGNALS)
    diagnostics['skipped_invalid_date'] = int((~valid_date).sum())
    diagnostics['skipped_invalid_fields'] = int((valid_date & ~valid_fields).sum())
    diagnostics['skipped_unknown_signal'] = int(
        (valid_date & valid_fields & ~valid_signal).sum())

    keep = valid_date & valid_fields & valid_signal
    kept = pd.DataFrame({
        'date': parsed_dates[keep].to_numpy(),
        'signal': signals[keep].to_numpy(),
        'price': prices[keep].to_numpy(),
        'shares': shares[keep].to_numpy(),
        'cost': costs[keep].to_numpy(),
        'adv': advs[keep].to_numpy(),
        'stock_code': (frame['stock_code'].astype(str).to_numpy()[keep.to_numpy()]
                       if 'stock_code' in frame.columns else ''),
    })
    kept['stock_code'] = kept['stock_code'].fillna('')
    diagnostics['kept_rows'] = int(len(kept))
    diagnostics['buy_rows'] = int((kept['signal'] == 'buy').sum())
    diagnostics['sell_rows'] = int((kept['signal'] == 'sell').sum())
    return TradeTable(kept, diagnostics)


def _empty_trade_frame() -> pd.DataFrame:
    """返回列齐全但零行的交易表，供空输入统一消费。"""
    return pd.DataFrame({
        'date': pd.to_datetime([]),
        'signal': pd.Series(dtype=str),
        'price': pd.Series(dtype=float),
        'shares': pd.Series(dtype=float),
        'cost': pd.Series(dtype=float),
        'adv': pd.Series(dtype=float),
        'stock_code': pd.Series(dtype=str),
    })


def load_result_payload(path: Path | str) -> tuple[Any, Any, dict[str, Any]]:
    """读取 JSON 结果文件 → ``(净值记录, 交易记录, 元信息)``。

    净值按 ``equity_curve`` → ``nav`` → ``equity`` 的顺序取第一个非空列表；
    交易取 ``trades``；元信息只保留标题与既有绩效块，供报告标注来源。
    """
    payload = json.loads(Path(path).read_text(encoding='utf-8'))
    if not isinstance(payload, dict):
        raise TypeError(f'{path} 的顶层必须是 JSON 对象，实际 {type(payload).__name__}')
    equity_records: Any = None
    candidates = [payload[key] for key in ('equity_curve', 'nav', 'equity')
                  if isinstance(payload.get(key), list)]
    non_empty = [item for item in candidates if item]
    if non_empty:
        equity_records = non_empty[0]
    elif candidates:
        # 键存在但列表为空：属于「无数据」，交给报告层判 requires_data
        equity_records = candidates[0]
    trades = payload.get('trades')
    meta = {key: payload[key] for key in
            ('title', 'strategy_name', 'start', 'end', 'metrics', 'performance')
            if key in payload}
    return equity_records, trades, meta


#: 基准 CSV 的日期列候选（按顺序取第一个命中）
BENCHMARK_DATE_COLUMNS = ('date', 'trade_date', '日期')
#: 基准 CSV 的净值列候选（按顺序取第一个命中）
BENCHMARK_VALUE_COLUMNS = ('equity', 'nav', 'close', '收盘')


def load_benchmark_csv(path: Path | str) -> EquitySeries:
    """基准净值 CSV → 归一化序列；列名从既有候选里按顺序识别，不做插值。"""
    frame = pd.read_csv(path)
    date_col = next((name for name in BENCHMARK_DATE_COLUMNS
                     if name in frame.columns), None)
    value_col = next((name for name in BENCHMARK_VALUE_COLUMNS
                      if name in frame.columns), None)
    if date_col is None or value_col is None:
        raise ValueError(
            f'{path} 缺少基准净值列：日期列候选 {list(BENCHMARK_DATE_COLUMNS)}、'
            f'净值列候选 {list(BENCHMARK_VALUE_COLUMNS)}；实际列 {list(frame.columns)}')
    return equity_curve_to_series(frame[[date_col, value_col]].rename(
        columns={value_col: 'equity'}))


def load_pbo_payload(path: Path | str) -> dict[str, Any]:
    """读取本地 PBO 计算结果 JSON（``tools/l6_robustness.py --out`` 产物）。"""
    payload = json.loads(Path(path).read_text(encoding='utf-8'))
    if not isinstance(payload, dict):
        raise TypeError(f'{path} 的顶层必须是 JSON 对象，实际 {type(payload).__name__}')
    return payload
