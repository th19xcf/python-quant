#!/usr/bin/env python3
# [LEGACY] P2-1 登记：内部横截面输入模块，无命令行入口，不单独对外提供入口。
"""L3 横截面输入（S4 残留样本段）：从 S2 冻结样本与 S3 窗口产出 rank_ic 序列。

主口径（本模块写死，并随 ``metadata`` 一并返回）::

- **因子值**：信号日 t 收盘的截面因子。若 ``spec.signal_definition.factor_field``
  指定且冻结行情含该列，取该列在 t 日的原值；否则用 ``lookback`` 个交易日的
  收盘动量 ``close[t] / close[t-lookback] - 1``（``lookback`` 取
  ``signal_definition.lookback``，缺省 20）。后者与仓库既有 RankIC 研究口径
  （``src/advice/factor_eval.py`` 的每日截面 Spearman）同源。
- **前瞻收益**：``open[signal_date+1] / open[signal_date+1+h]`` 反向，即
  ``open.shift(-(h+1))/open.shift(-1) - 1``：t+1 开盘进、t+h+1 开盘出（标准
  §2.7 / RD-14 的 ``t+1→t+22`` 开盘口径，h=21）。价格取冻结行情 ``open``
  列（点时前复权、as_of=data_end；区间内复权因子恒定，比值与后复权一致）。
- **中性化**：主口径 ``none``（``spec.ic_definition.neutralization`` 缺省
  ``none``）。仓库既有实测（``docs/中性化AB实测_2026-11-11.md``）显示主链路
  A1 不中性化，行业+lnMV 只是规范、未接主口径；其它取值显式失败，不静默降级。
- **样本筛选**：当日有收盘价、非停牌（``volume<=0`` 视为停牌）、上市满 60 个
  交易日（A.4.5）、未被 ``spec.excluded_codes`` 排除；ST 按日区间剔除（
  ``meta/st/raw/namechange_tushare_20261121.parquet`` 的 tushare ``namechange``
  重建区间），ST 票不进基准池也不进分组，``metadata.st_filter`` 记 ``wired``。
- **缺失处理**：因子或前瞻收益缺失的个股按 pairwise 剔除，不补值、不插值。
- **截面聚合**：每个调仓日（窗口信号日）一个 Spearman RankIC；有效股票少于
  ``MIN_PAIRS=30`` 的调仓日 RankIC 记 NaN 并不参与均值。
- **新股**：上市不足 60 个交易日不进入截面，也不进入持仓（A.4.5）。
- **退市回收**：按 A.4.7 固定优先顺序。调用方可用 ``delisting_recovery`` 传入
  ``{code: {"price": x, "basis": "..."}}``；未提供时按最后收盘价乘 0.5 核销，
  ``basis`` 记「折价」。折价口径保留为主列，同时并列输出「零回收」敏感性
  （``*_zero_recovery``：折价票直接剔除，不替代主列）。

本模块只做横截面输入构造：不取数（只消费 S2 冻结描述与 S3 窗口）、不撮合、
不统计、不判决。
"""

from __future__ import annotations

from bisect import bisect_left
from datetime import date, datetime
from pathlib import Path
from typing import Any, Mapping, Sequence

import numpy as np
import polars as pl

from tools import l3_stats as stats

#: ST 区间原始来源（tushare ``namechange`` 全量改名记录）。
ST_RAW_REL = 'data/local_store/meta/st/raw/namechange_tushare_20261121.parquet'
#: 缺 ``end_date`` 的 ST 区间视为仍有效，用远未来日兜底（与 ``st_filter_ab`` 同口径）。
ST_OPEN_END = date(2099, 12, 31)
ROOT = Path(__file__).resolve().parents[1]

#: 单日 RankIC 所需的最少有效股票数（与既有研究 MIN_PAIRS 一致）。
MIN_PAIRS = 30
#: 横截面日级有效股票数门槛（标准 §2.7.2）。
DEFAULT_MIN_VALID_STOCKS = 100
#: 新股观察期（交易日，A.4.5）。
NEW_STOCK_DAYS = 60
#: 默认因子回看交易日数。
DEFAULT_LOOKBACK = 20
N_GROUPS = 10
#: 横截面线的多头组：第 10 组（高端做多）与第 1 组（低端做多）。
#: 两条线共用同一套窗口、基准、成本与统计，只换多头组索引。
CS_LINES = ('cs_top_decile_long', 'cs_bottom_decile_long')
#: 横截面线 -> 多头组索引（组按信号值升序，第 0 组最低）。
LONG_GROUP_INDEX = {'cs_top_decile_long': N_GROUPS - 1,
                    'cs_bottom_decile_long': 0}
LAG_MAX = 6
TRADING_DAYS = 252


class CrossSectionError(ValueError):
    """横截面输入非法或无法按主口径构造。"""


def _parse_date(value: Any, where: str) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        try:
            return date.fromisoformat(value.strip()[:10])
        except ValueError as exc:
            raise CrossSectionError(f'{where}: 不是合法日期：{value!r}') from exc
    raise CrossSectionError(f'{where}: 不是合法日期：{value!r}')


def _frame_dates(frame: pl.DataFrame, code: str) -> list[date]:
    if not isinstance(frame, pl.DataFrame) or frame.height == 0:
        raise CrossSectionError(f'{code}: 行情必须是非空 DataFrame')
    if 'date' not in frame.columns:
        raise CrossSectionError(f'{code}: 行情缺 date 列')
    dtype = frame.schema['date']
    if dtype == pl.Utf8:
        series = frame['date'].str.slice(0, 10).str.to_date('%Y-%m-%d')
    elif isinstance(dtype, pl.Datetime):
        series = frame['date'].dt.date()
    else:
        series = frame['date'].cast(pl.Date)
    dates = [_parse_date(value, f'{code}.date') for value in series.to_list()]
    if len(set(dates)) != len(dates):
        raise CrossSectionError(f'{code}: 行情日期重复')
    return dates


def _value_map(frame: pl.DataFrame, dates: Sequence[date],
               column: str) -> dict[date, float]:
    values = frame[column].to_list()
    out: dict[date, float] = {}
    for day, raw in zip(dates, values, strict=False):
        if raw is None:
            continue
        try:
            out[day] = float(raw)
        except (TypeError, ValueError):
            continue
    return out


def load_st_intervals(path: str | Path | None = None
                      ) -> dict[str, list[tuple[date, date]]]:
    """从 tushare ``namechange`` 原始表重建逐段 ST 区间（与 ``st_filter_ab`` 同源）。

    返回 ``{ts_code: [(start, end), ...]}``，``end`` 缺省记为 :data:`ST_OPEN_END`。
    源文件缺失直接抛错，不得静默退化为「ST 未接线」。
    """
    target = Path(path) if path is not None else ROOT / ST_RAW_REL
    if not target.exists():
        raise CrossSectionError(f'ST 名单缺失：{target}（禁止退化为未接线）')
    frame = pl.read_parquet(target)
    missing = [column for column in ('ts_code', 'name', 'start_date', 'end_date')
               if column not in frame.columns]
    if missing:
        raise CrossSectionError(f'ST 名单缺列：{missing}（{target}）')

    def as_date(column: str) -> pl.Expr:
        if frame.schema[column] == pl.Utf8:
            return (pl.when(pl.col(column).str.strip_chars().str.len_chars() == 0)
                    .then(None).otherwise(pl.col(column))
                    .str.strptime(pl.Date, '%Y%m%d', strict=False))
        if isinstance(frame.schema[column], pl.Datetime):
            return pl.col(column).dt.date()
        return pl.col(column).cast(pl.Date)

    named = frame.select(
        pl.col('ts_code').cast(pl.Utf8),
        pl.col('name').cast(pl.Utf8).str.to_uppercase().str.contains('ST')
        .alias('is_st'),
        as_date('start_date').alias('start_date'),
        as_date('end_date').alias('end_date'),
    ).filter(pl.col('is_st'))
    out: dict[str, list[tuple[date, date]]] = {}
    for code, start, end in zip(named['ts_code'].to_list(),
                                named['start_date'].to_list(),
                                named['end_date'].to_list(), strict=False):
        if start is None:
            continue
        out.setdefault(code, []).append((start, end or ST_OPEN_END))
    return out


def _normalize_st_intervals(
        intervals: Mapping[str, Any] | None
) -> dict[str, list[tuple[date, date]]]:
    if intervals is None:
        return load_st_intervals()
    out: dict[str, list[tuple[date, date]]] = {}
    for code, spans in intervals.items():
        rows: list[tuple[date, date]] = []
        for span in spans or ():
            start = _parse_date(span[0], f'st_intervals[{code}].start')
            raw_end = span[1] if len(span) > 1 else None
            end = (_parse_date(raw_end, f'st_intervals[{code}].end')
                   if raw_end else ST_OPEN_END)
            rows.append((start, end))
        out[str(code)] = rows
    return out


def _is_st(code: str, day: date,
           intervals: Mapping[str, Sequence[tuple[date, date]]]) -> bool:
    return any(start <= day <= end for start, end in intervals.get(code, ()))


def _conventions(spec: Mapping[str, Any]) -> dict[str, Any]:
    signal = spec.get('signal_definition')
    if not isinstance(signal, Mapping):
        raise CrossSectionError('spec.signal_definition 必须是对象')
    ic = spec.get('ic_definition') or {}
    if not isinstance(ic, Mapping):
        raise CrossSectionError('spec.ic_definition 必须是对象')
    factor_field = signal.get('factor_field')
    if factor_field is not None and not isinstance(factor_field, str):
        raise CrossSectionError('spec.signal_definition.factor_field 必须是字符串')
    lookback = signal.get('lookback', DEFAULT_LOOKBACK)
    if isinstance(lookback, bool) or not isinstance(lookback, int) or lookback < 1:
        raise CrossSectionError(f'lookback 必须是正整数，实际 {lookback!r}')
    neutral = str(ic.get('neutralization', 'none')).strip().lower() or 'none'
    if neutral != 'none':
        raise CrossSectionError(
            f'横截面主口径只支持 neutralization=none，实际 {neutral!r}；'
            '行业/lnMV 中性化尚未接入主链路，不得静默降级')
    forward_price = str(ic.get('forward_price', 'open')).strip().lower()
    if forward_price != 'open':
        raise CrossSectionError(
            '横截面主口径只支持 open[t+1]→open[t+h+1]，'
            f'实际 forward_price={forward_price!r}')
    return {
        'factor_field': factor_field,
        'lookback': lookback,
        'neutralization': neutral,
        'forward_price': forward_price,
        'winsorize': (signal.get('transform_params') or {}).get('winsorize'),
    }


def _listed_date(code: str, dates: Sequence[date], sample_start: date,
                 list_dates: Mapping[str, Any] | None) -> date | None:
    """返回上市日；``None`` 表示样本起点前已上市（不施加 60 日约束）。

    优先 ``list_dates``；缺省时，若首行晚于样本起点则视为此后上市，否则视为
    样本起点前已上市（冻结区间只是样本窗口，不是上市日）。
    """
    if list_dates and code in list_dates:
        return _parse_date(list_dates[code], f'list_dates[{code}]')
    first = dates[0]
    return first if first > sample_start else None


def _is_mature(code: str, signal_date: date, dates: Sequence[date],
               listed: date | None) -> bool:
    if listed is None:
        return True
    if signal_date < listed:
        return False
    count = sum(1 for day in dates if listed <= day <= signal_date)
    return count >= NEW_STOCK_DAYS


def _factor_value(close: Mapping[date, float], dates: Sequence[date],
                  signal_date: date, factor_values: Mapping[date, float] | None,
                  lookback: int) -> float | None:
    if factor_values is not None:
        value = factor_values.get(signal_date)
        return value if value is not None and np.isfinite(value) else None
    position = bisect_left(dates, signal_date)
    if position >= len(dates) or dates[position] != signal_date:
        return None
    previous = position - lookback
    if previous < 0:
        return None
    current_close = close.get(signal_date)
    past_close = close.get(dates[previous])
    if (current_close is None or past_close is None
            or current_close <= 0 or past_close <= 0):
        return None
    return float(current_close / past_close - 1.0)


def _recovery_price(code: str, last_close: float,
                    recovery: Mapping[str, Any] | None) -> tuple[float, str]:
    raw = (recovery or {}).get(code)
    if isinstance(raw, Mapping):
        price = raw.get('price')
        basis = str(raw.get('basis') or 'provided')
    elif raw is not None:
        price = raw
        basis = 'provided'
    else:
        return float(0.5 * last_close), '折价'
    try:
        value = float(price)
    except (TypeError, ValueError) as exc:
        raise CrossSectionError(f'delisting_recovery[{code}] 价格非法：{price!r}') from exc
    if not np.isfinite(value) or value < 0:
        raise CrossSectionError(f'delisting_recovery[{code}] 价格非法：{price!r}')
    return value, basis


def _decile_groups(codes: Sequence[str], scores: Mapping[str, float]) -> list[list[str]]:
    order = sorted(codes, key=lambda code: (scores[code], code))
    total = len(order)
    base = total // N_GROUPS
    remainder = total % N_GROUPS
    groups: list[list[str]] = []
    cursor = 0
    for index in range(N_GROUPS):
        size = base + (1 if index < remainder else 0)
        groups.append(list(order[cursor:cursor + size]))
        cursor += size
    return groups


def _annualize(series: Sequence[float], window_len: int) -> float | None:
    values = np.asarray([value for value in series if np.isfinite(value)], dtype=float)
    if values.size == 0 or window_len <= 0:
        return None
    periods = TRADING_DAYS / (window_len * values.size)
    product = float(np.prod(1.0 + values))
    if product <= 0:
        return -1.0
    return float(product ** periods - 1.0)


def _mean(values: Sequence[float]) -> float | None:
    array = np.asarray([value for value in values if np.isfinite(value)], dtype=float)
    from tools.l3_portfolio_returns import period_gross_return
    if not array.size:
        return None
    weights = dict.fromkeys(range(array.size), 1.0 / array.size)
    returns = dict(zip(weights, array.tolist(), strict=True))
    return float(period_gross_return(weights, returns))


def _panel(universe: Sequence[str], rows: Sequence[Mapping[str, float]]) -> np.ndarray:
    matrix = np.full((len(rows), len(universe)), np.nan, dtype=float)
    index = {code: position for position, code in enumerate(universe)}
    for row_index, row in enumerate(rows):
        for code, value in row.items():
            matrix[row_index, index[code]] = value
    return matrix


def build_cross_section(  # noqa: C901
    spec: Mapping[str, Any],
    frozen: Mapping[str, Any],
    frames: Mapping[str, Any],
    windows: Mapping[str, Any],
    *,
    factor_field: str | None = None,
    list_dates: Mapping[str, Any] | None = None,
    delisting_recovery: Mapping[str, Any] | None = None,
    st_intervals: Mapping[str, Any] | None = None,
    min_pairs: int = MIN_PAIRS,
    min_valid_stocks: int = DEFAULT_MIN_VALID_STOCKS,
) -> dict[str, Any]:
    """按 S2 冻结样本与 S3 窗口产出 rank_ic 与横截面执行信号。

    Returns:
        含 ``rank_ic`` / ``long_excess`` / ``decile_annual_net_excess`` /
        ``year_net_excess`` / ``segment_rank_ic`` / ``ic_by_lag`` /
        ``stock_counts`` / ``weights`` / ``execution_signal`` / ``panel`` /
        ``data_sufficient`` / ``reasons`` / ``metadata`` 的字典；``cost`` 由
        S4 实际成交经 ``attach_execution_costs`` 回填。
    """
    line = windows.get('line')
    if line not in CS_LINES:
        raise CrossSectionError(
            f'windows.line 必须取 {CS_LINES}，实际 {line!r}')
    long_index = LONG_GROUP_INDEX[str(line)]
    if not isinstance(frames, Mapping):
        raise CrossSectionError('frames 必须是 {ts_code: DataFrame} 映射')
    conventions = _conventions(spec)
    field = factor_field or conventions['factor_field']
    lookback = int(conventions['lookback'])
    universe = list(frozen['universe'])
    missing = [code for code in universe if code not in frames]
    if missing:
        raise CrossSectionError(f'冻结样本标的缺行情：{missing}')
    sample_start = _parse_date(frozen['sample_start'], 'frozen.sample_start')
    h = int(windows['h'])
    excluded = set(spec.get('excluded_codes') or [])
    if not isinstance(excluded, (set, list, tuple)):
        raise CrossSectionError('spec.excluded_codes 必须是数组')

    dates_map: dict[str, list[date]] = {}
    close_map: dict[str, dict[date, float]] = {}
    open_map: dict[str, dict[date, float]] = {}
    volume_map: dict[str, dict[date, float]] = {}
    factor_map: dict[str, dict[date, float]] = {}
    listed_map: dict[str, date | None] = {}
    for code in universe:
        frame = frames[code]
        if 'open' not in frame.columns:
            raise CrossSectionError(
                f'{code}: 行情缺 open 列，无法按 open[t+1]→open[t+h+1] 计算前瞻收益')
        dates = _frame_dates(frame, code)
        dates_map[code] = dates
        close_map[code] = _value_map(frame, dates, 'close')
        open_map[code] = _value_map(frame, dates, 'open')
        if 'volume' in frame.columns:
            volume_map[code] = _value_map(frame, dates, 'volume')
        if field and field in frame.columns:
            factor_map[code] = _value_map(frame, dates, field)
        listed_map[code] = _listed_date(code, dates, sample_start, list_dates)
    use_field = bool(field) and bool(factor_map)
    st_map = _normalize_st_intervals(st_intervals)

    calendar = sorted({day for dates in dates_map.values() for day in dates})
    calendar_index = {day: index for index, day in enumerate(calendar)}

    rank_ic: list[float] = []
    long_excess: list[float] = []
    long_excess_zero: list[float] = []
    benchmark_zero: list[float] = []
    stock_counts: list[int] = []
    weights: list[list[float]] = []
    window_ids: list[str] = []
    segments: list[list[float]] = [[], [], []]
    panel_rows: list[dict[str, float]] = []
    panel_forward: list[dict[str, float]] = []
    decile_rows: list[list[float]] = []
    year_rows: dict[str, list[float]] = {}
    execution_signal: dict[str, dict[str, float]] = {}
    delisting: list[dict[str, Any]] = []
    skipped: list[str] = []

    for window in windows['windows']:
        if window['void']:
            continue
        signal_value = window.get('signal_date')
        if not signal_value:
            skipped.append(f'{window["window_id"]}:no_signal_date')
            continue
        signal_date = _parse_date(signal_value, 'window.signal_date')
        position = calendar_index.get(signal_date)
        entry_position = None if position is None else position + 1
        exit_position = None if entry_position is None else entry_position + h
        if exit_position is None or exit_position >= len(calendar):
            skipped.append(f'{window["window_id"]}:forward_beyond_calendar')
            continue
        entry_date = calendar[entry_position]
        exit_date = calendar[exit_position]
        scores: dict[str, float] = {}
        forwards: dict[str, float] = {}
        forwards_zero: dict[str, float] = {}
        for code in universe:
            if code in excluded:
                continue
            if _is_st(code, signal_date, st_map):
                continue
            dates = dates_map[code]
            if not dates or not _is_mature(code, signal_date, dates, listed_map[code]):
                continue
            close = close_map[code]
            if signal_date not in close:
                continue
            volume = volume_map.get(code)
            if volume is not None:
                traded = volume.get(signal_date)
                if traded is None or traded <= 0:
                    continue
            value = _factor_value(
                close, dates, signal_date, factor_map.get(code) if use_field else None,
                lookback)
            if value is None:
                continue
            scores[code] = value
            forward, basis = _forward_return_with_code(
                code, open_map[code], close, dates, entry_date, exit_date,
                delisting_recovery)
            if forward is not None:
                forwards[code] = forward
                if basis == 'open':
                    forwards_zero[code] = forward
            if basis and basis != 'open':
                delisting.append({'window_id': window['window_id'], 'ts_code': code,
                                  'basis': basis, 'forward_return': forward,
                                  'forward_return_zero_recovery': None})
        valid = sorted(scores)
        if len(valid) < min_pairs:
            skipped.append(f'{window["window_id"]}:valid_stocks_lt_{min_pairs}')
            continue
        if len(valid) < min_valid_stocks:
            skipped.append(f'{window["window_id"]}:valid_stocks_lt_{min_valid_stocks}')
            continue
        ic_codes = [code for code in valid if code in forwards]
        if len(ic_codes) < min_pairs:
            skipped.append(f'{window["window_id"]}:forward_pairs_lt_{min_pairs}')
            continue
        signal_row = np.asarray([scores[code] for code in ic_codes], dtype=float)
        forward_row = np.asarray([forwards[code] for code in ic_codes], dtype=float)
        ic = float(stats.rank_ic_rows(
            signal_row[None, :], forward_row[None, :])[0])
        if not np.isfinite(ic):
            skipped.append(f'{window["window_id"]}:rank_ic_nan')
            continue

        groups = _decile_groups(valid, scores)
        benchmark = _mean(list(forwards.values()))
        group_excess: list[float] = []
        for group in groups:
            values = [forwards[code] for code in group if code in forwards]
            mean = _mean(values)
            group_excess.append(float('nan') if mean is None or benchmark is None
                                else float(mean - benchmark))
        top = groups[long_index]
        top_values = [forwards[code] for code in top if code in forwards]
        top_mean = _mean(top_values)
        if top_mean is None or benchmark is None:
            label = 'top' if long_index == N_GROUPS - 1 else 'bottom'
            skipped.append(f'{window["window_id"]}:{label}_decile_empty')
            continue
        excess = float(top_mean - benchmark)
        # 零回收敏感性主列并列：折价票直接剔除（不折价、不按最后价），
        # 基准池与多头组同口径重算，仅作对照，不替代折价主列。
        benchmark_zero_value = _mean(list(forwards_zero.values()))
        top_zero_mean = _mean([forwards_zero[code] for code in top
                               if code in forwards_zero])
        if benchmark_zero_value is None:
            excess_zero = float('nan')
        else:
            benchmark_zero.append(benchmark_zero_value)
            excess_zero = (float('nan') if top_zero_mean is None
                           else float(top_zero_mean - benchmark_zero_value))

        rank_ic.append(ic)
        long_excess.append(excess)
        long_excess_zero.append(excess_zero)
        stock_counts.append(len(valid))
        segments[int(window['segment'])].append(ic)
        window_ids.append(window['window_id'])
        decile_rows.append(group_excess)
        year_rows.setdefault(window['start'][:4], []).append(excess)
        equal = 1.0 / len(top) if top else 0.0
        weights.append([equal] * len(top))
        execution_signal[window['window_id']] = (
            dict.fromkeys(top, equal) if top else {})
        panel_rows.append({code: scores[code] for code in ic_codes})
        panel_forward.append({code: forwards[code] for code in ic_codes})

    ic_by_lag = _ic_by_lag(
        windows, universe, dates_map, open_map, close_map,
        factor_map if use_field else None, excluded, listed_map, lookback, h,
        calendar, calendar_index, delisting_recovery, st_map)
    n_windows = len(rank_ic)
    reasons: list[str] = []
    if n_windows == 0:
        reasons.append('no_valid_cross_section_window')
    data_sufficient = not reasons
    decile_annual = [
        _annualize([row[index] for row in decile_rows], h)
        for index in range(N_GROUPS)] if decile_rows else []
    decile_annual = [float('nan') if value is None else value
                     for value in decile_annual]
    year_net = [float('nan') if value is None else value
                for value in (_annualize(values, h) for values in year_rows.values())]
    metadata = {
        'factor': {
            'field': field if use_field else None,
            'lookback': None if use_field else lookback,
            'formula': ('field_value' if use_field
                        else 'close[t]/close[t-lookback]-1'),
        },
        'forward': 'open[signal_date+1]/open[signal_date+h+1]-1',
        'neutralization': conventions['neutralization'],
        'forward_price': conventions['forward_price'],
        'winsorize': conventions['winsorize'],
        'missing': 'pairwise_drop',
        'frequency': 'per_rebalance_day',
        'min_pairs': int(min_pairs),
        'min_valid_stocks': int(min_valid_stocks),
        'new_stock_days': NEW_STOCK_DAYS,
        'line': line,
        'long_group_index': int(long_index),
        'st_filter': 'wired:tushare_namechange',
        'delisting_default_basis': '折价',
        'zero_recovery_basis': 'drop_delisted',
        'skipped_windows': skipped,
    }
    return {
        'rank_ic': rank_ic,
        'long_excess': long_excess,
        'long_excess_zero_recovery': long_excess_zero,
        'benchmark_zero_recovery': benchmark_zero,
        'cost': [0.0] * n_windows,
        'decile_annual_net_excess': decile_annual,
        'year_net_excess': year_net,
        'segment_rank_ic': segments,
        'ic_by_lag': ic_by_lag,
        'stock_counts': stock_counts,
        'weights': weights,
        'h': h,
        'n_windows': n_windows,
        'n_void_windows': int(windows.get('K_void') or 0),
        'window_ids': window_ids,
        'execution_signal': execution_signal,
        'panel': {
            'signal': _panel(universe, panel_rows),
            'forward_returns': _panel(universe, panel_forward),
        },
        'delisting': delisting,
        'decile_rows': decile_rows,
        'year_rows': year_rows,
        'data_sufficient': data_sufficient,
        'reasons': reasons,
        'metadata': metadata,
    }


def _forward_return_with_code(
    code: str, open_prices: Mapping[date, float], close: Mapping[date, float],
    dates: Sequence[date], entry_date: date, exit_date: date,
    recovery: Mapping[str, Any] | None,
) -> tuple[float | None, str]:
    """open[t+1]→open[t+h+1]；退市按 A.4.7 回收价对 entry 开盘折价核销。"""
    start = open_prices.get(entry_date)
    if start is None or start <= 0:
        return None, ''
    end = open_prices.get(exit_date)
    if end is not None and end > 0:
        return float(end / start - 1.0), 'open'
    last = dates[-1] if dates else None
    if last is not None and last < exit_date:
        last_close = close.get(last)
        if last_close is None or last_close <= 0:
            return None, ''
        price, basis = _recovery_price(code, last_close, recovery)
        return float(price / start - 1.0), basis
    return None, ''


def _ic_by_lag(
    windows: Mapping[str, Any],
    universe: Sequence[str],
    dates_map: Mapping[str, Sequence[date]],
    open_map: Mapping[str, Mapping[date, float]],
    close_map: Mapping[str, Mapping[date, float]],
    factor_map: Mapping[str, Mapping[date, float]] | None,
    excluded: set[str],
    listed_map: Mapping[str, date | None],
    lookback: int,
    h: int,
    calendar: Sequence[date],
    calendar_index: Mapping[date, int],
    delisting_recovery: Mapping[str, Any] | None,
    st_map: Mapping[str, Sequence[tuple[date, date]]],
) -> list[float]:
    results: list[float] = []
    for lag in range(LAG_MAX + 1):
        values: list[float] = []
        for window in windows['windows']:
            if window['void'] or not window.get('signal_date'):
                continue
            signal_date = _parse_date(window['signal_date'], 'window.signal_date')
            position = calendar_index.get(signal_date)
            if position is None:
                continue
            entry_position = position + lag * h + 1
            exit_position = entry_position + h
            if exit_position >= len(calendar):
                continue
            entry_date = calendar[entry_position]
            exit_date = calendar[exit_position]
            scores: dict[str, float] = {}
            forwards: dict[str, float] = {}
            for code in universe:
                if code in excluded:
                    continue
                if _is_st(code, signal_date, st_map):
                    continue
                dates = dates_map[code]
                if not dates or not _is_mature(code, signal_date, dates,
                                               listed_map.get(code)):
                    continue
                close = close_map[code]
                if signal_date not in close:
                    continue
                value = _factor_value(
                    close, dates, signal_date,
                    factor_map.get(code) if factor_map else None, lookback)
                if value is None:
                    continue
                forward, _basis = _forward_return_with_code(
                    code, open_map[code], close, dates, entry_date, exit_date,
                    delisting_recovery)
                if forward is None:
                    continue
                scores[code] = value
                forwards[code] = forward
            if len(scores) < MIN_PAIRS:
                continue
            codes = list(scores)
            ic = float(stats.rank_ic_rows(
                np.asarray([[scores[code] for code in codes]]),
                np.asarray([[forwards[code] for code in codes]]))[0])
            if np.isfinite(ic):
                values.append(ic)
        results.append(float(np.mean(values)) if values else float('nan'))
    return results


def attach_execution_costs(result: Mapping[str, Any],
                           exec_result: Mapping[str, Any]) -> dict[str, Any]:
    """用 S4 实际成交回填逐窗成本，并重算十组/分年净超额。"""
    by_id = {row['window_id']: row for row in exec_result.get('window_returns') or []}
    costs: list[float] = []
    for window_id in result['window_ids']:
        row = by_id.get(window_id)
        if row is None:
            costs.append(0.0)
            continue
        gross = float(row.get('gross_return') or 0.0)
        net = float(row.get('net_return') or 0.0)
        costs.append(max(0.0, gross - net))
    result['cost'] = costs
    h = int(result.get('h') or 1)
    average = float(np.mean(costs)) if costs else 0.0
    decile_rows = result.get('decile_rows') or []
    if decile_rows:
        long_index = int((result.get('metadata') or {}).get(
            'long_group_index', N_GROUPS - 1))
        annual = []
        for index in range(N_GROUPS):
            value = _annualize([row[index] for row in decile_rows], h)
            if index == long_index and value is not None:
                value -= average
            annual.append(float('nan') if value is None else value)
        result['decile_annual_net_excess'] = annual
    year_rows = result.get('year_rows') or {}
    if year_rows:
        result['year_net_excess'] = [
            float('nan') if value is None else value
            for value in (_annualize([item - average for item in values], h)
                          for values in year_rows.values())
        ]
    return dict(result)


__all__ = [
    'CS_LINES',
    'LONG_GROUP_INDEX',
    'CrossSectionError',
    'build_cross_section',
    'attach_execution_costs',
]
