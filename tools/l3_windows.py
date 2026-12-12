#!/usr/bin/env python3
"""L3 窗口与观测构造（S3）：只吃 S2 冻结样本，切不重叠评测窗口。

职责边界：不做成交（S4）、不做统计（S5）、不做诊断（S6）、不做编排（S7/S8）。
本模块只接收 ``tools/l3_frozen_sample.py`` 产出的冻结描述与按冻结描述取回的
逐标的日期序列，输出窗口切片、三段归段与契约既有样本键；不另行取数，也不
使用冻结区间之外的日期补齐任何窗口。

窗口规则（与《标准》§2.7 对齐）::

- 分析样本：``[max(sample_start, 2010-01-01), data_end]``，两端含；之前的
  行情只作信号预热，不切窗口。
- 原始交易日历：冻结样本内全部标的日期并集，按日期升序，一个元素算一个
  交易日；休市与跨年不重置、不插入自然日，窗口按交易日序号连续切分。
- 持有窗口：每 ``h`` 个连续交易日为一个窗口，第 k 窗为交易日序号
  ``[k*h, (k+1)*h-1]``，首尾都含，窗口之间不重叠；尾部不足 ``h`` 个交易日
  丢弃并记 ``tail_days``，既不计入全部窗口，也不计入作废。
- 事件窗口（信号日）：窗口首日是执行日，信号日固定为日历上紧邻的前一交易日
  （允许落在分析样本之前、冻结区间之内的预热段）；第 0 窗若冻结区间内没有
  前一交易日，``signal_date`` 记 ``None``，需要 lookback 时显式失败。
- 观察窗口：以信号日为末点、长度 ``lookback`` 的连续交易日切片，首尾都含；
  越出冻结区间即显式失败，不得用区间外数据补齐。
- 三段归段：按窗口起点日期归段，跨段窗口归起点段；默认分界为
  ``2015-12-31`` 与 ``2020-12-31``，替代三段由预注册冻结的两个分界日给定。
- 作废窗口：择时线为窗内主标的退市或连续缺行超过 5 个交易日；横截面线为
  窗内任一日有效标的数低于门槛。作废窗口按起点归段并计入恒等式，但缺
  ST/新股/排除事件时无法判定的两类横截面作废条件由 S4/S6 提供输入后复核。

显式失败（``WindowDataError``）：冻结描述非法、行情日期越出冻结区间、日历
为空、持有期超过 ``T_total`` 的三十分之一、没有任何有效窗口。数据不足但不
阻断切分的情形（段窗口 <30、作废比例 >30%、有效交易日 <90h、平移量 <1）
写入 ``data_state`` 与 ``unfreeze``，由 S7 决定是否出判决。

用法::

    python tools/l3_windows.py build --frozen frozen.json --h 21 \
        --line ts_long_flat --out windows.json
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date, datetime
from pathlib import Path
from typing import Any, Mapping, Sequence

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools.l3_contract import EVIDENCE_FIELDS  # noqa: E402
from tools.l3_frozen_sample import (  # noqa: E402
    FreezeError,
    frozen_evidence,
    load_frozen_sample,
)

ANALYSIS_START = '2010-01-01'
DEFAULT_SEGMENT_BOUNDARIES = ('2015-12-31', '2020-12-31')
SEGMENT_RULES = ('default_three', 'alternative_three')
LINES = ('ts_long_flat', 'cs_top_decile_long')
MIN_SEGMENT_WINDOWS = 30
MAX_VOID_RATIO = 0.30
MIN_EFFECTIVE_DAYS_PER_HOLD = 90
MAX_CONSECUTIVE_SUSPEND = 5
DEFAULT_MIN_VALID_STOCKS = 100

WINDOW_EVIDENCE_KEYS = (
    'K', 'K_full', 'K_void', 'K_void_ratio', 'K_seg', 'K_void_seg',
    'T_eff', 'tail_days', 'h', 'shift_count', 'segment_rule',
    'segment_boundaries', 'segment_actual', 'data_state',
)


class WindowError(ValueError):
    """窗口规则非法、输入不属于冻结样本或窗口无法覆盖所需数据。"""


class WindowDataError(WindowError):
    """结构性数据不足：必须显式失败，不得用区间外数据或空值补齐。"""


def _parse_date(value: Any, where: str) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        try:
            return date.fromisoformat(value.strip()[:10])
        except ValueError as exc:
            raise WindowError(f'{where}: 不是合法日期：{value!r}') from exc
    raise WindowError(f'{where}: 不是合法日期：{value!r}')


def _frame_dates(code: str, frame: Any, start: date,
                 end: date) -> list[date]:
    """取单标的交易日序列；越出冻结区间即显式失败。"""
    if not isinstance(frame, pl.DataFrame) or frame.height == 0:
        raise WindowDataError(f'{code}: 冻结样本内无行情行')
    if 'date' not in frame.columns:
        raise WindowDataError(f'{code}: 行情缺 date 列')
    dtype = frame.schema['date']
    if dtype == pl.Utf8:
        series = frame['date'].str.slice(0, 10).str.to_date('%Y-%m-%d')
    elif isinstance(dtype, pl.Datetime):
        series = frame['date'].dt.date()
    else:
        series = frame['date'].cast(pl.Date)
    dates: list[date] = []
    for raw in series.to_list():
        if raw is None:
            raise WindowDataError(f'{code}: 行情日期含空值')
        dates.append(_parse_date(raw, f'{code}.date'))
    if len(set(dates)) != len(dates):
        raise WindowDataError(f'{code}: 行情日期重复')
    dates.sort()
    if dates[0] < start or dates[-1] > end:
        raise WindowDataError(
            f'{code}: 行情日期 {dates[0]}~{dates[-1]} 越出冻结区间 '
            f'{start}~{end}，禁止用区间外数据补齐')
    return dates


def _validate_segments(rule: str, boundaries: Sequence[Any] | None,
                       analysis_start: date,
                       data_end: date) -> list[date]:
    if rule not in SEGMENT_RULES:
        raise WindowError(f'segment_rule 必须取 {SEGMENT_RULES}，实际 {rule!r}')
    if rule == 'default_three':
        if boundaries is not None:
            raise WindowError('default_three 不接受自定义分界日')
        return [_parse_date(value, 'segment_boundaries') for value in
                DEFAULT_SEGMENT_BOUNDARIES]
    if boundaries is None or len(boundaries) != 2:
        raise WindowError('alternative_three 必须给出两个内部分界日')
    first = _parse_date(boundaries[0], 'segment_boundaries[0]')
    second = _parse_date(boundaries[1], 'segment_boundaries[1]')
    if not first < second:
        raise WindowError('alternative_three 的两个分界日必须严格递增')
    if first < analysis_start or second > data_end:
        raise WindowDataError(
            f'替代三段分界日 {first}~{second} 越出分析样本 '
            f'{analysis_start}~{data_end}')
    return [first, second]


def _segment_of(day: date, boundaries: Sequence[date]) -> int:
    return 0 if day <= boundaries[0] else (1 if day <= boundaries[1] else 2)


def _max_missing_run(days: Sequence[date], present: set[date]) -> int:
    longest = current = 0
    for day in days:
        if day in present:
            current = 0
        else:
            current += 1
            longest = max(longest, current)
    return longest


def _void_reason(line: str, days: Sequence[date], covered: Sequence[int],
                 primary_dates: set[date], primary_last: date | None,
                 min_valid_stocks: int) -> tuple[bool, str, int]:
    """返回（是否作废, 原因码, 窗内无数据日数）。"""
    if line == 'ts_long_flat':
        missing = [day for day in days if day not in primary_dates]
        if primary_last is None or primary_last < days[-1]:
            return True, 'delisted_in_window', len(missing)
        if _max_missing_run(days, primary_dates) > MAX_CONSECUTIVE_SUSPEND:
            return True, 'suspended_over_5d', len(missing)
        return False, '', len(missing)
    low = [index for index, count in enumerate(covered)
           if count < min_valid_stocks]
    if low:
        return True, 'valid_stocks_below_min', len(low)
    return False, '', 0


def _validate_lookback(lookback: Any) -> int:
    if lookback is None:
        return 0
    if isinstance(lookback, bool) or not isinstance(lookback, int) \
            or lookback < 1:
        raise WindowError(f'lookback 必须是正整数，实际 {lookback!r}')
    return lookback


def build_windows(  # noqa: C901
    frozen: dict[str, Any],
    frames: Mapping[str, Any],
    *,
    h: int,
    line: str = 'ts_long_flat',
    analysis_start: Any = None,
    segment_rule: str = 'default_three',
    segment_boundaries: Sequence[Any] | None = None,
    min_valid_stocks: int = DEFAULT_MIN_VALID_STOCKS,
    primary_symbol: str | None = None,
    lookback: int | None = None,
) -> dict[str, Any]:
    """按 S2 冻结样本切窗口；输出契约既有样本键与逐窗切片。"""
    if line not in LINES:
        raise WindowError(f'line 必须取 {LINES}，实际 {line!r}')
    if isinstance(h, bool) or not isinstance(h, int) or h < 1:
        raise WindowError(f'h 必须是正整数，实际 {h!r}')
    if isinstance(min_valid_stocks, bool) or not isinstance(min_valid_stocks, int) \
            or min_valid_stocks < 1:
        raise WindowError(f'min_valid_stocks 必须是正整数，实际 {min_valid_stocks!r}')
    lookback_size = _validate_lookback(lookback)

    frozen_info = frozen_evidence(frozen)
    sample_start = _parse_date(frozen['sample_start'], 'frozen.sample_start')
    data_end = _parse_date(frozen_info['data_end'], 'frozen.data_end')
    universe = list(frozen['universe'])
    if not isinstance(frames, Mapping):
        raise WindowDataError('frames 必须是 {ts_code: DataFrame} 映射')
    missing = [code for code in universe if code not in frames]
    if missing:
        raise WindowDataError(f'冻结样本标的缺行情：{missing}')
    extra = sorted(set(frames) - set(universe))
    if extra:
        raise WindowDataError(f'frames 含冻结样本外的标的：{extra}')

    symbol_dates = {code: _frame_dates(code, frames[code], sample_start, data_end)
                    for code in universe}
    calendar = sorted({day for dates in symbol_dates.values() for day in dates})
    if not calendar:
        raise WindowDataError('冻结区间内交易日历为空')

    analysis_start_date = (
        _parse_date(analysis_start, 'analysis_start') if analysis_start is not None
        else max(sample_start, _parse_date(ANALYSIS_START, 'ANALYSIS_START')))
    if analysis_start_date > data_end:
        raise WindowDataError(
            f'分析样本起点 {analysis_start_date} 晚于 data_end {data_end}')
    boundaries = _validate_segments(segment_rule, segment_boundaries,
                                    analysis_start_date, data_end)

    analysis_days = [day for day in calendar if day >= analysis_start_date]
    total = len(analysis_days)
    if total == 0:
        raise WindowDataError(
            f'分析样本 {analysis_start_date}~{data_end} 内无交易日')
    if h > total // 30:
        raise WindowDataError(
            f'持有期 h={h} 超过 T_total//30={total // 30}（T_total={total}）')

    if line == 'ts_long_flat':
        primary = primary_symbol or universe[0]
        if primary not in symbol_dates:
            raise WindowDataError(f'择时主标的 {primary} 不在冻结样本内')
        primary_dates = set(symbol_dates[primary])
        primary_last = max(primary_dates) if primary_dates else None
    else:
        primary = ''
        primary_dates = set()
        primary_last = None

    full_windows = total // h
    tail_days = total - full_windows * h
    if full_windows == 0:
        raise WindowDataError(f'分析样本 {total} 个交易日不足一个持有期 h={h}')
    # 分析样本起点可能不是交易日（如 2010-01-01）：以首个满足
    # ``day >= analysis_start`` 的交易日为切窗起点，信号日仍取日历上的前一交易日。
    analysis_offset = calendar.index(analysis_days[0])

    windows: list[dict[str, Any]] = []
    for index in range(full_windows):
        offset = index * h
        days = analysis_days[offset:offset + h]
        covered = [sum(1 for code in universe if day in symbol_dates[code])
                   for day in days]
        void, reason, missing_days = _void_reason(
            line, days, covered, primary_dates, primary_last, min_valid_stocks)
        signal_pos = analysis_offset + offset - 1
        signal_date = calendar[signal_pos] if signal_pos >= 0 else None
        observation_start = observation_end = None
        if lookback_size:
            if signal_date is None:
                raise WindowDataError(
                    f'窗口 {index} 首日缺前一交易日，无法构造 lookback 观察窗口')
            observation_end = signal_date
            observation_start = _observation_start(
                calendar, signal_date, lookback_size, index)
        windows.append({
            'window_id': f'{line}#{index:04d}',
            'index': index,
            'line': line,
            'segment': _segment_of(days[0], boundaries),
            'start': days[0].isoformat(),
            'end': days[-1].isoformat(),
            'days': [day.isoformat() for day in days],
            'day_count': len(days),
            'signal_date': signal_date.isoformat() if signal_date else None,
            'observation_start': observation_start.isoformat()
            if observation_start else None,
            'observation_end': observation_end.isoformat()
            if observation_end else None,
            'void': void,
            'void_reason': reason,
            'missing_days': missing_days,
        })

    valid_windows = [item for item in windows if not item['void']]
    k_full = len(windows)
    k_void = k_full - len(valid_windows)
    if not valid_windows:
        raise WindowDataError(
            f'分析样本内 {k_full} 个窗口全部作废，无可用窗口')
    k = len(valid_windows)
    k_seg = [0, 0, 0]
    k_void_seg = [0, 0, 0]
    for item in windows:
        if item['void']:
            k_void_seg[item['segment']] += 1
        else:
            k_seg[item['segment']] += 1
    k_full_seg = [k_seg[index] + k_void_seg[index] for index in range(3)]
    segment_days = [0, 0, 0]
    for day in analysis_days:
        segment_days[_segment_of(day, boundaries)] += 1

    t_eff = k * h
    shift_count = max(t_eff - 2 * h + 1, 0) if line == 'ts_long_flat' else 0
    k_void_ratio = k_void / k_full
    data_state, reasons, unfreeze = _data_state(
        k, k_seg, k_void_ratio, t_eff, h, shift_count, line)
    return {
        'line': line,
        'h': h,
        'primary_symbol': primary,
        'analysis_start': analysis_start_date.isoformat(),
        'data_end': data_end.isoformat(),
        'T_total': total,
        'K_full': k_full,
        'K_void': k_void,
        'K': k,
        'K_void_ratio': k_void_ratio,
        'K_seg': k_seg,
        'K_void_seg': k_void_seg,
        'T_eff': t_eff,
        'tail_days': tail_days,
        'shift_count': shift_count,
        'segment_rule': segment_rule,
        'segment_boundaries': [day.isoformat() for day in boundaries],
        'segment_actual': {
            'T': total,
            'segment_days': segment_days,
            'K_full_seg': k_full_seg,
            'K_seg': k_seg,
            'K_void_seg': k_void_seg,
            'tail_days': tail_days,
        },
        'data_state': data_state,
        'data_sufficient': not reasons,
        'data_insufficient_reasons': reasons,
        'unfreeze': unfreeze,
        'windows': windows,
    }


def _observation_start(calendar: Sequence[date], signal_date: date,
                       lookback: int, index: int) -> date:
    position = calendar.index(signal_date)
    start = position - lookback + 1
    if start < 0:
        raise WindowDataError(
            f'窗口 {index} 的观察窗口需 {lookback} 个交易日，'
            '早于冻结区间起点，禁止用区间外数据补齐')
    return calendar[start]


def _data_state(k: int, k_seg: Sequence[int], k_void_ratio: float,
                t_eff: int, h: int, shift_count: int,
                line: str) -> tuple[str, list[str], str]:
    reasons: list[str] = []
    if any(count < MIN_SEGMENT_WINDOWS for count in k_seg):
        reasons.append('segment_windows_lt_30')
    if k_void_ratio > MAX_VOID_RATIO:
        reasons.append('void_ratio_gt_30pct')
    if t_eff < MIN_EFFECTIVE_DAYS_PER_HOLD * h:
        reasons.append('effective_days_lt_90h')
    if line == 'ts_long_flat' and shift_count < 1:
        reasons.append('shift_count_lt_1')
    if not reasons:
        return '数据充分', reasons, 'none'
    if k < MIN_SEGMENT_WINDOWS or any(
            count < MIN_SEGMENT_WINDOWS for count in k_seg):
        return '数据不足', reasons, 'extend_K30_judge2'
    return '数据不足', reasons, 'extend_data'


def window_evidence(result: Mapping[str, Any]) -> dict[str, Any]:
    """把窗口结果映射到 S1 契约既有 evidence 键，不新造第二套描述。"""
    unknown = [key for key in WINDOW_EVIDENCE_KEYS if key not in EVIDENCE_FIELDS]
    if unknown:  # pragma: no cover - 契约变更时的保护
        raise WindowError(f'evidence 契约缺键：{unknown}')
    return {key: result[key] for key in WINDOW_EVIDENCE_KEYS}


def windows_from_frozen(frozen: dict[str, Any], *, h: int,
                        line: str = 'ts_long_flat',
                        provider: Any = None, **kwargs: Any) -> dict[str, Any]:
    """按冻结描述重放取数后切窗口；不读取调用时的标的清单。"""
    frames = load_frozen_sample(frozen, provider=provider)
    return build_windows(frozen, frames, h=h, line=line, **kwargs)


def _dump(result: Mapping[str, Any]) -> str:
    return json.dumps(result, ensure_ascii=False, sort_keys=True, indent=2) + '\n'


def _run_build(args: argparse.Namespace) -> int:
    path = Path(args.frozen)
    try:
        frozen = json.loads(path.read_text(encoding='utf-8-sig'))
    except (OSError, json.JSONDecodeError) as exc:
        raise WindowError(f'{path}: 读取失败：{exc}') from exc
    boundaries = args.segment_boundary or None
    result = windows_from_frozen(
        frozen, h=args.h, line=args.line, analysis_start=args.analysis_start,
        segment_rule=args.segment_rule, segment_boundaries=boundaries,
        min_valid_stocks=args.min_valid_stocks,
        primary_symbol=args.primary_symbol, lookback=args.lookback)
    text = _dump(result)
    if args.out:
        target = Path(args.out)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding='utf-8', newline='\n')
        print(f'[l3-windows] OK {target} K={result["K"]} '
              f'K_full={result["K_full"]} K_void={result["K_void"]}')
    else:
        sys.stdout.write(text)
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='L3 窗口与观测构造')
    sub = parser.add_subparsers(dest='cmd', required=True)
    build = sub.add_parser('build', help='按冻结样本切窗口')
    build.add_argument('--frozen', required=True)
    build.add_argument('--h', type=int, required=True)
    build.add_argument('--line', choices=LINES, default='ts_long_flat')
    build.add_argument('--analysis-start')
    build.add_argument('--segment-rule', choices=SEGMENT_RULES,
                       default='default_three')
    build.add_argument('--segment-boundary', action='append', default=[])
    build.add_argument('--min-valid-stocks', type=int,
                       default=DEFAULT_MIN_VALID_STOCKS)
    build.add_argument('--primary-symbol')
    build.add_argument('--lookback', type=int)
    build.add_argument('--out')
    build.set_defaults(func=_run_build)
    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except (WindowError, FreezeError) as exc:
        print(f'[l3-windows] 失败：{exc}', file=sys.stderr)
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
