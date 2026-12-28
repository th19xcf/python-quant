#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 无稳定 CLI 契约（内部计算 / 研究模块），只读运行；不纳入 mypy 与冒烟门禁
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""统一「超额对标」：两条逐期收益序列先对齐交集窗口，再算超额。

判决链（``tools/benchmark_equal_weight.py``，同期同池等权、195 期、
2010-01-12~2026-10-27、年化 8.4796%）与 L3 判决共用同一 21 日网格，可直接
对齐；而 ``evaluate_all`` / ``evaluate_score_scheme`` 的起止由输入面板与因子
回看期决定，窗口天然错位，直接拿两条年化相减会放大或掩盖真实超额。

本工具只做一件事：把两条按日期索引的逐期收益序列取交集，在交集窗口上分别
复利年化，并给出「逐期超额复利年化」（每个窗口先算策略 − 基准，得逐期超额
序列后按窗口复利年化，不是关键比值、也不是年化相减）。口径与基准工具一致：
252 交易日轴、几何年化、期收益按 ``horizon`` 个交易日一期。

交集期数少于较长序列的 ``min_coverage``（默认 80%）时强制报错，必须显式
``--allow-partial`` 才降级计算——日期索引错位应当当场暴露，而不是静默丢掉
大半样本。

用法::

    .venv\\Scripts\\python.exe tools/excess_alignment.py \\
        --strategy work/strategy_periods.csv \\
        --benchmark work/benchmark_equal_weight_2026-12-24.json
    .venv\\Scripts\\python.exe tools/excess_alignment.py \\
        --strategy s.csv --benchmark b.json --allow-partial --json work/excess.json

序列格式：``date`` + 逐期收益列（``return`` / ``ret`` / ``r`` 任一），
``.csv`` 直接读，``.json`` 支持 ``{"periods": [...]}`` 或记录数组。

基准侧只有一个合法来源：``tools/benchmark_equal_weight.py --json`` 的逐期输出
（``work/benchmark_equal_weight_<日期>.json``）。``--benchmark`` 缺省即取该目录
下最新一份，禁止另造第二条基准序列（策略自带的基准列、回测产物的 benchmark 列
一律不得混入）。
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import numpy as np
import polars as pl

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

#: 基准序列唯一来源：判决基准工具的逐期输出文件名模式
BENCHMARK_GLOB = 'benchmark_equal_weight_*.json'

#: 再平衡间隔（交易日）与年化轴，与 ``tools/benchmark_equal_weight.py`` 一致
HORIZON = 21
TRADING_DAYS = 252.0
#: 交集覆盖率下限：低于它即视为日期索引错位，须显式 ``--allow-partial``
MIN_COVERAGE = 0.8
#: 被剔除期对累计收益的影响上限（小数）：超过即视为窗口位移，须显式确认
WINDOW_SHIFT_PP = 0.005
#: 数值比较容差：年化一律按容差比较，禁用 ``==``
TOL = 1e-12

_DATE_ALIASES = ('date', 'dt', 'trade_date')
_RETURN_ALIASES = ('return', 'ret', 'r')


def annualize(cumulative: float, periods: int, horizon: int = HORIZON,
              trading_days: float = TRADING_DAYS) -> float:
    """252 交易日轴几何年化；累计 ≤ -1 或期数为 0 时返回 NaN。

    与 ``tools/benchmark_equal_weight.py::_annualize`` 同一公式（同口径铁律）。
    """
    years = periods * horizon / trading_days
    if periods <= 0 or years <= 0 or not np.isfinite(cumulative) or cumulative <= -1.0:
        return float('nan')
    return float((1.0 + cumulative) ** (1.0 / years) - 1.0)


def _load_records(source: object) -> pl.DataFrame:
    """把 ``DataFrame`` / 路径 / 记录数组统一读成 ``DataFrame``。"""
    if isinstance(source, pl.DataFrame):
        return source
    if isinstance(source, (str, Path)):
        path = Path(source)
        if not path.is_file():
            raise ValueError(f'序列文件不存在：{path}')
        if path.suffix.lower() == '.json':
            raw = json.loads(path.read_text(encoding='utf-8'))
            if isinstance(raw, dict):
                raw = raw.get('periods', raw.get('records'))
                if raw is None:
                    raise ValueError(f'{path} 缺少 periods/records 字段')
            return pl.DataFrame(raw)
        return pl.read_csv(path)
    if isinstance(source, (list, tuple)):
        if not source:
            raise ValueError('序列为空')
        return pl.DataFrame(list(source))
    raise TypeError(f'不支持的序列类型：{type(source).__name__}')


def _normalize(source: object, label: str) -> pl.DataFrame:
    """规范成 ``date``（ISO 字符串）+ ``ret``（Float64）两列，并按日期升序。"""
    frame = _load_records(source)
    columns = {name.lower(): name for name in frame.columns}
    date_col = next((columns[key] for key in _DATE_ALIASES if key in columns), None)
    ret_col = next((columns[key] for key in _RETURN_ALIASES if key in columns), None)
    if date_col is None or ret_col is None:
        raise ValueError(
            f'{label} 序列须含日期列（{"/".join(_DATE_ALIASES)}）与收益列'
            f'（{"/".join(_RETURN_ALIASES)}），实际列：{frame.columns}')
    series = frame.select(
        pl.col(date_col).cast(pl.String).str.slice(0, 10).alias('date'),
        pl.col(ret_col).cast(pl.Float64).alias('ret'),
    ).sort('date')
    if series.is_empty():
        raise ValueError(f'{label} 序列为空')
    duplicated = series.filter(pl.col('date').is_duplicated())['date'].unique().sort()
    if duplicated.len():
        raise ValueError(f'{label} 日期重复：{duplicated.to_list()[:5]}')
    invalid = series.filter(~pl.col('ret').is_finite() | (pl.col('ret') <= -1.0))
    if invalid.height:
        raise ValueError(f'{label} 存在非有限或 ≤ -100% 的期收益：'
                         f'{invalid["date"].to_list()[:5]}')
    return series


class WindowShiftError(ValueError):
    """被剔除期显著改变累计收益：须显式接受窗口位移才放行。

    ``payload`` 带完整结果（含 ``window_shift`` 与剔除明细），供调用方打印后
    以非 0 退出码结束，而不是静默按交集口径出数。
    """

    def __init__(self, message: str, payload: dict[str, object]):
        super().__init__(message)
        self.payload = payload


def align_excess(
    strategy: object,
    benchmark: object,
    *,
    horizon: int = HORIZON,
    trading_days: float = TRADING_DAYS,
    min_coverage: float = MIN_COVERAGE,
    allow_partial: bool = False,
    accept_window_shift: bool = False,
) -> dict[str, object]:
    """取交集窗口后在共同期数上复利年化，返回超额与剔除清单。

    Args:
        strategy: 策略逐期收益序列（``date`` + ``return``；可传 DataFrame、
            路径或记录数组）。
        benchmark: 基准逐期收益序列，格式同上。
        horizon: 每期交易日数（判决口径 21）。
        trading_days: 年化交易日轴（252）。
        min_coverage: 交集期数 / 较长序列期数 的下限，默认 0.8。
        allow_partial: 覆盖率不达标时是否降级计算；``False`` 直接抛错。
        accept_window_shift: 被剔除期令任一侧累计收益偏移超过
            ``WINDOW_SHIFT_PP`` 时是否放行；``False`` 抛 ``WindowShiftError``。

    Returns:
        含交集起止、共同期数、两侧年化、逐期超额复利年化、被剔除日期与收益
        清单（仅列只在一侧出现的期），以及 ``window_shift`` 窗口位移块。

    Raises:
        ValueError: 序列格式非法、交集为空，或覆盖率不足且未 ``allow_partial``。
        WindowShiftError: 被判为窗口位移且未 ``accept_window_shift``。
    """
    left = _normalize(strategy, '策略')
    right = _normalize(benchmark, '基准')
    joined = (left.rename({'ret': 'ret_s'})
              .join(right.rename({'ret': 'ret_b'}), on='date', how='inner')
              .sort('date'))
    n_s = left.height
    n_b = right.height
    k = joined.height
    coverage = k / max(n_s, n_b)
    if k == 0:
        raise ValueError(
            f'交集为空：策略 {n_s} 期、基准 {n_b} 期无共同日期，'
            '两侧日期索引相位不同，不能直接对标')
    if not allow_partial and coverage < min_coverage:
        raise ValueError(
            f'交集期数不足：策略 {n_s} 期、基准 {n_b} 期、交集 {k} 期，'
            f'覆盖率 {coverage:.1%} < 阈值 {min_coverage:.0%}；'
            '疑似日期索引错位。确认要按部分交集计算请显式加 --allow-partial')

    ret_s = joined['ret_s'].to_numpy().astype(float)
    ret_b = joined['ret_b'].to_numpy().astype(float)
    cum_s = float(np.prod(1.0 + ret_s) - 1.0)
    cum_b = float(np.prod(1.0 + ret_b) - 1.0)
    cum_e = float(np.prod(1.0 + (ret_s - ret_b)) - 1.0)
    ann_s = annualize(cum_s, k, horizon, trading_days)
    ann_b = annualize(cum_b, k, horizon, trading_days)
    ann_e = annualize(cum_e, k, horizon, trading_days)

    # 只列「仅在一侧出现」的期：两侧都有的窗口已进交集，不算剔除
    dropped = sorted((set(left['date'].to_list()) | set(right['date'].to_list()))
                     - set(joined['date'].to_list()))
    left_map = dict(zip(left['date'].to_list(), left['ret'].to_list(), strict=True))
    right_map = dict(zip(right['date'].to_list(), right['ret'].to_list(), strict=True))
    detail = [{'date': day, 'strategy': left_map.get(day),
               'benchmark': right_map.get(day)} for day in dropped]

    # 窗口位移检测：被剔除期让任一侧累计收益偏移多少
    cum_s_full = float(np.prod(1.0 + left['ret'].to_numpy()) - 1.0)
    cum_b_full = float(np.prod(1.0 + right['ret'].to_numpy()) - 1.0)
    impact = max(abs(cum_s_full - cum_s), abs(cum_b_full - cum_b))
    triggered = impact > WINDOW_SHIFT_PP
    window_shift = {
        'triggered': triggered,
        'accepted': bool(accept_window_shift),
        'impact': impact,
        'threshold': WINDOW_SHIFT_PP,
        'own_window': {
            'strategy_annualized': annualize(cum_s_full, n_s, horizon, trading_days),
            'benchmark_annualized': annualize(cum_b_full, n_b, horizon, trading_days),
            'strategy_periods': n_s,
            'benchmark_periods': n_b,
        },
        'intersection': {
            'strategy_annualized': ann_s,
            'benchmark_annualized': ann_b,
            'annualized_net_excess': ann_e,
            'K': k,
        },
    }
    result = {
        'horizon': horizon,
        'trading_days': trading_days,
        'strategy_periods': n_s,
        'benchmark_periods': n_b,
        'K': k,
        'coverage': coverage,
        'allow_partial': bool(allow_partial),
        'start': joined['date'][0],
        'end': joined['date'][-1],
        'strategy_annualized': ann_s,
        'benchmark_annualized': ann_b,
        'annualized_net_excess': ann_e,
        'strategy_minus_benchmark': ann_s - ann_b,
        'strategy_cumulative': cum_s,
        'benchmark_cumulative': cum_b,
        'excess_cumulative': cum_e,
        'window_shift': window_shift,
        'dropped': {'count': len(dropped), 'dates': dropped, 'detail': detail},
    }
    if triggered and not accept_window_shift:
        raise WindowShiftError(
            f'窗口位移：被剔除 {len(dropped)} 期令累计收益偏移 {impact:.2%}'
            f'（阈值 {WINDOW_SHIFT_PP:.1%}），同窗口径与交集口径不可混用；'
            '确认按交集窗口对标请加 --accept-window-shift', result)
    return result


def default_benchmark_path(root: Path = ROOT) -> Path:
    """取判决基准工具最近一次的逐期输出；没有则要求先生成，不退回其它来源。"""
    candidates = sorted((root / 'work').glob(BENCHMARK_GLOB))
    if not candidates:
        raise SystemExit(
            '未找到判决基准逐期输出，请先跑 '
            'tools/benchmark_equal_weight.py --json work/benchmark_equal_weight_<日期>.json')
    return candidates[-1]


def _print_window_shift(result: dict[str, object]) -> None:
    """在有窗口位移时于输出顶部打印显式告警与两套年化。"""
    shift = result['window_shift']
    own = shift['own_window']
    inter = shift['intersection']
    print(f"!!! 窗口位移告警：被剔除 {result['dropped']['count']} 期，累计收益偏移 "
          f"{shift['impact'] * 100:.2f}pp（阈值 {shift['threshold'] * 100:.1f}pp）")
    print('!!! 剔除明细：'
          + json.dumps(result['dropped']['detail'][:20], ensure_ascii=False))
    print(f"!!! 同窗口径：策略 {own['strategy_annualized']:.4%}"
          f"（{own['strategy_periods']} 期）、基准 {own['benchmark_annualized']:.4%}"
          f"（{own['benchmark_periods']} 期）")
    print(f"!!! 交集口径：策略 {inter['strategy_annualized']:.4%}、基准 "
          f"{inter['benchmark_annualized']:.4%}、逐期超额 "
          f"{inter['annualized_net_excess']:.4%}（{inter['K']} 期）")
    if not shift['accepted']:
        print('!!! 确认按交集窗口对标请加 --accept-window-shift')


def main(argv: list[str] | None = None) -> int:
    """命令行入口：打印标量摘要（``--json`` 另存完整结果）。"""
    parser = argparse.ArgumentParser(description='超额对标：交集窗口 + 逐期超额复利年化')
    parser.add_argument('--strategy', required=True, help='策略逐期收益序列（csv/json）')
    parser.add_argument('--benchmark', default=None,
                        help='基准逐期收益序列；缺省取 work/benchmark_equal_weight_*.json 最新一份')
    parser.add_argument('--horizon', type=int, default=HORIZON)
    parser.add_argument('--trading-days', type=float, default=TRADING_DAYS)
    parser.add_argument('--min-coverage', type=float, default=MIN_COVERAGE)
    parser.add_argument('--allow-partial', action='store_true',
                        help='覆盖率不足 80%% 时仍按部分交集计算')
    parser.add_argument('--accept-window-shift', action='store_true',
                        help='被剔除期令累计收益偏移超 0.5pp 时仍按交集口径计算')
    parser.add_argument('--json', dest='json_path', default=None,
                        help='把完整结果（含被剔除日期清单）写到该路径')
    args = parser.parse_args(argv)

    benchmark = args.benchmark or default_benchmark_path()
    try:
        result = align_excess(
            args.strategy, benchmark, horizon=args.horizon,
            trading_days=args.trading_days, min_coverage=args.min_coverage,
            allow_partial=args.allow_partial,
            accept_window_shift=args.accept_window_shift)
    except WindowShiftError as err:
        result = err.payload
        _print_window_shift(result)
        return 2
    if result['window_shift']['triggered']:
        _print_window_shift(result)
    if args.json_path:
        target = Path(args.json_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(result, ensure_ascii=False, indent=2),
                          encoding='utf-8')
    summary = dict(result)
    dropped = summary['dropped']
    summary['dropped'] = {'count': dropped['count'],
                          'dates': dropped['dates'][:10]}
    print(json.dumps(summary, ensure_ascii=False, indent=1))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
