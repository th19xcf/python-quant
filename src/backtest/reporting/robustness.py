"""稳健性一次直出（报告层）：多试验收益矩阵 → CSCV 法 PBO 与 DSR。

口径
----
- 输入是「多试验收益矩阵」：行 = 同一时间轴的收益期（报告统一用月末收益），
  列 = 同族试验（参数网格各点 / 多次试验）；矩阵可由 ``--pbo-matrix`` 直接给
  （宽表 CSV / 长表 CSV / JSON），也可来自 ``tools/repro/grid_scan.py --json``
  的逐点净值（每点派生成月末收益一列）。
- PBO 复用 ``benchmark_eval.pbo_cscv``（M×T、S 个等长块、IS/OOS 对称切分），
  DSR 复用 ``benchmark_eval.deflated_sharpe_ratio``，不另写第二套算法。
- DSR 输入取「全样本 Sharpe 最高」的候选；``n_trials`` 缺省取矩阵列数
  （同族试验数），可用 ``--pbo-n-trials`` 显式覆盖。单列且未覆盖时 DSR 退化
  为 PSR，标 ``insufficient``，不冒充去膨胀结果。
- 计算不出（候选不足、期数不足、矩阵非法）时一律 ``not_executed`` + 原因，
  不填 0、不猜。

公式（逐项一句话）
------------------
- PBO：把 M×T 矩阵切 S 个连续块，遍历 C(S, S/2) 种分半，IS 选第一名，看它
  OOS 排名分位；PBO = OOS 排名落在后 50% 的分割占比。
- DSR：``PSR(SR*=SR0)``，``SR0`` 由试验数 N 与收益偏度/峰度决定；N=1 时 SR0=0。
- 月末收益：净值按自然月取最后一个值，逐月 ``pct_change``。
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Mapping

import numpy as np
import pandas as pd

STATUS_EXECUTED = 'executed'
STATUS_NOT_EXECUTED = 'not_executed'
STATUS_INSUFFICIENT = 'insufficient'

#: CSCV 默认块数（偶数；块数越多分割越多，更稳但更慢）
DEFAULT_N_BLOCKS = 16
#: 块数下限：低于 4 块（C(4,2)=6 种分半）不足以谈 PBO
MIN_N_BLOCKS = 4
#: PBO 至少需要 2 条候选；DSR 另有 n_trials 口径
MIN_CANDIDATES = 2

#: 矩阵里可识别的「试验名」列与「收益」列（长表格式）
TRIAL_COLUMNS = ('trial', 'strategy', 'candidate', '试验', '策略')
RETURN_COLUMNS = ('return', 'ret', 'monthly_return', '收益')
PERIOD_COLUMNS = ('date', 'period', 'month', '日期', '月份')


@dataclass(frozen=True)
class ReturnsMatrix:
    """归一化收益矩阵：索引为期间标签，列为试验名，值为小数收益。"""

    frame: pd.DataFrame
    source: str
    format: str
    notes: list[str] = field(default_factory=list)

    @property
    def n_candidates(self) -> int:
        return int(self.frame.shape[1])

    @property
    def n_periods(self) -> int:
        return int(self.frame.shape[0])


def monthly_returns_from_equity(equity: pd.Series) -> pd.Series:
    """净值序列 → 月末收益（同月取最后一个净值点，不补点、不插值）。"""
    series = equity.dropna()
    if len(series) < 2:
        return pd.Series(dtype=float)
    monthly = series.resample('ME').last().dropna()
    if len(monthly) < 2:
        return pd.Series(dtype=float)
    return monthly.pct_change(fill_method=None).dropna()


def matrix_from_equity_map(equities: Mapping[str, pd.Series]) -> pd.DataFrame:
    """多份净值 → 等长对齐的月末收益矩阵（按共同月份取交集）。"""
    columns = {str(name): monthly_returns_from_equity(series)
               for name, series in equities.items()}
    usable = {name: rets for name, rets in columns.items() if len(rets) >= 1}
    if not usable:
        return pd.DataFrame()
    frame = pd.DataFrame(usable).dropna(how='any')
    return frame.sort_index()


def _numeric_frame(frame: pd.DataFrame, notes: list[str]) -> pd.DataFrame:
    numeric = frame.apply(pd.to_numeric, errors='coerce')
    dropped = int(numeric.isna().any(axis=1).sum())
    if dropped:
        notes.append(f'剔除 {dropped} 行含非数值/缺失的期间')
        numeric = numeric.dropna(how='any')
    return numeric


def _from_wide(frame: pd.DataFrame, notes: list[str]) -> pd.DataFrame:
    rename = {col: str(col).strip() for col in frame.columns}
    frame = frame.rename(columns=rename)
    first = frame.columns[0]
    if len(frame.columns) < 2:
        raise ValueError(
            '收益矩阵至少需要 2 列（期间列 + 至少 1 条试验）；'
            f'实际列 {list(frame.columns)}')
    data = frame.set_index(first)
    data.index = [str(item) for item in data.index]
    return _numeric_frame(data, notes)


def _from_long(frame: pd.DataFrame, notes: list[str]) -> pd.DataFrame:
    trial_col = next((c for c in TRIAL_COLUMNS if c in frame.columns), None)
    value_col = next((c for c in RETURN_COLUMNS if c in frame.columns), None)
    period_col = next((c for c in PERIOD_COLUMNS if c in frame.columns), None)
    if trial_col is None or value_col is None:
        raise ValueError(
            f'长表收益矩阵需要试验列（候选 {list(TRIAL_COLUMNS)}）与收益列'
            f'（候选 {list(RETURN_COLUMNS)}）；实际列 {list(frame.columns)}')
    values = pd.to_numeric(frame[value_col], errors='coerce')
    frame = frame.assign(_trial=frame[trial_col].astype(str), _value=values)
    frame = frame.dropna(subset=['_value'])
    if period_col is None:
        # 无期间列时按出现顺序编号，保证同一试验内部顺序稳定
        order = frame.groupby('_trial', sort=False).cumcount()
        frame = frame.assign(_period=order.astype(str))
        notes.append('长表缺期间列，按试验内出现顺序作为期间标签')
    else:
        frame = frame.assign(_period=frame[period_col].astype(str))
    wide = frame.pivot_table(index='_period', columns='_trial', values='_value',
                             aggfunc='last')
    return _numeric_frame(wide, notes)


def _matrix_from_mapping(raw: Mapping[str, Any], periods: Any,
                         notes: list[str]) -> tuple[pd.DataFrame, str]:
    """``returns_matrix``：字典 trial → 等长收益序列。"""
    try:
        lengths = {len(list(values)) for values in raw.values()}
    except TypeError as exc:
        raise TypeError('returns_matrix 的每个值必须是收益序列') from exc
    if len(lengths) != 1:
        raise ValueError('returns_matrix 各试验序列必须等长，'
                         f'实际长度集合 {sorted(lengths)}')
    frame = pd.DataFrame({str(k): list(v) for k, v in raw.items()})
    if isinstance(periods, list) and len(periods) == len(frame):
        frame.index = [str(item) for item in periods]
    notes.append('按 returns_matrix 字典逐列读入')
    return _numeric_frame(frame, notes), 'json_returns_matrix'


def _matrix_from_rows(rows: list[Any], label: str,
                      notes: list[str]) -> tuple[pd.DataFrame, str]:
    """二维数组：``[trial_1, trial_2, ...]`` 逐行同一期间。"""
    shapes = {len(row) for row in rows}
    if not rows or len(shapes) != 1:
        raise ValueError(f'{label} 必须是非空等长二维数组')
    width = shapes.pop()
    frame = pd.DataFrame(rows, columns=[f'trial_{i + 1}' for i in range(width)])
    notes.append(f'按 {label} 二维数组逐行读入，列名 trial_1..N')
    return _numeric_frame(frame, notes), 'json_matrix'


def _matrix_from_trials(trials: list[Any], periods: Any,
                        notes: list[str]) -> tuple[pd.DataFrame, str]:
    """``trials``：逐项给试验名与收益序列。"""
    columns: dict[str, list[float]] = {}
    for index, item in enumerate(trials):
        if not isinstance(item, dict):
            raise TypeError('trials 的每项必须是对象（trial + 收益序列）')
        name = str(item.get('trial') or item.get('name') or f'trial_{index + 1}')
        values = (item.get('monthly_returns') or item.get('returns')
                  or item.get('excess_returns'))
        if not isinstance(values, list):
            raise TypeError(f'trials[{index}] 缺少 monthly_returns/returns 序列')
        columns[name] = list(values)
    lengths = {len(values) for values in columns.values()}
    if len(lengths) != 1:
        raise ValueError(f'trials 各序列必须等长，实际长度集合 {sorted(lengths)}')
    frame = pd.DataFrame(columns)
    if isinstance(periods, list) and len(periods) == len(frame):
        frame.index = [str(item) for item in periods]
    notes.append('按 trials 逐项读入（monthly_returns/returns）')
    return _numeric_frame(frame, notes), 'json_trials'


def _matrix_from_points(points: list[Any], notes: list[str]
                        ) -> tuple[pd.DataFrame, str]:
    """``points``：grid_scan 结果行，用逐点净值派生月末收益矩阵。"""
    equities: dict[str, pd.Series] = {}
    for index, item in enumerate(points):
        if not isinstance(item, dict):
            raise TypeError('points 的每项必须是对象（grid_scan 结果行）')
        if str(item.get('status') or 'ok') != 'ok':
            continue
        curve = item.get('nav') or item.get('equity_curve') or item.get('equity')
        if not isinstance(curve, list) or not curve:
            continue
        equities[f"point_{item.get('point') or index + 1}"] = _curve_to_series(curve)
    if not equities:
        raise ValueError('grid_scan 结果里没有任何带净值（nav/equity_curve）的成功点；'
                         '请用 --json 输出并保留逐点净值')
    frame = matrix_from_equity_map(equities)
    notes.append(f'由 {len(equities)} 个 grid_scan 成功点的净值派生成月末收益')
    return _numeric_frame(frame, notes), 'grid_scan_points'


def _frame_from_json(payload: Any, notes: list[str]) -> tuple[pd.DataFrame, str]:
    """JSON → (矩阵, 格式说明)；支持显式矩阵与 grid_scan 逐点净值两种。"""
    if isinstance(payload, list):
        rows = [list(item) for item in payload if isinstance(item, (list, tuple))]
        return _matrix_from_rows(rows, '顶层列表', notes)

    if not isinstance(payload, dict):
        raise TypeError(f'JSON 顶层必须是对象或二维数组，实际 {type(payload).__name__}')

    periods = payload.get('periods')
    raw = payload.get('returns_matrix') or payload.get('matrix')
    if isinstance(raw, dict):
        return _matrix_from_mapping(raw, periods, notes)
    if isinstance(raw, list):
        rows = [list(item) for item in raw if isinstance(item, (list, tuple))]
        return _matrix_from_rows(rows, 'matrix', notes)
    if isinstance(raw, (str, int, float)):
        raise TypeError('returns_matrix / matrix 必须是字典或二维数组')

    trials = payload.get('trials')
    if isinstance(trials, list) and trials:
        return _matrix_from_trials(trials, periods, notes)
    points = payload.get('points')
    if isinstance(points, list) and points:
        return _matrix_from_points(points, notes)

    raise ValueError(
        '无法识别的收益矩阵 JSON：需要 returns_matrix / matrix / trials / '
        'points 之一')


def _curve_to_series(curve: list[Any]) -> pd.Series:
    """``[{date, equity}]`` 或 ``[[date, equity]]`` → 净值 Series。"""
    rows = []
    for item in curve:
        if isinstance(item, dict):
            rows.append((item.get('date'), item.get('equity', item.get('nav'))))
        elif isinstance(item, (list, tuple)) and len(item) >= 2:
            rows.append((item[0], item[1]))
    index = pd.to_datetime([str(row[0]) for row in rows], errors='coerce')
    values = pd.to_numeric(pd.Series([row[1] for row in rows]), errors='coerce')
    series = pd.Series(values.to_numpy(dtype=float), index=index).dropna()
    series = series[~series.index.isna()].sort_index()
    return series[series > 0]


def load_returns_matrix(path: Path | str) -> ReturnsMatrix:
    """读取收益矩阵文件（宽表 CSV / 长表 CSV / JSON）；非法即 ``ValueError``。"""
    path = Path(path)
    notes: list[str] = []
    suffix = path.suffix.lower()
    if suffix == '.csv':
        frame = pd.read_csv(path)
        if frame.empty:
            raise ValueError(f'收益矩阵为空文件：{path}')
        if (any(c in frame.columns for c in TRIAL_COLUMNS)
                and any(c in frame.columns for c in RETURN_COLUMNS)):
            matrix = _from_long(frame, notes)
            fmt = 'csv_long'
        else:
            matrix = _from_wide(frame, notes)
            fmt = 'csv_wide'
    elif suffix == '.json':
        try:
            payload = json.loads(path.read_text(encoding='utf-8'))
        except json.JSONDecodeError as exc:
            raise ValueError(f'{path} 不是合法 JSON：（{exc}）') from exc
        matrix, fmt = _frame_from_json(payload, notes)
    else:
        raise ValueError(f'收益矩阵只支持 .csv / .json，收到 {suffix or "无后缀"}')
    if matrix.empty:
        raise ValueError(f'收益矩阵有效数据为空：{path}')
    matrix.columns = [str(col) for col in matrix.columns]
    return ReturnsMatrix(frame=matrix, source=str(path), format=fmt, notes=notes)


def _effective_blocks(periods: int, requested: int) -> int:
    """实际块数：不超过 ``期数 // 2`` 且为偶数（短样本自动降块，仍记 requested）。"""
    limit = max(periods // 2, 0)
    effective = min(int(requested), limit)
    return effective - effective % 2


def _sharpe_row(values: np.ndarray) -> float:
    std = float(np.std(values, ddof=1)) if values.size > 1 else 0.0
    return float(np.mean(values) / std) if std > 0 else 0.0


def cscv_pbo_dsr(frame: pd.DataFrame, *, n_blocks: int = DEFAULT_N_BLOCKS,
                 n_trials: int | None = None,
                 periods_per_year: int = 12) -> dict[str, Any]:
    """收益矩阵 → PBO（CSCV）与 DSR；算不出时 ``status=not_executed`` + 原因。

    Args:
        frame: M×T 收益矩阵（行 = 期间，列 = 试验）；非数值/缺失行整行剔除。
        n_blocks: 请求的 CSCV 块数（偶数）；短样本自动降到 ``期数 // 2``。
        n_trials: DSR 的试验数 N；缺省取矩阵列数。
        periods_per_year: 收益频率（月频 12，仅记录，DSR 实现不参与计算）。
    """
    from src.backtest.performance.benchmark_eval import (
        deflated_sharpe_ratio,
        pbo_cscv,
    )

    result: dict[str, Any] = {
        'status': STATUS_NOT_EXECUTED,
        'pbo': None,
        'pbo_state': None,
        'dsr': None,
        'dsr_state': None,
        'n_trials': None,
        'n_candidates': 0,
        'n_periods': 0,
        'n_blocks': None,
        'n_blocks_requested': int(n_blocks),
        'selected_trial': None,
        'periods_per_year': int(periods_per_year),
        'reason': None,
    }
    if frame is None or frame.empty:
        result['reason'] = '收益矩阵为空（没有可用的多试验收益序列）'
        return result

    clean = frame.apply(pd.to_numeric, errors='coerce').dropna(how='any')
    candidates = int(clean.shape[1])
    periods = int(clean.shape[0])
    result['n_candidates'] = candidates
    result['n_periods'] = periods
    if candidates < 1:
        result['reason'] = '收益矩阵没有试验列'
        return result

    matrix = clean.to_numpy(dtype=float).T  # M×T
    sharpe = np.array([_sharpe_row(matrix[i]) for i in range(candidates)])
    best = int(np.argmax(sharpe))
    result['selected_trial'] = str(clean.columns[best])

    reasons: list[str] = []
    effective = (int(n_trials) if n_trials is not None
                 else (candidates if candidates >= MIN_CANDIDATES else 1))
    result['n_trials'] = effective

    if candidates < MIN_CANDIDATES:
        result['pbo_state'] = STATUS_INSUFFICIENT
        reasons.append(f'候选试验仅 {candidates} 条（PBO 至少需要 '
                       f'{MIN_CANDIDATES} 条同期候选）')
    else:
        blocks = _effective_blocks(periods, n_blocks)
        if blocks < MIN_N_BLOCKS:
            result['pbo_state'] = STATUS_INSUFFICIENT
            reasons.append(f'收益期数仅 {periods}（CSCV 至少需要 '
                           f'{MIN_N_BLOCKS * 2} 期才能切 {MIN_N_BLOCKS} 块）')
        else:
            result['n_blocks'] = blocks
            pbo = pbo_cscv(matrix, n_blocks=blocks)
            if not np.isfinite(pbo):
                result['pbo_state'] = STATUS_INSUFFICIENT
                reasons.append(
                    f'PBO 计算返回 NaN（候选 {candidates} 条、期数 {periods}、'
                    f'块数 {blocks}；请检查矩阵是否等长、块内是否有波动）')
            else:
                result['pbo_state'] = STATUS_EXECUTED
                result['pbo'] = float(pbo)

    if n_trials is not None and int(n_trials) < 1:
        reasons.append(f'n_trials={n_trials} 非法（必须 >=1），DSR 不计算')
        result['dsr_state'] = STATUS_INSUFFICIENT
    elif n_trials is None and candidates < MIN_CANDIDATES:
        result['dsr_state'] = STATUS_INSUFFICIENT
        reasons.append('只有单条试验时 DSR 退化为 PSR（N=1 无去膨胀含义）；'
                       '如需计算请用 --pbo-n-trials 显式给出同族试验数')
    else:
        dsr = deflated_sharpe_ratio(matrix[best], n_trials=int(effective),
                                    periods_per_year=int(periods_per_year))
        if np.isfinite(dsr):
            result['dsr_state'] = STATUS_EXECUTED
            result['dsr'] = float(dsr)
        else:
            result['dsr_state'] = STATUS_INSUFFICIENT
            reasons.append('DSR 计算返回 NaN（选中序列观测不足 3 期或零波动）')

    if result['pbo'] is not None:
        result['status'] = STATUS_EXECUTED
    elif result['dsr'] is not None:
        reasons.append('DSR 已给出，但 PBO 未算出，区块整体仍按 not_executed 标注')
    result['reason'] = '；'.join(reasons) if reasons else None
    return result
