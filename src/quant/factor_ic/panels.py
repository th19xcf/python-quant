"""因子面板与收益面板的归一化、前瞻收益构造。

输入允许两种形态：
    宽表：index/date 列为交易日，其余列每列一个代码；
    长表：``date`` + ``code`` + 一个数值列（``factor`` / ``ret``）。

前瞻收益口径（默认 ``mode='next'``）：
    因子在 t 日收盘可得，持有期收益取 t 日之后**下一个**交易日的已实现收益，
    即 ``fwd[t] = ret[t+1]``。收益面板须是完整交易日序列（缺失的交易日会让
    ``shift(-1)`` 跨过缺口，等于把两日收益当一日），模块文档与 CLI 均写明。
    ``mode='given'`` 表示调用方已自行给出前瞻收益，不做平移——仅供对拍，
    默认路径禁止用它绕过前视检测。
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from pathlib import Path

import pandas as pd

#: 日期列候选（大小写不敏感）
DATE_ALIASES: tuple[str, ...] = ('date', 'trade_date', 'datetime', 'dt')
#: 代码列候选（大小写不敏感）
CODE_ALIASES: tuple[str, ...] = ('code', 'ts_code', 'symbol', 'asset')
#: 数值列候选（按面板类型）
VALUE_ALIASES: dict[str, tuple[str, ...]] = {
    'factor': ('factor', 'factor_value', 'value', 'score'),
    'ret': ('ret', 'return', 'returns', 'next_ret', 'fwd_ret', 'pct_chg'),
}
#: 表内列名（归一化后固定为 date / code / <name>）
DATE_COL = 'date'
CODE_COL = 'code'
FACTOR_COL = 'factor'
RET_COL = 'ret'

RETURN_MODES: tuple[str, ...] = ('next', 'given')


class RequiresDataError(RuntimeError):
    """输入缺数据或缺列。

    CLI 捕获后输出 ``{"status": "requires_data", "reason": ...}`` 并以退出码 3
    结束，不产生任何数值，避免缺数据被补成假结果。
    """


def _match_column(columns: Iterable[object], aliases: Sequence[str]) -> str | None:
    """按别名优先、大小写不敏感地匹配列名，返回原列名。"""
    lowered = {str(col).strip().lower(): str(col) for col in columns}
    for alias in aliases:
        if alias in lowered:
            return lowered[alias]
    return None


def _resolve_value_column(
    frame: pd.DataFrame,
    *,
    value_col: str | None,
    kind: str,
    excluded: Sequence[str],
) -> str:
    if value_col is not None:
        if value_col not in frame.columns:
            raise RequiresDataError(f'指定的数值列不存在：{value_col}')
        return value_col
    candidates = [str(col) for col in frame.columns if col not in excluded]
    preferred = _match_column(candidates, VALUE_ALIASES[kind])
    if preferred is not None:
        return preferred
    if len(candidates) == 1:
        return candidates[0]
    raise RequiresDataError(
        f'长表无法确定{kind}数值列：候选 {candidates}，请用 value_col 显式指定')


def to_long_panel(
    frame: pd.DataFrame,
    *,
    value_col: str | None = None,
    kind: str = 'factor',
) -> pd.DataFrame:
    """把宽表或长表归一化成 ``date / code / <kind>`` 三列长表。

    - 宽表：只认日期列，其余列全部视为代码；索引为日期且无日期列时自动落列。
    - 长表：须同时有日期列与代码列；数值列按别名或唯一剩余列判定。
    - 同一 ``(date, code)`` 重复行取最后一条；无法解析的日期与空代码丢弃，
      数值列保留 NaN（表示缺失，不补零、不前向填充）。
    """
    if frame is None or frame.empty:
        raise RequiresDataError('面板为空')

    work = frame.copy()
    if (not any(str(c) in DATE_ALIASES for c in work.columns)
            and isinstance(work.index, pd.DatetimeIndex)):
        work = work.reset_index()
        first = str(work.columns[0])
        if first not in DATE_ALIASES:
            work = work.rename(columns={first: DATE_COL})

    date_col = _match_column(work.columns, DATE_ALIASES)
    if date_col is None:
        raise RequiresDataError(
            f'缺少日期列（支持 {DATE_ALIASES}），也无法从索引识别日期')
    code_col = _match_column(work.columns, CODE_ALIASES)

    if code_col is None:
        value_cols = [str(c) for c in work.columns if str(c) != date_col]
        if not value_cols:
            raise RequiresDataError('宽表除日期列外没有任何代码列')
        long = work.melt(
            id_vars=[date_col], value_vars=value_cols,
            var_name=CODE_COL, value_name=kind)
    else:
        if date_col == code_col:
            raise RequiresDataError('日期列与代码列指向同一列，无法解析')
        chosen = _resolve_value_column(
            work, value_col=value_col, kind=kind,
            excluded=[date_col, code_col])
        long = work[[date_col, code_col, chosen]].rename(
            columns={date_col: DATE_COL, code_col: CODE_COL, chosen: kind})

    long = long.copy()
    long[DATE_COL] = pd.to_datetime(long[DATE_COL], errors='coerce')
    long[CODE_COL] = long[CODE_COL].astype('string').str.strip()
    long[kind] = pd.to_numeric(long[kind], errors='coerce')
    long = long.dropna(subset=[DATE_COL])
    long = long[long[CODE_COL].notna() & (long[CODE_COL] != '')]
    if long.empty:
        raise RequiresDataError('归一化后没有任何有效 (date, code) 行')
    long = long.drop_duplicates(subset=[DATE_COL, CODE_COL], keep='last')
    return long[[DATE_COL, CODE_COL, kind]].reset_index(drop=True)


def wide_panel(long: pd.DataFrame, name: str) -> pd.DataFrame:
    """长表 → 宽表（index=交易日，columns=代码，float64）。"""
    if name not in long.columns:
        raise RequiresDataError(f'长表缺少数值列：{name}')
    wide = long.pivot(index=DATE_COL, columns=CODE_COL, values=name).sort_index()
    wide.columns = wide.columns.astype(str)
    return wide.astype('float64')


def to_wide_panel(
    frame: pd.DataFrame,
    *,
    value_col: str | None = None,
    kind: str = 'factor',
) -> pd.DataFrame:
    """宽表或长表 → 宽表，宽表输入免去 melt→pivot 往返。

    已是宽表（索引为 ``DatetimeIndex`` 且无日期列）时只做类型/排序归一化，
    不再先 melt 成长表再 pivot 回来——那一步在真实全市场面板上会多出
    约 85 MB（melt）+ 113 MB（pivot）峰值与约 1.1 s 耗时。长表仍走
    :func:`to_long_panel` + :func:`wide_panel`，口径与原来一致。
    """
    if frame is None or frame.empty:
        raise RequiresDataError('面板为空')
    is_wide = (not any(str(col) in DATE_ALIASES for col in frame.columns)
               and isinstance(frame.index, pd.DatetimeIndex))
    if not is_wide:
        return wide_panel(to_long_panel(
            frame, value_col=value_col, kind=kind), kind)
    wide = frame.copy()
    wide.index = pd.DatetimeIndex(wide.index).sort_values()
    wide = wide.loc[:, ~wide.columns.duplicated(keep='last')]
    wide.columns = wide.columns.astype(str)
    if all(pd.api.types.is_numeric_dtype(dtype) for dtype in wide.dtypes):
        numeric = wide.astype('float64')  # 已全为数值列，免逐列 apply 开销
    else:
        numeric = wide.apply(pd.to_numeric, errors='coerce').astype('float64')
    return numeric.sort_index()


def forward_return_wide(
    frame: pd.DataFrame,
    *,
    ret_col: str | None = None,
    mode: str = 'next',
) -> pd.DataFrame:
    """收益面板（宽表或长表）→ 前瞻收益宽表。

    ``mode='next'``：``shift(-1)``，末个交易日无下一日 → 全 NaN（不奖励无未来）。
    ``mode='given'``：原样返回，视调用方已给前瞻收益（仅用于对拍/回归）。
    """
    if mode not in RETURN_MODES:
        raise ValueError(f'mode 必须是 {RETURN_MODES} 之一，收到 {mode!r}')
    wide = to_wide_panel(frame, value_col=ret_col, kind=RET_COL)
    if mode == 'given':
        return wide
    return wide.shift(-1)


def read_table(path: str | Path) -> pd.DataFrame:
    """按后缀读取 parquet / csv；文件缺失或为空视为缺数据。"""
    target = Path(path)
    if not target.is_file():
        raise RequiresDataError(f'输入文件不存在：{target}')
    suffix = target.suffix.lower()
    if suffix in {'.parquet', '.pq'}:
        frame = pd.read_parquet(target)
    elif suffix in {'.csv', '.txt'}:
        frame = pd.read_csv(target)
    else:
        raise RequiresDataError(f'不支持的文件类型：{target.suffix}（仅 parquet/csv）')
    if frame.empty:
        raise RequiresDataError(f'输入文件为空：{target}')
    return frame
