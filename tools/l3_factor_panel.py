#!/usr/bin/env python3
# [LEGACY] P2-1 登记：内部因子面板模块，无命令行入口，不单独对外提供入口。
"""L3 因子面板桥接：把契约冻结的因子算好并注入 S2 冻结行情的 ``frames``。

职责边界：

- 只做「股本对齐 → 因子列计算 → 注入 frames」这一层，不取行情（S2 负责）、
  不切窗口（S3）、不撮合（S4）、不统计（S5）、不判决（S6/S7/S8）。
- 口径唯一来源 ``docs/L3单信号检验契约_20日换手率_2026-12-12.md`` 第三、四、
  十一节，与 ``tools/l3_contract.py`` 的 ``formula_digest`` 一一对应：

  * ``float_share`` 取 ``data/local_store/meta/factors/stock_shares.parquet``，
    按 ``effective_date`` 做 as-of 前向填充（区间事实，不按公告日提前使用）；
  * ``turnover_20 = rolling_mean(((volume*100)/float_share), 20, min_periods=20)``，
    ``volume`` 单位「手」×100 转股，窗口不足 20 个有效行即置空，不做部分窗口；
  * 字段名固定 ``turnover_20``，与契约 ``factor_field`` 一致。

显式失败（``FactorPanelError``）：行情缺 ``date``/``volume`` 列、行情日期未按
升序、股本表缺该标的、或 as-of 后仍有空股本。不得静默补空或用近似因子顶替。
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Mapping

import polars as pl

from tools import l3_formula_registry as formula_registry

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_STORE_ROOT = ROOT / 'data' / 'local_store'
SHARE_COLUMN = 'float_share'
FACTOR_FIELD = 'turnover_20'
WINDOW = 20
MIN_PERIODS = 20
VOLUME_TO_SHARES = 100.0


class FactorPanelError(ValueError):
    """因子面板输入非法或无法按冻结口径构造。"""


def load_float_share(store_root: Any = None) -> pl.DataFrame:
    """读取股本表并只保留正股本的 ``(ts_code, effective_date, float_share)``。"""
    from src.data.local_store.share_capital import read_shares

    frame = read_shares(root=store_root,
                        columns=['ts_code', 'effective_date', SHARE_COLUMN])
    if frame is None or frame.height == 0:
        raise FactorPanelError(
            f'{Path(store_root or DEFAULT_STORE_ROOT)}: 股本表缺失或为空')
    frame = frame.filter(pl.col(SHARE_COLUMN) > 0)
    if frame.height == 0:
        raise FactorPanelError('股本表内没有正股本记录')
    return frame.sort(['ts_code', 'effective_date'])


def _shares_by_code(shares: pl.DataFrame) -> dict[str, pl.DataFrame]:
    if not isinstance(shares, pl.DataFrame):
        raise FactorPanelError('shares 必须是 polars.DataFrame')
    missing = [name for name in ('ts_code', 'effective_date', SHARE_COLUMN)
               if name not in shares.columns]
    if missing:
        raise FactorPanelError(f'shares 缺列：{missing}')
    grouped = shares.sort(['ts_code', 'effective_date']).partition_by(
        'ts_code', as_dict=True)
    return {key[0]: part for key, part in grouped.items()}


def attach_float_share(frames: Mapping[str, Any],
                       shares: pl.DataFrame | None = None,
                       *, allow_missing: bool = False) -> dict[str, pl.DataFrame]:
    """按 ``effective_date`` as-of 前向填充，把 ``float_share`` 注入逐票行情。

    ``allow_missing=True`` 时，股本表完全没有记录的标的整只剔除（不补空）：
    这类标的不可能算出冻结公式的因子，由 S2 冻结登记到 ``universe_skipped``。
    """
    if not isinstance(frames, Mapping):
        raise FactorPanelError('frames 必须是 {ts_code: DataFrame} 映射')
    table = load_float_share() if shares is None else shares
    by_code = _shares_by_code(table)
    out: dict[str, pl.DataFrame] = {}
    problems: list[str] = []
    for code, frame in frames.items():
        if not isinstance(frame, pl.DataFrame) or frame.height == 0:
            out[code] = frame
            continue
        if 'date' not in frame.columns:
            raise FactorPanelError(f'{code}: 行情缺 date 列')
        part = by_code.get(code)
        if part is None or part.height == 0:
            if allow_missing:
                continue
            problems.append(f'{code}: 股本表无该标的')
            continue
        base = frame.drop(SHARE_COLUMN) if SHARE_COLUMN in frame.columns else frame
        base = base.sort('date').with_row_index('_l3_row')
        merged = base.join_asof(
            part.select(['effective_date', SHARE_COLUMN]),
            left_on='date', right_on='effective_date', strategy='backward')
        nulls = merged[SHARE_COLUMN].null_count()
        if nulls:
            problems.append(
                f'{code}: as-of 后仍有 {nulls} 行无股本'
                f'（首行 {str(merged["date"].min())}）')
            continue
        out[code] = merged.drop('_l3_row')
    if problems:
        raise FactorPanelError('股本对齐失败：' + ' | '.join(problems[:20]))
    return out


def has_factor_inputs(frame: pl.DataFrame, code: str = '?') -> bool:
    """判断行情是否具备因子计算所需列（date/volume/float_share）。"""
    missing = [name for name in ('date', 'volume', SHARE_COLUMN)
               if name not in frame.columns]
    if missing:
        raise FactorPanelError(f'{code}: 行情缺因子输入列 {missing}')
    return True


def add_turnover_20(frame: pl.DataFrame, code: str = '?') -> pl.DataFrame:
    """按冻结公式追加 ``turnover_20``；窗口不足 20 个有效行即置空。"""
    if not isinstance(frame, pl.DataFrame) or frame.height == 0:
        raise FactorPanelError(f'{code}: 行情必须是非空 DataFrame')
    has_factor_inputs(frame, code)
    if not frame['date'].is_sorted():
        raise FactorPanelError(f'{code}: 行情日期未按升序，无法按行滚动')
    turnover = (
        pl.when(pl.col(SHARE_COLUMN) > 0)
        .then(pl.col('volume') * VOLUME_TO_SHARES / pl.col(SHARE_COLUMN))
        .otherwise(None)
    )
    factor = turnover.rolling_mean(
        window_size=WINDOW, min_samples=MIN_PERIODS).alias(FACTOR_FIELD)
    return frame.with_columns(factor)


def attach_turnover_20(frames: Mapping[str, Any]) -> dict[str, pl.DataFrame]:
    """对已含 ``float_share`` 的逐票行情批量追加 ``turnover_20``。"""
    if not isinstance(frames, Mapping):
        raise FactorPanelError('frames 必须是 {ts_code: DataFrame} 映射')
    return {code: add_turnover_20(frame, code) for code, frame in frames.items()}


def attach_factor(frames: Mapping[str, Any],
                  shares: pl.DataFrame | None = None) -> dict[str, pl.DataFrame]:
    """一次完成「股本注入 + 因子列注入」，供 S2 冻结与 S4 横截面共用。"""
    aligned = attach_float_share(frames, shares=shares)
    return {code: add_turnover_20(frame, code) for code, frame in aligned.items()}


def needs_factor(spec: Mapping[str, Any]) -> bool:
    """按 spec 的 ``input_fields`` 判断本 case 是否需要因子面板。"""
    signal = spec.get('signal_definition')
    if not isinstance(signal, Mapping):
        return False
    fields = set(signal.get('input_fields') or [])
    return {'volume', SHARE_COLUMN} <= fields


PANEL_TURNOVER = 'turnover_20'
PANEL_EP = 'ep'
PANEL_EP_NEUTRAL = 'ep_neutral'
PANEL_MOMENTUM_20 = 'momentum_20'
PANEL_BUY_HOLD = 'buy_hold'
PANEL_V_IVOL_60 = 'v_ivol_60'
EP_INPUT_FIELDS = frozenset({'parent_net_profit', 'total_mv'})
EP_NEUTRAL_INPUT_FIELDS = EP_INPUT_FIELDS | {'industry'}
IVOL_INPUT_FIELDS = frozenset({'close', 'mkt_ret'})

MOMENTUM_WINDOW = 20
MOMENTUM_FIELD = 'momentum_20'
BUY_HOLD_FIELD = 'buy_hold'


def add_momentum_20(frame: pl.DataFrame, code: str = '?') -> pl.DataFrame:
    """按冻结公式追加 ``momentum_20 = close_t / close_{t-20} - 1``。

    前 20 行因缺前值置空；不补值、不回填。工程验证与基准口径，
    不作为经济信号发布（见 ``docs/L3工程验证信号与公式登记_2026-12-15.md``）。
    """
    if not isinstance(frame, pl.DataFrame) or frame.height == 0:
        raise FactorPanelError(f'{code}: 行情必须是非空 DataFrame')
    missing = [name for name in ('date', 'close') if name not in frame.columns]
    if missing:
        raise FactorPanelError(f'{code}: 行情缺动量输入列 {missing}')
    if not frame['date'].is_sorted():
        raise FactorPanelError(f'{code}: 行情日期未按升序，无法按行滚动')
    factor = (
        pl.col('close') / pl.col('close').shift(MOMENTUM_WINDOW) - 1.0
    ).alias(MOMENTUM_FIELD)
    return frame.with_columns(factor)


def add_buy_hold(frame: pl.DataFrame, code: str = '?') -> pl.DataFrame:
    """追加``买入持有``基准列：恒为 1，不依赖任何行情字段。"""
    if not isinstance(frame, pl.DataFrame) or frame.height == 0:
        raise FactorPanelError(f'{code}: 行情必须是非空 DataFrame')
    return frame.with_columns(pl.lit(1.0).alias(BUY_HOLD_FIELD))


PANEL_ATTACHERS = {
    PANEL_TURNOVER: add_turnover_20,
    PANEL_MOMENTUM_20: add_momentum_20,
    PANEL_BUY_HOLD: add_buy_hold,
}
PANEL_FIELDS = {
    PANEL_TURNOVER: FACTOR_FIELD,
    PANEL_EP: 'ep',
    PANEL_EP_NEUTRAL: 'ep_neutral',
    PANEL_MOMENTUM_20: MOMENTUM_FIELD,
    PANEL_BUY_HOLD: BUY_HOLD_FIELD,
    PANEL_V_IVOL_60: 'v_ivol_60',
}


def attach_panel(frames: Mapping[str, Any], kind: str) -> dict[str, pl.DataFrame]:
    """按面板类型批量追加因子列。

    ``ep`` / ``ep_neutral`` 在 ``tools/l3_ep_panel.py``（中性化需整截面一起算），
    ``v_ivol_60`` 在 ``tools/l3_ivol_panel.py``（需市场收益），其余在此处按票计算。
    """
    if not isinstance(frames, Mapping):
        raise FactorPanelError('frames 必须是 {ts_code: DataFrame} 映射')
    if kind == PANEL_EP_NEUTRAL:
        from tools import l3_ep_panel as ep_panel

        return ep_panel.neutralize_ep(ep_panel.attach_ep(frames))
    if kind == PANEL_V_IVOL_60:
        from tools import l3_ivol_panel as ivol_panel

        return ivol_panel.attach_v_ivol_60(frames)
    attacher = PANEL_ATTACHERS.get(kind)
    if attacher is None:
        raise FactorPanelError(f'未登记的面板类型：{kind}')
    return {code: attacher(frame, code) for code, frame in frames.items()}


def panel_field(kind: str) -> str | None:
    """面板类型对应的因子列名。"""
    return PANEL_FIELDS.get(kind)


def panel_kind(spec: Mapping[str, Any]) -> str | None:
    """判定面板类型：先按公式登记表身份，再按 ``input_fields`` 兜底。"""
    signal = spec.get('signal_definition')
    if not isinstance(signal, Mapping):
        return None
    transform = signal.get('transform_params')
    if isinstance(transform, Mapping):
        kind = formula_registry.panel_for(transform)
        if kind in PANEL_FIELDS:
            return kind
    fields = set(signal.get('input_fields') or [])
    if {'volume', SHARE_COLUMN} <= fields:
        return PANEL_TURNOVER
    if EP_NEUTRAL_INPUT_FIELDS <= fields:
        return PANEL_EP_NEUTRAL
    if EP_INPUT_FIELDS <= fields:
        return PANEL_EP
    if IVOL_INPUT_FIELDS <= fields:
        return PANEL_V_IVOL_60
    return None


__all__ = [
    'BUY_HOLD_FIELD',
    'EP_INPUT_FIELDS',
    'EP_NEUTRAL_INPUT_FIELDS',
    'FACTOR_FIELD',
    'IVOL_INPUT_FIELDS',
    'MIN_PERIODS',
    'MOMENTUM_FIELD',
    'MOMENTUM_WINDOW',
    'PANEL_BUY_HOLD',
    'PANEL_EP',
    'PANEL_EP_NEUTRAL',
    'PANEL_MOMENTUM_20',
    'PANEL_TURNOVER',
    'PANEL_V_IVOL_60',
    'WINDOW',
    'FactorPanelError',
    'add_buy_hold',
    'add_momentum_20',
    'add_turnover_20',
    'attach_factor',
    'attach_float_share',
    'attach_panel',
    'attach_turnover_20',
    'load_float_share',
    'needs_factor',
    'panel_field',
    'panel_kind',
]
