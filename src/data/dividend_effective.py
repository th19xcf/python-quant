#!/usr/bin/env python3

"""分红事件表「有效层」的唯一取值收口点。

三层列语义
----------
``stock_dividend``（本地快照 ``factors/stock_dividend.parquet`` 与 MySQL 同表）
同时存原始值与人工修正值：

===========================  ====================================================
列                            含义
===========================  ====================================================
``cash_div`` / ``share_div``  上游采集原样，保留可追溯
``cash_div_fix``             人工修正的每股派现，非空时覆盖 ``cash_div``
``share_div_fix``            人工修正的每股送转，非空时覆盖 ``share_div``
``no_ex_rights``             该事件不向原股东分配、原始价不除权（重整转增抵债等）
``share_div_scope``          送转受让范围（all_holders / partial_holders / none）
``share_div_basis``          名义送转比例的股本基准（total_shares / holder_holdings）
``share_div_effective``      总股本口径有效每股送转，派生因子/权益记账/股本推算唯一输入
===========================  ====================================================

唯一口径::

    有效值 = share_div_fix.fill_null(share_div_effective).fill_null(原始列)
    no_ex_rights=True 的事件对「权益记账」与「复权因子」都必须剔除

``share_div_fix`` 是最新人工修正，优先级最高：快照里的 ``share_div_effective``
是**派生列**，可能由旧版本逻辑算出或早于某次修正（旧快照遮蔽）。若先取
``share_div_effective``，过期快照会盖掉后来写入的 ``share_div_fix``，因此读取
顺序固定为 fix > effective > 原始列；effective 仅在 fix 为空时兜底（定向转增
等结构化口径需要它）。

结构化送转口径（2026-12-11 起，TD-B-23）
-----------------------------------------
裸 ``share_div`` 只是**名义**比例，它回答不了两件事：这个比例按谁的股本算、
谁真正拿到了送转股。定向转增（000536.SZ 2014-09-25「除控股股东外每 10 股转
4.5 股」）与重整转增（000972.SZ 2026-12-14 全部用于抵债）在原始层都表现为
一个普通比例，直接乘上去会把复权与股本推算放大数倍。

- ``share_div_scope``：``all_holders``（全体股东按持股受让，默认）/
  ``partial_holders``（仅部分股东或部分送转股份归原股东）/``none``（原股东
  不获任何送转股份）。
- ``share_div_basis``：``total_shares``（名义比例按总股本「每 10 股 X 股」，
  默认）/``holder_holdings``（名义比例只按特定股东自身持股计算）。
- ``share_div_effective``：把名义比例折算到**总股本口径**后的有效比例，
  恒非空；``share_div_fix`` 非空时等于它，否则等于原始 ``share_div``，
  ``no_ex_rights=True`` 的事件为 0。派生因子只准读这一列（或走
  :func:`apply_effective_columns`），不得再直接消费裸 ``share_div``。

任何消费者都必须走本模块，不得各自写一遍 ``fill_null``。

为什么必须收口（2026-11-10 修复的实质缺陷）
-------------------------------------------
601258.SH 2019-12-30：原始 ``share_div=0.56416`` / ``cash_div=0.0``，修正
``share_div_fix=0.0`` / ``cash_div_fix=0.04``。复权因子层读有效层（正确），
撮合层只读原始列 → 给这笔记了 56.4% 送转股、漏记 0.04 元派现，持仓权益
永久虚增约 56%，且净值曲线平滑、不报任何错。

缺列契约
--------
``*_fix`` / ``no_ex_rights`` 缺失**不等于「没有修正」**，而是数据契约违约：
帧不是从权威快照读出来的（读错文件、读错层、或字段在层间传递时被裁掉，
``tdx_handler`` 就曾把本地帧压成只含 4 个原始列的 ``SimpleNamespace``）。

因此默认 ``expect=CONTRACT_COLUMNS``，缺列直接抛 :class:`DividendSchemaError`。
确实按原始层消费的调用方（单测自建帧、研究脚本、基金分红表）必须显式传
``expect=()``，让「我就是要原始层」在代码里可检索，而不是靠沉默。

判断依据：撮合账本是权益真相来源，静默降级会直接虚增权益而不报错；这个
缺陷此前存在了数月没有被任何断言拦住，正是因为缺列时两条口径各自沉默。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

import polars as pl

#: 需要修正覆盖的基列
BASE_COLUMNS: tuple[str, ...] = ('cash_div', 'share_div')
#: 修正列（非空时覆盖同名基列）
FIX_COLUMNS: tuple[str, ...] = tuple(f'{col}_fix' for col in BASE_COLUMNS)
#: 完整契约：两组修正列 + 不除权标记
CONTRACT_COLUMNS: tuple[str, ...] = (*FIX_COLUMNS, 'no_ex_rights')

#: 结构化送转口径的列（新增，不并入 CONTRACT_COLUMNS，避免打穿历史调用方）
SCOPE_COLUMN: str = 'share_div_scope'
BASIS_COLUMN: str = 'share_div_basis'
EFFECTIVE_SHARE_COLUMN: str = 'share_div_effective'
STRUCTURED_COLUMNS: tuple[str, ...] = (SCOPE_COLUMN, BASIS_COLUMN, EFFECTIVE_SHARE_COLUMN)

#: 受让范围取值（封闭枚举，不新造近义词）
SCOPE_ALL: str = 'all_holders'
SCOPE_PARTIAL: str = 'partial_holders'
SCOPE_NONE: str = 'none'
SCOPE_VALUES: tuple[str, ...] = (SCOPE_ALL, SCOPE_PARTIAL, SCOPE_NONE)

#: 名义比例的股本基准取值
BASIS_TOTAL: str = 'total_shares'
BASIS_HOLDERS: str = 'holder_holdings'
BASIS_VALUES: tuple[str, ...] = (BASIS_TOTAL, BASIS_HOLDERS)

#: 比例比较容差（与自洽检查 RATIO_TOLERANCE 同量级）
RATIO_TOLERANCE: float = 1e-6


class DividendSchemaError(ValueError):
    """分红帧缺少有效层必需列（数据契约违约，不是「没有修正」）。"""


def missing_columns(frame: pl.DataFrame,
                    expect: Sequence[str] = CONTRACT_COLUMNS) -> list[str]:
    """返回 ``frame`` 相对 ``expect`` 缺失的列名（保持 ``expect`` 顺序）。"""
    return [col for col in expect if col not in frame.columns]


def _require(frame: pl.DataFrame, expect: Sequence[str], context: str) -> None:
    missing = missing_columns(frame, expect)
    if not missing:
        return
    where = f'{context}' if context else '分红帧'
    raise DividendSchemaError(
        f'{where} 缺少列 {missing}：缺列不能当作「无修正」退回原始列 '
        f'(601258.SH 2019-12-30 就是这样把 share_div_fix=0.0 丢成 56.4% 送转的)。'
        f'确属原始层消费请显式传 expect=()。')


def apply_effective_columns(frame: pl.DataFrame, *,
                            expect: Sequence[str] = CONTRACT_COLUMNS,
                            context: str = '') -> pl.DataFrame:
    """把 ``*_fix`` 覆盖到同名基列，返回新帧（不修改入参）。

    Args:
        frame: 分红事件帧。
        expect: 必须存在的列；缺任一列抛 :class:`DividendSchemaError`。
            原始层消费者（无修正列的表）传 ``()``。
        context: 报错时用于定位调用点的前缀。

    Returns:
        基列已按「修正非空优先、否则原值」重写的帧。若基列或修正列单独缺失
        （``expect`` 未要求时），该基列原样保留。
    """
    _require(frame, expect, context)
    out = frame
    for base in BASE_COLUMNS:
        fix = f'{base}_fix'
        if base == 'share_div' and EFFECTIVE_SHARE_COLUMN in out.columns:
            # 结构口径：fix（最新人工修正）> effective（快照派生，可能过期）> 原始列
            parts = []
            if fix in out.columns:
                parts.append(pl.col(fix).cast(pl.Float64, strict=False))
            parts.append(pl.col(EFFECTIVE_SHARE_COLUMN).cast(pl.Float64, strict=False))
            if base in out.columns:
                parts.append(pl.col(base).cast(pl.Float64, strict=False))
            out = out.with_columns(pl.coalesce(parts).alias(base))
        elif base in out.columns and fix in out.columns:
            out = out.with_columns(
                pl.col(fix).cast(pl.Float64, strict=False)
                .fill_null(pl.col(base).cast(pl.Float64, strict=False))
                .alias(base))
    return out


def ensure_effective_columns(frame: pl.DataFrame) -> pl.DataFrame:
    """只读消费补列：缺 ``share_div_effective`` 时按 fix/raw 现算（不写盘）。

    历史帧、单测自建帧、基金分红帧都可能没有新列；补列后所有消费方统一读
    ``share_div_effective``，避免各自再写一遍 ``coalesce``。
    """
    if EFFECTIVE_SHARE_COLUMN in frame.columns:
        return frame
    return normalize_share_div_fields(frame)


def normalize_share_div_fields(frame: pl.DataFrame) -> pl.DataFrame:
    """补齐结构化送转字段并回算有效比例（幂等，供采集合并与写盘前统一调用）。

    - ``share_div_scope`` 空 → ``all_holders``；``share_div_basis`` 空 → ``total_shares``
    - ``share_div_effective`` = ``no_ex_rights`` ? 0 : coalesce(fix, 快照 effective, 原始 share_div, 0)

    fix 排在最前：快照里的 effective 是旧派生值，不得盖掉后来写入的人工修正。
    """
    out = frame
    scope = (pl.col(SCOPE_COLUMN).cast(pl.String)
             if SCOPE_COLUMN in out.columns else pl.lit(None, dtype=pl.String))
    basis = (pl.col(BASIS_COLUMN).cast(pl.String)
             if BASIS_COLUMN in out.columns else pl.lit(None, dtype=pl.String))
    parts = []
    if 'share_div_fix' in out.columns:
        parts.append(pl.col('share_div_fix').cast(pl.Float64, strict=False))
    if EFFECTIVE_SHARE_COLUMN in out.columns:
        parts.append(pl.col(EFFECTIVE_SHARE_COLUMN).cast(pl.Float64, strict=False))
    if 'share_div' in out.columns:
        parts.append(pl.col('share_div').cast(pl.Float64, strict=False))
    parts.append(pl.lit(0.0, dtype=pl.Float64))
    fallback = pl.coalesce(parts)
    no_ex = (pl.col('no_ex_rights').fill_null(False)
             if 'no_ex_rights' in out.columns else pl.lit(False))
    return out.with_columns([
        # 原股东不获任何送转股份的事件统一标 none（重整转增抵债等）
        pl.when(no_ex).then(pl.lit(SCOPE_NONE))
        .otherwise(pl.when(scope.is_null() | (scope == '')).then(pl.lit(SCOPE_ALL))
                   .otherwise(scope)).alias(SCOPE_COLUMN),
        pl.when(basis.is_null() | (basis == '')).then(pl.lit(BASIS_TOTAL))
        .otherwise(basis).alias(BASIS_COLUMN),
        pl.when(no_ex).then(pl.lit(0.0)).otherwise(fallback)
        .alias(EFFECTIVE_SHARE_COLUMN),
    ])


def validate_share_div_fields(frame: pl.DataFrame) -> list[dict[str, Any]]:
    """结构化送转口径自洽检查；返回违规行（含 ``_rule`` 与关键列）。

    判据（TD-B-23）：
    - ``scope`` / ``basis`` 必须在封闭枚举内，``share_div_effective`` 必须非空；
    - ``scope='none'`` 或 ``no_ex_rights=True`` → 有效比例必须为 0；
    - ``basis='holder_holdings'`` → 有效比例不得大于名义比例；
    - ``scope='partial_holders'`` 且 ``basis='total_shares'`` 时必须有
      ``share_div_fix``（否则总股本口径从未折算，裸比例会放大复权）；
    - ``basis='total_shares'`` 且无 ``share_div_fix`` → 有效比例必须等于名义比例。
    """
    frame = normalize_share_div_fields(frame)
    issues: list[dict[str, Any]] = []

    def _collect(mask: pl.Expr, rule: str) -> None:
        hit = frame.filter(mask)
        if hit.height == 0:
            return
        keep = [c for c in ('ts_code', 'ex_date', 'cash_div', 'share_div',
                            'share_div_fix', 'share_div_scope', 'share_div_basis',
                            'share_div_effective', 'no_ex_rights', 'progress',
                            'source') if c in hit.columns]
        for row in hit.select(keep).to_dicts():
            issues.append({'_rule': rule, **row})

    share = pl.col('share_div').cast(pl.Float64, strict=False).fill_null(0.0)
    eff = pl.col(EFFECTIVE_SHARE_COLUMN).cast(pl.Float64, strict=False)
    fix = (pl.col('share_div_fix').cast(pl.Float64, strict=False)
           if 'share_div_fix' in frame.columns else pl.lit(None, dtype=pl.Float64))
    scope = pl.col(SCOPE_COLUMN).cast(pl.String)
    basis = pl.col(BASIS_COLUMN).cast(pl.String)
    no_ex = (pl.col('no_ex_rights').fill_null(False)
             if 'no_ex_rights' in frame.columns else pl.lit(False))

    _collect(~scope.is_in(list(SCOPE_VALUES)), 'scope_unknown')
    _collect(~basis.is_in(list(BASIS_VALUES)), 'basis_unknown')
    _collect(eff.is_null(), 'effective_missing')
    _collect((scope == SCOPE_NONE) & (eff.fill_null(0.0) > RATIO_TOLERANCE),
             'none_scope_nonzero')
    _collect(no_ex & (eff.fill_null(0.0) > RATIO_TOLERANCE), 'no_ex_rights_nonzero')
    _collect((basis == BASIS_HOLDERS) & (eff.fill_null(0.0) > share + RATIO_TOLERANCE),
             'effective_gt_nominal')
    _collect((scope == SCOPE_PARTIAL) & (basis == BASIS_TOTAL) & fix.is_null(),
             'partial_total_basis_without_fix')
    _collect((basis == BASIS_TOTAL) & fix.is_null()
             & (eff.fill_null(0.0) - share).abs().gt(RATIO_TOLERANCE),
             'effective_nominal_mismatch')
    return issues


def drop_non_ex_rights(frame: pl.DataFrame, *,
                       expect: Sequence[str] = CONTRACT_COLUMNS,
                       context: str = '') -> pl.DataFrame:
    """剔除 ``no_ex_rights=True`` 的事件（不除权、原股东不获分配）。

    该标记缺省视为 ``False`` 只在 ``expect`` 未要求该列时成立；撮合与因子
    计算入口都在契约列里，缺列会先抛错，不会静默当作「全部除权」。
    """
    _require(frame, expect, context)
    if 'no_ex_rights' not in frame.columns:
        return frame
    return frame.filter(~pl.col('no_ex_rights').fill_null(False))


def effective_value(row: Mapping[str, Any], base: str) -> Any:
    """逐行取有效值：``{base}_fix`` 非空优先，否则原始列（供 dict 行消费者）。"""
    fix = row.get(f'{base}_fix')
    return fix if fix is not None else row.get(base)
