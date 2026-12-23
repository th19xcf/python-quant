#!/usr/bin/env python3

"""涨跌停残差与「已宣告但缺除权日」的检测（只读）。

本模块把两类长期台账缺口固化成可复跑的判据，供日更与测试调用：

1. **涨跌停 basis 置空后未重建**：``meta/limit/daily`` 里每一行都必须
   「有明确 basis」；``limit_pct`` 为空时 ``limit_basis`` 必须是显式的不设
   涨跌幅口径（见 :data:`NO_LIMIT_BASES`），不能是普通 ``board`` / ``st``
   这类「本应有涨跌幅」的 basis；``limit_pct`` 非空时两个价格必须同时落地。
   这三条分别对应「basis 空」「置空未标依据」「有幅度没价格」。其中
   「有幅度没价格」先剔除已定性的上市首日名单
   （:data:`PRICE_MISSING_LISTING_DAY_KEYS`，本地无前收属口径类），
   名单外的任何命中仍照报。
2. **已宣告但缺除权日**：``stock_dividend`` 中进度已到「董事会/股东大会
   决议通过」、有现金或送转分量、报告期已过去 ``min_age_days`` 天，但
   ``ex_date`` 为空且未登记在显式 unresolved 清单里的行，视为待补除权日。

判据只做检测，不修数据；修复仍走既有补数 / 重建流程。纯函数便于单测，
I/O 只在 :func:`load_registered_exdate_keys` 与调用方读取 parquet 时发生。
"""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import polars as pl

#: 允许 ``limit_pct`` 为空的显式「不设涨跌幅 / 不可重建」basis。
#: 不在本集合里的 basis（如 ``board`` / ``st``）出现空 ``limit_pct``
#: 即说明「被置空但没按 basis 重建」。
NO_LIMIT_BASES = frozenset({
    'new_stock_exempt',
    'new_stock_legacy_no_limit',
    'new_stock_legacy_44_36',
    'new_stock_legacy_first_day_open',
    'new_stock_legacy_unpriced',
    'bse_neeq_no_limit',
    'delisting_initial',
    'g_share_reform',
    'no_limit_new_share_listing',
    'resume_reference_reset',
    'g_share_unresolved',
})

#: 本应同时落地涨跌停价与幅度的普通口径 basis。``limit_pct`` 非空时
#: 这两类 basis 必须带价格；no-limit 口径（新股豁免/复牌/股改等）按设计
#: 允许价格为空，不参与「有幅度没价格」判定。
LIMIT_BEARING_BASES = frozenset({
    'board', 'st', 'st_wide', 'st_unknown', 'delist_consolidation',
})

#: 已进入分配实施流程的进度值（此时仍缺 ex_date 视为待补）。
DECIDED_PROGRESS = ('董事会决议通过', '股东大会决议通过', '实施', '已实施')

_LIMIT_VIOLATION_SCHEMA = {
    'trade_date': pl.Date,
    'ts_code': pl.Utf8,
    'limit_basis': pl.Utf8,
    'limit_pct': pl.Float64,
    'limit_up_price': pl.Float64,
    'limit_down_price': pl.Float64,
    'violation': pl.Utf8,
}

_EXDATE_VIOLATION_SCHEMA = {
    'ts_code': pl.Utf8,
    'report_date': pl.Utf8,
    'progress': pl.Utf8,
    'cash_div': pl.Float64,
    'share_div': pl.Float64,
}

#: 违规原因码
VIOLATION_BASIS_MISSING = 'basis_missing'
VIOLATION_NULL_PCT_UNLABELED = 'null_pct_unlabeled'
VIOLATION_PRICE_MISSING = 'price_missing_for_pct'

#: 已逐行定性的 ``price_missing_for_pct`` 名单（``(trade_date, ts_code)``）。
#: 13 行全部是上市 / 重新上市 / 换股吸并 / 分立 / B 转 A 首日：本地行情首根
#: 即当日、``pre_close=0.0``、``meta/stock_basic.list_date`` 等于当日，不存在
#: 上一交易日收盘，涨跌幅百分比按定义无法计算，属口径类而非缺值，禁止填
#: 前收或占位值。定性依据见 ``docs/数据缺口登记.md``「13 行 price_missing_for_pct」
#: 一节与 ``docs/evidence/limit_residual_2026-12-06/README.md`` §五。
#:
#: 名单固化在代码内而不是数据文件：这 13 行是已冻结的口径结论，与判据同版本
#: 演进；数据文件缺失时会被静默当成空名单而放过新残差，代码常量不会。
#: 名单只豁免精确命中；名单外的任何 ``price_missing_for_pct`` 一律照报。
PRICE_MISSING_LISTING_DAY_KEYS = frozenset({
    (date(2015, 1, 26), '000166.SZ'),
    (date(2015, 11, 2), '300498.SZ'),
    (date(2015, 12, 4), '601155.SH'),
    (date(2015, 12, 30), '001979.SZ'),
    (date(2017, 3, 31), '601200.SH'),
    (date(2017, 12, 25), '001965.SZ'),
    (date(2019, 1, 8), '601975.SH'),
    (date(2019, 1, 18), '601598.SH'),
    (date(2020, 6, 8), '601399.SH'),
    (date(2020, 12, 25), '601956.SH'),
    (date(2021, 9, 28), '601868.SH'),
    (date(2021, 11, 17), '001267.SZ'),
    (date(2022, 1, 24), '001289.SZ'),
})

#: 公司行为可追溯性检查：源端确认快照（只含已由东财+巨潮双源核对过的事件）
#: 与原因码。快照缺失时该检查自动跳过，不影响日更。
DEFAULT_CONFIRM_REGISTRY = 'docs/evidence/corporate_action_trace_20261206/confirmed.csv'
VIOLATION_SOURCE_MISSING = 'source_missing'
VIOLATION_CONFIRMED_MISMATCH = 'confirmed_source_mismatch'
VIOLATION_CONFIRMED_MISSING_LOCAL = 'confirmed_source_missing_local'

_TRACE_VIOLATION_SCHEMA = {
    'ts_code': pl.Utf8,
    'ex_date': pl.Utf8,
    'violation': pl.Utf8,
    'record_cash': pl.Float64,
    'record_share': pl.Float64,
    'expected_cash': pl.Float64,
    'expected_share': pl.Float64,
    'detail': pl.Utf8,
}


def scan_limit_consistency(
        frame: pl.DataFrame,
        known_price_missing: frozenset[tuple[date, str]] | None = None,
) -> pl.DataFrame:
    """检测 ``limit_daily`` 的 basis / 价格一致性，返回违规明细。

    需要列：``trade_date`` / ``ts_code`` / ``limit_basis`` / ``limit_pct`` /
    ``limit_up_price`` / ``limit_down_price``。缺列直接抛错，避免静默放过。

    ``known_price_missing`` 为已定性的「上市首日无前收」名单，默认取
    :data:`PRICE_MISSING_LISTING_DAY_KEYS`；名单内精确命中的
    ``price_missing_for_pct`` 不报，名单外的照报。传空集即关闭豁免（单测用）。
    """
    required = ('trade_date', 'ts_code', 'limit_basis', 'limit_pct',
                'limit_up_price', 'limit_down_price')
    missing = [name for name in required if name not in frame.columns]
    if missing:
        raise ValueError(f'涨跌停一致性检查缺少列: {missing}')

    known = (PRICE_MISSING_LISTING_DAY_KEYS if known_price_missing is None
             else frozenset(known_price_missing))
    known_keys = [f'{day.isoformat()}|{code}' for day, code in known]

    basis = pl.col('limit_basis').cast(pl.Utf8)
    basis_text = basis.fill_null('')

    price_missing = (
        pl.col('limit_pct').is_not_null()
        & basis_text.is_in(list(LIMIT_BEARING_BASES))
        & (pl.col('limit_up_price').is_null()
           | pl.col('limit_down_price').is_null()))
    if known_keys:
        row_key = (pl.col('trade_date').cast(pl.Utf8) + pl.lit('|')
                   + pl.col('ts_code').cast(pl.Utf8))
        price_missing = price_missing & ~row_key.is_in(known_keys)

    masks = {
        # basis 为空：无法判断该行是否应设涨跌幅
        VIOLATION_BASIS_MISSING: basis_text == '',
        # limit_pct 为空但 basis 属于「本应有涨跌幅」的普通口径
        VIOLATION_NULL_PCT_UNLABELED:
            pl.col('limit_pct').is_null()
            & (basis_text != '')
            & ~basis_text.is_in(list(NO_LIMIT_BASES)),
        # limit_pct 有值却缺价格：置空后没有重建（仅对「本应有涨跌幅」口径；
        # 已定性的上市首日名单除外）
        VIOLATION_PRICE_MISSING: price_missing,
    }

    outputs: list[pl.DataFrame] = []
    for reason, mask in masks.items():
        hit = frame.filter(mask)
        if hit.is_empty():
            continue
        outputs.append(hit.select([
            pl.col('trade_date').cast(pl.Date),
            pl.col('ts_code').cast(pl.Utf8),
            basis.alias('limit_basis'),
            pl.col('limit_pct'),
            pl.col('limit_up_price'),
            pl.col('limit_down_price'),
            pl.lit(reason).alias('violation'),
        ]))
    if not outputs:
        return pl.DataFrame(schema=_LIMIT_VIOLATION_SCHEMA)
    return pl.concat(outputs, how='vertical_relaxed').select(
        list(_LIMIT_VIOLATION_SCHEMA))


def _report_date_expr() -> pl.Expr:
    return (pl.col('report_date').cast(pl.Utf8)
            .str.strptime(pl.Date, '%Y-%m-%d', strict=False))


def scan_missing_exdate(dividend: pl.DataFrame,
                        registered_keys: set[tuple[str, str]],
                        asof: date,
                        min_age_days: int = 90) -> pl.DataFrame:
    """检测「已宣告但缺 ex_date 且未登记」的派息/送转事件。

    ``registered_keys`` 为 ``(ts_code, report_date_str)`` 集合，来自显式
    unresolved 清单；命中清单的行不再重复报，避免把已兜底标识的当新缺口。
    """
    required = ('ts_code', 'report_date', 'ex_date', 'progress',
                'cash_div', 'share_div')
    missing = [name for name in required if name not in dividend.columns]
    if missing:
        raise ValueError(f'缺除权日检查缺少列: {missing}')

    cutoff = asof - timedelta(days=min_age_days)
    work = dividend.with_columns(_report_date_expr().alias('_rd'))
    flagged = work.filter(
        pl.col('ex_date').is_null()
        & pl.col('progress').is_in(list(DECIDED_PROGRESS))
        & ((pl.col('cash_div').fill_null(0) > 0)
           | (pl.col('share_div').fill_null(0) > 0))
        & pl.col('_rd').is_not_null()
        & (pl.col('_rd') <= cutoff)
    )
    if flagged.is_empty():
        return pl.DataFrame(schema=_EXDATE_VIOLATION_SCHEMA)

    rows = [row for row in flagged.to_dicts()
            if (row['ts_code'], str(row['_rd'])) not in registered_keys]
    if not rows:
        return pl.DataFrame(schema=_EXDATE_VIOLATION_SCHEMA)
    return pl.DataFrame([
        {
            'ts_code': row['ts_code'],
            'report_date': str(row['_rd']),
            'progress': row['progress'],
            'cash_div': row['cash_div'],
            'share_div': row['share_div'],
        }
        for row in rows
    ], schema=_EXDATE_VIOLATION_SCHEMA)


def load_registered_exdate_keys(path: Path | str) -> set[tuple[str, str]]:
    """读取 unresolved 清单，返回 ``(ts_code, report_date)`` 键集合。

    文件不存在时返回空集（调用方据此判断「全部待补」还是「已兜底」）。
    """
    target = Path(path)
    if not target.is_file():
        return set()
    frame = pl.read_csv(target, infer_schema_length=0)
    required = ('ts_code', 'report_date')
    if any(name not in frame.columns for name in required):
        return set()
    return {(str(code), str(day)) for code, day in zip(
        frame['ts_code'].to_list(), frame['report_date'].to_list(), strict=False)
        if code and day}


#: 缺除权日登记表：按 as-of 滚动生成，文件名后缀即基准日 ``YYYYMMDD``。
#: 同一基准日只保留一份；消费侧按文件名取最新一份，不再写死某个快照日。
EXDATE_REGISTRY_GLOB = 'meta/registry/stock_dividend_exdate_unresolved_*.csv'
#: 登记表状态码：缺 ex_date，复权因子不可用（沿用既有口径，不新增状态）。
EXDATE_STATUS_UNUSABLE = 'ex_date_missing_unusable_for_factor'

_REGISTRY_SCHEMA = {
    'ts_code': pl.Utf8,
    'dividend_year': pl.Utf8,
    'report_date': pl.Utf8,
    'cash_div': pl.Float64,
    'share_div': pl.Float64,
    'source': pl.Utf8,
    'progress': pl.Utf8,
    'status': pl.Utf8,
}


def build_unresolved_registry(
        dividend: pl.DataFrame,
        asof: date,
        min_age_days: int = 90,
        status: str = EXDATE_STATUS_UNUSABLE) -> pl.DataFrame:
    """按 ``asof`` 从派息表重建「缺 ex_date」登记表。

    判据与 :func:`scan_missing_exdate` 同源（``ex_date`` 空 + 进度已过决议 +
    有分红/送转分量 + 报告期早于 ``asof - min_age_days``），保证登记表与扫描
    永远同口径：当日扫描命中的行当日就进表，不会因为快照日期写死而漏登
    公告晚于快照日的事件。按 ``(ts_code, report_date)`` 去重；派息表缺
    ``dividend_year`` / ``source`` 列时留空，不影响登记键。
    """
    flagged = scan_missing_exdate(dividend, set(), asof, min_age_days)
    if flagged.is_empty():
        return pl.DataFrame(schema=_REGISTRY_SCHEMA)
    keys = flagged.select([
        pl.col('ts_code').cast(pl.Utf8),
        pl.col('report_date').cast(pl.Utf8)
        .str.strptime(pl.Date, '%Y-%m-%d', strict=False).alias('_rd'),
    ])
    optional = {
        name: (pl.col(name).cast(pl.Utf8) if name in dividend.columns
               else pl.lit(None, dtype=pl.Utf8)).alias(name)
        for name in ('dividend_year', 'source')
    }
    work = dividend.select([
        pl.col('ts_code').cast(pl.Utf8),
        _report_date_expr().alias('_rd'),
        optional['dividend_year'],
        pl.col('cash_div').cast(pl.Float64).fill_null(0.0).alias('cash_div'),
        pl.col('share_div').cast(pl.Float64).fill_null(0.0).alias('share_div'),
        optional['source'],
        pl.col('progress').cast(pl.Utf8).alias('progress'),
    ]).join(keys, on=['ts_code', '_rd'], how='semi')
    return (work.sort(['ts_code', '_rd'])
            .unique(subset=['ts_code', '_rd'], keep='first',
                    maintain_order=True)
            .select([
                pl.col('ts_code'),
                pl.col('dividend_year'),
                pl.col('_rd').cast(pl.Utf8).alias('report_date'),
                pl.col('cash_div'),
                pl.col('share_div'),
                pl.col('source'),
                pl.col('progress'),
                pl.lit(status).alias('status'),
            ]))


def resolve_exdate_registry(root: Path | str) -> Path | None:
    """返回 ``root`` 下最新一份（按文件名基准日）缺除权日登记表。"""
    base = Path(root)
    if not base.is_dir():
        return None
    files = sorted(base.glob(EXDATE_REGISTRY_GLOB))
    return files[-1] if files else None


def scan_missing_exdate_from_store(
        root: Path | str, asof: date,
        registry_rel: str | None = None) -> pl.DataFrame:
    """从本地列存读取派息表与 unresolved 清单，做一次缺除权日检测。

    ``registry_rel`` 缺省时取 ``root`` 下最新的 as-of 登记表；一张都没有时
    返回空键集（判「全部待补」），不静默放行。
    """
    base = Path(root)
    div_path = base / 'factors' / 'stock_dividend.parquet'
    if not div_path.is_file():
        return pl.DataFrame(schema=_EXDATE_VIOLATION_SCHEMA)
    dividend = pl.read_parquet(div_path, columns=[
        'ts_code', 'report_date', 'ex_date', 'progress', 'cash_div', 'share_div'])
    registry = Path(registry_rel) if registry_rel else resolve_exdate_registry(base)
    keys = load_registered_exdate_keys(registry) if registry else set()
    return scan_missing_exdate(dividend, keys, asof)


def load_source_confirmations(path: Path | str) -> dict[tuple[str, str], tuple[float, float]]:
    """读取已核对的公司行为快照，返回 ``(ts_code, ex_date) -> (cash_div, share_div)``。

    快照文件不存在或列不全时返回空字典（调用方据此跳过比对，不误报）。
    """
    target = Path(path)
    if not target.is_file():
        return {}
    frame = pl.read_csv(target, infer_schema_length=0)
    required = ('ts_code', 'ex_date', 'cash_div', 'share_div')
    if any(name not in frame.columns for name in required):
        return {}
    out: dict[tuple[str, str], tuple[float, float]] = {}
    for row in frame.iter_rows(named=True):
        code, ex = str(row['ts_code'] or ''), str(row['ex_date'] or '')[:10]
        if not code or not ex:
            continue
        out[(code, ex)] = (float(row['cash_div'] or 0), float(row['share_div'] or 0))
    return out


def scan_corporate_action_trace(
        dividend: pl.DataFrame,
        confirmations: dict[tuple[str, str], tuple[float, float]],
        tol: float = 1e-6) -> pl.DataFrame:
    """检测公司行为记录的「不可追溯」与「与已确认源不一致」。

    两类判据：

    * ``source_missing``：``source`` 为空，记录无法回溯到采集来源；
    * ``confirmed_source_mismatch`` / ``confirmed_source_missing_local``：
      与 ``confirmations``（东财+巨潮双源核对快照）按 ``(ts_code, ex_date)``
      比对，本地同日多行先按分量求和再比，差额超过 ``tol`` 或本地缺记录即报。

    只检测不改数；快照为空时只做第一类。
    """
    required = ('ts_code', 'ex_date', 'cash_div', 'share_div', 'source')
    missing = [name for name in required if name not in dividend.columns]
    if missing:
        raise ValueError(f'公司行为可追溯性检查缺少列: {missing}')

    share_expr = (pl.col('share_div_effective').fill_null(pl.col('share_div'))
                  if 'share_div_effective' in dividend.columns
                  else pl.col('share_div'))
    work = dividend.select([
        pl.col('ts_code').cast(pl.Utf8),
        pl.col('ex_date').cast(pl.Utf8).str.slice(0, 10).alias('_ex'),
        pl.col('cash_div').cast(pl.Float64).fill_null(0.0).alias('_cash'),
        share_expr.cast(pl.Float64).fill_null(0.0).alias('_share'),
        pl.col('source').cast(pl.Utf8).fill_null('').alias('_src'),
    ])
    rows: list[dict] = []
    for row in work.filter(pl.col('_src').str.strip_chars() == '').iter_rows(named=True):
        rows.append({
            'ts_code': row['ts_code'], 'ex_date': row['_ex'],
            'violation': VIOLATION_SOURCE_MISSING,
            'record_cash': row['_cash'], 'record_share': row['_share'],
            'expected_cash': None, 'expected_share': None,
            'detail': 'source 为空，记录无法追溯',
        })

    aggregate: dict[tuple[str, str], list[float]] = {}
    for row in work.filter(pl.col('_ex').is_not_null()).iter_rows(named=True):
        key = (row['ts_code'], row['_ex'])
        acc = aggregate.setdefault(key, [0.0, 0.0, 0.0])
        acc[0] += row['_cash']
        acc[1] += row['_share']
        acc[2] += 1

    for (code, ex), (exp_cash, exp_share) in confirmations.items():
        if (code, ex) not in aggregate:
            rows.append({
                'ts_code': code, 'ex_date': ex,
                'violation': VIOLATION_CONFIRMED_MISSING_LOCAL,
                'record_cash': None, 'record_share': None,
                'expected_cash': exp_cash, 'expected_share': exp_share,
                'detail': '确认源有该事件，本地无对应记录',
            })
            continue
        rec_cash, rec_share, count = aggregate[(code, ex)]
        if abs(rec_cash - exp_cash) > tol or abs(rec_share - exp_share) > tol:
            rows.append({
                'ts_code': code, 'ex_date': ex,
                'violation': VIOLATION_CONFIRMED_MISMATCH,
                'record_cash': rec_cash, 'record_share': rec_share,
                'expected_cash': exp_cash, 'expected_share': exp_share,
                'detail': f'本地合计与确认源不一致（{int(count)} 行）',
            })

    if not rows:
        return pl.DataFrame(schema=_TRACE_VIOLATION_SCHEMA)
    return pl.DataFrame(rows, schema=_TRACE_VIOLATION_SCHEMA)


def _resolve_registry(root: Path, registry_rel: str) -> Path:
    """优先按仓库工作目录解析确认快照，其次按列存根目录上溯两级。"""
    candidate = Path(registry_rel)
    if candidate.is_absolute():
        return candidate
    cwd_path = Path.cwd() / candidate
    if cwd_path.is_file():
        return cwd_path
    resolved_root = Path(root).resolve()
    if len(resolved_root.parents) >= 2:
        return resolved_root.parents[1] / candidate
    return cwd_path


def scan_corporate_action_trace_from_store(
        root: Path | str,
        registry_rel: str = DEFAULT_CONFIRM_REGISTRY) -> pl.DataFrame:
    """从本地列存读取派息表与确认快照，做一次公司行为可追溯性检测。"""
    base = Path(root)
    div_path = base / 'factors' / 'stock_dividend.parquet'
    if not div_path.is_file():
        return pl.DataFrame(schema=_TRACE_VIOLATION_SCHEMA)
    dividend = pl.read_parquet(div_path, columns=[
        'ts_code', 'ex_date', 'cash_div', 'share_div', 'source'])
    confirmations = load_source_confirmations(_resolve_registry(base, registry_rel))
    return scan_corporate_action_trace(dividend, confirmations)


__all__ = [
    'DECIDED_PROGRESS',
    'DEFAULT_CONFIRM_REGISTRY',
    'EXDATE_REGISTRY_GLOB',
    'EXDATE_STATUS_UNUSABLE',
    'LIMIT_BEARING_BASES',
    'NO_LIMIT_BASES',
    'PRICE_MISSING_LISTING_DAY_KEYS',
    'VIOLATION_BASIS_MISSING',
    'VIOLATION_CONFIRMED_MISMATCH',
    'VIOLATION_CONFIRMED_MISSING_LOCAL',
    'VIOLATION_NULL_PCT_UNLABELED',
    'VIOLATION_PRICE_MISSING',
    'VIOLATION_SOURCE_MISSING',
    'build_unresolved_registry',
    'load_registered_exdate_keys',
    'load_source_confirmations',
    'resolve_exdate_registry',
    'scan_corporate_action_trace',
    'scan_corporate_action_trace_from_store',
    'scan_limit_consistency',
    'scan_missing_exdate',
    'scan_missing_exdate_from_store',
]
