#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/dataset_health_check.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""A5（收盘价 vs 涨跌停价）与 limit-check（涨跌停价契约）定期比对与越界归因。

两套检查相邻但口径不同，必须分开看、定期对照（DP-37）：

====================  ====================================  =========================
检查                  回答的问题                            白名单
====================  ====================================  =========================
``limit-check`` 契约   涨跌停价自身是否按 prev_close×pct     无（只跳过 prev_close/pct
                       四舍五入到分、且 down≤prev≤up         或价格为空的行）
``limit-check`` 收盘   收盘是否落在当日涨跌停带内             停牌/除权/新股/退市/
                                                             ST 切换/长停复牌/股改/
                                                             板块边界
``l0-health`` A5       收盘是否落在当日涨跌停带内             只排除 limit_pct 空、
                       （独立对拍，不复用契约检查）           停牌、涨跌停价空
====================  ====================================  =========================

两者底层不等式与 0.005 半分容差完全一致，所以 ``limit-check`` 的收盘越界集合必然
是 A5 越界集合的子集；差额全部来自白名单广度。本工具把差额逐原因拆开，避免把
「A5 剩 1,676 行」和「limit-check 剩 204 行」当成两个互相矛盾的结论。

归因模式对 A5 越界行逐类定性：给 ``--baseline-csv`` 时保留历史基线里已定性的
类目，只把 ``unexplained`` 重新细分（并纠正名称不含 ST 的退市整理期误判）；不给
基线时对当前数据全量重新归因。

只读：不写 ``data/**``；产物落 ``work/a5_reconcile/<stamp>/``。
"""
from __future__ import annotations

import argparse
import glob
import json
import sys
from collections import Counter
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import polars as pl
from loguru import logger

ROOT = Path(__file__).resolve().parents[1]
for _p in (ROOT, ROOT / 'tools'):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

#: 收盘价与涨跌停价的容差（元），与 limit_bounds / l0_health 同口径
PRICE_TOL = 0.005
LONG_SUSPENSION_DAYS = 30
SHORT_SUSPENSION_DAYS = 3
DELIST_WINDOW_DAYS = 90

#: 新归因类目优先级：靠前者先定性；``unexplained`` 仅作兜底
CATEGORY_ORDER = (
    'delist_consolidation',
    'st_switch',
    'ex_rights',
    'g_share_reform',
    'bse_neeq_era',
    'prev_close_rounding',
    'new_listing',
    'resume_long_suspension',
    'resume_short_suspension',
    'st_band_mismatch',
    'ex_rights_unrecorded',
    'board_segment_boundary',
    'unexplained',
)

#: 历史基线（classify.py）的类目，仅用于保留原定性
ORIGINAL_ORDER = (
    'prev_close_mismatch', 'st_label_mismatch', 'limit_pct_wrong', 'ex_rights',
    'new_listing', 'delist_period', 'st_switch', 'resume_after_long_suspension',
)

#: 类目 → (中文名, 处置, 定性依据)；处置 fixed/whitelist/backfill
META = {
    'delist_consolidation': (
        '退市整理期', 'whitelist',
        '退市整理期首日不设涨跌幅、其后按板块幅度而非 ST 5%，本表按 ST 收窄导致越界'),
    'st_switch': (
        'ST 实施/撤销首日', 'whitelist', '风险警示实施或撤销当日制度切换'),
    'ex_rights': (
        '除权除息（有记录）', 'whitelist', '收益分配表 ex_date 命中，前收已按除权调整'),
    'g_share_reform': (
        '股权分置改革复牌', 'whitelist', '2005-2007 股改复牌日不设涨跌幅限制（G 股）'),
    'bse_neeq_era': (
        '北交所前身新三板', 'whitelist', '2021-11-15 北交所开市前为新三板，无涨跌幅限制'),
    'prev_close_rounding': (
        '前收舍入差一分', 'whitelist',
        '前收带分位以上小数，交易所按分位前收定价，本表按全精度重算差一分（既定口径）'),
    'new_listing': (
        '新股上市首日', 'whitelist', '上市前 5 日无涨跌幅或按发行价定价'),
    'resume_long_suspension': (
        '长停复牌（≥30 日）', 'whitelist', '停牌 ≥30 日复牌，价格基准重估'),
    'resume_short_suspension': (
        '短停复牌（3~29 日）', 'whitelist', '停牌 3~29 日复牌，价格基准重估'),
    'st_band_mismatch': (
        'ST 5% 档不符', 'backfill',
        'ST 标的实际单日幅度超 5% 档（多为重整/风险警示切换），待逐案补事件'),
    'ex_rights_unrecorded': (
        '除权未入收益分配表', 'backfill',
        '单日幅度超涨跌幅上限（非交易可得），收益分配表无该次 ex_date，待补记录'),
    'board_segment_boundary': (
        '板块分段边界', 'whitelist', '注册制/北交所规则切换日前后 10 个交易日'),
    'unexplained': (
        '仍未归因', 'backfill', '暂无证据可解释，保留待查'),
    # 历史基线类目
    'prev_close_mismatch': (
        '前收来源不一致', 'whitelist', '行情前收与限价表前收不一致'),
    'st_label_mismatch': (
        'ST 标签不一致', 'fixed', '名称不含 ST 的退市整理期标的被误判，已并入退市整理期'),
    'limit_pct_wrong': (
        '限价口径错', 'fixed', '302132 限价表已按 20% 重建修复，当前不再越界'),
    'delist_period': (
        '退市整理期', 'whitelist', '退市日前后不设/按板块幅度'),
    'resume_after_long_suspension': (
        '长停复牌（≥30 日）', 'whitelist', '停牌 ≥30 日复牌，价格基准重估'),
}


# --------------------------------------------------------------------------- #
# 基础数据
# --------------------------------------------------------------------------- #
def _resolve_root(arg: str | None) -> Path:
    if arg:
        return Path(arg)
    from src.data.local_store import resolve_store_root  # noqa: PLC0415
    from src.utils.config import Config  # noqa: PLC0415
    return Path(resolve_store_root(Config()))


def _load_context(root: Path) -> dict[str, Any]:
    div = pl.read_parquet(root / 'factors/stock_dividend.parquet',
                          columns=['ts_code', 'ex_date']).drop_nulls()
    div_dates: dict[str, set[date]] = {}
    for code, day in zip(div['ts_code'].to_list(), div['ex_date'].to_list(),
                         strict=True):
        div_dates.setdefault(code, set()).add(day)

    sti = pl.read_parquet(root / 'meta/st/st_intervals.parquet',
                          columns=['ts_code', 'start_date', 'end_date'])
    st_switch: set[tuple[str, date]] = set()
    for code, start, end in sti.iter_rows():
        if start:
            st_switch.add((code, start))
        if end:
            st_switch.add((code, end))

    basic = pl.read_parquet(root / 'meta/stock_basic.parquet',
                            columns=['ts_code', 'delist_date'])
    delist = {row['ts_code']: row['delist_date']
              for row in basic.iter_rows(named=True)}

    nh = pl.read_parquet(root / 'meta/name_history.parquet',
                         columns=['ts_code', 'name', 'start_date', 'end_date'])
    g_codes: set[str] = set()
    name_rows: dict[str, list[tuple[date, date | None, str]]] = {}
    for row in nh.iter_rows(named=True):
        if row['name'] and row['name'].startswith('G'):
            g_codes.add(row['ts_code'])
        if row['start_date']:
            name_rows.setdefault(row['ts_code'], []).append(
                (row['start_date'], row['end_date'], row['name']))
    for rows in name_rows.values():
        rows.sort(key=lambda item: item[0])

    susp = pl.read_parquet(root / 'meta/suspension/suspension_daily.parquet',
                           columns=['ts_code', 'trade_date', 'is_suspended'])
    susp_set = {(row['ts_code'], row['trade_date'])
                for row in susp.filter(pl.col('is_suspended')).iter_rows(named=True)}
    return {'div': div_dates, 'st_switch': st_switch, 'delist': delist,
            'g_codes': g_codes, 'names': name_rows, 'susp': susp_set}


def _name_on(ctx: dict[str, Any], code: str, day: date) -> str | None:
    import bisect  # noqa: PLC0415

    rows = ctx['names'].get(code)
    if not rows:
        return None
    idx = bisect.bisect_right([item[0] for item in rows], day) - 1
    if idx < 0:
        return None
    _, end, name = rows[idx]
    if end is not None and day > end:
        return None
    return name


def _is_delist_name(name: str | None) -> bool:
    if not name:
        return False
    return '退' in name or (
        name.startswith('*') and not name.upper().startswith('*ST'))


def _resume_reason(ctx: dict[str, Any], code: str, prev_date: date | None,
                   day: date) -> str | None:
    """复牌归因：长停直接判；短停需有停牌逐日证据（排除周末/节假日）。"""
    if prev_date is None:
        return None
    gap = (day - prev_date).days
    if gap >= LONG_SUSPENSION_DAYS:
        return 'resume_long_suspension'
    if gap >= SHORT_SUSPENSION_DAYS and any(
            (code, prev_date + timedelta(days=k)) in ctx['susp']
            for k in range(1, gap)):
        return 'resume_short_suspension'
    return None


def _original_primary(flags: str | None) -> str:
    got = (flags or '').split('|')
    for item in ORIGINAL_ORDER:
        if item in got:
            return item
    return 'unexplained'


# --------------------------------------------------------------------------- #
# A5 越界行扫描（独立对拍，口径同 l0-health._check_a5）
# --------------------------------------------------------------------------- #
def scan_a5_violations(root: Path) -> tuple[int, int, pl.DataFrame]:
    """扫描 A5 越界，返回 (对拍行数, 白名单行数, 越界明细)。"""
    quotes = (pl.scan_parquet(str(root / 'quotes' / 'stock' / '*' / '*.parquet'),
                              extra_columns='ignore')
              .select('date', 'ts_code', 'close', 'pre_close', 'pct_chg',
                      'volume')
              .sort(['ts_code', 'date'])
              .with_columns(pl.col('date').shift(1).over('ts_code')
                            .alias('prev_date'))
              .collect())
    files = sorted(glob.glob(str(root / 'meta/limit/daily/limit_daily_*.parquet')))
    checked = whitelisted = 0
    detail: list[dict[str, Any]] = []
    for path in files:
        limit = pl.read_parquet(path, columns=[
            'trade_date', 'ts_code', 'board', 'st_status', 'listing_days',
            'listing_phase', 'prev_close', 'limit_pct', 'limit_up_price',
            'limit_down_price', 'suspended'])
        joined = limit.join(quotes, left_on=['trade_date', 'ts_code'],
                            right_on=['date', 'ts_code'], how='inner')
        if joined.is_empty():
            continue
        usable = joined.filter(
            pl.col('limit_pct').is_not_null()
            & (pl.col('suspended') != True)  # noqa: E712
            & pl.col('limit_up_price').is_not_null()
            & pl.col('limit_down_price').is_not_null()
            & pl.col('close').is_not_null() & (pl.col('close') > 0))
        whitelisted += joined.height - usable.height
        checked += usable.height
        bad = usable.filter(
            (pl.col('close') > pl.col('limit_up_price') + PRICE_TOL)
            | (pl.col('close') < pl.col('limit_down_price') - PRICE_TOL))
        if not bad.is_empty():
            detail.extend(bad.to_dicts())
    return checked, whitelisted, (pl.DataFrame(detail) if detail else pl.DataFrame())


# --------------------------------------------------------------------------- #
# 归因
# --------------------------------------------------------------------------- #
def _near_board_boundary(code: str, day: date) -> bool:
    prefix = code[:3]
    if prefix in ('300', '301', '302') and abs((day - date(2020, 8, 24)).days) <= 10:
        return True
    if prefix in ('688', '689') and abs((day - date(2019, 7, 22)).days) <= 10:
        return True
    return ((code.endswith('.BJ') or code[:1] in ('8', '4', '9'))
            and abs((day - date(2021, 11, 15)).days) <= 10)


#: 归因明细列与类型；输入为空（全量无越界）时据此兜底，保证下游取列不报错
ROW_SCHEMA = {
    'trade_date': pl.Date, 'ts_code': pl.Utf8, 'board': pl.Utf8,
    'direction': pl.Utf8, 'close': pl.Float64, 'pre_close': pl.Float64,
    'pct_chg': pl.Float64, 'limit_pct': pl.Float64,
    'limit_up_price': pl.Float64, 'limit_down_price': pl.Float64,
    'prev_date': pl.Date, 'gap_days': pl.Int64, 'actual_name': pl.Utf8,
    'actual_st': pl.Boolean, 'st_status': pl.Utf8, 'reasons': pl.Utf8,
    'category': pl.Utf8,
}


def classify_rows(frame: pl.DataFrame, ctx: dict[str, Any]) -> pl.DataFrame:
    """对 A5 越界明细逐行定性，追加 ``category`` / ``reasons``。"""
    out: list[dict[str, Any]] = []
    for row in frame.iter_rows(named=True):
        code, day = row['ts_code'], row['trade_date']
        name = row.get('actual_name') or _name_on(ctx, code, day)
        actual_st = bool(name and 'ST' in name.upper())
        limit_st = row.get('st_status') == 'st'
        prev_date = row.get('prev_date')
        gap = (day - prev_date).days if prev_date else None
        pre_close = row.get('pre_close') or 0.0
        pct = (row.get('pct_chg') or 0.0) / 100.0
        limit_pct = row.get('limit_pct') or 0.0
        up, down, close = row.get('limit_up_price'), row.get('limit_down_price'), row.get('close')
        near = min(abs(close - up), abs(close - down)) if close is not None else 99.0
        frac_prev = bool(pre_close) and abs(round(pre_close * 100) - pre_close * 100) > 1e-6
        overshoot = abs(pct) - limit_pct

        reasons: list[str] = []
        if _is_delist_name(name):
            reasons.append('delist_consolidation')
        delist_day = ctx['delist'].get(code)
        if delist_day is not None and abs((delist_day - day).days) <= DELIST_WINDOW_DAYS:
            reasons.append('delist_consolidation')
        if (code, day) in ctx['st_switch']:
            reasons.append('st_switch')
        ex = ctx['div'].get(code, set())
        if day in ex or (day - timedelta(days=1)) in ex:
            reasons.append('ex_rights')
        if name and name.startswith('G'):
            reasons.append('g_share_reform')
        elif code in ctx['g_codes'] and day <= date(2007, 12, 31):
            reasons.append('g_share_reform')
        if code.endswith('.BJ') and day < date(2021, 11, 15):
            reasons.append('bse_neeq_era')
        # 前收带分位小数、收盘恰在按分位前收重算的限价一分以内、且仅小幅超带
        if frac_prev and near <= 0.011 and 1e-9 < overshoot <= 0.002:
            reasons.append('prev_close_rounding')
        if row.get('listing_days') is not None and row['listing_days'] <= 5:
            reasons.append('new_listing')
        resume = _resume_reason(ctx, code, prev_date, day)
        if resume:
            reasons.append(resume)
        if limit_st and overshoot > 1e-9 and 'delist_consolidation' not in reasons:
            reasons.append('st_band_mismatch')
        if not reasons and overshoot > 1e-9:
            reasons.append('ex_rights_unrecorded')
        if not reasons and _near_board_boundary(code, day):
            reasons.append('board_segment_boundary')
        primary = next((cat for cat in CATEGORY_ORDER if cat in reasons),
                       'unexplained')
        out.append({
            'trade_date': day, 'ts_code': code, 'board': row.get('board'),
            'direction': ('up' if close > up else 'down') if close is not None else None,
            'close': close, 'pre_close': pre_close, 'pct_chg': row.get('pct_chg'),
            'limit_pct': limit_pct, 'limit_up_price': up,
            'limit_down_price': down, 'prev_date': prev_date, 'gap_days': gap,
            'actual_name': name, 'actual_st': actual_st,
            'st_status': row.get('st_status'), 'reasons': '|'.join(reasons),
            'category': primary,
        })
    # 数据全量无越界时 out 为空，pl.DataFrame([]) 无任何列，下游取 category 会抛
    # ColumnNotFoundError；此处按固定 schema 返回空表，使 compare/attribute 正常收口 rc=0。
    return pl.DataFrame(out) if out else pl.DataFrame(schema=ROW_SCHEMA)


# --------------------------------------------------------------------------- #
# 比对（A5 vs limit-check）
# --------------------------------------------------------------------------- #
def run_compare(root: Path, out_dir: Path, ctx: dict[str, Any]) -> dict[str, Any]:
    from src.data.quality.limit_bounds import scan_limit_bounds  # noqa: PLC0415

    lc = scan_limit_bounds(root, check_close=True)
    a5_checked, a5_whitelisted, a5_rows = scan_a5_violations(root)
    a5_set = ({(str(r['trade_date']), r['ts_code'])
               for r in a5_rows.iter_rows(named=True)} if a5_rows.height else set())
    lc_set = {(str(r['trade_date']), r['ts_code'])
              for r in lc.close_violations.iter_rows(named=True)}
    parts = {
        'generated_at': datetime.now().isoformat(timespec='seconds'),
        'scope': {
            'contract_check': {
                'rows': lc.rows, 'checked_rows': lc.checked_rows,
                'up_mismatch': lc.up_mismatch, 'down_mismatch': lc.down_mismatch,
                'order_violations': lc.order_violations,
                'total_violations': lc.total_violations,
            },
            'a5_close_check': {
                'joined_rows': a5_checked + a5_whitelisted,
                'checked_rows': a5_checked, 'whitelisted_rows': a5_whitelisted,
                'violations': a5_rows.height,
                'whitelist': 'limit_pct 空 / 停牌 / 涨跌停价空',
            },
            'limit_check_close': {
                'checked_rows': lc.close_checked, 'exempt_rows': lc.close_exempt,
                'exempt_by_reason': lc.close_exempt_by_reason,
                'violations': lc.close_violations.height,
                'whitelist': '停牌/除权/新股/退市/ST切换/长停复牌/股改/板块边界',
            },
        },
        'consistency': {
            'limit_check_violations_is_subset_of_a5': not (lc_set - a5_set),
            'overlap': len(a5_set & lc_set),
            'only_a5': len(a5_set - lc_set),
            'only_limit_check': len(lc_set - a5_set),
            'explained_by_whitelist_delta': a5_rows.height - lc.close_violations.height,
        },
        'note': ('两套检查底层不等式与 0.005 容差一致；limit-check 收盘越界集合应完全'
                 '包含于 A5 越界集合，差额即 limit-check 多出的白名单行。'),
    }
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / 'compare.json').write_text(
        json.dumps(parts, ensure_ascii=False, indent=2, default=str), encoding='utf-8')
    _write_compare_md(parts, out_dir / 'compare.md')
    return parts


def _write_compare_md(parts: dict[str, Any], path: Path) -> None:
    sc = parts['scope']
    lines = [
        '# A5 与 limit-check 定期比对记录', '',
        f"生成时间：{parts['generated_at']}", '', '## 结论', '',
        f"- limit-check 涨跌停价契约违规：{sc['contract_check']['total_violations']} 行",
        f"- A5 收盘越界：{sc['a5_close_check']['violations']} 行"
        f"（对拍 {sc['a5_close_check']['checked_rows']:,} 行）",
        f"- limit-check 收盘越界（非豁免）：{sc['limit_check_close']['violations']} 行"
        f"（对拍 {sc['limit_check_close']['checked_rows']:,} 行，豁免 "
        f"{sc['limit_check_close']['exempt_rows']:,} 行）",
        f"- 差额 {parts['consistency']['explained_by_whitelist_delta']} 行 = limit-check "
        f"多出的白名单；A5 独有 {parts['consistency']['only_a5']} 行 / limit-check 独有 "
        f"{parts['consistency']['only_limit_check']} 行", '', '## 口径差异', '',
        '| 检查 | 回答的问题 | 白名单 |', '|---|---|---|',
        '| limit-check 契约 | 涨跌停价自身是否 prev_close×pct 四舍五入到分 | 无 |',
        '| limit-check 收盘 | 收盘是否落在涨跌停带内 | 停牌/除权/新股/退市/ST切换/长停复牌/股改/板块边界 |',
        '| A5 | 收盘是否落在涨跌停带内（独立对拍） | limit_pct 空/停牌/价格空 |', '',
        f"判定：{parts['note']}", '', '## limit-check 豁免构成', '',
    ]
    for reason, count in sorted(sc['limit_check_close']['exempt_by_reason'].items(),
                                key=lambda item: -item[1]):
        lines.append(f'- {reason}: {count:,}')
    path.write_text('\n'.join(lines) + '\n', encoding='utf-8')


# --------------------------------------------------------------------------- #
# 归因产出
# --------------------------------------------------------------------------- #
def run_attribute(root: Path, out_dir: Path, ctx: dict[str, Any],
                  baseline_csv: Path | None = None) -> dict[str, Any]:
    raw = (pl.read_csv(baseline_csv, try_parse_dates=True) if baseline_csv
           else scan_a5_violations(root)[2])
    classified = classify_rows(raw, ctx)
    if baseline_csv is not None:
        orig = [_original_primary(f) for f in raw['flags'].to_list()]
        final = []
        for old, new, name in zip(orig, classified['category'].to_list(),
                                  classified['actual_name'].to_list(), strict=True):
            if old == 'st_label_mismatch' and _is_delist_name(name):
                final.append('delist_consolidation')
            elif old == 'unexplained':
                final.append(new)
            else:
                final.append(old)
        classified = classified.with_columns([
            pl.Series('original_primary', orig),
            pl.Series('final_category', final),
        ])
        comp_col = 'final_category'
    else:
        comp_col = 'category'
    counts = Counter(classified[comp_col].to_list())
    unexplained_counts = Counter(
        classified.filter(pl.col('original_primary') == 'unexplained')['category'].to_list()
    ) if baseline_csv is not None else None
    out_dir.mkdir(parents=True, exist_ok=True)
    classified.write_csv(out_dir / 'a5_attribution_rows.csv')
    summary = {
        'generated_at': datetime.now().isoformat(timespec='seconds'),
        'source': f'baseline:{baseline_csv}' if baseline_csv else 'fresh_scan',
        'total': raw.height,
        'composition': {cat: int(counts[cat]) for cat in counts},
        'by_category': {cat: {'count': int(counts[cat]), 'label': META[cat][0],
                              'disposition': META[cat][1], 'reason': META[cat][2]}
                        for cat in _ordered(counts)},
    }
    if unexplained_counts is not None:
        summary['unexplained_baseline'] = classified.filter(
            pl.col('original_primary') == 'unexplained').height
        summary['unexplained_composition'] = {
            cat: int(unexplained_counts[cat]) for cat in _ordered(unexplained_counts)}
    (out_dir / 'attribute.json').write_text(
        json.dumps(summary, ensure_ascii=False, indent=2, default=str), encoding='utf-8')
    _write_attribute_md(summary, out_dir / 'attribute.md')
    return summary


def _ordered(counts: Counter) -> list[str]:
    order = list(CATEGORY_ORDER) + list(ORIGINAL_ORDER)
    seen = [cat for cat in order if counts.get(cat)]
    return seen + [cat for cat in counts if cat not in order]


def _write_attribute_md(summary: dict[str, Any], path: Path) -> None:
    lines = [
        '# A5 越界归因记录', '',
        f"生成时间：{summary['generated_at']}；来源：{summary['source']}；"
        f"合计 {summary['total']:,} 行", '',
        '| 类目 | 行数 | 处置 | 定性依据 |', '|---|---:|---|---|',
    ]
    for cat, info in summary['by_category'].items():
        lines.append(f"| {info['label']} | {info['count']:,} | "
                     f"{info['disposition']} | {info['reason']} |")
    if 'unexplained_composition' in summary:
        lines += ['', f"## 历史基线 unexplained {summary['unexplained_baseline']:,} 行细分",
                  '', '| 类目 | 行数 | 处置 |', '|---|---:|---|']
        for cat, count in summary['unexplained_composition'].items():
            lines.append(f"| {META[cat][0]} | {count:,} | {META[cat][1]} |")
    lines += ['', '处置口径：fixed=已修复或改判据；whitelist=进白名单；backfill=待补数据/事件。']
    path.write_text('\n'.join(lines) + '\n', encoding='utf-8')


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #
def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description='A5 与 limit-check 定期比对 / A5 越界归因（只读）')
    parser.add_argument('--mode', choices=['compare', 'attribute', 'all'], default='all')
    parser.add_argument('--root', default=None, help='列存根目录，缺省按配置解析')
    parser.add_argument('--output-dir', default=None,
                        help='产物目录，缺省 work/a5_reconcile/<stamp>')
    parser.add_argument('--baseline-csv', default=None,
                        help='归因历史基线 CSV（保留原定性，只细分 unexplained）')
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    root = _resolve_root(args.root)
    stamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    out_dir = (Path(args.output_dir) if args.output_dir
               else ROOT / 'work' / 'a5_reconcile' / stamp)
    ctx = _load_context(root)
    result: dict[str, Any] = {'root': str(root), 'output_dir': str(out_dir)}
    if args.mode in ('compare', 'all'):
        result['compare'] = run_compare(root, out_dir, ctx)
        logger.info('比对完成: {}/compare.json', out_dir)
    if args.mode in ('attribute', 'all'):
        result['attribute'] = run_attribute(root, out_dir, ctx,
                                            Path(args.baseline_csv) if args.baseline_csv else None)
        logger.info('归因完成: {}/attribute.json', out_dir)
    print(json.dumps(result, ensure_ascii=False, indent=2, default=str))
    return 0


if __name__ == '__main__':
    sys.exit(main())
