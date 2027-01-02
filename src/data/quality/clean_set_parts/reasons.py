#!/usr/bin/env python3

"""洁净集判定词表：结构化 / 时效性 / ST / pending 原因与分层标签（纯数据）。

从 ``src.data.quality.clean_set``（门面）拆出的纯函数层之一：无 IO、无缓存、
无模块级可变状态。门面按名再导出，调用方 import 路径不变。
"""

# ----------------------------------------------------------------------
# 原因词表（结构化 / 时效性 / ST / pending）
# ----------------------------------------------------------------------
STRUCTURAL_REASONS: dict[str, str] = {
    'structural_no_local_quote': '无本地行情文件',
    'structural_content_inconsistent': '行情内容不一致（OHLC/重复日期/元数据不符）',
    'structural_duplicate_exdiv_key': '除权键重复（同代码同 ex_date 多行）',
    'structural_factor_bad': '复权因子缺失或非法值',
    'structural_factor_irreversible': '复权因子不可逆（qfq/hfq 比例失配）',
    'structural_event_jump_mismatch': '除权事件与因子跳变不一一对应',
    'structural_rights_no_second_source': '配股事件无独立第二源（strict 口径）',
    'structural_factor_base_shift': '后复权基期偏移台账标记（strict 口径）',
    'structural_date_anomaly': '当日命中已知源端异常行',
    'structural_pre_1993_break': '1991-1992 拆细比例未确认，1993 年前不参与回测',
    'structural_placeholder_quote_full': '整只占位桩（全部行为 close=1.0/volume=0/amount=0），不计入 full',
    'structural_pseudo_quote_row': '当日命中基金伪数据行（净值序列 / 占位桩 / 折算残留）',
}

TEMPORAL_REASONS: dict[str, str] = {
    'temporal_not_listed': '当日尚未上市',
    'temporal_no_quote_on_date': '当日无行情行（停牌/缺口）',
    'temporal_source_stopped': '当日已超过本地行情末行（源端停更/退市）',
    'temporal_gap_or_suspension': '当日处于上市区间但无行情行（停牌/缺口）',
    'temporal_factor_tail': '当日超过复权因子末端',
}

ST_REASONS: dict[str, str] = {
    'st_confirmed': '当日处于确证 ST/*ST 区间',
    'st_suspected': '当日命中疑似 ST 标记（默认不参与 strict）',
    'st_unknown_excluded': 'ST 历史未覆盖该日期且该标的曾有 ST 记录（fail-closed 剔除）',
}

PENDING_REASONS: dict[str, str] = {
    'pending_fund_dividend': 'ETF/基金分红是否纳入复权尚未结论',
    'pending_st_history': 'ST 区间表未覆盖该日期',
}

REASON_CATEGORY: dict[str, str] = {
    **dict.fromkeys(STRUCTURAL_REASONS, 'structural'),
    **dict.fromkeys(TEMPORAL_REASONS, 'temporal'),
    **dict.fromkeys(ST_REASONS, 'st'),
    **dict.fromkeys(PENDING_REASONS, 'pending'),
}

LAYER_LABELS = {
    'data_defect': '数据缺陷层',
    'st': 'ST 层',
    'div_doubt': '除权事件存疑层',
    'pending': '除权口径 pending（基金）',
    'remaining': '剩余层',
}
