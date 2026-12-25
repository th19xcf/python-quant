#!/usr/bin/env python3
# [LEGACY] P2-1 登记：内部契约模块，无命令行入口，不单独对外提供入口。
"""L3 契约唯一来源：§6.1 spec、§6.2 evidence 与 18 字段判决首行。

本模块只定义字段契约与序列化，不取数、不构窗、不算统计、不做判决：

- 18 字段判决首行按《标准》§6.2 固定顺序，空格分隔，``字段=值``；
  未进入显著性计算时 ``DSR=NA``，其余 17 个字段不得缺。
- 第二行固定 ``evidence: {JSON}``，必须包含 §6.2 最小字段集。
  为兼容 ``tools/l3_lineage_check.py`` 既有 12 键校验，额外要求
  ``batch_key`` / ``M_batch`` / ``v3_n`` 三个过渡键；S7 迁移后可删。
- ``unfilled_orders`` 二选一：内联数组，或外置三键
  ``unfilled_orders_ref`` / ``unfilled_orders_count`` /
  ``unfilled_orders_sha256``（明细文件与 verdict.md 同目录，读取时核
  count 与 sha256）。写入侧 ``write_unfilled_orders`` 默认产外置三键，
  内联必须显式 ``inline=True``；历史 5 份内联形态继续有效，不回填、不迁移。
- 字段一旦变更属口径变更，须同步改本模块、重算全部摘要，并在
  ``docs/L3契约与产物骨架_2026-12-06.md`` 登记。
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

from tools.l3_formula_registry import FormulaRegistryError
from tools.l3_formula_registry import resolve as resolve_formula
from tools.l3_shadow_guard import (
    SHADOW_PREFIX,
    SHADOW_ROOT,
    ShadowIsolationError,
    guard_no_evidence_write,
    is_evidence_path,
    mark_shadow,
)

VERDICT_PREFIX = 'root_lineage_id='
EVIDENCE_PREFIX = 'evidence:'
NA = 'NA'
HEX12_16 = r'(?:[0-9a-f]{12}|[0-9a-f]{16})'
HEX64 = r'[0-9a-f]{64}'
FIELD_TEXT_PATTERN = r'[A-Za-z0-9_.:-]+'
ISO_UTC = r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z'

STATES = (
    'PASS', 'STATISTICAL_PASS', 'PENDING_REVIEW', 'REVIEW_REJECTED',
    'INVALIDATED', 'ELIMINATED', 'SUSPENDED', 'DATA_INSUFFICIENT',
    'RETURNED', 'ACTIVE', 'VOID', 'FROZEN', 'OPEN',
)
VERDICTS = ('pass', 'eliminate', 'suspend', 'none')
#: verdict 词表 → 族表/台账 state 的唯一映射（标准 §0.1 第 2 条）。
#: ``pass`` 只表示统计结论通过，落台账一律写 ``STATISTICAL_PASS``，
#: 不得写成已接受的 ``PASS``；``none`` 不产生统计结论，故不映射。
VERDICT_STATE = {
    'pass': 'STATISTICAL_PASS',
    'eliminate': 'ELIMINATED',
    'suspend': 'SUSPENDED',
}
UNFREEZES = ('none', 'extend_K30_judge2', 'extend_data')
NONSTATISTICAL_STATES = ('RETURNED', 'DATA_INSUFFICIENT')

#: 「统计显著」与「经济有效」并列口径（2026-12-24 定版）：
#: 1. ``statistical_pass`` 直接沿用既有 pass 判定（DSR>=0.85 且
#:    p_empirical<=0.05，见 §3.1-§3.3）；``PENDING_REVIEW`` 是样本受限后
#:    待人工复核的统计通过态，按同一 pass 判定计为 True，但 ``verdict_label``
#:    保留原状态名，输出层不得与 ``STATISTICAL_PASS`` 混同。
#: 2. ``economic_positive`` 按「逐期复利净超额 > 0」单列判定；超额符号不参与
#:    pass 判定，两者并列输出，不得用一个替代另一个。
#: 3. 净超额序列未落盘时 ``economic_positive=None``（不可判），不得用 False、
#:    0 或任何常数顶替；对外表述必须同时给出净超额数值与来源。
STATISTICAL_PASS_STATES = ('STATISTICAL_PASS', 'PENDING_REVIEW')


def judgement_flags(state: str,
                    annualized_net_excess: float | None) -> dict[str, Any]:
    """输出层并列给出 ``statistical_pass`` / ``economic_positive`` / 标签。

    ``state`` 为判决状态机状态；``annualized_net_excess`` 为逐期复利净超额
    年化值，缺失（``None``）时 ``economic_positive`` 记 ``None`` 表示不可判。
    """
    return {
        'statistical_pass': state in STATISTICAL_PASS_STATES,
        'economic_positive': (None if annualized_net_excess is None
                              else float(annualized_net_excess) > 0.0),
        'verdict_label': state,
    }

NW_LAG_RULE = 'floor(4*(T_eff/100)^(2/9))'
SEGMENT_SPLITS = [
    '2010-01-01~2015-12-31',
    '2016-01-01~2020-12-31',
    '2021-01-01~data_end',
]
#: RD-11 冻结判据（唯一阈值来源，L3 与 L6 共用；L6 不再设独立 DSR/PBO 门槛）。
PASS_DSR = 0.85
ELIMINATE_DSR = 0.80
P_EMPIRICAL_MAX = 0.05
K_MIN = 30
K_SEG_MIN = 30
EXIT_RULES = {
    'pass_dsr': PASS_DSR,
    'eliminate_dsr': ELIMINATE_DSR,
    'p_empirical_max': P_EMPIRICAL_MAX,
    'rejudge_limit': 1,
}
SPEC_REQUIRED = {
    'hold_period_h', 'signal_definition', 'ic_definition', 'stock_universe',
    'nw_lag_rule', 'n_groups', 'segment_splits', 'nominal_portfolio',
    'null_distribution', 'exit_rules', 'etf_round_trip_bp', 'direction',
    'v_rule', 'benchmark_definition',
}
SIGNAL_REQUIRED = {'input_fields', 'lookback', 'lag', 'transform_params'}
TRANSFORM_REQUIRED = {'winsorize', 'winsorize_threshold', 'standardize',
                      'missing'}
BENCHMARK_REQUIRED = {
    'benchmark_code', 'benchmark_return_type', 'benchmark_weighting',
    'benchmark_rebalance', 'benchmark_dividend',
}
BENCHMARK_FIXED = {
    'ts_long_flat': {
        'benchmark_code': 'cash_0',
        'benchmark_return_type': 'zero',
        'benchmark_weighting': 'none',
        'benchmark_rebalance': 'none',
        'benchmark_dividend': 'none',
    },
    'cs_top_decile_long': {
        'benchmark_code': 'equal_weight_all_market',
        'benchmark_return_type': 'total_return',
        'benchmark_weighting': 'equal_weight',
        'benchmark_dividend': 'reinvest_on_ex_date',
    },
    # 低端做多线与高端做多线共用同一主基准（等权全市场、全收益、除息再投），
    # 只换多头组（第 1 组）；见 tools/l3_cross_section.py 的 LONG_GROUP_INDEX。
    'cs_bottom_decile_long': {
        'benchmark_code': 'equal_weight_all_market',
        'benchmark_return_type': 'total_return',
        'benchmark_weighting': 'equal_weight',
        'benchmark_dividend': 'reinvest_on_ex_date',
    },
    # TopN 组合构造线（tools/l3_lineage_check.py:--preregister 校验用）：
    # 判定对象是层内按分数取前 N 只的组合，不另跑 top decile；主基准与横截面线
    # 相同（等权全市场、全收益、除息再投），换手日与调仓日同口径。
    # 形态自 2026-12-23 预注册 ``l3-formal-topn-construction-v1`` 起登记。
    'cs_topn_long': {
        'benchmark_code': 'equal_weight_all_market',
        'benchmark_return_type': 'total_return',
        'benchmark_weighting': 'equal_weight',
        'benchmark_rebalance': 'same_rebalance_t1_open',
        'benchmark_dividend': 'reinvest_on_ex_date',
    },
    # 「同源剔除」构造线（2026-12-26 起登记，预注册
    # ``work/组合构造同源剔除_预注册_2026-12-25.md``）：全底池等权为底，按信号
    # 剔最差 ``exclude_pct`` 后其余等权；主基准仍是同期同池等权（等权全市场、
    # 总收益、除息再投），与横截面线同口径。只新增该取值，既有形态不受影响。
    'exclusion': {
        'benchmark_code': 'equal_weight_all_market',
        'benchmark_return_type': 'total_return',
        'benchmark_weighting': 'equal_weight',
        'benchmark_rebalance': 'same_rebalance_t1_open',
        'benchmark_dividend': 'reinvest_on_ex_date',
    },
    # overlay 形态（tools/l3_overlay.py）：基准 = 指定标的满仓后复权（分红再投），
    # 组合 = 基准收益 × 五档乘子 + 现金余项；形态自 2026-12-23 预注册
    # ``l3-formal-ts-etf-overlay-v1`` 起登记，既有形态不受影响。
    'ts_etf_overlay_multiplier': {
        'benchmark_code': '510300.SH',
        'benchmark_return_type': 'total_return_adjusted',
        'benchmark_weighting': 'full_hold',
        'benchmark_rebalance': 'none',
        'benchmark_dividend': 'reinvest',
    },
}
#: overlay 形态的五档乘子（档位 0..4 依次对应）与现金年化口径（冻结 0 计息）。
OVERLAY_MULTIPLIERS = (0.0, 0.25, 0.5, 0.75, 1.0)
OVERLAY_CASH_RETURN = 0.0
FORMULA_CANON_VERSION = 'L3-FORMULA-CANON-v1'
FORMULA_DIGEST_ALGORITHM = 'sha256'
UNCOMPUTABLE_REASONS = {'点估计无定义', '尾概率无定义', '协方差不可逆'}
TOP_LEVEL_REQUIRED = {'family_id', 'spec', 'spec_hash', 'batch_key'}
HASH_EXCLUDED = {'M_batch', 'N_family', 'data_end'}
EVIDENCE_KEYS_LEGACY = {'K', 'T_eff', 'h', 'K_seg', 'B', 'batch_key',
                        'p_empirical', 'M_batch', 'v3_n', 'veto',
                        'diag_missing', 'nw_lag'}
#: 未成交单明细外置形态的三键（与内联 ``unfilled_orders`` 二选一）。
UNFILLED_ORDERS_EXTERNAL_KEYS = (
    'unfilled_orders_ref', 'unfilled_orders_count', 'unfilled_orders_sha256')
UNFILLED_ORDERS_SUFFIX = '_unfilled_orders.json'


class ContractError(ValueError):
    """字段缺失、类型错误或跨字段不一致。"""


class VerdictExistsError(ContractError):
    """目标已存在且内容不同；契约禁止覆盖既有判决产物。"""


@dataclass(frozen=True)
class FieldSpec:
    """单个字段的类型、必填性与缺失语义。"""

    name: str
    kind: str
    required: bool
    missing: str
    choices: tuple[str, ...] = ()
    minimum: int | float | None = None
    maximum: int | float | None = None
    empty_ok: bool = False


def _f(name: str, kind: str, missing: str, *, required: bool = True,
       choices: tuple[str, ...] = (), minimum: int | float | None = None,
       maximum: int | float | None = None,
       empty_ok: bool = False) -> FieldSpec:
    return FieldSpec(name, kind, required, missing, choices, minimum,
                     maximum, empty_ok)


VERDICT_FIELDS: tuple[FieldSpec, ...] = (
    _f('root_lineage_id', 'hex_id', '必填；parent=none 时必须等于 lineage_id'),
    _f('lineage_id', 'hex_id', '必填；重开时新建，不得缺'),
    _f('parent_lineage_id', 'hex_id_or_none',
       '必填；首条血脉写 none，不得留空'),
    _f('family_id', 'token', '必填；影子运行带 shadow: 前缀'),
    _f('family_epoch', 'int', '必填；批准重启周期，从 1 起', minimum=1),
    _f('family_snapshot_hash', 'hex64', '必填；缺失按 evidence 不完整处理'),
    _f('family_snapshot_at', 'iso_utc', '必填；与快照封存时间一致'),
    _f('family_snapshot_head', 'token', '必填；空族表写 genesis'),
    _f('judge_seq', 'int', '必填；1..3，退回/数据不足不占号',
       minimum=1, maximum=3),
    _f('rerun_index', 'int', '必填；同一 judge_seq 的重跑序号，从 1 起',
       minimum=1),
    _f('state', 'enum', '必填；九状态 + 族状态，不得空', choices=STATES),
    _f('verdict', 'enum',
       '必填；pass/eliminate/suspend/none，none 仅限退回与数据不足',
       choices=VERDICTS),
    _f('DSR', 'float_na', '必填；未进入显著性计算写 NA，不得留空'),
    _f('n_trials', 'int', '必填；按当次族表快照重算', minimum=1),
    _f('data_end', 'date', '必填；判决日前最近一个已收盘交易日'),
    _f('unfreeze', 'enum', '必填；未解冻写 none', choices=UNFREEZES),
    _f('spec_hash', 'hex64', '必填；定义哈希，版本不一致即拒绝'),
    _f('judged_at', 'date', '必填；判决日 YYYY-MM-DD'),
)
VERDICT_FIELD_NAMES = tuple(spec.name for spec in VERDICT_FIELDS)


EVIDENCE_FIELDS: dict[str, FieldSpec] = {}
for _spec in (
    # 身份与序号
    _f('root_lineage_id', 'hex_id', '必填；与首行一致'),
    _f('lineage_id', 'hex_id', '必填；与首行一致'),
    _f('parent_lineage_id', 'hex_id_or_none', '必填；与首行一致'),
    _f('family_id', 'token', '必填；与首行一致'),
    _f('family_epoch', 'int', '必填；与首行一致', minimum=1),
    _f('epoch_membership', 'list', '必填；周期归属清单'),
    _f('epoch_membership_hash', 'hex64', '必填；与清单重算一致'),
    _f('family_snapshot_hash', 'hex64', '必填；与首行一致'),
    _f('family_snapshot_at', 'iso_utc', '必填；与首行一致'),
    _f('family_snapshot_head', 'token', '必填；与首行一致'),
    _f('judge_seq', 'int', '必填；与首行一致', minimum=1, maximum=3),
    _f('rerun_index', 'int', '必填；与首行一致', minimum=1),
    # 结论与状态
    _f('state', 'enum', '必填；与首行一致', choices=STATES),
    _f('verdict', 'enum', '必填；与首行一致', choices=VERDICTS),
    _f('review_status', 'str', '必填；未复核写「未复核」',
       empty_ok=True),
    _f('state_change', 'list', '必填；追加式状态迁移列表'),
    # 统计
    _f('spec_hash', 'hex64', '必填；与首行一致'),
    _f('threshold_version', 'str', '必填；阈值版本标识'),
    _f('DSR', 'float_na', '必填；与首行一致，未计算写 NA'),
    _f('n_trials', 'int', '必填；与首行一致', minimum=1),
    _f('stat', 'json', '必填；主统计量，复合结构按 JSON'),
    _f('p_empirical', 'float_na',
       '必填；[0,1]；不可计算写 NA，不得补 1.0（B<500 仍须按实际 M 出 p）',
       minimum=0, maximum=1),
    _f('p_stage', 'json', '必填；第一阶段/扩充阶段标记'),
    _f('B', 'int', '必填；零分布组数；<500 时必须 sample_limited=true 并人工复核',
       minimum=0),
    _f('B_final', 'int',
       '必填；最终组数；<500 时必须 sample_limited=true 并人工复核',
       minimum=0),
    # 可选项：B<500 或 p 未产出时置 true；B<500 进入信号清单前须人工复核
    _f('sample_limited', 'bool',
       '可选；B<500 或 p 未产出时为 true，B<500 须人工复核', required=False),
    # 计数复核
    _f('epoch_valid_record_ids', 'str_list', '必填；按 record_id 升序'),
    _f('epoch_excluded_records', 'list', '必填；排除记录与原因码'),
    _f('n_trials_breakdown', 'dict', '必填；五项计数分解'),
    # 重抽样
    _f('rng_algorithm', 'str', '必填；随机数算法'),
    _f('rng_version', 'str', '必填；随机数版本'),
    _f('rng_seed', 'json', '必填；冻结种子'),
    _f('resample_version', 'str', '必填；重抽样口径版本'),
    _f('n_unique_null_samples', 'int', '必填；去重后样本数', minimum=0),
    _f('n_duplicate_null_samples', 'int', '必填；重复样本数', minimum=0),
    _f('p_expand_blocked', 'bool', '必填；扩样是否被阻断'),
    # 样本
    _f('data_end', 'date', '必填；与首行一致'),
    _f('segment_rule', 'str', '必填；default_three/alternative_three'),
    _f('segment_boundaries', 'list', '必填；两个内部分界日'),
    _f('segment_snapshot', 'dict', '必填；首次预注册的 T 与三段计数'),
    _f('segment_actual', 'dict', '必填；本次复算的三段计数'),
    _f('K', 'int', '必填；不重叠窗口数', minimum=0),
    _f('K_full', 'int', '必填；全样本窗口数', minimum=0),
    _f('K_void', 'int', '必填；作废窗口数', minimum=0),
    _f('K_void_ratio', 'float', '必填；作废比例', minimum=0, maximum=1),
    _f('K_seg', 'int_list3', '必填；三段窗口数，和为 K'),
    _f('K_void_seg', 'int_list3', '必填；三段作废窗口数'),
    _f('T_eff', 'int', '必填；有效样本长度', minimum=0),
    _f('tail_days', 'int', '必填；尾部剩余交易日', minimum=0),
    _f('h', 'int', '必填；持有期', minimum=1),
    _f('shift_count', 'int', '必填；择时平移次数', minimum=0),
    # 口径
    _f('signal_definition', 'json', '必填；与预注册一致'),
    _f('formula_canonicalizer_version', 'str', '必填；固定 L3-FORMULA-CANON-v1'),
    _f('formula_digest_algorithm', 'str', '必填；固定 sha256'),
    _f('formula_registry_version', 'str', '必填；公式登记表版本'),
    _f('direction', 'str', '必填；与预注册一致'),
    _f('nw_lag', 'int', '必填；Newey-West 滞后阶数', minimum=0),
    _f('v_rule', 'str', '必填；V1..V4'),
    _f('null_distribution', 'json', '必填；与预注册一致'),
    _f('execution_rule', 'json', '必填；信号日/生效日/成交价/顺延'),
    _f('cost_model', 'json', '必填；成本规则'),
    _f('turnover_model', 'json', '必填；换手规则'),
    _f('benchmark_definition', 'json', '必填；五个子字段'),
    _f('benchmark_sensitivity', 'json', '必填；未接线写「未接线」'),
    _f('benchmark_cost_treatment', 'str', '必填；基准成本处理'),
    _f('cash_return_main', 'float', '必填；空仓主口径收益'),
    _f('cash_return_sensitivity', 'float_na', '必填；未接线写 NA'),
    _f('cash_return_sensitivity_source', 'str', '必填；未接线写「未接线」',
       empty_ok=True),
    _f('group_boundary_rule', 'str', '必填；十分组边界规则'),
    _f('target_turnover', 'float', '必填；目标换手', minimum=0),
    _f('actual_turnover', 'float', '必填；实际换手', minimum=0),
    _f('turnover_gap', 'float', '必填；换手差额'),
    # 二选一：内联数组，或外置三键（ref/count/sha256）指向同目录明细文件。
    _f('unfilled_orders', 'json',
       '二选一；未成交单明细内联数组，与外置三键不得并存', required=False),
    _f('unfilled_orders_ref', 'str',
       '二选一；外置明细文件名（与 verdict.md 同目录的相对路径）', required=False),
    _f('unfilled_orders_count', 'int', '二选一；外置明细条数', required=False,
       minimum=0),
    _f('unfilled_orders_sha256', 'hex64',
       '二选一；外置明细文件字节的 sha256', required=False),
    _f('cash_reconciliation', 'dict', '必填；现金对账'),
    _f('price_source', 'str', '必填；复权价来源'),
    _f('adjustment_audit', 'dict', '必填；复权审计'),
    # 否决与诊断
    _f('veto', 'str', '必填；none/V1/V2/V3/uncomputable'),
    _f('diag_missing', 'int', '必填；缺失诊断项数', minimum=0),
    _f('diag_values', 'dict', '必填；十项数值或不可估计标记'),
    # 对照与敏感性
    _f('accepted_list_hash', 'str', '必填；清单为空写 none'),
    _f('dsr_25bp', 'float_na', '必填；仅报告，未接线写 NA'),
    _f('dsr_zero_recovery', 'float_na', '必填；仅报告，未接线写 NA'),
    _f('dsr_cash_sensitivity', 'float_na', '必填；仅报告，未接线写 NA'),
    # 退市
    _f('delisting_recovery_rule', 'str', '必填；退市回收规则'),
    _f('delisting_recovery_basis', 'str', '必填；回收依据'),
    _f('delisting_price_rule', 'str', '必填；退市价格规则'),
    _f('st_source', 'str', '必填；ST 标识来源'),
    # 异常
    _f('uncomputable_reason', 'str', '必填；可计算时写空串', empty_ok=True),
    _f('data_state', 'str', '必填；数据充分/数据不足', empty_ok=True),
    _f('family_status', 'str', '必填；族状态'),
    _f('approval_id', 'str', '必填；非解冻写空串', empty_ok=True),
    _f('approval_digest', 'str', '必填；非解冻写空串', empty_ok=True),
    _f('approved_at', 'str', '必填；非解冻写空串', empty_ok=True),
    # 复核
    _f('manual_review', 'json', '必填；未复核写「未复核」'),
    _f('review_reason_code', 'str', '必填；无原因写空串', empty_ok=True),
    _f('review_reason_detail', 'str', '必填；无原因写空串', empty_ok=True),
    # 重开
    _f('fix_scope', 'str', '必填；非重开写空串', empty_ok=True),
    _f('reopen_index', 'int', '必填；非重开写 0', minimum=0),
    # 过渡兼容键（S7 迁移后可删）
    _f('batch_key', 'str', '必填；批次名，供族表对账'),
    _f('M_batch', 'int', '必填；同批次预注册数', minimum=1),
    _f('v3_n', 'int', '必填；相关对照条数，无对照写 0', minimum=0),
    # 可选项：旧工具用 v3 状态，可由 accepted_list_hash 推导
    _f('v3', 'enum', '可选；compared/no_control', required=False,
       choices=('compared', 'no_control')),
    # 可选项：Gate 0 A/B 对拍结论（S9），未跑写 status=not_run
    _f('crosscheck', 'json', '可选；Gate 0 对拍状态/容差/报告路径', required=False),
):
    EVIDENCE_FIELDS[_spec.name] = _spec
EVIDENCE_FIELD_NAMES = tuple(EVIDENCE_FIELDS)


def _raise(path: str, message: str) -> None:
    raise ContractError(f'{path}: {message}')


def _check_str(value: Any, spec: FieldSpec, where: str) -> str:
    if not isinstance(value, str):
        _raise(where, f'必须是字符串，实际 {type(value).__name__}')
    if not spec.empty_ok and not value.strip():
        _raise(where, '不得为空')
    return value


def _check_int(value: Any, spec: FieldSpec, where: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        _raise(where, f'必须是整数，实际 {type(value).__name__}')
    if spec.minimum is not None and value < spec.minimum:
        _raise(where, f'必须 >= {spec.minimum}')
    if spec.maximum is not None and value > spec.maximum:
        _raise(where, f'必须 <= {spec.maximum}')
    return value


def _check_float(value: Any, spec: FieldSpec, where: str,
                 allow_na: bool = False) -> float | str:
    if allow_na and value == NA:
        return NA
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        _raise(where, f'必须是数值{f"或 {NA}" if allow_na else ""}，'
                      f'实际 {type(value).__name__}')
    number = float(value)
    if not math.isfinite(number):
        _raise(where, '必须是有限数值')
    if spec.minimum is not None and number < spec.minimum:
        _raise(where, f'必须 >= {spec.minimum}')
    if spec.maximum is not None and number > spec.maximum:
        _raise(where, f'必须 <= {spec.maximum}')
    return number


def _is_json_value(value: Any) -> bool:
    if value is None or isinstance(value, (str, bool, int)):
        return True
    if isinstance(value, float):
        return math.isfinite(value)
    if isinstance(value, list):
        return all(_is_json_value(item) for item in value)
    if isinstance(value, dict):
        return all(isinstance(key, str) and _is_json_value(item)
                   for key, item in value.items())
    return False


def _check_value(value: Any, spec: FieldSpec, where: str) -> Any:  # noqa: C901
    kind = spec.kind
    if kind == 'hex_id':
        return _match(value, spec, where, HEX12_16, '12/16 位小写十六进制')
    if kind == 'hex_id_or_none':
        if value == 'none':
            return value
        return _match(value, spec, where, HEX12_16, '12/16 位小写十六进制或 none')
    if kind == 'hex64':
        return _match(value, spec, where, HEX64, '64 位小写十六进制')
    if kind == 'token':
        return _match(value, spec, where, FIELD_TEXT_PATTERN, '非空字母数字与 _.:-')
    if kind == 'date':
        text = _check_str(value, spec, where)
        try:
            date.fromisoformat(text)
        except ValueError as exc:
            raise ContractError(f'{where}: 不是合法日期：{text!r}') from exc
        return text
    if kind == 'iso_utc':
        return _match(value, spec, where, ISO_UTC, 'ISO-8601 UTC 秒级（Z 结尾）')
    if kind == 'int':
        return _check_int(value, spec, where)
    if kind == 'float':
        return _check_float(value, spec, where)
    if kind == 'float_na':
        return _check_float(value, spec, where, allow_na=True)
    if kind == 'enum':
        text = _check_str(value, spec, where)
        if text not in spec.choices:
            raise ContractError(f'{where}: 必须取 {spec.choices}，实际 {text!r}')
        return text
    if kind == 'str':
        return _check_str(value, spec, where)
    if kind == 'bool':
        if not isinstance(value, bool):
            _raise(where, f'必须是布尔值，实际 {type(value).__name__}')
        return value
    if kind == 'list':
        if not isinstance(value, list):
            _raise(where, f'必须是数组，实际 {type(value).__name__}')
        return value
    if kind == 'dict':
        if not isinstance(value, dict):
            _raise(where, f'必须是对象，实际 {type(value).__name__}')
        return value
    if kind == 'str_list':
        if not isinstance(value, list) or any(
                not isinstance(item, str) or not item for item in value):
            _raise(where, '必须是非空字符串数组')
        if value != sorted(value):
            _raise(where, '必须按字典序升序')
        return value
    if kind == 'int_list3':
        if (not isinstance(value, list) or len(value) != 3
                or any(isinstance(item, bool) or not isinstance(item, int)
                       or item < 0 for item in value)):
            _raise(where, '必须是三个非负整数')
        return value
    if kind == 'json':
        if not _is_json_value(value):
            _raise(where, '必须是有限 JSON 值')
        return value
    _raise(where, f'未知字段类型 {kind}')
    return value


def _match(value: Any, spec: FieldSpec, where: str, pattern: str,
           label: str) -> str:
    text = _check_str(value, spec, where)
    if not re.fullmatch(pattern, text):
        _raise(where, f'必须匹配 {label}，实际 {text!r}')
    return text


def _coerce_line_value(spec: FieldSpec, raw: str, where: str) -> Any:
    """把首行字符串转成与 evidence 同型的 Python 值。"""
    if spec.kind == 'int':
        if not re.fullmatch(r'-?\d+', raw):
            _raise(where, f'必须是整数，实际 {raw!r}')
        return _check_int(int(raw), spec, where)
    if spec.kind == 'float_na':
        if raw == NA:
            return NA
        try:
            number = float(raw)
        except ValueError as exc:
            raise ContractError(f'{where}: 必须是数值或 {NA}，实际 {raw!r}') from exc
        return _check_float(number, spec, where)
    if spec.kind == 'float':
        try:
            number = float(raw)
        except ValueError as exc:
            raise ContractError(f'{where}: 必须是数值，实际 {raw!r}') from exc
        return _check_float(number, spec, where)
    return _check_value(raw, spec, where)


def _format_line_value(spec: FieldSpec, value: Any) -> str:
    if spec.kind == 'int':
        return str(int(value))
    if spec.kind in ('float', 'float_na'):
        if value == NA:
            return NA
        return format(float(value), '.12g')
    return str(value)


def validate_verdict_fields(values: dict[str, Any]) -> dict[str, Any]:
    """校验 18 字段并返回规范化后的强类型字典。"""
    if not isinstance(values, dict):
        raise ContractError('verdict 字段必须是对象')
    unknown = sorted(set(values) - set(VERDICT_FIELD_NAMES))
    if unknown:
        raise ContractError(f'verdict 含未知字段：{unknown}')
    missing = [spec.name for spec in VERDICT_FIELDS
               if spec.required and spec.name not in values]
    if missing:
        raise ContractError(f'verdict 缺字段：{missing}')
    result: dict[str, Any] = {}
    for spec in VERDICT_FIELDS:
        result[spec.name] = _check_value(
            values[spec.name], spec, f'verdict.{spec.name}')
    if result['parent_lineage_id'] == 'none':
        if result['root_lineage_id'] != result['lineage_id']:
            raise ContractError(
                'verdict: parent_lineage_id=none 时 root_lineage_id 必须等于 '
                'lineage_id')
    if result['state'] in NONSTATISTICAL_STATES and result['verdict'] != 'none':
        raise ContractError(
            f'verdict: state={result["state"]} 时 verdict 必须是 none')
    if result['verdict'] == 'none' and result['DSR'] != NA:
        raise ContractError('verdict: verdict=none 时 DSR 必须是 NA')
    if result['state'] == 'SUSPENDED' and result['unfreeze'] == 'none':
        raise ContractError('verdict: SUSPENDED 必须写非 none 的 unfreeze')
    return result


def parse_verdict_line(line: str) -> dict[str, Any]:
    """解析 18 字段首行；字段缺失、顺序错位、类型错均抛 ContractError。"""
    text = line.strip().lstrip('\ufeff')
    if not text.startswith(VERDICT_PREFIX):
        raise ContractError(f'verdict: 首行必须以 {VERDICT_PREFIX} 开头')
    parts = text.split()
    if len(parts) != len(VERDICT_FIELDS):
        raise ContractError(
            f'verdict: 首行必须是 {len(VERDICT_FIELDS)} 个字段，实际 {len(parts)}')
    raw: dict[str, str] = {}
    for index, (spec, part) in enumerate(zip(VERDICT_FIELDS, parts,
                                             strict=True), 1):
        if '=' not in part:
            raise ContractError(f'verdict: 第 {index} 个字段缺等号：{part!r}')
        key, value = part.split('=', 1)
        if key != spec.name:
            raise ContractError(
                f'verdict: 第 {index} 个字段应为 {spec.name}，实际 {key}')
        raw[key] = value
    coerced = {spec.name: _coerce_line_value(
        spec, raw[spec.name], f'verdict.{spec.name}') for spec in VERDICT_FIELDS}
    return validate_verdict_fields(coerced)


def render_verdict_line(values: dict[str, Any]) -> str:
    """按固定顺序渲染 18 字段首行；同一输入字节级一致。"""
    normalized = validate_verdict_fields(values)
    return ' '.join(
        f'{spec.name}={_format_line_value(spec, normalized[spec.name])}'
        for spec in VERDICT_FIELDS)


def parse_evidence_line(line: str) -> dict[str, Any]:
    """解析第二行 ``evidence: {JSON}``。"""
    text = line.strip()
    if not text.startswith(EVIDENCE_PREFIX):
        raise ContractError(f'evidence: 第二行必须以 {EVIDENCE_PREFIX} 开头')
    try:
        payload = json.loads(text[len(EVIDENCE_PREFIX):].strip())
    except json.JSONDecodeError as exc:
        raise ContractError(f'evidence: JSON 非法：{exc}') from exc
    if not isinstance(payload, dict):
        raise ContractError('evidence: 必须是 JSON 对象')
    return payload


def unfilled_orders_path(ref: str, base_dir: Path) -> Path:
    """外置明细路径 = verdict.md 所在目录 + 相对文件名；越界即报错。"""
    candidate = Path(ref)
    if candidate.is_absolute() or '..' in candidate.parts:
        raise ContractError(
            f'evidence.unfilled_orders_ref 必须是同目录相对路径，实际 {ref!r}')
    return Path(base_dir) / candidate


def read_unfilled_orders(payload: dict[str, Any], base_dir) -> list:
    """校验外置三键并返回明细数组；文件缺失或 count/sha256 不一致即报错。

    ``base_dir`` 为 verdict.md 所在目录；为 ``None`` 时无法定位外置文件，
    直接报错而不是静默放行。
    """
    if base_dir is None:
        raise ContractError(
            'evidence: 外置 unfilled_orders 需要 verdict.md 所在目录才能校验，'
            '调用方必须传 base_dir')
    path = unfilled_orders_path(payload['unfilled_orders_ref'], base_dir)
    if not path.is_file():
        raise ContractError(f'evidence.unfilled_orders_ref 指向的外置文件不存在：{path}')
    raw = path.read_bytes()
    actual = hashlib.sha256(raw).hexdigest()
    expected = payload['unfilled_orders_sha256']
    if actual != expected:
        raise ContractError(
            f'evidence.unfilled_orders_sha256 与 {path} 不一致：'
            f'期望 {expected}，实际 {actual}')
    try:
        orders = json.loads(raw.decode('utf-8'))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ContractError(f'{path}: 外置未成交单明细不是合法 JSON：{exc}') from exc
    if not isinstance(orders, list):
        raise ContractError(f'{path}: 外置未成交单明细必须是数组')
    expected_count = payload['unfilled_orders_count']
    if len(orders) != expected_count:
        raise ContractError(
            f'evidence.unfilled_orders_count 与 {path} 不一致：'
            f'期望 {expected_count}，实际 {len(orders)}')
    return orders


def _check_unfilled_form(result: dict[str, Any], base_dir) -> None:
    """未成交单明细：内联数组与外置三键二选一，不得同时缺失或同时存在。"""
    inline = 'unfilled_orders' in result
    present = [key for key in UNFILLED_ORDERS_EXTERNAL_KEYS if key in result]
    if inline and present:
        raise ContractError(
            'evidence: unfilled_orders 与外置三键 '
            f'{list(UNFILLED_ORDERS_EXTERNAL_KEYS)} 不得同时存在（二选一）')
    if not inline and not present:
        raise ContractError(
            'evidence: 必须二选一——内联 unfilled_orders 或外置三键 '
            f'{list(UNFILLED_ORDERS_EXTERNAL_KEYS)}')
    if present and len(present) != len(UNFILLED_ORDERS_EXTERNAL_KEYS):
        missing = sorted(set(UNFILLED_ORDERS_EXTERNAL_KEYS) - set(present))
        raise ContractError(f'evidence: 外置形态必须同时给三键，缺 {missing}')
    if present:
        read_unfilled_orders(result, base_dir)


def _same_line_value(field_name: str, line_value: Any,
                     evidence_value: Any) -> bool:
    if field_name == 'DSR':
        if line_value == NA or evidence_value == NA:
            return line_value == evidence_value
        return math.isclose(float(line_value), float(evidence_value),
                            rel_tol=0, abs_tol=1e-12)
    if isinstance(line_value, int):
        return evidence_value == line_value
    return str(evidence_value) == str(line_value)


def validate_evidence(payload: dict[str, Any],  # noqa: C901
                      fields: dict[str, Any] | None = None,
                      *, strict_unknown: bool = True,
                      base_dir=None) -> dict[str, Any]:
    """校验 §6.2 最小 evidence 字段集，并与首行做同源字段对拍。

    ``base_dir`` 为 verdict.md 所在目录：仅在外置 ``unfilled_orders`` 形态下
    需要，用于定位并核对明细文件。
    """
    if not isinstance(payload, dict):
        raise ContractError('evidence: 必须是对象')
    if strict_unknown:
        unknown = sorted(set(payload) - set(EVIDENCE_FIELD_NAMES))
        if unknown:
            raise ContractError(f'evidence 含未知字段：{unknown}')
    missing = [name for name, spec in EVIDENCE_FIELDS.items()
               if spec.required and name not in payload]
    if missing:
        raise ContractError(f'evidence 缺字段：{missing}')
    result: dict[str, Any] = {}
    for name, spec in EVIDENCE_FIELDS.items():
        if name not in payload:
            continue
        result[name] = _check_value(payload[name], spec, f'evidence.{name}')
    if result['K'] != result['T_eff'] // result['h']:
        raise ContractError('evidence: K 必须等于 floor(T_eff/h)')
    if sum(result['K_seg']) != result['K']:
        raise ContractError('evidence: K_seg 之和必须等于 K')
    if result['K_full'] < result['K']:
        raise ContractError('evidence: K_full 不得小于 K')
    if result['B_final'] < result['B']:
        raise ContractError('evidence: B_final 不得小于 B')
    limited = bool(result.get('sample_limited', False))
    if result['B'] < 500 and not limited:
        raise ContractError(
            'evidence: B 小于 500 时必须 sample_limited=true'
            '（进入信号清单前须人工复核）')
    if result['B_final'] < 500 and not limited:
        raise ContractError(
            'evidence: B_final 小于 500 时必须 sample_limited=true'
            '（进入信号清单前须人工复核）')
    if result['p_empirical'] == NA and not limited:
        raise ContractError(
            'evidence: p_empirical=NA 时必须 sample_limited=true，'
            '不得只写 NA 而不标记受限')
    if result['DSR'] == NA and not (
            result['uncomputable_reason']
            or result['veto'] != 'none'
            or result['data_state'] == '数据不足'
            or result['state'] in NONSTATISTICAL_STATES
            or result['verdict'] == 'none'):
        raise ContractError(
            'evidence: DSR=NA 时必须记录 uncomputable_reason / veto / data_state')
    _check_unfilled_form(result, base_dir)
    if fields is not None:
        normalized = validate_verdict_fields(fields)
        for name in VERDICT_FIELD_NAMES:
            if name not in result:
                continue
            if not _same_line_value(name, normalized[name], result[name]):
                raise ContractError(
                    f'evidence.{name}={result[name]!r} 与首行 '
                    f'{normalized[name]!r} 不一致')
    return result


def canonical_value(value: Any) -> Any:
    """§6.1 规范 JSON：浮点按 12 位有效数字、递归处理容器。"""
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ContractError('spec 含非有限浮点')
        return format(value, '.12g')
    if isinstance(value, dict):
        return {str(key): canonical_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [canonical_value(item) for item in value]
    if isinstance(value, (str, int, bool)) or value is None:
        return value
    raise ContractError(f'spec 含不支持的类型：{type(value).__name__}')


def canonical_json(value: Any) -> str:
    return json.dumps(canonical_value(value), sort_keys=True,
                      separators=(',', ':'), ensure_ascii=False)


def canonical_spec_hash(spec: dict) -> str:
    """§6.1：公式两种登记入口先归一到同一摘要，再计算 ``spec_hash``。

    ``formula_id``+``formula_version`` 只是入口；入哈希前替换为登记表解析出的
    ``formula_digest``，并移除这两个入口键，保证两入口得到同一 ``spec_hash``。
    """
    body = spec
    signal = spec.get('signal_definition') if isinstance(spec, dict) else None
    transform = signal.get('transform_params') if isinstance(signal, dict) else None
    if (isinstance(signal, dict) and isinstance(transform, dict)
            and 'formula_id' in transform):
        try:
            entry = resolve_formula(transform)
        except FormulaRegistryError as exc:
            raise ContractError(f'spec: 公式登记解析失败：{exc}') from exc
        normalized = {key: value for key, value in transform.items()
                      if key not in ('formula_id', 'formula_version')}
        normalized['formula_digest'] = entry['formula_digest']
        body = {**spec, 'signal_definition': {**signal,
                                              'transform_params': normalized}}
    return hashlib.sha256(canonical_json(body).encode('utf-8')).hexdigest()


def build_preregistration(spec: dict, family_id: str,
                          batch_key: str) -> dict[str, Any]:
    """由 spec 生成 preregistration.json 骨架，并写入重算后的 spec_hash。"""
    if not isinstance(spec, dict):
        raise ContractError('preregistration: spec 必须是对象')
    missing = sorted(SPEC_REQUIRED - set(spec))
    if missing:
        raise ContractError(f'preregistration: spec 缺 14 个定义键：{missing}')
    if not isinstance(family_id, str) or not family_id.strip():
        raise ContractError('preregistration: family_id 必须非空')
    if not isinstance(batch_key, str) or not batch_key.strip():
        raise ContractError('preregistration: batch_key 必须非空')
    return {
        'family_id': family_id,
        'spec': spec,
        'spec_hash': canonical_spec_hash(spec),
        'batch_key': batch_key,
    }


def validate_preregistration(payload: dict[str, Any]) -> dict[str, Any]:
    missing = sorted(TOP_LEVEL_REQUIRED - set(payload))
    if missing:
        raise ContractError(f'preregistration 缺字段：{missing}')
    spec = payload['spec']
    if not isinstance(spec, dict):
        raise ContractError('preregistration: spec 必须是对象')
    spec_missing = sorted(SPEC_REQUIRED - set(spec))
    if spec_missing:
        raise ContractError(f'preregistration: spec 缺 14 个定义键：{spec_missing}')
    computed = canonical_spec_hash(spec)
    if str(payload['spec_hash']) != computed:
        raise ContractError(
            f'preregistration: spec_hash 声明 {payload["spec_hash"]} '
            f'与重算 {computed} 不一致')
    transform = (spec.get('signal_definition') or {}).get('transform_params')
    if isinstance(transform, dict) and 'formula_id' in transform:
        try:
            resolve_formula(transform)
        except FormulaRegistryError as exc:
            raise ContractError(f'preregistration: 公式登记解析失败：{exc}') from exc
    return {**payload, 'spec_hash': computed}


def evidence_json(payload: dict[str, Any]) -> str:
    """evidence 序列化：保留数值类型，按键排序保证字节稳定。"""
    return json.dumps(payload, sort_keys=True, separators=(',', ':'),
                      ensure_ascii=False)


def build_verdict_document(fields: dict[str, Any],
                           evidence: dict[str, Any], *,
                           base_dir=None) -> str:
    """生成 verdict.md：18 字段首行 + evidence 行，固定两行。"""
    normalized_fields = validate_verdict_fields(fields)
    normalized_evidence = validate_evidence(evidence, normalized_fields,
                                            base_dir=base_dir)
    return (render_verdict_line(normalized_fields) + '\n'
            + EVIDENCE_PREFIX + ' ' + evidence_json(normalized_evidence)
            + '\n')


def parse_verdict_document(text: str, *,
                           base_dir=None) -> tuple[dict[str, Any], dict[str, Any]]:
    lines = text.splitlines()
    if len(lines) < 2:
        raise ContractError('verdict.md 至少需要首行与 evidence 两行')
    fields = parse_verdict_line(lines[0])
    evidence = validate_evidence(parse_evidence_line(lines[1]), fields,
                                 base_dir=base_dir)
    return fields, evidence


def load_verdict_document(path: Path) -> tuple[dict[str, Any], dict[str, Any]]:
    try:
        text = Path(path).read_text(encoding='utf-8-sig')
    except OSError as exc:
        raise ContractError(f'{path}: 读取失败：{exc}') from exc
    return parse_verdict_document(text, base_dir=Path(path).parent)


def _shadow_target(target: Path) -> Path:
    resolved = target.resolve()
    try:
        resolved.relative_to(SHADOW_ROOT.resolve())
    except ValueError as exc:
        raise ShadowIsolationError(
            f'影子产物必须落在 {SHADOW_ROOT} 内：{target}') from exc
    if is_evidence_path(resolved):
        raise ShadowIsolationError(f'影子产物禁止写入 docs/evidence：{target}')
    return resolved


def _write_exact(target: Path, content: str) -> bool:
    """内容相同则幂等跳过；内容不同则拒绝覆盖。返回是否新建。"""
    encoded = content.encode('utf-8')
    if target.is_file():
        if target.read_bytes() == encoded:
            return False
        raise VerdictExistsError(
            f'目标已存在且内容不同，拒绝覆盖：{target}')
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(target.name + '.tmp')
    tmp.write_bytes(encoded)
    os.replace(tmp, target)
    return True


def unfilled_orders_ref_name(verdict_path) -> str:
    """外置明细文件名：``<verdict 目录>/<verdict 主名>_unfilled_orders.json``。"""
    return Path(verdict_path).stem + UNFILLED_ORDERS_SUFFIX


def write_unfilled_orders(verdict_path, orders, *,
                          inline: bool = False) -> dict[str, Any]:
    """写未成交单明细并返回可并入 evidence 的键。

    默认外置：明细写成与 verdict.md 同目录的 JSON，返回
    ``unfilled_orders_ref`` / ``unfilled_orders_count`` /
    ``unfilled_orders_sha256`` 三键；内联数组仅作历史兼容，必须显式
    ``inline=True`` 才返回 ``{'unfilled_orders': [...]}`` 且不落文件。

    内容按 ``sort_keys`` 缩进序列化后一次写入；同内容重复调用幂等跳过，
    内容不同拒绝覆盖既有明细文件（与 verdict.md 的不可覆盖口径一致）。
    """
    if not isinstance(orders, list) or not _is_json_value(orders):
        raise ContractError('unfilled_orders: 必须是有限 JSON 数组')
    if inline:
        return {'unfilled_orders': orders}
    target = Path(verdict_path).parent / unfilled_orders_ref_name(verdict_path)
    content = json.dumps(orders, ensure_ascii=False, sort_keys=True,
                         indent=2) + '\n'
    _write_exact(target, content)
    return {
        'unfilled_orders_ref': target.name,
        'unfilled_orders_count': len(orders),
        'unfilled_orders_sha256': hashlib.sha256(
            content.encode('utf-8')).hexdigest(),
    }


def write_verdict_document(path, fields: dict[str, Any],
                           evidence: dict[str, Any], *,
                           shadow: bool = False) -> bool:
    """写 verdict.md；返回 True 表示新建，False 表示内容一致幂等跳过。"""
    target = Path(path)
    normalized_fields = validate_verdict_fields(fields)
    if shadow:
        target = _shadow_target(target)
        family_id = normalized_fields['family_id']
        if not family_id.startswith(SHADOW_PREFIX):
            raise ContractError(
                f'影子 verdict 的 family_id 必须带 {SHADOW_PREFIX} 前缀')
    else:
        guard_no_evidence_write(target, normalized_fields)
    content = build_verdict_document(normalized_fields, evidence,
                                     base_dir=target.parent)
    return _write_exact(target, content)


def write_preregistration(path, payload: dict[str, Any], *,
                          shadow: bool = False) -> bool:
    """写 preregistration.json；影子模式加 shadow: 前缀并落 work/shadow。"""
    validated = validate_preregistration(payload)
    target = Path(path)
    document = dict(validated)
    if shadow:
        target = _shadow_target(target)
        document = mark_shadow(document)
        document.setdefault('family_prefix', SHADOW_PREFIX)
    else:
        guard_no_evidence_write(target, document)
    content = json.dumps(document, ensure_ascii=False, sort_keys=True,
                         indent=2) + '\n'
    return _write_exact(target, content)


def shadow_idempotency_key(security_code, trade_date, signal_version) -> str:
    """影子信号写入幂等键：证券代码 + 交易日 + 信号版本。"""
    code = str(security_code).strip()
    if not re.fullmatch(r'[0-9A-Za-z_.-]+', code):
        raise ContractError(f'证券代码非法：{security_code!r}')
    try:
        day = date.fromisoformat(str(trade_date).strip()).isoformat()
    except ValueError as exc:
        raise ContractError(f'交易日非法：{trade_date!r}') from exc
    version = str(signal_version).strip()
    if not re.fullmatch(FIELD_TEXT_PATTERN, version):
        raise ContractError(f'信号版本非法：{signal_version!r}')
    return f'{code}|{day}|{version}'


def is_nonstatistical(fields: dict[str, Any]) -> bool:
    return fields.get('verdict') == 'none' or fields.get('DSR') == NA


__all__ = [
    'BENCHMARK_FIXED',
    'BENCHMARK_REQUIRED',
    'ContractError',
    'EVIDENCE_FIELDS',
    'EVIDENCE_FIELD_NAMES',
    'EVIDENCE_KEYS_LEGACY',
    'EVIDENCE_PREFIX',
    'EXIT_RULES',
    'FORMULA_CANON_VERSION',
    'FORMULA_DIGEST_ALGORITHM',
    'HASH_EXCLUDED',
    'NA',
    'NONSTATISTICAL_STATES',
    'NW_LAG_RULE',
    'SEGMENT_SPLITS',
    'SHADOW_ROOT',
    'SPEC_REQUIRED',
    'SIGNAL_REQUIRED',
    'STATES',
    'STATISTICAL_PASS_STATES',
    'TOP_LEVEL_REQUIRED',
    'TRANSFORM_REQUIRED',
    'UNCOMPUTABLE_REASONS',
    'UNFILLED_ORDERS_EXTERNAL_KEYS',
    'UNFILLED_ORDERS_SUFFIX',
    'UNFREEZES',
    'VERDICTS',
    'VERDICT_FIELDS',
    'VERDICT_STATE',
    'VERDICT_FIELD_NAMES',
    'VERDICT_PREFIX',
    'VerdictExistsError',
    'build_preregistration',
    'build_verdict_document',
    'canonical_json',
    'canonical_spec_hash',
    'canonical_value',
    'evidence_json',
    'is_nonstatistical',
    'judgement_flags',
    'load_verdict_document',
    'parse_evidence_line',
    'parse_verdict_document',
    'parse_verdict_line',
    'read_unfilled_orders',
    'render_verdict_line',
    'shadow_idempotency_key',
    'unfilled_orders_path',
    'unfilled_orders_ref_name',
    'validate_evidence',
    'validate_preregistration',
    'validate_verdict_fields',
    'write_preregistration',
    'write_unfilled_orders',
    'write_verdict_document',
]
