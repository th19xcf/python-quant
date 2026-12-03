# 处置记录：L3「单信号 / 单因子检验」验收标准（两轮）

- 被评审对象：L3 单信号检验标准 2026-11-30 稿（已归档为 `docs/回测验收阶梯_L3_单信号检验标准.md`）、`tools/l3_lineage_check.py`、`tests/test_l3_lineage_check.py`、`config/l3_families.json`、`config/accepted_signals.json`。
- 第 1 轮评审：`review.md`（版本提交 `3994a5f`，处置版本提交 `dc86c11`）。
- 第 2 轮复审：`review_round2.md`（结论：15 条中 5 条闭环、10 条未闭环/部分闭环，另 7 条新阻塞）。
- 第 3 轮补充：V3 引导条款（空清单死锁），见本文件第七节。
- 本记录用于**撤回上一版「15 条全部修」「族表 append-only 并校验 n_trials」的过度声明**，按复审逐条写真实状态。标准文档仍为「修订草稿（DRAFT）」。
- 阈值未动：0.85 / 0.80 / 0.95 / 0.05；所有修改均为构造/口径/校验调整。
- 变更登记：`MC-2026-12-01-L3-REVIEW-ROUND2-FIX`（承接 `MC-2026-12-01-L3-DRAFT-REVIEW-FIX`）。

---

## 一、15 条阻塞的真实状态

| ID | 第 1 轮复审结论 | 第 2 轮处置 | 闭环证据（测试 / 条款） |
|---|---|---|---|
| B-01 | 已闭环 | 保持 §0.3/§5 两序列调用 | 文档条款，无工具可测；复审已判闭环 |
| B-02 | 未闭环（pass 不校验 K≥30） | pass 增加 `K≥30`；K/K_seg<30 统一走 §5 第 2 步 | `test_pass_rejects_k_below_30`、`test_suspend_short_k_requires_extend_k30` |
| B-03 | 未闭环（`T_eff` 量纲冲突） | `T_eff` 统一为有效样本**长度**（单位同 h），`K=⌊T_eff/h⌋`、`ΣK_seg=K`，工具强制校验 | `test_evidence_rejects_teff_dimension_mismatch`、`test_evidence_rejects_kseg_sum_mismatch` |
| B-04 | 已闭环 | 保持 `½Σ|Δw| × 16.5bp 往返` | 复审数学核验已判闭环；无代码行为可测 |
| B-05 | 已闭环 | 保持单一 ETF + 后复权 open + 同标的基准 | 文档条款；复审已判闭环 |
| B-06 | 未闭环（`K_seg` 不在 evidence） | evidence 增加三段 `K_seg`；任一 `<30` 阻断 pass 并按 `extend_K30_judge2` 挂起 | `test_pass_rejects_short_segment`、`test_suspend_short_k_requires_extend_k30` |
| B-07 | 未闭环（空清单可 pass） | 空 `accepted_signals.json` 直接阻断 pass | `test_pass_rejects_empty_accepted` |
| B-08 | 未闭环（stub spec 可注册） | `--preregister` 校验五自由度/nominal/零分布/出口规则/batch_key，stub 退出 1 | `test_preregister_rejects_stub_spec`、`test_preregister_hash_mismatch` |
| B-09 | 未闭环（族表空、只读、N 冲突） | 族表改 append-only 事件流；`--preregister` 追加 preregister、`--verdict` 追加 verdict；`n_trials` 取事件 N，重判 N+1 | `test_preregister_writes_family_ledger`、`test_empty_family_table_rejects_verdict`、`test_cli_verdict_seq2_requires_ntrials_two`、`test_family_ntrials_mismatch` |
| B-10 | 改了但引入新问题（扫描缩到 L3_*） | 默认扫描 `docs/evidence/**/verdict.md`；仅 4 个历史文件白名单，非 L3_ 目录不逃逸 | `test_default_scan_includes_non_l3_directory` |
| B-11 | 未闭环（缺 K_seg/B/batch_key） | evidence 必填 `K/T_eff/h/K_seg/B/batch_key/M_batch`；pass 校验 K、K_seg、B、p、veto、diag | `test_pass_rejects_k_below_30`、`test_pass_rejects_short_segment`、`test_pass_rejects_below_500_bootstrap` |
| B-12 | 未闭环（M 与批未校验） | `B≥500`、`batch_key` 入 evidence 与族表、`M_batch` 等于该批预注册数 | `test_pass_rejects_batch_key_mismatch`、`test_m_batch_must_equal_batch_count`、`test_pass_rejects_below_500_bootstrap` |
| B-13 | 已闭环 | 保持 `extend_data` 须 data_end/K/K_seg 严格增加 | `test_seq2_requires_new_data` |
| B-14 | 未闭环（L6 无 schema/工具） | **仍为 known-gap**：L3 侧记录 `N_family`；L6 的 `n_trials_l6` 无机械校验 | 无可执行测试；见文首 known-gap 第 1 条 |
| B-15 | 已闭环 | 保持后复权/全收益口径 | 文档条款；复审已判闭环 |

**结论**：第 2 轮后，B-01～B-13、B-15 共 14 条有机械或文档闭环证据；**B-14 的 L6 侧仍为 known-gap**，不宣称闭环。

---

## 二、7 条新阻塞

| ID | 处置 | 闭环证据 |
|---|---|---|
| N-1 `T_eff` 两种量纲 | 采纳：统一为有效样本长度；`K=⌊T_eff/h⌋`；D9、§4.5、RD-11 同步 | `test_evidence_rejects_teff_dimension_mismatch` |
| N-2 pass 不校验 K≥30 | 采纳：pass 增加 `K≥30` | `test_pass_rejects_k_below_30` |
| N-3 族表空/只读、N 与重判冲突 | 采纳：族表事件流可写；`n_trials` 取判决事件；重判计入 N（首判+1）；空族表拒绝首判 | `test_preregister_writes_family_ledger`、`test_empty_family_table_rejects_verdict`、`test_cli_verdict_seq2_requires_ntrials_two` |
| N-4 V2 `K_seg` 不在 evidence | 采纳：evidence 增加三段 `K_seg`；任一 `<30` 阻断 pass | `test_pass_rejects_short_segment` |
| N-5 空 accepted 不阻断 pass | 采纳：空清单报错式阻断 pass | `test_pass_rejects_empty_accepted` |
| N-6 扫描范围缩到 `L3_*` | 采纳：恢复 `docs/evidence/**/verdict.md`，4 个历史文件显式白名单 | `test_default_scan_includes_non_l3_directory` |
| N-7 stub spec 可注册 | 采纳：`--preregister` 校验完整 spec 与 batch_key | `test_preregister_rejects_stub_spec`、`test_preregister_hash_mismatch` |

---

## 三、建议处置（第 2 轮）

| ID | 处置 | 说明 |
|---|---|---|
| N-8 16 位碰撞检查单向 | 采纳 | `_lineage_conflict` 双向前缀检查；`test_lineage_collision_check_is_bidirectional` |
| N-9 K<30 的 suspend 未强制 `extend_K30_judge2` | 采纳 | `test_suspend_short_k_requires_extend_k30` |
| N-10 eliminate/suspend 状态机不一致 | 采纳 | judge_seq=1 的 0.80–0.85 区间淘汰报错；`test_eliminate_in_suspend_band_is_error` |
| N-11 RD-11 漏 `diag_missing=0` | 采纳 | RD-11 与 §8、工具同步 |
| N-12 仓位约束无判别力 / `--dir` 未限制 | 部分采纳 | 文档已写明平均/最大仓位是定义性约束，只有残余 \|β\| 有判别力；`--dir` 保留为测试夹具，known-gap 第 3 条明示生产默认路径固定 |
| N-13 测试未覆盖闭环条件 | 采纳 | 新增 K<30、空 accepted、空族表、非 L3 扫描、K_seg、B/batch_key、完整 spec、N+1 用例；删除两条固化错误行为的用例 |
| N-14 disposition/registry 过度声明 | 采纳 | 本文件与 registry 条目已按 5/10 与第 2 轮真实状态改写 |

第 1 轮 14 条建议（S-01～S-14）的处置保持：13 条采纳、S-09 部分采纳（`--dir` 仅测试夹具）。第 2 轮 N-12 进一步明确其生产限制。

---

## 四、测试与命令输出摘要

- `python -m pytest tests/test_l3_lineage_check.py -q` → **32 passed**（覆盖：K<30 pass 拒绝、空清单 no_control pass、清单清空/缩短报错、引导期重判必须 compared、空族表、非 L3 默认扫描、K_seg、B/batch_key、T_eff 量纲、重判 N+1、stub spec 拒绝、碰撞双向）。
- `python -m ruff check tools/l3_lineage_check.py tests/test_l3_lineage_check.py` → **All checks passed!**
- `python tools/l3_lineage_check.py --check` → **OK：0 条 verdict，0 个 lineage，0 条族表事件**，退出 0（4 个历史文件白名单）。
- `python tools/methodology_change_check.py --check --strict` → **自检通过**（16 条，含 `MC-2026-12-01-L3-REVIEW-ROUND2-FIX`）。

关键用例名：
`test_pass_rejects_k_below_30`、`test_pass_rejects_short_segment`、`test_empty_accepted_allows_pass_with_no_control`、`test_nonempty_accepted_requires_compared`、`test_manifest_cleared_or_shortened_is_error`、`test_seq2_bootstrap_must_recompute_v3`、`test_accept_signal_appends_manifest_and_event`、`test_empty_family_table_rejects_verdict`、`test_preregister_writes_family_ledger`、`test_default_scan_includes_non_l3_directory`、`test_evidence_rejects_teff_dimension_mismatch`、`test_evidence_rejects_kseg_sum_mismatch`、`test_pass_rejects_below_500_bootstrap`、`test_pass_rejects_batch_key_mismatch`、`test_m_batch_must_equal_batch_count`、`test_cli_verdict_seq2_requires_ntrials_two`、`test_preregister_rejects_stub_spec`、`test_suspend_short_k_requires_extend_k30`、`test_eliminate_in_suspend_band_is_error`、`test_seq2_requires_new_data`。

---

## 五、known-gap（本轮仍不能机械闭环）

1. **L6 无 verdict schema/工具**：`N_L6`、`n_trials_l6` 只在 L3 文档声明，仓库没有 L6 解析器；B-14 的 L6 侧不闭环。原因：L6 验收标准与工具不在本文件范围，需单独立项。
2. **历史 verdict 白名单**：`docs/evidence/**/verdict.md` 中 4 个 2026-12-01 前文件不是 lineage schema，由工具显式白名单豁免；白名单外新文件必须合规。原因：改写历史判决违反不追溯规则。
3. **`--dir` 仅测试夹具**：工具不做运行环境隔离，生产 `--check` 默认扫描固定为 `docs/evidence/**/verdict.md`；测试可指向临时目录。

## 六、V3 引导条款（第 3 轮）

- **空清单不再阻断 pass**：`accepted_signals.json` 为空时 V3 记「无对照信号」，verdict 首行 `v3=no_control`、evidence `v3_n=0`，视为无相关性违规并放行；`config/accepted_signals.json` 当前为空，可直接出首个 pass。
- **清单 append-only**：`signals` 每条带连续 `seq`，`high_watermark` 等于条数，并与族表 `accepted` 事件逐条对齐；`--accept-signal` 追加首个/新增信号，清空或缩短由工具报错。
- **引导期重判**：清单由空变非空后，此前 `v3=no_control` 的 pass 允许一次 `judge_seq=2`；必须 `v3=compared` 且 `v3_n` 等于现有条数，不得沿用无对照结论；重判仍计入 N。
- **测试**：`test_empty_accepted_allows_pass_with_no_control`（空清单 pass 带标记）、`test_nonempty_accepted_requires_compared`（非空清单不得 no_control）、`test_manifest_cleared_or_shortened_is_error`（清空/缩短报错）、`test_seq2_bootstrap_must_recompute_v3`（引导期重判必须 compared）、`test_accept_signal_appends_manifest_and_event`（首信号写入清单与族表）。

## 七、复审状态

- 本记录不构成复审结论；标准保持「修订草稿（DRAFT）」。需独立复审确认上述 14 条有证据闭环、B-14 的 known-gap 被接受后，才可重新评估「执行版」。
