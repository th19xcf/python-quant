# L3 实现待办（工具侧问题清单）

- 对应复审：`review_round3.md`（R-1～R-5）。
- **范围声明：本轮只改验收标准文档，不碰工具、测试、配置和族表。** 本文件只记录现状与风险，逐条标注「不在本轮范围」；上一轮已落在工作区的工具/测试改动保持现状，本轮不修改、不评价、不纳入本轮提交。
- **处置声明撤回**：`disposition.md` 中「全部闭环」的结论不成立，已撤回。标准文档保持 **DRAFT**，不宣称工具侧已闭环。
- 下列「工具现状」指**当前工作区版本**（`tools/l3_lineage_check.py`、`tests/test_l3_lineage_check.py`），不是已提交版本；工作区改动未提交。

---

## 一、R-1～R-5 总表

| ID | 文档口径已写准 | 工具现状（工作区） | 剩余风险 | 本轮处理 |
|---|---|---|---|---|
| R-1 `n_trials` 族内计数 | 是：§0.3/§4.6/§8 明确 `N_family` 按本族事件序列计，族 A 不推高族 B | 已改为按 `family_id` 过滤的 `_max_n_seq`；有 `test_ntrials_scoped_per_family` | 已提交版本仍是全局事件号；工作区改动未提交 | 不动工具 |
| R-2 `v3_n` 等于清单条数 | 是：§1.3/§4.6/§8 明确首判与重判都必须等于当前条数，不做范围校验 | 已改为精确相等；有 `test_v3_n_must_equal_accepted_count` | 已提交版本仍只查范围；工作区改动未提交 | 不动工具 |
| R-3 引导期前提与次数上限 | 是：§1.3/§5 明确 `judged_at` 严格早于首个 accepted 事件、事后补首判无效、重判上限 1 次 | 已加 `judged_at` 比较与 `MAX_PER_LINEAGE=2`；有 `test_no_control_after_first_accepted_is_error`、`test_third_verdict_rejected` | 日期为自报；空清单无截止日期；第三次是校验报错，不自动写「淘汰」判决 | 不动工具 |
| R-4 链式防回滚 / 只接受 pass | 是：§4.7/§8 明确 `prev_hash` 链、只接受最新判决 pass | 已加 `prev_hash` 链与 accept-only-pass；有 `test_cooperative_rollback_breaks_chain`、`test_accept_rejects_non_pass_lineage` | 尾部截断、整链重算、无外部锚点仍不可见 | 不动工具 |
| R-5 known-gap 影响面 | 是：标准文首已列 5 条影响面 | 工具不覆盖这些缺口 | 缺 L6 工具、|ρ| 不重算等仍为真实缺口 | 不动工具 |

---

## 二、逐条现状与风险

### R-1 `n_trials` 必须取族内计数（不在本轮范围）

- **文档口径**：`N_family` 只累计本 `family_id` 的试验；族 B 首判时即使族 A 已有两个事件，`n_trials` 也必须写 1，不得写 3。重判在本族首判基础上 +1。
- **工具现状（工作区）**：`_max_n_seq(events, family_id)` 按族过滤；`verdict_status` 的首判返回本族预注册 `n_seq`，重判返回本族最大值 +1；`--preregister` 的 `n_seq` 也按族计。
- **风险**：已提交版本仍用全局事件号，若直接按已提交工具出判，族 B 会被要求 `n_trials=3`，DSR 过度 deflate；写入 1 又会被工具拒绝。工作区修复未提交，评审只能看到工作区状态。
- **后续**：另行提交工具/测试改动并补一次 `--check` 回归；本轮不处理。

### R-2 `v3_n` 必须等于清单条数（不在本轮范围）

- **文档口径**：所有 `v3=compared`（含 `judge_seq=1`）的 `v3_n` 必须等于当前 `accepted_signals.json` 条数；只比对子集（清单 2 条、`v3_n=1`）不得 pass。
- **工具现状（工作区）**：`validate` 对所有 `compared` 直接比对 `v3_n == len(accepted_signals)`；有 `test_v3_n_must_equal_accepted_count`（清单 2 条、`v3_n=1` 被拒）。
- **风险**：已提交版本只查 `v3_n>=1`，可只与 1 条比对就放行；V3 对照集被缩小。
- **后续**：同 R-1，另行提交；本轮不处理。

### R-3 引导期前提与次数上限（不在本轮范围）

- **文档口径**：
  1. `no_control` 只在**清单为空**且 `judged_at` **严格早于**首个 `accepted` 事件时成立；
  2. 清单非空后补的 `no_control` 首判无效（事后补首判不算）；
  3. 同一 lineage 用 `no_control` 通过后，只允许**一次** `judge_seq=2` 重判；第三次及以后按淘汰处理。
- **工具现状（工作区）**：已比较 `judged_at` 与首个 accepted 事件 `at`；`MAX_PER_LINEAGE=2`，第三次 verdict 直接报「超过上限」；有 `test_no_control_after_first_accepted_is_error`、`test_third_verdict_rejected`。
- **剩余风险**：
  - `judged_at`、`accepted.at` 均为**自报**，工具只比较声明字符串，不验证真实判定时间；
  - 空清单仍可**无限期**存在（无截止日期、无「首个 L6 接受必须写入清单」硬约束）；
  - 第三次「淘汰」目前表现为校验错误（拒绝写入），不是自动落一条 `verdict=eliminate`；语义上等价，但留痕方式不同。
- **后续**：若要机械闭环，需要外部时间戳/提交时间或 CI 记录；本轮只把前提写进文档。

### R-4 事件流链式防回滚与只接受 pass（不在本轮范围）

- **文档口径**：族表事件以 `prev_hash` 串链；中间删条/回滚导致断链即报错；`--accept-signal` 只接受最新判决为 `pass` 的 lineage。
- **工具现状（工作区）**：`load_families` 校验 `prev_hash` 链；`_append_event` 写入链；`_run_accept` 取最新 `judge_seq`，非 `pass` 退出 2；有 `test_cooperative_rollback_breaks_chain`、`test_accept_rejects_non_pass_lineage`。
- **剩余风险**：
  - **尾部截断 + 同步改清单**：同时删除最后一条 accepted 事件、清单末条并把 `high_watermark` 减 1，链仍然自洽；
  - **整链重算**：攻击者可重算全部 `prev_hash`；
  - 无外部单调计数器、签名、git 提交校验或第三方时间锚。
- **结论**：`prev_hash` 只提高中间删条成本，**不等于防篡改**；该条不能宣称机械闭环。

### R-5 known-gap 影响面（文档已补，工具未覆盖）

标准文首已列 5 条，影响面如下：

1. **L6 无 verdict schema / 工具**：`N_L6`、`n_trials_l6` 只有文档声明；`--accept-signal` 只要求 L3 `pass`，**不要求 L6 通过**。因此 accepted 清单不是 L6 通过证明，L6 前/未通过的 lineage 可污染 V3 对照集（加高相关信号使目标淘汰，或加不相关信号使目标通过）。
2. **历史白名单**：4 个 2026-12-01 前 verdict 按**精确路径**永久豁免；复用/覆盖同名路径同样被忽略。
3. **`--dir` 可空转**：生产调用 `--check --dir <空目录>` 可让门禁扫 0 条并退出 0；工具不做运行环境隔离。
4. **引导期残余**：空清单可长期放行；`judged_at`/`accepted.at` 自报；`|ρ|` 不重算（见下）。
5. **append-only 非防篡改**：`prev_hash` 链只发现中间断链，尾部截断与整链重算不可见。

---

## 三、关于「工具不重算 |ρ|」的明确结论

- **当前数据结构读不到候选信号的两条相关序列**：verdict 首行与 evidence 行只有 `lineage_id`、`v3`、`v3_n`、`veto` 等字段，**没有候选信号的 IC 序列路径或持仓序列路径**；`accepted_signals.json` 虽有已接受信号的 `ic_series_path`/`holdings_series_path`，但缺少候选侧路径，无法配对计算。
- 因此**本轮不实现**「读两条序列算相关系数并比对」；按用户口径明写为 known-gap：
  - 工具只保证 **`v3=compared`、`v3_n` 与清单条数、`veto` 字段自洽**；
  - **相关性数值的真实性（是否真的逐一算过、是否 ≤0.7）依赖评审复核**，不由工具保证。
- 若后续要机械闭环，需要先在 verdict/evidence 中增加候选序列路径（或哈希）并定义序列对齐口径，再实现读取与计算；这属于新口径，需走 registry，且不在本轮范围。

---

## 四、建议的后续顺序（均不在本轮范围）

1. 提交工作区已有的工具/测试改动（R-1～R-4 的代码与反例测试），并跑一次全量 `--check`。
2. 为 R-3 增加「空清单截止日期」或「首个 L6 接受必须写入清单」的硬约束；评估是否需要外部时间戳。
3. 为 R-4 增加外部锚点（签名、单调计数器或 CI/git 校验），否则保持「非防篡改」的 known-gap 表述。
4. 单独立项 L6 verdict schema 与工具；在此之前，accepted 清单不得作为 L6 通过证明。
5. 如决定重算 `|ρ|`，先在 verdict 中补候选序列路径与对齐口径，再实现工具。
6. 补 registry 条目 `MC-2026-12-01-L3-ROUND3-FIX`（配置改动，本轮未做）。
