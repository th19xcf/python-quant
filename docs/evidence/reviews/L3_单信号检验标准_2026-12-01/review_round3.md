# 第三轮复审：L3 标准阻塞清零核查

- 对象：L3 单信号检验标准 2026-11-30 稿（已归档为 `docs/回测验收阶梯_L3_单信号检验标准.md`）、`tools/l3_lineage_check.py`、`tests/test_l3_lineage_check.py`、`disposition.md`、`disposition_round2.md`。
- 方式：只读静态复核，未修改任何文件，未执行仓库脚本；按代码路径与测试内容判断，不以处置表声明为准。
- **结论：阻塞未清零，不能标「执行版」。** 第二轮 10 条未闭环中 B-02/B-03/B-06/B-08/B-10/B-11（主体）已闭环；B-07/B-09/B-14 仍受 V3 与 N_family 问题影响。N-1/N-2/N-4/N-6/N-7 已闭环；N-3/N-5 部分闭环。剩余阻塞 5 组，见第三节。

## 一、17 条逐条结论

| ID | 第三轮结论 | 依据 |
|---|---|---|
| B-02 | 已闭环 | `_validate_pass` 拒绝 K<30（`tools:326-327`）；`_validate_suspend` 对 K/K_seg<30 强制 `extend_K30_judge2`（`tools:351-353`）；`test_pass_rejects_k_below_30`、`test_suspend_short_k_requires_extend_k30` 覆盖。 |
| B-03 | 已闭环 | `T_eff` 统一为样本长度，`K=⌊T_eff/h⌋`（标准 L30/L78/L81）；`_parse_evidence` 与 `test_evidence_rejects_teff_dimension_mismatch`、`test_evidence_rejects_kseg_sum_mismatch` 覆盖。 |
| B-06 | 已闭环 | 标准 L88：任一 `K_seg<30` 即 V2 不可执行且不得 pass，按 §5 第 2 步挂起/淘汰；`_validate_pass` 拒绝短段（`tools:328-330`），`_short_segment` 进入 suspend 分支。 |
| B-07 | 部分闭环/新问题 | 空清单 `no_control` 已按设计放行；但 V3 首次 pass 的 `v3_n` 可小于清单条数（R-2），且引导期可无限期延续（R-3）。 |
| B-08 | 已闭环 | `TOP_LEVEL_REQUIRED`、`_validate_spec` 校验五自由度/名义/零分布/出口（`tools:524-555`）；hash 重算；`_lineage_conflict` 双向前缀检查（`tools:598`）。 |
| B-09 | 未闭环 | 族表已可追加，但 `n_trials` 取全局 `_max_n_seq`，不是 `N_family`（R-1）；append-only 不防协同回滚（R-4）。 |
| B-10 | 已闭环 | `_iter_paths` 改为 `root.rglob('verdict.md')`（`tools:211-212`）；`test_default_scan_includes_non_l3_directory` 覆盖非 L3_ 目录。 |
| B-11 | 部分闭环/新问题 | evidence 字段与 K/K_seg/p/veto/diag 校验已加；V3 的 `v3_n` 首次 pass 仍只查范围，不查等于条数（R-2）。 |
| B-12 | 已闭环（定义/字段） | `B≥500`、`batch_key`、`M_batch==批内预注册数` 已校验（`tools:377-385`、`test_pass_rejects_below_500_bootstrap` 等）；p 值本身仍为自报，工具不重算，属已知的表达边界。 |
| B-14 | 未闭环 | `N_family` 与 `N_L6` 已分开写，但工具用全局事件号充当 `n_trials`（R-1）；L6 known-gap 影响面不完整（R-5）。 |
| N-1 | 已闭环 | `T_eff` 唯一定义为长度，`K=⌊T_eff/h⌋`，工具校验四者关系。 |
| N-2 | 已闭环 | pass 拒绝 K<30。 |
| N-3 | 部分闭环 | 族表已追加 prereg/verdict/accepted 事件；但 `n_trials` 仍是全局号（R-1）。 |
| N-4 | 已闭环 | evidence 含 `K_seg`；V2 的 `K_seg<30` 走 §5 第 2 步，不再「未执行放行」。 |
| N-5 | 部分闭环 | 空清单 `no_control` 成为显式设计；但长期放行、时间前提、真实重算三处未闭合（R-3）。 |
| N-6 | 已闭环 | 默认扫描 `docs/evidence/**/verdict.md`。 |
| N-7 | 已闭环 | `--preregister` 校验 spec 字段与 hash 重算。 |

## 二、已确认修好的关键点

- B-04 成本：`½Σ|Δw|×16.5bp`，全仓 1.0→16.5bp，`ts_long_flat` 0↔1 为 0.5→8.25bp，出+进 16.5bp；标准 L147 与 RD-11 一致。
- B-02/B-06：`K_DSR<30` 或任一 `K_seg<30` 在 §5 第 2 步被短路，pass 同时拒绝 K<30 与短段；短样本分支可达（`T_eff<T_total`）。
- B-10：扫描根恢复为 `docs/evidence/**`，非 schema/读不到即报错。
- B-08：spec 字段、canonical hash、12/16 位双向碰撞检查均已落地。

## 三、剩余阻塞

### R-1 `n_trials` 取全局事件号，不是 `N_family`
- 位置：`tools/l3_lineage_check.py:311-312`（`_max_n_seq` 全表取最大）、`:861`（preregister `n_seq=_max_n_seq+1`）、`:621`（首判返回 prereg 的 `n_seq`）、`:651`（重判 `expected=_max_n_seq+1`）、`:748-750`；标准 L177/L188。
- 反例：族 A 已有 prereg n_seq=1、verdict n_seq=2；族 B 首次 prereg 得 n_seq=3。族 B 首判被要求 `n_trials=3`，而 `N_family=1`。按标准应写 1，工具拒绝；写 3 则 DSR 用 3，过度 deflate。
- 反例：族 A 首判 n_seq=2；另一族 prereg n_seq=3 后，族 A 重判期望 4，标准要求「比首判大 1」=3，工具拒绝 3。
- 测试缺口：全部测试只用单族（`_prereg` 固定 `n_seq=1`），没有两族交错用例，故 32 项测试无法挡住该反例。**阻塞。**

### R-2 V3 首次 pass 的 `v3_n` 可小于清单条数
- 位置：`tools:424-426`（`v3_n` 只查 `1..n_accepted`）、`:427-429`（仅 `judge_seq=2` 查等于）；标准 L45/L76/L89 要求 `v3_n` 等于条数。
- 反例：清单有 2 个已接受信号，新信号首判写 `v3=compared, v3_n=1`，只与其中 1 个比对；工具接受。标准要求逐一比对（`v3_n=2`）。
- 测试缺口：`test_nonempty_accepted_requires_compared` 只有 1 个已接受信号，未测 2 个时的 `v3_n=1`。**阻塞。**

### R-3 V3 引导条款三处未闭合
- 位置：标准 L9、L11-13、L89-90；`tools:402-420`、`:478-484`、`:633-642`。
- (a) **无限期**：空清单 → `no_control` 放行，没有截止日期、最大次数或「首个 L6 接受必须写入清单」的硬约束；只要不运行 `--accept-signal`，V3 永远不执行。
- (b) **时间前提未校验**：标准说「此前」的 `no_control` pass 才可重判；工具只看当前清单非空 + 存在 `judge_seq=2`，不比较首判 `at` 与首个 accepted `at`。可以事后补一个 `no_control` 首判，再补 `judge_seq=2`，伪装成引导期。`test_seq2_bootstrap_must_recompute_v3` 正是用「一开始就有 accepted 事件」的夹具，且只断言「重算 V3」错误不存在，未断言整体无错误，等于把该路径固化。
- (c) **未真正重算**：`v3=compared`、`v3_n`、`veto=none` 都是自报；`accepted_signals.json` 有 `holdings_series_path`/`ic_series_path`，但工具不读、不算 `|ρ|`。所谓「强制重算」只强制标记与计数，不强制相关性计算。**阻塞。**

### R-4 append-only 不防协同回滚，且可接受未通过信号的 lineage
- 位置：`tools:263-280`（`load_accepted` 只查 `high_watermark==len`）、`:440-454`（清单与 accepted 事件逐条对齐）、`:793-808`（`--accept-signal` 只查 prereg，不查 verdict/pass/L6）。
- 反例 1：同时从 `accepted_signals.json` 删除最后一条、并把 `high_watermark` 减 1，再从族表删除对应 accepted 事件；两文件计数、seq、lineage 全部对齐，`--check` 通过。无 hash 链、无外部单调计数器、无 git 校验，回滚不可见。
- 反例 2：某 lineage 只有 prereg、判决为 eliminate，仍可 `--accept-signal` 写入清单；V3 的对照集可被任意污染（加高相关信号使目标淘汰，或加不相关信号使目标通过）。
- 测试缺口：`test_manifest_cleared_or_shortened_is_error` 只改清单、不改族表；没有协同回滚用例，也没有「接受未通过 lineage」用例。**阻塞。**

### R-5 known-gap 记录不完整
- 位置：标准 L5-9、L187；disposition §五。
- L6：只写「L6 侧无机械校验」，未写「`--accept-signal` 不要求 L6 pass，所以 accepted 清单不是 L6 通过证明，V3 的对照集可被 L6 之前的/未通过的 lineage 污染」。影响面不完整。
- Bootstrap：只写「重判靠人工触发」，未写「空清单可无限期、时间前提未校验、ρ 未真正重算」。影响面不完整。
- 历史白名单：4 个文件的精确路径永久豁免；未写「复用/覆盖白名单路径同样被忽略」。影响面可补强。
- `--dir`：只写「仅测试、不做环境隔离」；未写「生产调用 `--check --dir <空目录>` 可使门禁空转」。影响面可补强。
- 另有第五个未记录的 known-gap：append-only 不是防篡改，协同回滚不可见（R-4）。**阻塞（记录诚实性）。**

## 四、处置表质量

- `disposition_round2.md` 逐条写清了代码落点，比第一轮更实；B-02/B-03/B-06/B-08/B-10 的声明与代码一致。
- 但「全部闭环」仍是过度声明：R-1/R-2/R-3/R-4/R-5 五组没有对应处置。
- 测试数量增加到 32 项，但关键反例没有用例：两族交错、2 个已接受信号的 `v3_n=1`、协同回滚、接受未通过 lineage、`no_control` 首判晚于 accepted 事件。`test_seq2_bootstrap_must_recompute_v3` 只断言单个错误字符串不存在，不构成整体有效性测试。
- 工具仍是「自报 + 一致性检查」：`p_empirical`、`|ρ|`、`v3=compared` 的真实计算不在工具内；标准应把它写成 known-gap，或补算。

## 五、结论

**阻塞未清零，不能标「执行版」。** 剩余阻塞 5 组：R-1 `n_trials` 全局号；R-2 V3 首判 `v3_n` 子集；R-3 V3 引导期无限期/时间前提/未真正重算；R-4 append-only 协同回滚与接受未通过 lineage；R-5 known-gap 影响面不完整。修完并补对应反例测试后，才可进入下一轮清零核查。
