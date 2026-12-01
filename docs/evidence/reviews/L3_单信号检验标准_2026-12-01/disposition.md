# 处置记录：L3「单信号 / 单因子检验」验收标准

- 被评审对象：`docs/回测验收阶梯_L3_单信号检验标准_2026-11-30.md` 与 `tools/l3_lineage_check.py`、`tests/test_l3_lineage_check.py`。
- 被评审版本：提交 `3994a5f`（文内标识「2026-12-01 方案 A 定稿」；变更登记 `MC-2026-12-01-L3-EXEC-FREEZE-B1B3C1C3M1M3`）。
- 评审清单：同目录 `review.md`（阻塞 15 条、建议 14 条）。
- 处置结论：**15 条阻塞全部修**；14 条建议中 **13 条采纳、1 条部分采纳（S-09）**。标准文档已降为「修订草稿（DRAFT）」，按 RD-12 在阻塞闭环并复审前不标「执行版」；本版变更登记 `MC-2026-12-01-L3-DRAFT-REVIEW-FIX`。
- 阈值未动：0.85 / 0.80 / 0.95 / 0.05 全部保持不变；所有修改均为构造或口径调整。
- 不追溯：旧 verdict 不改判（510880 PB 五年分位择时、拐点 2 日信号维持淘汰）；PB 历史三次试验仍计入 N。

---

## 一、阻塞（15 条，全部采纳）

| 编号 | 处置 | 依据 |
|---|---|---|
| B-01 | 采纳。§0.3、§1.1、§5 写死 `excess_deflated_sharpe(策略净收益序列, 基准收益序列, n_trials=N_family)`，两序列同键同频同去重窗口，并禁止把净超额同时传给两个参数。 | 函数实现 `benchmark_eval.py:122-133` 要求两个等长序列并在内部 `y−b`；原写法缺参或退化为 0/NaN，主判据不可产出。 |
| B-02 | 采纳。§4.5 区分 `T_total`（预注册可行性 `h≤⌊T_total/30⌋`）与 `T_eff`（判决 `K_DSR=⌊T_eff/h⌋`）；h 不满足改为「退回预注册、不产生 verdict」；`K_DSR<30` 统一按 §5 第 2 步挂起/淘汰；D2/D9 分别命名 `K_ICIR` / `K_DSR`。 | 同一 T 会使 K<30 分支不可达；两个 T 不写清则 K 由未定义口径决定；原「h 不满足直接淘汰」与 RD-6「Independent window<30 只能挂起」相反。 |
| B-03 | 采纳。§0.1、§0.3、D9 写死 DSR 只喂去重后的 K 个不重叠 h 期净超额（每窗一个观测，n=K），重叠收益不得进；verdict evidence 记录 `K`、`T_eff` 与喂入频率。 | 重叠 h 期收益使 n≈T 而非 K=T/h，`sqrt(n−1)` 放大显著性，0.85 被变相放松；与 RD-6 去重不重叠窗口冲突。 |
| B-04 | 采纳。§4.5、§6.2 写死 `turnover=½Σ|w_drift−w_target|` 配 **16.5bp 往返费率**；全仓换手一次 `turnover=1.0` 收满 16.5bp；`ts_long_flat` 单次 0↔1 为 0.5→8.25bp，一次完整往返（出+进）合计 16.5bp；25bp 仅敏感性。 | 原「½Σ × 单边 8.25bp」把全仓换手只收 8.25bp，成本低估一半、净超额与 DSR 高估；按用户明确要求配对到 16.5bp 往返。 |
| B-05 | 采纳。§3、§4.5 写死 `ts_long_flat` 用单一 ETF 代码及其 PIT 日线**后复权 open**（指数全收益无 PIT 开盘价，不得充当成交价），ETF 往返 bp 入 hash，净超额基准为同一 ETF 的 T+1 开盘 buy-and-hold 全收益。 | 原写法标的、成交价、成本、基准均不唯一，收益/成本/hash 不可复现；与 §0.1 T+1 开盘成交冲突。 |
| B-06 | 采纳。V2 改为用与 D5 相同的 ≥300 只样本，要求该段 `K_seg≥30`、方向相反、`|IC|≥0.02` 且 >2×NW 标准误；`K_seg<30` 或期数不足记「未执行」；§6.2 删除「为正」的现役表述。 | 原 V2 的样本口径（100/300）与「为正」存在三套说法，段级 K<30 无 §5 入口，可用样本选择把淘汰变成不触发。 |
| B-07 | 采纳。新增 `config/accepted_signals.json`（字段 lineage_id、name、signal_definition、holdings_series_path、ic_series_path、accepted_date）；D7/V3 固定读该清单，空清单或不可读记「未执行」，不得记通过；工具 `validate_accepted` 校验字段。 | 原「已接受信号」清单在全仓库不存在，V3 硬否决不可执行；空清单等于 V3 不存在。 |
| B-08 | 采纳。§4.6 写死 canonical JSON（`sort_keys=True, separators=(',',':'), ensure_ascii=False`，浮点 `format(x,'.12g')`）；工具从 `spec` 重算 sha256 并与声明值比对；`lineage_id` 12/16 位规则一致实现；校验 parent 存在、非自指、`judge_seq=2` 与 1 同 parent。 | 原工具只读声明字符串、从不重算，可写 `000000000000` 或改浮点写法换身份；碰撞迁 16 位后仍取前 12 位会放行重复。 |
| B-09 | 采纳。新增 append-only 族表 `config/l3_families.json`（family_id、lineage_id、n_seq、spec_hash、prereg_at、status）；`--verdict` 校验 `n_trials` 等于该 family 条数；失败/放弃试验也登记；`--preregister` 输出下一个 n_seq。 | 原 schema 无 family 字段，`n_trials` 自报无审计；换自由度即新 lineage 可重报 N=1，失败试验不留痕。 |
| B-10 | 采纳。§8 与工具：默认只扫 `docs/evidence/L3_*/verdict.md`；该范围内除白名单历史文件 `docs/evidence/L3_单信号检验_20261130/verdict.md` 外，首行不合 schema 或读不到即退出码 1；不再静默跳过。 | 原 `parse_verdict` 返回 None 后直接跳过，任一 verdict 加一行标题即可逃过 lineage 校验，规则变「自愿遵守」。 |
| B-11 | 采纳。verdict 首行保留身份字段，第二行固定 `evidence: {"K","T_eff","p_empirical","M_batch","veto","diag_missing","nw_lag"}`；工具校验 pass 须 `DSR≥0.85`、`p≤0.05`、`veto=none`、`diag_missing=0`，suspend 须合法 unfreeze，eliminate 与证据不矛盾。 | 原首行缺 K、p、M_batch、veto、诊断缺失数，pass/suspend 无法区分真通过与漏项，判决无可核对证据链。 |
| B-12 | 采纳。§2 写死重抽样对象=名义组合净超额序列（与 DSR 同序列、同 K 窗）；每次重抽样重算全部 `M_batch` 个候选同一统计量取最大；`p_empirical=(1+#{max_null≥obs})/(B+1)`，`B≥500`；固定 `batch_key`、不得事后拆分，所有候选共用抽样。 | 原写法暗示重抽样 IC 序列、p 公式与批边界未定，M_batch 可取 1 或拆批规避批内选择校正。 |
| B-13 | 采纳。§5、§8 与工具：`K_DSR<30` 挂起固定 `extend_K30_judge2`；其余挂起必须 `extend_data`，重判时 `data_end` 严格大于首判或 `K_DSR` 严格增加；只重判一次。 | 原解冻只要求 unfreeze 非 none，可写 `rerun_same_data` 用同一批数据免费复看，抬高通过率。 |
| B-14 | 采纳。§0.3、§4.6、§5 分开记录 `N_family`（单信号族累计）与 `N_L6`（组合层候选数）；L3 verdict 记 `n_trials=N_family`，L6 verdict 另记 `n_trials_l6`。 | 原 L3 用 N_family、L6 用 N，二者关系未定义，终审 0.95 的分母不可确定。 |
| B-15 | 采纳。§0.1、§0.2、§4.1 写死个股与 ETF 一律用后复权/全收益 open（分红再投资），基准为同口径 PIT 指数全收益；复权因子来源入 hash。 | 原 open 未说明复权口径，个股原始价对全收益基准会系统性压低超额，影响 DSR 符号与大小。 |

---

## 二、建议（14 条，13 条采纳 + 1 条部分采纳）

| 编号 | 处置 | 依据 |
|---|---|---|
| S-01 | 采纳。§0.3、§1.1 明确 `n_trials=1` 禁令只针对「另设一套 nominal DSR」，`N_family=1` 合法。 | 消除首个试验与禁令的字面冲突。 |
| S-02 | 采纳。V1 只用于「预注册已写方向但结果后翻转」；§4.7 预注册缺方向→退回，不产生 verdict。 | 同一致命缺陷不再有两种处置，避免产生本不该存在的淘汰记录。 |
| S-03 | 采纳。D6 明确为诊断性扫描（h=1..6 内按 h 步长非重叠取样），不改变注册 h；h*>6 记「>6（不可估）」并给建议频率依据。 | 消除「h 先验写死」与扫描的冲突，并使步长与开区间可复现。 |
| S-04 | 采纳。D1 改为用 §4.5 同一成本口径：`c_eff=平均 turnover×16.5bp`，`IC_be=c_eff/b`；b 的区间用与 §2 同块长的 block bootstrap。 | breakeven 与 DSR 净超额使用同一成本口径，区间可复现。 |
| S-05 | 采纳。§4.1 新股上市天数下限固定 60 个交易日，不允许覆盖；若改视为新试验并改变 hash。 | 删除「默认/可覆盖」双口径。 |
| S-06 | 采纳。D8 定义为「最长连续可用段（每期 ≥100 只）及起止日期」，并报 ≥100 只期数占比。 | 原「连续可用区间」未定义，诊断不可复现。 |
| S-07 | 采纳。§3 给出判定规则：残余 `|β|≤0.10`、平均仓位∈[0,1]、最大仓位≤1.0 为「充分」，否则记「不充分」，仅诊断、不进入 §5。 | 「充分」原先无阈值，无法机械执行。 |
| S-08 | 采纳。§7 明确 PB 再进必须改动至少一个自由度以产生新 lineage，不允许同 hash 重开，N 在原有计数上继续累加。 | 与 `--preregister` 拒绝规则自洽，消除「同 hash 新 lineage」的矛盾。 |
| S-09 | **部分采纳**。工具已改为：`spec_hash` 必须 64 位十六进制并重算比对；`n_trials≥1`；`DSR∈[0,1]`；`data_end` 必须合法日期；候选拒绝（2）与既有记录错误（1）分开退出码。**保留 `--dir` 但仅用于测试夹具**：生产默认扫描根固定为 `docs/evidence/L3_*/verdict.md`，不使用 `--dir`。 | 除 `--dir` 外全部采纳；`--dir` 保留是因为测试需在临时目录构造夹具，生产路径不传该参数，门禁默认目录不可被普通调用改写。 |
| S-10 | 采纳。§1.1 删除「经验分位 / 取更严者」，改为「DSR≥0.85 与 p≤0.05 任一不满足即不通过」。 | 两量纲不同不可比较，且与 §5 出口对齐。 |
| S-11 | 采纳。§4.2 删「如」，唯一规则 `lag=floor(4·(T_eff/100)^(2/9))`，lag 记入 evidence 行。 | V2 的 2σ 与 D2 的 t 依赖 lag，必须唯一。 |
| S-12 | 采纳。§0.1 明确 h 单位由信号定义写死（交易日或调仓周期），非交易日顺延至下一个交易日。 | 避免 `T+1+h` 落在非交易日导致收益窗口错位。 |
| S-13 | 采纳。§5 增加第 3 步：DSR / p_empirical 不可估（NaN 或口径失败）→ 淘汰（不可估），`veto=uncomputable`。 | 原 NaN 比较全为假会落到挂起，把「算不出来」变成一次重判机会。 |
| S-14 | 采纳。新增 D10「单票权重 p95」，h>20 个交易日必报，仅诊断、不进入 §5。 | 补齐 RD-6 的必报项，避免报告合规缺口。 |

---

## 三、工具与测试落地

- `tools/l3_lineage_check.py`：首行 schema 增加 `family_id`，第二行强制 evidence JSON；canonical spec_hash 重算；族表 `n_trials` 校验；非 schema / 读取失败报错；`extend_data` 新增数据校验；退出码 0（通过）/1（校验错误）/2（候选拒绝）。
- `tests/test_l3_lineage_check.py`：15 项测试覆盖合法通过、非 schema 报错、缺 evidence、第三条 verdict、judge_seq 重复、unfreeze 不一致、新增数据要求、pass 的 p/veto、`n_trials` 与族表不符、K≥30 误挂起、canonical 预注册、hash 不一致、已存在 lineage 拒绝、judge_seq=2 放行、已接受清单。
- `config/l3_families.json`、`config/accepted_signals.json`：新建空台账/清单，供工具校验与 V3/D7 读取。

## 四、复审状态

- 本处置完成的是「阻塞项修改」，**不构成复审结论**。按 RD-12 与 `docs/evidence/reviews/README.md`，标准文档保持「修订草稿（DRAFT）」；需独立复审确认 15 条阻塞闭环后，才可重新评估「执行版」标签。
- 复审时应核对被评审版本：本次修改后的提交号（提交后回填）与此处置表。
