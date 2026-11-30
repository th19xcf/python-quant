# Verdict：L1「引擎可复现」验收

- run_id：`20261130-171649_l1_toy3_equal_weight_1b9a92a`
- 配方 / 脚本：`tools/l1_repro_check.py`（哈希）、`tools/l1_toy_manual_check.py`（手算）、`tools/run_backtest_spec.py --apply`（四要素）
- 填写人 / 日期：L1 验收会话 / 2026-11-30

> 范围声明：本 verdict 只判定「引擎可复现」这一验收项，不是策略结论；不涉及 RD-3 分段、5.80% 基准或任何研究口径变更。

## 1. 四要素位置

- [x] spec：`data/local_store/backtest_runs/20261130-171649_l1_toy3_equal_weight_1b9a92a/spec.json`（`spec.py` 严格校验通过；sha256 `51547b0d…57ed9a`，与证据目录 `spec_toy3.json` 相同）
- [x] recipe：本次为 `--spec` 机器入口，`recipe_sha256 = null`；v3 两次运行使用 `examples/backtest_recipes/v3_monthly.recipe.txt`（sha256 `d50190e6…9ad5`）
- [x] metrics：同目录 `metrics.json`（annual 0.065909 / max_drawdown -0.156342 / trades 46 / rebalances 13）
- [x] data_basis：`metrics.json` 的 `data_basis` 字段（status=recorded、version=dv-20261127-9c48c35aa2d1、digest=9c48c35aa2d1d9425dc9b56d9a21d20d6cf7bd3807dcce46efb985a4460963a4、data_as_of=2026-11-27）

## 2. 验收项

- [x] 同一 spec 两次独立进程运行，`equity_curve` 与 `trades` 哈希逐位一致（玩具 spec 306 净值点 / 46 笔；v3 4,197 净值点 / 604,453 笔）
- [x] 产出手算对照表：46 笔全部对照，成交价差 0、股数差 0、费用差 0.000000 元（判据 ≤0.01 元），期末净值差 0
- [x] 随机性排查：`src/backtest` 无 RNG 调用；不同 `random_seed`（20261131）与不同 PYTHONHASHSEED（1/2/7）结果相同 → 逐位一致是结构性的，不依赖种子
- [x] 成本口径写明：佣金万 2.5 / 最低 5 元、印花税卖出 0.05%（按成交日历史表）、过户费 0.002%、滑点 10bp
- [x] 样本长度：263 个交易日（≥ 项目 v3 规定 250）
- [ ] RD-3 固定三段 / 5.80% 基准 / 预注册判据：**不适用**（本项为引擎可复现验收，非策略结论，未引用收益结论）
- [ ] 除权除息分支手算：**未覆盖**（玩具标的选择窗口内无 ex_date；该分支仅在 v3 全市场运行中执行，未逐笔手算）

## 3. 未达标 / 不适用项：原因与影响

- RD-3、5.80%、预注册：不适用。本 verdict 不产出策略收益结论，故不引用基准与分段。
- 除权分支未手算：影响面限于「分红/送转记账」的正确性未做独立复算；不影响「同 spec 两次运行逐位一致」的判定。
- v3 两次运行同一 commit（793b890）、同一 `source_sha256`（`090c84…b6c4d`）；证据生成期间并行会话仍在提交，
  故以源码指纹而非 commit 作为「同一份代码」的判据，另在 69e5858/1b9a92a 上交叉复现结果一致。

## 4. 结论

- 结论（三选一）：**通过**
- 依据：第 2 节前 5 项全部勾选；两次哈希见 `hashes.json`，手算明细见 `toy_reconcile.csv`，全过程见 `report.md`。

## 5. 放行判断

- 进入下一阶段：L1 可复现闸门放行；L2 基准校准等后续层可按各自判据推进。
- 后续动作与负责人：无需接线 `random_seed`（回测路径无随机源，字段为元数据）；未来若引入随机路径（如随机基线、抽样），须在引入处显式消费 `random_seed` 并补一条种子敏感性用例。负责人：回测引擎维护方。
