# 实验结论（verdict.md 模板）

> 模板位置：`src/backtest/runner/verdict_template.md`。
> 生成器：`python tools/verdict_gate.py --generate --run-id <run_id> --obj <对象> --n-trials <N> [--excess-dsr <值>]`
> 生成草稿到 stdout；`records.py` 只自动写 `spec.json` / `recipe.txt` / `metrics.json` /
> `daily_nav.csv`，不写 verdict。
> 跑完一次 run 后，把本文件（或生成器输出）写入
> `data/local_store/backtest_runs/<run_id>/verdict.md` 并逐项填写。
> 门禁：`python tools/verdict_gate.py --check <本文件>`（退出码 0/1）；
> `--check-repo` 由 CI 与 daily_update 扫描 `docs/evidence/**/verdict.md`。

- run_id：
- 对象：
- 试验序号：第 <N> 次（累计 N=<N>）
- 本地现状：
- 本轮判定：
- 关键数字：见 §4（必须含有限 `excess_dsr`）
- 结论（三选一）：**通过 / 不通过 / 有条件通过**
- 冲突说明：无
- 配方 / 脚本：（选填）
- 填写人 / 日期：（选填）

> 上面 `run_id / 对象 / 本地现状 / 本轮判定 / 关键数字 / 结论` 六项为
> `tools/verdict_gate.py --check <本文件>` 的必填字段；`excess_dsr` 必须是
> 有限数值（RD-1），缺值、`MISSING` 或 `nan` 一律判不通过，不得作为正式结论引用。

## 0. 字段与状态码（当前门禁口径）

- schema 分派：首行以 `root_lineage_id=` 或 `lineage_id=` 开头时按 L3 lineage schema
  校验（`verdict=pass / eliminate / suspend`，字段与判据见 `tools/l3_lineage_check.py`）；
  其余文本按本回测模板校验。
- 必填六项：`run_id` / `对象` / `本地现状` / `本轮判定` / `关键数字` / `结论`。
- 结论状态码：`通过` / `不通过` / `有条件通过`（三选一；门禁按子串校验，其它写法判不通过）。
- `data_basis.status` 状态码：`recorded`（运行时自动记录）/ `bound`（人工绑定侧车）/
  `unknown`（缺证据，不得放行）。

## 1. 四要素位置（缺一项即不通过）

- [ ] spec：`data/local_store/backtest_runs/<run_id>/spec.json`（`spec.py` 严格校验通过）
- [ ] recipe：`data/local_store/backtest_runs/<run_id>/recipe.txt`（与 `spec._resolved` 一致）
- [ ] metrics：`data/local_store/backtest_runs/<run_id>/metrics.json`
- [ ] data_basis：`metrics.json` 的 `data_basis` 字段，或人工绑定侧车 `data_basis.json`

## 2. 验收项（逐条打勾，未达标不勾）

- [ ] 主判据 `excess_dsr` 已按 RD-1 计算并填入下方，判据阈值引用 RD-11（DSR≥0.85 且经验 p≤0.05 且 K≥30 且三段 K_seg≥30；PBO 仅诊断、不设门槛），不另设 0.95/0.2（缺此项不得作为正式结论；门禁用 `python tools/verdict_gate.py --check <本文件>`）
- [ ] 分段与 `RD-3` 固定三段一致，未按结果切换分段
- [ ] 成本口径写明：佣金 / 印花税 / 过户费 / 滑点；零成本实验不得出正式结论
- [ ] 核验基准为唯一权威 5.80%（月频等权、T+1 开盘、剔 ST/上市不足 60 日、0.13% 往返）
- [ ] `metrics.json` 中 `contract_violations` = 0
- [ ] 预注册判据在揭盲前已冻结（判据、事件定义、持有期未事后改动）
- [ ] 数据版本可疑或缺失时，`data_basis.status` 已按 §0 状态码如实标注（不得填 `unknown` 后照常放行）

## 3. 未达标项：原因与影响

-

## 4. 结论

- 结论（三选一）：**通过 / 不通过 / 有条件通过**
- 关键数字：`annual=<值>`；`max_drawdown=<值>`；`excess_dsr=<值>（N=<试验次数>）`
- 依据（对应上面勾选项）：

## 5. 放行判断

- 进入下一阶段 / 退回第 X 阶段：
- 后续动作与负责人：
