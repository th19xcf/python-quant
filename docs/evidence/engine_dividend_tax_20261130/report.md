# 分红税按持股期限分档（历史结果口径变更）

- 日期：2026-11-30
- 改动：`dividend_tax` 由固定 0 改为按 A 股个人投资者持股期限分档；ETF/基金分配走基金免税口径，与个股分开处理
- 影响面：**历史结果口径变更**。所有含现金分红的回测（spec / recipe）净值、年化、回撤与换手归因都会变化；零税旧结论只能由 `dividend_tax={"mode":"flat","flat_rate":0.0}` 显式复现
- 台账：`docs/ops/todo_ledger.csv` TODO-0020
- 口径登记：`config/methodology_change_registry.json` `MC-2026-11-30-DIVIDEND-TAX-TIER`

## 一、政策口径与默认值

| 对象 | 档位 | 税率 | 依据 |
|---|---|---:|---|
| 个股 | 持股 ≤1 个月（含） | 20% | 财税〔2015〕101 号 |
| 个股 | 1 个月 ~ 1 年（含） | 10% | 财税〔2015〕101 号（减按 50% 计入） |
| 个股 | >1 年 | 0% | 财税〔2015〕101 号（暂免） |
| 基金（ETF/LOF/封闭式） | 分配 | 0% | 财税〔2002〕128 号（个人从基金分配取得收入暂免） |

- 持股期限按**先进先出（FIFO）**逐批计算：卖出先消耗最早买入批次；除权日按剩余批次分别判定档位。
- 自然月/年边界：买入日 + 1 个自然月 / + N 个自然年；月末按目标月最后一天截断；除权日恰在边界日仍算前一档（“含”）。
- 送转/配股新增股份按**除权日作为新批次**，不继承原股份持股期限（保守口径）。
- 买入日缺失时按最短档 20% 保守计提，并在明细标记 `tax_basis='assumed_short'`；不静默免税。

### 配置段（spec）

```json
"dividend_tax": {
  "mode": "holding_period",
  "flat_rate": 0.0,
  "stock": {
    "short_rate": 0.20,
    "mid_rate": 0.10,
    "long_rate": 0.0,
    "short_max_months": 1,
    "long_min_years": 1
  },
  "fund": {"rate": 0.0}
}
```

- 默认（不写该段）即上表政策口径。
- `mode="flat"` 时个股按 `flat_rate` 单一税率，基金仍走 `fund.rate`（默认 0）；`{"mode":"flat","flat_rate":0.0}` 可复现旧版零税结果。
- 字段严格校验：未知键、税率越界、非法 mode 均报 `SpecError`，不会静默忽略。

## 二、实现落点

- 新增 `src/backtest/engine/dividend_tax.py`：策略、FIFO 分档、自然月/年边界、配置解析。
- `src/backtest/engine/execution_core.py`：`AccountBook` 增加买入批次队列；买入追加、卖出 FIFO 消耗；除权分红按批次计税；送转/配股新增批次；结果新增 `dividend_cash_gross_total`、`dividend_tax_total`、`dividend_tax_policy`。
- `src/backtest/engine/corporate_actions.py`：`CorporateAction` 增加 `is_fund`；基金分红快照 `cash_amount` 单独解析为每份派现，跳过个股 `cash_div` 有效列校验。
- `src/backtest/runner/spec.py` / `pipeline.py`：新增 `dividend_tax` 段校验与装配；默认传分档策略。
- `src/core/usecases/run_backtest.py` 与两个 engine 入口：`dividend_tax_rate=None` 时走默认分档；显式传单一税率仍可用于隔离实验。

## 三、手算对照（3 只高分红标的，逐笔分红金额与税后净额）

样本：`600036.SH`（招行）、`601398.SH`（工行）、`601857.SH`（中石油），2024-05-01 ~ 2025-12-31，月频调仓、T+1 开盘成交、整手取整、现有成本模型。工具：`tools/l1_dividend_tax_reconcile_check.py`，手算侧独立实现 FIFO 与分档，不 import 引擎账本/税模块。

| 记账日 | 代码 | 除权前股数 | 税前分红 | 代扣税额 | 税后净额 | 分档股数 short/mid/long |
|---|---:|---:|---:|---:|---:|---|
| 2024-06-26 | 601857.SH | 32,400 | 7,452.00 | 1,490.40 | 5,961.60 | 32,400 / 0 / 0 |
| 2024-07-11 | 600036.SH | 9,900 | 19,522.80 | 2,011.44 | 17,511.36 | 300 / 9,600 / 0 |
| 2024-07-16 | 601398.SH | 59,400 | 18,200.16 | 1,850.66 | 16,349.50 | 1,000 / 58,400 / 0 |
| 2024-09-19 | 601857.SH | 37,600 | 8,272.00 | 847.00 | 7,425.00 | 900 / 36,700 / 0 |
| 2025-01-07 | 601398.SH | 54,700 | 7,843.98 | 784.40 | 7,059.58 | 0 / 54,700 / 0 |
| 2025-06-25 | 601857.SH | 46,800 | 11,700.00 | 377.50 | 11,322.50 | 0 / 15,100 / 31,700 |
| 2025-07-11 | 600036.SH | 8,900 | 17,800.00 | 240.00 | 17,560.00 | 0 / 1,200 / 7,700 |
| 2025-07-14 | 601398.SH | 54,900 | 9,036.54 | 126.74 | 8,909.80 | 0 / 7,700 / 47,200 |
| 2025-09-17 | 601857.SH | 47,300 | 10,406.00 | 253.00 | 10,153.00 | 0 / 11,500 / 35,800 |
| 2025-12-15 | 601398.SH | 55,100 | 7,791.14 | 101.81 | 7,689.33 | 1,000 / 5,200 / 48,900 |

- 10/10 事件逐笔一致；62/62 成交一致。
- 税前分红差 **0**、税额差 **0**、税后净额差 **0**（判据 ≤0.01 元）；期末净值差 **4.66e-10 元**。
- 三档全部覆盖：short（2024-06-26 整批）、mid、long（2025-06/07 起原批次满 1 年）；2025-12-15 同一事件内同时出现 short/mid/long 三档。
- 汇总：`docs/evidence/engine_dividend_tax_20261130/summary.json`；逐笔：同目录 `reconcile_corporate_actions.csv`。

### 基金免税

- 单元测试：`fund_dividend` 的 `cash_amount=0.05` 解析为每份派现，`is_fund=True`，10,000 份派现 500.00 元、税额 0；即使处于 `holding_period` 模式也不参与个股分档。
- 旧版单一税率入口下，基金事件仍按免税处理，不随 `dividend_tax_rate` 被误征。
- 覆盖：`tests/test_dividend_tax.py::test_fund_frame_parsed_from_cash_amount_and_marked_exempt`。

## 四、历史结果影响面（需要重跑）

### 4.1 小样本 spec（已重跑，逐项对照）

| spec | 税前/税后 | 期末净值 | 年化 | 最大回撤 | 成交 | 变化 |
|---|---|---:|---:|---:|---:|---|
| `docs/evidence/engine_dividend_20261130/spec_dividend3.json` | 零税（flat0） | 2,412,599.52734 | 126.7137% | -20.7145% | 36 | — |
| 同上 | 分档（新默认） | 2,410,478.49901 | 126.5284% | -20.7145% | 36 | **−2,121.03（−0.0879%）** |
| `docs/evidence/engine_repro_20261130/spec_toy3.json` | 零税/分档 | 1,071,090.11 | 6.5909% | -15.6342% | 46 | **0（窗口内无分红）** |

- `spec_dividend3` 两套均 PASS；明细见 `docs/evidence/engine_dividend_20261130/flat0/`、`tiered/`。
- 原 `spec_dividend3.json` 未写 `dividend_tax`，当前解析为**新默认分档**；零税复跑必须使用 `spec_dividend3_flat0.json`。
- `spec_toy3` 三只标的窗口内无分红事件，结果逐位不变。

### 4.2 配方（全市场）

| recipe | 状态 | 说明 |
|---|---|---|
| `examples/backtest_recipes/v3_monthly.recipe.txt` | 已重跑 flat0 与分档对照 | 见 4.3 |
| `examples/backtest_recipes/v3_monthly_cost0.recipe.txt` | 待重跑 | 与 v3 同universe、仅成本置零；含分红，结果会变；税负差额量级与 v3 同一数量级 |
| `examples/backtest_recipes/lowvol_q1_monthly.recipe.txt` | 待重跑 | 低波子集、含分红；结果会变，需按新默认口径重跑后替换历史指标 |

### 4.3 v3 月频全市场 flat0 vs 分档

同一份 `v3_monthly.recipe.txt`、同一份当前代码与数据，只切换 `dividend_tax`：

| 指标 | flat/0 | holding_period | 变化 |
|---|---:|---:|---:|
| 期末净值 | 4,812,474,759.34 | 4,760,228,834.23 | **−52,245,925.11（−1.0857%）** |
| 年化 | 9.6138% | 9.5428% | **−7.10 bp** |
| 最大回撤 | -60.6505% | -60.7062% | −0.0557 pp |
| 成交笔数 | 602,956 | 602,792 | −164 |
| 成本合计 | 239,642,929.89 | 237,808,112.69 | −1,834,817.20 |
| 双边换手 | 2.0598 | 2.0590 | −0.0008 |
| 区间 | 2010-01-04 ~ 2026-11-13 | 同左 | — |

- 净值差为含复利与再平衡的**净影响**；直接代扣税额未单独留存，量级由净值差给出上界参考（税后现金减少会略降低后续仓位）。
- 成交与成本小幅下降：税后现金变少，部分调仓单被整手/现金约束截断。
- 明细：`v3_flat0.json`、`v3_holding.json`、`v3_impact.json`。
- 注意：当前代码下 flat0 期末净值为 48.12 亿，与 2026-11-16 存的旧 v3 运行（44.58 亿）不同，差异来自同期其他口径/数据更新；**本表只用于隔离分红税影响**，不能直接与旧运行数字混比。

### 4.4 未重跑但会变的配方

- `v3_monthly_cost0.recipe.txt`：与 v3 同 universe、仅成本置零；含分红，方向与 v3 一致，净值/年化会下降，**需按新默认口径重跑**后替换历史指标。
- `lowvol_q1_monthly.recipe.txt`：低波子集、含分红；**需重跑**，不能沿用旧指标。
- 其他 2026-11-30 之前跑过、含现金分红但未留 spec/recipe 的临时实验：只要走 `run_backtest` 默认入口，都会按新分档口径解释；如需旧数，必须显式 flat/0 重跑。

### 4.5 不受影响

- `docs/evidence/rights_issue_20261130/spec_rights4.json`：显式 `dividend_tax={"mode":"flat","flat_rate":0.0}`，配股口径隔离，分红税仍为 0，结果不变。
- 不含现金分红事件的纯价格/因子实验：分红税路径不触发，结果不变。

## 五、复跑与回滚

- 分档复跑（默认）：不写 `dividend_tax` 或写 `mode=holding_period`。
- 零税复跑：`dividend_tax={"mode":"flat","flat_rate":0.0}`。
- 回滚：把 spec 的 `dividend_tax` 设为 flat/0，或在直接调用入口显式传 `dividend_tax_rate=0.0`；无需回退代码。
- 测试：`.venv\Scripts\python.exe -m pytest tests/test_dividend_tax.py tests/test_corporate_actions.py tests/test_corporate_actions_rights.py -q`

## 六、已知边界

- 分红按除权日计提（引擎既定口径），未用派息日到账；派息日仅影响现金占用，量级通常远小于 1% 净值。
- 送转/配股新增股份按除权日新批次，不继承原股份持股期限；这是保守口径，可能与个别券商实际持股期认定不同。
- 基金分红快照 `cash_amount` 按每份派现处理；若源端字段单位变化（每 10 份/每份），需先核对快照再重跑。
- 本样本 10 个事件均无配股；配股与分红同日的批次顺序另见 `docs/evidence/rights_issue_20261130/`。
