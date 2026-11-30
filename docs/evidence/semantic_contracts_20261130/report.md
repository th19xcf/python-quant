# 语义契约与不变量首跑报告（2026-11-30）

数据截止：2026-11-27（个股行情末日）。复跑：`python -m src.data.quality l0-health --root data/local_store`。

## 一、语义契约覆盖

- 表契约总数 47；已声明语义 18 组，未声明 29 张，另有 2 张仅有语义、表契约待补。
- 覆盖：quotes_stock/fund/index/futures、valuation_daily、financials_income/balance/cashflow、
  st_daily、st_intervals、margin_detail、implied_suspension、stock_dividend、
  index_weight_monthly、state_vector_daily、trading_calendar、universe_layers、factor_panel。
- 未声明表（limit_daily、events、suspension_daily 等）保持 `units=None`，由
  `semantic_inventory()['undeclared']` 显式列出，不以空声明冒充已声明。
- 单位证据：`amount/(close×volume)` 中位数 ≈100，按 volume=手 反推 **amount 单位为元**，
  原「千元」口径不成立；`volume` 单位为手。valuation_daily 全量 pb 空值率 11.28%
  （历史负净资产），增量分区 `pb` 已恢复非空；`limits` 采用 `pb≤5%` 因此仍会告警。

轻量增量校验 `validate_semantics_incremental(key, root)`：只读最新分区，空值率超限
warning/error 分级，单位量级检查中位数（0 或 <1e-6 告警）。首跑 18 张表中
仅 valuation_daily.pb 与期货最新分片 OHLC 空值触发 warning，无 error。

## 二、四条不变量首跑（真实数据，info 级）

| 项 | 断言 | 首跑结果 |
|---|---|---|
| A11 | 复权因子变化日 ⊆ 除权除息日 ∪ 股本变动日 | 变化 58,450 行；未匹配 **1,183** 行（2.0%），集中为非交易日顺延/事件源未覆盖 |
| A12 | 日频表交易日集合覆盖行情日历 | 缺 50 个交易日；session_ledger 解释 13 个，未解释 **37** 个（基金 31、指数 6，均为 2004 前/1993 早期源端缺口） |
| A13 | 列空值率 ≤ 契约上限 | **1** 个列-表组合超限：valuation_daily.pb 11.28% > 5% |
| A14 | 主键组合唯一 | 重复 **71** 行：st_intervals 25、stock_dividend 46；其余 16 张表 0 |

运行耗时：A11 0.3s、A12 3.7s、A13 4.0s、A14 5.5s，全量约 14s。

## 三、升级结论

四条均**暂保持 info（`degraded`）**，未升 error：A11/A12 的残余项需先补事件源/登记解释，
A13/A14 的非零行需确认是数据缺陷还是主键声明需细化（st_intervals 同起点多来源冲突、
stock_dividend 同除权日多条分红）。清零或登记基线后再逐条升 error。

测试：`tests/test_semantic_contracts.py`（7 项）通过；明细 CSV 在
`work/semantic_baseline/`。
