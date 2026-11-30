# 2026-11-30 日更失败根因修复与复跑证据

- 批次：`daily_20261130`（49 步，失败 10；致命：manifest）
- 结论：已定位的 9 项全部修复并复跑通过；`limit_daily` 的 204 行收盘越界属历史口径问题（TODO-0002，quality 会话在办），本次未改其判据。

## 一、根因与修复

| # | 现象 | 根因 | 修复 | 文件 |
|---|---|---|---|---|
| 1 | 7 个步骤报 ContractViolation | `STEP_DATASETS` 未登记 11-29 新接线的步骤，run token 数据集白名单缺项 | 登记 `index_valuation`、`implied_suspension`+`suspension_daily`、`new_share_weekly`、`fund_corporate_actions_monthly`、`etf_fee_monthly`、`cn_bond_weekly`（2 表）、`treasury_10y_weekly` | [dataset_contracts.py](file:///e:/code/python/quant/src/data/dataset_contracts.py) |
| 2 | valuation 被估值守卫拒绝（名录末日 2026-11-27 < 采集终点 11-30） | `code_table`（第 1 步）早于 `fill`/`build`，建表时当日指数行情未入库，`latest_trade_date` 必然落后一天 | `build` 成功后按 `freshness_lag_days` 判断，落后才重建 `stock_basic --promote`（幂等，只刷 manifest 末日）；非正式库/临时库跳过 | [daily_update.py](file:///e:/code/python/quant/tools/daily_update.py) |
| 3 | manifest 致命 18 项 | ① 3 件 ops 日链 registry 状态文件未列入预期；② limit/st 逐日分片 manifest 条目是裸文件名且缺 `dir`，对账按根目录解析导致 500+ 件「未登记」；③ 27 件新增基金/期货/北交所分片无侧车 | ① 三件 registry 入 `SIDE_OUTPUTS`；② 生成器写 `dir` 并回补存量 manifest；③ 按同类分片登记模板补写侧车（仅替换代码与磁盘实测统计） | [daily_update.py](file:///e:/code/python/quant/tools/daily_update.py)、[limit_board.py](file:///e:/code/python/quant/src/data/limit_board.py)、[build_st_daily.py](file:///e:/code/python/quant/tools/build_st_daily.py) |
| 4 | cadence 仍标 `etf_fee=manual_not_wired` | 11-29 已接入月更，STALE 条目未同步 | 移出 STALE（月更登记保留） | [dataset_cadence.py](file:///e:/code/python/quant/src/data/quality/dataset_cadence.py) |
| 5 | credit_curve_weekly 源端 EMPTY | 已知停更 | 不改，维持 STALE 登记 | — |

## 二、复跑结果（daily_update `--apply`，按步骤分批复跑）

| 批次 | 步骤 | 结果 |
|---|---|---|
| `rerun_fix_20261130` | implied_suspension | ok（18:47，`implied_suspension.parquet` 已更新） |
| `rerun_fix2_20261130` | fund_corporate_actions_monthly、new_share_weekly | 2/2 ok（18:48，两表已更新） |
| `rerun_fix3_20261130` | index_valuation、cn_bond_weekly、treasury_10y_weekly、valuation | 4/4 ok，致命 0，耗时 1205.4s |
| `rerun_fix4_20261130` | etf_fee_monthly | ok（1/1，耗时 1.9s，复用已抓取结果，518 行） |

关键落盘核对：

- `valuation_daily.parquet` 末日 2026-11-30（修复前 11-27），行数 18,099,934。
- `stock_basic.manifest.json` `latest_trade_date=2026-11-30`（18:47 重建）。
- `cn_treasury_yield_10y.parquet` 末日 2026-11-30；`cn_bond_index`/`cn_treasury_yield_curve` 末日 2026-11-27（周频源端）。
- `index_valuation` 末日 2026-10-30（11 月权重未发布，契约 max_lag 35 天内）。
- run token 自检：7 个步骤所需 9 个数据集全部在令牌白名单内。

## 三、只读核验

- manifest 逐件复现（16:00 后变更集，meta/factors 568 件）：rows/bytes/sha 差异 **0**；`quotes/manifest.json` universe 12 项合计一致。
- `dataset_health_check`：47 个数据集，errors 0，warnings 0。
- 单测：`test_dataset_cadence.py`、`test_daily_cadence_wiring.py`、`test_limit_table_contract.py`、`test_daily_update_valuation.py`、`test_manifest_hash_cache.py`、`test_daily_update_guards.py::test_fund_lag_flow_reaches_factor_step` 全通过。

## 四、未闭环 / 残余风险

- `limit_daily`：`limit-check` 报 204 行收盘越界（2005-2026 历史行，A5 类目已在 commit 9249807 登记，归 TODO-0002），源端与口径由 quality 会话跟进；本次未改阈值/判据。
- 仍属警告级（不致命）的未登记件：`meta/multi_asset/futures_continuous.parquet`、`meta/limit/reconcile_daily.parquet`、`meta/universe/layers/*`、`meta/st/open_intervals_pending.csv`、`meta/macro/cn_market_margin_daily.csv`。均为既有运维产物，未纳入数据集契约，留作后续统一登记。
- 并行写入风险：日更窗口内若有其他会话直接改写数据表而未回写 manifest，manifest 步仍会按设计报差异；本次 15 条历史统计差异在当前磁盘核对已为 0。
