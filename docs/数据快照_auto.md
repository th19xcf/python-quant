# 数据资产快照（自动生成）

> 本文件自动生成，勿手改（`python tools/data_asset_snapshot.py`，日更 `data_snapshot` 步骤按交易日刷新）。
> 生成时间：2026-12-07T18:09:45；数据根：`E:\code\python\quant\data\local_store`；滞后锚点：`2026-12-07`（行情末日）。
> 口径：契约表 49 张，每表一行；最新日期优先取 `src.data.quality.freshness` 的权威字段（未登记的表按契约日期列实测）；行数为磁盘 parquet 汇总；滞后交易日 = 最新日期到锚点的交易日数。

| 表名 | 最新日期 | 行数 | 滞后交易日数 | cadence | 是否登记缺口/停更 |
|---|---|---:|---:|---|---|
| `quotes_stock` | 2026-12-07 | 18,424,380 | 0 | 每交易日 | — |
| `quotes_fund` | 2026-12-04 | 3,017,727 | 1 | 每交易日 | — |
| `quotes_index` | 2026-12-07 | 4,816,778 | 0 | 每交易日 | — |
| `quotes_futures` | 2026-12-07 | 154,316 | 0 | 每交易日 | — |
| `st_daily` | 2026-12-07 | 16,804,374 | 0 | 每交易日 | — |
| `limit_daily` | 2026-12-07 | 16,247,176 | 0 | 每交易日 | — |
| `limit_reconcile_daily` | 2026-12-04 | 5,324 | 1 | 每交易日 | — |
| `margin_detail` | 2026-12-04 | 7,067,534 | 1 | 每交易日 | — |
| `valuation_daily` | 2026-12-04 | 18,122,262 | 1 | 每交易日 | — |
| `financials_income` | 2026-11-04 | 344,807 | 23 | 每季度 | — |
| `financials_balance` | 2026-11-02 | 330,332 | 25 | 每季度 | — |
| `financials_cashflow` | 2026-11-04 | 328,809 | 23 | 每季度 | — |
| `macro_market_margin` | 2026-12-04 | 8,103 | 1 | 每交易日 | — |
| `st_intervals` | 2026-12-04 | 2,480 | 1 | 每交易日 | — |
| `st_coverage` | 2026-11-23 | 5,930 | 10 | 每交易日 | — |
| `st_supplement_intervals` | 2025-04-30 | 24 | 389 | 每交易日 | — |
| `st_supplement_coverage` | 2026-11-23 | 2,377 | 10 | 每交易日 | — |
| `fund_dividend` | 2026-12-07 | 3,940 | 0 | 每交易日 | — |
| `stock_dividend` | 2026-12-08 | 60,585 | 0 | 每交易日 | — |
| `events` | 2026-12-07 | 324,105 | 0 | 每周 | — |
| `stock_shares` | 2026-11-27 | 168,193 | 6 | 每周 | — |
| `implied_suspension` | 2026-12-04 | 46,482 | 1 | 每交易日 | — |
| `suspension_daily` | 2026-12-04 | 997,109 | 1 | 每交易日 | — |
| `new_share` | 2026-12-07 | 3,390 | 0 | 每周 | — |
| `name_history` | 2026-11-30 | 14,286 | 5 | 每交易日 | — |
| `fund_corporate_actions` | 2025-03-19 | 303 | 418 | 每月 | 停更登记（source_stalled，since 2025-03-19） |
| `universe_exclusions` | 2026-12-07 | 11,182 | 0 | 每周 | — |
| `etf_pool` | 2026-11-24 | 791 | 9 | 每月 | — |
| `stock_basic` | 2026-12-04 | 5,923 | 1 | 每交易日 | — |
| `cn_bond_index` | 2026-11-27 | 18,684 | 6 | 每周 | — |
| `cn_credit_yield_curve` | 2026-11-12 | 33,015 | 17 | 每周 | 停更登记（source_empty，since 2026-11-12） |
| `cn_treasury_yield_curve` | 2026-11-27 | 41,504 | 6 | 每周 | — |
| `cn_treasury_yield_10y` | 2026-12-07 | 5,482 | 0 | 每周 | — |
| `futures_continuous` | 2026-12-07 | 25,380 | 0 | 每交易日 | — |
| `futures_contracts` | 2026-12-01 | 1,003 | 4 | 每交易日 | — |
| `futures_roll_events` | 2026-11-23 | 506 | 10 | 每交易日 | — |
| `breadth_ma_daily` | 2026-12-04 | 8,670 | 1 | 每交易日 | — |
| `state_vector_daily` | 2026-12-07 | 8,842 | 0 | 每交易日 | — |
| `session_ledger` | 2026-10-31 | 74 | 26 | 每月 | — |
| `trading_calendar` | 2026-12-31 | 21 | 0 | 每月 | — |
| `index_valuation` | 2026-11-30 | 662 | 5 | 每月 | — |
| `etf_fee` | 2025-11-07 | 518 | 262 | 每月 | — |
| `index_weight_monthly` | 2026-10-30 | 375,727 | 26 | 每月 | — |
| `fund_share_change` | 2026-11-05 | 2,738 | 22 | 每交易日 | — |
| `fund_adj_factor` | 2026-12-04 | 3,017,727 | 1 | 每交易日 | — |
| `factor_panel` | 2026-12-04 | 18,111,098 | 1 | 每交易日 | — |
| `fund_basic` | 2026-12-04 | 2,651 | 1 | 每交易日 | — |
| `st_namechange_intervals_tushare` | 2026-11-04 | 2,458 | 23 | 每周 | 停更登记（standby_source，since 2026-11-04） |
| `st_daily_intervals` | 2026-12-04 | 16,766 | 1 | 每交易日 | — |
