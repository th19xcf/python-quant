# 数据资产快照（自动生成）

> 本文件自动生成，勿手改（`python tools/data_asset_snapshot.py`，日更 `data_snapshot` 步骤按交易日刷新）。
> 生成时间：2026-12-17T17:01:40；数据根：`E:\code\python\quant\data\local_store`；滞后锚点：`2026-12-17`（行情末日）。
> 口径：契约表 53 张，每表一行；最新日期优先取 `src.data.quality.freshness` 的权威字段（未登记的表按契约日期列实测）；行数为磁盘 parquet 汇总；滞后交易日 = 最新日期到锚点的交易日数。

| 表名 | 最新日期 | 行数 | 滞后交易日数 | cadence | 是否登记缺口/停更 |
|---|---|---:|---:|---|---|
| `quotes_stock` | 2026-12-17 | 18,469,007 | 0 | 每交易日 | — |
| `quotes_fund` | 2026-12-17 | 3,038,183 | 0 | 每交易日 | — |
| `quotes_index` | 2026-12-17 | 4,828,481 | 0 | 每交易日 | — |
| `quotes_futures` | 2026-12-17 | 154,796 | 0 | 每交易日 | — |
| `st_daily` | 2026-12-17 | 16,849,007 | 0 | 每交易日 | — |
| `limit_daily` | 2026-12-17 | 16,291,803 | 0 | 每交易日 | — |
| `limit_reconcile_daily` | 2026-12-17 | 5,333 | 0 | 每交易日 | — |
| `margin_detail` | 2026-12-16 | 7,103,479 | 1 | 每交易日 | — |
| `valuation_daily` | 2026-12-17 | 18,172,503 | 0 | 每交易日 | — |
| `financials_income` | 2026-11-04 | 345,403 | 31 | 每季度 | — |
| `financials_balance` | 2026-11-02 | 330,928 | 33 | 每季度 | — |
| `financials_cashflow` | 2026-11-04 | 329,405 | 31 | 每季度 | — |
| `macro_market_margin` | 2026-12-16 | 8,119 | 1 | 每交易日 | — |
| `st_intervals` | 2026-12-15 | 2,482 | 2 | 每交易日 | — |
| `st_coverage` | 2026-12-08 | 5,931 | 7 | 每交易日 | — |
| `st_supplement_intervals` | 2025-04-30 | 24 | 397 | 每交易日 | — |
| `st_supplement_coverage` | 2026-11-23 | 2,377 | 18 | 每交易日 | — |
| `fund_dividend` | 2026-12-17 | 4,035 | 0 | 每交易日 | — |
| `stock_dividend` | 2026-12-18 | 60,595 | 0 | 每交易日 | — |
| `events` | 2026-12-17 | 324,258 | 0 | 每周 | — |
| `stock_shares` | 2026-11-27 | 168,193 | 14 | 每周 | — |
| `implied_suspension` | 2026-12-17 | 47,336 | 0 | 每交易日 | — |
| `suspension_daily` | 2026-12-16 | 997,176 | 1 | 每交易日 | — |
| `new_share` | 2026-12-14 | 3,390 | 3 | 每周 | — |
| `name_history` | 2026-11-30 | 14,286 | 13 | 每交易日 | — |
| `fund_corporate_actions` | 2026-12-07 | 2,880 | 8 | 每月 | — |
| `universe_exclusions` | 2026-12-14 | 1,896 | 3 | 每周 | — |
| `etf_pool` | 2026-12-14 | 795 | 3 | 每月 | — |
| `stock_basic` | 2026-12-15 | 5,925 | 2 | 每交易日 | — |
| `cn_bond_index` | 2026-12-11 | 18,714 | 4 | 每周 | — |
| `cn_credit_yield_curve` | 2026-12-11 | 33,162 | 4 | 每周 | 停更登记（source_empty，since 2026-11-12） |
| `cn_treasury_yield_curve` | 2026-12-11 | 41,584 | 4 | 每周 | — |
| `cn_treasury_yield_10y` | 2026-12-11 | 5,486 | 4 | 每周 | — |
| `futures_continuous` | 2026-12-17 | 25,460 | 0 | 每交易日 | — |
| `futures_contracts` | 2026-12-16 | 1,008 | 1 | 每交易日 | — |
| `futures_roll_events` | 2026-12-11 | 511 | 4 | 每交易日 | — |
| `breadth_ma_daily` | 2026-12-17 | 8,679 | 0 | 每交易日 | — |
| `state_vector_daily` | 2026-12-17 | 8,850 | 0 | 每交易日 | — |
| `session_ledger` | 2026-10-31 | 74 | 34 | 每月 | — |
| `trading_calendar` | 2026-12-31 | 21 | 0 | 每月 | — |
| `index_valuation` | 2026-11-30 | 1,047 | 13 | 每月 | — |
| `etf_fee` | 2025-11-07 | 518 | 270 | 每月 | — |
| `index_weight_monthly` | 2026-11-30 | 377,727 | 13 | 每月 | — |
| `fund_share_change` | 2026-11-05 | 2,738 | 30 | 每交易日 | — |
| `fund_adj_factor` | 2026-12-17 | 3,038,183 | 0 | 每交易日 | — |
| `factor_panel` | 2026-12-17 | 18,161,339 | 0 | 每交易日 | — |
| `fund_basic` | 2026-12-17 | 2,658 | 0 | 每交易日 | — |
| `st_namechange_intervals_tushare` | 2026-11-04 | 2,458 | 31 | 每周 | 停更登记（standby_source，since 2026-11-04） |
| `st_daily_intervals` | 2026-12-15 | 16,768 | 2 | 每交易日 | — |
| `etf_share_daily` | 2026-12-16 | 864,498 | 1 | 每交易日 | — |
| `index_valuation_daily` | 2026-12-15 | 19,510 | 2 | 每交易日 | — |
| `stock_moneyflow_daily` | 2026-12-15 | 14,323,264 | 2 | 每交易日 | — |
| `northbound_daily` | 2026-12-14 | 2,845 | 3 | 每交易日 | — |
