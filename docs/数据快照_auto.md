# 数据资产快照（自动生成）

> 本文件自动生成，勿手改（`python tools/data_asset_snapshot.py`，日更 `data_snapshot` 步骤按交易日刷新）。
> 生成时间：2026-12-14T17:14:12；数据根：`E:\code\python\quant\data\local_store`；滞后锚点：`2026-12-14`（行情末日）。
> 口径：契约表 49 张，每表一行；最新日期优先取 `src.data.quality.freshness` 的权威字段（未登记的表按契约日期列实测）；行数为磁盘 parquet 汇总；滞后交易日 = 最新日期到锚点的交易日数。

| 表名 | 最新日期 | 行数 | 滞后交易日数 | cadence | 是否登记缺口/停更 |
|---|---|---:|---:|---|---|
| `quotes_stock` | 2026-12-14 | 18,452,276 | 0 | 每交易日 | — |
| `quotes_fund` | 2026-12-14 | 3,031,368 | 0 | 每交易日 | — |
| `quotes_index` | 2026-12-14 | 4,824,510 | 0 | 每交易日 | — |
| `quotes_futures` | 2026-12-14 | 154,616 | 0 | 每交易日 | — |
| `st_daily` | 2026-12-14 | 16,832,273 | 0 | 每交易日 | — |
| `limit_daily` | 2026-12-14 | 16,275,072 | 0 | 每交易日 | — |
| `limit_reconcile_daily` | 2026-12-14 | 5,330 | 0 | 每交易日 | — |
| `margin_detail` | 2026-12-11 | 7,089,999 | 1 | 每交易日 | — |
| `valuation_daily` | 2026-12-14 | 18,155,757 | 0 | 每交易日 | — |
| `financials_income` | 2026-11-04 | 344,807 | 28 | 每季度 | — |
| `financials_balance` | 2026-11-02 | 330,332 | 30 | 每季度 | — |
| `financials_cashflow` | 2026-11-04 | 328,809 | 28 | 每季度 | — |
| `macro_market_margin` | 2026-12-11 | 8,113 | 1 | 每交易日 | — |
| `st_intervals` | 2026-12-09 | 2,481 | 3 | 每交易日 | — |
| `st_coverage` | 2026-12-08 | 5,931 | 4 | 每交易日 | — |
| `st_supplement_intervals` | 2025-04-30 | 24 | 394 | 每交易日 | — |
| `st_supplement_coverage` | 2026-11-23 | 2,377 | 15 | 每交易日 | — |
| `fund_dividend` | 2026-12-16 | 4,016 | 0 | 每交易日 | — |
| `stock_dividend` | 2026-12-15 | 60,610 | 0 | 每交易日 | — |
| `events` | 2026-12-14 | 324,201 | 0 | 每周 | — |
| `stock_shares` | 2026-11-27 | 168,193 | 11 | 每周 | — |
| `implied_suspension` | 2026-12-14 | 47,033 | 0 | 每交易日 | — |
| `suspension_daily` | 2026-12-11 | 997,145 | 1 | 每交易日 | — |
| `new_share` | 2026-12-14 | 3,390 | 0 | 每周 | — |
| `name_history` | 2026-11-30 | 14,286 | 10 | 每交易日 | — |
| `fund_corporate_actions` | 2026-12-07 | 2,880 | 5 | 每月 | — |
| `universe_exclusions` | 2026-12-14 | 1,896 | 0 | 每周 | — |
| `etf_pool` | 2026-11-24 | 791 | 14 | 每月 | — |
| `stock_basic` | 2026-12-14 | 5,925 | 0 | 每交易日 | — |
| `cn_bond_index` | 2026-12-11 | 18,714 | 1 | 每周 | — |
| `cn_credit_yield_curve` | 2026-12-11 | 33,162 | 1 | 每周 | 停更登记（source_empty，since 2026-11-12） |
| `cn_treasury_yield_curve` | 2026-12-11 | 41,584 | 1 | 每周 | — |
| `cn_treasury_yield_10y` | 2026-12-11 | 5,486 | 1 | 每周 | — |
| `futures_continuous` | 2026-12-14 | 25,430 | 0 | 每交易日 | — |
| `futures_contracts` | 2026-12-14 | 1,007 | 0 | 每交易日 | — |
| `futures_roll_events` | 2026-12-11 | 511 | 1 | 每交易日 | — |
| `breadth_ma_daily` | 2026-12-14 | 8,676 | 0 | 每交易日 | — |
| `state_vector_daily` | 2026-12-14 | 8,847 | 0 | 每交易日 | — |
| `session_ledger` | 2026-10-31 | 74 | 31 | 每月 | — |
| `trading_calendar` | 2026-12-31 | 21 | 0 | 每月 | — |
| `index_valuation` | 2026-11-30 | 662 | 10 | 每月 | — |
| `etf_fee` | 2025-11-07 | 518 | 267 | 每月 | — |
| `index_weight_monthly` | 2026-11-30 | 377,727 | 10 | 每月 | — |
| `fund_share_change` | 2026-11-05 | 2,738 | 27 | 每交易日 | — |
| `fund_adj_factor` | 2026-12-14 | 3,031,368 | 0 | 每交易日 | — |
| `factor_panel` | 2026-12-14 | 18,144,593 | 0 | 每交易日 | — |
| `fund_basic` | 2026-12-14 | 2,653 | 0 | 每交易日 | — |
| `st_namechange_intervals_tushare` | 2026-11-04 | 2,458 | 28 | 每周 | 停更登记（standby_source，since 2026-11-04） |
| `st_daily_intervals` | 2026-12-09 | 16,767 | 3 | 每交易日 | — |
