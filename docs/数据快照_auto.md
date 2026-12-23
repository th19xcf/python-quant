# 数据资产快照（自动生成）

> 本文件自动生成，勿手改（`python tools/data_asset_snapshot.py`，日更 `data_snapshot` 步骤按交易日刷新）。
> 生成时间：2026-12-23T17:10:49；数据根：`E:\code\python\quant\data\local_store`；滞后锚点：`2026-12-23`（行情末日）。
> 口径：契约表 53 张，每表一行；最新日期优先取 `src.data.quality.freshness` 的权威字段（未登记的表按契约日期列实测）；行数为磁盘 parquet 汇总；滞后交易日 = 最新日期到锚点的交易日数。

| 表名 | 最新日期 | 行数 | 滞后交易日数 | cadence | 是否登记缺口/停更 |
|---|---|---:|---:|---|---|
| `quotes_stock` | 2026-12-23 | 18,491,309 | 0 | 每交易日 | — |
| `quotes_fund` | 2026-12-22 | 3,045,016 | 1 | 每交易日 | — |
| `quotes_index` | 2026-12-23 | 4,832,668 | 0 | 每交易日 | — |
| `quotes_futures` | 2026-12-23 | 155,036 | 0 | 每交易日 | — |
| `st_daily` | 2026-12-23 | 16,871,313 | 0 | 每交易日 | — |
| `limit_daily` | 2026-12-23 | 16,314,105 | 0 | 每交易日 | — |
| `limit_reconcile_daily` | 2026-12-23 | 5,337 | 0 | 每交易日 | — |
| `margin_detail` | 2026-12-22 | 7,121,454 | 1 | 每交易日 | — |
| `valuation_daily` | 2026-12-22 | 18,189,252 | 1 | 每交易日 | — |
| `financials_income` | 2026-11-04 | 345,403 | 35 | 每季度 | — |
| `financials_balance` | 2026-11-02 | 330,928 | 37 | 每季度 | — |
| `financials_cashflow` | 2026-11-04 | 329,405 | 35 | 每季度 | — |
| `macro_market_margin` | 2026-12-22 | 8,127 | 1 | 每交易日 | — |
| `st_intervals` | 2026-12-15 | 2,445 | 6 | 每交易日 | — |
| `st_coverage` | 2026-12-18 | 5,935 | 3 | 每交易日 | — |
| `st_supplement_intervals` | 2026-12-15 | 26 | 6 | 每交易日 | — |
| `st_supplement_coverage` | 2026-12-18 | 2,381 | 3 | 每交易日 | — |
| `fund_dividend` | 2026-12-23 | 4,061 | 0 | 每交易日 | — |
| `stock_dividend` | 2026-12-23 | 60,593 | 0 | 每交易日 | — |
| `events` | 2026-12-23 | 324,340 | 0 | 每周 | — |
| `stock_shares` | 2026-11-27 | 168,193 | 18 | 每周 | — |
| `implied_suspension` | 2026-12-22 | 47,657 | 1 | 每交易日 | — |
| `suspension_daily` | 2026-12-22 | 997,214 | 1 | 每交易日 | — |
| `new_share` | 2026-12-21 | 3,390 | 2 | 每周 | — |
| `name_history` | 2026-12-18 | 14,302 | 3 | 每交易日 | — |
| `fund_corporate_actions` | 2026-12-07 | 2,880 | 12 | 每月 | — |
| `universe_exclusions` | 2026-12-21 | 1,908 | 2 | 每周 | — |
| `etf_pool` | 2026-12-14 | 797 | 7 | 每月 | — |
| `stock_basic` | 2026-12-21 | 5,926 | 2 | 每交易日 | — |
| `cn_bond_index` | 2026-12-18 | 18,729 | 3 | 每周 | — |
| `cn_credit_yield_curve` | 2026-12-18 | 33,197 | 3 | 每周 | 停更登记（source_empty，since 2026-11-12） |
| `cn_treasury_yield_curve` | 2026-12-18 | 41,624 | 3 | 每周 | — |
| `cn_treasury_yield_10y` | 2026-12-18 | 5,491 | 3 | 每周 | — |
| `futures_continuous` | 2026-12-23 | 25,500 | 0 | 每交易日 | — |
| `futures_contracts` | 2026-12-21 | 1,012 | 2 | 每交易日 | — |
| `futures_roll_events` | 2026-12-11 | 511 | 8 | 每交易日 | — |
| `breadth_ma_daily` | 2026-12-23 | 8,683 | 0 | 每交易日 | — |
| `state_vector_daily` | 2026-12-23 | 8,854 | 0 | 每交易日 | — |
| `session_ledger` | 2026-10-31 | 74 | 38 | 每月 | — |
| `trading_calendar` | 2026-12-31 | 21 | 0 | 每月 | — |
| `index_valuation` | 2026-11-30 | 1,047 | 17 | 每月 | — |
| `etf_fee` | 2025-11-07 | 518 | 274 | 每月 | — |
| `index_weight_monthly` | 2026-11-30 | 377,727 | 17 | 每月 | — |
| `fund_share_change` | 2026-11-05 | 2,738 | 34 | 每交易日 | — |
| `fund_adj_factor` | 2026-12-22 | 3,045,016 | 1 | 每交易日 | — |
| `factor_panel` | 2026-12-22 | 18,189,252 | 1 | 每交易日 | — |
| `fund_basic` | 2026-12-21 | 2,661 | 2 | 每交易日 | — |
| `st_namechange_intervals_tushare` | 2026-11-04 | 2,458 | 35 | 每周 | 停更登记（standby_source，since 2026-11-04） |
| `st_daily_intervals` | 2026-12-18 | 16,747 | 3 | 每交易日 | — |
| `etf_share_daily` | 2026-12-22 | 867,522 | 1 | 每交易日 | — |
| `index_valuation_daily` | 2026-12-22 | 19,545 | 1 | 每交易日 | — |
| `stock_moneyflow_daily` | 2026-12-23 | 14,356,761 | 0 | 每交易日 | — |
| `northbound_daily` | 2026-12-22 | 2,851 | 1 | 每交易日 | — |
