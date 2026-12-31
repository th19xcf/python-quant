# 数据资产快照（自动生成）

> 本文件自动生成，勿手改（`python tools/data_asset_snapshot.py`，日更 `data_snapshot` 步骤按交易日刷新）。
> 生成时间：2026-12-31T17:22:05；数据根：`E:\code\python\quant\data\local_store`；滞后锚点：`2026-12-31`（行情末日）。
> 口径：契约表 53 张，每表一行；最新日期优先取 `src.data.quality.freshness` 的权威字段（未登记的表按契约日期列实测）；行数为磁盘 parquet 汇总；滞后交易日 = 最新日期到锚点的交易日数。

| 表名 | 最新日期 | 行数 | 滞后交易日数 | cadence | 是否登记缺口/停更 |
|---|---|---:|---:|---|---|
| `quotes_stock` | 2026-12-31 | 18,524,768 | 0 | 每交易日 | — |
| `quotes_fund` | 2026-12-31 | 3,061,019 | 0 | 每交易日 | — |
| `quotes_index` | 2026-12-31 | 4,846,484 | 0 | 每交易日 | — |
| `quotes_futures` | 2026-12-31 | 155,396 | 0 | 每交易日 | — |
| `st_daily` | 2026-12-31 | 16,904,812 | 0 | 每交易日 | — |
| `limit_daily` | 2026-12-31 | 16,347,564 | 0 | 每交易日 | — |
| `limit_reconcile_daily` | 2026-12-31 | 5,343 | 0 | 每交易日 | — |
| `margin_detail` | 2026-12-30 | 7,148,429 | 1 | 每交易日 | — |
| `valuation_daily` | 2026-12-31 | 18,228,347 | 0 | 每交易日 | — |
| `financials_income` | 2026-11-04 | 345,403 | 41 | 每季度 | — |
| `financials_balance` | 2026-11-02 | 330,928 | 43 | 每季度 | — |
| `financials_cashflow` | 2026-11-04 | 329,405 | 41 | 每季度 | — |
| `macro_market_margin` | 2026-12-30 | 8,139 | 1 | 每交易日 | — |
| `st_intervals` | 2026-12-25 | 2,447 | 4 | 每交易日 | — |
| `st_coverage` | 2026-12-31 | 5,939 | 0 | 每交易日 | — |
| `st_supplement_intervals` | 2026-12-23 | 27 | 6 | 每交易日 | — |
| `st_supplement_coverage` | 2026-12-31 | 2,384 | 0 | 每交易日 | — |
| `fund_dividend` | 2026-12-31 | 4,072 | 0 | 每交易日 | — |
| `stock_dividend` | 2026-12-31 | 60,600 | 0 | 每交易日 | — |
| `events` | 2026-12-31 | 324,520 | 0 | 每周 | — |
| `stock_shares` | 2026-11-27 | 168,193 | 24 | 每周 | — |
| `implied_suspension` | 2026-12-31 | 48,392 | 0 | 每交易日 | — |
| `suspension_daily` | 2026-12-30 | 997,337 | 1 | 每交易日 | — |
| `new_share` | 2026-12-28 | 3,390 | 3 | 每周 | — |
| `name_history` | 2026-12-18 | 14,302 | 9 | 每交易日 | — |
| `fund_corporate_actions` | 2026-12-07 | 2,880 | 18 | 每月 | — |
| `universe_exclusions` | 2026-12-28 | 1,907 | 3 | 每周 | — |
| `etf_pool` | 2026-12-28 | 800 | 3 | 每月 | — |
| `stock_basic` | 2026-12-31 | 5,930 | 0 | 每交易日 | — |
| `cn_bond_index` | 2026-12-25 | 18,744 | 4 | 每周 | — |
| `cn_credit_yield_curve` | 2026-12-25 | 33,232 | 4 | 每周 | 停更登记（source_empty，since 2026-11-12） |
| `cn_treasury_yield_curve` | 2026-12-25 | 41,664 | 4 | 每周 | — |
| `cn_treasury_yield_10y` | 2026-12-25 | 5,496 | 4 | 每周 | — |
| `futures_continuous` | 2026-12-31 | 25,560 | 0 | 每交易日 | — |
| `futures_contracts` | 2026-12-21 | 1,012 | 8 | 每交易日 | — |
| `futures_roll_events` | 2026-12-11 | 511 | 14 | 每交易日 | — |
| `breadth_ma_daily` | 2026-12-31 | 8,689 | 0 | 每交易日 | — |
| `state_vector_daily` | 2026-12-31 | 8,860 | 0 | 每交易日 | — |
| `session_ledger` | 2026-10-31 | 74 | 44 | 每月 | — |
| `trading_calendar` | 2027-12-31 | 246 | 0 | 每月 | — |
| `index_valuation` | 2026-11-30 | 1,047 | 23 | 每月 | — |
| `etf_fee` | 2025-11-07 | 518 | 280 | 每月 | — |
| `index_weight_monthly` | 2026-11-30 | 377,727 | 23 | 每月 | — |
| `fund_share_change` | 2026-11-05 | 2,738 | 40 | 不定期 | — |
| `fund_adj_factor` | 2026-12-31 | 3,061,019 | 0 | 每交易日 | — |
| `factor_panel` | 2026-12-31 | 18,228,347 | 0 | 每交易日 | — |
| `fund_basic` | 2026-12-31 | 2,675 | 0 | 每交易日 | — |
| `st_namechange_intervals_tushare` | 2026-11-04 | 2,458 | 41 | 每周 | 停更登记（standby_source，since 2026-11-04） |
| `st_daily_intervals` | 2026-12-25 | 16,749 | 4 | 每交易日 | — |
| `etf_share_daily` | 2026-12-30 | 872,078 | 1 | 每交易日 | — |
| `index_valuation_daily` | 2026-12-31 | 19,594 | 0 | 每交易日 | — |
| `stock_moneyflow_daily` | 2026-12-31 | 14,390,272 | 0 | 每交易日 | — |
| `northbound_daily` | 2026-12-30 | 2,856 | 1 | 每交易日 | — |
