# 数据资产快照（自动生成）

> 本文件自动生成，勿手改（`python tools/data_asset_snapshot.py`，日更 `data_snapshot` 步骤按交易日刷新）。
> 生成时间：2026-12-29T17:40:07；数据根：`E:\code\python\quant\data\local_store`；滞后锚点：`2026-12-29`（行情末日）。
> 口径：契约表 53 张，每表一行；最新日期优先取 `src.data.quality.freshness` 的权威字段（未登记的表按契约日期列实测）；行数为磁盘 parquet 汇总；滞后交易日 = 最新日期到锚点的交易日数。

| 表名 | 最新日期 | 行数 | 滞后交易日数 | cadence | 是否登记缺口/停更 |
|---|---|---:|---:|---|---|
| `quotes_stock` | 2026-12-29 | 18,513,611 | 0 | 每交易日 | — |
| `quotes_fund` | 2026-12-29 | 3,056,437 | 0 | 每交易日 | — |
| `quotes_index` | 2026-12-29 | 4,843,835 | 0 | 每交易日 | — |
| `quotes_futures` | 2026-12-29 | 155,276 | 0 | 每交易日 | — |
| `st_daily` | 2026-12-29 | 16,893,637 | 0 | 每交易日 | — |
| `limit_daily` | 2026-12-29 | 16,336,407 | 0 | 每交易日 | — |
| `limit_reconcile_daily` | 2026-12-29 | 5,341 | 0 | 每交易日 | — |
| `margin_detail` | 2026-12-28 | 7,139,436 | 1 | 每交易日 | — |
| `valuation_daily` | 2026-12-29 | 18,217,175 | 0 | 每交易日 | — |
| `financials_income` | 2026-11-04 | 345,403 | 39 | 每季度 | — |
| `financials_balance` | 2026-11-02 | 330,928 | 41 | 每季度 | — |
| `financials_cashflow` | 2026-11-04 | 329,405 | 39 | 每季度 | — |
| `macro_market_margin` | 2026-12-28 | 8,135 | 1 | 每交易日 | — |
| `st_intervals` | 2026-12-25 | 2,447 | 2 | 每交易日 | — |
| `st_coverage` | 2026-12-25 | 5,937 | 2 | 每交易日 | — |
| `st_supplement_intervals` | 2026-12-23 | 27 | 4 | 每交易日 | — |
| `st_supplement_coverage` | 2026-12-25 | 2,382 | 2 | 每交易日 | — |
| `fund_dividend` | 2026-12-28 | 4,070 | 1 | 每交易日 | — |
| `stock_dividend` | 2026-12-30 | 60,597 | 0 | 每交易日 | — |
| `events` | 2026-12-29 | 324,446 | 0 | 每周 | 缺口登记（覆盖声明止于 2026-11-28，滞后 31 天 > 30 天（meta/events/coverage.json）） |
| `stock_shares` | 2026-11-27 | 168,193 | 22 | 每周 | — |
| `implied_suspension` | 2026-12-29 | 48,184 | 0 | 每交易日 | — |
| `suspension_daily` | 2026-12-28 | 997,294 | 1 | 每交易日 | — |
| `new_share` | 2026-12-28 | 3,390 | 1 | 每周 | — |
| `name_history` | 2026-12-18 | 14,302 | 7 | 每交易日 | — |
| `fund_corporate_actions` | 2026-12-07 | 2,880 | 16 | 每月 | — |
| `universe_exclusions` | 2026-12-28 | 1,907 | 1 | 每周 | — |
| `etf_pool` | 2026-12-14 | 799 | 11 | 每月 | — |
| `stock_basic` | 2026-12-25 | 5,928 | 2 | 每交易日 | — |
| `cn_bond_index` | 2026-12-25 | 18,744 | 2 | 每周 | — |
| `cn_credit_yield_curve` | 2026-12-25 | 33,232 | 2 | 每周 | 停更登记（source_empty，since 2026-11-12） |
| `cn_treasury_yield_curve` | 2026-12-25 | 41,664 | 2 | 每周 | — |
| `cn_treasury_yield_10y` | 2026-12-25 | 5,496 | 2 | 每周 | — |
| `futures_continuous` | 2026-12-29 | 25,540 | 0 | 每交易日 | — |
| `futures_contracts` | 2026-12-21 | 1,012 | 6 | 每交易日 | — |
| `futures_roll_events` | 2026-12-11 | 511 | 12 | 每交易日 | — |
| `breadth_ma_daily` | 2026-12-29 | 8,687 | 0 | 每交易日 | — |
| `state_vector_daily` | 2026-12-29 | 8,858 | 0 | 每交易日 | — |
| `session_ledger` | 2026-10-31 | 74 | 42 | 每月 | — |
| `trading_calendar` | 2027-12-31 | 246 | 0 | 每月 | — |
| `index_valuation` | 2026-11-30 | 1,047 | 21 | 每月 | — |
| `etf_fee` | 2025-11-07 | 518 | 278 | 每月 | — |
| `index_weight_monthly` | 2026-11-30 | 377,727 | 21 | 每月 | — |
| `fund_share_change` | 2026-11-05 | 2,738 | 38 | 不定期 | — |
| `fund_adj_factor` | 2026-12-29 | 3,056,437 | 0 | 每交易日 | — |
| `factor_panel` | 2026-12-29 | 18,217,175 | 0 | 每交易日 | — |
| `fund_basic` | 2026-12-29 | 2,672 | 0 | 每交易日 | — |
| `st_namechange_intervals_tushare` | 2026-11-04 | 2,458 | 39 | 每周 | 停更登记（standby_source，since 2026-11-04） |
| `st_daily_intervals` | 2026-12-25 | 16,749 | 2 | 每交易日 | — |
| `etf_share_daily` | 2026-12-28 | 870,558 | 1 | 每交易日 | — |
| `index_valuation_daily` | 2026-12-29 | 19,580 | 0 | 每交易日 | — |
| `stock_moneyflow_daily` | 2026-12-29 | 14,379,100 | 0 | 每交易日 | — |
| `northbound_daily` | 2026-12-28 | 2,854 | 1 | 每交易日 | — |
