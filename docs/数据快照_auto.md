# 数据资产快照（自动生成）

> 本文件自动生成，勿手改（`python tools/data_asset_snapshot.py`，日更 `data_snapshot` 步骤按交易日刷新）。
> 生成时间：2026-12-30T17:08:59；数据根：`E:\code\python\quant\data\local_store`；滞后锚点：`2026-12-30`（行情末日）。
> 口径：契约表 53 张，每表一行；最新日期优先取 `src.data.quality.freshness` 的权威字段（未登记的表按契约日期列实测）；行数为磁盘 parquet 汇总；滞后交易日 = 最新日期到锚点的交易日数。

| 表名 | 最新日期 | 行数 | 滞后交易日数 | cadence | 是否登记缺口/停更 |
|---|---|---:|---:|---|---|
| `quotes_stock` | 2026-12-30 | 18,519,188 | 0 | 每交易日 | — |
| `quotes_fund` | 2026-12-30 | 3,058,727 | 0 | 每交易日 | — |
| `quotes_index` | 2026-12-30 | 4,845,159 | 0 | 每交易日 | — |
| `quotes_futures` | 2026-12-30 | 155,336 | 0 | 每交易日 | — |
| `st_daily` | 2026-12-30 | 16,899,230 | 0 | 每交易日 | — |
| `limit_daily` | 2026-12-30 | 16,341,984 | 0 | 每交易日 | — |
| `limit_reconcile_daily` | 2026-12-30 | 5,342 | 0 | 每交易日 | — |
| `margin_detail` | 2026-12-29 | 7,143,932 | 1 | 每交易日 | — |
| `valuation_daily` | 2026-12-30 | 18,222,760 | 0 | 每交易日 | — |
| `financials_income` | 2026-11-04 | 345,403 | 40 | 每季度 | — |
| `financials_balance` | 2026-11-02 | 330,928 | 42 | 每季度 | — |
| `financials_cashflow` | 2026-11-04 | 329,405 | 40 | 每季度 | — |
| `macro_market_margin` | 2026-12-29 | 8,137 | 1 | 每交易日 | — |
| `st_intervals` | 2026-12-25 | 2,447 | 3 | 每交易日 | — |
| `st_coverage` | 2026-12-25 | 5,937 | 3 | 每交易日 | — |
| `st_supplement_intervals` | 2026-12-23 | 27 | 5 | 每交易日 | — |
| `st_supplement_coverage` | 2026-12-25 | 2,382 | 3 | 每交易日 | — |
| `fund_dividend` | 2026-12-28 | 4,070 | 2 | 每交易日 | — |
| `stock_dividend` | 2026-12-30 | 60,599 | 0 | 每交易日 | — |
| `events` | 2026-12-30 | 324,478 | 0 | 每周 | — |
| `stock_shares` | 2026-11-27 | 168,193 | 23 | 每周 | — |
| `implied_suspension` | 2026-12-30 | 48,286 | 0 | 每交易日 | — |
| `suspension_daily` | 2026-12-29 | 997,319 | 1 | 每交易日 | — |
| `new_share` | 2026-12-28 | 3,390 | 2 | 每周 | — |
| `name_history` | 2026-12-18 | 14,302 | 8 | 每交易日 | — |
| `fund_corporate_actions` | 2026-12-07 | 2,880 | 17 | 每月 | — |
| `universe_exclusions` | 2026-12-28 | 1,907 | 2 | 每周 | — |
| `etf_pool` | 2026-12-28 | 800 | 2 | 每月 | — |
| `stock_basic` | 2026-12-30 | 5,928 | 0 | 每交易日 | — |
| `cn_bond_index` | 2026-12-25 | 18,744 | 3 | 每周 | — |
| `cn_credit_yield_curve` | 2026-12-25 | 33,232 | 3 | 每周 | 停更登记（source_empty，since 2026-11-12） |
| `cn_treasury_yield_curve` | 2026-12-25 | 41,664 | 3 | 每周 | — |
| `cn_treasury_yield_10y` | 2026-12-25 | 5,496 | 3 | 每周 | — |
| `futures_continuous` | 2026-12-30 | 25,550 | 0 | 每交易日 | — |
| `futures_contracts` | 2026-12-21 | 1,012 | 7 | 每交易日 | — |
| `futures_roll_events` | 2026-12-11 | 511 | 13 | 每交易日 | — |
| `breadth_ma_daily` | 2026-12-30 | 8,688 | 0 | 每交易日 | — |
| `state_vector_daily` | 2026-12-30 | 8,859 | 0 | 每交易日 | — |
| `session_ledger` | 2026-10-31 | 74 | 43 | 每月 | — |
| `trading_calendar` | 2027-12-31 | 246 | 0 | 每月 | — |
| `index_valuation` | 2026-11-30 | 1,047 | 22 | 每月 | — |
| `etf_fee` | 2025-11-07 | 518 | 279 | 每月 | — |
| `index_weight_monthly` | 2026-11-30 | 377,727 | 22 | 每月 | — |
| `fund_share_change` | 2026-11-05 | 2,738 | 39 | 不定期 | — |
| `fund_adj_factor` | 2026-12-30 | 3,058,727 | 0 | 每交易日 | — |
| `factor_panel` | 2026-12-30 | 18,222,760 | 0 | 每交易日 | — |
| `fund_basic` | 2026-12-30 | 2,673 | 0 | 每交易日 | — |
| `st_namechange_intervals_tushare` | 2026-11-04 | 2,458 | 40 | 每周 | 停更登记（standby_source，since 2026-11-04） |
| `st_daily_intervals` | 2026-12-25 | 16,749 | 3 | 每交易日 | — |
| `etf_share_daily` | 2026-12-29 | 871,318 | 1 | 每交易日 | — |
| `index_valuation_daily` | 2026-12-30 | 19,587 | 0 | 每交易日 | — |
| `stock_moneyflow_daily` | 2026-12-30 | 14,384,685 | 0 | 每交易日 | — |
| `northbound_daily` | 2026-12-29 | 2,855 | 1 | 每交易日 | — |
