# 数据资产快照（自动生成）

> 本文件自动生成，勿手改（`python tools/data_asset_snapshot.py`，日更 `data_snapshot` 步骤按交易日刷新）。
> 生成时间：2026-12-28T17:15:52；数据根：`E:\code\python\quant\data\local_store`；滞后锚点：`2026-12-28`（行情末日）。
> 口径：契约表 53 张，每表一行；最新日期优先取 `src.data.quality.freshness` 的权威字段（未登记的表按契约日期列实测）；行数为磁盘 parquet 汇总；滞后交易日 = 最新日期到锚点的交易日数。

| 表名 | 最新日期 | 行数 | 滞后交易日数 | cadence | 是否登记缺口/停更 |
|---|---|---:|---:|---|---|
| `quotes_stock` | 2026-12-28 | 18,508,035 | 0 | 每交易日 | — |
| `quotes_fund` | 2026-12-28 | 3,054,145 | 0 | 每交易日 | — |
| `quotes_index` | 2026-12-28 | 4,842,510 | 0 | 每交易日 | — |
| `quotes_futures` | 2026-12-28 | 155,216 | 0 | 每交易日 | — |
| `st_daily` | 2026-12-28 | 16,888,059 | 0 | 每交易日 | — |
| `limit_daily` | 2026-12-28 | 16,330,831 | 0 | 每交易日 | — |
| `limit_reconcile_daily` | 2026-12-28 | 5,340 | 0 | 每交易日 | — |
| `margin_detail` | 2026-12-25 | 7,134,940 | 1 | 每交易日 | — |
| `valuation_daily` | 2026-12-28 | 18,211,590 | 0 | 每交易日 | — |
| `financials_income` | 2026-11-04 | 345,403 | 38 | 每季度 | — |
| `financials_balance` | 2026-11-02 | 330,928 | 40 | 每季度 | — |
| `financials_cashflow` | 2026-11-04 | 329,405 | 38 | 每季度 | — |
| `macro_market_margin` | 2026-12-25 | 8,133 | 1 | 每交易日 | — |
| `st_intervals` | 2026-12-25 | 2,447 | 1 | 每交易日 | — |
| `st_coverage` | 2026-12-25 | 5,937 | 1 | 每交易日 | — |
| `st_supplement_intervals` | 2026-12-23 | 27 | 3 | 每交易日 | — |
| `st_supplement_coverage` | 2026-12-25 | 2,382 | 1 | 每交易日 | — |
| `fund_dividend` | 2026-12-28 | 4,070 | 0 | 每交易日 | — |
| `stock_dividend` | 2026-12-28 | 60,596 | 0 | 每交易日 | — |
| `events` | 2026-12-28 | 324,407 | 0 | 每周 | — |
| `stock_shares` | 2026-11-27 | 168,193 | 21 | 每周 | — |
| `implied_suspension` | 2026-12-28 | 48,077 | 0 | 每交易日 | — |
| `suspension_daily` | 2026-12-25 | 997,279 | 1 | 每交易日 | — |
| `new_share` | 2026-12-28 | 3,390 | 0 | 每周 | — |
| `name_history` | 2026-12-18 | 14,302 | 6 | 每交易日 | — |
| `fund_corporate_actions` | 2026-12-07 | 2,880 | 15 | 每月 | — |
| `universe_exclusions` | 2026-12-28 | 1,907 | 0 | 每周 | — |
| `etf_pool` | 2026-12-14 | 799 | 10 | 每月 | — |
| `stock_basic` | 2026-12-25 | 5,928 | 1 | 每交易日 | — |
| `cn_bond_index` | 2026-12-25 | 18,744 | 1 | 每周 | — |
| `cn_credit_yield_curve` | 2026-12-25 | 33,232 | 1 | 每周 | 停更登记（source_empty，since 2026-11-12） |
| `cn_treasury_yield_curve` | 2026-12-25 | 41,664 | 1 | 每周 | — |
| `cn_treasury_yield_10y` | 2026-12-25 | 5,496 | 1 | 每周 | — |
| `futures_continuous` | 2026-12-28 | 25,530 | 0 | 每交易日 | — |
| `futures_contracts` | 2026-12-21 | 1,012 | 5 | 每交易日 | — |
| `futures_roll_events` | 2026-12-11 | 511 | 11 | 每交易日 | — |
| `breadth_ma_daily` | 2026-12-28 | 8,686 | 0 | 每交易日 | — |
| `state_vector_daily` | 2026-12-28 | 8,857 | 0 | 每交易日 | — |
| `session_ledger` | 2026-10-31 | 74 | 41 | 每月 | — |
| `trading_calendar` | 2026-12-31 | 21 | 0 | 每月 | — |
| `index_valuation` | 2026-11-30 | 1,047 | 20 | 每月 | — |
| `etf_fee` | 2025-11-07 | 518 | 277 | 每月 | — |
| `index_weight_monthly` | 2026-11-30 | 377,727 | 20 | 每月 | — |
| `fund_share_change` | 2026-11-05 | 2,738 | 37 | 不定期 | — |
| `fund_adj_factor` | 2026-12-28 | 3,054,145 | 0 | 每交易日 | — |
| `factor_panel` | 2026-12-28 | 18,211,590 | 0 | 每交易日 | — |
| `fund_basic` | 2026-12-28 | 2,671 | 0 | 每交易日 | — |
| `st_namechange_intervals_tushare` | 2026-11-04 | 2,458 | 38 | 每周 | 停更登记（standby_source，since 2026-11-04） |
| `st_daily_intervals` | 2026-12-25 | 16,749 | 1 | 每交易日 | — |
| `etf_share_daily` | 2026-12-25 | 869,799 | 1 | 每交易日 | — |
| `index_valuation_daily` | 2026-12-28 | 19,573 | 0 | 每交易日 | — |
| `stock_moneyflow_daily` | 2026-12-28 | 14,373,515 | 0 | 每交易日 | — |
| `northbound_daily` | 2026-12-24 | 2,853 | 2 | 每交易日 | — |
