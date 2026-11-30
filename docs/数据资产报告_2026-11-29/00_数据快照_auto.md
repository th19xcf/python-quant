# 数据资产快照（自动生成）

> 本文件自动生成，勿手改（`python tools/data_asset_snapshot.py`，日更 `data_snapshot` 步骤按交易日刷新）。
> 生成时间：2026-11-30T09:55:47；数据根：`E:\code\python\quant\data\local_store`；滞后锚点：`2026-11-27`（行情末日）。
> 口径：契约表 47 张，每表一行；最新日期优先取 `src.data.quality.freshness` 的权威字段（未登记的表按契约日期列实测）；行数为磁盘 parquet 汇总；滞后交易日 = 最新日期到锚点的交易日数。

| 表名 | 最新日期 | 行数 | 滞后交易日数 | cadence | 是否登记缺口/停更 |
|---|---|---:|---:|---|---|
| `quotes_stock` | 2026-11-27 | 18,390,922 | 0 | 每交易日 | — |
| `quotes_fund` | 2026-11-27 | 3,006,360 | 0 | 每交易日 | — |
| `quotes_index` | 2026-11-27 | 4,809,983 | 0 | 每交易日 | — |
| `quotes_futures` | 2026-11-27 | 153,956 | 0 | 每交易日 | — |
| `st_daily` | 2026-11-27 | 16,770,900 | 0 | 每交易日 | — |
| `limit_daily` | 2026-11-27 | 16,213,718 | 0 | 每交易日 | — |
| `margin_detail` | 2026-11-26 | 7,040,581 | 1 | 每交易日 | — |
| `valuation_daily` | 2026-11-27 | 18,094,353 | 0 | 每交易日 | — |
| `financials_income` | 2026-11-02 | 344,784 | 19 | 每季度 | — |
| `financials_balance` | 2026-11-02 | 330,332 | 19 | 每季度 | — |
| `financials_cashflow` | 2026-11-02 | 328,786 | 19 | 每季度 | — |
| `macro_market_margin` | 2026-11-26 | 8,091 | 1 | 每交易日 | — |
| `st_intervals` | 2026-11-26 | 2,331 | 1 | 每交易日 | — |
| `st_coverage` | 2026-11-23 | 5,931 | 4 | 每交易日 | — |
| `st_supplement_intervals` | 2025-04-30 | 24 | 383 | 每交易日 | — |
| `st_supplement_coverage` | 2026-11-23 | 2,377 | 4 | 每交易日 | — |
| `fund_dividend` | 2026-11-27 | 3,925 | 0 | 每交易日 | — |
| `stock_dividend` | 2026-11-28 | 60,240 | 0 | 每交易日 | — |
| `events` | 2026-11-27 | 323,976 | 0 | 每周 | — |
| `stock_shares` | 2026-11-27 | 168,193 | 0 | 每周 | — |
| `implied_suspension` | 2026-11-27 | 46,048 | 0 | 每交易日 | — |
| `suspension_daily` | 2026-11-26 | 997,055 | 1 | 每交易日 | — |
| `new_share` | 2026-11-29 | 3,390 | 0 | 每周 | — |
| `name_history` | 2026-11-30 | 14,286 | 0 | 每交易日 | — |
| `fund_corporate_actions` | 2025-03-19 | 299 | 412 | 每月 | 停更登记（source_stalled，since 2025-03-19） |
| `universe_exclusions` | 2026-11-27 | 2,047 | 0 | 每周 | — |
| `etf_pool` | 2026-11-24 | 789 | 3 | 每月 | — |
| `stock_basic` | 2026-11-26 | 5,921 | 1 | 每交易日 | — |
| `cn_bond_index` | 2026-11-27 | 18,684 | 0 | 每周 | — |
| `cn_credit_yield_curve` | 2026-11-12 | 33,015 | 11 | 每周 | 停更登记（source_empty，since 2026-11-12） |
| `cn_treasury_yield_curve` | 2026-11-27 | 41,504 | 0 | 每周 | — |
| `cn_treasury_yield_10y` | 2026-11-27 | 5,476 | 0 | 每周 | — |
| `futures_continuous` | 2026-11-27 | 25,320 | 0 | 每交易日 | — |
| `futures_contracts` | 2026-11-23 | 1,002 | 4 | 每交易日 | — |
| `futures_roll_events` | 2026-11-23 | 506 | 4 | 每交易日 | — |
| `breadth_ma_daily` | 2026-11-27 | 8,665 | 0 | 每交易日 | — |
| `state_vector_daily` | 2026-11-27 | 8,836 | 0 | 每交易日 | — |
| `session_ledger` | 2026-10-31 | 74 | 20 | 每月 | — |
| `trading_calendar` | 2026-12-31 | 24 | 0 | 每月 | — |
| `index_valuation` | 2026-10-30 | 659 | 20 | 每月 | — |
| `etf_fee` | 2025-11-07 | 518 | 256 | 每月 | 停更登记（manual_not_wired，since 2025-11-07） |
| `index_weight_monthly` | 2026-10-30 | 375,727 | 20 | 每月 | — |
| `fund_share_change` | 2026-11-05 | 2,738 | 16 | 每交易日 | — |
| `fund_adj_factor` | 2026-11-27 | 3,006,360 | 0 | 每交易日 | — |
| `fund_basic` | 2026-11-26 | 2,648 | 1 | 每交易日 | — |
| `st_namechange_intervals_tushare` | 2026-11-04 | 2,458 | 17 | 每周 | 停更登记（standby_source，since 2026-11-04） |
| `st_daily_intervals` | 2026-11-26 | 16,278 | 1 | 每交易日 | — |
