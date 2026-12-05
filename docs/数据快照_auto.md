# 数据资产快照（自动生成）

> 本文件自动生成，勿手改（`python tools/data_asset_snapshot.py`，日更 `data_snapshot` 步骤按交易日刷新）。
> 生成时间：2026-12-04T17:47:38；数据根：`E:\code\python\quant\data\local_store`；滞后锚点：`2026-12-04`（行情末日）。
> 口径：契约表 47 张，每表一行；最新日期优先取 `src.data.quality.freshness` 的权威字段（未登记的表按契约日期列实测）；行数为磁盘 parquet 汇总；滞后交易日 = 最新日期到锚点的交易日数。

| 表名 | 最新日期 | 行数 | 滞后交易日数 | cadence | 是否登记缺口/停更 |
|---|---|---:|---:|---|---|
| `quotes_stock` | 2026-12-04 | 18,418,802 | 0 | 每交易日 | — |
| `quotes_fund` | 2026-12-04 | 3,017,727 | 0 | 每交易日 | — |
| `quotes_index` | 2026-12-04 | 4,816,565 | 0 | 每交易日 | — |
| `quotes_futures` | 2026-12-04 | 154,256 | 0 | 每交易日 | — |
| `st_daily` | 2026-12-04 | 16,798,792 | 0 | 每交易日 | — |
| `limit_daily` | 2026-12-04 | 16,241,598 | 0 | 每交易日 | — |
| `margin_detail` | 2026-12-03 | 7,063,042 | 1 | 每交易日 | — |
| `valuation_daily` | 2026-12-04 | 18,122,262 | 0 | 每交易日 | — |
| `financials_income` | 2026-11-02 | 344,784 | 24 | 每季度 | — |
| `financials_balance` | 2026-11-02 | 330,332 | 24 | 每季度 | — |
| `financials_cashflow` | 2026-11-02 | 328,786 | 24 | 每季度 | — |
| `macro_market_margin` | 2026-12-03 | 8,101 | 1 | 每交易日 | — |
| `st_intervals` | 2026-12-04 | 2,479 | 0 | 每交易日 | — |
| `st_coverage` | 2026-11-23 | 5,931 | 9 | 每交易日 | — |
| `st_supplement_intervals` | 2025-04-30 | 24 | 388 | 每交易日 | — |
| `st_supplement_coverage` | 2026-11-23 | 2,377 | 9 | 每交易日 | — |
| `fund_dividend` | 2026-12-04 | 3,938 | 0 | 每交易日 | — |
| `stock_dividend` | 2026-12-05 | 60,276 | 0 | 每交易日 | — |
| `events` | 2026-12-04 | 324,100 | 0 | 每周 | — |
| `stock_shares` | 2026-11-27 | 168,193 | 5 | 每周 | — |
| `implied_suspension` | 2026-12-04 | 46,482 | 0 | 每交易日 | — |
| `suspension_daily` | 2026-12-03 | 997,105 | 1 | 每交易日 | — |
| `new_share` | 2026-11-30 | 3,390 | 4 | 每周 | — |
| `name_history` | 2026-11-30 | 14,286 | 4 | 每交易日 | — |
| `fund_corporate_actions` | 2025-03-19 | 303 | 417 | 每月 | 停更登记（source_stalled，since 2025-03-19） |
| `universe_exclusions` | 2026-11-30 | 2,054 | 4 | 每周 | — |
| `etf_pool` | 2026-11-24 | 791 | 8 | 每月 | — |
| `stock_basic` | 2026-12-04 | 5,923 | 0 | 每交易日 | — |
| `cn_bond_index` | 2026-11-27 | 18,684 | 5 | 每周 | — |
| `cn_credit_yield_curve` | 2026-11-12 | 33,015 | 16 | 每周 | 停更登记（source_empty，since 2026-11-12） |
| `cn_treasury_yield_curve` | 2026-11-27 | 41,504 | 5 | 每周 | — |
| `cn_treasury_yield_10y` | 2026-11-30 | 5,477 | 4 | 每周 | — |
| `futures_continuous` | 2026-12-04 | 25,370 | 0 | 每交易日 | — |
| `futures_contracts` | 2026-12-01 | 1,003 | 3 | 每交易日 | — |
| `futures_roll_events` | 2026-11-23 | 506 | 9 | 每交易日 | — |
| `breadth_ma_daily` | 2026-12-04 | 8,670 | 0 | 每交易日 | — |
| `state_vector_daily` | 2026-12-04 | 8,841 | 0 | 每交易日 | — |
| `session_ledger` | 2026-10-31 | 74 | 25 | 每月 | — |
| `trading_calendar` | 2026-12-31 | 21 | 0 | 每月 | — |
| `index_valuation` | 2026-10-30 | 659 | 25 | 每月 | — |
| `etf_fee` | 2025-11-07 | 518 | 261 | 每月 | — |
| `index_weight_monthly` | 2026-10-30 | 375,727 | 25 | 每月 | — |
| `fund_share_change` | 2026-11-05 | 2,738 | 21 | 每交易日 | — |
| `fund_adj_factor` | 2026-12-04 | 3,017,727 | 0 | 每交易日 | — |
| `fund_basic` | 2026-12-04 | 2,651 | 0 | 每交易日 | — |
| `st_namechange_intervals_tushare` | 2026-11-04 | 2,458 | 22 | 每周 | 停更登记（standby_source，since 2026-11-04） |
| `st_daily_intervals` | 2026-12-04 | 16,765 | 0 | 每交易日 | — |
