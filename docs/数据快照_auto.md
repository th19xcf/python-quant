# 数据资产快照（自动生成）

> 本文件自动生成，勿手改（`python tools/data_asset_snapshot.py`，日更 `data_snapshot` 步骤按交易日刷新）。
> 生成时间：2026-12-15T17:04:03；数据根：`E:\code\python\quant\data\local_store`；滞后锚点：`2026-12-15`（行情末日）。
> 口径：契约表 49 张，每表一行；最新日期优先取 `src.data.quality.freshness` 的权威字段（未登记的表按契约日期列实测）；行数为磁盘 parquet 汇总；滞后交易日 = 最新日期到锚点的交易日数。

| 表名 | 最新日期 | 行数 | 滞后交易日数 | cadence | 是否登记缺口/停更 |
|---|---|---:|---:|---|---|
| `quotes_stock` | 2026-12-15 | 18,457,854 | 0 | 每交易日 | — |
| `quotes_fund` | 2026-12-15 | 3,033,636 | 0 | 每交易日 | — |
| `quotes_index` | 2026-12-15 | 4,825,803 | 0 | 每交易日 | — |
| `quotes_futures` | 2026-12-15 | 154,676 | 0 | 每交易日 | — |
| `st_daily` | 2026-12-15 | 16,837,853 | 0 | 每交易日 | — |
| `limit_daily` | 2026-12-15 | 16,280,650 | 0 | 每交易日 | — |
| `limit_reconcile_daily` | 2026-12-15 | 5,331 | 0 | 每交易日 | — |
| `margin_detail` | 2026-12-14 | 7,094,493 | 1 | 每交易日 | — |
| `valuation_daily` | 2026-12-15 | 18,161,339 | 0 | 每交易日 | — |
| `financials_income` | 2026-11-04 | 344,807 | 29 | 每季度 | — |
| `financials_balance` | 2026-11-02 | 330,332 | 31 | 每季度 | — |
| `financials_cashflow` | 2026-11-04 | 328,809 | 29 | 每季度 | — |
| `macro_market_margin` | 2026-12-14 | 8,115 | 1 | 每交易日 | — |
| `st_intervals` | 2026-12-15 | 2,482 | 0 | 每交易日 | — |
| `st_coverage` | 2026-12-08 | 5,931 | 5 | 每交易日 | — |
| `st_supplement_intervals` | 2025-04-30 | 24 | 395 | 每交易日 | — |
| `st_supplement_coverage` | 2026-11-23 | 2,377 | 16 | 每交易日 | — |
| `fund_dividend` | 2026-12-16 | 4,025 | 0 | 每交易日 | — |
| `stock_dividend` | 2026-12-15 | 60,615 | 0 | 每交易日 | — |
| `events` | 2026-12-15 | 324,235 | 0 | 每周 | — |
| `stock_shares` | 2026-11-27 | 168,193 | 12 | 每周 | — |
| `implied_suspension` | 2026-12-15 | 47,129 | 0 | 每交易日 | — |
| `suspension_daily` | 2026-12-14 | 997,158 | 1 | 每交易日 | — |
| `new_share` | 2026-12-14 | 3,390 | 1 | 每周 | — |
| `name_history` | 2026-11-30 | 14,286 | 11 | 每交易日 | — |
| `fund_corporate_actions` | 2026-12-07 | 2,880 | 6 | 每月 | — |
| `universe_exclusions` | 2026-12-14 | 1,896 | 1 | 每周 | — |
| `etf_pool` | 2026-12-14 | 795 | 1 | 每月 | — |
| `stock_basic` | 2026-12-15 | 5,925 | 0 | 每交易日 | — |
| `cn_bond_index` | 2026-12-11 | 18,714 | 2 | 每周 | — |
| `cn_credit_yield_curve` | 2026-12-11 | 33,162 | 2 | 每周 | 停更登记（source_empty，since 2026-11-12） |
| `cn_treasury_yield_curve` | 2026-12-11 | 41,584 | 2 | 每周 | — |
| `cn_treasury_yield_10y` | 2026-12-11 | 5,486 | 2 | 每周 | — |
| `futures_continuous` | 2026-12-15 | 25,440 | 0 | 每交易日 | — |
| `futures_contracts` | 2026-12-14 | 1,007 | 1 | 每交易日 | — |
| `futures_roll_events` | 2026-12-11 | 511 | 2 | 每交易日 | — |
| `breadth_ma_daily` | 2026-12-15 | 8,677 | 0 | 每交易日 | — |
| `state_vector_daily` | 2026-12-15 | 8,848 | 0 | 每交易日 | — |
| `session_ledger` | 2026-10-31 | 74 | 32 | 每月 | — |
| `trading_calendar` | 2026-12-31 | 21 | 0 | 每月 | — |
| `index_valuation` | 2026-11-30 | 662 | 11 | 每月 | — |
| `etf_fee` | 2025-11-07 | 518 | 268 | 每月 | — |
| `index_weight_monthly` | 2026-11-30 | 377,727 | 11 | 每月 | — |
| `fund_share_change` | 2026-11-05 | 2,738 | 28 | 每交易日 | — |
| `fund_adj_factor` | 2026-12-15 | 3,033,636 | 0 | 每交易日 | — |
| `factor_panel` | 2026-12-15 | 18,150,175 | 0 | 每交易日 | — |
| `fund_basic` | 2026-12-15 | 2,654 | 0 | 每交易日 | — |
| `st_namechange_intervals_tushare` | 2026-11-04 | 2,458 | 29 | 每周 | 停更登记（standby_source，since 2026-11-04） |
| `st_daily_intervals` | 2026-12-15 | 16,768 | 0 | 每交易日 | — |
