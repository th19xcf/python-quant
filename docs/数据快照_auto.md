# 数据资产快照（自动生成）

> 本文件自动生成，勿手改（`python tools/data_asset_snapshot.py`，日更 `data_snapshot` 步骤按交易日刷新）。
> 生成时间：2026-12-21T17:19:06；数据根：`E:\code\python\quant\data\local_store`；滞后锚点：`2026-12-21`（行情末日）。
> 口径：契约表 53 张，每表一行；最新日期优先取 `src.data.quality.freshness` 的权威字段（未登记的表按契约日期列实测）；行数为磁盘 parquet 汇总；滞后交易日 = 最新日期到锚点的交易日数。

| 表名 | 最新日期 | 行数 | 滞后交易日数 | cadence | 是否登记缺口/停更 |
|---|---|---:|---:|---|---|
| `quotes_stock` | 2026-12-21 | 18,480,160 | 0 | 每交易日 | — |
| `quotes_fund` | 2026-12-21 | 3,042,737 | 0 | 每交易日 | — |
| `quotes_index` | 2026-12-21 | 4,831,130 | 0 | 每交易日 | — |
| `quotes_futures` | 2026-12-21 | 154,916 | 0 | 每交易日 | — |
| `st_daily` | 2026-12-21 | 16,860,160 | 0 | 每交易日 | — |
| `limit_daily` | 2026-12-21 | 16,302,956 | 0 | 每交易日 | — |
| `limit_reconcile_daily` | 2026-12-21 | 5,335 | 0 | 每交易日 | — |
| `margin_detail` | 2026-12-18 | 7,112,466 | 1 | 每交易日 | — |
| `valuation_daily` | 2026-12-21 | 18,183,669 | 0 | 每交易日 | — |
| `financials_income` | 2026-11-04 | 345,403 | 33 | 每季度 | — |
| `financials_balance` | 2026-11-02 | 330,928 | 35 | 每季度 | — |
| `financials_cashflow` | 2026-11-04 | 329,405 | 33 | 每季度 | — |
| `macro_market_margin` | 2026-12-18 | 8,123 | 1 | 每交易日 | — |
| `st_intervals` | 2026-12-15 | 2,445 | 4 | 每交易日 | — |
| `st_coverage` | 2026-12-18 | 5,935 | 1 | 每交易日 | — |
| `st_supplement_intervals` | 2026-12-15 | 26 | 4 | 每交易日 | — |
| `st_supplement_coverage` | 2026-12-18 | 2,381 | 1 | 每交易日 | — |
| `fund_dividend` | 2026-12-21 | 4,049 | 0 | 每交易日 | — |
| `stock_dividend` | 2026-12-22 | 60,590 | 0 | 每交易日 | — |
| `events` | 2026-12-21 | 324,279 | 0 | 每周 | — |
| `stock_shares` | 2026-11-27 | 168,193 | 16 | 每周 | — |
| `implied_suspension` | 2026-12-21 | 47,557 | 0 | 每交易日 | — |
| `suspension_daily` | 2026-12-18 | 997,201 | 1 | 每交易日 | — |
| `new_share` | 2026-12-21 | 3,390 | 0 | 每周 | — |
| `name_history` | 2026-12-18 | 14,302 | 1 | 每交易日 | — |
| `fund_corporate_actions` | 2026-12-07 | 2,880 | 10 | 每月 | — |
| `universe_exclusions` | 2026-12-21 | 1,908 | 0 | 每周 | — |
| `etf_pool` | 2026-12-14 | 795 | 5 | 每月 | — |
| `stock_basic` | 2026-12-21 | 5,926 | 0 | 每交易日 | — |
| `cn_bond_index` | 2026-12-18 | 18,729 | 1 | 每周 | — |
| `cn_credit_yield_curve` | 2026-12-18 | 33,197 | 1 | 每周 | 停更登记（source_empty，since 2026-11-12） |
| `cn_treasury_yield_curve` | 2026-12-18 | 41,624 | 1 | 每周 | — |
| `cn_treasury_yield_10y` | 2026-12-18 | 5,491 | 1 | 每周 | — |
| `futures_continuous` | 2026-12-21 | 25,480 | 0 | 每交易日 | — |
| `futures_contracts` | 2026-12-21 | 1,012 | 0 | 每交易日 | — |
| `futures_roll_events` | 2026-12-11 | 511 | 6 | 每交易日 | — |
| `breadth_ma_daily` | 2026-12-21 | 8,681 | 0 | 每交易日 | — |
| `state_vector_daily` | 2026-12-21 | 8,852 | 0 | 每交易日 | — |
| `session_ledger` | 2026-10-31 | 74 | 36 | 每月 | — |
| `trading_calendar` | 2026-12-31 | 21 | 0 | 每月 | — |
| `index_valuation` | 2026-11-30 | 1,047 | 15 | 每月 | — |
| `etf_fee` | 2025-11-07 | 518 | 272 | 每月 | — |
| `index_weight_monthly` | 2026-11-30 | 377,727 | 15 | 每月 | — |
| `fund_share_change` | 2026-11-05 | 2,738 | 32 | 每交易日 | — |
| `fund_adj_factor` | 2026-12-21 | 3,042,737 | 0 | 每交易日 | — |
| `factor_panel` | 2026-12-21 | 18,183,669 | 0 | 每交易日 | — |
| `fund_basic` | 2026-12-21 | 2,661 | 0 | 每交易日 | — |
| `st_namechange_intervals_tushare` | 2026-11-04 | 2,458 | 33 | 每周 | 停更登记（standby_source，since 2026-11-04） |
| `st_daily_intervals` | 2026-12-18 | 16,747 | 1 | 每交易日 | — |
| `etf_share_daily` | 2026-12-17 | 865,253 | 2 | 每交易日 | — |
| `index_valuation_daily` | 2026-12-18 | 19,531 | 1 | 每交易日 | — |
| `stock_moneyflow_daily` | 2026-12-18 | 14,340,011 | 1 | 每交易日 | — |
| `northbound_daily` | 2026-12-17 | 2,848 | 2 | 每交易日 | — |
