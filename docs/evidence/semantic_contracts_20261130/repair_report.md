# 语义契约修复报告（2026-11-30）

全部改动可回滚：修复前已完整另存备份。

## 1. st_intervals

- 备份：`data/local_store/meta/st/st_intervals_backup_20261130.parquet`（修复前 2,393 行；2026-12-12 迁至 `backups/manual_snapshots/st_intervals_backup_20261130.parquet`，文件名不变）。
- 规则：同一 `(ts_code, start_date)` 保留区间最长的一行；删除 `end_date < start_date` 的倒挂 `*st` 记录。
- 影响：2,393 → 2,368 行，删除 25 行（对应 25 组同起点 st/*st 双记录）。
- 回滚：用备份覆盖原表即可。

## 2. stock_dividend

- 备份：`data/local_store/factors/stock_dividend_backup_20261130.parquet`（修复前 60,266 行）。
- source 分布（全表）：mysql_remote 52,536；akshare_fhps 4,408；sina_verified 1,755；akshare_pg 874；em_fhps_bulk 626；baostock_backfill_20261130 26；audit_fix_20261110* 20；交易所公告（cash=/share=）若干。
- 优先级（高→低）：交易所公告 > audit_fix_20261110* > sina_verified > akshare_* > mysql_remote > em_fhps_bulk；同来源再按 进度 > 公告日 > (cash+share) 取一行。
- 新主键：`(ts_code, ex_date, dividend_year, report_date, source)`。
- 影响：60,266 → 60,263 行，删除 3 行（同新主键冲突）；46 组旧主键重复中 40 组属不同报告期/计划、保留，3 组跨来源冲突按优先级、3 组同来源冲突按进度/完整度解决。
- `ex_date` 为空：700 行（619 只股票）登记为不可用于因子，清单
  `data/local_store/meta/registry/stock_dividend_exdate_unresolved_20261130.csv`，不删除。
- 回滚：用备份覆盖原表即可。

## 3. 37 个日期洞

不改数据。解释登记写入
`data/local_store/meta/trading_calendar/date_coverage_explanations.json`（50 条，含 13 条 ledger 已解释项）：
基金 31 日为 2004 年早期单基金/整表源端断档，指数 19 日为 1993 年周六伪缺口。A12 复核未解释 0。

## 4. pb 与 A11 已知缺口

- `valuation_daily.pb` 改为年份分段上限：`<=2017: 100%`（历史全空，登记基线）、
  `2018-2025: 2%`（实测最大 1.45%）、`>=2026: 0.5%`（实测 0.001%）。
- 976 行「因子变动无公司行为」登记清单：
  `data/local_store/meta/registry/a11_factor_without_action_20261130.csv`，本轮不硬补。

## 5. 最终状态

| 项 | 级别 | 结果 |
|---|---|---|
| A11 因子-公司行为 | info | 1,183 行（其中 976 行已登记已知缺口） |
| A12 日期覆盖 | error | 0 |
| A13 非空率（含分段） | error | 0 |
| A14 主键唯一 | error | 0 |
