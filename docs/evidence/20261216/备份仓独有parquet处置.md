# 备份仓独有 parquet 处置 + 等外部三项裁决（2026-12-16）

> 全程只读采集，未删改主仓与备份仓，未 reset / 未强推。
> 复跑脚本：`work/tmp_window_probe_20261216.py`、`work/tmp_window_probe2_20261216.py`（只读，polars + `tools.backup_root`）。

## 一、退市股历史三表：进不进回测 / L3 窗口

| 池 | 定义 | 标的数 | 时间范围 | 含退市股 |
|---|---|---:|---|---|
| 回测 all_market | `data/local_store/quotes/stock/**/*.parquet` 全量文件名（`src/backtest/runner/compute.py:54-77`） | 5925 | 1990-12-19~2026-12-31 | **是**（`stock_basic` 340 只退市股 340/340 都有行情文件） |
| L3 `ts_long_flat` 族（510050） | `frozen.json` universe | 1（510050.SH） | 2010-01-04~2026-12-04 | 否 |
| L3 `cs_*` 四族（cs-200 / turnover20 / ep / ep-neutral） | 各 `frozen.json` universe | 5493~5495 | 2010-01-01~2026-12-11/14 | **是**（清单含 000005.SZ、000004.SZ 等退市码） |

缺口复现（口径：某退市股在该截面年份内 income/balance/cashflow 任一无 `end_date`）：

| 截面 | 缺三表只数 |
|---|---:|
| 2010-12-31 | 136 |
| 2015-12-31 | 100 |
| 2020-12-31 | 126 |

- 去重 184 只；其中 **113 只落在 cs 冻结池内**，71 只不在池（多为 2010 年前退市、无窗口内行情）。
- **结论：进窗口。** 择时族（510050 单 ETF）不受影响；横截面四族的窗口自 2010-01-01 起，退市股在存续期内参与截面（`tools/l3_windows.py:174` 已有 `delisted_in_window` 分支），其 2010 年后缺三表会直接造成该截面 EP/规模类因子缺值 → 截面样本被静默剔除。
- **最小补数范围**：仅补「在 cs 冻结池内 113 只 × 对应截面年份 3 表」，其余 71 只不补。补法按 2026-12-16 判定走巨潮/新浪网页解析路径（结构化接口确认不可得），仍按 DG-35 一次窗口执行。

## 二、94 只「缺上市后首期报告」：先补 / 暂缓

- 判定前置：这批标的凡有行情即在 all_market 与 cs 冻结池内，窗口 2010-01-01 之后 → **落在窗口内，结论为先补**。
- 按「首个 `end_date` 晚于 `list_date` ≥2 年」复现口径得 **23 只**（上市年份 1991–1998，22 只在 cs 池），与传述「94 只」不一致；原始清单文件 `docs/evidence/20261216/上市前财务盘点_2026-12-16.csv` 在当前工作区不存在，无法逐只对齐。
- 建议：先按原口径把 94 只清单落盘（`docs/evidence/20261216/`），再按清单逐只补首期报告；不按 23 只口径擅自缩范围。

## 三、备份仓独有 parquet：现状与判定

**前提修正**：2026-12-12 审计记载的 3 件（`data/local_store/meta/st/st_intervals_backup_20261121.parquet`、`st_intervals_backup_20261130.parquet`、`meta/st/raw/reviewed_coverage_backup_20261207.parquet`）**当前在备份仓已不存在**（逐个 `os.path.exists` 均 False），主仓侧前两件已在 `backups/manual_snapshots/`，属「已同步完成」，无需处置。

备份仓当前独有 parquet 实测：

| 项 | 值 |
|---|---|
| 备份仓独有 parquet 总数 | 164（另有 `_external_inputs/**` 5,758 件，属外部输入快照，不在本次范围） |
| 主体内容 | `backups/critical_assets/data/local_store/factors/rebuild/stock_dividend_parts/*.parquet` 46 件分片，另有一套 1:1 副本在 `_archived_orphans/` 下 |
| 大小 / 生成时间 | 分片合计 1.24 MB；mtime 2026-11-05 00:28 |
| 生成脚本 | `tools/collect_stock_dividend.py`（`stock_dividend_parts` 分片 → 合并为 `factors/stock_dividend.parquet`） |
| 主仓对应成品 | `data/local_store/factors/stock_dividend.parquet` 存在（分片属中间产物，主仓已清） |
| 内容摘要 | `20150630.parquet` rows=3、`20260930.parquet` rows=241；列 `symbol/name/dividend_year/report_date/record_date/ex_date/cash_div/share_div/…/ts_code`；主键样例 `920627.BJ`（力王股份，2015 中期分配） |
| sha256 样例 | `20150630`=`c4d9db12b063…`、`20260930`=`4f0ae999b230…` |
| 可再生产 | 是（同源同脚本可重跑；成品仍在主仓与备份仓） |

- **判定：可再生中间产物 → 建议删除（备份仓）**。
- **本次未执行删除**：追加授权点名的是「3 个文件」，实际独有内容为 164 件（含 `_archived_orphans` 副本）/46 件分片目录，超出点名范围；按红线「删除备份目录内容需点名到具体文件或子目录」，改为报告并等待点名（点名串例：`backups/critical_assets/{data,_archived_orphans}/data/local_store/factors/rebuild/stock_dividend_parts/`）。
- **对账**：本仓 parquet 106,595 件 / 备份仓 48,457 件；备份仓独有 5,922（其中 5,758 为 `_external_inputs`、164 为上述分片）；主仓独有 64,060（`critical_assets` 按设计仅收 factors 子集，quotes/limit 不在内）。删除前「多余 0」不成立，属已知设计差集，非漂移。
