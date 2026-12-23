# 三只标的 ex_date 回填与登记表重生成（2026-12-23）

**结论**：`603435.SH` / `688835.SH` / `920138.BJ` 的 `ex_date` 已由本地源 `em_fhps_bulk` 承载于 `data/local_store/factors/stock_dividend.parquet`，本轮核对逐条命中、无手工补值；`stock_dividend_exdate_unresolved_20261130.csv` 按「该 (ts_code, report_date) 键下所有行均已带 ex_date」重生成，700 → 423 行（删除 277）。

## 一、取值与源证据

源文件：`data/local_store/factors/stock_dividend.parquet`（60,593 行，`source=em_fhps_bulk`）。
记录键：`(ts_code, report_date=2026-09-30, dividend_year=2026)`；行号为本轮直读该 parquet 的 0 基行索引，可用下方复现命令逐行复核。

| ts_code | parquet 行号 | report_date | record_date | notice_date | ex_date | cash_div | progress |
|---|---|---|---|---|---|---|---|
| 603435.SH | 52498 | 2026-09-30 | 2026-12-24 | 2026-12-18 | 2026-12-25 | 0.13 | 实施分配 |
| 688835.SH | 58372 | 2026-09-30 | 2026-12-28 | 2026-12-19 | 2026-12-29 | 0.40 | 实施分配 |
| 920138.BJ | 58713 | 2026-09-30 | 2026-12-09 | 2026-12-03 | 2026-12-10 | 0.35 | 实施分配 |

三只的 `notice_date`（实施公告日）分别为 2026-12-18 / 2026-12-19 / 2026-12-03，与 `work/三项数据可补性核查_2026-12-23.md` 第二节一致；`work` 报告记录 2026-12-12「缺 ex_date」已由源端实施公告补齐，本轮核实无误，**未新写任何无源值**。

## 二、登记表重生成判据

判据：`stock_dividend.parquet` 中同一 `(ts_code, report_date)` 键下所有行 `ex_date` 均非空 → 视为已可用，移出清单；任一行为空 → 保留（清单按 `(ts_code, report_date)` 粒度作白名单，若仅按「存在一行有值」就删除，会放走同键下仍缺除权日的重复行，制造误报）。

- 原清单 700 行（唯一键 404 个，本身含同键重复行，非本轮引入）。
- 本轮删除 277 行（含 603435.SH / 688835.SH / 920138.BJ），保留 423 行。
- 原文件已留快照 `data/local_store/meta/registry/stock_dividend_exdate_unresolved_20261130.csv.bak_20261223`。
- 读取方 `src/data/quality/limit_residual.py:260` 与 `tools/limit_residual_check.py:52` 的路径未变，无需改代码。

## 三、校验结果

| 项 | 结果 |
|---|---|
| `scan_missing_exdate_from_store(asof=2026-12-23)` 违规 | 2 行 |
| 已实施行（实施分配/实施/已实施）`ex_date` 空 | 0 / 39039 行 |
| 全表 `ex_date` 空 | 460 行（均为预披露/董事会决议/已否决等未实施档，非缺口） |
| 三只记录 | 均已带 `ex_date`，`source=em_fhps_bulk` |

## 四、未做的事与影响面

- **未重算复权因子**：603435.SH（12-25）、688835.SH（12-29）除权日未到，`stock_adj_factor` 现行 qfq/hfq=1.0 属正确状态，除权日由日更链路按既有规则重算；920138.BJ 已于 2026-12-10 重算（qfq 0.98646→1.0，hfq 1.013725）。本轮不改因子、不改 `limit_daily`、不触发任何除权账本重算。
- **股票池影响**：603435/688835 此前以 `EX_DATE_MISSING` 被排除（见 `docs/evidence/a67ffee75bd3_2026-12-14/universe_excluded.csv`）；清单清洗后，下次 universe 重建将不再排除这两只，股票池成员变化需在 `docs/数据收口定版_2026-11-22.md` 与 `docs/数据缺口登记.md` 就地更新一句（沿用既有「按现行 ex_date 空集重算登记表」口径，非口径变更）。

## 五、复现命令

```powershell
.venv\Scripts\python.exe tools\limit_residual_check.py check --scope all --asof 2026-12-23
```
