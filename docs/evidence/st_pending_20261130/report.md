# ST 两笔待证核查（2026-11-30）

## 结论摘要

| 对象 | 核查前 | 核查后 | 变化 |
|---|---|---|---|
| ST 开区间（原 315 条清单） | 315 条 | 200 条仍在开（195 条确认仍 ST + 5 条 uncertain） | 闭合 115 条 |
| ST 开区间（`st_intervals.parquet` 实际 open 行） | 316 行 | 201 行（196 行确认 + 5 行 uncertain） | 闭合 115 行 |
| limit-check 剩余 204 行 | 43 行标「ST 标签待证」+ 161 行历史缺口 | 0 行 ST 标签数据错误；204 行全部按 A5 类目归因（72+41+40+21+15+7+5+3） | 见 §2 |

> 核查后的 `open_intervals_pending.csv` 只登记 5 条 uncertain；195 条已确认仍 ST 的记录不再留在待证清单，避免把已核实项继续挂起。

- 315 条开区间中，**115 条有可核证据应闭合**：106 条为「退市时仍戴帽」→ 闭合到 `stock_basic.delist_date`；9 条为「退市整理期已改非 ST 简称」→ 闭合到该简称生效日前一天。
- 196 条确认仍开（表内口径；含不在原 315 清单的 `600745.SH`，原清单口径为 195 条）：193 条当前简称/最新快照仍为 ST；3 条（`000820.SZ`/`300500.SZ`/`300670.SZ`）名史表停在旧非 ST 简称，但 `stock_basic.name` 与 2026-11-27 快照均为 ST，按快照保留开区间。
- 5 条证据不足，保留开区间并登记 `uncertain`，**没有默认按 5% 处理**。
- 43 行「ST 标签待证」：**0 行是 ST 标签数据错误**，问题在限幅归因；39 行 A5 归因 `delist_consolidation`（退市程序 10%），3 行 `resume_short_suspension`，1 行 `g_share_reform`。注意 A5 的 43 行与本报告的 43 行不是同一集合，仅重叠 39 行（见 §2.1）。
- 161 行余量按 A5 类目拆分（见 §2.2），不再笼统称「历史缺口」；204 行逐行 join A5 归因，204/204 命中。

## 1. 315 条 ST 开区间

### 1.1 判定规则（逐条落证据）

| 情形 | 判定 | 闭合日写法 |
|---|---|---|
| 已退市（`stock_basic.status='D'`）且末代简称仍为 ST/*ST | ST 状态持续到退市，区间应闭合 | `close_date = delist_date + 1`（区间末日 = 退市日） |
| 已退市且简称已改为「退市XX」等非 ST | 戴帽止于改名前一日 | `close_date = 非ST简称 start_date` |
| 仍在市且当前简称或最新快照仍为 ST | 确实仍未摘帽 | 保留开区间 |
| 仍在市但已有非 ST 简称接续 | 漏闭合 | `close_date = 非ST简称 start_date` |
| 无 `stock_basic`、无简称史、无行情可核 | 证据不足 | 保留开区间，登记 `uncertain_no_evidence` |

证据优先级：`meta/stock_basic.parquet`（`status`/`delist_date`/当前简称）→ `meta/st/raw/namechange_tushare_20261121.parquet`（tushare 名称变更，覆盖至 2026-11-25）→ `meta/name_history.parquet` → `meta/st_status/st_status_history.parquet` 最新快照（2026-11-27）。不使用 `st_price_inferred` 等推断源作为闭合证据。

### 1.2 闭合构成（115 条）

| 类别 | 条数 | 证据 |
|---|---|---|
| `delist_still_st`：退市时仍戴帽 | 106 | `stock_basic.delist_date` + 退市时简称 |
| `delist_name_change`：退市整理期改非 ST 简称 | 9 | `namechange` 的「退市XX」生效日 |
| 合计 | 115 | 明细见 `open_interval_closures.csv` |

复核：逐条比对 115 个 `close_date`，正式表中对应区间末日均等于 `close_date - 1`，且无残留 open 行；2026-11-30 17:06 日更 `st` 步重建后仍为 2,477 行 / 201 open，`600745.SH` 的 2026-11-03 锚点保留。

示例：
- `000005.SZ`：开区间起点 2021-05-06，`stock_basic.delist_date=2024-03-05`，退市时简称仍为 ST → 闭合日 2024-03-06（区间末日 2024-03-05）。
- `600401.SH`：2017-04-30 开区间，2022-... 退市；简称在 2019-05-27 改为「退市海润」→ 闭合到 2019-05-26。
- `600086.SH`（任务举例）：本轮前已由 `tools/fix_st_open_intervals.py` 按 tushare 名史闭合为 `2005-03-29..2006-06-04`，并补 `2020-06-24..2021-01-20` 段；本轮复核无新的开口。

### 1.3 保留开区间（196 条）

- 193 条：`stock_basic.status='L'` 且当前简称或 2026-11-27 快照为 `st`。其中包含 `600745.SH`（2026-11-03 起 `*ST闻泰`）——它不在原 315 条清单内，故原清单口径保留 195 条；名史显示 2026-05-06 已戴帽，但 2026-05-06..2026-11-02 段缺失，见 §4。
- 3 条：`000820.SZ`/`300500.SZ`/`300670.SZ`。名史表最后一行为 2026-07 的非 ST 简称（数据截断），但 `stock_basic.name` 为 `ST节能`/`ST启设`/`ST大烨`，2026-11-27 快照 `status=st`，按快照保留开区间。

### 1.4 证据不足（5 条，保留 uncertain）

| 代码 | 理由 |
|---|---|
| `000765.SZ` | 无 `stock_basic`、无 2003 年后简称、无行情文件 |
| `839680.BJ` | 无 `stock_basic`、无简称史、无行情文件 |
| `900951.SH` | B 股，无 `stock_basic`/简称史/行情文件 |
| `900957.SH` | 同上 |
| `920575.SH` | 后缀疑似错误：`920575.BJ` 已由快照确认为 `*ST康乐`；`.SH` 行无独立证据 |

这 5 条只登记在 `open_intervals_pending.csv`（`reason=uncertain_no_evidence`），不闭合、不写 5% 默认值。

## 2. limit-check 剩余 204 行

### 2.1 43 行「ST 标签待证」复核：归因问题，不是标签错误

结论先说：**43 行中没有 1 行是 ST 标签数据错误**；争议来自**限幅归因**——旧口径把 `*欣泰`/`*金亚` 按 ST 5% 处理，交易所实际按退市程序 10% 限幅。A5 报告把这批行改判为 `delist_consolidation`（退市整理/退市程序）是正确的；本报告此前写成「43/43 ST 标签正确」措辞不准确，现统一为「0 行标签错误 + 按 A5 类目归因」。

43 行的来源没有变：42 行由 `tushare_namechange_reviewed` 覆盖 + 1 行 `000615.SZ` 由开区间覆盖。与 A5 的对应关系：

| A5 类目 | 行数 | 代码/简称 | 说明 |
|---|---:|---|---|
| `delist_consolidation` | 39 | 300372 `*欣泰` 18 + 300028 `*金亚` 21 | 名称不含 "ST"；2018 年前创业板用 `*XX` 标退市风险，旧 ST 前缀规则会把它误判成 ST 5%；交易所实际按退市程序 10% 限幅 |
| `resume_short_suspension` | 3 | 600053 `ST江纸`、600890 `*ST中房`、000615 `*ST美谷` | 停牌 4~24 日后复牌，复牌日价格基准重估；600053/600890 同时伴随 S→无 S 的股改更名 |
| `g_share_reform` | 1 | 600753 `ST冰熊` | 股改复牌 |
| 合计 | 43 | | 0 行 ST 标签数据错误 |

**两个「43」不是同一组，不能混用**：
- A5 的 43 行 = A5 全量违法集（1,646 行）中 `300372.SZ` 20 行 + `300028.SZ` 23 行，全部 `delist_consolidation`。
- 本报告的 43 行 = limit-check 204 行中的 42 行 reviewed + 1 行 open；其中 39 行与 A5 的 43 行重叠，另 4 行为 600053/600890/600753/000615。
- A5 比本报告多出的 4 行（2016-07-12、2016-08-22、2018-06-27、2018-08-07）已被 limit-check 的退市整理/ST 切换/长停白名单豁免，不在 204 内；因此 A5=43、本报告=43 是口径不同，不是结论冲突。

### 2.2 161 行余量按 A5 类目拆分

161 行 = 204 − 43。按 A5 归因，它不是笼统的「无法解释的历史缺口」，而是：

| A5 类目 | 行数 |
|---|---:|
| `resume_short_suspension` | 69 |
| `ex_rights_unrecorded` | 40 |
| `st_band_mismatch` | 21 |
| `g_share_reform` | 14 |
| `prev_close_rounding` | 7 |
| `bse_neeq_era` | 5 |
| `ex_rights` | 3 |
| `delist_consolidation` | 2 |
| 合计 | 161 |

其中 `st_band_mismatch` 21 行仍是 A5 标为 `backfill` 的待补事件（重整/风险警示切换），不是白名单；其余为 A5 已定性类目。本报告不再把这 161 行笼统称为「历史缺口」。

### 2.3 204 行最终构成（A5 类目）

| A5 类目 | 行数 | 处置 |
|---|---:|---|
| `resume_short_suspension` | 72 | whitelist |
| `delist_consolidation` | 41 | whitelist |
| `ex_rights_unrecorded` | 40 | backfill |
| `st_band_mismatch` | 21 | backfill |
| `g_share_reform` | 15 | whitelist |
| `prev_close_rounding` | 7 | whitelist |
| `bse_neeq_era` | 5 | whitelist |
| `ex_rights` | 3 | whitelist |
| **合计** | **204** | |

复核：2026-11-30 17:13 在新 `st_intervals` 上重建 `limit_daily` 并重跑 `limit-check`，输出 `logs/limit_close_bounds_20261130_171322.csv` 仍为 204 行，与 14:24 报告逐字节一致；204 行逐行 join A5 归因后 204/204 命中，说明本轮开区间闭合没有改变这 204 行，上述构成可直接沿用。

## 3. 产物与复现

| 文件 | 内容 |
|---|---|
| `docs/evidence/st_pending_20261130/open_interval_closures.csv` | 115 条闭合明细（代码、原开区间起点、close_date、证据） |
| `docs/evidence/st_pending_20261130/open_intervals_uncertain.csv` | 5 条 uncertain 登记 |
| `docs/evidence/st_pending_20261130/limit_204_composition.csv` | 204 行逐行构成（含 A5 `category`/`reasons`、当日简称、标签判定） |
| `tools/_oneshot/close_st_open_intervals_20261130.py` | 可复现脚本（`--dry-run` / `--apply` / `--apply --evidence-only`） |
| `data/local_store/meta/st/raw/closure_evidence.parquet` | 闭合证据（194 行；本轮新增 115） |
| `data/local_store/meta/st/open_intervals_pending.csv` | 核查后待证清单（5 行） |

复现：

```powershell
.\.venv\Scripts\python.exe tools\_oneshot\close_st_open_intervals_20261130.py --dry-run
.\.venv\Scripts\python.exe tools\_oneshot\close_st_open_intervals_20261130.py --apply
```

## 4. 旁证（本轮不展开修复）

- `600745.SH`：名史 `*ST闻泰` 自 2026-05-06 起，但 `st_intervals` 只有 2026-11-03 起的快照锚点，2026-05-06..2026-11-02 段缺失；建议后续单独补段。
- `920575.SH`：`920xxx` 应为北交所后缀；`920575.BJ` 已由快照确认为 `*ST康乐`。`.SH` 行属后缀错误，本轮按 uncertain 保留，不删不改。
- `000820.SZ`/`300500.SZ`/`300670.SZ`：名史表被截断在非 ST 简称，当前 ST 状态以 `stock_basic.name` + 快照为准；若后续名史补录，应把开区间起点前移到实际戴帽日。
