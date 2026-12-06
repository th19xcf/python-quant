# 公司行为确认快照（2026-12-06）

`confirmed.csv` 是 9 条待核公司行为的双源确认快照，用于 `src/data/quality/limit_residual.py`
的 `scan_corporate_action_trace` 比对（代码默认读取本文件）。只有东财
`stock_fhps_detail_em` 与巨潮 `stock_dividend_cninfo` 两条独立来源完全一致、
且除权日与实施公告日可对应的事件才写入。

| 列 | 含义 |
|---|---|
| `ts_code` / `ex_date` | 证券代码 / 除权除息日 |
| `cash_div` / `share_div` | 每股现金分红 / 每股送转合计（东财、巨潮换算后一致） |
| `em_announce_date` / `cn_announce_date` | 东财最新公告日 / 巨潮实施方案公告日 |
| `source_note` | 两个来源的接口名 |

复现：

```powershell
.venv\Scripts\python.exe work\fetch_corp9.py
.venv\Scripts\python.exe work\build_confirm_registry.py
```

结论与逐条证据见 `docs/公司行为待核清单_2026-12-06.md`。
