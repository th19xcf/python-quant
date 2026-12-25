# handoff：市场状态标签双列 + 前置底池（2026-12-24）

## 已完成
- `tools/market_regime.py` 双列落地：`regime_attrib`（阈值 1..t−1、取值 t 期自身，仅归因）/ `regime_lag1`（取值 t−1、阈值 ≤t−2，仅择时），两列互不替代；模块文档写明适用与禁止用法。
- 冷启动：`--judge-start 2010-01-12` + `--seed-start 2008-12-01` 默认用 13 期前置底池；`--no-seed` 回退前 `min_periods=12` 期 NA，实测与 v1 195/195 逐期一致。
- 195 期重跑：`regime_attrib` 32/55/39/69/0（v1 35/58/44/46/12），变化 33 期（12 期由 unclassified 转可分类 + 21 期中位数翻转，日期清单见决策登记 §3.2）；`regime_lag1` 32/55/38/70/0；两列同期不同 132/195。
- 产物：`work/市场状态标签v2_2026-12-24.json`、`work/市场状态标签摘要v2_2026-12-24.md`；v1 json 已置 `superseded_by`、v1 摘要首行标注已被取代。
- RD-13：`docs/evidence/methodology_change/MC-2026-12-24-regime-dual-column_影响清单.md` + 决策登记新增第三节。
- 测试：`tests/test_market_regime.py` 10 项全过（含 4 项新口径测试）。
- 提交：`5ac8ad6e`（4 文件，246+/57−），用 `QUANT_ALLOW_DIRECT_COMMIT=1` 放行（`finalize_commit --paths` 对本单中文路径两次报「没有命中任何改动」）。

## 未完成（需接手）
1. **备份仓同步 + 推送未做**：`git push` 与 `python tools/mirror_backup.py`（另有 `tools/backup_consistency_check.py` 对账）均未执行。
2. **提交信息格式缺陷**：`git commit -F` 传入的临时文件被折成单行，标题与正文粘在 subject 上；该提交未推送，可 `git commit --amend -F <无 BOM 多行文件>` 修正（按 00-core §一 需申报原/新短哈希）。
3. `config/methodology_change_registry.json` 未写入：其顶层键为 `schema_version/scope/updated_at/owner/cadence/checker`，不是 id→entry 映射，未擅自猜结构；MC id 目前只落在影响清单与本 handoff。
4. `work/_scratch/_regime_v2_run.py` 为本次一次性生成脚本（work 已忽略），若需复跑可直接执行。

## 复现
```
.venv\Scripts\python.exe work/_scratch/_regime_v2_run.py
.venv\Scripts\python.exe -m pytest tests/test_market_regime.py -q
```
