# MC-2026-12-24-regime-dual-column 口径变更影响清单

- 变更：`tools/market_regime.py` 由单列 `label` 改为双列 `regime_attrib` + `regime_lag1`，并新增前置底池冷启动（`--judge-start` / `--seed-start`，`--no-seed` 回退旧行为）。
- 性质：只增列与冷启动，不改任何阈值、判据、verdict、DSR、抽检门槛；不重跑因子评估。
- 数值影响：`regime_attrib` 与 v1 逐期一致 162/195 期，变化 33 期（全部集中在首个判决期起的扩张窗口早期）。`--no-seed` 与 v1 逐期完全一致（True）。
- 历史结论适用性：既有报告/verdict 未引用 regime 标签（仓库内检索 `market_regime` 仅命中工具、测试、离线注册表与准入标准文档），故无需重跑历史结论。
- 重跑清单：① 已重跑 `work/市场状态标签v2_2026-12-24.json` + 摘要 md；② 不重跑：基准、因子评估、L3 verdict。
- 回滚：`--no-seed` 即 v1 行为；文件层保留 v1 产物（标注 superseded）。