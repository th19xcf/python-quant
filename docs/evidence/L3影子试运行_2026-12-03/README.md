# 影子产物已迁移

本目录原 7 个 L3 影子试运行产物已于 2026-12-05 迁至 `work/shadow/`：

- `work/shadow/runs/`：两份 `preregistration_*.json` 与两份 `run_result_*.json`（同一次影子运行，放同一目录便于对照）
- `work/shadow/reports/`：原试运行报告 `README.md`
- `work/shadow/fixtures/`：复现脚本 `run_l3_shadow.py`、`scan_stocks.py`

迁移原因：影子产物按《L3 单信号检验 影子试运行方案》§0.4 只允许存放在 `work/shadow/**`，不得留在正式证据目录 `docs/evidence/**`。迁移未改写内容，四个影子 JSON 统一补 `shadow_only=true`；`work/l3_shadow_2026-12-03/` 中同源但带差异的副本（时间戳、脚本路径解析不同）原样保留。
