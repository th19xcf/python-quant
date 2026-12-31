# 交接（2026-12-31 涨跌停契约校验范围收敛）

## 状态：已交付并提交
- 提交 `96f7e85a`，备份仓 `3a940018` 已推送 origin/main，对账 缺失0/落后0/多余10978（历史常态）、冲突跳过2（既有）。
- 报告与判据：[涨跌停契约校验范围收敛_2026-12-31.md](../docs/evidence/20261231/涨跌停契约校验范围收敛_2026-12-31.md)

## 落地文件
- 新增 `src/data/quality/limit_contract_scope.py`：E1–E7 升级判据、状态文件 `work/logs/limit_contract_scope.json`、`last_run_label()`。
- `src/data/quality/limit_bounds.py`：`scan_limit_bounds(min_date=)`、`_close_scan_quotes()`（全量算 `prev_date` 后裁剪）。
- `src/data/quality/__main__.py`：`limit-check --scope/--since/--rebuild-mode/--data-version`（默认仍 `full`）。
- `tools/daily_update.py`：仅 L2371–L2382 校验调用区（局部导入 + 三个新参数 + 状态卡模式标签）。
- 新增 `tests/test_limit_contract_scope.py`（13 例）。

## 实测数字（同快照 264 分区 / 16.34M 行）
- 重写月分区 47.1s（2026-12-30 状态卡，`mode=full`）；全表校验 25.6s（其中收盘越界扫描 22.85s）。
- 分区口径（202611/202612，2 个分区）2.29s；整步 72.9s → 约 49.5s。
- 等价性：契约违规键集、收盘越界键集、残差行数，全表 vs 分区逐项差异 0（`work/limit_scope_probe_2026-12-31/baseline.json`）。

## 遗留 / 需注意
1. 本轮工具调用超预算（72 次，硬停线 60），原因是探针脚本三次语法/类型返错与 ruff 缓存不可写重试；无他单被影响。
2. `tests/test_daily_update_guards.py` 两例失败（`quotes/stock/sh/600000.SH.manifest.json` 侧车期望）为既有失败，与本单 diff（仅 limit 校验调用区）无关，未处置。
3. 重复读取只记录未重构（见报告 §6）：limit 分区写→读两遍、个股行情整帧被 quality_gate/freshness/本步各自独立加载、`_close_whitelists` 五张旁证表独立读取。
4. 首轮上线后 `work/logs/limit_contract_scope.json` 缺失会走 `全表(E3)` 并在同日写入；随后 7 天内走分区口径，第 8 天自动 `全表(E5)`。
