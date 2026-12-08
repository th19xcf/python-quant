# 口径变更影响清单：MC-2026-12-08-FUND-CA-UNIVERSE

- `change_id`: `MC-2026-12-08-FUND-CA-UNIVERSE`
- 生效日：2026-12-08（登记即生效）
- 变更内容：
  1. `fund_corporate_actions` 标的范围由旧表冻结的 **193 只**旧分级基金/老 LOF，扩到**全库基金名录** `meta/fund_basic.parquet` 的全部 `ts_code`（2,651 只，ETF + LOF + 分级，含已退市；与 `factors/fund_adj_factor` 代码集一致）。
  2. 判据未改：仍为本地 `fund_adj_factor.hfq_factor` 相对跳变 `|rel| ≥ 1e-4`，`basis=local_adj_factor`；复权链仍直接读 `factors/fund_adj_factor.parquet`，不读本表。
  3. 旧 193 只范围冻结在 `config/fund_corporate_actions_scope.json`，`--legacy-scope --no-write` 可复现旧表逐行对拍。
- 影响面：本表行数/覆盖末日/代码数；下游只读本表的 `meta/multi_asset/etf_pool.parquet` 派生诊断（`ca_scope_end` 与事件登记数）。不影响复权因子、回测净值、年化、回撤、换手等任何结论。

## 受影响历史结论

| 结论/产物 | 生成日期 | 处置 | 说明 |
|---|---|---|---|
| `docs/evidence/多资产ETF数据就绪度_20261110/多资产ETF数据就绪度_20261110.md` | 2026-11-10 | 仍适用 | 该报告是 11-10 快照（350 条 / 193 只），记录当时口径；扩围不改其复权与流动性结论，当前覆盖以本表新 manifest 为准 |
| `docs/数据缺口登记.md` G-018 | 2026-11-11 | 已更新 | 589 个 ETF 隐含除权事件的登记缺口随扩围解析，状态改为「已解析（2026-12-08）」 |
| `docs/数据权威路径清单.md`「场内基金除权事件」行 | — | 已更新 | 覆盖范围、行数、代码数与 legacy 对拍入口同步为新口径 |
| `docs/数据缺口登记_正式表_2026-11-12.md` G-018 行 | 2026-11-12 | 已更新 | 状态由「接受偏差」改为「已解析（2026-12-08）」 |
| `data/local_store/meta/multi_asset/etf_pool.parquet`（`etf_pool`） | 按需重建 | 需重跑 → 本次已重建 | 下游只读本表，`ca_scope_end` 由 2025-03-19 变为 2026-12-07，事件登记数随扩围变化 |
| 任何回测/年化/回撤/换手结论 | — | 仍适用（不重跑） | 复权与收益计算读 `fund_adj_factor`，不读本表；本表为事件查询/留证用途 |

## 需重跑项与可复跑命令

```bash
# 1) 旧范围逐行对拍（193 只，仅对拍，不落盘）
.venv\Scripts\python.exe tools/build_fund_corporate_actions.py --legacy-scope --no-write

# 2) 全库 universe 重建正式表（备份旧表后原子替换）
.venv\Scripts\python.exe tools/build_fund_corporate_actions.py --promote

# 3) 下游候选池重建（读取本表 ca_scope_end / 事件登记数）
.venv\Scripts\python.exe tools/build_multi_asset_etf_pool.py --apply

# 4) 新鲜度复判（应为 ok）
.venv\Scripts\python.exe tools/dataset_health_check.py --only fund_corporate_actions
```

- 回滚：`--legacy-scope --promote` 被禁止（防止误把冻结范围写回正式表）；回滚用 `_backup/fund_corporate_actions_20190918plus_<时间戳>/` 下的旧表副本覆盖 `meta/fund_corporate_actions_2019plus.parquet`，并把 manifest 的 `scope` 段改回旧范围。判定口径本身未改，无需回退代码。

## 证据

- `data/local_store/meta/fund_corporate_actions_2019plus.manifest.json`（`scope` / `legacy_scope` / `scope_change` 段）
- `config/fund_corporate_actions_scope.json`（universe 声明 + 冻结 193 只）
- `_staging/ca_rebuild_<日期>/old_vs_new_diff.csv`（新旧逐行对拍）
- `tests/test_build_fund_corporate_actions.py`（universe / legacy / 互斥回归）
- 登记：`config/methodology_change_registry.json` `MC-2026-12-08-FUND-CA-UNIVERSE`
