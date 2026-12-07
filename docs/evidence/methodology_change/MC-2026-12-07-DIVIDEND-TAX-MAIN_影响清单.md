# 口径变更影响清单：MC-2026-12-07-DIVIDEND-TAX-MAIN

- `change_id`: `MC-2026-12-07-DIVIDEND-TAX-MAIN`
- 生效日：2026-12-07（登记即生效）
- 变更内容：
  1. 分红税按持股期限分档（个股 ≤1 月 20%、1 月~1 年 10%、>1 年 0%，FIFO；基金分配 0%）定为全库唯一主口径。
  2. 旧 `flat`/零税口径同日作废，仅保留 `dividend_tax={"mode":"flat","flat_rate":0.0}` 或 `dividend_tax_rate=0.0` 显式复现历史结果，引用须标「旧口径」。
  3. 承接 `MC-2026-11-30-DIVIDEND-TAX-TIER`，税率与政策依据不变，变化在于「主口径唯一化 + 旧口径作废 + 已重跑结果入库」。
- 影响面：所有含现金分红、且引用年化/回撤/换手/成本的历史回测结论与生成页。

## 受影响历史结论

| 结论/产物 | 生成日期 | 处置 | 说明 |
|---|---|---|---|
| `docs/evidence/engine_dividend_tax_20261130/report.md` §4.3/§4.4 | 2026-12-07 | 已更新 | 分档结果为主口径；`v3_monthly` 9.6138%→9.5428%、`v3_monthly_cost0` 10.2672%→10.1942%、`lowvol_q1_monthly` 6.3402%→6.1836% |
| `docs/数据资产主文档.md` §5.3 | 2026-12-07 | 已更新 | 主口径、作废时间/原因/取代结果、登记号 |
| `docs/架构与数据流.md`、`docs/回测引擎实现说明_2026-11-30.md` | 2026-12-07 | 已更新 | 删除「默认 0 / 未建模分档」旧描述，改为分档默认、flat 仅显式 |
| `docs/组合仓位风控与归因方法_2026-11-16.md` §10 | 2026-11-16 | 保留 + 标注 | 历史 run 记录（9.13% / 9.74%）为 flat0 旧口径；已原处加口径说明 |
| `docs/回测运行清单_2026-11-14.html` | 2026-11-14 | 已重生成（2026-12-08） | 用 `tools/backtest_run_index_page.py` 重新生成；默认仅列 holding_period 口径，旧口径与冒烟示例不显示 |
| `data/local_store/backtest_runs/20261114-*`、`20261116-*` | 2026-11-14/16 | 已重跑并作废（2026-12-08） | v3_monthly 5 个、lowvol 1 个、v3_monthly_cost0 1 个；新 run 见下方「处置结果」 |
| `docs/evidence/engine_repro_20261130/hashes.json` | 2026-11-30 | 不重跑 | v3 `annual=0.096138` 为旧口径运行快照，仅作引擎复现哈希证据 |

## 处置结果（2026-12-08）

- 旧口径 run 全量核对：`data/local_store/backtest_runs/index.json` 中 2026-11-30 分档默认前创建、且为结论策略的 run 共 **7 个**（v3_monthly 5、v3_monthly_cost0 1、lowvol_q1_monthly 1），`spec.json` 均无 `dividend_tax` 段。其余同期 run 为 app/ui 冒烟（8 个）与 strategy_lab 示例（8 个），不属结论，未重跑，已从清单页当前口径视图中排除。
- 重跑沿用各自原 recipe（recipe sha 与旧 run 完全一致），只让 `dividend_tax` 走默认 `holding_period`，未调参、未改判据：

| 旧 run | 新 run（唯一有效版本） | code_head | 年化 旧→新 | 期末 旧→新 | 隔离税差* |
|---|---|---|---|---:|---:|
| v3_monthly ×5（…105630/…105954/…110958/…111319/20261116-153105） | `20261207-235832_v3_monthly_079c9da` | 079c9da | 9.1313%→9.5665% | +7.1682% | −7.10bp |
| v3_monthly_cost0（20261116-154702） | `20261208-000406_v3_monthly_cost0_079c9da` | 079c9da | 9.7429%→10.1942% | +7.3969% | −7.30bp |
| lowvol_q1_monthly（20261114-110406） | `20261208-000849_lowvol_q1_monthly_98af55c` | 98af55c | 6.0472%→6.1836% | +2.2279% | −15.66bp |

\* 隔离税差取 2026-12-07 同代码、同数据、仅切换 `dividend_tax` 的对照（`e8a8025` 与报告 §4.3）：−7.10 / −7.30 / −15.66bp，与本文「影响幅度估计」的 −7 / −7 / −16bp 相符。

- 差异归因：旧→新的绝对差 +13.6~+45.1bp **不是分红税影响**，主要来自 2026-11-16→12-07 间数据版本更新（dv-20261113 → dv-20261204）与引擎/成本口径更新（如印花税 `fixed_0.1%` 已归一为 `historical`）；分红税本身使年化下降 7~16bp。v3 新结果与 12-07 证据版差 +2.37bp，来自 `079c9da` 后风控/成本路径的细微差异；cost0/lowvol 与证据版逐位一致（0.00bp）。
- 旧产物标注：7 个旧 run 目录写入 `SUPERSEDED.json`（`superseded_by`=新 run、`superseded_commit`=`e69cdd9`、原因），`index.json` 条目追加 `superseded_by/superseded_reason/superseded_commit/superseded_at`；目录与 metrics 原样保留，未删除。
- 清单页：`docs/回测运行清单_2026-11-14.html` 已重生成，数字全部来自 `holding_period` 口径；已作废/旧口径不显示的条数在页头标注。
- 未覆盖项：app_ui_click / app_autojump / app_chain / migrate_smoke 为冒烟 run，strategy_lab 4 类示例为 UI 演示，均非结论；`l1_toy3_equal_weight` 11-30 旧快照已由 12-05 holding 版取代。上述均未重跑，已在清单页当前口径视图中排除。

## 影响幅度估计

- v3 家族（含 `v3_monthly`、`v3_monthly_cost0`）：年化约 −7bp、期末净值约 −1.1%，回撤变化 <0.1pp。
- `lowvol_q1_monthly`：年化约 −16bp、期末净值约 −2.5%，回撤变化 <0.2pp。
- 差异随现金分红暴露放大；不含分红事件的纯价格/因子实验不受影响。

## 需重跑项与可复跑命令

> 上述三条已于 2026-12-08 执行完毕，产物见「处置结果」；下列命令保留用于复跑。

```bash
.venv\Scripts\python.exe tools/run_backtest_spec.py --recipe examples/backtest_recipes/v3_monthly_cost0.recipe.txt --apply --no-progress
.venv\Scripts\python.exe tools/run_backtest_spec.py --recipe examples/backtest_recipes/lowvol_q1_monthly.recipe.txt --apply --no-progress
.venv\Scripts\python.exe tools/run_backtest_spec.py --recipe examples/backtest_recipes/v3_monthly.recipe.txt --apply --no-progress
```

- 旧口径复现：在 spec 增写 `"dividend_tax": {"mode": "flat", "flat_rate": 0.0}`，或直接调用入口传 `dividend_tax_rate=0.0`。
- 回滚：仅需改回显式 flat/0，无需回退代码。

## 证据

- `docs/evidence/engine_dividend_tax_20261130/report.md`（§〇 定版、§4.3/§4.4 重跑、§4.6 待重跑清单）
- `docs/evidence/engine_dividend_tax_20261130/summary.json`
- `tests/test_dividend_tax.py`（默认分档、三档边界、flat 显式启用）
- 重跑提交：`e8a8025`
