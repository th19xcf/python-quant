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
| `docs/回测运行清单_2026-11-14.html` | 2026-11-14 | 待重生成 | 生成页，需用当前代码重新生成，禁止手改 |
| `data/local_store/backtest_runs/20261114-*`、`20261116-*` | 2026-11-14/16 | 待重跑（按需） | v3_monthly 5 个、lowvol 1 个、v3_monthly_cost0 1 个；仅被引用时按当前配方重跑 |
| `docs/evidence/engine_repro_20261130/hashes.json` | 2026-11-30 | 不重跑 | v3 `annual=0.096138` 为旧口径运行快照，仅作引擎复现哈希证据 |

## 影响幅度估计

- v3 家族（含 `v3_monthly`、`v3_monthly_cost0`）：年化约 −7bp、期末净值约 −1.1%，回撤变化 <0.1pp。
- `lowvol_q1_monthly`：年化约 −16bp、期末净值约 −2.5%，回撤变化 <0.2pp。
- 差异随现金分红暴露放大；不含分红事件的纯价格/因子实验不受影响。

## 需重跑项与可复跑命令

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
