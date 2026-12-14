# 口径变更影响清单：MC-2026-12-14-L5-R3-ROUND-TRIP

- `change_id`: `MC-2026-12-14-L5-R3-ROUND-TRIP`
- 生效日：2026-12-14（登记即生效）
- 变更位置：`tools/execution_ladder.py::verify_acceptance` 第 4 项判据
  「往返成本与 16.5bp 相差 ≤3bp」
- 变更性质：**验收判据口径**变更，不改行情/成本数据，不改引擎，不改
  R0–R4 五档配置与净值计算。

## 变更前后差异

| 项 | 变更前 | 变更后 |
|---|---|---|
| 取值档位 | `metrics['R4']['cost_bps']`（含冲击成本与容量约束） | `metrics['R3']['cost_bps']`（费率 + 滑点 + 执行约束） |
| 换算 | 直接与 16.5bp 比较（单边费率被当成往返） | `R3.cost_bps × 2` 后再与 16.5bp 比较 |
| 容差 | ±3bp | ±3bp（未变） |
| 判据输出 | `got=R4.cost_bps` | `got=R3.cost_bps×2`，另附 `raw_cost_bps=R3.cost_bps` |

变更理由（代码注释原文口径）：

1. 实盘执行口径是 R3：佣金/印花税/过户费 + 滑点 + 涨跌停/停牌/整手约束；
   R4 的冲击成本是容量分析显式建模的附加项，不应与实盘 16.5bp 预算直接比。
2. 引擎 `cost_bps` = 总成本 / 双边总成交额（单边口径），而实盘 16.5bp 是
   「一次买入 + 一次卖出合计占单次金额」的往返口径，故必须 `×2` 换算。

## 影响范围

- 只影响 `verify_acceptance()` 的第 4 项（标签、`got`、`pass`）；
  `decompose_ladder()`、五档 `annual` / `cost_bps` / `turnover`、
  `ladder.csv` 列与数值均不变。
- 五档年化、回撤、换手、成本分解等研究结论不受影响，不需要重跑回测。
- 依赖该判据的 verdict / 汇报需要按新口径重读：
  `data/local_store/backtest_runs/l5_etf_base_verify/verdict.json`、
  `ladder.csv`，以及任何引用「R4 往返成本 ≈16.5bp」的陈述。

## 受影响历史结论

| 结论/产物 | 生成日期 | 处置 | 说明 |
|---|---|---|---|
| `docs/施工图可执行性评估_2026-11-29.md` L5 实测行 | 2026-12-14 | 仍适用 | 原文已写「R3 往返成本经口径换算精确 16.5bp」，与新判据一致，无需改数 |
| `data/local_store/backtest_runs/l5_etf_base_verify/verdict.json` | 2026-12-14 | 需按新口径复核 | 只重读第 4 项判据；其余各项与五档净值不变 |
| `data/local_store/backtest_runs/l5_etf_base_verify/ladder.csv` | 2026-12-14 | 不重跑 | 判据变更不改变五档原始指标 |
| 任何「R4 冲击后仍满足实盘成本预算」的表述 | — | 应更正 | R4 是容量分析档，不是实盘执行档；实盘预算只对 R3 成立 |
| 回测/因子/策略年化与回撤结论 | — | 仍适用（不重跑） | 本次只改验收判据，不改净值与成交 |

## 需重跑项与可复跑命令

```bash
# 1) 口径自检（离线，不读数据）
.venv/bin/python tools/execution_ladder.py --selfcheck

# 2) 真实五档复跑并重出验收判据（有本地 fund 行情时）
.venv/bin/python tools/execution_ladder.py --run \
  --out data/local_store/backtest_runs/l5_etf_base_verify/ladder.csv

# 3) 离线判据回归（不依赖真实列存）
.venv/bin/python -m pytest tests/test_execution_ladder.py -q
```

- 回滚：把 `verify_acceptance()` 第 4 项改回 `metrics['R4']['cost_bps']`
  直接比较即可；无需回滚数据或引擎。回滚后历史 verdict 中的第 4 项
  「pass」需同步按旧口径重读，避免新旧混用。

## 证据

- `tools/execution_ladder.py::verify_acceptance`（判据实现与口径注释）
- `tests/test_execution_ladder.py::test_verify_acceptance_compares_r3_round_trip_not_r4`
  （R3×2 = 16.5bp 的离线回归）
- `tests/test_execution_ladder_run.py::test_r3_round_trip_cost_matches_live_budget`
  （真实数据回归，`requires_data`）
- 说明：本次为验收判据变更，不涉及数据表口径，故未写入
  `config/methodology_change_registry.json` 的 D7 数据口径登记表。
