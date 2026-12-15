# ep_neutral 首判结论摘要（`a67ffee75bd3`，`judge_seq=1`，`data_end=2026-12-14`）

- 性质：结论归档。不改 `spec_hash`、不改判据阈值、不改已入库收益与统计数字；判决产物为证据目录内 `verdict.md` / `evidence.json` / `run_summary.json` / `drawdown.json` / `equity_curve.csv`。
- 判决状态：`verdict.md` 记录统计结论 `STATISTICAL_PASS`（`verdict=pass`）；S7 台账按标准 §3.5 于 2026-12-15 以 `review_submitted` 迁 `PENDING_REVIEW`，`judge_seq=1`、`rerun_index=1` 全程不变。**复核未完成：不得写 `PASS`，不得入 `config/accepted_signals.json`，不得被研究或组合引用。**

## 一、身份与口径

| 项 | 取值 |
|---|---|
| `family_id` | `l3-formal-cs-ep-neutral-v1` |
| `spec_hash` | `a67ffee75bd33a348b8dff3bf28d7dc56b62c066477fed14e298d211f7bd4c0b` |
| `root_lineage_id` | `a67ffee75bd3` |
| `batch_key` | `l3-formal-ep-neutral-20261215` |
| `data_end` | `2026-12-14` |
| `n_trials` | `1`（族内预注册计数） |

- 信号：`ep = parent_net_profit_ttm / total_mv` 经申万一级行业 PIT 区间 + `log(total_mv)` 截面 OLS 取残差（`ep_neutral`）；`input_fields=[industry,parent_net_profit,total_mv]`，`formula_digest=719fc0f7…130f`。
- 方向与组合：`direction=long`，多头第 10 组，`top_groups=1`；`h=21` 非重叠，t 日收盘信号、t+1 开盘成交，涨停不买/跌停不卖/停牌顺延。
- 股票池：按 `data_end=2026-12-14` 同规则展开 **5,498 只**（较 EP 的 5,497 只多 `301661.SZ`，2026-12-08 上市、不足 60 个交易日不进入任何历史窗口截面）；事前剔除 777 条/719 只（`QFQ_DEGRADED` 102、`EX_DATE_MISSING` 632、`AMOUNT_VOLUME_DIVERGENCE` 43）。池快照见 `universe_freeze.json` / `universe_sample.csv` / `universe_excluded.csv`。
- 数据前置实测：`industry_pit_sw` 12,942 行，`in_date` 起点 `1990-01-01`、`industry_l1` 空值 0，满足覆盖起点 ≤2010-01-01；`000001.SH` 覆盖至 `2026-12-14`、`pre_close` 无空值（见 `P1冻结实测登记_2026-12-15.json`）。

## 二、判决数字（`run_summary.json` / `evidence.json`）

| 指标 | 数值 |
|---|---:|
| 年化净收益 | 2.4705% |
| 累计净收益 | 48.9622% |
| 年化超额（vs 等权基准 5.796%） | **−3.3255pp** |
| 最大回撤 | −83.7558% |
| 年化 Sharpe / Calmar | 0.28978 / 0.02950 |
| DSR（`n_trials=1`） | **0.87498**（≥0.85 通过） |
| 经验 p（B=5000，实际 5000 组去重） | **0.000200**（≤0.05 通过） |
| 窗口 `K` / `K_seg` / `K_void` | 195 / [70, 58, 67] / 0 |
| `T_eff` / `h` / `nw_lag` | 4095 / 21 / 9 |
| 实际往返成本（成交额加权） | 68.7640bp（佣金 5.0 + 滑点 53.58 + 税费 10.65） |
| 换手：目标 / 实际 / 差额 | 33.9245 / 41.6251 / +7.7006（年化，往返口径） |

## 三、诊断（`evidence.json::diag_values`，`diag_missing=0`、`veto=none`）

- 全样本 RankIC 均值 0.04525，ICIR Newey–West t 7.463；分段 IC 均值为正。
- 十组年化净超额：D1 −0.0095、D2 −0.0474、D3 −0.0541、D4 −0.0377、D5 −0.0172、D6 +0.0134、D7 +0.0275、D8 +0.0471、D9 +0.0505、D10 +0.0136；十组单调性 Spearman **0.7939**。
- 三段方向符号 `[+, +, +]`；17 个年度中 9 年为正（52.94%）。
- `6_ic_half_life` 不可估计（拟合不收敛，软告警，不触发否决）；`7_max_abs_corr` 为 `no_control`（`config/accepted_signals.json` 为空清单，按空清单放行并原样登记）。

## 四、结论与后续

1. **统计通过**：DSR 0.8750 ≥ 0.85、p 0.0002 ≤ 0.05，数据充足（K=195、三段各 ≥30、无作废窗口）。
2. **经济性不成立**：年化净收益 2.4705% 低于等权基准 5.796% 共 3.3255pp，MDD −83.76%，年换手 41.6 倍、实际成本 68.76bp/往返。与同口径 `ep`（`4eee68f6a610`，`data_end=2026-12-11`，年化 3.4627%、DSR 0.87805、MDD −77.09%）相比，中性化未带来改善（仅作观察，两者 `data_end` 差 3 个交易日，非同窗对拍）。
3. **复核待办**：按标准 §3.5 进入人工复核（5 个工作日内提交），复核未完成前不得引用、不得入已接受清单；预注册卡 §六.2 要求的「与 `ep` 同池/同调仓日/同成本相关性对照与超额分解」尚未产出，需在复核前补齐。
4. **证据自检**：`tools/l3_evidence_selfcheck.py --dir docs/evidence/a67ffee75bd3_2026-12-14 --apply` 全项通过（`all_pass=true`，7 项检查），`calibration_check.json` 已落盘；血缘校验 5 条 verdict / 5 个 lineage / 10 条族表事件 OK。
