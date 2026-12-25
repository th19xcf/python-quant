# MC-2026-12-25-MDD-SIGN-DDOF 影响清单

**变更**：① `max_drawdown` 符号统一为负值（内核 `analyze` 由正百分数改为负百分数）；② 波动率/夏普标准差由 `ddof=0` 改为 `ddof=1`（对齐 IR/DSR）；③ `benchmark_eval` 模块 docstring 更正（M6，无行为变化）。
**未变更**：252 年化轴、365.25 CAGR、等权基准构造、DSR/IR 公式、年化收益口径。

## 一、适用的历史结论（可继续引用）

| 结论/产物 | 是否仍成立 | 说明 |
|---|---|---|
| L3 判决（`docs/evidence/**/verdict.md`） | 成立 | 判决只消费超额 DSR/IR，原本 ddof=1，本次未改数值 |
| L3 数学校准 `l3_calibration_gate`（0.947587 等） | 成立 | 不涉 ddof/sharpe 口径 |
| 基准口径 `docs/决策登记_基准口径与优化器开关_2026-12-24.md` §1.1/§1.6 | 成立 | 252 轴与 8.48% 未动 |
| 回测引擎实现说明 §6.6 口径描述 | 已就地更新 | 补 ddof=1 与回撤符号契约两句 |

## 二、需要重跑或标注的产物

| 产物 | 影响 | 处理 |
|---|---|---|
| 本次之后的新 run `metrics.json`（runner） | `max_drawdown` 本已为负，数值不变 | 无需处理 |
| `strategy_lab` / learning 历史 `metrics.json`、learning 报告 | 历史 `max_drawdown` 为正小数/正百分数（旧符号），新 run 为负 | 跨期比较按绝对值；不批量重跑 |
| `src/backtest/engine` 参数优化结果（`_select_best_params('max_drawdown')`） | 历史网格选参在新符号下会选出不同参数（旧代码方向对正值正确、对新负值错误） | 历史选参结论不重跑；后续新网格使用修正后逻辑 |
| 报告中的 Sharpe / 波动率 | 日频变化 ≤0.2%（n=252）、≤0.012%（n≈4 000） | 不重跑；引用旧值时注明 ddof=0 |
| `scripts/analytics_validation.py` 与 quantstats 的回撤 delta | 原方向错误，现自动对齐 | 需要时重跑该脚本核对 |

## 三、重跑命令（按需）

```powershell
.venv\Scripts\python.exe -m pytest tests/test_backtest_analyzer.py tests/test_backtest_engine_base.py -q
.venv\Scripts\python.exe scripts/analytics_validation.py
```

## 四、证据

- 影响量化与对照表：`work/绩效口径统一_回撤符号与ddof_2026-12-25.md`
- 契约落点：`src/backtest/performance/performance_analyzer.py` 文件头 docstring
- 文档同步：`docs/回测引擎实现说明_2026-11-30.md` §6.6
