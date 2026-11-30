# 参数寻优确定性修复与两次一致性验证（2026-11-30）

## 一、问题

`BacktestEngine._run_parallel_backtests` 用 `concurrent.futures.as_completed`
收集各参数组合的回测结果，结果列表顺序取决于进程/线程完成顺序。原
`_select_best_params` 顺序扫描并用严格 `>`/`<` 比较，目标值平局时
「谁先到选谁」，同一批参数在不同调度下可能选出不同的最优参数。

## 二、修改

| 文件 | 修改 |
|---|---|
| `src/backtest/engine/base_engine.py` | 新增 `_params_sort_key`：按参数名 + 取值（数值/布尔/字符串分档）构造全序键；`_select_best_params` 先对结果全排序再扫描，平局固定取参数序最小者 |
| `src/backtest/engine/backtest_engine.py` | `_run_parallel_backtests` 收集进程池/线程池结果后，统一按 `_params_sort_key` 重排再返回 |
| `tests/test_backtest_engine_base.py` | 新增 5 个用例：平局全排列、5 种打乱顺序、回撤目标平局、两次真实 `optimize_strategy`、结果列表按参数有序 |

修改只触及「选参 + 结果排序」，未改分红/费用/撮合记账路径。

## 三、两次运行实测

同一份 180 根合成日线、MA 策略、参数网格
`short_window ∈ {3,5,8} × long_window ∈ {15,20,30}`，两次独立
`optimize_strategy(validation='none', max_workers=2)`：

| 项目 | 结果 |
|---|---|
| best_params | `{'short_window': 3, 'long_window': 15}`（两次一致） |
| best_value | `38.27037126588605`（两次一致） |
| optimization_results 顺序 | 9 组参数顺序逐项一致 |
| 结果列表是否按参数全序 | 是 |

机器可读证据见 `two_run.json`。单测命令：

```
.venv\Scripts\python.exe -m pytest tests/test_backtest_engine_base.py tests/test_corporate_actions_rights.py -q
```

## 四、边界

- 修复保证「同一批参数、同一份数据」的选参结果与并行完成顺序无关；
  不改变每组参数自身的回测数值。
- 失败组合台账 `_failed_combinations` 仍按实际完成顺序追加；它不参与选参，
  不影响最优参数确定性。
- 若未来引入随机策略/随机采样，需在引入处显式消费 `random_seed` 并重新
  验证确定性（与 TODO-0010 口径一致）。
