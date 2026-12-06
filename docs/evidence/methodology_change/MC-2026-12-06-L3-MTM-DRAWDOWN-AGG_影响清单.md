# 口径变更影响清单：MC-2026-12-06-L3-MTM-DRAWDOWN-AGG

- `change_id`: `MC-2026-12-06-L3-MTM-DRAWDOWN-AGG`
- 生效日：2026-12-06（登记即生效）
- 变更内容：
  1. L3 最大回撤改按既有回测同一收盘盯市口径重建日频权益（成交用开盘价、盯市用收盘价，窗口内走完开→收与隔夜）；L3 契约逐窗净收益 `net_return` 仍按开→开归集，DSR 输入不变。
  2. `tools/l3_diagnostics.py` 与第二实现 `tools/l3_second_impl.py` 的 `max_drawdown` / `annualized_return` / `_year_positive_ratio` 对「以初始资金为分母」的收益序列由 `Π(1+x)` 改为算术累加。
- 影响面：只改 L3 诊断第 1/6/8 项数值与对拍工具的回撤计算；不改变 DSR、经验 p 值、硬否决与判决状态。

## 受影响历史结论

| 结论文件 | 结论日期 | 处置 | 理由 |
|---|---|---|---|
| `docs/evidence/L3_单信号检验_20261130/verdict.md` | 2026-11-30 | 仍适用 | 判决状态与 DSR/p 值不受影响；仅诊断第 1/6/8 项数值在重跑时按算术聚合更新 |
| `docs/evidence/PB60分位_2026-11-30/verdict.md` | 2026-11-30 | 仍适用 | 同上 |
| `docs/evidence/a8b43d5da8fd_2026-12-04/verdict.md` | 2026-12-04 | 仍适用 | 同上；ELIMINATED 结论不变 |
| `docs/evidence/be41b07b35a5_2026-12-04/verdict.md` | 2026-12-04 | 仍适用 | 同上；DIRECTION_FLIP 结论不变 |

## 需重跑项与可复跑命令

无需强制重跑；如需刷新历史诊断值，使用原 trial 的冻结输入按标准流程重跑：

```bash
python tools/l3_pipeline.py --help
python -m pytest tests/test_l3_diagnostics.py tests/test_l3_vs_backtest_equivalence.py -q
```

对拍复现（只读本地行情）：

```bash
python tools/l3_vs_backtest_equivalence.py --json
```

## 证据

- `docs/L3与既有回测等价性对拍_2026-12-06.md`
- `tests/test_l3_vs_backtest_equivalence.py`（回撤对齐容差）
- `tests/test_l3_diagnostics.py`（算术聚合与复利可区分构造数据）
