# 口径变更影响清单：MC-2026-12-17-CARRY-LOT-SIZE

- `change_id`: `MC-2026-12-17-CARRY-LOT-SIZE`
- 生效日：2026-12-17（登记即生效）
- 变更位置：`src/quant/learning/config.py::DEFAULT_CARRY`
- 变更性质：**模拟撮合默认参数**变更，不改行情/费率数据，不改撮合主循环，
  不改 `CarryConfig` 其余字段（λ、缓冲带、免交易带、残差再投）与选股/打分逻辑。

## 变更前后差异

| 项 | 变更前 | 变更后 |
|---|---|---|
| `DEFAULT_CARRY.lot_size` | `0`（`CarryConfig` 默认 `None`，等价小数股） | `100`（A 股一手） |
| 买入股数 | `budget / price` 的小数股直接记账 | `_lot_floor(budget / price, 100)` 向下取整到整手 |
| 卖出股数 | 按持仓小数股全额/部分卖出 | `_lot_floor(reduce_value / price, 100)` 向下取整到整手 |
| 显式覆盖 | `carry=None` 走旧整仓清仓路径 | 不变，`carry=None` 仍走旧路径 |

- 代码落点：`src/quant/learning/carry.py:76-80`（`_lot_floor`）、
  `src/quant/learning/carry.py:185`、`:196`、`:313`（买入/卖出取整）。
- 默认生效点：`src/quant/learning/evaluator.py:199`
  （`simulate_long_only(..., carry=DEFAULT_CARRY)`）、
  `src/quant/learning/evaluator.py:425`（`evaluate_scheme` 同名默认值）。
- 变更理由：生产模拟应与 A 股 100 股整手约束一致；小数股口径只保留给
  测试/对照（`CarryConfig(lot_size=None)` 或 `carry=None`）。

## 影响范围

- 影响 `src/quant/learning` 内所有未显式传 `carry` 的模拟：
  `simulate_long_only()` 与 `evaluate_scheme()` 的默认路径。
- 影响面限于**成交股数、现金余额、持仓市值、换手与由此派生的收益/回撤**；
  选股排名、信号生成、因子值不受影响。
- 显式传 `carry=None`（旧整仓清仓）或自建 `CarryConfig(lot_size=None)`
  的调用不受影响。
- 现状核实：`src/`、`tools/` 内无生产入口调用 `simulate_long_only`，
  直接消费方为 `tests/test_learning_walk_forward.py` 与学习层内部评估。
  若历史研究脚本（仓库外）曾用默认参数产出净值/绩效，需按本节处置。

## 受影响历史结论

| 结论/产物 | 生成日期 | 处置 | 说明 |
|---|---|---|---|
| 任何用 `simulate_long_only` / `evaluate_scheme` 默认参数产出的学习层净值、收益、回撤、换手 | 2026-12-17 之前 | **待复核（无法证明不变）** | 只要某次调仓的 `预算/价格` 不是 100 股整数倍，取整后股数与现金余额即不同于旧口径，净值序列会分叉；未找到可证明「历史全为整手」的证据，故不得宣称历史结果不变 |
| `CarryConfig()` 显式构造（`lot_size` 仍为 `None`）的对照实验 | 任意 | 仍适用（不重跑） | 显式小数股口径未变 |
| `carry=None` 的旧整仓清仓路径结果 | 任意 | 仍适用（不重跑） | 该分支未改 |
| 选股/因子/信号类结论 | 任意 | 仍适用（不重跑） | 本次只改成交股数取整，不改打分与排序 |

## 需重跑项与可复跑命令

```bash
# 1) 默认参数口径回归（离线，合成面板，不依赖真实列存）
QUANT_TEST_FORCE_OFFLINE=1 python -m pytest tests/test_learning_walk_forward.py -q

# 2) 对照：同输入下默认(100股) vs 旧小数股(lot_size=None) 的差异自查
python - <<'PY'
from src.quant.learning.carry import _lot_floor
for shares in (0.5, 99.9, 100.0, 250.7):
    print(shares, _lot_floor(shares, 100), _lot_floor(shares, None))
PY

# 3) 若需复算历史学习层结论：用同一 panel/预注册参数重跑，并在报告中
#    同时给出 lot_size=100 与 lot_size=None 两条曲线，禁止只报新口径
```

- 回滚：将 `src/quant/learning/config.py::DEFAULT_CARRY` 改回
  `CarryConfig()`（即 `lot_size=None`）即可恢复小数股口径；无需回滚数据。
  回滚后需把本清单「受影响历史结论」中的待复核项按旧口径重读。
- 复核出口：取得「历史学习层产物均为整手成交」的实测证据（逐笔成交股数
  `% 100 == 0` 全量成立）后，方可把「待复核」改为「仍适用」；否则按新口径
  重跑并更新结论。

## 证据

- `src/quant/learning/config.py:127`（`DEFAULT_CARRY = CarryConfig(lot_size=100)`）
- `src/quant/learning/carry.py:76-80`（`_lot_floor` 实现）
- `src/quant/learning/evaluator.py:199`、`:425`（默认 `carry=DEFAULT_CARRY`）
- `tests/test_learning_walk_forward.py::test_default_carry_trades_whole_lots`（锁定默认 100 股）
- 登记：`config/methodology_change_registry.json` 同名 `change_id`（`affected_tables=[]`，
  以 `affected_scope` 声明为学习层模拟默认参数，不改 47 张契约数据表）。
