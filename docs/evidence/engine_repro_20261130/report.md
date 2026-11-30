# L1「引擎可复现」验收证据（2026-11-30）

- 对象：`src/backtest/runner` 规格执行链（`pipeline.execute`，与 `tools/run_backtest_spec.py --apply` 同一入口）
- 验收项：① 同一 spec 跑两次，`equity_curve` 与 `trades` 哈希逐位一致；② 3 只等权玩具策略逐笔手算与引擎输出对照
- 工具：`tools/l1_repro_check.py`（哈希）、`tools/l1_toy_manual_check.py`（手算）、`tools/run_backtest_spec.py --apply`（四要素）
- 不重算任何策略结论，不改研究口径

## 一、两次运行哈希

哈希口径：净值逐行 `date|float.hex(equity)`；成交逐笔 `json.dumps(trade, sort_keys=True, default=str)`；
按引擎输出顺序流式 sha256。用 `float.hex` 而非十进制格式化，避免舍入掩盖差异。

### 1.1 玩具 spec（3 只等权、月频、263 个交易日）

- spec：`docs/evidence/engine_repro_20261130/spec_toy3.json`，sha256 `51547b0d794db52e58a84834142c270031f94f3660a0b94aad2f7a637957ed9a`
- 样本：2025-01-02 ~ 2026-01-30，263 个交易日（≥ 项目 v3 规定的 250），13 次调仓、46 笔成交

| 运行 | PYTHONHASHSEED | code_head | equity_curve sha256 | trades sha256 |
|---|---|---|---:|---:|
| 第 1 次 | 1 | e2f7e39 | `f536d078bb917203cd6843cf858a78d745830a97fa0c59aebe3228e436e295c1` | `abfe522906146cc060c895d2f3fa0bb9c23bc89077617282280ab237f36c2390` |
| 第 2 次 | 2 | 793b890 | `f536d078bb917203cd6843cf858a78d745830a97fa0c59aebe3228e436e295c1` | `abfe522906146cc060c895d2f3fa0bb9c23bc89077617282280ab237f36c2390` |
| 种子探针（random_seed=20261131） | 11 | 793b890 | `f536d078bb917203cd6843cf858a78d745830a97fa0c59aebe3228e436e295c1` | `abfe522906146cc060c895d2f3fa0bb9c23bc89077617282280ab237f36c2390` |

equity_curve 306 行、trades 46 行；三次运行 `source_sha256` 均为
`090c84098b5e9a44b5af587675a3e58c34919431a6912373691496cbf68b6c4d`（`src/backtest`、`src/risk`、`src/data`
全部 `.py` 的路径+字节指纹），源码相同、逐位一致。

### 1.2 v3 冻结口径（全市场、月频、2010-01-04 ~ 2026-11-13）

- spec：`examples/backtest_recipes/v3_monthly.recipe.txt`，解析后 sha256 `d50190e6641e2707d5cff19d4e9a615227b444cd2143bb0af5eaa9eeacae9ad5`
- 规模：4,197 个净值点、604,453 笔成交、205 次调仓

| 运行 | PYTHONHASHSEED | code_head | equity_curve sha256 | trades sha256 |
|---|---|---|---:|---:|
| 第 1 次 | 1 | 793b890 | `f0fe281cb5289bb4e8964e0e27481c222d0781dc40cf16296844be5f79180b96` | `663806b49f36b56f2c11a9b8377aacd41eac4ecc3a03c24db64da40852a96ae7` |
| 第 2 次 | 7 | 793b890 | `f0fe281cb5289bb4e8964e0e27481c222d0781dc40cf16296844be5f79180b96` | `663806b49f36b56f2c11a9b8377aacd41eac4ecc3a03c24db64da40852a96ae7` |

两次运行同一 commit、同一 `source_sha256`（`090c84…b6c4d`）。此前在 `69e5858`/`1b9a92a` 两个
并行会话提交上各跑一次，哈希与上表完全相同，说明可复现性不依赖提交时点。
数据侧：`data/local_store/meta/daily_index.parquet` sha256 `7db706fd8c123153251ab1e251a0f8bf1aa89d0f3277b3d5dd01a9171a8ae430`，
自 2026-11-30 16:58:20 起未变，早于全部运行。

完整机器记录：`hashes.json`（含各次运行的 spec_sha256、行数、首末净值 hex）。

### 1.3 根因排查（逐项）

| 候选根因 | 证据 | 结论 |
|---|---|---|
| 随机种子 | `src/backtest` 内 `random` / `np.random` / `default_rng` / `shuffle` 命中 0；`random_seed` 仅在 `spec.py` 校验并写入 `_resolved`，执行链无消费方；不同 random_seed 的种子探针哈希与前两次完全相同 | 回测路径无 RNG，逐位一致是结构性的，不是「同种子碰巧一致」 |
| dict/set 遍历顺序 | 成分路径 `path[day] = sorted(keep)`；两次用 PYTHONHASHSEED=1/2（字符串哈希随机化不同）仍逐位一致 | 产物不依赖哈希顺序 |
| 多进程归并顺序 | `ProcessPoolExecutor` / `ThreadPoolExecutor` 只出现在 `backtest_engine` 参数寻优路径，runner 为单进程；v3 604,453 笔逐笔哈希一致 | 归并顺序不参与本次执行链 |
| 浮点累加 | 净值与成交额用 `float.hex` 逐位哈希，非 2 位小数 | 无隐藏舍入差异 |
| 读系统时间 | `run_id`、`created_at`、`timing` 均不在被哈希字段内 | 不影响哈希 |

## 二、玩具策略手算对照

- 标的：601012.SH / 601727.SH / 601933.SH（2025-01-01 ~ 2026-01-31 无除权除息记录，避免分红/送转干扰手算）
- 规则：等权权重 0.99/3、月频调仓、信号次日开盘成交；池模式买入缺口统一缩放 `min(1, 现金/总缺口)`
- 手算口径（不引用引擎或 CostModel 代码，独立实现）：
  - 成交价 = 当日原始开盘价；
  - 买入股数 = floor(预算 / (开盘价 × (1+买入费率)) / 100) × 100，再逐手回退到「成交额 + 实际费用 ≤ 可用现金」；
  - 卖出股数 = floor((持仓市值 − 权益 × 目标权重) / 开盘价 / 100) × 100；
  - 佣金 `max(成交额×0.00025, 5)`；过户费 `成交额×0.00002`；印花税（卖出）`成交额×0.0005`；滑点 `成交额×0.001`
- 结果：46 笔全部对照，**成交价差 0、股数差 0、费用差 0.000000（要求 ≤0.01 元）**；
  期末净值手算 1,071,090.11 = 引擎 1,071,090.11（差 0.000000）

| 序号 | 日期 | 代码 | 方向 | 成交价 | 股数 | 佣金 | 过户费 | 印花税 | 滑点 | 费用合计（引擎/手算） | 误差 |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 2025-02-05 | 601012.SH | 买 | 15.01 | 21,900 | 82.179750 | 6.574380 | 0 | 328.719000 | 417.47313 / 417.47313 | 0 |
| 4 | 2025-02-28 | 601012.SH | 卖 | 17.10 | 700 | 5.000000 | 0.239400 | 5.985000 | 11.970000 | 23.19440 / 23.19440 | 0 |
| 36 | 2025-10-31 | 601012.SH | 卖 | 21.41 | 2,500 | 13.381250 | 1.070500 | 26.762500 | 53.525000 | 94.73925 / 94.73925 | 0 |
| 46 | 2026-01-30 | 601727.SH | 卖 | 8.74 | 900 | 5.000000 | 0.157320 | 3.933000 | 7.866000 | 16.95632 / 16.95632 | 0 |

全 46 笔（含引擎成交额、逐项费用、现金余额、PASS/MISMATCH 标记）：`toy_reconcile.csv`；
引擎逐笔原始输出：`toy_engine_trades.csv`。

## 三、verdict 四要素

生产入口 `--apply` 落盘（`data/local_store/backtest_runs/20261130-171649_l1_toy3_equal_weight_1b9a92a/`）：

- spec：`spec.json`，sha256 与 1.1 节一致（`spec.py` 严格校验通过）
- recipe：本次走 `--spec` 机器入口，`recipe_sha256 = null`（无中文配方；v3 两次运行走 `--recipe`）
- metrics：`metrics.json`，annual 0.065909 / max_drawdown -0.156342 / trades 46 / rebalances 13
- data_basis：`status=recorded`、`version=dv-20261127-9c48c35aa2d1`、`digest=9c48c35aa2d1d9425dc9b56d9a21d20d6cf7bd3807dcce46efb985a4460963a4`、`data_as_of=2026-11-27`

## 四、边界与未覆盖

- 手算样本刻意选无除权标的，**未逐笔覆盖**分红/送转/配股记账分支；该分支仅在 v3 全市场运行中执行，未做手算对照。
- 证据生成期间并行会话持续提交，故以 `source_sha256`（`src/backtest`+`src/risk`+`src/data` 全部 .py）
  作为「同一份代码」的判据；1.2 主表两次运行 commit 与源码指纹均相同，另在 69e5858/1b9a92a 上交叉复现亦一致。
- 买入股数依赖引擎主循环内「前序代码已按当日收盘盯市」的权益基数口径（`AccountBook` 增量权益），手算已按此复现；该口径本身属引擎实现细节，未在本轮改动。
