# 回测分析操作说明（日频 A 股现货多头）

> 适用：日频、A 股现货、只做多（long-only）、组合再平衡型回测的全流程操作。
> 基准版本：`main` 分支 2026-12-21（本文所有 flag 均取自该版本的 argparse 定义，
> 未在代码中出现过的参数一律不写）。
> 关键前提：**默认 dry-run，`--apply` 才落盘**；所有命令均在仓库根目录执行。

## 0. 入口一览

| 入口 | 作用 | 默认行为 | 退出码 |
|---|---|---|---|
| `tools/run_backtest_spec.py` | 唯一正式回测 runner（人工 `--recipe` / 机器 `--spec`） | dry-run，只打印计划 | 0/1/2/3/130 |
| `tools/backtest_trust_benchmark.py` | 固定 spec 的真实数据端到端基线 + manifest + `--verify` | dry-run 打印计划 | 0/1/2/3 |
| `tools/performance_report.py` | 净值/交易 → HTML + Markdown 绩效报告（只读消费侧） | 直接生成报告 | 0/1/3 |
| `tools/repro/repro_manifest.py` | 写 manifest 与 trades/equity/metrics 三件套，`--verify-manifest` 复跑比对 | dry-run | 0/1/2/3/6/7 |
| `tools/repro/walk_forward.py` | 训练窗 → 紧随验证窗滚动评估 | dry-run 打印窗口计划 | 0/1/2/3/4/5/6 |
| `tools/repro/grid_scan.py` | `--grid key=v1,v2` 笛卡尔积扫描 | dry-run 展开网格 | 0/1/2/4/5/6 |
| `tools/repro/neighborhood.py` | `bootstrap` 置信区间 / `params` 单参数邻域（OAT） | bootstrap 需显式数据源；params 默认 dry-run | 0/1/2/3/4/5 |
| `tools/backtest_queue.py` | 多 spec 批量队列、并发上限、`--resume` 续跑 | 直接执行（可 `--dry-run`） | 0/1/2/130 |

复现类入口共用一张退出码表（`src/backtest/repro/exits.py`）：

```
0 成功   1 运行期异常   2 参数/规格非法   3 需要补数据（requires_data）
4 部分失败   5 全部失败   6 并行与串行结果不一致   7 manifest 指纹不一致
```

---

## 1. 环境与前置检查

### 1.1 解释器

Windows（生产口径）：

```bat
.venv\Scripts\python.exe -V
```

Linux/macOS（等价写法，本文其余命令按 Windows venv 书写）：

```bash
./.venv/bin/python -V
```

**判据**：Python 3.13+；`requirements` 中 `polars` / `pandas` / `numpy` / `scipy` 可导入。
若出现 `ModuleNotFoundError`，先装依赖再继续，不允许用系统 Python 顶替 venv。

### 1.2 数据路径（本地列存为唯一权威来源）

| 路径 | 用途 | 缺失后果 |
|---|---|---|
| `data/local_store/quotes/stock/**/<code>.parquet` | 个股日线（按文件名取代码，如 `600519.SH`） | 股票池缺码 → runner 退出 3 |
| `data/local_store/meta/daily_index.parquet` | 数据版本指纹 | 采集可复现信息失败 → 退出 2 |
| `data/local_store/meta/daily_index.manifest.json` | 同上（declared 字段） | 同上 |
| `data/local_store/meta/data_version.json` | 跑批基于哪版基础表 | 不阻断，`data_basis.status=unknown` |
| `data/local_store/meta/financials/valuation_daily.parquet` | 交易日历、上市天数、估值因子 | 配方含「预热 N 个交易日」或「上市天数」剔除即报缺文件 |

**注意**：`records.collect_repro()` 在**dry-run 阶段**就会读 `daily_index.parquet` +
`manifest.json`，所以「没有这两份 meta 文件」连 dry-run 都跑不出计划，
必须先补 meta 再谈回测。

### 1.3 产物目录

| 目录 | 谁写 | 说明 |
|---|---|---|
| `data/local_store/backtest_runs/` | `run_backtest_spec.py`、`backtest_trust_benchmark.py` | 每次 run 一个子目录；根目录 `index.json` 累计索引 |
| `data/local_store/backtest_manifests/` | `repro_manifest.py`（默认 `--manifest-dir`） | `<run_id>.manifest.json` + `<run_id>.trades.csv` / `.equity.csv` / `.metrics.json`；**当前不存在**，首次 `repro_manifest.py --apply` 时才创建 |
| `reports/pbo/pbo_result.json` | `tools/l6_robustness.py --out` | `performance_report --pbo` 的默认读取路径；**当前为空**，需先跑 `l6_robustness.py`；缺失时报告写 `pbo=not_executed` |
| `<队列文件>.state/` | `backtest_queue.py` | `tasks/<slug>/state.json`、`task.log`、`queue.lock` |

### 1.4 前置检查命令

```bat
git rev-parse --short HEAD
.venv\Scripts\python.exe tools\run_backtest_spec.py --list-registry
```

**判据**：`--list-registry` 打印 `factors` / `conditions` 两份清单且退出 0；
HEAD 记下来，后续所有指纹都与它对齐。

**常见报错**

| 报错 | 原因 | 处理 |
|---|---|---|
| `错误：必须给出 --recipe（人工入口）或 --spec（机器中间产物）` | 两个源都没给 | 二选一 |
| `错误：无法采集可复现信息：数据版本文件缺失：data/local_store/meta/daily_index.parquet` | meta 未生成（退出 2） | 先生成 daily_index 与其 manifest |
| `ModuleNotFoundError: polars` | 用了系统 Python | 换 `.venv` 解释器 |

---

## 2. 冻结口径（写 spec 之前先定死这 8 项）

冻结口径的唯一载体是 spec 的**公开字段**（`dump_spec` 键排序后的规范化 JSON），
`spec_sha256` 由它算出。改口径 = 改 spec = 换一个哈希，不允许「同一 spec 两种口径」。

| 项 | spec 字段 | 取值约束（`src/backtest/runner/spec.py`） |
|---|---|---|
| 股票池 | `universe.mode` + `universe.codes` | `all_market`（`codes` 必须为空）或 `explicit`（`codes` 非空）；代码形如 `600519.SH` |
| 区间 | `period.warmup_start` / `start` / `end` | ISO 日期，且 `warmup_start <= start <= end` |
| 调仓 | `rebalance.frequency` / `first_date` / `threshold` | `monthly` / `quarterly` / `semi` / `weekly` / `threshold`；`first_date >= warmup_start`；`threshold` 需 `max_drift ∈ (0,1)` |
| 权重 | `weighting` | 字符串方法名或 `{method, max_weight, vol_window}`；`equal` 禁止同时给 `max_weight` / `vol_window`；`score` 必须给 `factor` |
| 成本 | `cost.*` | 见 §4.4；`stamp_tax_basis` 与 `slippage_bps` 为必填 |
| 价格口径 | **不在 spec 内**（引擎固定 `adjustment='hfq'`） | 后复权价只作信号/估值基准，现金分红由 `dividend_tax` 单独记账，**两者不得叠加**，见 §4.8 |
| 基准 | **不在 spec 内** | spec 严格模式下写 `benchmark` 会直接报「未知字段」；基准只能作为 `performance_report --benchmark <csv>` 的输入，且一份报告只允许一个基准文件 |
| 种子 | `random.seed`（被消费）/ `random_seed`（仅记录） | 整数；`random.seed` 才注入 `random` 与 `numpy.random`，顶层 `random_seed` 是惰性元数据 |

**基准唯一性口径**：基准不参与回测计算，只在报告层与 IR/TE 使用；同一份报告不得
混用多个基准文件（`--benchmark` 只能给一次），报告正文需记 `benchmark_source`。

**种子口径**：`--seed N` 会写回公开 `random.seed` 并更新 `_resolved.random`，
因此 `spec.json` 快照、`spec_sha256` 与实际注入值同源（`spec.apply_seed`）。

---

## 3. 信任基准与 `--verify`

信任基准用**写死在脚本里的固定 spec**，命令行不可覆盖口径
（改口径必须改 `tools/backtest_trust_benchmark.py` 常量）：

- 区间 `2023-01-03 ~ 2025-12-31`，预热自 `2022-12-01`；
- 股票池 7 只显式大蓝筹、等权、月频；
- 成本：滑点 10bp、佣金 `0.00025`（最低 5 元）、`stamp_tax_basis=historical`、`impact_coef=0.015`；
- 撮合：引擎默认档（涨跌停 / 停牌 / T+1 / 整手），`tradability` 未开启。默认档含
  三个分支，结果对不上时先查这里：一字板（开盘即涨停且全天无回撤）买入按未成交计；
  跌停封死时卖出单挂不出，顺延到下一可成交日；停牌期间订单顺延，停牌日不计成交。
  完整撮合口径见 `docs/回测引擎实现说明_2026-11-30.md`。

### 3.1 看计划（不需数据）

```bat
.venv\Scripts\python.exe tools\backtest_trust_benchmark.py
```

**产物**：stdout 一段 JSON（`spec_sha256`、`period`、`universe`、`cost`、`tradability`、
`extensions`、`runs_dir`），**不写任何文件**。

### 3.2 实跑基线 · `requires_data`

```bat
.venv\Scripts\python.exe tools\backtest_trust_benchmark.py --apply
```

**预期产物**（`data/local_store/backtest_runs/<stamp>_trust_baseline_<head7>/`）：
`spec.json`、`metrics.json`、`daily_nav.csv`、`positions.parquet`、`run.log`、
`manifest.json`、`summary.md`；并更新 `backtest_runs/index.json`。

**通过判据**：stdout `status=ok`；`manifest.json` 中 `artifacts.{trades,equity,metrics}` 三项
各有 `rows` / `sha256`（`ARTIFACT_NAMES` 只有这三个键，**没有** `artifacts.combined`），
另查顶层 `combined.sha256` 与 `combined.rows`（= 三者 rows 之和）；`code.short`、
`data.version.parquet_sha256`、`spec.sha256` 均非 `unknown`。

### 3.3 复跑比对

```bat
.venv\Scripts\python.exe tools\backtest_trust_benchmark.py --verify ^
    data/local_store/backtest_runs/<run_id>/manifest.json
```

**通过判据**：退出 0，stdout `"status": "ok"` 且 `problems` 为空；
`checked` 含 `trades` / `equity` / `metrics` / `spec`。

**注意**：`--apply` 与 `--verify` 互斥（退出 2）；`--verify` 会**真正重跑一次**回测，
不落新 run 目录。**退出 1 = 指纹漂移**，此时先查代码 HEAD 与数据版本，不要直接覆盖旧 manifest。

**常见报错**

| 报错 | 处理 |
|---|---|
| `{"status":"requires_data", ..., "missing_codes":[...]}`（退出 3） | 补齐 `data/local_store/quotes/stock/**/<code>.parquet` |
| `无法采集数据版本：...`（退出 3） | 补 `meta/daily_index.parquet` 与其 manifest |
| `复跑不一致：N 项差异`（退出 1） | 看 `problems[].field`：`artifacts.*.sha256` → 结果变了；`spec.sha256` → 规格被改 |

---

## 4. spec 字段说明（`spec_version: backtest_spec/v1`）

严格模式：**未知字段、未实现名字、参数无人消费、越界取值一律报 `SpecError`**，
不静默补默认。顶层允许键见 `spec.py:validate_spec`：`spec_version`、`name`、
`description`、`period`、`universe`、`factor`、`exclusions`、`tradability`、
`rebalance`、`portfolio`、`cost`、`dividend_tax`、`experimental`、`random`、
`random_seed`、`industry_mapping_mode`、`weighting`、`constraints`。

### 4.1 基本块

| 字段 | 说明 |
|---|---|
| `spec_version` | 必须是 `backtest_spec/v1` |
| `name` | 英文 snake_case，小写字母/数字/下划线，不以数字开头（进 `run_id`） |
| `description` | 中文口径说明，随 run 落 `metrics.json` |
| `experimental` | 布尔；`true` 且 `stamp_tax_basis=fixed_0.0%` 才算零成本实验 |

### 4.2 `random` 与 `random_seed`

```json
"random": {"seed": 20261220}
```

- `random.seed` 是**唯一被消费**的种子：入口在计算开始前一次性
  `random.seed(N)` + `numpy.random.seed(N % 2**32)`，并把实际生效值写进
  `metrics.json` 的 `random.applied`，共四个键：`python_random`、
  `numpy_random_global`（= `N % 2**32`）、`generator`（`MT19937/RandomState(legacy)`）、
  `sources`（`["random", "numpy.random"]`），见 `spec.py:249-254`。
- 顶层 `random_seed` 只作为惰性元数据记录，**不驱动任何 RNG**（保留是为了不改变
  既有配方字节）。
- `--seed N` 覆盖两者并写回公开 spec，因此会改变 `spec_sha256`。
- 未给任何种子时：`random.requested/effective=null`、`seeded=false`，不注入随机源。

### 4.3 `rebalance`

```json
"rebalance": {"frequency": "monthly", "first_date": "2023-01-03"}
```

- `frequency`：`monthly` / `quarterly` / `semi` / `weekly` / `threshold`，全部已实现。
- `first_date`：可省略（默认取 `period.warmup_start`），但不得早于预热起点。
- `threshold` 频段必须同时给 `threshold.max_drift`，反之其他频段给 `threshold` 会报
  「语义冲突」而不是被忽略。
- walk-forward 每折会用 `window_spec` 把 `first_date` 夹到该折 `start` 之后。

### 4.4 `cost` 与 `portfolio`

```json
"cost": {
  "slippage_bps": 10,
  "impact_coef": 0.015,
  "commission_rate": 0.00025,
  "min_commission": 5.0,
  "stamp_tax_basis": "historical"
}
```

- `slippage_bps`（必填，≥0）：已含冲击的全额滑点；`impact_coef` 默认 **0**，
  非零即再叠加一次冲击项（重复计入风险，需显式声明理由）。
- `stamp_tax_basis`（必填）：`historical` 按成交日取历史税率；`fixed_0.0%` 仅限
  `experimental=true`；旧写法 `fixed_0.1%` 会被解析为 `historical`。
- `portfolio`：`initial_capital`（>0，必填）、`lot_size`（默认 100）、
  `cash_buffer`（默认 0.01，`[0,1)`）、`pooled_cash`（默认 `False`，即逐票分桶；
  `true` 为共用现金池）、`cash_annual_rate`（默认 0，不计息）、
  `tick_size`（`"auto"` 或正数）。

### 4.5 `weighting` 与 `constraints`

```json
"weighting": {"method": "inverse_vol", "max_weight": 0.1, "vol_window": 60},
"constraints": {
  "industry_neutral": true, "style_neutral": true,
  "var_limit": 0.02, "cvar_limit": 0.03, "te_limit": 0.05, "turnover_limit": 0.3,
  "var_window": 60, "te_window": 60, "var_confidence": 0.95,
  "style_neutral_method": "equal_group", "style_neutral_controls": []
}
```

- `weighting.method`：`equal`（默认）/ `score`（需 `factor`）/ `inverse_vol` / `risk_parity`；
  `max_weight ∈ (0,1]`、`vol_window ≥ 2`，两者在 `equal` 下均报错（参数无人消费）。
- `constraints` 允许键共 **11** 个（`extensions.py` 的 `CONSTRAINT_FIELDS`）：
  开关 `industry_neutral` / `style_neutral`；限额 `var_limit` / `cvar_limit` /
  `te_limit` / `turnover_limit`；窗口 `var_window` / `te_window` / `var_confidence`；
  选项 `style_neutral_method`（`equal_group` 默认 / `regression`）与
  `style_neutral_controls`（风格名列表，默认 `[]`）。四个限额必须为正数或 `null`（关闭），
  两个窗口 `≥2`，`var_confidence ∈ (0,1)`。约束在打分权重之后按
  `industry_neutral → style_neutral → var → cvar → te → turnover` 顺序施加，
  逐项报告写进 `metrics.json` 的 `constraints_report`。
- `style_neutral_controls` 只在 `style_neutral_method=regression` 下生效：
  `equal_group` 下给非空列表直接报错（不静默忽略），见 `extensions.py:156-160`。
- 未实现能力（当前无）会被登记在 `_resolved.extensions.not_executed`，并在 `--apply`
  前由 `assert_executable` 拒绝，不会产出「标注与实际不符」的结果。

### 4.6 `fill_model` —— 不是 spec 字段

`fill_model` 属于**引擎层参数**（`src/backtest/engine/fills.py`：
`FILL_MODELS = ('all_or_none', 'partial')`，`DEFAULT_FILL_MODEL = 'all_or_none'`），
由引擎构造参数传入，**spec 里没有这个键**；写进 spec 会命中
`规格出现未知字段 ['fill_model']`。

- 现货多头的 spec 级可达开关是 `tradability`（默认 `research_default()` 即
  `enabled=False`，其余项 `suspend/st/delisting/new_listing=true`、
  `new_listing_days=60`），它控制可交易性过滤，不控制撮合粒度。
  **影响面**：开启后 ST / 退市 / 次新按日剔除，股票池口径随之改变，
  该口径必须与 `exclusions` 剔除链分开记录，不得混为一条「剔除」口径。
- 需要部分成交口径时，走引擎/测试路径（参考 `tests/test_partial_fill.py`），
  当前正式 CLI 不暴露该开关；**不得**在文档或报告里把它写成 spec 参数。

### 4.7 其他

| 字段 | 说明 |
|---|---|
| `factor` | `null` = 等权全持；否则 `{name, params, quantile}`，`quantile.buckets` 2~20、`direction` `asc`/`desc`、`action` `hold_bucket`/`exclude_bucket`、`bucket` 1~buckets、`min_names` 默认 50 |
| `exclusions` | 数组，**顺序即执行顺序**；同名条件不得重复；名字必须能在 registry 解析 |
| `tradability` | 可交易性过滤，缺省关闭 |
| `dividend_tax` | 缺省政策原文分档；`mode=flat, flat_rate=0` 仅用于复现旧口径 |
| `industry_mapping_mode` | 默认 `fixed_at_start`（起始日快照） |

### 4.8 价格口径（复权）——不属于 spec 字段

- 引擎装载数据默认 `adjustment='hfq'`（后复权，`compute.py:61`），
  即**信号 / 指标 / 净值都用后复权价**；撮合价、涨跌停判定、成本用原始价
  （`raw_open` / `raw_close`），权益估值按 `现金 + Σ(股数 × 原始收盘价)`。
- `price_basis`（`'auto'` / `'adjusted'` / `'raw'`）是引擎构造参数，
  **spec 里没有这个键**，写进 spec 会命中「未知字段」。
- 现金分红由 `dividend_tax` 在除权日按 `每股派息 × 持仓股数` 计入现金，
  送转同步增加股数；因此**禁止在后复权价之上再叠加现金分红**——
  后复权价本身已按除权事件上调，两者同时计就是双重计入，收益被系统性高估
  （依据 `src/backtest/engine/corporate_actions.py:5-15`）。
- 同理，**不得**拿「后复权买入持有」净值当现金口径回测的对照基准：
  两者分红处理不同，差异不是引擎偏差。

---

## 5. 单次运行与产物清单（`requires_data`）

### 5.1 三步走

```bat
:: 1) 只看解析结果（打印剔除链顺序，不跑回测、不写文件）
.venv\Scripts\python.exe tools\run_backtest_spec.py --recipe examples\backtest_recipes\v3_monthly.recipe.txt --parse-only

:: 2) dry-run：校验规格 + 打印执行计划（含 run_id、repro、data_basis）
.venv\Scripts\python.exe tools\run_backtest_spec.py --spec work\spec.json

:: 3) 实跑并落运行记录
.venv\Scripts\python.exe tools\run_backtest_spec.py --spec work\spec.json --seed 20261220 --apply
```

**判据**：`--parse-only` / dry-run 退出 0 且不新增任何目录；`--apply` 退出 0，
stdout `status=ok` 并给出 `run_id`、`run_dir`、`index`、`metrics`（`annual`、
`max_drawdown`、`turnover_two_way`、`cost_share_of_gross`、`rebalances`）。

### 5.2 run 目录内容

| 文件 | 何时有 | 说明 |
|---|---|---|
| `spec.json` | 总是 | 规范化 spec 字节（键排序），`spec_sha256` 同源 |
| `recipe.txt` | 用 `--recipe` 时 | 配方原文 |
| `metrics.json` | 总是 | `schema=backtest_run/v1`：`repro`、`data_basis`、`period`、`portfolio`、`cost`、`execution_assumptions`、`random`、`metrics`、`extensions`、`skipped`、`contract_violations`、`nav_rows`、`positions` |
| `daily_nav.csv` | 总是 | 两列 `date,equity`，可直接喂 `performance_report --equity` |
| `positions.parquet` | 总是 | 成交日收盘持仓快照（含 `weight`） |
| `run.log` | 总是 | INFO 级运行日志 |
| `progress.json` | 运行中 | 每 250 交易日或 5 秒覆盖写；结束时 `status=ok` |
| `daily_nav.partial.csv` | 仅运行中/失败 | 成功收尾时**自动删除**；失败保留供排查 |
| `manifest.json` / `summary.md` | 仅信任基准 | 见 §3 |

**重要**：逐笔成交**不单独落盘**（`pipeline` 注释：供引擎可复现哈希与手算对账，
`trades` 只随 `metrics` 进入指纹）。要拿 `trades.csv`，用
`repro_manifest.py --apply`（见 §6.1）或自己从结果对象导出；不要以为 run 目录里有。

### 5.3 退出码与中断

| 退出码 | 含义 | 处理 |
|---|---|---|
| 1 | 运行期异常，失败现场保留（`progress.json` / `daily_nav.partial.csv`） | 读 `run.log` |
| 2 | 规格/参数非法，或无法采集可复现信息 | 按 stderr 提示改 spec |
| 3 | 逐日 PIT 行业覆盖缺失（`IndustryCoverageError`），stdout 给 `as_payload()` | 补行业 PIT 表，不回退起始日快照 |
| 130 | Ctrl+C | 中性：正式数据未改，重跑即可 |

**常见报错**

| 报错 | 处理 |
|---|---|
| `错误：--parse-only 与 --apply 互斥` | 分两次调用 |
| `规格出现未知字段 ['xxx']` | 删掉该键（`fill_model`、`benchmark` 都不在 spec 白名单） |
| `period 日期顺序非法` | 检查 `warmup_start <= start <= end` |
| `rebalance.first_date=... 早于预热起点` | 把 `first_date` 调到预热起点之后 |
| `weighting=score 需要 factor 截面` | 补 `factor` 或改回 `equal` |
| `以下扩展能力尚未实现（not_executed）` | 改回默认（`equal` / 月季半年周频 / 约束全关） |

---

## 6. 绩效报告（只读消费侧）

### 6.1 准备 trades CSV（`requires_data`）

```bat
.venv\Scripts\python.exe tools\repro\repro_manifest.py --spec work\spec.json --apply ^
    --manifest-dir data\local_store\backtest_manifests
```

**产物**：`<run_id>.manifest.json`、`<run_id>.trades.csv`、`<run_id>.equity.csv`、
`<run_id>.metrics.json`；stdout 给 `combined_sha256` 与现成的
`--verify-manifest` 命令。

### 6.2 生成报告

```bat
.venv\Scripts\python.exe tools\performance_report.py ^
    --equity data\local_store\backtest_runs\<run_id>\daily_nav.csv ^
    --trades data\local_store\backtest_manifests\<run_id>.trades.csv ^
    --benchmark work\benchmark\510300_daily.csv ^
    --frequency daily --risk-free 0.0 ^
    --out-html reports\perf\<run_id>_performance.html ^
    --out-md   reports\perf\<run_id>_performance.md ^
    --title "v3 月频绩效"
```

参数（与 `--help` 一致）：

| flag | 取值 / 默认 | 说明 |
|---|---|---|
| `--result` | JSON | 净值按 `equity_curve` → `nav` → `equity` 取第一个非空；交易取 `trades` |
| `--equity` | CSV `date,equity` | 覆盖 `--result` 内净值 |
| `--trades` | CSV `date,signal,price,shares[,cost,stock_code,adv]` | `signal` 必须是 `buy`/`sell`，非法行被过滤并计入诊断 |
| `--benchmark` | CSV，日期列 `date`/`trade_date`/`日期` + 净值列 `equity`/`nav`/`close`/`收盘` | 算 IR/TE；缺失时 IR/TE 标 `requires_data`，不填 0 |
| `--pbo` | 默认 `reports/pbo/pbo_result.json` | 该文件存在即自动读取；缺失标 `not_executed` 并给生成命令 |
| `--pbo-matrix` | CSV 宽表/长表或 JSON | **优先级高于 `--pbo`**，现场算 CSCV PBO + DSR |
| `--pbo-n-blocks` | 16（偶数） | 短样本自动降到 `期数 // 2` |
| `--pbo-n-trials` | 矩阵列数 | 单列矩阵必须显式给 |
| `--frequency` | `daily`（可选 `weekly`/`monthly`） | 决定风险指标年化因子 |
| `--risk-free` | 0.0 | 年化无风险利率（小数） |
| `--rolling-window` | 252 | 滚动回撤窗口，按期数 |
| `--top-drawdowns` | 5 | 展示最差回撤区间条数 |
| `--plotly` | `inline`（或 `cdn`） | `inline` 离线可看 |

**默认输出**：未给 `--out-html` / `--out-md` 时落到输入同目录
`<stem>_performance.html` / `.md`（`--result` 优先于 `--equity` 作 stem）。

**通过判据**：退出 0；stdout 一行 `status=... annual=... max_drawdown=... sharpe=...
ir=... te=... pbo=...`，HTML 与 MD 均非空。

**常见报错**

| 报错 | 处理 |
|---|---|
| `错误：必须提供 --result 或 --equity 之一`（退出 1） | 至少给净值来源 |
| `错误：读取基准/PBO 输入失败`（退出 1） | 基准缺 `date/equity` 列（错误里会列出候选列名） |
| `status=requires_data`（退出 3） | 无可用净值；检查 `daily_nav.csv` 是否为空/含非正净值 |
| 交易行被大量过滤 | `signal` 大小写/取值不合法，或 `price`/`shares` 非数值 |

---

## 7. PBO / DSR

两条路径，**优先用矩阵现算**：

### 7.1 现场算（推荐）

```bat
.venv\Scripts\python.exe tools\performance_report.py ^
    --equity data\local_store\backtest_runs\<run_id>\daily_nav.csv ^
    --pbo-matrix work\pbo_matrix.csv --pbo-n-blocks 16 ^
    --out-html reports\pbo\<run_id>_pbo.html --out-md reports\pbo\<run_id>_pbo.md
```

矩阵要求：**行 = 期间、列 = 试验**；CSV 支持宽表（首列期间）与长表
（试验列候选 `trial`/`strategy`/`candidate`/`试验`/`策略`，收益列候选
`return`/`ret`/`monthly_return`/`收益`），JSON 同义；非数值/缺失行整行剔除；
块数自动降到 `期数 // 2` 并保持偶数。

**通过判据**（报告区块口径）：`pbo.status=executed` 且输出 `pbo`、`dsr`、
`n_trials`、`n_periods`、`n_blocks`、`selected_trial`；若 `n_periods` 过少，
状态为 `not_executed` 并在 `reason` 说明，**不得当作通过**。

> PBO 在 L3 口径里只是诊断项，不构成通过门槛；通过判据以
> `docs/回测验收阶梯_L3_单信号检验标准.md` 的 DSR / 经验 p / K 为准。

### 7.2 读本地结果文件

```bat
.venv\Scripts\python.exe tools\l6_robustness.py --family-id <family> --out reports\pbo\pbo_result.json
.venv\Scripts\python.exe tools\performance_report.py --equity ... --pbo reports\pbo\pbo_result.json ...
```

`--pbo` 只读该 JSON，不重算；文件不存在或 PBO 为空时标 `not_executed` 并给生成命令。
`tools/l6_robustness.py` 依赖真实净值与族表 `config/l3_families.json`，**`requires_data`**。

---

## 8. bootstrap 与参数邻域

### 8.1 bootstrap（`requires_data`）

```bat
.venv\Scripts\python.exe tools\repro\neighborhood.py bootstrap ^
    --run-dir data\local_store\backtest_runs\<run_id> ^
    --n-boot 1000 --seed 20261220 --block-length 20 --level 0.95 ^
    --methods iid,block
```

| flag | 默认 | 说明 |
|---|---|---|
| `--run-dir` / `--series` | 二选一必填 | run 目录读 `daily_nav.csv`；`--series` 支持 equity 列折算或 `ret`/`return` 列直读 |
| `--n-boot` | 1000 | 重采样次数 |
| `--seed` | 20261220 | 同种子结果逐位可复现 |
| `--block-length` | 20 | block 分块长度 |
| `--level` | 0.95 | 置信水平 |
| `--min-obs` | 30 | 不足即 `requires_data`（退出 3） |
| `--methods` | `iid,block` | 只接受这两个口径 |

**通过判据**：退出 0；`observations >= 30`；`iid` 与 `block` 两个区块均给
`annual` / `sharpe` / `max_drawdown` / `win_rate` 的点估计与区间；
`annual` 区间跨 0 时不得下「稳健正收益」结论。

### 8.2 参数邻域（OAT，单参数逐点扰动，不是笛卡尔积）

```bat
:: 先看邻域点
.venv\Scripts\python.exe tools\repro\neighborhood.py params --spec work\spec.json ^
    --neighbor cost.slippage_bps=5 --steps 2 --bound cost.slippage_bps=0:50

:: 实跑
.venv\Scripts\python.exe tools\repro\neighborhood.py params --spec work\spec.json ^
    --neighbor cost.slippage_bps=5 --steps 2 --bound cost.slippage_bps=0:50 ^
    --workers 2 --min-obs 30 --csv work\neighbor\slippage.csv --apply
```

- `--neighbor key=step`：参数点路径 + **正数**步长；同一参数只允许一行。
- `--bound key=min:max`：单侧可留空（`key=0:` / `key=:10`）；越界点记 `out_of_bounds`。
- `--min-obs`：单点最小收益点数，不足记 `requires_data`。
- 结果 `status` 为 `ok` / `partial` / `all_failed`，对应退出 0 / 4 / 5；
  `not_executed` 与 `out_of_bounds` 的点**保留并写原因**，不静默丢点。

**通过判据**：基准点（params 为空那行）`delta_annual ≈ 0`；邻域内 `delta_annual`
方向单调、无悬崖；有悬崖即结论对参数敏感，不得进清单。

---

## 9. walk-forward 分段（`requires_data`）

```bat
.venv\Scripts\python.exe tools\repro\walk_forward.py --spec work\spec.json ^
    --train-days 504 --test-days 126 --min-test-days 20 ^
    --workers 4 --check-serial --manifest-dir work\wf\manifests --apply
```

| flag | 默认 | 说明 |
|---|---|---|
| `--recipe` / `--spec` | 二选一必填 | 规格来源 |
| `--train-days` / `--test-days` | 必填 | **自然日**长度 |
| `--step-days` | = `--test-days` | 前移天数；等于 test 即不重叠 |
| `--min-test-days` | 20 | 尾窗截断后少于该值即跳过 |
| `--skip-train` | 关 | 只跑样本外，无训练折指标 |
| `--workers` | 1 | 进程数 |
| `--check-serial` | 关 | 仅 `--workers > 1` 时生效，先做串行 vs 并行逐值比对 |
| `--manifest-dir` | 不写 | 每折成功即写 `fold_XX_train.manifest.json` / `fold_XX_test.manifest.json` |
| `--json` | 关 | 输出完整 JSON（含每折窗口与指标） |

**窗口规则**：窗口按 spec 的 `period.start ~ period.end` 切；每折 `window_spec`
把起点夹到 `warmup_start` 之后，并把 `rebalance.first_date` 夹到该折起点。
没有完整窗口时退出 2，提示减小 `--train-days` / `--test-days` 或放宽 `--min-test-days`。

**产物**：stdout 人类可读汇总（每折训练/样本外年化、回撤、状态）+ 结尾
`样本外 annual 均值 / 标准差 / 胜率（n 折）` 与 `年化衰减`；`--json` 给
`folds[].window` / `params` / `train` / `test`、`summary.test|train`、`status`。

**通过判据**：`status=ok`；样本外 `n` 折数 ≥ 计划折数；`annual_degradation`
（= 样本外均值 − 训练均值）有值且能解释；`--check-serial` 不返回 6。

**常见报错**

| 报错 / 退出码 | 处理 |
|---|---|
| `错误：没有任何完整窗口`（2） | 放宽窗口或缩短 train/test |
| `错误：并行与串行结果不一致，首个差异 ...`（6） | 视为实现缺陷，修代码后再跑，不得以并行结果为准 |
| 部分折失败（4）/ 全部失败（5） | 看 `folds[].test.error`；常见是逐日 PIT 覆盖缺数据 |

---

## 10. 网格扫描（`requires_data`）

```bat
:: 先展开网格（不跑回测）
.venv\Scripts\python.exe tools\repro\grid_scan.py --spec work\spec.json ^
    --grid cost.slippage_bps=5,10,15 --grid factor.quantile.buckets=5,10

:: 实跑 + 落汇总 CSV + 保留净值（供 PBO 矩阵）
.venv\Scripts\python.exe tools\repro\grid_scan.py --spec work\spec.json ^
    --grid cost.slippage_bps=5,10,15 --grid factor.quantile.buckets=5,10 ^
    --workers 4 --with-nav --csv work\grid\summary.csv --json > work\grid\grid.json
```

- `--grid key=v1,v2`：可重复，多个 `--grid` 取**笛卡尔积**；键是**点路径**，
  必须命中公开 spec 已有叶子字段（`cost.slippage_bps`、`portfolio.pooled_cash` 合法；
  `fill_model`、`benchmark` 这类不存在的路径直接报错）。
- 取值按字面类型解析（`true/false/null`、整数、小数、其余原样字符串）；
  每格展开后重新 `validate_spec`，坏格只废自己。
- `--check-serial` 要求 `--workers >= 2`（否则直接报错）；不一致退出 6。
- `--csv` 列：`point, status, <参数列...>, annual, max_drawdown, final_equity,
  trades, turnover_two_way, cost_bps, trades_sha256, metrics_sha256, error`。

**通过判据**：`summary.total` = 各 `--grid` 取值数之积；`status=ok`（或明确
`partial` 且失败点原因可解释）；`best_by_annual` 存在；同一参数组合重复跑
`trades_sha256` 一致。

**从网格 JSON 造 PBO 矩阵**（`--with-nav` 后每点带 `nav`，参考脚本，落 `work/`）：

```python
import json

import pandas as pd

payload = json.load(open('work/grid/grid.json', encoding='utf-8'))
series = {}
for row in payload['points']:
    if row.get('status') != 'ok' or not row.get('nav'):
        continue
    equity = pd.Series({d: e for d, e in row['nav']}).sort_index()
    series[f"point{row['point']}"] = equity.pct_change()
pd.DataFrame(series).dropna().to_csv('work/pbo_matrix.csv', index_label='date')
```

**常见报错**

| 报错 | 处理 |
|---|---|
| `参数路径不存在：xxx` | 改成公开 spec 里真实存在的叶子字段 |
| `--check-serial 要求 --workers >= 2` | 调大 workers 或去掉该 flag |
| `--grid 参数重复：xxx` | 同一参数只允许一行，取值用逗号并列 |

---

## 11. 批量队列与 `--resume`（`requires_data`）

队列文件（`.json` / `.yaml`）：

```json
{"tasks": [
  {"name": "v3_monthly",   "spec": "work/specs/v3.json", "overrides": {"rebalance": {"frequency": "monthly"}}},
  {"name": "v3_quarterly", "spec": "work/specs/v3.json", "overrides": {"rebalance": {"frequency": "quarterly"}}}
]}
```

```bat
:: 看计划（不取锁、不写状态、不调用 runner）
.venv\Scripts\python.exe tools\backtest_queue.py --queue work\queue.json --dry-run

:: 正式跑
.venv\Scripts\python.exe tools\backtest_queue.py --queue work\queue.json --concurrency 2

:: 只重试失败/未跑
.venv\Scripts\python.exe tools\backtest_queue.py --queue work\queue.json --resume

:: 只跑指定任务
.venv\Scripts\python.exe tools\backtest_queue.py --queue work\queue.json --only v3_monthly,v3_quarterly
```

| flag | 默认 | 说明 |
|---|---|---|
| `--queue` | 必填 | `.json` / `.yaml` / `.yml` |
| `--state-dir` | `<队列文件名>.state` | 状态与日志根目录 |
| `--concurrency` | 1，上限 4 | 并发上限（`MAX_CONCURRENCY = 4`） |
| `--resume` | 关 | 跳过 `succeeded` / `cancelled`，只重试 `failed` / `pending` |
| `--only` | 无 | 可重复或用逗号分隔；未知名字报错退出 2 |
| `--dry-run` | 关 | 只打印计划 |
| `--json` | 关 | 机读输出 |

**执行方式**：每个任务调 `tools/run_backtest_spec.py --spec ... --apply`（配方任务走
`--recipe`）；`overrides` 只对 **JSON spec** 生效——深合并后写到任务目录
`spec.merged.json` 再执行，**不改原 spec 文件**；配方文件不支持 overrides。

**产物**：`<state_dir>/tasks/<slug>/state.json`（`pending/running/succeeded/failed/cancelled`
+ `attempts` / `pid` / `exit_code` / `message`）、`task.log`（含实际命令行与退出码）、
`<state_dir>/queue.lock`。

**通过判据**：退出 0；`成功：N` = 任务总数；再次 `--resume` 时 `计划执行：0`。

**常见报错**

| 报错 / 退出码 | 处理 |
|---|---|
| `错误：... 队列被占用`（2） | 同一队列目录只允许一个进程；等前一个结束 |
| `只有 JSON spec 支持 overrides`（2） | 先导出 spec.json，或删掉 `overrides` |
| 退出 1（部分失败） | 逐个看 `tasks/<slug>/task.log` 末尾；`--resume` 只重试失败项 |
| 退出 130（Ctrl+C） | 运行中任务下次启动自动改判 `failed`，用 `--resume` 续跑 |

> 中断后**不要删 state 目录**：`running` 是易失状态，下次加锁进程会统一改判 `failed`；
> 删除状态等于放弃失败隔离与续跑依据。

---

## 12. 验收清单

按顺序逐项打勾，任一项不满足即不得引用数值。

| # | 检查 | 命令 / 判据 | 是否需要数据 |
|---|---|---|---|
| 1 | 指纹一致 | `backtest_trust_benchmark.py --verify <manifest>` 退出 0，`problems` 空 | 是 |
| 2 | manifest 齐全 | `manifest.json` 含 `spec.sha256`、`data.version.parquet_sha256`、`code.short`、`params`、`env`；`artifacts.{trades,equity,metrics}` 各有 `rows`/`bytes`/`sha256`，另有**顶层** `combined.sha256` / `combined.rows`（= 三者 rows 之和），`artifacts.combined` 不存在；meta 缺失时 `data.version.*` 为 `unknown`，按 §1.2 先补 meta | 是 |
| 3 | 三件套可复跑 | `repro_manifest.py --verify-manifest <manifest>` 退出 0（不一致为 7） | 是 |
| 4 | 基准唯一 | 每份报告只有一个 `--benchmark` 文件，报告内 `benchmark_source` 唯一；spec 内无 `benchmark` 键 | 是 |
| 5 | 默认档 golden 不变 | `pytest -q tests/test_golden_snapshot.py` 全绿（含阴性对照） | 否 |
| 6 | 入口回归 | `pytest -q tests/test_backtest_trust_benchmark.py tests/test_backtest_queue.py tests/test_repro_manifest.py tests/test_repro_walkforward_grid.py tests/test_repro_neighborhood.py tests/test_performance_report.py` | 否 |
| 7 | 种子可复现 | 同 `--seed` 跑两次，`metrics.json` 的 `random.applied` 四项（`python_random` / `numpy_random_global` / `generator` / `sources`）全同，且 `trades` 指纹一致 | 是 |
| 8 | 并行一致 | `--check-serial`（walk-forward / grid）不返回 6 | 是 |
| 9 | 报告状态 | 报告 `status` 不含 `requires_data` / `not_executed`（缺基准、缺 PBO 时必须显式写缺口，不得填 0） | 是 |
| 10 | 复权口径 | 分红只在原始价现金口径计入，未与后复权价叠加；对照基准不是「后复权买入持有」净值（见 §4.8） | 否 |

**收尾三问**：有没有把 dry-run 计划当成已跑结果？有没有把 run 目录当成有 `trades.csv`？
有没有在 `requires_data` 状态下引用过任何数值？

---

## 附：本文口径来源

- `tools/run_backtest_spec.py`、`tools/backtest_trust_benchmark.py`、
  `tools/performance_report.py`、`tools/backtest_queue.py`、
  `tools/repro/{walk_forward,repro_manifest,grid_scan,neighborhood}.py` 的 argparse 定义；
- `src/backtest/runner/{spec,recipe,records,extensions,constraints,progress,pipeline}.py`；
- `src/backtest/repro/{fingerprint,exits,grid,windows,neighborhood}.py`；
- `src/backtest/reporting/{inputs,robustness,extended_metrics}.py`；
- `src/backtest/queue/{models,runners,executor}.py`、`src/backtest/engine/fills.py`、
  `src/risk/tradability.py`。

以上所有 flag 已在 2026-12-21 用 `--help` 逐个核对；未在代码中出现的参数没有写入本文。

**未采纳项**（审查报告 §3 可选 5 条，本次未改）：O1 §10 `--csv` 列清单未逐列核实，以脚本实际输出为准；O2 §11 `--concurrency` 上限 4 的 `MAX_CONCURRENCY` 常量值未再核；O3 §1.4 `--list-registry` 输出内容未逐字核对；O4 未核对 `.venv` 实际 Python 版本；O5 §10 `--grid 参数重复` 完整文案未按源码补全。
