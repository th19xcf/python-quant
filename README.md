# 中国股市量化分析系统

基于 Windows 平台的 Python 量化分析系统，专注于 A 股技术分析、回测引擎、多因子选股与可视化。

**技术栈**：Python 声明 `>=3.13,<3.15`（实测矩阵见「开发约定」）/ PySide6（可选组 `gui`）/ Polars / SQLAlchemy + MySQL / Loguru / Poetry（`poetry.lock` 锁定全部传递依赖）

**许可证**：[MIT](LICENSE)

---

## Quickstart（10 行命令跑通第一次回测）

```bash
# 1. 克隆并进入项目
git clone <your-repo> && cd quant

# 2. 安装依赖（Poetry 按 poetry.lock 精确安装，跨机器版本可复现）
poetry install              # 运行时 + dev（含 gui 组）
poetry install --without gui # 无桌面：只装核心回测/因子引擎，不装 PySide6
poetry install --with gpu   # 可选：仅 CUDA 环境，额外安装 cupy

# 3. 配置数据库与通达信路径
cp .env.example .env            # 已被 .gitignore 保护
# 编辑 .env，至少填 DATABASE__USERNAME / DATABASE__PASSWORD / DATABASE__DATABASE

# 4. 启动桌面 UI（行情图 + 策略回测对话框）
poetry run python -m src.main
```

UI 中打开「策略回测」对话框 → 选股票代码 / 日期范围 / 策略类型 → 运行。
回测内部使用**后复权价**，涨跌停幅度按板块自动推导（创业板/科创板 20%、ST 5%、北交所 30%、主板 10%）。

### 依赖安装镜像（pip.ini，用户级，不进仓库）

本机 `WIN-89OIO4IPIFN` 的 pip 走国内镜像，配置在用户级 `%APPDATA%\pip\pip.ini`：

- `index-url = https://pypi.tuna.tsinghua.edu.cn/simple`（清华 TUNA）；备用源阿里云 `https://mirrors.aliyun.com/pypi/simple` 写在文件注释里，需要时改成 `extra-index-url` 一行启用
- `timeout = 60`、`retries = 5`、`disable-pip-version-check = true`
- 覆盖范围：系统 `pip` 与 `.venv\Scripts\python.exe -m pip` 读同一份文件（venv 内无独立 `pip.ini` / `pip.conf`）。**注释只能用 ASCII**——写入中文注释会让旧版本 pip 报 `Configuration file contains invalid cp936 characters` 并整份配置失效
- 验证：`pip config list` 显示上述键；`pip download --no-deps --no-cache-dir -v six` 的日志应为 `GET /simple/six/` 打到 `pypi.tuna.tsinghua.edu.cn:443`，不出现 `files.pythonhosted.org`
- 回滚：删除 `%APPDATA%\pip\pip.ini` 即恢复 PyPI 官方源；若该文件原本已存在，改前须先备份原文件，回滚时还原备份

### 数据源前置条件（四选其一或组合）

项目内置三套数据源，但**默认只注册本地通达信一套**：`src/utils/config.py` 的
`data.allow_remote_sources` 默认为 `False`，`DataService` 在该开关关闭时只注册
TDX、不发起任何网络请求（见 `src/data/services/data_service.py`）。只有显式设置
`DATA__ALLOW_REMOTE_SOURCES=true`，才会按 `DataFetcher.register_source` 的注册顺序
追加 BaoStock / AkShare；远程源之间是并行竞速（首个成功即取消其余），不是串行 failover。

| 数据源 | 类型 | 启动条件 | 依赖 |
|---|---|---|---|
| **通达信本地**（TdxHandler） | 本地文件 | 恒注册；`.env` 中 `DATA__TDX_DATA_PATH` 指向通达信 VIPDOC 目录 | Windows 上需已安装通达信客户端，默认 `C:\new_tdx\vipdoc` |
| **BaoStock** | 网络 API | 需 `DATA__ALLOW_REMOTE_SOURCES=true`；缺失依赖时该源自动跳过 | `pyproject.toml` 已声明可选组 `baostock`，国内网络 |
| **AkShare** | 网络 API | 需 `DATA__ALLOW_REMOTE_SOURCES=true`；缺失依赖时该源自动跳过 | `pyproject.toml` 已声明 `akshare`，国内网络 |
| **腾讯行情补数**（`src/data/tencent`） | 网络 API，离线补数 | 仅显式 CLI `python -m src.data.tencent` 触发；**不注册到 DataFetcher**，只把远程数据写入本地列存，运行时读路径不经过它 | `requests`，国内网络 |

推荐开发期把通达信 VIPDOC 准备好（2GB 左右，官网下载）；需要在线源兜底或回补退市股时再显式打开远程开关。

### 数据库配置

`.env.example` 有模板，必填项：

```
DATABASE__HOST=localhost
DATABASE__PORT=3306
DATABASE__USERNAME=<your-user>
DATABASE__PASSWORD=<your-password>   # .env 已被 .gitignore 保护
DATABASE__DATABASE=stock_quant
```

当前代码默认只支持 **MySQL 8.0**（SQLAlchemy 方言 `mysql+pymysql`），其他数据库未测试。首次启动系统会尝试建表。
无数据库也能跑（单文件自包含回测见下），但缺少实时行情 + 因子分析。

### 端到端 Quickstart（一条命令跑通「取数 → 因子 → 回测 → 报告」）

```bash
python examples/quickstart.py                                            # 合成数据，零配置
python examples/quickstart.py --bars 1200                                # 加长样本
python examples/quickstart.py --real 600000.SH --start 2023-01-01 --end 2024-12-31   # 真实数据源
```

流程：合成/取数 → `calculate_factors_cross_sectional` 计算动量因子 → 按因子截面排名选前 2 只
→ `run_backtest` 组合回测（MA 择时）→ 报告落到 `examples/output/`（`report.json` /
`trades.csv` / `equity_curve.csv`）。

脚本默认不读 `.env`、不连数据库，克隆后即可运行；带 `--verbose` 可打开框架日志。
关键不变量断言失败时返回非 0，可直接当作冒烟测试接入 CI——这也是回归验证的最短路径。

---

## 项目结构

```
quant/
├── .env.example                 # 配置模板（密码占位，复制为 .env）
├── .gitignore
├── pyproject.toml               # Poetry 依赖
├── README.md                    # 本文件
│
├── alembic.ini                  # Alembic 迁移配置（数据库 URL 由 migrations/env.py 从 .env 读取）
├── migrations/                  # 数据库迁移脚本（versions/ 下为增量版本，禁止手写 DDL）
│
├── plugins/                     # 插件：可视化（数据源统一在 src/data 内置注册）
│   └── kline_visualization.py
│
├── tools/                       # 运维脚本：通达信精度校准、复权因子重算
├── scripts/                     # 一次性数据修复 / 抽样查询脚本
├── examples/
│   └── quickstart.py            # 端到端样例：取数 → 因子 → 回测 → 报告
├── docs/                        # 架构文档 + 校准指南
│   ├── 架构与数据流.md          # 模块依赖与数据流
│   └── 通达信单股票校准指南.md
│
└── src/
    ├── main.py                  # 入口：启动 PySide6 主窗口 / 或仅跑数据初始化
    │
    ├── api/                     # 应用层 API（业务 API / 数据 API / 表现层 DTO）
    │
    ├── data/                    # 数据获取与管理
    │   ├── managers/data_fetcher.py   # 本地列存优先 → 数据源 → 远程库兜底
    │   ├── async_data_manager.py      # asyncio 兼容壳，生产链路未接入（非任务调度器）
    │   ├── adj_factor_calculator.py   # 复权因子计算（Polars 向量化 + 配股公式）
    │   └── sources/                   # 数据源抽象基类
    │
    ├── database/                # SQLAlchemy 模型 + 会话管理
    │   ├── db_manager.py       # connect / disconnect / list_stock_codes
    │   └── models/             # stock_daily / stock_basic / stock_dividend / ...
    │
    ├── backtest/                # 回测引擎
    │   ├── engine/             # execution_core（统一内核）+ backtest_engine / portfolio + base_engine
    │   ├── strategies/         # TrendFollowing / MeanReversion / MultiFactor（无状态）
    │   ├── costs/              # A 股成本模型（佣金 / 印花税 0.05% / 过户费 / 滑点）
    │   ├── performance/        # 绩效分析（Sharpe / Drawdown / ...）
    │   └── visualization/      # 回测结果 PySide6 可视化
    │
    ├── quant/                  # analysis/（分析对话框）+ reports/
    ├── core/                   # 纯领域规则（market_rules）
    ├── usecases/               # 应用用例编排（Headless API）
    ├── recommendation/         # 多因子选股推荐（stock_recommender.py）
    ├── risk/                   # 风控规则（rules.py）
    ├── plugin/                 # 插件基类 / 注册表 / 管理器
    ├── alpha/                  # Alpha 因子（calculator / cross_section / evaluation / factors）
    ├── tech_analysis/          # 技术指标计算与注册（MA / MACD / RSI / KDJ / 布林 / ...）
    ├── ui/                     # PySide6 主窗口 + mixin（chart / event / ui / data）
    └── utils/                  # config（pydantic_settings）/ logger / memory / event_bus / ...
```

---

## 8 阶段路线图的真实落地状态

README 旧版宣称 8 阶段，代码现状已完成/部分完成/待补齐，用对照表表示：

| # | 阶段（原 README） | 现状 | 落地位置 |
|---|---|---|---|
| 1 | 基础框架搭建 | ✅ 已完成 | pydantic_settings Config、SQLAlchemy 模型、Polars 全量接管 Pandas |
| 2 | 数据获取功能 | ✅ 已完成 | DataFetcher 本地 Parquet 列存优先 + 远程源并行竞速；复权由 `qfq_factor/hfq_factor` 在出口实时计算（DB 预计算 `qfq_*/hfq_*` 列已废弃）；adj_factor_calculator 含配股公式 |
| 3 | 技术分析 | ✅ 已完成 | tech_analysis/ 20+ 指标（Trend/Oscillator/Volatility/Volume/MarketBreadth），指标插件化注册 |
| 4 | UI 界面开发 | ✅ 已完成 | main_window + 4 个 mixin、pyqtgraph 图表、策略回测对话框 |
| 5 | 量化分析集成 | ⚠️ 部分完成 | **已有**：BacktestEngine（单股）+ PortfolioBacktestEngine（多股组合）；**缺失**：QLib / Valuecell 未集成（独立 repo 体量，按 P2 规划排期） |
| 6 | 股票推荐 | ⚠️ 部分完成 | **已有**：多因子选股 UI + AlphaCalculator 因子回写；**缺失**：策略化回测 / Walk-Forward |
| 7 | 宏观经济与情绪分析 | ❌ 未开始 | 原规划目录不存在（macro_analysis/ sentiment_analysis/），未来按数据源覆盖进度排期 |
| 8 | 自动交易 | ❌ 未开始 | auto_trading/ 目录不存在；需券商 API 对接前置，暂不考虑 |

---

## 设计要点

### 回测引擎定位

| 类 | 用途 | 调用入口 |
|---|---|---|
| `BacktestEngine` | 单股回测（生产路径） | `src/ui/dialogs/strategy_backtest_dialog.py` → `run_backtest` 用例 |
| `PortfolioBacktestEngine` | 多股组合回测（等权分配 + 个股独立信号） | 组合回测用例 |

两者都是 `src/backtest/engine/execution_core.py` 的参数化封装：撮合、T+1、整手、费用、权益估值与风控只有这一份实现。
共享 `BaseBacktestEngine` 的 `_precompute_indicators`（Polars 向量化 MA/MACD/RSI/ATR）与 `_generate_param_combinations`（参数优化）。
`OptimizedBacktestEngine` 已删除。

### 策略无状态约定

所有 `BaseStrategy` 子类**不得**持有 per-bar 累积的 list / dict（见 P0-1 修复）。引擎先在 `run_backtest` 开头一次性向量化预计算全部指标列，策略 `generate_signal(row, index)` 只读当前 bar 的 dict。

### 成本模型（A 股现行规则）

单一真源是 `src/backtest/costs/cost_model.py` 的 `COST_DEFAULTS`；本段数值由
`tests/test_p0_hardening.py::test_readme_cost_constants_match_code` 自动校验，
改常量必须同步改文档。

| 项目 | 代码常量 | 现行值 |
|---|---|---|
| 佣金（双边） | `commission_rate` | **0.05%**（单笔最低 5 元） |
| 印花税（仅卖出，2023-08-28 起） | `stamp_tax_rate` | **0.05%**（ETF/LOF 豁免） |
| 过户费（双边，2015-08-01 起沪深统一） | `transfer_fee_rate` | **0.002%** |
| 滑点兜底（仅 ETF/LOF 缺 ADV20 时） | `slippage` | **0.02%** |

```
buy_cost  =  max(5元, 成交额 × 0.05%)           + 成交额 × 0.002% + 滑点档 × 成交额
sell_cost =  max(5元, 成交额 × 0.05%) + 印花税 × 成交额 + 成交额 × 0.002% + 滑点档 × 成交额
```

历史区间传 `trade_date` 时按 `STAMP_TAX_SCHEDULE` / `TRANSFER_FEE_SWITCH` 取当日起费率，
不得用现行费率回测 2015 / 2023 切换前的区间。

**分档滑点（2026-11-06 起主撮合链路已真实生效）**：

- 个股按总市值（亿元）：≥500 亿 **15bp**、≥100 亿 **20bp**、其余或市值缺失 **30bp**。
  输入列 `total_mv_yi`（亿元）或 `total_mv`（元，自动 /1e8）。
- ETF/LOF 按 20 日均成交额（元）：≥1 亿 **5bp**、≥5,000 万 **7bp**、其余 **10bp**；
  `category=sector/industry/theme` 取相邻更高档。输入列 `amount`。
- **因果约束**：订单在 t 日开盘成交，分档输入一律按 `shift(1)` 只用 t-1 及之前数据，
  不使用当日全天成交额/收盘市值（避免前视偏差）。
- 完全没有分档输入时，个股一律 30bp、ETF 一律 2bp 兜底；结果中的
  `cost_inputs.tiered_symbols` 会显式列出覆盖情况并输出 warning，不再静默兜底。

### 数据复权

回测内部统一使用后复权价（`adjustment_type='hfq'`），消除分红送转对收益率计算的干扰。

复权在**取数出口**由 `qfq_factor / hfq_factor` 实时作用于 `open/high/low/close`；DB 层预计算的 `qfq_* / hfq_*` 八列已整体废弃删除。因子存在两份：

- **权威快照**：`data/local_store/factors/stock_adj_factor.parquet`（及 `stock_dividend.parquet`），由 `refresh-factors` / `rebuild-factors` 维护；
- **行情内嵌副本**：每个 `quotes/**/{ts_code}.parquet` 的 `qfq_factor / hfq_factor` 列，仅为读侧加速，可能与权威快照漂移。

读侧会用权威快照覆盖副本；因子存储未启用或快照缺失时不再静默通过，而是输出 warning。治理入口：

```bash
.\.venv\Scripts\python.exe -m src.data.local_store.build verify-quote-factors   # 只读一致性校验
.\.venv\Scripts\python.exe -m src.data.local_store.build sync-quote-factors --dry-run  # 副本同步计划
```

### 幸存者偏差

数据源侧：Baostock / AKShare 自带退市股覆盖；TDX 本地行情文件不含退市股。
代码侧：`DatabaseManager.list_stock_codes(include_delisted=False)` 可过滤退市股（默认 True 时全部返回）。

本地模式下还有一类「源文件仍在、但数据早已停更」的隐性退市股（实测 743 只停更标的，其中 285 只末行停在 `2019-09-17`）。治理方式：

- `meta/universe/stale_status.parquet` 由 `python -m src.data.quality.stale_status` 依据 `meta/daily_index.parquet` 生成，逐标的登记 `is_stale / reason / action`；
- `src.advice.universe.list_local_stock_codes()` 默认排除 `action='exclude'` 的标的（研究场景可传 `exclude_stale=False` 保留）；
- 单票回测命中停更标的会输出 warning，提示区间末端可能是陈旧价格。

**注意**：TDX 本地模式下，即便 `include_delisted=True`，也会因源文件缺失拿不到退市股数据——需切换到在线数据源才能彻底消除偏差；状态表只能消除「停更股被当成活跃股」这一类偏差。

---

## 配置

系统使用 `pydantic_settings BaseSettings`，默认读取项目根目录 `.env`（已被 .gitignore 保护）。字段定义见 [config.py](src/utils/config.py)。

```bash
cp .env.example .env
# 编辑 .env 填入 MySQL 账号密码 + 通达信数据路径
```

### 数据开关（`DATA__` 前缀，默认值 = 本地离线优先）

| 变量 | 默认 | 作用 |
|---|---|---|
| `DATA__TDX_DATA_PATH` | `""` | 通达信 VIPDOC 根目录；本地 `.day` 兜底与列存构建的输入 |
| `DATA__LOCAL_STORE_ENABLED` | `true` | 启用本地 Parquet 列存作为行情/因子/分红**主读取源** |
| `DATA__LOCAL_STORE_PATH` | `data/local_store` | 列存根目录（相对项目根或绝对路径） |
| `DATA__ALLOW_REMOTE_SOURCES` | `false` | 允许注册 BaoStock / AkShare 等远程源；**关闭时读侧零网络请求** |
| `DATA__USE_SUBPROCESS_SOURCES` | `false` | 远程源放独立子进程执行，超时可强杀（灰度开关） |
| `DATA__REMOTE_DATABASE_FALLBACK` | `false` | 本地列存与通达信都查不到时，是否回退远程 MySQL 读行情 |

取数优先级（见 `DataFetcher`）：**缓存 → 本地列存 → 数据源（TDX 同步 5s；远程源并行竞速、首个成功即返回）→ 远程库兜底（仅上表最后一项显式打开时）**。因此默认配置下，画图与回测完全离线，不依赖公网 MySQL。

### 数据治理命令

```bash
# 契约巡检（--fail-on-error 只认「未登记的 error」，已知源端瑕疵走精确豁免基线）
.\.venv\Scripts\python.exe -m src.data.quality check --source local --fail-on-error
# 登记/重建已知违规基线（必须写 --reason，且需 --confirm REBASELINE）
.\.venv\Scripts\python.exe -m src.data.quality baseline --reason "..." --confirm REBASELINE --dry-run

# 新鲜度巡检（含 coverage.json 覆盖区间与 complete 声明校验）
.\.venv\Scripts\python.exe tools/data_freshness_check.py
# 每日补数收尾已自动跑「换手率本地派生 → 异常台账刷新 → freshness」，报告落 artifacts/data_freshness/

# 不可重建资产备份 + SHA256 校验（names.json / 分红快照 / ST 历史 / 豁免基线 …）
.\.venv\Scripts\python.exe tools/backup_critical_assets.py --verify
# 停更/退市状态表（推荐股票池默认消费）
.\.venv\Scripts\python.exe -m src.data.quality.stale_status
# 公告事件补数：默认只读计划，显式联网、显式入库
.\.venv\Scripts\python.exe tools/backfill_events.py
.\.venv\Scripts\python.exe tools/backfill_events.py --allow-remote            # 只抓分片
.\.venv\Scripts\python.exe tools/backfill_events.py --import-only --commit    # 合并入库
# 归档副本只读盘点（不删除/移动任何文件，输出重复组与可释放体积估算）
.\.venv\Scripts\python.exe tools/cleanup_archives.py --output artifacts/archive_audit.json
# 因子副本一致性治理（默认只读；--sync 不加 --commit 仍是 dry-run）
.\.venv\Scripts\python.exe -m src.data.local_store.build factor-governance --fail-on-mismatch
# 统一交易日历（优先本地基准指数真实交易日，缺失才退化工作日近似）
.\.venv\Scripts\python.exe -m src.data.trading_calendar --start 2026-10-01 --end 2026-11-06
# 扩展数据契约巡检（停复牌 / 行业 PIT / 指数成分历史；含覆盖过期判定）
.\.venv\Scripts\python.exe -m src.data.quality.extended_contracts --fail-on-gap
# 构建扩展契约产物（默认 dry-run；--commit 才落盘，指数成分需再加 --allow-remote）
.\.venv\Scripts\python.exe -m src.data.quality.extended_builders all --allow-remote --commit
# 换手率补数：优先本地派生（不联网、只补缺口、秒级完成）
.\.venv\Scripts\python.exe -m src.data.local_store.build derive-turnover --commit
# 每日补数收尾已自动执行上一步（--skip-derive-turnover 可关闭），此处仅用于手工补跑
# 换手率事实表增量回补（走 baostock；仅在上游口径变更或交叉验证时使用）
.\.venv\Scripts\python.exe -m src.data.local_store.build sync-turnover --workers 8
```

**换手率口径与来源**：`turn` 为百分数，可由 `volume` 与流通股本直接算出——
`turn = volume(手) × 100 ÷ float_share(股) × 100`。2026-11-06 在 99.57 万行
可比样本上与 baostock 上游值对齐（中位相对误差 0、p99 = 9e-6），因此
`derive-turnover` 是日常增量的首选路径：无需登录上游、不覆盖既有行（按
`(ts_code, trade_date)` anti join 只补缺口）、`source` 标
`derived:quotes_volume+float_share`。`sync-turnover` 保留用于上游口径变更或
交叉验证。

该步骤已挂在 `build` 的**收尾链**上，顺序为「换手率本地派生 → 异常台账清单 →
新鲜度巡检」：日线一写完就把当日缺口填掉，新鲜度巡检读到的就是补齐后的表，
不会因为换手率滞后一个交易日而误报。派生本身幂等且无缺口时直接跳过，全历史
扫描实测约 5.5 秒；需要临时关闭用 `build --skip-derive-turnover`。
失败（如股本快照缺失）只告警，不改变退出码。

**换手率表（`factors/stock_turnover.parquet`）的合并语义**：分块只含本次抓取窗口
（`last_date + 1` 起），组装按 `(ts_code, trade_date)` 做 **upsert**——同一交易日以
新数据为准，目标表其余历史原样保留。早期实现是按 `ts_code` 整段替换，与增量窗口
组合会把该标的全部历史删掉（2026-11-06 曾把 1,780 万行削到 121 万行），已修复，
由 `tests/test_turnover_assemble.py` 锁住语义；本地派生的「只补缺口」语义由
`tests/test_turnover_derive.py` 锁住。

**交易日历口径**：`src.data.trading_calendar` 是唯一来源，优先取本地基准指数
`000001.SH` 的真实交易日（法定节假日自动排除，无需手工维护 holidays），
仅在基准文件缺失时退化为「工作日 − 配置节假日」并输出 warning。
`freshness.py`、`clean_set.py`、`tradable_universe.py`、`EventStore` 均复用它；
权威日历末端之后的日期会用近似值补齐，并通过 `approx_from` 标记低置信度段。

**外部数据契约现状**（`extended_builders.py` 生成，`extended_contracts.py` 巡检）：

| 契约 | 产物 | 口径 | 状态 |
|---|---|---|---|
| 停复牌日表 | `meta/suspension/suspension_daily.parquet` | 交易日历 − 实际有 bar 的交易日；只登记停牌行 | `ready`（95.4 万行 / 4,300 只标的，`complete=true`） |
| 行业 PIT 区间表 | `meta/industry_pit/industry_snapshot_recent.parquet` | 对日快照做变更点抽取，不外推历史 | `partial`（快照仅 3 份，`complete=false`） |
| 指数成分进出区间表 | `meta/index_members/membership_intervals.parquet` | 月度权重面板做在册/不在册差分，相邻同一状态合并成区间 | `ready`（7,935 行 / 6 个指数 / 2005-04-29 ~ 2026-10-30，`out_date` 非空 74.8%、左删失 1,986，`complete=true`） |

停牌表用 `confidence` 区分可信度：`high` 可用于「停牌不可买/不可卖」判断；
`low` 来自 `stale_status` 已登记停更的标的（31.3 万行），只能用于「该日无成交」
这类宽松判断。行业 PIT 的 `complete=false` 是**如实声明**：只有最近几天快照。
指数成分表已改为月度权重面板差分，`complete=true`，但分辨率是月末最后交易日，
真实调仓日落在相邻两个快照日之间，且面板首期就在册的标的记为 `in_date_known=false`（左删失）。
在补齐之前，「行业中性化」的历史回测仍然不能被静默视为成立。
覆盖声明的 `end` 超过 10 天未更新会让巡检从 `ready` 降级为 `partial`，
避免「建过一次就永远就绪」。

`data/local_store/`、`reports/`、`artifacts/`、`backups/` 均不入库；其中 `names.json`、`stock_dividend.parquet`、ST/行业历史快照、推荐状态、`meta/anomalies/quality_exemptions.csv` 等**不可由源端重建**，必须通过上述备份工具留档。

---

## 开发约定

- 依赖管理：Poetry；运行时直接依赖固定为 `==` 版本，`poetry.lock` 锁定全部传递依赖（不要在未更新锁文件的情况下手工 `pip install` 升级依赖，否则回测结果不可复现）
- 可选依赖组：`dev`（pytest / ruff / mypy / black，默认安装）、`gui`（PySide6 / pyqtgraph）、`gpu`（`cupy-cuda12x`，`poetry install --with gpu`）；`poetry install --without gui` 只装核心回测与因子引擎，缺 Qt 时 CLI 子命令照常运行，仅桌面窗口启动会提示安装 gui 组；GPU 缺失时 `gpu_acceleration.py` 自动降级为 NumPy
- Python 版本声明（2026-12-13 按实测收窄）：`pyproject.toml` 为 `>=3.13,<3.15`，ruff / black 的 `target-version` 与 mypy 的 `python_version` 同步为 `py313` / `3.13`。实测矩阵：
  - 3.13：跑过。CI（`.github/workflows/ci.yml`，ubuntu-latest，`python-version: '3.13'`）依次执行 `poetry install --with dev`、`ruff check src tests` 与 tools 正式入口、`python tools/mypy_ratchet.py --check`、定向 pytest（含覆盖率分块）与 `pytest -m slow -q`。
  - 3.14（本机 `.venv` 3.14.11）：跑过。本机日常开发与 `python -m pytest tests -q`、`pip check`。
  - 3.12、3.15 及以上：未验证，已移出声明；此前的 `>=3.12,<3.16` 属纸面支持。
  - lock 已同轮同步：`poetry lock`（Poetry 2.x 默认不升级已锁定版本）后 `poetry check --lock` 通过，`poetry.lock` 仅更新 metadata 与 python 分支 marker，依赖版本未变；切到新解释器仍需重建 venv。
- `gpu` 组是「运行时依赖固定 `==`」的唯一例外写法：PyPI 的 `cupy` 14.2.0 只发布 sdist（`cupy-14.2.0.tar.gz`，无任何 wheel），Windows + cp314 无法安装，因此声明变体分发 `cupy-cuda12x = "==14.2.0"`（提供 `cp314-cp314-win_amd64.whl`，`import cupy` 名称不变）；CUDA 13.x 环境把依赖名换成 `cupy-cuda13x = "==14.2.0"` 即可，代码无需改动
- 提交路径：项目目录 `e:\code\python\quant` 为 Git 仓库；每次提交前先同步备份目录 `G:\git\python-quant`（保持相同相对路径）
- 数据库迁移：Alembic（`.\.venv\Scripts\python.exe -m alembic upgrade head`；改表必须先 `alembic revision --autogenerate -m "..."` 生成脚本，禁止手写 DDL，`create_tables()` 内部已走 `alembic upgrade head`）
- 测试分两档，日常迭代不等全量：
  - **日常迭代**：`python tools/related_tests.py` 按 `git diff` + 未跟踪改动映射到相关测试并只跑这些；也可显式传文件列表（`python tools/related_tests.py src/advice/factor_panel.py`），映射不到时保守跑整个 `tests/`，`--dry-run` 只看映射。
  - **提交前**：pytest 全量回归（`.\.venv\Scripts\python.exe -m pytest tests -q`），或至少跑 CI 的 21 个定向测试文件（清单见 `.github/workflows/ci.yml` 的 `Targeted tests + coverage` 步骤）。
  - 默认 `addopts` 排除 `perf` 与 `slow`（`-m 'not perf and not slow'`）；3 个 `slow` 测试点（14 个用例：真实列存截断对拍 + 合成随机撮合门禁）由 CI 的 `pytest -m slow -q` 步骤跑回，本地提交前也可直接执行该命令。
- 质量门禁（CI 与本地分工，基线见 [工程门禁_覆盖率、mypy 与裸捕获棘轮](docs/工程门禁_覆盖率与mypy棘轮_2026-12-06.md)）：
  - `ruff check src tests` + tools 正式入口（含 `tools/mypy_ratchet.py`），CI 执行（tests 纳管自 2027-01-02 起，35 条存量清零）；
  - 裸捕获 / 盲捕获：`ruff check --select E722,BLE001 .`，CI 执行；存量 327 条 `BLE001`（`E722` 为 0）逐行 `# noqa: BLE001` 冻结，清单在 `config/ruff_blind_except_baseline.json`，新增行即失败，清理时删 noqa 并下调清单；
  - `mypy` 棘轮：`python tools/mypy_ratchet.py --check`，CI 执行；存量 0 条错误（2026-12-06 清零）冻结在 `config/mypy_baseline.json`，新增文件必须零错误，清零计划见上述文档；
  - 覆盖率：CI 定向子集用 `--cov-fail-under=0` 出 json，再由 `python tools/check_module_coverage.py --blocks` 判定「整体 73 + 四块分档」（核心计算与撮合 75、风控 88、数据口径 18、core 与 usecases 57；口径为语句 + 分支，含 `src/usecases`），四块实测值与目标 90 的提升计划见上述文档；
  - 全量覆盖率（仅本地，依赖本地数据产物；判定以 `coverage.json` 的 `totals` 为准，仓库根的 `.coverage` 可能来自某次局部运行，不能当全量证据）：

    ```
    .\.venv\Scripts\python.exe -m pytest tests -q --cov=src --cov=tools --cov-report= --cov-fail-under=0
    .\.venv\Scripts\python.exe -m coverage json --include="src/*,tools/l3_*" -o coverage.json
    .\.venv\Scripts\python.exe tools/check_module_coverage.py --coverage-json coverage.json
    ```

    2026-12-19 起采集范围补全 `src/alpha`、`src/quant`、`tools/l3_*`（因子与 L3 判决核心）。
    `[tool.coverage.run] include` 在设置了 source 时会被 coverage 忽略（`include-ignored`），
    所以收窄动作放在报告阶段：第二条 `coverage json --include` 只保留 `src/*` 与 `tools/l3_*`，
    其余运维脚本不计入分母；未被执行到的 `tools/l3_*.py` 仍按 0% 计入（source 目录枚举），
    不会因「没被导入」而从分母消失。`fail_under = 68` 由第二条命令按过滤后的 totals 判定，门槛不变。

    第一条产出全量报告（`--cov-fail-under=0` 只为让报告先落盘），第二条按 `[tool.coverage-gates]` 逐模块判定。
    2026-11-23 起 `[tool.coverage.run] branch = true`，覆盖率按「语句 + 分支」计：全量实测 68.05%（行口径 70.95%），门禁按新口径重新定基为 `[tool.coverage.report] fail_under = 68`，此后只许上调。（2026-11-22 行口径复测为 70.54%。）
    模块阶梯实测：`src/backtest` 73.21%（门槛 73）/ `src/backtest/engine` 89.52%（89）/ `src/risk` 94.13%（85）/ `src/data/quality` 77.03%（76）/ `src/data/local_store` 88.90%（85），均达标。
    整包 `src/backtest` 按 73 而非 85 登记，是因为 `src/backtest/runner` 实测仅 47.51%、`src/backtest/visualization` 仅 16.22%；门槛只盯关键路径，撮合内核 `src/backtest/engine` 单列 89。该全量闸门只在本地命令执行；CI 的 73 是定向子集口径，两者分母不同、不可互换。

---

## Git 提交钩子与任务账本

提交被两个钩子守住，钩子文件由入库脚本生成到 `git rev-parse --git-path hooks`
（默认 `.git/hooks`，尊重 `core.hooksPath`，**不入库、不随 clone 生效**）：

```bash
python tools/install_git_hooks.py            # 安装 / 更新两个钩子（内容未变则不动）
python tools/install_git_hooks.py --dry-run  # 只打印将写入的钩子内容
python tools/install_git_hooks.py --force    # 覆盖他方钩子（先备份 .bak）
```

- **pre-commit 收尾守卫**：转发到入库的 `scripts/git-hooks/finalize_guard.sh`，未走
  `tools/finalize_commit.py` 的直接 `git commit` 默认阻断并给出提示。
  `finalize_commit` 以 `QUANT_FINALIZE_COMMIT=1` 放行；确需直接提交用
  `QUANT_ALLOW_DIRECT_COMMIT=1 QUANT_DIRECT_COMMIT_REASON="<原因>"`，会写入
  `logs/git_hook_ledger.log` 留痕。
- **post-commit 记账**：每次提交向 `logs/task_ledger.csv` 追加一行 done；非 finalize
  提交再调用 `token_log_append.py --from-commit` 补一行 token 流水（calls/耗时/tokens
  标 `unmeasured`）。`--no-verify` 只绕过 pre-commit，不会绕过 post-commit，因此
  直接提交也不会在账本与流水里留下空洞。记账异常只写
  `logs/git_hook_ledger.log`，进程恒返回 0，不阻断、不回滚提交。

**`logs/` 维持不入库**：账本是 append-only 本地流水，入库只会带来持续膨胀与合并冲突；
可靠性由 `docs/token/ledger_daily.csv` 日快照和 `tools/ledger_daily_check.py --gate`
门禁保证（提交数 − done 行数必须为 0）。本次不改 `.gitignore`。

---

## 许可证

MIT License
