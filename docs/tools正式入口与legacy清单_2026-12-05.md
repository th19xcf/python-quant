# tools 正式入口与 legacy 清单（P2-1）

> 状态：执行版（2026-12-05）。机读注册表：`config/tools_entrypoints.json`；本文由该注册表生成，两者必须一致。
> 范围：`tools/*.py` 平铺脚本（265 个；2026-12-06 新增 `todo_scan`、`token_cost_report`、`token_log_append`、`limit_residual_check`、`backup_lock` 与 13 个 L3 工具、`l3_pipeline`、`backup_consistency_check`、`l3_vs_backtest_equivalence`、`l3_scale_bench`、`exchange_holiday_probe`；2026-12-11 新增 `related_tests`；2026-12-12 新增 `source_probe`；2026-12-13 新增 `token_weekly_review`；2026-12-18 新增 `factor_report`、`performance_report`、`portfolio_optimize`、`refresh_fundflow_valuation_daily`；2026-12-19 新增 `data_closure_check`、`table_invariants`、`fetch_sector_members`、`build_area_map`；2026-12-20 将 `run_backtest_spec` 由 legacy 解冻为唯一正式回测入口，同月将 `backtest_trust_benchmark` 解冻为「真实数据端到端基线」正式入口，并新增回测任务队列 `backtest_queue`（补回测缺口清单的纯代码项）；2026-12-21 新增因子分层与 IC 链 `factor_ic`；2026-12-27 新增依赖图生成器 `build_dep_graph`；2026-12-28 补登记 `backtest_manifest_check`、`benchmark_equal_weight`、`excess_alignment`、`extract_event_strength`、`l3_portfolio_returns`、`market_regime`、`risk_circuit_grid` 七个无稳定 CLI 契约的内部计算 / 研究模块为 legacy；2026-12-29 登记当日行情探针 `market_session_probe`，正式入口 59 / legacy 206，总数 265）。`tools/research/` 等子目录已按目录分层，不在本次收口范围。

## 一、口径

- **正式入口**：以下 58 个脚本是各自领域唯一推荐命令行入口，带稳定参数与 `--help`；CI 对其跑 ruff、mypy 与 `--help` 冒烟测试。
- **legacy**：冻结，不再新增功能（缺陷修复除外）；脚本头部有 `[LEGACY]` 标记。**不删除、不重写逻辑**，仍可被正式入口内部调用。
- **研究 / 展示 / 一次性工具**：无替代入口，冻结保留，只读运行。
- 同一族只允许改正式入口；legacy 需要新能力时，先按第五节迁移为正式入口，不得在 legacy 上直接加功能。

## 二、正式入口（59 个）

| # | 入口 | 类别 | 职责 | 调用方 |
|---:|---|---|---|---|
| 1 | `tools/maintenance_entry.py` | 日更与数据管线 | 交易日跑日更 / 非交易日跑周度维护的统一路由入口，带入口锁与 dry-run。 | cron 日更；周六周度维护定时任务 |
| 2 | `tools/daily_update.py` | 日更与数据管线 | 日更主流程（52 步 STEP_PLAN）：行情、因子、分红、估值、派生表、备份与门禁。 | tools/maintenance_entry.py；人工补跑 |
| 3 | `tools/dataset_health_check.py` | 体检与校验 | 每日数据集体检：按契约注册表扫磁盘，输出一页可读报告与 JSON。 | tools/daily_update.py 第 27 步；人工巡检 |
| 4 | `tools/task_ledger.py` | 记账与账本 | 任务账本：派单、收口、预算核对与 gate 门禁的唯一写入口。 | tools/finalize_commit.py；规则 todo-closure.md |
| 5 | `tools/todo_ledger.py` | 记账与账本 | 任务闭环台账：发现即登记、状态可查、收口以「待派 = 0」为门禁。 | 规则 todo-closure.md |
| 6 | `tools/todo_scan.py` | 记账与账本 | 跨文档待办增量扫描：扫 docs 关键词与代码 TODO，与 `docs/待办台账.md` 比对，只报新增/状态变化/已消失。 | `tools/daily_update.py` 第 29 步；人工周度复核 |
| 7 | `tools/repair_quote_anomalies.py` | 数据修复与补数 | 按契约巡检并就地修复可判定的行情瑕疵，幂等、默认 dry-run。 | 人工修复；数据治理流程 |
| 8 | `tools/dispatch_cost_report.py` | 报告与展示 | 派单成本 / 产出比周报（只读，标准库），运维报告的唯一入口。 | 每周复盘 |
| 9 | `tools/token_cost_report.py` | 报告与展示 | token 流水复核（只读，标准库）：按类型单均、超支与四类归因、度量缺失率、近两轮走势、异常值，并支持每 5 单 / 每周提醒入口。 | token 消耗每 5 单 / 每周复核定时任务 |
| 10 | `tools/daily_advice.py` | 生产建议 | 每日推荐一键入口：行情 → 因子 → 打分 → IC 门禁 → 风控/事件冷却 → 清单。 | 人工每日出单 |
| 11 | `tools/install_git_hooks.py` | 记账与账本 | 安装 / 幂等更新 post-commit 记账钩子：提交后自动向任务账本追加 done 行。 | 人工初始化仓库；规则 token-efficiency.md |
| 12 | `tools/mypy_ratchet.py` | CI 门禁与质量 | mypy 错误数棘轮：错误总数与逐文件数冻结在基线，新增文件必须零错误。 | `.github/workflows/ci.yml` Mypy ratchet 步骤 |
| 13 | `tools/token_log_append.py` | 记账与账本 | token 流水追加（R22 强制落盘）：字段校验、同日期同主题同调用数去重、旧表自动补项目标识列，支持参数与 JSON 输入。 | 每个会话收口前；规则 token-efficiency.md R22 |
| 14 | `tools/ruff_blind_except_check.py` | CI 门禁与质量 | 裸捕获/盲捕获棘轮：忽略行内 `noqa` 实测 E722/BLE001，再与冻结基线逐文件计数比对，新增豁免或计数增加即失败。 | `.github/workflows/ci.yml` Ruff blind-except gate 步骤 |
| 15 | `tools/l3_frozen_sample.py` | L3 单信号检验 | L3 取数与样本冻结（S2）：把评测输入固化为可复现冻结描述，经统一取数入口按点时前复权取回序列。 | `docs/L3_单信号检验_执行流程.md` P1；`tools/l3_windows.py` 输入 |
| 16 | `tools/l3_windows.py` | L3 单信号检验 | L3 窗口与观测构造（S3）：只吃冻结样本，切不重叠持有窗口并归三段，输出窗口切片与样本键。 | `tools/l3_orchestrator.py` P2；`tools/l3_crosscheck.py` 对拍输入 |
| 17 | `tools/l3_crosscheck.py` | L3 单信号检验 | L3 第二实现对拍（S9）：A/B 逐字段比较窗口、DSR、经验 p、诊断与判定状态，并断言 B 侧不 import A 侧函数。 | `docs/L3_单信号检验_影子试运行方案.md` 双实现对拍 |
| 18 | `tools/l3_verdict_writer.py` | L3 单信号检验 | L3 契约产物写入器：`preregistration.json` 与 `verdict.md` 的唯一落盘入口，校验 18 字段与首行一致并幂等写入。 | `tools/l3_orchestrator.py` P7；人工预注册与判决落盘 |
| 19 | `tools/l3_orchestrator.py` | L3 单信号检验 | L3 P0–P7 编排与命中即停：只负责阶段顺序、退出码与影子/正式模式校验，不实现各阶段计算。 | `docs/L3_单信号检验_执行流程.md`；人工执行 L3 判决 |
| 20 | `tools/l3_diagnostics_chain.py` | L3 单信号检验 | L3 诊断链（S6）：复用十项诊断与四项硬否决，输出否决/放行、契约 evidence 片段与 S7 落账计划。 | `tools/l3_orchestrator.py` P4；`docs/L3_单信号检验_执行流程.md` |
| 21 | `tools/l3_ledger.py` | L3 单信号检验 | L3 试验生命周期记账（S7）：注册/执行/统计/诊断/落状态逐步留痕，复用判定状态机与 S6 落账计划，幂等且可重入续账。 | `tools/l3_orchestrator.py` P6–P7；`tools/l3_diagnostics_chain.py` 输出 |
| 22 | `tools/l3_pipeline.py` | L3 单信号检验 | L3 端到端编排（S8）：P0–P7 单命令串起 S1–S7，影子/正式模式隔离写入，重跑字节稳定且账目幂等，批量部分失败可汇总。 | `docs/L3_单信号检验_执行流程.md`；人工执行 L3 判决 |
| 23 | `tools/backup_consistency_check.py` | 体检与校验 | 两仓一致性对账（只读）：主仓与备份仓逐文件 SHA256 比对，缺失或落后返回非零，只在备份侧登记不删除。 | `tools/daily_update.py` 维护档 `backup_consistency` 步骤；`tools/maintenance_entry.py` 维护档 |
| 24 | `tools/l3_vs_backtest_equivalence.py` | 体检与校验 | L3 流水线与既有回测引擎的等价性对拍（只读）：同一 ETF、同一策略、同一成本，逐笔成交/逐窗净收益/累计/换手/回撤对照。 | `tests/test_l3_vs_backtest_equivalence.py`；人工交叉验证 |
| 25 | `tools/l3_scale_bench.py` | L3 单信号检验 | L3 规模压测：按真实取数覆盖选样，批量跑单标的 P0–P7，记录耗时、峰值内存、失败率与冻结/窗口/成交/统计/诊断逐阶段占比。 | `docs/L3正式首跑与规模验证_2026-12-06.md`；人工规模验证 |
| 26 | `tools/exchange_holiday_probe.py` | 体检与校验 | 交易所年度休市公告探测（TD-A-11）：每周检查上交所/深交所下一年度休市安排是否已发布，正文落文件只取四字段，发布后只标记与告警，不自动改交易日历。 | `tools/daily_update.py` 维护档 `exchange_holiday_probe` 步骤；人工确认替换 provisional 日历前 |
| 27 | `tools/related_tests.py` | CI 门禁与质量 | 按 git 改动（含未跟踪）映射到相关测试并执行：tests 自身、src 模块的精确 import / 父包前缀 / 文件名兜底；映射不到时保守跑整个 `tests/`，不替代提交前全量。 | 人工日常迭代；收尾脚本按文件列表调用 |
| 28 | `tools/source_probe.py` | 体检与校验 | 外部数据源探活与空返回归因（只读）：按 `config/external_sources.json` 做端点自检，把空结果归为源端确实没有 / 限流 / 需登录 / 端点错 / 未接线 / 网络失败，命中即存 URL、标题、日期、关键字段与 sha256 到 `probe_evidence`。 | 人工排查「取不到」时先探活归因；CI 离线单测 |
| 29 | `tools/token_weekly_review.py` | 报告与展示 | token 消耗四步闭环周复核（只读 token_log）：度量、四类归因、与上一轮报告比较判定稿 / 回滚，输出中文周报与同名 JSON。 | 每周 token 复核（rules/token-loop.md） |
| 30 | `tools/l3_evidence_selfcheck.py` | L3 单信号检验 | L3 判决证据自洽性逐案核验（只读核验 + 落 calibration_check.json）：从落盘证据独立复算 spec_hash 派生、DSR、经验 p、判决门槛、净值/回撤与校准门禁四行+N=1 零基准；不改已冻结产物。 | 人工逐案证据复核；tests/test_l3_evidence_selfcheck.py |
| 31 | `tools/execution_ladder.py` | L5 执行阶梯 | L5 执行阶梯：五档配置/衰减分解/验收判据 + 真实接引擎跑 P0 三类对象（etf_base / dividend / combined，--object）与容量曲线；复用 run_engine，不另写引擎。 | tests/test_execution_ladder.py；施工图 P0 L5 阶梯 harness |
| 32 | `tools/live_order_reconcile.py` | L8 前向对账 | L8 订单文件与三方对账骨架：只读冻结的前向记录派生 live/orders/{date}.csv，支持模型/实际/R4 三方股数对账，不改冻结脚本与前向记录七列。 | tests/test_live_order_reconcile.py；施工图 P2 L8 对账骨架 |
| 33 | `tools/l9_attribution.py` | L9 归因 | L9 收益归因 verdict：从只读前向记录拆 etf_base 股/债/金贡献与 dividend 择时贡献；数据未回填时输出 not_executed 不编造数字。 | tests/test_l9_attribution.py；施工图 L9 归因层 |
| 34 | `tools/verdict_gate.py` | CI 门禁与质量 | verdict.md 统一门禁与草稿生成器：按首行分派 L3 lineage schema（委派 l3_lineage_check，唯一 schema）与回测结论模板；阈值只引用 l3_contract 的 RD-11 冻结口径，不另设阈值、不计算 DSR。 | tools/finalize_commit.py；tools/daily_update.py verdict_gate 步骤；ci.yml Verdict gate step |
| 35 | `tools/l6_robustness.py` | 回测与评估 | L6 稳健性判据：在真实五档净值与 510300 买入持有基准上算超额 DSR（RD-5 唯一统计源）与 PBO/CSCV（S=16）；判据只引用 RD-11 冻结口径，PBO 仅诊断，n_trials 必须显式传入。 | tests/test_l6_robustness.py；ci.yml Verdict gate step（--selfcheck） |
| 36 | `tools/etf_basis_check.py` | 回测与评估 | L0 ETF 复权/分红核对（dividend_coverage + hfq 阶跃 + 除息事件）+ P1 run_id 四要素抽查；只读落 verdict，不补数不联网。 | tests/test_etf_basis_check.py；施工图 L0 / P1 验收 |
| 37 | `tools/l6_walk_forward.py` | 回测与评估 | L6 滚动 walk-forward 诊断（train 36/test 6/step 6 月）：分年度超额、超额最大回撤、月度胜率；state=diagnostic_only、used_for_decision=false，统计检验仍归 benchmark_eval（RD-5）。 | tests/test_l6_walk_forward.py；施工图 L6 诊断 |
| 38 | `tools/error_oriented_audit.py` | 体检与校验 | 错误导向数据审计（只读）：十类检测回答多出来的行 / 错位的值 / 错的分母，输出汇总报告与逐类命中明细 CSV。 | 人工审计；docs/evidence/20261216 数据错误审计 |
| 39 | `tools/refresh_etf_share_daily.py` | 日更与数据管线 | `etf_share_daily` 增量维护（tushare `fund_share`）：只追加本地末日之后新行，受控写入并同步数据集 manifest。 | 人工补跑；docs/evidence/20261216 |
| 40 | `tools/system_selfcheck.py` | 体检与校验 | 系统自查（只读）：扫描超支成簇 / 红灯未销账 / 返工关键词 / 口径矛盾四类信号，产出中文候选清单并按收益成本排序，不写账本与数据。 | 人工巡检；建议每周一 09:00；docs/evidence/20261217 |
| 41 | `tools/build_data_map.py` | 体检与校验 | 数据地图 / 文件地图生成（只读数据）：按目录级 manifest 归属产出 docs/数据地图.md|.csv 与 docs/文件地图.md，内置 manifest 指纹与 --check 漂移校验。 | tools/daily_update.py datamap 步；人工巡检 |
| 42 | `tools/token_budget.py` | 记账与账本 | 按 task_class 读默认调用预算（config/token_class_budgets.json），做超支二分（waste / structural）与档位下调计算，并提供 --replay 回放对账；派单默认预算与复核的唯一来源。 | tools/task_ledger.py add --task-class；tools/token_cost_report.py 预算下调；tests/test_token_budget.py |
| 43 | `tools/factor_report.py` | 回测与评估 | 原生 Alphalens 风格因子评估（无 alphalens 依赖）：因子面板 → 分组收益 / IC / 换手 / 分位价差，输出 Markdown 与 HTML tear sheet 及状态 JSON；只读研究评估，不写 data/，缺数据时 status=requires_data。 | 人工因子研究（L3 单信号检验前的探索评估） |
| 44 | `tools/performance_report.py` | 报告与展示 | 绩效报告生成（报告层）：净值 + 交易记录 → HTML / Markdown（收益、回撤、Sharpe、换手与数据质量）；只读消费侧，不跑回测、不改撮合与阈值口径，无净值时 status=requires_data 且退出码 3。 | 人工回测复盘；研究报告绩效章节产出 |
| 45 | `tools/portfolio_optimize.py` | 回测与评估 | 组合优化（最大 Sharpe / 最小波动 / 风险平价，可选 Ledoit-Wolf 协方差、单票与行业上限）：输出权重、组合收益波动 Sharpe、风险贡献与求解诊断 JSON；只读研究，不接入主回测，缺输入时 code=requires_data。 | 人工组合构建研究 |
| 46 | `tools/refresh_fundflow_valuation_daily.py` | 日更与数据管线 | 指数日估值 / 个股资金流 / 北向资金三张日表增量维护（tushare）：只补本地末日之后的交易日，既有主键行不覆盖，受控写入并同步各自数据集侧车 manifest。 | 人工补跑三张日表；`src/data/dataset_contracts.py` 契约键 |
| 47 | `tools/data_closure_check.py` | 体检与校验 | 数据收口只读核查：行业 PIT 覆盖率（交易日 / 标的双维度）、4 组无公告双真实值、001235 定性、缺除权日残留行与 7 行已被替代、603435/688835 的 `ex_date`；输出中文 Markdown 报告，缺件判 `requires_data`（退出码 3），不写 `data/`。 | 人工本机收口核对（`.venv` 下运行）；用法见 `docs/工具说明/数据收口核查工具说明_2026-12-19.md` |
| 48 | `tools/table_invariants.py` | 体检与校验 | 核心表级硬不变量守卫（只读 `data/`）：行情、复权、分红、行业 PIT、财务三表、两融、停复牌与交易日历逐表判定 pass/unknown/fail，分母为 0 一律 unknown，只写 `logs/table_invariants_baseline.json` 覆盖率基线。 | 人工巡检；数据治理不变量核查 |
| 49 | `tools/fetch_sector_members.py` | 数据修复与补数 | 概念/地域板块成分快照采集（新浪 `getHQNodeData` 分页为主，东财 datacenter 为概念备用通道）：落 `meta/concept_members.parquet` 与 `meta/region_members.parquet`，带 `in_date`/`out_date`/`snapshot_date`；四通道均无成分历史，只从首次运行日前向累积，历史回测不得引用。`--store` 默认取 `default_store_root()` 绝对路径（与 cwd 无关），`--dry-run` 打印表名/行数/覆盖率/目标绝对路径且不写盘（退出码 0）。 | 人工补数（首次全量与日更快照） |
| 50 | `tools/build_area_map.py` | 数据修复与补数 | 地域映射生成：按优先级自动探测省份来源（`meta/stock_basic.parquet` 的 `area`/`province`/`region`/`area_name`/`省份`/`地区` → `meta/region_members.parquet` 的 `sector_name` 地域成分），生成 `meta/region/area_map.parquet`（`area/province/province_code/level/source/updated_at`），按 `sync_stock` 同口径过滤行业门类误写与空值，输出 total/dirty_industry/dirty_empty/unmapped 四项统计，覆盖率低于 98% 非零退出且不落盘；命中来源与探测顺序打进终端与 `--json`，全部未命中时列清已尝试表/列与下一步同步命令，另支持 `--source-table`/`--column` 显式覆盖。`--store` 默认取 `default_store_root()` 绝对路径，`--dry-run` 打印表名/行数/覆盖率/目标绝对路径且不写盘（退出码 0）。 | 人工补数（地域页映射表生成/半年重建） |
| 51 | `tools/run_backtest_spec.py` | 回测与评估 | 唯一正式回测入口（2026-12-20 解冻）：中文配方 / spec.json → 既有引擎 → 运行记录；权重（weighting）、调仓频率（monthly/quarterly/semi/weekly/threshold）与组合约束按扩展点解析，默认等于现状，未实现能力显式 `not_executed` 并拒绝执行。 | `src/ui/workbench/server.py` 队列子进程；`tests/test_runner_foundation_extensions.py`；人工回测 |
| 52 | `tools/backtest_trust_benchmark.py` | 回测与评估 | 回测信任基准（2026-12-20 解冻）：固定 spec（2023-01-03~2025-12-31、7 只大蓝筹显式等权月频、滑点 10bp/佣金万 2.5/历史印花税、引擎默认撮合档）经统一 runner 跑真实本地列存，落运行记录 + `manifest.json`（数据版本 / 代码 commit / 生效参数 / 逐产物 rows、bytes、sha256）+ 中文摘要；`--verify <manifest.json>` 复跑逐产物比对；缺数据只报 `requires_data` 与下一步，不编造数值。 | `tests/test_backtest_trust_benchmark.py`；人工回测可置信性验收 |
| 53 | `tools/patch_ingest.py` | 记账与账本 | 补丁包判重与增量落地（只读）：`--inspect` 给哈希 / 台账命中 / 包内文件 / 与 HEAD 三态与建议动作，`--plan` 在 `work/_patch_plan/<hash8>/` 临时树试叠并报冲突文件与 hunk，`--tests` 按模块映射给最小测试集。 | 规则 `.trae/rules/20-patch-landing.md`；人工补丁落地 |
| 54 | `tools/backtest_queue.py` | 回测与评估 | 回测任务队列与失败重跑：读 JSON/YAML 队列（spec 路径 + 覆盖参数 + 名字）按序执行，并发上限默认 1（最多 4），每任务独立 `state.json` / `task.log`（pending/running/succeeded/failed/cancelled），支持 `--resume` / `--only` / `--dry-run`，队列级锁防同目录并发，退出码区分全成功 0 / 部分失败 1 / 配置错误 2。 | `tests/test_backtest_queue.py`；人工批量回测与失败重跑 |
| 55 | `tools/style_attribution.py` | 回测与评估 | 类 Barra 自建风格模型的收益归因（只读）：本地列存 → 十大风格暴露 → 逐日 √流通市值加权 WLS 估计申万 L1 行业与风格因子收益 → 用持仓快照把组合日收益分解为行业贡献 + 风格贡献 + 特质收益，逐日闭合并落 csv/markdown 到 `work/`；`unavailable` 风格不进回归与贡献合计（不填 0），不新增外购数据、不写 `data/`。 | `tests/test_style_attribution.py`；人工归因复盘与回测报告风格拆解 |
| 56 | `tools/factor_ic.py` | 回测与评估 | 因子分层与 IC 链（只读）：宽表/长表因子面板 + 收益面板 → 逐日 IC/RankIC、IC 均值与 ICIR、分位分层组合（默认 5 层、可配 10）的年化收益/超额/换手/多空净值；默认取下一交易日收益（`shift(-1)`）禁止前视，缺数据或缺列返回 `requires_data` 与退出码 3，不产假数值。 | `tests/test_factor_ic.py`；人工因子初筛与分层单调性复核 |
| 57 | `tools/daily_audit_gate.py` | 日更与数据管线 | 日更两道数值门禁（只读 `data/`）：`--mode double-run` 对核心派生表在隔离临时目录重算并与正式产物做规范化行内容哈希比对（st_intervals 走 `build_store(output_dir=…)` 官方对拍入口，limit_daily 复刻 `_prepare+_apply_marks` 落盘前口径）；`--mode reconcile` 把核心表与写入期登记（manifest rows）及上游覆盖索引（`meta/daily_index.parquet`）逐项核对行数、标的数、日期覆盖首尾，并区分「我方少算」与「源端未发布」。任一表不一致即退出码 1，不设 warn-only；重算产物只落 `work/_scratch/` 并即时删除。配置与阈值来源见 `config/daily_audit_gates.json` 的 `basis`。 | `tools/daily_update.py` 的 `double_run` / `reconcile` 两步（critical）；`tests/test_daily_audit_gate.py`；人工复跑门禁 |
| 58 | `tools/build_dep_graph.py` | 体检与校验 | 包级 import 依赖图生成（只读源码）：ast 扫描 src 与 tools 的 import，按包聚合产出 `docs/代码依赖图.md`（Mermaid + 边表 + 入出度排名 + 循环依赖），内置 `--check` 漂移校验。 | `docs/架构与数据流.md` 模块依赖段校准；人工巡检 |
| 59 | `tools/market_session_probe.py` | 日更与数据管线 | 当日行情探针（只读）：从腾讯日线取上证指数当日 bar，与交易日历交叉判定「日历判休市但源端有当日 bar（日历落后）/ 日历判开市但过收盘宽限仍无当日 bar（源端滞后）/ 正常（静默）」。探针自身异常（网络 / 解析 / 超时）只记一条 info、退出码 0，不改变日更退出码；时区固定东八区，不读本机时区。 | `tools/daily_update.py` 的 `market_probe` 步（非致命，见 `WARNING_STEP_KEYS`）；人工排查当日行情静默漏跑 |

常用命令：

```bash
python tools/maintenance_entry.py --help
python tools/maintenance_entry.py --dry-run
python tools/daily_update.py --help
python tools/daily_update.py --dry-run
python tools/dataset_health_check.py --help
python tools/dataset_health_check.py --json
python tools/task_ledger.py --help
python tools/task_ledger.py add ... --apply
python tools/todo_ledger.py --help
python tools/todo_ledger.py gate
python tools/todo_scan.py --help
python tools/todo_scan.py --write-baseline
python tools/todo_scan.py --json
python tools/repair_quote_anomalies.py --help
python tools/repair_quote_anomalies.py --dry-run
python tools/dispatch_cost_report.py --help
python tools/dispatch_cost_report.py --json
python tools/token_cost_report.py --help
python tools/token_cost_report.py --json
python tools/token_cost_report.py --reminder
python tools/token_log_append.py --help
python tools/token_log_append.py --topic <主题> --kind <类型> --calls <N> --duration <M|unknown> --apply
python tools/token_log_append.py --json work/token_row.json --apply
python tools/daily_advice.py --help
python tools/daily_advice.py
python tools/install_git_hooks.py --help
python tools/install_git_hooks.py --dry-run
python tools/install_git_hooks.py
python tools/ruff_blind_except_check.py --help
python tools/ruff_blind_except_check.py --check
python tools/ruff_blind_except_check.py --write-baseline
python tools/l3_frozen_sample.py --help
python tools/l3_frozen_sample.py build --spec <spec.json> --data-end <YYYY-MM-DD> --out <frozen.json>
python tools/l3_windows.py --help
python tools/l3_windows.py build --frozen <frozen.json> --h <N> --out <windows.json>
python tools/l3_crosscheck.py --help
python tools/l3_crosscheck.py --self-check
python tools/l3_verdict_writer.py --help
python tools/l3_verdict_writer.py --check docs/evidence/<dir>/verdict.md
python tools/l3_orchestrator.py --help
python tools/l3_orchestrator.py --dry-run
python tools/l3_diagnostics_chain.py --help
python tools/l3_diagnostics_chain.py --input <bundle.json>
python tools/l3_ledger.py --help
python tools/l3_ledger.py register --input register.json
python tools/l3_ledger.py settle --input settle.json
python tools/l3_ledger.py status --trial <lineage_id>
python tools/l3_pipeline.py --help
python tools/l3_pipeline.py --spec <case.json> --data-end <YYYY-MM-DD> --mode shadow
python tools/l3_pipeline.py --bundle <batch.json> --dry-run
python tools/backup_consistency_check.py --help
python tools/backup_consistency_check.py --json
python tools/l3_vs_backtest_equivalence.py --help
python tools/l3_vs_backtest_equivalence.py --json
python tools/l3_scale_bench.py --help
python tools/l3_scale_bench.py select --count 1000 --start 2010-01-04 --data-end 2026-12-04 --out work/l3_scale/symbols.json
python tools/l3_scale_bench.py run --symbols-file work/l3_scale/symbols.json --start 2010-01-04 --data-end 2026-12-04 --limit 500 --out work/l3_scale/bench_500.json
python tools/exchange_holiday_probe.py --help
python tools/exchange_holiday_probe.py --check
python tools/exchange_holiday_probe.py --run --json
python tools/related_tests.py --help
python tools/related_tests.py --dry-run
python tools/related_tests.py
python tools/source_probe.py --check
python tools/source_probe.py --domain dividend_rights
python tools/source_probe.py --domain trading_calendar --json
python tools/token_weekly_review.py --help
python tools/token_weekly_review.py
python tools/token_weekly_review.py --log <token_log.csv> --out-dir work
```

## 三、legacy 清单（206 个）

替代入口列填写正式入口路径；填「无」表示只读研究 / 展示 / 一次性工具，冻结保留。

### 3.1 已知边界（legacy 206 个）

- **只保证**：`python -m compileall -q tools scripts` 可编译、脚本头部有 `[LEGACY]` 标记、被正式入口内部调用时仍可用。
- **不承诺**：mypy 类型检查与 pytest 测试覆盖。`pyproject.toml [tool.mypy] files` 只列 58 个正式入口，不列本清单；冒烟测试同理。
- **为什么不整目录放开**：一次性把 206 个脚本纳入 mypy 会把大量存量类型错误灌入门禁，让棘轮失去「只增不减」的信号；逐个纳入才有意义。
- **将来纳入条件**：某个 legacy 脚本被提升为正式入口（同一提交更新 `config/tools_entrypoints.json`、本文、CI ruff 清单、`[tool.mypy] files` 与冒烟测试），或该脚本出现线上缺陷且需要长期维护。单脚本纳入时须同时清零其 mypy 错误，或按 `tools/mypy_ratchet.py` 规则登记基线并说明原因。
- **禁止**：以「缺类型 / 缺测试」为由把 legacy 当缺陷反复提单；legacy 只做最小缺陷修复，不新增功能。

| 类别 | 数量 | 替代入口 |
|---|---:|---|
| 日更与数据管线（采集 / 构建 / 补数 / 派生） | 64 | `tools/daily_update.py` |
| 体检、校验与审计 | 47 | `tools/dataset_health_check.py` |
| 数据修复 | 7 | `tools/repair_quote_anomalies.py` |
| 记账与台账 | 5 | `tools/task_ledger.py` |
| 运维、备份与巡检 | 10 | `tools/maintenance_entry.py` |
| 研究与回测试验（只读，冻结） | 65 | 无 |
| 报告与展示（非运维周报） | 3 | 无 |
| 一次性迁移与内部工具 | 5 | 无 |

### 日更与数据管线（采集 / 构建 / 补数 / 派生）（64 个）

替代入口：`tools/daily_update.py`

```text
b_topn_picks  backfill_delisted_quotes  backfill_delisted_shards  backfill_events  backfill_ledger  backfill_share_div
backfill_valuation_20190917  build_breadth_ma  build_cn_bond_tables  build_credit_yield_curve  build_etf_equity_pool  build_fund_corporate_actions
build_futures_continuous  build_implied_suspension  build_limit_board  build_multi_asset_etf_pool  build_name_history  build_names_json
build_new_share  build_no_dividend_ledger  build_partition_manifest  build_session_ledger  build_st_daily  build_st_history_from_tushare
build_state_vector  build_stock_basic  build_sw_industry_index  build_trading_calendar  build_universe_exclusions  build_universe_layers
collect_financials  collect_index_valuation  collect_stock_dividend  derive_free_float_fill  derive_total_dividend  dividend_official_probe
dividend_timing_probe  external_rule_monitor  external_source_probe  factor_panel  fetch_cn_bond_data  fetch_etf_fee  fetch_futures_daily
fetch_margin_detail  fetch_stock_shares  fill_free_float_shares  fill_index_daily_gaps  fill_internal_gaps  margin_daily
mark_fund_tradability  market_valuation_probe  probe_fund_dividend  probe_stock_dividend  pull_index_weight  refresh_anomaly_lists
refresh_dividend_daily  refresh_dividend_monthly  resume_valuation  source_drift_probe  sync_st_name_history  tdx_eod_download
treasury_yield  update_calibrate_stock_dividend  update_events
```

### 体检、校验与审计（47 个）

替代入口：`tools/dataset_health_check.py`

```text
a5_limit_reconcile  bench_local_store  bench_perf_baseline  calibrate_tdx_accuracy  check_authority_coverage  check_changelog
check_dataset_admission  check_entity_dedupe  check_module_coverage  check_name_consistency  check_quote_schema  cleanup_archives
d7_history_check  daily_data_gate  data_freshness_check  etf_data_audit  freshness_parity  l1_dividend_reconcile_check
l1_dividend_tax_reconcile_check  l1_repro_check  l1_toy_manual_check  l2_benchmark_calibration  l3_contract  l3_cross_section  l3_diagnostics
l3_ep_panel  l3_execution  l3_factor_panel  l3_judge_model  l3_lineage_check  l3_overlay  l3_second_impl  l3_shadow_guard  l3_single_signal_check  l3_stats
l3_thresholds_cs  l3_thresholds_ts  limit_residual_check  lineage_writers  manifest_tool  methodology_change_check
scan_price_jumps  verify_breadth_ma  verify_futures_official  verify_rights_issue  verify_state_vector
verify_stock_daily_consistency
```

`l3_shadow_guard` 为内部辅助模块（无命令行入口），归属 L3 治理，被 `tools/l3_lineage_check.py` 导入调用。

`l3_contract`、`l3_diagnostics`、`l3_execution`、`l3_second_impl`、`l3_stats`、`l3_thresholds_cs`、`l3_thresholds_ts` 为 L3 内部计算/执行模块（无命令行入口、只被导入），按既有惯例归入本组；对外可执行的 L3 工具已列入正式入口（15–21）。

`limit_residual_check` 为内部辅助检测脚本（与 `limit-check` 同口径，供人工复跑，无独立正式入口），归属涨跌停残差与缺除权日检测，见 `docs/待办台账.md` TD-A-10。

### 数据修复（7 个）

替代入口：`tools/repair_quote_anomalies.py`

```text
cleanup_stock_dividend_index  fix_st_open_intervals  fund_split_repair  recalc_index_daily_derived  recalculate_adj_factor  recalculate_adj_factor_batch
reconcile_p2_metadata
```

### 记账与台账（5 个）

替代入口：`tools/task_ledger.py`

```text
data_version  dispatch_precheck  ledger_daily_check  task_timing_record  task_timing_report
```

### 运维、备份与巡检（10 个）

替代入口：`tools/maintenance_entry.py`

```text
backup_critical_assets  backup_lock  backup_root  data_asset_snapshot  finalize_commit  mirror_backup  ops_daily_chain
patrol_local  sync_daily_non_git  sync_work_backup
```

### 研究与回测试验（只读，冻结）（65 个）

替代入口：无替代（冻结保留）

```text
advice_stateful_backtest  alpha_authenticity_check  backtest_manifest_check  baseline_pv_val_equal_weight  benchmark_alignment  benchmark_equal_weight  benchmark_reconcile
beta_alpha_combo  beta_matched_baseline  broad_beta_probe  capacity_sensitivity  chip_prototype  chip_signals
concentration_compare  cross_section_score  etf_momentum_backtest  eval_daily_advice  eval_fixed_benchmark  eval_position_management
eval_regime_filter  eval_regime_fixed  event_buy_points_study  event_pe_forecast_alpha  excess_alignment  excess_hedge_analysis  extract_event_strength  factor_equity_dump
factor_event_exclusion  factor_exclusion_combo  factor_exclusion_list  factor_lowvol_checks  factor_lowvol_freq  factor_lowvol_quantile
factor_lowvol_variants  factor_tax_regime  factor_turnover_lowvol  factor_v3_cap_beta  factor_value_excl_combo  factor_value_precheck
factor_value_quantile  factor_weighting  index_pool_classify  index_pool_sigma  l3_portfolio_returns  macd_combo_event_study  market_regime  nobuy_forward_weekly
oos_forward_monthly  oversold_rebound  oversold_rebound_exposure  oversold_rebound_portfolio  oversold_rebound_staged  oversold_rebound_strength
p0_benchmark_audit  position_management_sim  risk_circuit_grid  risk_metrics_benchmark  run_supertrend_backtest  signal_sweep
single_window_diag  st_filter_ab  target_holdings  three_min_flow_backtest  tune_advice  v3_risk_overlay
```

`backtest_manifest_check`、`benchmark_equal_weight`、`excess_alignment`、`extract_event_strength`、`l3_portfolio_returns`、`market_regime`、`risk_circuit_grid` 为 2026-12-28 补登记的已跟踪脚本：无稳定 CLI 契约或 mypy 未清零，按第五节「新建即登记」登记为 legacy，不升正式入口；后续要长期维护再走晋升流程。

### 报告与展示（非运维周报）（3 个）

替代入口：无替代（冻结保留）

```text
backtest_result_dashboard  backtest_run_index_page  recipe_builder_page
```

### 一次性迁移与内部工具（5 个）

替代入口：无替代（冻结保留）

```text
app_main  generate_config_docs  l3_formula_registry  l3_ivol_panel  rebuild_index_constituents
```

## 四、质量门禁（CI）

`.github/workflows/ci.yml` 现有三步：

1. `Ruff (tools official entrypoints)`：对 59 个脚本（58 个正式入口 + legacy `l3_lineage_check`）跑 `ruff check`；
2. `Tools entrypoint registry coverage (new scripts must be registered)`：只跑注册表覆盖用例，新建任何已跟踪 `tools/*.py` 未登记即失败；
3. `Smoke --help (tools official entrypoints)`：`pytest tests/test_tools_entrypoints.py`，逐个调用 `--help` 要求退出码 0，并校验注册表覆盖全部 264 个脚本、legacy 头部标记存在、CI 确实引用了每个正式入口。

legacy 继续由原有 `python -m compileall -q tools scripts` 覆盖，不新增 ruff 负担。

本地复跑：

```bash
ruff check tools/maintenance_entry.py tools/daily_update.py tools/dataset_health_check.py \
  tools/task_ledger.py tools/todo_ledger.py tools/todo_scan.py tools/repair_quote_anomalies.py \
  tools/dispatch_cost_report.py tools/token_cost_report.py tools/token_log_append.py \
  tools/token_budget.py \
  tools/daily_advice.py tools/install_git_hooks.py tools/mypy_ratchet.py \
  tools/ruff_blind_except_check.py \
  tools/l3_frozen_sample.py tools/l3_windows.py tools/l3_crosscheck.py \
  tools/l3_verdict_writer.py tools/l3_orchestrator.py tools/l3_diagnostics_chain.py \
  tools/l3_ledger.py tools/backup_consistency_check.py \
  tools/l3_vs_backtest_equivalence.py tools/l3_scale_bench.py \
  tools/token_weekly_review.py
pytest tests/test_tools_entrypoints.py -q
python -m compileall -q tools scripts
```

## 五、legacy 迁移规则

1. **晋升**：某 legacy 需要持续加功能时，在 `config/tools_entrypoints.json` 把它移入 `official_entrypoints`，补职责与用法；同一次提交更新本文、CI 的 ruff 清单与测试参数。
2. **合并**：优先把新能力做进对应正式入口；legacy 只保留原行为，供旧调用方引用。
3. **降级**：正式入口若被取代，移入 `legacy_groups` 并写明替代入口，脚本头部同步加 `[LEGACY]`；禁止直接删除。
4. **引用检查**：迁移或停用前全仓检索脚本名，覆盖 `tools/`、`src/`、`tests/`、`config/`、`.trae/`、`docs/` 与 `daily_update.py`；被日更或构建期引用的必须同一提交改完引用并跑对应 dry-run。
5. **验收**：`pytest tests/test_tools_entrypoints.py -q` 与 CI 的 `Ruff (tools official entrypoints)` 同时通过，才算迁移完成。
6. **新建即登记**：在 `tools/` 下新增脚本时，必须在同一提交完成登记（对外可执行进 `official_entrypoints`，内部被调用进 `legacy_groups`），并同提交更新本文、CI 的 ruff 清单与 `tests/test_tools_entrypoints.py` 计数；未登记时 CI 的注册表覆盖步骤必然失败。

## 六、复查

- 注册表与磁盘是否一致：`pytest tests/test_tools_entrypoints.py -q`
- 正式入口帮助是否可用：逐个执行上表 `--help`
- legacy 是否被误改功能：`git diff <legacy 路径>` 应只有头部注释（或缺陷修复，需在提交信息说明）
