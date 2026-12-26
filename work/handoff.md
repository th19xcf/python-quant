# 交接：涨跌幅榜冷启动快照（2026-12-22）

## 状态
代码与测试已完成并验证，**提交被 backup.lock 拦住，尚未入库**。

## 待做（锁释放后一条命令）
```
.venv\Scripts\python.exe tools\finalize_commit.py --paths src/ui/market_lists/rank_snapshot.py --paths src/ui/market_lists/assembly.py --paths src/ui/sector/aggregate.py --paths tools/daily_update.py --paths tests/test_ui_rank_snapshot.py --paths tests/test_daily_update_guards.py --paths config/test_offline_registry.json --paths "docs/数据缺口登记.md" --message "<见下>" --apply --oneline
```
> 本次改动不属目录前缀，不得用 `--paths src` 之类宽路径；工作区里 `src/risk/*`、`docs/数据地图.*`、`docs/数据快照_auto.md` 是其它会话的在途改动，不要带。

commit message（标题 + 5 条正文，无空行无 BOM）：
```
perf(ui): 涨跌幅榜冷启动改读日更快照，页面加载由 29.8s 降到 11ms
- 新增 src/ui/market_lists/rank_snapshot.py：最新交易日截面物化为 199KB / 5,575 行快照，失效判据 = daily_index、stock_basic、valuation_daily、data_version 的 size+mtime 与内容摘要，过期即重建、重建失败回落实时
- assembly：涨幅榜 / 成交额榜 / 自选改读快照，排序与文本化仍走同一 _snapshot_panel；实测前 50 名逐值相同、总行数同为 100
- aggregate：去掉 scan 前的重复 glob（5,926 分片目录遍历两遍，实测省 167ms），新增 refresh 参数供快照重建跳过进程内缓存
- daily_update：新增非致命步 ui_rank_snapshot（version 之后、backup_consistency 之前），同步 test_daily_update_guards 步数与位置断言 69→70
- 新增 tests/test_ui_rank_snapshot.py（17 例：生成、失效重建、内容摘要、逐值对拍、兜底）
```
token 流水已补录（`logs/token_log.csv` 601 行，calls 48 / 63 min），重跑时 token 门禁可通过。

## 已实测（真实列存）
- 冷启动分片读取 20.3~25.9 s（占 >95%）；valuation 0.55~0.63 s；ret20+取截面 19 ms；名称 12~17 ms；100 行文本化 0.5 ms；Qt 灌表 100×7 0.7 ms
- 冷启动（快照缺失，含生成）21.0~23.5 s；快照命中 33~57 ms；面板缓存命中 11 ms；快照生成 21.4~23.5 s（199 KB / 5,575 行）
- 日更增量：+23.5 s（对照 2026-12-22 全链 2,697.4 s，≈+0.9%）
- 对拍：pct / amount 两榜 100 行 vs 100 行，前 50 名逐值 0 差异、全量 0 差异
- 测试：tests/test_ui_rank_snapshot.py 17 例通过；相关 52 例（market_lists / sector_aggregate / guards 步骤计划）通过；ruff 对本次改动文件全绿

## 已知遗留
- `tools/daily_update.py:2478` 有既有 ruff C416（非本次引入，未改）
- 快照失效判据依赖 build 重写 `meta/daily_index.parquet`；绕过 build 直接改写 quotes 分片属数据治理违规，不在判据覆盖内（已在模块 docstring 写明）
- 本机 `.git/index.lock` / backup.lock 出现时按规则停手，不删除

---

# 交接：L3 13 条判决新口径重跑（2026-12-24）

## 状态：完成
口径 eb692043（期末组合市值/期初组合市值−1，成本随成交进权益）。13 条全部重跑并回填族表。

## 结果（详表 docs/evidence/l3_新口径重跑_2026-12-24/对照表_2026-12-24.md）
- 改判 1 条：a8b43d5da8fd ELIMINATED→SUSPENDED（DSR 0.7045→0.8568，p 0.0481→0.9501，净超额 −9.76%）；judge_seq 2 / rerun_index 1 / n_trials 2。
- 数字变判定不变 4 条：be41(DSR 0.0494)、495d(0.3361)、4eee(0.9399，仍 STATISTICAL_PASS)、a67ffee(0.9570，仍 STATISTICAL_PASS)。
- 结构不受影响 8 条：topn×4、score×2、b10、overlay 逐位复核一致（overlay K 3541→3542 仅多一个交易日）。

## 修掉的阻断
src/quant/analysis/market_trend_state.py:231 对字符串 date 做 cast(pl.Date)，Polars 2.0 已移除该转换，导致 overlay（3897cc57ac8f）无法重跑。改为按 dtype 走 str.to_date()；	ests/test_market_trend_state.py、	ests/test_etf_timing_state.py 37 例通过，ruff 全绿。根因在代码 API 兼容，不在数据侧，未改任何口径。

## 族表与台账
改前快照 work/l3新口径重跑_2026-12-24/族表改前快照_2026-12-24.json（同件已复制到 docs/evidence）；变更台账 族表变更台账_2026-12-24.csv（13 条：旧/新 DSR、判定变化、原因「窗口收益分母与成本漏计修复」）。事件为就地回填（沿用既有 backfill 做法），未新增 verdict 事件。

## 复查
- 重跑脚本：work/l3新口径重跑_2026-12-24/重跑5条管线判决.py --only <lineage>（5 条管线判决，写独立 runs_pipeline/<lineage>_<data_end> 与独立 ledger）
- 自建 harness：work/_scratch/topn_construction_run.py、work/_scratch/score_scheme_ab_run.py、work/_scratch/b10_top50_buffer_20261224.py、work/择时overlay对照_2026-12-23/run_overlay_compare.py
- 出表与回填：work/l3新口径重跑_2026-12-24/对照与回填.py [--apply]
- 环境：4 个全市场进程并行会 OOM，实测 2~3 并行安全；EP 中性化单条最慢约 33 分钟。

## 未做
topn/score/b10/overlay 的 verdict_summary_*.json 未按新值改写（本次只回填族表与台账）；如需同步证据文件，另单处理。

---

# 交接：vol60 小资金可执行版 50 万（2026-12-26）

## 状态：预注册已冻结、脚本已就绪，被 §5 自检闸门拦住，**未产出判定结果**

- 预注册 `work/vol60小资金可执行版_预注册_2026-12-26.md`（sha256 `8385adb1e03d2fea888365133c99be00fbe48ee834b519ba3f976255c15817fc`）
- 脚本 `work/vol60小资金可执行版_2026-12-26/run_small_capital.py`（编译通过；本轮只跑到 195 窗口的基准自检即退出，抽样/归因/TE/射线均未执行，段后未验证）
- 日志 `work/vol60小资金可执行版_2026-12-26/run_log.txt`、`_bench_check.txt`、`_bench2010.json`

## 闸门实测（要停手的那条）

| 项 | 值 |
|---|---|
| 同池不剔除重算（面板 2008-12-01 起、sample_start=2010-01-12、截断至 2026-10-27） | 0.08477933629072654 |
| 归档常量 | 0.0847807900293418 |
| 差 / 相对差 | 1.4537e-06 / 1.71e-05 |
| K / 起 / 末 | 195 / 2010-01-12 / 2026-10-27（与归档一致） |

窗口与代码路径已排除：官方 CLI 默认口径今日给 0.08897（网格相位不同），`--start 2010-01-12` 给 K=196、0.08876（未截断）；只有「2008-12-01 起读 + 2010-01-12 起算 + 截断到 2026-10-27」能复现 K=195 的判决窗口，即本次重算走的正是官方 `equal_weight_benchmark` 同一函数。
差值来源判为源端数据刷新（2026-12-19「分红同除权日多方案统一」后 hfq 因子微调最可疑），与 2026-12-25 判例 §6.3 及滚动验证预注册 §1.2 记载的现象同类。

## 待决策（一条即可解锁）

- 选项 A（推荐）：闸门改为「本次重算 == 本次官方工具输出、1e-9」+ 在结论中照实披露与归档常量差 1.45e-06（相对 1.71e-05）。理由：归档常量今日已无法由官方工具复现（未截断口径差 4.4e-3），要求 1e-9 等于要求恢复旧快照，属禁止的删改数据范畴。
- 选项 B：坚持归档常量 1e-9，则本任务在当前数据上不可判定，需先定位是哪条源端刷新并把基准归档常量重定版（改动 `docs/` 已定版口径，须另单）。
- 选项 C：放弃归档常量闸门，只报「重算序列与官方工具逐位一致」。

## 解锁后复跑

```
.venv\Scripts\python.exe work\vol60小资金可执行版_2026-12-26\run_small_capital.py
```

## 自决项（已写入预注册 §12）

规模代理用 `adv20`（本地无股本表）；涨停不可买用「开盘=最高=最低 + 涨幅阈值」近似；现金残差按信号日收盘价整手取整；首期换手不清零；`s50/s200` 不跑 p。

## 2026-12-26 ETF 后复权背离排查（会话 6b2f1b80）
- 结论：后复权序列无 7~10pp 背离；该背离来自**未乘 hfq 的原始价**在份额折算日换每份基准（510310 2024-09-23、510500 2015-04-15、512100 2022-09-05，hfq 均同向抵消，close×hfq 连续）。后复权−指数年化：510310 +2.41pp、510300 +1.92pp、510500 +1.62pp、159915 +0.07pp，落在「股息率−费率」带内；512100 +3.20pp 超带 2pp（2019/2020 溢价漂移，hfq 无跳变，非复权缺陷），登记待查。
- 未改任何 data/ 与 src/ 文件；未用指数收益倒推 ETF。
- 重验：work/etf_allocation_2026-12-26/run.py 同预注册重跑，DM −0.33%/−0.33%（mdd −57.09%）、VT +5.88%/+5.96%（mdd −54.42%），水下 67.6/61.5 月，与原结论逐项一致，结论不变。
- 报告已就地改写：work/持有基线_权益比例对应表_2026-12-26.md §5、work/ETF配置方案_回测结论_2026-12-26.md §0。
