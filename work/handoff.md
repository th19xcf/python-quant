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
