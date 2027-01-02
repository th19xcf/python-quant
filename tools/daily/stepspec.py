"""日更步骤规格：``STEP_PLAN`` 与并行 / 锁 / 依赖边界表（纯常量，零状态）。

M1 纯搬迁自 ``tools/daily_update.py``（2027-01-02）：只搬不改——条目、顺序、
``critical`` 与注释与原文件逐字一致；执行体、``runners`` 派发表与 CLI 仍留在
``tools/daily_update.py``，本模块不持有任何可变状态。
"""

from __future__ import annotations

#: 单入口步骤顺序（dry-run 与 apply 共用）：(键, 名称, 是否致命)。
#: 硬约束：备份在所有写 ``data/`` 的步骤之后，门禁在备份之后。
#: 顺序理由：``build``（第 4 步）跑的是 ``--skip-factor-verify``，因为它自带的
#: 「行情内嵌因子副本 == 因子快照」断言依赖第 5 步（基金行情刷新）与第 7 步
#: （复权因子刷新）。断言若留在第 4 步，基金滞后时第 4 步必红、而能修复它的
#: 第 7 步排在后面，形成死锁；故断言收窄到第 7 步刷新完成后执行。
#: 期货（第 6 步）插在行情族（3~5 步）之后、派生层（7 步起）之前：只依赖自己的
#: 采集与构建，不被任何股票派生步骤消费。
STEP_PLAN: tuple[tuple[str, str, bool], ...] = (
    # 2026-12-19：token 流水写账本此前直连 g:/data/...（沙箱只读 → 写被拒、度量缺失）。
    # 账本统一为仓库 logs/token_log.csv，日更开头先把 token_pending.jsonl 排队行幂等
    # 补写（同 date+task_id 只算重复），不向仓库外镜像，失败不改退出码。
    ('token_flush', 'token 流水队列补写（pending → logs/token_log.csv，非致命）', False),
    ('code_table', '证券码表（names.json / name_history / stock_basic）', False),
    ('industry', '行业快照', False),
    # 2026-12-28：静默漏跑探针。maintenance_entry 按 trading_status 分流，判休市就只跑
    # 维护档、行情步根本不执行；日历一旦落后（实际开市却判休市），当日行情缺口要等
    # 事后 L0 体检 A2/A12 才暴露（那时要求 bar 已入库）。本步只拉 1 根指数日 bar 与当日
    # 日历交叉判定，只告警、不写任何数据文件、不改 trading_calendar；排在行情采集
    # （fill）之前，休市维护档同样执行（maintenance_entry.MAINTENANCE_ONLY）。
    ('market_probe', '当日行情探针（日历 vs 源端当日 bar，非致命）', False),
    ('fill', '行情采集入库', True),
    ('build', '本地行情构建 + 末日断言', True),
    ('fund_quote', '基金行情刷新（通达信本地增量）', True),
    ('futures', '期货行情增量（按交易日追加 + 连续合约重建）', False),
    ('factor', '复权因子刷新（个股 + 基金）', True),
    # 覆盖清单是只在重建收尾增量维护的派生 sidecar：退市码末日不再推进，
    # 不单独对齐就会永久缺登（2026-12-05 实测差 5 只退市码）。
    ('factor_cover', '因子覆盖清单对齐（快照代码集 ↔ covered_codes）', False),
    # 2026-12-18：L0 体检（A1–A14）与行情 15 条契约规则此前只在手工 CLI 可跑，
    # 日更不感知。插在行情与复权因子入库之后（factor_cover 之后）、下游派生计算
    # 之前：只读 data/。2026-12-19 按规则既有严重度分级：``error`` 级违规（有明确
    # 二元判据）默认拦截，本步升为致命、退出码非 0；``warning`` 级违规仍只告警。
    ('quality_gate', '质量闸门（L0 体检 + 行情 15 条规则，critical 级违规即拦截）', True),
    ('dividend_monthly', '月度分红全量（季度/半年度除权除息 + 月度分红 + 因子重建）', False),
    ('dividend', '分红日频增量（基金年度批量 + 个股近两报告期）', False),
    ('events', '公告事件库日更（逐自然日抓取 + 稳定化收敛）', False),
    ('sw_index', '申万行业指数增量（801xxx 只追加）', False),
    ('st', 'ST 快照与区间表', False),
    ('basic', '名录每日检查（fund / index）', False),
    ('valuation', '全市场估值增量', False),
    ('margin', '融资融券明细日更（T+1 发布，未发布按跳过）', False),
    ('index_valuation', '指数月末估值（红利择时信号，月末执行）', False),
    ('factor_panel', '因子面板增量（当日截面按 signal_date 分区 upsert）', False),
    ('b_topn_picks', 'B 股东盈余比候选名单（月末调仓日：行业内前 2 → 前 50 等权）', False),
    ('breadth', '市场宽度增量', False),
    ('breadth_ma', '均线占比宽度（breadth_ma_daily，依赖 build）', False),
    ('state_vector', '市场状态向量（state_vector_daily，依赖 breadth_ma）', False),
    ('macro', '宏观两融日更（源端缺口补齐，需 --allow-remote）', False),
    ('st_daily', 'ST 逐日面板增量（最近 N 个交易日所在月分区）', False),
    # TODO(2026-11-29): 周日运行时 ST 日更被交易日门控跳过，limit_daily 按设计阻断
    # （拒绝用旧 ST 面板）。下一交易日须复跑 `--only st,limit_daily`，确认
    # meta/limit/daily/limit_daily_*.parquet 的 trade_date 到 2026-11-27。
    # 2026-11-25：停复牌日表原只能手动跑 extended_builders，曾落后行情 8 个交易日。
    # 2026-12-22 前移到 limit_daily 之前：涨跌停的「复牌首日重估」判据直接读
    # ``meta/suspension/suspension_daily.parquet``（src/data/limit_board.py:_attach_resume），
    # 原先排在它后面会让当日涨跌停基于上一版停牌表算，双跑门禁逐行比对必然对不上。
    # 只读本地行情派生，仍排在所有行情/因子写入之后、manifest 之前，非致命。
    ('suspension', '停复牌日表（交易日历 − 实际 bar 日，全量重算）', False),
    ('limit_daily', '涨跌停逐日增量（依赖 ST 逐日 + 停复牌表）', False),
    ('pool', '候选池周更', False),
    # 2026-12-16：ETF 份额表（862,988 行 / 795 只 / 2010-08-05 起）此前只做过一次性
    # 回补、未接日更。按交易日增量：只补本地末日之后的新交易日，既有行不改不覆盖；
    # 需 --allow-remote（tushare fund_share），未放行时跳过并保留原表。
    ('etf_share', 'ETF 份额日更（tushare fund_share，需 --allow-remote）', False),
    # 2026-12-18：指数日估值 / 个股资金流 / 北向三表此前只有一次性补采、无日更步骤，
    # 契约 max_lag_days=5，补采后第 5 天起会被误判「陈旧」。三接口均支持按交易日出
    # 全量（2026-12-17 实测 38 / 5,582 / 4 行），故接日更：只追加本地末日之后的新交易日，
    # 既有行不改；需 --allow-remote，未放行时跳过并保留原表；单表失败只让本步报失败。
    ('fundflow_valuation',
     '指数估值/个股资金流/北向日更（tushare，需 --allow-remote）', False),
    # 2026-11-25：停复牌日表原只能手动跑 extended_builders，曾落后行情 8 个交易日；
    # 2026-12-22 已前移到 limit_daily 之前（涨跌停的复牌重估判据读该表）。
    # 2026-11-29：占位 bar 型停牌推断此前 step=None（只在 2026-11-09 手工跑过），
    # 且判据只认 volume/amount IS NULL；源端 2025-12-05 起改写零量平价 bar，需重扫。
    ('implied_suspension', '隐含停牌（占位/零量平价 bar 全量重扫）', False),
    # 2026-11-29：L0–L5 分层此前无调度（as_of 停在 11-11）。周频：每周首个交易日重建。
    ('universe_layers', '股票池分层 L0–L5（周频，每周首个交易日重建）', False),
    # 2026-11-29：新股发行价与剔除清单此前无调度（均停在 11-11）。周频接入，
    # 门控用 meta/registry/weekly_steps.json 记录本 ISO 周是否已执行。
    ('new_share_weekly', '新股发行价（周频，每周首个交易日重抓）', False),
    ('exclusions_weekly', '可交易剔除清单（周频，与 layers 同批重建）', False),
    # 2026-11-29：以下四张此前只在盘点里登记 cadence，未接任何自动流程。
    # 基金除权/ETF 费率月频，股本变动周频；基金份额变动由 dividend 步骤每日产出。
    ('fund_corporate_actions_monthly', '场内基金除权事件（月频，先对拍再替换）', False),
    ('etf_fee_monthly', 'ETF 费率（月频，东财抓取）', False),
    ('stock_shares_weekly', '股本变动（周频，联网重抓）', False),
    # 2026-11-29：以下四张此前登记为手工，入口更正后接入。
    # 2026-12-08：申万官方行业 PIT 区间表此前无调度（coverage 停在 2026-11-02，
    # complete=false）。按月门控重建（源端发布节奏不固定），联网；失败只告警。
    ('industry_pit_monthly', '行业 PIT 区间表（月频，申万官方源重建）', False),
    ('index_weight_monthly', '指数成分权重（月频，fetch→build→validate）', False),
    ('calendar_monthly', '官方未来交易日历（月频，超集守卫）', False),
    ('st_raw_weekly', 'ST 更名原始表（周频，EM 四段）', False),
    ('credit_curve_weekly', '中债信用收益率（周频探测，空只记 info）', False),
    ('session_ledger_monthly', '交易日 session 台账（月频，重建后原子替换）', False),
    # 2026-11-29：中债三张（指数 + 国债曲线 + 10Y）接周频，空响应记 info。
    ('cn_bond_weekly', '中债指数/国债曲线（周频，fetch→build）', False),
    ('treasury_10y_weekly', '10Y 国债收益率（周频，collect→build→publish）', False),
    ('manifest', 'manifest 回写与校验', True),
    ('clean_set', '洁净集快照', False),
    ('freshness', '保鲜体检', False),
    # 2026-12-17：D7 历史一致性判据此前只能人工跑 --strict，日更与 CI 都不感知。
    # 只读 data/，保持 --strict：覆盖自检或非 info 级违规即非零退出，按致命步阻断门禁。
    ('d7_history', 'D7 历史一致性检查（覆盖自检 + 数据判据，strict）', True),
    # 2026-11-30：入库准入检查（DP-04 / DP-38）。2026-12-14 观察期收口（TODO-0008）
    # 切 strict：缺项即非零退出，阻断当日门禁。
    ('dataset_admission', '数据入库准入检查（strict，缺项阻断门禁）', True),
    # 2026-12-08：外部依赖数据契约（停复牌 / 行业 PIT / 指数成分区间）此前只在
    # 手工 CLI 里可查，日更不感知；接成非致命步后缺失/partial 每日可见。
    ('extended_contracts', '外部依赖契约巡检（非致命，缺项只告警）', False),
    # 2026-11-30：数据资产报告的事实部分改为自动快照，按交易日刷新一次即可；
    # 只读 data/、只写 docs/，失败只记 warning、不改退出码。
    ('data_snapshot', '数据资产快照（docs 机读表，每交易日一次）', False),
    # 2026-12-17：数据地图 / 文件地图刷新（只写 docs/，内容未变不重写）。让新会话
    # 不必逐个打开 manifest 摸底；漂移由 `tools/build_data_map.py --check` 兜底。
    ('datamap', '数据地图 / 文件地图刷新（docs，非致命）', False),
    ('version', '数据版本记录', False),
    # 2026-12-22：UI「涨跌幅榜 / 成交额榜 / 自选」冷启动要扫 5,926 个个股分片（实测
    # 13.6~17.1 s，整页 23~30 s）。此处按当日最终数据生成「排行榜快照」（约 5.6k 行
    # 小 parquet，页面读它 ≈5 ms），落在 work/cache（不入库、不写 data/，故不受
    # 「备份在所有 data/ 写入之后」约束）。必须在 version 之后——快照失效判据含
    # meta/data_version.json 与 daily_index/stock_basic/valuation_daily 的 size+mtime，
    # 生成在 version 之前会让签名与落盘版本错位、页面首次加载又重建一次。
    ('ui_rank_snapshot', '排行榜快照（涨跌幅榜/成交额榜/自选，非致命）', False),
    # 两仓一致性对账：备份同步之后逐文件比 SHA256，落后/缺失只告警不改退出码；
    # 放在 dataset_health 之前，使告警并入同一份体检 warning 汇总。
    ('backup_consistency', '两仓一致性对账（落后/缺失告警，非致命）', False),
    # 数据集体检会重写 artifacts/dataset_health/**，而 artifacts 属于不可重建资产备份
    # 范围；必须先于备份，否则同日门禁必然报「源与备份不一致，需重跑备份」
    # （2026-12-10 02 gate rc=1 的根因）。
    ('dataset_health', '数据集体检（一页摘要入日更日志）', True),
    # 备份必须在所有写 data/ 与 artifacts/ 的步骤之后（含 dataset_health）。
    ('backup', '不可重建资产备份', True),
    # 2026-12-20：data/local_store、reports、_backup/snapshots 在备份仓是 .gitignore 的
    # 磁盘镜像，只靠人工 --sync 维持；12-19 重建大量分片后没跟着跑，备份侧落后 75 个
    # 文件、几十单只报一句就过去了。本步紧跟备份、用一次遍历补齐并复算：镜像范围
    # 缺失/落后当场 copy2，补齐后仍不一致或 git 跟踪文件有差异才告警；非致命，
    # 只写备份仓、不写 data/，故不破坏「备份在所有数据写入之后」的顺序约束。
    ('mirror_sync', '数据镜像同步与对账（镜像补齐，git 差异告警，非致命）', False),
    # 门禁校验备份 manifest，必须在备份之后。
    ('gate', '每日数据门禁', True),
    # 2026-12-24：gate 在整仓备份之后才写 artifacts/data_gate/gate_<日>.json，
    # 导致该产物永远比备份新（次日门禁/对账报「源与备份不一致」）。这里紧跟 gate
    # 按备份资产清单口径补备该目录并更新 manifest：只写备份目录、不写 data/，
    # 失败只告警，不改变 gate 自身的判定与退出码（故非致命）。
    ('backup_gate_artifacts', '门禁产物补备（artifacts/data_gate，非致命）', False),
    # 2026-12-18：L8 订单三方对账状态此前只在手工 CLI 可查，日更不感知。
    # ``--status`` 的 awaiting_settlement 已改为按未完成计非 0；本步非致命，
    # 状态与退出码写进收尾汇总（state['live_reconcile']），不阻断日更。
    ('live_reconcile', 'L8 订单三方对账状态（非致命）', False),
    # verdict 统一门禁：schema 与 RD-11 判据，只读 docs/evidence，非致命。
    ('verdict_gate', 'verdict 统一门禁（schema + RD-11，非致命）', False),
    # 2026-12-19：核心表级硬不变量（tools/table_invariants.py）。只读 data/，
    # 每条不变量一次扫描判定；分母为 0 记 unknown 不算 pass，任一 fail 即按
    # 致命步非零退出，让下一次数据错误在日更时就被拦下。放在只读收尾闸门段。
    ('table_invariants', '表级硬不变量守卫（核心表，fail 即非零退出）', True),
    # 2026-12-22：两道数值门禁（用户要求「对数值负责，而不是跑完不报错就绿」）。
    # 由来：st_intervals 25 条倒置区间、execution_ladder 失败率恒 0.0、rebalances
    # 口径放大 71 倍，日更全程绿灯。两道闸门都只读 data/：双跑在临时目录重算
    # 核心表并与正式产物做规范化行内容哈希比对，对账把表与写入期登记（manifest
    # rows）及上游覆盖索引（meta/daily_index.parquet）逐项核对；任一表不一致即非零
    # 退出，不设 warn-only 分支。放在只读收尾闸门段，紧跟表级不变量。
    # 覆盖范围（2026-12-22 扩到其余核心表，判据与 range 见 config/daily_audit_gates.json）：
    #   双跑 st_intervals / limit_daily（最近 20 个交易日）/ quotes_daily（个股日线行情，
    #        最近 20 个交易日、全标的、按 (ts_code, date) 聚合比对）/ stock_dividend
    #        （官方 derive_total_dividend 派生链）；
    #   对账 limit_daily / suspension_daily / st_intervals / stock_dividend /
    #        etf_share_daily（指数/ETF 份额无本地可重算源，用对账代替伪造双跑）。
    # 实测耗时（2026-12-22）：双跑 4 表合计 ≈ 60s（quotes_daily 29.6s 为大头），
    # 对账 5 表合计 ≈ 5.2s。
    ('double_run', '双跑门禁（核心表隔离重算逐行比对，不一致即非零退出）', True),
    ('reconcile', '数值对账（表 vs manifest/上游覆盖索引，差异即非零退出）', True),
    # 账本告警步骤：当日 git commit 数 − 台账 done 行数 ≠ 0 即报错，但只记告警、
    # 不改日更退出码（账本明细 logs/task_ledger.csv 不入库，缺记不应阻断数据入库）。
    ('ledger_gate', '账本缺口门禁（缺口告警，非致命）', False),
    # 跨文档待办扫描：只读 docs/ 与代码 TODO，与 docs/待办台账.md 比对，只报增量。
    ('todo_scan', '跨文档待办扫描（只报增量，非致命）', False),
    # 交易日历剩余覆盖告警：官方未来日历到期后日更会全年走维护档（不报错但静默降级），
    # 剩余不足阈值即按 A 类告警；与 ledger_gate 同走非致命 warning 通道。
    ('calendar_coverage', '交易日历剩余覆盖（不足告警，非致命）', False),
    # 交易所年度休市公告探测（TD-A-11）：官方公布下一年度安排后只做标记 + 告警 +
    # 提示人工确认替换 provisional 日历，不自动抓取公告内容；失败同走 warning 通道。
    ('exchange_holiday_probe', '交易所年度休市公告探测（周频，非致命）', False),
)


#: 非致命步骤里「命中即待人工查看」的告警步：状态记 warning 而非 failed。
#: ``todo_scan`` 命中疑似 A 类是可读的待办增量，不是流程故障（2026-12-13 归位）。
#: ``mirror_sync`` 的去噪由工具侧分档完成：非压实日的派生物跳过记 ``deferred`` 并返回
#: ok，只有原始件/git 差异与压实日失败才进 warning 通道（2026-12-29 D 方案）。
WARNING_STEP_KEYS = frozenset({'ledger_gate', 'backup_consistency', 'mirror_sync',
                               'exchange_holiday_probe', 'todo_scan',
                               'live_reconcile', 'backup_gate_artifacts',
                               'market_probe'})
#: 行情族两步：仅「末日落后目标（源端晚发布）」记 ``source_lag``，其余失败仍是真故障。
SOURCE_LAG_STEP_KEYS = frozenset({'build', 'fund_quote'})
#: 读行情末日的下游步骤：``source_lag`` 时它们的失败只算 amber，并注明基于 T-1 行情。
STALE_DOWNSTREAM_KEYS = frozenset({'breadth', 'breadth_ma', 'state_vector',
                                   'valuation', 'factor_panel'})
#: 就绪预检未通过时额外按「基于 T-1 行情」记 amber 的读行情下游（补上涨跌停与停复牌）；
#: 只在预检开关开启且确实跳过 TDX 步骤时生效，不改变默认 source_lag 分类。
PREFLIGHT_STALE_DOWNSTREAM_KEYS = frozenset({'limit_daily', 'suspension'})

#: 可并行的「中段只读池」：manifest 回写完成之后、backup 之前的一段。
#: 收录判据：只读 data/ 或只写各自独占的侧车（``meta/clean``、``docs/``），两两不共享
#: 写目标，故可并发。刻意排除五类：
#: 1. ``version`` / ``ui_rank_snapshot``——后者判据读 ``meta/data_version.json``，必须排在
#:    version 之后（串行绑定），并行会读到旧签名、页面首次加载再重建一次；
#: 2. ``backup_consistency``——它比对 data/ 与备份仓，必须看到池内 ``clean_set`` 落盘后
#:    的最终状态，否则同一份数据会随机报「备份侧缺失」；
#: 3. ``dataset_health``——它在 ``backup_consistency`` 之后单步成段（同类只读闸门但位置
#:    不连续），本就不进池；写 artifacts/ 的判据也不该与数据写入步重叠；
#: 4. ``backup`` 及其后的汇合点——备份/镜像/门禁的先后是硬约束，永不入池；
#: 5. 全部联网步——单连接串行，只与本地段整体错峰，绝不并发。
MID_READONLY_POOL = frozenset({
    'clean_set', 'freshness', 'd7_history', 'dataset_admission',
    'extended_contracts', 'data_snapshot', 'datamap',
})

#: 可并行的「尾段只读池」：gate 与门禁产物补备之后的只读收尾闸门，全部只读 data/
#: （``double_run`` 只写隔离临时目录），零写冲突。
TAIL_READONLY_POOL = frozenset({
    'live_reconcile', 'verdict_gate', 'table_invariants', 'double_run',
    'reconcile', 'ledger_gate', 'todo_scan', 'calendar_coverage',
    'exchange_holiday_probe',
})

#: 步骤 → 是否属并行池（其余一律串行，与历史逐字一致）。
STEP_PARALLEL_POOLS = MID_READONLY_POOL | TAIL_READONLY_POOL

#: 池内「IO 重」步骤：彼此互斥（同一时刻只跑一个），但仍与轻 IO 步并发。
#: 依据 2026-12-28 实测（同一 13 步集、jobs=4，池内耗时 / 独占耗时）：
#: ``clean_set`` 112.4 / 62.0 s、``datamap`` 68.8 / 21.3 s、``double_run`` 71.8 / 50.5 s——
#: 同段多个全盘扫描并发时互把对方拖慢 1.4~3.2 倍，而段耗时由最长的那个决定，并发
#: 收益被互相拖慢吃掉。故只把这三个重步串起来，轻 IO 步照旧并行、与它们错峰重叠。
#: 2026-12-28 补入同日实测的同类 IO 争抢步：``freshness``（47 表新鲜度扫描，复跑放大
#: 2.5×）与 ``manifest``（全量 walk + 10k+ 侧车回写，与 clean_set/datamap 读写同一批
#: 文件，重叠会把 268 s 拖到 400 s 级）。``manifest`` 当前是串行步（不在任何并行池
#: 内），登记在此是防日后入池时与重步重叠；轻 IO 步仍可与它们错峰并发。
HEAVY_IO_STEPS = frozenset({'clean_set', 'datamap', 'double_run', 'freshness', 'manifest'})

#: 组目录 manifest 的写者步骤 → 加进程间互斥的共享文件（相对 store 根）。
#: 这些写者是「读-改-写」同一份目录 manifest，并行段一旦纳入其中任一步骤，
#: 无锁就会互相整段覆盖；锁在步骤外圈整段持有，与写者在子进程内何时落盘无关。
STEP_SHARED_MANIFEST_LOCKS: dict[str, tuple[str, ...]] = {
    'breadth': ('meta/breadth/manifest.json',),
    'breadth_ma': ('meta/breadth/manifest.json',),
    'state_vector': ('meta/breadth/manifest.json',),
    'pool': ('meta/multi_asset/manifest.json',),
    'etf_share': ('meta/multi_asset/manifest.json',),
    'futures': ('meta/multi_asset/manifest.json',),
    'etf_fee_monthly': ('meta/multi_asset/manifest.json',),
    'macro': ('meta/macro/manifest.json',),
    'treasury_10y_weekly': ('meta/macro/manifest.json',),
    'credit_curve_weekly': ('meta/macro/manifest.json',),
    'cn_bond_weekly': ('meta/macro/manifest.json',),
    'index_valuation': ('meta/index_valuation/manifest.json',),
    'fundflow_valuation': ('meta/index_valuation/manifest.json',),
    'calendar_monthly': ('meta/trading_calendar/manifest.json',),
    'session_ledger_monthly': ('meta/trading_calendar/manifest.json',),
    'code_table': ('meta/manifest.json',),
    'new_share_weekly': ('meta/manifest.json',),
}

#: 步骤 → 缺件即不执行的可选 SDK（模块名）。只登记真正必需且当前会被吞掉的依赖：
#: 这些步把子进程/子模块的 ImportError 收敛成空数据或跳过，等于静默少跑。
#: 依据：``tools/fetch_futures_daily.py``（模块级 import tushare）、
#: ``tools/fetch_margin_detail.py``、``tools/refresh_etf_share_daily.py``、
#: ``tools/build_new_share.py``（tushare）、``tools/build_credit_yield_curve.py``（akshare）。
STEP_REQUIRED_MODULES: dict[str, tuple[str, ...]] = {
    'futures': ('tushare',),
    'margin': ('tushare',),
    'etf_share': ('tushare',),
    'new_share_weekly': ('tushare',),
    'credit_curve_weekly': ('akshare',),
}
