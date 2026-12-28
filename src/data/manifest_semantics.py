"""manifest 语义键的单一文本源。

生产者脚本在写 manifest 前调用 :func:`apply_semantics`，把各键合并进即将落盘的 dict，
保证重跑重建 manifest 时语义不丢失。每个键的取值都是对 ``docs/数据权威路径清单.md``
登记行的引用；对该清单一律按「节名 + 条目名」引用，不写行号（清单会持续增行），
代码写入点才用行号。
"""

SEMANTICS: dict[str, dict[str, str]] = {
    "factors/factor_panel.manifest.json": {
        "authority": "factors/factor_panel.parquet 是因子面板唯一正式路径（契约 key=factor_panel，见 src/data/dataset_contracts.py 的 CONTRACTS）；本表与 meta/financials/valuation_daily.parquet 同源派生，不能互相当独立第二来源。",
        "dataset": "factors/factor_panel.parquet：日频因子面板宽表，一行 = 一个 (ts_code, signal_date)；估值类 ep/bp/dy、质量类 accruals/gross_margin、行业 industry_l1 与分位示例列 ep_ind_pct，逐文件 rows / cols / sha256 实测回写。",
        "source": "由 tools/factor_panel.py 产出：全量走 _write_full → 契约 write_dataset；日更 _upsert_day 按 signal_date 分区 upsert 后回写本 sidecar。输入 valuation_daily / income / balance / cashflow / industry_pit_sw / stock_shares，见 sources 段。",
        "semantics": "一行 = 一个 (ts_code, signal_date) 的因子截面；财务字段按 ann_date PIT 对齐、估值按 trade_date；ep_ind_pct 只是行业 L1 内分位示例列，不是中性化因子（见 neutralization 段）。"
    },
    "factors/rebuild/manifest.json": {
        "authority": "本文件是因子分块重建断点的唯一记录；docs/数据权威路径清单.md「非数据资产」节（factors/rebuild/ 行）登记其为操作产物，不是可对拍数据集。",
        "dataset": "factors/rebuild/manifest.json：因子分块重建断点记录，字段 codes_hash / chunk_size / completed_parts / total_parts / status / updated_at；不承载任何观测值。",
        "source": "由 src/data/local_store/factor_rebuild.py 写出并读取（_load_manifest / _write_manifest / _inspect_resume_state），入口 python -m src.data.local_store rebuild-factors。",
        "semantics": "过程记录不是观测事实：重跑或续跑按当时状态覆盖，没有「某年某月的正确值」可对拍；它只能用来判断哪几块已跑完，不能当因子数据或覆盖结论引用。"
    },
    "meta/limit/manifest.json": {
        "authority": "契约 key=limit（src/data/dataset_contracts.py）规定涨跌停族的唯一路径约定与列契约；本文件是目录级汇总，不承载行情。",
        "dataset": "涨跌停族目录级汇总：日表 meta/limit/daily/** 的分区清单、总行数与日期边界；逐分区明细在 meta/limit/daily/manifest.json。",
        "source": "由 tools/build_partition_manifest.py 按契约逐分区实测（文件 → rows / start / end / bytes），并同时写 dir 与裸文件名两条，保证消费方可解析。",
        "semantics": "本文件只描述覆盖（哪些分区、多少行、日期边界），不含任何涨跌停判定值；判定口径见 meta/limit/daily 的 manifest 与契约列定义。"
    },
    "meta/limit/daily/manifest.json": {
        "authority": "契约 key=limit_daily（src/data/dataset_contracts.py）规定唯一路径 pattern 与列契约；本目录是该契约的正式层。",
        "dataset": "涨跌停日表：一行 = 一个 (ts_code, trade_date) 的涨跌停触达状态，含 touch / close / one_word 三类口径，limit_pct 为当日涨跌幅限制值；按月分区。",
        "source": "由 tools/build_partition_manifest.py 按契约逐分区实测生成（rows / start / end / bytes，dir + 裸文件名）。",
        "semantics": "一行 = 一个标的在一个交易日的涨跌停状态；三类口径互不等价（touch 只看盘中触及、close 看收盘是否封板、one_word 看一字板），引用时须写明用的是哪一类。"
    },
    "meta/margin_detail/manifest.json": {
        "authority": "契约 key=margin_detail（src/data/dataset_contracts.py）规定唯一路径 pattern 与列契约；本目录是该契约的正式层。",
        "dataset": "两融明细：一行 = 一个 (ts_code, trade_date) 的融资融券余额与买入额；按月分区，目录级汇总见 files 段。",
        "source": "由 tools/build_partition_manifest.py 按契约逐分区实测生成（rows / start / end / bytes，dir + 裸文件名）。",
        "semantics": "一行 = 一个标的在一个交易日的两融数据；空表月份表示源端无数据，不等价于全市场零余额，不得按 0 参与统计。"
    },
    "meta/st/daily/manifest.json": {
        "authority": "契约 key=st_daily（src/data/dataset_contracts.py）规定唯一路径 pattern 与列契约；本目录是该契约的正式层，ST 区间由 meta/st/st_intervals.parquet 承担。",
        "dataset": "ST 日状态：一行 = 一个 (ts_code, trade_date) 当日是否 ST；按月分区，目录级汇总见 files 段。",
        "source": "由 tools/build_partition_manifest.py 按契约逐分区实测生成（rows / start / end / bytes，dir + 裸文件名）。",
        "semantics": "一行 = 一个标的在一个交易日的 ST 布尔状态；status 只表达当日是否 ST，不带区间语义，区间口径必须查 meta/st/st_intervals.parquet。"
    },
    "meta/trading_calendar/manifest.json": {
        "authority": "清单「权威路径」节两条：『交易日 session 台账』（session_ledger.parquet）、『交易日历覆盖声明』（coverage.json）；「已废弃路径」节一条：official_future.parquet（只退役 2026-11-12 旧件，路径现由生成器重建）：三件各自唯一，不得用工作日近似替代官方日历。",
        "dataset": "交易日历目录：session_ledger.parquet（一行 = 一个交易日的 session / closed 判定与证据）、coverage.json（官方接口覆盖声明）、official_future.parquet（严格晚于本地边界的官方未来交易日）。",
        "source": "session 台账与 official_future 由 src/data/trading_calendar.py 与 tools/build_trading_calendar.py 维护；本 manifest 无代码写点，人工维护。",
        "semantics": "一行 = 一个交易日的 session 判定（session / closed）与证据；official_future 只含官方日历给出的未来交易日，缺段不得用工作日近似或插值补造。"
    },
    "meta/new_share.manifest.json": {
        "semantics": "一行 = 一只证券的发行记录；ipo_date 是上网发行日、issue_date 是上市日，二者不可互相替代；price=0 的行按 price_is_zero 标出、原样保留，不猜值。"
    },
    "factors/manifest.json": {
        "authority": "各表在 docs/数据权威路径清单.md 各有唯一正式路径登记行：个股复权因子 L74、基金复权因子 L75、个股换手率 L76、基金分红事件 L77、基金份额折算与分拆 L78、个股分红 L37；本文件只是这些正式表的目录级记账，不替代其中任何一张。",
        "source": "由 src/data/factors_manifest.py 生成：MANIFEST_NAME 常量 L34、_SUB_MANIFESTS L54、写点 write_text_atomic L213-L214（目标路径 L209）；逐文件 rows / cols / codes / 日期区间与上游 quotes 及 meta/factors/stock_shares 的 mtime 全部读磁盘实测、不推算（模块 docstring L3-L9）。六张表的字段说明见同目录 meta.json 与 fund_meta.json。",
        "source_semantics": "fund_adj_factor 的历史段与新增段同为价格隐含（步长取自交易所除权参考价，等价于「因子步长 = 上一收盘 / 除权参考价」）；事件隐含（akshare 分红金额、份额拆分比例）只作旁证，不参与因子构造——分级子份额的拆分比例与交易所除权参考价既不同日也不同幅，2026-11-13 已实测 225 个跳变日「比例口径与参考价口径相反」，故 150xxx / 502xxx 一律按参考价口径。2026-11-13 补 11-10 / 11-11 尾部 4,456 行采用只追加：历史行逐值未动（改动行数 0），新增行步长恒 1.0（缺口内无除权事件）；缺口内有现金分红除权日的 6 只（159118.SZ / 159545.SZ / 515450.SH / 520810.SH / 560020.SH / 560070.SH）整只挂起、未追加，待补独立除权参考价后再补。"
    },
    "meta/anomalies/manifest.json": {
        "authority": "清单 L70（隔离行清单是唯一运行期隔离清单，命中即从因子与回测样本剔除，禁止调用点临时写死名单）、L91（占位行情代码清单）；本目录 CSV 台账是这两份正式清单的明细，不自立权威。",
        "dataset": "本目录承载两类运行期异常台账：隔离行清单 quarantine_rows.parquet（一行 = 一个被隔离的 (标的, 交易日)，判据与来源逐行记录）与占位行情代码清单 placeholder_quote_codes.csv，以及 fund_fake_bar_bars.csv 等明细台账；逐文件 rows / sha256 见 files 段。",
        "source": "隔离行由 tools/repair_quote_anomalies.py 产出（隔离表路径 L266、写调用 _write_atomic L270；判据 docstring L41-L50：源端 volume 与 amount 全为 null 的坏行移出正式行情）；占位行情代码清单的读侧常量在 src/data/quality/quarantine.py:29-30（QUARANTINE_FILE / PLACEHOLDER_FILE）；本 manifest 无代码写点，人工维护。",
        "semantics": "隔离行只从因子与回测样本中剔除，不修改行情原值（清单 L70 原文）；禁止在调用点临时写死代码名单。清单与明细台账是同一判据的不同视图，明细不得反过来当数据源。"
    },
    "meta/breadth/manifest.json": {
        "authority": "清单 L28（市场宽度由本地 quotes/stock 逐日计算，MySQL market_breadth 只是旁路导出）、L29（breadth_ma_daily 与 breadth_daily 语义不同，不得互相替代）。",
        "dataset": "两张语义不同的日频表：breadth_daily（涨跌家数、涨停跌停家数、新高新低）与 breadth_ma_daily（站上 MA20 / MA60 / MA120 的标的占比）；逐文件 rows / cols / sha256 见 files。",
        "source": "breadth_daily 由 src/data/services/breadth_service.py 的 refresh 写出（写调用 _write_parquet_atomic L353；口径 docstring L5-L14：成交额 > 0 且 pre_close 非空、涨跌停按 round_half_up(pre_close × (1 ± limit_pct), 2)、新股首日不计入）；breadth_ma_daily 由 tools/build_breadth_ma.py 产出（manifest_path L120-121，均线口径见 docstring L19 起）。"
    },
    "meta/financials/manifest.json": {
        "authority": "清单 L38（财报到 PIT 是唯一带 ann_date 可见性 API 的事实表，meta/financials_pit/ 是原始采集副本、无消费者）、L27（财报公告日映射单表是唯一公告日映射载体）、L26（valuation_daily 为日频估值唯一落盘表）。",
        "source": "三张事实表 income / balance / cashflow 由 src/data/financials/store.py 承担 PIT 可见性（latest_announced_as_of L316、latest_announced_panel L340，读路径 L117-125）；2010-03-31 起走东财批量接口、1990–2009 由新浪 CompanyFinanceService.getFinanceReport2022 补齐，source 列逐行标记（清单 L38）。公告日映射单表由 collector.py:258 fetch_ann_date_map 与 store.py:185-222 维护（清单 L27）；本 manifest 无代码写点，人工维护。"
    },
    "meta/fund_basic.manifest.json": {
        "authority": "清单 L22：唯一本地正式表；MySQL fund_basic 只作合并式补空来源，禁止整表覆盖。",
        "dataset": "一只基金 / ETF 一行：代码、名称、管理人、基金类型、状态等基础字段；manifest 记录行数、列数、SHA256 与合并式导出的补空与冲突统计，逐文件明细见 files。",
        "source": "由 src/data/services/local_first_basic.py 的 export_fund_basic 导出：FUND_MANIFEST 常量 L34、FUND_PATH / FUND_MANIFEST 绑定 L84、合并式写入与差异登记在导出段 L300-360；模块 docstring L3-L11 规定只补本地空值、冲突保留本地并登记差异到 _staging/local_first_<日期>/。",
        "semantics": "一行 = 一只基金 / ETF；本表是合并式导出的结果而不是库的快照，因此同一列可同时含库值与本地取证值——冲突时保留本地并留差异登记，禁止整表覆盖（清单 L22 原文）。"
    },
    "meta/fund_corporate_actions_2019plus.manifest.json": {
        "authority": "清单 L33：判据为本地复权因子实际调整日；旧 tushare pre_close 口径已废弃（2020-02-26 凭空多 43 条）；用途边界为事件查询与留证表，不是除权完备性清单。",
        "dataset": "场内基金除权事件表（164 只 / 299 行 / 2019-09-18~2025-03-19）：一行 = 一次复权因子实际调整事件，列出 ts_code、date、basis 与前后因子；逐文件 rows / sha256 见 files。",
        "source": "由 tools/build_fund_corporate_actions.py 产出：MANIFEST_NAME L83、manifest_path 与写入 L265-L302；判据为本地 fund_adj_factor.hfq_factor 的相对跳变 |rel| ≥ 1e-4（docstring L5-L12），不是 tushare pre_close；重跑幂等 299 行（L25 的 --no-write 复现口径）。"
    },
    "meta/index_basic.manifest.json": {
        "authority": "清单 L23：唯一本地正式表（1,335 行）；base_point 全空属已知事实，不得填 0 或推算；若库中将来出现该列值，导出报错要求显式决策列类型，不自动改写。",
        "dataset": "一只指数一行（1,335 行）：代码、名称、交易所、发布日、base_point 等；逐文件 rows / cols / sha256 见 files。",
        "source": "日常由 src/data/services/local_first_basic.py 的 sync_index_basic_local 维护：读本地 TDX 指数码表与本地快照，只补新增代码，默认不连 MySQL；--write-mysql 时仍走 export_index_basic 合并式导出（INDEX_PATH / INDEX_MANIFEST 绑定 L89、合并式写入与差异登记同导出段，落库后自动调用，清单 L23）。",
        "semantics": "一行 = 一只指数；合并式导出只补本地空值，base_point 全空是库侧同样为空的已知事实，不得填 0 或按其它指数推算（清单 L23 原文）；库中若出现该列值，导出会报错要求显式决策列类型。"
    },
    "meta/index_members/manifest.json": {
        "authority": "清单 L57（指数成分月度权重面板是成分进出差分的唯一上游来源，成分区间只能由该面板推出）、L24（成分区间表为正式表，out_date 有真值、带 in_date_known 左删失标记；旧 index_membership 表已废弃）。"
    },
    "meta/industry_pit/manifest.json": {
        "semantics": "本目录三张表口径不同、互不替代：industry_pit_sw.parquet 是申万 PIT 正式表（清单 L59，按 in_date / out_date 组织，申万与通达信行业不得混用）；industry_pit.parquet 是通达信近 6 日快照视图（清单 L60，非正式 PIT，禁止 as-of 早于 2026-11-03 回溯）；industry_change_pit.parquet 是变更事件与增量断点表（清单 L61，是事件流不是分类事实表）。三表均由 src/data/industry_pit.py 写出（manifest_path L88、produced_by L456）。"
    },
    "meta/macro/cn_bond_index.manifest.json": {
        "authority": "清单 L47：唯一债券原生指数表（3 指数 × 6,215 日）；一律取财富指数「总值」段，净价与全价不得替代。"
    },
    "meta/macro/cn_credit_yield_curve.manifest.json": {
        "authority": "清单 L49：唯一信用曲线长表（7 个期限）；AA 与 AA+ 未采，不得用其它期限或评级代填。"
    },
    "meta/macro/cn_treasury_yield_curve.manifest.json": {
        "authority": "清单 L48：唯一多期限曲线长表；与单期 10Y 表语义不同、互不替代（10Y 重叠 5,175 日最大差 0.000000pp）；2Y/4Y/15Y/20Y/50Y 不得插值。"
    },
    "meta/macro/manifest.json": {
        "authority": "本目录各表在清单分别登记：10 年期国债收益率 L31、沪深两融日频汇总 L32、债券指数 L47、国债曲线 L48、信用曲线 L49；本文件是目录级汇总说明，不替代其中任何一张。",
        "dataset": "宏观目录聚合，逐表语义在 files 段区分：10 年期国债到期收益率（清单 L31）、沪深两融日频汇总（L32）、债券指数（L47）、国债收益率曲线（L48）、信用债收益率曲线（L49）。",
        "source": "cn_treasury_yield_10y 走 tools/build_state_vector.py 的上游采集链，数据源分段为 chinabond:bond_china_yield 与 eastmoney:bond_zh_us_rate（清单 L31）；cn_market_margin_daily 由 stock_margin_sse / macro_china_market_margin_sz / stock_margin_szse 回填并以 source 列逐行标记（清单 L32）；债券指数与国债曲线由 tools/build_cn_bond_tables.py 产出（写点 L145-146、两份 manifest L182-185），信用曲线由 tools/build_credit_yield_curve.py 产出（原 _staging/gap_close_20261111/build_credit_curve.py 已收拢），采集入口 tools/fetch_cn_bond_data.py（INDEX_CATEGORIES L46、YIELD_YEARS L49、THROTTLE L54，增量参数 --since）。本文件无代码写点，人工维护。"
    },
    "meta/multi_asset/etf_fee.manifest.json": {
        "authority": "清单 L36：唯一逐只 ETF 费率表；core 153 只三方核对一致、502 只一致加 16 只单源；销售服务费仅 159003.SZ 有值，不填 0。",
        "dataset": "逐只 ETF 费率表（518 行 = etf_pool in_scope 全量）：管理费、托管费、销售服务费与历史分段；可读副本 etf_fee.csv、缺口清单 etf_fee_gaps.csv、统计 etf_fee_summary.json 同目录。",
        "semantics": "一行 = 一只 ETF 的当前费率加历史分段（segments）；销售服务费缺失记 null，不填 0（docstring L10）；费率按逐版产品资料概要解析，parse_tag 记解析口径版本。由 tools/fetch_etf_fee.py 产出（staging manifest 写点 L583-584）。"
    },
    "meta/multi_asset/futures_manifest.json": {
        "authority": "清单 L43：唯一分合约日线层（997 文件 / 153,176 行）；字段为交易所口径含 settle 与 oi，新浪主力连续不得替代。",
        "semantics": "本 manifest 描述单合约层 quotes/futures/{cffex,shfe,ine}/<ts_code>.parquet：一行 = 一个合约的一个交易日，字段为交易所口径（含 settle 与 oi）；与 futures_continuous.parquet（清单 L44 连续口径）语义不同——前者是原始事实、后者是按换月规则派生的连续序列，不得互换。由 tools/build_futures_continuous.py 写出（说明 L24、写点 L352）。"
    },
    "meta/multi_asset/manifest.json": {
        "authority": "清单 L34：多资产 ETF 候选池为唯一正式表（795 行 = 518 in_scope + 277 out_of_scope，不含外部补数）；同目录另有期货主力连续 L44、换月事件 L45、合约清单 L46、ETF 费率 L36、单合约日线 L43，各自独立登记。",
        "dataset": "多资产 ETF 候选池：etf_pool.parquet（795 行 = 518 in_scope + 277 out_of_scope）、可读副本 etf_gap_detail.csv 与 etf_event_gaps.csv；逐文件 rows / sha256 见 files。",
        "source": "由 tools/build_multi_asset_etf_pool.py 产出（产物清单 docstring L5-L11、manifest dict L570、写入 L603）；输入为 fund_basic、quotes/fund、fund_adj_factor 与交易日历，不含外部补数（清单 L34）。"
    },
    "meta/pools/manifest.json": {
        "authority": "清单 L35：唯一 ETF 分层清单（tier=full 1,338 只 / std3y 677 只 / pool 138 只，共 2,153 行）；2026-11-12 由 etf_equity_pool_20261104.csv 正名，as_of 2026-11-04、built_at 2026-11-12。",
        "source": "由 tools/build_etf_equity_pool.py 重建（docstring L3-L35；输出文件名固定不带版本号，符合 DG-4；默认输出路径 L322-323、CSV 写入 _write_csv L346、--as-of 解析 L304-305、--check 逐列比对 L334-335）；输入为 meta/names.json、quotes/fund、fund_share_change、fund_dividend 与 meta/anomalies/fund_fake_bar_bars.csv（L23、L30）。本 manifest 无代码写点：docstring L35 声称写 manifest.json，但脚本内无对应实现，as_of / built_at / previous / regen 等字段由 2026-11-12 正名与重出时人工登记。"
    },
    "meta/st/raw/reviewed_conflicts.manifest.json": {
        "authority": "清单 L68：唯一不可再生人工裁定输入，运行期直接读取并合并进 st_intervals 与 st_coverage；丢失即口径丢失，故不进 _staging/、不得重建。",
        "dataset": "三张人工裁定输入：reviewed_conflicts.parquet（冲突取舍）、reviewed_coverage.parquet（覆盖窗口逐只结论）、reviewed_pending.parquet（证据不足结论）；逐文件 rows / sha256 见 files。",
        "source": "人工录入，无采集脚本；运行期由 src/data/st_history.py 读取：reviewed_conflicts_path L274-276、reviewed_pending_path L279-281、reviewed_coverage_path L284-286，合并点为 apply_reviewed_conflicts L953（调用 L1269）与 apply_reviewed_coverage L1077（调用 L1279）。",
        "semantics": "一行 = 一次人工裁定；reviewed_coverage 优先级最高，套用在快照合并与延伸之上（st_history.py:102）。三张表是固定输入而不是抓取产物：重跑 ST 构建不会重新生成它们，因此不得删除、不得迁进 _staging/（清单 L68）。"
    },
    "meta/st/supplement/manifest.json": {
        "authority": "清单 L67：唯一正式区间之外的人工补充层，合并顺序为补充层覆盖正式层；替换时整目录按 DG-11 移入 _backup/。",
        "dataset": "补充区间表 supplement_intervals.parquet 与补充覆盖表 supplement_coverage.parquet（2 个区间；覆盖行数逐次变化，以 files 段实测 rows 为准）；逐文件 rows / sha256 见 files。",
        "source": "由 src/data/st_name_history.py 写出：manifest 路径常量 L27、supplement_intervals_path L131-133、写点 L729-731（区间表 / 覆盖表 / unresolved.csv 原子写）、files 段记账 L750-754、manifest 写点 L759；读侧合并顺序在 src/data/st_history.py:912（读 supplement_intervals.parquet）。",
        "semantics": "一行 = 一个补充 ST 区间或一条补充覆盖结论；合并优先级为「补充层覆盖正式层」，用于承载正式层未覆盖但已取证的段（清单 L67）；替换时整目录按 DG-11 移入 _backup/。"
    },
    "meta/state/manifest.json": {
        "authority": "清单 L42：六维状态向量唯一日频特征表；估值位因无独立全 A PE 表故降级为 valuation_daily 反推；分位窗口 1,250 日满窗才给值。",
        "dataset": "state_vector_daily.parquet（8,825 行 / 25 列 / 1990-12-19~2026-11-09）：六维市场状态向量，一行 = 一个交易日。",
        "source": "由 tools/build_state_vector.py 产出（manifest_path L176-177；六维口径 docstring L7-L12；缩尾与降级口径写在 dimensions 段）；校验脚本 tools/verify_state_vector.py:41 读同一 manifest 做一致性核对。"
    },
    "meta/stock_basic.manifest.json": {
        "authority": "清单 L15：唯一交易所口径法定上市日；产出方 tools/build_stock_basic.py；重建与现有表合并式兜底，不整表覆盖。",
        "dataset": "stock_basic.parquet：一只证券一行，含 list_date / delist_date / name / exchange 等字段，保留退市股；逐文件 rows / cols / sha256 见 files。",
        "source": "由 tools/build_stock_basic.py 重建（docstring L3-L12 是逐列推导依据表；产出路径 L50；_manifest L735、_promote L787-802 写 promoted_at 与回退信息）；只用本地已验证资产推导（行情首末行、名称快照、公告与退市证据、通达信 .day），不以 MySQL 为准（DG-16 / DG-17）。",
        "semantics": "一行 = 一只证券的上市 / 退市事实；list_date 是交易所口径法定上市日，与 listing_intervals 的行情实测首行不等价（清单 L81）；重建与现有表合并式兜底：候选空值保留现有值、现有独有代码整行保留，不整表覆盖（清单 L15）。"
    },
    "meta/universe/layers/manifest.json": {
        "authority": "清单 L16-L21 逐层登记 L0~L5（L0 保留退市股、L1 上市满 120 交易日、L2 停牌取两表并集、L3 只认 st_intervals 区间版、L4 前 20 日成交额均值 ≥ 2,000 万、L5 取 universe_filter 默认准入）；六层逐级收窄，不得跨层替代。",
        "dataset": "L0~L5 六层布尔长表（l0_all_history ~ l5_pool）与 counts_by_year.csv；一行 = 一个 (date, ts_code) 在某层的成员布尔值（清单 L16-L21）。",
        "source": "由 tools/build_universe_layers.py 产出（层定义 docstring L7-L16、_manifest L381、写入 L601-603）；L5 准入规则取 src/data/universe_filter.py 的 UniverseFilterConfig 默认值（docstring L16；类定义 L148、阈值默认值 L155-L186），阈值与窗口写进 parameters。",
        "semantics": "六层是同一域逐级收窄而不是并列口径：L1 剔除次新（120 交易日）、L2 要求当日有成交且不在停牌并集、L3 只认 st_intervals 区间版并剔退市整理期、L4 前 20 日成交额均值 ≥ 2,000 万、L5 套板块准入；跨层替代会改变样本域（清单 L16-L21）。"
    },
    "quotes/index/sh/000922.SH.manifest.json": {
        "authority": "清单 L41：唯一 000922.SH 日线；baostock 主源，新浪至 2019-01-30 重叠 2,603 日、腾讯 4,439 日收盘价完全相等 0.0000；2005-01-04~2008-05-23 仅新浪单源，按两源核对要求未纳入。",
        "dataset": "000922.SH 日线（4,485 行 / 2008-05-26~2026-11-09）：一行 = 一个交易日的 OHLC、成交量、成交额与复权因子。",
        "source": "清单 L41 原文：baostock 主源，新浪至 2019-01-30 重叠 2,603 日、腾讯 4,439 日收盘价完全相等（最大差 0.0000）；2005-01-04~2008-05-23 仅新浪单源，按两源核对要求未纳入。",
        "semantics": "一行 = 一个交易日；起点 2008-05-26 是「两源核对通过」的边界，不是数据缺失——更早区间新浪有数据但无第二源可证（清单 L41）。"
    },
    "quotes/index/sh/000985.SH.manifest.json": {
        "authority": "清单 L40：唯一 000985.SH 日线（宽基基准候选）；价格东财主源 + 新浪腾讯交叉、3 个争议日取腾讯；成交额 27 个高换手日东财被截断为 1e12，改用中证指数公司官方日频 ×1e8 补齐并逐日记入 amount_fix。",
        "dataset": "000985.SH 日线（3,707 行 / 2011-08-02~2026-11-09）：一行 = 一个交易日的 OHLC、成交量、成交额与复权因子。",
        "source": "清单 L40 原文：价格东财主源 + 新浪腾讯交叉核对、3 个争议日取腾讯；成交额在 27 个高换手日被东财截断为 1e12，改用中证指数公司官方日频 ×1e8 补齐并逐日记入 amount_fix；2011-08-02 前为发布前回溯段，四个接口均无数据。写入链为 src/main.py 的指数日线补库标的池（清单 L23）。",
        "semantics": "一行 = 一个交易日；amount_fix 逐日记成交额的替换来源，不代表当日另有一套价格；价格争议日已按两源一致换成腾讯，未在价格上留混源标记（清单 L40）。"
    },
    "quotes/manifest.json": {
        "authority": "清单 L54（股票日线唯一层）、L55（场内基金日线）、L56（指数日线 1,335 文件与 index_basic 1,335 行逐一对应）；本文件只描述覆盖，不是数据本身。",
        "dataset": "quotes 目录覆盖声明：股票 / 场内基金 / 指数三类日线的文件数、行数与日期区间；声明 10,784 文件 / 25,912,277 行（清单 L54），逐目录明细见 files。",
        "source": "股票日线由 src/data/local_store/build.py 构建（清单 L54 称其为股票日线唯一构建入口）；场内基金与指数分别见清单 L55 / L56。本文件无代码写点，人工维护；实测 25,912,281 行与声明差 4 行，属陈旧登记（清单 L54 原文）。"
    },
    "meta/concept_members.manifest.json": {
        "dataset": "概念板块成分单时点快照表 meta/concept_members.parquet：一行 = 一个 (概念板块, 标的) 的快照成分，列见 schema；与地域成分 meta/region_members.parquet 同列同型、sector_type 区分。",
        "source": "由 tools/fetch_sector_members.py --scope concept 采集：新浪 q/view/newFLJK.php?param=class 清单 + Market_Center.getHQNodeData 分页（num<=100）为主通道，备用东财 datacenter RPT_F10_CORETHEME_BOARDTYPE（--source eastmoney，仅概念）；写 meta/concept_members.parquet 并回写本侧车，source 列记 sina_board。",
        "authority": "第三方聚合的单时点快照，不是交易所原始披露：四个通道实测均「只有当前成分、接口无日期参数、返回无快照字段」，故 in_date / out_date 只能从首次运行日起前向累积、历史区间永久缺失，历史回测不得引用本表（src/data/industry_pit_probe.py 只把它当概念成分快照做核对）。"
    },
    "meta/factors/stock_shares.manifest.json": {
        "source": "股本事实表由 src/data/local_store/share_capital.py 采集、tools/fetch_stock_shares.py 驱动：东财 stock_zh_a_gbjg_em（单位股）+ 巨潮 stock_share_change_cninfo（万股 ×10000 取整）交叉，自由流通股本取东财 F10 FREELIQCI_SHARES；本文件是 tools/daily_update.py::_step_stock_shares_weekly 写的心跳侧车，kind=freshness_heartbeat。",
        "authority": "数据本体是 meta/factors/stock_shares.parquet（唯一产物、单位股、按 effective_date 生效的区间事实，见 share_capital.py 模块结论）；本侧车不承载观测值，只表达「股本采集流程有没有跑过」——新鲜度按 max(parquet mtime, built_at) 判活，不代表稀疏事件的 effective_date 已前进。",
        "semantics": "本文件是采集心跳而不是数据登记：读它可以判采集是否停滞，不能据此判股本数据已更新到某日；股本数值、变更原因与自由流通填充一律查同目录 stock_shares.parquet 与其 .meta.json。"
    },
    "meta/index_valuation/index_valuation_daily.manifest.json": {
        "source": "由 tools/refresh_fundflow_valuation_daily.py 按交易日增量维护：源端 tushare index_dailybasic 逐日出全量，只补本地末日之后的新交易日、既有行不覆盖，写盘走 write_dataset（契约 key=index_valuation_daily，src/data/dataset_contracts.py）并同轮回写本侧车；日更入口 tools/daily_update.py::_step_fundflow_valuation（需 --allow-remote）。",
        "authority": "第三方聚合接口（tushare）转发的指数日估值指标，不是交易所原始披露文件；同一写入链同时维护个股资金流与北向资金两张表，三表各自独立侧车、互不替代。",
        "semantics": "一行 = 一个 (index_code, trade_date) 的 pe / pe_ttm / pb 与 source 标记；只追加不改既有行，某日缺行表示源端当日未发布，不得插值或按 0 补。"
    },
    "meta/moneyflow/stock_moneyflow_daily.manifest.json": {
        "source": "由 tools/refresh_fundflow_valuation_daily.py 按交易日增量维护：源端 tushare moneyflow 逐日出全量，只补本地末日之后的新交易日、既有行不覆盖，写盘走 write_dataset（契约 key=stock_moneyflow_daily）并同轮回写本侧车；日更入口 tools/daily_update.py::_step_fundflow_valuation（需 --allow-remote）。",
        "authority": "第三方聚合口径（tushare moneyflow 的按单笔金额分档买卖额），不是交易所逐笔原始披露；分档阈值由源端定义，与本地行情重算的资金流不等价，不得互相当第二来源。",
        "semantics": "一行 = 一个 (ts_code, trade_date) 的资金流分档金额与 source 标记；只追加不改既有行；分档买卖额是源端口径的派生量，不能当成交额或净流入真值直接与交易所披露对拍。"
    },
    "meta/multi_asset/etf_share_daily.manifest.json": {
        "source": "由 tools/refresh_etf_share_daily.py 维护（SOURCE='tushare.fund_share'）：按交易日只补本地末日之后的 ETF 份额新行、既有 (ts_code, trade_date) 不覆盖，补到的行先按 ETF 池代码集过滤，再走 write_dataset（契约 key=etf_share_daily）受控写入并同轮回写本侧车；日更入口 tools/daily_update.py::_step_etf_share（需 --allow-remote）。",
        "authority": "第三方聚合接口（tushare fund_share）转发的 ETF 份额，不是交易所或基金公司原始披露文件；本地无独立第二源自证，引用时按单源登记。",
        "semantics": "一行 = 一只 ETF 在一个交易日的份额 fd_share（份）与 source 标记；只追加不改既有行，源端当日未发布即 0 新增，不得把缺日当份额归零。"
    },
    "meta/northbound/northbound_daily.manifest.json": {
        "source": "由 tools/refresh_fundflow_valuation_daily.py 按交易日增量维护：源端 tushare moneyflow_hsgt 逐日出全量，只补本地末日之后的新交易日、既有行不覆盖，写盘走 write_dataset（契约 key=northbound_daily）并同轮回写本侧车；日更入口 tools/daily_update.py::_step_fundflow_valuation（需 --allow-remote）。",
        "authority": "第三方聚合接口（tushare moneyflow_hsgt）转发的沪深港通资金流，不是交易所原始披露文件；南向三列断点 2023-11-24 独立于北向 2024-08-19（src/data/dataset_contracts.py 契约注记），断点前后不得直接拼接比较。",
        "semantics": "一行 = 一个交易日的沪深港通净买入（ggt_ss / ggt_sz / hgt / sgt / north_money / south_money）与 source 标记；只追加不改既有行，源端断点后的空列按缺失保留、不插值。"
    },
    "signals/technical_wide/manifest.json": {
        "source": "由 src/data/signal_wide.py --apply 本地派生：因子值直接调用 src/quant/factor_lib/factors/technical.py 已登记的 11 个因子 builder（不改公式与参数），信号规则取 src/backtest/strategies/multi_resonance_timing_v3.py 的 trigger_type 原样映射为 5 个布尔列；输入只读 data/local_store 的本地行情，不联网。",
        "authority": "纯本地派生计算，无外部采集；role=auxiliary，不参与基础表合计，也不接入回测与择时 overlay。信号为规则原值（T 日收盘可知、不做 T+1 位移），只能当分析输入，不能当独立行情或成分事实引用。"
    }
}


def apply_semantics(manifest: dict, rel_path: str) -> dict:
    """把 ``rel_path`` 对应的语义键合并进 ``manifest``：已有非空值不覆盖，返回同一 dict。"""
    for key, text in SEMANTICS.get(rel_path, {}).items():
        if not manifest.get(key):
            manifest[key] = text
    return manifest
