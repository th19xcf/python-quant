---
description: 数据治理 DG-1~DG-42 判定、三层归属、候选隔离、原子替换、审计防误报与留证口径、审查维度矩阵与入库准入、外部规则变更登记；改正式数据、补数、重建派生表、替换正式文件、新表上线、写审计判据前必读
---
# 数据处理红线（按需）

本文件是数据治理的**判定层**：只写「必须做什么 / 不许做什么」，每条都能用「是 / 否」核对。怎么做（六阶段流程、每阶段证据清单）见技能 `.trae/skills/data-curation/SKILL.md`，本文件不复述步骤。历史实测反例、事故经过与数字基线见 `docs/数据治理判例与基线_2026-11-13.md`（下称「判例」，锚点为 §7.x），判定语义与迁出前等价，逐条对照见判例 §8.2。

## 与 00-core.md 的关系

本文只写增量判定，不复制既有规则。以下内容一律以所指向文件为准：

| 主题 | 见哪个文件哪一节 |
|---|---|
| 提交格式、commit message 无空行无 BOM、隔离索引 | `00-core.md`「提交纪律」；提交报告（默认一行 / 点名 5 块）、免确认流程与备份仓规范见 `git-backup.md` |
| 备份范围四类、增量同步命令、集合求差镜像 | `git-backup.md`「备份同步规则」 |
| 默认并行与写冲突边界、网络采集限流、超时催办、提交串行、验证不通过先停 | `task-scheduling.md`「任务调度与超时处理规则」 |
| 删除 `data/`、重写历史、清空备份、批量清理工作区 | `00-core.md`「数据与历史安全规则（红线）」 |
| 什么情况下必须停手（唯一五类例外） | `00-core.md`「决策授权规则（带建议即执行）」 |

本文与 `00-core.md` 出现冲突时，以 `00-core.md` 为准，并回头修本文，不允许两处并存不同说法。

## 一、唯一正式数据

- **DG-1** 每类语义只允许存在一个正式路径。新旧两套并存即判定为缺陷，不是「兼容期」。依据见判例 §7.13。
- **DG-2** 代码里只允许出现那一个正式路径，禁止「新路径不存在就回落旧路径」之类的兼容分支。依据：两套派生数据并行会让同一份回测在不同入口得出不同结论。
- **DG-3** 权威路径的唯一清单是 `docs/数据权威路径清单.md`。新增或迁移正式路径必须在该文档登记（语义 / 唯一正式路径 / 消费者 / 为什么是它），并把被取代的旧路径写进「已废弃路径」表；未登记即视为没有正式路径。不可重建资产另需进入 `CRITICAL_FILES` / `CRITICAL_DIRS`，派生数据另需写同目录 `manifest.json`。
- **DG-4** 正式路径不得带版本号；版本、口径哈希、上游 mtime、行数、只数写进同目录 `manifest.json`。依据与反例见判例 §7.1、§7.13。
- **DG-32** `data/local_store/` 只存放「运行时被消费、语义唯一」的正式数据；「需要备份」「怕丢」「暂时没处放」一律不得作为进入该层的理由。
  - 三层归属唯一：正式数据 → `data/local_store/`（配 `manifest.json` 并登记权威路径清单）；体积小且需长期可追溯的证据与小输入 → 进 Git（`docs/evidence/<主题>/`，随 `docs/**` 由 Git 跟踪与镜像，不另行登记权威路径清单）；可重算的中间产物与断点 → `_staging/<任务>_<日期>/`。
  - 入层三问，任一为否即不得入：① `src/` 或 `tools/` 中存在真实消费者；② 同语义不存在第二份；③ 丢了能说清重建路径，或本身不可重建且必须长期保留（不可重建且需长期保留的，另按 DG-3 登记 `CRITICAL_FILES` / `CRITICAL_DIRS`）。
  - 采集与构建的中间态不得落在 `data/local_store/` 正式目录内：财务采集分片、重建断点、临时研究面板一律走 `_staging/`。实测与反例见判例 §7.10。

## 二、候选隔离与原子替换

- **DG-5** 候选数据只能存在于 `_staging/<任务>_<日期>/`（仓库根，**不在** `data/` 之下；权威定义见 `src/data/staging.py`），不得写在正式文件同目录。
  - 依据：该根已在 `.gitignore` 中、不进入任何取数/回测/展示链路。旧路径 `data/local_store/_staging/` 已于 2026-11-10 整体迁至仓库根，原路径不再使用、也不要再往里写。续跑口径：可续跑任务的分块缓存落点必须**跨运行稳定**——代码内只留任务名、由 `staging_dir_for_store()` 运行时推导，不得带运行日或版本号；只有一次性产物才允许带日期。详见判例 §7.2。
- **DG-6** 禁止在正式目录留下 `*_candidate.parquet`、`*.new`、`*.bak` 这类过渡文件。依据：过渡文件会被下一次取数按通配命中，半成品直接进入正式结论。
- **DG-7** 断点文件按三条判定：同时满足「预计 ≥10 分钟」「跨运行续跑」「含外部采集」时，staging 内必须有可断点记录的进度文件（`progress.csv` / `progress.json` 或等价物）与失败清单（`failed.csv`），中断后必须从断点续跑，禁止从零重跑；断点须携带**输入集合哈希与批次标识**，缺任一项即视为失效、须重建。三条不全满足的任务可省这两份文件，但**改前备份与 SHA256 台账不得省**（DG-22）。
  - 说明：DG-8 已于 2026-11-10 随 staging 根迁出 `data/` 而**整条取消**；`data/` 恢复为真正一律不删（与「数据与历史安全规则（红线）」一致，无任何例外），本次任务候选目录的清理仍照做，但按 `_staging/` 归属处理，不再借用 `data/` 的例外条款。
- **DG-9** 覆盖正式文件必须走 `src/data/atomic_write.py` 的 `write_parquet_atomic` / `write_text_atomic`（临时文件 → fsync → `os.replace`），禁止直接 `write_parquet` 覆盖。依据：该模块文档写明「写一半失败时目标文件保持原样」。
- **DG-10** 不得把多个文件的替换当成一个事务。`os.replace` 只保证单文件原子；跨文件更新必须显式说明顺序、失败残留状态与回滚方式（见 `src/data/atomic_write.py` 第 9-11 行）。
- **DG-11** 派生数据替换前，必须把现有正式目录整体移到 `_backup/`，不得直接删除或用新内容就地覆盖。`_backup/` 位于**仓库根**（与 `_staging/` 同级），不在 `data/` 之下；`data/` 恢复为一律不删、无任何例外。
  - `data/` 下不再允许出现任何 `_backup`；写快照一律写仓库根 `_backup/`，并按原数据层分子目录，这是 DG-11 / DG-13 的路径口径。
- **DG-35** 基础表必须一次改完——常驻判定见 `00-core.md`「五、DG-35」，本节不复制其条文。

## 三、`_backup/` 边界与旧表退役

- **DG-12** `_backup/` 只承担回滚快照职责，禁止进入任何取数、缓存、回测、展示链路。依据与唯一例外见判例 §7.3。
- **DG-13** 被取代的旧表移入仓库根 `_backup/<语义>_<日期>/`（`data/local_store/` 层快照直接落 `_backup/<语义>_<日期>/`，`meta/` 层落 `_backup/meta/<语义>_<日期>/`）并从正式目录移除；是移动而不是删除，且必须给出移动前后 SHA256 一致证明。先例：`docs/数据权威路径清单.md` 的「已废弃路径」表逐条记录原路径、移入位置、SHA256 与废弃原因。
- **DG-14** 不得新增任何「默认读 `_backup`」的路径常量、配置项或 fallback。出现即为把快照当数据源。

## 四、外部库与本地推导

- **DG-15** MySQL 数据未经校验，不得作为「哪个值对」的标尺；它只能解释「差异从哪来」。
- **DG-16** 正式字段必须由已验证来源推导：本地行情首末行、名称快照、公告与退市证据、通达信 `.day`。推不出的字段宁可留空，并逐列写明依据，禁止从库里抄。
- **DG-17** 「以库为准修正本地」一律判定为违规，除非该库值已由独立第二源对拍通过并留下证据。反例见判例 §7.4。
- **DG-18** 两源冲突且无第三证据时，必须登记 unresolved 并保留本地存量，不得择一覆盖。
- **DG-19** 混源字段必须逐字段可追溯，禁止整行打一个来源标记掩盖混源。先例：`valuation_daily` 的 `source` 列采用 `pe=<来源>|pb=<来源>|dv=<来源>|mv=<来源>` 字段级语法。

## 五、完成与留证

- **DG-20** 声称完成时必须同时给出四项：行数守恒、逐值对拍（含「既有非空值改动数为 0」）、受影响文件 SHA256、抽样断言。缺任意一项即为未完成。
- **DG-21** 禁止用「基本一致」「应该没问题」「与预期相符」作为结论；结论必须带数字与可复现命令。依据见判例 §7.13。
- **DG-22** 改数据前必须 `copy2` 备份并记录新旧 SHA256；改完必须自证影响面：改了哪些文件、哪些行、哪些标的。
- **DG-23** 必须验证下游一致性：至少用一条真实读路径端到端跑通，证明新文件确实被读到；只验证文件本身不算通过。依据见判例 §7.5。
- **DG-30** 对拍与逐值校验必须比对消费方实际读取的字段，不得只比原始列。字段存在 `fill_null`、覆盖层、有效层派生时，先确认消费方读的是哪一层，再确定对拍对象。
  - 同一字段有「原始 + 修正」两层时，两层必须分别给出结论；只比原始列得出的差异，一律不得直接判定「哪边错」。反例见判例 §7.6。
- **DG-31** 写回正式数据的映射 / 更新操作必须有显式兜底分支：未命中任何分支时必须写回原值或直接报错，禁止用 `pl.coalesce([when/then...])` 这类无兜底表达式让未命中行默认变成 null。
  - 行数守恒、改动行数、逐值对拍这类断言，必须同时校验空值计数：改动前后各自的 null 数、未命中行是否被写成 null；禁止只用 `!=` / `==` 与 null 组合这类会静默为假的比较作为通过条件。
  - 断言必须能对「空值从 0 变成 N」这一情形失败，即断言本身要有自测或反例验证。反例见判例 §7.7。
  - 测试替身不得用 `**kwargs` / `**_` 吞掉多余关键字：取数或外部调用的假件必须显式声明形参，并对关键函数加签名契约用例，否则签名错位这类故障在测试里永远不可见。
- **DG-33** 绕过 `write_parquet_atomic` + `flush_meta` 的旁路改写（回滚 `copy2`、按行 prune、就地修数）落盘后，必须在同一轮把索引与 manifest 回写到位（该文件的 `rows` / `bytes` / `sha256` / `file_size`）；缺这一步即判该次修数未完成。依据与存量反例见判例 §7.8。
- **DG-34** 含运行时字段的表，SHA256 不能证明内容等价：manifest 的 `generated_at`、表内的 `built_at` / `fetched_at` / `source_mtime_ns` 每次重算都会变，SHA 不等不得推出内容有变，SHA 相等也不得推出同口径一致。
  - 判等价必须按 `(ts_code, date)` 这类业务主键 join 逐列对比，并单独报改动前后空值计数与「既有非空值被改动数」（须为 0，与 DG-31 同源）。两条可用绕开方式与反例见判例 §7.9。
- **DG-36** 审计判据必须防误报，三条同时适用：
  - ① **对齐类判据先做存在性过滤**：跳变 / 对齐比对先按「目标行是否真实存在：非停牌、非非交易日」过滤，再做同日匹配；不过滤直接同日配对产生的差异一律不得当作缺陷。
  - ② **幅度类判据先按事件公式复算**：按事件公式复算比率，误差在 1e-12 内即判误报；不得用单事件近似值当交付值比对。
  - ③ **判据必须自带反例自测**：复权那 1,171 条键集固化为回归用例，判据跑不出该反例即视为无效（与 DG-31 一致）。
  - ④ **24 小时内已有同名结论时**，复核只写「是否仍成立」一行，不重跑取证（与 `task-scheduling.md` N3 同一口径）。
- **DG-37** 只读审计与体检的证据颗粒度：
  - **正文只写条数、极值、可复现命令**，逐文件清单只落 `_staging/` 内索引，禁止整表入正文。
  - **全库扫描结果落 `_staging` 指标文件并带输入集合哈希**，同批次后续判定只读该文件，禁止二次重扫。
  - **同批次多表体检合并为一次会话与一份分节报告**；逐表逐值对拍与 SHA256 不得合并、不得抽样（DG-20 不减）。
- **DG-38** 已封存项默认不重查。封存清单唯一落点为 `docs/数据资产主文档.md` §6.8「已确认封存清单」；表中已登记项直接引用其结论与证据，不再新开核查单。
  - 仅三种情形重查，并在清单中更新「确认日期」：① 涉及的数据区间向后延伸（新分区 / 新交易日进入该项覆盖范围）；② 源端接口或交易所规则变更（字段口径、接口下线、制度调整）；③ 探针 / 保鲜报告出现与该条冲突的证据。
  - 判定某问题是否已封存：开核查单前先检索 §6.8 表（按目标文件 / 规则 / 字段名），命中同名项且不满足上述三条时，只引用结论、不开单、不重跑取证。
  - 封存不减免 DG-20 / DG-36④：一旦触发重查，仍按原留证标准执行。
  - **三类标识（统一定义，不得自造同义词）**：
    - `已封存`（sealed）：结论已定性，可直接当已知事实引用；首次引用须写明 §6.8 行名与确认日期，后续可简写「§6.8 已封存」。
    - `known-gap`：缺口已定位、待补数据 / 待补事件后闭合；引用必须在同一句带出「缺口量 + 未补值 / 未改口径」，不得写成「已归零 / 已闭合」，也不得当作完整序列。
    - `uncertain`：证据不足、无法判定；引用必须在同一句带出「证据不足 + 当前兜底口径」，不得写成「已确认」，也不得反推为反向事实。
  - **引用套用顺序**：先按目标文件 / 规则 / 字段名检索 §6.8 与 §6.9；命中 `已封存` 直接引用；命中 `known-gap` / `uncertain` 时，结论句原样带出对应状态、缺口量或不确定范围、证据路径；两节均未命中时按新问题走核查，不得默认按已封存处理。
  - **迁移规则**：§6.9 的 `known-gap` / `uncertain` 项只有在其「解除条件」满足后才能迁入 §6.8，并在 §6.9 留一行「已闭合，迁入 §6.8（日期 / 证据）」；反之，§6.8 项一旦出现冲突证据，先移出到 §6.9 并降级标识，不得继续留在封存表。

## 六、范围与采集

- **DG-24** 只改本次任务范围内的文件。他人未提交的 `M` / `??` 一律不修、不清、不顺手带进提交。依据：`00-core.md`「数据与历史安全规则（红线）」中「工作区里的 `M`/`??` 可能是其它任务的在途成果」。
- **DG-25** 外部采集同时最多 2 条任务、单连接串行 + 节流；遇限速、封禁、连续超时、返回空立即停压并如实报告。执行口径见 `task-scheduling.md`「任务调度与超时处理规则」的「网络采集限流」条。
  - 数据侧补充判定：返回空必须先区分「源端确实没有」与「链路未接线 / 开关未开 / 时间范围错」，再决定是否换源。
- **DG-26** 不得为推进而放宽断言、下调阈值、删除用例、忽略失败项。数据侧同款禁止项：无实测证据不得把推导管径改为外部源、调整 `strict` 名单、改前复权 / 后复权口径、放宽对拍容差、变更准入阈值。以上是禁止项，不是「先问再做」项；真做不下去按 `00-core.md` 决策授权第 5 类上报阻塞并给替代方案。
- **DG-27** 不得把「未接线」当成「无数据」下结论。取数为空时先查路径常量、数据源开关、时间范围与表清单，再判定缺失。反例见判例 §7.11。

## 七、备份镜像

- **DG-28** 备份范围、镜像口径与集合差判定见 `git-backup.md`「DG-28 备份镜像」，本节不复述。

## 八、决策与停手

- **DG-29** 停手例外只有 `00-core.md`「决策授权规则」列的五类，本节不复述、不增补。数据侧对位：删除 `data/` 或覆盖正式文件不可回退 → 不可逆；外发数据集或凭证 → 外发；源端无数据、限流封禁、无权限 → 缺外部信息。其余（换源、拆表、重建派生、改实现、补数顺序）自行选定方案执行并事后记账。

## 九、审查维度矩阵与入库准入（DG-39~DG-42）

> 目的：把所有已暴露的数据问题反推成固定维度，新表 / 新分区上线前逐维度过一遍，不再依赖「这次想到了就查」。
> 落点只写 2026-11-30 实测存在的脚本或步骤；没有落点的一律标「待建」，不得写成已有能力。

### DG-39 维度定义（D1–D10）

| 编号 | 维度 | 判定标准（是 / 否） | 漏审后果 |
|---|---|---|---|
| D1 | 结构 | 列集 / 类型 / 主键 / 分区布局与 `dataset_contracts` 契约逐项一致，主键组合零重复 | 同表两种读法、重复行静默进入回测 |
| D2 | 语义 | 单位、精度、空值上限、哨兵、开闭区间、PIT 可见日、更新频率已显式声明且可机检 | 量级错 1000 倍、NULL 被当 0、前视 |
| D3 | 值域与合法区间 | OHLC 包络、非负、涨跌停带、单日涨跌幅、成交额量级均在制度与历史包络内 | 坏值直接进因子 |
| D4 | 跨表一致性 | 名录 / 行情 / 日历 / 事件 / 复权 / 涨跌停互证，差集可解释 | 同一事实两张表不同值 |
| D5 | 时效与覆盖 | 日历内应有 bar 缺失为 0，`max_date` 滞后不超该数据集分档阈值 | 回测末尾静默截断 |
| D6 | 元数据 | manifest / ledger / 写入方登记 / 权威路径 / 哈希五项齐全且与磁盘一致 | 不知道谁写的、改了没留痕 |
| D7 | 历史一致性 | 复权链自洽、除权事件齐、财务重述与口径跳变已分段标注 | 跨年不可比、结论不可复现 |
| D8 | 外部变更与源端漂移 | 四类外部规则源（沪 / 深 / 北交易规则、中证编制方案）的发布 / 修订条目已探测并按「规则-生效日-影响表-影响判据」登记；源端字段口径 / 空值语义漂移已被探针捕捉 | 规则一变，旧判据全部失效 |
| D9 | 判据自检 | 审计判据本身满足对齐存在性过滤、事件公式复算、反例自测（DG-36），且与相邻检查无口径错位 | 误报淹没真问题、真问题被误报掩盖 |
| D10 | 准入与登记完整性 | 新表上线同时满足 DG-40 三条件；号段 / 代码族 / 豁免均已登记 | 「没审到的项」系统性存在 |

### 检查项登记表（DP 系列）

| 编号 | 维度 | 检查内容 | 判定标准 | 落点 | 级别 | 频率 |
|---|---|---|---|---|---|---|
| DP-01 | D1 | 契约列集 / 类型 | 与 `dataset_contracts` 逐列一致，缺列 / 多列 = 0 | `python -m src.data.quality check` | error | 每交易日 |
| DP-02 | D1 | 主键组合唯一 | 重复主键行 = 0 | `l0-health` A14 | error | 每交易日 |
| DP-03 | D1 | 分区 / 分片布局 | 分区清单条数 = 磁盘分片数 | `manifest` 步骤（`tools/daily_update.py:410`）+ `tools/build_partition_manifest.py` | error | 每交易日 |
| DP-04 | D1 | 新表契约登记 | `semantic_inventory()['without_contract']` 为空 | `tools/check_dataset_admission.py` | error | 上线时 |
| DP-05 | D1 | 号段 / 代码族登记 | 未登记前缀数 = 0，`unknown_board` 单独计数 | `l0-health` A10 | error | 每交易日 |
| DP-06 | D2 | 语义声明完整性 | 47 表 `undeclared` = 0，`unit_unknown` 为空 | `src/data/dataset_contracts.py:1384 semantic_inventory()` | error | 上线时 / 每周 |
| DP-07 | D2 | 列空值率上限 | 实测空值率 ≤ 契约 `max_null_ratio`（可按年分段） | `l0-health` A13 | error | 每交易日 |
| DP-08 | D2 | 单位量级 | `amount/(close×volume)` 中位数 ≈100（元 / 手），量级漂移 ×10 / ×0.1 即报 | `src/data/dataset_contracts.py:1411 validate_semantics_incremental` | warning | 每增量 |
| DP-09 | D2 | 开区间哨兵 | 开区间 `end_date` 只允许 NULL 且命中 `OPEN_END_SENTINEL_WHITELIST` | `l0-health` A9（`src/data/interval_semantics.py`） | error | 每交易日 |
| DP-10 | D2 | PIT 可见日 | 财务 / 事件只按 `ann_date` 可见；`end_date` 不得当可见日 | `l0-health` A6 + A9 | error | 每交易日 |
| DP-11 | D3 | OHLC 包络与非负 | `low ≤ min(open,close) ≤ max(open,close) ≤ high`，价格 > 0 | `l0-health` A3 + `check` | error | 每交易日 |
| DP-12 | D3 | 涨跌停带 | `close == round(pre_close×(1±pct), 2)`，违规 = 0 | `limit-check` + `l0-health` A5 | error | 每交易日 |
| DP-13 | D3 | 单日 ±50% 跳空 | 命中项全部归因，`unexplained` ≤ 已知 1 条（000556） | `jump-scan`（A3 附带） | info | 每交易日 |
| DP-14 | D3 | 成交额 / 成交量量级 | 命中 `amount_dimension` / `vwap_out_of_range` 的行只在豁免台账内 | `check` + `meta/anomalies/quality_exemptions.csv` | warning | 每交易日 |
| DP-15 | D3 | qfq 价链恒等 | `close×adj_factor` 链超容差行数有登记，不新增 | `factor-check`（`qfq_chain`，`QFQ_CHAIN_REL_TOL=1e-6`） | info | 每交易日 |
| DP-16 | D4 | 名录-行情匹配 | 退市名单 340/340 能在行情中匹配到 | `l0-health` A7 | error | 每交易日 |
| DP-17 | D4 | 交易日历交叉 | 行情自建日历 vs 主要指数交易日差集可解释 | `l0-health` A2 | warning | 每交易日 |
| DP-18 | D4 | 因子变化日 ⊆ 公司行为日 | 未匹配行全部登记（当前 1,183，其中 976 已登记） | `l0-health` A11 | info | 每交易日 |
| DP-19 | D4 | 日频表日期覆盖无洞 | 未解释日期洞 = 0（解释落 `date_coverage_explanations.json`） | `l0-health` A12 | error | 每交易日 |
| DP-20 | D4 | 跨表同日同码一致性 | 估值 / 因子 / 分层 / 涨跌停同日同码差集可解释 | `l0-health` 综合（A4 / A5 / A12） | warning | 每交易日 |
| DP-21 | D5 | 覆盖缺口 | 非停牌缺 bar = 0（源端缺口须在 `unserved_sources.json` 登记） | `l0-health` A1 | warning | 每交易日 |
| DP-22 | D5 | 时效滞后 | `today - max_date` ≤ `LAG_TIERS` 分档（日 5 / 周 10 / 月 35 / 季 200） | `freshness --summary` + `dataset_health_check.py` | warning / critical | 每交易日 |
| DP-23 | D5 | 数据截止日一致 | `data_version.as_of`、快照文档、体检报告三者同日 | `dataset_health_check.py` + `docs/数据快照_auto.md` | warning | 每交易日 |
| DP-24 | D6 | manifest 对账 | 行数 / 字节 / sha256 预期差集 = 0 | `manifest`（`daily_update.py:410`） | error | 每交易日 |
| DP-25 | D6 | ledger 登记一致 | 47/47 `rows` / `max_date` / `sha256` 与磁盘全等 | `dataset_health_check.py`（`registration_summary`） | error | 每交易日 |
| DP-26 | D6 | 写入方登记 | 「未登记写数据脚本」为空，裸写 delta ≤ 0 | `dataset_health_check.py` 治理项 | error | 每交易日 |
| DP-27 | D6 | 权威路径登记 | 每个正式路径在清单内有语义 / 消费者 / 被取代项 | `docs/数据权威路径清单.md`（人工比对） | error | 上线时 |
| DP-28 | D6 | 运行时字段不计入 SHA 等价 | 改数后按业务键 join 逐值对拍，既有非空改动 = 0 | DG-34 + DG-20（修数时人工触发） | error | 修数时 |
| DP-29 | D7 | 复权 / 估值口径分段 | 2015–2017 PB 补丁、2018 后主表按 `calc_version` / `equity_basis` 分段，不混用 | 语义契约 + 主文档 §5 / §6.2 | info | 读用时 |
| DP-30 | D7 | 财务重述与版本 | 以 `ann_date` 对齐；无版本表时输出带 `pit_lag_unknown` 标记 | `l0-health` A6 | info | 每周 |
| DP-31 | D7 | 历史缺口登记 | 缺口已分类 / 封存于主文档 §6.8，不补值不猜值 | 主文档 §6.8 + DG-38 | 人工 | 每月 |
| DP-32 | D7 | 口径跳变登记 | 每条口径变更（如 2026-07-06 ST 放宽）有唯一 `change_id`、生效日、影响表 / 判据与证据；本地证据路径有效 | `config/methodology_change_registry.json` + `tools/methodology_change_check.py --check --strict` | error | 变更时 + 每周 |
| DP-33 | D8 | 源端分布漂移 | 非空率环比降 > 5pp / 零值占比升 > 10pp / 量级 ×10 即报 | `tools/source_drift_probe.py`（基线 6/8，缺 `index_daily`、`lof_daily`） | warning | 每月 |
| DP-34 | D8 | 源端恢复探测 | `unserved_sources.json` 登记项按周复探，恢复即销号 | `src/data/quality/source_recovery.py`（日更 `freshness` 收尾调用，`--probe --apply`）+ `unserved_sources.json` | info | 每周 |
| DP-35 | D8 | 外部规则变更 | 四源新发布 / 修订条目 100% 登记；登记含规则名、生效日、影响表（契约键）、影响判据；未登记候选 = 0 | `tools/external_rule_monitor.py --check --strict`（离线校验）+ `--probe --strict`（串行探测，基线 `meta/registry/external_rule_watch.json`）+ `config/external_rule_registry.json` | error | 每周 + 变更时 |
| DP-36 | D9 | 判据自检 | 对齐先做存在性过滤；幅度按事件公式复算误差 ≤ 1e-12；判据带反例自测 | DG-36 + `tests/test_semantic_contracts.py` | error | 写判据时 |
| DP-37 | D9 | 相邻检查口径不重叠 | A5（涨跌停价 vs 收盘）与 `limit-check`（涨跌停价自身契约）分工不串味、结论一致 | `l0-health` 各项 `criteria` 字段（定期人工比对**待建**） | info | 每季度 |
| DP-38 | D10 | 入库准入三条件 | 语义已声明 + 已登记维度检查 + 至少一条不变量，缺一即 error | `tools/check_dataset_admission.py`（日更 strict，2026-12-14 起） | error | 上线时 / 每交易日 |

统计：38 项，已落地 37 项，待建 1 项（DP-37 定期比对）。

### 已发生问题 → 维度映射（证据列）

| 已发生问题 | 维度 | 检查项 | 发现于 | 现由谁挡住 |
|---|---|---|---|---|
| 302 号段未登记 | D1 | DP-05 | `l0-health` A10 首跑 | A10（未登记前缀 = 0） |
| `pb` 2015–2017 全空 | D2 | DP-07 | 估值审计 / A13 | A13 分段上限（≤2017: 100%）+ 主文档 §6.2 |
| ST 开区间 `end_date` NULL 被判缺 | D2 | DP-09 | A9 首跑误报 | A9 + `OPEN_END_SENTINEL_WHITELIST` |
| A5 与 `limit-check` 口径错位 | D9 | DP-37 | 体检复核 | A5 只对拍收盘，`limit-check` 管契约自身 |
| 2026-07-06 ST 幅度放宽 | D8 | DP-35 | 涨跌停核验 | `config/external_rule_registry.json`（`EXT-2026-07-06-ST-MAIN-LIMIT`）+ `ST_MAIN_RELAX_DATE` 分段 |
| `stock_dividend` 46 组主键重复 | D1 | DP-02 | A14 首跑 | A14（2026-11-30 修至 0） |
| `st_intervals` 25 组同起点双记录 | D1 | DP-02 | A14 首跑 | A14（2026-11-30 修至 0） |
| 1,183 行因子变动无公司行为 | D4 | DP-18 | A11 首跑 | A11 info + 976 行缺口登记 |
| 37 个日期洞 | D4 | DP-19 | A12 首跑 | A12（解释登记后 error 0） |
| 2006-07-13 成交额千元坏值 51 行 | D2 / D3 | DP-08 / DP-14 | `check` 巡检 | `quality_exemptions.csv` 逐行豁免 |
| 1993 年 6 个周六 bar | D4 | DP-17 | `l0-health` A2 | 主文档 §6.8 封存 + `drop` 判定 |
| 2025-12-05 停牌日 `volume=amount=0` | D8 | DP-33 | 源端行为变异 | 漂移探针（刚建，基线 6/8） |
| 信用债接口持续 EMPTY | D8 | DP-34 | 周频 info 日志 | `unserved_sources.json`（`source_recovery` 待建） |
| 6 列单位 unknown（`futures_continuous` 价格 3、`futures_roll_events` 价格 3） | D2 | DP-06 | 第 4 轮语义声明 + 第 5 轮单位实测 | 2026-11-30 已收口：`config/futures_quote_units.json` 提供六交易所品种级 `quote_unit`，6 列按「随品种」声明，准入缺项 0 |
| `universe_exclusions` 24 组、`st_daily_intervals` 1,930 组重复 | D1 | DP-02 | 第 4 轮主键实测 + 第 5 轮归因 | 判定为多事件/多来源（非写重复），改主键定义、0 删行，已纳入 A14 且 0 重复 |
| `index_basic.base_point` 全 NULL | D2 | DP-07 | 指数 PB 核验 | 主文档 §6.8 封存（PB 不经点位） |
| 10 只早期标的缺 1 行 `amount` | D2 | DP-07 | 退市分片回补 | 主文档 §4 不可达清单 |
| `300646.SZ` 发行价不可达 | D8 | DP-34 | 发行价核对 | 主文档 §4 不可达清单 |
| 2011 年 `pe` 缺 29.8% | D2 / D7 | DP-07 / DP-10 | 估值审计 | 主文档 §6.1 接受偏差 + `quality_flags` |
| 财务三表无版本快照 | D7 | DP-30 | 财务 PIT 核查 | A6 degraded + `pit_lag_unknown` |

### DG-40 入库准入清单（强制）

任何新表 / 新数据集 / 新分区上线，必须**同时**满足以下三条；缺任一项即判配置缺陷，按 **error** 报出，不允许「先入库、以后再补审」。

| 条件 | 判定标准 | 机检方式 |
|---|---|---|
| ① 语义契约已声明 | 单位、空值上限、哨兵、主键、频率、PIT 六项全部有值，不得留空声明 | `semantic_inventory()['undeclared']` 不含该 key，且 `unit_unknown` 为空 |
| ② 已登记到审查维度 | 至少命中 D1（契约列 / 主键）、D2（空值上限 + 单位）、D6（manifest + ledger）三条落点 | 本矩阵 DP 表中三处均有该 key 的判据；`SEMANTIC_RULES[key]` 存在 |
| ③ 至少一条不变量覆盖 | 主键唯一（DP-02）或空值率（DP-07）或该表专项判据，首次全量跑出违规 = 0 | `l0-health` A13 / A14 在该 key 上为 pass，或专项判据报告附证据 |

- 判定命令（当前可执行，2026-11-30 实测可用）：`python -c "from src.data.dataset_contracts import semantic_inventory; print(semantic_inventory())"` 检条件①；`python -m src.data.quality l0-health --root data/local_store` 检条件③。
- 三条件的自动化判定已落地：`python tools/check_dataset_admission.py --root data/local_store`（2026-12-14 起日更带 `--strict` 运行，缺项即非零退出并阻断门禁；手工单独跑不带 `--strict` 仍只报告），日更致命步骤 `dataset_admission` 在 `freshness` 之后运行。
- 违反后果：`write_dataset()` 前置于上线流程；已发现缺项必须当轮补齐，不得以「后续迭代」为由放行。

### DG-41 当前覆盖率（2026-11-30 契约 / 体检口径）

| 维度 | 已覆盖（表数 / 47） | 未覆盖 / 不适用 | 依据 |
|---|---|---|---|
| D1 结构 | 47 | 主键未定 2（`universe_exclusions`、`st_daily_intervals`） | 契约列 47/47；A14 主键 45/47 |
| D2 语义 | 32 | 15 表未填单位（`units={}`）+ 2 表 6 列 unknown；语义规则声明 47/47 | `semantic_inventory()`；DG-40 要求单位有值才算过 |
| D3 值域 | 10 | 37 不适用（非价格类无 OHLC / 涨跌停判据） | A3 / A5 / `limit-check` / `jump-scan` 只覆盖行情族 |
| D4 跨表一致性 | 18 | 29 未纳入语义不变量 | A11 / A12 / A14 覆盖的语义表 |
| D5 时效与覆盖 | 47 | 0 | `LAG_TIERS` 全表分档 + A1 / A12 |
| D6 元数据 | 47 | 0 | manifest / ledger 47/47 |
| D7 历史一致性 | 23 | 24 不适用（逐表理由见 `config/d7_coverage.json`） | 基线 8（复权 / 财务 / 估值 / 分红）+ 新增 15（`tools/d7_history_check.py` 判据） |
| D8 外部变更 | 4 源 / 4（非表计） | 0（表影响经 `affected_tables` 逐条登记） | `external_rule_monitor.py` + `config/external_rule_registry.json`（4 条登记）；`source_drift_probe.py` 覆盖 8 接口 |
| D9 判据自检 | — | 元层面（不可按表计） | DG-36 + 单测 |
| D10 准入 | 47 | 0（自动化脚本待建） | 契约登记 47/47 |

D7 历史一致性 8/47 → 23/47，剩余 24 表均为逐表登记的不适用项；当前最大缺口转为 **D4 跨表一致性（18/47）**。D8 已由四源外部规则登记（DG-42）与源端漂移探针双轨覆盖。

### DG-42 外部规则变更登记（DP-35 判据细则）

> 监控四源；登记表唯一落点 `config/external_rule_registry.json`，运行基线落 `data/local_store/meta/registry/external_rule_watch.json`（不入库）。只登记与数据表 / 判据有关的外部规则变更，不抄规则全文。

**监控源**

| 源 ID | 名称 | 官方入口 | 监控范围 |
|---|---|---|---|
| SSE | 上海证券交易所 | `https://www.sse.com.cn/lawandrules/sselawsrules2025/latest/` | 交易规则及其修订通知 |
| SZSE | 深圳证券交易所 | `https://www.szse.cn/lawrules/rule/allrules/bussiness/index.html` | 交易规则及其修订通知 |
| BSE | 北京证券交易所 | `https://www.bse.cn/risk_warn/rules.html`；`https://www.bse.cn/business/jygl_list.html` | 交易规则、交易管理类规则 |
| CSI | 中证指数有限公司 | 规则页 `https://www.csindex.com.cn/#/about/governance`；公告 API `https://www.csindex.com.cn/csindex-home/announcement/queryAnnouncementByVo`（`theme=规则变更`） | 指数管理基本规则、编制方案修订公告 |

CSI 规则页是 SPA，探针走其公告 API（`adapter=csi_announcement`），只保留 `theme=规则变更` 或标题含「编制方案 / 指数管理基本规则 / 样本调整规则 / 计算规则 / 指数编制」的条目。

**登记字段（必填项由 `--check --strict` 机检）**

| 字段 | 含义 | 机检 |
|---|---|---|
| `change_id` | `EXT-YYYY-MM-DD-描述`，唯一 | 格式 + 唯一 |
| `source` / `related_sources` | 主源 / 关联源，必须在 `sources` 中声明 | 枚举 |
| `rule_title` / `rule_no` | 规则名 / 文号（无文号可空） | 规则名非空 |
| `source_url` | 官方原文链接；候选销号按此匹配 | http(s) |
| `published_at` / `effective_date` | 发布日 / 生效日；缺失须填 `date_note` / `effective_date_note` | 日期可解析，生效日不早于发布日 |
| `change_type` / `summary` | 变更类型 / 一句话影响 | 非空 |
| `affected_tables` | 受影响数据集契约键（如 `st_daily`、`index_weight_monthly`） | 必须是 `contract_keys()` 或 `SEMANTIC_RULES` 中的键 |
| `affected_criteria` | 受影响判据（如 `DP-12`） | 必须在本文件 DP 表中存在 |
| `affected_code` | 受影响代码位置 `path:line` | 文件必须存在 |
| `evidence_urls` / `evidence_refs` | 外部证据 / 本地代码或测试证据 | 至少一项，路径 / URL 可解析 |
| `status` | `applied` / `monitoring` / `verified_no_change` / `superseded` | 枚举 |
| `registered_at` / `impact_note` | 登记日 / 影响说明（无表无判据时必填） | 日期 / 条件必填 |

**可执行判据**

1. 登记表自检：`python tools/external_rule_monitor.py --check --strict`；任一必填字段、日期、表键、判据、证据不合法即非零退出。
2. 源端探测：`python tools/external_rule_monitor.py --probe --strict`；四源单连接串行、间隔 ≥2 秒，按「标题 + 链接 + 日期」指纹比对基线。首次只建基线；新增 / 变更条目进入 `open` 候选。候选已登记（`source_url` 命中）或 `--dismiss <id> --reason <理由>` 后才销号；`open` 候选或探测失败在 `--strict` 下非零退出。
3. 空响应、限流、连接失败一律记失败，不得判「无变更」；命中 403/429 立即停止后续源并保留既有基线；禁止自动重试与并发加压。

**当前登记（2026-11-30）**

| change_id | 源 | 规则 | 生效日 | 影响表 | 判据 | 状态 |
|---|---|---|---|---|---|---|
| `EXT-2026-07-06-ST-MAIN-LIMIT` | SSE（+SZSE） | 沪市交易规则 2026 年修订 | 2026-07-06 | `st_daily` / `st_intervals` / `st_daily_intervals` / `limit_daily` | DP-12 / DP-35 | applied |
| `EXT-2026-07-06-SZSE-TRADING-RULE` | SZSE（+SSE） | 深市交易规则 2026 年修订 | 2026-07-06 | 同上 | DP-12 / DP-35 | applied |
| `EXT-2026-07-06-BSE-TRADING-RULE` | BSE | 北交所交易规则 | 2026-07-06 | `st_daily` / `limit_daily` | DP-12 / DP-35 | verified_no_change |
| `EXT-2026-10-26-CSI-WEIGHT-CAP` | CSI | 中证全指等 2 条编制方案修订 | 2026-10-26 | `index_weight_monthly` | DP-35 | monitoring |

### DG-43 口径变更登记（DP-32 判据细则）

> 登记表唯一落点 `config/methodology_change_registry.json`。与 DG-42 分工：DG-42 管源端规则发布 / 修订；DG-43 管本库已吸收、会改变历史可比性的口径变更（含内部重建与成本口径）。

**必填字段（`tools/methodology_change_check.py --check --strict` 机检）**

| 字段 | 含义 | 机检 |
|---|---|---|
| `change_id` | `MC-YYYY-MM-DD-描述`，唯一 | 格式 + 唯一 |
| `category` / `title` | 变更类别 / 一句话标题 | 非空 |
| `effective_date` / `effective_date_note` | 生效日 / 边界说明 | 日期可解析；边界不清须写 note |
| `affected_tables` | 受影响契约表键；无表时改填 `affected_scope` | 必须是 47 张契约表键 |
| `affected_criteria` | 受影响判据（如 `DP-12`） | 必须在本文件 DP 表中存在 |
| `affected_code` | 受影响代码 `path:line` | 文件必须存在 |
| `evidence_refs` | 本地证据（doc / test / 外部规则登记项） | 本地路径必须存在 |
| `status` / `registered_at` / `impact_note` | 状态 / 登记日 / 影响说明 | 枚举 / 日期 / 非空 |

**可执行判据**

1. 登记表自检：`python tools/methodology_change_check.py --check --strict`；字段、日期、表键、DP 判据、证据路径任一不合法即非零退出。
2. 与 DG-42 交叉：引用 `config/external_rule_registry.json#EXT-...` 的条目，生效日必须与外部登记一致。
3. 与代码交叉：`MC-2026-07-06-ST-MAIN-LIMIT` 的生效日必须等于 `ExecutionRules.ST_MAIN_RELAX_DATE`，防止代码分段与登记脱节。

**当前登记（2026-11-30，8 条）**

| change_id | 类别 | 生效日 | 影响表 | 判据 | 状态 |
|---|---|---|---|---|---|
| `MC-2026-07-06-ST-MAIN-LIMIT` | 交易规则 | 2026-07-06 | `st_daily` / `st_intervals` / `st_daily_intervals` / `limit_daily` | DP-12 / DP-32 | applied |
| `MC-2026-10-26-CSI-WEIGHT-CAP` | 指数编制 | 2026-10-26 | `index_weight_monthly` | DP-35 / DP-32 | monitoring |
| `MC-2018-01-01-VALUATION-CALC-VERSION` | 估值口径 | 2018-01-01 | `valuation_daily` | DP-29 / DP-32 | applied |
| `MC-2015-01-05-PRE2018-PB-PATCH` | 数据重建 | 2015-01-05 | `valuation_daily` | DP-29 / DP-32 | applied |
| `MC-2010-01-01-FIN-ANN-DATE-SOURCE` | 财务披露口径 | 2010-01-01 | `financials_income` / `financials_balance` / `financials_cashflow` | DP-30 / DP-32 | applied |
| `MC-2023-08-28-STAMP-DUTY` | 成本口径 | 2023-08-28 | 回测成本（无表） | DP-32 | applied |
| `MC-2026-11-30-FUTURES-QUOTE-UNIT` | 单位口径 | 2026-11-30 | `futures_contracts` / `futures_continuous` / `futures_roll_events` | DP-06 / DP-32 | applied |
| `MC-2025-12-05-SUSPEND-ZERO-VOLUME` | 源端行为 | 2025-12-05 | `suspension_daily` / `implied_suspension` | DP-33 / DP-32 | monitoring |

### DG-44 D7 覆盖矩阵（DP-29～DP-32 落地清单）

> 逐表唯一落点 `config/d7_coverage.json`；判据执行 `python tools/d7_history_check.py --check --run --strict`（覆盖自检 + 只读数据体检）。基线 8 表按原文「复权 / 财务 / 估值 / 分红专项」拆解；本轮新增 15 表判据，覆盖 8/47 → 23/47，其余 24 表逐表写明不适用理由。

| 覆盖组 | 表 | 判据落点 |
|---|---|---|
| 复权 | `quotes_stock` / `fund_adj_factor` | A4 价链；基金因子非空 / 正 / 末行 qfq=1 |
| 财务 | `financials_income` / `financials_balance` / `financials_cashflow` | PIT：ann_date 非空且 ≥ end_date ≤ fetched_at；主键唯一 |
| 估值 | `valuation_daily` / `index_valuation` | pb 分段 2015–2017=100% / 2018+≤2%；指数估值非空≥99%、非正=0 |
| 分红 | `stock_dividend` / `fund_dividend` / `fund_share_change` | A11 事件对齐；基金事件 ex_date / 金额 / 比例非空 |
| 口径分段 | `limit_daily` / `index_weight_monthly` | ST 主板 5%→10% 分段；2026-10-26 后单样本 ≤15% |
| 历史区间 | `st_intervals` / `st_supplement_intervals` / `st_namechange_intervals_tushare` / `st_coverage` / `st_supplement_coverage` / `stock_shares` / `name_history` / `suspension_daily` | 区间顺序 / 重叠、覆盖段、股本日期、名称区间、停牌 run 一致性 |
| 期货 | `futures_continuous` / `futures_contracts` / `futures_roll_events` | 移仓计数、ret 复算、上市≤退市、quote_unit 非空 |

- `name_history` 现有 11 组同一代码名称区间重叠，按 info 级登记待核，不做存量修复。
- 不适用 24 表的理由逐条写在 `config/d7_coverage.json` 的 `reason` 字段，禁止只写「不适用」不写依据。

### DG-45 源端发布滞后尾缺口登记与自动重试（DP-22 / DP-34 配套）

> 适用：`max_date` 落后于按发布规则应到日、但源端本期尚未发布的数据（公告 T+1、财报季报、指数权重月更、交易所规则等）。尾缺口不等于数据缺失，禁止按缺失补值或长期人工补。

**登记（必填，唯一落点 `data/local_store/meta/registry/unserved_sources.json`）**

| 字段 | 含义 | 机检 |
|---|---|---|
| `dataset_key` | 契约表键，必须是 47 张之一 | 表键存在 |
| `source` / `publish_rule` | 源与发布规则（如 `T+1 交易日`、`季末后 15 日`） | 非空 |
| `expected_latest` | 按 `publish_rule` 计算的应到日 | 可解析日期且 ≥ 当前 `max_date` |
| `retry_interval_hours` | 自动复探间隔 | 数值且 1~24 |
| `retry_until` | 停止自动复探的截止日 | 可解析日期 |
| `status` | `pending` / `blocked` / `revoked` | 枚举 |

**自动重试（复用既有入口，禁止另设手动命令为唯一入口）**

1. 日更 `freshness` 收尾的 `python -m src.data.quality.source_recovery --probe --apply` 按 `retry_interval_hours` 自动复探 `pending` 项（DP-34 既有链路），状态写 `meta/registry/source_recovery_state.json`、事件写 `source_recovery_log.jsonl`。
2. `max_date` 达到 `expected_latest` 即自动销号（`status=revoked`），重新进入正常保鲜检查。
3. 超过 `retry_until` 仍未发布转 `blocked` 并报 warning；转 `blocked` 须写影响说明，不得静默继续等。

**可执行判据**

- `pending` 项缺失 `expected_latest` / `retry_until` / `retry_interval_hours` 任一，判登记不合格。
- `source_recovery_state.json` 中该 `dataset_key` 无 `last_probe`，或 `last_probe` 早于 `retry_interval_hours`，判自动重试未生效。
- 同一数据集连续 ≥3 个发布周期由人工补数且无 `pending` 登记，判违反本条。
- 上述字段校验须接入日更 `freshness` 步骤（`critical=False`，只报告）或 CI 后本条才算生效；未接入按 `project_rules.md`「规则落地与门禁」判未生效。

**识别信号**：同一数据集每月靠人工补最近一期；登记项无 `expected_latest`；`--probe` 日志无该数据集；`blocked` 项无影响说明。
