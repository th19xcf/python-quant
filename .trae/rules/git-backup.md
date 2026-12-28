---
description: 备份镜像四类范围与集合差口径、备份仓提交与推送规范、免确认提交与「默认一行 / 点名 5 块」提交报告口径；任何 git 提交或备份同步前必读
---
# 备份与备份仓规则（按需）

## 一、提交流程（免确认）

- **用户已授权免确认提交**：提交前无需再向用户确认，直接完成「变更文件备份同步 → SHA256 校验 → `git commit` → 回一行」全流程。
- 提交前仍需整理待提交内容（文件清单、拟定 commit message、备份同步状态），但默认不输出，仅在点名要求提交报告时随 5 块一并给出，供用户事后复核。
- 用户当场明确提出异议或要求暂缓的，以用户指令为准。
- **每次 git commit 后默认只回一行**「已入库 + 短哈希 + 变更文件数」；仅当用户当次明确要求提交报告时，才输出 5 块：①短/长哈希 ②完整 commit message ③文件变更统计与清单 ④`git status --short` ⑤备份同步确认（含 3~5 个代表性文件 SHA256 一致）。完整排版模板见判例 §1.1。
  - ③ 的统计行必须取 `git diff --stat HEAD~1 HEAD`（双提交形式，等价 `HEAD^ HEAD`）第一行；单参数 `git diff HEAD~1` 比的是「上个提交 ↔ 工作区」，不得使用。
  - ② 只用一个 ```text 代码块原样贴 `git log -1 --format="%B"` 的输出，不加任何标签、不改缩进；严禁把整个 5 块模板再包进外层代码块。
  - 所有数值、哈希、文件状态必须来自 `git` 真实输出，禁止伪造。
- **隔离索引五步（种子化 + 基准必须是提交那一刻的父提交）**：① `before = git rev-parse HEAD`；② `git read-tree $before`（新索引首次 `update-index` 前必须种子化，否则未列入路径记为删除；两步同一轮完成）；③ `update-index` 加入本路文件；④ `git diff --cached --stat $before` 核对变更文件数须与预期清单一致，明显多于预期即停，不得先提交再看；⑤ 复取 `after`，`before != after` 即**整体重做、不提交**。禁止脚本开头取一次 HEAD 留着用，也禁止只重新 `read-tree <新 HEAD>` 接着提交——只有整体重做（丢弃临时索引、重走五步）才算关窗；打印成功前须自证 HEAD 与 `before` 不等（`git commit` 没报错不等于新提交存在）。提交后清单自证见上条，多出文件前向修复，不得 amend 或 reset（未推送的 amend 见 `00-core.md`「Git 历史只增不重写」）。见判例 §2.2、§2.3。
- **提交前清点共享暂存、提交后复核清单**：提交前必须看一眼 `git diff --cached --name-only`，与本次预期清单逐一比对；出现清单外的条目，先对这些路径执行 `git reset -- <path>` 取消暂存（不动工作区），再提交。多会话并行期间禁止 `git add -A` / `git add .` 等不带路径限定的隐式暂存，也不得在提交前保留他人暂存——否则一个普通 `git commit` 就会把别人的删除一并带进去，规则文件凭空消失。提交后立即用 `git show --stat HEAD` 或 `git diff-tree --no-commit-id --name-only -r HEAD` 复核 HEAD 清单，与预期逐一比对，多出即前向修复，不得 amend 或 reset（未推送的 amend 见 `00-core.md`「Git 历史只增不重写」）。
- **备份仓路径解析用唯一入口，禁止写死盘符**：一律调用 `tools/backup_root.py` 的 `resolve_backup_root()`（只查看解析详情时跑 `python tools/backup_root.py`）。解析顺序：环境变量 `QUANT_BACKUP_ROOT` → 仓库内本机配置 `.trae/backup.local.json` → 报错停止；不按候选盘符探测，解析失败不新建空目录。解析后必须校验目录存在、含 `.git`、`git remote get-url origin` 指向 `th19xcf/python-quant`，任一不满足即抛错停止，不得降级为「跳过备份」。各机器路径只写进各自的本机配置文件（已被 `.gitignore` 排除）。
- **备份方式**：只同步本次 commit 变更的文件到 `resolve_backup_root()` 解析出的备份目录（保持相对路径结构），源端已删的从备份侧对位删除；**不删目录、不碰 .git**。同步脚本见判例 §1.2。
- **核心原则：增量同步，其他不动**：只拷贝本次变更文件 + 对位删除；备份目录里的 `.git`、untracked 文件、手工添加内容全部保留，禁止 `shutil.rmtree`（理由见判例 §1.3）。
- **按情况自行提交并备份**：一组改动自洽（同一逻辑变更、测试通过）时，直接执行「备份同步 → SHA256 校验 → 中文无空行无 BOM 提交 → 回一行」全流程。
- **只提交自洽的一组**：一次提交只含一个逻辑闭合改动；在跑任务的中间态不入库；只 `git add` 本次相关文件，禁止 `git add -A` / `git add .`；本次范围外的 `M`/`??` 先如实报出，不得顺手带上。
- **提交前必须自证可用**：至少跑通改动相关单测与 ruff/mypy；无关失败项在报告中单列归属，不得笼统写「全部通过」。
- **日常收尾默认走 `tools/finalize_commit.py`**：单个任务的提交收尾一律优先用 `.venv\Scripts\python.exe tools/finalize_commit.py --paths <显式路径> --message "<中文无空行信息>"`（可重复 `--paths`，目录按前缀展开），缺省 dry-run 只打印清单，确认后加 `--apply` 执行（成功加 `--oneline` 只打印一行摘要；推送被拦截时用 `--no-push` 只提交与同步、留痕后补推，禁止 force push；无改动且 HEAD 已是该提交时幂等跳过并返回 0）；它已覆盖变更清单、隔离索引五步与回填 `read-tree HEAD`、备份同步与 SHA256 校验、备份仓提交与推送、提交后 diff-tree 自证。手工 `git add` / `git commit` 只用于脚本覆盖不到的情形（需要拆分历史、临时索引不可用的环境、脚本本身报错且已定位为脚本缺陷）。脚本失败提示与人工处置的对应关系：
  - 「共享暂存区有 N 项本次范围外的已暂存条目」→ 按提示逐条 `git reset -- <path>` 取消暂存（不动工作区），或把这些路径一并写进 `--paths` 后重跑。
  - 「清单与预期不符：多出/少掉」→ 多出通常是 `--paths` 前缀带进了同目录无关文件、少掉通常是路径拼错或被忽略；调整 `--paths` 后先 dry-run 复核再 `--apply`，不得直接提交。
  - 「HEAD 在提交前发生变动」或「git commit 未产生新提交」→ 前者重跑即可（脚本每次重新取 HEAD），后者查 pre-commit hook 拦截与工作区是否已无改动；确属并发收尾先确认对方已收口。
  - 「备份同步失败」（源文件不存在 / SHA256 不一致 / 条数核对不等）或「备份仓推送失败」→ 检查备份仓同名路径是否存在可写、源文件是否在位；推送失败先看提示里的代理端口是否在监听，修好后重跑本命令，禁止降级为跳过备份或手工 `--force` 推送。
  - 「备份仓解析失败」→ 查 `QUANT_BACKUP_ROOT` 与 `.trae/backup.local.json`，不得改走写死盘符或跳过备份。
- **收口必记账**：走 `tools/finalize_commit.py --apply` 收口时脚本自动向 `logs/task_ledger.csv` 追加 done 行（时间 / 任务标识 / 调用数 / 耗时 / 提交短哈希，调用数取不到写 `unknown` 并告警），同一提交重复收口不重复写；只有未走该脚本的收口才手工 `.venv\Scripts\python.exe tools/task_ledger.py add --session-id <会话> --title <标题> --phase done --apply` 补记。派单时仍先 `--phase dispatch` 记一行。
- **改入口 / 接口签名 / 目录结构必须同轮更新代码地图**：凡新增或删除入口（CLI 子命令、`main`、对外调用点）、改函数签名、移动或改名文件的提交，须在同一轮就地改对 `docs/代码地图.md` 受影响的那几行，不得整表重写、不得「先改代码、地图下次补」；同轮跑 `tests/test_code_map_freshness.py`，否则该次提交视为未完成（用例会在符号被删/改名、文件路径失效时直接失败）。

## 二、备份仓库提交规范

- **提交标题格式**：`type(scope): YYYY-M-D，中文描述`，日期紧跟冒号、用中文逗号与描述分隔，月、日不补零（示例见判例 §3.1）。
- **正文每行同样以类型前缀开头**，格式同上，逐行连续书写；标题与正文之间、正文各条目之间一律不插空行。
- **Commit message 文件必须无 BOM**：写法同 `00-core.md`「提交纪律」的无 BOM 条，提交前自检首 3 字节不为 `EF BB BF`。
- **职责归属**：备份仓库（路径由 `tools/backup_root.py` 解析）的维护、提交与推送由助手负责；每次备份同步完成后直接提交并推送，不需要用户再提醒。
- **仓库形态与推送约定**：源仓库 `e:\code\python\quant` 仅本地、未配置任何远端，只做本地提交，不 fetch、不 push、不加远端；备份仓库（解析并校验 origin 指向 `th19xcf/python-quant`）是唯一关联 GitHub 的仓库，提交推送至其自己的 `main`。两仓独立管理、互不约束，不做跨库对齐或快进。
- **红线继承**：备份仓库只做增量 `copy2` 与「源端已删文件」的对位删除；禁止 `rmtree`、禁止碰其 `.git`、禁止 force push（`--force` / `--force-with-lease`）与任何改写历史的操作（未推送的 amend 按 `00-core.md`「Git 历史只增不重写」申报）。
- **推送失败先判别代理与直连（先测后决策）**：起作用的始终是 `.gitconfig` 里的 `http.proxy`，与环境变量无关。① 各测一次 `Test-NetConnection 127.0.0.1 -Port 10808 -InformationLevel Quiet` 与 `Test-NetConnection github.com -Port 443 -InformationLevel Quiet`；② 10808=True 且 443=False → 保持默认代理配置重试，不清空代理；③ 10808=False → 才临时 `git -c http.proxy= -c https.proxy= push origin main`；④ 两个都通或都不通 → 按真实网络故障处理，查代理软件与出口网络，不得反复重试。禁止改全局配置或删那条代理配置；不 force push。实测见判例 §3.1。

## 三、备份同步规则

- **每次执行 git 提交前，必须先把本次修改的文件同步到 `resolve_backup_root()` 解析出的备份目录下对应的位置**（保持与仓库相同的相对路径结构）。
- **镜像一次收敛**：固定「集合差 → 补齐 → 三项校验（集合差、大小差、逐文件 SHA256）」各一次；三项任一非零才允许进下一轮，禁止同批次反复复扫。
- **写入前逐文件判定（禁止整目录覆盖）**：Git 跟踪文件按下列顺序判定，只有能证明源较新才允许 `copy2`：① 目标缺失 → 补齐；② 两侧 SHA256 相同 → 跳过；③ 源仓已跟踪但工作区 ≠ `HEAD:<path>` → 跳过并告警（在途修改不外溢）；④ 目标仓已跟踪但工作区 ≠ `HEAD:<path>` → 跳过并告警（保护目标侧未提交内容）；⑤ 两侧工作区均干净 → 以「该路径在各自仓库最后一次提交时间」定序：源更晚 → 拷贝，目标更晚或时间相同但内容不同 → 跳过并告警；⑥ 任一侧无提交记录（未跟踪/只在磁盘）→ 按文件 mtime 定序，源不占优即跳过。跳过项输出清单并写 `work/logs/backup_sync_<时间戳>.json`，交人工或后续对账处理。
- **为什么不能整目录覆盖**：2026-12-06 两次事故——备份仓 `ff9ea249`（20:22:51）已同步频率契约新版本，`193eec0d`（20:23:18）又被并行会话用主仓 `52e1938`/`f468378` 旧快照覆盖 `tools/dataset_health_check.py`、删掉 3 个新文件并回退 `99-index`，直到 `c5c18673`（20:24:05）才补回。无判定的覆盖无法区分「源较新」与「源是旧副本」，必然重演。
- **同步持锁与自动对账**：`tools/finalize_commit.py` 在提交前取 `_locks/backup.lock` 并在同步、备份仓提交推送与对账全程持有（撞锁退出码 3）；同步结束后自动跑 `tools/backup_consistency_check.py --json`，与逐文件判定一起写进同一份 `work/logs/backup_sync_<时间戳>.json`，不一致只告警不阻断。
- **目标独有文件不删除**：只在源端 `D` 时对位删除，且目标侧有未提交修改时保留；备份仓独有文件只列清单，语义同 `sync_work_backup.py --archive-extra`（不自动删除）。
- **同步范围** = 本次提交涉及的全部文件（新增/修改）；源端删除的文件须从备份目录对应位置一并移除。
- **变更清单必须关闭路径转义**：用 `git diff` / `git diff-tree` 取文件清单时必须带 `-z`，或先 `-c core.quotepath=false`，否则中文路径会被输出成八进制转义加引号，脚本按该清单 `copy2` 时会静默漏掉这些文件。同步完成后核一次「清单条数 == 已同步条数」，不等即视为未完成。反例：2026-11-15 一次备份同步中 `docs/数据缺口登记_正式表_2026-11-12.md` 因 `git diff --name-only` 输出八进制转义而漏拷，补拷并哈希复核后才提交，全程无报错。
- **完整备份范围 = 四类，缺一类即为备份不完整**：① git 跟踪文件 ② `data/local_store/**` 与仓库根 `_backup/**` ③ `reports/**` ④ 仓库外被脚本引用的输入文件（`E:\www\tmp\` 下）。未跟踪或不在仓库内都不是跳过备份的理由。
- **`data/local_store/**` 与 `reports/**` 一律按「相对路径集合求差」做全量镜像**，禁止按 `mtime` 或「今天」筛选；每次先求集合差补齐缺失文件，再按 `00-core.md` 第四节第 2 条的 rsync 式增量比对（大小 + mtime 相同跳过哈希，集合差与哈希绑定同一份相对路径快照）。反例见判例 §4.1。
- **`research/events/data/**` 必须纳入「每次收口必查」**：该子树已由 `git rm --cached` 撤出跟踪，备份镜像是唯一第二份拷贝，缺一个文件即等于只有单盘；核对口径同上一类（整棵集合差 + 大小差 + 逐文件 SHA256），缺失或不一致一律从源侧单向 `copy2` 补齐，禁止反向覆盖源文件。基线见判例 §4.2。
- **`backups/**` 与 `_backup/**` 同级纳入镜像**：`CRITICAL_FILES` / `CRITICAL_DIRS` 快照统一落主镜像根 `<备份仓根>/backups/`，不再单开 `python-quant-critical` 一类旁支落点。基线见判例 §4.3。
- **新快照一律落 `_backup/snapshots/<任务>_<日期>/`**：改数前数据快照不再写入 `logs/`，统一落该路径，随 `_backup/**` 一并纳入镜像。**`logs/**` 下存量原地保留、继续镜像、源侧不搬迁**：范围为 `logs/*_backup_*/**` 与 `logs/valuation_dv_fix_20261105/**`（目录名不含 `_backup_` 但同属改数前快照，必须一并算入），镜像到 `<备份仓根>/logs/` 对应相对路径；禁止为复用 `_backup/**` 通道而移动这批文件。基线见判例 §4.4。
- **`logs/data_changelog.csv` 单列一类镜像对象，不得只靠 `logs/**` 通配兜底**：该文件已 `git rm --cached` 移出跟踪，备份镜像即它唯一的第二份拷贝；每次收口必须单独核对它的 SHA256、字节数与行数，按「集合差 + 大小差 + 逐文件 SHA256」与源侧比对，任一缺失或任一指标不等即判备份不完整。基线见判例 §4.5。
- **`E:\www\tmp` 按引用白名单镜像，不是全量镜像**：以全仓代码、配置、文档里出现的 `E:\www\tmp` 字面量为准生成清单，只把被引用的文件与目录 `copy2` 到 `<备份仓根>/_external_inputs/www_tmp/<相对路径>`，禁止整体搬 6.1 GB；文档叙述里出现的裸根 `E:\www\tmp` 不算目录级引用。基线见判例 §4.6。**白名单外、未被任何文档引用、且 `E:\www\tmp` 下仍存同件的外部输入，可在备份仓删除；删前必须逐条校验源文件存在且大小一致，校验不通过的跳过并单独列出、不得删除（删除走回收站以便回退）。**
- **任务交付工作目录（形如 `2026-11-12/**`）按 `reports/**` 同级纳入镜像比对**：这类目录整体不入库，值得长期留存的报告另存一份进 `docs/` 纳入 Git，其余脚本与中间产物只有备份镜像一份；每次收口按集合差 + 大小差 + 逐文件 SHA256 核对。比对与 `copy2` 一律跳过 `__pycache__/`、`*.pyc`、`*.pyo`。基线见判例 §4.7。
- **2026-11-20 起新任务不再在仓库根新建日期目录**：交付目录一律落 `reports/<任务名>_<日期>/`（已被 `/reports/` 忽略、已在镜像范围，无需另加口径）；运行时断点、日志与 `work/handoff.md` 仍落 `work/`。存量根目录 `2026-MM-DD/**` 封存只读、不新增、不迁移、不清理（依据：2026-11-12~11-20 共 9 天已积 6 个日期目录，按此速度约 125 个/年）。
- **`reports/**` 只做本地镜像、不进 Git 跟踪**（与 `data/local_store/**`、`_backup/**` 同级处理）：源仓 `.gitignore` 已锚定 `/reports/`，备份仓取消跟踪后同样追加 `/reports/`；磁盘文件一律保留，历史提交不改写。取消跟踪不减少镜像义务，仍按集合差 + 逐文件 SHA256 比对。
- **`work/**` 默认不入库，例外只限 A 类（下述）**：两侧 `.gitignore` 均已锚定 `/work/`，备份仓历史上被跟踪的 `work/` 文件已于 2026-11-29 全部退出跟踪，镜像只落磁盘、不产生暂存项，跑完 `git -C <备份仓> status` 必须干净。**`.gitignore` 只对未跟踪文件生效，对已被跟踪的文件完全无效**——这些文件会继续进入每次提交，除非显式 `git rm --cached`；因此「写了 `/work/` 却不干净」不是配置失效，而是存量跟踪件未清。源仓现存 32 个历史跟踪件（2026-12-12 清点，B 类 7 件已于同日转不跟踪，`git ls-files work`），按下述分类：
  - **A 类（继续跟踪，例外清单）**——共 32 件，判据是「被代码读取」或「被 `docs/` 结论引用」或「前向记录/口径/交接件」：
    - A1 前向记录与前向冻结口径：`work/oos_forward/`（`records.csv` 被 `tools/oos_forward_monthly.py:30` 读写、日更链 `tools/ops_daily_chain.py:244` 调用；`frozen_spec_closed_2026-11-22.json`/`spec_live_config_2026-11-22.json`/`README.md` 被 `docs/信号与仓位规则清点_2026-11-30.md`、`docs/evidence/L3_单信号检验_20261130/report.md`、`docs/evidence/PB60分位_2026-11-30/verdict.md` 引用）；`work/不买名单剔除_2026-11-26/预注册.md` 与 `forward/{README.md,records.csv}`（`tools/nobuy_forward_weekly.py:7,40` 读取冻结规则与写前向记录）。
    - A2 结论证据与复跑脚本：`work/不买名单剔除_2026-11-26/{run.py,result.json,result_narrow.json,diag.json,前向记录.py,收窄版重跑.py}`（`docs/不买名单剔除_结果_2026-11-27.md:6,79`）；`docs/evidence/组合层规则与随机基线_2026-11-22/{报告.md,monthly50_报告.md,metrics.csv,decomposition.csv,yearly.csv,random_summary.csv,monthly50_metrics.csv,monthly50_decomposition.csv,monthly50_random_summary.csv,main.py,monthly50.py}`（`docs/A股日线买点与因子研究_合并结论_2026-11-21.md:481`、`docs/信号与仓位规则清点_2026-11-30.md:68`）；`work/风格轮动复盘_2026-11-28/{style_rotation_review.py,stage_style_metrics.json,stage_industry_metrics.json,index_overview.json,panel_coverage.json}`（`docs/A股风格轮动复盘_2026-11-28.md:61,105,110`）。原 `work/纸面验证_2日_2026-11-22/{规则卡.md,scan.py,settle.py,forward/signals.csv}` 已于 2026-12-16 整体迁到 `tools/paper_forward_2d/`（运行期被 `tools/ops_daily_chain.py` 与 `tools/l3_single_signal_check.py` 读取），不再属 `work/` 跟踪件。
    - A3 口径与交接件：`docs/ops/entry_registry.md`（tools 写数据脚本处置表，`src/data/dataset_contracts.py` 的 `WRITER_REGISTRY`/`ARCHIVED_WRITERS` 口径来源）；`docs/evidence/数据准确性校验_2026-11-29/handoff_数据准确性校验_2026-11-29.md`（交接件）。
  - **B 类（可重跑生成的中间产物，共 7 件，2026-12-12 已转不跟踪）**：`docs/evidence/组合层规则与随机基线_2026-11-22/{random_runs.csv,monthly50_random_runs.csv,industry_coverage.csv,summary.json,monthly50_summary.json,run.log,monthly50_run.log}`——均为逐次随机基线明细或运行日志，全仓无代码、无 `docs/` 引用，聚合结论已由 A2 的 `random_summary.csv`/`metrics.csv`/`报告.md` 承载。已按单独立单确认于 2026-12-12 在源仓与备份仓同轮执行 `git rm --cached` 转不跟踪，**磁盘文件保留**（备份镜像为其第二份拷贝，不得据 `.gitignore` 或本条目删除）；仅限这 7 件，A 类继续跟踪，不得继此批量取消跟踪其它文件。
- **`work/` 下大体量缓存一律放仓库外 `D:\quant-cache\<name>`**：万件级缓存目录放大镜像与 SHA256 校验成本却无入库价值。`work/bench_manifest`（18,482 件 / 33 MB）已于 2026-12-28 迁至 `D:\quant-cache\bench_manifest`，唯一引用 `work/bench_manifest_parallel.py` 已改读环境变量 `QUANT_BENCH_MANIFEST`（缺省回落该路径）。此类缓存不入库、不进镜像；新增同类缓存照此落点，禁止再在 `work/` 下堆万件级目录。
  - 同步命令：`python tools/sync_work_backup.py`（`--dry-run` 只列变动、`--only-docs` 只同步 `.md/.csv/.json/.parquet/.txt`），实现为 `robocopy /MIR /MT:16` 并跳过 `__pycache__`；**默认即全量镜像**（不加参数就同步全部文件），全量首扫约 80 秒、之后再跑增量秒级；`--only-docs` 只在需要压体积时手动加，不作为默认。
- **Git 跟踪文件的镜像以源仓 HEAD 的 blob 为准，不得直接 `copy2` 工作区文件**：镜像前逐路径比对 `git -C <源仓> hash-object <path>` 与 `git -C <源仓> rev-parse HEAD:<path>`，不等即跳过该文件并在同步清单记为「跳过（工作区≠HEAD）」，待源仓提交后补镜像；确需同步时按 `git show HEAD:<path>` 的内容写盘。非 Git 跟踪对象（`data/local_store/**`、`_backup/**`、`reports/**`、`logs/**` 等）不受本条约束，仍按磁盘 `copy2`。判定句：镜像后任一 Git 跟踪文件若 `rev-parse HEAD:<path>` 在源仓与备份仓不等（且源仓工作区该文件无未提交改动），即判该文件镜像不合格。依据见判例 §4.8。
- **核对「只在备份仓」清单前必须先剔除 `.github/workflows/**` 与 GitHub 专属配置**（Actions workflow、分支保护、Issue/PR 模板等）：这类路径只在关联 GitHub 的备份仓生效，源仓无远端、不跑 Actions，「只出现在备份仓」属正常形态，不得当作陈旧镜像删除；剔除后仍存的差额才按「源仓已删未同步」处理。依据见判例 §4.9。
- 备份同步完成后，直接按上述 Git 提交规则提交并推送（免确认，默认只回一行）

## 四、DG-28 备份镜像

- **DG-28** 交付与收口时的备份范围、镜像口径、增量同步命令一律见本文件「备份同步规则」，本节只加一条判定：镜像前后各做一次相对路径集合差，差额必须为 0。反例见判例 §7.12。
