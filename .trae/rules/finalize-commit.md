---
description: 收尾一条命令、独立索引提交、备份同步以脚本为准与只读例外；任何需要 git 提交 / 备份同步 / 推送的任务单收尾前必读
---
# 收尾与提交规则（按需）

**适用**：所有会产生 git 提交的任务单（代码、数据、文档、规则改动）。
**不适用**：纯只读核查单——只读审计、探针、分析类任务不改仓库文件，不提交、不跑收尾，回报证据路径即可。
与 `git-backup.md` 冲突时，备份仓路径、逐文件同步判定与推送细节以 `git-backup.md` 为准；本文件只管收尾入口与手工例外。

- **CF-1 提交一律用独立索引**：走 `tools/finalize_commit.py`（内部 `GIT_INDEX_FILE` 临时索引、提交后另起进程回填 `read-tree HEAD`）；禁止在共享索引上直接 `git add` / `git commit`，禁止 amend、rebase、`reset --hard` 或任何改写他人提交的操作；未推送 amend 仍按 `00-core.md`「Git 历史只增不重写」申报。
- **CF-2 收尾照旧跑脚本**：一条命令完成「提交 → 备份同步 → 备份仓推送 → 两仓一致性检查」：

  ```text
  git add -p <本单文件>   # 先暂存本单 hunk；同文件有多单在途时必须用 -p 只暂存自己的
  git add -- <新文件>     # 未跟踪新文件：git add -p 无效，必须整文件 add
  python tools/finalize_commit.py --paths <显式路径> --message "<中文无空行信息>" --apply --oneline
  ```

  **未跟踪的新文件必须用 `git add -- <显式路径>` 暂存**（`git add -p` 对未跟踪文件无效、不产生任何暂存，会反复报「声明清单尚未暂存」；2026-12-12 事故）；新文件无他单在途 hunk，整文件 `git add` 安全。
  脚本只提交共享暂存区里已 `git add` 的内容、不再自动整文件暂存：声明路径未暂存、暂存区混入声明外文件、或声明路径暂存后又被改动，一律中止（`--allow-unstaged` 仅放行「只提交已暂存 hunk」场景）。成功只输出一行摘要（提交号 / 备份仓提交号 / 对账结果），失败非零退出并给出原因。派单与回报不再逐条复述这四步。
- **CF-3 备份同步与一致性检查以脚本为准**：结论取脚本输出与 `work/logs/backup_sync_<时间戳>.json`；`--no-push` 仅在推送被拦截（网络 / 代理 / 权限）时用于只提交并同步备份仓、留痕后补推，禁止 `--force` / `--force-with-lease`。手工 `git add` / `git commit` / 手工拷贝只用于脚本本身报错且已定位为脚本缺陷的情形，并在回报里写明「哪一步手工、为什么」。
  **git 层闸门（2026-12-29）**：对账除内容三数外必须判备份仓 git 层——① 备份仓有「主仓已提交、备份仓未入库」的脏项（含并发备份流程按 mtime+size 先把内容写进备份仓工作区、内容比对看不出差异的情形）；② 本次提交路径在主仓 `HEAD` 有、备份仓 `HEAD` 缺或 blob 不同；③ 备份仓 `HEAD` 与上游不一致（未推送 / 未拉取）。任一项不过即收尾失败（退出码 4），不得只告警后返回 0。**主仓同样未提交的在途脏项单列 `inflight`，只告警不拦、不替别单提交**（属他单在途成果，按 `00-core.md` §一 不得动）。收尾见「路径集合为空」时也不许静默返回旧 HEAD：必须区分「并发同步已写盘未入库」「主仓在途未提交」「真的无变更」并点名说明。
- **CF-4 幂等与空跑**：重复执行同一条收尾命令时，若 `--paths` 已无改动且 HEAD 的提交信息与 `--message` 一致，脚本打印「无改动」并返回 0，不产生空提交、不重复推送；因此重试整条命令是安全的，不需要先手工查 HEAD。
- **CF-5 收尾必须落 token 流水**：每单收尾除按 R22 在回报末行写 `calls=<数> time=<分钟>` 外，还必须调用写入口把这一行落盘（`python tools/token_log_append.py --date <YYYY-MM-DD> --topic "<会话主题>" --kind <类型> --calls <N> --duration <M|unknown> --apply`）；这是收尾动作，不新增第五项回执字段，回报仍为「四行 + 末行 calls=/time=」，两者缺任一即判本单不合格。缺耗时按 R21 写 `unknown`/`unmeasured` 并在待办台账注明原因，禁止估算或按均值填。
- **CF-6 token 记账门禁（默认开启）**：`finalize_commit.py --apply` 在提交前校验：① 本次声明的会话主题在当日 token 流水里必须有行（缺失即拒提交并打印补录命令与 CSV 行模板）；② 传 `--calls N` / `--minutes M`（或 `--token-row <json>`）时，与流水行调用数相差 >20% 拒提交并显示两个数字；③ 声明调用数 >40 时 `work/progress.md` 必须存在且含该会话主题。逃生口只认 `--skip-token-gate --skip-token-gate-reason <理由>`（或环境变量 `QUANT_SKIP_TOKEN_GATE=<理由>`），且必须带责任人 `--token-gate-owner <责任人/会话号>`（或 `QUANT_TOKEN_GATE_OWNER`），责任人缺失或写成 `unassigned`/`unknown`/`none`/`-` 一律拒提交；跳过时写 `work/logs/token_gate_skip.log` 留痕，责任人写在留痕行第 4 个字段，`unassigned` 或历史缺列即「未签收」，次日复核由 `token_cost_report.py --reminder` 自动升级为待派单条目。流水路径为唯一账本 `logs/token_log.csv`（与 `record_token_log` 同一份，不向仓库外镜像）。**账本表头为实际 16 列**：`date,task_id,topic,task_class,source,model,tool_calls,duration_min,input_tokens,output_tokens,total_tokens,overrun,attribution,missing_reason,project,legacy_kind`（唯一真源 `tools/token_cost_report.py` 的 `COLUMNS`/`FIELDS`，`token_log_append.py --collect` 按同口径采集）。
- **CF-6 附：逃生口留痕列数与账本不同口径**：`work/logs/token_gate_skip.log` 每行 **4 列**（时间 / 主题 / 理由 / 责任人），第 5 列为可选的调度授权备注（历史有 7 行为 5 列）；账本 16 列与它列数不同，勿混为一谈。缺因按三档记：能采未采（本机有源未采，如模型名）/ 需外部提供（服务端用量）/ 历史不可补（`legacy_unmeasured`、`no_token_metering`）。
