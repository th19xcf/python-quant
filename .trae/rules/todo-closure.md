---
description: 任务闭环台账 docs/ops/todo_ledger.csv 的字段与状态、发现即登记、关闭须证据、收口「待派 = 0」门禁与日更 todo 步骤；发现缺口或待办、派单、收口前必读
---
# 任务闭环台账规则（按需）

- **唯一台账**：`docs/ops/todo_ledger.csv`（入库、机器可读，工具 `tools/todo_ledger.py`）。`docs/ops/task_timing.csv` 只记耗时与调用数、不承载待办状态，两者不得互相替代；台账之外不再另建待办清单。
- **字段固定**：`id / found_date / source / title / severity / status / owner_session / close_evidence / updated_at / note`。`id` 形如 `TODO-0001`，顺序递增、不复用；`severity` 取 `高 / 中 / 低`。
- **状态四值**：`待派 → 在跑 → 待验收 → 已关闭`，只允许这四个值；增删状态须同轮改 `tools/todo_ledger.py` 与单测，不得只改规则文件。
- **发现即登记（硬性）**：审计、核查、报告、任务回执里发现的任何已知缺口、待办、未完成项，只要不属于「外部条件不具备」或「用户已明确作废」，必须当场 `python tools/todo_ledger.py add --source <来源> --title <问题> --severity <高/中/低> --apply` 登记，并在同一条回复里说明已登记的编号；禁止只在回复里罗列待办而不入台账。来源写清哪次核验 / 哪份报告 / 哪个文件，不写「某处」。
- **派单即改承接**：派单后把该条改为 `--status 在跑 --owner <承接会话>`，不得只派单不改台账；验收通过改 `待验收`，确认可用后带证据改 `已关闭`。
- **关闭必须有证据**：`已关闭` 必须带 `close_evidence`（提交短哈希或一句可复核结论），无证据一律拒绝关闭；结论被推翻时重开为 `在跑`，并在 `note` 写原因。
- **收口门禁（硬性）**：任何任务报收口前跑 `python tools/todo_ledger.py gate`；返回非 0（「待派」不为空）不得报收口，先把待派条目派单或关闭。门禁只读、不改数据，可挂进日更或收口流程。
- **日更挂载**：`tools/ops_daily_chain.py` 的工作日步骤 `todo` 执行 `tools/todo_ledger.py gate`；该步骤非致命（失败只记录、不跳过后续步骤），用于每日暴露待派积压。
- **查询命令**：`python tools/todo_ledger.py list`（默认只列待派）、`list --status all`、`summary`；三者只读，不需要 `--apply`。
