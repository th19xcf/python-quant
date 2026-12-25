# handoff：L3 统计显著 / 经济有效产物层拆分（2026-12-24）

## 目标
在 verdict 输出层并列给出 `statistical_pass`（沿用既有 pass 判定，不改阈值）与
`economic_positive`（逐期复利净超额 > 0），并用 `verdict_label` 区分
`PENDING_REVIEW` 与 `STATISTICAL_PASS`；不改判据、不改既有判决结论。

## 已完成（未提交）
- `tools/l3_contract.py`：新增 `STATISTICAL_PASS_STATES`、`judgement_flags()`
  与口径说明（三条：统计显著≠经济有效；净超额缺失记 None 不可判；对外须同报净超额），并加入 `__all__`。
- `tools/l3_lineage_check.py`：`_verdict_event()` 写入三字段；
  新增 `_summary_net_excess()` 从同目录 `verdict_summary_*.json` 的
  `cost_16_5bp` / `top_decile_16_5bp.annualized_net_excess` 取净超额。
- `tools/l3_pipeline.py`：`result` 增加 `statistical_pass` / `economic_positive` / `verdict_label`。
- `tests/test_l3_contract.py`：两个用例（统计显著但净超额为负；PENDING_REVIEW 标签不混同）。
  `pytest tests/test_l3_contract.py tests/test_l3_lineage_check.py` 全通过；
  `tools/l3_lineage_check.py --check` 报 10 条 verdict / 10 lineage / 26 事件 OK。
- 回填已落盘：`config/l3_families.json` 13 条 verdict 事件 + 8 个 HEAD 内
  `verdict_summary_*.json`（脚本 `work/_scratch_backfill_verdict_labels.py`）。
  统计显著 2 条（cs-ep、cs-ep-neutral），经济为正 3 条（df3b6a0cc22a、34155c9625a2、4fe69f353840），
  4 条净超额未记录记 None（a8b43d5da8fd、be41b07b35a5、495d58a5c8ab、3897cc57ac8f）。

## 阻塞：未提交
工作区实时索引里有**另一会话的在途成果**已 staged：
`A docs/evidence/{495d58a5c8ab_2026-12-11,4eee68f6a610_2026-12-11,a67ffee75bd3_2026-12-14}/verdict_summary_*.json`
及 `M docs/量价截面判决与周期一致性_2026-12-24.md`、`M tools/mirror_backup.py`、
`M tests/test_mirror_backup.py`、`M work/handoff.md`。
按 `00-core.md`「隔离索引五步」末尾要求需在真实索引执行 `git read-tree HEAD`，
该步会把这些在途 staged 项全部退回未暂存，属销毁他人工作，故停手未提交。

## 下一步（建议）
1. 等并行会话提交完成、`git status` 不再有与本任务无关的 staged 项后：
   - 隔离索引（`GIT_INDEX_FILE` 种子化 HEAD）逐文件 add：
     `tools/l3_contract.py tools/l3_lineage_check.py tools/l3_pipeline.py tests/test_l3_contract.py config/l3_families.json`
     以及 8 个 `docs/evidence/*/verdict_summary_*.json`；
   - 提交后按规则 `git read-tree HEAD`，再同步备份仓并复跑对账。
2. 3 个在途新增 summary（495d58a5c8ab / 4eee68f6a610 / a67ffee75bd3）未由本任务改写，
   由所属会话补齐三字段；其中 4eee/a67ffee 已用首判文档年化超额（−2.46pp / −3.3255pp）记入族表事件。
