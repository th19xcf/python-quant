# token 预算与超支判据改造影响清单（change_id: token_overrun_split_2026-12-17）

## 一、改了什么

1. **分类预算基线**：`config/token_class_budgets.json` v2，每类给 `budget`（派单默认）与 `baseline`（最小可行成本）。起点：改代码+测试+提交 25、只读核查 10、搬迁/归档 15、纯取数 20、规则/文档订正 12；`research` 取 25、`query` 取 10。派单方按单覆盖低于 `baseline` 必须 `--budget-reason`，未写记 `budget_reason:missing`。
2. **固定成本单列**：`submit_overhead`（默认 6 次/单）从实测调用数里扣除后再判超支，账本不动（仍 16 列），逐单明细落 `work/logs/token_budget_replay_*.csv`。
3. **超支二分**：`tools/token_budget.classify_overrun` 输出 `waste`（有浪费证据：四类归因或坑位编号）与 `structural`（无证据，预算/基线需调整）。`--reminder` 红灯只由 `waste` 触发，`structural` 只出「基线待调整」提示；连续 2 轮下调预算只对 `waste` 生效，且不低于该类 `baseline`。
4. **已知坑位**：`config/known_pitfalls.md`（KP-01~KP-08，含今晚四坑：manifest 无 files、Polars NaN、半年报子串误判、`--paths` 单值）；`.trae/rules/dispatch-template.md` §A ⑨ 改为按类基线取预算、⑳ 要求派单附相关坑位编号。

## 二、历史结论适用 / 重跑清单

| 历史结论 | 处理 |
|---|---|
| 2026-12-17 及以前的超支判定（`overrun` / `归因类别` 列） | 保持原值，不追改；新口径只作用于 2026-12-18 起的复核 |
| `--reminder` 的历史红灯记录（`state.json`） | 不受影响；红灯文案改为「浪费超支」，旧 seen 键按字符串去重，旧的「未归类超支」文案不再产生 |
| 类预算下调记录（如 engineering 35→…） | 配置整体升级为 v2 基线值；下调只对 waste 且不低于 baseline，不再把结构性问题当降档理由 |
| `docs/ops/todo_ledger.csv` gate_skip 升级 | 不改字段、不改流程，无需重跑 |
| `token_weekly_review` 周报 | 字段兼容（新增 `waste_overruns`/`structural_overruns`/`submit_overhead`，旧键保留），下次周报按新键读取 |

## 三、今晚 14 单回放（2026-12-17）

| 口径 | 红灯 | 结构性问题 | 真浪费 | 未判定 |
|---|---:|---:|---:|---:|
| 改造前（台账可查派单预算） | 3 | - | - | 4 |
| 改造前（复现手填 8–12 预算） | 9（可测 10 单；含 2 单未计量按用户口径 11） | - | - | 4 |
| 改造后（工作量 = 调用 − 6） | **0** | **6** | **0** | 4 |

结论：**达到「红灯只标真浪费」**——红线仅由 `waste` 触发；今晚账本归因列全为 `-`、无坑位编号登记，故 `waste=0`，6 单超支转结构性问题（只提示基线待调整）。四坑造成的返工需受单方按 KP 编号登记后才会计入 `waste`，这也是改造后派单附坑位编号的目的。

复跑命令：

```text
.venv\Scripts\python.exe tools\token_budget.py --replay --date 2026-12-17 --out work\logs\token_budget_replay_2026-12-17.csv
.venv\Scripts\python.exe tools\token_budget.py --replay --date 2026-12-17 --before-budget 12 --out work\logs\token_budget_replay_2026-12-17_handbudget.csv
```

明细：`work/logs/token_budget_replay_2026-12-17.csv`、`work/logs/token_budget_replay_2026-12-17_handbudget.csv`。
