# work/ 强制跟踪文件归位清单（2026-12-16）

背景：`work/` 整目录在 `.gitignore` 内，但有 32 个文件长期用 `git add -f` 强制跟踪。本次按用途归位，不再依赖 `-f`。
搬移一律 `git mv` 保留历史，文件内容不变（仅代码内路径常量与文档引用同步改指向）。

## 一、总数与去向

| 类别 | 件数 | 去向 |
|---|---|---|
| ① 报告/证据（md 4、csv 9、json 7） | 20 | `docs/evidence/<主题>/` 与 `docs/evidence/20261216/` |
| ② 手工运行脚本（py） | 6 | `tools/_oneshot/`（沿用该目录的一次性脚本惯例，未入 `config/tools_entrypoints.json` 正式入口，`_oneshot` 不在登记契约扫描面内） |
| ③ 运行期读取数据件 | 0 | 无（`oos_forward`、`不买名单剔除/forward` 属冻结/前向记录，见第四节保留） |
| 保留未移 | 8 | 留在 `work/`（仍为 `-f` 跟踪），原因见第四节 |

## 二、① 报告/证据（20 件）

| 原件 | 新路径 |
|---|---|
| `work/组合层规则与随机基线_2026-11-22/{报告.md, monthly50_报告.md}` | `docs/evidence/组合层规则与随机基线_2026-11-22/` |
| `work/组合层规则与随机基线_2026-11-22/{decomposition, metrics, monthly50_decomposition, monthly50_metrics, monthly50_random_summary, random_summary, yearly}.csv`（7） | 同上 |
| `work/风格轮动复盘_2026-11-28/{index_overview, panel_coverage, stage_industry_metrics, stage_style_metrics}.json`（4） | `docs/evidence/风格轮动复盘_2026-11-28/`（该目录已有同名复跑脚本） |
| `work/不买名单剔除_2026-11-26/{diag.json, result.json, result_narrow.json}`（3） | `docs/evidence/不买名单剔除_2026-11-26/` |
| `work/handoff_数据准确性校验_2026-11-29.md` | `docs/evidence/数据准确性校验_2026-11-29/` |
| `work/日更执行记录_2026-12-15.md` | `docs/evidence/日更执行记录_2026-12-15.md` |

## 三、② 手工脚本（6 件 → `tools/_oneshot/`）

| 原件 | 新路径 | 同批改动 |
|---|---|---|
| `work/组合层规则与随机基线_2026-11-22/main.py` | `tools/_oneshot/portfolio_rule_random_baseline_20261122.py` | `OUT` 改指 `docs/evidence/组合层规则与随机基线_2026-11-22` |
| `work/组合层规则与随机基线_2026-11-22/monthly50.py` | `tools/_oneshot/portfolio_monthly50_20261122.py` | `import main as M` → `import portfolio_rule_random_baseline_20261122 as M` |
| `work/不买名单剔除_2026-11-26/run.py` | `tools/_oneshot/nobuy_exclude_run_20261126.py` | `OUT` 改指 `docs/evidence/不买名单剔除_2026-11-26` |
| `work/不买名单剔除_2026-11-26/收窄版重跑.py` | `tools/_oneshot/nobuy_exclude_narrow_rerun_20261128.py` | `result_narrow.json` 写出路径改指 evidence 目录 |
| `work/等外部三项收口_2026-12-16.py` | `tools/_oneshot/external_gaps_closure_20261216.py` | `ROOT` 层级 `parents[1]`→`parents[2]`；`OUT` 与 md 输出改指 `docs/evidence/20261216/` |
| `work/等外部三项收口_补测_2026-12-16.py` | `tools/_oneshot/external_gaps_closure_retest_20261216.py` | 同上 |

命名按 `tools/_oneshot/` 既有英文惯例（该目录全部英文名）；脚本行为逻辑未改，仅路径常量与模块名。

## 四、保留未移（8 件，仍在 `work/`）

| 件 | 原因 |
|---|---|
| `work/oos_forward/{README.md, records.csv, frozen_spec_closed_2026-11-22.json, spec_live_config_2026-11-22.json}`（4） | 冻结口径 + 前向记录：路径被 `.trae/rules/research-discipline.md`（RD-9/RD-10）写死，`tools/oos_forward_monthly.py:30`、`live_order_reconcile.py:27`、`l9_attribution.py:27` 三处代码常量引用，`records.csv` 为只增不改的前向记录（改路径会破坏已冻结语义），且被 `docs/施工图落地核对_2026-12-15.md`、`docs/信号与仓位规则清点_2026-11-30.md` 等台账按路径引用 |
| `work/不买名单剔除_2026-11-26/{预注册.md, 前向记录.py, forward/README.md, forward/records.csv}`（4） | 预注册冻结件（R1~R4 阈值唯一来源，`tools/nobuy_forward_weekly.py:7` 与 3 处 docs 引用）+ 其前向记录写入器与记录本，四件互为一体；移动会同时破坏预注册冻结语义与前向记录路径 |

## 五、引用同步

- 代码：上述 6 个脚本内部的 `ROOT/OUT/结果文件` 路径常量与 `monthly50` 的模块导入名。
- 文档：`docs/不买名单剔除_结果_2026-11-27.md`、`docs/信号与仓位规则清点_2026-11-30.md`、`docs/evidence/20261216/{今日证据留档清单.md, 日更落地核对_2026-12-16.md, 等外部三项收口_2026-12-16.md, 等外部三项收口_2026-12-16/报告.md}`、`.trae/rules/git-backup.md`（A3 交接件路径）。
- 历史记录不改写：`docs/evidence/20261216/work目录入库盘点_2026-12-16.md`、`work目录必入库判定_2026-12-16.md`、`红标清理记录.md` 前序小节保留原文（记录当时的判定），本清单替代其中的 `git rm --cached` 处置建议。

## 六、门禁与验证

| 项 | 结果 |
|---|---|
| 旧路径全仓检索（排除保留项与 3 份历史盘点记录） | 0 处残留 |
| 新路径逐条存在 | 24/24 存在 |
| 6 个迁入脚本 `py_compile` | 通过 |
| `tools/ruff_blind_except_check.py --check` | 本次新增 6 处已按存量登记进 `config/ruff_blind_except_baseline.json`（`total` 334→340，`reason` 见 `amend_reason`）；门禁仍有 4 项既有失败：`tools/error_oriented_audit.py`、`tools/paper_forward_2d/scan.py`、`tools/refresh_etf_share_daily.py` 基线外各 1 处，`src/data/services/index_service.py` 1→3，均与本次搬移无关（待办：单独修或登记） |
| `pytest tests/test_tools_entrypoints.py` | 2 项既有失败：`tools/error_oriented_audit.py`、`tools/refresh_etf_share_daily.py` 已跟踪未登记（归属 `9a709ab2`，与本单无关；待办：补登记） |
| `pytest tests/test_docs_consistency.py tests/test_ops_daily_chain.py` | 通过 |
