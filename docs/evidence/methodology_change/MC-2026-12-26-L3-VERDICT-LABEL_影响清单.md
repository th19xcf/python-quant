# MC-2026-12-26-L3-VERDICT-LABEL 影响清单

## 结论

本次只改**判决标签与序号记账**，不改任何 DSR / p 值 / 净超额 / 回撤数值，不改阈值、判据、样本切分与执行口径。

| 对象 | 前 | 后 | 数值 |
|---|---|---|---|
| 754d18f23aae | `verdict=eliminate`、`verdict_label=ELIMINATED` | `verdict=pass`、`state/verdict_label=STATISTICAL_PASS` | DSR 0.889329159680、p 0.000999、年化净超额 −5.72% 原样保留 |
| 9f478d83f32a | `verdict=eliminate`、`verdict_label=ELIMINATED` | `verdict=pass`、`state/verdict_label=STATISTICAL_PASS` | DSR 0.899457480705、p 0.000999、年化净超额 −4.38% 原样保留 |
| a8b43d5da8fd | 族表 `judge_seq=2`、`rerun_index=1`；verdict.md 首判 `state=ELIMINATED` | 族表 `judge_seq=1`、`rerun_index=2`；verdict.md 补落重跑改判 `state=SUSPENDED` | 重跑 DSR 0.856787、p 0.950100、年化净超额 −9.76%，取自既有证据，未重跑 |
| 3897cc57ac8f | `verdict=eliminate`、`verdict_label=ELIMINATED`、`unfreeze=none` | `verdict=suspend`、`verdict_label=SUSPENDED`、`unfreeze=extend_data` | DSR 0.920310131041、p 0.301397、年化净超额 −1.05%、回撤 −22.37% 原样保留 |

改动前原件逐字节留档：`docs/evidence/<lineage>_<日期>/verdict_改判前_2026-12-26.md`。

## 判定依据

1. **2026-12-24 定版拆分口径**（`tools/l3_contract.py`：`STATISTICAL_PASS_STATES`、`judgement_flags()`）：`statistical_pass` 直接沿用既有 pass 判定（DSR≥0.85 且 p≤0.05），`economic_positive` 按逐期复利净超额 > 0 单列；两者并列输出，不得互相替代；`PENDING_REVIEW` 不与 `STATISTICAL_PASS` 混同。
2. **《标准》§3.2 淘汰条款**不含「经济为负」：统计六条（DSR、p、K、三段 K_seg、veto、diag）全部满足时不得判 ELIMINATED，经济为负只体现在 `economic_positive=false`。
3. **《标准》§0.3 第 4/6 条与 §3.5.3**：同一判决对象的重跑沿用原 `judge_seq`，只递增 `rerun_index`；CODE_ERROR 类重跑族内 `n_trials` 不新增序号。a8b 的 2026-12-24 重跑属窗口收益分母与成本漏计修复后的重跑，原记 `judge_seq=2` 与口径不符。

## RD-12 独立评审结论（复核由本次执行者给出，未见编写者之外的输入）

按 RD-12 四类审查（矛盾 / 可机械执行 / 出口阈值可操纵 / 上下游冲突）逐项复核：

- **矛盾**：无。改后两条统计通过记录不再触发 `eliminate 与 DSR/p 证据矛盾`；a8b 序号与本条 §0.3 一致。
- **可机械执行**：是。`tools/l3_lineage_check.py --check` 退出码 0，17 条 verdict / 17 个 lineage / 34 条族表事件。
- **出口阈值可操纵**：否。未改 `PASS_DSR` / `ELIMINATE_DSR` / `P_EMPIRICAL_MAX` / `K_MIN` / `K_SEG_MIN`，未放宽任何判定分支；改后两条只是从错误的淘汰态回到统计通过态，仍不进入已接受清单（清单为空）。
- **上下游冲突**：无。族表 `verdict/state/verdict_label`、`verdict_summary_*.json` 的标签字段与 verdict.md 三处同源一致；`accepted_signals.json` 未动。

**结论：不构成口径变更**，属把已定版口径（2026-12-24 拆分 + §0.3 序号）落到既有记录上的标签纠正，故按 RD-13 记录影响清单而**不需要**重跑任何判决、不需要重算 DSR/p/净超额，也不触发历史结论重跑清单。唯一代码改动是 `tools/l3_lineage_check.py` 让同 `judge_seq` 重跑记录按 `rerun_index` 匹配族表事件的缺陷修复（原实现固定取最后一条事件，遇到同序号重跑会误判 `n_trials`）。

## 受影响文件

- `docs/evidence/754d18f23aae_2026-12-25/verdict.md`、`verdict_summary_2026-12-25.json`
- `docs/evidence/9f478d83f32a_2026-12-25/verdict.md`、`verdict_summary_2026-12-25.json`
- `docs/evidence/a8b43d5da8fd_2026-12-04/verdict.md`
- `docs/evidence/3897cc57ac8f_2026-12-23/verdict.md`、`verdict_summary_2026-12-23.json`
- `config/l3_families.json`（3 条既有事件就地纠正 + 3897cc57ac8f 判决事件标签）
- `tools/l3_lineage_check.py`（`Verdict.rerun_index` + 族表事件按 `rerun_index` 匹配）
- 三份 `verdict_改判前_2026-12-26.md` 留档

## 数值来源（未重跑）

- 754d / 9f4：`docs/evidence/*_2026-12-25/verdict_summary_2026-12-25.json` 既有字段。
- a8b：`work/l3权益分母对照_2026-12-24/run_r2/result_a8b43d5da8fd.json`（DSR 0.856993563793636、p 0.9500998003992016、最大回撤 −0.3921）与族表既有事件记录值（DSR 0.856787191766784、净超额 −0.09759882314622648）；两者 DSR 差异 2.1e-4 系族表先落值时点早于 r2 复算，本次按族表已登记值落盘、不改数值。
- 3897cc57ac8f 的 DSR 两值差异（0.9137 vs 0.9203）不是笔误、不属本次标签纠正范围，两个数各有出处，均原样保留：
  - `0.9137088872605985` 是**原始产物**，见 `verdict_summary_2026-12-23.json`（`DSR` 字段），即 2026-12-23 首判值，也是 `l3_新口径重跑_2026-12-24/族表变更台账_2026-12-24.csv` 的 `old_DSR`。
  - `0.9203101310405188` 是**重跑后登记值**，见同一台账 `new_DSR`、`对照表_2026-12-24.md` 的「新 DSR」列与族表判决事件，来源为 `eb692043` 唯一实现（窗口收益分母与成本漏计修复）后的 2026-12-24 重跑；本次判定的 verdict.md 首行沿用该登记值。
  - 该重跑未在库内留下逐次 `result_*.json`（`work/l3权益分母对照_2026-12-24/` 下无 3897 的 run 产物），故只能证明两值分属「首判 / 重跑」两个时点，无法核对重跑原始数值精度，按 RD-12 只登记来源、不改族表、不改 summary 里的首判值。
