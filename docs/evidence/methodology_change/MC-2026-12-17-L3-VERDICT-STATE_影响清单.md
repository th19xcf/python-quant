# 口径变更影响清单：MC-2026-12-17-L3-VERDICT-STATE

- `change_id`: `MC-2026-12-17-L3-VERDICT-STATE`
- 生效日：2026-12-17（登记即生效）
- 变更位置：`tools/l3_contract.py::VERDICT_STATE`、
  `tools/l3_lineage_check.py::load_families` / `_verdict_event`、
  `docs/回测验收阶梯_L3_单信号检验标准.md` §0.1 第 2.1 条
- 变更性质：口径澄清（族表 `pass` 与台账 `STATISTICAL_PASS` 对齐）。
  不改任何阈值、不改判据、不改已有判决值。

## 变更前后差异

| 项 | 变更前 | 变更后 |
|---|---|---|
| 族表 `verdict` 事件 | 只写 `verdict: pass`，无 `state`，外部可读成已接受 | 同时写 `state`，取值由 `VERDICT_STATE` 唯一映射给出 |
| `pass` 语义 | 与台账 `STATISTICAL_PASS` 并存，易被读成 `PASS` | `pass` 只表示统计通过，落台账是 `STATISTICAL_PASS` |
| 历史事件 | 缺 `state` | 读取时按映射规范化，不改写文件、不追加事件 |
| 入清单条件 | 文档层面已由复核 PASS 控制 | 不变：仍只由 `accepted` 事件写入 `accepted_signals.json` |

## 历史结论适用性

- 已有判决 `4eee68f6a610`（cs-ep）与 `a67ffee75bd3`（cs-ep-neutral）的
  `verdict=pass` 仍等价 `STATISTICAL_PASS`，`spec_hash`、`judge_seq`、
  `n_trials`、DSR、p 值与 `config/l3_trial_ledger.json` 全部不改。
- 无需重跑任何 L3 / L6 产物；`docs/evidence/**` 与台账不产生新事件。
- 后续 `--verdict` 追加的判决事件带 `state`；若把 `pass` 记成 `PASS`，
  `load_families` 直接拒绝。
