# 复审：L3 标准 15 条阻塞闭环核查（第 2 轮）

- 被评审对象：L3 单信号检验标准 2026-11-30 稿（已归档为 `docs/回测验收阶梯_L3_单信号检验标准.md`）（文内标识「2026-12-01 方案 A 定稿」；该稿已撤下）、`tools/l3_lineage_check.py`、`tests/test_l3_lineage_check.py`、`config/l3_families.json`、`config/accepted_signals.json`、`docs/evidence/reviews/L3_单信号检验标准_2026-12-01/disposition.md`。
- 评审方式：只读复核；未修改标准、工具、测试、配置；未执行仓库脚本。版本以文内标识、registry `MC-2026-12-01-L3-DRAFT-REVIEW-FIX` 与 disposition 记录为准。
- 结论：**15 条中 5 条完全闭环（B-01、B-04、B-05、B-13、B-15），10 条未闭环或部分闭环（B-02、B-03、B-06、B-07、B-08、B-09、B-10、B-11、B-12、B-14）**。处置表「15 条全部修」不成立；其中 B-10 是「改了但引入新问题」，B-06/B-07/B-09 是「建文件/改措辞但未形成机械闭环」。

## 一、15 条逐条结论

| ID | 结论 | 关键位置 | 理由 |
|---|---|---|---|
| B-01 | 已闭环 | §0.3 L31、§5 L161、§0.1 L20 | 两序列调用已写死；净超额只喂去重后的 K 个不重叠窗口。 |
| B-02 | 未闭环 | §4.5 L134、§5 L164、`tools/l3_lineage_check.py:225-229` | 规则层 K<30 分支在 `T_eff<T_total` 时可达；但工具 pass 校验不要求 K≥30，K=10、DSR=0.9 的 pass 会被接受；`T_eff` 量纲又自相矛盾（见 N-1）。 |
| B-03 | 未闭环 | §0.1 L20、D9 L68、§1.2.1 L71、§4.5 L134 | L20 说只喂不重叠 K 窗；但 L68/L134 用 `K_DSR=⌊T_eff/h⌋` 且称 `T_eff` 为样本长度，L71 又称 `T_eff` 为「有效持有窗口数」。同一符号两种量纲；若按 L71，K 被多除一次 h。工具只信 evidence 的 K/T_eff，不校验 n=K。 |
| B-04 | 已闭环 | §4.5 L135、§6.2 L200、RD-11 L111 | `½Σ|Δw|×16.5bp` 配对正确：全仓换手 `Σ|Δw|=2`、`½Σ=1.0`、收满 16.5bp；`ts_long_flat` 单次 0↔1 为 0.5→8.25bp，出+进合计 16.5bp。old「½Σ×单边 8.25bp」已无残留。 |
| B-05 | 已闭环 | §3 L99-101、§4.5 L136 | 预注册写死单一 ETF 代码、PIT 后复权 open、同标的 T+1 开盘 buy-and-hold 基准、ETF 往返 bp 入 hash。L136 仍写「略低」但实际值由预注册钉死，可复现。 |
| B-06 | 未闭环 | V2 L78、evidence L146 | `K_seg<30` 或期数不足只记「未执行」，不触发淘汰/挂起；evidence 无 `K_seg`，工具无法校验。反向段只要窗口数少即可不触发 V2，原「淘汰变不触发」的逃逸仍在。 |
| B-07 | 未闭环 | V3 L79、`tools:189-203,225-229`、`config/accepted_signals.json` | 清单为空；`validate_accepted` 对空数组返回 []；pass 校验只看 `veto/diag_missing`，不知道 V3 未执行。作者可写 `veto=none,diag_missing=0` 通过。 |
| B-08 | 未闭环（部分） | §4.6 L143、`tools:399-422`、`tests:164-175` | canonical 重算已实现，伪造 12 位 hash 已堵；但 `--preregister` 不校验 spec 字段，测试用 `{'ic':...,'groups':10,'h':1}` 仍 rc=0。stub spec 可注册，五自由度身份没有绑定。16 位碰撞检查单向（见 N-8）。 |
| B-09 | 未闭环 | §8 L223、`tools:269-277,414-419`、`config/l3_families.json`、`tests:205-218` | 族表为空；工具声明只读；`--preregister` 只打印「预期 n_seq」，不写表；`validate` 对任何不在族表的 family 报错，生产第一条 verdict 必失败，须人工改 JSON。`n_trials==len(rows)` 与 §5 L172「重判计入 N」冲突：第二条重判若 n_trials=2，第一条 n_trials=1 会被最终行数=2 判错；测试 `test_cli_verdict_seq2_allowed` 用 n_trials=1 放行第二条，正好漏掉「计入 N」。 |
| B-10 | 改了但引入新问题 | §8 L221、`tools:151-154` | `L3_*` 范围内已强制：首行非 schema/读不到→错误；历史白名单精确匹配。但扫描范围从 `docs/evidence/**/verdict.md` 缩到 `docs/evidence/L3_*/verdict.md`，`docs/evidence/foo/verdict.md` 不被扫；`--dir` 仍可指向空目录；测试 `test_non_schema_new_verdict_is_error` 用 `explicit=True`，未测默认 `L3_*` 路径。 |
| B-11 | 未闭环 | §4.6 L146、`tools:225-229` | evidence 行已加；但 pass 校验缺 K≥30；evidence 无 `K_seg`、`B`、`batch_key`；`K<30` 的 suspend 不强制 `extend_K30_judge2`（可配 `extend_data`）。 |
| B-12 | 未闭环 | §2 L88-92、evidence L146、`tools:399-422` | p 公式与重抽样对象写死；但 `B`、`batch_key` 不在 evidence/族表，`M_batch` 自报；工具不校验 M 与批，仍可 M=1 或拆批规避 max-statistic。 |
| B-13 | 已闭环 | §5 L164,L172、`tools:261-267` | `extend_data` 要求 data_end 或 K 严格增加；`extend_K30` 要求 K≥30 且严格增加；测试覆盖。残留建议：K<30 必须配 `extend_K30` 未强制（见 N-9）。 |
| B-14 | 未闭环（部分） | §0.3 L34、§4.6 L147、§5 L172 | `N_family`/`N_L6` 在 L3 文档分开记录；但 L6 无 schema/工具，`n_trials_l6` 未落地；重判「计入 N」的工具语义仍与 B-09 冲突。 |
| B-15 | 已闭环 | §0.1 L18-19、§0.2 | 个股/ETF 后复权或全收益 open、分红再投资、同口径 PIT 指数全收益基准已写死；复权因子来源入 hash。 |

## 二、重点五项

### B-04 成本配对：已闭环
全仓换手：`Σ|Δw|=1(卖)+1(买)=2`，`½Σ=1.0`，`1.0×16.5=16.5bp`。`ts_long_flat` 0→1：`½×1=0.5`，`0.5×16.5=8.25bp`；1→0 再 8.25bp，完整往返 16.5bp。配对正确，RD-11 L111 已同步，无旧「单边 8.25」残留。

### B-03 DSR 输入：未闭环
L20 确实写了「DSR 只喂 K 个不重叠 h 期净超额（每窗一个观测，n=K）」；但 L68 定义 `K_DSR=⌊T_eff/h⌋`、`T_eff` 为「非重叠有效样本长度」，L71 又定义 `T_eff` 为「有效持有窗口数」，L134 再说「T_eff 为参与 DSR 的有效样本」。若 `T_eff` 是窗口数，`K=T_eff/h` 把窗口数又除了一次 h；若 `T_eff` 是长度，L71 错。工具只信 evidence 的 `K/T_eff`，不校验 `K` 是否为实际窗口数。定义冲突未修，B-03 不闭环。

### B-02 短样本分支：可达但可绕过，未闭环
规则层：`h≤⌊T_total/30⌋` 只保证 `T_total` 口径下 K≥30；判决用 `K_DSR=⌊T_eff/h⌋`，当 `T_eff<T_total` 时 K<30 可达，§5 第 2 步挂起/淘汰不再是死代码。问题在工具：`validate` 的 pass 条件只有 DSR≥0.85、p≤0.05、veto=none、diag_missing=0（`tools:225-229`），没有 K≥30。K=10、DSR=0.9 的 pass 会被接受，短样本分支被绕过；叠加 `T_eff` 量纲冲突，K 本身也不唯一。

### B-09 族表与 n_trials：未闭环
`config/l3_families.json` 是空数组；标准 L220 写「工具（只读）」；`--preregister` 只打印「预期 n_seq=1」，不写表（`tools:414-419`）。`validate` 对任何 family 不在族表的 verdict 报错（`tools:269-272`），所以生产第一条 verdict 必失败，必须人工改 JSON。`n_trials==len(rows)`（L274）与 §5 L172「重判计入 N」冲突：第二条重判若 n_trials=2，第一条 n_trials=1 会被最终行数=2 判错；测试 `test_cli_verdict_seq2_allowed` 用 n_trials=1 放行第二条，反而把「计入 N」漏掉。所谓「append-only」由人工维护，不是工具行为，无法审计。

### B-10 schema 强制：范围内生效，但范围收窄
在 `docs/evidence/L3_*/verdict.md` 内，首行非 schema/读不到→错误（`tools:119-122,161-166`），历史白名单精确匹配，这部分已修。但扫描 glob 是 `L3_*/verdict.md`（`tools:151-154`），不是原评审要求的 `docs/evidence/**/verdict.md`；`docs/evidence/foo/verdict.md` 完全不被扫。`--dir` 仍可指向空目录；测试用 `explicit=True`，未覆盖默认 `L3_*` 路径。属于「改了但引入新问题」。

## 三、新发现

### 阻塞
- **N-1 `T_eff` 两种量纲**：L68/L134「样本长度」vs L71「窗口数」。同一符号，`K_DSR=⌊T_eff/h⌋` 只能成立一种。修法：拆成 `T_eff_len` 与 `K_windows`，或统一 `K_DSR=K_windows`；NW lag 的 `T_eff` 同步改。
- **N-2 pass 不校验 K≥30**：`tools:225-229`。K<30 时 §5 第 2 步优先于 pass；工具应加 `record.evidence['K']>=30`，并补测试。
- **N-3 族表空且只读、n_trials 与重判 N 冲突**：`config/l3_families.json`、`tools:269-277,414-419`、`tests:205-218`。修法：`--preregister` 真正追加行（或单独 `--register`），`n_trials` 按判决时的 N 记录，不拿最终行数反查首判；重判另加一行并保留 `n_seq`/时间。
- **N-4 V2 `K_seg` 不在 evidence**：L78、L146。`veto` 无法证明 V2 真的执行；`K_seg<30` 只记「未执行」仍可 pass。修法：evidence 加三段 `K_seg`，或任一 `K_seg<30` 即挂起/淘汰。
- **N-5 空 accepted 清单不阻断 pass**：`tools:189-203,225-229`、空 `config/accepted_signals.json`。修法：空清单直接报错或强制 `diag_missing≥1`/`veto=uncomputable`；先把现有已接受信号补入清单。
- **N-6 扫描范围缩到 `L3_*`**：`tools:151-154`、§8 L221。修法：扫 `docs/evidence/**/verdict.md` + 历史白名单；或明确「verdict 必须在 L3_*」并在 `--check` 发现目录外 verdict 时报错。
- **N-7 stub spec 可注册**：`tools:399-422`、`tests:164-175`、§4.7 L152-153。`--preregister` 只要求 family_id/spec/spec_hash，不校验五自由度、nominal、零分布、出口规则、batch_key。修法：按 §4.7 校验必需键，缺一退出 1；测试改用完整 spec。

### 建议
- **N-8** 16 位碰撞检查单向（`tools:309`）：新 16 位 lineage 与已有 12 位前缀相同不会被拒；补 `lineage_id.startswith(item)` 或统一位数。
- **N-9** `K<30` 的 suspend 未强制 `extend_K30_judge2`（`tools:234-240`）：可写 `extend_data`，与 §5 L172 不符。
- **N-10** `judge_seq=2` 的 eliminate 在 DSR≥0.85、p≤0.05、veto=none 时不报错；`judge_seq=1` 的 eliminate 在 0.80≤DSR<0.85 时也不报错（`tools:230-233`）。补状态机一致性检查。
- **N-11** RD-11 L115 的 pass 条件漏 `diag_missing=0`，与标准 §8 L223、工具不一致。
- **N-12** S-07 的「平均仓位∈[0,1]、最大仓位≤1.0」对纯多头恒真，只有残余 `|β|≤0.10` 有判别力；S-09 的 `--dir` 生产限制未强制。
- **N-13** 测试未覆盖闭环条件：无 K<30 pass、空 accepted 清单、空族表、默认 `L3_*` 扫描、`K_seg`、`B/batch_key`、完整 spec；`test_cli_verdict_seq2_allowed` 固化 n_trials=1，`test_canonical...` 固化 stub spec，`test_non_schema...` 用 `explicit=True`。
- **N-14** disposition 与 registry L438 的「15 条全部修 / append-only 族表并校验 n_trials」是过度声明；应按实际状态改为「5 条闭环、10 条未闭环/部分」，并注明族表由人工维护。

## 四、处置质量

- 过度声明：15 条全部标「采纳」，实际只有 5 条完全闭环；B-06/B-07/B-09 是「建空文件/改措辞」，不是机械闭环。
- 空文件不是修复：`l3_families.json` 空导致第一条 verdict 必失败；`accepted_signals.json` 空导致 V3 永远未执行，但工具仍可接受 pass。
- 只读工具 vs append-only 族表：标准 L220 说工具只读，B-09 要求 append-only；人工改 JSON 不是 append-only，也无法审计。
- 测试副作用：15 项测试覆盖了合法路径和部分 schema 错误，但恰好没有覆盖上述闭环条件；其中两条测试把 bug 固化为预期行为。
- 正确的地方：标准已降为 DRAFT；B-01/B-04/B-13/B-15 的修复是实质性的；B-04 的成本配对数学正确；B-15 的复权口径已写死。

## 五、局限
只读复核，未执行测试/回测；未计算 commit/spec_hash；不评价阈值高低（0.85/0.80/0.95/0.05 未动）；不修改任何文件。
