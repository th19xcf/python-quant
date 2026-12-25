# MC-2026-12-26-EXCL20-CONSTRUCTION 影响清单

**变更**：新增一种组合构造——「同源剔除」（同一底池、按信号剔最差 X=20%、其余等权），并按该构造登记两条 L3 判决（EP `879bbfeed5fb`、vol60 `60a2a11a6a66`，`n_trials=2`，DSR 取 N=2）。
**未变更**：252 交易日年化轴、同池等权基准（`tools/benchmark_equal_weight.py` 未改一行）、16.5bp 单边成本、21 日网格与 t+1→t+22 结算、RD-11 判据阈值（DSR≥0.85 / p≤0.05 / 净超额>0 / K、K_seg≥30）、`X=20%` 预注册值。

## 一、构造定义（与既有 top-N 名义组合的差别）

| 项 | 既有 top-N（13 条判决） | 本轮同源剔除 |
|---|---|---|
| 名义组合 | `cs_top_decile_long` / `cs_topn_long`：取分值最好的 10%（或固定 N 只） | 全底池剔最差 20%，其余**全部**等权 |
| 每期持仓数 | 约底池 10% | 195 期均值 2 692.7 只（底池 3 365.8 只，剔 673.1 只） |
| 单边换手/期 | 由前十与底池差异决定，量级数倍于本轮 | EP 3.90%、vol60 8.41% |
| 成本拖累/年 | 与换手同量级 | EP 0.08pp、vol60 0.17pp |

## 二、与既有 13 条 top-N 判决不可直接比较的理由

1. **名义组合不同**：top-N 是集中多头，剔除法是「宽基减尾」，敞口与再平衡红利来源不同；同一条信号在两构造下的年化不可互相代入。
2. **持有集与基准的重叠度不同**：top-N 只保留底池约 10%，剔除法保留约 80%，与等权基准的成分交集量级相差一个数量级，超额来源（选择效应 vs 剔除效应）不可混算。
3. **成本口径可比但不同量级**：两构造都按 16.5bp×单边换手，但换手差一个量级，净超额不可直接横向排名。
4. **族与 N 不同**：`n_trials` 只在 `family_id` 内计数（跨族不合并），本轮 N=2 属新族 `l3-formal-cs-excl20-construction-v1`，不能与既有族的 N 合并去偏，也不得把本轮 DSR 与旧族 DSR 直接比大小。
5. **契约已补齐（2026-12-26，同一工单内收口）**：`tools/l3_contract.py` 的 `BENCHMARK_FIXED` 与 `tools/l3_lineage_check.py` 的 `_validate_nominal` 新增构造取值 `exclusion`（全底池等权为底、按信号剔最差 `exclude_pct` 后其余等权，须写死 `exclude_pct` / `weight_scheme` / `rank_field`），既有四个取值与字段含义未改；两条判决改用规范哈希（EP `60a2b3a4357c…`、vol60 `d6723f0b28b5…`，`sha256` 由 `l3_contract.canonical_spec_hash` 生成）并补登记 `preregister` 事件，`l3_lineage_check --check` 对这两条不再报错。原自定候选摘要保留在各 evidence 的 `spec_hash_note` 中备查。

## 三、既有判决是否受影响（结论：不影响）

| 结论/产物 | 是否仍成立 | 核对证据 |
|---|---|---|
| 既有 13 条 top-N / ts 判决的 DSR、净超额、回撤原值 | 成立，未被重算或改写 | 本次提交只对 `config/l3_families.json` **末尾追加** 2 条 verdict 事件，既有条目字节未变（`git diff --numstat config/l3_families.json` 只报新增行、删除 0） |
| 等权基准 8.4781% / 195 期 | 成立 | 自检用 `benchmark_panel` 成分重算 0.08477933629072654，与 `tools/benchmark_equal_weight.py` 逐期最大绝对差 **0.0**；与归档 8.478079% 差 0.00015pp（源数据刷新，非实现差异） |
| 基准与年化口径文档 | 成立，无需改 | 本轮未改 `tools/`、`src/`、`config/dataset_freshness_contract.json` 任何文件 |
| 既有判决的证据文件 | 成立 | `docs/evidence/**/verdict.md` 既有文件未被触碰，只新增两个目录 |

## 四、需要重跑或标注的产物

| 产物 | 影响 | 处理 |
|---|---|---|
| 既有 L3 判决与已接受清单 | 无 | 不重跑；`config/accepted_signals.json` 仍为空，本轮 pass 只落 `STATISTICAL_PASS`，不进清单 |
| L6 稳健性工具 `tools/l6_robustness.py` | 不覆盖「剔除法」构造（known-gap：L6 无该构造工具） | 不扩工具，本轮稳健性以 `work/组合构造同源剔除_2026-12-25/run_excl_disclosure.py` 披露（10%/30% + 前后分段），**披露不参与判定** |
| 抽查/报告类历史数字 | 无 | 不重跑 |

## 五、复跑命令

```powershell
.venv\Scripts\python.exe work\组合构造同源剔除_2026-12-25\run_excl_official.py
.venv\Scripts\python.exe work\组合构造同源剔除_2026-12-25\run_excl_disclosure.py
.venv\Scripts\python.exe tools\l3_lineage_check.py --check
```

## 六、证据

- 预注册（冻结）：`work/组合构造同源剔除_预注册_2026-12-25.md`，sha256 `f1af3d0bed4f2cfa46d6f947c4a9cfee37ded7042ef444d03862b42fda68c328`
- 判决证据：`docs/evidence/879bbfeed5fb_2026-12-26/`、`docs/evidence/60a2a11a6a66_2026-12-26/`
- 稳健性披露（不改判据）：`work/组合构造同源剔除_2026-12-25/稳健性披露_2026-12-26.json`
