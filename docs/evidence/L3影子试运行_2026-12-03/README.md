# L3 影子试运行证据（真实数据，2026-12-03）

- 依据：`docs/回测验收阶梯_L3_单信号检验标准.md`。判定统一调用 `tools/l3_judge_model.py`，统计阈值未做任何改动。
- 本目录是可复现证据，不是研究结论：两条链路均按文档状态机真实跑出，未使用模拟数据，未为凑状态而构造退化信号。

## 一、产物清单

| 文件 | 内容 |
|-|-|
| `run_l3_shadow.py` | 复现脚本（门禁 + 预注册 + 窗口 + DSR/经验 p + B.2 诊断 + `l3_judge_model` 判定） |
| `run_result_510050.SH_MA200.json` | 链路一完整结果与 evidence 字段 |
| `run_result_601318.SH_MA200.json` | 链路二完整结果与 evidence 字段 |
| `preregistration_510050.SH_MA200.json` / `preregistration_601318.SH_MA200.json` | 两次预注册（14 键、`spec_hash`、`family_id`、根血脉） |
| `scan_stocks.py` | 个股池负向扫描脚本（证「未出现不可估计」） |

## 二、链路一：510050.SH MA200（首判淘汰）

| 项 | 值 |
|-|-|
| 标的/数据 | `data/local_store/quotes/fund/sh/510050.SH.parquet`，2010-01-04 ~ 2026-12-02 |
| 窗口 | `T_eff=4106`、`K_full=K=195`、`K_void=0`、`K_seg=70/58/67`、`tail_days=11`、`M=4065` |
| `spec_hash` | `273f471566804c595c95e8a4aeba0e7e5472804d38470f270c1f2fd7bbec08a4` |
| `family_id` | `c5be2af8c8cdb90b7d52d4b5551478487844120ea136ae164b8ee9432c635df9` |
| `root_lineage_id` / `lineage_id` | `273f47156680` / `6dfba4d8d629` |
| `family_snapshot_hash` | `44e67d0deef7332d3f41a8e68e068ec5ae111b0c18b94b1bc2907c92667d8b57` |
| `DSR` / `p_empirical` | 0.693962 / 0.427146（stage1-500，去重 500） |
| 判决 | `judge_seq=1`、`rerun_index=1`、`n_trials=1`，`NONE→ELIMINATED`（淘汰第 8 条，DSR<0.80） |

与文档一致：`2.7.3` 三条恒等式成立（195=195−0；70+58+67=195；0=0）；`3.1/3.4` 数据充足；`3.2` 第 8 条；`0.1/0.3` 首判可为 ELIMINATED 并占序号 1。DSR 门禁（`2.1` 四行对拍 + N=1 零基准样例 0.947587）5 项全过，最大偏差 0.000965。

## 三、链路二：601318.SH MA200（挂起后重判）

| 项 | 值 |
|-|-|
| 标的/数据 | `data/local_store/quotes/stock/sh/601318.SH.parquet`，2010-01-04 ~ 2026-12-02 |
| 窗口 | `T_eff=4052`、`K=192`、`K_seg=67/58/67`、`M=4011`，数据充足 |
| `spec_hash` | `4a8534e1c972e43ac4aa6d153f53eded9aa2c1003c0087772c3f20a7a90c94d2` |
| `family_id` | `600b1dcb006a5249cbaa6ff7db2b253e5aee0703643a81e12d39ac3edbf5aef5` |
| `root_lineage_id` / `lineage_id` | `4a8534e1c972` / `848b1e230940` |
| `family_snapshot_hash` | `6b25958c74ae82234184281a55dccf69f3df0d5ef678d7dd4cbf32d9c7ebee6e` |
| 首判 | `DSR=0.846420`、`p=0.502994` → `SUSPENDED`（`3.3`：数据充足、诊断齐全、未重判过、0.80≤DSR<0.85） |
| 重判 | `classify(rejudged=True)` → `ELIMINATED`（淘汰第 9 条） |
| 序号与计数 | `judge_seq=1`（重判不新增）、`rerun_index` 1→2、`n_trials=1`（同哈希不增加） |
| `state_change` | `NONE→SUSPENDED`、`SUSPENDED→ELIMINATED` |

与文档一致：`0.3` 第 6 条（重判仅由 SUSPENDED 触发、沿用原序号、`rerun_index` 递增）、`3.2` 第 9 条（重判仍未达标按淘汰第 9 条）、`3.3` 挂起条件；与样例 H1 同结构，差别仅 H1 重判达标转 PASS，本链路重判未达标转 ELIMINATED。

## 四、重开分支：未覆盖，已知限制

- **未找到合法的真实重开案例**。第 7 条要求真实试验的 DSR「点估计无定义 / 尾概率无定义 / 协方差不可逆」。
- 个股池扫描（`scan_stocks.py`，506 只 × MA60/120/200，共 1518 个真实试验）：25 个落挂起带 `[0.80,0.85)`，**0 个不可估计**。
- 当前数据与择时实现下，可合法触发第 7 条的条件只可能是：
  1. 某标的在 2010-01-01 至数据截止全样本内信号恒为 0，净收益序列恒 0（`std=0`，点估计无定义）；
  2. 可行平移量 `M<1`——但 `3.4` 已将其判为数据不足，不走第 7 条；
  3. 横截面实现出现奇异协方差（协方差不可逆）。
- 以上三种均未在真实数据中出现；人为构造退化信号以凑「不可估计」属违规，故未执行。**重开分支目前仅由 `tests/test_l3_judge_replay.py` 的判定器用例覆盖**，真实链路尚未覆盖。

其他限制：本证据把文档限定于「指定 ETF」的择时探针扩到个股（仅用于覆盖状态机，不构成研究结论、不入已接受清单）；作废窗口记 0（ETF/个股未退市，停牌仅按行情连续性判断）；空仓收益与 25bp 成本敏感性未接线；人工复核未执行。

## 五、复现命令

在仓库根目录执行（脚本自动定位仓库根；门禁不过会断言失败）：

```powershell
.venv\Scripts\python.exe "docs\evidence\L3影子试运行_2026-12-03\run_l3_shadow.py" 510050.SH 200
.venv\Scripts\python.exe "docs\evidence\L3影子试运行_2026-12-03\run_l3_shadow.py" 601318.SH 200
.venv\Scripts\python.exe "docs\evidence\L3影子试运行_2026-12-03\scan_stocks.py"
```

预期：两次运行分别得到上表的 `spec_hash`、`DSR`、`p_empirical`、`judge_seq`、`rerun_index` 与状态迁移；`scan_stocks.py` 输出 `HITS_SUSPEND 25`、`UNCOMPUTABLE 0`（抽样随文件系统排序固定）。
