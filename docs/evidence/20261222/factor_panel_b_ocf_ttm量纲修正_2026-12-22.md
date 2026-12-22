# factor_panel `b_ocf_ttm` 量纲修正（TODO-0077，2026-12-22）

## 一、结论

`factors/factor_panel.parquet` 的 `b_ocf_ttm` 原公式多除 1e4，整列小 1e4（旧中位 2.57e-6）。
2026-12-22 改为 `operating_cf_ttm / total_mv`（元 / 元），全表 15,973,894 行 / 5,735 只已恢复真实量纲
（新中位 2.57e-2），行集合、空值集与其余 11 列零变动；下游全部按排名/分位消费，无需同步改。

## 二、口径判定与依据（为什么去掉 1e4，而不是改分母）

| 项 | 结论 | 证据 |
|---|---|---|
| `valuation_daily.total_mv` 单位 | **元** | `000001.SZ` 2026-12-01 `total_mv=2.3598e11`（≈2,360 亿元，与平安银行实际市值同量级）；`tools/event_buy_points_study.py:423` 明写「total_mv 单位：元」；`src/quant/learning/data.py:203` 用 `total_mv / 1e8` 得亿元 |
| `cashflow.operating_cf` 单位 | **元** | `000001.SZ` 2025 年报（end_date 2025-12-31）`operating_cf=3.15858e11`（≈3,158 亿元） |
| 目标口径 | 无量纲比率 `OCF_TTM / 总市值` | `FACTOR_SPEC` 与 `src/quant/strategy_lab/fields.py:163-166` 均写「经营现金流TTM / 总市值」；`src/data/dataset_contracts.py:1504` units 记 `b_ocf_ttm=小数` |
| 同口径对照实现 | `v_cfp = operating_cf__ttm / total_mv`（无 1e4） | `src/alpha/factors/research_candidates.py:455-460`，数据源同为 `valuation_daily.total_mv` |
| 量纲关系（旁证） | 同表 `ep=1/pe`、`bp=1/pb` 均为 O(1) 小数；`b_ocf_ttm` 恢复后中位 2.57e-2、p25/p75 = 0.2%/6.5%，与现金流收益率同量级 | 见下表分配 |

因此 1e4 是「把元误当万元」的重复折算，**去掉 1e4**（改分母为 `total_mv`）即正确；
不存在「估值表真是万元」的分支：若真是万元，`total_mv` 与 `close × total_share` 无法对上。

## 三、重建范围与分布对照

- 范围：**整表一列** `b_ocf_ttm`（18,189,252 行 / 5,820 只 / 8,853 个信号日），按当前三表重算；
  行集合、`roe_ttm`/`accruals`/`gross_margin`/`ep`/`bp`/`dy`/`equity_basis`/`industry_l1`/`ep_ind_pct` 未改（越界改动 0 行）。
- 耗时：22.6s（含 487 MB 整表备份、全量重算、落盘与读回对拍）。
- 空值：2,215,358 → 2,215,358，**空值集逐行不变**（2026-12-16 的上市前窗口屏蔽与缺失口径原样保留）；
  「重算为空但旧值非空」的行数 0，未触发 `旧值×1e4` 回退。

| 分位 | 修正前 | 修正后 | 比值 |
|---|---|---|---|
| p01 | -2.56e-05 | -0.256 | 1e4 |
| p05 | -6.53e-06 | -0.0653 | 1e4 |
| p25 | 2.17e-07 | 0.00217 | 1e4 |
| 中位 | 2.57e-06 | 0.0257 | 1e4 |
| p75 | 6.51e-06 | 0.0651 | 1e4 |
| p95 | 2.02e-05 | 0.202 | 1e4 |
| p99 | 4.85e-05 | 0.485 | 1e4 |
| min / max | -1.03e-03 / 1.51e-03 | -10.3 / 15.1 | 1e4 |

逐值对拍：新值 / 旧值的最大相对偏差 **3.64e-16**（仅浮点舍入），即**纯量纲恢复，经济含义不变**
（符号、排序、分位归属、跨标的相对高低全部保持）。

## 四、下游核对（逐处）

| 位置 | 用法 | 是否受量纲影响 | 处理 |
|---|---|---|---|
| `tools/b_topn_picks.py:87-103` | `b_ocf_ttm > 0` 过滤 + 行业内降序取前 2 → 前 50，等权 `weight` | 否（只用符号与排名；权重等权） | 不改 |
| `src/backtest/strategies/b_topn_strategy.py:115-125` | 取 `cfp_ttm` 列，`> 0` 参与排名 | 否（同上） | 不改 |
| `src/quant/strategy_lab/panels.py:68` / `fields.py:163` | `cfp_ttm → b_ocf_ttm`，经 `pct_rank` 入策略 | 否（分位对线性缩放不变） | 不改 |
| `src/quant/strategy_lab/panels.py:71-73` | `VALUE_FACTORS`/`QUALITY_FACTORS` 合成分 | 未含 `cfp_ttm` | 不涉及 |
| `src/data/dataset_contracts.py:1504` | units 记 `小数` | 修正后一致（原来反而不符） | 不改 |
| `src/alpha/factors/research_candidates.py:455-460` | 自带 `v_cfp`，同口径无 1e4 | 修正后两处终于一致 | 不改 |
| 全仓检索 `cfp_ttm[<>]` / `b_ocf_ttm[<>]` 阈值、`config/*.json` | 无绝对阈值、无基准值 | 否 | 不改 |

`docs/evidence/20261216/*` 里的 `2.94e-4`、`8e-6` 一类数字是**旧量纲的历史证据**，按只增不改留档；
本文件是其量纲换算后的正式口径。`docs/数据地图.md/.csv` 的 `factor_panel` 指纹行由日更 `datamap`
步骤下一轮刷新（当前 `--check` 另有 margin_detail / st_daily / 入口计数三项他人改动造成的漂移，不属本单）。

## 五、复跑命令

```powershell
# 代码与单测
.venv\Scripts\python.exe -m pytest tests/test_factor_panel_units.py -q
# 只读重算对照（dry-run：建备份目录后不写盘）
.venv\Scripts\python.exe tools/_oneshot/rescale_factor_panel_bocf_20261222.py
# 正式落盘（备份 → 重算 → 对拍 → write_dataset + manifest）
.venv\Scripts\python.exe tools/_oneshot/rescale_factor_panel_bocf_20261222.py --apply `
    --allow-standalone --standalone-reason "b_ocf_ttm 量纲修正（TODO-0077）：元/元"
```

机器可读结果：`work/factor_panel量纲修正_2026-12-22.json`（不入库）。
备份：`data/local_store/factors/_backup/factor_panel_20261222_212656/`（含 `backup.json` 与回滚命令）。
