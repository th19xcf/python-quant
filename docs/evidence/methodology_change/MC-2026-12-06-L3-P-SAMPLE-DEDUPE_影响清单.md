# MC-2026-12-06-L3-P-SAMPLE-DEDUPE 影响清单

- 变更 ID：`MC-2026-12-06-L3-P-SAMPLE-DEDUPE`
- 生效日：2026-12-06（登记即生效）
- 适用：L3 单信号/单因子检验的经验 p 零分布去重与样本受限处理
- 判据落点：`docs/回测验收阶梯_L3_单信号检验标准.md` §2.2 第 6 款、A.2 第 2 款

## 一、改了什么

1. **择时零分布按平移量去重**：`n_unique_null_samples` 记实际不同平移量数，
   `n_duplicate_null_samples` 固定 0；统计量数值相同但平移量不同不再算重复。
   横截面线仍按伪信号数值去重。
2. **B≥500 由硬门槛改为人工复核触发条件**：M<500 时枚举全部 M，按实际 M 出
   `p_empirical`，写 `sample_limited=true` 与 `p_expand_blocked`；不把 p 置 NA，
   不自动降级 `DATA_INSUFFICIENT`。带受限标记的 `STATISTICAL_PASS` 在
   `--accept-signal` 前必须完成人工复核。

量化依据（复述，无需重算）：M=100/300/499/500 的 p 95% 区间分别为
[0.040,0.119]/[0.050,0.096]/[0.054,0.090]/[0.054,0.090]，真尾 0.069 时误通过率
17.0%/7.9%/3.2%/3.2%；DSR 与 M 无关。

## 二、历史结论适用与重跑清单

| evidence | 线 | 处理 | 指标前 → 后 | 结论 |
|---|---|---|---|---|
| `docs/evidence/a8b43d5da8fd_2026-12-04` | 择时 510050.SH | 已重跑并回填统计段 | p 0.100 → 0.0481；unique 29 → 4054；dup 471 → 0；B_final 500 → 4054 | 仍 ELIMINATED（DSR 0.7045 < 0.85），不改判 |
| `docs/evidence/be41b07b35a5_2026-12-04` | 横截面 200 只 | 不重跑、不改 | p 1.000；unique 500；dup 0 | 仍 ELIMINATED（DSR 0.1246 < 0.85），不改判 |

### 择时线与预期偏差说明

按平移量去重后首档 p=0.0519，落入标准 §2.2 的临界扩样区间 [0.03,0.07]，因此
按既定规则扩样到全部 M=4054 个平移量（非 5000），最终 p=0.0481。若只看首档
500 个平移量则 p=0.0519，与「约 0.071」的预期差异来自：预期未计入首档 p 进入
扩样区间后的两段式扩样。结论仍为 ELIMINATED，不改变判决。

### 横截面 p=1.0 核验

`be41b07b35a5` 的 evidence 显示 `B=500`、`B_final=500`、
`n_unique_null_samples=500`、`n_duplicate_null_samples=0`、
`p_stage.stage=cross_section_permutation`、`p_first=1.0`，
即 500 个不同伪信号 DSR 全部 ≥ 实际 DSR 0.1246，按
`(1+500)/(1+500)=1.0` 计算。该值由真实零分布计算产生，不是历史兜底残留
（兜底会表现为 `p_empirical=NA` + `sample_limited=true` 或 B=0）。

## 三、不改动范围

- 仅 `a8b43d5da8fd` 的统计段（p/B_final/unique/dup/p_stage）与诊断值随重跑更新；
  其 `adjustment_audit` 保持已提交冻结描述不变。
- 横截面 `be41b07b35a5` 及其它 evidence 不改动。
- `DSR`、三段切分、硬否决、`n_trials` 口径不变。

## 四、复跑方式

```powershell
.venv\Scripts\python.exe tools\l3_pipeline.py `
  --bundle docs/evidence/l3_scale_2026-12-06/bundle_formal.json `
  --out-dir work/l3_p_rerun --mode formal
```

定向校验：

```powershell
.venv\Scripts\python.exe tools\l3_verdict_writer.py --check docs/evidence/a8b43d5da8fd_2026-12-04/verdict.md
.venv\Scripts\python.exe -m pytest tests/test_l3_stats.py tests/test_l3_contract.py tests/test_l3_lineage_check.py tests/test_l3_pipeline.py tests/test_l3_crosscheck.py -q
```
