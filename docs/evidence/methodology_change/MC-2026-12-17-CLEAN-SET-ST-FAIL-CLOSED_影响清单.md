# 口径变更影响清单：MC-2026-12-17-CLEAN-SET-ST-FAIL-CLOSED

- `change_id`: `MC-2026-12-17-CLEAN-SET-ST-FAIL-CLOSED`
- 生效日：2026-12-17（合并评审补丁即生效）
- 变更位置：`src/data/quality/clean_set.py::EligibilityEngine.eligible`
  与 `::monthly_availability_counts`（经 `_st_excluded` 统一判定）
- 变更性质：**洁净集成员判定口径**变更，不改行情/ST 数据，不改阈值与选股信号。

## 变更前后差异

| 项 | 变更前 | 变更后 |
|---|---|---|
| `exclude_st` 且 `_st_status` 为 `None`（ST 区间未覆盖当日） | 放行，仅记诊断 `pending_st_history` | 若该标的**曾有 ST 区间**，剔除并记 `st_unknown_excluded`（fail-closed） |
| 从无 ST 记录的标的 | 放行 + `pending_st_history` | 不变，仍放行 |
| `_st_status` 为 `True`（确证 ST） | 剔除 `st_confirmed` | 不变 |
| `_st_status` 为 `False`（确证非 ST） | 放行 | 不变 |
| 月末可用池 standard 计数 | 只剔 `status is True` | 与 `eligible` 同口径，`None` 且有 ST 历史也剔除 |
| `full` 档 | 不做 ST 过滤 | 不变 |

代码落点（合并补丁内）：

- `src/data/quality/clean_set.py`：新增 `ST_REASONS['st_unknown_excluded']`；
  新增 `_st_excluded()`，并在逐票 `eligible()` 与月末计数两处统一调用；
  `exclude_st` 为真且 `info.st_intervals` 非空、`status is None` 时 fail-closed。
- 变更理由：曾有 ST 的标的在 ST 区间表未覆盖的日期无法证明「非 ST」，
  继续放行会与选股/风控的 fail-closed 口径不一致，可能把历史 ST 股放进洁净集。

## 影响范围

- 影响 `standard` / `strict` 两档洁净集成员与 `monthly_availability_counts`
  的 standard 计数；`full` 档不受影响。
- 影响面是**成员集合收缩**：仅在「曾有 ST 区间 + 当日 ST 覆盖缺失 + 开启
  `exclude_st`」时发生，从无 ST 记录的标的不受影响。
- 洁净集三件套为 staging 快照（`_staging/clean_snapshots_20261112/`），
  不重写正式数据表；输入表 `st_intervals`、`quotes_stock` 本身未改。
- 下游：任何用 `standard`/`strict` 洁净集筛样本的研究（因子截面、选股回测、
  分层统计）在覆盖缺口日期上可能少票。

## 受影响历史结论

| 结论/产物 | 生成日期 | 处置 | 说明 |
|---|---|---|---|
| 2026-12-17 之前生成的 `eligibility_*.parquet` / `timeline` / `summary` 快照 | 2026-12-17 前 | **待复核** | 若含「曾有 ST + ST 覆盖缺口」标的，成员会减少；未逐一重跑前不得宣称与旧快照等价 |
| 用 `standard`/`strict` 洁净集筛样本的因子、选股、回测结论 | 2026-12-17 前 | **待复核** | 需按新口径重建洁净集后重跑，或在结论中标注旧口径 |
| `full` 档可用性结论 | 任意 | 仍适用（不重跑） | 本次未改 full 档 |
| 确证 ST / 确证非 ST 的判定 | 任意 | 仍适用 | 两分支逻辑未变 |

## 需重跑项与可复跑命令

```bash
# 1) 洁净集口径回归（离线，合成数据）
QUANT_TEST_FORCE_OFFLINE=1 python -m pytest tests/test_clean_set.py -q

# 2) 重建快照（有本地列存时；默认落 _staging，不写正式层）
python -m src.data.quality.clean_set build --as-of 2026-12-17

# 3) 单票单日复核（示例：曾有 ST、当日覆盖缺口）
python -m src.data.quality.clean_set check --code <ts_code> --date <date> --tier strict
```

- 回滚：把 `eligible()` 中 `status is None` 分支的
  `if info.st_intervals: return False, ['st_unknown_excluded']` 删除，并把
  `monthly_availability_counts` 的 `_st_excluded(...)` 改回 `status is True`；
  无需回滚数据。回滚后本清单「待复核」项按旧口径重读。

## 证据

- `src/data/quality/clean_set.py`（`_st_excluded`、`ST_REASONS`）
- `tests/test_clean_set.py`（离线回归；含 ST 覆盖缺口 fail-closed 用例）
- 本清单：`docs/evidence/methodology_change/MC-2026-12-17-CLEAN-SET-ST-FAIL-CLOSED_影响清单.md`
- 登记：`config/methodology_change_registry.json` 同名 `change_id`
