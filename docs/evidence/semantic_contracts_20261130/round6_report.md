# 语义契约第 6 轮：15 张表 units 补齐（2026-11-30）

本轮只补 units 声明，不改列、不改主键、不动数据。
准入缺项 **17 → 2**（`tools/check_dataset_admission.py`，D2 缺 0），
剩余 2 表为第 5 轮已定性「单位随品种变化」的期货价格列，继续保留 `unit_unknown`。

## 一、判定依据

三类证据，均不靠猜：

1. **字段自身物理含义 + 实测量级**：逐表读最新分区，看数值列中位数/极值/空值（命令与第 5 轮同法）。
2. **生成代码/manifest 口径**：`state_vector_daily` 直接采用 `tools/build_state_vector.py`
   manifest `units` 段的现成口径；`suspension_daily.run_len/run_pos` 取自
   `src/data/quality/extended_builders.py` 的缺口遍历逻辑（连续缺失交易日计数、组内 1 基偏移）。
3. **dtype 即语义**：Date→日期、Datetime→时间戳、Boolean→布尔、字符串枚举列→枚举。

不承载物理量的标识/自由文本列（`ts_code`、`name`、`evidence`、`note`、`run_id`、
`evidence_path`、`change_reason` 等文本）不赋单位，也不列 unknown——它们不是「判不出单位」，
而是没有物理单位，避免用「个/元」等冒充。

## 二、写入的 units（要点）

| 表 | 关键单位 |
|---|---|
| `state_vector_daily` | 六维原值：`val_earn_yield/sent_ff_turnover/breadth_ma20/lev_margin_buy_ratio`=%（实测中位 4.6/2.0/47.2/8.3，0~100 与 ×100 口径一致）；`valuation_erp`=pp；`trend_er20`=小数（0~1）；`style_large_small_20d`=pp；`*_q`=%；`sent_ff_coverage/val_pe_coverage/sent_ff_ffill_share`=%；`val_n_codes/sent_n_codes`=只；`dims_*`=个；`quality_flags`=枚举 |
| `suspension_daily` | `run_len`=交易日（连续缺失交易日数，实测 1~1899）、`run_pos`=交易日（组内 1 基偏移）、`is_suspended`=布尔、`confidence`=枚举 |
| `implied_suspension` | 三个布尔标记=布尔、`reason/asset_class/source`=枚举、`detected_at`=时间戳 |
| `st_daily` | `trade_date`=日期、`status/source`=枚举 |
| `st_intervals` / `st_supplement_intervals` | 起止日=日期、`flag/precision`=枚举、`is_open_ended`=布尔、`fetched_at/raw_fetched_at`=时间戳 |
| `st_coverage` / `st_supplement_coverage` | 覆盖起止=日期、`source`=枚举、`fetched_at`=时间戳 |
| `name_history` | 三个日期列=日期、`change_reason/source`=枚举、`fetched_at`=时间戳 |
| `stock_basic` | `list_date/delist_date`=日期，其余分类列=枚举 |
| `session_ledger` | 日期列=日期、`status/kind/source`=枚举、`unresolved`=布尔 |
| `trading_calendar` | `trade_date`=日期（全表唯一列） |
| `fund_basic` | `id`=序号（实测 1..2648 连续唯一，代理主键）、日期=日期、`created_at/updated_at`=时间戳、`is_tradable`=布尔、分类列=枚举 |
| `st_namechange_intervals_tushare` | `st_flag`=布尔（全 True）、起止=日期、`st_type/source`=枚举 |
| `st_daily_intervals` | 三个日期列=日期、`flag/source`=枚举 |

## 三、准入前后对比

```
改前：47 数据集 | 通过 30 / 缺项 17 | D2 缺 15
改后：47 数据集 | 通过 45 / 缺项 2  | D2 缺 0
```

剩余 2 条（非本轮缺项）：`futures_continuous.close_raw/settle_raw/close_adj`、
`futures_roll_events.from_close_prev_day/to_close/from_close_same_day`。
依据第 5 轮实测，同一列在不同品种上分别为指数点/元/元每桶/元每千克，
单列无法承载单一单位，保持 unknown，待接 `variety→quote_unit` 映射后再定。

## 四、验证与回滚

- `tests/test_semantic_contracts.py`、`tests/test_dataset_admission.py` 共 13 项通过。
- 数据：未读写任何数据行；回滚只回退 `src/data/dataset_contracts.py`（git）。
