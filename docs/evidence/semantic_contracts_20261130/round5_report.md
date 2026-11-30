# 语义契约第 5 轮：主键重复归因 + 9 列单位实测（2026-11-30）

本轮只做两件事：① 归因两处主键实测重复；② 判定 9 列单位。
结论：两处重复均判定为「设计使然」（多事件 / 多来源），**改主键定义、0 删行、未改任何数据**；
9 列中 3 列判定落地、6 列保持 `unit_unknown`。

实测脚本与明细：`work/semantic_round5/`（`diag_dups.py`、`diag4.py`、`diag_fund_unit.py`、
`diag_units2.py`、`verify.py`；日志 `*_full.log`、`fund_cash_unit_check.csv`）。
契约改动：`src/data/dataset_contracts.py` `_round4_rules()` 的 specs。

---

## 一、`universe_exclusions`：24 组 → 多事件，非写重复

- 表 2,047 行，`detected_at` 全表唯一值 `2026-11-27`（单次快照）。
- 旧候选主键 `(ts_code, asset_class, reason_code, detected_at)` 重复 **24 组 / 95 行**。
- **全列完全重复行 = 0**。组内差异字段：`last_trade_date`(24 组全差)、`reason_text`(24)、
  `expected_rows`/`missing_rows`(21)、`actual_rows`/`severity`(0 差)。
- 判定：一个 `(ts_code, 资产类, 原因)` 下允许多个**独立事件**，靠事件锚点日区分：
  - `bad_price_jump` 的锚点是跳变日（如 `160311.SZ` 2007-05-11 与 2007-05-28 两条孤立跳变）；
  - `internal_gap` 的锚点是缺口左沿（如 `880641.SH` 有 7 段缺口：
    2019-09-17、2024-02-20、2024-09-30、2024-11-06、2025-02-07、2025-04-22、2025-06-24）；
  - 24 组即 24 个「同票同原因、不同事件日」的组合，非写入重复。
- 建议/已落地主键：`(ts_code, asset_class, reason_code, last_trade_date)` → 实测 **0 重复**。
  - `last_trade_date` 可空 251 行（`no_basic_info` 168 全空、`placeholder_price` 83/98 空），
    这些空锚点每 `(ts_code, 资产类, 原因)` 仅 1 行，组合仍唯一（分组含空值校验 0 重复）。
- 去重：**否**。影响行数 **0**。

## 二、`st_daily_intervals`：1,930 组 → 多来源证据，非按日展开

- 表 16,679 行，列为 `ts_code/name/start_date/end_date/ann_date/flag/source`，**无 `trade_date` 列**，
  本身是「区间证据表」，不是逐日面板 → **不是按交易日展开**，`(ts_code, date)` 天然多行的假设不成立。
- 旧候选主键 `(ts_code, start_date)` 重复 **1,930 组 / 3,868 行**；组规模：2 行 1,922 组、3 行 8 组。
- 组内 `source` 组合（即重复来源）：
  | source 组合 | 组数 |
  |---|---|
  | szse_change_name + tushare_namechange | 1,269 |
  | cninfo_notice + tushare_namechange | 400 |
  | tushare_namechange + tushare_namechange_reviewed | 200 |
  | tushare_namechange + tushare_namechange（同源占位行） | 31 |
  | cninfo_notice + cninfo_notice | 17 |
  | cninfo_notice + cninfo_notice + tushare_namechange | 8 |
  | snapshot_anchor + tushare_namechange | 4 |
  | cninfo_notice_dated + tushare_namechange | 1 |

  例：`000003.SZ` 2000-05-09 有 `szse_change_name`（name 空）与 `tushare_namechange`（ST金田A）两行；
  `600136.SH` 2023-04-28 有两条 `cninfo_notice`（一条 end<start 的倒挂）+ 一条 tushare，共 3 行。
- 与 `st_daily` 的关系：`st_daily` 是**下游逐日面板**（`trade_date×ts_code`，实测 0 重复），由本证据表
  派生；本表是区间粒度的**来源证据**，两者不同粒度，**不构成冗余**。重复全部发生在本表内部（多来源留存）。
- 判定：**设计使然**（保留每条来源的区间作为 provenance）。不应改为按日粒度主键。
- 建议/已落地主键：`(ts_code, start_date, name, end_date, source)` → 实测 **0 重复**。
  - `name` 是区分「同源占位行（name 空）/ 实名行」的判别列；`end_date` 区分同一来源不同终点
    （含 25 条 cninfo 倒挂区间 end<start）；`source` 区分不同来源。`name`/`end_date` 可空，分组含空值仍唯一。
- 去重：**否**（`source` 多版本是设计）。影响行数 **0**。
- 旁证问题（本轮不改）：25 条 `cninfo_notice` 倒挂区间（end<start）为解析噪声，因 start>end 不覆盖任何
  交易日，对下游无影响；已记录待后续专项清理，本轮不删。

---

## 三、9 列单位：判定 3 列，保留 6 列 unknown

### 已判定写入契约（3 列）

| 表.列 | 判定 | 证据 |
|---|---|---|
| `fund_dividend.cash_amount` | **元/份** | 因子公式 `(prev_close-cash_amount)/prev_close` 直接与价格同尺度；对齐 qfq 因子实际跳变日，`unit_div=1` 时中位相对误差 **0.000000**、99.9% 样本 <1%，`unit_div=10`（元/10份）中位误差 1.3% → 排除 元/10份。n=3,406 |
| `cn_bond_index.value` | **指数点** | 三类中债指数（固定利率国债/国债总/国开行总）均从 ~100 起、平滑升至 ~255；日收益 \|r\| 中位 6.4bp、无到期收敛到 100 的形态 → 指数点位（非债价 元/百元） |
| `futures_contracts.multiplier` | **合约乘数** | 与交易所官方乘数逐品种对账一致：IF/IH=300、IC/IM=200、T/TF/TL=10000、TS=20000（均为常数）。注意：AG/SC 共 302 行 multiplier 为空（数据完整性缺口，非单位歧义） |

### 保持 `unit_unknown`（6 列，随品种变化，无法给单一单位）

`futures_continuous.close_raw/settle_raw/close_adj`、`futures_roll_events.from_close_prev_day/to_close/from_close_same_day`。

- 量级随品种混合（`close_raw` 全表中位 2573，但按品种：T/TF/TS/TL≈100、SC≈507、IH≈2712、IF≈3616、
  AG≈4534、IC≈6070、IM≈6438）。
- 交叉验证（排除数据错位）：
  - `close_adj / close_raw` 恒等 1.000000（std 3e-15）→ `close_adj` 与原始价同尺度，**未做复权调整**；
  - `futures_roll_events.return_pct` 与 `(to_close/from_close_prev_day-1)*100` 逐行相等（max|diff|=0）；
    `roll_gap_pct` 与 `(to_close/from_close_same_day-1)*100` 逐行相等（max|diff|=0）→ 三价格列同尺度。
- 品种→报价单位映射（源自 `futures_contracts.quote_unit`，可直接复用）：

  | variety | quote_unit | per_unit | 价格单位解释 |
  |---|---|---|---|
  | IF/IC/IH/IM | 指数点 | 1 | 指数点 |
  | T/TF/TL/TS | 人民币元 | 1 | 元（每百元面值净价） |
  | SC | 人民币元/桶 | 1000 | 元/桶 |
  | AG | 人民币元/千克 | 15 | 元/千克 |

- 建议（待人工确认）：单列无法承载「随品种」的物理单位；推荐在读数/契约侧附「variety→quote_unit」映射
  （或新增 `quote_unit` 列承接），而非给 `close_raw/settle_raw/...` 硬填某一个单位。
  在此之前保持 `unit=unknown`，**不以单一单位冒充**。

---

## 四、验证与回滚

- 契约改后实测：`universe_exclusions` 新主键 0 重复；`st_daily_intervals` 新主键 0 重复；
  `semantic_inventory()['unit_unknown']` 由 5 表 9 列降为 2 表 6 列。
- 测试：`tests/test_semantic_contracts.py` **7 项通过**（已同步更新 universe_exclusions /
  st_daily_intervals 主键断言与 3 个单位断言）。
- 数据：**未删除/未修改任何行**（两处均为改主键定义），故未生成数据 `.bak`；回滚只需回退
  `dataset_contracts.py`（git），数据侧无变更。
