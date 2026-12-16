# 剩余表语义声明报告（2026-11-30 第 4 轮）

实测来源：`docs/evidence/semantic_round4/measure.json`（全表行数、日期范围、逐列空值率、数值中位数、主键重复数）。

## 覆盖结果

- 47 张数据集契约表全部声明语义，未声明从 31 张降为 **0** 张（另有 factor_panel、universe_layers 两张仅语义、表契约待补）。
- 空值上限按「实测空值率 × 1.5」取整（键/日期列为 0），推不出的一律不写。
- 更新频率沿用表契约既有 `update_frequency`；PIT：事件/区间/日频表为 True，当前快照类（stock_basic、fund_basic、etf_pool、etf_fee、universe_exclusions）为 False。

## 主键实测

所有新声明主键均先跑唯一性（`GROUP BY pk HAVING count>1`）：

- 唯一、已写入：limit_daily、macro_market_margin、st_coverage、st_supplement_*、fund_dividend、events、stock_shares、suspension_daily、new_share、name_history、fund_corporate_actions、etf_pool、stock_basic、cn_* 曲线、futures_continuous、futures_contracts、futures_roll_events、breadth_ma_daily、session_ledger、index_valuation、etf_fee、fund_share_change、fund_adj_factor、fund_basic、st_namechange_intervals_tushare。
- **有重复、未写主键（不改数据）**：
  - `universe_exclusions`：候选 `(ts_code, asset_class, reason_code, detected_at)` 重复 24 组。
  - `st_daily_intervals`：候选 `(ts_code, start_date)` 重复 1,930 组。

## unit=unknown 待人工确认（9 列 / 5 表）

| 表 | 列 | 实测线索 |
|---|---|---|
| fund_dividend | cash_amount | 中位数 0.0259，P99 量级 <1；无法区分 元/份 与 元/10份 |
| cn_bond_index | value | 中位数 148.2，量级 100–200；无法区分 元 与 指数点 |
| futures_continuous | close_raw / settle_raw / close_adj | 中位数 2573.4；股指为指数点、商品为元/吨，按品种混合 |
| futures_contracts | multiplier | 中位数 300（股指），商品为 10 等；单位随品种变化 |
| futures_roll_events | from_close_prev_day / to_close / from_close_same_day | 中位数 2217/2195/2205；同上，品种口径混合 |

## 校验首跑

- 全量语义增量校验（49 条规则）：0 error、0 warning。
- A11：info 1,183 行（976 行已知缺口已登记）；A12：error 级 0；A13：error 级 0；A14：error 级 0。
- 测试：`tests/test_semantic_contracts.py` 7 项通过。
