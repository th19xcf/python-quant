# 涨跌停 73 行重建 / 3 只缺除权日 / 30 条中 9 条公司行为 复核（2026-12-12）

只读复核 + 有证据才写。本轮**未写入任何 `limit_daily` / `stock_dividend` / 因子数据**：
73 行中原可本地重建的 24 行已于 2026-12-11 重建并落在现行表内，其余 49 行与 2 只缺
除权日、9 条公司行为均**核不到交易所原始依据**，按硬约束标 known-gap，不臆造、不占位。

## 一、73 行重建后状态（`docs/evidence/limit_fix_20261202/residual_73.csv`）

逐行对照现行 `meta/limit/daily` 后状态（明细 `limit_73_status_20261212.csv`）：

| 状态 | 行数 | basis | 说明 |
|---|---:|---|---|
| 已重建、收盘在带内 | 22 | `board` | 行情 `pre_close` 为交易所除权调整后前收，按板块幅度复算，收盘落带内 |
| 已重建、收盘在带内 | 1 | `cash_div_ex_reference` | 000776.SZ 2010-05-07，交易所除息参考价 41.58（TD-A-17） |
| 已重建、收盘在带内 | 1 | `share_change_derived` | 000536.SZ 2014-09-25，交易所除权参考价 30.16（TD-A-17） |
| known-gap：缺参考价 | 32 | `g_share_unresolved` | 股改/重整/未登记除权，本地与行情均无对价或参考价 |
| known-gap：缺参考价 | 17 | `resume_reference_reset` | 长停/重整复牌首日，交易所重设参考价，行情 `pre_close` 仍为停牌前收盘 |
| **合计** | **73** | | **24 已重建、全部在带内（0 越界）；49 known-gap** |

- 24 行已重建且 `close` 全部落在 `[limit_down-0.005, limit_up+0.005]`，无一条
  `rebuilt_out_band`；本轮不改这 24 行，也无其它历史行被触碰。
- 49 行**不可用本地数据重建**：逐行核对行情 `pre_close` 与 `limit_daily.prev_close`
  完全相等（`pre_vs_prev=0`），即行情也未对这些事件做除权调整；用该前收推出的
  涨跌停带不含当日收盘（股改/复牌参考价被交易所一次性重估）。缺证据逐行列于
  `known_gap_49_limit_rows.csv`（需交易所当日除权参考价 / 股改重整对价公告）。

## 二、3 只缺 `ex_date`

| 代码 | 结论 | 依据 |
|---|---|---|
| 920138.BJ | **已完成** | `stock_dividend` 带 `ex_date=2026-12-10 / record_date=2026-12-09`；行情 2026-12-09 收 25.85 → 2026-12-10 `pre_close=25.50`（差 0.35=每股分红），`stock_adj_factor` 2026-12-10 起 qfq 0.98646→1.0、hfq 1.0→1.013725，事件已计入 |
| 603435.SH | known-gap | 2026-12-02~2026-12-11 行情 `pre_close` 逐日等于上一交易日收盘（0 处跳空），分红尚未实施；进度仅到「股东大会决议通过」，无实施公告 |
| 688835.SH | known-gap | 同上，行情无除权跳空，未实施 |

- 603435 / 688835 缺的证据：巨潮/交易所**权益分派实施公告**（含除权除息日）。
  未发布前不写 `ex_date`、不重算因子。
- 920138 的因子已在 2026-12-10 除权日重建完成，无需再改。

## 三、30 条中待核的 9 条公司行为

9 条（`a5_residual_30.csv` 的 ① 类）逐条复算（明细 `corporate_action_9_20261212.csv`）：

- 9/9 的 `stock_dividend` 记录（`ex_date` + 现金/送转分量）与行情 `pre_close` 完全自洽：
  `(前一日收盘 - 现金)/(1+送转)` **精确复现行情 `pre_close`**，说明公司行为记录本身无误。
- 但按该参考价 `× (1±幅度)` 四舍五入得到的涨停价仍比当日收盘低 **0.02~0.31 元**
  （9/9 `diff>0.01`），即交易所当日实际限价高于按记录复算值——**属交易所参考价/限价
  口径差，非记录错误**，本地无法复现。
- 定性：9 条统一判「①参考价口径差（记录正确、需交易所原始涨停价）」，均**不可用
  本地数据回填**；缺的同一项证据=**交易所当日除权参考价/涨停价**（9 个日期）。
- 600691.SH 另叠加 *ST 5% 档与当日 +10.63% 冲突：名称史 2015-04-13~2016-04-20 为
  *ST阳化（5% 档成立），故残差为参考价重估而非档位错误，仍需当日交易所限价裁决。

## 四、复跑

```powershell
.venv\Scripts\python.exe tools\limit_residual_check.py check --scope all --asof 2026-12-12
.venv\Scripts\python.exe work\limit_73_status_20261212.py
.venv\Scripts\python.exe work\emit_evidence_20261212.py
.venv\Scripts\python.exe -m pytest tests/test_limit_residual.py tests/test_limit_board_marks.py -q
```

2026-12-12 基线：`limit_daily` 16,269,493 行，`price_missing_for_pct` **13 行**（均为
上市/重新上市首日无前收、`can_buy=can_sell=false`，与本 73 行无交集）；`stock_dividend`
未登记缺除权日 **2 行**（=603435/688835）。本轮未改数据，残差与 2026-12-11 持平未变差。
