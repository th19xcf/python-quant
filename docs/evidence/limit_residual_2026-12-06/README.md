# 涨跌停残差 73 行 / 3 只缺除权日 收口（2026-12-06）

## 一、73 行重建结论：0 行可采纳，73 行保留置空

来源清单：`docs/evidence/limit_fix_20261202/residual_73.csv`。用
`src/core/market_rules.py::ExecutionRules` 对每行按当日板块/ST 档重算候选涨停、
跌停价，并逐行判定「当日收盘是否落在重算后的带内」。

- 目标 73 行，**可采纳 0 行，保留置空 73 行**（逐行明细见 `rebuild_diff_73.csv`）。
- 归类：`ex_rights_unrecorded` 40、`st_band_mismatch` 21、`g_share_reform` 12。
- 当前 basis：`g_share_unresolved` 56、`resume_reference_reset` 17。
- 73 行当日收盘与按原始前收复算的涨跌停带**全部矛盾**（`in_band=0`），
  偏离从 1 分到 40% 不等。这说明交易所当日参考价已被未入表的公司行为重估
  （股改对价、长停复牌、重整转增、未登记除权），本地无对价/比例数据，
  用原始前收硬算出来的价必然与成交价冲突。

按既定「不臆造」（`docs/evidence/limit_fix_20261202/更正记录.md` §一.3）：
不填任何无法自证的价，保留 `limit_pct`/`limit_up_price`/`limit_down_price`
为空并带显式 basis。**本次 `meta/limit/daily` 0 行改动，无 staging/replace。**

少量可精确化项（未改，仅记录）：600186.SH 2006-11-20 当日名称为 `S莲花味`，
按「名称当日为 G/S 股改标记」可把 basis 从 `g_share_unresolved` 精确为
`g_share_reform`（价仍为空）；属可选 `limit_basis` 文案优化，不影响价格。

## 二、3 只缺 ex_date：1 只源端已补，2 只显式 unresolved

逐只核对 `factors/stock_dividend.parquet` 与行情 `pre_close` 连续性：

| 代码 | 报告期 | 分红 | progress | ex_date | 行情除权迹象 | 结论 |
|---|---|---:|---|---|---|---|
| 603435.SH | 2026-09-30 | 0.13 | 董事会决议通过 | 空 | 无（pre_close 全等于前收） | 源端无除权日，保留显式 unresolved |
| 688835.SH | 2026-09-30 | 0.40 | 董事会决议通过 | 空 | 无（pre_close 全等于前收） | 源端无除权日，保留显式 unresolved |
| 920138.BJ | 2026-09-30 | 0.35 | 实施分配 | **2026-12-10** | 除权日尚未到（行情末日 2026-12-04） | 源端已补齐，无需人工 |

- 603435.SH / 688835.SH：已宣告但 ex_date 未发布，行情区间内无除权缺口，
  按兜底规则登记在 `meta/registry/stock_dividend_exdate_unresolved_20261130.csv`
  （显式标识，不静默留空）。
- 920138.BJ：`stock_dividend` 已带 `record_date=2026-12-09`、`ex_date=2026-12-10`、
  progress=`实施分配`，此前台账缺口由源端更新消除。该除权日晚于全部行情
  （末日 2026-12-04），对既有 `stock_adj_factor` 无影响。
- 复权因子：3 只均无「已发生但未入表」的除权，`stock_adj_factor` 0 行改动。
- 数据替换：`stock_dividend` 0 行改动（920138 已由源端带出 ex_date）。

## 三、检测已自动化

新增 `src/data/quality/limit_residual.py` + `tools/limit_residual_check.py`，
并接入 `tools/daily_update.py` 的 `limit_daily` 步骤（只报告，不改退出码）：

1. **basis 置空未重建**：`limit_pct` 为空但 basis 属「本应有涨跌幅」口径、
   `limit_pct` 有值却缺价格、basis 为空 —— 三类均报。
2. **已宣告但缺除权日**：进度到「董事会/股东大会决议通过」、有现金或送转、
   报告期已过 90 天、`ex_date` 为空且不在 unresolved 清单 —— 报出待补。

2026-12-06 全量扫描：`meta/limit/daily` 16,241,598 行，命中 13 行
`price_missing_for_pct`（均为新股/合并上市首日 `board|st` 口径缺价格，另行跟进）；
`stock_dividend` 无「未登记缺除权日」（存量缺口均已在清单内）。

## 四、复跑

```bash
python tools/limit_residual_check.py check --scope all --asof 2026-12-06
python tools/limit_residual_check.py rebuild-diff
python -m pytest tests/test_limit_residual.py -q
```

`rebuild_diff_73.csv` 为逐行差异清单（含当前值、候选值、带内判定、处置与依据）。

## 五、2026-12-11 复核：13 行 `price_missing_for_pct` 逐行登记

复跑 `tools/limit_residual_check.py check --scope all --asof 2026-12-11`：
`meta/limit/daily` 16,269,493 行，`price_missing_for_pct` 仍为 13 行（与 2026-12-06 一致，
**无新增行**）。这 13 行与本文件 `TD-A-12` 的 9 行（`limit_basis='g_share_unresolved'`、
`close` 高于按本地参考价重算涨停的除权残差，代码 002592/600691/603661/002919/002908/
002975/002560/688368/300873）**不是同一类，代码与日期零交集**；「13 比 9 多 4」是两类残差
混算，13 本身自 2026-12-06 起稳定未增。

逐行核实（行情首根 = 当日、`pre_close=0.0`、`meta/stock_basic.list_date` 等于当日，
即「上市/重新上市首日，本地无前收」；`limit_daily` 该 13 行 `can_buy=can_sell=false`，
已不进入可成交判定）：

| # | trade_date | ts_code | 名称 | limit_basis | limit_pct | list_date==当日 | pre_close | 类型 |
|---|---|---|---:|---:|---|---|---:|---|
| 1 | 2015-01-26 | 000166.SZ | 申万宏源 | board | 0.10 | 是 | 0.0 | 换股吸收合并上市首日 |
| 2 | 2015-11-02 | 300498.SZ | 温氏股份 | board | 0.10 | 是 | 0.0 | 换股吸收合并上市首日 |
| 3 | 2015-12-04 | 601155.SH | 新城控股 | board | 0.10 | 是 | 0.0 | B转A整体上市首日 |
| 4 | 2015-12-30 | 001979.SZ | 招商蛇口 | board | 0.10 | 是 | 0.0 | 吸收合并上市首日 |
| 5 | 2017-03-31 | 601200.SH | 上海环境 | board | 0.10 | 是 | 0.0 | 分立上市首日 |
| 6 | 2017-12-25 | 001965.SZ | 招商公路 | board | 0.10 | 是 | 0.0 | 吸收合并上市首日 |
| 7 | 2019-01-08 | 601975.SH | 招商南油 | st | 0.05 | 是 | 0.0 | 重新上市首日 |
| 8 | 2019-01-18 | 601598.SH | 中国外运 | board | 0.10 | 是 | 0.0 | 吸收合并上市首日 |
| 9 | 2020-06-08 | 601399.SH | 国机重装 | st | 0.05 | 是 | 0.0 | 重新上市首日 |
| 10 | 2020-12-25 | 601956.SH | 东贝集团 | board | 0.10 | 是 | 0.0 | 吸收合并上市首日 |
| 11 | 2021-09-28 | 601868.SH | 中国能建 | board | 0.10 | 是 | 0.0 | 吸收合并上市首日 |
| 12 | 2021-11-17 | 001267.SZ | 汇绿生态 | board | 0.10 | 是 | 0.0 | 重新上市首日 |
| 13 | 2022-01-24 | 001289.SZ | 龙源电力 | board | 0.10 | 是 | 0.0 | 吸收合并上市首日 |

- 结论：13 行均为「上市/重新上市首日、本地无前收（`pre_close=0`）」，属已登记类型，
  不是真正的参考价缺口，也不并入 TD-A-12 的 9 行。首日涨跌停带应以发行价/参考价为基准，
  本地无该价格，故保留 `limit_up_price/limit_down_price` 为空并已 `can_buy=can_sell=false`。
- 未改 `meta/limit/daily` 任何值：本单只做逐行登记与分类，不臆造首日参考价。
- 复跑：`.venv\\Scripts\\python.exe tools\\limit_residual_check.py check --scope all --asof 2026-12-11`。
