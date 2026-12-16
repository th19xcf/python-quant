# L0 数据体检（截止 2026-11-27）

判据：九项结构检查，任一项不满足即按「条件使用 / 不可用」降级；明细与逐日/逐行证据在 work 目录，结论与口径以本文件为准。

复跑命令：

```bash
.venv/Scripts/python.exe -m src.data.quality l0-health --root E:/code/python/quant/data/local_store
```

产物目录：`work/l0_health_20261127`（summary.json + 各项 CSV）+ `docs/evidence/l0_health_20261127`（本报告）。

| 项 | 检查 | 结论 | 违规行数 | 白名单/例外 | 证据 |
|---|---|---|---|---|---|
| A1 | 覆盖 | violations | 532 | 停牌行（suspension_daily.is_suspended=true ∪ implied_suspension）；停牌表 method=derived_from_quote_gap，confidence=low 的缺口为已知低置信来源 | `docs/evidence/l0_health_20261127/a1_coverage_gaps.csv`<br>`docs/evidence/l0_health_20261127/a1_universe_diff.csv`<br>`data/local_store/meta/suspension/coverage.json` |
| A2 | 交易日历 | violations | 30 | 指数上市前的窗口按指数自身首末日裁剪；session_ledger 标记为 weekend_session_1991 等特别交易日的差异计为已解释 | `docs/evidence/l0_health_20261127/a2_calendar_diff.csv`<br>`docs/evidence/l0_health_20261127/a2_calendar_diff_days.csv`<br>`data/local_store/meta/trading_calendar/session_ledger.parquet` |
| A3 | 价格合法 | pass | 0 | 无 | `docs/evidence/l0_health_20261127/a3_price_violations.csv` |
| A4 | 复权一致性 | violations | 2641 | 收益分配表 ex_date 为空的行不参与因子；事件晚于因子末端的标的单列为待重建，不计价链违规 | `docs/evidence/l0_health_20261127/a4_factor/factor_audit_20261130_140751_886555.json`<br>`docs/evidence/l0_health_20261127/a4_factor/factor_audit_20261130_140751_886555_codes.csv`<br>`docs/evidence/l0_health_20261127/a4_factor/factor_audit_20261130_140751_886555_gaps.csv`<br>`docs/evidence/l0_health_20261127/a4_factor/factor_audit_20261130_140751_886555_sample.csv` |
| A5 | 涨跌停 | violations | 1676 | limit_pct 为空（新股首日等按发行价定价的例外）、suspended=true、涨跌停价为空的行 | `docs/evidence/l0_health_20261127/a5_limit_violations.csv`<br>`data/local_store/meta/limit/manifest.json` |
| A6 | 财务 PIT | degraded | - | 无 | `docs/evidence/l0_health_20261127/a6_pit_sample.csv`<br>`data/local_store/meta/financials/ann_date_map.parquet`<br>`data/local_store/meta/financials/manifest.json` |
| A7 | 退市股 | pass | 0 | 退市日前长期停牌：末行早于退市日 30 天以上（PT/*ST 类），不视为行情缺失 | `docs/evidence/l0_health_20261127/a7_delist_match.csv` |
| A8 | ST/停牌 | pass | 0 | st_status_history 的 19 个 as_of 快照日仅作锚点；停牌 confidence=low 的派生行只用于「该日无成交」的宽松判断 | `data/local_store/meta/st/coverage.json`<br>`data/local_store/meta/suspension/coverage.json` |
| A9 | 时间字段 | degraded | 0 | 事件表按 ann_date/publish_time 的自然日比较；快照表只作当日截面 | `data/local_store/meta/events/manifest.json`<br>`data/local_store/meta/st/st_intervals.parquet`<br>`data/local_store/meta/st_status/manifest.json` |

## 逐项说明

### A1 覆盖（violations）

- 判据：每个交易日：实际行数 + 停牌并集 ≥ 上市区间应有标的数；差值即非停牌缺行
- 结果：交易日 8836 个（1990-12-19..2026-11-27），上市区间表覆盖 5832 只 / 行情 5921 只（未被上市区间覆盖 89 只，见 a1_universe_diff.csv）；非停牌缺口 6 个交易日、合计 532 行；无停牌记录且确有缺口的交易日 528 个（缺口日期 1993-06-05,1993-06-19,1993-07-03,1993-07-17,1993-08-07,1993-08-21）。停牌并集（显式+隐含）覆盖 8308 个交易日；缺口集中在 1993 年早期日期、均不在 session_ledger，当日仅个别标的有行情，属源端周末/异常日期行，待清洗。
- 白名单：停牌行（suspension_daily.is_suspended=true ∪ implied_suspension）；停牌表 method=derived_from_quote_gap，confidence=low 的缺口为已知低置信来源

### A2 交易日历（violations）

- 判据：以个股行情实际出现的日期自建日历，与主要指数行情日期在各自覆盖窗口内求差集
- 结果：行情自建日历 8836 天（1990-12-19..2026-11-27）；000001.SH 差集 63+0（ledger 解释 57）；399001.SZ 差集 25+1（ledger 解释 2）；399006.SZ 差集 0+0（ledger 解释 0）；000300.SH 差集 0+0（ledger 解释 0）；session_ledger 可解释 59 个差异日（周末特别交易日），剩余无法解释 30 个
- 白名单：指数上市前的窗口按指数自身首末日裁剪；session_ledger 标记为 weekend_session_1991 等特别交易日的差异计为已解释

### A3 价格合法（pass）

- 判据：high ≥ max(open, close)、low ≤ min(open, close)、OHLC 均 > 0 且非空
- 结果：违规 0 行（high<max(open,close) / low>min(open,close) / 价格<=0 / 空值）；跳空扫描（复用 jump-scan）：{'files': 5921, 'rows': 18390922, 'candidates': 2079, 'by_attribution': {'delisting_period_first_day': 90, 'ex_rights': 1791, 'new_listing_unlimited': 17, 'pre_limit_regime': 73, 'trading_gap': 107, 'unexplained': 1}, 'unexplained': 1, 'threshold': 0.5, 'elapsed_s': 10.473}，未归因 1 行
- 白名单：无

### A4 复权一致性（violations）

- 判据：后复权/前复权价链可由 close×因子还原（相对误差 ≤1e-6）；因子只允许在除权除息事件日变化
- 结果：qfq 价链校验 18390916 行，超容差 2389 行 / 5 只（max_rel=5.384e-01）；末日未归一 0 只；hfq/qfq 漂移 0 只；因子跳变无事件来源 252 行；有事件无跳变 2 行；事件晚于因子末端 37 条。
- 白名单：收益分配表 ex_date 为空的行不参与因子；事件晚于因子末端的标的单列为待重建，不计价链违规

### A5 涨跌停（violations）

- 判据：收盘价必须落在 [limit_down_price-0.005, limit_up_price+0.005]；涨跌停价按板块与日期分段由 limit/daily 提供（2005-01 起）
- 结果：对拍 16213718 行（limit/daily ∩ 个股收盘），收盘越过涨跌停价 1676 行；白名单 15457 行；涉及 1349 只；按年 2005:217,2006:751,2007:106,2008:45,2009:33,2010:18,2011:22,2012:12,2013:33,2014:30,2015:51,2016:38,2017:25,2018:35,2019:21,2020:24,2021:22,2022:59,2023:45,2024:27,2025:34,2026:28；最多违规标的 302132.SZ:30,300028.SZ:23,300372.SZ:20,833994.BJ:7,000979.SZ:6
- 白名单：limit_pct 为空（新股首日等按发行价定价的例外）、suspended=true、涨跌停价为空的行

### A6 财务 PIT（degraded）

- 判据：存在 fin_snapshot 版本表，且每条记录带 ann_date（公告日），披露时点早于实际可取时间；按 ann_date 对齐而非报告期
- 结果：fin_snapshot 版本表：无；income 单版本 344784 行、(ts_code,end_date) 无重复；按 ann_date 抽样 20 条，时间与值均通过 20 条。整体标记 pit_lag_unknown：无修订/回溯版本，不得作为回测输入。
- 白名单：无

### A7 退市股（pass）

- 判据：stock_basic.status=D 的每只标的，在个股行情中必须能匹配到行情；退市前长期停牌导致的末行提前单独登记
- 结果：退市名单 340 只，行情匹配 340 只（100.0%）；末行早于退市日 30 天以上的 54 只（PT/*ST 退市前长期停牌，均仍有行情，非缺失）
- 白名单：退市日前长期停牌：末行早于退市日 30 天以上（PT/*ST 类），不视为行情缺失

### A8 ST/停牌（pass）

- 判据：ST 与停牌用带起止日的区间/逐日台账，不用少数快照日拼历史；快照只作锚点与冲突仲裁
- 结果：ST 区间表 st_intervals：2393 行 / 1107 只，起始 1998-04-28；ST 快照表 st_status_history：110840 行但仅 19 个快照日（2026-11-03..2026-11-27），只能作锚点，不得当历史序列。停牌：显式 997055 行 / 4416 只 + 隐含 46048 行，覆盖 1990-12-21..2026-11-26。
- 白名单：st_status_history 的 19 个 as_of 快照日仅作锚点；停牌 confidence=low 的派生行只用于「该日无成交」的宽松判断

### A9 时间字段（degraded）

- 判据：事件表日期 ≤ 数据截止日；区间表必须有显式 is_open_ended 且未结束区间用白名单哨兵；快照表必须记录快照日且不得当历史序列
- 结果：事件表 323976 行，晚于截止日 0 行；区间表：缺显式 is_open_ended —— st_intervals(无 is_open_ended，空 end_date 316 行)、name_history(无 is_open_ended，空 end_date 5940 行)、listing_intervals(无 is_open_ended，空 end_date 0 行)；未结束区间用 NULL 而非哨兵值，哨兵白名单无法建立；快照表：st_status_history 记录 as_of（19 个快照日）、suspension_daily 记录 trade_date（8299 个快照日）、valuation_daily 记录 trade_date（8836 个快照日）；快照表不得当历史序列使用
- 白名单：事件表按 ann_date/publish_time 的自然日比较；快照表只作当日截面
