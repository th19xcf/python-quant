# L0 数据体检（截止 2026-12-02）

判据：十项结构检查，任一项不满足即按「条件使用 / 不可用」降级；明细与逐日/逐行证据在 work 目录，结论与口径以本文件为准。

复跑命令：

```bash
.venv/Scripts/python.exe -m src.data.quality l0-health --root E:/code/python/quant/data/local_store
```

产物目录：`work/l0_health_20261202`（summary.json + 各项 CSV）+ `docs/evidence/l0_health_20261202`（本报告）。

| 项 | 检查 | 结论 | 违规行数 | 白名单/例外 | 证据 |
|---|---|---|---|---|---|
| A1 | 覆盖 | violations | 532 | 停牌行（suspension_daily.is_suspended=true ∪ implied_suspension）；停牌表 method=derived_from_quote_gap，confidence=low 的缺口为已知低置信来源 | `docs/evidence/l0_health_20261202/a1_coverage_gaps.csv`<br>`docs/evidence/l0_health_20261202/a1_universe_diff.csv`<br>`data/local_store/meta/suspension/coverage.json` |
| A2 | 交易日历 | violations | 30 | 指数上市前的窗口按指数自身首末日裁剪；session_ledger 标记为 weekend_session_1991 等特别交易日的差异计为已解释 | `docs/evidence/l0_health_20261202/a2_calendar_diff.csv`<br>`docs/evidence/l0_health_20261202/a2_calendar_diff_days.csv`<br>`data/local_store/meta/trading_calendar/session_ledger.parquet` |
| A3 | 价格合法 | pass | 0 | 无 | `docs/evidence/l0_health_20261202/a3_price_violations.csv` |
| A4 | 复权一致性 | violations | 2641 | 收益分配表 ex_date 为空的行不参与因子；事件晚于因子末端的标的单列为待重建，不计价链违规 | `docs/evidence/l0_health_20261202/a4_factor/factor_audit_20261203_000535_917024.json`<br>`docs/evidence/l0_health_20261202/a4_factor/factor_audit_20261203_000535_917024_codes.csv`<br>`docs/evidence/l0_health_20261202/a4_factor/factor_audit_20261203_000535_917024_gaps.csv`<br>`docs/evidence/l0_health_20261202/a4_factor/factor_audit_20261203_000535_917024_sample.csv` |
| A5 | 涨跌停 | pass | 0 | limit_pct 为空（新股首日等按发行价定价的例外）、suspended=true、涨跌停价为空的行 | `docs/evidence/l0_health_20261202/a5_limit_violations.csv`<br>`data/local_store/meta/limit/manifest.json` |
| A6 | 财务 PIT | degraded | - | 无 | `docs/evidence/l0_health_20261202/a6_pit_sample.csv`<br>`data/local_store/meta/financials/ann_date_map.parquet`<br>`data/local_store/meta/financials/manifest.json` |
| A7 | 退市股 | pass | 0 | 退市日前长期停牌：末行早于退市日 30 天以上（PT/*ST 类），不视为行情缺失 | `docs/evidence/l0_health_20261202/a7_delist_match.csv` |
| A8 | ST/停牌 | pass | 0 | st_status_history 的 19 个 as_of 快照日仅作锚点；停牌 confidence=low 的派生行只用于「该日无成交」的宽松判断 | `data/local_store/meta/st/coverage.json`<br>`data/local_store/meta/suspension/coverage.json` |
| A9 | 时间字段 | pass | 0 | 事件表按 ann_date/publish_time 的自然日比较；区间表哨兵白名单仅 9999-12-31；membership_intervals 复用 out_date_known（取反）；name_history/listing_intervals 登记为不同类，不作区间表判据；快照表只作当日截面 | `data/local_store/meta/events/manifest.json`<br>`data/local_store/meta/st/st_intervals.parquet`<br>`data/local_store/meta/st_status/manifest.json` |
| A10 | 号段登记 | pass | 0 | 无；unknown_board 行按最保守 5% 计算，不进入正常口径结论 | `docs/evidence/l0_health_20261202/a10_board_prefix.csv`<br>`data/local_store/meta/limit/manifest.json` |
| A11 | 因子-公司行为 | degraded | 1183 | 首批以 info 级接入；未匹配项先人工复核事件源覆盖 | `docs/evidence/l0_health_20261202/a11_factor_without_action.csv` |
| A12 | 日期覆盖 | pass | 0 | session_ledger 中 weekend/special session 差异日；meta/trading_calendar/date_coverage_explanations.json 登记的日频表缺口 | `docs/evidence/l0_health_20261202/a12_date_coverage.csv` |
| A13 | 非空率 | violations | 9 | 未声明空值上限的表不校验；pb 历史段按实测基线 100% 登记 | `docs/evidence/l0_health_20261202/a13_null_ratio.csv` |
| A14 | 主键唯一 | violations | 25 | 未声明主键的表不校验；首批 info 级 | `docs/evidence/l0_health_20261202/a14_pk_duplicates.csv` |

## 逐项说明

### A1 覆盖（violations）

- 判据：每个交易日：实际行数 + 停牌并集 ≥ 上市区间应有标的数；差值即非停牌缺行
- 结果：交易日 8839 个（1990-12-19..2026-12-02），上市区间表覆盖 5832 只 / 行情 5922 只（未被上市区间覆盖 90 只，见 a1_universe_diff.csv）；非停牌缺口 6 个交易日、合计 532 行；无停牌记录且确有缺口的交易日 528 个（缺口日期 1993-06-05,1993-06-19,1993-07-03,1993-07-17,1993-08-07,1993-08-21）。停牌并集（显式+隐含）覆盖 8311 个交易日；缺口集中在 1993 年早期日期、均不在 session_ledger，当日仅个别标的有行情，属源端周末/异常日期行，待清洗。
- 白名单：停牌行（suspension_daily.is_suspended=true ∪ implied_suspension）；停牌表 method=derived_from_quote_gap，confidence=low 的缺口为已知低置信来源

### A2 交易日历（violations）

- 判据：以个股行情实际出现的日期自建日历，与主要指数行情日期在各自覆盖窗口内求差集
- 结果：行情自建日历 8839 天（1990-12-19..2026-12-02）；000001.SH 差集 63+0（ledger 解释 57）；399001.SZ 差集 25+1（ledger 解释 2）；399006.SZ 差集 0+0（ledger 解释 0）；000300.SH 差集 0+0（ledger 解释 0）；session_ledger 可解释 59 个差异日（周末特别交易日），剩余无法解释 30 个
- 白名单：指数上市前的窗口按指数自身首末日裁剪；session_ledger 标记为 weekend_session_1991 等特别交易日的差异计为已解释

### A3 价格合法（pass）

- 判据：high ≥ max(open, close)、low ≤ min(open, close)、OHLC 均 > 0 且非空
- 结果：违规 0 行（high<max(open,close) / low>min(open,close) / 价格<=0 / 空值）；跳空扫描（复用 jump-scan）：{'files': 5922, 'rows': 18407648, 'candidates': 2079, 'by_attribution': {'delisting_period_first_day': 90, 'ex_rights': 1791, 'new_listing_unlimited': 17, 'pre_limit_regime': 73, 'trading_gap': 107, 'unexplained': 1}, 'unexplained': 1, 'threshold': 0.5, 'elapsed_s': 23.835}，未归因 1 行
- 白名单：无

### A4 复权一致性（violations）

- 判据：后复权/前复权价链可由 close×因子还原（相对误差 ≤1e-6）；因子只允许在除权除息事件日变化
- 结果：qfq 价链校验 18407642 行，超容差 2389 行 / 5 只（max_rel=5.384e-01）；末日未归一 0 只；hfq/qfq 漂移 0 只；因子跳变无事件来源 252 行；有事件无跳变 2 行；事件晚于因子末端 38 条。
- 白名单：收益分配表 ex_date 为空的行不参与因子；事件晚于因子末端的标的单列为待重建，不计价链违规

### A5 涨跌停（pass）

- 判据：收盘价必须落在 [limit_down_price-0.005, limit_up_price+0.005]；涨跌停价按板块与日期分段由 limit/daily 提供（2005-01 起）
- 结果：对拍 16230444 行（limit/daily ∩ 个股收盘），收盘越过涨跌停价 0 行；白名单 91248 行；涉及 0 只；按年 ；最多违规标的 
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
- 结果：ST 区间表 st_intervals：2478 行 / 1108 只，起始 1998-04-28；ST 快照表 st_status_history：128604 行但仅 22 个快照日（2026-11-03..2026-12-02），只能作锚点，不得当历史序列。停牌：显式 997085 行 / 4417 只 + 隐含 46297 行，覆盖 1990-12-21..2026-12-01。
- 白名单：st_status_history 的 19 个 as_of 快照日仅作锚点；停牌 confidence=low 的派生行只用于「该日无成交」的宽松判断

### A9 时间字段（pass）

- 判据：事件表日期 ≤ 数据截止日；区间表必须有显式 is_open_ended（或已声明等价标记）且结束日不得为 NULL，未结束区间用白名单哨兵 9999-12-31；快照表必须记录快照日且不得当历史序列
- 结果：事件表 324047 行，晚于截止日 0 行；区间表：全部带显式开闭标记，结束日无 NULL 且哨兵在白名单；登记为不同类：name_history（名称变更时间线，空结束日=当前简称，空值 5940 行）、listing_intervals（上市行情覆盖区间，结束日=最后行情日，空值 0 行）；快照表：st_status_history 记录 as_of（22 个快照日）、suspension_daily 记录 trade_date（8302 个快照日）、valuation_daily 记录 trade_date（8839 个快照日）；快照表不得当历史序列使用
- 白名单：事件表按 ann_date/publish_time 的自然日比较；区间表哨兵白名单仅 9999-12-31；membership_intervals 复用 out_date_known（取反）；name_history/listing_intervals 登记为不同类，不作区间表判据；快照表只作当日截面

### A10 号段登记（pass）

- 判据：码表中每个代码前缀必须命中已登记号段表或可自动补充的号段家族；未登记前缀数必须为 0；推不出板块的代码单列 unknown_board 并要求人工补规则
- 结果：码表 5922 只 / 16 个三位前缀；已登记 16 个，未登记 0 个；unknown_board 0 行 / 0 只
- 白名单：无；unknown_board 行按最保守 5% 计算，不进入正常口径结论

### A11 因子-公司行为（degraded）

- 判据：后复权因子只在除权除息日（stock_dividend.ex_date）或股本变动日变化；其余变化日计违规
- 结果：因子变化日 58478 行（5698 只）；有对应公司行为 57295 行，无对应除权/股本变动 1183 行
- 白名单：首批以 info 级接入；未匹配项先人工复核事件源覆盖

### A12 日期覆盖（pass）

- 判据：每张日频表在其首末日期窗口内，交易日集合必须覆盖行情日历；缺失日必须有 session_ledger 解释登记
- 结果：日频表 9 张与行情日历求差集：缺交易日 50 个，其中 session_ledger/解释登记可解释 50 个，未解释 0 个
- 白名单：session_ledger 中 weekend/special session 差异日；meta/trading_calendar/date_coverage_explanations.json 登记的日频表缺口

### A13 非空率（violations）

- 判据：每列实际空值率 ≤ 表级语义契约上限；valuation_daily.pb 按 <=2017 / 2018-2025 / >=2026 分段
- 结果：按语义契约逐列（含年份分段）校验，超上限 9 项（明细见 CSV）
- 白名单：未声明空值上限的表不校验；pb 历史段按实测基线 100% 登记

### A14 主键唯一（violations）

- 判据：每张表按其声明的 primary_key 组合分组，组内行数必须为 1
- 结果：按语义契约主键组合校验，重复行 25 行（明细见 CSV）
- 白名单：未声明主键的表不校验；首批 info 级
