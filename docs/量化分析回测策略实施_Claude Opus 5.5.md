# A股量化回测 · 可执行方案

> 依据：`数据基础说明_2026-11-28.md`（只读汇总，抽查日 2026-11-28）
> 基准口径：`bench_sup_ew` 全A等权 / 月频 / T+1开盘 / 0.13%往返 / 含237只退市股 / **年化 5.80%**（2015-01-30 ~ 2026-10-30）
>
> **执行前置声明**：本文不含任何新结论，只把「能用什么、按什么顺序跑、跑到什么标准算过」写成可执行清单。所有数字门槛需你在仓库里实测后落盘。

---

## 0. 方案定位：这是「减法框架」，不是「选股器」

你的数据文档里，`已关闭或否定` 清单已经关掉了日线买侧 alpha、低估值月频选股、连涨拐点、D0预测、隔夜套利、多指标共振、行业轮动、个股集中持股八条路。

同时 `已证实可用` 只剩三条：
- 卖侧超买信号（风控方向）
- 不买名单 R1~R4（选股后过滤）
- 动量 12-1 **反向**指标

**所以本方案的正确形态是：**

$$\text{策略} = \underbrace{\text{全A等权}}_{\text{bench\_sup\_ew}} \;-\; \underbrace{\text{不可买/不该买}}_{\text{池过滤 + R1\textasciitilde R4}} \;-\; \underbrace{\text{超买减仓}}_{\text{卖侧风控}} \;+\; \underbrace{\text{动量反向倾斜}}_{\text{权重层}}$$

目标不是把年化从 5.80% 做到 25%，而是在**同池、同成本、同频率**下，把超额做到 **+2pp ~ +5pp 且回撤不放大**。任何声称 +15pp 的方案，先去核对它是不是换了成本口径或换了分母。

---

## 1. 现有基础设施清单（不要重造）

| 能力 | 入口 | 说明 |
|---|---|---|
| 回测运行 | `tools/run_backtest_spec.py --apply` | 落 `backtest_runs/<run>/`：`spec`/`recipe`/`metrics`/`daily_nav`/`positions`/`run.log`/`index.json` |
| 根索引 | `backtest_runs/<run>/index.json` | 复现四要素已落盘 |
| 成本模型 | `src/backtest/costs/cost_model.py::COST_DEFAULTS` | **单一真源**，不要另写一份 |
| 撮合规则 | `ExecutionRules.block_reason` / `_retain_blocked_sell` | 一字涨停拦截、跌停保留重试 |
| 风控 | `enable_default_risk_gate()` → `RiskGate` | 目标权重超限/现金不足时缩量 |
| 复权一致性校验 | `python -m src.data.local_store.build verify-quote-factors` | 只读，先跑 |
| 涨跌停表 | `meta/limit/daily/*.parquet` | 16,151,344 行，263 分区，`freshness lag=0` |
| 状态向量 | `meta/state/` | 六维 + 1250日滚动分位，带 `quality_flags` |

---

## 2. 阶段 P0：基线复现（1 天，硬门槛）

**目的**：在任何新策略之前，先证明你的引擎能跑出文档里的 5.80%。

| 步骤 | 动作 | 通过标准 |
|---|---|---|
| P0.1 | 跑 `verify-quote-factors` | 无 drift 报告 |
| P0.2 | 用 `bench_sup_ew` 的 spec 原样重跑 | `daily_nav` 与文档轨迹逐日比对 |
| P0.3 | 分段核对 | 2015–19 `+1.68%` / 2020–23 `+9.02%` / 2024–26 `+7.99%`，各段偏差 $$\le 0.05\text{pp}$$ |
| P0.4 | 若对不上 | **停止**，先查：①是否混入北交所/B股 ②ST剔除是否用了 `st_status_history` ③成本是否用了 21.9bp ④是否漏了 237 只退市股 |

> **P0 不过，后面全部无意义。** 因为后面所有"超额"都是 `策略年化 − 5.80%`，分母错了，整套结论作废。

---

## 3. 阶段 P1：股票池与可买性链路（核心工作量）

### 3.1 研究默认池（照抄 §4.4，不要自创）

```
沪深A股（不含北交所/B股），含退市股
剔除：ST/*ST、退市整理期、上市不足60个交易日、信号日停牌、
      一字涨跌停、前20日停牌>5天、20日均成交额<5,000万元
```

若做 D0/隔夜类短线，**另加**：流通市值最低 30%、20日换手最高 5%。

### 3.2 逐层消融（ablation）——这是本方案的主表

不要一次上全部过滤。**一层一层加，每层记一次指标**，才能知道钱是哪层赚的、哪层是噪音。

| 变体 | 叠加的过滤 | 年化 | 超额 vs 5.80% | 夏普 | 最大回撤 | 年换手 | 持仓数 |
|---|---|---|---|---|---|---|---|
| F0 | 无（纯全A等权） | *待填* | ≈0 | | | | |
| F1 | +剔 ST/*ST/退市整理期 | | | | | | |
| F2 | +剔上市<60交易日 | | | | | | |
| F3 | +剔停牌（`suspension_daily` ∪ `implied_suspension`） | | | | | | |
| F4 | +剔一字涨跌停（`limit/daily`） | | | | | | |
| F5 | +剔20日均额<5,000万 | | | | | | |
| F6 | +R1~R4 不买名单 | | | | | | |
| F7 | +卖侧超买减仓 | | | | | | |
| F8 | +动量12-1反向倾斜权重 | | | | | | |

**读表规则**：
- 某一层让超额提升但夏普下降 → 该层在放大尾部风险，降级为"实盘可选"。
- 某一层让超额和夏普同时提升 → 保留为默认。
- 某一层几乎无差异 → 剔除，少一条链少一个 bug 面。

### 3.3 关键实现细节（照抄 §4.2，错了就前视）

| 项 | 必须这样做 |
|---|---|
| 信号时点 | t 日收盘生成，**t+1 开盘撮合** |
| 成交价 | t+1 开盘价（`next_open`）；停牌/跌停顺延，**最多 10 根** |
| 复权 | 回测内核/研究脚本统一 **`hfq`**；`strategy_lab` 用 `qfq`。**两者数字不可混比** |
| 复权来源 | 权威是 `factors/stock_adj_factor.parquet`；行情内嵌副本会漂移，读侧必须用快照覆盖 |
| 涨跌停幅度 | 主板10%、创业板 2020-08-24前10%后20%、科创板20%、北交所30%、主板ST 5% |
| 停牌判定 | `volume ≤ 0 / NaN / 非数值` |
| 整手 | 100 股取整；组合模式共用现金池 |
| 财务可见日 | **只用 `ann_date`** 做 asof join；取不到更早记录时置空，**绝不填占位** |

### 3.4 池过滤代码骨架（polars，按你的仓库风格）

```python
import polars as pl

LS = "data/local_store"

def build_pool(trade_date: str) -> pl.DataFrame:
    # 1) 基础池：含退市股
    basic = pl.read_parquet(f"{LS}/meta/stock_basic.parquet")
    base = basic.filter(
        pl.col("exchange").is_in(["SH", "SZ"])          # 不含北交所
        & (pl.col("list_date") <= pl.lit(trade_date, dtype=pl.Date))
        & (
            pl.col("delist_date").is_null()
            | (pl.col("delist_date") > pl.lit(trade_date, dtype=pl.Date))
        )
    ).select("ts_code")

    # 2) 上市满 60 个交易日（用交易日历，不是自然日）
    cal = pl.read_parquet(f"{LS}/meta/trading_calendar/")["trade_date"].unique().sort()
    t_i = cal.search_sorted(pl.lit(trade_date, dtype=cal.dtype))
    cutoff = cal[t_i - 60]
    base = base.join(
        basic.select("ts_code", "list_date"), on="ts_code"
    ).filter(pl.col("list_date") <= cutoff).select("ts_code")

    # 3) ST / 退市整理期（唯一正式口径）
    st = pl.read_parquet(f"{LS}/meta/st/st_intervals.parquet").filter(
        (pl.col("start_date") <= pl.lit(trade_date, dtype=pl.Date))
        & (
            pl.col("end_date").is_null()
            | (pl.col("end_date") >= pl.lit(trade_date, dtype=pl.Date))
        )
    )
    base = base.join(st.select("ts_code").unique(), on="ts_code", how="anti")
    return base
```

```python
def suspension_flags(trade_date: str) -> pl.DataFrame:
    # 必须求并集：单表会漏日
    a = pl.read_parquet(f"{LS}/meta/suspension/suspension_daily")
    b = pl.read_parquet(f"{LS}/meta/suspension/implied_suspension")
    return (
        pl.concat([a, b])
        .filter(pl.col("trade_date") == pl.lit(trade_date, dtype=pl.Date))
        .group_by("ts_code")
        .agg(pl.col("is_suspended").max())     # 并集 = 任一为真即真
    )
```

```python
def tradability(trade_date: str) -> pl.DataFrame:
    lim = pl.read_parquet(f"{LS}/meta/limit/daily").filter(
        pl.col("trade_date") == pl.lit(trade_date, dtype=pl.Date)
    )
    # 一字涨停不可买；跌停不可卖（由 ExecutionRules 兜底，此处供建议侧 fail-closed）
    return lim.select(
        "ts_code",
        pl.col("suspended"),
        pl.col("can_buy"),        # 已含一字板/涨停判定
        pl.col("can_sell"),
        pl.col("limit_pct"),
    )
```

> `limit/daily` 自 **2005-01-04** 起，本方案区间（2015+）无缺口。若回看 2005 前，可买性只能降级处理。

### 3.5 R1~R4 不买名单

文档只确认「可作选股后过滤」，**具体四条规则定义在 §3.4，而该章节在附件中缺失**（文件从 §2.6 直接跳到 §4）。

**执行要求**：从仓库 `docs/` 或研究记录里把 R1~R4 的判定条件、数据依赖、命中率原文补齐到 `spec` 里，每条写清：
1. 触发条件（阈值 + 字段来源）
2. 前置数据是否在 t 日收盘时可得（**这是唯一会引入前视的地方**）
3. 单独一层的消融结果

在补到原文之前，F6 层不打分。

---

## 4. 阶段 P2：权重方案与换手（1–2 天）

固定过滤链（取 P1 胜出变体），只动权重与频率：

### 4.1 权重方案对比

| 方案 | 定义 | 预期 |
|---|---|---|
| W1 等权 | $$w_i = 1/N$$ | 与基准同构，最可比 |
| W2 低波加权 | $$w_i \propto 1/\hat\sigma_i$$（60日） | 通常降回撤，但引入波动率暴露 |
| W3 流动性加权 | $$w_i \propto \mathrm{ADV}_{20,i}$$ | 容量最好，但承接大盘股 beta |
| W4 动量反向倾斜 | $$w_i \propto 1 + \lambda\cdot(-z^{\text{ret}}_{12-1,i})$$，$$\lambda\in\{0.2,0.5,1.0\}$$ | 与"动量12-1反向"已证结论一致 |
| W5 市值加权 | $$w_i \propto \mathrm{mcap}_i$$ | 对照用，非目标 |

### 4.2 持仓数敏感性（防"集中持股"死法）

$$N \in \{50, 100, 200, 300, 500\}$$

文档已否定个股集中持股，**N < 50 直接不做**。记录每个 N 的年化/夏普/换手/容量。

### 4.3 调仓频率

| 频率 | 适用层 | 注意 |
|---|---|---|
| 月频 | 主结论 | 与基准同频，**所有对外数字用月频** |
| 周频 | 卖侧超买风控层 | 只调减仓，不换池 |
| 季频 | 稳健性对照 | 换手最低 |

### 4.4 成本双口径（关键）

文档内部有一处张力，必须显式处理：

- §4.5 基准 `bench_sup_ew` 用 **0.13% 往返**
- §2.6 第9条说「用 0.13% 回测 2023-08-28 之后、或与 16.5/21.9bp 混用」是错误
- §4.3 说 2026-11-23 起默认 **ETF 16.5bp / A股 21.9bp**

**处理方式：双跑、双报，绝不相减。**

$$\text{超额}_{\text{可比}} = \text{年化}_{0.13\%} - 5.80\%\qquad \text{超额}_{\text{现实}} = \text{年化}_{21.9\text{bp}} - \text{基准}_{21.9\text{bp}}$$

即：**现实口径下的超额，必须拿现实口径下重跑过的基准去减**，不能拿 5.80% 去减。报告中两个数字并列，注明口径。

### 4.5 历史印花税时间表

跨期回测**不得**用现行税率：2023-08-28 前卖出 0.1%，2008-09-19 前 0.3% 双边等。成本模型已实现 `STAMP_TAX_SCHEDULE`，直接调用，不要硬编码。

---

## 5. 阶段 P3：因子层三条清单

### 5.1 允许（已证实，可直接进 spec）

| 因子 | 层 | 方向 | 用法 |
|---|---|---|---|
| 卖侧超买 | 风控 | 减仓 | 触发即降低该票权重或移出，不做反向加仓 |
| 动量 12-1 | 权重 | **反向** | 低动量高配，仅作倾斜，不作硬筛选 |
| R1~R4 | 过滤 | 排除 | 选股后过滤，见 §3.5 |

### 5.2 受限（可用但必须打降级标签）

| 数据 | 限制 | 强制标注 |
|---|---|---|
| 财务三表 | 每 `(ts_code,end_date)` 唯一 1 行，`fetched_at` 全在 2026-11-04~11-11 → **PIT 只能是"最新修订版近似"** | `fin_snapshot=2026-11`、`pit_lag_unknown` |
| 估值 PB | 2015–2017 为 `total_mv/total_equity`（含少数股东权益）推导，PB 偏低约 1.6% | 按 `calc_version/equity_basis` 分段，**跨2018不可比** |
| 估值 PE | 2011 缺口 29.8%（1月99.6%、2月96.0%、3月75.6%、4月30.7%） | 覆盖该段则剔除 2011-01~04，或降级解释 |
| 换手率 | `derived:quotes_volume+float_share`，最大 1,930%，尾部未清洗 | 用前先 winsorize，或用 `stock_shares` 自算 |
| 行业 | 正式表 `industry_pit_sw.parquet` | **禁用 `industry_snapshot_recent`** 回溯 |
| 两融 | 仅 SH+SZ，无北交所 | 不得称"全市场杠杆"；读侧先查 `is_complete` |

### 5.3 禁止（列进 spec 的黑名单）

```
_backup/            _staging/           backtest_runs/_fixtures
industry_snapshot_recent
st_status_history                        （仅3个快照日）
analysis_monthly.fwd_ret / fwd_ret_21c   （前视标签）
factor_panel 与 valuation_daily 互证      （同日同规模18.0M行，非独立双源）
index_valuation 做指数择时                （仅659行）
index_basic.base_point                    （全空）
etf_pool.ca_last_date                     （全空）
```

> 若 `spec` 里出现以上任一字段作特征，**该 run 直接作废**。

---

## 6. 阶段 P4：预注册与样本外（不可协商）

### 6.1 切分

| 段 | 区间 | 用途 |
|---|---|---|
| 训练 | 2015-01-30 ~ 2021-12-31 | 定过滤链、权重、参数 |
| 测试 | 2022-01-01 ~ 2026-10-30 | **只跑一次** |
| 全段 | 2015-01-30 ~ 2026-10-30 | 仅用于与 5.80% 对齐展示 |

研究面板止于 **2026-10-30**，2026-11 及之后只能靠日频表自算，不纳入正式结论。

### 6.2 预注册文档（跑测试集之前写死）

```
spec_id:
假设（一句话）:
过滤链:
权重方案:            N=
调仓频率:
成本口径:            0.13% / 21.9bp（双记）
财务快照标记:        fin_snapshot=2026-11, pit_lag_unknown=true
特征清单（含来源表）:
禁止字段自检:        已确认不含 fwd_ret* / st_status_history / industry_snapshot_recent
验收门槛（先写后跑）:
```

### 6.3 参数敏感性

对每个关键参数上下浮动 ±30%（ADV 门槛、动量窗口、$$\lambda$$、N），看夏普是否塌方。**塌方即过拟合，回退。**

---

## 7. 阶段 P5：信号输出（"买什么、什么时点"）

### 7.1 每条建议必须带的三组字段

| 组 | 字段 |
|---|---|
| 标的 | `ts_code`、`st_state`（st/non_st/**unknown**）、`limit_pct` |
| 可交易性 | `can_buy`、`can_sell`、`is_suspended`、`run_len`、`fill_confidence` |
| 溯源 | `spec_id`、`signal_date`、`exec_date`、`cost_basis`、`pool_variant` |

### 7.2 时点

| 动作 | 时点 | 规则 |
|---|---|---|
| 生成信号 | t 日 **15:30 之后**（收盘后） | A股 15:00 收盘，盘中数据不完整 |
| 买入执行 | **t+1 开盘** | 与引擎口径一致；一字涨停不追（`block_reason`） |
| 卖出执行 | **t+1 开盘** | 跌停不挂卖，`_retain_blocked_sell` 保留重试，最多顺延 10 根 |
| 财务类信号 | `ann_date` + 1 个交易日 | 政府披露截止：季报4/30、中报8/31、三季报10/31、年报次年4/30 |

### 7.3 建议侧 fail-closed（建议比回测更严）

| 情况 | 回测处理 | 建议处理 |
|---|---|---|
| `st_state == unknown` | 记 `st_unknown_bars`，降 `fill_confidence` | **丢弃，不给建议** |
| 停牌（任一表命中） | 冻结净值不成交 | **丢弃** |
| 一字涨停 | `can_buy = false` | **丢弃**，不追买 |
| 跌停 | `can_sell = false` | **保留持仓**，次日重试，不恐慌挂单 |
| 20日均额 < 5,000万 | 剔出池 | **丢弃**（回测虽剔，实盘另设门槛更严） |
| `state.quality_flags` 降级 | 照常出数 | **降级为观察，不执行** |

---

## 8. 报告模板（任何 run 必须填满）

### 8.1 13 条强制口径（照抄 §2.1，逐条打勾）

- [ ] 1. 基金收益起点用首个 `volume>0` 且价格非占位的真实成交日
- [ ] 2. 84 只整只占位基金（`close≡1.0`、零成交）不计入可交易池与覆盖率分子
- [ ] 3. 17 只退市 LOF 需该段历史时改用 `150xxx` 子份额
- [ ] 4. 退市股日线只覆盖约 250/340；2015–2019 起点含幸存者偏差、方向高估；**2015 年前不得下结论**
- [ ] 5. ETF 复权只用 `fund_adj_factor`
- [ ] 6. 「全A PE」是 Σ归母TTM/Σ总市值、亏损股不剔除的降级口径
- [ ] 7. 2011-01-04~04-22 共 72 日估值维为 null，含该段滚动分位不可横向比
- [ ] 8. 2018-01-02、2015-01-05 盈利收益率跳变是数据源切换，不是行情
- [ ] 9. 杠杆位只含沪深两市，不含北交所
- [ ] 10. 期货保证金率/手续费按当前值近似，历史费后收益不可复核
- [ ] 11. 财务 PIT 是「最新修订版近似」，**不得声称当时可见**（G-068）
- [ ] 12. 状态机 731 个候选信号无法拆到标的，相关只能答「未证实」（G-067）
- [ ] 13. 2004 年基金覆盖率 40%→100% 是分母修正，不是补到数据

### 8.2 数字块

```
run_id:
pool_variant:        F0..F8 第几层
cost_basis:          0.13% / 21.9bp
adj_basis:           hfq（strategy_lab 为 qfq，需单列）
N=                   持仓数
年化:                超额(0.13%口径，减5.80%)=
                     超额(21.9bp口径，减现实基准)=
夏普:                最大回撤:             Calmar:
年换手:              月胜率:
平均持仓数:          平均成交价偏离(VWAP)：
容量估计:            alpha 衰减一半对应规模
```

---

## 9. 每日巡检（5 分钟，跑一次再开工）

```bash
# 1) 复权一致性
python -m src.data.local_store.build verify-quote-factors

# 2) 新鲜度：按磁盘实测，不要只看 manifest（11-22 曾少 2 个交易日）
#    quotes/valuation/factors/st/suspension 应到最新交易日
#    research_inputs 停在 2026-10-30 属正常
#    futures 滞后属正常（文档截止 2026-11-10）

# 3) 两融完整性
#    读侧先查 is_complete；2026-11-20 曾 SH-only

# 4) limit/daily 分区数
#    2026-11-22 重建 263 分区 / 16,151,344 行，lag=0
```

| 监控项 | 正常 | 异常处理 |
|---|---|---|
| 行情 manifest vs 磁盘 | 磁盘 ≥ manifest | 以磁盘为准，重跑 build |
| ST 原始表「未来日」 | `end_date` 可能有哨兵值（如 20261124） | **不能按 `max` 判 ST 比行情新** |
| 两融 `completeness` | `incomplete_days=0` | >0 该日截面分位失真，跳过 |
| 指数权重/期货日期 | 字符串 `20050429` | 联接前显式转 date32 |

---

## 10. 时间表（10 个工作日）

| 日 | 任务 | 交付 |
|---|---|---|
| D1 | P0 基线复现 + 巡检脚本 | 基线对账表（三段落差 ≤0.05pp） |
| D2–D3 | P1 过滤链实现 + F0~F5 消融 | ablation 主表前 6 行 |
| D4 | 补 R1~R4 原文 + F6 消融 | R1~R4 判定条件落 spec |
| D5 | F7 卖侧超买 + F8 动量反向 | ablation 主表补齐 9 行 |
| D6 | P2 权重 W1~W5 × N 敏感性 | 参数网格表 |
| D7 | P2 调仓频率 + 双成本口径 | 成本对照表 |
| D8 | P4 写预注册 → 跑测试集（**一次**） | `spec` + `index.json` |
| D9 | 敏感性 ±30% + 归因 | 稳健性附录 |
| D10 | P5 信号输出 + 报告模板填满 | 可执行建议清单 |

---

## 11. 验收门槛（先定，后跑）

| 项 | 门槛 | 不达标的处理 |
|---|---|---|
| 超额（可比口径） | $$> +2.0\text{pp}$$ | 回退到上一变体 |
| 超额（现实口径） | $$> 0$$ | 回退，或只保留 0.13% 口径结论并注明"未覆盖真实成本" |
| 夏普（全段） | $$\ge$$ 基准夏普 | 不接受"高收益高回撤"换来的超额 |
| 最大回撤 | $$\le$$ 基准回撤 + 5pp | 回退 |
| 月胜率 | $$> 55\%$$ | 检查是否只是少数月份贡献 |
| 年换手 | $$\le 300\%$$（月频） | 降频或加缓冲带 |
| 测试集 | 只跑 1 次 | 跑了第 2 次即视为污染，换切分 |
| 敏感性 ±30% | 夏普不塌方 | 判定过拟合 |
| 禁止字段自检 | 0 命中 | 该 run 作废 |

---

## 12. 明确不做的事（节省时间）

- ❌ 不做日线买侧 alpha 重挖（已关闭）
- ❌ 不做低估值月频选股（已否定）
- ❌ 不做行业轮动（已否定）
- ❌ 不做多指标共振 / 连涨拐点 / D0 / 隔夜（已否定）
- ❌ 不做 N < 50 的集中持股（已否定）
- ❌ 不用 `factor_panel` 与 `valuation_daily` 互证
- ❌ 不用 4.76% / 4.04% 或日频再平衡口径做分母
- ❌ 不把 `analysis_monthly` 用于 2026-11 的研究

---

## 13. 需要你确认的两处（我无法从附件判定）

### 13.1 附件缺 §3（含 §3.4）

文件从 §2.6 直接跳到 §4，而 §0 和 §4.4 都引用了 §3.4。**「已关闭/否定」八条的具体证据、"不买名单 R1~R4"的定义、731 个候选信号的细节，都不在附件里。**

→ 若不补齐，F6 层无法打分，方案只能跑到 F5。请把 §3 原文补进 `docs/` 或直接给我。

### 13.2 成本口径张力

§4.5（基准用 0.13%）与 §2.6#9（0.13% 用于 2023-08-28 后属错误）+ §4.3（默认 21.9bp）三者并存。

我按 §4.4 的双口径处理（可比 vs 现实分开算、分开减）。**如果你的团队已有既定规矩，以团队规矩为准**，但必须在报告里写明用的是哪一套。

---

*本方案不产出任何新结论，只做执行编排。所有"待填"格需在你的仓库实测后落盘；未实测数字不得引用。*
