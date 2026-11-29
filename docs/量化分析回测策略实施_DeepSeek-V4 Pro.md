# A 股量化回测可执行方案（对齐项目数据仓库）

> 数据依据：`数据基础说明_2026-11-28.md`（外部模型分析基础说明）
> 数据快照：行情/估值/因子/ST/停牌增量至 **2026-11-27**；研究面板至 **2026-10-30**
> 本方案目标：基于 `data/local_store/**` 现有 27 个数据集，落地一套**可复现、无未来函数、对齐仓库口径**的多因子选股 + 择时 + 风控回测管线。

---

## 0. 结论与路线（先定方向）

**必须遵守的仓库既有结论**（否则白做）：

- ✅ **已证实可用**：卖侧超买信号（风控方向）、不买名单 R1~R4（选股后过滤）、动量 12-1 反向指标。
- ❌ **已关闭/否定**：日线买侧 alpha、低估值月频选股、连涨拐点、D0 预测、隔夜套利、多指标共振、行业轮动、个股集中持股。
- 📌 **唯一权威基准**：全 A 等权、月频、T+1 开盘、0.13% 往返、补 237 只退市股，**年化 5.80%**（2015-01-30~2026-10-30）。三段：2015–19 / 2020–23 / 2024–26 = **+1.68% / +9.02% / +7.99%**。
- 任何**超额收益 = 策略年化 − 5.80%**，不与其他口径混用。

**推荐主路线**（绕开否定项）：

```
市场级择时(12-1反向 + 状态向量) → 全A/沪深300选股(多因子打分)
→ R1~R4 不买名单过滤 → 卖侧超买信号风控 → T+1开盘撮合(涨停不买/跌停不卖)
```

---

## 1. 数据接入层（哪些表、哪些字段、怎么取）

### 1.1 可直接用于回测的表（✅）

| 用途 | 路径（相对 `data/local_store/`） | 关键字段 | 主键 |
|---|---|---|---|
| 个股日线 | `quotes/stock/{sh,sz,bj}` | `ts_code,date,open,high,low,close,pre_close,volume(手),amount(元),pct_chg,qfq_factor,hfq_factor` | `(ts_code,date)` |
| 指数日线 | `quotes/index/{sh,sz,bj}` | 同上 | `(index,date)` |
| 复权因子 | `factors/stock_adj_factor.parquet` | `qfq_factor,hfq_factor` | `(ts_code,date)` |
| 涨跌停表 | `meta/limit/daily/*.parquet` | `limit_pct,limit_up_price,limit_down_price,touch_up,touch_down,one_word_up,suspended,can_buy,can_sell` | `(ts_code,date)` |
| ST 区间 | `meta/st/st_intervals.parquet` | `st/non_st/unknown` 三态 | 标的×区间 |
| 停牌并集 | `suspension_daily` + `implied_suspension` | 停牌标记（**必须求并集**） | `(ts_code,date)` |
| 市场宽度/状态 | `meta/breadth/`、`meta/state/` | `up_count,limit_up_count,new_high_250,adl`；六维状态+1250 日滚动分位 | `(date)` |
| 股本月序 | `stock_shares` | 自由流通股 | `(ts_code,date)` |

### 1.2 条件可用表（⚠️ 必须带标签/分段）

| 用途 | 路径 | 关键字段 | 使用条件 |
|---|---|---|---|
| 因子表 | `factors/factor_panel.parquet` | `ep,bp,dy,b_ocf_ttm,roe_ttm,accruals,gross_margin,industry_l1,ep_ind_pct` | 财务派生因子必须标 `fin_snapshot=2026-11`、`pit_lag_unknown` |
| 估值日频 | `valuation_daily` | `pe,pb,total_mv` | 2011 PE 缺 29.8%；2015–2017 PB 用补丁 |
| 2018 前估值补丁 | `meta/financials/valuation_pre2018_patch.parquet` | `bp,dp,pb,net_assets,equity_basis,calc_version` | 仅作 2015–2017 BP/PB 来源 |
| 换手率 | `factors/stock_turnover.parquet` | `turn(%)`, `source` | 最大 1,930%，异常尾部**必须 Winsorize** |
| 行业 PIT | `industry_pit_sw.parquet` | 行业分类 | 正式表；**禁用 `industry_snapshot_recent`** |
| 财务三表 | `income/balance/cashflow` | 每 `(ts_code,end_date)` 唯一 1 行 | PIT 不可证（G-068/G-072） |
| 指数成分 | 月频 2005-04-29~2026-10-30 | 成分区间 | 用 `in_date/out_date` 区间，勿当日截面 |

### 1.3 禁用清单（🚫 不得作生产输入）

`_backup/`、`_staging/`、`backtest_runs/_fixtures`、`industry_snapshot_recent`、`st_status_history`（仅 3 快照日）、`analysis_monthly.fwd_ret*`（前视标签）。

---

## 2. 股票池与可买性（6 道闸门）

每日截面，标的必须**同时通过**以下过滤才算可交易：

1. **池子**：沪深 A 股（不含北交所/B 股，**含退市股**以控幸存者偏差）。
2. **ST 闸**：`st_intervals` 三态；`unknown` 时 fail-closed 丢弃并记 `st_unknown_bars`。
3. **退市整理闸**：剔除退市整理期。
4. **上市时长闸**：上市不足 60 个交易日剔除。
5. **停牌闸**：`volume≤0/NaN/非数值` 判停牌；`suspension_daily ∪ implied_suspension` 并集。
6. **涨跌停闸**：`one_word_up` 一字涨停不可买；跌停不挂卖（保留重试）。
7. **流动性闸**：前 20 日停牌 > 5 天剔除；20 日均成交额 < 5,000 万元剔除（研究默认口径）。

> 短线（D0/隔夜）研究另加：流通市值最低 30%、20 日换手最高 5% 剔除——但注意此类方向已被否定。

---

## 3. 复权与收益口径

- **回测内核统一后复权 `hfq`**：$$p^{hfq}_t = p^{raw}_t \times hfq\_factor_t$$
- `strategy_lab` 用前复权 `qfq`（基准日=行情末日），收益自洽但**不可与 hfq 数字混比**。
- 权威复权源：`factors/stock_adj_factor.parquet`（行情内嵌副本可能漂移，读侧用快照覆盖）。
- 个股日收益：$$r_{i,t} = p^{hfq}_{i,t} / p^{hfq}_{i,t-1} - 1$$
- 基金/ETF 只用 `fund_adj_factor`；约 65.6% 基金因子恒为 1（分红不进收益，需标注）。

---

## 4. 因子层（用现有表 + 自算量价）

### 4.1 直接引用 `factor_panel`（标注 PIT 标签）
`ep, bp, dy, b_ocf_ttm, roe_ttm, accruals, gross_margin`；其中财务派生的（roe/accruals/毛利率等）一律标 `fin_snapshot=2026-11`、`pit_lag_unknown`。`ep_ind_pct` 是行业分位，可直接用于相对估值。

### 4.2 自算量价因子（无 PIT 问题，优先级高）
| 因子 | 定义 | 方向 |
|---|---|---|
| 12-1 动量 | $$MOM_{12-1} = P_{t-21}/P_{t-252} - 1$$ | **反向**（高动量预示未来弱） |
| 1 个月反转 | $$REV_1 = P_t/P_{t-21} - 1$$ | 反向 |
| 20 日波动 | $$\sigma_{20} = \text{std}(r_{t-19..t})$$ | 低波优先 |
| 20 日换手 | `turn` 20 日均值（Winsorize 后） | 低换手优先 |

### 4.3 预处理与合成
1. Winsorize 1%/99% → 2. 截面标准化 $$z_{ik}=\frac{x_{ik}-\mu_k}{\sigma_k}$$ → 3. 行业/市值中性化（对 `industry_l1` 与 $$\ln(total\_mv)$$ 回归取残差）→ 4. 综合得分 $$S_{i,t}=\sum_k w_k z_{ik,t}$$（等权起步）。

---

## 5. 策略层（复用已验证 + 避坑）

### 5.1 三层结构
| 层 | 组件 | 说明 |
|---|---|---|
| 择时 | 12-1 反向指标 + `meta/state` 六维状态向量 | 输出目标仓位 $$Position$$ |
| 选股 | 多因子打分（§4） | 全 A 或沪深 300 内选前 N |
| 风控 | R1~R4 不买名单（选股后过滤）+ 卖侧超买信号（减仓/不买） | 具体规则以各策略结论文档/预注册为准 |

> 关键区分：**超买信号只用于「卖侧风控」，不用于「拐点预测」**（连涨拐点已被否定）。

### 5.2 组合约束
- 等权或市值加权；**不集中持股**（已否定），单票权重上限 2%~5%。
- **不主动行业轮动**（已否定），只做行业中性化。
- 月频调仓（研究默认），t 日收盘算信号、t+1 开盘撮合。

---

## 6. 回测引擎约定（照抄仓库口径，勿自创）

| 项 | 口径 |
|---|---|
| 信号→成交 | t 日收盘生成信号，**t+1 开盘撮合**；停牌/跌停顺延，最多 10 根 |
| 整手 | 100 股取整；组合模式共用现金池 |
| 涨停不买 | 一字涨停不追买（`ExecutionRules.block_reason`） |
| 跌停不卖 | 跌停不挂卖，保留重试（`_retain_blocked_sell`） |
| 佣金 | 0.05% 双边（单笔最低 5 元） |
| 印花税 | 卖出 0.05%（2023-08-28 起）；历史按 `STAMP_TAX_SCHEDULE`（2023-08-28 前 0.1%、2008-09-19 前 0.3% 双边） |
| 过户费 | 0.002% 双边（2015-08-01 起） |
| 滑点 | 个股按总市值：≥500 亿 15bp / ≥100 亿 20bp / 其余 30bp |
| 风控 | `enable_default_risk_gate()` + RiskGate，超限缩量 |

**成本口径红线**：2026-11-23 起研究默认 A 股 **21.9bp** 往返、ETF **16.5bp**；旧研究 0.13% 往返**不可与新口径混用**。

---

## 7. 评估体系

### 7.1 指标
- 年化：$$R_{ann}=(1+R_{tot})^{252/n}-1$$
- 夏普：$$Sharpe=\frac{\bar{R}-r_f}{\sigma}\sqrt{252}$$
- 最大回撤：$$MDD=\max_t(1-\frac{NAV_t}{\max_{s\le t}NAV_s})$$
- 月度 IC / ICIR：$$IC_t=corr(S_{t-1},r_t)$$，$$ICIR=\bar{IC}/s_{IC}$$，$$t_{IC}=\bar{IC}/(s_{IC}/\sqrt{n})$$，要求 $$|t|>2$$

### 7.2 对齐基准（强制）
- 超额 = 策略年化 − **5.80%**。
- 三段区间分别报告：2015–19 / 2020–23 / 2024–26。
- 比较前先对齐股票池与成本口径（不同剔除链不可横向比）。

### 7.3 样本外与防过拟合
- 训练 2015–2021 / 验证 2022–2024 / 样本外 2025–2026。
- 参数敏感性：回看期 20/60/120 日必须稳健。
- 成本敏感性：成本翻倍后仍正超额才可信。
- 预注册：策略配方、池、剔除链、成本口径提前固定。

---

## 8. 分阶段落地（里程碑 + 验收）

| 里程碑 | 内容 | 验收标准 |
|---|---|---|
| M1 数据接入 | 读通行情/复权/涨跌停/ST/停牌/状态 | 与基准 `bench_sup_ew` 复现 5.80%（±0.05pp） |
| M2 基准复现 | 全 A 等权、月频、T+1 开盘、0.13% 往返 | 复现三段 +1.68%/+9.02%/+7.99% |
| M3 单因子 | 12-1 动量、1 月反转、波动、换手 | 每个因子 ICIR、$$t_{IC}$$、成本后仍显著 |
| M4 整合 | 择时+选股+R1~R4+超买风控 | 样本外超额>0、MDD 低于基准、成本敏感通过 |

**M1/M2 是硬门槛**：基准复现不了，后面全部不可信。

---

## 9. 代码骨架（Polars，仓库根目录运行）

```python
import polars as pl

ROOT = "data/local_store"

# 1) 行情 + 权威复权
quotes = pl.scan_parquet(f"{ROOT}/quotes/stock/**/*.parquet")
adj    = pl.read_parquet(f"{ROOT}/factors/stock_adj_factor.parquet")

# 2) 可买性三表
limits = pl.read_parquet(f"{ROOT}/meta/limit/daily/**/*.parquet")   # can_buy/can_sell/one_word_up
st_int = pl.read_parquet(f"{ROOT}/meta/st/st_intervals.parquet")    # st/non_st/unknown
susp   = pl.read_parquet(f"{ROOT}/meta/suspension_daily.parquet")   # 与 implied_suspension 求并集

# 3) 因子（财务派生标 PIT 标签）
fac  = pl.read_parquet(f"{ROOT}/factors/factor_panel.parquet")      # ep,bp,dy,roe_ttm,...
turn = pl.read_parquet(f"{ROOT}/factors/stock_turnover.parquet")    # 尾部 Winsorize

# 4) 状态向量（择时）
state = pl.read_parquet(f"{ROOT}/meta/state/**/*.parquet")          # 六维 + 1250 日分位

# 5) 组合伪代码
# 每 t 日：
#   universe = 剔 ST/退市整理/上市<60日/停牌/一字涨跌停/20日均额<5000万
#   S = 等权综合 z 得分（多因子）
#   target = 得分前 N，经 R1~R4 过滤，单票 ≤ cap
#   position = g(state, MOM_12_1) * target
#   t+1 开盘撮合：一字涨停不买、跌停顺延 ≤10 根、100 股取整

# 6) 评估
#   excess = 策略年化 - 5.80%   # 唯一口径
#   三段报告 + IC/ICIR/t 检验
```

> 沙盒内无 `data/local_store` 真实数据，以上骨架在本地仓库运行；具体路径以 `docs/数据收口定版_2026-11-22.md` 与数据清单为准。

---

## 10. 报告必写 13 条口径（摘要）

基金真实成交日起点、84 只占位基金剔除、17 只退市 LOF 用 `150xxx`、退市股仅覆盖 250/340、ETF 只用 `fund_adj_factor`、「全 A PE」为降级口径、2011 年 72 日 null 段、2018-01-02/2015-01-05 数据源切换、杠杆只含沪深、期货费后不可复核、财务 PIT 为近似、状态机 731 候选信号不可拆标的、2004 年基金覆盖率分母修正。

---

> 风险提示：本方案为研究方法框架，非投资建议；股市有风险。
