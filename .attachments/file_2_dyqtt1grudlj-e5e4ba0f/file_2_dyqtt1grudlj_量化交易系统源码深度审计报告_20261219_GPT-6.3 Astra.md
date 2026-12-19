# Python-Quant 量化交易系统源码深度审计报告

[项目仓库](https://github.com/th19xcf/python-quant) · [固定版本 `2580241156bd968459b291fb2017c4c410cd618f`](https://github.com/th19xcf/python-quant/tree/2580241156bd968459b291fb2017c4c410cd618f) · 分支 `main`

本文件整合前两部分审查，修正了 MACD 示例、异步测试判据及部分证据分级。它是核心路径专项审计，不是全仓逐行验收报告。

## 一、决策摘要

**优先修复参数写回，而非先重写撮合循环。** OOS（样本外）切分失败时，优化器明确告警参数“不可用于实盘决策”，但控制流仍到达 `self.strategy.set_params(best_params)`。这证明存在写回调用，不证明已经发生实盘交易。 【代码直接证据】

第二个需要优先处理的问题是结果契约：OOS 成功时，最优参数来自样本内，默认优化结果列表仍来自全样本。下游若重新排序该列表，可能绕开严格选参。前者【代码直接证据】，后者【工程推论】。

第三个问题是数据访问：原生异步管理器不可用时，单股票、指数接口直接调用同步方法，批量接口按股票串行查询。调用方不能依赖函数名中的 `async` 获得非阻塞保证。【代码直接证据】

### 证据说明与边界

| 标识 | 含义 |
|---|---|
|【代码直接证据】|源码语句、函数、控制流或文档字符串可直接确认|
|【测试直接证据】|现有测试中的用例、断言和 fixture 可直接确认，不等于已运行通过|
|【静态分析结果】|仓库文件树、规模或结构统计|
|【工程推论】|风险、建议、优先级或基于假设的模型|
|【未验证】|缺少源码、测试或运行证据|

递归文件树返回未截断，包含 1,303 个 Python 文件，其中 `src/backtest/` 下 55 个。文件总数不是已逐行审阅的数量。【静态分析结果】

前期仓库获取、文件清单读取使用了沙箱系统解释器，随后才建立隔离环境。因此不满足“全过程在预配置项目 venv 内”的要求。后续源码读取使用独立 Python 3.13.14 venv，检查了解释器前缀、路径和已安装包；该环境没有项目第三方依赖，不能视为项目运行环境已验收。【静态分析结果】

未执行项目程序、全量 pytest、Coverage、性能压测或实盘请求；未获得足以标注为【测试直接证据】的现有断言。本文测试均为拟新增的验收方案。【未验证】

## 二、问题索引

优先级按潜在影响和整改先后建议划分，并非已发生的事故等级。【工程推论】

|编号|优先级|发现及位置|证据|
|---|---|---|---|
|Q-01|P0|OOS 不可用仍调用参数写回，`backtest_engine.py:243–261`|【代码直接证据】|
|Q-02|P1|默认结果列表与最优参数样本不同，237–275 行|【代码直接证据】|
|Q-03|P1|严格选参前先执行全样本网格，205–241 行|【代码直接证据】|
|Q-04|P1|优化与策略实例参数设置绑定，261 行|【代码直接证据】|
|Q-05|P1|优化结果将多重校正标为未实现，276 行附近|【代码直接证据】|
|Q-06|P1|异步股票接口直接调用同步方法，`data_manager.py:206–210`|【代码直接证据】|
|Q-07|P1|指数异步接口同样降级，225–229 行|【代码直接证据】|
|Q-08|P1|批量接口降级后串行查询，247–259 行|【代码直接证据】|
|Q-09|P1|逐股调用未传递调用方的批量与超时配置，231–259 行|【代码直接证据】|
|Q-10|P1|MACD 为相对位置状态判断，并非交叉事件|【代码直接证据】|
|Q-11|P2|单次 OOS 不等同于滚动验证，`backtest_engine.py:205–236`|【代码直接证据】|
|Q-12|P2|窗口按行数划分，20 行门槛不足以单独保证统计有效性|【代码直接证据】【工程推论】|
|Q-13|P2|执行核心含数据准备、调度、买卖执行，`execution_core.py:139–1302`|【代码直接证据】|
|Q-14|P2|逐日、逐标的循环，759、802 行|【代码直接证据】|
|Q-15|P2|持仓字典有两处遍历表达式，983–987 行|【代码直接证据】|
|Q-16|P2|MA、均值回归有标量与向量化双路径|【代码直接证据】|
|Q-17|P2|数据访问、降级和预处理集中在 DataManager|【代码直接证据】|
|Q-18|P2|泄漏保护元数据暴露全样本最优参数，存在误用机会|【代码直接证据】【工程推论】|

## 三、架构与可维护性

[回测源目录](https://github.com/th19xcf/python-quant/tree/2580241156bd968459b291fb2017c4c410cd618f/src/backtest) 的文件分布如下。【静态分析结果】

|目录|Python 文件数|可定位的模块|
|---|---:|---|
|`engine`|21|执行核心、单策略与组合引擎、输入契约、待执行订单、样本隔离|
|`runner`|11|pipeline、recipe、registry、spec、compute、order_export|
|`strategies`|11|MA、MACD、均值回归、多因子、多版本共振策略等|
|`reporting`|8|HTML、Markdown、指标及适配器|
|`performance`|2|基准评估与绩效分析|
|`costs`|1|成本模型|
|`visualization`|1|回测可视化|

文件树已有 `corporate_actions.py`、`dividend_tax.py`、`limit_table_rules.py`、`st_status_resolver.py`、`pending_order_book.py`、`pooled_allocator.py`、`input_contract.py`、`signal_assembler.py` 和 `universe_preprocessor.py`。不能把这些模块列为“缺失”。【静态分析结果】

文件存在不等于规则在每条执行路径均正确启用。尚无全仓依赖图、循环依赖数量、公共函数调用频次、重复代码率或内聚度指标。【未验证】

### 职责边界

- [BacktestEngine](https://github.com/th19xcf/python-quant/blob/2580241156bd968459b291fb2017c4c410cd618f/src/backtest/engine/backtest_engine.py#L53-L590)：第 63 行回测入口，157 行优化入口，314 行 OOS 验证，392 行滚动验证，455 行之后包含并行任务辅助方法。【代码直接证据】
- [PortfolioBacktestEngine](https://github.com/th19xcf/python-quant/blob/2580241156bd968459b291fb2017c4c410cd618f/src/backtest/engine/portfolio_backtest_engine.py#L39-L107)：57、88、92 行分别提供 `set_strategy`、`set_strategies`、`set_portfolio_strategy`，107 行为回测入口。【代码直接证据】
- [ExecutionCore](https://github.com/th19xcf/python-quant/blob/2580241156bd968459b291fb2017c4c410cd618f/src/backtest/engine/execution_core.py#L139-L1302)：191 行执行入口，362–703 行行情与信号准备，739 行交易循环，828 行单行情处理，992–1082 行延迟及待处理订单，1130–1216 行买入，1240–1302 行卖出。【代码直接证据】
- [DataManager](https://github.com/th19xcf/python-quant/blob/2580241156bd968459b291fb2017c4c410cd618f/src/data/data_manager.py)：192–266 行异步访问及降级，423 行股票基础信息，688 行预处理。职责跨度可见，但尚不能据此量化模块耦合度。【代码直接证据】

优先分离“选参、验证、应用参数”三件事。保留现有回测入口，先引入独立结果对象和显式应用操作；交易顺序和账户状态仍集中管理。行情标准化先核对现有预处理模块能否复用，避免按文件长度机械拆分。【工程推论】

## 四、参数优化与研究可信度

### 4.1 Q-01、Q-04：警告没有阻止参数写回

[第 237–261 行](https://github.com/th19xcf/python-quant/blob/2580241156bd968459b291fb2017c4c410cd618f/src/backtest/engine/backtest_engine.py#L237-L261)，节选并省略日志：

```python
if oos_report.get('enabled'):
    best_params = oos_report['in_sample_best_params']
    best_value = oos_report['in_sample_best_value']
    selection_results = oos_report['in_sample_grid']
    selection_sample = 'in_sample'
else:
    selection_sample = 'full_sample_oos_unavailable'
    # 记录全样本参数仅供描述性参考的警告
# ...
self.strategy.set_params(best_params)
```

OOS 不可用分支设置样本标签并记录警告，没有在这里清空全样本最优参数或退出；写回处没有检查 `selection_sample`。显式关闭验证的路径也会到达该调用。【代码直接证据】

同一个引擎执行优化后再运行基线回测，可能不再使用优化前的参数。是否已有调用者受影响，需要检查调用链和策略的 `set_params` 实现。【工程推论】

**建议补丁，非已合并代码：** 在方法签名增加仅限关键字的 `apply_best_params: bool = False`，替换原来的无条件调用。

```python
strict_selection = selection_sample == 'in_sample'
if apply_best_params and not strict_selection:
    raise RuntimeError(f'拒绝应用未经严格选参的参数: {selection_sample}')
if apply_best_params:
    self.strategy.set_params(dict(best_params))
```

该补丁只保护末端写回。还需核查网格评估是否临时修改同一策略实例；建议用策略工厂隔离每次试验，异常时也验证原始对象状态。样本内选参合格不代表实盘审批通过。【工程推论】

### 4.2 Q-02、Q-18：返回结果混合样本来源

[第 263–278 行](https://github.com/th19xcf/python-quant/blob/2580241156bd968459b291fb2017c4c410cd618f/src/backtest/engine/backtest_engine.py#L263-L278) 中，OOS 成功时字段来源如下。【代码直接证据】

|字段|样本来源|
|---|---|
|`best_params`、`best_value`|样本内|
|`optimization_results`|全样本 `results`|
|`in_sample_optimization_results`|样本内 `selection_results`|
|`param_stability_report`|按 `selection_results` 构建|
|`leakage_guard.full_sample_best_params`|全样本|

构造反例：候选 A、B 的样本内夏普分别为 1.8、1.4，全样本夏普分别为 0.9、2.1。严格选参选择 A，但下游按默认列表重排会选 B。此例说明接口风险，不是项目收益实测。【工程推论】

建议增加版本化 `selection` 对象，统一保存 `sample`、`objective`、`direction`、`best_params`、`best_value` 和 `trials`。全样本结果移至可选的 `full_sample_diagnostics`。旧字段先保留并标记弃用，不应直接改变既有报表字段语义。【工程推论】

验收不能只断言最优参数出现在列表中；两个网格通常包含相同候选。必须检查按同一目标方向、失败过滤和并列规则重算的最优参数与分值均一致。【工程推论】

### 4.3 Q-03：先跑全样本网格，再做严格选参

[优化入口及样本外验证](https://github.com/th19xcf/python-quant/blob/2580241156bd968459b291fb2017c4c410cd618f/src/backtest/engine/backtest_engine.py#L205-L453) 先进行全样本搜索；OOS 可用时，重新在样本内搜索并用入选参数评估样本外。滚动验证还会对各窗口再选参并评估。这些搜索的输入不同，不能简单复用全样本评分作为样本内评分。【代码直接证据】

假设有 1,000 个参数组合，样本内占 80%，回测成本与行数成正比，不含滚动窗口、调度与缓存成本。全样本网格、样本内网格及一次样本外评估分别相当于 1,000、800、0.2 次全样本回测。若完全关闭全样本诊断，等效计算量从 1,800.2 降为 800.2，减少约 55.55%。这不是实测耗时降幅。【工程推论】

建议严格模式先切分、再选参、最后评估，`include_full_sample_diagnostics=False` 时跳过全样本网格。对照实验应固定随机种子、候选顺序、失败比例分母与费用模型，并核对入选参数、OOS 交易记录及净值一致。【工程推论】

### 4.4 Q-05、Q-11、Q-12：验证边界

优化器返回 `multiple_testing_correction: 'not_implemented'`。这是该返回路径的明确状态，不能扩大为整个仓库没有任何统计校正代码。【代码直接证据】

[滚动验证](https://github.com/th19xcf/python-quant/blob/2580241156bd968459b291fb2017c4c410cd618f/src/backtest/engine/backtest_engine.py#L392-L453) 使用 `chunk = total // (windows + 1)`，存在 20 行门槛以及 horizon、embargo 处理。滚动窗口数至少为 2 才启用，未启用时存在 `WalkForwardDisabledWarning`。单次 OOS 不等于滚动验证。【代码直接证据】

20 行日线、分钟线或多股票面板代表的独立时间跨度不同。建议按交易日检查切分边界，另设指标预热长度、最少有效交易数和窗口覆盖门槛。多标的输入是否真的发生同日跨段切分尚未确认。【工程推论】【未验证】

保留每个候选的时间对齐收益序列、试验编号、失败原因、搜索空间与基准，以便评估 DSR、PBO 或其他多重检验控制。滚动验证之外应预留未用于反复调参的最终留出期，并分别报告不同市场阶段的净收益、回撤、换手和交易成本敏感度。【工程推论】

## 五、数据管道与异步接口

### 5.1 Q-06、Q-07：异步外观下的同步调用

[股票及指数接口第 192–229 行](https://github.com/th19xcf/python-quant/blob/2580241156bd968459b291fb2017c4c410cd618f/src/data/data_manager.py#L192-L229) 使用相同的降级模式，以下为股票路径节选：

```python
if self.async_data_manager:
    return await self.async_data_manager.get_stock_data_async(
        stock_code, start_date, end_date, frequency, adjustment_type)
else:
    return self.get_stock_data(
        stock_code, start_date, end_date, frequency, adjustment_type)
```

指数接口的对应分支为 `return self.get_index_data(...)`。这两个同步函数在当前协程线程执行，调用点没有线程卸载。外层使用 `asyncio.gather` 不能使同步代码自动让出执行权。【代码直接证据】

阻塞持续时间取决于底层 I/O 和缓存命中率。未测得事件循环延迟或吞吐损失。【未验证】

建议先核对连接、客户端和缓存的线程归属。若支持跨线程，可采用 `await asyncio.to_thread(self.get_stock_data, stock_code, start_date, end_date, frequency, adjustment_type)`；否则使用线程独立连接或专用工作线程。股票与指数两个入口共用同一降级适配器。【工程推论】

### 5.2 Q-08、Q-09：批量查询降级改变调用契约

[第 231–266 行](https://github.com/th19xcf/python-quant/blob/2580241156bd968459b291fb2017c4c410cd618f/src/data/data_manager.py#L231-L266) 文档写明“异步并行获取多只股票数据”，默认 `batch_size=10`，`timeout=30` 秒。原生异步分支将两者传给异步管理器；降级分支日志明确写“开始串行获取”，并执行以下循环。【代码直接证据】

```python
for stock_code in stock_codes:
    result[stock_code] = self.get_stock_data(
        stock_code, start_date, end_date, frequency, adjustment_type)
```

逐股调用未透传调用者的 `timeout`，此处也未按 `batch_size` 调度并发。不能据此断言更底层客户端没有独立默认超时。【代码直接证据】

**建议实施顺序：**【工程推论】

1. 明确 `batch_size` 是批大小还是并发上限，校验其为正整数，拒绝非正超时。
2. 用有界工作池控制实际在途请求数；避免为全市场每只股票同时创建一个工作线程。
3. 分别设置底层连接、读取和上层等待超时。取消等待不保证已经运行的同步线程停止，超时重试不能突破供应商并发限制。
4. 明确整批失败还是部分返回；若允许部分成功，独立记录行情为空、查询失败、超时和未调度的股票。
5. 保留现有字典接口的兼容层，另提供包含 `success`、`failures`、`requested` 和完成时间的批量结果。

### 5.3 复权价格与公司行动

股票访问接口默认 `adjustment_type='hfq'`，文档区分前复权、后复权与不复权。【代码直接证据】

项目另有公司行动和分红税模块。是否存在复权价格与现金分红重复记账，必须贯通加载、成交、持仓、现金和净值计算后才能判断；当前没有证据认定已发生重复计入。【未验证】

建议给信号价、成交价、估值价标注价格基准。构造持仓 1,000 股、除息前 10 元、每股分红 1 元、除息后 9 元的无税费用例。若无其他市场变化，除息前总资产 10,000 元，除息后股票市值 9,000 元与现金或应收股利 1,000 元合计仍为 10,000 元。到账时应冲销应收，不再新增收益。【工程推论】

## 六、执行核心与性能

### 6.1 Q-13、Q-14：交易循环不是已证实的热点

[执行核心第 739–828 行](https://github.com/th19xcf/python-quant/blob/2580241156bd968459b291fb2017c4c410cd618f/src/backtest/engine/execution_core.py#L739-L828) 可见：

```python
for day_index, trade_day in enumerate(sorted_dates):
    # ...
    for code, pos in zip(codes_today, positions_today, strict=True):
        # ...
```

`strict=True` 在正常迭代至长度不匹配处时抛出异常，避免普通 `zip` 静默截断；它不验证两个等长数组的标的顺序是否相同。【代码直接证据】

循环次数受各交易日实际参与的标的总数影响。撮合、现金扣减与持仓变化有顺序依赖，不应仅因出现 Python 循环就全面向量化。建议分别采样预处理、逐日调度、订单执行、记账及输出构建耗时，再决定是否预编码股票代码、缓存日期行区间或优化列访问。【工程推论】

### 6.2 Q-15：持仓遍历候选点

[第 983–987 行](https://github.com/th19xcf/python-quant/blob/2580241156bd968459b291fb2017c4c410cd618f/src/backtest/engine/execution_core.py#L983-L987) 存在两处 `ctx.book.positions.items()`，其中一处带 `qty > 0` 过滤。【代码直接证据】

不能仅凭两个表达式认定每个交易日都会执行两次，或它们读取相同时间点的状态。先统计调用频率及持仓规模，确认两处之间没有交易、撤单或公司行动导致的变更，再考虑共享快照。【工程推论】

## 七、策略信号语义

### 7.1 Q-10：MACD 状态与交叉事件

[MACD 策略](https://github.com/th19xcf/python-quant/blob/2580241156bd968459b291fb2017c4c410cd618f/src/backtest/strategies/macd_strategy.py) 使用预计算的 `macd`、`macd_signal`，默认周期为 12、26、9。有效期内上方为 `buy`，下方为 `sell`，相等、缺失或预热期为 `hold`。判断的是相对位置，而非本根是否穿越。【代码直接证据】

以下为已完成预热且数值有效的构造样例。事件型首行因没有前值输出 `hold`。第二行 0.5 仍低于 0.8，状态型应为 `sell`，此处更正前文示例。【工程推论】

|时点|MACD|信号线|状态型|交叉事件型|
|---:|---:|---:|---|---|
|1|0.0|1.0|sell|hold|
|2|0.5|0.8|sell|hold|
|3|1.0|0.9|buy|buy|
|4|1.5|1.0|buy|hold|
|5|1.2|1.3|sell|sell|

状态型并非天然错误。若下游解释为目标持仓，持续买入状态可以合理；若解释为每根新增订单，则可能重复加仓。是否实际重复成交尚未贯通订单路径验证。【工程推论】【未验证】

若要求金叉死叉，先按标的和时间排序，按标的独立取得前值；上穿要求前值不高于信号线、当前值高于信号线，下穿反之。必须测试首行、相等、空值和跨标的边界，防止全表 `shift(1)` 串股。【工程推论】

### 7.2 Q-16：标量与向量化路径

[MA 第 37、64 行](https://github.com/th19xcf/python-quant/blob/2580241156bd968459b291fb2017c4c410cd618f/src/backtest/strategies/ma_strategy.py#L37) 与 [均值回归第 30、48 行](https://github.com/th19xcf/python-quant/blob/2580241156bd968459b291fb2017c4c410cd618f/src/backtest/strategies/mean_reversion_strategy.py#L30) 均可定位标量及向量化信号路径。均值回归读取当前行 RSI，向量化路径存在默认 `hold` 输出。【代码直接证据】

双路径存在不等于结果已不一致。建议保留 Polars 原生表达式，使用标量实现作为差分测试参照，不要为复用 Python 函数而将批量运算改成逐行回调。覆盖均线相等、RSI 两个阈值及其邻域、0、100、空值、预热首行和缺列。【工程推论】

## 八、最小回归测试与验收标准

以下均为建议用例，不是已执行的测试结果。【工程推论】

|编号|场景|关键断言|
|---|---|---|
|T01|OOS 数据过短|返回不可用原因；默认不改变原始策略，显式要求应用时拒绝|
|T02|OOS 可用|默认研究不写回；显式应用只接受样本内结果|
|T03|网格途中异常|原策略状态与开始前相同；异常可定位到参数组合|
|T04|全样本和样本内排名相反|从选择列表重算的最优参数、分值、方向完全一致|
|T05|关闭全样本诊断|全样本网格调用次数为零；与开启时的 OOS 结果一致|
|T06|同步降级查询|伪同步调用暂停期间，事件循环心跳可持续推进|
|T07|批量超时|超时关联到具体股票；在途请求数不突破配置；资源最终释放|
|T08|除息及到账|现金、应收与市值守恒，到账不重复确认收益|
|T09|MACD 连续位于线上方|分别核对信号次数、委托次数、成交次数及最终仓位|
|T10|MA、RSI 边界|标量和向量化结果逐行一致或有明确差异契约|
|T11|股票代码与持仓数组不等长|触发异常；另测等长但顺序错位|
|T12|同一交易日多个标的|训练与测试日期无交集；预热数据不纳入样本外绩效|

异步验收不应只检查一次 `await asyncio.sleep(0)` 后任务是否完成。建议使用带超时保护的可控同步替身，以独立线程释放阻塞，在阻塞期间记录心跳时间戳，并验证心跳确实发生在查询开始与结束之间。【工程推论】

## 九、尚需完成的运行验证

以下未取得实测数据，不应作为项目已通过或已失败的依据。【未验证】

|工作项|需交付的结果|
|---|---|
|项目 venv 验收|解释器、依赖与锁文件一致性、路径、必要环境变量是否存在，不记录敏感值|
|全量单元测试|通过、失败、跳过、错误数量，失败用例和耗时|
|Coverage|行及分支覆盖率、缺失行、交易和风险模块单独汇总|
|静态分析|模块依赖、循环引用、公共符号调用方、重复实现及动态分派盲区|
|数据源质量|按来源记录更新延迟、交易日缺口、重复主键、异常价格及修订版本|
|性能基线|行情行数每秒、回测总耗时、配置组合每秒、模拟订单延迟分位数|
|资源利用|进程树 CPU、峰值 RSS、磁盘读写、网络收发，区分冷缓存与热缓存|
|风险与合规|账户和数据访问授权、日志脱敏、留存期限、数据许可及删除记录|
|极端场景|连续跌停、停牌、报价中断、流动性枯竭、成本放大及订单恢复|

基准实验应固定提交、数据快照、随机种子、线程数、费用与撮合模型，分别比较单标的、多标的、全市场及参数搜索负载。性能改动先校对订单顺序、成交、现金、持仓、费用和每日净值，再报告中位耗时和尾延迟。模拟订单延迟不能标为实盘延迟。【工程推论】

## 十、建议实施顺序

1. **先保护研究结果。** 分离选参与参数应用，统一返回样本来源，执行 T01–T04。
2. **再修异步降级。** 明确并发、超时和部分失败契约，执行 T06–T07。
3. **核对金融语义。** 明确价格基准、公司行动账本和信号类型，执行 T08–T12。
4. **最后做性能优化。** 以 T05 和固定快照为门槛关闭非必要全样本搜索，再依据实测热点调整执行核心。

上述排序依据当前源码证据和可能影响制定，并非实盘损失或收益预测。【工程推论】
