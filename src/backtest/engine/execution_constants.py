"""execution 内核共享常量（拆分自 execution_core，值与原处逐位一致）。"""

#: 现金/持仓记账的浮点容差（仅吸收乘加误差）
CASH_EPS = 1e-6

#: 挂单在标的无行情行时的默认存活天数：超过该天数仍未获得可撮合 bar
#: 即作废，避免复牌后按数日前的信号成交。
#: 取 1 表示只容忍单日停牌（A 股 72% 的停牌段为 1 天），连续停牌 2 天以上
#: 的挂单直接作废，与「当日委托当日有效」更接近。
DEFAULT_PENDING_TTL_DAYS = 1

#: ``pooled_cash`` 未显式填写时的唯一默认值（False=逐票等额分桶）。
#: 引擎、spec、recipe、strategy_lab 共用此常量；生产配方与 strategy_lab
#: 规则均显式写 True（组合共用现金池），故取值结果不变，只有省略该字段的
#: 手写输入按本默认值处理。
DEFAULT_POOLED_CASH = False

#: 卖单因跌停/停牌卖不出时保留 intent 的最大重试天数（3b）。
#: 旧语义是「当日不可成交即作废」，持仓被动锁死且无任何路径建模；新语义
#: 把 TTL 消耗在受阻重试上：连续跌停期间逐日重试，超过本上限才作废，并在
#: expired_orders 里写明 blocked_by='limit_down' / blocked_days。0 表示退回
#: 旧语义（当日作废），供对照实验使用。
DEFAULT_BLOCKED_SELL_TTL_DAYS = 5
