"""最小变动价位（报价单位）推断与撮合价取整（唯一真源）。

为什么需要
----------
交易所撮合只发生在「最小变动价位」的整数倍上：A 股股票报价单位 0.01 元，
场内基金（ETF / LOF / 分级）与交易所债券 0.001 元。引擎原先把行情里的
``raw_open`` 原样当成交价，行情源带小数尾差（复权价、浮点乘加、第三方
落库精度）时，成交价会落在半分数上，进而把成交额、佣金、印花税与
整手预算一起带偏，且同一策略在不同数据源上不可比。

口径
----
* 股票（含北交所）：0.01 元。北交所现券报价单位同样为 0.01 元，与沪深
  股票一致，故并入股票档，不单列。
* 场内基金（ETF / LOF / 分级）：0.001 元。号段判定复用
  ``ExecutionRules.is_fund``（沪市 5 开头，深市 15/16/18 开头），与涨跌停
  口径同一真源；仓库既有登记见 ``docs/数据权威路径清单.md`` 的
  「场内基金报价最小变动 0.001 元」。
* 交易所债券现券（国债 / 企债 / 可转债 / 可交换债 / 质押式回购）：
  0.001 元。号段 10/11/12/13 与沪市国债 019 段。
* 其余（无法归类）：0.01 元——与股票档一致，是报价单位的最大公约数，
  取整幅度最小，不会放大误差。

取整规则
--------
``R-01``：四舍五入（``ROUND_HALF_UP``）到最近的最小变动价位，不用「买入
向上取整 / 卖出向下取整」——引擎不合成价格，只把行情价归位到合法价位，
方向性取整会在每笔成交上系统性多计广义成本（买单永远更贵、卖单永远更
便宜），属无依据的偏置。行情价本身已是合法价位时取整为恒等变换，结果
逐位不变（这是本改动的等价性来源）。

``R-02``：只在**原始价**口径下取整。最小变动价位是交易所对名义报价的
约束；复权价、合成价（无 raw_open/raw_close 列且未显式覆盖）按定义不在
价位网格上，取整会破坏价格精度，故原样返回（见
``EventBacktestRunner._exec_price``）。显式 spec 覆盖（``portfolio.tick_size``）
时按覆盖值取整，用于敏感性实验与外部口径对齐。
"""

from __future__ import annotations

from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Dict

from src.core.market_rules import ExecutionRules

#: 股票（含北交所）最小变动价位（元）
TICK_STOCK = 0.01
#: 场内基金（ETF / LOF / 分级）最小变动价位（元）
TICK_FUND = 0.001
#: 交易所债券现券（含可转债 / 可交换债 / 质押式回购）最小变动价位（元）
TICK_BOND = 0.001

#: 债券号段：沪深债券现券 10/11/12/13 段 + 沪市国债旧码 019 段
BOND_PREFIXES = ('10', '11', '12', '13', '019')

#: 档位 → 依据（随结果/报告输出，说明取值来源）
TICK_SOURCES: Dict[str, str] = {
    'stock': 'A 股（含北交所）现券报价单位 0.01 元',
    'fund': '场内基金（ETF/LOF/分级）报价单位 0.001 元，'
            '见 docs/数据权威路径清单.md',
    'bond': '交易所债券现券（国债/企债/可转债/可交换债/回购）报价单位 0.001 元',
}

#: 报告口径的档位映射（spec 覆盖时整份替换为同一数值）
TICK_TABLE: Dict[str, float] = {
    'stock': TICK_STOCK, 'fund': TICK_FUND, 'bond': TICK_BOND,
}


def classify_instrument(ts_code: str = '') -> str:
    """按代码归入 ``stock`` / ``fund`` / ``bond`` 三档（无法判定归 ``stock``）。"""
    code = (ts_code or '').strip().upper().split('.')[0]
    if not code:
        return 'stock'
    # 基金判定必须先于债券：深市 '15'/'16'/'18' 与债券 '1x' 段有前缀重叠
    if ExecutionRules.is_fund(code):
        return 'fund'
    if code.startswith(BOND_PREFIXES):
        return 'bond'
    return 'stock'


def resolve_price_tick(ts_code: str = '', override: float | None = None) -> float:
    """标的的最小变动价位（元）。

    ``override`` 非空时整份替换（spec ``portfolio.tick_size`` 覆盖），用于
    与外部口径对齐或做敏感性实验；``None`` 表示按标的类型自动推断。
    """
    if override is not None:
        tick = float(override)
        if tick > 0:
            return tick
    return TICK_TABLE[classify_instrument(ts_code)]


def round_to_tick(price: Any, tick: float) -> Any:
    """把价格四舍五入到 ``tick`` 的整数倍；非法输入原样返回。

    用 ``Decimal(str(price))`` 而非 ``Decimal(price)``：后者会把二进制浮点
    误差（如 10.230000000000002）原样带入；``str`` 是最短往返表示，对已是
    合法价位的行情价取整为恒等变换（逐位不变）。取整后 ≤0 时回退原价，
    避免极小价格被抹成 0 后再被判成无效价。
    """
    if price is None or tick is None or tick <= 0:
        return price
    try:
        value = float(price)
        step = float(tick)
    except (TypeError, ValueError):
        return price
    if value <= 0 or step <= 0:
        return price
    quantum = Decimal(str(step))
    rounded = Decimal(str(value)).quantize(quantum, rounding=ROUND_HALF_UP)
    result = float(rounded)
    return result if result > 0 else price


def describe_tick_policy(override: float | None = None) -> Dict[str, Any]:
    """最小变动价位口径摘要（供 run 记录与报告标注开关与来源）。"""
    return {
        'mode': 'override' if override is not None else 'auto',
        'override': float(override) if override is not None else None,
        'table': dict(TICK_TABLE),
        'sources': dict(TICK_SOURCES),
        'rounding': 'ROUND_HALF_UP',
        'applied_to': '成交价（撮合）与其上的成本/预算计算',
    }
