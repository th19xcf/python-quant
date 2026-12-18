"""可选 QuantStats 交叉校验（未安装时静默降级为 ``None``）。

本模块**不在导入期**加载 quantstats，也不进入报告主链路：只有报告已算出
指标、且环境里恰好装了 quantstats 时，才跑一遍独立实现做对照，用于发现
口径漂移。未安装时 ``crosscheck_metrics`` 返回 ``None``，报告不出现该段。

单位：与报告层一致，返回小数（``max_drawdown`` 取绝对值后为正）。
"""

from __future__ import annotations

from typing import Any

import pandas as pd

CROSSCHECK_KEYS = ('total_return', 'annual_return', 'volatility', 'sharpe',
                   'sortino', 'max_drawdown', 'calmar')


def quantstats_available() -> bool:
    """当前环境是否可用 quantstats（惰性探测，不缓存，避免测试间互相污染）。"""
    try:
        import quantstats  # noqa: F401  # 仅探测可导入性
    except ImportError:
        return False
    return True


def crosscheck_metrics(equity: pd.Series) -> dict[str, Any] | None:
    """用 quantstats 独立重算关键指标；不可用或输入过短时返回 ``None``。

    Args:
        equity: 升序、日期唯一、严格为正的净值序列（DatetimeIndex）。
    """
    if len(equity) < 2:
        return None
    try:
        import quantstats as qs
    except ImportError:
        return None
    returns = equity.pct_change(fill_method=None).dropna()
    try:
        values = {
            'total_return': float(qs.stats.comp(returns)),
            'annual_return': float(qs.stats.cagr(returns)),
            'volatility': float(qs.stats.volatility(returns)),
            'sharpe': float(qs.stats.sharpe(returns)),
            'sortino': float(qs.stats.sortino(returns)),
            'max_drawdown': abs(float(qs.stats.max_drawdown(returns))),
            'calmar': float(qs.stats.calmar(returns)),
        }
    except (ValueError, ZeroDivisionError, TypeError):
        # quantstats 对过短/退化的收益序列会抛错；校验段整体放弃，不影响主报告
        return None
    return {'source': f'quantstats {getattr(qs, "__version__", "unknown")}',
            'metrics': values}
