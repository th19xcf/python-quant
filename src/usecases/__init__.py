"""
应用用例层（Headless API），2026-12-05 从 ``src/core/usecases`` 提为独立层。

设计原则：
    1. 不依赖 PyQt / UI。CLI、GUI、服务端共用同一套用例。
    2. 用例层只编排组件调用（DataFetcher → BacktestEngine → RiskEngine），
       不持有具体 UI 状态。
    3. 返回值统一是 polars.DataFrame / dict / list，不做 UI 渲染。

依赖方向：
    - 本层可向下依赖 ``data`` / ``backtest`` / ``risk`` / ``advice`` / ``core``；
    - ``src/core`` 只保留纯领域规则（``market_rules``），不再承载用例；
    - UI 层只应该依赖本层，不得反向被本层 import。
"""

from src.usecases.analyze_factors import analyze_factors
from src.usecases.get_daily_recommendations import (
    DailyRecommendationBundle,
    DailyRecommendationDTO,
    get_daily_recommendations,
)
from src.usecases.run_backtest import run_backtest
from src.usecases.screen_stocks import screen_stocks

__all__ = [
    'DailyRecommendationBundle',
    'DailyRecommendationDTO',
    'analyze_factors',
    'get_daily_recommendations',
    'run_backtest',
    'screen_stocks',
]
