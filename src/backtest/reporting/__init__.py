"""回测绩效报告（报告层）：读净值与交易记录 → HTML / Markdown。

边界
----
- 只读消费回测产物，不跑回测、不写 ``data/``、不改撮合与阈值口径。
- 指标计算复用 ``performance_analyzer`` 的年化收益与最大回撤唯一实现。
- 无可用数据时返回 ``requires_data``，渲染层只输出提示，不补造数值。
- 订单适配（``order_adapter``）把回测结果直接摊成订单簿并做目标 / 成交 /
  持仓三方对账，不再依赖手工整理的对账 CSV。
"""

from .html_report import render_html
from .inputs import (
    equity_curve_to_series,
    load_benchmark_csv,
    load_pbo_payload,
    load_result_payload,
    trades_to_frame,
)
from .markdown_report import render_markdown
from .order_adapter import RECON_COLUMNS, STATUS_EMPTY, reconcile_result
from .report import (
    STATUS_OK,
    STATUS_REQUIRES_DATA,
    PerformanceReport,
    build_performance_report,
)
from .robustness import (
    ReturnsMatrix,
    cscv_pbo_dsr,
    load_returns_matrix,
    matrix_from_equity_map,
    monthly_returns_from_equity,
)

__all__ = [
    'RECON_COLUMNS',
    'STATUS_EMPTY',
    'STATUS_OK',
    'STATUS_REQUIRES_DATA',
    'PerformanceReport',
    'ReturnsMatrix',
    'build_performance_report',
    'cscv_pbo_dsr',
    'equity_curve_to_series',
    'load_benchmark_csv',
    'load_pbo_payload',
    'load_result_payload',
    'load_returns_matrix',
    'matrix_from_equity_map',
    'monthly_returns_from_equity',
    'reconcile_result',
    'render_html',
    'render_markdown',
    'trades_to_frame',
]
