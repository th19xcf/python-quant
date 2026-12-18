"""回测绩效报告（报告层）：读净值与交易记录 → HTML / Markdown。

边界
----
- 只读消费回测产物，不跑回测、不写 ``data/``、不改撮合与阈值口径。
- 指标计算复用 ``performance_analyzer`` 的年化收益与最大回撤唯一实现。
- 无可用数据时返回 ``requires_data``，渲染层只输出提示，不补造数值。
"""

from .html_report import render_html
from .inputs import equity_curve_to_series, load_result_payload, trades_to_frame
from .markdown_report import render_markdown
from .report import (
    STATUS_OK,
    STATUS_REQUIRES_DATA,
    PerformanceReport,
    build_performance_report,
)

__all__ = [
    'STATUS_OK',
    'STATUS_REQUIRES_DATA',
    'PerformanceReport',
    'build_performance_report',
    'equity_curve_to_series',
    'load_result_payload',
    'render_html',
    'render_markdown',
    'trades_to_frame',
]
