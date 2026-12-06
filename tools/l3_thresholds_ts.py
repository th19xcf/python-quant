#!/usr/bin/env python3
# [LEGACY] P2-1 登记：内部阈值常量模块，无命令行入口，不单独对外提供入口。
"""择时线（ts_long_flat）专用阈值常量。

标准来源：docs/回测验收阶梯_L3_单信号检验标准.md 附录 B.3 与 §0.2。
本文件只服务择时线，禁止 import 横截面阈值模块（横截面阈值见
``tools/l3_thresholds_cs.py``），两条线的常量物理隔离。
"""
from __future__ import annotations

LINE = "ts_long_flat"

#: 分段反向：某段日均净超额绝对值下限（0.01%）与 Newey-West 倍数。
SEGMENT_MIN_ABS_DAILY_EXCESS = 1e-4
SEGMENT_NW_MULT = 2.0
#: 每段最少独立窗口数，不足按 DATA_INSUFFICIENT 处理。
MIN_SEGMENT_WINDOWS = 30
#: 日均净超额 Newey-West t 的可估计最少有效日数。
MIN_NW_DAYS = 50
#: 与已接受信号日净收益相关系数绝对值上限。
CORR_MAX = 0.7
#: 统计通过/淘汰线与经验 p 上限。
DSR_PASS = 0.85
DSR_ELIMINATE = 0.80
P_MAX = 0.05
#: 主口径空仓收益固定为 0，敏感性只报告不判决。
CASH_RETURN_MAIN = 0.0
BENCHMARK_DEFINITION = "cash_0"
