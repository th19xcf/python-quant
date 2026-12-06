#!/usr/bin/env python3
# [LEGACY] P2-1 登记：内部阈值常量模块，无命令行入口，不单独对外提供入口。
"""横截面线（cs_top_decile_long）专用阈值常量。

标准来源：docs/回测验收阶梯_L3_单信号检验标准.md §2.4、§2.5 与 §6.1。
本文件只服务横截面线，禁止 import 择时阈值模块（择时阈值见
``tools/l3_thresholds_ts.py``），两条线的常量物理隔离。
"""
from __future__ import annotations

LINE = "cs_top_decile_long"

#: 分段反向：某段 RankIC 均值绝对值下限与 Newey-West 倍数。
SEGMENT_MIN_ABS_RANK_IC = 0.02
SEGMENT_NW_MULT = 2.0
#: 每段最少独立窗口数，不足按 DATA_INSUFFICIENT 处理。
MIN_SEGMENT_WINDOWS = 30
#: ICIR 可估计的最少 RankIC 观察数。
MIN_IC_WINDOWS = 12
#: IC 半衰期可估计的最少窗口数。
MIN_HALFLIFE_WINDOWS = 12
#: 盈亏平衡 IC 回归的最少有效调仓日。
MIN_REBALANCE_DAYS = 30
#: 与已接受信号 RankIC 相关系数绝对值上限。
CORR_MAX = 0.7
#: 统计通过/淘汰线与经验 p 上限。
DSR_PASS = 0.85
DSR_ELIMINATE = 0.80
P_MAX = 0.05
#: 主基准为等权全市场，基准组合按毛收益计。
BENCHMARK_DEFINITION = "equal_weight_all_market"
BENCHMARK_COST_TREATMENT = "gross"
