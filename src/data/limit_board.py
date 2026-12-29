#!/usr/bin/env python3

"""逐股逐日涨跌停标记（2005 起，按月分区）。

为什么需要本表
--------------
``ExecutionRules`` 已经能「给定代码 + 交易日 + ST 状态」推出涨跌停幅度，
但缺一张**逐日逐股的落地标记**：回测、breadth 对拍、推荐可成交性判定各自
现算，口径容易漂移，也看不出「差的那几只」是谁。本模块把结果固化成数据，
规则本身不再另写一套，全部调用 :mod:`src.core.market_rules`。

字段与口径
----------
每行 = (trade_date, ts_code)，列：

* ``prev_close``：前收盘。优先取行情 ``pre_close``：非除权日为原始前收，除权日
  已由行情按复权因子重算为交易所除权参考价（两种形态都是合法输入）；缺失或
  ≤0 时用同日之前的最近收盘补齐，并记 ``prev_close_source``。上市首根 bar
  无前收时留空。
* ``limit_pct`` / ``limit_up_price`` / ``limit_down_price``：幅度由
  ``ExecutionRules.resolve_limit_pct`` 推导，价格按交易所口径四舍五入到分。
  价格用「整数分 + ROUND_HALF_UP」批量计算，与
  :meth:`ExecutionRules.resolve_limit_price` 逐样本对拍（构建时随机抽样，
  不一致即失败），不是第二套规则。
* ``touch_up`` / ``touch_down``：当日最高/最低价触及涨停/跌停（盘中最值）。
* ``close_at_up`` / ``close_at_down``：收盘封在涨停/跌停（与 breadth 的
  ``limit_up_count`` 同口径，用于对拍）。
* ``one_word_up`` / ``one_word_down``：一字板（最高=最低且封在板上）。
* ``suspended``：成交量为空/非正/非有限。
* ``can_buy`` / ``can_sell``：复用 ``ExecutionRules.block_reason`` 的判定顺序
  （停牌 → 开盘价触板 → 无开盘价时退化为 one-word 判定）。
* ``st_status`` / ``listing_phase`` / ``limit_basis``：口径来源留证。

新股、摘帽与制度分界
--------------------
* 上市阶段按 ``stock_basic.list_date`` 与交易日推导，不看未来信息：
  - 科创板（2019-07-22 起）、创业板注册制（2020-08-24 起）：上市前 5 个
    交易日不限价；
  - 北交所（2021-11-15 起）：上市首日不限价；
  - 沪深主板（2023-02-17 全面注册制起）：上市前 5 个交易日不限价。
  不限价日价格列留空、触及/封板列留空、可买可卖只由停牌决定。
* 改革前上市的主板/创业板标的「首日」（``listing_phase='legacy'``）按制度
  分三段，不能一律按「是否触及板块涨跌停」判定（那天没有板块涨跌停）：
  - ``trade_date < 2014-01-01``：新股上市首日不设涨跌幅限制，按实际成交价
    可买可卖，价格列留空，``limit_basis='new_stock_legacy_no_limit'``；
  - ``>= 2014-01-01`` 且 ``meta/new_share`` 有有效发行价（``price>0`` 且
    ``price_is_zero=False``）：按发行价的 144%/64% 计算涨跌停
    （+44%/-36%），``limit_basis='new_stock_legacy_44_36'``，``limit_pct``
    留空（上下边界不对称，以价格列为准）；
  - ``>= 2014-01-01`` 但缺发行价（``price=0``/``issue_date`` 缺失）或无线
    上行情：继续 fail-closed（双禁），``limit_basis='new_stock_legacy_unpriced'``；
  - 例外：:data:`src.data.quality.limit_residual.PRICE_MISSING_LISTING_DAY_KEYS`
    的 13 行（换股吸并/重新上市/分立/B 转 A 首日，本地无交易所参考价）保持
    ``limit_basis='board'/'st'`` 与置空的涨跌停价，既不用开盘价代前收，也不改判
    unpriced，供残差检查按「应设限却缺参考价」口径追踪。
  发行价来源 ``data/local_store/meta/new_share.parquet``（3,390 行，仅
  300646.SZ 的 price=0）；北交所（精选层/新三板平移）首日制度不纳入本次
  重建，仍走 unpriced 保守分支。
* ST 状态逐日取自 ``meta/st/daily``（按生效日切换）；取不到时为
  ``unknown``，仍按板块常规幅度计算并由 ``limit_basis='st_unknown'`` 标记。
* 创业板改革日按 ``ExecutionRules.CHINEXT_REG_DATE`` 逐日切换，不是整段
  用 20%。

落盘
----
``meta/limit/daily/limit_daily_YYYYMM.parquet``（原子写）+ ``manifest.json``
（逐文件 rows/bytes/sha256/起止日 + freshness）+ ``comparison.json`` +
``reconcile_daily.parquet``（与 breadth 的逐日对拍）。同输入重跑逐字节一致，
未产出的旧月分区会被删除。freshness 另在
``src/data/quality/freshness_config.json`` 登记（key=limit_board_daily）。

用法::

    python tools/build_limit_board.py                    # 全量重建
    python tools/build_limit_board.py --since 2015-01-01
"""

from __future__ import annotations

import argparse
import hashlib
import json
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Iterable, cast

import polars as pl
from loguru import logger

from src.core.market_rules import ExecutionRules
from src.data.atomic_write import write_parquet_atomic, write_text_atomic
from src.data.dataset_contracts import write_dataset
from src.data.local_store.paths import (
    QUOTE_ROW_KEYS,
    QUOTES_LAYOUT_SHARDED,
    QuoteGlobError,
    quote_kind_files,
    quotes_layout,
)
from src.data.quality.limit_residual import PRICE_MISSING_LISTING_DAY_KEYS
from src.data.quote_schema import quote_symbol_floor

SCHEMA_VERSION = 'limit_board/v1'
DEFAULT_START = date(2005, 1, 1)
PRICE_CHECK_SAMPLES = 500
TRADE_CHECK_SAMPLES = 2000

#: 制度生效日（与交易所公告一致；创业板改革日与 ExecutionRules 同源）
STAR_UNLIMITED_SINCE = date(2019, 7, 22)
BSE_UNLIMITED_SINCE = date(2021, 11, 15)
MAIN_UNLIMITED_SINCE = date(2023, 2, 17)
#: 新股首日申报价格区间（发行价 64%~144%）生效日。此前新股首日不设涨跌幅
#: 限制；此后至注册制改革前，首日涨跌幅相对发行价而非前收盘。
LEGACY_UNPRICED_SINCE = date(2014, 1, 1)
#: 2014 年起改革前新股首日申报区间：发行价 ×144% / ×64%。
LEGACY_UP_PCT = 0.44
LEGACY_DOWN_PCT = 0.36

MAIN_BOARDS = ('沪市主板', '深市主板')
#: 号段表能推出的交易所板块标签；其余一律视为 unknown_board
KNOWN_BOARDS = ('沪市主板', '深市主板', '创业板', '科创板', '北交所')
UNKNOWN_BOARD = 'unknown_board'
#: 无法推出板块时的涨跌停幅度：取对策略最不利的最窄档 5%。
#: 幅度越小，涨/跌停价越贴近前收，越容易判为封板而禁止买卖；这只可能
#: 少算可成交，不会凭空制造可成交收益，方向对策略不利（不会虚增收益）。
UNKNOWN_BOARD_LIMIT_PCT = ExecutionRules.ST_LIMIT_PCT

#: 除权类 ``g_share_unresolved`` 中「疑涨停、基准待外部证实」的显式名单。
#: 这些行当日 ``close == high``，且收盘比按本地除权参考价推出的涨停价高
#: 0.02~0.31 元（基准价本身经复权公式复算正确，只是略高于本地涨停价），
#: 形态上即涨停 / 触板。基准价尚未被交易所原始参考价证实，但也不应把涨停
#: 日当成可买入，故只把 ``can_buy`` 置 False，保留 ``limit_basis =
#: 'g_share_unresolved'`` 以便追溯与日后重算。同属 unresolved 的其余行里，
#: 5 行「已登记除权、当日封涨停」的放行错误另见
#: ``RELEASE_ERROR_LIMIT_UP_UNRESOLVED``，剩余保持原样。明细与依据见
#: ``docs/evidence/limit_unresolved_buy_20261206/README.md``（TD-A-12）。
#: 600691.SH（2015-07-09）原也在 TD-A-12 待证，2026-12-12 已由交易所公告
#: 定案并移入 :data:`EX_RIGHTS_REFERENCE`（定向转增除权参考价 4.08），
#: 当日收盘回到 5% 带内，本名单不收。002592.SZ / 603661.SH / 002919.SZ /
#: 002908.SZ 四行已于 2026-12-23 按参考价回填并登记进
#: :data:`EX_RIGHTS_REFERENCE`（``limit_basis='ex_rights_reference'``），
#: 基准价仍非交易所原始限价，故本名单对这两类 basis 一律强制 ``can_buy=False``。
SUSPECTED_LIMIT_UP_UNRESOLVED = frozenset({
    ('2015-06-02', '002592.SZ'),
    ('2022-07-14', '603661.SH'),
    ('2023-05-31', '002919.SZ'),
    ('2023-06-07', '002908.SZ'),
    ('2026-05-11', '002975.SZ'),
    ('2026-05-13', '002560.SZ'),
    ('2026-06-09', '688368.SH'),
    ('2026-07-01', '300873.SZ'),
})
_SUSPECTED_LIMIT_UP_KEYS = [f'{day}|{code}' for day, code in SUSPECTED_LIMIT_UP_UNRESOLVED]

#: 缺 ``stock_dividend`` 记录、但已由交易所公告确定除权/除息参考价的行。
#: key=(交易日, 代码)，value 记录原始前收、交易所参考价、算式与取证来源。
#: 这些行不改 ``stock_dividend``（补录会改动复权因子并牵连 qfq 下游，
#: 属另一条基础表变更），只在涨跌停表按交易所公布的参考价复算：
#: ``prev_close`` 改写为参考价、``prev_close_source='ex_rights_reference'``、
#: ``limit_basis`` 置为下方 basis 值，原始前收与算式留在本注册表和
#: ``docs/evidence/limit_ex_reference_20261211/`` 的取证文件里。
EX_RIGHTS_REFERENCE: dict[tuple[str, str], dict[str, Any]] = {
    # 000536.SZ 2014-09-25：资本公积定向转增（除控股股东外每 10 股转增 4.5 股），
    # 深交所公告口径「除权参考价 = 前收盘 / (1+11.2220%)」，总股本
    # 700,493,506 → 779,102,886。前收 33.55 → 参考价 30.16，10% 跌停 27.14，
    # 与当日 open=high=low=close=27.14 一致（一字跌停，can_sell=False）。
    ('2014-09-25', '000536.SZ'): {
        'prev_close_raw': 33.55,
        'ref_price': 30.16,
        'basis': 'share_change_derived',
        'formula': '除权参考价=33.55/(1+11.2220%)=30.1649→30.16；'
                   '10% 跌停=30.16×(1-10%)=27.144→27.14',
        'source': '深交所 2014-09-19《华映科技关于控股股东承诺变更涉及资本公积金'
                  '转增股本实施公告》，除权日 2014-09-25',
        'source_url': 'https://disc.static.szse.cn/download/disc/disk01/finalpage/'
                      '2014-09-19/8715c8c7-8b96-4269-b64c-f1278b25fc37.PDF',
    },
    # 000776.SZ 2010-05-07：原广发证券 2007/2008 剩余红利分派，每 10 股派
    # 20.00 元（2.00 元/股），巨潮公告口径「除息参考价 = 前收盘价 - 2 元」。
    # 前收 43.58 → 参考价 41.58，10% 跌停 37.42、涨停 45.74；当日
    # open=40.08 未触板，can_buy/can_sell 均为 True（非跌停放行错误）。
    ('2010-05-07', '000776.SZ'): {
        'prev_close_raw': 43.58,
        'ref_price': 41.58,
        'basis': 'cash_div_ex_reference',
        'formula': '除息参考价=43.58-2.00=41.58；10% 跌停=41.58×0.9=37.42；'
                   '10% 涨停=41.58×1.1=45.74',
        'source': '巨潮 2010-04-28《广发证券关于原广发证券2007年、2008年利润分配'
                  '方案之剩余红利分派实施公告》，除息日 2010-05-07',
        'source_url': 'http://static.cninfo.com.cn/finalpage/2010-04-28/57883916.PDF',
    },
    # 600691.SH 2015-07-09：2014 年度资本公积「定向转增」——仅向除控股股东
    # 阳煤集团外的其他股东每 10 股转增 3.2 股，总股本 1,467,856,020 →
    # 1,756,786,906 股（实际增加 288,930,886 股 = 19.68%）。公告原文明确
    # 「除权参考价格=前收盘价格/(1+19.68%)」：4.88/(1+19.68%)=4.0775→4.08；
    # 当日 *ST阳化 为 5% 档，涨停 4.08×1.05=4.284→4.28、跌停 4.08×0.95=
    # 3.876→3.88，与当日 open=low=3.88、high=4.26、close=4.09 吻合（收盘在
    # 带内，非涨停/越界）。行情 pre_close=3.69697 是按复权因子 1/1.32（定向
    # 转增对个人股东为 1.32 倍）重算的持有者口径，不是交易所除权参考价，
    # 故以公告参考价为准；`prev_close_quote` 登记该上游值以便继续守卫输入漂移。
    ('2015-07-09', '600691.SH'): {
        'prev_close_raw': 4.88,
        'prev_close_quote': 3.69697,
        'ref_price': 4.08,
        'basis': 'share_change_derived',
        'formula': '除权参考价=4.88/(1+19.68%)=4.0775→4.08；*ST 5%：'
                   '涨停=4.08×1.05=4.284→4.28，跌停=4.08×0.95=3.876→3.88',
        'source': '上海证券报 2015-07-03《阳煤化工股份有限公司资本公积金转增股本'
                  '实施公告》（临2015-052，证券简称 *ST阳化）',
        'source_url': 'https://paper.cnstock.com/html/2015-07/03/content_549644.htm',
    },
    # 000972.SZ 2026-12-14：重整计划资本公积转增（每 10 股转增 10 股，共
    # 771,283,579 股），转增股票不向原股东分配，全部用于引入重整投资人
    # （1.91/2.52 元每股）与清偿债务。交易所按重整口径调整除权参考价：
    # [(3.58-0)×771,283,579+1,260,242,916.00+1,245,824,307.63]
    # ÷(771,283,579+210,040,486+561,243,093)=3.41。股权登记日 2026-12-11
    # 停牌一天，2026-12-14 复牌。沪深主板 ST 幅度自 2026-07-06 起由 5% 放宽
    # 至 10%，故复牌首日按 3.41 的 10% 设限。
    ('2026-12-14', '000972.SZ'): {
        'prev_close_raw': 3.58,
        'ref_price': 3.41,
        'basis': 'share_change_derived',
        'formula': '除权参考价=[(3.58-0)×771,283,579+1,260,242,916.00'
                   '+1,245,824,307.63]÷(771,283,579+210,040,486+561,243,093)'
                   '=3.41；沪深主板 ST 10%（2026-07-06 起）：'
                   '涨停=3.41×1.10=3.751→3.75，跌停=3.41×0.90=3.069→3.07',
        'source': '巨潮 2026-12-12《关于资本公积金转增股本实施后首个交易日开盘'
                  '参考价调整的提示公告》(2026-91号) 与《关于重整计划资本公积金'
                  '转增股本实施进展暨公司股票复牌的公告》，复牌日 2026-12-14',
        'source_url': 'https://static.cninfo.com.cn/finalpage/2026-12-12/'
                      '1225722687.PDF',
    },
    # 600317.SH 2014-06-16：2013 年度利润分配＋资本公积转增——每 10 股转增
    # 20 股（share_div=2.0）、每 10 股派发现金红利 5.29 元（含税，每股 0.529：
    # 分红 2.00 + 重组过渡期可分配利润 3.29 元/10 股）。交易所除权参考价
    # =(7.94-0.529)/(1+2.0)=2.470333→2.47；沪市主板 10%：涨停
    # =2.47×1.1=2.717→2.72、跌停=2.47×0.9=2.223→2.22，与当日 open=2.48、
    # high=2.72、close=2.72 吻合。行情 pre_close=2.470333 为同一参考价未按分
    # 取整值，登记 prev_close_quote 守卫上游漂移。本地 stock_dividend 该日拆成
    # sina(0.2+2.0) 与 audit_fix(0.329) 两行，合计现金 0.529、送转 2.0 与公告
    # 一致，故不改 stock_dividend，只在涨跌停表按公告参考价复算。
    ('2014-06-16', '600317.SH'): {
        'prev_close_raw': 7.94,
        'prev_close_quote': 2.470333,
        'ref_price': 2.47,
        'basis': 'share_change_derived',
        'formula': '除权参考价=(7.94-0.529)/(1+2.0)=2.470333→2.47；主板10%：'
                   '涨停=2.47×1.1=2.717→2.72，跌停=2.47×0.9=2.223→2.22',
        'source': '巨潮 2014-06-10《营口港务股份有限公司2013年度利润分配实施公告》'
                  '（临2014-023）：每10股转增20股、每10股派发现金红利5.29元（含税），'
                  '除权（除息）日 2014-06-16',
        'source_url': 'http://static.cninfo.com.cn/finalpage/2014-06-10/64119683.PDF',
    },
    # 601258.SH 2019-12-30：重整计划资本公积转增——每 10 股转增 5.641598 股
    # （共 368,874.67 万股，总股本 653,847.84→1,022,722.50 万股），转增股不向
    # 原股东分配（70,000 万股由重整投资人以 1 元/股受让，298,874.67 万股按
    # 5.98 元/股抵债）。因不同于年度利润分配，按《上交所交易规则》4.3.2 调整
    # 除权参考价公式：前收 1.46>1 且≤5.98，参考价
    # =[(1.46-0)+1×70,000/653,847.84]÷(1+70,000/653,847.84)=1.4155→1.42，
    # 公告明示「调整后的除权（息）参考价格为 1.42 元/股」。*ST 5%：涨停
    # =1.42×1.05=1.491→1.49、跌停=1.42×0.95=1.349→1.35，与当日 open=1.43、
    # high=1.49、close=1.45 吻合。本地 stock_dividend 原始层 share_div=0.56416
    # 为名义转增比例、cash_div_fix=0.04 为凑参考价的近似，均非交易所口径；
    # 不改 stock_dividend，只按公告参考价 1.42 复算。
    ('2019-12-30', '601258.SH'): {
        'prev_close_raw': 1.46,
        'ref_price': 1.42,
        'basis': 'share_change_derived',
        'formula': '重整转增除权参考价=[(1.46-0)+1×70000/653847.84]÷'
                   '(1+70000/653847.84)=1.4155→1.42；*ST 5%：'
                   '涨停=1.42×1.05=1.491→1.49，跌停=1.42×0.95=1.349→1.35',
        'source': '巨潮 2019-12-24《*ST庞大关于重整计划资本公积金转增股本事项实施的'
                  '公告》与 2019-12-27《关于资本公积金转增股本除权事项的提示性公告》：'
                  '调整后除权（息）参考价格 1.42 元/股，除权除息日 2019-12-30',
        'source_url': 'https://pdf.dfcfw.com/pdf/H2_AN201912231372466758_1.pdf',
    },
    # --- limit_daily_exref_backfill_20261223（4 行，2026-12-23 登记）---------
    # 依据 docs/evidence/methodology_change/limit_daily_exref_backfill_20261223_
    # 影响清单.md：缺 stock_dividend 的除权日，A 组公告分量复算参考价的涨停价
    # 四行均低于当日最高价（低 0.03~0.24 元），B 组（收盘/1.1 归一到分）涨停价
    # 恰等于当日最高价，按「limit_up ≥ 当日最高价」口径四行全取 B 组。
    # ``prev_close_raw`` 记证据表 A 组参考价，``prev_close_quote`` 记上游行情
    # ``pre_close``（复权口径，两者差 ≤1e-4，保留以防输入漂移静默复算）。
    # ``can_buy`` 仍由 :data:`SUSPECTED_LIMIT_UP_UNRESOLVED` 强制 False。
    ('2015-06-02', '002592.SZ'): {
        'prev_close_raw': 51.62,
        'prev_close_quote': 51.620000000000005,
        'ref_price': 51.66,
        'basis': 'ex_rights_reference',
        'formula': 'B 组参考价=当日收盘/1.1=56.83/1.1=51.6636→51.66；'
                   '10% 涨停=51.66×1.1=56.826→56.83、跌停=51.66×0.9'
                   '=46.494→46.49（涨停价=当日最高 56.83）',
        'source': 'docs/evidence/methodology_change/'
                  'limit_daily_exref_backfill_20261223_影响清单.md §一/§二'
                  '（B 组：close/1.1；A 组公告分量复算 51.62、涨停 56.78 '
                  '低于当日最高价故弃用）',
    },
    ('2022-07-14', '603661.SH'): {
        'prev_close_raw': 28.1429,
        'prev_close_quote': 28.14285714285714,
        'ref_price': 28.35,
        'basis': 'ex_rights_reference',
        'formula': 'B 组参考价=31.19/1.1=28.3545→28.35；10% 涨停=28.35×1.1'
                   '=31.185→31.19、跌停=28.35×0.9=25.515→25.52'
                   '（涨停价=当日最高 31.19）',
        'source': 'docs/evidence/methodology_change/'
                  'limit_daily_exref_backfill_20261223_影响清单.md §一/§二'
                  '（B 组：close/1.1；A 组公告分量复算 28.1429、涨停 30.95 '
                  '低于当日最高价故弃用）',
    },
    ('2023-05-31', '002919.SZ'): {
        'prev_close_raw': 35.6385,
        'prev_close_quote': 35.638461538461534,
        'ref_price': 35.66,
        'basis': 'ex_rights_reference',
        'formula': 'B 组参考价=39.23/1.1=35.6636→35.66；10% 涨停=35.66×1.1'
                   '=39.226→39.23、跌停=35.66×0.9=32.094→32.09'
                   '（涨停价=当日最高 39.23）',
        'source': 'docs/evidence/methodology_change/'
                  'limit_daily_exref_backfill_20261223_影响清单.md §一/§二'
                  '（B 组：close/1.1；A 组公告分量复算 35.6385、涨停 39.20 '
                  '低于当日最高价故弃用）',
    },
    ('2023-06-07', '002908.SZ'): {
        'prev_close_raw': 15.1286,
        'prev_close_quote': 15.12857142857143,
        'ref_price': 15.15,
        'basis': 'ex_rights_reference',
        'formula': 'B 组参考价=16.67/1.1=15.1545→15.15；10% 涨停=15.15×1.1'
                   '=16.665→16.67、跌停=15.15×0.9=13.635→13.64'
                   '（涨停价=当日最高 16.67）',
        'source': 'docs/evidence/methodology_change/'
                  'limit_daily_exref_backfill_20261223_影响清单.md §一/§二'
                  '（B 组：close/1.1；A 组公告分量复算 15.1286、涨停 16.64 '
                  '低于当日最高价故弃用）',
    },
}

#: 除权类 ``g_share_unresolved`` 中「已登记除权、当日封涨停」的放行错误名单。
#: 按交易所口径除权日仍设涨跌幅限制（以除权参考价为基准），当日收盘封在涨停，
#: 原判 ``can_buy=True`` 等于允许涨停买入，属放行错误
#: （理由标记：应设涨跌幅限制、原判放行有误）。只把 ``can_buy`` 置 False，
#: 保留 ``limit_basis='g_share_unresolved'`` 与置空涨跌停价以便追溯。
#: 逐行判定见 ``docs/涨跌停股改复牌放行规则核查_2026-12-06.md`` 第五节。
RELEASE_ERROR_LIMIT_UP_UNRESOLVED = frozenset({
    ('2019-04-10', '002099.SZ'),
    ('2024-05-30', '002970.SZ'),
    ('2024-11-28', '001228.SZ'),
    ('2024-11-28', '300577.SZ'),
    ('2026-05-20', '002407.SZ'),
})
_RELEASE_ERROR_LIMIT_UP_KEYS = [
    f'{day}|{code}' for day, code in RELEASE_ERROR_LIMIT_UP_UNRESOLVED]

#: 缺交易所参考价、涨跌停价不可计算、且当日价格触界/临界（收盘在当日最高/最低
#: 或越出本地幅度带）的 21 行：无法排除当日封跌停，``can_sell`` 置 False。
#: 与 ``SUSPECTED_LIMIT_UP_UNRESOLVED`` / ``RELEASE_ERROR_LIMIT_UP_UNRESOLVED``
#: （只禁买）对称，本名单只禁卖；``limit_basis`` 与置空的涨跌停价保持原值，
#: 不臆造参考价。构成：触界 19 行（13 行一字 + 4 行收在最高 + 2 行收在最低）
#: + 临界 2 行，来自 ``docs/evidence/涨跌停21行可卖判定核查_2026-12-12.md`` 的逐行定性。
#: 同属 resume_reference_reset / g_share_unresolved 的其余行当日收盘在本地
#: 幅度带内（未触界），不因本名单改动，避免误禁合法卖出。
MISSING_REFERENCE_LIMIT_UNSELLABLE = frozenset({
    ('2006-05-08', '000710.SZ'),
    ('2006-05-08', '000882.SZ'),
    ('2007-03-02', '600889.SH'),
    ('2007-03-12', '600658.SH'),
    ('2007-05-30', '600553.SH'),
    ('2007-05-31', '000562.SZ'),
    ('2008-04-17', '000722.SZ'),
    ('2021-12-15', '600518.SH'),
    ('2021-12-22', '600515.SH'),
    ('2022-06-23', '002219.SZ'),
    ('2022-12-21', '002076.SZ'),
    ('2022-12-23', '600601.SH'),
    ('2022-12-23', '600654.SH'),
    ('2023-12-29', '002021.SZ'),
    ('2023-12-29', '600589.SH'),
    ('2024-12-26', '603007.SH'),
    ('2024-12-26', '603559.SH'),
    ('2025-03-13', '002647.SZ'),
    ('2025-12-11', '600165.SH'),
    ('2025-12-12', '002200.SZ'),
    ('2026-03-11', '000908.SZ'),
})
_MISSING_REFERENCE_LIMIT_UNSELLABLE_KEYS = [
    f'{day}|{code}' for day, code in MISSING_REFERENCE_LIMIT_UNSELLABLE]

#: 「上市首日缺价格」13 行，唯一真源为
#: :data:`src.data.quality.limit_residual.PRICE_MISSING_LISTING_DAY_KEYS`。
#: 这些行制度上应设涨跌幅（basis=board/st），但行情首根无前收、meta/new_share
#: 无发行价，本地拿不到交易所开盘参考价：保持 basis 与置空的涨跌停价，
#: 既不用当日开盘价臆造前收（9/13 行收盘会落到臆造带外），也不改判
#: ``new_stock_legacy_unpriced``（那会把「应设限却缺参考价」的口径缺口藏起来）。
_PRICE_MISSING_REFERENCE_KEYS = [
    f'{day.isoformat()}|{code}' for day, code in PRICE_MISSING_LISTING_DAY_KEYS]

#: 交易所公告明确「当日不设涨跌幅限制」的新增股份上市日行。交易规则的不设限
#: 情形含「本所认定的其他情形」，下列两行有公告原文，属制度性不设限，不写
#: 涨跌停价、不参与除权参考价推导：
#:   * 000738.SZ 2010-10-15（新增股份上市 + 撤销 ST）：巨潮 2010-10-14
#:     《关于公司股票交易撤销其他特别处理的公告》原文「鉴于同日公司新增股份
#:     上市，2010 年 10 月 15 日公司股票交易不设涨跌幅限制」。
#:   * 600225.SH 2010-07-16（股改追加对价 + 转增股份上市）：上海证券报
#:     2010-07-09《股权分置改革补充承诺暨资本公积金转增股本方案实施公告》原文
#:     「新增无限售条件流通股份上市流通日：2010 年 7 月 16 日，当日股价不设
#:     涨跌幅限制」。
#: 其余「复牌/转增除权日」（如 2021 年康美转增，除权日与转增股份上市日分离）
#: 不在此名单，仍按除权参考价设限。
NO_LIMIT_ANNOUNCED: dict[tuple[str, str], dict[str, str]] = {
    ('2010-10-15', '000738.SZ'): {
        'basis': 'no_limit_new_share_listing',
        'source': '巨潮 2010-10-14《中航动力控制股份有限公司关于公司股票交易'
                  '撤销其他特别处理的公告》',
        'source_url': 'http://static.cninfo.com.cn/finalpage/2010-10-14/58520778.PDF',
    },
    ('2010-07-16', '600225.SH'): {
        'basis': 'no_limit_new_share_listing',
        'source': '上海证券报 2010-07-09《天津松江股份有限公司股权分置改革补充'
                  '承诺暨资本公积金转增股本方案实施公告》',
        'source_url': 'https://paper.cnstock.com/html/2010-07/09/content_31879.htm',
    },
}
_NO_LIMIT_ANNOUNCED_KEYS = [f'{day}|{code}' for day, code in NO_LIMIT_ANNOUNCED]
OUTPUT_COLUMNS = [
    'trade_date', 'ts_code', 'board', 'st_status', 'listing_days',
    'listing_phase', 'prev_close', 'prev_close_source', 'limit_pct',
    'limit_basis', 'limit_up_price', 'limit_down_price',
    'touch_up', 'touch_down', 'close_at_up', 'close_at_down',
    'one_word_up', 'one_word_down', 'suspended', 'can_buy', 'can_sell',
]
_SCHEMA = {
    'trade_date': pl.Date, 'ts_code': pl.Utf8, 'board': pl.Utf8,
    'st_status': pl.Utf8, 'listing_days': pl.Int32, 'listing_phase': pl.Utf8,
    'prev_close': pl.Float64, 'prev_close_source': pl.Utf8,
    'limit_pct': pl.Float64, 'limit_basis': pl.Utf8,
    'limit_up_price': pl.Float64, 'limit_down_price': pl.Float64,
    'touch_up': pl.Boolean, 'touch_down': pl.Boolean,
    'close_at_up': pl.Boolean, 'close_at_down': pl.Boolean,
    'one_word_up': pl.Boolean, 'one_word_down': pl.Boolean,
    'suspended': pl.Boolean, 'can_buy': pl.Boolean, 'can_sell': pl.Boolean,
}

_QUOTE_COLUMNS = ['date', 'ts_code', 'open', 'high', 'low', 'close',
                  'pre_close', 'volume']


# ----------------------------------------------------------------------
# 路径
# ----------------------------------------------------------------------
def output_dir(store_root: Path | str) -> Path:
    return Path(store_root) / 'meta' / 'limit' / 'daily'


def manifest_path(store_root: Path | str) -> Path:
    return Path(store_root) / 'meta' / 'limit' / 'manifest.json'


def comparison_path(store_root: Path | str) -> Path:
    return Path(store_root) / 'meta' / 'limit' / 'comparison.json'


def reconcile_path(store_root: Path | str) -> Path:
    return Path(store_root) / 'meta' / 'limit' / 'reconcile_daily.parquet'


def freshness_path(store_root: Path | str) -> Path:
    return Path(store_root) / 'meta' / 'limit' / 'freshness.json'


def _month_spans(start: date, end: date) -> Iterable[tuple[date, date, str]]:
    cursor = date(start.year, start.month, 1)
    while cursor <= end:
        nxt = date(cursor.year + (cursor.month == 12),
                   1 if cursor.month == 12 else cursor.month + 1, 1)
        yield max(start, cursor), min(end, nxt - timedelta(days=1)), f'{cursor:%Y%m}'
        cursor = nxt


def _date_lit(value: date) -> pl.Expr:
    return pl.lit(value, dtype=pl.Date)


from src.utils.hashing import sha256_file as _sha256


# ----------------------------------------------------------------------
# 输入
# ----------------------------------------------------------------------
def _quote_files(root: Path) -> list[str]:
    """按当前布局列个股行情文件（旧布局深度 3 / 新布局深度 4，含标的数下限）。

    兜底：没有 ``market`` 层的旧式平铺目录（``quotes/stock/*.parquet``，仅测试
    夹具与早期快照存在）在布局解析为空时按浅层列出，保持改造前的可读性；
    正式库走布局助手，深度写错仍按下限硬失败。
    """
    try:
        files = quote_kind_files(root, 'stock',
                                 min_files=quote_symbol_floor(root, 'stock'),
                                 context='limit_board 个股行情')
    except QuoteGlobError as exc:
        base = root / 'quotes' / 'stock'
        legacy = (sorted(path for path in base.glob('*.parquet') if path.is_file())
                  if base.is_dir() else [])
        if not legacy:
            raise RuntimeError(
                f'{root}/quotes/stock 下没有个股行情，无法构建涨跌停标记') from exc
        files = legacy
    return [str(path) for path in files]


def _scan_quote_files(root: Path) -> pl.LazyFrame:
    """按当前布局扫描个股行情。

    新布局 ``history`` + ``current`` 分片会有同日两行，这里按 ``(ts_code, date)``
    取后写者（``keep='last'``）；旧布局单文件不去重，执行计划与改造前一致。
    """
    frame = pl.scan_parquet(_quote_files(root), extra_columns='ignore')
    if quotes_layout(root) == QUOTES_LAYOUT_SHARDED:
        frame = frame.unique(subset=list(QUOTE_ROW_KEYS), keep='last')
    return frame


def _sessions(root: Path) -> list[date]:
    """真实交易日：优先 breadth 日频（全历史开市日），缺失时退回行情日期。"""
    breadth = root / 'meta' / 'breadth' / 'breadth_daily.parquet'
    if breadth.is_file():
        days = sorted(pl.read_parquet(breadth, columns=['trade_date'])
                      ['trade_date'].to_list())
        if days:
            return days
    days = (_scan_quote_files(root)
            .select(pl.col('date').unique().sort()).collect()['date'].to_list())
    return [day for day in days if day is not None]


def _basic(root: Path) -> pl.DataFrame:
    frame = pl.read_parquet(root / 'meta' / 'stock_basic.parquet',
                            columns=['ts_code', 'list_date', 'board'])
    return frame.unique('ts_code')


def _st_panel(root: Path, start: date, end: date) -> pl.DataFrame:
    files = sorted((root / 'meta' / 'st' / 'daily').glob('st_daily_[0-9]*.parquet'))
    if not files:
        raise RuntimeError('缺少逐日 ST 面板 meta/st/daily，先执行 '
                           'python tools/build_st_daily.py')
    return (pl.scan_parquet([str(path) for path in files], extra_columns='ignore')
            .filter((pl.col('trade_date') >= start) & (pl.col('trade_date') <= end))
            .select(['trade_date', 'ts_code', 'status']).collect())


def _limit_pct_map(codes: Iterable[str],
                   board_by_code: dict[str, str] | None = None) -> pl.DataFrame:
    """(ts_code, era, st_rank) → 整数百分比。

    板块优先取 ``board_by_code``（构建时由 stock_basic.board + 号段表解析出的
    逐码板块），否则按代码号段解析；同源调用 ``resolve_limit_pct_by_board``。
    号段表和家族都推不出板块的代码按 ``UNKNOWN_BOARD_LIMIT_PCT`` 计算，不静默
    套用主板 10%。
    """
    rows: list[tuple[str, int, int, int]] = []
    board_by_code = board_by_code or {}
    pre = ExecutionRules.CHINEXT_REG_DATE - timedelta(days=1)
    post = ExecutionRules.CHINEXT_REG_DATE
    relax = ExecutionRules.ST_MAIN_RELAX_DATE
    for code in sorted(set(codes)):
        board = board_by_code.get(code)
        if board is None:
            board = ExecutionRules.resolve_board_label(code)
        for era, sample in ((0, pre), (1, post), (2, relax)):
            for rank, is_st in ((0, False), (1, True), (2, None)):
                if board in KNOWN_BOARDS:
                    pct = ExecutionRules.resolve_limit_pct_by_board(
                        board, is_st=is_st, trade_date=sample)
                    if pct is None:  # 理论上不会发生，保守兜底
                        pct = UNKNOWN_BOARD_LIMIT_PCT
                else:
                    pct = UNKNOWN_BOARD_LIMIT_PCT
                rows.append((code, era, rank, int(round(pct * 100))))
    return pl.DataFrame(
        rows, schema={'ts_code': pl.Utf8, 'era': pl.Int8, 'st_rank': pl.Int8,
                      'pct': pl.Int64}, orient='row')


def _board_expr() -> pl.Expr:
    """板块标签：stock_basic.board 优先；缺失时按号段表/号段家族推导。

    号段表和家族都推不出时返回 ``unknown_board``，不再兜底成主板，避免新号段
    被静默按 10% 计算。``.BJ`` 后缀本身即确定北交所，优先于前缀推导。
    """
    code = pl.col('ts_code').str.split('.').list.first()
    registered = dict(ExecutionRules.BOARD_PREFIX_REGISTRY)
    family = dict(ExecutionRules.PREFIX_FAMILY_BOARD)
    derived = pl.coalesce([
        code.str.slice(0, 3).replace_strict(
            registered, default=None, return_dtype=pl.Utf8),
        code.str.slice(0, 2).replace_strict(
            family, default=None, return_dtype=pl.Utf8),
    ])
    return (pl.when(pl.col('board').is_not_null()).then(pl.col('board'))
            .when(pl.col('ts_code').str.ends_with('.BJ')).then(pl.lit('北交所'))
            .otherwise(derived)
            .fill_null(pl.lit(UNKNOWN_BOARD)).alias('board'))


def scan_prefixes(root: Path | str) -> dict[str, Any]:
    """扫描码表的 3 位代码前缀，与号段表比对，返回登记/自动补充/未登记清单。

    * ``registered_prefixes``：命中已登记号段表（含 2 位段 83/87/88 的覆盖）；
    * ``auto_registered``：仅命中号段家族的新号段，构建时自动补入并记日志；
    * ``unregistered_prefixes``：两张表都推不出板块的前缀，必须人工补规则；
    * ``unknown_board_codes``：属于上述未登记前缀的代码（板型未知）。
    """
    basic = pl.read_parquet(Path(root) / 'meta' / 'stock_basic.parquet',
                            columns=['ts_code', 'board'])
    codes = [str(code) for code in basic['ts_code'].to_list() if code]
    scanned = sorted({code.split('.')[0][:3] for code in codes if code.split('.')[0]})
    registered: list[str] = []
    auto: list[dict[str, str]] = []
    unregistered: list[str] = []
    for prefix in scanned:
        hit = ExecutionRules.resolve_prefix_board(prefix)
        if hit is None:
            unregistered.append(prefix)
            continue
        board, source = hit
        if source == 'registry':
            registered.append(prefix)
        else:
            auto.append({'prefix': prefix, 'board': board,
                         'basis': f'号段家族 {prefix[:2]} → {board}'})
    unknown_codes = sorted({
        code for code, board in zip(codes, basic['board'].to_list(), strict=True)
        if board not in KNOWN_BOARDS
        and ExecutionRules.resolve_board_label(code) == ''})
    return {
        'scanned_prefixes': scanned,
        'registered_prefixes': registered,
        'auto_registered': auto,
        'unregistered_prefixes': unregistered,
        'unknown_board_codes': unknown_codes,
        'registry_size': len(ExecutionRules.BOARD_PREFIX_REGISTRY),
        'family_size': len(ExecutionRules.PREFIX_FAMILY_BOARD),
    }


# ----------------------------------------------------------------------
# 计算
# ----------------------------------------------------------------------
def _prepare(root: Path, start: date, end: date) -> tuple[pl.DataFrame, dict[str, Any]]:
    """读取并对齐行情 / 上市日 / ST 状态，返回带中间列的长表。"""
    quotes = (_scan_quote_files(root)
              .filter(pl.col('date') >= pl.lit(start - timedelta(days=45),
                                               dtype=pl.Date))
              .select(_QUOTE_COLUMNS).collect())
    counters: dict[str, Any] = {'quote_rows': quotes.height,
                                'quote_codes': quotes['ts_code'].n_unique()}
    quotes = quotes.sort(['ts_code', 'date'])

    sessions = _sessions(root)
    sess = pl.DataFrame({'date': sessions}).with_row_index('sidx')
    basic = _basic(root)
    st = _st_panel(root, start, end)

    frame = (quotes
             .with_columns(pl.col('date').cum_count().over('ts_code')
                           .cast(pl.Int32).alias('row_no'))
             .join(sess, on='date', how='left'))
    frame = (frame.join(basic, on='ts_code', how='left')
             .join(sess.rename({'date': 'list_date', 'sidx': 'lidx'}),
                   on='list_date', how='left'))
    # 发行价（meta/new_share）：仅用于 2014 年后改革前新股首日的 144%/64%
    # 申报区间。price_is_zero 或 issue_date 缺失的行不参与，继续保守双禁。
    ns_path = root / 'meta' / 'new_share.parquet'
    if ns_path.exists():
        new_share = pl.read_parquet(ns_path).select([
            'ts_code',
            pl.col('issue_date').alias('new_share_issue_date'),
            pl.col('price').cast(pl.Float64).alias('issue_price'),
            pl.col('price_is_zero').alias('issue_price_is_zero'),
        ])
        frame = frame.join(new_share, on='ts_code', how='left')
        counters['new_share_rows'] = new_share.height
    else:
        frame = frame.with_columns([
            pl.lit(None, dtype=pl.Date).alias('new_share_issue_date'),
            pl.lit(None, dtype=pl.Float64).alias('issue_price'),
            pl.lit(None, dtype=pl.Boolean).alias('issue_price_is_zero'),
        ])
        counters['new_share_rows'] = 0
    frame = frame.with_columns(
        (pl.col('sidx').cast(pl.Int64) - pl.col('lidx').cast(pl.Int64) + 1)
        .cast(pl.Int32).alias('listing_days'))
    counters['listing_days_missing'] = int(frame['listing_days'].null_count())

    st = st.rename({'trade_date': 'date'})
    frame = frame.join(st, on=['date', 'ts_code'], how='left')
    status = pl.col('status')
    frame = frame.with_columns([
        pl.when(status.is_in(['st', '*st'])).then(pl.lit('st'))
        .when(status.is_null() | (status == 'unknown')).then(pl.lit('unknown'))
        .otherwise(pl.lit('non_st')).alias('st_status'),
        pl.when(status.is_in(['st', '*st'])).then(1)
        .when(status.is_null() | (status == 'unknown')).then(2)
        .otherwise(0).cast(pl.Int8).alias('st_rank'),
        pl.when(pl.col('date') >= _date_lit(ExecutionRules.ST_MAIN_RELAX_DATE))
        .then(2)
        .when(pl.col('date') >= _date_lit(ExecutionRules.CHINEXT_REG_DATE))
        .then(1).otherwise(0).cast(pl.Int8).alias('era'),
    ])
    counters['st_panel_missing'] = int((frame['st_rank'] == 2).sum())

    # 名称史：按 (ts_code, date) 取当日生效的名称段（区间左闭右闭），并用同段
    # 上一行拿「前一名称」。用于退市整理期、股改复牌、撤销/实施 ST 识别。
    frame = _attach_name(frame, root, counters)
    # 停牌逐日：复牌首日（前一交易日后停牌 ≥3 日且有停牌日证据）不设涨跌停。
    frame = _attach_resume(frame, root, counters)
    return frame, counters


def _attach_name(frame: pl.DataFrame, root: Path,
                 counters: dict[str, Any]) -> pl.DataFrame:
    """左连接当日名称段，产出 name_today / name_start / name_reason / prior_name。"""
    path = root / 'meta' / 'name_history.parquet'
    if not path.exists():
        return frame.with_columns([
            pl.lit(None, dtype=pl.Utf8).alias('name_today'),
            pl.lit(None, dtype=pl.Date).alias('name_start'),
            pl.lit(None, dtype=pl.Utf8).alias('name_reason'),
            pl.lit(None, dtype=pl.Utf8).alias('prior_name'),
            pl.lit(False).alias('is_g_code'),
        ])
    nh = pl.read_parquet(path, columns=[
        'ts_code', 'name', 'start_date', 'end_date', 'change_reason'])
    nh = nh.filter(pl.col('start_date').is_not_null()).sort(['ts_code', 'start_date'])
    g_codes = set(nh.filter(pl.col('name').str.starts_with('G'))['ts_code'].unique())
    nh = nh.with_columns(
        pl.col('name').shift(1).over('ts_code').alias('prior_name'))
    left = frame.sort(['ts_code', 'date'])
    right = nh.with_columns(
        pl.col('start_date').alias('date'),
        pl.col('start_date').alias('name_start')).rename(
        {'name': 'name_today', 'change_reason': 'name_reason'}).sort(
        ['ts_code', 'date'])
    left = left.join_asof(right, on='date', by='ts_code', strategy='backward')
    # 区间右端校验：asof 取到 start<=date 的最近段，若其 end<date 视为无名称
    left = left.with_columns(
        pl.when((pl.col('end_date').is_not_null()) & (pl.col('date') > pl.col('end_date')))
        .then(None).otherwise(pl.col('name_today')).alias('name_today'))
    left = left.with_columns(
        pl.col('ts_code').is_in(list(g_codes)).alias('is_g_code'))
    counters['name_rows'] = nh.height
    return left


def _attach_resume(frame: pl.DataFrame, root: Path,
                   counters: dict[str, Any]) -> pl.DataFrame:
    """复牌首日标记：与上一根行情间隔 ≥3 个自然日且期间确有停牌日。

    只看「复牌」本身，不区分停牌原因；交易所对长期停牌复牌首日的价格基准
    会重估（不设涨跌停），本次按其口径将这些行 limit_pct/价格置空并留 basis。
    """
    frame = frame.sort(['ts_code', 'date']).with_columns(
        pl.col('date').shift(1).over('ts_code').alias('_prev_date'))
    frame = frame.with_columns(
        (pl.col('date') - pl.col('_prev_date')).dt.total_days()
        .cast(pl.Int64).alias('_gap_days'))
    path = root / 'meta' / 'suspension' / 'suspension_daily.parquet'
    if not path.exists():
        counters['resume_rows'] = 0
        return frame.with_columns(pl.lit(False).alias('is_resume'))
    susp = pl.read_parquet(path, columns=['ts_code', 'trade_date'])
    susp_by: dict[str, list[date]] = {}
    for code, day in susp.iter_rows(named=False):
        if day is not None:
            susp_by.setdefault(code, []).append(day)
    import bisect  # noqa: PLC0415
    for days in susp_by.values():
        days.sort()
    hits: set[tuple[str, date]] = set()
    cand = frame.filter((pl.col('_gap_days') >= 2)
                        & pl.col('_prev_date').is_not_null()).select(
        ['ts_code', '_prev_date', 'date'])
    for code, prev_day, day in cand.iter_rows(named=False):
        arr = susp_by.get(code)
        if not arr:
            continue
        i = bisect.bisect_right(arr, prev_day)
        if i < len(arr) and arr[i] < day:
            hits.add((code, day))
    if hits:
        keys = pl.DataFrame(list(hits), schema={'ts_code': pl.Utf8,
                                                'date': pl.Date}, orient='row')
        keys = keys.with_columns(pl.lit(True).alias('is_resume'))
        frame = frame.join(keys, on=['ts_code', 'date'], how='left')
        frame = frame.with_columns(pl.col('is_resume').fill_null(False))
    else:
        frame = frame.with_columns(pl.lit(False).alias('is_resume'))
    counters['resume_rows'] = int(frame['is_resume'].sum())
    return frame


def _ensure_mark_columns(frame: pl.DataFrame) -> pl.DataFrame:
    # 允许单元测试直接传入精简帧：名称/复牌相关列由 _prepare 提供，缺失时按
    # 「无名称史、非复牌」兜底，不影响既有用例。
    for column, dtype, default in (
            ('name_today', pl.Utf8, None), ('name_start', pl.Date, None),
            ('name_reason', pl.Utf8, None), ('prior_name', pl.Utf8, None),
            ('is_g_code', pl.Boolean, False), ('is_resume', pl.Boolean, False)):
        if column not in frame.columns:
            frame = frame.with_columns(pl.lit(default, dtype=dtype).alias(column))
    return frame

def _attach_board_pct(frame: pl.DataFrame) -> pl.DataFrame:
    # 先定板块，再按板块推幅度：号段表/家族都推不出板块的代码走 unknown_board，
    # 按最保守的 5% 计算（见 UNKNOWN_BOARD_LIMIT_PCT 注释），不静默默认 10%。
    frame = frame.with_columns(_board_expr())
    board_by_code = dict(frame.select(['ts_code', 'board']).unique()
                         .iter_rows())
    pct_map = _limit_pct_map(frame['ts_code'].unique().to_list(), board_by_code)
    frame = frame.join(pct_map, on=['ts_code', 'era', 'st_rank'], how='left')
    frame = frame.with_columns(
        pl.col('pct').fill_null(int(round(UNKNOWN_BOARD_LIMIT_PCT * 100)))
        .cast(pl.Int64))
    # 板块常规幅度（不含 ST 收窄）：退市整理期、股改等按常规幅度而非 ST 5%
    regular_map = (pct_map.filter(pl.col('st_rank') == 0)
                   .select(['ts_code', 'era', pl.col('pct').alias('pct_regular')]))
    frame = frame.join(regular_map, on=['ts_code', 'era'], how='left')
    return frame

def _mark_corporate_actions(frame: pl.DataFrame) -> pl.DataFrame:
    # 口径标记：退市整理期 / 股改复牌 / 北交所开市前新三板 / 复牌首日
    name_t = pl.col('name_today')
    name_u = name_t.str.to_uppercase()
    prior_name = pl.col('prior_name')
    prior_u = prior_name.str.to_uppercase()
    # 股改 S 前缀只认「S+名称」（S厦港务/S阿胶），不能把 ST/*ST 误当股改
    s_today = (name_t.str.starts_with('S') & ~name_u.str.starts_with('ST')
               & ~name_u.str.starts_with('S*'))
    s_prior = (prior_name.str.starts_with('S') & ~prior_u.str.starts_with('ST')
               & ~prior_u.str.starts_with('S*'))
    is_delist = ((pl.col('name_reason') == '退市整理期')
                 | name_t.str.contains('退')
                 | (name_t.str.starts_with('*') & ~name_u.str.starts_with('*ST'))
                 ).fill_null(False)
    delist_first = (is_delist & pl.col('name_start').is_not_null()
                    & (pl.col('date') == pl.col('name_start')))
    # 股改复牌只发生在「名称切换当日」：由 G/S 名称切回正常名，或当日启用
    # G 名（实施日）。不能按「前一段名是 G/S」对整段后续交易日都置空——万科A
    # 自 2006 年改名后前一段永远是 G万科A，按段判会把 2026 年全部误当复牌日。
    transition = (pl.col('name_start').is_not_null()
                  & (pl.col('date') == pl.col('name_start')))
    gs_today = name_t.str.starts_with('G') | s_today
    gs_prior = prior_name.str.starts_with('G') | s_prior
    is_gshare = (transition & (gs_today | gs_prior)
                 & (pl.col('date') <= _date_lit(date(2007, 12, 31)))).fill_null(False)
    is_bse_pre = (pl.col('ts_code').str.ends_with('.BJ')
                  & (pl.col('date') < _date_lit(BSE_UNLIMITED_SINCE))).fill_null(False)
    # 交易所公告明确不设涨跌幅的新增股份上市日：盖过复牌判定，单独留 basis。
    announced = pl.concat_str(
        [pl.col('date').cast(pl.Utf8), pl.col('ts_code')], separator='|'
    ).is_in(_NO_LIMIT_ANNOUNCED_KEYS).fill_null(False)
    frame = frame.with_columns([
        is_delist.alias('_is_delist'), delist_first.alias('_delist_first'),
        is_gshare.alias('_is_gshare'), is_bse_pre.alias('_is_bse_pre'),
        announced.alias('_no_limit_announced'),
        (pl.col('is_resume').fill_null(False) & ~announced).alias('_is_resume'),
    ])
    frame = frame.with_columns(
        (pl.col('_delist_first') | pl.col('_is_gshare')
         | pl.col('_is_bse_pre') | pl.col('_is_resume')
         | pl.col('_no_limit_announced')).alias('_no_limit'))
    # 退市整理期（非首日）按板块常规幅度，不套 ST 5%；首日已置空
    frame = frame.with_columns(
        pl.when(pl.col('_is_delist') & ~pl.col('_delist_first'))
        .then(pl.col('pct_regular').fill_null(pl.col('pct')))
        .otherwise(pl.col('pct')).alias('pct'))
    return frame

def _attach_prev_close(frame: pl.DataFrame,
                           counters: dict[str, Any]) -> pl.DataFrame:
    # 前收盘：原始 pre_close 优先，缺失时用最近收盘补；首日仍缺且非北交所时
    # 用当日开盘价代前收（单禁口径），最后才留空。来源逐行留痕。
    raw_pre = (pl.when((pl.col('pre_close') > 0) & pl.col('pre_close').is_finite())
               .then(pl.col('pre_close')))
    derived = pl.col('close').shift(1).over('ts_code')
    first_day_open = ((pl.col('listing_days') == 1)
                      & (pl.col('board') != '北交所')
                      & (pl.col('open') > 0) & pl.col('open').is_finite())
    frame = frame.with_columns([
        raw_pre.alias('_raw_pre'),
        derived.alias('_derived_pre'),
    ]).with_columns([
        pl.col('_raw_pre').fill_null(pl.col('_derived_pre')).fill_null(
            pl.when(first_day_open).then(pl.col('open'))).alias('prev_close'),
        pl.when(pl.col('_raw_pre').is_not_null()).then(pl.lit('quote'))
        .when(pl.col('_derived_pre').is_not_null()).then(pl.lit('derived_prev_close'))
        .when(first_day_open).then(pl.lit('first_day_open'))
        .otherwise(pl.lit('none')).alias('prev_close_source'),
    ])
    counters['prev_close_derived'] = int(
        (frame['prev_close_source'] == 'derived_prev_close').sum())
    counters['prev_close_first_day_open'] = int(
        (frame['prev_close_source'] == 'first_day_open').sum())
    counters['prev_close_missing'] = int((frame['prev_close_source'] == 'none').sum())
    return frame

def _mark_listing_phase(frame: pl.DataFrame,
                            counters: dict[str, Any]) -> pl.DataFrame:
    exempt = (
        ((pl.col('board') == '科创板')
         & (pl.col('list_date') >= _date_lit(STAR_UNLIMITED_SINCE))
         & (pl.col('listing_days') <= 5))
        | ((pl.col('board') == '创业板')
           & (pl.col('list_date') >= _date_lit(ExecutionRules.CHINEXT_REG_DATE))
           & (pl.col('listing_days') <= 5))
        | ((pl.col('board') == '北交所')
           & (pl.col('listing_days') <= 1))
        | (pl.col('board').is_in(list(MAIN_BOARDS))
           & (pl.col('list_date') >= _date_lit(MAIN_UNLIMITED_SINCE))
           & (pl.col('listing_days') <= 5))
    )
    frame = frame.with_columns([
        pl.when(exempt).then(pl.lit('exempt'))
        .when(pl.col('listing_days') == 1).then(pl.lit('legacy'))
        .otherwise(pl.lit('normal')).alias('listing_phase'),
    ])
    counters['listing_exempt_rows'] = int((frame['listing_phase'] == 'exempt').sum())
    counters['listing_legacy_rows'] = int((frame['listing_phase'] == 'legacy').sum())
    return frame

def _apply_ex_rights_reference(
        frame: pl.DataFrame,
        counters: dict[str, Any]) -> tuple[pl.DataFrame, pl.Expr]:
    """把交易所公告确定的前收参考价写回 ``prev_close``，返回 (帧, basis 表达式)。

    只命中 :data:`EX_RIGHTS_REFERENCE` 里的 (交易日, 代码)；其余行不动。
    命中行的 ``prev_close`` 允许三种合法形态：注册表登记的原始前收、行情按
    复权因子重算后的除权参考价（如 000536.SZ 2014-09-25 = 30.1648954），或
    注册表显式登记的行情供给值 ``prev_close_quote``（如 600691.SH 2015-07-09
    的 3.69697：定向转增的持有者复权口径 ≠ 交易所总股本参考价）。
    参考价在注册表里按交易所口径取到分，故该分支先归一到分再比，容差 1e-6；
    三者都不符才失败，避免输入漂移后静默按旧参考价复算。
    ``prev_close_source`` 改写为 ``ex_rights_reference``，原始前收与算式保留在
    注册表及取证文件中。
    """
    empty = pl.lit(None, dtype=pl.Utf8).alias('_ex_ref_basis')
    if not EX_RIGHTS_REFERENCE:
        return frame.with_columns(empty), pl.lit(None, dtype=pl.Utf8)
    rows = [{'date': date.fromisoformat(day), 'ts_code': code,
             '_ex_ref_price': spec['ref_price'],
             '_ex_ref_basis': spec['basis'],
             '_ex_prev_raw': spec['prev_close_raw'],
             '_ex_prev_quote': spec.get('prev_close_quote')}
            for (day, code), spec in EX_RIGHTS_REFERENCE.items()]
    patch = pl.DataFrame(rows, schema={
        'date': pl.Date, 'ts_code': pl.Utf8, '_ex_ref_price': pl.Float64,
        '_ex_ref_basis': pl.Utf8, '_ex_prev_raw': pl.Float64,
        '_ex_prev_quote': pl.Float64})
    frame = frame.join(patch, on=['date', 'ts_code'], how='left')
    hit = frame.filter(pl.col('_ex_ref_price').is_not_null()
                       & pl.col('prev_close').is_not_null())
    # 除权日行情 pre_close 已按复权因子重算：000536.SZ 2014-09-25 = 30.1648954
    # 对应注册表按分发布的参考价 30.16，故参考价分支先归一到分再比。
    prev_cents = (pl.col('prev_close') * 100).round(0)
    ref_cents = (pl.col('_ex_ref_price') * 100).round(0)
    hit_raw = (pl.col('prev_close') - pl.col('_ex_prev_raw')).abs() <= 1e-6
    hit_ref = (prev_cents - ref_cents).abs() <= 1e-6
    hit_quote = (pl.col('_ex_prev_quote').is_not_null()
                 & ((pl.col('prev_close') - pl.col('_ex_prev_quote')).abs() <= 1e-6))
    bad = hit.filter(~hit_raw & ~hit_ref & ~hit_quote)
    if bad.height:
        raise RuntimeError(
            '除权参考价注册行与行情前收不一致（原始前收、除权参考价与登记'
            '行情值均不符）：'
            f'{bad.select(["ts_code", "date", "prev_close", "_ex_prev_raw", "_ex_ref_price", "_ex_prev_quote"]).to_dicts()}')
    # 交易所已为当日公布除权参考价，说明当日按参考价设涨跌幅限制。若该日同时
    # 被复牌规则判为「不设涨跌幅」（如 000972 股权登记日停牌一天后复牌），
    # 以公告参考价为准恢复限制：只清掉复牌这一项，退市整理首日/股改/北交所
    # 平移等其它不设限原因保持不变。
    ex_ref = pl.col('_ex_ref_price').is_not_null()
    frame = frame.with_columns([
        pl.when(ex_ref)
        .then(pl.col('_ex_ref_price')).otherwise(pl.col('prev_close'))
        .alias('prev_close'),
        pl.when(ex_ref)
        .then(pl.lit('ex_rights_reference'))
        .otherwise(pl.col('prev_close_source')).alias('prev_close_source'),
        pl.when(ex_ref)
        .then(pl.col('_delist_first') | pl.col('_is_gshare') | pl.col('_is_bse_pre'))
        .otherwise(pl.col('_no_limit')).alias('_no_limit'),
        pl.when(ex_ref).then(pl.lit(False)).otherwise(pl.col('_is_resume'))
        .alias('_is_resume'),
    ])
    counters['ex_rights_reference_rows'] = int(hit.height)
    return frame, pl.col('_ex_ref_basis')


def _apply_marks(frame: pl.DataFrame, counters: dict[str, Any]) -> pl.DataFrame:
    frame = _ensure_mark_columns(frame)
    frame = _attach_board_pct(frame)
    frame = _mark_corporate_actions(frame)
    frame = _attach_prev_close(frame, counters)
    frame = _mark_listing_phase(frame, counters)
    frame, ex_ref_basis = _apply_ex_rights_reference(frame, counters)

    valid = (pl.col('prev_close').is_not_null() & (pl.col('prev_close') > 0)
             & (pl.col('listing_phase') == 'normal') & ~pl.col('_no_limit'))
    frame = frame.with_row_index('_rid')
    # 参考价先四舍五入到分（交易所口径）：+0.5001 再向下取整，规避 47.145 这类
    # 二进制表示 4714.4999 被截成 4714 的错误；与 resolve_limit_price 的新口径一致。
    pre_c = ((pl.col('prev_close') * 100) + 0.5001).floor().cast(pl.Int64)
    up_c = (pre_c * (100 + pl.col('pct')) + 50) // 100
    down_c = (pre_c * (100 - pl.col('pct')) + 50) // 100
    open_c = (pl.col('open') * 100).round(0).cast(pl.Int64)
    high_c = (pl.col('high') * 100).round(0).cast(pl.Int64)
    low_c = (pl.col('low') * 100).round(0).cast(pl.Int64)
    close_c = (pl.col('close') * 100).round(0).cast(pl.Int64)
    frame = frame.with_columns([
        pre_c.alias('_pre_c'), up_c.alias('_up_c'), down_c.alias('_down_c'),
        open_c.alias('_open_c'), high_c.alias('_high_c'), low_c.alias('_low_c'),
        close_c.alias('_close_c'),
    ])
    # 参考价带分位以上小数的行数（仅留痕；价格已统一按分位参考价计算）
    frame = frame.with_columns(
        (((pl.col('prev_close') * 100 - pl.col('_pre_c')).abs() > 1e-6) & valid)
        .alias('_ref_odd'))
    counters['odd_prev_close_rows'] = int(frame['_ref_odd'].sum())

    # 缺对价数据的公司行为（股改对价送股、重整转增、恢复上市等）：按现有参考价
    # 算出的幅度与当日成交价矛盾，且本地无对价数据、推不出正确除权参考价，
    # 不臆造近似幅度，统一置空并标 g_share_unresolved，避免误判跌停/一字板。
    _out_band = ((pl.col('close') > (pl.col('_up_c') / 100.0) + 0.005)
                 | (pl.col('close') < (pl.col('_down_c') / 100.0) - 0.005))
    _tradable = ((pl.col('volume') > 0) & pl.col('volume').is_finite())
    _unresolved = (valid & _out_band & _tradable).fill_null(False)
    frame = frame.with_columns([
        _unresolved.alias('_unresolved'),
        (pl.col('_no_limit') | _unresolved).alias('_no_limit'),
    ])
    counters['g_share_unresolved_rows'] = int(frame['_unresolved'].sum())
    valid = valid & ~pl.col('_unresolved')

    # 2014 年后、注册制改革前的新股首日：交易所按发行价的 144%/64% 设申报
    # 区间（+44% / -36%），涨跌幅相对发行价而非前收盘。发行价来自
    # meta/new_share；price=0 或 issue_date 缺失的不参与，继续保守双禁。
    # 沪深主板与改革前创业板适用；北交所（精选层/新三板平移）首日制度不
    # 纳入本次重建，仍走 unpriced 保守分支。
    # ``issue_price`` 缺失时 ``(issue_price > 0)`` 为空值，与其它条件做 AND 后
    # 整列变空：polars 的 ``pl.when(null)`` 按 false 处理，后续 ``~_legacy_priced``
    # 与 ``~_open_prev`` 也随之为空，导致缺发行价的行静默落到 ``otherwise('board')``、
    # 绕过「首日开盘代前收」兜底（13 行残差的成因）。这里显式归一成布尔。
    legacy_priced = (
        (pl.col('listing_phase') == 'legacy')
        & (pl.col('date') >= _date_lit(LEGACY_UNPRICED_SINCE))
        & (pl.col('issue_price') > 0).fill_null(False)
        & ~pl.col('issue_price_is_zero').fill_null(False)
        & pl.col('board').is_in(list(MAIN_BOARDS) + ['创业板'])
    )
    frame = frame.with_columns(legacy_priced.alias('_legacy_priced'))
    priced = frame.filter(pl.col('_legacy_priced')).select(['_rid', 'issue_price'])
    if priced.height:
        rows = []
        for rid, issue in priced.iter_rows():
            rows.append((
                rid,
                int(round(ExecutionRules.resolve_limit_price(
                    issue, LEGACY_UP_PCT, 'buy') * 100)),
                int(round(ExecutionRules.resolve_limit_price(
                    issue, LEGACY_DOWN_PCT, 'sell') * 100)),
            ))
        fix = pl.DataFrame(rows, schema={'_rid': pl.UInt32, '_lg_up': pl.Int64,
                                         '_lg_down': pl.Int64}, orient='row')
        frame = (frame.join(fix, on='_rid', how='left').with_columns([
            pl.when(pl.col('_legacy_priced')).then(pl.col('_lg_up'))
            .otherwise(pl.col('_up_c')).alias('_up_c'),
            pl.when(pl.col('_legacy_priced')).then(pl.col('_lg_down'))
            .otherwise(pl.col('_down_c')).alias('_down_c'),
        ]))
    counters['legacy_priced_rows'] = int(priced.height)
    counters['legacy_unpriced_rows'] = int(frame.filter(
        (pl.col('listing_phase') == 'legacy')
        & (pl.col('date') >= _date_lit(LEGACY_UNPRICED_SINCE))
        & ~pl.col('_legacy_priced')).height)

    suspended = (pl.col('volume').is_null() | ~pl.col('volume').is_finite()
                 | (pl.col('volume') <= 0))
    frame = frame.with_columns(suspended.alias('suspended'))
    counters['suspended_rows'] = int(frame['suspended'].sum())

    def _mask(expression: pl.Expr) -> pl.Expr:
        # 普通日 + 改革前已定价首日 + 首日开盘代前收 都有价格边界；exempt/无前收日不出标记。
        return pl.when(valid | pl.col('_legacy_priced') | pl.col('_open_prev')).then(
            expression).otherwise(None)

    touch_up = _mask(pl.col('_high_c') >= pl.col('_up_c'))
    touch_down = _mask(pl.col('_low_c') <= pl.col('_down_c'))
    close_up = _mask(pl.col('_close_c') >= pl.col('_up_c'))
    close_down = _mask(pl.col('_close_c') <= pl.col('_down_c'))
    flat = pl.col('_high_c') == pl.col('_low_c')
    one_up = _mask(flat & (pl.col('_high_c') >= pl.col('_up_c')))
    one_down = _mask(flat & (pl.col('_low_c') <= pl.col('_down_c')))

    open_blocked_up = pl.col('_open_c') >= pl.col('_up_c')
    open_blocked_down = pl.col('_open_c') <= pl.col('_down_c')
    fallback_up = flat & (pl.col('_close_c') >= pl.col('_up_c'))
    fallback_down = flat & (pl.col('_close_c') <= pl.col('_down_c'))
    blocked_up = (pl.when(pl.col('_open_c').is_not_null()).then(open_blocked_up)
                  .otherwise(fallback_up))
    blocked_down = (pl.when(pl.col('_open_c').is_not_null()).then(open_blocked_down)
                    .otherwise(fallback_down))
    prices_ok = (pl.col('_close_c').is_not_null()
                 & pl.col('prev_close').is_not_null())
    normal = pl.col('listing_phase') == 'normal'
    # 改革前首日分三段：2014 年前无涨跌幅限制；2014 年起有发行价的行按
    # 144%/64% 申报区间；缺发行价（price=0 / issue_date 缺失）的仍 fail-closed。
    legacy_no_limit = (pl.col('listing_phase') == 'legacy') & (
        pl.col('date') < _date_lit(LEGACY_UNPRICED_SINCE))
    # 前收缺失、但已用首日开盘代前收的非北交所行：给常规幅度，降为单禁。
    # 已定性的 13 行缺参考价首日按名单排除：开盘价不是它们当日的有效参考价
    # （9/13 行收盘落在开盘价推出的带外），必须保持置空。
    _missing_reference_day = pl.concat_str(
        [pl.col('date').cast(pl.Utf8), pl.col('ts_code')], separator='|'
    ).is_in(_PRICE_MISSING_REFERENCE_KEYS)
    first_day_open_row = ((pl.col('listing_phase') == 'legacy')
                          & (pl.col('date') >= _date_lit(LEGACY_UNPRICED_SINCE))
                          & ~pl.col('_legacy_priced')
                          & ~_missing_reference_day
                          & (pl.col('prev_close_source') == 'first_day_open'))
    frame = frame.with_columns(first_day_open_row.alias('_open_prev'))
    legacy_unpriced = ((pl.col('listing_phase') == 'legacy')
                       & (pl.col('date') >= _date_lit(LEGACY_UNPRICED_SINCE))
                       & ~pl.col('_legacy_priced') & ~pl.col('_open_prev')
                       & ~_missing_reference_day)
    can_buy = (pl.when(pl.col('listing_phase') == 'exempt').then(~pl.col('suspended'))
               .when(legacy_no_limit).then(~pl.col('suspended'))
               .when(pl.col('_no_limit')).then(~pl.col('suspended'))
               .when(pl.col('_legacy_priced')).then(
                   ~pl.col('suspended') & ~blocked_up.fill_null(True))
               .when(pl.col('_open_prev')).then(
                   ~pl.col('suspended') & ~blocked_up.fill_null(True))
               .when(legacy_unpriced).then(pl.lit(False))
               .when(~normal | ~prices_ok).then(pl.lit(False))
               .otherwise(~pl.col('suspended') & ~blocked_up.fill_null(True)))
    can_sell = (pl.when(pl.col('listing_phase') == 'exempt').then(~pl.col('suspended'))
                .when(legacy_no_limit).then(~pl.col('suspended'))
                .when(pl.col('_no_limit')).then(~pl.col('suspended'))
                .when(pl.col('_legacy_priced')).then(
                    ~pl.col('suspended') & ~blocked_down.fill_null(True))
                .when(pl.col('_open_prev')).then(
                    ~pl.col('suspended') & ~blocked_down.fill_null(True))
                .when(legacy_unpriced).then(pl.lit(False))
                .when(~normal | ~prices_ok).then(pl.lit(False))
                .otherwise(~pl.col('suspended') & ~blocked_down.fill_null(True)))
    limit_basis = (
        pl.when(pl.col('listing_phase') == 'exempt').then(pl.lit('new_stock_exempt'))
        .when(legacy_no_limit).then(pl.lit('new_stock_legacy_no_limit'))
        .when(pl.col('_legacy_priced')).then(pl.lit('new_stock_legacy_44_36'))
        .when(pl.col('_open_prev')).then(pl.lit('new_stock_legacy_first_day_open'))
        .when(legacy_unpriced).then(pl.lit('new_stock_legacy_unpriced'))
        .when(pl.col('_is_bse_pre')).then(pl.lit('bse_neeq_no_limit'))
        .when(pl.col('_delist_first')).then(pl.lit('delisting_initial'))
        .when(pl.col('_is_gshare')).then(pl.lit('g_share_reform'))
        .when(pl.col('_no_limit_announced')).then(pl.lit('no_limit_new_share_listing'))
        .when(pl.col('_is_resume')).then(pl.lit('resume_reference_reset'))
        .when(pl.col('_is_delist')).then(pl.lit('delist_consolidation'))
        # 交易所公告已定除权/除息参考价的行：按参考价复算并留证
        .when(pl.col('_ex_ref_basis').is_not_null()).then(pl.col('_ex_ref_basis'))
        # 缺对价数据、推不出除权参考价的行：置空并留证，不臆造近似幅度
        .when(pl.col('_unresolved')).then(pl.lit('g_share_unresolved'))
        # 号段推不出板块：留证并要求人工补规则，不按主板 10% 静默处理
        .when((pl.col('board') == UNKNOWN_BOARD)
              | ~pl.col('board').is_in(list(KNOWN_BOARDS)))
        .then(pl.lit(UNKNOWN_BOARD))
        .when(pl.col('st_rank') == 2).then(pl.lit('st_unknown'))
        .when((pl.col('st_rank') == 1) & (pl.col('pct') < pl.col('pct_regular'))).then(pl.lit('st'))
        .when(pl.col('st_rank') == 1).then(pl.lit('st_wide'))
        .otherwise(pl.lit('board'))
    )
    # 疑涨停、基准待外部证实：除权类 unresolved 里 close==high 的显式名单，
    # 只禁买不禁卖，保留 basis 以便追溯（见模块常量说明）。已按参考价回填并
    # 登记进 EX_RIGHTS_REFERENCE 的行仍是「非交易所原始限价」，同样只禁买。
    _suspected = pl.concat_str(
        [pl.col('date').cast(pl.Utf8), pl.col('ts_code')], separator='|'
    ).is_in(_SUSPECTED_LIMIT_UP_KEYS)
    can_buy = (pl.when(_suspected
                       & limit_basis.is_in(['g_share_unresolved',
                                            'ex_rights_reference']))
               .then(pl.lit(False)).otherwise(can_buy))
    # 已登记除权、当日封涨停却被当无涨跌停放行：按规则应设限，只禁买。
    _release_error = pl.concat_str(
        [pl.col('date').cast(pl.Utf8), pl.col('ts_code')], separator='|'
    ).is_in(_RELEASE_ERROR_LIMIT_UP_KEYS)
    can_buy = (pl.when(_release_error & (limit_basis == pl.lit('g_share_unresolved')))
               .then(pl.lit(False)).otherwise(can_buy))
    # 缺交易所参考价、涨跌停价不可计算且当日触界/临界：无法排除封跌停，只禁卖。
    # 名单唯一真源为 MISSING_REFERENCE_LIMIT_UNSELLABLE；basis 与空价格不动。
    _missing_reference = pl.concat_str(
        [pl.col('date').cast(pl.Utf8), pl.col('ts_code')], separator='|'
    ).is_in(_MISSING_REFERENCE_LIMIT_UNSELLABLE_KEYS)
    can_sell = (pl.when(_missing_reference
                        & (pl.col('_unresolved') | pl.col('_is_resume')))
                .then(pl.lit(False)).otherwise(can_sell))
    frame = frame.with_columns([
        touch_up.alias('touch_up'), touch_down.alias('touch_down'),
        close_up.alias('close_at_up'), close_down.alias('close_at_down'),
        one_up.alias('one_word_up'), one_down.alias('one_word_down'),
        can_buy.alias('can_buy'), can_sell.alias('can_sell'),
        limit_basis.alias('limit_basis'),
        pl.when(valid | pl.col('_legacy_priced') | pl.col('_open_prev')).then(pl.col('_up_c') / 100.0)
        .otherwise(None).alias('limit_up_price'),
        pl.when(valid | pl.col('_legacy_priced') | pl.col('_open_prev')).then(pl.col('_down_c') / 100.0)
        .otherwise(None).alias('limit_down_price'),
    ])
    _verify_price_rounding(frame)
    _verify_tradeability(frame, counters)

    return frame.select([
        pl.col('date').alias('trade_date'), pl.col('ts_code'), pl.col('board'),
        pl.col('st_status'), pl.col('listing_days'), pl.col('listing_phase'),
        pl.col('prev_close'), pl.col('prev_close_source'),
        (pl.when(pl.col('_legacy_priced') | pl.col('_no_limit'))
         .then(pl.lit(None, dtype=pl.Float64))
         .otherwise(pl.col('pct') / 100.0).alias('limit_pct')), pl.col('limit_basis'),
        pl.col('limit_up_price'), pl.col('limit_down_price'),
        pl.col('touch_up'), pl.col('touch_down'),
        pl.col('close_at_up'), pl.col('close_at_down'),
        pl.col('one_word_up'), pl.col('one_word_down'),
        pl.col('suspended'), pl.col('can_buy'), pl.col('can_sell'),
    ])


def _verify_price_rounding(frame: pl.DataFrame) -> None:
    """随机抽样把整数分结果与 resolve_limit_price 对拍，不一致即失败。"""
    sample = frame.filter(
        pl.col('limit_up_price').is_not_null()
        & ~pl.col('limit_basis').str.starts_with('new_stock'))
    if sample.height == 0:
        return
    take = min(PRICE_CHECK_SAMPLES, sample.height)
    picked = sample.sample(n=take, seed=42)
    bad = 0
    for prev, pct, up, down in zip(
            picked['prev_close'].to_list(), picked['pct'].to_list(),
            picked['limit_up_price'].to_list(), picked['limit_down_price'].to_list(),
            strict=True):
        limit = pct / 100.0
        if (abs(ExecutionRules.resolve_limit_price(prev, limit, 'buy') - up) > 1e-9
                or abs(ExecutionRules.resolve_limit_price(prev, limit, 'sell') - down) > 1e-9):
            bad += 1
    if bad:
        raise RuntimeError(f'整数分涨跌停价与 resolve_limit_price 抽样不一致：{bad}/{take}')


def _verify_tradeability(frame: pl.DataFrame, counters: dict[str, Any]) -> None:
    """随机抽样把 can_buy/can_sell 与 ``ExecutionRules.block_reason`` 对拍。"""
    # unknown_board 的幅度是刻意取的最保守值，与 block_reason 的默认 10% 不同，
    # 不参与「同口径」对拍；其正确性由 l0-health 的号段不变量与单元测试覆盖。
    sample = frame.filter(
        (pl.col('listing_phase') == 'normal')
        & (pl.col('limit_basis') != UNKNOWN_BOARD)
        & ~pl.col('_no_limit') & ~pl.col('_legacy_priced')
        & pl.col('prev_close').is_not_null() & (pl.col('prev_close') > 0))
    if sample.height == 0:
        return
    take = min(TRADE_CHECK_SAMPLES, sample.height)
    picked = sample.sample(n=take, seed=7)
    rules = ExecutionRules()
    bad = 0
    for row in picked.select([
            'ts_code', 'date', 'prev_close', 'open', 'high', 'low', 'close',
            'volume', 'st_status', 'can_buy', 'can_sell']).iter_rows(named=True):
        is_st = None if row['st_status'] == 'unknown' else row['st_status'] == 'st'
        for side, column in (('buy', 'can_buy'), ('sell', 'can_sell')):
            expected = rules.block_reason(
                side, prev_close=row['prev_close'], open_price=row['open'],
                high=row['high'], low=row['low'], close=row['close'],
                volume=row['volume'], ts_code=row['ts_code'],
                is_st=is_st, trade_date=row['date']) is None
            if expected != row[column]:
                bad += 1
    counters['tradeability_check_mismatch'] = bad
    if bad:
        raise RuntimeError(f'可买可卖与 ExecutionRules.block_reason 抽样不一致：'
                           f'{bad}/{take * 2}')


# ----------------------------------------------------------------------
# 与 breadth 对拍
# ----------------------------------------------------------------------
def _compare(marks: pl.DataFrame, root: Path,
             counters: dict[str, Any]) -> tuple[dict[str, Any], pl.DataFrame]:
    """逐日对拍：新表 close_at_up/down vs breadth limit_up/down，并给差异归因。"""
    from src.data.quality.code_migration import load_entity_index  # noqa: PLC0415

    stored = pl.read_parquet(
        root / 'meta' / 'breadth' / 'breadth_daily.parquet',
        columns=['trade_date', 'limit_up_count', 'limit_down_count'])
    intervals = pl.read_parquet(
        root / 'meta' / 'st' / 'st_intervals.parquet',
        columns=['ts_code', 'start_date', 'end_date', 'flag'])
    intervals = intervals.filter(pl.col('flag').is_in(['st', '*st']))
    superseded = sorted(load_entity_index(root).superseded)

    quotes = (_scan_quote_files(root)
              .select(['date', 'ts_code', 'close', 'pre_close', 'volume'])
              .collect().sort(['ts_code', 'date']))
    quotes = quotes.with_columns(
        pl.col('date').cum_count().over('ts_code').cast(pl.Int32).alias('row_no'))
    quotes = quotes.filter(
        pl.col('date') >= pl.lit(marks['trade_date'].min(), dtype=pl.Date))
    if superseded:
        quotes = quotes.filter(~pl.col('ts_code').is_in(superseded))
        marks = marks.filter(~pl.col('ts_code').is_in(superseded))

    marks = marks.select([
        pl.col('trade_date').alias('date'), 'ts_code', 'listing_phase',
        'st_status', 'prev_close_source', 'limit_basis',
        'close_at_up', 'close_at_down',
        (pl.col('limit_pct') * 100).round(0).cast(pl.Int64).alias('new_pct'),
    ])
    quotes = quotes.join(marks, on=['date', 'ts_code'], how='left')

    # breadth 侧 ST：st_intervals 逐日展开（区间数少，按 code 连接后过滤）
    hit = (quotes.select(['date', 'ts_code'])
           .join(intervals, on='ts_code', how='inner')
           .filter((pl.col('start_date') <= pl.col('date'))
                   & (pl.col('end_date').is_null()
                      | (pl.col('end_date') >= pl.col('date'))))
           .select(['date', 'ts_code']).unique()
           .with_columns(pl.lit(1).cast(pl.Int8).alias('b_st_rank')))
    quotes = (quotes.join(hit, on=['date', 'ts_code'], how='left')
              .with_columns(pl.col('b_st_rank').fill_null(0)))
    quotes = quotes.with_columns(
        pl.when(pl.col('date') >= _date_lit(ExecutionRules.CHINEXT_REG_DATE))
        .then(1).otherwise(0).cast(pl.Int8).alias('era'))
    pct_map = _limit_pct_map(quotes['ts_code'].unique().to_list())
    quotes = quotes.join(
        pct_map.filter(pl.col('st_rank') != 2).rename({'pct': 'b_pct'}),
        left_on=['ts_code', 'era', 'b_st_rank'],
        right_on=['ts_code', 'era', 'st_rank'], how='left')
    quotes = quotes.with_columns(pl.col('b_pct').fill_null(
        int(round(ExecutionRules.DEFAULT_LIMIT_PCT * 100))).cast(pl.Int64))

    valid = ((pl.col('volume') > 0) & (pl.col('pre_close') > 0)
             & pl.col('pre_close').is_not_null() & pl.col('close').is_not_null())
    pre_c = (pl.col('pre_close') * 100).round(0).cast(pl.Int64)
    close_c = (pl.col('close') * 100).round(0).cast(pl.Int64)
    quotes = quotes.with_columns([
        close_c.alias('_close_c'),
        ((pre_c * (100 + pl.col('b_pct')) + 50) // 100).alias('_b_up_c'),
        ((pre_c * (100 - pl.col('b_pct')) + 50) // 100).alias('_b_down_c'),
        (valid & (pl.col('row_no') > 1)).alias('b_limitable'),
        pl.col('close_at_up').fill_null(False).alias('new_up'),
        pl.col('close_at_down').fill_null(False).alias('new_down'),
        (pl.col('row_no') == 1).alias('is_first'),
    ]).with_columns([
        (pl.col('b_limitable') & (pl.col('_close_c') >= pl.col('_b_up_c')))
        .alias('b_up'),
        (pl.col('b_limitable') & (pl.col('_close_c') <= pl.col('_b_down_c')))
        .alias('b_down'),
        (pl.col('st_status') == 'st').alias('new_is_st'),
    ])

    def _reason(direction: str) -> pl.Expr:
        new_col = pl.col(f'new_{direction}')
        b_col = pl.col(f'b_{direction}')
        return (pl.when(new_col != b_col)
                .then(pl.when(pl.col('listing_phase') != 'normal')
                      .then(pl.lit('new_stock'))
                      .when(pl.col('new_is_st') != (pl.col('b_st_rank') == 1))
                      .then(pl.lit('st_status_diff'))
                      .when(pl.col('is_first')).then(pl.lit('breadth_first_day'))
                      .when(pl.col('prev_close_source') != 'quote')
                      .then(pl.lit('prev_close_derived'))
                      .when((pl.col('pre_close') * 100
                             - (pl.col('pre_close') * 100).round(0)).abs() > 1e-6)
                      .then(pl.lit('prev_close_fraction'))
                      .when(pl.col('new_pct') != pl.col('b_pct'))
                      .then(pl.lit('limit_pct_diff'))
                      .otherwise(pl.lit('residual')))
                .otherwise(pl.lit('same')).alias(f'{direction}_reason'))

    quotes = quotes.with_columns([_reason('up'), _reason('down')])

    daily_new = quotes.group_by('date').agg([
        pl.col('new_up').sum().cast(pl.Int64).alias('new_up_count'),
        pl.col('new_down').sum().cast(pl.Int64).alias('new_down_count'),
        pl.col('b_up').sum().cast(pl.Int64).alias('b_up_count'),
        pl.col('b_down').sum().cast(pl.Int64).alias('b_down_count'),
    ]).sort('date')
    daily = (daily_new.join(stored, left_on='date', right_on='trade_date', how='left')
             .with_columns([
                 (pl.col('new_up_count') - pl.col('limit_up_count')).alias('diff_up'),
                 (pl.col('new_down_count') - pl.col('limit_down_count')).alias('diff_down'),
                 (pl.col('b_up_count') - pl.col('limit_up_count')).alias('b_diff_up'),
                 (pl.col('b_down_count') - pl.col('limit_down_count')).alias('b_diff_down'),
             ]).rename({'date': 'trade_date'})
             .select(['trade_date', 'limit_up_count', 'new_up_count', 'b_up_count',
                      'diff_up', 'b_diff_up', 'limit_down_count', 'new_down_count',
                      'b_down_count', 'diff_down', 'b_diff_down'])
             .sort('trade_date'))

    up_reasons = dict(quotes.filter(pl.col('up_reason') != 'same')
                      .group_by('up_reason').agg(pl.len()).iter_rows())
    down_reasons = dict(quotes.filter(pl.col('down_reason') != 'same')
                        .group_by('down_reason').agg(pl.len()).iter_rows())
    samples = (quotes.filter(pl.col('up_reason') != 'same')
               .sort('date').head(30)
               .select(['date', 'ts_code', 'listing_phase', 'prev_close_source',
                        'limit_basis', 'st_status', 'b_st_rank', 'new_pct', 'b_pct',
                        'new_up', 'b_up', 'up_reason']).to_dicts())

    def _stats(column: str) -> dict[str, Any]:
        values = [int(value) for value in daily[column].abs().to_list()
                  if value is not None]
        return {
            'max': max(values) if values else 0,
            'mean': round(sum(values) / len(values), 3) if values else 0.0,
            'dates_nonzero': sum(1 for value in values if value > 0),
        }

    up_stats, down_stats = _stats('diff_up'), _stats('diff_down')
    comparison = {
        'start': str(daily['trade_date'].min()) if daily.height else None,
        'dates': daily.height,
        'max_abs_diff': max(up_stats['max'], down_stats['max']),
        'max_abs_diff_up': up_stats['max'],
        'max_abs_diff_down': down_stats['max'],
        'mean_abs_diff_up': up_stats['mean'],
        'mean_abs_diff_down': down_stats['mean'],
        'dates_with_diff': int(
            ((daily['diff_up'].abs() > 0) | (daily['diff_down'].abs() > 0)).sum()),
        'dates_diff_zero': int(
            ((daily['diff_up'].abs() == 0) & (daily['diff_down'].abs() == 0)).sum()),
        'dates_diff_up_nonzero': up_stats['dates_nonzero'],
        'dates_diff_down_nonzero': down_stats['dates_nonzero'],
        'breadth_recompute_mismatch_dates': int(
            ((daily['b_diff_up'].abs() > 0)
             | (daily['b_diff_down'].abs() > 0)).sum()),
        'b_recompute_max_abs_diff': int(max(
            cast(float, daily['b_diff_up'].abs().max() or 0),
            cast(float, daily['b_diff_down'].abs().max() or 0))),
        'b_recompute_note': '用 breadth 口径（st_intervals + 首日剔除 + 同一 pct_map）'
                            '复算，与 breadth 存量比对：2025-2026 完全一致；'
                            '2005-2024 少数日期差 1~8 只，来自 breadth 快照历史行'
                            '为增量构建、早于行情/ST 回补，不是本表口径差异。',
        'new_vs_recomputed_by_reason_up': {str(k): int(v) for k, v in up_reasons.items()},
        'new_vs_recomputed_by_reason_down': {str(k): int(v) for k, v in down_reasons.items()},
        'samples': samples,
        'note': 'diff_* = 新表 close_at_* 计数 − breadth 存量计数；'
                'reason 归因对的是「新表 vs breadth 口径复算」，'
                '避免把 breadth 快照历史回补误差算进规则差异。',
    }
    counters['breadth_max_abs_diff'] = comparison['max_abs_diff']
    return comparison, daily


def _reconcile_manifest_node(
        store_root: Path | str, daily: Any,
        prev_manifest: dict[str, Any]) -> dict[str, Any]:
    """构造对拍明细的 manifest 节点；增量未重算时沿用上一份登记。"""
    if daily is None or not daily.height:
        # 增量窗口未重算对拍（见 comparison.skipped），沿用旧登记，
        # 否则节点消失会把该文件重新判成「未登记」。
        return dict(prev_manifest.get('reconcile_daily') or {})
    reconcile_file = reconcile_path(store_root)
    return {
        'path': 'meta/limit/reconcile_daily.parquet',
        'rows': daily.height,
        'start': str(daily['trade_date'].min()),
        'end': str(daily['trade_date'].max()),
        'bytes': reconcile_file.stat().st_size,
        'sha256': _sha256(reconcile_file),
        'semantics': ('limit_daily 与 breadth 的逐日对拍明细（一行 = 一个交易日）；'
                      '单独登记，不并入 files 月分片，避免破坏分片起始日/行数合计'),
    }


# ----------------------------------------------------------------------
# 主流程
# ----------------------------------------------------------------------
def build(store_root: Path | str, *, since: str | date = DEFAULT_START,
          codes: Iterable[str] | None = None,
          incremental: bool = False) -> dict[str, Any]:
    """重建涨跌停标记。``incremental=True`` 只重写 ``since`` 起的月分区：

    - 不删除 ``since`` 之前的旧月分区；
    - manifest 的 ``files`` / ``rows`` 按「历史登记 + 本次重建」合并成全表口径，
      另记 ``mode`` / ``window`` / ``rebuilt``；
    - 跳过 breadth 对拍并保留上一份 ``comparison.json`` /
      ``reconcile_daily.parquet``（对拍需读全历史行情，不适合日更）。
    """
    root = Path(store_root)
    start = since if isinstance(since, date) else date.fromisoformat(str(since))
    sessions = _sessions(root)
    start = max(start, sessions[0]) if sessions else start
    end = sessions[-1] if sessions else date.today()

    frame, counters = _prepare(root, start, end)
    if codes is not None:
        wanted = {str(code).strip().upper() for code in codes}
        frame = frame.filter(pl.col('ts_code').is_in(list(wanted)))
    marks = _apply_marks(frame, counters)
    del frame
    # 读入时多取 45 个自然日只为给首日算前收/上市天数，落盘仍从 start 开始
    marks = marks.filter(pl.col('trade_date') >= start).sort(['trade_date', 'ts_code'])
    unknown = marks.filter(pl.col('limit_basis') == UNKNOWN_BOARD)
    prefix_scan = scan_prefixes(root)
    if prefix_scan['auto_registered']:
        logger.warning(
            '[limit] 自动补充号段 {} 个：{}；依据={}；时间={}'.format(
                len(prefix_scan['auto_registered']),
                ','.join(item['prefix'] for item in prefix_scan['auto_registered']),
                '；'.join(item['basis'] for item in prefix_scan['auto_registered']),
                datetime.now().isoformat(timespec='seconds')))
    if prefix_scan['unregistered_prefixes']:
        logger.error(
            f"[limit] 未登记且推不出板块的前缀 "
            f"{prefix_scan['unregistered_prefixes']}，已按最保守 5% 标记 "
            f"unknown_board，请人工补规则")
    counters.update({
        'rows': marks.height,
        'codes': marks['ts_code'].n_unique(),
        'st_panel_missing': int((marks['st_status'] == 'unknown').sum()),
        'prev_close_derived': int(
            (marks['prev_close_source'] == 'derived_prev_close').sum()),
        'prev_close_missing': int((marks['prev_close_source'] == 'none').sum()),
        'listing_exempt_rows': int((marks['listing_phase'] == 'exempt').sum()),
        'listing_legacy_rows': int((marks['listing_phase'] == 'legacy').sum()),
        'suspended_rows': int(marks['suspended'].sum()),
        'unknown_board_rows': int(unknown.height),
        'unknown_board_codes': sorted(unknown['ts_code'].unique().to_list()),
        'unknown_prefixes': prefix_scan['unregistered_prefixes'],
        'delist_rows': int(marks['limit_basis'].is_in(
            ['delist_consolidation', 'delisting_initial']).sum()),
        'g_share_rows': int((marks['limit_basis'] == 'g_share_reform').sum()),
        'g_share_unresolved_rows': int(
            (marks['limit_basis'] == 'g_share_unresolved').sum()),
        'bse_neeq_rows': int((marks['limit_basis'] == 'bse_neeq_no_limit').sum()),
        'resume_rows': int((marks['limit_basis'] == 'resume_reference_reset').sum()),
    })

    out_dir = output_dir(root)
    out_dir.mkdir(parents=True, exist_ok=True)
    files: list[dict[str, Any]] = []
    produced: set[str] = set()
    for month_start, month_end, tag in _month_spans(start, end):
        part = marks.filter((pl.col('trade_date') >= month_start)
                            & (pl.col('trade_date') <= month_end))
        if part.height == 0:
            continue
        path = out_dir / f'limit_daily_{tag}.parquet'
        write_dataset('limit_daily', part,
                      rel_path=f'meta/limit/daily/{path.name}', root=root,
                      writer='src/data/limit_board.py')
        produced.add(path.name)
        files.append({
            'path': path.name, 'rows': part.height,
            'start': str(part['trade_date'].min()),
            'end': str(part['trade_date'].max()),
            'bytes': path.stat().st_size,
            'sha256': _sha256(path),
        })
    for stale in out_dir.glob('limit_daily_[0-9][0-9][0-9][0-9][0-9][0-9].parquet'):
        if not incremental and stale.name not in produced:
            stale.unlink()

    if incremental:
        # 对拍要按代码回看全历史行情算首日行号，日更窗口增量不做，保留上一份结果。
        comparison: dict[str, Any] = {
            'mode': 'incremental',
            'skipped': '窗口增量未重算 breadth 对拍（需读全历史行情），'
                       '沿用上一份 comparison.json / reconcile_daily.parquet',
            'max_abs_diff': None,
            'dates_with_diff': None,
        }
        daily = None
    else:
        comparison, daily = _compare(marks, root, counters)
    if daily is not None and daily.height:
        write_dataset('limit_reconcile_daily', daily,
                      rel_path='meta/limit/reconcile_daily.parquet', root=root,
                      writer='src/data/limit_board.py')

    built_at = datetime.now().isoformat(timespec='seconds')
    panel_end = _panel_end(root)
    unknown_rows = counters['unknown_board_rows']
    freshness = {
        'schema': 'limit_board_freshness/v1',
        'built_at': built_at,
        'quote_end': str(end),
        'st_panel_end': str(panel_end) if panel_end else None,
        'lag_trading_days': _lag_trading_days(sessions, end, panel_end),
        'state': 'ok' if panel_end is None or panel_end >= end else 'warn',
        'unknown_board': {
            'state': 'ok' if not prefix_scan['unregistered_prefixes'] else 'warn',
            'rows': unknown_rows,
            'prefixes': prefix_scan['unregistered_prefixes'],
            'codes': counters['unknown_board_codes'],
            'message': ('' if not prefix_scan['unregistered_prefixes'] else
                        '码表存在号段表推不出板块的前缀，已按最保守 5% 计入 '
                        'unknown_board，需人工补充号段规则'),
        },
    }
    prev_manifest: dict[str, Any] = {}
    if incremental and manifest_path(root).is_file():
        try:
            prev_manifest = json.loads(manifest_path(root).read_text(encoding='utf-8'))
        except (OSError, ValueError):
            prev_manifest = {}
    if incremental:
        merged = {item['path']: item for item in (prev_manifest.get('files') or [])
                  if isinstance(item, dict) and 'path' in item}
        merged.update({item['path']: item for item in files})
        panel_files = [merged[name] for name in sorted(merged)]
        range_start = min(item['start'] for item in panel_files)
        range_end = max(item['end'] for item in panel_files)
    else:
        panel_files = files
        range_start, range_end = str(start), str(end)
    reconcile_node = _reconcile_manifest_node(root, daily, prev_manifest)
    manifest = {
        'schema': SCHEMA_VERSION,
        'mode': 'incremental' if incremental else 'full',
        # 分片以裸文件名登记，须写明所在目录：manifest 回写/对账按 dir 解析相对路径，
        # 缺这一行会把 263 个月分片全部判成「未登记」（2026-11-30 实测）。
        'dir': 'meta/limit/daily',
        'built_at': built_at,
        'range': {'start': range_start, 'end': range_end},
        'window': {'since': str(start), 'end': str(end)},
        'rebuilt': [item['path'] for item in files],
        'trading_days': len([day for day in sessions
                             if date.fromisoformat(range_start) <= day
                             <= date.fromisoformat(range_end)]),
        'rows': sum(item['rows'] for item in panel_files),
        'codes': counters['codes'],
        'files': panel_files,
        'freshness': freshness,
        'rules': {
            'limit_pct': 'src.core.market_rules.ExecutionRules.resolve_limit_pct',
            'limit_price': ('参考价先四舍五入到分再乘幅度，整数分 ROUND_HALF_UP，'
                            '逐样本与 resolve_limit_price 对拍'),
            'reference_price': ('前收按交易所分位参考价口径先归一到分（47.145→47.15），'
                                '再计算涨跌停价，修复「差一分」越界'),
            'prev_close': ('取行情 pre_close：非除权行为原始前收，除权日已按复权因子'
                           '重算为交易所除权参考价（两种形态都合法，'
                           'EX_RIGHTS_REFERENCE 守卫同时接受）；缺失时用最近收盘补齐'),
            'st_narrow': ('仅沪深主板 / B 股 ST 收窄 5%；创业板任何时点不收窄'
                          '（改革前无 ST 制度、改革后 20%）'),
            'no_limit_days': ('退市整理期首日、股改复牌、北交所开市前新三板（2021-11-15 前）、'
                              '复牌首日（间隔≥2 自然日且期间有停牌日）、交易所公告明确不设涨跌幅的'
                              '新增股份上市日，limit_pct 与价格置空，'
                              'basis 分别见 delisting_initial / g_share_reform / '
                              'bse_neeq_no_limit / resume_reference_reset / '
                              'no_limit_new_share_listing；退市整理期非首日按板块常规幅度'),
            'unresolved_no_limit': ('股改对价送股、重整转增等缺对价数据、无法推出除权参考价的行：'
                                    '参考价未除权却越出幅度，置空并标 g_share_unresolved，不臆造近似幅度'),
            'tradeability': 'ExecutionRules.block_reason 同序（停牌→开盘触板→一字退化）',
            'missing_reference_sell': ('缺交易所参考价、涨跌停价不可计算且当日价格触界/临界的 21 行'
                                       '（13 行一字 + 4 行收在最高 + 2 行收在最低 + 2 行临界）：'
                                       '只禁卖，can_sell=False；limit_basis 与置空的涨跌停价保持原值。'
                                       '名单唯一真源 MISSING_REFERENCE_LIMIT_UNSELLABLE，'
                                       '同 basis 其余未触界行不受影响'),
            'st_source': 'meta/st/daily（生效日切换）',
            'board_prefix': ('ExecutionRules.BOARD_PREFIX_REGISTRY（已登记号段）+ '
                             'PREFIX_FAMILY_BOARD（新号段自动补充）；'
                             '推不出板块标 unknown_board 并按最保守 5% 计算'),
        },
        'prefix_scan': prefix_scan,
        'counters': counters,
        'comparison': comparison,
        'caveats': [
            'listing_phase=legacy 分三段：2014 年前新股首日无涨跌幅限制，'
            'can_buy/can_sell 只由停牌决定（new_stock_legacy_no_limit）；'
            '2014 年起有有效发行价（meta/new_share）的沪深主板与改革前创业板'
            '首日按发行价 144%/64% 计算（new_stock_legacy_44_36，limit_pct 为空，'
            '上下边界不对称）；缺发行价（price=0/issue_date 空）或北交所平移'
            '标的仍保守双禁（new_stock_legacy_unpriced）。',
            'st_status=unknown 仍按板块常规幅度计算，limit_basis=st_unknown 留证。',
            'prev_close_source=derived_prev_close 为行情缺前收时的收盘补齐，'
            '除权日可能与交易所口径不同。',
            '前收带 3 位以上小数的历史行（北交所平移等）用 resolve_limit_price '
            '精确计算，breadth 旧口径按整数分，差异归因为 prev_close_fraction。',
            '北交所由精选层平移的标的，list_date 可能早于北交所开市日，'
            '首日不限价窗口按 list_date 判定，未额外猜测。',
            '号段表推不出板块的代码标 board=unknown_board、limit_basis='
            'unknown_board，按最保守 5%（对策略不利方向）计算，不静默默认 10%；'
            '清单见 manifest.prefix_scan.unregistered_prefixes 与 freshness，'
            '需人工补 BOARD_PREFIX_REGISTRY / PREFIX_FAMILY_BOARD。',
        ],
    }
    if reconcile_node:
        manifest['reconcile_daily'] = reconcile_node
    write_text_atomic(json.dumps(freshness, ensure_ascii=False, indent=2),
                      freshness_path(root))
    if not incremental:
        write_text_atomic(json.dumps(comparison, ensure_ascii=False, indent=2,
                                     default=str), comparison_path(root))
    write_text_atomic(json.dumps(manifest, ensure_ascii=False, indent=2, default=str),
                      manifest_path(root))
    logger.info(f'[limit] 落盘 {len(files)} 个月分区 / {marks.height} 行 / '
                f'{counters["codes"]} 只；breadth 对拍最大差 {comparison["max_abs_diff"]}')
    return {'manifest': manifest, 'comparison': comparison}


def _panel_end(root: Path) -> date | None:
    files = sorted((root / 'meta' / 'st' / 'daily').glob('st_daily_[0-9]*.parquet'))
    if not files:
        return None
    return pl.scan_parquet(str(files[-1]), extra_columns='ignore').select(
        pl.col('trade_date').max()).collect().item()


def _lag_trading_days(sessions: list[date], quote_end: date,
                      panel_end: date | None) -> int:
    if panel_end is None:
        return 0
    return sum(1 for day in sessions if panel_end < day <= quote_end)


# ----------------------------------------------------------------------
# 读取入口（下游按需读月分区）
# ----------------------------------------------------------------------
def load_marks(store_root: Path | str, start: date, end: date,
               columns: list[str] | None = None) -> pl.DataFrame:
    directory = output_dir(store_root)
    files = [str(path) for path in
             sorted(directory.glob('limit_daily_[0-9]*.parquet'))]
    if not files:
        return pl.DataFrame(schema=_SCHEMA)
    frame = (pl.scan_parquet(files, extra_columns='ignore')
             .filter((pl.col('trade_date') >= start) & (pl.col('trade_date') <= end)))
    if columns:
        frame = frame.select(columns)
    return frame.collect()


# ----------------------------------------------------------------------
# CLI
# ----------------------------------------------------------------------
def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='重建逐股逐日涨跌停标记')
    parser.add_argument('--since', default=DEFAULT_START.isoformat())
    parser.add_argument('--incremental', action='store_true',
                        help='窗口增量：只重写 --since 起的月分区，保留其余分区与上一份对拍')
    args = parser.parse_args(argv)
    from src.data.local_store.store import resolve_store_root  # noqa: PLC0415
    from src.utils.config import get_config  # noqa: PLC0415

    summary = build(resolve_store_root(get_config()), since=args.since,
                    incremental=args.incremental)
    logger.info(json.dumps({
        'rows': summary['manifest']['rows'],
        'max_abs_diff': summary['comparison']['max_abs_diff'],
        'dates_with_diff': summary['comparison']['dates_with_diff'],
    }, ensure_ascii=False))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
