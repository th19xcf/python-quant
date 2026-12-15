#!/usr/bin/env python3

"""A 股涨跌停 / 可交易性判定规则（唯一真源）。

为什么在 ``src.core`` 而不是 ``src.risk`` / ``src.backtest.engine``
------------------------------------------------------------------
本模块只做「给定代码、交易日、ST 状态，算出涨跌停幅度与当日是否可成交」，
不撮合、不记账、不读文件，是纯规则。它的消费方横跨三个层：

* ``src.data``（``st_price_infer`` / ``breadth_service``）用它推导 ST 阈值与
  涨跌停家数；
* ``src.advice``（``eligibility`` / ``factor_eval`` / ``replay``）用它判定
  推荐票当日能否成交；
* ``src.risk``（``ExecutionRules`` 重导出，见 ``src/risk/execution_rules.py``）
  与 ``src.backtest``（``execution_core``）用它做撮合前的封板拦截。

放在回测引擎里会让 ``src.data`` 反向 import ``src.backtest``，而回测引擎会
连带拉起 ``src.risk`` / ``CostModel`` / ``PerformanceAnalyzer``；放在
``src.risk`` 里则让 ``src.data`` 反向依赖策略/执行层，risk 新增依赖会传导到
全部数据批处理。规则本身是纯函数，下沉到领域层 ``src.core`` 后依赖方向统一
为 data / advice / risk / backtest → core，无反向边；``src.risk`` 仅重导出以
保持既有调用路径不变。

口径边界
--------
* 幅度唯一真源：``resolve_limit_pct``（按交易日 → 板块制度 → ST 状态）。
* 价格取整唯一真源：``resolve_limit_price``（先 Decimal 再乘，ROUND_HALF_UP
  到分）。直接比较浮点乘积会在 .005 边界少取一分，把一字板误判为可成交。
* 风控侧板块标签：``resolve_sector``，必须满足
  ``PriceLimitTradable.DEFAULT_LIMITS[sector] == resolve_limit_pct(...)``。
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from datetime import date
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import Any

from src.core.fund_limit_universe import CHINEXT_CODES, KECHUANG_CODES

#: A 股最小价格变动单位（1 分），交易所涨跌停价的取整单位
PRICE_TICK = Decimal('0.01')

#: 执行规则关键日期注册表：制度日期统一在 config 里复核，代码不再各写一处。
RULE_CONSTANTS_PATH = Path(__file__).resolve().parents[2] / 'config' / 'execution_rules.json'

#: 注册表缺失时的内置默认值，必须与迁移前代码逐字一致。
DEFAULT_RULE_DATES: dict[str, date] = {
    'st_main_relax_date': date(2026, 7, 6),
    'chinext_reg_date': date(2020, 8, 24),
}


def load_rule_dates(path: Path | str | None = None) -> dict[str, date]:
    """读取执行规则关键日期；文件缺失用内置默认，日期非法直接抛错。"""
    target = Path(path) if path is not None else RULE_CONSTANTS_PATH
    try:
        payload = json.loads(target.read_text(encoding='utf-8'))
    except FileNotFoundError:
        return dict(DEFAULT_RULE_DATES)
    values = dict(DEFAULT_RULE_DATES)
    for key in values:
        raw = payload.get(key)
        if raw is None:
            continue
        try:
            values[key] = date.fromisoformat(str(raw))
        except ValueError as exc:
            raise ValueError(
                f'config/execution_rules.json 的 {key}={raw!r} 不是 YYYY-MM-DD') from exc
    return values


_RULE_DATES = load_rule_dates()

#: ST 状态未知时的处理策略取值（唯一词表）。
#: 回测路径用 ``KEEP``：按板块常规幅度判定，仅打 ``st_unknown`` /
#: ``fill_confidence=low`` 标记；选股路径用 ``DROP``：fail-closed 不进买入候选。
ST_UNKNOWN_POLICY_KEEP = 'keep'
ST_UNKNOWN_POLICY_DROP = 'drop'


@dataclass(frozen=True)
class LimitRule:
    """一条板块常规幅度规则：制度生效日 + 幅度。

    ``effective_from=None`` 表示制度变更前的基准值（首条规则必须为该形态）；
    其余规则按日期升序排列，交易日落在其生效日及之后即采用该幅度。
    """

    limit_pct: float
    effective_from: date | None = None


#: 场内基金名称规则签名：``classify_fund_limit`` 的匹配关键词或判定顺序变化时
#: 必须同步提升该版本号。``fund_limit_universe`` 的派生数据块会写入本签名，
#: 漂移检查据此判定「生成索引时的规则」与「当前代码规则」是否一致，避免只凭
#: 代码集比较而漏掉同类 ETF 改名但代码集未变的场景。
FUND_LIMIT_NAME_RULE_SIGNATURE = 'fund-limit-name-rule-v1'


@dataclass(frozen=True)
class FundLimitRule:
    """一条场内基金幅度规则：代码段 / 派生索引 → 幅度 + 风控板块标签。

    ``basis`` 记录制度依据，供差异清单与测试核对；最后一条规则不带任何匹配
    条件，作为未列名基金的显式兜底。``effective_from`` 非空表示该幅度自该日
    起生效（此前按基金常规 10%）。名称关键词统一由 ``classify_fund_limit``
    消费并固化为派生索引，本规则表不再保留声明式 ``name_keywords`` 字段，
    避免出现「写了规则但判定不读」的静默失效。
    """

    board: str
    limit_pct: float
    basis: str = ''
    prefixes: tuple[str, ...] = ()
    codes: frozenset[str] = frozenset()
    effective_from: date | None = None


def finite_float(value: Any) -> float | None:
    """把行情值归一为有限 float；None / NaN / inf / 非数值一律返回 None。

    回测与数据层可能混入 Decimal、字符串或 numpy 标量，直接参与比较或
    math.isfinite 会抛 TypeError；统一在入口处归一，后续热路径只处理 float。
    """
    if value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


class ExecutionRules:
    """A 股撮合规则：涨跌停幅度推导 + 当日可交易性判定。"""

    #: ADV 窗口（交易日）：容量规则统一按 20 日均成交量估算
    ADV_WINDOW = 20

    #: 价格空间比较的浮点噪声容差（单位：元）。只用于吸收双精度乘法误差
    #: （约 1e-14 量级），不是"允许多涨半个百分点"的业务容差——原实现在比率
    #: 空间直接减 0.005，等于放大了 prev_close 倍，会把涨幅落在
    #: [limit-0.5%, limit) 的开盘价系统性误判为封板不可成交。
    PRICE_EPS = 1e-9

    #: ST/*ST 及"ST 状态未知"时的涨跌停幅度
    ST_LIMIT_PCT = 0.05

    #: 沪深主板风险警示股票涨跌幅由 5% 调整为 10% 的生效日（2026-07-06）。
    #: 依据：上交所《交易规则》2026-04-24 修订、2026-07-06 实施；
    #: 新华网 2026-07-06「A股交易新规今起落地」；创业板/科创板 ST 仍为 20%、
    #: 北交所 ST 仍为 30%，不收窄，故本日期只影响常规幅度 10% 的主板 ST。
    #: 取值来自 ``config/execution_rules.json``，与
    #: ``config/external_rule_registry.json`` 的登记日交叉校验。
    ST_MAIN_RELAX_DATE = _RULE_DATES['st_main_relax_date']

    #: 无法从证券代码推导时的兜底涨跌停幅度（主板默认）
    DEFAULT_LIMIT_PCT = 0.10

    #: 各板块常规幅度（唯一定义处，业务逻辑不再写 0.10/0.20/0.30 字面量）
    STAR_LIMIT_PCT = 0.20
    CHINEXT_LIMIT_PCT = 0.20
    BSE_LIMIT_PCT = 0.30

    #: 场内基金（ETF / LOF / 分级）代码段：沪市 5 开头，深市 15/16/18 开头。
    #: 基金份额没有 ST 概念，涨跌停按基金自身规则判定（常规 10%），
    #: 不套用个股板块与 ST 收窄逻辑。
    FUND_PREFIXES = ('5', '15', '16', '18')

    #: 创业板注册制改革正式实施日：此前创业板涨跌停幅度为 10%，当日起放宽为 20%。
    #: 历史回测必须按交易日落到改革前后分别取阈值，否则改革前固定用 20% 会把
    #: 实际已封板（>+10%）的开盘价误判为可成交，系统性虚增收益。
    CHINEXT_REG_DATE = _RULE_DATES['chinext_reg_date']

    #: 板块常规幅度规则表（唯一真源）：板块标签 → 按生效日升序的规则序列。
    #: 首条 ``effective_from=None`` 是制度变更前的基准值；``trade_date=None``
    #: （无日期上下文）取最后一条，与历史行为一致。新增制度变更只改本表。
    BOARD_LIMIT_RULES: dict[str, tuple[LimitRule, ...]] = {
        '沪市主板': (LimitRule(DEFAULT_LIMIT_PCT),),
        '深市主板': (LimitRule(DEFAULT_LIMIT_PCT),),
        '科创板': (LimitRule(STAR_LIMIT_PCT),),
        '创业板': (LimitRule(DEFAULT_LIMIT_PCT),
                    LimitRule(CHINEXT_LIMIT_PCT,
                              effective_from=CHINEXT_REG_DATE)),
        '北交所': (LimitRule(BSE_LIMIT_PCT),),
    }

    #: 场内基金幅度规则表（唯一真源）。判定顺序：号段 → 派生索引 → 显式兜底；
    #: 索引由 ``tools/daily_update.py`` 的 basic 步骤校验漂移，不手写代码清单。
    #: 588/589 为科创板基金号段；创业板/双创指数 ETF 的代码索引由
    #: ``src/core/fund_limit_universe.py`` 从 ``fund_basic`` 按名称规则生成。
    FUND_LIMIT_RULES: tuple[FundLimitRule, ...] = (
        FundLimitRule(
            '科创板', STAR_LIMIT_PCT, prefixes=('588', '589'),
            basis='科创板基金号段：上交所《交易规则》科创板相关基金 20%'),
        FundLimitRule(
            '创业板', CHINEXT_LIMIT_PCT, codes=CHINEXT_CODES,
            effective_from=CHINEXT_REG_DATE,
            basis=('深交所《创业板交易特别规定》2.9：跟踪指数成份股仅为创业板'
                  '或其他 20% 股票的 ETF；2020-08-24 起由 10% 调为 20%')),
        FundLimitRule(
            '创业板', CHINEXT_LIMIT_PCT, codes=KECHUANG_CODES,
            basis=('双创/科创创业指数 ETF：成份股为科创板 + 创业板（均 20%），'
                  '深交所同类基金上市即 20%')),
        FundLimitRule(
            '主板', DEFAULT_LIMIT_PCT,
            basis=('基金常规 10%：未命中号段与名称关键词的显式兜底'
                  '（含科创债、央企科创等非创业板/双创指数基金）')),
    )

    #: 无交易所后缀时的北交所号段兜底。不再使用 '4'/'8'/'9' 宽泛前缀：
    #: '9' 会误伤 900xxx 沪市 B 股，'8'/'4' 会误伤新三板/老三板代码。
    #: 920 为北交所新号段（如 920001.BJ），代码段会随时间新增，后缀判定更可靠。
    BJ_PREFIXES = ('83', '87', '88', '920')

    #: 已登记号段表：代码前缀 → 交易所板块标签（最长前缀优先）。
    #: 这是「新号段比对」的基准：码表里出现的前缀若既不在本表、也不命中下面的
    #: 号段家族，就属于「未登记且推不出板块」，必须人工补规则（构建侧标
    #: ``unknown_board`` 并按最保守口径计算），不得静默默认 10%。
    BOARD_PREFIX_REGISTRY = (
        ('688', '科创板'), ('689', '科创板'),      # 科创板（689 为 CDR 段）
        ('300', '创业板'), ('301', '创业板'), ('302', '创业板'),  # 创业板
        ('83', '北交所'), ('87', '北交所'), ('88', '北交所'), ('920', '北交所'),
        ('900', '沪市主板'), ('200', '深市主板'),  # B 股按主板 10% 口径
        ('600', '沪市主板'), ('601', '沪市主板'), ('603', '沪市主板'),
        ('605', '沪市主板'),
        ('000', '深市主板'), ('001', '深市主板'), ('002', '深市主板'),
        ('003', '深市主板'),
    )

    #: 号段家族 → 板块：仅用于给「已登记表未覆盖的新号段」推导板块（自动补充），
    #: 不反向覆盖已登记表。刻意不收录 '4' / '8' / '9' 这类宽泛前缀：
    #: 会把新三板、老三板误判为北交所。新家族同样需要人工确认后加入本表。
    PREFIX_FAMILY_BOARD = (
        # '68' 不收：680xxx 并非科创板（已有回归用例），新股段无法可靠外推，
        # 科创板新段应走「人工补号段表」而不是按家族自动放大到 20%。
        ('30', '创业板'),
        ('60', '沪市主板'), ('00', '深市主板'),
        ('83', '北交所'), ('87', '北交所'), ('88', '北交所'), ('92', '北交所'),
        ('90', '沪市主板'), ('20', '深市主板'),
    )

    #: 交易所板块标签（新表 ``meta/limit/daily.board`` 口径）→ 探针代码。
    #: 风控侧按 board 派生幅度时不另写一份档位表，而是用同一板块的代表代码
    #: 走 ``_resolve_board_limit_pct``，从而与 ``resolve_limit_pct`` 共用
    #: 号段、创业板改革日与 ST 收窄逻辑；改规则只需改一处。
    BOARD_PROBE_CODE = {
        '沪市主板': '600000.SH',
        '深市主板': '000001.SZ',
        '主板': '600000.SH',
        '创业板': '300001.SZ',
        '科创板': '688001.SH',
        '北交所': '920001.BJ',
    }

    #: 风控板块标签（Order.sector）取值，与 PriceLimitTradable 档位表同键。
    SECTOR_MAIN = '主板'
    SECTOR_CHINEXT = '创业板'
    SECTOR_STAR = '科创板'
    SECTOR_BSE = '北交所'
    SECTOR_ST = 'ST'

    def __init__(self, lot_size: int = 100):
        self.lot_size = lot_size

    @staticmethod
    def _longest_prefix(code: str, table) -> tuple[str, str] | None:
        """在 (前缀, 板块) 表里做最长前缀匹配；无命中返回 None。"""
        hit: tuple[str, str] | None = None
        for prefix, board in table:
            if code.startswith(prefix) and (hit is None or len(prefix) > len(hit[0])):
                hit = (prefix, board)
        return hit

    @staticmethod
    def resolve_prefix_board(prefix_or_code: str = '') -> tuple[str, str] | None:
        """代码前缀 → (板块标签, 规则来源)，来源为 ``registry`` 或 ``family``。

        先查已登记号段表 ``BOARD_PREFIX_REGISTRY``，再查号段家族
        ``PREFIX_FAMILY_BOARD``。返回 ``None`` 表示无法推出板块——调用方不得
        静默按默认 10% 计算，应标 ``unknown_board`` 并采用最保守口径。
        """
        code = (prefix_or_code or '').strip().upper().split('.')[0]
        if not code:
            return None
        hit = ExecutionRules._longest_prefix(code, ExecutionRules.BOARD_PREFIX_REGISTRY)
        if hit is not None:
            return hit[1], 'registry'
        hit = ExecutionRules._longest_prefix(code, ExecutionRules.PREFIX_FAMILY_BOARD)
        if hit is not None:
            return hit[1], 'family'
        return None

    @staticmethod
    def is_fund(ts_code: str = '') -> bool:
        """是否场内基金（ETF / LOF / 分级）：沪市 5 开头、深市 15/16/18 开头。

        基金份额没有 ST 概念，涨跌停按基金自身规则判定（常规 10%；
        科创板 / 创业板 ETF 20%），不套用个股板块与 ST 收窄逻辑。
        """
        code = (ts_code or '').strip().upper().split('.')[0]
        return code.startswith(ExecutionRules.FUND_PREFIXES)

    @staticmethod
    def classify_fund_limit(name: str = '',
                            fund_type: str = 'ETF') -> tuple[float, str]:
        """按证券类型 + 名称判定场内基金幅度：返回 ``(limit_pct, profile)``。

        这是 20% 基金的唯一名称规则，``fund_limit_universe`` 的派生索引与
        测试都调用它，不在别处重写关键词：
        - 只有 ``fund_type='ETF'`` 参与名称判定；LOF / 分级需要标的指数字段，
          无法从名称可靠区分（如「创业板定开」为主动管理），一律按 10% 兜底；
        - 名称含「创业板」→ ``chinext``（20%，2020-08-24 前 10%）；
        - 名称含「双创 / 科创创业」→ ``kechuang``（20%，上市即生效）；
        - 其余（含「科创债」「央企科创」这类非创业板/双创指数基金）→
          ``default``（常规 10%）。
        """
        if str(fund_type or '').strip().upper() != 'ETF':
            return ExecutionRules.DEFAULT_LIMIT_PCT, 'default'
        text = name or ''
        for keyword in ('双创', '科创创业'):
            if keyword in text:
                return ExecutionRules.CHINEXT_LIMIT_PCT, 'kechuang'
        if '创业板' in text:
            return ExecutionRules.CHINEXT_LIMIT_PCT, 'chinext'
        return ExecutionRules.DEFAULT_LIMIT_PCT, 'default'

    @staticmethod
    def resolve_fund_rule(ts_code: str = '',
                          trade_date: date | None = None) -> FundLimitRule | None:
        """场内基金 → 幅度规则（唯一判定点，勿在别处重写匹配条件）。

        按 ``FUND_LIMIT_RULES`` 顺序匹配号段或派生索引；表最后一条无匹配条件，
        作为所有未列名基金的显式兜底（常规 10%）。创业板指数 ETF 在
        2020-08-24 前按改革前 10% 返回，其余（588/589、双创）不受日期影响。
        非基金返回 ``None``。
        """
        ts_code = (ts_code or '').strip().upper()
        if not ExecutionRules.is_fund(ts_code):
            return None
        code = ts_code.split('.')[0]
        matched: FundLimitRule | None = None
        for rule in ExecutionRules.FUND_LIMIT_RULES:
            if rule.prefixes and code.startswith(rule.prefixes):
                matched = rule
                break
            if rule.codes and ts_code in rule.codes:
                matched = rule
                break
        if matched is None:
            matched = ExecutionRules.FUND_LIMIT_RULES[-1]
        if (matched.effective_from is not None and trade_date is not None
                and trade_date < matched.effective_from):
            return FundLimitRule(
                '主板', ExecutionRules.DEFAULT_LIMIT_PCT,
                basis='创业板改革前（<2020-08-24）基金常规 10%')
        return matched

    @staticmethod
    def is_20_pct_fund(ts_code: str = '', trade_date: date | None = None) -> bool:
        """是否 20% 幅度的场内基金（全仓唯一判定点，勿在别处重写该条件）。"""
        rule = ExecutionRules.resolve_fund_rule(ts_code, trade_date)
        return rule is not None and rule.limit_pct == (
            ExecutionRules.STAR_LIMIT_PCT)

    @staticmethod
    def board_limit_pct(board: str = '',
                        trade_date: date | None = None) -> float | None:
        """按板块标签取常规幅度；未知板块返回 ``None``（调用方须显式兜底）。

        规则来自 ``BOARD_LIMIT_RULES``：``trade_date=None`` 取该板块最后一条
        规则（当前制度）；有日期时取生效日不晚于该日的最后一条。
        """
        rules = ExecutionRules.BOARD_LIMIT_RULES.get((board or '').strip())
        if not rules:
            return None
        if trade_date is None:
            return rules[-1].limit_pct
        active = rules[0].limit_pct
        for rule in rules:
            if rule.effective_from is not None and trade_date >= rule.effective_from:
                active = rule.limit_pct
        return active

    @staticmethod
    def _resolve_board_limit_pct(ts_code: str, trade_date: date | None) -> float:
        """按证券代码与交易日推导该板块常规（非 ST）涨跌停幅度。

        统一以 ts_code 为唯一标识符（A22：不再同时接收 code 与 ts_code），
        代码段由 ts_code 内部派生。

        判定顺序固定：场内基金 → 北交所后缀 → 号段表推出的板块 → 默认 10%。
        幅度全部取自 ``FUND_LIMIT_RULES`` / ``BOARD_LIMIT_RULES``，本方法不再
        写任何比例字面量；未知板块显式回退 ``DEFAULT_LIMIT_PCT``（数据构建侧
        另由 ``limit_board`` 标 ``unknown_board`` 并按最保守 5% 计算）。
        """
        ts_code = (ts_code or '').strip().upper()
        code = ts_code.split('.')[0]
        if not code:
            return ExecutionRules.DEFAULT_LIMIT_PCT

        # 场内基金：无 ST 概念，按基金规则表判定（表尾为显式兜底）
        if ExecutionRules.is_fund(ts_code):
            rule = ExecutionRules.resolve_fund_rule(ts_code, trade_date)
            return (rule.limit_pct if rule is not None
                    else ExecutionRules.DEFAULT_LIMIT_PCT)

        # 北交所：交易所后缀最可靠（代码段会新增），无后缀时回退号段表
        board = ('北交所' if ts_code.endswith('.BJ')
                 else ExecutionRules.resolve_board_label(ts_code))
        limit = ExecutionRules.board_limit_pct(board, trade_date)
        return ExecutionRules.DEFAULT_LIMIT_PCT if limit is None else limit

    @staticmethod
    def resolve_limit_pct(ts_code: str = '', is_st: bool | None = None,
                          trade_date: date | None = None) -> float:
        """
        按交易日 → 板块常规幅度 → ST 状态的顺序推导涨跌停幅度（唯一真源）。

        规则（判断顺序：交易日期 → 板块及当时有效制度 → ST 状态）：
        - 先按代码与交易日推导板块常规幅度：主板 10%、科创板 20%、
          创业板改革前（< 2020-08-24）10% / 改革日起 20%、北交所 30%、
          沪深 B 股 10%；
        - 再叠加 ST 状态：只有沪深主板 / B 股（常规 10%）的 ST 股票才收窄到
          5%；创业板改革前（<2020-08-24）无风险警示制度、改革后 ST 与普通股
          同为 20%，任何时点都不收窄；科创板 / 北交所的 ST 与普通股同幅度，
          不另设 5%——这与 A 股现行风险警示规则一致；
        - 场内基金（ETF / LOF / 分级）不走个股板块规则：科创板 ETF（588/589）
          与跟踪创业板/双创指数的 ETF 为 20%（创业板指数 ETF 在 2020-08-24
          前为 10%），其余基金为常规 10%；代码索引由 ``fund_limit_universe``
          按名称规则从 ``fund_basic`` 生成，未命中的基金走显式 10% 兜底；
          基金没有 ST 概念、不参与 5% 收窄；
        - ``is_st=None``（数据层未提供 ST 标识）按板块常规幅度判定，未知状态
          只体现为结果里的 st_unknown=True / fill_confidence=low，不改变成交
          判定本身。

        新股上市首日 / 上市前 5 日不限价**不在本函数建模**：本函数只按代码
        与交易日给出板块常规幅度，缺少 (code, listing_date) 维表就无法判定
        「上市多久」；原先预留的 ``listing_date`` 参数无数据来源、无调用方，
        已删除。该情形由数据侧 ``src/data/quality/limit_board.py`` 的首日/
        无涨跌幅日历与 ``meta/limit/daily`` 表路径建模，裸引擎（``self`` 模式）
        不建模。
        """
        ts_code = (ts_code or '').strip().upper()
        if not ts_code.split('.')[0]:
            return ExecutionRules.DEFAULT_LIMIT_PCT

        regular = ExecutionRules._resolve_board_limit_pct(ts_code, trade_date)
        return ExecutionRules._apply_st(
            regular, is_st=is_st, is_fund=ExecutionRules.is_fund(ts_code),
            trade_date=trade_date,
            board=ExecutionRules.resolve_board_label(ts_code))

    @staticmethod
    def _st_narrowed(regular: float, *, is_st: bool | None,
                     is_fund: bool = False,
                     trade_date: date | None = None,
                     board: str | None = None) -> bool:
        """ST 是否收窄到 5%——本规则在 ``market_rules`` 内的唯一实现。

        只有**沪深主板 / B 股**（常规 10%）的 ST 股票才收窄：创业板 2020-08-24
        注册制改革前没有风险警示制度、改革后 ST 与普通股同为 20%；科创板 /
        北交所 ST 与普通股同幅度；场内基金无 ST 概念。2026-07-06 起沪深主板
        ST 也改为 10%，不再收窄。不能只按 ``regular == 10%`` 判断——改革前
        创业板常规也是 10%，但不应收窄（否则 300372 一类创业板风险警示股会被
        错压到 5%）。
        """
        main_board = board in ('沪市主板', '深市主板', '主板', 'SH_B', 'SZ_B')
        if not (is_st and regular == ExecutionRules.DEFAULT_LIMIT_PCT
                and main_board and not is_fund):
            return False
        return not (trade_date is not None
                    and trade_date >= ExecutionRules.ST_MAIN_RELAX_DATE)

    @staticmethod
    def _apply_st(regular: float, *, is_st: bool | None,
                  is_fund: bool = False,
                  trade_date: date | None = None,
                  board: str | None = None) -> float:
        """在板块常规幅度上叠加 ST 收窄（唯一真源的最后一层）。

        收窄条件与放宽日统一由 :meth:`_st_narrowed` 判定，规则细节见该方法的
        docstring；本方法只负责把结果落到 5% / 常规幅度。
        """
        if ExecutionRules._st_narrowed(
                regular, is_st=is_st, is_fund=is_fund,
                trade_date=trade_date, board=board):
            return ExecutionRules.ST_LIMIT_PCT
        return regular

    @staticmethod
    def resolve_limit_pct_by_board(board: str = '', is_st: bool | None = None,
                                   trade_date: date | None = None) -> float | None:
        """按交易所板块标签（新表 ``board``）与 ST 状态推导涨跌停幅度。

        与 :meth:`resolve_limit_pct` 同源：board 先映射到该板块的代表代码，
        再走同一套 ``_resolve_board_limit_pct`` + ST 收窄逻辑。无法识别的
        board 返回 ``None``，调用方应回退到按 ``ts_code`` 推导。

        规则矩阵（常规幅度 → ST 是否收窄）：

        ============ ========== ==========================================
        board        常规幅度   ST 处理
        ============ ========== ==========================================
        沪市主板     10%        收窄为 5%
        深市主板     10%        收窄为 5%
        创业板       20%（改革日 2020-08-24 前 10%）
                                改革前无 ST 制度、改革后 20%，均不收窄
        科创板       20%        不收窄（与普通股同幅度）
        北交所       30%        不收窄（与普通股同幅度）
        ============ ========== ==========================================

        场内基金不在本函数范围（无 board 标签），仍由 ``ts_code`` 入口判定。
        """
        probe = ExecutionRules.BOARD_PROBE_CODE.get((board or '').strip())
        if probe is None:
            return None
        regular = ExecutionRules._resolve_board_limit_pct(probe, trade_date)
        return ExecutionRules._apply_st(regular, is_st=is_st, is_fund=False,
                                        trade_date=trade_date, board=board)

    @staticmethod
    def resolve_sector(ts_code: str = '', is_st: bool | None = None,
                       trade_date: date | None = None) -> str:
        """
        推导风控侧板块标签（Order.sector 取值），与 resolve_limit_pct 同源。

        PriceLimitTradable 按 sector 查涨跌停档位，因此标签必须满足：
        ``PriceLimitTradable.DEFAULT_LIMITS[sector] == resolve_limit_pct(...)``。
        只有沪深主板 / B 股的 ST 股票才映射为 'ST'（5%），创业板（改革前无
        ST 制度、改革后 20%）、科创板、北交所的 ST 与普通股同档，沿用板块标签。
        场内基金没有 ST 概念：20% 的科创板/创业板 ETF 映射为 '科创板' /
        '创业板'，其余基金按 '主板'（10%）审查。

        无法识别的代码统一按主板（10%）——与 resolve_limit_pct 的兜底一致。
        """
        ts_code = (ts_code or '').strip().upper()
        code = ts_code.split('.')[0]
        if not code:
            return '主板'

        regular = ExecutionRules._resolve_board_limit_pct(ts_code, trade_date)
        is_fund = ExecutionRules.is_fund(ts_code)
        board = ExecutionRules.resolve_board_label(ts_code)
        if ExecutionRules._st_narrowed(
                regular, is_st=is_st, is_fund=is_fund,
                trade_date=trade_date, board=board):
            return 'ST'

        # 场内基金没有 ST 概念：20% 的科创板/创业板 ETF 映射到同幅度板块标签，
        # 其余基金按主板 10% 档位审查（创业板改革前的 10% 亦回退主板）
        if is_fund:
            rule = ExecutionRules.resolve_fund_rule(ts_code, trade_date)
            return rule.board if rule is not None else ExecutionRules.SECTOR_MAIN

        if board == '科创板':
            return '科创板'
        if board == '创业板':
            # 注册制改革前的创业板常规幅度为 10%，按主板档位审查
            return ('创业板' if regular == ExecutionRules.CHINEXT_LIMIT_PCT
                    else '主板')
        if board == '北交所':
            return '北交所'
        # 沪深主板与 B 股在风控侧统一按主板 10% 口径
        return '主板'

    @staticmethod
    def resolve_sector_by_board(board: str = '', is_st: bool | None = None,
                                trade_date: date | None = None) -> str | None:
        """按 board + ST 状态推导风控板块标签，与 ``resolve_limit_pct_by_board`` 同源。

        保证 ``PriceLimitTradable.DEFAULT_LIMITS[返回值] == resolve_limit_pct_by_board(...)``。
        无法识别的 board 返回 ``None``（调用方回退按 ``ts_code`` 的 resolve_sector）。
        改革前创业板常规幅度回退到 10%，风控标签同样回退为 ``'主板'``，与
        按代码推导的 ``resolve_sector`` 一致。
        """
        label = (board or '').strip()
        probe = ExecutionRules.BOARD_PROBE_CODE.get(label)
        if probe is None:
            return None
        base = ExecutionRules._resolve_board_limit_pct(probe, trade_date)
        regular = ExecutionRules._apply_st(base, is_st=is_st, is_fund=False,
                                           trade_date=trade_date, board=label)
        if ExecutionRules._st_narrowed(
                base, is_st=is_st, is_fund=False,
                trade_date=trade_date, board=label):
            return ExecutionRules.SECTOR_ST
        if label == '科创板':
            return ExecutionRules.SECTOR_STAR
        if label == '创业板':
            return (ExecutionRules.SECTOR_CHINEXT
                    if regular == ExecutionRules.CHINEXT_LIMIT_PCT
                    else ExecutionRules.SECTOR_MAIN)
        if label == '北交所':
            return ExecutionRules.SECTOR_BSE
        return ExecutionRules.SECTOR_MAIN

    @staticmethod
    def resolve_board_label(ts_code: str = '') -> str:
        """按证券代码推导交易所板块标签（新表 ``board`` 口径）。

        只用于把风控订单的板块来源补齐为显式 board；场内基金与无法识别的
        代码返回空串，调用方回退到按 ``ts_code`` 推导幅度。
        """
        ts_code = (ts_code or '').strip().upper()
        code = ts_code.split('.')[0]
        if not code or ExecutionRules.is_fund(ts_code):
            return ''
        # 交易所后缀优先：.BJ 的代码段即使尚未登记，也确定属北交所
        if ts_code.endswith('.BJ'):
            return '北交所'
        hit = ExecutionRules.resolve_prefix_board(code)
        return hit[0] if hit is not None else ''

    @staticmethod
    def resolve_limit_price(prev_close: float, limit: float, side: str) -> float:
        """按交易所规则计算涨跌停价：round(prev_close × (1±limit), 2)（四舍五入到分）。

        两个关键点：

        - 先转 Decimal 再相乘。二进制浮点下 10.03×1.1 = 11.033000000000001，
          10.05×1.1 = 11.054999999999998，直接用浮点乘积再 round 会在 .005
          边界上少取一分（算出 11.05，交易所公布 11.06），一字板因此被误判
          可成交、系统性虚增收益；
        - 用 ROUND_HALF_UP 而非内置 round()（银行家舍入，.5 向偶数靠拢），
          与交易所"四舍五入"口径一致；
        - 前收一律先四舍五入到分（交易所公布的除权参考价本身是分精度），
          再乘幅度。行情/除权参考价可能是 47.145、45.266667 这类带分位以上
          小数的值，交易所按 **分位参考价** 定价：47.145→47.15，47.15×1.1
          =51.865→51.87；若直接拿全精度相乘（47.145×1.1=51.8595→51.86）会
          低一分，把恰在涨停价上的收盘误判为越界。此前的实现只吸收 1e-9 级
          浮点噪声、保留真实小数位，正是 204 行里 ``prev_close_rounding``
          这一类越界的根因，现统一改为先归一到分（2026-12-02 修订）。

        Args:
            prev_close: 前收盘价（原始价，非复权价）
            limit: 涨跌停幅度（如 0.10 / 0.20）
            side: 'buy' 取涨停价，'sell' 取跌停价
        """
        raw = Decimal(str(prev_close))
        # 交易所公布的参考价是分精度：先四舍五入到分再乘幅度（47.145→47.15）
        base = raw.quantize(PRICE_TICK, rounding=ROUND_HALF_UP)
        pct = Decimal(str(limit))
        factor = Decimal('1') + pct if side == 'buy' else Decimal('1') - pct
        return float((base * factor).quantize(PRICE_TICK, rounding=ROUND_HALF_UP))

    def is_tradable(self, side: str, *, prev_close: float | None, open_price: float | None,
                    high: float | None, low: float | None, close: float | None,
                    volume: float | None, ts_code: str = '',
                    is_st: bool | None = None,
                    trade_date: date | None = None) -> bool:
        """
        指定交易方向在某一天是否可成交。

        - 停牌（成交量为 0 / NaN / inf / 非数值）一律不可交易
        - 有开盘价时：开盘即涨停不可买、开盘即跌停不可卖
          （覆盖一字板 + 开盘封板后盘中打开两种情形）
        - 无开盘价时退化为 high ≈ low（相对容差）的一字板判断，
          此时只做 close 涨跌停判定（偏乐观），调用侧应确保 open 列存在
        - 首根 K 线没有前收盘价，只做停牌判断
        - is_st=True 时，常规幅度为 10% 的板块（主板、B 股、改革前创业板）
          收窄为 5%，20%/30% 板块（改革后创业板、科创板、北交所）与普通股
          同幅度；None（数据层无标记）与 False 都按板块规则（见
          resolve_limit_pct），未知状态只由结果的
          st_unknown / fill_confidence 标记，不再改变成交判定本身

        判定逻辑只在 ``block_reason`` 里实现一份，本方法为其布尔投影，
        保证「可成交判定」与「作废原因统计」不会出现两套口径。
        """
        return self.block_reason(
            side, prev_close=prev_close, open_price=open_price, high=high,
            low=low, close=close, volume=volume, ts_code=ts_code,
            is_st=is_st, trade_date=trade_date,
        ) is None

    def block_reason(self, side: str, *, prev_close: float | None,
                     open_price: float | None, high: float | None,
                     low: float | None, close: float | None,
                     volume: float | None, ts_code: str = '',
                     is_st: bool | None = None,
                     trade_date: date | None = None) -> str | None:
        """不可成交的具体原因：'suspended' / 'limit_up' / 'limit_down' / None。

        「因跌停卖不出」要让 ``expired_orders`` 可统计，必须区分跌停与停牌；
        原因由与 ``is_tradable`` 完全相同的分支产生，不新增任何判定规则。
        """
        # 缺陷 A 修复：NaN / inf 穿过停牌检查，显式拦截
        if self._is_suspended(volume):
            return 'suspended'

        prev = finite_float(prev_close)
        if prev is None or prev <= 0:
            return None

        limit = self.resolve_limit_pct(ts_code, is_st, trade_date=trade_date)
        blocked = 'limit_up' if side == 'buy' else 'limit_down'

        open_number = finite_float(open_price)
        if open_number is not None:
            # 价格空间比较：涨跌停价 = round(prev_close × (1±limit), 2) 后直接比较。
            # 原写法 (open_pct >= limit - 0.005) 的容差被放大 prev_close 倍，
            # 3 元股等价于允许 1.5% 偏差、200 元股允许 0.25% 偏差，
            # 结果是把 [limit-0.5%, limit) 的正常开盘价误当成封板双向拒绝。
            if self._limit_breached(
                    side, price=open_number, prev_close=prev, limit=limit):
                return blocked
            return None

        # 缺陷 B 修复：复权后 high / low 可能相差 1e-16，改用相对容差
        # 缺陷 C 修复：open_price 缺失时只退化到此分支，偏乐观
        if self._is_one_line_board_locked(
                side, high=high, low=low, close=close,
                prev_close=prev, limit=limit):
            return blocked
        return None

    @staticmethod
    def _is_suspended(volume: float | None) -> bool:
        """成交量为 None / NaN / inf / 非数值 / ≤0 视为停牌，不可交易。"""
        number = finite_float(volume)
        return number is None or number <= 0

    def _limit_breached(self, side: str, *, price: float,
                        prev_close: float, limit: float) -> bool:
        """该方向在给定价格是否已触及涨跌停：buy 触涨停、sell 触跌停。

        涨跌停价必须按交易所规则取整到分（见 resolve_limit_price），
        直接比较浮点乘积会把一字板误判为可成交。
        """
        if side == 'buy':
            return price >= self.resolve_limit_price(prev_close, limit, 'buy') - self.PRICE_EPS
        if side == 'sell':
            return price <= self.resolve_limit_price(prev_close, limit, 'sell') + self.PRICE_EPS
        return False

    def _is_one_line_board_locked(
        self, side: str, *, high: float | None, low: float | None,
        close: float | None, prev_close: float, limit: float,
    ) -> bool:
        """无有效开盘价时的退化判定：high≈low（相对容差）且 close 已触板。

        high / low / close 任一缺失或非数值时不做封板判定（视为可交易）。
        """
        high_number = finite_float(high)
        low_number = finite_float(low)
        close_number = finite_float(close)
        if high_number is None or low_number is None or close_number is None:
            return False
        if abs(high_number - low_number) / prev_close >= 1e-6:
            return False
        return self._limit_breached(side, price=close_number,
                                    prev_close=prev_close, limit=limit)


class NoConstraintExecutionRules(ExecutionRules):
    """无约束撮合规则：关闭涨跌停 / 停牌拦截，只保留成交价有效性校验。

    仅供执行阶梯 R0–R2（施工图 L5 的 ``constraints=none``）与同类对照实验
    使用：这几档要隔离「成交时点 / 成本」对收益的影响，涨跌停与停牌拦截
    必须尚未开启。生产回测与对外结论一律使用 ``ExecutionRules`` 或
    ``LimitTableRules``，不得引用本类；订单簿仍会拒绝价格缺失的订单。
    """

    def block_reason(self, side: str, **kwargs: Any) -> str | None:
        return None
