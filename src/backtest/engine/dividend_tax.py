#!/usr/bin/env python3

"""A 股现金分红所得税：按持股期限分档 + 基金分配免税口径。

政策依据
--------
* 个股（个人投资者，公开发行和转让市场取得）：
  《财政部 国家税务总局 证监会关于上市公司股息红利差别化个人所得税
  政策有关问题的通知》（财税〔2015〕101 号，2015-09-08 起）——
  持股期限 ≤1 个月（含）全额计入应纳税所得额，实际税负 20%；
  1 个月以上至 1 年（含）减按 50% 计入，实际税负 10%；
  超过 1 年暂免征收，实际税负 0%。
  持股期限按**先进先出**原则逐批计算（同文配套征管口径）。
* 基金（ETF / LOF / 封闭式基金）：
  《财政部 国家税务总局关于开放式证券投资基金有关税收问题的通知》
  （财税〔2002〕128 号）——个人投资者从基金分配中取得的收入暂不征收
  个人所得税，故基金分配统一按 ``fund_rate``（默认 0）处理，不与个股
  持股期限分档混算。

默认值（唯一主口径，2026-12-07 定版）
------
``mode='holding_period'``、个股 20%/10%/0%、基金 0%。这是政策原文口径，
也是全库唯一主口径：所有对外年化/回撤/换手/成本结论均按此口径解释。

旧行为（``flat`` 统一税率 / 零税）自 **2026-12-07 起作废**：统一零税与
财税〔2015〕101 号的持股期限差别化征税不符，会系统性高估含分红策略的
税后收益（实测 `v3_monthly_cost0` 年化高估 7.30bp、`lowvol_q1_monthly`
高估 15.66bp）。零税结果只保留 ``mode='flat', flat_rate=0`` 用于复现
2026-11-30 之前的历史结果，必须**显式传入**，引用时须标注「旧口径」，
不得作为默认路径或对外结论。

边界与简化
----------
* 持股期限用自然月/自然年边界：买入日加 1 个自然月、加 N 个自然年，
  遇月末按目标月最后一天截断；除权日恰在边界日仍算前一档（“含”）。
* 买入日缺失时按最短档（20%）保守计提，并在记账明细里标记
  ``tax_basis='assumed_short'``，不静默按免税处理。
* 送转股、配股新增股份视为除权日新取得的批次（持股期从除权日起算），
  不继承原股份的持股期限；这是保守口径，避免把新股份按老批次免税。
"""

from __future__ import annotations

import calendar
from dataclasses import dataclass, field
from datetime import date
from typing import Any, Mapping

from src.utils.dates import as_date

#: 个股按持股期限分档（财税〔2015〕101 号）：≤1 个自然月 20%，
#: 1 个自然月~1 个自然年（含）10%，>1 个自然年 0%；持股期限按 FIFO 逐批计算。
#: 基金分配按财税〔2002〕128 号暂免个税，固定 0%。
STOCK_SHORT_RATE = 0.20
STOCK_MID_RATE = 0.10
STOCK_LONG_RATE = 0.00
FUND_RATE = 0.00
SHORT_MAX_MONTHS = 1
LONG_MIN_YEARS = 1

MODES = ('holding_period', 'flat')


def add_months(value: date, months: int) -> date:
    """自然月加法：月末日期按目标月最后一天截断（2024-01-31 + 1 月 → 02-29）。"""
    total = value.year * 12 + (value.month - 1) + months
    year, month_index = divmod(total, 12)
    month = month_index + 1
    day = min(value.day, calendar.monthrange(year, month)[1])
    return date(year, month, day)


@dataclass(frozen=True, slots=True)
class DividendTaxTiers:
    """个股按持股期限的三档税率与边界。"""

    short_rate: float = STOCK_SHORT_RATE
    mid_rate: float = STOCK_MID_RATE
    long_rate: float = STOCK_LONG_RATE
    short_max_months: int = SHORT_MAX_MONTHS
    long_min_years: int = LONG_MIN_YEARS

    def validate(self) -> None:
        for name in ('short_rate', 'mid_rate', 'long_rate'):
            rate = getattr(self, name)
            if not 0.0 <= float(rate) <= 1.0:
                raise ValueError(f'dividend_tax.stock.{name} 必须在 [0, 1]，实际 {rate}')
        if self.short_max_months < 0:
            raise ValueError(
                f'dividend_tax.stock.short_max_months 必须 ≥ 0，实际 {self.short_max_months}')
        if self.long_min_years < 1:
            raise ValueError(
                f'dividend_tax.stock.long_min_years 必须 ≥ 1，实际 {self.long_min_years}')

    def describe(self) -> dict[str, Any]:
        return {
            'short_rate': float(self.short_rate),
            'mid_rate': float(self.mid_rate),
            'long_rate': float(self.long_rate),
            'short_max_months': int(self.short_max_months),
            'long_min_years': int(self.long_min_years),
        }


@dataclass(frozen=True, slots=True)
class DividendTaxPolicy:
    """分红税策略：个股按持股期限分档，基金分配单独免税。

    ``mode='holding_period'``（默认、2026-12-07 起的唯一主口径）时逐批
    （FIFO）按买入日至除权日的自然月/年判定档位；``mode='flat'`` 是**已作废的
    旧口径**，只用于复现 2026-11-30 之前的单一税率/零税结果，必须显式启用，
    不得作为默认或对外结论口径。
    """

    mode: str = 'holding_period'
    flat_rate: float = 0.0
    stock: DividendTaxTiers = field(default_factory=DividendTaxTiers)
    fund_rate: float = FUND_RATE

    def validate(self) -> None:
        if self.mode not in MODES:
            raise ValueError(
                f'dividend_tax.mode 必须是 {MODES} 之一，实际 {self.mode!r}')
        if not 0.0 <= float(self.flat_rate) <= 1.0:
            raise ValueError(f'dividend_tax.flat_rate 必须在 [0, 1]，实际 {self.flat_rate}')
        if not 0.0 <= float(self.fund_rate) <= 1.0:
            raise ValueError(f'dividend_tax.fund.rate 必须在 [0, 1]，实际 {self.fund_rate}')
        self.stock.validate()

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any] | None) -> DividendTaxPolicy:
        """从 spec 的 ``dividend_tax`` 段构造；缺省即政策原文默认档。"""
        if raw is None:
            return cls()
        if not isinstance(raw, Mapping):
            raise TypeError('dividend_tax 必须是对象或 null')
        stock_raw = raw.get('stock') or {}
        fund_raw = raw.get('fund') or {}
        if not isinstance(stock_raw, Mapping) or not isinstance(fund_raw, Mapping):
            raise TypeError('dividend_tax.stock / dividend_tax.fund 必须是对象')
        stock = DividendTaxTiers(
            short_rate=float(stock_raw.get('short_rate', STOCK_SHORT_RATE)),
            mid_rate=float(stock_raw.get('mid_rate', STOCK_MID_RATE)),
            long_rate=float(stock_raw.get('long_rate', STOCK_LONG_RATE)),
            short_max_months=int(stock_raw.get('short_max_months', SHORT_MAX_MONTHS)),
            long_min_years=int(stock_raw.get('long_min_years', LONG_MIN_YEARS)),
        )
        policy = cls(
            mode=str(raw.get('mode', 'holding_period')),
            flat_rate=float(raw.get('flat_rate', 0.0)),
            stock=stock,
            fund_rate=float(fund_raw.get('rate', FUND_RATE)),
        )
        policy.validate()
        return policy

    def rate_for(
        self, *, buy_date: Any = None, ex_date: Any = None, is_fund: bool = False,
    ) -> tuple[float, str]:
        """返回 (税率, 档位标签)。

        档位标签：``fund`` / ``flat`` / ``short`` / ``mid`` / ``long`` /
        ``assumed_short``（买入日缺失，保守按最短档）。
        """
        if is_fund:
            return float(self.fund_rate), 'fund'
        if self.mode == 'flat':
            return float(self.flat_rate), 'flat'
        buy = as_date(buy_date)
        ex = as_date(ex_date)
        if buy is None or ex is None:
            return float(self.stock.short_rate), 'assumed_short'
        if ex <= add_months(buy, int(self.stock.short_max_months)):
            return float(self.stock.short_rate), 'short'
        if ex <= add_months(buy, 12 * int(self.stock.long_min_years)):
            return float(self.stock.mid_rate), 'mid'
        return float(self.stock.long_rate), 'long'

    def describe(self) -> dict[str, Any]:
        return {
            'mode': self.mode,
            'flat_rate': float(self.flat_rate),
            'stock': self.stock.describe(),
            'fund': {'rate': float(self.fund_rate)},
            'basis': {
                'stock': '财税〔2015〕101号：≤1月 20%，1月~1年 10%，>1年免征；FIFO',
                'fund': '财税〔2002〕128号：个人从基金分配取得收入暂免个税',
            },
        }


def default_policy() -> DividendTaxPolicy:
    """引擎默认策略：政策原文口径（个股分档 + 基金免税）。"""
    return DividendTaxPolicy()
