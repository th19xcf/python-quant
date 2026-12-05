"""新表驱动的涨跌停/可成交性规则（默认输入，保留 A 侧回退与开关）。

``ExecutionRules`` 的 A 侧按行情快照自算涨跌停；本模块把同一组
``is_tradable`` / ``block_reason`` 接口切到 ``meta/limit/daily``：

- 逐 ``(trade_date, ts_code)`` 查新表 ``can_buy`` / ``can_sell`` / ``suspended``；
- 表里没有该行（窗口外、代码不在表内、文件缺失）→ 回退 ``ExecutionRules``
  自算，行为与切换前一致；
- 开关：环境变量 ``QUANT_LIMIT_INPUT=self`` 强制走 A 侧；默认 ``table``。

月份文件按需加载并只缓存当前月（每月约 6 万股日），避免一次性把 16M 行
读进内存。规则只读表，不写回。
"""
from __future__ import annotations

import logging
import os
from datetime import date
from pathlib import Path
from typing import Any

import polars as pl

from src.core.market_rules import ExecutionRules

logger = logging.getLogger(__name__)

_DEFAULT_STORE = Path(__file__).resolve().parents[3] / 'data' / 'local_store'


def limit_table_enabled() -> bool:
    """新表是否为默认输入（``QUANT_LIMIT_INPUT=self`` 时关闭）。"""
    return os.environ.get('QUANT_LIMIT_INPUT', 'table').strip().lower() != 'self'


class LimitTableRules(ExecutionRules):
    """A 接口、B 数据：优先取 ``meta/limit/daily``，缺失行回退自算。

    回退不是静默的：缺月份文件时打一次 warning（每个实例每月一次），并按
    ``stats`` 分项计数——``fallback_no_file``（整月文件缺失）/
    ``fallback_no_row``（文件在但该股当日无行）。表命中后的拦截按方向计数
    ``blocked_buy`` / ``blocked_sell``；表里只有 ``can_buy`` / ``can_sell``，
    无法区分涨停、跌停或其他封板原因，因此 ``block_reason`` 仍只按方向返回
    ``limit_up`` / ``limit_down``，具体口径以计数与本文档说明为准。

    统计为**实例级**（D4，2026-12-05）：进程内多次回测互不累加，回测结束时
    由 ``stats_snapshot()`` 导出到结果字段 ``limit_table_stats``，使「本次跑
    的是表还是自算、回退多少」可从产物直接读出。
    """

    STATS_KEYS: tuple[str, ...] = (
        'calls', 'hit', 'fallback',
        'fallback_no_file', 'fallback_no_row',
        'blocked_buy', 'blocked_sell',
    )

    def __init__(self, *args: Any, store_root: str | Path | None = None,
                 mode: str | None = None, **kwargs: Any):
        super().__init__(*args, **kwargs)
        self.store_root = Path(store_root) if store_root else _DEFAULT_STORE
        self.mode = (mode or os.environ.get('QUANT_LIMIT_INPUT', 'table')).lower()
        self._month = ''
        self._month_loaded = False
        self._rows: dict[tuple[str, str], tuple[bool, bool, bool]] = {}
        self._warned_months: set[str] = set()
        self.stats: dict[str, int] = dict.fromkeys(self.STATS_KEYS, 0)

    def stats_snapshot(self) -> dict[str, int]:
        """返回本实例累计统计的副本，供回测结果 ``limit_table_stats`` 导出。"""
        return dict(self.stats)

    def _load_month(self, month: str) -> None:
        if month == self._month:
            return
        self._month = month
        self._month_loaded = False
        self._rows = {}
        path = self.store_root / 'meta' / 'limit' / 'daily' / f'limit_daily_{month}.parquet'
        if not path.exists():
            if month not in self._warned_months:
                self._warned_months.add(month)
                logger.warning(
                    '涨跌停表缺少月份文件 %s（%s），该月全部回退 A 侧按行情自算；'
                    '回退量见回测结果 limit_table_stats.fallback_no_file。',
                    month, path)
            return
        frame = pl.read_parquet(
            path, columns=['trade_date', 'ts_code', 'can_buy', 'can_sell',
                           'suspended'])
        self._rows = {
            (str(d), c): (bool(cb), bool(cs), bool(su))
            for d, c, cb, cs, su in frame.iter_rows()
        }
        self._month_loaded = True

    def _lookup(self, trade_date: Any, ts_code: str) -> tuple[bool, bool, bool] | None:
        if self.mode != 'table' or not trade_date or not ts_code:
            return None
        day = str(trade_date)[:10]
        self._load_month(day[:7].replace('-', ''))
        return self._rows.get((day, ts_code))

    def block_reason(self, side: str, *, prev_close: float | None = None,
                     open_price: float | None = None, high: float | None = None,
                     low: float | None = None, close: float | None = None,
                     volume: float | None = None, ts_code: str = '',
                     is_st: bool | None = None,
                     trade_date: date | None = None) -> str | None:
        self.stats['calls'] += 1
        row = self._lookup(trade_date, ts_code)
        if row is None:
            self.stats['fallback'] += 1
            if self.mode == 'table' and trade_date and ts_code:
                key = ('fallback_no_row' if self._month_loaded
                       else 'fallback_no_file')
                self.stats[key] += 1
            return super().block_reason(
                side, prev_close=prev_close, open_price=open_price, high=high,
                low=low, close=close, volume=volume, ts_code=ts_code,
                is_st=is_st, trade_date=trade_date)
        self.stats['hit'] += 1
        can_buy, can_sell, suspended = row
        if suspended:
            return 'suspended'
        can = can_buy if side == 'buy' else can_sell
        if can:
            return None
        self.stats['blocked_buy' if side == 'buy' else 'blocked_sell'] += 1
        return 'limit_up' if side == 'buy' else 'limit_down'

    def is_tradable(self, side: str, **kwargs: Any) -> bool:
        return self.block_reason(side, **kwargs) is None
