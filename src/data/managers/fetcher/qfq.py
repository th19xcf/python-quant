"""复权（qfq）纯计算层：无 IO、无网络、无缓存、无全局可变状态。

从 ``src/data/managers/data_fetcher.py`` 原样搬出（块级逐字相等）；
``data_fetcher.py`` 保留门面再导出，``DataFetcher`` 继承 ``QfqComputeMixin``
后静态方法归属与 identity 不变。
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date

import polars as pl

from src.utils.dataframe_columns import resolve_date_column


@dataclass(frozen=True)
class StaleNotice:
    """本地列存滞后于源端时的可观测告警。

    ``is_stale`` 判据本身不变（源端末行交易日 > 列存末行交易日），本结构只负责
    把「哪只标的、两边各到哪天、落后多少天」结构化带出来，供 GUI / CLI /
    回测报告直接读取，而不是只写一行日志。
    """

    ts_code: str
    data_type: str
    local_last: date | None
    source_last: date | None
    lag_days: int

    def to_dict(self) -> dict:
        return {
            'ts_code': self.ts_code,
            'data_type': self.data_type,
            'is_stale': True,
            'local_last_trade_date': self.local_last.isoformat() if self.local_last else None,
            'source_last_trade_date': self.source_last.isoformat() if self.source_last else None,
            'lag_days': self.lag_days,
        }


class QfqComputeMixin:
    """复权因子纯计算：只依赖入参，不读写任何模块状态，由 DataFetcher 继承。"""

    @staticmethod
    def _factors_all_one(df: pl.DataFrame) -> bool:
        """判断因子列是否（在区间内）全部为 1.0，即等价于未复权。"""
        cols = [c for c in ('qfq_factor', 'hfq_factor') if c in df.columns]
        if not cols:
            return True
        return all(df[c].min() == 1.0 and df[c].max() == 1.0 for c in cols)

    @staticmethod
    def _rollback_qfq_factor(df: pl.DataFrame, code: str,
                             as_of: date) -> pl.DataFrame:
        """把 qfq_factor 回滚到 as_of 观察锚点（向量化，O(N log N)）。

        因子快照以最新交易日 L 为锚：qfq[t] = ∏{ex_date > t, e <= L} f_e。
        因此 as_of 时点可见的因子为：

            qfq_asof[t] = qfq[t] / qfq[as_of]   (t <= as_of)
            qfq_asof[t] = 1.0                   (t >  as_of 的未来行)

        与旧事件连乘实现的等价关系：qfq[t] / qfq[as_of] 恰好等于
        ∏{ex_date > max(t, as_of)} f_e，但不再需要事件表，也不再依赖“事件日
        之前的收盘价”。这样请求区间早于事件日时不会用错前收；快照若提前含
        未来事件，该事件在分子分母同时出现而相互抵消，两种情形下 PIT 语义都
        精确。hfq 不在此处处理（后复权天然 PIT 安全）。

        ``code`` 保留在签名中以维持调用方接口一致（本实现不再按标的读事件）。
        """
        import numpy as np

        if df.is_empty() or 'qfq_factor' not in df.columns:
            return df

        # 本地列存帧用 date 列，远程库帧用 trade_date；统一转 Datetime 比较。
        date_col = resolve_date_column(df.columns, prefer='trade_date')
        if date_col is None:
            raise ValueError(
                '前复权快照缺少日期列：既没有 date 也没有 trade_date，'
                f'实得列 {df.columns}')
        date_series = df[date_col]
        if date_series.dtype in (pl.Date, pl.Datetime):
            trade_dates = date_series.cast(pl.Datetime).to_numpy()
        else:
            trade_dates = date_series.cast(pl.Utf8).str.strptime(
                pl.Datetime, format='%Y-%m-%d', strict=False).to_numpy()

        qfq = df['qfq_factor'].to_numpy().astype(np.float64)
        visible = trade_dates <= np.datetime64(as_of)
        if not visible.any():
            # as_of 早于区间首行：所有行都在观察日之后，前复权因子记 1.0
            return df.with_columns(
                pl.Series('qfq_factor', np.ones_like(qfq), dtype=pl.Float64))

        anchor = qfq[visible][-1]  # as_of 当日（或之前最近一行）的锚定因子
        if not np.isfinite(anchor) or anchor <= 0:
            return df

        rolled = np.where(visible, qfq / anchor, 1.0)
        return df.with_columns(pl.Series('qfq_factor', rolled, dtype=pl.Float64))

    @staticmethod
    def _dividend_event_factor(dividend) -> float | None:
        """
        从除权除息事件对象计算单次事件的复权因子。

        公式统一收口到 adj_factor_calculator.calc_dividend_event_factor，
        此处仅做 ORM 对象字段适配。

        返回值 = numerator / denominator，前复权每次乘这个值。
        """
        from src.data.adj_factor_calculator import calc_dividend_event_factor

        def _orm_number(field: str) -> float:
            """ORM 列可空：NULL 表示「该次事件无该项」，属合法口径，显式补 0.0。

            与「数据没给到」的区分收口在 ``calc_dividend_event_factor``：那里
            收到 None 直接报错，收到 0.0 视为确实无该项。
            """
            raw = getattr(dividend, field, None)
            return 0.0 if raw is None else float(raw)

        return calc_dividend_event_factor(
            prev_close=getattr(dividend, 'prev_close', None),
            cash_div=_orm_number('cash_div'),
            share_div=_orm_number('share_div'),
            rights_ratio=_orm_number('rights_issue_ratio'),
            rights_price=_orm_number('rights_issue_price'),
        )
