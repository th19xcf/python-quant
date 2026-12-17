#!/usr/bin/env python3

"""
波动率因子计算模块
"""

import numpy as np
import polars as pl

from src.alpha.factors.factor_registry import register_factor
from src.alpha.factors.partition import PartitionAware
from src.tech_analysis.indicators.formulas import atr_expr

_SQRT_252 = np.sqrt(252)
_GK_COEF = 2 * np.log(2) - 1


@register_factor('volatility')
class VolatilityFactors(PartitionAware):
    """
    波动率因子计算类
    """

    def __init__(self, data, partition_by=None):
        """
        初始化波动率因子计算类

        Args:
            data: Polars DataFrame，包含价格数据
            partition_by: 标的代码列名；传 None 时为单标的序列
        """
        super().__init__(data, partition_by)

    def calculate(self, **params) -> pl.DataFrame:
        """
        计算波动率因子

        Args:
            **params: 计算参数；``fill_missing=False`` 时窗口不足保留 null
                （推荐链路使用），默认 True 保持原口径

        Returns:
            pl.DataFrame: 包含计算结果的DataFrame
        """
        self.fill_missing = bool(params.get('fill_missing', True))
        # 计算各种波动率因子
        self._calculate_atr()
        self._calculate_historical_volatility()
        self._calculate_garman_klass_volatility()
        self._calculate_volatility_trend()

        return self.data

    def _calculate_atr(self) -> None:
        """
        计算平均真实波幅(ATR)
        """
        cdt = self.data['close'].dtype

        # ATR 统一走共享公式层（Wilder 标准口径），
        # shift(1) 保留「不使用当日数据」的防未来函数语义
        self.data = self.data.with_columns([
            self._fill(self._p(atr_expr('high', 'low', 'close', 14).shift(1))).cast(cdt, strict=False).alias('atr_14'),
            self._fill(self._p(atr_expr('high', 'low', 'close', 21).shift(1))).cast(cdt, strict=False).alias('atr_21')
        ])

    def _calculate_historical_volatility(self) -> None:
        """
        计算历史波动率
        """
        cdt = self.data['close'].dtype
        close = pl.col('close')
        prev_close = close.shift(1)

        # 计算收益率，首行为0与原实现一致
        returns = (
            pl.when(prev_close.is_not_null())
            .then((close / prev_close).log())
            .otherwise(0.0)
        )

        # 计算历史波动率（前N日窗口，不含当日；ddof=0与np.std一致）
        volatility_20 = returns.rolling_std(20, ddof=0).shift(1) * _SQRT_252
        volatility_60 = returns.rolling_std(60, ddof=0).shift(1) * _SQRT_252

        # 添加到DataFrame
        self.data = self.data.with_columns([
            self._fill(self._p(volatility_20)).cast(cdt, strict=False).alias('volatility_20'),
            self._fill(self._p(volatility_60)).cast(cdt, strict=False).alias('volatility_60')
        ])

    def _calculate_garman_klass_volatility(self) -> None:
        """
        计算Garman-Klass波动率
        """
        cdt = self.data['close'].dtype

        # 计算Garman-Klass波动率，首行为0与原实现一致
        log_high_low = (pl.col('high') / pl.col('low')).log()
        log_close_open = (pl.col('close') / pl.col('open')).log()
        radicand = (0.5 * log_high_low * log_high_low
                    - _GK_COEF * log_close_open * log_close_open)
        idx = pl.int_range(pl.len())
        # 负根号来自 O/H/L/C 不自洽的脏 bar（如 high==low 但 close>open）：
        # 记明确缺失，不能 sqrt 出 NaN 污染下游滚动均值与打分
        gk_volatility = pl.when(idx >= 1).then(
            pl.when(radicand.is_finite() & (radicand >= 0))
            .then(radicand.sqrt())
            .otherwise(None)
        ).otherwise(0.0)

        self.data = self.data.with_columns(
            self._p(gk_volatility).alias('_gk_volatility')
        )

        # 计算20日和60日移动平均（前N日均值，不含当日）
        gk = pl.col('_gk_volatility')
        self.data = self.data.with_columns([
            self._fill(self._p(gk.rolling_mean(20).shift(1) * _SQRT_252)).cast(cdt, strict=False).alias('gk_volatility_20'),
            self._fill(self._p(gk.rolling_mean(60).shift(1) * _SQRT_252)).cast(cdt, strict=False).alias('gk_volatility_60')
        ])
        self.data = self.data.drop('_gk_volatility')

    def _calculate_volatility_trend(self) -> None:
        """
        计算波动率趋势因子
        """
        cdt = self.data['close'].dtype
        close = pl.col('close')
        prev_close = close.shift(1)

        # 计算收益率，首行为0与原实现一致
        returns = (
            pl.when(prev_close.is_not_null())
            .then((close / prev_close).log())
            .otherwise(0.0)
        )

        # 计算波动率趋势（最近20日与之前40日的波动率对比，均不含当日）
        recent_vol = returns.rolling_std(20, ddof=0).shift(1)
        past_vol = returns.rolling_std(40, ddof=0).shift(21)
        volatility_trend = (
            pl.when(past_vol > 0)
            .then((recent_vol - past_vol) / past_vol)
            .otherwise(0.0)
        )

        # 添加到DataFrame
        self.data = self.data.with_columns(
            self._p(volatility_trend).cast(cdt, strict=False).alias('volatility_trend')
        )
