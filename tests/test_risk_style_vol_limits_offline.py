"""组合风险限额新增两项约束的离线单测（不读正式数据）。

覆盖：① ``max_style_exposure`` / ``max_covariance_volatility`` 默认 null 关闭
等于旧行为；② ``shadow=True`` 越界只记账不拦截；③ ``shadow=False`` 越界真拦截；
④ 风格暴露面板缺失或整列不可用时抛 ``SpecError``。
"""
from __future__ import annotations

from datetime import date
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from src.backtest.runner.errors import SpecError
from src.risk.portfolio_limits import PortfolioRiskLimits
from src.risk.rules import Order, Portfolio

DAY = date(2026, 1, 5)


def _limits(**overrides) -> PortfolioRiskLimits:
    base = {'enabled': True, 'shadow': True, 'include_industry': False,
            'include_liquidity': False, 'min_cash_reserve': 0.0,
            'max_drawdown': 0.5}
    base.update(overrides)
    return PortfolioRiskLimits(**base)


def _style_panel(tmp_path: Path, *, value: float = 3.0,
                 all_null: bool = False) -> Path:
    null = None if all_null else value
    frame = pl.DataFrame({
        'date': [DAY, DAY],
        'ts_code': ['AAA.SZ', 'BBB.SZ'],
        'local_style_size': [null, null],
    })
    path = tmp_path / 'style_exposure.parquet'
    frame.write_parquet(path)
    return path


def _returns() -> np.ndarray:
    """60 个交易日、两只票的日收益矩阵（日波动 5%，年化约 0.79）。"""
    return np.random.default_rng(7).normal(0.0, 0.05, size=(60, 2))


def _equity_curve(n: int = 300) -> list[dict]:
    return [{'date': f'2025-{i // 28 + 1:02d}-{i % 28 + 1:02d}',
             'equity': 1000.0 + i} for i in range(n)]


def _portfolio() -> Portfolio:
    return Portfolio(positions={'AAA.SZ': 90},
                     last_prices={'AAA.SZ': 10.0, 'BBB.SZ': 10.0},
                     cash=5000.0,
                     equity_curve=_equity_curve())


def _order(qty: int) -> Order:
    return Order(ts_code='BBB.SZ', side='buy', qty=qty, price=10.0,
                 trade_date=DAY)


def test_default_off_equals_legacy_behaviour():
    limits = _limits(shadow=False)
    assert [rule.name for rule in limits.build_rules()] == [
        'max_position_weight', 'max_gross_exposure', 'max_drawdown_circuit']
    snapshot = limits.describe()
    assert snapshot['max_style_exposure'] is None
    assert snapshot['max_covariance_volatility'] is None

    result = limits.build_risk_engine().gate([_order(1)], _portfolio())
    assert [order.ts_code for order, _ in result.approved] == ['BBB.SZ']
    assert result.rejected == []
    assert result.shadow == []


def test_shadow_mode_records_breach_without_blocking(tmp_path):
    limits = _limits(shadow=True, max_position_weight=0.99,
                     max_gross_exposure=1.0, max_style_exposure=0.5,
                     max_covariance_volatility=0.10)
    engine = limits.build_risk_engine(
        style_exposure_path=_style_panel(tmp_path),
        asset_returns=_returns(), asset_codes=('AAA.SZ', 'BBB.SZ'))

    result = engine.gate([_order(50)], _portfolio())
    assert result.rejected == []
    assert [order.ts_code for order, _ in result.approved] == ['BBB.SZ']
    assert result.shadow, '影子期越界应记录在 shadow 列表'
    _, first_rule, reason = result.shadow[0]
    assert first_rule == 'max_style_exposure'
    assert '[max_style_exposure]' in reason
    assert '[max_covariance_volatility]' in reason


def test_non_shadow_breach_is_blocked(tmp_path):
    limits = _limits(shadow=False, max_position_weight=0.99,
                     max_gross_exposure=1.0, max_style_exposure=0.5,
                     max_covariance_volatility=0.10)
    engine = limits.build_risk_engine(
        style_exposure_path=_style_panel(tmp_path),
        asset_returns=_returns(), asset_codes=('AAA.SZ', 'BBB.SZ'))

    result = engine.gate([_order(50)], _portfolio())
    assert result.approved == []
    assert len(result.rejected) == 1
    _, _, reason = result.rejected[0]
    assert '[max_style_exposure]' in reason
    assert '[max_covariance_volatility]' in reason


def test_missing_style_panel_raises_spec_error(tmp_path):
    limits = _limits(max_style_exposure=0.5)
    with pytest.raises(SpecError):
        limits.build_rules(style_exposure_path=tmp_path / 'absent.parquet')
    with pytest.raises(SpecError):
        limits.build_rules()
    with pytest.raises(SpecError):
        limits.build_rules(
            style_exposure_path=_style_panel(tmp_path, all_null=True))
