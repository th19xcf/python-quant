#!/usr/bin/env python3

"""推荐链风控合并（shadow）契约测试。

三条硬约束各一条用例：默认关闭等价旧行为、启用 shadow 结果不变但记命中、
风控输入缺失抛 ``SpecError`` 并点名缺失项。
"""

from __future__ import annotations

from dataclasses import replace
from datetime import date

import pytest
from _advice_synth import build_store

from src.advice import pipeline as pipeline_module
from src.advice.config import RiskEngineMergeConfig, default_config
from src.advice.pipeline import AdviceEngine
from src.advice.risk_filters import build_shadow_engine, run_shadow_risk_engine
from src.backtest.runner.errors import SpecError

CODES = [f'6000{index:02d}.SH' for index in range(20)]
END = date(2026, 6, 30)
PORTFOLIO = {'positions': {}, 'last_prices': {}, 'cash': 1_000_000.0,
             'industry_map': {}, 'equity_curve': []}
ORDER = {'ts_code': '600000.SH', 'qty': 100, 'price': 10.0, 'industry': '银行'}


def _no_gate_monitor(scored, tier, *, trade_date):  # noqa: ARG001
    """IC 门禁不拦截：本用例只验证风控合并开关本身。"""
    return {'tier': tier, 'horizon_days': 5, 'window_days': 20,
            'recent_ic': [0.01, 0.01, 0.01],
            'status': {'failed': False, 'reason': '测试注入：不拦截'}}


def _generate(tmp_path, config):
    root = build_store(tmp_path / 'local_store', CODES, end=END, days=320)
    engine = AdviceEngine(config=config, store_root=root)
    result = engine.generate(as_of=END, equity=1_000_000, tiers=['short'],
                             codes=CODES, state_dir=tmp_path / 'state',
                             persist_state=False)
    return engine, result


def test_default_off_matches_legacy_behaviour(tmp_path, monkeypatch):
    """默认配置（合并开关关闭）必须与未接入引擎时逐位一致。"""
    monkeypatch.setattr(pipeline_module, 'run_ic_monitor', _no_gate_monitor)
    assert RiskEngineMergeConfig().enabled is False
    _, baseline = _generate(tmp_path / 'baseline', default_config('legacy'))
    off_config = replace(default_config('legacy'),
                         engine_merge=RiskEngineMergeConfig(enabled=False))
    engine, actual = _generate(tmp_path / 'off', off_config)
    assert actual.to_frame().equals(baseline.to_frame())
    assert engine.last_risk_shadow == []


def test_shadow_enabled_keeps_result_and_records_hits(tmp_path, monkeypatch):
    """启用 shadow：推荐行不变，命中项只进 shadow 列表与日志。"""
    monkeypatch.setattr(pipeline_module, 'run_ic_monitor', _no_gate_monitor)
    off_engine, off_result = _generate(tmp_path / 'off', default_config('legacy'))
    on_config = replace(default_config('legacy'),
                        engine_merge=RiskEngineMergeConfig(enabled=True))
    on_engine, on_result = _generate(tmp_path / 'on', on_config)

    assert on_result.to_frame().equals(off_result.to_frame())
    assert off_engine.last_risk_shadow == []
    hits = on_engine.last_risk_shadow
    assert hits, '启用 shadow 时必须记录命中项'
    assert {hit['rule'] for hit in hits} <= {
        'max_position_weight', 'max_industry_weight', 'max_industry_hhi',
        'max_drawdown_circuit', 'min_cash_reserve'}
    # 推荐侧无权益曲线，回撤规则必然以「无法评估」记一次命中，不拦截
    assert 'max_drawdown_circuit' in {hit['rule'] for hit in hits}


def test_missing_order_input_raises_spec_error():
    broken = dict(ORDER)
    broken.pop('price')
    with pytest.raises(SpecError, match=r'orders\[600000\.SH\]\.price'):
        run_shadow_risk_engine([broken], PORTFOLIO)


def test_missing_portfolio_input_raises_spec_error():
    broken = dict(PORTFOLIO)
    broken['cash'] = None
    with pytest.raises(SpecError, match=r'portfolio\.cash'):
        run_shadow_risk_engine([ORDER], broken)


def test_shadow_engine_never_rejects():
    engine = build_shadow_engine()
    report = run_shadow_risk_engine([ORDER], PORTFOLIO, engine=engine)
    assert report.approved == 1
    assert report.rejected == 0
    assert [hit['rule'] for hit in report.shadow] == ['max_drawdown_circuit']
