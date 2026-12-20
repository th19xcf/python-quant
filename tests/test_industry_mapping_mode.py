"""行业映射模式（R-03）：默认固定快照不变、逐日 PIT 与缺覆盖行为。"""
from __future__ import annotations

import json
from datetime import date

import polars as pl
import pytest

from src.backtest.runner import compute, pipeline
from src.backtest.runner.errors import SpecError
from src.backtest.runner.industry_mode import (
    IndustryCoverageError,
    IndustryMappingMode,
)
from src.backtest.runner.spec import validate_spec


def _write_pit(tmp_path, rows):
    path = tmp_path / 'industry_pit_sw.parquet'
    pl.DataFrame(
        rows,
        schema={'ts_code': pl.Utf8, 'industry_l1_name': pl.Utf8,
                'in_date': pl.Date, 'out_date': pl.Date},
        orient='row',
    ).write_parquet(path)
    return path


#: 与改动前的期望值一致：A 在 2021-06-01 换行业，B 全程化工，C 2023 才有归属。
_ROWS = [
    ('A', '银行', date(2020, 1, 1), date(2021, 5, 31)),
    ('A', '电子', date(2021, 6, 1), None),
    ('B', '化工', date(2020, 1, 1), None),
    ('C', '医药', date(2023, 1, 1), None),
]

_BASE_SPEC = {
    'spec_version': 'backtest_spec/v1',
    'name': 'industry_mode_case',
    'period': {'warmup_start': '2023-01-01', 'start': '2023-01-03',
               'end': '2023-01-31'},
    'universe': {'mode': 'explicit', 'codes': ['600000.SH']},
    'factor': None,
    'rebalance': {'frequency': 'monthly', 'first_date': '2023-01-03'},
    'portfolio': {'initial_capital': 100000.0},
    'cost': {'slippage_bps': 10.0, 'stamp_tax_basis': 'historical'},
}


def test_default_mode_is_fixed_and_matches_legacy_loader(tmp_path, monkeypatch):
    """默认模式必须与改动前的 load_industry_map 逐值一致。"""
    monkeypatch.setattr(compute, 'INDUSTRY_PIT', _write_pit(tmp_path, _ROWS))
    codes = ['A', 'B', 'C']
    legacy = compute.load_industry_map(codes, '2021-12-31')
    mapping, provider, meta = pipeline.resolve_industry_mapping(
        IndustryMappingMode.FIXED_AT_START, codes, '2021-12-31', [], {})

    assert mapping == legacy == {'A': '电子', 'B': '化工'}
    assert provider is None
    assert meta['industry_mapping_mode'] == 'fixed_at_start'
    assert meta['as_of'] == '2021-12-31'
    assert meta['coverage'] == {
        'requested': 3, 'mapped': 2, 'ratio': 0.6667, 'unmapped_sample': ['C']}

    spec = validate_spec(dict(_BASE_SPEC))
    assert spec['_resolved']['industry_mapping_mode'] == 'fixed_at_start'
    # 未显式配置时不写入公开 spec，既有配方的 canonical 字节不变
    assert 'industry_mapping_mode' not in {k for k in spec if not k.startswith('_')}


def test_daily_mode_switches_industry_on_change_date(tmp_path, monkeypatch):
    """逐日模式在行业变更日前后取到不同归属。"""
    monkeypatch.setattr(compute, 'INDUSTRY_PIT', _write_pit(tmp_path, _ROWS))
    lookup = compute.IndustryPitLookup.load(['A', 'B', 'C'])

    assert lookup.at(date(2021, 5, 30), ['A']) == {'A': '银行'}
    assert lookup.at(date(2021, 6, 1), ['A']) == {'A': '电子'}
    assert lookup.at(date(2021, 6, 1), ['C']) == {}


def test_daily_mode_meta_and_provider_cover_each_trading_day(tmp_path, monkeypatch):
    monkeypatch.setattr(compute, 'INDUSTRY_PIT', _write_pit(tmp_path, _ROWS))
    calendar = [date(2021, 5, 30), date(2021, 6, 1)]
    active = {day: {'A', 'B'} for day in calendar}

    init_map, provider, meta = pipeline.resolve_industry_mapping(
        IndustryMappingMode.DAILY_POINT_IN_TIME, ['A', 'B'], '2021-05-30',
        calendar, active)

    assert init_map == {'A': '银行', 'B': '化工'}
    assert provider is not None
    assert provider(date(2021, 5, 30), ['A']) == {'A': '银行'}
    assert provider(date(2021, 6, 1), ['A']) == {'A': '电子'}
    assert meta['industry_mapping_mode'] == 'daily_point_in_time'
    assert meta['as_of'] == {'start': '2021-05-30', 'end': '2021-06-01'}
    assert meta['coverage']['missing_days'] == 0
    assert meta['coverage']['ratio'] == 1.0


def test_daily_mode_missing_coverage_raises_requires_data(tmp_path, monkeypatch):
    """缺覆盖不得回退起始日快照：报缺口日期数与首个缺失日。"""
    monkeypatch.setattr(compute, 'INDUSTRY_PIT', _write_pit(tmp_path, _ROWS))
    calendar = [date(2021, 5, 30), date(2021, 6, 1)]
    active = {day: {'A', 'B', 'C'} for day in calendar}

    with pytest.raises(IndustryCoverageError) as info:
        pipeline.resolve_industry_mapping(
            IndustryMappingMode.DAILY_POINT_IN_TIME, ['A', 'B', 'C'],
            '2021-05-30', calendar, active)

    exc = info.value
    assert exc.missing_days == 2        # C 在 2023 前无归属，两个交易日都缺
    assert exc.first_missing_day == '2021-05-30'
    assert exc.missing_code_days == 2
    payload = exc.as_payload()
    assert payload['status'] == 'requires_data'
    assert payload['missing_days'] == 2
    assert payload['first_missing_day'] == '2021-05-30'


def test_invalid_mode_is_spec_error():
    with pytest.raises(SpecError, match='industry_mapping_mode'):
        validate_spec({**_BASE_SPEC, 'industry_mapping_mode': 'daily'})
    with pytest.raises(SpecError, match='industry_mapping_mode'):
        validate_spec({**_BASE_SPEC, 'industry_mapping_mode': 1})


def test_engine_industry_map_updates_are_partial_and_live():
    """逐日模式部分更新：未给出的持仓保留最近归属，快照只读视图同步生效。"""
    from src.backtest.engine.execution_types import AccountBook, RiskGate

    book = AccountBook(100.0, ['A', 'B'], {'A': '银行', 'B': '化工'},
                       pooled_cash=True)
    book.update_industry_map({'A': '电子'})
    assert book.industry_map == {'A': '电子', 'B': '化工'}
    assert book.snapshot([]).industry_map['A'] == '电子'

    gate = RiskGate(None, {'A': '银行'})
    gate.update_industry_map({'A': '电子'})
    assert gate.industry_map == {'A': '电子'}


def test_run_engine_forwards_provider(monkeypatch):
    """pipeline 把逐日 provider 原样接到引擎，不复制成静态快照。"""
    captured = {}

    class _Engine:
        def __init__(self, _data):
            pass

        def set_strategies(self, _strategies):
            pass

        def set_cost_model(self, _cost_model):
            pass

        def run_backtest(self, **kwargs):
            captured.update(kwargs)
            return {'trades': [], 'equity_curve': []}

    monkeypatch.setattr(pipeline, 'PortfolioBacktestEngine', _Engine)
    monkeypatch.setattr(pipeline, 'limit_table_enabled', lambda: False)
    spec = {
        '_resolved': {
            'portfolio': {'initial_capital': 100000.0, 'lot_size': 100,
                          'pooled_cash': True, 'cash_annual_rate': 0.0},
            'cost': {'slippage_bps': 10.0, 'impact_coef': 0.0,
                     'commission_rate': 0.00025, 'min_commission': 5.0,
                     'stamp_tax_basis': 'historical'},
        },
    }

    def _provider(day, codes):
        return {}

    pipeline.run_engine({'A': object()}, {'A': {}}, spec, {}, {}, {},
                        industry_map_provider=_provider)
    assert captured['industry_map_provider'] is _provider
    assert captured['industry_map'] == {}


def test_cli_returns_requires_data_exit_code(tmp_path, monkeypatch, capsys):
    """入口捕获缺覆盖异常，返回 requires_data（退出码 3）。"""
    import tools.run_backtest_spec as cli

    spec_path = tmp_path / 'spec.json'
    spec_path.write_text(
        json.dumps({**_BASE_SPEC, 'industry_mapping_mode': 'daily_point_in_time'}),
        encoding='utf-8')

    def _raise(*_args, **_kwargs):
        raise IndustryCoverageError(
            missing_days=2, first_missing_day='2021-05-31',
            missing_code_days=2,
            sample=[{'date': '2021-05-31', 'ts_code': '600000.SH'}])

    # 离线环境无 data/local_store：只替身可复现采集与数据版本，验证退出码接线
    monkeypatch.setattr(cli.records, 'collect_repro', lambda *_a, **_k: {
        'code_head': {'short': 'abcdef0', 'full': 'abcdef0123456789'},
        'script': {'path': 'tools/run_backtest_spec.py', 'sha256': '0' * 64},
        'runner_sources': {'dir': '', 'files': 0, 'sha256': '0' * 64},
        'spec_sha256': '0' * 64, 'recipe_sha256': None,
        'data_version': {'parquet_sha256': None},
    })
    monkeypatch.setattr(cli.records, 'store_data_basis', lambda: {
        'status': 'unknown', 'version': None, 'data_as_of': None, 'source': None})
    monkeypatch.setattr(cli.pipeline, 'execute', _raise)
    code = cli.main(['--spec', str(spec_path), '--apply', '--no-progress',
                     '--runs-dir', str(tmp_path / 'runs')])

    assert code == 3
    payload = json.loads(capsys.readouterr().out)
    assert payload['status'] == 'requires_data'
    assert payload['missing_days'] == 2
    assert payload['first_missing_day'] == '2021-05-31'


_BOUNDARY_ROWS = [
    ('A', '银行', date(2020, 1, 1), date(2020, 12, 31)),
    ('A', '电子', date(2021, 1, 1), None),
    ('B', '化工', date(2020, 1, 1), date(2020, 6, 30)),
]


def _write_boundary_pit(tmp_path):
    path = tmp_path / 'industry_pit_sw.parquet'
    pl.DataFrame(
        _BOUNDARY_ROWS,
        schema={'ts_code': pl.Utf8, 'industry_l1_name': pl.Utf8,
                'in_date': pl.Date, 'out_date': pl.Date},
        orient='row',
    ).write_parquet(path)
    return path


def test_out_date_is_inclusive_for_map_and_lookup(tmp_path, monkeypatch):
    """段末日归属正确、段后一日不归属、跨段切换。"""
    path = _write_boundary_pit(tmp_path)
    monkeypatch.setattr(compute, 'INDUSTRY_PIT', path)

    # 段末日 out_date 当天仍归属
    assert compute.load_industry_map(['A'], '2020-12-31') == {'A': '银行'}
    # 跨段切换日归属新段
    assert compute.load_industry_map(['A'], '2021-01-01') == {'A': '电子'}
    assert compute.load_industry_map(['A'], '2021-01-02') == {'A': '电子'}
    # 无后继段的段后一日不归属
    assert compute.load_industry_map(['B'], '2020-06-30') == {'B': '化工'}
    assert compute.load_industry_map(['B'], '2020-07-01') == {}

    lookup = compute.IndustryPitLookup.load(['A', 'B'])
    assert lookup.at(date(2020, 6, 30), ['B']) == {'B': '化工'}
    assert lookup.at(date(2020, 12, 31), ['A', 'B']) == {'A': '银行'}
    assert lookup.missing(date(2020, 7, 1), ['A', 'B']) == ['B']
    assert lookup.at(date(2021, 1, 1), ['A']) == {'A': '电子'}


def test_other_industry_readers_share_inclusive_out_date(tmp_path):
    """组合风险、归因与集中度对比读侧与回测同口径。"""
    pit_dir = tmp_path / 'meta' / 'industry_pit'
    pit_dir.mkdir(parents=True)
    path = pit_dir / 'industry_pit_sw.parquet'
    pl.DataFrame(
        _BOUNDARY_ROWS,
        schema={'ts_code': pl.Utf8, 'industry_l1_name': pl.Utf8,
                'in_date': pl.Date, 'out_date': pl.Date},
        orient='row',
    ).write_parquet(path)

    from src.quant.analysis.attribution_local import _industry_asof
    from src.quant.analysis.portfolio_risk_local import industry_map
    from tools.concentration_compare import industry_at

    assert industry_map(tmp_path, ['A', 'B'], '2020-06-30') == {
        'A': '银行', 'B': '化工'}
    assert industry_map(tmp_path, ['A'], '2021-01-01') == {'A': '电子'}

    frame = pl.read_parquet(path)
    assert _industry_asof(frame, date(2020, 12, 31)) == {'A': '银行'}
    assert _industry_asof(frame, date(2021, 1, 1)) == {'A': '电子'}

    by_code = {'A': [(date(2020, 1, 1), date(2020, 12, 31), '银行')]}
    assert industry_at('A', date(2020, 12, 31), by_code) == '银行'
    assert industry_at('A', date(2021, 1, 1), by_code) == '__UNKNOWN__'
