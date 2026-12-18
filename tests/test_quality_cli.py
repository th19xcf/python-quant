#!/usr/bin/env python3

"""``python -m src.data.quality`` 命令行入口的分发与参数校验测试。

这些用例只用假对象替换「读数据/跑巡检」的重活，目的是锁住入口层真正有
分支的逻辑：日期/代码解析、子命令分发、退出码（0/1/2）、dry-run 不落盘、
异常输入必须报错而不是静默通过。不用它们替代各子模块自身的业务测试。
"""

from __future__ import annotations

import argparse
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import polars as pl
import pytest

import src.data.quality.__main__ as qmain


class _FakeConfig:
    def __init__(self) -> None:
        self.data = SimpleNamespace(tdx_data_path='')


def _patch_config(monkeypatch: pytest.MonkeyPatch, cfg: object | None = None) -> object:
    """把 ``from src.utils.config import Config`` 的延迟导入替换成假配置。"""
    import src.utils.config as config_module

    fake = cfg or _FakeConfig()
    monkeypatch.setattr(config_module, 'Config', lambda: fake)
    return fake


def _check_args(**overrides) -> argparse.Namespace:
    base = {
        'command': 'check', 'codes': None, 'all': True, 'start': None, 'end': None,
        'data_type': 'all', 'source': 'local', 'latest_trade_date': None,
        'amount_tolerance': 0.25, 'dry_run': True, 'output_dir': 'logs',
        'fail_on_error': False,
    }
    base.update(overrides)
    return argparse.Namespace(**base)


# --------------------------------------------------------------------------
# 参数解析：错误输入必须抛错，而不是变成 None / 空列表
# --------------------------------------------------------------------------

def test_parse_date_accepts_two_formats_and_rejects_garbage() -> None:
    assert qmain._parse_date(None) is None
    assert qmain._parse_date('2024-06-03') == date(2024, 6, 3)
    assert qmain._parse_date('20240603') == date(2024, 6, 3)
    # 带时间戳时只取前 10 位
    assert qmain._parse_date('2024-06-03T09:30:00') == date(2024, 6, 3)
    with pytest.raises(argparse.ArgumentTypeError, match='无法解析日期'):
        qmain._parse_date('2024/06/03')
    with pytest.raises(argparse.ArgumentTypeError):
        qmain._parse_date('not-a-date')


def test_split_codes_strips_and_drops_empty() -> None:
    assert qmain._split_codes(None) is None
    assert qmain._split_codes('') is None
    assert qmain._split_codes(' , , ') is None
    assert qmain._split_codes(' 000001.SZ, 600000.SH ,') == ['000001.SZ', '600000.SH']


# --------------------------------------------------------------------------
# 数据源与巡检器构造
# --------------------------------------------------------------------------

def test_make_source_local_uses_store(monkeypatch: pytest.MonkeyPatch) -> None:
    sentinel = object()
    monkeypatch.setattr(qmain, '_make_store', lambda config: sentinel)
    source = qmain._make_source(argparse.Namespace(source='local'), _FakeConfig())
    assert isinstance(source, qmain.LocalStoreFrameSource)
    assert source._store is sentinel


def test_make_source_tdx_missing_returns_none(monkeypatch: pytest.MonkeyPatch,
                                             tmp_path: Path) -> None:
    cfg = SimpleNamespace(data=SimpleNamespace(tdx_data_path=str(tmp_path / 'nope')))
    args = argparse.Namespace(source='tdx')
    assert qmain._make_source(args, cfg) is None
    (tmp_path / 'tdx').mkdir()
    cfg.data.tdx_data_path = str(tmp_path / 'tdx')
    source = qmain._make_source(args, cfg)
    assert isinstance(source, qmain.TdxFrameSource)


def test_make_checker_carries_tolerance_and_latest_date() -> None:
    args = _check_args(latest_trade_date='2024-06-03', amount_tolerance=0.1)
    checker = qmain._make_checker(args, _FakeConfig(), source=object())
    assert isinstance(checker, qmain.QualityChecker)
    assert checker._base_context.latest_trade_date == date(2024, 6, 3)
    assert checker._base_context.amount_tolerance == 0.1


def test_store_latest_date_skips_missing_and_falls_back_to_today() -> None:
    ends = {'A': date(2024, 1, 2), 'B': date(2024, 3, 4)}

    class Store:
        def codes(self, data_type: str) -> list[str]:
            assert data_type == 'stock'
            return ['A', 'B', 'C']

        def coverage(self, data_type: str, code: str):
            return SimpleNamespace(end=ends[code]) if code in ends else None

    assert qmain._store_latest_date(Store()) == date(2024, 3, 4)

    class EmptyStore:
        def codes(self, data_type: str) -> list[str]:
            return []

        def coverage(self, data_type: str, code: str):
            return None

    assert qmain._store_latest_date(EmptyStore()) == date.today()


def test_make_store_enables_read(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    captured: dict[str, object] = {}

    class FakeStore:
        def __init__(self, root, enabled=True) -> None:
            captured['root'] = root
            captured['enabled'] = enabled

    monkeypatch.setattr(qmain, 'LocalQuoteStore', FakeStore)
    monkeypatch.setattr(qmain, 'resolve_store_root', lambda config: tmp_path)
    qmain._make_store(_FakeConfig())
    assert captured == {'root': tmp_path, 'enabled': True}


def test_resolve_root_prefers_explicit_and_falls_back_to_config(
        monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    assert qmain._resolve_root(argparse.Namespace(root=str(tmp_path))) == tmp_path
    _patch_config(monkeypatch)
    monkeypatch.setattr(qmain, 'resolve_store_root', lambda config: tmp_path)
    assert qmain._resolve_root(argparse.Namespace(root=None)) == tmp_path


# --------------------------------------------------------------------------
# 子命令：退出码与 dry-run 行为
# --------------------------------------------------------------------------

class _CheckReport:
    def __init__(self, actionable_errors: int, report_files: dict[str, str]) -> None:
        self.by_rule = {'R1': 2}
        self.by_rule_unique = {'R1': 1}
        self.by_severity = {'error': actionable_errors}
        self.known_by_anomaly = {'A1': 1}
        self.exempt_errors = 1
        self.missing_symbols = ['600000.SH']
        self.report_files = report_files
        self.actionable_errors = actionable_errors

    def summary_text(self) -> str:
        return 'summary'


def _patch_check_deps(monkeypatch: pytest.MonkeyPatch, report: _CheckReport) -> None:
    _patch_config(monkeypatch)
    monkeypatch.setattr(qmain, '_make_source', lambda args, config: object())

    class Checker:
        def run(self, **kwargs):
            assert kwargs['write_report'] is False
            return report

    monkeypatch.setattr(qmain, '_make_checker', lambda args, config, source: Checker())


def test_check_exits_1_on_actionable_error(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_check_deps(monkeypatch, _CheckReport(3, {'csv': 'x.csv'}))
    args = _check_args(fail_on_error=True, dry_run=True)
    assert qmain._run_check(args) == 1


def test_check_exits_0_without_actionable_error_and_dry_run(
        monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_check_deps(monkeypatch, _CheckReport(0, {}))
    assert qmain._run_check(_check_args(fail_on_error=True)) == 0


def test_check_returns_2_when_source_unavailable(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_config(monkeypatch)
    monkeypatch.setattr(qmain, '_make_source', lambda args, config: None)
    assert qmain._run_check(_check_args()) == 2


def test_check_zero_symbols_is_unverified(monkeypatch: pytest.MonkeyPatch) -> None:
    """扫到 0 只标的时零违规不代表通过：门禁模式必须非零退出。"""
    report = _CheckReport(0, {})
    report.symbols_scanned = 0
    _patch_check_deps(monkeypatch, report)
    assert qmain._run_check(_check_args(fail_on_error=True)) == 1
    assert qmain._run_check(_check_args(fail_on_error=False)) == 0


def test_baseline_dry_run_does_not_write(monkeypatch: pytest.MonkeyPatch,
                                        tmp_path: Path) -> None:
    _patch_config(monkeypatch)
    monkeypatch.setattr(qmain, '_make_source', lambda args, config: object())
    report = SimpleNamespace(violations=['v1'], symbols_scanned=1, rows_scanned=2,
                             by_severity={'error': 1})

    class Checker:
        def run(self, **kwargs):
            assert kwargs['write_report'] is False
            return report

    monkeypatch.setattr(qmain, '_make_checker', lambda args, config, source: Checker())
    seen: dict[str, object] = {}

    def fake_build(violations, reason, expires):
        seen.update(violations=violations, reason=reason, expires=expires)
        return ['rec1', 'rec2']

    monkeypatch.setattr(qmain, 'build_baseline', fake_build)
    written: list[object] = []
    monkeypatch.setattr(qmain, 'write_exemptions',
                        lambda records, path: written.append(path) or len(records))
    args = argparse.Namespace(source='local', data_type='all', codes=None,
                              latest_trade_date=None, amount_tolerance=0.25,
                              reason='历史瑕疵', expires='2025-01-01', dry_run=True,
                              output=str(tmp_path / 'exemptions.json'))
    assert qmain._run_baseline(args) == 0
    assert seen == {'violations': ['v1'], 'reason': '历史瑕疵', 'expires': '2025-01-01'}
    assert written == []


def test_baseline_writes_when_not_dry_run(monkeypatch: pytest.MonkeyPatch,
                                          tmp_path: Path) -> None:
    _patch_config(monkeypatch)
    monkeypatch.setattr(qmain, '_make_source', lambda args, config: object())
    report = SimpleNamespace(violations=[], symbols_scanned=0, rows_scanned=0,
                             by_severity={})
    monkeypatch.setattr(qmain, '_make_checker',
                        lambda args, config, source: SimpleNamespace(run=lambda **kw: report))
    monkeypatch.setattr(qmain, 'build_baseline', lambda *a, **kw: ['r1'])
    written: list[Path] = []
    monkeypatch.setattr(qmain, 'write_exemptions',
                        lambda records, path: written.append(path) or 1)
    args = argparse.Namespace(source='local', data_type='all', codes=None,
                              latest_trade_date=None, amount_tolerance=0.25,
                              reason='r', expires='', dry_run=False,
                              output=str(tmp_path / 'exemptions.json'))
    assert qmain._run_baseline(args) == 0
    assert written == [tmp_path / 'exemptions.json']


class _Anomaly:
    def __init__(self, aid: str) -> None:
        self.anomaly_id = aid
        self.ts_code = '000001.SZ'
        self.issue_type = 'jump'
        self.action = 'review'
        self.severity = 'warn'
        self.scope = 'local'
        self.status = 'open'
        self.dates = [date(2024, 1, 2), date(2024, 1, 3)]
        self.start = None
        self.end = None
        self.reason = '原因'
        self.source = 'manual'

    def as_dict(self) -> dict[str, object]:
        return {'anomaly_id': self.anomaly_id}


def test_anomalies_query_known_and_json(monkeypatch: pytest.MonkeyPatch) -> None:
    payload = {
        'ts_code': '000001.SZ', 'date': '2024-01-02', 'known': True,
        'hit_count': 1, 'advice': 'look',
        'hits': [{'anomaly_id': 'A1', 'code': '000001.SZ', 'severity': 'warn',
                  'action': 'review', 'reason': 'r', 'evidence': 'e',
                  'source': 'manual', 'detected_at': '2024-01-01'}],
    }
    monkeypatch.setattr(qmain, 'query_anomalies', lambda code, day, context=None: payload)
    args = argparse.Namespace(code='000001.SZ', date='2024-01-02', context=None,
                              json=False)
    assert qmain._run_anomalies(args) == 0
    args.json = True
    assert qmain._run_anomalies(args) == 0


def test_anomalies_query_miss_reports_not_known(monkeypatch: pytest.MonkeyPatch) -> None:
    payload = {'ts_code': '000001.SZ', 'date': None, 'known': False,
               'hit_count': 0, 'advice': 'ok', 'hits': []}
    monkeypatch.setattr(qmain, 'query_anomalies', lambda code, day, context=None: payload)
    args = argparse.Namespace(code='', date=None, context=None, json=False)
    # code 与 date 都为空时不进入查询分支，而是走台账全量列表
    monkeypatch.setattr(qmain, 'iter_anomalies', lambda: [])
    assert qmain._run_anomalies(args) == 0
    args.code = '000001.SZ'
    assert qmain._run_anomalies(args) == 0


def test_anomalies_lists_records_and_json(monkeypatch: pytest.MonkeyPatch) -> None:
    records = [_Anomaly('A1'), _Anomaly('A2')]
    monkeypatch.setattr(qmain, 'iter_anomalies', lambda: iter(records))
    args = argparse.Namespace(code=None, date=None, context=None, json=False)
    assert qmain._run_anomalies(args) == 0
    args.json = True
    assert qmain._run_anomalies(args) == 0
    monkeypatch.setattr(qmain, 'iter_anomalies', lambda: iter([]))
    assert qmain._run_anomalies(args) == 0


def test_cross_check_returns_2_when_no_samples(monkeypatch: pytest.MonkeyPatch,
                                              tmp_path: Path) -> None:
    _patch_config(monkeypatch)
    monkeypatch.setattr(qmain, '_make_store', lambda config: object())
    monkeypatch.setattr(qmain, '_store_latest_date', lambda store: date(2024, 6, 3))
    monkeypatch.setattr(qmain, 'default_date_range',
                        lambda years, end: (date(2024, 1, 1), end))
    monkeypatch.setattr(qmain, 'sample_codes', lambda *a, **kw: [])
    args = argparse.Namespace(end=None, start=None, years=3, sample=10, seed=1,
                              source='both', max_consecutive_empty=3,
                              dry_run=True, output_dir=str(tmp_path))
    assert qmain._run_cross_check(args) == 2


def test_cross_check_runs_and_reports(monkeypatch: pytest.MonkeyPatch,
                                     tmp_path: Path) -> None:
    _patch_config(monkeypatch)
    monkeypatch.setattr(qmain, '_make_store', lambda config: object())
    monkeypatch.setattr(qmain, '_store_latest_date', lambda store: date(2024, 6, 3))
    monkeypatch.setattr(qmain, 'default_date_range',
                        lambda years, end: (date(2024, 1, 1), end))
    monkeypatch.setattr(qmain, 'sample_codes', lambda *a, **kw: ['000001.SZ'])
    monkeypatch.setattr(qmain, 'build_remote_config', lambda: {})
    monkeypatch.setattr(qmain, 'build_adapters', lambda sources, cfg: {'x': 1})

    class Report:
        def summary(self) -> dict[str, object]:
            return {'ok': 1}

        report_files = {'csv': 'x.csv'}

    seen: dict[str, object] = {}

    def fake_run(**kwargs):
        seen.update(kwargs)
        return Report()

    monkeypatch.setattr(qmain, 'run_cross_check', fake_run)
    args = argparse.Namespace(end='2024-06-03', start='2024-01-01', years=3, sample=10,
                              seed=1, source='both', max_consecutive_empty=3,
                              dry_run=True, output_dir=str(tmp_path))
    assert qmain._run_cross_check(args) == 0
    assert seen['codes'] == ['000001.SZ']
    assert seen['sources'] == ('baostock', 'akshare')


def _factor_payload() -> dict[str, object]:
    return {
        'elapsed_s': 0.1,
        'coverage': {'x': 1},
        'recompute': {'codes_checked': 1, 'codes_same_algorithm': 1, 'codes_diff': 0},
        'sample': {'size': 1, 'max_rel_vs_snapshot': 0.0, 'reversible_max_rel': 0.0},
        'jumps': {},
        'qfq_chain': {'rows_checked': 1, 'rows_over_tolerance': 0,
                      'codes_over_tolerance': 0, 'max_relative_error': 0.0,
                      'anchor_not_one_codes': 0, 'hfq_qfq_ratio_drift_codes': 0},
        'conclusions': ['ok'],
    }


def test_factor_check_logs_and_returns_0(monkeypatch: pytest.MonkeyPatch,
                                         tmp_path: Path) -> None:
    _patch_config(monkeypatch)
    monkeypatch.setattr(qmain, '_make_store',
                        lambda config: SimpleNamespace(root=tmp_path))
    monkeypatch.setattr('src.data.local_store.store.LocalFactorStore',
                        lambda root, enabled=True: object())

    payload = _factor_payload()
    monkeypatch.setattr('src.data.quality.factors.audit_factors',
                        lambda **kwargs: SimpleNamespace(payload=payload))
    args = argparse.Namespace(output_dir=str(tmp_path), sample=10, seed=1, dry_run=True)
    assert qmain._run_factor_check(args) == 0
    payload['report_files'] = {'csv': 'x.csv'}
    assert qmain._run_factor_check(args) == 0


class _CloseViolations:
    def __init__(self, height: int) -> None:
        self.height = height


def _patch_limit_deps(monkeypatch: pytest.MonkeyPatch, report: object) -> list[object]:
    monkeypatch.setattr(qmain, '_resolve_root', lambda args: Path('.'))
    monkeypatch.setattr('src.data.quality.limit_bounds.scan_limit_bounds',
                        lambda root, months, check_close: report)
    written: list[object] = []
    monkeypatch.setattr('src.data.quality.limit_bounds.write_report',
                        lambda rep, out: written.append(out) or {'csv': 'x.csv'})
    # 残差口径只报告，不参与退出码；这里钉住为空，避免读到真实 store。
    monkeypatch.setattr('src.data.quality.limit_residual.scan_missing_exdate_from_store',
                        lambda root, today: pl.DataFrame({'violation': []}))
    monkeypatch.setattr('src.data.quality.limit_residual.scan_corporate_action_trace_from_store',
                        lambda root: pl.DataFrame({'violation': []}))
    return written


def test_limit_check_exits_1_on_violations_and_writes(monkeypatch: pytest.MonkeyPatch,
                                                      tmp_path: Path) -> None:
    report = SimpleNamespace(total_violations=2, close_violations=_CloseViolations(1),
                             close_exempt=0, summary=lambda: 's',
                             residual_violations=pl.DataFrame({'violation': ['basis_empty']}))
    written = _patch_limit_deps(monkeypatch, report)
    args = argparse.Namespace(month=None, skip_close=False, dry_run=False,
                              output_dir=str(tmp_path), root=None)
    assert qmain._run_limit_check(args) == 1
    assert written == [str(tmp_path)]


def test_limit_check_clean_dry_run_returns_0(monkeypatch: pytest.MonkeyPatch,
                                             tmp_path: Path) -> None:
    report = SimpleNamespace(total_violations=0, close_violations=_CloseViolations(0),
                             close_exempt=0, summary=lambda: 's',
                             residual_violations=pl.DataFrame({'violation': []}))
    written = _patch_limit_deps(monkeypatch, report)
    args = argparse.Namespace(month='202401', skip_close=True, dry_run=True,
                              output_dir=str(tmp_path), root=None)
    assert qmain._run_limit_check(args) == 0
    assert written == []


def test_jump_scan_writes_only_when_not_dry_run(monkeypatch: pytest.MonkeyPatch,
                                               tmp_path: Path) -> None:
    unexplained = pl.DataFrame({'ts_code': ['600000.SH'],
                                'trade_date': [date(2024, 6, 3)],
                                'prev_close': [10.0], 'close': [16.0],
                                'pct_chg': [0.6]})
    report = SimpleNamespace(summary=lambda: 's', unexplained=unexplained)
    monkeypatch.setattr(qmain, '_resolve_root', lambda args: Path('.'))
    monkeypatch.setattr('src.data.quality.price_jumps.scan_price_jumps',
                        lambda root: report)
    written: list[object] = []
    monkeypatch.setattr('src.data.quality.price_jumps.write_report',
                        lambda rep, out, stamp: written.append(stamp) or {'csv': 'x.csv'})
    args = argparse.Namespace(dry_run=True, output_dir=str(tmp_path), root=None)
    assert qmain._run_jump_scan(args) == 0
    assert written == []
    args.dry_run = False
    assert qmain._run_jump_scan(args) == 0
    assert len(written) == 1


def test_l0_health_returns_0(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(qmain, '_resolve_root', lambda args: Path('.'))
    monkeypatch.setattr('src.data.quality.l0_health.run_l0_health',
                        lambda *a, **kw: SimpleNamespace(report_files={'md': 'r.md'}))
    args = argparse.Namespace(output_dir=str(tmp_path), docs_dir=str(tmp_path),
                              sample=5, skip_factor=True, root=None)
    assert qmain._run_l0_health(args) == 0


# --------------------------------------------------------------------------
# main 分发：子命令路由、未知子命令、ValueError → 退出码 2
# --------------------------------------------------------------------------

def test_main_dispatches_all_subcommands(monkeypatch: pytest.MonkeyPatch) -> None:
    called: list[str] = []
    expected = ['_run_check', '_run_baseline', '_run_anomalies', '_run_cross_check',
                '_run_factor_check', '_run_limit_check', '_run_jump_scan',
                '_run_l0_health']
    for name in expected:
        monkeypatch.setattr(qmain, name, lambda args, _n=name: called.append(_n) or 0)
    parser = qmain._build_parser()
    commands = {
        'check': [], 'baseline': ['--reason', 'r', '--confirm', 'REBASELINE'],
        'anomalies': [], 'cross-check': [], 'factor-check': [], 'limit-check': [],
        'jump-scan': [], 'l0-health': [],
    }
    for command, extra in commands.items():
        assert qmain.main([command, *extra]) == 0
    assert called == expected
    assert parser.parse_args(['check']).command == 'check'


def test_main_unknown_command_is_argparse_error() -> None:
    with pytest.raises(SystemExit) as excinfo:
        qmain.main(['not-a-command'])
    assert excinfo.value.code == 2


def test_main_value_error_returns_2(monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(args):
        raise ValueError('坏输入')

    monkeypatch.setattr(qmain, '_run_anomalies', boom)
    assert qmain.main(['anomalies']) == 2
