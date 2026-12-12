"""自动化接线测试：月频推导、日历超集守卫、信用债探测、入口自检。"""

from datetime import date
from types import SimpleNamespace

import polars as pl

import tools.daily_update as du
from src.data.quality.dataset_cadence import CADENCE
from tools.build_trading_calendar import _future_after, _superset_gap
from tools.pull_index_weight import _default_end_month


def test_end_month_defaults_to_previous_month():
    assert _default_end_month(date(2026, 11, 29)) == '202610'
    assert _default_end_month(date(2026, 1, 15)) == '202512'


def test_calendar_superset_gap_rejects_retro_removal():
    old = [date(2026, 11, 27), date(2026, 11, 30)]
    assert _superset_gap(old, old + [date(2026, 12, 1)]) == []
    assert _superset_gap(old, [date(2026, 11, 30)]) == [date(2026, 11, 27)]


def test_calendar_guard_allows_historical_segment_to_roll_off():
    # 边界前移后，已经过去的日期不再属于「未来日历」，允许从文件中移除
    dates = [date(2026, 11, 23), date(2026, 11, 30), date(2026, 12, 1)]
    assert _future_after(dates, date(2026, 11, 27)) == [date(2026, 11, 30),
                                                        date(2026, 12, 1)]
    old_future = _future_after(dates, date(2026, 11, 27))
    assert _superset_gap(old_future, [date(2026, 11, 30), date(2026, 12, 1)]) == []


def test_new_cadence_steps_registered_and_gated():
    keys = {key for key, _, _ in du.STEP_PLAN}
    assert {'index_weight_monthly', 'calendar_monthly', 'st_raw_weekly',
            'credit_curve_weekly', 'session_ledger_monthly',
            'cn_bond_weekly', 'treasury_10y_weekly'} <= keys
    assert CADENCE['session_ledger'].gate == 'iso_month'
    for key in ('cn_bond_index', 'cn_treasury_yield_curve', 'cn_treasury_yield_10y'):
        assert CADENCE[key].gate == 'iso_week'
    assert not [k for k, e in CADENCE.items() if e.gate == 'manual']
    assert CADENCE['index_weight_monthly'].gate == 'iso_month'
    assert CADENCE['trading_calendar'].gate == 'iso_month'
    assert CADENCE['st_namechange_intervals_tushare'].gate == 'iso_week'


def test_credit_probe_treats_empty_as_ok(tmp_path, monkeypatch):
    plan = SimpleNamespace(root=tmp_path, latest=date(2026, 11, 27), expected=set())
    monkeypatch.setattr(du, '_run_module', lambda *a, **k: 3)
    ok, detail = du._step_credit_probe(plan)
    assert ok and 'EMPTY' in detail
    state = tmp_path / 'meta' / 'registry' / 'weekly_steps.json'
    assert '2026-W48' in state.read_text(encoding='utf-8')


def _make_cn_bond_staging(repo_root):
    staging = repo_root / '_staging' / 'multi_asset_tier2_20261110' / 'cbond'
    staging.mkdir(parents=True)
    pl.DataFrame({'date': [date(2026, 11, 26), date(2026, 11, 27)],
                  'value': [1.0, 2.0]}).write_parquet(staging / 'index_国债总指数.parquet')
    # 曲线年文件的日期列是中文「日期」，旧实现按 date 读会静默取空
    pl.DataFrame({'日期': ['2026-11-20'], '10年': [1.5]}).write_parquet(
        staging / 'yield_curve_2026.parquet')
    return staging


def test_cn_bond_since_reads_both_date_columns(tmp_path):
    _make_cn_bond_staging(tmp_path)
    assert du._cn_bond_since(tmp_path) == '2026-11-28'


def test_cn_bond_commands_use_repo_staging_not_store_root(tmp_path, monkeypatch):
    repo = tmp_path / 'repo'
    _make_cn_bond_staging(repo)
    store = tmp_path / 'store'  # store 根下没有 _staging，旧实现 here 会取到空 since
    store.mkdir()
    monkeypatch.setattr(du, 'ROOT', repo)
    fetch, build = du._cn_bond_commands(SimpleNamespace(root=store))
    assert fetch[fetch.index('--since') + 1] == '2026-11-28'
    assert fetch[1].endswith('fetch_cn_bond_data.py')
    assert build[-1] == '--apply'


def test_cn_bond_weekly_step_passes_since_to_fetch(tmp_path, monkeypatch):
    repo = tmp_path / 'repo'
    _make_cn_bond_staging(repo)
    monkeypatch.setattr(du, 'ROOT', repo)
    recorded: list[list[str]] = []
    monkeypatch.setattr(du, '_run_module',
                        lambda cmd, label, **k: recorded.append(cmd) or 0)
    plan = SimpleNamespace(root=tmp_path / 'store', latest=date(2026, 12, 7),
                           expected=set())
    ok, _ = du._step_periodic_probe(plan, 'cn_bond_weekly', '中债指数/国债曲线',
                                    du._cn_bond_commands(plan), 'weekly')
    assert ok
    assert recorded[0][recorded[0].index('--since') + 1] == '2026-11-28'
    assert recorded[-1][-1] == '--apply'


def test_entrypoint_check_flags_missing_script():
    issues = du._check_entrypoint('python tools/not_exist_anywhere.py --apply')
    assert len(issues) == 1 and '脚本不存在' in issues[0]


def test_entrypoint_scripts_parses_pipeline_command():
    assert du._entrypoint_scripts(
        'python tools/a.py --x && python tools/b.py --y') == ['tools/a.py', 'tools/b.py']


def test_help_probe_reports_nonzero_exit_and_accepts_help(tmp_path):
    bad = tmp_path / 'bad_entry.py'
    bad.write_text('import sys\nsys.exit(2)\n', encoding='utf-8')
    issue = du._help_probe(bad, 'bad_entry.py')
    assert issue and '退出码 2' in issue
    good = tmp_path / 'ok_entry.py'
    good.write_text('print("usage: ok")\n', encoding='utf-8')
    assert du._help_probe(good, 'ok_entry.py') is None


def test_entrypoint_issues_probes_each_script_once(monkeypatch):
    """同一脚本被多个数据集登记时只跑一次 `--help`（历史耗时主因是重复探测）。"""
    probed: list[str] = []

    def _fake_probe(path, token, timeout=30):
        probed.append(token)
        return None

    monkeypatch.setattr(du, '_help_probe', _fake_probe)
    fake = {
        'a': SimpleNamespace(entrypoint='python tools/backup_root.py --x'),
        'b': SimpleNamespace(entrypoint='python tools/backup_root.py --y'),
    }
    monkeypatch.setattr('src.data.quality.dataset_cadence.CADENCE', fake)
    assert du._entrypoint_issues() == []
    assert probed == ['tools/backup_root.py']


def test_entrypoint_issues_reports_probe_failure_per_key(monkeypatch):
    monkeypatch.setattr(du, '_help_probe',
                        lambda path, token, timeout=30: f'--help 退出码 2（{token}）')
    fake = {
        'a': SimpleNamespace(entrypoint='python tools/backup_root.py'),
        'b': SimpleNamespace(entrypoint='python tools/backup_root.py --real'),
        'c': SimpleNamespace(entrypoint='python tools/not_exist_anywhere.py'),
    }
    monkeypatch.setattr('src.data.quality.dataset_cadence.CADENCE', fake)
    assert du._entrypoint_issues() == [
        'a: --help 退出码 2（tools/backup_root.py）',
        'b: --help 退出码 2（tools/backup_root.py）',
        'c: 脚本不存在 tools/not_exist_anywhere.py',
    ]


def test_registered_entrypoints_are_executable():
    assert du._entrypoint_issues() == []
