"""日更估值步终点取值的回归测试。

覆盖：
1. ``plan.latest`` 早于「最近交易日」时（次日补跑场景），传给底层
   ``collect_financials.py`` 的终点必须是 ``plan.latest``，不能由 ``--since auto``
   自行推算成今天（否则名录只到昨日，新鲜度守卫必然拒跑）；
2. 同日跑（``plan.latest`` == 本地估值末日）仍走 ``--since auto``，不改变原口径。
"""

import types
from datetime import date

import polars as pl

from tools import collect_financials as cf
from tools import daily_update as du


def _args() -> types.SimpleNamespace:
    return types.SimpleNamespace(skip_valuation=False, allow_remote=True)


def _write_valuation(store, day: date) -> None:
    path = store / 'meta' / 'financials' / 'valuation_daily.parquet'
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({'ts_code': ['600519.SH'], 'trade_date': [day]}).write_parquet(path)


def _capture_run(monkeypatch, exit_code: int = 0) -> dict:
    captured: dict = {}

    def fake_run(cmd, label, timeout=0):
        captured['cmd'] = list(cmd)
        captured['timeout'] = timeout
        return exit_code

    monkeypatch.setattr(du, '_run_module', fake_run)
    return captured


def test_valuation_passes_plan_latest_as_until(tmp_path, monkeypatch):
    """次日补跑：目标日早于最近交易日时，终点透传 plan.latest。"""
    _write_valuation(tmp_path, date(2026, 11, 26))
    captured = _capture_run(monkeypatch)
    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 11, 26))

    ok, line = du._run_valuation(plan, _args())

    cmd = captured['cmd']
    assert cmd[cmd.index('--since') + 1] == 'auto'
    assert cmd[cmd.index('--until') + 1] == '2026-11-26'
    assert 'collect_financials.py' in ' '.join(cmd)
    assert ok is True, line


def test_valuation_same_day_keeps_auto_semantics(tmp_path, monkeypatch):
    """同日跑：目标日 == 本地末日，auto 起点推进 1 天，终点仍是目标日。"""
    _write_valuation(tmp_path, date(2026, 11, 26))
    captured = _capture_run(monkeypatch)
    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 11, 26))

    ok, _ = du._run_valuation(plan, _args())

    assert captured['cmd'][captured['cmd'].index('--until') + 1] == '2026-11-26'
    assert ok is True


def test_auto_range_honours_until_override(tmp_path):
    """auto_range 显式终点优先于「最近交易日」。"""
    _write_valuation(tmp_path, date(2026, 11, 25))
    since, until = cf.auto_range(tmp_path, date(2026, 11, 29),
                                 until_override=date(2026, 11, 26))
    assert (since, until) == (date(2026, 11, 26), date(2026, 11, 26))
