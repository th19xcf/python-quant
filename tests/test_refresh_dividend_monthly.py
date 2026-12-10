"""分红月度全量入口的独立写入放行回归。

链上（``ops_daily_chain``）直接拉起时没有调度令牌，``write_dataset`` 会按设计
拒绝写入 ``stock_dividend``；入口必须把 ``--allow-standalone`` 转成环境变量，
才能让子进程与进程内两条写路径都走显式放行通道。
"""

import os
from datetime import date
from pathlib import Path

from tools import ops_daily_chain as oc
from tools import refresh_dividend_monthly as rdm


def test_enable_standalone_sets_env(monkeypatch):
    monkeypatch.delenv('QUANT_ALLOW_STANDALONE', raising=False)
    monkeypatch.delenv('QUANT_STANDALONE_REASON', raising=False)

    rdm._enable_standalone('ops_daily_chain 月频分红刷新')

    assert os.environ['QUANT_ALLOW_STANDALONE'] == '1'
    assert os.environ['QUANT_STANDALONE_REASON'] == 'ops_daily_chain 月频分红刷新'


def test_record_chain_recovery_forwards_dividend_success(monkeypatch):
    """standalone 成功后把 dividend 步骤结果回填当日链条台账。"""
    captured: dict = {}

    def fake(day, step_key, **kwargs):
        captured['args'] = (day, step_key, kwargs)
        return True

    monkeypatch.setattr(oc, 'record_step_recovery', fake)

    assert rdm._record_chain_recovery(date(2026, 12, 10), '补跑', Path('work/x'))

    day, step_key, kwargs = captured['args']
    assert (day, step_key) == (date(2026, 12, 10), 'dividend')
    assert kwargs['rc'] == 0
    assert kwargs['reason'] == '补跑'
    assert kwargs['work_dir'] == str(Path('work/x'))
