"""单入口行情末日断言与基金/因子刷新步骤的回归测试。

覆盖：
1. 行情末日 != 最近交易日时 build 步判失败，并使退出码为 1（负向用例）；
2. 末日相等时通过（证明断言不是恒真）；
3. 基金行情 / 复权因子在已最新时跳过、在源仍落后时判失败；
4. 新增两步位于构建之后、洁净集之前，备份与门禁仍是末尾两步。
"""

import ast
import inspect
import json
import os
import re
import struct
import subprocess
import sys
import textwrap
import threading
import time
import types
from contextlib import contextmanager
from datetime import date, datetime, timedelta
from pathlib import Path

import polars as pl
import pytest

import src.data.local_store.fund_factors as fund_module
from src.data.local_store.build import build_frame
from tools import daily_update as du
from tools.daily_update import LocalFactorStore, LocalQuoteStore


@pytest.fixture(autouse=True)
def _pin_sidecar_mode(monkeypatch):
    """钉住逐件侧车写入模式：本文件的 build/manifest 用例按 sidecar 语义断言。

    根 `.env` 若设 ``QUANT_QUOTES_SIDECAR_MODE=ledger``，``_build_targets``
    不再登记 ``*.manifest.json`` 侧车、``_step_manifest`` 也不回写侧车，
    相关用例会以「断言集合不匹配」「台账与逐件侧车双双缺失」变红——
    那是环境差异而非逻辑失败（12-30 0c93269e 已给
    test_daily_manifest_parallel 钉模式，本文件当时漏钉）。
    需要 ledger 态的用例在自身用例体内 ``monkeypatch.setenv`` 覆盖即可。
    """
    monkeypatch.setenv('QUANT_QUOTES_SIDECAR_MODE', 'sidecar')


def test_step_basic_rc_nonzero_after_check_is_not_failure(monkeypatch):
    """名录检查已落今日检查记录时，随后的新鲜度收口守卫 rc=1 不得判本步失败。

    负向对照：检查记录未推进（last_checked_at 仍是昨天）时必须仍判失败并报
    「检查日期未推进」——证明断言不是恒真。
    """
    plan = types.SimpleNamespace(root=Path('.'))
    args = types.SimpleNamespace(skip_basic_refresh=False, basic_refresh_days=1)
    monkeypatch.setattr(du, '_basic_due', lambda root, days: {
        'fund': ('meta/fund_basic.parquet', 'meta/fund_basic.manifest.json')})
    monkeypatch.setattr(du, '_run_module', lambda cmd, label, timeout=None: 1)
    monkeypatch.setattr(du, '_check_fund_limit_universe',
                        lambda root: (True, 'fund_limit=一致'))

    monkeypatch.setattr(du, '_basic_check_record', lambda root, rels: {
        'last_checked_at': date.today().isoformat(), 'changed': False})
    ok, detail = du._step_basic(plan, args)
    assert ok is True
    assert '检查日期未推进' not in detail
    assert 'fund=无变更' in detail and 'rc=1' in detail

    monkeypatch.setattr(du, '_basic_check_record', lambda root, rels: {
        'last_checked_at': '2026-12-22T17:05:52', 'changed': True})
    ok2, detail2 = du._step_basic(plan, args)
    assert ok2 is False
    assert '检查日期未推进' in detail2


def _write_day(tdx, market: str, code: str, records) -> None:
    """合成通达信 ``.day``：day/open/high/low/close/volume/amount，价格 ×100。"""
    path = tdx / market / 'lday' / f'{market}{code}.day'
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, 'wb') as f:
        for day, open_, high, low, close, volume, amount in records:
            f.write(struct.pack(
                '<IIIIIfII', int(day), int(open_ * 100), int(high * 100),
                int(low * 100), int(close * 100), float(amount), int(volume * 100), 0))


def _records(count: int, start: date = date(2024, 1, 2), amount: float = 1000.0):
    rows = []
    for i in range(count):
        day = start.replace(day=start.day + i)
        close = 10.0 + i * 0.5
        rows.append((day.strftime('%Y%m%d'), close, close + 0.5,
                     close - 0.5, close, 100.0 + i, amount))
    return rows


def _write_daily_index(root, rows: list[tuple[str, str, date]]) -> None:
    path = root / 'meta' / 'daily_index.parquet'
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        'ts_code': [row[0] for row in rows],
        'data_type': [row[1] for row in rows],
        # 真实 meta/daily_index.parquet 含 market（_META_SCHEMA 的第三列），
        # build_stale_status 会读它；fixture 按 ts_code 后缀补齐，保持同构。
        'market': [row[0].rsplit('.', 1)[-1].lower() for row in rows],
        'rows': [10] * len(rows),
        'start': [date(2026, 11, 1)] * len(rows),
        'end': [row[2] for row in rows],
    }).write_parquet(path)


def _write_factor(root, name: str, codes: list[str], trade_day: date) -> None:
    path = root / 'factors' / name
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        'ts_code': codes,
        'trade_date': [trade_day] * len(codes),
        'qfq_factor': [1.0] * len(codes),
        'hfq_factor': [1.0] * len(codes),
    }).write_parquet(path)


def _build_args(**overrides) -> types.SimpleNamespace:
    base = {'start': None, 'end': None, 'skip_fund_refresh': False,
            'skip_factor_refresh': False}
    base.update(overrides)
    return types.SimpleNamespace(**base)


def test_daily_index_end_lag_on_critical_step_fails_with_nonzero_rc(tmp_path, monkeypatch):
    """critical 步源端未发布：采集已执行（--tdx-download）时仍记 failed，退出码非 0。"""
    _write_daily_index(tmp_path, [('600000.SH', 'stock', date(2026, 11, 13))])
    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 11, 16),
                                 codes=None, range_label='2026-11-13~2026-11-16',
                                 expected=set(), plan_quote=set())
    args = _build_args(tdx_download=True)
    monkeypatch.setattr(du, '_run_build', lambda **kwargs: 0)
    monkeypatch.setattr(du, '_recent_completed_trade_day', lambda root: date(2026, 11, 16))
    monkeypatch.setattr(du, 'DAILY_LOG', tmp_path / 'daily.log')

    ok, detail = du._step_build(plan, args)
    assert ok is False
    assert '2026-11-13' in detail and '2026-11-16' in detail

    outcomes = du._run_steps([
        ('build', '本地行情构建 + 末日断言', True, lambda: du._step_build(plan, args)),
    ])
    assert outcomes[0].category == 'source_lag'
    assert outcomes[0].status == 'failed'
    assert du._print_run_summary(plan, outcomes, {}, 0.0) == 1


def test_build_end_lag_without_download_degrades_to_warning(tmp_path, monkeypatch):
    """未带 --tdx-download（采集步跳过）时末日落后只告警，明细给出补采命令。"""
    _write_daily_index(tmp_path, [('600000.SH', 'stock', date(2026, 11, 13))])
    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 11, 16),
                                 codes=None, range_label='x',
                                 expected=set(), plan_quote=set())
    args = _build_args()  # tdx_download 缺省 False：采集按「未允许联网」跳过
    monkeypatch.setattr(du, '_run_build', lambda **kwargs: 0)
    monkeypatch.setattr(du, '_recent_completed_trade_day', lambda root: date(2026, 11, 16))
    monkeypatch.setattr(du, 'DAILY_LOG', tmp_path / 'daily.log')

    ok, detail = du._step_build(plan, args)
    assert ok is True
    assert detail.startswith(du.WARNING_TAG)
    assert '因未允许联网跳过采集' in detail and '--tdx-download' in detail

    outcomes = du._run_steps([
        ('build', '本地行情构建 + 末日断言', True, lambda: du._step_build(plan, args)),
    ])
    assert outcomes[0].status == 'warning'
    assert du._print_run_summary(plan, outcomes, {}, 0.0) == 0


def test_source_lag_on_noncritical_downstream_stays_warning_and_rc_zero(tmp_path):
    """非 critical 下游基于 T-1 行情失败仍记 warning，不改变退出码。"""
    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 11, 16),
                                 codes=None, range_label='x',
                                 expected=set(), plan_quote=set())
    outcomes = [du._StepOutcome('breadth', '市场广度', False, False,
                                '源端当日数据滞后：本次基于 T-1 行情计算', 0.5,
                                'source_lag')]
    assert outcomes[0].status == 'warning'
    assert du._print_run_summary(plan, outcomes, {}, 0.0) == 0


def test_noncritical_warning_step_keeps_rc_zero(tmp_path):
    """普通非 critical 告警步（WARNING_STEP_KEYS）仍为 warning，退出码 0。"""
    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 11, 16),
                                 codes=None, range_label='x',
                                 expected=set(), plan_quote=set())
    outcomes = du._run_steps([
        ('todo_scan', '待办扫描', False, lambda: (False, '疑似 A 类待办 1 条')),
    ])
    assert outcomes[0].status == 'warning'
    assert du._print_run_summary(plan, outcomes, {}, 0.0) == 0


def test_build_subprocess_failure_stays_fatal(tmp_path, monkeypatch):
    """子进程 rc≠0 是真构建故障：仍致命，退出码为 1。"""
    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 11, 16),
                                 codes=None, range_label='x',
                                 expected=set(), plan_quote=set())
    monkeypatch.setattr(du, 'DAILY_LOG', tmp_path / 'daily.log')

    outcomes = du._run_steps([
        ('build', '本地行情构建 + 末日断言', True, lambda: (False, 'rc=3')),
    ])
    assert outcomes[0].category == ''
    assert outcomes[0].status == 'failed'
    assert du._print_run_summary(plan, outcomes, {}, 0.0) == 1


def test_source_lag_and_build_failure_together_keep_exit_code(tmp_path, monkeypatch):
    """同一轮既有源端滞后又有真故障：两步都是 critical，均记 failed，rc=1。"""
    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 11, 16),
                                 codes=None, range_label='x',
                                 expected=set(), plan_quote=set())
    monkeypatch.setattr(du, 'DAILY_LOG', tmp_path / 'daily.log')

    outcomes = du._run_steps([
        ('build', '本地行情构建 + 末日断言', True,
         lambda: (False, 'daily_index 末日 2026-11-13 != 最近交易日 2026-11-16')),
        ('fund_quote', '基金行情刷新', True,
         lambda: (False, '末日 2026-11-13→2026-11-13 | 目标 2026-11-16 '
                         '| 落后 3 只 | rc=3')),
    ])
    assert [item.category for item in outcomes] == ['source_lag', '']
    assert [item.status for item in outcomes] == ['failed', 'failed']
    assert du._print_run_summary(plan, outcomes, {}, 0.0) == 1


def test_source_lag_downstream_steps_are_amber(tmp_path, monkeypatch):
    """critical 上游滞后记 failed；读旧行情的非 critical 下游仍 amber 并注明 T-1。"""
    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 11, 16),
                                 codes=None, range_label='x',
                                 expected=set(), plan_quote=set())
    state: dict = {}
    monkeypatch.setattr(du, 'DAILY_LOG', tmp_path / 'daily.log')

    outcomes = du._run_steps([
        ('build', '本地行情构建 + 末日断言', True,
         lambda: (False, '通达信数据未落地：lday 末根 缺失 < 目标交易日 2026-11-16')),
        ('valuation', '全市场估值增量', False, lambda: (False, '远程源端为空')),
        ('factor_panel', '因子面板增量', False, lambda: (False, '目标日无行情截面')),
    ], state)
    assert [item.status for item in outcomes] == ['failed', 'warning', 'warning']
    assert all('本次基于 T-1 行情计算' in item.detail for item in outcomes[1:])
    assert len(state['source_lag']) == 3
    assert not state.get('failed_noncritical')
    assert du._print_run_summary(plan, outcomes, state, 0.0) == 1


def test_source_lag_reason_recognizes_only_source_lag():
    """分类器只认「末日落后目标」，rc≠0 与表缺失仍按真故障。"""
    lag = '末日 2026-12-07→2026-12-07 | 目标 2026-12-08 | 落后 2,651 只 | rc=0'
    assert du._source_lag_reason('fund_quote', lag)
    assert du._source_lag_reason('fund_quote', lag.replace('rc=0', 'rc=2')) is None
    assert du._source_lag_reason('build', 'rc=3') is None
    assert du._source_lag_reason(
        'build', '通达信数据未落地：lday 末根 缺失 < 目标交易日 2026-12-08')


def test_daily_index_end_match_passes_build_step(tmp_path, monkeypatch):
    _write_daily_index(tmp_path, [('600000.SH', 'stock', date(2026, 11, 16))])
    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 11, 16),
                                 codes=None, range_label='2026-11-16~2026-11-16',
                                 expected=set(), plan_quote=set())
    monkeypatch.setattr(du, '_run_build', lambda **kwargs: 0)
    monkeypatch.setattr(du, '_recent_completed_trade_day', lambda root: date(2026, 11, 16))

    ok, detail = du._step_build(plan, _build_args())
    assert ok is True
    assert '=' in detail


def test_build_targets_registers_expected_and_keeps_plan_frozen(tmp_path):
    """预期集合取构建同一判定：同日末行修订要登记，且冻结计划上可原地更新。"""
    tdx = tmp_path / 'tdx'
    _write_day(tdx, 'sh', '600000', _records(3))
    root = tmp_path / 'data' / 'local_store'
    store = du.LocalQuoteStore(root)
    factor_store = du.LocalFactorStore(root)
    store.write_daily('stock', '600000.SH',
                      build_frame('stock', '600000.SH', tdx / 'sh' / 'lday' / 'sh600000.day',
                                  factor_store), full=True)
    store.flush_meta()
    plan = du._Plan(
        root=root, config=types.SimpleNamespace(
            data=types.SimpleNamespace(tdx_data_path=str(tdx))),
        store=store, factor_store=factor_store, data_types=['stock'], codes=None,
        latest=date(2024, 1, 4), coverage={}, gaps=[], skipped=[], inputs={},
        expected=set(), plan_quote=set(), range_label='', marker_ts=0.0)

    assert du._build_targets(plan) == set()

    _write_day(tdx, 'sh', '600000', _records(3, amount=9999.0))
    got = du._build_targets(plan)
    assert got == {'quotes/stock/sh/600000.SH.parquet',
                   'quotes/stock/sh/600000.SH.manifest.json'}
    plan.expected.update(got)
    plan.plan_quote.update(got)
    assert got <= plan.expected and got <= plan.plan_quote


def test_fund_quote_step_skips_when_up_to_date(tmp_path, monkeypatch):
    _write_daily_index(tmp_path, [('510300.SH', 'fund', date(2026, 11, 16))])
    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 11, 16))

    def _boom(*args, **kwargs):
        raise AssertionError('末日已最新时不应重算')

    monkeypatch.setattr(du, '_run_module', _boom)
    ok, detail = du._step_fund_quotes(plan, _build_args())
    assert ok is True
    assert '跳过' in detail


def test_fund_quote_step_fails_when_source_still_behind(tmp_path, monkeypatch):
    """源端仍停在 11-13 时不能绿：跑完仍是旧末日即判失败并登记白名单。"""
    _write_daily_index(tmp_path, [('510300.SH', 'fund', date(2026, 11, 13))])
    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 11, 16),
                                 store=du.LocalQuoteStore(tmp_path),
                                 expected=set(), plan_quote=set())
    monkeypatch.setattr(du, '_run_module', lambda cmd, label, **kwargs: 0)

    ok, detail = du._step_fund_quotes(plan, _build_args())
    assert ok is False
    assert '11-13' in detail
    assert any(rel.startswith('quotes/fund/') for rel in plan.expected)


def test_factor_step_skips_when_aligned(tmp_path):
    _write_daily_index(tmp_path, [
        ('600000.SH', 'stock', date(2026, 11, 16)),
        ('510300.SH', 'fund', date(2026, 11, 16)),
    ])
    _write_factor(tmp_path, 'stock_adj_factor.parquet', ['600000.SH'], date(2026, 11, 16))
    _write_factor(tmp_path, 'fund_adj_factor.parquet', ['510300.SH'], date(2026, 11, 16))
    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 11, 16),
                                 store=None, factor_store=None)

    ok, detail = du._step_factors(plan, _build_args())
    assert ok is True
    assert '跳过' in detail


def test_step_plan_keeps_hard_order_and_new_steps():
    keys = [key for key, _, _ in du.STEP_PLAN]
    # 2026-11-22：新增 futures / dividend_monthly / breadth_ma / state_vector / macro /
    # st_daily / limit_daily 与收尾只读闸门 dataset_health；2026-11-24 新增 events 与
    # margin（两融明细，T+1）；2026-11-25 新增 suspension（停复牌日表），共 33 步
    # 2026-11-29 起陆续接入周/月频步骤，2026-11-30 新增 data_snapshot
    # （docs 机读快照，每交易日一次）与 dataset_admission（入库准入检查，
    # DP-04/DP-38，非致命；2026-12-14 切 strict 升致命、缺项阻断门禁），2026-12-05 新增 ledger_gate（账本缺口门禁，非致命）
    # 与 factor_cover（因子覆盖清单对齐，非致命）；2026-12-06 新增 todo_scan
    # （跨文档待办增量扫描，非致命）与 calendar_coverage（交易日历剩余覆盖告警，
    # 非致命）；2026-12-06 新增 backup_consistency（两仓一致性对账，非致命）；
    # 2026-12-07 新增 exchange_holiday_probe（交易所年度休市公告探测，周频非致命，
    # 追加在 calendar_coverage 之后）；2026-12-08 新增 extended_contracts
    # （外部依赖数据契约只读巡检，非致命）与 industry_pit_monthly
    # （申万行业 PIT 月频重建，非致命）；2026-12-14 新增 verdict_gate
    # （verdict 统一 schema + RD-11 判据，非致命）；2026-12-16 新增 etf_share
    # （ETF 份额日更，需 --allow-remote，未放行跳过，非致命），共 60 步
    # （2026-12-17 新增 datamap：数据地图 / 文件地图刷新，只写 docs/，非致命）。
    # 2026-12-17 新增 d7_history（D7 历史一致性检查，--strict，致命）。
    # 2026-12-18 新增 fundflow_valuation（指数估值 / 个股资金流 / 北向三表日更，
    # 需 --allow-remote，未放行跳过，非致命）：共 62 步。
    # 2026-12-19 新增 token_flush（口径见 tools/daily_update.py 注释）与
    # table_invariants（表级硬不变量守卫，fail 即致命）：共 64 步。
    # 2026-12-19 新增 quality_gate（L0 体检 + 行情 15 条规则，非致命）与
    # live_reconcile（L8 对账状态，非致命）：共 66 步。
    # 2026-12-20 新增 mirror_sync（数据镜像同步与两仓对账，镜像落后当场补齐，非致命）：
    # 共 67 步。
    # 2026-12-22 合法新增 double_run（双跑门禁：核心派生表隔离重算逐行比对）与
    # reconcile（数值对账：表 vs manifest/上游覆盖索引）：共 69 步。两步都是
    # critical——「跑完不报错」不算绿，数值对不上必须非零退出。
    # 2026-12-22 新增 ui_rank_snapshot（排行榜冷启动快照，只写 work/cache，
    # 非致命）：共 70 步。
    # 2026-12-24 新增 backup_gate_artifacts（gate 之后补备 artifacts/data_gate，
    # 非致命）：共 71 步。
    # 2026-12-28 新增 market_probe（当日行情探针：日历判休市但市场其实开市这类静默
    # 漏跑，只读 1 根指数 bar 交叉判定，非致命）：共 72 步。
    assert len(keys) == 72
    assert len(keys) == len(set(keys))
    # 派生校验：辅助键集不得残留计划里已删除的陈旧键。
    assert set(du.SOURCE_LAG_STEP_KEYS) <= set(keys)
    assert set(du.WARNING_STEP_KEYS) <= set(keys)
    assert keys[0] == 'token_flush'
    assert keys.index('token_flush') < keys.index('code_table')
    # flush 失败只告警（critical=False），不得升级为致命阻断日更。
    assert not {key: critical for key, _, critical in du.STEP_PLAN}['token_flush']
    # 2026-12-28：当日行情探针排在行情采集（fill）之前，且非致命、只走告警通道；
    # 位置理由：休市日只看维护档，探针必须在「今天到底开不开市」被消费前给出结论。
    assert keys.index('industry') < keys.index('market_probe') < keys.index('fill')
    assert not {key: critical for key, _, critical in du.STEP_PLAN}['market_probe']
    assert 'market_probe' in du.WARNING_STEP_KEYS
    assert keys.index('freshness') < keys.index('data_snapshot') < keys.index('version')
    # 排行榜快照必须在 version 之后：失效判据含 meta/data_version.json 与
    # daily_index / stock_basic / valuation_daily 的 size+mtime，生成在 version
    # 之前会让签名与落盘版本错位，页面首次加载又得重建一次；只写 work/cache，
    # 不写 data/，故非致命且不受「备份在数据写入之后」约束。
    assert keys.index('version') < keys.index('ui_rank_snapshot') < keys.index('backup_consistency')
    assert not {key: critical for key, _, critical in du.STEP_PLAN}['ui_rank_snapshot']
    assert keys.index('freshness') < keys.index('d7_history') < keys.index('dataset_admission')
    assert {key: critical for key, _, critical in du.STEP_PLAN}['d7_history']
    assert keys.index('dataset_admission') < keys.index('extended_contracts')
    assert not {key: critical for key, _, critical in du.STEP_PLAN}['extended_contracts']
    assert keys.index('industry_pit_monthly') < keys.index('index_weight_monthly')
    assert not {key: critical for key, _, critical in du.STEP_PLAN}['industry_pit_monthly']
    assert not {key: critical for key, _, critical in du.STEP_PLAN}['data_snapshot']
    assert not {key: critical for key, _, critical in du.STEP_PLAN}['datamap']
    # 2026-12-22：suspension 前移到 limit_daily 之前——涨跌停的「复牌首日重估」判据
    # 直接读 meta/suspension/suspension_daily.parquet；排在后面会让当日涨跌停基于
    # 上一版停牌表算，双跑门禁逐行比对必然对不上。
    assert keys.index('st_daily') < keys.index('suspension') < keys.index('limit_daily')
    assert keys.index('pool') < keys.index('manifest')
    assert not {key: critical for key, _, critical in du.STEP_PLAN}['suspension']
    # fundflow_valuation 与 etf_share 同为按交易日增量补采，须排在全部行情/因子写入之后、
    # manifest 之前；未放行 --allow-remote 时只跳过自身，不得升级为致命。
    assert keys.index('etf_share') < keys.index('fundflow_valuation') < keys.index('manifest')
    assert keys.index('fundflow_valuation') < keys.index('manifest')
    assert not {key: critical for key, _, critical in du.STEP_PLAN}['fundflow_valuation']
    assert keys[-16:] == ['ui_rank_snapshot', 'backup_consistency', 'dataset_health',
                          'backup', 'mirror_sync',
                          'gate', 'backup_gate_artifacts', 'live_reconcile',
                          'verdict_gate', 'table_invariants',
                          'double_run', 'reconcile', 'ledger_gate', 'todo_scan',
                          'calendar_coverage', 'exchange_holiday_probe']
    # 门禁产物补备必须紧跟 gate（gate 之后才写当日报告），且不改变门禁退出码：
    # gate 本身仍是致命步，补备步非致命、走 warning 通道。
    assert keys.index('gate') < keys.index('backup_gate_artifacts')
    assert keys.index('backup_gate_artifacts') < keys.index('live_reconcile')
    assert not {key: critical for key, _, critical in du.STEP_PLAN}['backup_gate_artifacts']
    assert 'backup_gate_artifacts' in du.WARNING_STEP_KEYS
    assert {key: critical for key, _, critical in du.STEP_PLAN}['gate']
    # 质量闸门只读 data/，须在行情与复权因子入库之后、下游派生之前；2026-12-19 起
    # 按规则既有 severity 分级：error 级违规默认拦截，故本步升为致命步。
    assert keys.index('factor_cover') < keys.index('quality_gate') < keys.index('dividend_monthly')
    assert {key: critical for key, _, critical in du.STEP_PLAN}['quality_gate']
    assert 'quality_gate' not in du.WARNING_STEP_KEYS
    # L8 对账状态在门禁之后、verdict 统一门禁之前，非致命（只告警不改退出码）。
    assert keys.index('gate') < keys.index('live_reconcile') < keys.index('verdict_gate')
    assert not {key: critical for key, _, critical in du.STEP_PLAN}['live_reconcile']
    # 表级不变量任一 fail 必须阻断收尾，故为致命步，且排在只读收尾闸门段内。
    assert {key: critical for key, _, critical in du.STEP_PLAN}['table_invariants']
    assert keys.index('verdict_gate') < keys.index('table_invariants') < keys.index('ledger_gate')
    # 两道数值门禁（2026-12-22）必须是 critical 且排在只读收尾闸门段：
    # 双跑重算是只读操作、对账只读 manifest 与覆盖索引，都不得写 data/，
    # 故只能落在备份之后；任一表不一致即非零退出，不进警告白名单。
    critical_map = {key: critical for key, _, critical in du.STEP_PLAN}
    assert critical_map['double_run'] and critical_map['reconcile']
    assert 'double_run' not in du.WARNING_STEP_KEYS
    assert 'reconcile' not in du.WARNING_STEP_KEYS
    assert keys.index('table_invariants') < keys.index('double_run') < keys.index('reconcile')
    assert keys.index('reconcile') < keys.index('ledger_gate')
    # dataset_health 重写 artifacts/**，必须在不可重建资产备份与门禁校验之前。
    assert keys.index('backup_consistency') < keys.index('dataset_health')
    assert keys.index('dataset_health') < keys.index('backup') < keys.index('gate')
    # 镜像同步夹在备份与门禁之间：只写备份仓（copy2 镜像），不写 data/，非致命告警。
    assert keys.index('backup') < keys.index('mirror_sync') < keys.index('gate')
    assert not {key: critical for key, _, critical in du.STEP_PLAN}['mirror_sync']
    assert not {key: critical for key, _, critical in du.STEP_PLAN}['exchange_holiday_probe']
    assert not {key: critical for key, _, critical in du.STEP_PLAN}['ledger_gate']
    assert not {key: critical for key, _, critical in du.STEP_PLAN}['backup_consistency']
    assert not {key: critical for key, _, critical in du.STEP_PLAN}['todo_scan']
    assert not {key: critical for key, _, critical in du.STEP_PLAN}['calendar_coverage']
    assert not {key: critical for key, _, critical in du.STEP_PLAN}['verdict_gate']
    assert keys.index('build') < keys.index('fund_quote') < keys.index('factor')
    assert keys.index('factor') < keys.index('factor_cover') < keys.index('dividend_monthly')
    assert not {key: critical for key, _, critical in du.STEP_PLAN}['factor_cover']
    assert keys.index('dividend') < keys.index('events') < keys.index('sw_index') < keys.index('clean_set')
    assert keys.index('valuation') < keys.index('margin') < keys.index('index_valuation')
    assert not {key: critical for key, _, critical in du.STEP_PLAN}['events']
    assert not {key: critical for key, _, critical in du.STEP_PLAN}['margin']
    assert keys.index('factor_panel') < keys.index('b_topn_picks') < keys.index('manifest')
    assert not {key: critical for key, _, critical in du.STEP_PLAN}['sw_index']
    assert not {key: critical for key, _, critical in du.STEP_PLAN}['b_topn_picks']
    assert all(critical for key, _, critical in du.STEP_PLAN
               if key in {'fund_quote', 'factor'})


def test_datamap_refresh_refuses_empty_or_shrunk_scan(tmp_path, monkeypatch):
    # 2026-12-17 事故回归：日更把列存根当仓库根传，扫到 0 个 parquet 后仍写空地图。
    from tools import build_data_map as bdm

    empty = tmp_path / 'data' / 'local_store'
    empty.mkdir(parents=True)
    with pytest.raises(RuntimeError):
        bdm.refresh(tmp_path, store_root=empty)
    with pytest.raises(RuntimeError):
        bdm.refresh(tmp_path, store_root=tmp_path / 'missing')

    monkeypatch.setattr(bdm, '_recorded_coverage', lambda: (11774, 11880))
    with pytest.raises(RuntimeError):
        bdm._guard_before_write(100, 11880)
    bdm._guard_before_write(11700, 11880)


def test_datamap_shrink_guard_not_disabled_when_header_unparsable(tmp_path, monkeypatch):
    # 假绿 H5：地图存在但头部口径行解析失败时，缩水闸门不得静默跳过。
    from tools import build_data_map as bdm

    md = tmp_path / '数据地图.md'
    monkeypatch.setattr(bdm, 'DATA_MAP_MD', md)
    assert bdm._recorded_coverage() is None  # 首跑：无地图，允许写出
    bdm._guard_before_write(10, 10)

    md.write_text('# 数据地图\n（头部覆盖口径行被改写）\n', encoding='utf-8')
    with pytest.raises(RuntimeError):
        bdm._recorded_coverage()
    with pytest.raises(RuntimeError):
        bdm._guard_before_write(10, 11880)

    md.write_text('> 覆盖度自检：已纳入 11,777 / 磁盘 11,883 个 parquet\n',
                  encoding='utf-8')
    assert bdm._recorded_coverage() == (11777, 11883)
    with pytest.raises(RuntimeError):
        bdm._guard_before_write(100, 11883)
    bdm._guard_before_write(11700, 11883)


def test_dataset_admission_strict_and_critical(monkeypatch):
    # 2026-12-14 TODO-0008 收口：准入步切 strict 并升级致命，缺项即阻断日更门禁。
    assert {key: critical for key, _, critical in du.STEP_PLAN}['dataset_admission']

    class _Proc:
        def __init__(self, returncode):
            self.returncode = returncode
            self.stdout = '[准入] 49 数据集 | 通过 49 / 缺项 0 | 模式 strict | 根 x'
            self.stderr = ''

    captured = {}

    def _fake_run(cmd, *args, **kwargs):
        captured['cmd'] = cmd
        return _Proc(0)

    monkeypatch.setattr(du.subprocess, 'run', _fake_run)
    ok, summary = du._run_dataset_admission(Path('data/local_store'))
    assert ok
    assert captured['cmd'][-1] == '--strict'
    assert any('check_dataset_admission.py' in part for part in captured['cmd'])
    assert 'strict' in summary

    monkeypatch.setattr(du.subprocess, 'run', lambda cmd, *a, **k: _Proc(1))
    ok, summary = du._run_dataset_admission(Path('data/local_store'))
    assert not ok and 'rc=1' in summary


def test_d7_history_step_strict_and_fatal(monkeypatch):
    """eca85216 残余回归：D7 检查接日更，命令必须带 --strict，失败即判失败（致命步）。"""
    assert {key: critical for key, _, critical in du.STEP_PLAN}['d7_history']

    class _Proc:
        returncode = 1
        stdout = ('D7 覆盖：23/53 已覆盖（基线 8 + 新增 15），不适用 30\n'
                  '  st_intervals: violations (25) 2482 行；顺序错 25、'
                  '闭合区间重叠 0、哨兵 198\n')
        stderr = ''

    captured = {}

    def _fake_run(cmd, *args, **kwargs):
        captured['cmd'] = cmd
        return _Proc()

    monkeypatch.setattr(du.subprocess, 'run', _fake_run)
    ok, detail = du._step_d7_history(types.SimpleNamespace(root=Path('data/local_store')))
    assert ok is False
    assert '--strict' in captured['cmd']
    assert '--check' in captured['cmd'] and '--run' in captured['cmd']
    assert 'st_intervals' in detail and 'rc=1' in detail

    class _Pass(_Proc):
        returncode = 0
        stdout = 'D7 覆盖：23/53 已覆盖（基线 8 + 新增 15），不适用 30\n'

    monkeypatch.setattr(du.subprocess, 'run', lambda cmd, *a, **k: _Pass())
    ok, detail = du._step_d7_history(types.SimpleNamespace(root=Path('data/local_store')))
    assert ok is True and 'rc=0' in detail


def test_step_ledger_gate_reports_gap_without_failing_run(monkeypatch):
    """账本门禁步：缺口时返回 False 并点名提交，但属非致命步（不改退出码）。"""
    payload = {
        'rows': [{'date': '2026-12-05', 'git_commits': 2, 'ledger_done': 1,
                  'commit_gap': 1}],
        'missing_commits': [{'date': '2026-12-05', 'hash': 'bbbbbbb',
                             'subject': 'missing one'}],
    }

    class _Proc:
        returncode = 1
        stdout = json.dumps(payload, ensure_ascii=False)
        stderr = ''

    monkeypatch.setattr(du.subprocess, 'run', lambda *a, **k: _Proc())
    ok, detail = du._step_ledger_gate(types.SimpleNamespace(root=Path('.')))
    assert ok is False
    assert '缺口 1 笔' in detail and 'bbbbbbb' in detail


def test_step_ledger_gate_passes_when_aligned(monkeypatch):
    class _Proc:
        returncode = 0
        stdout = json.dumps({'rows': [], 'missing_commits': []})
        stderr = ''

    monkeypatch.setattr(du.subprocess, 'run', lambda *a, **k: _Proc())
    ok, detail = du._step_ledger_gate(types.SimpleNamespace(root=Path('.')))
    assert ok is True
    assert '无缺口' in detail


def test_step_todo_scan_reports_increment_without_failing(monkeypatch):
    """待办扫描步：命中疑似 A 时返回 False，但属非致命步；增量数字进 detail。"""
    payload = {'counts': {'new': 2, 'new_suspected_a': 1,
                          'status_changed': 1, 'disappeared': 0}}

    class _Proc:
        returncode = 1
        stdout = json.dumps(payload, ensure_ascii=False)
        stderr = ''

    monkeypatch.setattr(du.subprocess, 'run', lambda *a, **k: _Proc())
    ok, detail = du._step_todo_scan(types.SimpleNamespace(root=Path('.')))
    assert ok is False
    assert '新增 2' in detail and '疑似A 1' in detail


def test_step_todo_scan_quiet_when_no_increment(monkeypatch):
    """待办扫描步：无新增、无状态变化的正常态返回成功（rc=0 且 counts 全 0）。"""
    payload = {'counts': {'new': 0, 'new_suspected_a': 0,
                          'status_changed': 0, 'disappeared': 0}}

    class _Proc:
        returncode = 0
        stdout = json.dumps(payload, ensure_ascii=False)
        stderr = ''

    monkeypatch.setattr(du.subprocess, 'run', lambda *a, **k: _Proc())
    ok, detail = du._step_todo_scan(types.SimpleNamespace(root=Path('.')))
    assert ok is True
    assert '新增 0' in detail and '疑似A 0' in detail


def test_extended_contracts_step_missing_is_failure(monkeypatch):
    """missing（权威产物不存在）才判失败：相关业务约束必然不生效，必须报红。"""
    payload = {'summary': {'total': 3, 'ready': 1, 'partial': 1, 'missing': 1}}

    class _Proc:
        returncode = 1
        stdout = json.dumps(payload, ensure_ascii=False)
        stderr = ''

    monkeypatch.setattr(du.subprocess, 'run', lambda *a, **k: _Proc())
    ok, detail = du._run_extended_contracts(Path('.'))
    assert ok is False
    assert 'missing 1' in detail and 'rc=1' in detail


def test_extended_contracts_step_partial_is_warning(tmp_path, monkeypatch):
    """partial（含已登记豁免项）只告警：不采信 rc，终态 warning、不改退出码。"""
    payload = {'summary': {'total': 3, 'ready': 2, 'partial': 1,
                           'missing': 0, 'exempted': 1}}

    class _Proc:
        returncode = 1  # --fail-on-gap 对 partial 也返回 1，判定不得直接采信
        stdout = json.dumps(payload, ensure_ascii=False)
        stderr = ''

    monkeypatch.setattr(du.subprocess, 'run', lambda *a, **k: _Proc())
    monkeypatch.setattr(du, 'DAILY_LOG', tmp_path / 'daily.log')
    ok, detail = du._run_extended_contracts(Path('.'))
    assert ok is True
    assert detail.startswith(du.WARNING_TAG)
    assert 'partial 1' in detail and '已登记豁免 1' in detail

    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 12, 22),
                                 range_label='x', expected=set(), plan_quote=set())
    outcomes = du._run_steps([
        ('extended_contracts', '外部依赖契约巡检（非致命，缺项只告警）', False,
         lambda: du._run_extended_contracts(Path('.'))),
    ])
    assert outcomes[0].status == 'warning'
    assert du._print_run_summary(plan, outcomes, {}, 0.0) == 0


def test_extended_contracts_step_passes_when_all_ready(monkeypatch):
    payload = {'summary': {'total': 3, 'ready': 3, 'partial': 0, 'missing': 0}}

    class _Proc:
        returncode = 0
        stdout = json.dumps(payload, ensure_ascii=False)
        stderr = ''

    monkeypatch.setattr(du.subprocess, 'run', lambda *a, **k: _Proc())
    ok, detail = du._run_extended_contracts(Path('.'))
    assert ok is True
    assert not detail.startswith(du.WARNING_TAG)
    assert '就绪 3/3' in detail


def test_industry_pit_step_skips_without_remote(monkeypatch):
    """行业 PIT 月更步：未开独立开关时不联网、不启子进程。"""
    def _boom(*a, **k):
        raise AssertionError('未允许联网时不应跑子进程')

    monkeypatch.setattr(du, '_run_module', _boom)
    plan = types.SimpleNamespace(root=Path('.'), latest=date(2026, 12, 7))
    args = types.SimpleNamespace(allow_remote=False, allow_remote_industry_pit=False)
    ok, detail = du._step_industry_pit(plan, args)
    assert ok is True and '未允许联网' in detail


def test_industry_pit_step_ignores_global_allow_remote(monkeypatch):
    """全局 --allow-remote 不代替独立开关：只开全局时本步仍跳过。"""
    def _boom(*a, **k):
        raise AssertionError('只开全局开关时不应跑行业 PIT 子进程')

    monkeypatch.setattr(du, '_run_module', _boom)
    plan = types.SimpleNamespace(root=Path('.'), latest=date(2026, 12, 7))
    args = types.SimpleNamespace(allow_remote=True, allow_remote_industry_pit=False)
    ok, detail = du._step_industry_pit(plan, args)
    assert ok is True and '未允许联网' in detail


def test_industry_pit_step_builds_then_validates(tmp_path, monkeypatch):
    """门控放行后串行执行 build + validate，成功后登记本周期。"""
    calls: list[list[str]] = []
    monkeypatch.setattr(du, '_period_gate', lambda plan, key, cadence: (False, '2026-12'))
    monkeypatch.setattr(du, '_weekly_mark', lambda plan, key, period: None)

    def _fake_run(cmd, label, timeout=None):
        calls.append(cmd)
        return 0

    monkeypatch.setattr(du, '_run_module', _fake_run)
    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 12, 7),
                                 expected=set())
    args = types.SimpleNamespace(allow_remote=True, allow_remote_industry_pit=True)

    ok, detail = du._step_industry_pit(plan, args)
    assert ok is True and '已重建' in detail
    assert calls[0][2:4] == ['src.data.industry_pit', 'build']
    assert calls[1][2:4] == ['src.data.industry_pit', 'validate']
    assert set(du.AUX_INDUSTRY_PIT_OUTPUTS) <= plan.expected


def test_industry_pit_catch_up_when_coverage_lag_exceeds_contract(
        tmp_path, monkeypatch):
    """覆盖声明滞后超契约 max_lag_days 时改按周频补建（2026-12-16 实测 12 天）。

    月频门控会让契约巡检长期判 partial；阈值不放宽，只把重建密度提上来。
    """
    cov = tmp_path / 'meta' / 'industry_pit' / 'industry_pit_sw_coverage.json'
    cov.parent.mkdir(parents=True, exist_ok=True)
    cov.write_text(json.dumps({'end': '2026-12-04'}), encoding='utf-8')
    gates: list[tuple[str, str]] = []
    marks: list[str] = []

    def _gate(plan, key, cadence):
        gates.append((key, cadence))
        return False, '2026-W51'

    monkeypatch.setattr(du, '_period_gate', _gate)
    monkeypatch.setattr(du, '_weekly_mark',
                        lambda plan, key, period: marks.append(key))
    monkeypatch.setattr(du, '_run_module', lambda cmd, label, timeout=None: 0)
    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 12, 16),
                                 expected=set())
    args = types.SimpleNamespace(allow_remote=True,
                                 allow_remote_industry_pit=True)

    ok, detail = du._step_industry_pit(plan, args)

    assert ok is True and '补建' in detail
    assert gates == [('industry_pit_lag_catchup', 'weekly')]
    assert marks == ['industry_pit_lag_catchup']


def test_industry_pit_keeps_monthly_gate_when_lag_within_contract(
        tmp_path, monkeypatch):
    """滞后未超阈值时仍走月频门控，不额外增加联网重建次数。"""
    cov = tmp_path / 'meta' / 'industry_pit' / 'industry_pit_sw_coverage.json'
    cov.parent.mkdir(parents=True, exist_ok=True)
    cov.write_text(json.dumps({'end': '2026-12-11'}), encoding='utf-8')
    gates: list[tuple[str, str]] = []

    def _gate(plan, key, cadence):
        gates.append((key, cadence))
        return True, '本周期已执行（2026-12）'

    monkeypatch.setattr(du, '_period_gate', _gate)
    monkeypatch.setattr(du, '_run_module',
                        lambda *a, **k: pytest.fail('门控跳过时不应起子进程'))
    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 12, 16),
                                 expected=set())
    args = types.SimpleNamespace(allow_remote=True,
                                 allow_remote_industry_pit=True)

    ok, detail = du._step_industry_pit(plan, args)

    assert ok is True and '本周期已执行' in detail
    assert gates == [('industry_pit_monthly', 'monthly')]


def test_industry_pit_rebuild_not_flagged_unexpected(tmp_path, monkeypatch):
    """第 35 步重建后 manifest 对账不得判「预期外改动」（2026-12-08 回归）。

    ``validation.json`` 只在 validate 成功时写；登记为白名单后，缺失不强制、
    存在也不判差异。
    """
    monkeypatch.setattr(du, '_period_gate', lambda plan, key, cadence: (False, '2026-12'))
    monkeypatch.setattr(du, '_weekly_mark', lambda plan, key, period: None)
    monkeypatch.setattr(du, '_run_module', lambda cmd, label, timeout=None: 0)
    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 12, 7),
                                 expected=set())
    args = types.SimpleNamespace(allow_remote=True, allow_remote_industry_pit=True)

    ok, _ = du._step_industry_pit(plan, args)

    assert ok is True
    # build 与 manifest 同源派生的覆盖声明必须登记为本步预期写件，
    # 否则 manifest 步按 mtime 判「预期外改动」致命失败（2026-12-22 回归）。
    assert ('meta/industry_pit/industry_pit_sw_coverage.json'
            in du.AUX_INDUSTRY_PIT_OUTPUTS)
    assert ('meta/industry_pit/industry_pit_sw_coverage.json' in plan.expected)
    report = du._verify(
        tmp_path, dict.fromkeys(du.AUX_INDUSTRY_PIT_OUTPUTS, 1),
        plan.expected, {}, {})
    assert report['unexpected'] == []
    assert report['problems'] == []


def test_industry_pit_step_fails_nonfatally_on_build_error(tmp_path, monkeypatch):
    monkeypatch.setattr(du, '_period_gate', lambda plan, key, cadence: (False, '2026-12'))
    monkeypatch.setattr(du, '_run_module', lambda cmd, label, timeout=None: 9)
    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 12, 7),
                                 expected=set())
    args = types.SimpleNamespace(allow_remote=True, allow_remote_industry_pit=True)
    ok, detail = du._step_industry_pit(plan, args)
    assert ok is False and 'rc=9' in detail


def test_index_weight_monthly_appends_membership_rebuild(tmp_path, monkeypatch):
    """权重 fetch/build/validate 之后必须追加成分区间表重建（否则权威表停在旧月末）。"""
    captured: dict = {}

    def _fake_periodic(plan, key, label, commands, cadence, timeout=7200):
        captured['commands'] = commands
        return True, 'ok'

    monkeypatch.setattr(du, '_step_periodic_run', _fake_periodic)
    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 12, 7))
    steps = {key: fn for key, _name, _crit, fn in du._step_list(
        plan, types.SimpleNamespace(), {})}

    ok, _detail = steps['index_weight_monthly']()
    assert ok is True
    cmds = captured['commands']
    assert [c[3] for c in cmds[:3]] == ['fetch', 'build', 'validate']
    assert cmds[3][2:5] == ['src.data.quality.extended_builders', 'membership', '--root']
    assert cmds[3][-1] == '--commit'


def _materialize_output(root: Path, pattern: str) -> str:
    """把一条登记模式落成真实文件，返回相对路径（通配按字面替换成 ``0``）。"""
    wildcard = any(ch in pattern for ch in '*?[')
    rel = re.sub(r'\[[^\]]*\]|\*', '0', pattern) if wildcard else pattern
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.suffix == '.json':
        path.write_text('{}', encoding='utf-8')
    else:
        path.write_bytes(b'x')
    return rel


def _run_periodic_step(plan, key: str):
    """按登记键走真实的公共壳（不改变各步的命令与门控语义）。"""
    if key == 'universe_layers':
        return du._step_universe_layers(plan)
    if key == 'credit_curve_weekly':
        return du._step_credit_probe(plan)
    if key in ('new_share_weekly', 'exclusions_weekly'):
        return du._step_weekly_run(plan, key, '测试步', [['noop']])
    if key in ('cn_bond_weekly', 'treasury_10y_weekly'):
        return du._step_periodic_probe(plan, key, '测试步', [['noop']], 'weekly')
    return du._step_periodic_run(plan, key, '测试步', [['noop']], 'monthly')


@pytest.mark.parametrize('key', sorted(du.STEP_PERIODIC_OUTPUTS))
def test_periodic_step_registers_written_outputs(tmp_path, monkeypatch, key):
    """每个周期步执行后 ``plan.expected`` 必须覆盖它实际写出的文件（2026-12-08）。

    未登记时 manifest 步会把周期步产出判「预期外改动」致致命失败。
    """
    written: list[str] = []

    def _fake_run(cmd, label, timeout=None):
        if not written:
            written.extend(_materialize_output(tmp_path, pattern)
                           for pattern in du.STEP_PERIODIC_OUTPUTS[key])
        return 0

    monkeypatch.setattr(du, '_run_module', _fake_run)
    monkeypatch.setattr(du, '_weekly_gate', lambda plan, k: (False, '2026-W49'))
    monkeypatch.setattr(du, '_period_gate', lambda plan, k, cadence: (False, '2026-12'))
    monkeypatch.setattr(du, '_weekly_skip', lambda path, latest: (False, ''))
    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 12, 7),
                                 expected=set(), marker_ts=0.0)

    ok, _detail = _run_periodic_step(plan, key)

    assert ok is True
    assert set(written) <= plan.expected
    report = du._verify(tmp_path, du._walk(tmp_path, plan.marker_ts),
                        plan.expected, {}, {})
    assert report['unexpected'] == []


def test_periodic_glob_does_not_swallow_sibling_outputs(tmp_path):
    """通配只登记本步文件名族，同目录其他步骤的产物不得被一并放行。"""
    layers = tmp_path / 'meta' / 'universe' / 'layers'
    layers.mkdir(parents=True)
    (layers / 'l0_all_history.parquet').write_bytes(b'x')
    (layers / 'other_step_note.csv').write_bytes(b'x')
    plan = types.SimpleNamespace(root=tmp_path, expected=set())

    du._register_periodic_outputs(plan, 'universe_layers')

    assert 'meta/universe/layers/l0_all_history.parquet' in plan.expected
    assert 'meta/universe/layers/other_step_note.csv' not in plan.expected


def test_weekly_mark_registers_gate_registry(tmp_path):
    """周/月门控标记由周期步写盘，必须登记，否则每周首跑被判预期外改动。"""
    plan = types.SimpleNamespace(root=tmp_path, expected=set())

    du._weekly_mark(plan, 'new_share_weekly', '2026-W49')

    assert du.WEEKLY_STEPS_REL in plan.expected
    report = du._verify(tmp_path, du._walk(tmp_path, 0.0), plan.expected, {}, {})
    assert report['unexpected'] == []


# ----------------------------------------------------------------------
# 期望写入清单（expected-writes）：多写判失败、必写缺失也判失败、齐全才通过
# ----------------------------------------------------------------------
def _must_write_plan(tmp_path):
    """必写步骤的 plan：带 ``missing_expected`` 收集器（与 ``_Plan`` 同字段）。"""
    return types.SimpleNamespace(root=tmp_path, latest=date(2026, 12, 7),
                                 expected=set(), missing_expected=[], marker_ts=0.0)


def test_expected_writes_registry_shape():
    """登记表只收本步具体产出：必写步骤必须真在登记表里，禁 ``**`` 与目录级通配。"""
    assert du.PERIODIC_MUST_WRITE <= set(du.STEP_PERIODIC_OUTPUTS)
    for key, patterns in du.STEP_PERIODIC_OUTPUTS.items():
        for pattern in patterns:
            assert '**' not in pattern, (key, pattern)
            assert not pattern.endswith('/'), (key, pattern)


def test_expected_writes_ok_when_all_declared_files_exist(tmp_path, monkeypatch):
    """登记件全部落盘 → manifest 校验通过（无预期外改动、无期望写入缺失）。"""
    key = 'session_ledger_monthly'
    assert key in du.PERIODIC_MUST_WRITE
    written = [_materialize_output(tmp_path, pattern)
               for pattern in du.STEP_PERIODIC_OUTPUTS[key]]

    def _fake_run(cmd, label, timeout=None):
        return 0

    monkeypatch.setattr(du, '_run_module', _fake_run)
    monkeypatch.setattr(du, '_period_gate', lambda plan, k, cadence: (False, '2026-12'))
    plan = _must_write_plan(tmp_path)

    ok, _detail = du._step_periodic_run(plan, key, '测试步', [['noop']], 'monthly')

    assert ok is True
    assert set(written) <= plan.expected
    assert plan.missing_expected == []
    report = du._verify(tmp_path, du._walk(tmp_path, plan.marker_ts),
                        plan.expected, {}, {}, missing=plan.missing_expected)
    assert report['problems'] == []


def test_expected_writes_extra_unlisted_file_fails(tmp_path, monkeypatch):
    """期望集合与豁免清单外的多余文件 → 判「预期外改动」，不得被白名单放过。"""
    key = 'session_ledger_monthly'

    def _fake_run(cmd, label, timeout=None):
        for pattern in du.STEP_PERIODIC_OUTPUTS[key]:
            _materialize_output(tmp_path, pattern)
        return 0

    monkeypatch.setattr(du, '_run_module', _fake_run)
    monkeypatch.setattr(du, '_period_gate', lambda plan, k, cadence: (False, '2026-12'))
    plan = _must_write_plan(tmp_path)
    ok, _detail = du._step_periodic_run(plan, key, '测试步', [['noop']], 'monthly')
    assert ok is True

    rogue = tmp_path / 'meta' / 'trading_calendar' / 'rogue_extra.parquet'
    rogue.parent.mkdir(parents=True, exist_ok=True)
    rogue.write_bytes(b'x')

    report = du._verify(tmp_path, du._walk(tmp_path, plan.marker_ts),
                        plan.expected, {}, {}, missing=plan.missing_expected)

    assert report['unexpected'] == ['meta/trading_calendar/rogue_extra.parquet']
    assert any('预期外改动' in item for item in report['problems'])


def test_expected_writes_missing_declared_file_fails(tmp_path, monkeypatch):
    """必写步骤执行成功但登记件没落盘 → 判「期望写入缺失」，不得静默放过。"""
    key = 'session_ledger_monthly'
    declared = list(du.STEP_PERIODIC_OUTPUTS[key])
    # 只落第一件，其余缺失
    _materialize_output(tmp_path, declared[0])

    def _fake_run(cmd, label, timeout=None):
        return 0

    monkeypatch.setattr(du, '_run_module', _fake_run)
    monkeypatch.setattr(du, '_period_gate', lambda plan, k, cadence: (False, '2026-12'))
    plan = _must_write_plan(tmp_path)

    ok, _detail = du._step_periodic_run(plan, key, '测试步', [['noop']], 'monthly')

    assert ok is True
    assert plan.missing_expected == declared[1:]
    report = du._verify(tmp_path, du._walk(tmp_path, plan.marker_ts),
                        plan.expected, {}, {}, missing=plan.missing_expected)
    assert report['expected_missing'] == declared[1:]
    assert report['problems'] == [f'期望写入缺失 {rel}' for rel in declared[1:]]


def test_ledger_gate_gap_is_warning_and_run_stays_zero(tmp_path, monkeypatch, capsys):
    """账本缺口时步骤状态记 warning、日更整体 rc=0、汇总失败数为 0。"""
    log_file = tmp_path / 'daily_update.log'
    monkeypatch.setattr(du, 'DAILY_LOG', log_file)
    monkeypatch.setattr(du, '_write_staging', lambda *args, **kwargs: None)
    monkeypatch.setattr(du, '_mark_applied', lambda *args, **kwargs: None)
    monkeypatch.setattr(du, '_run_tdx_download', lambda plan, args: (True, 'ok'))
    detail = '缺口 2 笔（1 天）：2026-12-05 aaaaaaa missing one'
    steps = [('ledger_gate', '账本缺口门禁（缺口告警，非致命）', False,
              lambda: (False, detail))]
    monkeypatch.setattr(du, '_step_list', lambda plan, args, state: steps)
    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 12, 5), gaps=[], inputs={},
                                 range_label='')
    args = types.SimpleNamespace(batch='t', target_holdings=False, capital=1e9)

    assert du._run_apply(plan, args) == 0

    out = capsys.readouterr().out
    assert '失败 0' in out and '告警 1' in out
    assert '[告警]' in out and '缺口 2 笔' in out and 'aaaaaaa' in out

    events = _read_events(log_file)
    step = [e for e in events if e.get('event') == 'step_end'][0]
    assert step['status'] == 'warning' and step['ok'] is False
    end = [e for e in events if e.get('event') == 'run_end'][0]
    assert end['exit'] == 0 and end['failed'] == []
    assert end['failed_noncritical'][0]['step'] == 'ledger_gate'


def _write_quotes(root, codes: list[str], end: date) -> None:
    store = LocalQuoteStore(root, enabled=True)
    dates = [date(2026, 11, 12), end] if end > date(2026, 11, 12) else [end]
    for code in codes:
        store.write_daily('fund', code, pl.DataFrame({
            'date': dates,
            'ts_code': [code] * len(dates),
            'open': [10.0] * len(dates),
            'high': [10.1] * len(dates),
            'low': [9.9] * len(dates),
            'close': [10.0] * len(dates),
            'pre_close': [10.0] * len(dates),
            'volume': [1000.0] * len(dates),
            'amount': [1e4] * len(dates),
            'pct_chg': [0.0] * len(dates),
            'change': [0.0] * len(dates),
            'qfq_factor': [1.0] * len(dates),
            'hfq_factor': [1.0] * len(dates),
        }))
    store.flush_meta()


def _factor_plan(root) -> types.SimpleNamespace:
    return types.SimpleNamespace(
        root=root, latest=date(2026, 11, 16), codes=None,
        range_label='2026-11-12~2026-11-16',
        store=LocalQuoteStore(root, enabled=True),
        factor_store=LocalFactorStore(root, enabled=True),
        expected=set(), plan_quote=set())


def test_build_step_defers_factor_verify_when_fund_lags(tmp_path, monkeypatch):
    """基金行情/因子落后个股时，第 4 步不得因因子副本断言失败。

    断言已收窄到第 6 步刷新之后执行，所以第 4 步必须显式带
    ``--skip-factor-verify``，否则 build 收尾门禁必然红在基金上。
    """
    _write_quotes(tmp_path, ['510300.SH'], date(2026, 11, 13))
    _write_daily_index(tmp_path, [
        ('600000.SH', 'stock', date(2026, 11, 16)),
        ('510300.SH', 'fund', date(2026, 11, 13)),
    ])
    _write_factor(tmp_path, 'fund_adj_factor.parquet', ['510300.SH'], date(2026, 11, 13))
    plan = _factor_plan(tmp_path)
    captured: dict = {}

    def fake_build(**kwargs):
        captured.update(kwargs)
        return 0

    monkeypatch.setattr(du, '_run_build', fake_build)
    monkeypatch.setattr(du, '_recent_completed_trade_day', lambda root: date(2026, 11, 16))

    ok, _detail = du._step_build(plan, _build_args())
    assert ok is True
    assert captured['skip_factor_verify'] is True


def test_fund_lag_flow_reaches_factor_step(tmp_path, monkeypatch):
    """起点「基金行情与因子落后个股」：流程不卡第 4 步，且第 6 步可达并跑完。"""
    _write_quotes(tmp_path, ['510300.SH'], date(2026, 11, 13))
    _write_daily_index(tmp_path, [
        ('600000.SH', 'stock', date(2026, 11, 16)),
        ('510300.SH', 'fund', date(2026, 11, 13)),
    ])
    _write_factor(tmp_path, 'fund_adj_factor.parquet', ['510300.SH'], date(2026, 11, 13))
    _write_factor(tmp_path, 'stock_adj_factor.parquet', ['600000.SH'], date(2026, 11, 16))
    plan = _factor_plan(tmp_path)
    order: list[str] = []

    def fake_run_module(cmd, label, verbose=False, **kwargs):
        order.append(label)
        if label == '基金行情刷新':
            _write_quotes(tmp_path, ['510300.SH'], date(2026, 11, 16))
            _write_daily_index(tmp_path, [
                ('600000.SH', 'stock', date(2026, 11, 16)),
                ('510300.SH', 'fund', date(2026, 11, 16)),
            ])
        return 0

    def fake_rebuild(root, dividends, splits, codes=None, dry_run=False,
                     incremental=False):
        order.append('基金因子重算')
        _write_factor(root, 'fund_adj_factor.parquet', list(codes or []), date(2026, 11, 16))
        return {'factor_rows': len(codes or []), 'factor_codes': len(codes or []),
                'rows_added': len(codes or [])}

    monkeypatch.setattr(du, '_run_module', fake_run_module)
    monkeypatch.setattr(du, '_run_build', lambda **kwargs: 0)
    monkeypatch.setattr(du, '_recent_completed_trade_day', lambda root: date(2026, 11, 16))
    monkeypatch.setattr(fund_module, 'rebuild_fund_factors', fake_rebuild)
    monkeypatch.setattr(du, 'DAILY_LOG', tmp_path / 'daily.log')

    outcomes = du._run_steps([
        ('build', '本地行情构建 + 末日断言', True, lambda: du._step_build(plan, _build_args())),
        ('fund_quote', '基金行情刷新', True, lambda: du._step_fund_quotes(plan, _build_args())),
        ('factor', '复权因子刷新', True, lambda: du._step_factors(plan, _build_args())),
    ])
    assert [item.ok for item in outcomes] == [True, True, True], [
        item.detail for item in outcomes]
    assert order == ['基金行情刷新', '基金因子重算']
    assert '副本一致' in outcomes[-1].detail


def test_factor_step_fails_when_refresh_does_not_advance(tmp_path, monkeypatch):
    """反向用例：基金确实滞后且重算没推进末日时，第 6 步断言仍要判红。"""
    _write_quotes(tmp_path, ['510300.SH'], date(2026, 11, 16))
    _write_daily_index(tmp_path, [('510300.SH', 'fund', date(2026, 11, 16))])
    _write_factor(tmp_path, 'fund_adj_factor.parquet', ['510300.SH'], date(2026, 11, 13))
    plan = _factor_plan(tmp_path)
    monkeypatch.setattr(
        fund_module, 'rebuild_fund_factors',
        lambda *args, **kwargs: {'factor_rows': 1, 'factor_codes': 1})

    ok, detail = du._step_factors(plan, _build_args())
    assert ok is False
    assert '仍落后' in detail


# ----------------------------------------------------------------------
# 通达信日结落地守卫（build 前置）
# ----------------------------------------------------------------------
def _landing_plan(root, tdx, latest: date) -> types.SimpleNamespace:
    return types.SimpleNamespace(
        root=root, latest=latest, codes=None, range_label='',
        store=du.LocalQuoteStore(root),
        config=types.SimpleNamespace(
            data=types.SimpleNamespace(tdx_data_path=str(tdx))),
        expected=set(), plan_quote=set())


def test_tdx_lday_end_reads_last_record_date(tmp_path):
    """末日探测复用既有 .day 解析：多文件取最大末根。"""
    tdx = tmp_path / 'tdx'
    _write_day(tdx, 'sh', '600000', _records(3))                        # 末根 2024-01-04
    _write_day(tdx, 'sz', '000001', _records(5))                        # 末根 2024-01-06
    assert du._tdx_lday_end(tdx) == date(2024, 1, 6)
    assert du._tdx_lday_end(tdx, target=date(2024, 1, 4)) == date(2024, 1, 4)
    assert du._tdx_lday_end(tmp_path / 'absent') is None


def test_tdx_landing_guard_passes_without_wait_when_landed(tmp_path, monkeypatch):
    """目标日已落地：零等待直接通过，返回空 note（不污染 build 明细）。"""
    tdx = tmp_path / 'tdx'
    _write_day(tdx, 'sh', '600000', _records(3))
    plan = _landing_plan(tmp_path, tdx, date(2024, 1, 4))
    slept: list[float] = []
    monkeypatch.setattr(du.time, 'sleep', lambda seconds: slept.append(seconds))

    ok, note = du._await_tdx_landing(plan, _build_args(), plan.latest)
    assert ok is True and note == '' and slept == []


def test_tdx_landing_guard_retries_every_5min_then_passes(tmp_path, monkeypatch):
    """末根落后目标：每 5 分钟重试，落地后放行并回报等待时长。"""
    tdx = tmp_path / 'tdx'
    _write_day(tdx, 'sh', '600000', _records(3))                        # 11-13 口径：落后一天
    plan = _landing_plan(tmp_path, tdx, date(2024, 1, 5))
    sleeps: list[float] = []

    def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        _write_day(tdx, 'sh', '600000', _records(4))                    # 模拟日结落地

    monkeypatch.setattr(du.time, 'sleep', fake_sleep)

    ok, note = du._await_tdx_landing(plan, _build_args(), plan.latest)
    assert ok is True
    assert sleeps == [du.TDX_LANDING_POLL_SECONDS]
    assert '等待' in note and '2024-01-05' in note


def test_tdx_landing_guard_timeout_fails_build_step(tmp_path, monkeypatch):
    """超时仍落后：build 步判失败并报「通达信数据未落地」，且不构建、不写盘。"""
    tdx = tmp_path / 'tdx'
    _write_day(tdx, 'sh', '600000', _records(3))
    _write_daily_index(tmp_path, [('600000.SH', 'stock', date(2024, 1, 4))])
    plan = _landing_plan(tmp_path, tdx, date(2024, 1, 5))
    args = _build_args(tdx_landing_max_wait=0)

    def _no_sleep(_seconds: float) -> None:
        raise AssertionError('等待上限为 0 时不应再 sleep')

    def _no_build(**_kwargs):
        raise AssertionError('守卫未过时不应进入构建')

    monkeypatch.setattr(du.time, 'sleep', _no_sleep)
    monkeypatch.setattr(du, '_run_build', _no_build)

    ok, detail = du._step_build(plan, args)
    assert ok is False
    assert '通达信数据未落地' in detail and '2024-01-05' in detail


def test_tdx_landing_guard_can_be_disabled(tmp_path, monkeypatch):
    """开关关闭时不等落地，按原逻辑继续（守卫不改变后续断言口径）。"""
    tdx = tmp_path / 'tdx'
    _write_day(tdx, 'sh', '600000', _records(3))
    _write_daily_index(tmp_path, [('600000.SH', 'stock', date(2024, 1, 5))])
    plan = _landing_plan(tmp_path, tdx, date(2024, 1, 5))
    args = _build_args(tdx_landing_guard=False)

    monkeypatch.setattr(du.time, 'sleep',
                        lambda seconds: (_ for _ in ()).throw(AssertionError('不应等待')))
    monkeypatch.setattr(du, '_run_build', lambda **kwargs: 0)
    monkeypatch.setattr(du, '_recent_completed_trade_day', lambda root: date(2024, 1, 5))

    ok, detail = du._step_build(plan, args)
    assert ok is True
    assert '2024-01-05' in detail


def test_tdx_download_failure_status_fails_landing_early(tmp_path, monkeypatch):
    """15:45 盘后下载状态为 failed：日更不等待，直接判失败并带出失败阶段。"""
    tdx = tmp_path / 'tdx'
    _write_day(tdx, 'sh', '600000', _records(3))
    logs = tmp_path / 'logs'
    logs.mkdir()
    (logs / 'tdx_eod_download_20240105.json').write_text(json.dumps({
        'status': 'failed', 'failed_phase': 'open_dialog',
        'error': '键盘精灵未出现', 'finished_at': '2024-01-05T15:46:10',
    }, ensure_ascii=False), encoding='utf-8')
    plan = _landing_plan(tmp_path, tdx, date(2024, 1, 5))
    monkeypatch.setattr(du, 'TDX_DOWNLOAD_STATUS_DIR', logs)
    monkeypatch.setattr(du.time, 'sleep',
                        lambda seconds: (_ for _ in ()).throw(AssertionError('下载失败时不应等待')))

    ok, note = du._await_tdx_landing(plan, _build_args(), plan.latest)
    assert ok is False
    assert '盘后通达信下载失败' in note and '键盘精灵未出现' in note


def test_tdx_download_ok_status_keeps_landing_guard(tmp_path, monkeypatch):
    """状态为 ok 时不提前失败，仍按 lday 末根落地判断（已落地则零等待通过）。"""
    tdx = tmp_path / 'tdx'
    _write_day(tdx, 'sh', '600000', _records(3))
    logs = tmp_path / 'logs'
    logs.mkdir()
    (logs / 'tdx_eod_download_20240104.json').write_text(json.dumps({
        'status': 'ok', 'failed_phase': None, 'error': None,
        'finished_at': '2024-01-04T15:48:00',
    }, ensure_ascii=False), encoding='utf-8')
    plan = _landing_plan(tmp_path, tdx, date(2024, 1, 4))
    monkeypatch.setattr(du, 'TDX_DOWNLOAD_STATUS_DIR', logs)
    monkeypatch.setattr(du.time, 'sleep',
                        lambda seconds: (_ for _ in ()).throw(AssertionError('已落地不应等待')))

    ok, note = du._await_tdx_landing(plan, _build_args(), plan.latest)
    assert ok is True and note == ''


# ----------------------------------------------------------------------
# 2026-12-08：开跑前就绪预检（--tdx-preflight）与断点续跑（--resume-from）
# ----------------------------------------------------------------------
def _preflight_plan(root, tdx, latest: date) -> types.SimpleNamespace:
    return types.SimpleNamespace(
        root=root, latest=latest, range_label='',
        config=types.SimpleNamespace(
            data=types.SimpleNamespace(tdx_data_path=str(tdx))))


def test_tdx_class_end_filters_by_asset_kind(tmp_path):
    """按类取末根：基金滞后不会被股票/指数的末日掩盖。"""
    tdx = tmp_path / 'tdx'
    _write_day(tdx, 'sh', '600000', _records(5))                  # 股票 末根 2024-01-06
    _write_day(tdx, 'sh', '000001', _records(4))                  # 指数 末根 2024-01-05
    _write_day(tdx, 'sh', '510300', _records(3))                  # 基金 末根 2024-01-04

    assert du._tdx_class_end(tdx, 'stock') == date(2024, 1, 6)
    assert du._tdx_class_end(tdx, 'index') == date(2024, 1, 5)
    assert du._tdx_class_end(tdx, 'fund') == date(2024, 1, 4)
    assert du._tdx_class_end(tmp_path / 'absent', 'stock') is None


def test_tdx_preflight_reports_lagging_asset_class(tmp_path):
    """基金未落地即判未就绪，说明里点名基金而不是被股票末日掩盖。"""
    tdx = tmp_path / 'tdx'
    _write_day(tdx, 'sh', '600000', _records(4))
    _write_day(tdx, 'sh', '000001', _records(4))
    _write_day(tdx, 'sh', '510300', _records(3))
    plan = _preflight_plan(tmp_path, tdx, date(2024, 1, 5))

    ready, note, ends = du._tdx_preflight(plan, ('stock', 'index', 'fund'))
    assert ready is False
    assert ends['stock'] == date(2024, 1, 5) and ends['fund'] == date(2024, 1, 4)
    assert '基金' in note and '2024-01-05' in note
    assert du.SOURCE_LAG_RETRY_HINT in note


def test_tdx_preflight_ready_when_all_classes_landed(tmp_path):
    tdx = tmp_path / 'tdx'
    for market, code in (('sh', '600000'), ('sh', '000001'), ('sh', '510300')):
        _write_day(tdx, market, code, _records(4))
    plan = _preflight_plan(tmp_path, tdx, date(2024, 1, 5))

    ready, note, ends = du._tdx_preflight(plan, ('stock', 'index', 'fund'))
    assert ready is True and note == ''
    assert all(value == date(2024, 1, 5) for value in ends.values())


def test_tdx_preflight_missing_path_does_not_block(tmp_path):
    """通达信路径不可用时无法判定：按就绪放行，与落地守卫同口径、不阻塞。"""
    plan = _preflight_plan(tmp_path, tmp_path / 'absent', date(2024, 1, 5))
    ready, note, ends = du._tdx_preflight(plan, ('stock', 'fund'))
    assert ready is True and note == '' and ends == {}


def test_preflight_kinds_follow_selected_steps():
    assert du._preflight_kinds(['build', 'fund_quote']) == ('stock', 'index', 'fund')
    assert du._preflight_kinds(['fund_quote']) == ('fund',)
    assert du._preflight_kinds(['breadth', 'manifest']) == ()


def test_run_steps_skipped_tdx_steps_are_skipped_and_downstream_t1(tmp_path, monkeypatch):
    """预检未就绪跳过的 TDX 步骤记 skipped（category 标原因）；下游失败标 T-1 且不改 rc。"""
    monkeypatch.setattr(du, 'DAILY_LOG', tmp_path / 'daily.log')
    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 12, 8),
                                 range_label='x', expected=set(), plan_quote=set())
    called: list[str] = []
    note = '通达信未就绪（目标 2026-12-08）：基金末根 2026-12-05'

    outcomes = du._run_steps([
        ('build', '本地行情构建', True, lambda: called.append('build') or (True, 'ok')),
        ('breadth_ma', '均线占比宽度', False, lambda: (False, 'no bars')),
        ('suspension', '停复牌日表', False, lambda: (False, 'no bars')),
    ], {}, skipped={'build': note},
        stale_keys=du.STALE_DOWNSTREAM_KEYS | du.PREFLIGHT_STALE_DOWNSTREAM_KEYS)

    assert called == []
    # 预检跳过的 TDX 步骤：skipped 终态 + category 标原因，不再冒充 source_lag warning
    assert [item.status for item in outcomes] == ['skipped', 'warning', 'warning']
    assert outcomes[0].category == du.PRECHECK_SKIP_CATEGORY
    assert outcomes[0].ok and outcomes[0].skipped
    assert outcomes[0].detail == note
    assert [item.category for item in outcomes[1:]] == ['source_lag'] * 2
    assert all('本次基于 T-1 行情计算' in item.detail for item in outcomes[1:])
    assert du._print_run_summary(plan, outcomes, {}, 0.0) == 0


def test_run_steps_marks_unrun_step_as_skipped_not_ok(tmp_path, monkeypatch):
    """参数跳过/未允许联网的步骤记 skipped：既不算成功，也不算失败或源端滞后。"""
    monkeypatch.setattr(du, 'DAILY_LOG', tmp_path / 'daily.log')
    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 12, 11),
                                 range_label='x', expected=set(), plan_quote=set())

    outcomes = du._run_steps([
        ('dividend', '分红日频增量', False,
         lambda: du._skip('已跳过（--skip-dividend-refresh）')),
    ])

    assert outcomes[0].status == 'skipped'
    assert outcomes[0].skipped is True
    assert outcomes[0].detail == '已跳过（--skip-dividend-refresh）'
    assert du.SKIP_TAG not in outcomes[0].detail
    line = du._summary_line(plan, outcomes, {}, 0.0)
    assert '跳过 1' in line and 'ok 0' in line
    assert du._print_run_summary(plan, outcomes, {}, 0.0) == 0


def test_run_apply_preflight_skips_tdx_steps_keeps_exit_code(tmp_path, monkeypatch):
    """预检未就绪：只滞后类别的 TDX 步不执行、记 skipped，整体 rc 仍为 0。"""
    log_file = tmp_path / 'daily_update.log'
    monkeypatch.setattr(du, 'DAILY_LOG', log_file)
    monkeypatch.setattr(du, '_write_staging', lambda *args, **kwargs: None)
    monkeypatch.setattr(du, '_mark_applied', lambda *args, **kwargs: None)
    monkeypatch.setattr(du, '_unique_batch_dir', lambda base: tmp_path / base)
    note = '通达信未就绪（目标 2026-12-08）：基金末根 2026-12-05'
    calls: list[str] = []
    steps = [
        ('build', '本地行情构建', True, lambda: calls.append('build') or (True, 'ok')),
        ('fund_quote', '基金行情刷新', True, lambda: calls.append('fund') or (True, 'ok')),
        ('breadth_ma', '均线占比宽度', False, lambda: (False, 'no bars')),
        ('manifest', 'manifest 回写与校验', True, lambda: (True, 'ok')),
    ]
    monkeypatch.setattr(du, '_step_list', lambda plan, args, state: steps)
    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 12, 8), gaps=[],
                                 inputs={}, range_label='', config=None)
    args = types.SimpleNamespace(batch='t', target_holdings=False, capital=1e9,
                                 tdx_preflight=True, codes='')

    # 只有基金滞后：股票/指数已就绪的 build 照常跑，只跳过 fund_quote
    monkeypatch.setattr(du, '_tdx_preflight', lambda plan, kinds: (
        False, note, {'stock': date(2026, 12, 8), 'index': date(2026, 12, 8),
                      'fund': date(2026, 12, 5)}))
    assert du._run_apply(plan, args) == 0
    assert calls == ['build']
    events = _read_events(log_file)
    pre = [e for e in events if e.get('event') == 'tdx_preflight'][0]
    assert pre['ready'] is False and pre['end']['fund'] == '2026-12-05'
    run_start = [e for e in events if e.get('event') == 'run_start'][0]
    assert run_start['skipped'] == ['fund_quote']
    end = [e for e in events if e.get('event') == 'run_end'][0]
    assert end['exit'] == 0 and end['failed'] == []
    assert end['skipped'] == ['fund_quote']
    assert end['source_lag'] == ['breadth_ma']


def test_run_apply_preflight_skips_build_when_stock_lags(tmp_path, monkeypatch):
    """股票/指数滞后：build 不执行、记 skipped；基金已就绪时 fund_quote 照常跑。"""
    log_file = tmp_path / 'daily_update.log'
    monkeypatch.setattr(du, 'DAILY_LOG', log_file)
    monkeypatch.setattr(du, '_write_staging', lambda *args, **kwargs: None)
    monkeypatch.setattr(du, '_mark_applied', lambda *args, **kwargs: None)
    monkeypatch.setattr(du, '_unique_batch_dir', lambda base: tmp_path / base)
    note = '通达信未就绪（目标 2026-12-08）：股票末根 2026-12-05'
    monkeypatch.setattr(du, '_tdx_preflight', lambda plan, kinds: (
        False, note, {'stock': date(2026, 12, 5), 'index': date(2026, 12, 5),
                      'fund': date(2026, 12, 8)}))
    calls: list[str] = []
    steps = [
        ('build', '本地行情构建', True, lambda: calls.append('build') or (True, 'ok')),
        ('fund_quote', '基金行情刷新', True, lambda: calls.append('fund') or (True, 'ok')),
        ('manifest', 'manifest 回写与校验', True, lambda: (True, 'ok')),
    ]
    monkeypatch.setattr(du, '_step_list', lambda plan, args, state: steps)
    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 12, 8), gaps=[],
                                 inputs={}, range_label='', config=None)
    args = types.SimpleNamespace(batch='t', target_holdings=False, capital=1e9,
                                 tdx_preflight=True, codes='')

    assert du._run_apply(plan, args) == 0
    assert calls == ['fund']
    end = [e for e in _read_events(log_file) if e.get('event') == 'run_end'][0]
    assert end['exit'] == 0 and end['skipped'] == ['build']
    assert end['source_lag'] == []


def test_tdx_download_default_off_and_preflight_auto_on():
    """默认跳过下载；完整日更自动开预检，显式下载/定向/补数不自动开。"""
    default_args = types.SimpleNamespace(codes='', tdx_download=False)
    assert du._tdx_download_enabled(default_args, ()) is False
    assert du._tdx_preflight_enabled(default_args, ()) is True
    explicit = types.SimpleNamespace(codes='', tdx_download=True)
    assert du._tdx_download_enabled(explicit, ()) is True
    assert du._tdx_preflight_enabled(explicit, ()) is False
    assert du._tdx_preflight_enabled(default_args, ('build',)) is False
    codes = types.SimpleNamespace(codes='600000.SH', tdx_download=True)
    assert du._tdx_download_enabled(codes, ()) is False
    assert du._tdx_preflight_enabled(codes, ()) is False


def test_run_apply_default_skips_download_and_marks_stock_lag(tmp_path, monkeypatch):
    """默认日更不调下载；股票末根滞后时 build 不执行、记 skipped，整体 rc 仍 0。"""
    log_file = tmp_path / 'daily_update.log'
    monkeypatch.setattr(du, 'DAILY_LOG', log_file)
    monkeypatch.setattr(du, '_write_staging', lambda *args, **kwargs: None)
    monkeypatch.setattr(du, '_mark_applied', lambda *args, **kwargs: None)
    monkeypatch.setattr(du, '_unique_batch_dir', lambda base: tmp_path / base)
    monkeypatch.setattr(du, '_run_tdx_download', lambda plan, args: (_ for _ in ()).throw(
        AssertionError('默认不应调用盘后日线下载')))
    calls: list[str] = []
    steps = [
        ('build', '本地行情构建', True, lambda: calls.append('build') or (True, 'ok')),
        ('manifest', 'manifest 回写与校验', True, lambda: (True, 'ok')),
    ]
    monkeypatch.setattr(du, '_step_list', lambda plan, args, state: steps)
    monkeypatch.setattr(du, '_tdx_preflight', lambda plan, kinds: (
        False, '通达信未就绪（目标 2026-12-08）：股票末根 2026-12-05',
        {'stock': date(2026, 12, 5), 'index': date(2026, 12, 5)}))
    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 12, 8), gaps=[],
                                 inputs={}, range_label='', config=None)
    args = types.SimpleNamespace(batch='t', target_holdings=False, capital=1e9, codes='')

    assert du._run_apply(plan, args) == 0
    assert calls == []
    events = _read_events(log_file)
    assert not [e for e in events if e.get('event') == 'tdx_download_degraded']
    assert [e for e in events if e.get('event') == 'tdx_preflight'][0]['ready'] is False
    end = [e for e in events if e.get('event') == 'run_end'][0]
    assert end['exit'] == 0 and end['skipped'] == ['build']
    assert end['source_lag'] == []


def test_resume_step_keys_takes_suffix_of_step_plan():
    keys = [spec[0] for spec in du.STEP_PLAN]
    assert du._resume_step_keys('build') == tuple(keys[keys.index('build'):])
    assert du._resume_step_keys('breadth_ma', ('breadth_ma', 'state_vector')) == (
        'breadth_ma', 'state_vector')


def test_run_apply_resume_from_runs_suffix_only(tmp_path, monkeypatch):
    """--resume-from 只跑该步及其后步骤，上游已成功步骤不重跑。"""
    monkeypatch.setattr(du, 'DAILY_LOG', tmp_path / 'daily_update.log')
    monkeypatch.setattr(du, '_write_staging', lambda *args, **kwargs: None)
    monkeypatch.setattr(du, '_mark_applied', lambda *args, **kwargs: None)
    monkeypatch.setattr(du, '_unique_batch_dir', lambda base: tmp_path / base)
    calls: list[str] = []
    steps = [
        ('code_table', '证券码表', False, lambda: calls.append('code_table') or (True, 'ok')),
        ('build', '本地行情构建', True, lambda: calls.append('build') or (True, 'ok')),
        ('breadth', '市场宽度', False, lambda: calls.append('breadth') or (True, 'ok')),
        ('manifest', 'manifest 回写与校验', True,
         lambda: calls.append('manifest') or (True, 'ok')),
    ]
    monkeypatch.setattr(du, '_step_list', lambda plan, args, state: steps)
    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 12, 8), gaps=[],
                                 inputs={}, range_label='', config=None)
    args = types.SimpleNamespace(batch='t', target_holdings=False, capital=1e9,
                                 resume_from='build', codes='')

    assert du._run_apply(plan, args) == 0
    assert calls == ['build', 'breadth', 'manifest']


def test_main_rejects_unknown_resume_from(monkeypatch, capsys):
    monkeypatch.setenv(du.DETACH_ENV, '1')
    assert du.main(['--dry-run', '--resume-from', 'nosuchstep']) == 2
    out = capsys.readouterr().out
    assert 'resume-from' in out and 'nosuchstep' in out


def test_main_dry_run_resume_from_prints_skipped_steps(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv(du.DETACH_ENV, '1')
    rc = du.main(['--dry-run', '--resume-from', 'build', '--store-root', str(tmp_path),
                  '--end', '2026-12-05'])
    assert rc == 0
    out = capsys.readouterr().out
    assert '断点续跑' in out and 'code_table' in out


# ----------------------------------------------------------------------
# 启动器层：控制台落盘 + 未收尾陈旧锁告警
# ----------------------------------------------------------------------
def test_run_module_persists_console_log(tmp_path, monkeypatch):
    """子进程 stdout/stderr 必须落盘到 logs/daily_YYYYMMDD_console.log。"""
    monkeypatch.setattr(du, 'CONSOLE_LOG_DIR', tmp_path)
    code = 'import sys; print("child-out"); print("child-err", file=sys.stderr)'

    rc = du._run_module([sys.executable, '-c', code], 'probe')

    assert rc == 0
    text = (tmp_path / f'daily_{date.today():%Y%m%d}_console.log').read_text(
        encoding='utf-8')
    assert 'child-out' in text and 'child-err' in text


def test_acquire_lock_alerts_unfinished_run(tmp_path, monkeypatch):
    """锁在 + pid 已死 + 日志无 run_end → 写 stale_lock_unfinished_run 告警后接管。"""
    lock = tmp_path / 'daily_update.lock'
    log_file = tmp_path / 'daily_update.log'
    lock.write_text(json.dumps({'pid': 424242, 'started_at': '2026-11-25T16:11:00'}),
                    encoding='utf-8')
    log_file.write_text(
        json.dumps({'event': 'run_start', 'pid': 424242, 'argv': ['--apply']}) + '\n'
        + json.dumps({'event': 'step_start', 'step': 'build', 'pid': 424242}) + '\n',
        encoding='utf-8')
    monkeypatch.setattr(du, 'LOCK_PATH', lock)
    monkeypatch.setattr(du, 'DAILY_LOG', log_file)
    monkeypatch.setattr(du, '_pid_alive', lambda pid: False)

    acquired = du._acquire_lock({'run_id': 'r-test', 'pid': 424242})

    assert acquired == lock and lock.is_file()
    events = [json.loads(line) for line in log_file.read_text(
        encoding='utf-8').splitlines() if line.strip()]
    alerts = [item for item in events if item.get('event') == 'stale_lock_unfinished_run']
    assert len(alerts) == 1
    assert alerts[0]['pid'] == 424242
    assert alerts[0]['lock_mtime'] != '?'
    assert alerts[0]['last_event'].get('event') == 'step_start'


# ----------------------------------------------------------------------
# 2026-11-26：被活跃锁挡下必须留痕（可区分「没跑」与「被挡」）
# ----------------------------------------------------------------------
def test_acquire_lock_blocked_logs_event(tmp_path, monkeypatch):
    """活跃锁挡下时写 lock_blocked（持锁 pid / 锁 mtime / 目标交易日），再退出。"""
    lock = tmp_path / 'daily_update.lock'
    log_file = tmp_path / 'daily_update.log'
    # 时间戳必须相对当前：写死历史时刻会在 12h 后越过陈旧锁阈值（LOCK_MAX_AGE_HOURS），
    # 被归档接管而不再抛 SystemExit（2026-11-27 实测该用例随时间失效）。
    started_at = (datetime.now() - timedelta(hours=1)).isoformat(timespec='seconds')
    lock.write_text(json.dumps({'pid': 4242, 'started_at': started_at}),
                    encoding='utf-8')
    monkeypatch.setattr(du, 'LOCK_PATH', lock)
    monkeypatch.setattr(du, 'DAILY_LOG', log_file)
    monkeypatch.setattr(du, '_pid_alive', lambda pid: True)

    with pytest.raises(SystemExit) as excinfo:
        du._acquire_lock({'run_id': 'r-test'}, target='2026-11-26')
    assert '已有数据更新进程在运行' in str(excinfo.value)

    events = [json.loads(line) for line in log_file.read_text(
        encoding='utf-8').splitlines() if line.strip()]
    blocked = [item for item in events if item.get('event') == 'lock_blocked']
    assert len(blocked) == 1
    assert blocked[0]['holder_pid'] == 4242
    assert blocked[0]['pid'] == os.getpid()
    assert blocked[0]['lock_mtime'] != '?'
    assert blocked[0]['target_date'] == '2026-11-26'
    assert lock.is_file(), '被挡时不得归档/删除他人持有的锁'


def test_acquire_lock_refuses_takeover_when_alive_but_over_age(tmp_path, monkeypatch):
    """持锁进程仍存活但超龄：不自动接管，抛 SystemExit 并留 lock_blocked(over_age)。"""
    lock = tmp_path / 'daily_update.lock'
    log_file = tmp_path / 'daily_update.log'
    started_at = (datetime.now() - timedelta(hours=du.LOCK_MAX_AGE_HOURS + 1)
                  ).isoformat(timespec='seconds')
    lock.write_text(json.dumps({'pid': 4242, 'started_at': started_at}),
                    encoding='utf-8')
    monkeypatch.setattr(du, 'LOCK_PATH', lock)
    monkeypatch.setattr(du, 'DAILY_LOG', log_file)
    monkeypatch.setattr(du, '_pid_alive', lambda pid: True)

    with pytest.raises(SystemExit) as excinfo:
        du._acquire_lock({'run_id': 'r-test'}, target='2026-12-10')
    assert '--force-takeover' in str(excinfo.value)

    assert lock.is_file(), '超龄且存活时不得归档接管'
    assert json.loads(lock.read_text(encoding='utf-8'))['pid'] == 4242
    events = [json.loads(line) for line in log_file.read_text(
        encoding='utf-8').splitlines() if line.strip()]
    blocked = [item for item in events if item.get('event') == 'lock_blocked']
    assert len(blocked) == 1
    assert blocked[0]['holder_pid'] == 4242
    assert blocked[0]['over_age'] is True
    assert not [item for item in events if item.get('event') == 'stale_lock']


def test_acquire_lock_force_takeover_records_holder_pid(tmp_path, monkeypatch):
    """显式 --force-takeover：归档仍存活者的锁并接管，日志写明原持有者 pid 与原因。"""
    lock = tmp_path / 'daily_update.lock'
    log_file = tmp_path / 'daily_update.log'
    started_at = (datetime.now() - timedelta(hours=du.LOCK_MAX_AGE_HOURS + 1)
                  ).isoformat(timespec='seconds')
    lock.write_text(json.dumps({'pid': 4242, 'started_at': started_at}),
                    encoding='utf-8')
    monkeypatch.setattr(du, 'LOCK_PATH', lock)
    monkeypatch.setattr(du, 'DAILY_LOG', log_file)
    monkeypatch.setattr(du, '_pid_alive', lambda pid: True)

    acquired = du._acquire_lock({'run_id': 'r-test', 'pid': os.getpid()},
                                target='2026-12-10', force_takeover=True)

    assert acquired == lock and json.loads(
        lock.read_text(encoding='utf-8'))['pid'] == os.getpid()
    events = [json.loads(line) for line in log_file.read_text(
        encoding='utf-8').splitlines() if line.strip()]
    forced = [item for item in events if item.get('event') == 'lock_force_takeover']
    assert len(forced) == 1
    assert forced[0]['holder_pid'] == 4242
    assert forced[0]['holder_started_at'] == started_at
    assert forced[0]['over_age'] is True
    assert forced[0]['reason'] == '--force-takeover（调用方确认原持有者已卡死）'
    assert list(tmp_path.glob('daily_update.lock.stale.*')), '原锁须归档留痕'


def test_release_lock_keeps_new_holders_lock_after_takeover(tmp_path, monkeypatch):
    """接管后原进程退出不得删新锁：只删自己持有的锁（pid + run_id 双重校验）。"""
    lock = tmp_path / 'daily_update.lock'
    log_file = tmp_path / 'daily_update.log'
    started_at = (datetime.now() - timedelta(hours=du.LOCK_MAX_AGE_HOURS + 1)
                  ).isoformat(timespec='seconds')
    lock.write_text(json.dumps({'pid': 4242, 'started_at': started_at}),
                    encoding='utf-8')
    monkeypatch.setattr(du, 'LOCK_PATH', lock)
    monkeypatch.setattr(du, 'DAILY_LOG', log_file)
    monkeypatch.setattr(du, '_pid_alive', lambda pid: True)

    new_token = {'run_id': 'run-new', 'pid': os.getpid(),
                 'started_at': datetime.now().isoformat(timespec='seconds')}
    acquired = du._acquire_lock(new_token, target='2026-12-18', force_takeover=True)
    assert json.loads(acquired.read_text(encoding='utf-8'))['run_id'] == 'run-new'

    # 原持有者（pid 4242）在 finally 里退出：pid 不符，不得删新锁
    du._release_lock(acquired, {'run_id': 'run-old', 'pid': 4242,
                                'started_at': started_at})
    # 同一 pid 的另一次运行（pid 复用）：run_id 不符，同样不删
    du._release_lock(acquired, {'run_id': 'run-old', 'pid': os.getpid(),
                                'started_at': started_at})
    assert acquired.is_file(), '非自己持有的锁必须保留'
    assert json.loads(acquired.read_text(encoding='utf-8'))['run_id'] == 'run-new'

    events = [json.loads(line) for line in log_file.read_text(
        encoding='utf-8').splitlines() if line.strip()]
    skipped = [item for item in events if item.get('event') == 'lock_release_skipped']
    assert len(skipped) == 2
    assert all('run_id' in item['reason'] for item in skipped)
    assert not [item for item in events if item.get('event') == 'lock_released']

    # 真正的持有者自己释放才删
    du._release_lock(acquired, new_token)
    assert not acquired.exists()


def test_release_lock_keeps_lock_held_by_other_pid(tmp_path, monkeypatch):
    """锁内 pid 不是本进程（已被接管）→ 保留文件并记录 pid 不符。"""
    lock = tmp_path / 'daily_update.lock'
    log_file = tmp_path / 'daily_update.log'
    lock.write_text(json.dumps({'pid': 4242, 'started_at': '2026-12-18T08:00:00',
                                'run_id': 'run-other'}), encoding='utf-8')
    monkeypatch.setattr(du, 'LOCK_PATH', lock)
    monkeypatch.setattr(du, 'DAILY_LOG', log_file)

    du._release_lock(lock, {'run_id': 'run-old', 'pid': 4242,
                            'started_at': '2026-12-18T08:00:00'})

    assert lock.is_file()
    events = [json.loads(line) for line in log_file.read_text(
        encoding='utf-8').splitlines() if line.strip()]
    assert [item['event'] for item in events] == ['lock_release_skipped']
    assert '4242' in events[0]['reason'] and events[0]['holder_pid'] == 4242


def test_release_lock_keeps_unreadable_lock(tmp_path, monkeypatch):
    """锁内容不可解析时无法确认持有者 → 保留文件并告警，不做「猜着删」。"""
    lock = tmp_path / 'daily_update.lock'
    log_file = tmp_path / 'daily_update.log'
    lock.write_text('{not-json', encoding='utf-8')
    monkeypatch.setattr(du, 'LOCK_PATH', lock)
    monkeypatch.setattr(du, 'DAILY_LOG', log_file)

    du._release_lock(lock)

    assert lock.is_file()
    events = [json.loads(line) for line in log_file.read_text(
        encoding='utf-8').splitlines() if line.strip()]
    assert [item['event'] for item in events] == ['lock_release_skipped']


# ----------------------------------------------------------------------
# 2026-11-26：月度分红跳过必须留痕（未到期 / 超时）
# ----------------------------------------------------------------------
def _dividend_args(**overrides) -> types.SimpleNamespace:
    base = {'skip_dividend_monthly': False, 'allow_remote': True,
            'dividend_monthly_days': 28}
    base.update(overrides)
    return types.SimpleNamespace(**base)


def _dividend_plan(latest: date = date(2026, 11, 26)) -> types.SimpleNamespace:
    return types.SimpleNamespace(latest=latest, expected=set())


def _read_events(log_file) -> list[dict]:
    return [json.loads(line) for line in log_file.read_text(
        encoding='utf-8').splitlines() if line.strip()]


def test_dividend_monthly_not_due_logs_event(tmp_path, monkeypatch):
    """未到期跳过：写 dividend_monthly_skip（原因 / 上次成功 / 距今天数）。"""
    log_file = tmp_path / 'daily_update.log'
    monkeypatch.setattr(du, 'DAILY_LOG', log_file)
    monkeypatch.setattr(du, '_dividend_monthly_states', lambda: [
        (tmp_path, {'status': 'done',
                    'updated_at': f'{date.today().isoformat()}T00:00:00'})])

    ok, detail = du._step_dividend_monthly(_dividend_plan(), _dividend_args(dividend_monthly_days=28))

    assert ok is True and '未到期' in detail
    events = [item for item in _read_events(log_file)
              if item.get('event') == 'dividend_monthly_skip']
    assert len(events) == 1
    assert events[0]['reason'] == 'not_due'
    assert events[0]['last_success'] == date.today().isoformat()
    assert events[0]['days_since_success'] == 0
    assert events[0]['target_date'] == '2026-11-26'


def test_dividend_monthly_timeout_logs_event(tmp_path, monkeypatch):
    """超时被杀：写 dividend_monthly_skip（reason=timeout，无成功记录时 days=null）。"""
    log_file = tmp_path / 'daily_update.log'
    monkeypatch.setattr(du, 'DAILY_LOG', log_file)
    monkeypatch.setattr(du, '_dividend_monthly_states', lambda: [])
    monkeypatch.setattr(du, '_run_module', lambda cmd, label, timeout=None: 124)

    ok, _detail = du._step_dividend_monthly(_dividend_plan(), _dividend_args())

    assert ok is False
    events = [item for item in _read_events(log_file)
              if item.get('event') == 'dividend_monthly_skip']
    assert len(events) == 1
    assert events[0]['reason'] == 'timeout'
    assert events[0]['last_success'] is None and events[0]['days_since_success'] is None
    assert events[0]['target_date'] == '2026-11-26'


def test_dividend_monthly_lag_warning_only_when_overdue(tmp_path, monkeypatch):
    """体检告警：滞后超阈值才出 warning 行，未超阈值保持安静。"""
    recent = {'status': 'done', 'updated_at': f'{date.today().isoformat()}T00:00:00'}
    monkeypatch.setattr(du, '_dividend_monthly_states', lambda: [(tmp_path, recent)])
    assert du._dividend_monthly_lag_warning(28) is None

    stale = {'status': 'done',
             'updated_at': f'{(date.today() - timedelta(days=400)).isoformat()}T00:00:00'}
    monkeypatch.setattr(du, '_dividend_monthly_states', lambda: [(tmp_path, stale)])
    line = du._dividend_monthly_lag_warning(28)
    assert line is not None and '[WARNING]' in line and 'dividend_monthly' in line


# ----------------------------------------------------------------------
# 2026-11-26：--detach 脱离父终端（父进程被树杀后子进程仍存活）
# ----------------------------------------------------------------------
@pytest.mark.skipif(os.name != 'nt', reason='进程树脱离验证只在 Windows 有意义')
def test_detached_child_survives_parent_tree_kill(tmp_path):
    """拉起方被 taskkill /F /T 硬杀后，脱离拉起的子进程仍在跑并继续写心跳。"""
    heartbeat = tmp_path / 'heartbeat.txt'
    log_path = tmp_path / 'console.log'
    child_code = (
        'import sys, time\n'
        'path = sys.argv[1]\n'
        'for _ in range(240):\n'
        '    open(path, "a", encoding="utf-8").write("x")\n'
        '    time.sleep(0.5)\n'
    )
    # 全量套件并发时机器负载会把固定窗口吃穿（2026-12-13 实测：中继回报 pid 已用 8s，
    # 子进程解释器启动再被拖慢），因此一律用「每 100ms 复查、总上限 30s」的条件轮询，
    # 不用固定 sleep 放大超时；断言仍是「脱离后仍存活 + 心跳继续增长」。
    def _poll_until(cond, timeout: float = 30.0, interval: float = 0.1) -> bool:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if cond():
                return True
            time.sleep(interval)
        return cond()

    wrapper_code = (
        'import sys, time\n'
        'from pathlib import Path\n'
        'from tools import daily_update as du\n'
        f'pid = du._spawn_detached([sys.executable, "-c", {child_code!r}, '
        f'{str(heartbeat)!r}], Path({str(log_path)!r}))\n'
        'print(pid, flush=True)\n'
        'time.sleep(120)\n'
    )
    # 子进程会 import daily_update 并打中文日志；Windows 控制台默认 GBK 输出、
    # 父侧读取按 UTF-8 解码会在 reader 线程抛 UnicodeDecodeError，把「中继没回报
    # pid」伪装成超时。统一用 PYTHONUTF8=1 + errors=replace 固定两端编码。
    wrapper_env = {**os.environ, 'PYTHONUTF8': '1'}
    wrapper = subprocess.Popen([sys.executable, '-c', wrapper_code],
                               cwd=str(du.ROOT), stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, text=True,
                               encoding='utf-8', errors='replace', env=wrapper_env)
    pid = 0
    try:
        line = wrapper.stdout.readline().strip()
        assert line.isdigit(), f'中继未回报 pid：{line!r} / {wrapper.stderr.read()[:500]}'
        pid = int(line)
        _poll_until(lambda: heartbeat.is_file() and heartbeat.stat().st_size > 0
                    and du._pid_alive(pid))
        assert du._pid_alive(pid), '脱离拉起的子进程没起来'

        # 模拟 2026-11-25 16:11 的事故：父终端按进程树硬杀拉起方
        subprocess.run(['taskkill', '/F', '/T', '/PID', str(wrapper.pid)],
                       capture_output=True, text=True,
                       encoding='utf-8', errors='replace')
        wrapper.wait(timeout=10)
        before = heartbeat.read_text(encoding='utf-8')
        grew = _poll_until(lambda: len(heartbeat.read_text(encoding='utf-8')) > len(before))

        assert du._pid_alive(pid), '父进程被树杀后子进程也没了（未真正脱离）'
        assert grew, '子进程存活但心跳停了'
    finally:
        if pid:
            subprocess.run(['taskkill', '/F', '/T', '/PID', str(pid)],
                           capture_output=True, text=True,
                           encoding='utf-8', errors='replace')
        if wrapper.poll() is None:
            wrapper.kill()


def test_dataset_writer_registers_parent_manifest(tmp_path):
    """写入方登记必须覆盖父目录 manifest（2026-11-25 那轮的两处预期外改动的根因）。"""
    for rel in ('meta/events/manifest.json', 'meta/financials/manifest.json',
                'meta/registry/standalone_writes.jsonl'):
        assert rel in (du.SIDE_OUTPUTS + du.AUX_EVENTS_OUTPUTS + du.AUX_VALUATION_OUTPUTS)


def test_verify_still_flags_unregistered_change(tmp_path):
    """登记补齐后判据未放宽：未登记的数据件仍报预期外，已登记的不报。"""
    root = tmp_path / 'store'
    (root / 'meta' / 'events').mkdir(parents=True)
    rogue = root / 'meta' / 'events' / 'rogue.parquet'
    rogue.write_bytes(b'abc')
    registered = root / 'meta' / 'events' / 'events.parquet'
    registered.write_bytes(b'def')
    report = du._verify(
        root, {'meta/events/rogue.parquet': 3, 'meta/events/events.parquet': 3},
        {'meta/events/events.parquet', 'meta/events/manifest.json'}, {}, {})
    assert report['unexpected'] == ['meta/events/rogue.parquet']
    assert '预期外改动 meta/events/rogue.parquet' in report['problems']


def test_manifest_step_registers_quotes_manifest(tmp_path, monkeypatch):
    """行情目录总账必须登记为预期写件（2026-11-27 实测：差异 1 件致致命 exit=1）。

    ``quotes/manifest.json`` 由 build 收尾与对账步按磁盘实测回写，没有逐件产者；
    不登记就会被 ``_verify`` 判成「预期外改动」。
    """
    root = tmp_path / 'store'
    shard = root / 'quotes' / 'stock' / 'sh'
    shard.mkdir(parents=True)
    pl.DataFrame({'date': [date(2026, 11, 27)], 'ts_code': ['600000.SH'],
                  'close': [10.0]}).write_parquet(shard / '600000.SH.parquet')
    (root / 'quotes' / 'manifest.json').write_text(
        json.dumps({'files': 0, 'rows': 0, 'bytes': 0}), encoding='utf-8')
    monkeypatch.setattr(du, '_sync_disk_scan_ledger', lambda root: 'stub')
    monkeypatch.setattr(du, 'MANIFEST_FACTS_CACHE', tmp_path / 'facts.json')
    plan = du._Plan(
        root=root, config=types.SimpleNamespace(
            data=types.SimpleNamespace(tdx_data_path=None)),
        store=None, factor_store=None, data_types=['stock'], codes=None,
        latest=date(2026, 11, 27), coverage={}, gaps=[], skipped=[], inputs={},
        expected={'quotes/stock/sh/600000.SH.parquet'}, plan_quote=set(),
        range_label='', marker_ts=0.0)
    args = types.SimpleNamespace(manifest_full_hash=False,
                                 max_gap_days=du.DEFAULT_MAX_GAP_DAYS)

    ok, detail = du._step_manifest(plan, args, {})

    assert du.QUOTES_MANIFEST_REL in plan.expected
    assert '预期外改动' not in detail
    assert ok is True, detail


def test_manifest_step_refreshes_quotes_manifest_after_late_write(tmp_path, monkeypatch):
    """build 收尾回写后 futures 又追加行情：对账步必须再按磁盘回写总账。

    复刻 2026-11-27：build 收尾时总账 rows=1，之后第 6 步追加 1 个合约的当日 bar，
    磁盘已经是 2 行；manifest 步若不按磁盘再回写一次，总账会永久落后（153,896 vs
    153,956），``_verify`` 会把差异判成致命失败。
    """
    root = tmp_path / 'store'
    stock = root / 'quotes' / 'stock' / 'sh'
    stock.mkdir(parents=True)
    pl.DataFrame({'date': [date(2026, 11, 27)], 'ts_code': ['600000.SH'],
                  'close': [10.0]}).write_parquet(stock / '600000.SH.parquet')
    futures = root / 'quotes' / 'futures' / 'cffex'
    futures.mkdir(parents=True)
    pl.DataFrame({'trade_date': ['20261127'], 'ts_code': ['IF2412'],
                  'close': [4000.0]}).write_parquet(futures / 'IF2412.parquet')
    # build 收尾时刻的总账快照：只统计到个股那 1 行（futures 尚未写入）
    (root / 'quotes' / 'manifest.json').write_text(
        json.dumps({
            'files': 1, 'rows': 1, 'bytes': 0,
            'universe': {'stock': {
                'files': 1, 'rows': 1, 'bytes': 0,
                'markets_detail': {'sh': {'files': 1, 'rows': 1, 'bytes': 0}}}},
        }), encoding='utf-8')
    monkeypatch.setattr(du, '_sync_disk_scan_ledger', lambda root: 'stub')
    monkeypatch.setattr(du, 'MANIFEST_FACTS_CACHE', tmp_path / 'facts.json')
    plan = du._Plan(
        root=root, config=types.SimpleNamespace(
            data=types.SimpleNamespace(tdx_data_path=None)),
        store=None, factor_store=None, data_types=['stock'], codes=None,
        latest=date(2026, 11, 27), coverage={}, gaps=[], skipped=[], inputs={},
        expected={'quotes/stock/sh/600000.SH.parquet',
                  'quotes/futures/cffex/IF2412.parquet'},
        plan_quote=set(), range_label='', marker_ts=0.0)
    args = types.SimpleNamespace(manifest_full_hash=False,
                                 max_gap_days=du.DEFAULT_MAX_GAP_DAYS)

    ok, detail = du._step_manifest(plan, args, {})

    payload = json.loads((root / 'quotes' / 'manifest.json').read_text(encoding='utf-8'))
    assert payload['rows'] == 2
    assert payload['universe']['futures']['rows'] == 1
    assert du._summary_problems(root) == []
    assert ok is True, detail


def test_factors_manifest_totals_refreshed_after_late_factor_panel(tmp_path):
    """因子面板晚写后，目录 manifest 的 totals 必须随条目一起重算。

    复刻 2026-12-01/12-02：``factor_panel`` 在 factors/manifest.json 生成之后追加
    当日截面，``_refresh`` 只回写条目不动 totals，回写校验步判「汇总与条目求和不符」
    致命失败。这里断言 ``_refresh`` 后 totals 与 parquet 条目求和一致。
    """
    from src.data.manifest_refresh import sha256_file

    root = tmp_path / 'store'
    factors = root / 'factors'
    factors.mkdir(parents=True)
    pl.DataFrame({'ts_code': ['600000.SH']}).write_parquet(
        factors / 'factor_panel.parquet')
    (factors / 'factor_panel.manifest.json').write_text('{"rows": 1}', encoding='utf-8')
    (factors / 'manifest.json').write_text(json.dumps({
        'files': {
            'factor_panel.parquet': {'kind': 'parquet', 'rows': 0, 'bytes': 0},
            'factor_panel.manifest.json': {'kind': 'state', 'sha256': 'stale'},
        },
        'totals': {'parquet_files': 1, 'other_files': 1, 'rows': 0, 'bytes': 0},
    }, ensure_ascii=False), encoding='utf-8')

    du._refresh(root, {'factors/factor_panel.parquet': 1,
                       'factors/factor_panel.manifest.json': 1})

    payload = json.loads((factors / 'manifest.json').read_text(encoding='utf-8'))
    assert payload['totals']['rows'] == 1
    assert payload['totals']['bytes'] == (factors / 'factor_panel.parquet').stat().st_size
    assert payload['files']['factor_panel.manifest.json']['sha256'] == sha256_file(
        factors / 'factor_panel.manifest.json')
    assert du._summary_problems(root) == []


def test_summary_problems_rejects_stale_factors_totals(tmp_path):
    """汇总字段与条目求和不等即报错（构造坏样本，断言校验失败而非静默）。"""
    root = tmp_path / 'store'
    factors = root / 'factors'
    factors.mkdir(parents=True)
    pl.DataFrame({'ts_code': ['600000.SH', '000001.SZ']}).write_parquet(
        factors / 'factor_panel.parquet')
    (factors / 'meta.json').write_text('{}', encoding='utf-8')
    (factors / 'manifest.json').write_text(json.dumps({
        'files': {
            'factor_panel.parquet': {'kind': 'parquet', 'rows': 2, 'bytes': 100},
            'meta.json': {'kind': 'state', 'bytes': 2},
        },
        'totals': {'parquet_files': 2, 'other_files': 0, 'rows': 1, 'bytes': 100},
    }, ensure_ascii=False), encoding='utf-8')

    problems = du._summary_problems(root)

    assert any('totals.rows' in item for item in problems)
    assert any('totals.parquet_files' in item for item in problems)
    assert any('totals.other_files' in item for item in problems)


def test_register_manifest_files_keeps_totals_in_sync(tmp_path):
    """补登新条目后 totals 按条目现算，不得停在补登前（2026-12-01/12-02 缺陷）。"""
    from src.data.manifest_refresh import register_manifest_files

    root = tmp_path / 'store'
    factors = root / 'factors'
    factors.mkdir(parents=True)
    pl.DataFrame({'ts_code': ['600000.SH']}).write_parquet(factors / 'a.parquet')
    pl.DataFrame({'ts_code': ['600000.SH', '000001.SZ']}).write_parquet(
        factors / 'b.parquet')
    manifest = factors / 'manifest.json'
    manifest.write_text(json.dumps({
        'files': {'a.parquet': {'kind': 'parquet', 'rows': 1, 'bytes': 1}},
        'totals': {'parquet_files': 1, 'other_files': 0, 'rows': 1, 'bytes': 1},
    }, ensure_ascii=False), encoding='utf-8')

    register_manifest_files(manifest, root, [factors / 'b.parquet'])

    payload = json.loads(manifest.read_text(encoding='utf-8'))
    assert payload['totals']['parquet_files'] == 2
    assert payload['totals']['rows'] == 3
    # 已有条目 bytes 保持登记值（补登只追加），新增件按实测计入
    assert payload['totals']['bytes'] == 1 + (factors / 'b.parquet').stat().st_size
    assert du._summary_problems(root) == []


def test_sidecar_refresh_summary_only_on_formal_store(tmp_path, monkeypatch):
    """侧车回写只在正式库记 1 条汇总；非正式 store、0 件都不落台账（2026-11-28 B 项）。"""
    from src.data import changelog

    ledger = tmp_path / 'logs' / 'data_changelog.csv'
    monkeypatch.setattr(changelog, 'changelog_path', lambda: ledger)
    store = tmp_path / 'store'

    du._record_sidecar_refresh(3, datetime(2026, 11, 28, 9, 0, 0),
                               datetime(2026, 11, 28, 9, 0, 4), store)
    assert not ledger.exists(), '临时 store 不在正式层，不应出现汇总行'

    monkeypatch.setattr(du, '_in_formal_store', lambda root: True)
    du._record_sidecar_refresh(3, datetime(2026, 11, 28, 9, 0, 0),
                               datetime(2026, 11, 28, 9, 0, 4), store)
    rows = changelog.read_events(ledger)
    assert len(rows) == 1
    assert rows[0]['path'] == 'data/local_store'
    assert rows[0]['action'] == 'update'
    assert '3 件' in rows[0]['reason']
    assert '09:00:00~09:00:04' in rows[0]['reason']

    du._record_sidecar_refresh(0, datetime.now(), datetime.now(), store)
    assert len(changelog.read_events(ledger)) == 1, '0 件不落汇总行'


def test_valuation_timeout_scales_with_pending_days(tmp_path, monkeypatch):
    """估值步硬超时按待补交易日数缩放；批量路径一天一页，日增量应回落到基础段。"""
    root = tmp_path / 'store'
    (root / 'meta' / 'financials').mkdir(parents=True)
    pl.DataFrame({'ts_code': ['600000.SH', '000001.SZ'],
                  'trade_date': [date(2026, 11, 26)] * 2},
                 schema={'ts_code': pl.String, 'trade_date': pl.Date}).write_parquet(
        root / 'meta' / 'financials' / 'valuation_daily.parquet')
    captured: dict[str, object] = {}

    def _fake_run(cmd, label, timeout=None, **_kwargs):
        captured['timeout'] = timeout
        return 0

    monkeypatch.setattr(du, '_run_module', _fake_run)
    plan = types.SimpleNamespace(root=root, latest=date(2026, 11, 27))
    args = types.SimpleNamespace(skip_valuation=False, allow_remote=True)

    _ok, detail = du._run_valuation(plan, args)

    expected = du.VALUATION_TIMEOUT_BASE + int(1 * du.VALUATION_SECONDS_PER_DAY)
    assert captured['timeout'] == expected
    assert '待补 1 个交易日' in detail


def test_valuation_timeout_budget_bounds():
    """预算的上下界：待补天数不可知取上限，零待采取基础段，超量被上限截断。"""
    assert du._valuation_timeout_budget(None) == du.VALUATION_TIMEOUT_MAX
    assert du._valuation_timeout_budget(0) == du.VALUATION_TIMEOUT_BASE
    assert du._valuation_timeout_budget(10) == (
        du.VALUATION_TIMEOUT_BASE + int(10 * du.VALUATION_SECONDS_PER_DAY))
    assert du._valuation_timeout_budget(100_000) == du.VALUATION_TIMEOUT_MAX


def test_sync_disk_scan_ledger_only_touches_backfilled_entries(tmp_path, monkeypatch):
    """只刷新 evidence=disk_scan 的登记：受控写入的数据集 writer 记录不被覆盖。"""
    root = tmp_path / 'store'
    registry = root / 'meta' / 'registry'
    registry.mkdir(parents=True)
    (registry / 'auto_register.json').write_text(json.dumps({'version': 1, 'datasets': {
        'quotes_stock': {'last_write': {'evidence': 'disk_scan'}},
        'events': {'last_write': {'evidence': 'write_dataset'}},
    }}), encoding='utf-8')
    captured: dict[str, list[str]] = {}

    def _fake_run(cmd, label, timeout=None):
        captured['cmd'] = cmd
        return 0

    monkeypatch.setattr(du, '_run_module', _fake_run)
    detail = du._sync_disk_scan_ledger(root)

    assert captured['cmd'][-3:] == ['--only', 'quotes_stock', '--force']
    assert detail == '1 个 rc=0'


# ----------------------------------------------------------------------
# 2026-11-26：--detach 启动失败必须返回非零（并留 detach_failed）
# ----------------------------------------------------------------------
def _detach_stub(monkeypatch, tmp_path, pid: int):
    log_file = tmp_path / 'daily_update.log'
    monkeypatch.setattr(du, 'DAILY_LOG', log_file)
    monkeypatch.setattr(du, '_spawn_detached', lambda cmd, log_path: pid)
    monkeypatch.setattr(du, '_console_log_path', lambda day=None: tmp_path / 'console.log')
    return log_file


def test_detach_without_pid_returns_nonzero(tmp_path, monkeypatch):
    """中继没回报 pid：写 detach_failed(no_pid) 并返回非零，不能静默成功。"""
    log_file = _detach_stub(monkeypatch, tmp_path, 0)
    monkeypatch.setattr(du, '_pid_alive', lambda pid: True)

    assert du.main(['--detach', '--apply']) == 3

    failed = [e for e in _read_events(log_file) if e.get('event') == 'detach_failed']
    assert len(failed) == 1
    assert failed[0]['reason'] == 'no_pid' and failed[0]['pid'] == 0


def test_detach_start_check_waits_ten_seconds_and_fails(tmp_path, monkeypatch):
    """默认自检窗口 10 秒；窗口内无 run_start 且仍存活 → 记 detach_failed 并非零。"""
    log_file = _detach_stub(monkeypatch, tmp_path, 777)
    monkeypatch.setattr(du, '_pid_alive', lambda pid: True)
    monkeypatch.setattr(du, 'DETACH_START_CHECK_SECONDS', 0.0)

    assert du.main(['--detach', '--apply']) == 3

    failed = [e for e in _read_events(log_file) if e.get('event') == 'detach_failed']
    assert len(failed) == 1
    assert failed[0]['pid'] == 777 and 'run_start' in failed[0]['reason']


def test_detach_window_default_is_ten_seconds():
    assert du.DETACH_START_CHECK_SECONDS == 10.0


def test_detach_passes_when_run_start_seen(tmp_path, monkeypatch):
    log_file = _detach_stub(monkeypatch, tmp_path, 777)
    log_file.write_text(json.dumps({'event': 'run_start', 'pid': 777}) + '\n',
                        encoding='utf-8')
    monkeypatch.setattr(du, '_pid_alive', lambda pid: True)

    assert du.main(['--detach', '--apply']) == 0
    assert not [e for e in _read_events(log_file) if e.get('event') == 'detach_failed']


def test_detach_not_misjudged_when_child_finished_within_window(tmp_path, monkeypatch):
    """子进程 10 秒内正常跑完（已退出但有 run_start/run_end）不得判启动失败。"""
    log_file = _detach_stub(monkeypatch, tmp_path, 777)
    log_file.write_text(
        json.dumps({'event': 'run_start', 'pid': 777}) + '\n'
        + json.dumps({'event': 'run_end', 'pid': 777, 'exit': 0}) + '\n',
        encoding='utf-8')
    monkeypatch.setattr(du, '_pid_alive', lambda pid: False)

    assert du.main(['--detach', '--apply']) == 0
    assert not [e for e in _read_events(log_file) if e.get('event') == 'detach_failed']


# ----------------------------------------------------------------------
# 2026-11-26：非致命步骤失败落进 run_end（只记录、不改退出码）
# ----------------------------------------------------------------------
def test_run_end_records_failed_noncritical(tmp_path, monkeypatch):
    log_file = tmp_path / 'daily_update.log'
    monkeypatch.setattr(du, 'DAILY_LOG', log_file)
    monkeypatch.setattr(du, '_write_staging', lambda *args, **kwargs: None)
    monkeypatch.setattr(du, '_mark_applied', lambda *args, **kwargs: None)
    monkeypatch.setattr(du, '_print_run_summary', lambda *args, **kwargs: 0)
    monkeypatch.setattr(du, '_run_tdx_download', lambda plan, args: (True, 'ok'))
    steps = [
        ('suspension', '停复牌日表', False, lambda: (False, 'rc=7')),
        ('breadth', '市场宽度', False, lambda: (True, 'ok')),
    ]
    monkeypatch.setattr(du, '_step_list', lambda plan, args, state: steps)
    plan = types.SimpleNamespace(latest=date(2026, 11, 26), gaps=[], inputs={},
                                 range_label='')
    args = types.SimpleNamespace(batch='t', target_holdings=False, capital=1e9)

    assert du._run_apply(plan, args) == 0

    end = [e for e in _read_events(log_file) if e.get('event') == 'run_end'][0]
    assert end['exit'] == 0, '非致命失败不得改退出码'
    assert end['failed'] == ['suspension']
    assert end['failed_noncritical'] == [
        {'step': 'suspension', 'name': '停复牌日表', 'exit': 7}]


def test_tdx_download_failure_degrades_and_continues(tmp_path, monkeypatch):
    """第 0 步重试后仍失败：留告警并降级继续，不整条退出、不跳过全部步骤。"""
    monkeypatch.setattr(du, 'DAILY_LOG', tmp_path / 'daily_update.log')
    calls: list[str] = []
    monkeypatch.setattr(du, '_write_staging',
                        lambda *args, **kwargs: calls.append('staging'))
    monkeypatch.setattr(du, '_mark_applied', lambda *args, **kwargs: None)
    monkeypatch.setattr(du, '_print_run_summary', lambda *args, **kwargs: 0)
    monkeypatch.setattr(du, '_run_steps',
                        lambda steps, state, **kwargs: (calls.append('steps'), [])[1])
    monkeypatch.setattr(
        du, '_unique_batch_dir', lambda base: tmp_path / '_staging' / base)
    monkeypatch.setattr(du, '_step_list', lambda plan, args, state: [
        ('manifest', 'manifest 回写与校验', True, lambda: (True, 'ok'))])
    monkeypatch.setattr(
        du, '_run_tdx_download',
        lambda plan, args: (False, '第 1 次：open_dialog 失败；第 2 次：open_dialog 失败'))
    plan = types.SimpleNamespace(latest=date(2026, 12, 1), gaps=[], inputs={},
                                 range_label='', config=None)
    args = types.SimpleNamespace(batch='t', target_holdings=False, capital=1e9,
                                 tdx_download=True)

    assert du._run_apply(plan, args) == 1
    assert calls == ['staging', 'steps'], '降级后仍要执行后续步骤'

    events = _read_events(tmp_path / 'daily_update.log')
    degraded = [e for e in events if e.get('event') == 'tdx_download_degraded']
    assert len(degraded) == 1
    assert degraded[0]['action'] == 'continue_without_fresh_tdx'
    assert 'open_dialog' in degraded[0]['reason']
    end = [e for e in events if e.get('event') == 'run_end'][0]
    assert end['exit'] == 1
    assert end['degraded']


def test_tdx_download_retries_once_before_failing(tmp_path, monkeypatch):
    """失败自动重试 1 次：共调用两次下载，第二次成功即返回成功。"""
    monkeypatch.setattr(du, 'DAILY_LOG', tmp_path / 'daily_update.log')
    monkeypatch.setattr(du, 'TDX_DOWNLOAD_RETRY_SLEEP_SECONDS', 0.0)
    attempts: list[int] = []

    def fake_once(plan, args):
        attempts.append(len(attempts) + 1)
        if len(attempts) == 1:
            return False, '第 1 次失败'
        return True, '第 2 次通过'

    monkeypatch.setattr(du, '_tdx_download_once', fake_once)
    plan = types.SimpleNamespace(latest=date(2026, 12, 2))
    ok, detail = du._run_tdx_download(plan, types.SimpleNamespace())

    assert ok is True
    assert detail == '第 2 次通过'
    assert attempts == [1, 2]


def test_unique_batch_dir_prechecks_and_appends_suffix(tmp_path, monkeypatch):
    """同批次目录已存在时自动追加 _2/_3…，保证同一天重跑不被旧批次挡住。"""
    monkeypatch.setattr(du, 'ROOT', tmp_path)
    base = tmp_path / '_staging' / 'daily_20261202'
    base.mkdir(parents=True)

    assert du._unique_batch_dir('daily_20261202') == tmp_path / '_staging' / 'daily_20261202_2'
    (tmp_path / '_staging' / 'daily_20261202_2').mkdir()
    assert du._unique_batch_dir('daily_20261202') == tmp_path / '_staging' / 'daily_20261202_3'
    assert du._unique_batch_dir('daily_20261203') == tmp_path / '_staging' / 'daily_20261203'


def test_noncritical_failure_enters_health_warning_lines():
    """体检既有 warning 通道汇总：出 WARNING 行且不改 error 计数口径。"""
    state = {'failed_noncritical': [{'step': 'suspension', 'name': '停复牌日表',
                                     'exit': 7, 'detail': 'rc=7'}]}
    lines = du._noncritical_warning_lines(state)
    assert len(lines) == 1
    assert '[WARNING]' in lines[0] and 'suspension' in lines[0] and 'exit=7' in lines[0]
    assert du._noncritical_warning_lines({}) == []


def test_noncritical_warning_line_keeps_step_detail():
    """只写退出码会把唯一有效信息丢掉：detail 必须进 WARNING 行。

    todo_scan 这类步骤没有子进程退出码，detail（「新增 16（疑似A 10）」）是
    收尾汇总里唯一能看出「发生了什么」的内容，不能被 exit=? 顶掉。
    """
    state = {'failed_noncritical': [{
        'step': 'todo_scan', 'name': '待办扫描', 'exit': None,
        'detail': '新增 16（疑似A 10） / 状态变化 2 / 已消失 1'}]}
    line = du._noncritical_warning_lines(state)[0]
    assert 'todo_scan' in line and '新增 16（疑似A 10）' in line
    assert 'exit=?' not in line


def test_todo_scan_suspected_a_is_warning_status_not_failed():
    """命中疑似 A 属「待人工看」而不是流程故障：状态记 warning，仍不改退出码。"""
    outcome = du._StepOutcome('todo_scan', '待办扫描', critical=False,
                              ok=False, detail='新增 2（疑似A 1）', seconds=0.1)
    assert outcome.status == 'warning'
    assert {key: critical for key, _, critical in du.STEP_PLAN}['todo_scan'] is False


# ----------------------------------------------------------------------
# 2026-11-26：批次被拒必须留痕（batch_rejected 可检索）
# ----------------------------------------------------------------------
def test_batch_rejected_already_applied_logs_event(tmp_path, monkeypatch):
    log_file = tmp_path / 'daily_update.log'
    monkeypatch.setattr(du, 'DAILY_LOG', log_file)
    batch_dir = tmp_path / '_staging' / 'daily_20261126'
    batch_dir.mkdir(parents=True)
    (batch_dir / 'input_set.json').write_text(json.dumps(
        {'status': 'applied', 'applied_at': '2026-11-26T09:00:00'}), encoding='utf-8')

    with pytest.raises(SystemExit):
        du._write_staging(batch_dir, [], {'input_hash': 'abc'})

    rejected = [e for e in _read_events(log_file) if e.get('event') == 'batch_rejected']
    assert len(rejected) == 1
    assert rejected[0]['batch'] == 'daily_20261126'
    assert rejected[0]['reason'] == 'already_applied'
    assert '已于' in rejected[0]['detail']


def test_batch_rejected_input_hash_mismatch_logs_event(tmp_path, monkeypatch):
    log_file = tmp_path / 'daily_update.log'
    monkeypatch.setattr(du, 'DAILY_LOG', log_file)
    batch_dir = tmp_path / '_staging' / 'b2'
    batch_dir.mkdir(parents=True)
    (batch_dir / 'input_set.json').write_text(json.dumps(
        {'status': 'planned', 'input_hash': 'old'}), encoding='utf-8')

    with pytest.raises(SystemExit):
        du._write_staging(batch_dir, [], {'input_hash': 'new'})

    rejected = [e for e in _read_events(log_file) if e.get('event') == 'batch_rejected']
    assert len(rejected) == 1
    assert rejected[0]['reason'] == 'input_hash_mismatch'
    assert rejected[0]['existing_input_hash'] == 'old'
    assert rejected[0]['input_hash'] == 'new'


# ----------------------------------------------------------------------
# 2026-12-04：尾缺口自动补偿（申万行业指数验证链路）
# ----------------------------------------------------------------------
def test_tail_gap_registered_retried_once_then_closed(tmp_path, monkeypatch):
    """登记 → 每次实际抓取如实累加观测次数 → 源端补齐后销号并写事件；不改数据、不判失败。"""
    monkeypatch.setattr(du, 'ROOT', tmp_path)
    monkeypatch.setattr(du, 'DAILY_LOG', tmp_path / 'daily_update.log')
    filled = {'start': None, 'end': None, 'rows': 0, 'dates': []}
    gap = {'start': '2026-12-04', 'end': '2026-12-04', 'rows': 1,
           'dates': ['2026-12-04']}
    # 三次抓取仍缺（第 2 次转 source_lag，第 3 次必须继续如实累加），第 4 次补齐销号。
    summaries = iter([gap, gap, gap, filled])

    def fake_run(cmd, label, timeout=None, **_kwargs):
        payload = next(summaries)
        path = Path(cmd[cmd.index('--summary-json') + 1])
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps({
            'added_rows': 0, 'codes_added': 0, 'local_last': '2026-12-04',
            'source_last': '2026-12-03' if payload['rows'] else '2026-12-04',
            'tail_gap': payload,
        }, ensure_ascii=False), encoding='utf-8')
        return 0

    monkeypatch.setattr(du, '_run_module', fake_run)
    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 12, 4), expected=set())
    args = types.SimpleNamespace(skip_sw_index=False, allow_remote=True)
    registry = tmp_path / du.TAIL_GAP_REGISTRY_REL

    ok, detail = du._step_sw_index(plan, args)
    assert ok is True and '已登记' in detail
    entry = json.loads(registry.read_text(encoding='utf-8'))['pending']['sw_industry_index']
    assert entry['attempts'] == 1 and entry['status'] == 'pending'

    ok, detail = du._step_sw_index(plan, args)
    assert ok is True and '源端按 T+1 发布' in detail
    entry = json.loads(registry.read_text(encoding='utf-8'))['pending']['sw_industry_index']
    assert entry['attempts'] == 2 and entry['status'] == 'source_lag'

    # source_lag 之后仍每次实际抓取 +1，attempts 不得停在 2。
    ok, detail = du._step_sw_index(plan, args)
    assert ok is True and '源端按 T+1 发布' in detail
    entry = json.loads(registry.read_text(encoding='utf-8'))['pending']['sw_industry_index']
    assert entry['attempts'] == 3 and entry['status'] == 'source_lag'

    ok, detail = du._step_sw_index(plan, args)
    assert ok is True and '已补齐并销号' in detail
    payload = json.loads(registry.read_text(encoding='utf-8'))
    assert 'sw_industry_index' not in payload['pending']
    assert payload['closed'][-1]['status'] == 'closed'
    assert payload['closed'][-1]['attempts'] == 3
    assert payload['closed'][-1]['filled_dates'] == ['2026-12-04']

    events = [e['event'] for e in _read_events(tmp_path / 'daily_update.log')]
    assert {'tail_gap_registered', 'tail_gap_retried', 'tail_gap_closed'} <= set(events)


def test_tail_gap_no_registry_when_source_already_latest(tmp_path):
    """无缺口且无历史登记：不写登记表（避免每天产生空文件）。"""
    note = du._track_tail_gap(
        tmp_path, 'sw_industry_index', target=date(2026, 12, 4),
        dataset='quotes/index/sh/801*.parquet',
        gap={'start': None, 'end': None, 'rows': 0, 'dates': []})
    assert note == ''
    assert not (tmp_path / du.TAIL_GAP_REGISTRY_REL).exists()


def test_basic_step_runs_fund_limit_universe_check(monkeypatch):
    """名录步骤必须每次都校验基金幅度派生索引（漂移走非致命告警）。"""
    import src.core.fund_limit_universe as universe

    calls: list[object] = []

    def fake_check(root=None):
        calls.append(root)
        return {'drift': False}

    monkeypatch.setattr(universe, 'check_fund_universe', fake_check)
    monkeypatch.setattr(du, '_basic_due', lambda *_args, **_kwargs: {})
    plan = types.SimpleNamespace(root=Path('data'))
    args = types.SimpleNamespace(skip_basic_refresh=False, basic_refresh_days=1)
    ok, detail = du._step_basic(plan, args)
    assert ok is True
    assert calls == [Path('data')]
    assert 'fund_limit=一致' in detail


def test_basic_step_reports_fund_limit_drift(monkeypatch):
    """派生索引漂移时该步判失败（非致命步骤 → 日更记 warning 但继续跑）。"""
    import src.core.fund_limit_universe as universe

    monkeypatch.setattr(universe, 'check_fund_universe', lambda root=None: {
        'drift': True,
        'missing_chinext': ['159999.SZ'],
        'stale_chinext': [],
        'missing_kechuang': [],
        'stale_kechuang': [],
        'missing_excluded': [],
        'stale_excluded': [],
    })
    monkeypatch.setattr(du, '_basic_due', lambda *_args, **_kwargs: {})
    plan = types.SimpleNamespace(root=Path('data'))
    args = types.SimpleNamespace(skip_basic_refresh=False, basic_refresh_days=1)
    ok, detail = du._step_basic(plan, args)
    assert ok is False
    assert 'fund_limit 漂移' in detail and '--apply' in detail


def test_basic_step_auto_converges_registration_only_drift(monkeypatch):
    """仅来源登记过期（代码集/规则未变）时自动 --apply 收敛，不再每天留告警。"""
    import src.core.fund_limit_universe as universe

    applied: list[object] = []

    monkeypatch.setattr(universe, 'check_fund_universe', lambda root=None: {
        'drift': True,
        'missing_chinext': [],
        'stale_chinext': [],
        'missing_kechuang': [],
        'stale_kechuang': [],
        'missing_excluded': [],
        'stale_excluded': [],
        'source_sha256_match': False,
        'rule_signature_match': True,
    })

    def fake_apply(root=None):
        applied.append(root)
        return Path('fund_limit_codes.py')

    monkeypatch.setattr(universe, 'apply', fake_apply)
    monkeypatch.setattr(du, '_basic_due', lambda *_args, **_kwargs: {})
    plan = types.SimpleNamespace(root=Path('data'))
    args = types.SimpleNamespace(skip_basic_refresh=False, basic_refresh_days=1)
    ok, detail = du._step_basic(plan, args)
    assert ok is True
    assert applied == [Path('data')]
    assert '自动收敛' in detail


def test_basic_step_refreshes_before_universe_check(monkeypatch):
    """必须先刷新 fund/index 名录，再校验派生索引：当日新增 ETF 当轮即可报漂移。"""
    import src.core.fund_limit_universe as universe

    events: list[str] = []
    refreshed = {'done': False}

    def fake_run(cmd, label, timeout=900):
        events.append(label)
        refreshed['done'] = True
        return 0

    def fake_check(root=None):
        assert refreshed['done'], '派生索引校验必须晚于名录刷新'
        return {
            'drift': True,
            'missing_chinext': ['159999.SZ'],
            'stale_chinext': [],
            'missing_kechuang': [],
            'stale_kechuang': [],
            'missing_excluded': [],
            'stale_excluded': [],
            'source_sha256_match': True,
            'rule_signature_match': True,
        }

    monkeypatch.setattr(du, '_basic_due', lambda *_args, **_kwargs: {
        'fund': ('meta/fund_basic.parquet', 'meta/fund_basic.manifest.json'),
        'index': ('meta/index_basic.parquet', 'meta/index_basic.manifest.json'),
    })
    monkeypatch.setattr(du, '_run_module', fake_run)
    monkeypatch.setattr(du, '_basic_check_record', lambda *_args, **_kwargs: {
        'last_checked_at': date.today().isoformat(), 'changed': True})
    monkeypatch.setattr(universe, 'check_fund_universe', fake_check)
    plan = types.SimpleNamespace(root=Path('data'))
    args = types.SimpleNamespace(skip_basic_refresh=False, basic_refresh_days=1)
    ok, detail = du._step_basic(plan, args)
    assert ok is False
    assert events == ['fund_basic 名录检查', 'index_basic 名录检查']
    assert 'fund_limit 漂移' in detail


def test_quote_codes_missing_from_basic_detects_new_listing(tmp_path: Path) -> None:
    """build 之后补建名录的门控：行情有、名录无的代码必须触发补建。

    复现 2026-12-08 ``301661.SZ``：基准指数日历已到当日（lag=0），但新股行情
    晚于名录落盘，只按日期门控会让名录永久慢一拍。T 码由 ``build_candidate``
    的 ``_dedupe_t_codes`` 主动处理，不参与新增判定，避免每轮都误触发重建。
    """
    store = tmp_path / 'store'
    for market, code in (('sz', '000001.SZ'), ('sz', '301661.SZ'),
                         ('sh', 'T600018.SH')):
        quote_dir = store / 'quotes' / 'stock' / market
        quote_dir.mkdir(parents=True, exist_ok=True)
        pl.DataFrame({'date': [date(2026, 12, 8)]}).write_parquet(
            quote_dir / f'{code}.parquet')
    (store / 'meta').mkdir(parents=True)
    pl.DataFrame({'ts_code': ['000001.SZ']}).write_parquet(
        store / 'meta' / 'stock_basic.parquet')

    assert du._quote_codes_missing_from_basic(store) == ['301661.SZ']

    # 行情目录或名录缺失时无法判定，返回 None（不误触发补建）
    assert du._quote_codes_missing_from_basic(tmp_path / 'empty') is None


def test_run_fill_passes_workers(monkeypatch) -> None:
    """采集并发数必须原样传给 fill_daily_gap（0/负数按 1 串行兜底）。"""
    import src.data.tencent.daily_fill as daily_fill

    captured: dict = {}
    monkeypatch.setattr(daily_fill, 'fill_daily_gap',
                        lambda *args, **kwargs: captured.update(kwargs) or {'rows_added': 0})
    stats = du._run_fill(None, None, date(2026, 12, 8), codes=None,
                         data_types=['stock'], start=None, max_gap_days=90,
                         workers=4)
    assert stats == {'rows_added': 0}
    assert captured['workers'] == 4

    du._run_fill(None, None, date(2026, 12, 8), codes=None, data_types=['stock'],
                 start=None, max_gap_days=90, workers=0)
    assert captured['workers'] == 1


def test_step_fill_workers_env_default_and_cli(monkeypatch) -> None:
    """不带 --fill-workers 时取环境默认；显式给出时以参数为准。"""
    captured: dict = {}
    monkeypatch.setattr(du, '_run_fill',
                        lambda *args, **kwargs: captured.update(kwargs) or {'rows_added': 0})
    monkeypatch.setattr(du, 'daily_fill_workers', lambda: 6)
    plan = types.SimpleNamespace(config=None, store=None, latest=date(2026, 12, 8),
                                 codes=None, data_types=['stock'])
    base = {'allow_remote': True, 'start': None, 'max_gap_days': 90}

    ok, _ = du._step_fill(plan, types.SimpleNamespace(**base))
    assert ok is True
    assert captured['workers'] == 6
    # 无 planned_steps / 预检结果时不得跳过 TDX 已覆盖标的
    assert captured['skip_tdx_covered'] is False

    du._step_fill(plan, types.SimpleNamespace(fill_workers=2, **base))
    assert captured['workers'] == 2


def test_fill_skip_tdx_covered_binding_conditions() -> None:
    """跳过条件必须同时满足：配置开关开 + build 在计划内 + 预检就绪。"""
    config_on = types.SimpleNamespace(
        data=types.SimpleNamespace(fill_skip_tdx_covered=True))
    plan = types.SimpleNamespace(config=config_on)
    full = types.SimpleNamespace(planned_steps=('fill', 'build'),
                                 tdx_preflight_ready=True)

    assert du._fill_skip_tdx_covered(plan, full) is True
    assert du._fill_skip_tdx_covered(
        plan, types.SimpleNamespace(planned_steps=('fill',),
                                    tdx_preflight_ready=True)) is False
    assert du._fill_skip_tdx_covered(
        plan, types.SimpleNamespace(planned_steps=('fill', 'build'),
                                    tdx_preflight_ready=False)) is False
    assert du._fill_skip_tdx_covered(
        plan, types.SimpleNamespace(planned_steps=('fill', 'build'))) is False

    config_off = types.SimpleNamespace(
        data=types.SimpleNamespace(fill_skip_tdx_covered=False))
    assert du._fill_skip_tdx_covered(
        types.SimpleNamespace(config=config_off), full) is False


def test_slowest_steps_top5_and_pct() -> None:
    """Top 5 按耗时降序，百分比基数取整链实际耗时；总耗时为 0 时记 0.0。"""
    outcomes = [du._StepOutcome(f's{i}', f'步骤{i}', True, True, '', secs)
                for i, secs in enumerate([0.5, 9.0, 2.0, 7.0, 1.0, 3.5, 4.0])]
    top = du._slowest_steps(outcomes, 30.0)
    assert [item['step'] for item in top] == ['s1', 's3', 's6', 's5', 's2']
    assert [item['seconds'] for item in top] == [9.0, 7.0, 4.0, 3.5, 2.0]
    assert top[0]['pct'] == 30.0
    assert du._slowest_steps(outcomes, 0.0)[0]['pct'] == 0.0


def test_print_run_summary_prints_top5(capsys, tmp_path: Path) -> None:
    """收尾汇总打印耗时 Top 5，且不改变退出码。"""
    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 12, 8),
                                 range_label='x')
    outcomes = [du._StepOutcome('build', '本地行情构建', True, True, '', 8.0),
                du._StepOutcome('fill', '行情采集', True, True, '', 2.0)]
    assert du._print_run_summary(plan, outcomes, {}, 10.0) == 0
    out = capsys.readouterr().out
    assert '耗时 Top 5' in out
    assert '本地行情构建 8.0s（80.0%）' in out


def test_print_run_summary_top5_shows_subprocess_calls(capsys, tmp_path: Path) -> None:
    """Top N 行带子进程次数/耗时：外部请求多的步一眼可辨。"""
    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 12, 8),
                                 range_label='x')
    outcomes = [du._StepOutcome('build', '本地行情构建', True, True, '', 8.0,
                                calls=2, call_seconds=7.5)]
    assert du._print_run_summary(plan, outcomes, {}, 10.0) == 0
    out = capsys.readouterr().out
    assert '本地行情构建 8.0s（80.0%，子进程 2 次 7.5s）' in out


def test_step_events_carry_times_rc_and_metrics(tmp_path, monkeypatch) -> None:
    """分段记录：step_start/step_end 带起止时刻、rc、跳过标记、子进程次数与量化产出。"""
    log_file = tmp_path / 'daily_update.log'
    monkeypatch.setattr(du, 'DAILY_LOG', log_file)

    def failed_step() -> tuple[bool, str]:
        du._step_metrics().note_call('本地构建', 1.25)
        return False, '变更 3 件 | 12 行 | rc=1'

    steps = [('build', '本地行情构建', True, failed_step),
             ('gate', '质量闸门', False, lambda: (True, du.SKIP_TAG + '未到周期'))]
    outcomes = du._run_steps(steps)

    assert outcomes[0].rc == 1 and outcomes[0].calls == 1
    assert outcomes[0].call_seconds == pytest.approx(1.25)
    assert outcomes[0].counts == {'files': 3, 'rows': 12}
    assert outcomes[0].started_at and outcomes[0].ended_at
    assert outcomes[1].status == 'skipped' and outcomes[1].rc is None

    events = _read_events(log_file)
    starts = [e for e in events if e.get('event') == 'step_start']
    assert [e['step'] for e in starts] == ['build', 'gate']
    assert starts[0]['ts'] == outcomes[0].started_at
    ends = [e for e in events if e.get('event') == 'step_end']
    assert ends[0]['rc'] == 1 and ends[0]['skipped'] is False
    assert ends[0]['calls'] == 1 and ends[0]['call_seconds'] == 1.25
    assert ends[0]['labels'] == ['本地构建']
    assert ends[0]['counts'] == {'files': 3, 'rows': 12}
    assert ends[0]['detail'] == '变更 3 件 | 12 行 | rc=1'
    assert ends[1]['skipped'] is True and ends[1]['rc'] is None


def test_step_history_appends_one_line_per_step(tmp_path, monkeypatch) -> None:
    """每轮追加一份分步历史（一步一行），两轮后行数为步数×2（不覆盖前一轮）。"""
    monkeypatch.setattr(du, 'WORK_LOG_DIR', tmp_path / 'logs')
    monkeypatch.setattr(du, 'DAILY_LOG', tmp_path / 'daily_update.log')
    monkeypatch.setenv('QUANT_RUN_TOKEN', json.dumps({'run_id': 'run-20261228-1'}))
    plan = types.SimpleNamespace(latest=date(2026, 12, 28), range_label='2026-12-28 日更')
    outcomes = [
        du._StepOutcome('build', '本地行情构建', True, True, '变更 3 件', 12.0,
                        started_at='2026-12-28T18:00:00', ended_at='2026-12-28T18:00:12',
                        rc=0, calls=2, call_seconds=9.5, counts={'files': 3}),
        du._StepOutcome('gate', '质量闸门', False, True, '未到周期', 0.5,
                        category=du.PRECHECK_SKIP_CATEGORY, skipped=True,
                        started_at='2026-12-28T18:00:12', ended_at='2026-12-28T18:00:12'),
    ]

    path = du._write_step_history(plan, outcomes, 12.5, 0)
    du._write_step_history(plan, outcomes, 12.5, 0)

    assert path == tmp_path / 'logs' / f'daily_steps_{datetime.now():%Y%m%d}.jsonl'
    rows = [json.loads(line) for line in path.read_text(encoding='utf-8').splitlines()]
    assert len(rows) == 4 and [row['step'] for row in rows] == ['build', 'gate'] * 2
    assert rows[0]['run_id'] == 'run-20261228-1'
    assert rows[0]['seconds'] == 12.0 and rows[0]['calls'] == 2
    assert rows[0]['call_seconds'] == 9.5 and rows[0]['counts'] == {'files': 3}
    assert rows[0]['started_at'] == '2026-12-28T18:00:00'
    assert rows[1]['status'] == 'skipped' and rows[1]['rc'] is None
    assert rows[1]['counts'] is None


def test_detail_counts_extracts_only_known_numbers() -> None:
    """量化产出只认白名单短语；拿不到的键不记，不写 0 或占位值。"""
    assert du._detail_counts('变更 1,240 件 | 写入 3 个文件 | rc=0') == {
        'files': 1240, 'written': 3}
    assert du._detail_counts('已对齐 2026-12-28') == {}



# --- 2026-12-14 P0：股本周更步采集心跳的三态语义 ---
def _heartbeat_payload(path: Path) -> dict:
    return json.loads(path.read_text(encoding='utf-8'))


def test_shares_heartbeat_bootstrap_when_missing_on_skip(tmp_path: Path) -> None:
    """skip 且心跳文件不存在：首次落地引导，补写一次（bootstrap=True）。

    写入路径必须登记进 plan.expected——skip 分支不走 _register_periodic_outputs，
    不补登记会被收尾判成「预期外改动」致命失败。
    """
    plan = types.SimpleNamespace(root=tmp_path, expected=set())
    du._write_shares_heartbeat(plan, du.SKIP_TAG + '本周已执行')

    path = tmp_path / du.SHARES_HEARTBEAT_REL
    assert path.is_file()
    payload = _heartbeat_payload(path)
    assert payload['bootstrap'] is True
    assert payload['dataset'] == 'stock_shares'
    assert du.SHARES_HEARTBEAT_REL in plan.expected


def test_shares_heartbeat_not_refreshed_on_skip_when_exists(tmp_path: Path) -> None:
    """skip 且心跳已存在：绝不刷新，保留上次真实采集日（防止假心跳掩盖停摆）。"""
    plan = types.SimpleNamespace(root=tmp_path)
    path = tmp_path / du.SHARES_HEARTBEAT_REL
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({'built_at': '2026-11-28T13:13:00+08:00',
                                'bootstrap': False}), encoding='utf-8')

    du._write_shares_heartbeat(plan, du.SKIP_TAG + '本周已执行')

    assert _heartbeat_payload(path)['built_at'] == '2026-11-28T13:13:00+08:00'


def test_shares_heartbeat_refreshed_on_real_run(tmp_path: Path) -> None:
    """真实执行（非 skip）：刷新 built_at，bootstrap=False。"""
    plan = types.SimpleNamespace(root=tmp_path)
    path = tmp_path / du.SHARES_HEARTBEAT_REL
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({'built_at': '2026-11-28T13:13:00+08:00'}),
                    encoding='utf-8')

    du._write_shares_heartbeat(plan, '本周期已重建（2026-W52）')

    payload = _heartbeat_payload(path)
    assert payload['bootstrap'] is False
    assert payload['built_at'].startswith('20')  # 已刷新为运行当日
    assert payload['built_at'] != '2026-11-28T13:13:00+08:00'


# ----------------------------------------------------------------------
# 2026-12-19：外部依赖缺口不再静默跳过
# ----------------------------------------------------------------------
def test_dependency_gaps_reports_missing_module_and_table(tmp_path: Path,
                                                         monkeypatch) -> None:
    """模块与关键表两类缺口都要报出；表检查只在给了 root 时做。"""
    monkeypatch.setattr(du, 'STEP_REQUIRED_MODULES',
                        {'futures': ('definitely_missing_sdk',)})
    assert du._dependency_gaps('futures', None) == ['未安装 definitely_missing_sdk']
    # 无 root 不判表（测试与无 store 调用不因目录不存在误判）
    assert du._dependency_gaps('quality_gate', None) == []
    assert du._dependency_gaps('quality_gate', tmp_path) == [
        '关键数据表缺失 quotes/stock']
    (tmp_path / 'quotes' / 'stock').mkdir(parents=True)
    assert du._dependency_gaps('quality_gate', tmp_path) == []
    assert du._dependency_gaps('code_table', tmp_path) == []


def test_dependency_missing_not_silently_skipped(monkeypatch) -> None:
    """缺件 → 该步不执行、detail 显式标出；critical 记失败、非 critical 记告警，
    且绝不归 skipped（那是「本轮按计划没排上」的语义）。"""
    monkeypatch.setattr(du, 'STEP_REQUIRED_MODULES',
                        {'futures': ('definitely_missing_sdk',),
                         'margin': ('definitely_missing_sdk',)})
    called: list[str] = []
    outcomes = du._run_steps([
        ('futures', '期货行情增量', False,
         lambda: (called.append('futures') or True, 'ok')),
        ('margin', '融资融券明细', True,
         lambda: (called.append('margin') or True, 'ok')),
    ])

    assert called == []
    assert [item.category for item in outcomes] == [
        du.DEPENDENCY_MISSING_CATEGORY, du.DEPENDENCY_MISSING_CATEGORY]
    assert all(item.skipped is False for item in outcomes)
    assert all(du.DEPENDENCY_MISSING_PREFIX in item.detail for item in outcomes)
    assert all('definitely_missing_sdk' in item.detail for item in outcomes)
    assert outcomes[0].status == 'warning'
    assert outcomes[1].status == 'failed'


def test_step_card_exposes_dependency_gaps(tmp_path: Path, monkeypatch) -> None:
    """步骤卡片把依赖缺失单列（counts + dependency_missing 明细），不混进 skipped。"""
    monkeypatch.setattr(du, 'STEP_REQUIRED_MODULES',
                        {'futures': ('definitely_missing_sdk',)})
    monkeypatch.setattr(du, 'WORK_LOG_DIR', tmp_path)
    outcomes = du._run_steps([
        ('futures', '期货行情增量', False, lambda: (True, 'ok')),
    ])
    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 12, 18),
                                 range_label='2026-12-18 日更')
    path = du._write_step_card(plan, outcomes, {}, 0.1, [], 0, ())
    assert path is not None
    card = json.loads(path.read_text(encoding='utf-8'))
    assert card['counts']['dependency_missing'] == 1
    assert card['counts']['skipped'] == 0
    assert card['dependency_missing'][0]['step'] == 'futures'
    assert card['dependency_missing'][0]['category'] == du.DEPENDENCY_MISSING_CATEGORY
    assert 'definitely_missing_sdk' in card['dependency_missing'][0]['detail']


def test_manifest_step_registers_unregistered_meta_tables(tmp_path: Path) -> None:
    """日更 manifest 步给新增的 meta 表补登条目，且必须真的接在该步里。"""
    root = tmp_path / 'store'
    (root / 'meta' / 'region').mkdir(parents=True)
    manifest = root / 'meta' / 'manifest.json'
    manifest.write_text(json.dumps({'dataset': 'meta', 'files': []}, ensure_ascii=False),
                        encoding='utf-8')
    frame = pl.DataFrame({'ts_code': ['000001.SZ'], 'sector_name': ['浙江省']})
    frame.write_parquet(root / 'meta' / 'region_members.parquet')
    frame.write_parquet(root / 'meta' / 'region' / 'area_map.parquet')
    facts = {
        rel: du.file_facts(root / rel)
        for rel in ('meta/region_members.parquet', 'meta/region/area_map.parquet')
    }

    added = du._register_missing_entries(root, facts, du._ManifestIndex(root))

    assert added == 2
    entries = json.loads(manifest.read_text(encoding='utf-8'))['files']
    assert sorted(entry['path'] for entry in entries) == [
        'meta/region/area_map.parquet', 'meta/region_members.parquet']
    for entry in entries:
        assert set(entry) >= {'path', 'rows', 'bytes', 'sha256', 'columns', 'note'}
    assert du._register_missing_entries(root, facts, du._ManifestIndex(root)) == 0

    def _assigned_from(tree: ast.AST, callee: str) -> set[str]:
        return {
            node.targets[0].id
            for node in ast.walk(tree)
            if isinstance(node, ast.Assign)
            and len(node.targets) == 1
            and isinstance(node.targets[0], ast.Name)
            and isinstance(node.value, ast.Call)
            and isinstance(node.value.func, ast.Name)
            and node.value.func.id == callee
        }

    # 接线按 AST 校验，不硬匹配源码字符串：变量重命名、换行、格式化都不再误报，
    # 但「manifest 步必须把变更事实与 _ManifestIndex 传给补登函数」这条语义不放宽。
    step_tree = ast.parse(textwrap.dedent(inspect.getsource(du._step_manifest)))
    calls = [
        node for node in ast.walk(step_tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == '_register_missing_entries'
    ]
    assert len(calls) == 1, 'manifest 步必须调用一次补登'
    assert len(calls[0].args) == 3
    facts_arg, index_arg = calls[0].args[1], calls[0].args[2]
    assert isinstance(facts_arg, ast.Name)
    assert facts_arg.id in _assigned_from(step_tree, '_changed_data_facts')
    assert (isinstance(index_arg, ast.Name)
            and index_arg.id in _assigned_from(step_tree, '_ManifestIndex')) or (
                isinstance(index_arg, ast.Call)
                and isinstance(index_arg.func, ast.Name)
                and index_arg.func.id == '_ManifestIndex')


def test_backup_gate_artifacts_enters_backup_set_and_failure_keeps_gate_rc(
        tmp_path, monkeypatch):
    """gate 产物在 gate 步骤之后进入备份集；该步失败只告警，不影响门禁退出码。

    负向对照：manifest 缺失时补备必须报失败（不生成只含门禁产物的半截清单），
    并且该失败只把本步记 warning、日更退出码仍是 0。
    """
    from tools import backup_critical_assets as bc

    root = tmp_path / 'repo'
    dest = tmp_path / 'backup'
    gate_dir = root / 'artifacts' / 'data_gate'
    gate_dir.mkdir(parents=True)
    (gate_dir / 'gate_20261224.json').write_text('{"status": "pass"}', encoding='utf-8')
    dest.mkdir()
    (dest / 'manifest.json').write_text(
        json.dumps({'generated_at': 'x', 'source_root': str(root),
                    'file_count': 0, 'total_bytes': 0, 'files': []}),
        encoding='utf-8')

    payload = bc.backup_gate_artifacts(root, dest)
    assert payload['keys'] == ['artifacts/data_gate/gate_20261224.json']
    assert (dest / 'artifacts' / 'data_gate' / 'gate_20261224.json').is_file()
    manifest = json.loads((dest / 'manifest.json').read_text(encoding='utf-8'))
    assert [item['relative_path'] for item in manifest['files']] == payload['keys']
    passed, failed, _ = bc.verify(root, dest)
    assert (passed, failed) == (1, 0)

    # 步骤本身：成功路径落到备份目录，失败路径只返回 False（warning 通道）。
    monkeypatch.setattr(du, 'ROOT', root)
    monkeypatch.setattr(bc, 'DEFAULT_DEST', dest)
    assert du._step_backup_gate_artifacts()[0] is True

    monkeypatch.setattr(bc, 'DEFAULT_DEST', tmp_path / 'no_manifest_dest')
    (tmp_path / 'no_manifest_dest').mkdir()
    ok, detail = du._step_backup_gate_artifacts()
    assert ok is False and 'manifest 缺失' in detail

    plan = types.SimpleNamespace(root=tmp_path, latest=date(2026, 12, 24),
                                 codes=None, range_label='x',
                                 expected=set(), plan_quote=set())
    outcomes = du._run_steps([
        ('gate', '每日数据门禁', True, lambda: (True, 'rc=0')),
        ('backup_gate_artifacts', '门禁产物补备（artifacts/data_gate，非致命）', False,
         lambda: du._step_backup_gate_artifacts()),
    ])
    assert [item.status for item in outcomes] == ['ok', 'warning']
    assert du._print_run_summary(plan, outcomes, {}, 0.0) == 0

def test_parallel_segments_only_cover_two_readonly_pools():
    """步骤级并行只落在中段/尾段只读池；脊椎、联网、汇合点与 version→ui 保持串行。"""
    def ok():
        return True, 'ok'

    steps = [(key, key, critical, ok) for key, _, critical in du.STEP_PLAN]
    segments = du._parallel_segments(steps, jobs=4)
    parallel_keys = [item[0] for flag, group in segments if flag for item in group]
    assert set(parallel_keys) == du.MID_READONLY_POOL | du.TAIL_READONLY_POOL
    # 分段只改变起跑时刻，不改变顺序
    flattened = [item[0] for _, group in segments for item in group]
    assert flattened == [key for key, _, _ in du.STEP_PLAN]
    # 负向：写入 data/ 的脊椎步、联网步与汇合点永不进池
    must_serial = {'fill', 'build', 'factor', 'quality_gate', 'manifest', 'backup',
                   'mirror_sync', 'gate', 'version', 'ui_rank_snapshot',
                   'backup_consistency', 'dataset_health', 'dividend', 'valuation'}
    assert not set(parallel_keys) & must_serial
    # jobs=1 全线串行，行为与未加并行前一致
    assert not any(flag for flag, _ in du._parallel_segments(steps, jobs=1))


def test_parallel_pool_matches_serial_status_and_is_faster(tmp_path, monkeypatch):
    """同一批池内步骤：串行与并行的状态/明细逐项一致，且并行确实更省时。"""
    monkeypatch.setattr(du, 'DAILY_LOG', tmp_path / 'daily.log')

    def make(delay):
        def run():
            time.sleep(delay)
            return True, '写入 3 个文件 | 12 行'
        return run

    keys = ['freshness', 'd7_history', 'dataset_admission']
    steps = [(key, key, False, make(0.25)) for key in keys]
    started = time.perf_counter()
    serial = du._run_steps(steps, {}, jobs=1)
    serial_secs = time.perf_counter() - started
    started = time.perf_counter()
    parallel = du._run_steps(steps, {}, jobs=4)
    parallel_secs = time.perf_counter() - started

    assert [(item.key, item.status, item.ok, item.detail) for item in parallel] == \
        [(item.key, item.status, item.ok, item.detail) for item in serial]
    assert [item.key for item in parallel] == keys
    assert parallel_secs < serial_secs


def test_pool_falls_back_to_serial_when_thread_pool_fails(tmp_path, monkeypatch):
    """线程池自身故障时整段退回串行：每步仍各跑一次、顺序不变。"""
    monkeypatch.setattr(du, 'DAILY_LOG', tmp_path / 'daily.log')

    class BoomPool:
        def __init__(self, *args, **kwargs):
            raise RuntimeError('线程池不可用')

    monkeypatch.setattr(du, 'ThreadPoolExecutor', BoomPool)
    runs = []

    def make(key):
        def run():
            runs.append(key)
            return True, 'ok'
        return run

    steps = [(key, key, False, make(key)) for key in ('freshness', 'd7_history')]
    outcomes = du._run_steps(steps, {}, jobs=4)
    assert [item.status for item in outcomes] == ['ok', 'ok']
    assert runs == ['freshness', 'd7_history']


def test_interprocess_lock_serializes_threads(tmp_path):
    """同一目标的进程间锁在进程内也互斥；不同目标互不阻塞。"""
    from src.data.atomic_write import interprocess_lock

    target = tmp_path / 'meta' / 'manifest.json'
    order: list[str] = []
    barrier = threading.Barrier(2)

    def worker(name):
        barrier.wait()
        with interprocess_lock(target):
            order.append(f'{name}-in')
            time.sleep(0.15)
            order.append(f'{name}-out')

    threads = [threading.Thread(target=worker, args=(name,)) for name in ('a', 'b')]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert order in (['a-in', 'a-out', 'b-in', 'b-out'],
                     ['b-in', 'b-out', 'a-in', 'a-out'])

    # 嵌套取同一目标不自杀（步骤外圈锁 + 内层 write_dataset 补丁）
    with interprocess_lock(target):
        with interprocess_lock(target):
            order.append('nested')

    # 不同目标互不阻塞
    with interprocess_lock(target):
        with interprocess_lock(tmp_path / 'meta' / 'other.json'):
            order.append('independent')
    assert order[-2:] == ['nested', 'independent']


def test_auto_register_write_holds_interprocess_lock(tmp_path, monkeypatch):
    """auto_register 台账的读改写必须持进程间互斥。"""
    from src.data import dataset_contracts as dc

    calls: list[str] = []

    @contextmanager
    def spy(target, **kwargs):
        calls.append(Path(target).name)
        yield

    monkeypatch.setattr(dc, 'interprocess_lock', spy)
    registration = {
        'dataset': 'demo', 'partition': 'single', 'path': 'meta/demo.parquet',
        'rows': 1, 'bytes': 2, 'sha256': '0' * 64,
        'registered_at': '2026-12-28T20:00:00', 'max_date': None, 'min_date': None,
    }
    path = dc._update_ledger(tmp_path, registration)
    assert calls == ['auto_register.json']
    assert path.is_file()


def test_group_manifest_locks_cover_six_groups_and_wrap_steps(tmp_path, monkeypatch):
    """六组目录 manifest 各自有锁，且步骤执行体被整段包在锁里。"""
    rels = {rel for files in du.STEP_SHARED_MANIFEST_LOCKS.values() for rel in files}
    assert rels == {
        'meta/breadth/manifest.json', 'meta/multi_asset/manifest.json',
        'meta/macro/manifest.json', 'meta/index_valuation/manifest.json',
        'meta/trading_calendar/manifest.json', 'meta/manifest.json',
    }
    assert set(du.STEP_SHARED_MANIFEST_LOCKS) <= {key for key, _, _ in du.STEP_PLAN}

    calls: list[str] = []

    @contextmanager
    def spy(target, **kwargs):
        calls.append(Path(target).relative_to(tmp_path).as_posix())
        yield

    monkeypatch.setattr(du, 'interprocess_lock', spy)
    runner = du._with_shared_manifest_locks(
        lambda: (True, 'ok'), tmp_path, ('meta/breadth/manifest.json',))
    assert runner() == (True, 'ok')
    assert calls == ['meta/breadth/manifest.json']


def test_gate_resume_hint_maps_stale_tables_to_earliest_step():
    """stale 派生表映射到重建步骤，并按 STEP_PLAN 顺序给出最早的 --resume-from。"""
    payload = {'checks': {'version_audit': {
        'stale': ['meta/universe/layers/l5_pool.parquet',
                  'meta/breadth/breadth_daily.parquet'],
        'stale_two_days': {'dates': ['2026-12-30', '2026-12-31'],
                           'tables': ['meta/breadth/breadth_daily.parquet']},
    }}}
    hint = du._gate_resume_hint_from_report(payload)
    assert '--resume-from breadth' in hint  # breadth 排在 universe_layers 之前
    assert 'meta/breadth/breadth_daily.parquet→breadth' in hint
    assert 'meta/universe/layers/l5_pool.parquet→universe_layers' in hint
    assert '连续两日落后' in hint


def test_gate_resume_hint_reports_outside_chain_tables():
    """不在日更链内的 stale 表（研究面板）显式点名，不冒充可自动续跑。"""
    payload = {'checks': {'version_audit': {
        'stale': ['meta/research_inputs/analysis_monthly.parquet'],
        'stale_two_days': {'tables': []}}}}
    hint = du._gate_resume_hint_from_report(payload)
    assert '不在日更链内' in hint
    assert 'analysis_monthly' in hint
    assert '--resume-from' not in hint


def test_gate_resume_hint_empty_without_stale():
    """无 stale 表时不给建议（gate 失败另有原因，不由本机制误导）。"""
    assert du._gate_resume_hint_from_report(
        {'checks': {'version_audit': {'stale': []}}}) == ''


def test_gate_resume_hint_reads_daily_gate_report(tmp_path, monkeypatch):
    """包装层按交易日读 artifacts/data_gate/gate_<日>.json；缺失返回空串。"""
    out = tmp_path / 'artifacts' / 'data_gate'
    out.mkdir(parents=True)
    (out / 'gate_20261231.json').write_text(json.dumps({
        'checks': {'version_audit': {
            'stale': ['meta/breadth/breadth_daily.parquet']}}}),
        encoding='utf-8')
    monkeypatch.setattr(du, 'ROOT', tmp_path)
    hint = du._gate_resume_hint(types.SimpleNamespace(latest=date(2026, 12, 31)))
    assert '--resume-from breadth' in hint
    assert du._gate_resume_hint(
        types.SimpleNamespace(latest=date(2026, 12, 30))) == ''


def test_gate_resume_hint_maps_stale_tables_to_earliest_step():
    """stale 派生表映射到重建步骤，并按 STEP_PLAN 顺序给出最早的 --resume-from。"""
    payload = {'checks': {'version_audit': {
        'stale': ['meta/universe/layers/l5_pool.parquet',
                  'meta/breadth/breadth_daily.parquet'],
        'stale_two_days': {'dates': ['2026-12-30', '2026-12-31'],
                           'tables': ['meta/breadth/breadth_daily.parquet']},
    }}}
    hint = du._gate_resume_hint_from_report(payload)
    assert '--resume-from breadth' in hint  # breadth 排在 universe_layers 之前
    assert 'meta/breadth/breadth_daily.parquet→breadth' in hint
    assert 'meta/universe/layers/l5_pool.parquet→universe_layers' in hint
    assert '连续两日落后' in hint


def test_gate_resume_hint_reports_outside_chain_tables():
    """不在日更链内的 stale 表（研究面板）显式点名，不冒充可自动续跑。"""
    payload = {'checks': {'version_audit': {
        'stale': ['meta/research_inputs/analysis_monthly.parquet'],
        'stale_two_days': {'tables': []}}}}
    hint = du._gate_resume_hint_from_report(payload)
    assert '不在日更链内' in hint
    assert 'analysis_monthly' in hint
    assert '--resume-from' not in hint


def test_gate_resume_hint_empty_without_stale():
    """无 stale 表时不给建议（gate 失败另有原因，不由本机制误导）。"""
    assert du._gate_resume_hint_from_report(
        {'checks': {'version_audit': {'stale': []}}}) == ''


def test_gate_resume_hint_reads_daily_gate_report(tmp_path, monkeypatch):
    """包装层按交易日读 artifacts/data_gate/gate_<日>.json；缺失返回空串。"""
    out = tmp_path / 'artifacts' / 'data_gate'
    out.mkdir(parents=True)
    (out / 'gate_20261231.json').write_text(json.dumps({
        'checks': {'version_audit': {
            'stale': ['meta/breadth/breadth_daily.parquet']}}}),
        encoding='utf-8')
    monkeypatch.setattr(du, 'ROOT', tmp_path)
    hint = du._gate_resume_hint(types.SimpleNamespace(latest=date(2026, 12, 31)))
    assert '--resume-from breadth' in hint
    assert du._gate_resume_hint(
        types.SimpleNamespace(latest=date(2026, 12, 30))) == ''


def test_mirror_sync_warns_when_last_compaction_failed(monkeypatch):
    """压实失败次日：工具 rc=0，但摘要凭 last_failure 显式告警，不得与健康降档混同。"""
    payload = {'copied': 0, 'deferred': 9, 'compaction_interval_days': 7,
               'compaction_stale_days': 3,
               'compaction_last_failure': {'failed_at': '2027-01-01T09:00:00',
                                           'reason': 'interval'}}
    monkeypatch.setattr(du.subprocess, 'run', lambda *a, **k: types.SimpleNamespace(
        returncode=0, stdout=json.dumps(payload), stderr=''))

    ok, detail = du._step_mirror_sync(types.SimpleNamespace())

    assert ok is False
    assert '上次压实失败于 2027-01-01T09:00:00（interval）' in detail
    assert '派生物 9 件仍未压实' in detail and '距上次压实 3 天' in detail


def test_mirror_sync_deferred_ok_without_failure_marker(monkeypatch):
    """健康降档：无失败标记时保持 ok，摘要带压实龄但不告警。"""
    payload = {'copied': 2, 'deferred': 9, 'compaction_interval_days': 7,
               'compaction_stale_days': 2}
    monkeypatch.setattr(du.subprocess, 'run', lambda *a, **k: types.SimpleNamespace(
        returncode=0, stdout=json.dumps(payload), stderr=''))

    ok, detail = du._step_mirror_sync(types.SimpleNamespace())

    assert ok is True
    assert '未到压实期' in detail and '距上次压实 2 天' in detail
    assert '失败' not in detail
