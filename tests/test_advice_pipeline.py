#!/usr/bin/env python3

"""推荐闭环集成测试：本地列存 → 因子 → 清单 → 状态持久化。"""

from __future__ import annotations

import dataclasses
from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest
from _advice_synth import build_store, business_dates, write_st_snapshot, write_stock

from src.advice import pipeline as pipeline_module
from src.advice.config import default_config
from src.advice.daily_store import load_daily_snapshot, snapshot_path
from src.advice.models import (
    DIRECTION_AVOID,
    DIRECTION_BUY,
    DIRECTION_HOLD,
    DIRECTION_SELL,
    HoldingState,
    Recommendation,
    TierAdvice,
)
from src.advice.pipeline import AdviceEngine, merge_duplicate_rows
from src.advice.portfolio import Allocation
from src.advice.turnover import HoldingDecision
from src.advice.universe import list_local_stock_codes


def _codes() -> list[str]:
    return [f'6000{index:02d}.SH' for index in range(20)]


def _no_gate_monitor(scored, tier, *, trade_date):  # noqa: ARG001
    """测试注入：IC 门禁不拦截。

    合成行情的方向与 IC 符号跟真实数据无关，本用例只验证与 IC 无关的
    处置逻辑（涨停 → AVOID、换手上限延后），因此显式跳过门禁。
    IC 门禁本身的用例见 ``test_advice_ic_gate.py``。
    """
    return {'tier': tier, 'horizon_days': 5, 'window_days': 20,
            'recent_ic': [0.01, 0.01, 0.01],
            'status': {'failed': False, 'reason': '测试注入：不拦截'}}


def test_generate_advice_schema_and_directions(tmp_path):
    root = build_store(tmp_path / 'local_store', _codes(),
                       end=date(2026, 6, 30), days=320)
    engine = AdviceEngine(config=default_config('legacy'), store_root=root)
    result = engine.generate(as_of=date(2026, 6, 30), equity=1_000_000,
                             tiers=['short'], codes=_codes(),
                             state_dir=tmp_path / 'state',
                             persist_state=False)
    frame = result.to_frame()
    assert frame.height > 0
    required = {'trade_date', 'ts_code', 'name', 'direction',
                'target_weight_pct', 'shares', 'ref_price', 'horizon',
                'validity_days', 'confidence', 'top_factors', 'risk_notes'}
    assert required <= set(frame.columns)
    directions = set(frame['direction'].to_list())
    assert 'BUY' in directions
    buys = frame.filter(frame['direction'] == 'BUY')
    assert buys.height >= 1
    assert buys['target_weight_pct'].max() <= 8.0 + 1e-6
    assert all(int(value) % 100 == 0 for value in buys['shares'].to_list())
    assert all(text for text in buys['top_factors'].to_list())
    assert result.trade_date == date(2026, 6, 30)
    # 短线档位未通过样本外验证：档位说明与 BUY 风险提示都要显式标注
    short = result.tiers['short']
    assert any('样本外验证' in text for text in short.notes)
    assert any('样本外验证' in text for text in buys['risk_notes'].to_list())


def test_generate_exec_status_tracks_generated_at(tmp_path):
    """exec_status 按生成时刻判定：收盘后生成 pending，次日开盘后 expired。"""
    codes = _codes()
    root = build_store(tmp_path / 'local_store', codes,
                       end=date(2026, 6, 30), days=320)
    engine = AdviceEngine(config=default_config('legacy'), store_root=root)
    pending = engine.generate(
        as_of=date(2026, 6, 30), equity=1_000_000, tiers=['short'],
        codes=codes, state_dir=tmp_path / 'state', persist_state=False,
        generated_at=datetime(2026, 6, 30, 16, 0))
    assert pending.earliest_exec_date == date(2026, 7, 1)
    assert pending.exec_status == 'pending'

    daily_dir = tmp_path / 'daily'
    expired = engine.generate(
        as_of=date(2026, 6, 30), equity=1_000_000, tiers=['short'],
        codes=codes, state_dir=tmp_path / 'state', persist_state=False,
        daily_dir=daily_dir, persist_daily=True,
        generated_at=datetime(2026, 7, 1, 10, 0))
    assert expired.exec_status == 'expired'
    payload = load_daily_snapshot(daily_dir, date(2026, 6, 30))
    assert payload['exec_status'] == 'expired'
    assert expired.summary()['exec_status'] == 'expired'


def test_limit_up_candidate_kept_and_marked(tmp_path, monkeypatch):
    """T 日涨停不再拦成 AVOID：条目保留为 BUY，并带 limit_up_risk 标注。"""
    monkeypatch.setattr(pipeline_module, 'run_ic_monitor', _no_gate_monitor)
    codes = _codes()
    root = build_store(tmp_path / 'local_store', codes,
                       end=date(2026, 6, 30), days=320)
    # 当前口径动量类因子 direction=-1（动量越低分越高）。合成数据里涨停标的
    # 若走默认上涨趋势会排到最差分位、进不了候选池；改成"下跌趋势 + 最后一日
    # 涨停"，让它成为最低动量 → 最高分位，才能真正验证"涨停仍保留 + 标注"。
    # 2026-12-14 预处理统一为 MAD 3σ 去极值后，单一因子的极端值不再被放大到
    # ±3σ 之外（旧 1/99 分位 + z 截断在 20 只测试池里等于不截断），只靠目标股
    # 一个因子已压不住其余标的。因此把对照组改写成温和上行（动量高、direction=-1
    # 得分低），目标股下跌斜率由 -0.02 加深到 -0.025，二者共同保证它落在
    # buy_percentile 之上（-0.03 会更极端，反而触发 AVOID，不是本用例要验的场景）；
    # 断言与档位阈值不动，依据见 docs/因子预处理口径统一_2026-12-14.md。
    dates = business_dates(date(2026, 6, 30), 320)
    for index, code in enumerate(codes[:-1]):
        write_stock(root, code, dates, base=10.0 + index * 0.3, trend=0.012)
    write_stock(root, codes[-1], dates,
                base=8.0, trend=-0.025, limit_up_last=True)
    engine = AdviceEngine(config=default_config('legacy'), store_root=root)
    result = engine.generate(as_of=date(2026, 6, 30), equity=2_000_000,
                             tiers=['short'], codes=codes,
                             state_dir=tmp_path / 'state',
                             persist_state=False)
    frame = result.to_frame()
    rows = frame.filter(frame['ts_code'] == codes[-1])
    assert rows.height >= 1
    assert rows['direction'][0] == DIRECTION_BUY
    assert bool(rows['limit_up_risk'][0]) is True
    assert '涨停价' in rows['limit_up_basis'][0]
    assert any('次日可能买不进' in text for text in rows['risk_notes'].to_list())
    assert frame.filter(frame['direction'] == DIRECTION_AVOID).height == 0


def test_state_persisted_and_held_next_run(tmp_path):
    codes = _codes()
    root = build_store(tmp_path / 'local_store', codes,
                       end=date(2026, 6, 30), days=320)
    state_dir = tmp_path / 'state'
    engine = AdviceEngine(config=default_config('legacy'), store_root=root)
    first = engine.generate(as_of=date(2026, 6, 30), equity=1_000_000,
                            tiers=['short'], codes=codes,
                            state_dir=state_dir)
    buys = [row for advice in first.tiers.values() for row in advice.rows
            if row.direction == 'BUY']
    assert buys and (state_dir / 'short.json').is_file()

    second = engine.generate(as_of=date(2026, 6, 30), equity=1_000_000,
                             tiers=['short'], codes=codes,
                             state_dir=state_dir)
    holds = [row for advice in second.tiers.values() for row in advice.rows
             if row.direction == 'HOLD']
    assert {row.ts_code for row in holds} == {row.ts_code for row in buys}


def test_all_tiers_have_distinct_horizons(tmp_path):
    root = build_store(tmp_path / 'local_store', _codes(),
                       end=date(2026, 6, 30), days=420)
    engine = AdviceEngine(config=default_config('legacy'), store_root=root)
    result = engine.generate(as_of=date(2026, 6, 30), equity=1_000_000,
                             tiers=['short', 'mid', 'long'], codes=_codes(),
                             state_dir=tmp_path / 'state',
                             persist_state=False)
    labels = {advice.label for advice in result.tiers.values()}
    assert labels == {'短线', '中线', '长线'}
    frame = result.to_frame()
    assert set(frame['horizon'].to_list()) <= {'短线', '中线', '长线'}


def _recommend(code: str, direction: str) -> Recommendation:
    return Recommendation(
        trade_date=date(2026, 6, 30), ts_code=code, name=code,
        direction=direction, target_weight=0.05, shares=100,
        ref_price=10.0, horizon='短线', validity_days=5, confidence=0.4,
        top_factors=[('动量', 1.0)], risk_notes=[], industry='银行',
        industry_source='snapshot', score=1.0, score_percentile=0.9)


def test_merge_duplicate_rows_priority():
    """同一档位内同码冲突：SELL > HOLD > AVOID，重复行被合并。"""
    rows = [
        _recommend('000001.SZ', DIRECTION_AVOID),
        _recommend('000001.SZ', DIRECTION_HOLD),
        _recommend('000002.SZ', DIRECTION_HOLD),
        _recommend('000002.SZ', DIRECTION_SELL),
        _recommend('000003.SZ', DIRECTION_AVOID),
        _recommend('000003.SZ', DIRECTION_BUY),
    ]
    merged, details = merge_duplicate_rows(rows)
    assert len(merged) == 3
    assert len(details) == 3
    by_code = {rec.ts_code: rec.direction for rec in merged}
    assert by_code == {
        '000001.SZ': DIRECTION_HOLD,
        '000002.SZ': DIRECTION_SELL,
        '000003.SZ': DIRECTION_BUY,
    }


def test_deferred_buys_are_written_to_archive(tmp_path, monkeypatch):
    """换手上限延后的买入必须进入归档，并标 disposition=deferred。"""
    monkeypatch.setattr(pipeline_module, 'run_ic_monitor', _no_gate_monitor)
    # 100 只标的 → 短线档前 8% 约 9 只达买入线，总买入额超过 20% 单边预算。
    # 价格刻意压低在 10~20 元，避免高价导致整手股数向下取整为 0。
    codes = [f'6000{index:03d}.SH' for index in range(100)]
    root = tmp_path / 'local_store'
    dates = business_dates(date(2026, 6, 30), 320)
    for index, code in enumerate(codes):
        write_stock(root, code, dates, base=10.0 + index * 0.1,
                    trend=0.01 + index * 0.0002)
    write_st_snapshot(root, codes, date(2026, 6, 30))
    daily_dir = tmp_path / 'daily'
    engine = AdviceEngine(config=default_config('legacy'), store_root=root)
    result = engine.generate(as_of=date(2026, 6, 30), equity=1_000_000,
                             tiers=['short'], codes=codes,
                             state_dir=tmp_path / 'state',
                             persist_state=False, persist_daily=True,
                             daily_dir=daily_dir)
    payload = load_daily_snapshot(daily_dir, date(2026, 6, 30))
    assert payload is not None
    assert snapshot_path(daily_dir, date(2026, 6, 30)).is_file()
    deferred = [item for tier in payload['tiers'] for item in tier['items']
                if item['disposition'] == 'deferred']
    assert deferred, '换手上限应该产生延后项'
    assert all(item['action'].endswith('(延后)') for item in deferred)
    assert all(item['actionable'] is False for item in deferred)
    assert all(item['defer_reason'] for item in deferred)
    assert all(item['defer_until'] for item in deferred)
    # 归档行数必须与引擎结果一一对应
    engine_rows = sum(len(advice.rows) for advice in result.tiers.values())
    archived_rows = sum(len(tier['items']) for tier in payload['tiers'])
    assert archived_rows == engine_rows


def _holding(code: str, shares: int, entry: date = date(2026, 6, 1),
             price: float = 10.0, percentile: float = 0.2,
             confirm: int = 2) -> HoldingState:
    return HoldingState(ts_code=code, shares=shares, entry_date=entry,
                        entry_price=price, smoothed_percentile=percentile,
                        sell_confirm=confirm)


def test_save_state_is_atomic_on_interruption(tmp_path, monkeypatch):
    """状态写盘必须原子：替换失败时旧文件保持完整，不能丢持仓。"""
    engine = AdviceEngine(config=default_config('legacy'), store_root=tmp_path)
    state_dir = tmp_path / 'state'
    first = {'600000.SH': _holding('600000.SH', 100)}
    path = engine.save_state(state_dir, 'short', date(2026, 1, 5),
                             1_000_000, first)
    original = path.read_text(encoding='utf-8')

    def _boom(*_args, **_kwargs):
        raise OSError('模拟断电/磁盘满')

    monkeypatch.setattr('src.data.atomic_write.os.replace', _boom)
    second = {'600000.SH': _holding('600000.SH', 200)}
    with pytest.raises(OSError):
        engine.save_state(state_dir, 'short', date(2026, 1, 6),
                          1_000_000, second)
    assert path.read_text(encoding='utf-8') == original
    assert not list(state_dir.glob('.*.tmp'))
    assert set(engine.load_state(state_dir, 'short')) == {'600000.SH'}
    assert engine.load_state(state_dir, 'short')['600000.SH'].shares == 100


def test_save_state_verifies_readback(tmp_path, monkeypatch):
    """写入后读回比对：落盘内容与本次不一致必须显式报错。"""
    engine = AdviceEngine(config=default_config('legacy'), store_root=tmp_path)
    state_dir = tmp_path / 'state'
    monkeypatch.setattr(
        'src.advice.pipeline.write_text_atomic',
        lambda text, path: Path(path).write_text(
            '{"trade_date": "2026-11-16", "holdings": []}', encoding='utf-8'))
    with pytest.raises(RuntimeError, match='校验不一致'):
        engine.save_state(state_dir, 'short', date(2026, 11, 16), 1_000_000,
                          {'600000.SH': _holding('600000.SH', 100)})


def test_save_state_rejects_date_regression(tmp_path):
    """旧日结果不得覆盖更新日的状态，避免链条整日漏记。"""
    engine = AdviceEngine(config=default_config('legacy'), store_root=tmp_path)
    state_dir = tmp_path / 'state'
    path = engine.save_state(state_dir, 'short', date(2026, 11, 17),
                             1_000_000, {'600000.SH': _holding('600000.SH', 200)})
    engine.save_state(state_dir, 'short', date(2026, 11, 16),
                      1_000_000, {'600000.SH': _holding('600000.SH', 100)})
    assert '"2026-11-17"' in path.read_text(encoding='utf-8')
    assert engine.load_state(state_dir, 'short')['600000.SH'].shares == 200


def test_deferred_sell_does_not_free_cash_or_slot(tmp_path):
    """卖出被换手上限延后时，未释放的资金与槽位不得用于开新仓。"""
    config = default_config('legacy')
    engine = AdviceEngine(config=config, store_root=tmp_path)
    tier = config.tier('short')
    state = {'X': _holding('X', 5_000), 'Y': _holding('Y', 40_000),
             'Z': _holding('Z', 25_000)}
    by_code = {code: {'raw_close': 10.0} for code in state}
    exits = {code: HoldingDecision(code, 'SELL', 0.10, 3, 25, -0.01)
             for code in ('X', 'Y')}
    decisions = dict(exits)
    decisions['Z'] = HoldingDecision('Z', 'HOLD', 0.70, 0, 25, 0.02)
    alloc_by_code = {f'B{index}': Allocation(
        ts_code=f'B{index}', target_weight=0.08, shares=8_000, price=10.0,
        industry='沪主板') for index in range(4)}

    plan, admitted_sells, admitted_buys = engine._apply_turnover(
        state, exits, decisions, by_code, alloc_by_code, 1_000_000, tier)

    # 换手上限：X(50k) 放行，Y(400k) 超预算延后
    assert admitted_sells == {'X'}
    deferred_sells = {intent.ts_code for intent in plan.deferred
                      if intent.side == 'sell'}
    assert 'Y' in deferred_sells
    # 延后卖出仍持有 400k，可投 900k - 650k = 250k → 只能放行 3 笔 80k 买入
    assert admitted_buys == {'B0', 'B1', 'B2'}
    deferred_buys = {intent.ts_code for intent in plan.deferred
                     if intent.side == 'buy'}
    assert 'B3' in deferred_buys
    assert plan.gross_notional == pytest.approx(50_000 + 240_000)

    # 槽位同样不释放：留存 2 只、上限 2 → 空余 0，全部买入延后
    tight = dataclasses.replace(tier, max_positions=2)
    plan2, _sells2, buys2 = engine._apply_turnover(
        state, exits, decisions, by_code, alloc_by_code, 1_000_000, tight)
    assert buys2 == set()
    assert {intent.ts_code for intent in plan2.deferred
            if intent.side == 'buy'} == set(alloc_by_code)


def test_invested_counts_deferred_sell_holding(tmp_path):
    """延后卖出仍保留持仓：invested 必须计入，现金不得被高估。"""
    engine = AdviceEngine(config=default_config('legacy'), store_root=tmp_path)
    advice = TierAdvice(tier='short', label='短线', trade_date=date(2026, 1, 6))

    def rec(direction: str, weight: float, disposition: str = 'active'):
        return Recommendation(
            trade_date=date(2026, 1, 6), ts_code=f'{direction}-{weight}',
            name='X', direction=direction, target_weight=weight, shares=100,
            ref_price=10.0, horizon='短线', validity_days=30, confidence=0.5,
            top_factors=[], risk_notes=[], industry='沪主板',
            industry_source='code', score=0.0, score_percentile=0.0,
            disposition=disposition)

    advice.rows = [
        rec(DIRECTION_HOLD, 0.25, 'deferred'),  # 延后卖出：仍持仓
        rec(DIRECTION_BUY, 0.10, 'deferred'),   # 延后买入：未建仓
        rec(DIRECTION_BUY, 0.15),
    ]
    plan = SimpleNamespace(gross_notional=0.0, deferred=[])
    risk = SimpleNamespace(counts={}, audit=[], notes=lambda *args, **kwargs: [])
    engine._fill_stats(advice, plan, [], [], [], 1_000_000.0, {}, 0, {},
                       risk, block_new_buys=False)

    assert advice.invested == pytest.approx(400_000.0)
    assert advice.cash == pytest.approx(600_000.0)


def test_generate_does_not_write_repo_advice_artifacts(tmp_path):
    """generate 未显式传产物目录时，不得把夹具快照写进仓库 reports/。"""
    repo_dir = Path(__file__).resolve().parents[1] / 'reports' / 'advice' / 'ic_monitor'

    def snapshot() -> dict[str, tuple[int, int]]:
        if not repo_dir.is_dir():
            return {}
        return {path.name: (path.stat().st_size, path.stat().st_mtime_ns)
                for path in repo_dir.iterdir() if path.is_file()}

    before = snapshot()
    root = build_store(tmp_path / 'local_store', _codes(),
                       end=date(2026, 6, 30), days=420)
    engine = AdviceEngine(config=default_config('legacy'), store_root=root)
    engine.generate(as_of=date(2026, 6, 30), equity=1_000_000,
                    tiers=['short', 'mid', 'long'], codes=_codes(),
                    state_dir=tmp_path / 'state', persist_state=False)
    assert snapshot() == before
