"""2026-11-29 三项定性修复的回归测试：池视图容忍度、估值超时预算、manifest 白名单。"""

import json
from datetime import date, timedelta

import polars as pl

from src.data.quality._freshness_tables import (
    KIND_POOL,
    POOL_LAG_WARN_MAX,
    FreshnessReport,
    FreshnessRow,
    TableSpec,
    _pool_row,
    classify_uncovered,
    format_report,
    format_summary,
    load_unmonitored_enforcement,
)
from tools.daily_update import (
    SIDE_OUTPUTS,
    VALUATION_TIMEOUT_MAX,
    _valuation_timeout_budget,
)


def _calendar(start: date, end: date) -> list[date]:
    days, cur = [], start
    while cur <= end:
        if cur.weekday() < 5:
            days.append(cur)
        cur += timedelta(days=1)
    return days


def _store(tmp_path, data_end: date):
    pool = tmp_path / 'meta' / 'multi_asset' / 'etf_pool.parquet'
    pool.parent.mkdir(parents=True)
    pl.DataFrame({'ts_code': ['510300.SH'], 'coverage_end': [data_end]}).write_parquet(pool)
    quote = tmp_path / 'quotes' / 'fund' / 'sh' / '510300.SH.parquet'
    quote.parent.mkdir(parents=True)
    pl.DataFrame({'date': [data_end], 'close': [1.0]}).write_parquet(quote)
    return tmp_path


def test_pool_weekly_tolerance_ok_within_week(tmp_path):
    end = date(2026, 11, 27)
    cal = _calendar(date(2026, 11, 2), end)
    spec = TableSpec('多资产 ETF 候选池', 'meta/multi_asset/etf_pool.parquet',
                     KIND_POOL, 'coverage_end')
    row = _pool_row(_store(tmp_path, date(2026, 11, 20)), spec, end, cal)
    assert POOL_LAG_WARN_MAX == 5
    assert row.verdict == 'ok', row.detail


def test_pool_warns_beyond_one_week(tmp_path):
    end = date(2026, 11, 27)
    cal = _calendar(date(2026, 11, 2), end)
    spec = TableSpec('多资产 ETF 候选池', 'meta/multi_asset/etf_pool.parquet',
                     KIND_POOL, 'coverage_end')
    row = _pool_row(_store(tmp_path, date(2026, 11, 19)), spec, end, cal)
    assert row.verdict == 'warning'


def _unmonitored_row(rel: str) -> FreshnessRow:
    return FreshnessRow(label=rel.rsplit('/', 1)[-1], rel_path=rel, kind='unmonitored',
                        data_end=None, quotes_end=date(2026, 12, 25), lag=None,
                        verdict='unmonitored',
                        detail='未纳入监控且未登记豁免（config/unmonitored_registry.json）；'
                               'advisory，不阻断门禁')


def test_unmonitored_table_is_advisory_in_advisory_mode():
    """advisory 模式（历史默认）：未纳管表单列一栏可见，但不进 warning、不影响 report.ok。"""
    uncovered = ['meta/st/st_price_inferred.parquet']
    exempted, unmonitored = classify_uncovered(uncovered, registry={}, coverage={})
    assert exempted == []
    assert unmonitored == uncovered

    report = FreshnessReport(quotes_end=date(2026, 12, 25),
                             rows=[_unmonitored_row(uncovered[0])],
                             doc_uncovered=uncovered, unmonitored=unmonitored)
    assert [row.verdict for row in report.rows] == ['unmonitored']
    assert report.warnings == []
    assert report.ok is True
    assert '未纳管 1 张（advisory）' in format_summary(report)
    rendered = format_report(report)
    assert '未纳管表 1 张（advisory，不阻断门禁' in rendered
    assert '  - meta/st/st_price_inferred.parquet' in rendered


def test_unmonitored_blocking_switch_restores_gate():
    """显式开关恢复阻断：同一批未纳管表让 report.ok 变假，且报告写明阻断。"""
    uncovered = ['meta/st/st_price_inferred.parquet']
    report = FreshnessReport(quotes_end=date(2026, 12, 25),
                             rows=[_unmonitored_row(uncovered[0])],
                             doc_uncovered=uncovered, unmonitored=uncovered,
                             unmonitored_blocking=True)
    assert report.ok is False
    assert '未纳管 1 张（阻断门禁）' in format_summary(report)
    assert '未纳管表 1 张（阻断门禁' in format_report(report)


def test_shipped_enforcement_is_blocking():
    """仓内配置 2026-12-28 起默认 blocking：未纳管即失败，且报告能指到具体表。"""
    assert load_unmonitored_enforcement() == 'blocking'
    rel = 'meta/probe/unregistered_probe.parquet'
    report = FreshnessReport(quotes_end=date(2026, 12, 25),
                             rows=[_unmonitored_row(rel)], doc_uncovered=[rel],
                             unmonitored=[rel],
                             unmonitored_blocking=load_unmonitored_enforcement() == 'blocking')
    assert report.ok is False
    rendered = format_report(report)
    assert '未纳管表 1 张（阻断门禁' in rendered
    assert f'  - {rel}' in rendered


def test_unmonitored_enforcement_falls_back_to_advisory(tmp_path):
    """配置缺文件 / 缺字段 / 值非法一律回落 advisory（仅解析失败的安全侧降级）。"""
    assert load_unmonitored_enforcement(tmp_path / 'missing.json') == 'advisory'
    path = tmp_path / 'registry.json'
    path.write_text(json.dumps({'enforcement': 'blocking', 'tables': []}), encoding='utf-8')
    assert load_unmonitored_enforcement(path) == 'blocking'
    path.write_text(json.dumps({'enforcement': 'maybe', 'tables': []}), encoding='utf-8')
    assert load_unmonitored_enforcement(path) == 'advisory'


def test_registered_exemption_is_silent():
    """已登记豁免 → 既不计入未纳管，也不影响 report.ok。"""
    uncovered = ['meta/st/st_price_inferred.parquet']
    registry = {uncovered[0]: {'rel_path': uncovered[0], 'reason': '按需重建',
                               'rebuild_trigger': 'ST 链重裁定', 'registered': '2026-12-27'}}
    exempted, unmonitored = classify_uncovered(uncovered, registry=registry, coverage={})
    assert unmonitored == []
    assert exempted == uncovered

    report = FreshnessReport(quotes_end=date(2026, 12, 25), doc_uncovered=uncovered,
                             exempted=exempted)
    assert report.ok is True
    assert '未纳管 0 张' in format_summary(report)
    assert '未纳管表' not in format_report(report)


def test_monitored_or_scheduled_table_is_silent():
    """有保鲜契约 / 日更门控的路径不算未处理。"""
    uncovered = ['factors/x.parquet', 'meta/y.parquet', 'meta/z.parquet']
    coverage = {'factors/x.parquet': 'monitored', 'meta/y.parquet': 'scheduled'}
    exempted, unmonitored = classify_uncovered(uncovered, registry={}, coverage=coverage)
    assert unmonitored == ['meta/z.parquet']
    assert exempted == []


def test_valuation_budget_matches_measured_throughput():
    # 批量路径按待补交易日数计：单日约 8s（含翻页与重试），基础段覆盖合并
    assert _valuation_timeout_budget(10) == 240 + int(10 * 8.0)
    assert _valuation_timeout_budget(0) == 240
    assert _valuation_timeout_budget(None) == VALUATION_TIMEOUT_MAX == 1800


def test_quotes_manifest_registered_as_side_output():
    assert 'quotes/manifest.json' in SIDE_OUTPUTS


def test_split_known_unserved_only_exact_local_end(tmp_path):
    from tools.daily_update import UNSERVED_REL, _split_known_unserved

    path = tmp_path / UNSERVED_REL
    path.parent.mkdir(parents=True)
    path.write_text('{"A": {"local_end": "2026-11-27", "reason": "no_bar"}}',
                    encoding='utf-8')
    gaps = [
        {'ts_code': 'A', 'local_end': '2026-11-27'},
        {'ts_code': 'A', 'local_end': '2026-11-26'},
        {'ts_code': 'B', 'local_end': '2026-11-27'},
    ]
    known, rest = _split_known_unserved(tmp_path, gaps)
    assert len(known) == 1 and known[0]['reason'] == 'no_bar'
    # 同一代码出现新的断裂必须重新计入真缺口，不能被旧登记掩盖
    assert len(rest) == 2


def test_split_source_lag_marks_registered_pending_only(tmp_path):
    """tail_gap_pending 的 source_lag 必须单列；更早的断裂仍算真缺口。"""
    from tools.daily_update import TAIL_GAP_REGISTRY_REL, _split_source_lag

    index_dir = tmp_path / 'quotes' / 'index' / 'sh'
    index_dir.mkdir(parents=True)
    for code in ('801010.SH', '801020.SH', '880665.SH'):
        (index_dir / f'{code}.parquet').write_bytes(b'x')
    reg = tmp_path / TAIL_GAP_REGISTRY_REL
    reg.parent.mkdir(parents=True)
    reg.write_text(json.dumps({'pending': {'sw_industry_index': {
        'dataset': 'quotes/index/sh/801*.parquet',
        'status': 'source_lag',
        'gap': {'start': '2026-12-11', 'end': '2026-12-11'},
    }}}, ensure_ascii=False), encoding='utf-8')
    gaps = [
        {'data_type': 'index', 'ts_code': '801010.SH', 'local_end': '2026-12-10'},
        {'data_type': 'index', 'ts_code': '801020.SH', 'local_end': '2026-11-20'},
        {'data_type': 'index', 'ts_code': '880665.SH', 'local_end': '2026-12-10'},
    ]
    lag, rest = _split_source_lag(tmp_path, gaps)
    assert [item['ts_code'] for item in lag] == ['801010.SH']
    assert lag[0]['reason'] == 'source_lag'
    # 801020 比登记缺口早 21 天、880665 不在通配内，二者都必须留在真缺口
    assert {item['ts_code'] for item in rest} == {'801020.SH', '880665.SH'}


def test_split_source_lag_no_registry_keeps_everything(tmp_path):
    from tools.daily_update import _split_source_lag

    gaps = [{'data_type': 'index', 'ts_code': '801010.SH', 'local_end': '2026-12-10'}]
    lag, rest = _split_source_lag(tmp_path, gaps)
    assert lag == [] and rest == gaps


def _register_source_lag(tmp_path, start: str) -> None:
    """写一条 source_lag 登记，并铺出可被通配命中的指数分片。"""
    from tools.daily_update import TAIL_GAP_REGISTRY_REL

    index_dir = tmp_path / 'quotes' / 'index' / 'sh'
    index_dir.mkdir(parents=True, exist_ok=True)
    for code in ('801010.SH', '801020.SH'):
        (index_dir / f'{code}.parquet').write_bytes(b'x')
    reg = tmp_path / TAIL_GAP_REGISTRY_REL
    reg.parent.mkdir(parents=True, exist_ok=True)
    reg.write_text(json.dumps({'pending': {'sw_industry_index': {
        'dataset': 'quotes/index/sh/801*.parquet',
        'status': 'source_lag',
        'gap': {'start': start, 'end': start},
    }}}, ensure_ascii=False), encoding='utf-8')


def test_split_source_lag_tolerates_long_holiday_gaps(tmp_path, monkeypatch):
    """国庆 8 天 / 春节 10 天间隔在交易日口径下只差 1 个交易日，不算真缺口。"""
    from tools.daily_update import _split_source_lag

    for local_end, start in (('2026-09-30', '2026-10-08'),
                             ('2027-02-05', '2027-02-15')):
        _register_source_lag(tmp_path, start)
        def _stub(day, root=None, *, _start=start, **_):
            return date.fromisoformat(_start)

        monkeypatch.setattr(
            'src.data.trading_calendar.next_trading_day', _stub)
        gaps = [{'data_type': 'index', 'ts_code': '801010.SH',
                 'local_end': local_end}]
        lag, rest = _split_source_lag(tmp_path, gaps)
        assert [item['ts_code'] for item in lag] == ['801010.SH'], (local_end, start)
        assert lag[0]['reason'] == 'source_lag'
        assert rest == []


def test_split_source_lag_weekend_gap_unchanged(tmp_path):
    """短假行为不变：周五末根、周一登记起点仍按源端滞后放行（真实工作日日历）。"""
    from tools.daily_update import _split_source_lag

    _register_source_lag(tmp_path, '2026-12-14')
    gaps = [{'data_type': 'index', 'ts_code': '801010.SH',
             'local_end': '2026-12-11'}]
    lag, rest = _split_source_lag(tmp_path, gaps)
    assert [item['ts_code'] for item in lag] == ['801010.SH']
    assert rest == []


def test_code_gaps_excludes_registered_and_counts_new(tmp_path):
    from src.data.quality._freshness_tables import (
        UNSERVED_REGISTRY_REL,
        code_gaps,
    )
    (tmp_path / 'meta').mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        'ts_code': ['A.SH', 'B.SH', 'C.SH'],
        'end': [date(2026, 11, 20), date(2026, 11, 20), date(2026, 11, 27)],
    }).write_parquet(tmp_path / 'meta' / 'daily_index.parquet')
    reg = tmp_path / UNSERVED_REGISTRY_REL
    reg.parent.mkdir(parents=True, exist_ok=True)
    reg.write_text('{"A.SH": {"local_end": "2026-11-20"}}', encoding='utf-8')
    assert code_gaps(tmp_path, date(2026, 11, 27)) == (1, 1)
    # A 的末根变化后即视为新的活跃缺口
    reg.write_text('{"A.SH": {"local_end": "2026-11-19"}}', encoding='utf-8')
    assert code_gaps(tmp_path, date(2026, 11, 27)) == (2, 2)
    assert code_gaps(tmp_path, None) == (0, 0)
