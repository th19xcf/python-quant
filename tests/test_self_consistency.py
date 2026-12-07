"""数值自洽性只读体检的规则回归（2026-12-07）。

逐条覆盖「命中 / 不命中」，并用今日已知案例的形态做夹具：
- 79 只因子恒 1.0 但有送转 → R1 命中；已修复（因子有跳变）→ 不命中；
- 920305 覆盖起点越界 → R2 命中；校正到行情起点 → 不命中；
- 14 行取消/否决与同比例实施并存 → R3 命中；已标「已被替代」→ 不命中；
- A11 1,087 行按事件复算对得上却挂 pending → R4 命中；calc_err>1% → 不命中；
- 台账在跑无 owner/长期无更新 → R6 命中；有 owner 且近期更新 → 不命中；
- 同除权日同比例重复（002566）→ R7 命中；同除权日不同比例或已标「已被替代」→ 不命中；
- R5 只确认 code_suffix 已接入，不重复扫描。
"""
from __future__ import annotations

import csv
import json
from datetime import date
from pathlib import Path

import polars as pl

from src.data.quality.self_consistency import load_config, run_rules


def _factor(root: Path, rows: list[dict]) -> None:
    path = root / 'factors'
    path.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(rows).write_parquet(path / 'stock_adj_factor.parquet')


def _dividend(root: Path, rows: list[dict]) -> None:
    path = root / 'factors'
    path.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(rows).write_parquet(path / 'stock_dividend.parquet')


def _factor_rows(code: str, start: date, factors: list[float]) -> list[dict]:
    return [{'ts_code': code, 'trade_date': date.fromordinal(start.toordinal() + i),
             'hfq_factor': value} for i, value in enumerate(factors)]


def _div_row(code: str, ex_date: date | None, cash: float, share: float,
             progress: str = '实施分配',
             report: date | None = None,
             share_div_fix: float | None = None,
             no_ex_rights: bool = False) -> dict:
    return {'ts_code': code, 'ex_date': ex_date, 'cash_div': cash,
            'share_div': share, 'share_div_fix': share_div_fix,
            'no_ex_rights': no_ex_rights, 'rights_issue_ratio': None,
            'progress': progress, 'report_period': report,
            'plan_notice_date': report}


def test_r1_flat_factor_with_dividend_hits(tmp_path):
    _factor(tmp_path, _factor_rows('000001.SZ', date(2020, 1, 1), [1.0] * 10))
    _dividend(tmp_path, [_div_row('000001.SZ', date(2020, 1, 5), 0.0, 1.0)])
    result = run_rules(tmp_path, date(2026, 12, 7),
                       enabled=['adj_factor_event_conflict'])[0]
    assert result.status == 'hit'
    assert result.hits >= 1
    assert any(s.get('kind') == 'factor_flat' for s in result.samples)


def test_r1_factor_moves_with_event_not_hit(tmp_path):
    rows = _factor_rows('000001.SZ', date(2020, 1, 1), [1.0] * 5 + [1.5] * 5)
    _factor(tmp_path, rows)
    _dividend(tmp_path, [_div_row('000001.SZ', date(2020, 1, 6), 0.0, 0.5)])
    result = run_rules(tmp_path, date(2026, 12, 7),
                       enabled=['adj_factor_event_conflict'])[0]
    assert result.hits == 0


def test_r1_event_outside_quote_range_not_hit(tmp_path):
    _factor(tmp_path, _factor_rows('000001.SZ', date(2020, 1, 1), [1.0] * 10))
    _dividend(tmp_path, [_div_row('000001.SZ', date(2019, 1, 5), 0.0, 1.0)])
    result = run_rules(tmp_path, date(2026, 12, 7),
                       enabled=['adj_factor_event_conflict'])[0]
    assert result.hits == 0


def test_r1_underreaction_hits(tmp_path):
    rows = _factor_rows('000002.SZ', date(2020, 1, 1), [1.0] * 5 + [1.02] * 5)
    _factor(tmp_path, rows)
    _dividend(tmp_path, [_div_row('000002.SZ', date(2020, 1, 6), 0.0, 1.0)])
    result = run_rules(tmp_path, date(2026, 12, 7),
                       enabled=['adj_factor_event_conflict'])[0]
    assert result.hits >= 1
    assert any(s.get('kind') == 'underreact' for s in result.samples)


def test_r1_suspended_event_delayed_jump_not_hit(tmp_path):
    """停牌跨除权日：因子跳变落在复牌首日（日历滞后 100 天）不算矛盾。"""
    rows = (_factor_rows('000003.SZ', date(2020, 1, 1), [1.0] * 5)
            + _factor_rows('000003.SZ', date(2020, 4, 20), [2.0] * 5))
    _factor(tmp_path, rows)
    _dividend(tmp_path, [_div_row('000003.SZ', date(2020, 1, 6), 0.0, 1.0)])
    result = run_rules(tmp_path, date(2026, 12, 7),
                       enabled=['adj_factor_event_conflict'])[0]
    assert result.hits == 0


def test_r1_share_div_fix_zero_not_hit(tmp_path):
    """原始 share_div=0.56 但修正列为 0（价格未除权），不应判矛盾。"""
    _factor(tmp_path, _factor_rows('601258.SH', date(2019, 12, 20), [1.0] * 20))
    _dividend(tmp_path, [_div_row('601258.SH', date(2019, 12, 30), 0.0, 0.56416,
                                  share_div_fix=0.0)])
    result = run_rules(tmp_path, date(2026, 12, 7),
                       enabled=['adj_factor_event_conflict'])[0]
    assert result.hits == 0


def test_r1_no_ex_rights_event_not_hit(tmp_path):
    """no_ex_rights 事件不影响除权价，不参与因子涨幅判定。"""
    _factor(tmp_path, _factor_rows('600001.SH', date(2020, 1, 1), [1.0] * 10))
    _dividend(tmp_path, [_div_row('600001.SH', date(2020, 1, 5), 0.0, 1.0,
                                  no_ex_rights=True)])
    result = run_rules(tmp_path, date(2026, 12, 7),
                       enabled=['adj_factor_event_conflict'])[0]
    assert result.hits == 0


def test_r1_first_change_after_event_not_last(tmp_path):
    """事件后 45 天内先发生送转跳变、随后现金分红小变化，不得取最后一个变化。"""
    factors = [1.0] * 5 + [2.0] * 3 + [2.02] * 2
    _factor(tmp_path, _factor_rows('000004.SZ', date(2020, 1, 1), factors))
    _dividend(tmp_path, [
        _div_row('000004.SZ', date(2020, 1, 6), 0.0, 1.0),
        _div_row('000004.SZ', date(2020, 1, 9), 0.01, 0.0),
    ])
    result = run_rules(tmp_path, date(2026, 12, 7),
                       enabled=['adj_factor_event_conflict'])[0]
    assert result.hits == 0



def _quotes(root: Path, code: str, start: date, end: date) -> None:
    path = root / 'quotes' / 'stock' / 'bj'
    path.mkdir(parents=True, exist_ok=True)
    days = (end - start).days + 1
    frame = pl.DataFrame([{
        'ts_code': code, 'date': date.fromordinal(start.toordinal() + i)}
        for i in range(days)])
    frame.write_parquet(path / f'{code}.parquet')


def _coverage(root: Path, rows: list[dict]) -> None:
    path = root / 'meta' / 'st' / 'raw'
    path.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(rows).write_parquet(path / 'reviewed_coverage.parquet')


def test_r2_coverage_after_last_quote_hits(tmp_path):
    _quotes(tmp_path, '920305.BJ', date(2021, 1, 4), date(2021, 12, 31))
    _coverage(tmp_path, [{'ts_code': '920305.BJ',
                          'coverage_start': date(2022, 1, 4)}])
    result = run_rules(tmp_path, date(2026, 12, 7),
                       enabled=['coverage_start_violation'])[0]
    assert result.status == 'hit'
    assert result.hits == 1


def test_r2_coverage_at_quote_start_not_hit(tmp_path):
    _quotes(tmp_path, '920305.BJ', date(2021, 1, 4), date(2021, 12, 31))
    _coverage(tmp_path, [{'ts_code': '920305.BJ',
                          'coverage_start': date(2021, 1, 4)}])
    result = run_rules(tmp_path, date(2026, 12, 7),
                       enabled=['coverage_start_violation'])[0]
    assert result.hits == 0


def test_r2_first_st_segment_later_than_first_quote_not_hit(tmp_path):
    """首个 ST 段晚于首个交易日但仍在交易期内，属 ST 覆盖正常口径，不判越界。"""
    _quotes(tmp_path, '000003.SZ', date(1991, 7, 3), date(2002, 4, 26))
    _coverage(tmp_path, [{'ts_code': '000003.SZ',
                          'coverage_start': date(2000, 5, 9),
                          'evidence': '最早裁定 ST 段起点 2000-05-09'}])
    result = run_rules(tmp_path, date(2026, 12, 7),
                       enabled=['coverage_start_violation'])[0]
    assert result.hits == 0


def test_r2_snapshot_anchor_shift_marker_hits(tmp_path):
    """evidence 标 snapshot_anchor_shift 的窗口即使未晚于末根行情也应命中。"""
    _quotes(tmp_path, '920023.BJ', date(2023, 2, 2), date(2026, 12, 4))
    _coverage(tmp_path, [{'ts_code': '920023.BJ',
                          'coverage_start': date(2026, 11, 9),
                          'evidence': '佐证=quote（snapshot_anchor_shift）'}])
    result = run_rules(tmp_path, date(2026, 12, 7),
                       enabled=['coverage_start_violation'])[0]
    assert result.hits == 1



def test_r3_cancel_with_same_ratio_implementation_hits(tmp_path):
    _dividend(tmp_path, [
        _div_row('000958.SZ', None, 0.06, 0.0, '取消分配（终态）',
                 date(2021, 4, 27)),
        _div_row('000958.SZ', date(2021, 11, 15), 0.06, 0.0, '实施分配',
                 date(2021, 8, 27)),
    ])
    result = run_rules(tmp_path, date(2026, 12, 7),
                       enabled=['dividend_status_conflict'])[0]
    assert result.status == 'hit'
    assert result.hits == 1


def test_r3_resolved_or_different_ratio_not_hit(tmp_path):
    _dividend(tmp_path, [
        _div_row('000048.SZ', None, 0.0, 0.03, '已被替代', date(2019, 4, 15)),
        _div_row('000048.SZ', date(2019, 11, 8), 0.0, 0.03, '实施分配',
                 date(2019, 8, 31)),
        _div_row('600000.SH', None, 0.1, 0.0, '取消分配（终态）',
                 date(2021, 4, 27)),
        _div_row('600000.SH', date(2021, 6, 1), 0.2, 0.0, '实施分配',
                 date(2021, 5, 1)),
    ])
    result = run_rules(tmp_path, date(2026, 12, 7),
                       enabled=['dividend_status_conflict'])[0]
    assert result.hits == 0


def test_r7_same_ex_date_same_ratio_duplicate_hits(tmp_path):
    _dividend(tmp_path, [
        _div_row('002566.SZ', date(2012, 4, 18), 0.2, 1.0, '实施分配'),
        _div_row('002566.SZ', date(2012, 4, 18), 0.2, 1.0, None),
    ])
    result = run_rules(tmp_path, date(2026, 12, 7),
                       enabled=['dividend_duplicate_effective'])[0]
    assert result.status == 'hit'
    assert result.hits == 1
    assert result.rows == 2
    assert result.samples[0]['ts_code'] == '002566.SZ'


def test_r7_same_date_different_ratio_not_hit(tmp_path):
    _dividend(tmp_path, [
        # 同除权日不同比例：独立事件，不应命中
        _div_row('600188.SH', date(2023, 7, 17), 3.07, 0.5),
        _div_row('600188.SH', date(2023, 7, 17), 1.23, 0.0),
        # 同比例但旧行已标「已被替代」：已处理，不应命中
        _div_row('002566.SZ', date(2012, 4, 18), 0.2, 1.0, '已被替代'),
        _div_row('002566.SZ', date(2012, 4, 18), 0.2, 1.0, '实施分配'),
    ])
    result = run_rules(tmp_path, date(2026, 12, 7),
                       enabled=['dividend_duplicate_effective'])[0]
    assert result.status == 'ok'
    assert result.hits == 0


def _a11_registry(root: Path, rows: list[dict]) -> None:
    path = root / 'meta' / 'registry'
    path.mkdir(parents=True, exist_ok=True)
    target = path / 'a11_factor_without_action_20261207.csv'
    with target.open('w', encoding='utf-8', newline='') as handle:
        writer = csv.DictWriter(
            handle, fieldnames=['ts_code', 'trade_date', 'calc_err', 'status'])
        writer.writeheader()
        writer.writerows(rows)


def test_r4_pending_backfillable_hits(tmp_path):
    _a11_registry(tmp_path, [
        {'ts_code': '300799.SZ', 'trade_date': '2021-06-17',
         'calc_err': '0.002661', 'status': 'pending_external'},
        {'ts_code': '833874.BJ', 'trade_date': '2016-09-14',
         'calc_err': '0.087', 'status': 'pending_external'},
        {'ts_code': '000007.SZ', 'trade_date': '2017-07-17',
         'calc_err': '0.0', 'status': 'resolved'},
    ])
    result = run_rules(tmp_path, date(2026, 12, 7),
                       enabled=['a11_pending_backfillable'])[0]
    assert result.status == 'hit'
    assert result.hits == 1
    assert result.samples[0]['ts_code'] == '300799.SZ'


def test_r4_old_registry_without_calc_err_skipped(tmp_path):
    path = tmp_path / 'meta' / 'registry'
    path.mkdir(parents=True)
    target = path / 'a11_factor_without_action_20261130.csv'
    target.write_text(
        'ts_code,trade_date,abs_delta,min_gap,status\n'
        '000007.SZ,2017-07-17,2.64,56,known_gap_pending_event_backfill\n',
        encoding='utf-8')
    result = run_rules(tmp_path, date(2026, 12, 7),
                       enabled=['a11_pending_backfillable'])[0]
    assert result.status == 'skipped'
    assert result.rows == 1


def _ledger(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = ['id', 'found_date', 'source', 'title', 'severity', 'status',
              'owner_session', 'close_evidence', 'updated_at', 'note']
    with path.open('w', encoding='utf-8', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def test_r6_ledger_stale_rows_hit(tmp_path):
    ledger = tmp_path / 'todo_ledger.csv'
    _ledger(ledger, [
        {'id': 'TODO-0027', 'title': '回填耗时', 'status': '在跑',
         'owner_session': '', 'updated_at': '2026-12-01'},
        {'id': 'TODO-0031', 'title': '观察项', 'status': '在跑',
         'owner_session': '日更观察', 'updated_at': '2026-11-01'},
        {'id': 'TODO-0040', 'title': '正常', 'status': '在跑',
         'owner_session': '某会话', 'updated_at': '2026-12-06'},
        {'id': 'TODO-0041', 'title': '待派', 'status': '待派',
         'owner_session': '', 'updated_at': '2026-01-01'},
    ])
    # ledger 默认指向仓库 docs/ops，不受 tmp 控制；用规则函数直测配置覆盖
    from src.data.quality.self_consistency import _r6_ledger  # noqa: PLC0415
    result = _r6_ledger(tmp_path, date(2026, 12, 7),
                        {'stale_days': 14, 'ledger_path': str(ledger)})
    assert result.hits == 2
    assert {row['id'] for row in result.samples} == {'TODO-0027', 'TODO-0031'}


def test_config_can_disable_rule(tmp_path):
    config = tmp_path / 'rules.json'
    config.write_text(json.dumps({'rules': {
        'adj_factor_event_conflict': {'enabled': False}}}), encoding='utf-8')
    loaded = load_config(config)
    assert loaded['rules']['adj_factor_event_conflict']['enabled'] is False
    _factor(tmp_path, _factor_rows('000001.SZ', date(2020, 1, 1), [1.0] * 5))
    _dividend(tmp_path, [_div_row('000001.SZ', date(2020, 1, 3), 0.0, 1.0)])
    result = run_rules(tmp_path, date(2026, 12, 7),
                       enabled=['adj_factor_event_conflict'],
                       config_path=config)[0]
    assert result.status == 'skipped'


def test_code_suffix_already_wired():
    from src.data.quality.self_consistency import _r5_code_suffix  # noqa: PLC0415
    result = _r5_code_suffix(Path('.'))
    assert result.status == 'ok'
    assert 'dataset_health' in result.detail


def test_daily_health_calls_self_consistency():
    source = (Path(__file__).resolve().parents[1]
              / 'tools' / 'dataset_health_check.py').read_text(encoding='utf-8')
    assert 'self_consistency' in source
    assert 'run_rules' in source


def test_known_79_flat_factor_codes_detected(tmp_path):
    """今日已知案例：79 只因子恒 1.0 却有送转，规则应一次全部挑出。"""
    factor_rows: list[dict] = []
    div_rows: list[dict] = []
    for i in range(79):
        code = f'{i + 1:06d}.SZ'
        factor_rows += _factor_rows(code, date(2020, 1, 1), [1.0] * 6)
        div_rows.append(_div_row(code, date(2020, 1, 3), 0.0, 1.0))
    _factor(tmp_path, factor_rows)
    _dividend(tmp_path, div_rows)
    result = run_rules(tmp_path, date(2026, 12, 7),
                       enabled=['adj_factor_event_conflict'])[0]
    assert '因子恒定 79 只' in result.detail
    assert result.hits >= 79


def test_known_920305_coverage_violation_detected(tmp_path):
    """今日已知案例：920305 覆盖起点晚于行情末根，应命中；校正后不命中。"""
    _quotes(tmp_path, '920305.BJ', date(2021, 8, 26), date(2026, 7, 29))
    _coverage(tmp_path, [{'ts_code': '920305.BJ',
                          'coverage_start': date(2026, 11, 9)}])
    result = run_rules(tmp_path, date(2026, 12, 7),
                       enabled=['coverage_start_violation'])[0]
    assert result.hits == 1
    _coverage(tmp_path, [{'ts_code': '920305.BJ',
                          'coverage_start': date(2021, 8, 26)}])
    result = run_rules(tmp_path, date(2026, 12, 7),
                       enabled=['coverage_start_violation'])[0]
    assert result.hits == 0


def test_known_14_superseded_rows_detected(tmp_path):
    """今日已知案例：14 行取消/否决后存在同比例实施行，应全部命中。"""
    rows: list[dict] = []
    for i in range(14):
        code = f'{600000 + i:06d}.SH'
        rows.append(_div_row(code, None, 0.2, 0.0, '取消分配（终态）',
                             date(2020, 12, 31)))
        rows.append(_div_row(code, date(2021, 11, 15), 0.2, 0.0, '实施分配',
                             date(2021, 8, 27)))
    _dividend(tmp_path, rows)
    result = run_rules(tmp_path, date(2026, 12, 7),
                       enabled=['dividend_status_conflict'])[0]
    assert result.hits == 14


def test_known_1087_a11_backfillable_detected(tmp_path):
    """今日已知案例：1,087 行按事件复算 ≤1% 却标 pending，应全部挑出。"""
    rows = [{'ts_code': f'{i % 300:06d}.SZ',
             'trade_date': '2020-06-01',
             'calc_err': '0.001',
             'status': 'pending_external'} for i in range(1087)]
    _a11_registry(tmp_path, rows)
    result = run_rules(tmp_path, date(2026, 12, 7),
                       enabled=['a11_pending_backfillable'])[0]
    assert result.hits == 1087
