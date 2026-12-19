"""日更状态卡（``work/logs/daily_step_card_YYYYMMDD.json``）字段与口径回归。

状态卡是为了「排查日更先读一份结构化摘要，不翻 1MB+ console 日志」，因此断言的是
字段语义：状态直接来自 ``_StepOutcome.status``（ok / skipped / warning / failed）、慢步与失败
清单同一口径、``daily_index`` 取真实末日与行数、同一天多轮保留最近 5 轮摘要。
"""

import json
from datetime import date, datetime
from pathlib import Path

import polars as pl

from tools import daily_update as du


def _plan(root: Path, latest: date = date(2026, 12, 11)) -> du._Plan:
    return du._Plan(
        root=root, config=None, store=None, factor_store=None, data_types=['stock'],
        codes=None, latest=latest, coverage={}, gaps=[], skipped=[], inputs={},
        expected=set(), plan_quote=set(), range_label=f'{latest} 日更', marker_ts=0.0)


def _store(tmp_path: Path) -> Path:
    root = tmp_path / 'store'
    (root / 'meta').mkdir(parents=True)
    pl.DataFrame({
        'data_type': ['stock'], 'start': [date(2026, 12, 10)],
        'end': [date(2026, 12, 11)], 'rows': [3],
    }).write_parquet(root / 'meta' / 'daily_index.parquet')
    return root


def _outcomes() -> list[du._StepOutcome]:
    return [
        du._StepOutcome('build', '行情构建', True, True, '变更 3 件 | 末根 2026-12-11', 12.5),
        du._StepOutcome('manifest', 'manifest 对账', True, False,
                        '差异 2 件 | quotes/manifest.json 分块和 1 != 合计 2', 5.0),
        du._StepOutcome('fund_quote', '基金行情', True, False,
                        '末日 2026-12-10 → 2026-12-11 | rc=0 | 源端当日数据滞后',
                        3.0, 'source_lag'),
    ]


def test_step_card_fields_and_status(tmp_path, monkeypatch):
    root = _store(tmp_path)
    logs = tmp_path / 'logs'
    monkeypatch.setattr(du, 'WORK_LOG_DIR', logs)
    monkeypatch.setenv('QUANT_RUN_TOKEN', json.dumps({'run_id': 'run-20261211-1'}))
    plan = _plan(root)
    outcomes = _outcomes()
    state = {'changed': {'a.parquet': 1, 'b.parquet': 1}, 'report': {'added': 5, 'deleted': 1}}

    path = du._write_step_card(plan, outcomes, state, 20.5,
                               du._slowest_steps(outcomes, 20.5), 1, ['gate'])

    assert path == logs / f'daily_step_card_{datetime.now():%Y%m%d}.json'
    card = json.loads(path.read_text(encoding='utf-8'))
    assert card['schema'] == 1
    assert card['run_id'] == 'run-20261211-1'
    assert card['target_date'] == '2026-12-11'
    assert card['exit'] == 1
    assert card['seconds'] == 20.5
    assert card['counts'] == {'steps': 3, 'ok': 1, 'skipped': 0, 'warning': 0,
                             'failed': 2, 'failed_critical': 2,
                             'dependency_missing': 0, 'not_run': 1}
    # 状态口径与 _StepOutcome.status 同源：critical 步的 source_lag 记 failed
    assert {item['step']: item['status'] for item in card['steps']} == {
        'build': 'ok', 'manifest': 'failed', 'fund_quote': 'failed'}
    # detail 只留首行
    build = next(item for item in card['steps'] if item['step'] == 'build')
    assert build['detail'] == '变更 3 件 | 末根 2026-12-11'
    assert card['slowest'][0]['step'] == 'build'
    assert [item['step'] for item in card['failed']] == ['manifest', 'fund_quote']
    assert card['warnings'] == []
    assert card['skipped'] == []
    assert card['not_run'] == ['gate']
    assert card['changed_files'] == 2
    assert card['rows'] == {'added': 5, 'deleted': 1}
    assert card['daily_index'] == {
        'path': 'meta/daily_index.parquet', 'end': '2026-12-11', 'rows': 1}
    assert card['previous_runs'] == []


def test_step_card_keeps_previous_runs_same_day(tmp_path, monkeypatch):
    root = _store(tmp_path)
    monkeypatch.setattr(du, 'WORK_LOG_DIR', tmp_path / 'logs')
    monkeypatch.setenv('QUANT_RUN_TOKEN', json.dumps({'run_id': 'run-a'}))
    plan = _plan(root)
    outcomes = _outcomes()
    du._write_step_card(plan, outcomes, {}, 20.5, du._slowest_steps(outcomes, 20.5), 1)

    monkeypatch.setenv('QUANT_RUN_TOKEN', json.dumps({'run_id': 'run-b'}))
    path = du._write_step_card(plan, outcomes, {}, 9.0, du._slowest_steps(outcomes, 9.0), 0)

    card = json.loads(path.read_text(encoding='utf-8'))
    assert card['run_id'] == 'run-b'
    assert [item['run_id'] for item in card['previous_runs']] == ['run-a']
    assert card['previous_runs'][0]['exit'] == 1


def test_step_card_skipped_not_counted_as_ok(tmp_path, monkeypatch):
    """跳过/未运行的步骤记 skipped，不混进 ok；critical 源端滞后记 failed。"""
    root = _store(tmp_path)
    monkeypatch.setattr(du, 'WORK_LOG_DIR', tmp_path / 'logs')
    monkeypatch.delenv('QUANT_RUN_TOKEN', raising=False)
    outcomes = [
        du._StepOutcome('dividend', '分红日频增量', False, True,
                        '已跳过（--skip-dividend-refresh）', 0.0, '', True),
        du._StepOutcome('fund_quote', '基金行情', True, False,
                        '末日 2026-12-10 → 2026-12-11 | rc=0 | 源端当日数据滞后',
                        3.0, 'source_lag'),
    ]

    path = du._write_step_card(_plan(root), outcomes, {}, 3.0,
                               du._slowest_steps(outcomes, 3.0), 0)

    card = json.loads(path.read_text(encoding='utf-8'))
    assert {item['step']: item['status'] for item in card['steps']} == {
        'dividend': 'skipped', 'fund_quote': 'failed'}
    assert card['counts']['ok'] == 0
    assert card['counts']['skipped'] == 1
    assert card['counts']['warning'] == 0
    assert card['counts']['failed'] == 1
    assert [item['step'] for item in card['skipped']] == ['dividend']
    line = du._summary_line(_plan(root), outcomes, {}, 3.0)
    assert '跳过 1' in line and '失败 1' in line


def test_step_card_preflight_skip_exposes_reason_category(tmp_path, monkeypatch):
    """预检未就绪的 skipped 条目带 category，状态卡能看出「为什么没跑」。"""
    monkeypatch.setattr(du, 'WORK_LOG_DIR', tmp_path / 'logs')
    monkeypatch.delenv('QUANT_RUN_TOKEN', raising=False)
    outcomes = [du._StepOutcome(
        'build', '行情构建', True, True,
        '通达信未就绪（目标 2026-12-11）：股票末根 2026-12-10',
        0.0, du.PRECHECK_SKIP_CATEGORY, True)]

    path = du._write_step_card(_plan(_store(tmp_path)), outcomes, {}, 1.0,
                               du._slowest_steps(outcomes, 1.0), 0)

    card = json.loads(path.read_text(encoding='utf-8'))
    assert card['counts']['skipped'] == 1 and card['counts']['warning'] == 0
    entry = card['skipped'][0]
    assert entry['status'] == 'skipped'
    assert entry['category'] == 'precheck_not_ready'


def test_step_card_missing_daily_index_does_not_break(tmp_path, monkeypatch):
    root = tmp_path / 'store'
    root.mkdir()
    monkeypatch.setattr(du, 'WORK_LOG_DIR', tmp_path / 'logs')
    monkeypatch.delenv('QUANT_RUN_TOKEN', raising=False)

    path = du._write_step_card(_plan(root), [], {}, 0.0, [], 0)

    card = json.loads(path.read_text(encoding='utf-8'))
    assert card['daily_index'] == {
        'path': 'meta/daily_index.parquet', 'end': None, 'rows': None}
    assert card['run_id'].startswith('pid-')


def test_step_card_verbose_detail_carries_traceback(tmp_path, monkeypatch):
    """verbose 下异常步的 detail 带截断 traceback；非 verbose 的 detail 与改动前一致。"""
    monkeypatch.setattr(du, 'WORK_LOG_DIR', tmp_path / 'logs')
    monkeypatch.delenv('QUANT_RUN_TOKEN', raising=False)
    plan = _plan(_store(tmp_path))

    def _boom() -> tuple[bool, str]:
        raise ValueError('建表失败')

    verbose_outcomes = du._run_steps([('build', '行情构建', True, _boom)], verbose=True)
    assert verbose_outcomes[0].detail == 'ValueError: 建表失败'
    path = du._write_step_card(plan, verbose_outcomes, {}, 0.1,
                               du._slowest_steps(verbose_outcomes, 0.1), 1,
                               verbose=True)
    card = json.loads(path.read_text(encoding='utf-8'))
    entry = card['steps'][0]
    assert entry['status'] == 'failed'
    assert entry['detail'].splitlines()[0] == 'ValueError: 建表失败'
    assert 'Traceback (most recent call last)' in entry['detail']
    assert 'raise ValueError' in entry['detail']
    assert card['failed'][0]['detail'] == entry['detail']

    quiet = du._run_steps([('build', '行情构建', True, _boom)])
    assert quiet[0].detail == 'ValueError: 建表失败'
    assert quiet[0].traceback == ''
    path = du._write_step_card(plan, quiet, {}, 0.1, du._slowest_steps(quiet, 0.1), 1)
    assert json.loads(path.read_text(encoding='utf-8'))['steps'][0]['detail'] == (
        'ValueError: 建表失败')


def test_trim_traceback_caps_frames_and_size():
    """traceback 只留末 20 帧且总长 ≤4KB，避免状态卡被单步异常撑爆。"""
    frames = [f'  File "f{i}.py", line 1, in f{i}' for i in range(60)]
    text = '\n'.join(['Traceback (most recent call last):'] + frames + ['ValueError: boom'])

    trimmed = du._trim_traceback(text)

    assert trimmed.startswith('Traceback (most recent call last):')
    assert 'f0.py' not in trimmed and 'f59.py' in trimmed
    assert len(trimmed.splitlines()) <= 1 + du.TRACEBACK_MAX_FRAMES * 2
    huge = 'Traceback (most recent call last):\n' + 'x' * 10000
    assert len(du._trim_traceback(huge)) <= du.TRACEBACK_MAX_CHARS
