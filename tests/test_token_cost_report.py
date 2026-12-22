"""token_cost_report：新结构、单日缺失率、task_class×model 基线与脚本回写。"""

from __future__ import annotations

import csv
import json
from datetime import date
from pathlib import Path

from tools import token_cost_report as report
from tools.token_cost_report import FIELDS


def _line(**kwargs) -> list[str]:
    base = {
        'date': '2026-12-01',
        'task_id': 'T',
        'topic': '会话',
        'task_class': 'engineering',
        'source': 'manual',
        'model': 'm1',
        'tool_calls': '10',
        'duration_min': '5',
        'input_tokens': 'unmeasured',
        'output_tokens': 'unmeasured',
        'total_tokens': 'unmeasured',
        'overrun': '否',
        'attribution': '-',
        'missing_reason': '',
        'project': '量化',
        'legacy_kind': '',
    }
    base.update(kwargs)
    return [str(base[field]) for field in FIELDS]


def _write(path: Path, rows: list[list[str]]) -> Path:
    with path.open('w', encoding='utf-8', newline='') as handle:
        writer = csv.writer(handle, lineterminator='\n')
        writer.writerow(FIELDS)
        writer.writerows(rows)
    return path


def _run(tmp_path: Path, *extra: str) -> int:
    return report.main([
        '--log', str(tmp_path / 'token_log.csv'),
        '--state', str(tmp_path / 'state.json'),
        '--ledger', str(tmp_path / 'task_ledger.csv'),  # 默认不存在 → 行覆盖不判定
        '--gate-skip-log', str(tmp_path / 'gate_skip.log'),
        '--todo-ledger', str(tmp_path / 'todo_ledger.csv'),
        '--budget-config', str(tmp_path / 'budgets.json'),
        *extra,
    ])


def test_missing_file_graceful(tmp_path, capsys):
    code = _run(tmp_path)
    captured = capsys.readouterr()
    assert code == 0
    assert '无数据' in captured.err + captured.out


def test_header_only_graceful(tmp_path, capsys):
    _write(tmp_path / 'token_log.csv', [])
    code = _run(tmp_path)
    captured = capsys.readouterr()
    assert code == 0
    assert '无数据' in captured.err + captured.out


def test_legacy_header_is_readable(tmp_path, capsys):
    legacy = '日期,会话主题,类型,工具调用数,耗时分钟,是否超支,归因类别,项目标识'
    rows = [
        '2026-12-01,旧A,核查,10,5,否,-,量化',
        '2026-12-01,旧B,feat,12,6,否,-,量化',
    ]
    (tmp_path / 'token_log.csv').write_text(
        '\n'.join([legacy, *rows]) + '\n', encoding='utf-8')
    assert _run(tmp_path) == 0
    out = capsys.readouterr().out
    assert '核查测试' in out and '工程实现' in out
    assert '记录 2 单' in out


def test_all_normal(tmp_path, capsys):
    _write(tmp_path / 'token_log.csv', [
        _line(date='2026-12-01', task_id='A1'),
        _line(date='2026-12-01', task_id='A2', tool_calls='12', duration_min='6'),
        _line(date='2026-12-02', task_id='A3', tool_calls='11'),
    ])
    assert _run(tmp_path) == 0
    out = capsys.readouterr().out
    assert '超支 0 单' in out
    assert '判定 **正常**' in out
    assert 'engineering' in out and 'm1' in out


def test_baseline_is_grouped_by_task_class_and_model(tmp_path, capsys):
    """不同 task_class / model 不互相借基线：100 次的 data 单不把 10 次的 engineering 单判超支。"""
    _write(tmp_path / 'token_log.csv', [
        _line(task_id='E1', task_class='engineering', tool_calls='10'),
        _line(task_id='E2', task_class='engineering', tool_calls='12'),
        _line(task_id='D1', task_class='data', tool_calls='100'),
        _line(task_id='D2', task_class='data', tool_calls='102'),
    ])
    assert _run(tmp_path) == 0
    assert '超支 0 单' in capsys.readouterr().out

    _write(tmp_path / 'token_log.csv', [
        _line(task_id='E1', task_class='engineering', tool_calls='10'),
        _line(task_id='E2', task_class='engineering', tool_calls='10'),
        _line(task_id='E3', task_class='engineering', tool_calls='18'),
        _line(task_id='D1', task_class='data', tool_calls='100'),
    ])
    assert _run(tmp_path) == 0
    out = capsys.readouterr().out
    assert '超支 1 单' in out
    assert '重复摸底' in out


def test_script_attribution_by_ratio(tmp_path, capsys):
    _write(tmp_path / 'token_log.csv', [
        _line(task_id='A1', tool_calls='10', duration_min='10'),
        _line(task_id='A2', tool_calls='10', duration_min='10'),
        _line(task_id='A3', tool_calls='30', duration_min='10'),   # 调用 3× -> 无效重试
        _line(task_id='A4', tool_calls='10', duration_min='20'),   # 耗时 2× -> 上下文重建
    ])
    assert _run(tmp_path) == 0
    out = capsys.readouterr().out
    assert '超支 2 单' in out
    assert '无效重试' in out and '上下文重建' in out


def test_daily_missing_rate(tmp_path, capsys):
    _write(tmp_path / 'token_log.csv', [
        _line(date='2026-12-01', task_id='M1', tool_calls='10'),
        _line(date='2026-12-01', task_id='M2', tool_calls='unmeasured'),
        _line(date='2026-12-02', task_id='M3', duration_min='unmeasured'),
        _line(date='2026-12-02', task_id='M4'),
    ])
    assert _run(tmp_path, '--json') == 0
    payload = json.loads(capsys.readouterr().out)
    days = {item['date']: item for item in payload['daily_missing']}
    assert days['2026-12-01']['missing_rows'] == 1
    assert days['2026-12-01']['missing_rate'] == 0.5
    assert days['2026-12-02']['missing_rows'] == 1
    assert payload['missing_rows'] == 2
    assert payload['missing_rate'] == 0.5
    assert payload['missing_tokens'] == 4


def test_token_missing_split_historical_and_new(tmp_path, capsys):
    """历史不可补与新单未采集分开计数；token 三列口径排除后只披露、不计红灯。"""
    _write(tmp_path / 'token_log.csv', [
        _line(date='2026-12-01', task_id='H1', source='legacy'),
        _line(date=report.METERING_SINCE, task_id='N1', source='finalize'),
        _line(date=report.METERING_SINCE, task_id='M1', source='finalize',
              input_tokens='100', output_tokens='50', total_tokens='150'),
    ])
    assert _run(tmp_path, '--json') == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload['missing_tokens'] == 2
    assert payload['missing_tokens_historical'] == 1
    assert payload['missing_tokens_new'] == 1
    assert payload['token_measured'] == 1
    assert payload['token_metering_policy'] == 'excluded_by_definition'  # noqa: S105
    assert not any('token' in flag.lower() for flag in payload['red_flags'])


def test_writeback_marks_overrun_and_attribution(tmp_path, capsys):
    path = _write(tmp_path / 'token_log.csv', [
        _line(task_id='W1', tool_calls='10'),
        _line(task_id='W2', tool_calls='10'),
        _line(task_id='W3', tool_calls='40', overrun='否'),
    ])

    assert _run(tmp_path, '--writeback') == 0
    err = capsys.readouterr().err
    assert '待回写（dry-run） 1 行' in err
    assert report.read_rows(path)[0][2].overrun_flag is False  # 未落盘

    assert _run(tmp_path, '--writeback', '--apply') == 0
    capsys.readouterr()
    tasks, _ = report.read_rows(path)
    assert tasks[2].overrun_flag is True
    assert tasks[2].attribution == '无效重试'

    assert _run(tmp_path, '--json') == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload['mismatch'] == []
    assert payload['overrun_total'] == 1


def test_reminder_trigger_and_silence(tmp_path, capsys):
    rows = [_line(date=f'2026-12-0{index + 1}', task_id=f'A{index}',
                  tool_calls=str(10 + index)) for index in range(6)]
    _write(tmp_path / 'token_log.csv', rows)
    assert _run(tmp_path, '--reminder') == 0
    first = capsys.readouterr().out
    assert first.startswith('[token-cost]')
    assert '新增红灯' in first
    assert (tmp_path / 'state.json').is_file()

    assert _run(tmp_path, '--reminder') == 0
    assert capsys.readouterr().out == ''

    for index in range(5):
        rows.append(_line(date=f'2026-12-1{index}', task_id=f'B{index}',
                          tool_calls='11'))
    _write(tmp_path / 'token_log.csv', rows)
    assert _run(tmp_path, '--reminder') == 0
    assert capsys.readouterr().out.startswith('[token-cost]')

    assert _run(tmp_path, '--reminder', '--force-reminder') == 0
    assert capsys.readouterr().out.startswith('[token-cost]')


def test_json_output_structure(tmp_path, capsys):
    _write(tmp_path / 'token_log.csv', [
        _line(task_id='A1', task_class='engineering'),
        _line(task_id='A2', task_class='engineering', tool_calls='12'),
        _line(task_id='B1', task_class='data', model='m2', tool_calls='20'),
        _line(task_id='B2', task_class='data', model='m2', tool_calls='22'),
    ])
    assert _run(tmp_path, '--json') == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload['rows'] == 4
    assert payload['verdict'] == '正常'
    assert payload['missing_rows'] == 0
    assert payload['coverage'] is None
    assert len(payload['baselines']) == 2
    assert payload['baselines'][0]['task_class'] in {'engineering', 'data'}
    assert payload['rounds']['round_size'] == 5
    assert len(payload['daily_missing']) == 1


def test_coverage_separates_measured_and_unmeasured(tmp_path, capsys):
    """可度量样本量与未度量分开统计，未度量不摊入均值。"""
    _write(tmp_path / 'token_log.csv', [
        _line(task_id='B1', tool_calls='10', duration_min='5'),
        _line(task_id='C1', tool_calls='12', duration_min='unmeasured'),
        _line(task_id='D1', tool_calls='unmeasured', duration_min='7'),
        _line(task_id='E1', tool_calls='unmeasured', duration_min='unmeasured'),
    ])
    assert _run(tmp_path, '--json') == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload['calls_measured'] == 2
    assert payload['calls_unmeasured'] == 2
    assert payload['calls_coverage'] == 0.5
    assert payload['duration_measured'] == 2
    assert payload['duration_unmeasured'] == 2
    assert payload['duration_coverage'] == 0.5
    assert payload['measurable_rows'] == 1
    assert payload['partial_rows'] == 2
    assert payload['unmeasured_rows'] == 1
    assert payload['measurable_coverage'] == 0.25
    assert payload['missing_rows'] == 3
    assert payload['missing_rate'] == 0.75


def test_baseline_p50_p75_and_insufficient_label(tmp_path, capsys):
    """分层基线用 P50/P75；组内 <2 单标「不足，不判定」，不跨组借用。"""
    _write(tmp_path / 'token_log.csv', [
        _line(task_id='E1', tool_calls='10', duration_min='5'),
        _line(task_id='E2', tool_calls='20', duration_min='10'),
        _line(task_id='E3', tool_calls='30', duration_min='15'),
        _line(task_id='Q1', task_class='query', tool_calls='4', duration_min='1'),
    ])
    assert _run(tmp_path, '--json') == 0
    payload = json.loads(capsys.readouterr().out)
    engineering = next(item for item in payload['baselines']
                       if item['group'] == 'engineering×m1')
    assert engineering['count'] == 3
    assert engineering['calls_p50'] == 20.0
    assert engineering['calls_p75'] == 25.0
    query = next(item for item in payload['baselines'] if item['group'] == 'query')
    assert query['count'] == 1
    assert query['sufficient'] is False
    assert any(item['task_class'] == 'query' and item['insufficient']
               for item in payload['insufficient'])
    assert payload['overrun_total'] == 1  # 只有 E3 超过同组 P75×1.5

    assert _run(tmp_path) == 0
    assert '不足，不判定' in capsys.readouterr().out


def test_daily_missing_red_freezes_trend(tmp_path, capsys):
    _write(tmp_path / 'token_log.csv', [
        _line(date='2026-12-01', task_id='A1', tool_calls='10'),
        _line(date='2026-12-01', task_id='A2', tool_calls='unmeasured'),
        _line(date='2026-12-02', task_id='A3', tool_calls='unmeasured'),
        _line(date='2026-12-02', task_id='A4', tool_calls='unmeasured'),
    ])
    assert _run(tmp_path, '--json') == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload['rounds']['verdict'] == '冻结'
    assert payload['rounds']['note']
    assert any('缺失率' in item for item in payload['red_flags'])
    assert payload['next_window']
    assert payload['daily_missing'][0]['red'] is True


def test_row_coverage_red_and_backfill_advice(tmp_path, capsys):
    ledger = tmp_path / 'task_ledger.csv'
    ledger.write_text(
        'dispatched_at,session_id,title\n' + '\n'.join(
            f'2026-12-01T09:{index:02d}:00,s{index},t{index}' for index in range(10)
        ) + '\n', encoding='utf-8')
    _write(tmp_path / 'token_log.csv', [
        _line(date='2026-12-01', task_id=f'T{index}', tool_calls='10')
        for index in range(4)
    ])
    assert _run(tmp_path, '--json', '--ledger', str(ledger)) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload['coverage'] == 0.4
    assert any('行覆盖' in item for item in payload['red_flags'])
    assert any('再补' in item for item in payload['next_window'])


def test_review_hint_for_calls_over_72(tmp_path, capsys):
    _write(tmp_path / 'token_log.csv', [
        _line(task_id='R1', tool_calls='10'),
        _line(task_id='R2', tool_calls='73'),
    ])
    assert _run(tmp_path, '--json') == 0
    payload = json.loads(capsys.readouterr().out)
    assert [item['task_id'] for item in payload['review_hints']] == ['R2']


def test_check_token_coverage_lists_missing_rows(tmp_path, capsys):
    today = date.today().isoformat()
    ledger = tmp_path / 'task_ledger.csv'
    ledger.write_text(
        'dispatched_at,session_id,title,phase\n'
        f'{today}T09:00:00,s1,已落流水,done\n'
        f'{today}T09:05:00,s2,缺流水甲,done\n'
        f'{today}T09:10:00,s3,缺流水乙,done\n'
        f'2020-01-01T09:00:00,s4,窗口外,done\n',
        encoding='utf-8')
    _write(tmp_path / 'token_log.csv', [_line(date=today, task_id='s1')])
    assert _run(tmp_path, '--check-token-coverage') == 0
    out = capsys.readouterr().out
    assert '缺口 2 个' in out
    assert 'task_id=s2' in out and '缺流水甲' in out
    assert 'task_id=s3' in out and '09:10:00' in out
    assert 's4' not in out

    assert _run(tmp_path, '--check-token-coverage', '--json') == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload['ledger_tasks'] == 3
    assert [item['task_id'] for item in payload['missing']] == ['s2', 's3']


def test_window_filters_tasks_and_baseline(tmp_path, capsys):
    _write(tmp_path / 'token_log.csv', [
        _line(date='2026-12-01', task_id='W1', tool_calls='10'),
        _line(date='2026-12-01', task_id='W2', tool_calls='12'),
        _line(date='2026-12-02', task_id='W3', tool_calls='30'),
        _line(date='2026-12-02', task_id='W4', tool_calls='32'),
    ])
    assert _run(tmp_path, '--json', '--since', '2026-12-02',
                '--until', '2026-12-02') == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload['rows'] == 2
    assert payload['window'] == {'since': '2026-12-02', 'until': '2026-12-02'}
    assert payload['baselines'][0]['group'] == 'engineering×m1'
    assert payload['baselines'][0]['calls_p75'] == 31.5


def test_legacy_unmeasured_excluded_from_recent_window(tmp_path, capsys):
    """历史 legacy_unmeasured 行不进近 7 天分母：不再锁死 verdict 与趋势，但仍披露历史覆盖。"""
    rows = [
        _line(date=day, task_id=f'L{day[-2:]}{index}', tool_calls='unmeasured',
              duration_min='unmeasured', source='legacy',
              missing_reason='legacy_unmeasured;no_token_metering')
        for day in ('2026-11-01', '2026-11-02', '2026-11-03')
        for index in range(2)
    ]
    rows += [_line(date='2026-11-03', task_id=f'N{index}', total_tokens='100')
             for index in range(3)]
    _write(tmp_path / 'token_log.csv', rows)
    assert _run(tmp_path, '--json') == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload['verdict'] == '正常'
    assert payload['rounds']['verdict'] != '冻结'
    recent = payload['recent_window']
    assert recent['rows'] == 3
    assert recent['missing_rows'] == 0
    assert recent['coverage'] == 1.0
    assert recent['excluded_legacy'] == 6
    assert payload['history']['missing_rows'] == 6
    assert payload['history']['legacy_rows'] == 6
    assert payload['history']['coverage'] < 1.0
    assert payload['missing_rate'] == 0.667


def test_recent_new_gap_still_requires_review(tmp_path, capsys):
    """窗口内新缺测即使低于 20% 红灯线也必须判「需复核」，不得因放宽窗口而失效。"""
    rows = [
        _line(date='2026-11-01', task_id=f'L{index}', tool_calls='unmeasured',
              duration_min='unmeasured', source='legacy',
              missing_reason='legacy_unmeasured')
        for index in range(5)
    ]
    rows += [_line(date='2026-11-05', task_id=f'N{index}', total_tokens='100')
             for index in range(10)]
    rows.append(_line(date='2026-11-05', task_id='N9', tool_calls='unmeasured',
                      total_tokens='100'))
    _write(tmp_path / 'token_log.csv', rows)
    assert _run(tmp_path, '--json') == 0
    payload = json.loads(capsys.readouterr().out)
    recent = payload['recent_window']
    assert recent['missing_rows'] == 1
    assert recent['rows'] == 11
    assert recent['missing_rate'] < report.DAILY_MISSING_RED
    assert payload['verdict'] == '需复核'
    assert payload['rounds']['verdict'] != '冻结'
    assert payload['history']['legacy_rows'] == 5


def test_group_key_normalization_tolerates_format_noise():
    """分组键吸收空格 / 全半角 / 大小写 / 补记后缀差异；日期或主题不同不并组。"""
    base = report.make_group_key('2026-12-22', 'fix(tools): 修复 A 逻辑')
    for variant in ('ＦＩＸ（tools）：修复　Ａ　逻辑',
                    'fix(tools):修复A逻辑',
                    'fix(tools): 修复 A 逻辑（补记）',
                    'fix(tools): 修复 A 逻辑 - 重跑'):
        assert report.make_group_key('2026-12-22', variant) == base
    assert report.make_group_key('2026-12-23', 'fix(tools): 修复 A 逻辑') != base
    assert report.make_group_key('2026-12-22', 'fix(tools): 修复 B 逻辑') != base
    assert report.normalize_topic('') == ''


def test_group_summary_sums_calls_and_marks_duplicates(tmp_path):
    """组内调用与耗时求和、行数标注；重复记账组只标行数，不改原始行。"""
    path = _write(tmp_path / 'token_log.csv', [
        _line(task_id='M1', topic='同一单', tool_calls='20', duration_min='10'),
        _line(task_id='commit_a', topic='同一单（补记）', tool_calls='22',
              duration_min='12', source='finalize'),
        _line(task_id='S1', topic='另一单'),
        _line(task_id='U1', topic='全缺单', tool_calls='unmeasured',
              duration_min='unmeasured'),
    ])
    tasks, error = report.read_rows(path)
    assert error == ''
    payload = report.group_summary(tasks)
    assert payload['rows'] == 4 and payload['groups'] == 3
    assert payload['duplicate_groups'] == 1 and payload['duplicate_rows'] == 1
    assert payload['single_row_groups'] == 2
    dup = payload['duplicates'][0]
    assert dup['rows'] == 2 and dup['duplicate'] is True
    assert dup['calls_sum'] == 42 and dup['duration_sum'] == 22
    assert [member['task_id'] for member in dup['members']] == ['M1', 'commit_a']
    assert payload['calls_sum'] == 52 and payload['duration_sum'] == 27
    missing = next(item for item in payload['items'] if item['topic'] == '全缺单')
    assert missing['calls_sum'] is None and missing['duration_sum'] is None
    assert missing['calls_unmeasured_rows'] == 1


def test_report_keeps_row_view_and_adds_group_view(tmp_path, capsys):
    """两套口径并存：行级覆盖率分母仍是原始行，组级只作参考并给映射导出。"""
    ledger = tmp_path / 'task_ledger.csv'
    ledger.write_text(
        'dispatched_at,session_id,title\n' + '\n'.join(
            f'2026-12-01T09:{index:02d}:00,s{index},t{index}' for index in range(10)
        ) + '\n', encoding='utf-8')
    _write(tmp_path / 'token_log.csv', [
        _line(date='2026-12-01', task_id='D1', topic='重复单', tool_calls='20'),
        _line(date='2026-12-01', task_id='commit_x', topic='重复单（补记）',
              tool_calls='21', source='finalize'),
        _line(date='2026-12-01', task_id='D2', topic='正常单', tool_calls='10'),
    ])
    groups_csv = tmp_path / 'groups.csv'
    assert _run(tmp_path, '--json', '--ledger', str(ledger),
                '--groups-out', str(groups_csv)) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload['rows'] == 3
    assert payload['coverage'] == 0.3            # 主口径：原始行 / 台账任务
    assert payload['coverage_groups'] == 0.2     # 参考口径：组数 / 台账任务
    assert payload['groups']['rows'] == 3
    assert payload['groups']['groups'] == 2
    assert payload['groups']['duplicate_groups'] == 1
    assert payload['groups']['duplicates'][0]['calls_sum'] == 41
    with groups_csv.open(encoding='utf-8', newline='') as handle:
        exported = list(csv.DictReader(handle))
    assert len(exported) == 2
    dup_row = next(row for row in exported if row['duplicate'] == '是')
    assert dup_row['rows'] == '2' and dup_row['calls_sum'] == '41'
    assert dup_row['member_task_ids'] == 'D1;commit_x'

    assert _run(tmp_path, '--ledger', str(ledger)) == 0
    text = capsys.readouterr().out
    assert '同日同主题分组' in text
    assert '重复记账组 1 组' in text
    assert '按组合计覆盖' in text and '不替换主口径' in text
    assert '| 重复单 | 2 | 41 |' in text
