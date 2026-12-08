"""token_cost_report：新结构、单日缺失率、task_class×model 基线与脚本回写。"""

from __future__ import annotations

import csv
import json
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
    assert '缺失' in first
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
    assert len(payload['baselines']) == 2
    assert payload['baselines'][0]['task_class'] in {'engineering', 'data'}
    assert payload['rounds']['round_size'] == 5
    assert len(payload['daily_missing']) == 1
