"""token 复核闭环：新增信号即时输出、连超调档、gate_skip 未销账升级。"""

from __future__ import annotations

import csv
import json
from datetime import date, timedelta
from pathlib import Path

from tools import task_ledger
from tools import token_cost_report as report

TODAY = date.today().isoformat()
YESTERDAY = (date.today() - timedelta(days=1)).isoformat()


def _log_row(**kwargs) -> list[str]:
    base = {
        'date': TODAY,
        'task_id': 'T',
        'topic': '会话',
        'task_class': 'engineering',
        'source': 'manual',
        'model': 'm1',
        'tool_calls': '10',
        'duration_min': '5',
        'input_tokens': '1000',
        'output_tokens': '1000',
        'total_tokens': '2000',
        'overrun': '否',
        'attribution': '-',
        'missing_reason': '',
        'project': '量化',
        'legacy_kind': '',
    }
    base.update(kwargs)
    return [str(base[field]) for field in report.FIELDS]


def _write_log(path: Path, rows: list[list[str]]) -> None:
    with path.open('w', encoding='utf-8', newline='') as handle:
        writer = csv.writer(handle, lineterminator='\n')
        writer.writerow(report.FIELDS)
        writer.writerows(rows)


def _write_config(path: Path, *, exempt: bool = False) -> None:
    payload = {
        'version': 1,
        'classes': {
            'engineering': {'budget': 35, 'budget_exempt': exempt},
            'data': {'budget': 45, 'budget_exempt': True},
        },
    }
    path.write_text(json.dumps(payload, ensure_ascii=False), encoding='utf-8')


def _run(tmp_path: Path, *extra: str, reminder: bool = True) -> int:
    return report.main([
        '--log', str(tmp_path / 'token_log.csv'),
        '--state', str(tmp_path / 'state.json'),
        '--ledger', str(tmp_path / 'task_ledger.csv'),
        '--gate-skip-log', str(tmp_path / 'gate_skip.log'),
        '--todo-ledger', str(tmp_path / 'todo_ledger.csv'),
        '--budget-config', str(tmp_path / 'budgets.json'),
        *(['--reminder'] if reminder else []),
        *extra,
    ])


def _overrun_rows() -> list[list[str]]:
    # 只有带浪费归因（四类之一）的超支才计 waste；工作量 = 调用 - 固定开销 6。
    return [
        _log_row(task_id='E1', tool_calls='10'),
        _log_row(task_id='E2', tool_calls='10'),
        _log_row(task_id='E3', tool_calls='44', attribution='无效重试'),
    ]


def test_token_new_missing_disclosed_but_not_red(tmp_path, capsys):
    _write_config(tmp_path / 'budgets.json')
    # token 新单未采集（日期 ≥ METERING_SINCE）按 2026-12-22 定版口径：只披露、不计红灯
    _write_log(tmp_path / 'token_log.csv', [
        _log_row(task_id='R1', total_tokens='unmeasured',
                 input_tokens='unmeasured', output_tokens='unmeasured'),
    ])
    assert _run(tmp_path) == 0
    out = capsys.readouterr().out
    # 定时复核：该类缺失不增加红灯计数，也不逐项打印成红灯
    assert '新增红灯 0 项 / 当前红灯 0 项' in out
    assert '红灯：' not in out
    assert 'token 新单未采集' not in out

    # 报告正文仍披露该类缺失，并标明口径排除
    assert _run(tmp_path, reminder=False) == 0
    full = capsys.readouterr().out
    assert '新单未采集 1' in full
    assert '只披露、不计缺口、不计红灯' in full


def test_no_new_signal_keeps_silent(tmp_path, capsys):
    _write_config(tmp_path / 'budgets.json')
    _write_log(tmp_path / 'token_log.csv', [_log_row(task_id='A1')])
    assert _run(tmp_path) == 0
    assert capsys.readouterr().out.strip()  # 首轮无状态必然输出
    assert _run(tmp_path) == 0
    assert capsys.readouterr().out.strip() == ''  # 第二轮无新增 → 静默


def test_two_consecutive_overruns_downgrade_budget(tmp_path, capsys):
    config = tmp_path / 'budgets.json'
    _write_config(config)
    _write_log(tmp_path / 'token_log.csv', _overrun_rows())
    assert _run(tmp_path) == 0
    first = capsys.readouterr().out
    assert '调档' not in first
    assert json.loads(config.read_text(encoding='utf-8'))['classes']['engineering']['budget'] == 35

    assert _run(tmp_path) == 0
    second = capsys.readouterr().out
    assert '调档' in second and '35→30' in second
    assert '中位数 38' in second
    assert json.loads(config.read_text(encoding='utf-8'))['classes']['engineering']['budget'] == 30


def test_exempt_class_is_not_downgraded(tmp_path, capsys):
    config = tmp_path / 'budgets.json'
    _write_config(config, exempt=True)
    _write_log(tmp_path / 'token_log.csv', _overrun_rows())
    assert _run(tmp_path) == 0
    assert _run(tmp_path) == 0
    out = capsys.readouterr().out
    assert '调档' not in out
    assert json.loads(config.read_text(encoding='utf-8'))['classes']['engineering']['budget'] == 35


def test_gate_skip_stays_open_and_escalates_next_day(tmp_path, capsys):
    _write_config(tmp_path / 'budgets.json')
    _write_log(tmp_path / 'token_log.csv', [_log_row(task_id='A1')])
    (tmp_path / 'gate_skip.log').write_text(
        f'{TODAY}T10:00:00\t当日逃生口\t理由\tunassigned\n',
        encoding='utf-8')
    assert _run(tmp_path) == 0
    out = capsys.readouterr().out
    assert '未销账逃生口' in out and '无责任人' in out and '需派单' not in out
    assert not (tmp_path / 'todo_ledger.csv').is_file()  # 当日不升级

    (tmp_path / 'gate_skip.log').write_text(
        f'{YESTERDAY}T10:00:00\t昨日逃生口\t理由\tunassigned\n',
        encoding='utf-8')
    assert _run(tmp_path) == 0
    out = capsys.readouterr().out
    assert '需派单' in out and '已升级 TODO-' in out
    with (tmp_path / 'todo_ledger.csv').open(encoding='utf-8', newline='') as handle:
        todo = list(csv.DictReader(handle))
    assert len(todo) == 1 and todo[0]['status'] == '待派'
    assert '逃生口' in todo[0]['title']

    assert _run(tmp_path) == 0
    capsys.readouterr()
    with (tmp_path / 'todo_ledger.csv').open(encoding='utf-8', newline='') as handle:
        assert len(list(csv.DictReader(handle))) == 1  # 不重复升级


def test_task_ledger_uses_class_budget(tmp_path):
    config = tmp_path / 'budgets.json'
    _write_config(config)
    ledger = tmp_path / 'task_ledger.csv'
    code = task_ledger.main([
        '--ledger', str(ledger), 'add', '--session-id', 's1', '--title', '类预算任务',
        '--phase', 'dispatch', '--task-class', 'engineering',
        '--budget-config', str(config), '--apply',
    ])
    assert code == 0
    with ledger.open(encoding='utf-8', newline='') as handle:
        rows = list(csv.DictReader(handle))
    assert rows[-1]['budget_calls'] == '35'
