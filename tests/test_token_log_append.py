"""token_log_append：新结构写入、幂等、旧表读取、迁移与字段校验。"""

from __future__ import annotations

import csv
import json
import subprocess
from datetime import date
from pathlib import Path

from tools import token_log_append as tool
from tools.token_cost_report import FIELDS

LEGACY_HEADER = '日期,会话主题,类型,工具调用数,耗时分钟,是否超支,归因类别'
LEGACY_FULL = LEGACY_HEADER + ',项目标识'


def _run(path: Path, *extra: str) -> int:
    return tool.main(['--file', str(path), *extra])


def _read(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open(encoding='utf-8-sig', newline='') as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), list(reader)


def _append(path: Path, *extra: str) -> int:
    return _run(path, '--task-id', '拆分增量核查', '--topic', '拆分增量核查',
                '--task-class', 'verification', '--calls', '98',
                '--duration', 'unmeasured', '--apply', *extra)


def _legacy(path: Path, rows: list[str]) -> None:
    path.write_text('\n'.join([LEGACY_FULL, *rows]) + '\n', encoding='utf-8')


def test_append_creates_new_schema_and_marks_unmeasured(tmp_path: Path, capsys):
    path = tmp_path / 'token_log.csv'
    assert _append(path) == 0
    fields, rows = _read(path)
    assert fields == FIELDS
    assert len(rows) == 1
    row = rows[0]
    assert row['task_id'] == '拆分增量核查'
    assert row['task_class'] == 'verification'
    assert row['source'] == 'manual'
    assert row['model'] == 'unmeasured'
    assert row['total_tokens'] == 'unmeasured'
    assert 'duration_min:未取到' in row['missing_reason']
    assert 'tokens:' in row['missing_reason']
    assert '已追加' in capsys.readouterr().out


def test_dry_run_does_not_create_file(tmp_path: Path):
    path = tmp_path / 'token_log.csv'
    assert _run(path, '--topic', 'T', '--task-class', 'query',
                '--calls', '3', '--duration', '1') == 0
    assert not path.exists()


def test_legacy_file_is_read_then_upgraded(tmp_path: Path):
    path = tmp_path / 'token_log.csv'
    _legacy(path, ['2026-12-05,旧单,核查,21,unknown,否,-,量化'])
    assert _append(path) == 0
    fields, rows = _read(path)
    assert fields == FIELDS
    assert len(rows) == 2
    old = rows[0]
    assert old['task_id'] == 'legacy-20261205-01'
    assert old['legacy_kind'] == '核查'
    assert old['task_class'] == 'verification'
    assert old['tool_calls'] == '21'
    assert old['duration_min'] == 'unmeasured'
    assert old['project'] == '量化'
    assert 'duration_min:历史行未记录' in old['missing_reason']
    assert rows[1]['task_id'] == '拆分增量核查'


def test_kind_maps_to_task_class(tmp_path: Path):
    path = tmp_path / 'token_log.csv'
    assert _run(path, '--task-id', 'K', '--topic', 'K', '--kind', '回测',
                '--calls', '10', '--duration', '5', '--apply') == 0
    _, rows = _read(path)
    assert rows[0]['task_class'] == 'research'
    assert rows[0]['legacy_kind'] == '回测'


def test_duplicate_same_date_task_id_not_written(tmp_path: Path, capsys):
    path = tmp_path / 'token_log.csv'
    assert _append(path) == 0
    assert _append(path) == 0
    _, rows = _read(path)
    assert len(rows) == 1
    assert '重复未写入' in capsys.readouterr().out


def test_update_same_task_overwrites_unmeasured(tmp_path: Path, capsys):
    path = tmp_path / 'token_log.csv'
    assert _append(path) == 0
    assert _run(path, '--task-id', '拆分增量核查', '--topic', '拆分增量核查',
                '--task-class', 'verification', '--calls', '98',
                '--duration', '42', '--apply') == 0
    _, rows = _read(path)
    assert len(rows) == 1
    assert rows[0]['duration_min'] == '42'
    assert 'duration_min' not in rows[0]['missing_reason']
    assert '已更新' in capsys.readouterr().out


def test_tokens_total_derived_from_input_output(tmp_path: Path):
    path = tmp_path / 'token_log.csv'
    assert _run(path, '--task-id', 'T', '--topic', 'T', '--task-class', 'query',
                '--calls', '10', '--duration', '5', '--input-tokens', '100',
                '--output-tokens', '50', '--apply') == 0
    _, rows = _read(path)
    assert rows[0]['input_tokens'] == '100'
    assert rows[0]['total_tokens'] == '150'


def test_overrun_requires_attribution(tmp_path: Path):
    path = tmp_path / 'token_log.csv'
    assert _run(path, '--task-id', 'T', '--topic', 'T', '--task-class', 'query',
                '--calls', '10', '--duration', '5', '--overrun', '是',
                '--apply') == 2
    assert _run(path, '--task-id', 'T', '--topic', 'T', '--task-class', 'query',
                '--calls', '10', '--duration', '5', '--overrun', '是',
                '--attribution', '无效重试', '--apply') == 0


def test_invalid_fields_rejected(tmp_path: Path):
    path = tmp_path / 'token_log.csv'
    assert _run(path, '--task-id', 'T', '--topic', 'T', '--task-class', 'query',
                '--calls', '10', '--duration', '5', '--date', '2026/12/06',
                '--apply') == 2
    assert _run(path, '--task-id', 'T', '--topic', 'T', '--task-class', 'query',
                '--calls', '-1', '--duration', '5', '--apply') == 2
    assert _run(path, '--task-id', '', '--topic', '', '--task-class', 'query',
                '--calls', '10', '--duration', '5', '--apply') == 2
    assert _run(path, '--task-id', 'T', '--topic', 'T', '--task-class', '未知',
                '--calls', '10', '--duration', '5', '--apply') == 2


def test_json_input_accepts_legacy_chinese_keys(tmp_path: Path):
    path = tmp_path / 'token_log.csv'
    payload = {
        '日期': '2026-12-06',
        '会话主题': 'JSON 单',
        '类型': '查询',
        '工具调用数': '4',
        '耗时分钟': '1',
        '是否超支': '否',
        '归因类别': '-',
        '项目标识': '量化',
    }
    json_path = tmp_path / 'row.json'
    json_path.write_text(json.dumps(payload, ensure_ascii=False), encoding='utf-8')
    assert _run(path, '--json', str(json_path), '--apply') == 0
    _, rows = _read(path)
    assert len(rows) == 1
    assert rows[0]['topic'] == 'JSON 单'
    assert rows[0]['task_class'] == 'query'
    assert rows[0]['legacy_kind'] == '查询'


def test_migrate_preserves_rows_and_backs_up(tmp_path: Path):
    path = tmp_path / 'token_log.csv'
    _legacy(path, [
        '2026-12-05,旧单A,核查,21,unknown,否,-,量化',
        '2026-12-05,旧单B,feat,30,10,是,无效重试,量化',
        '2026-12-06,旧单C,收口,unknown,unknown,否,-,量化',
    ])
    before = path.read_text(encoding='utf-8')
    assert _run(path, '--migrate') == 0
    assert path.read_text(encoding='utf-8') == before  # dry-run 不改文件

    assert _run(path, '--migrate', '--apply') == 0
    fields, rows = _read(path)
    assert fields == FIELDS
    assert len(rows) == 3
    assert [row['task_id'] for row in rows] == [
        'legacy-20261205-01', 'legacy-20261205-02', 'legacy-20261206-01']
    assert [row['task_class'] for row in rows] == [
        'verification', 'engineering', 'docs']
    assert rows[2]['tool_calls'] == 'unmeasured'
    assert rows[2]['duration_min'] == 'unmeasured'
    backup = tmp_path / f'token_log_legacy_backup_{date.today():%Y%m%d}.csv'
    assert backup.is_file()
    assert backup.read_text(encoding='utf-8') == before

    # 已是新结构时再迁移是幂等空操作。
    assert _run(path, '--migrate', '--apply') == 0
    assert len(_read(path)[1]) == 3


def test_infer_task_class_from_commit_subject():
    assert tool.infer_task_class('fix(data): 修涨跌停') == 'data'
    assert tool.infer_task_class('feat(backtest): 新撮合') == 'research'
    assert tool.infer_task_class('docs: 更新说明') == 'docs'
    assert tool.infer_task_class('refactor(core): y') == 'engineering'
    assert tool.infer_task_class('fix(tests): 补用例') == 'verification'


def _temp_repo(tmp_path: Path) -> Path:
    repo = tmp_path / 'repo'
    repo.mkdir()
    for args in (
        ('init', '-q'),
        ('config', 'user.email', 'token-test@example.com'),
        ('config', 'user.name', 'token-test'),
    ):
        subprocess.run(['git', '-C', str(repo), *args], check=True,
                       capture_output=True, text=True)
    (repo / 'a.txt').write_text('x\n', encoding='utf-8')
    subprocess.run(['git', '-C', str(repo), 'add', 'a.txt'], check=True,
                   capture_output=True, text=True)
    subprocess.run(
        ['git', '-C', str(repo), 'commit', '-q', '-m', 'feat(data): 兜底流水'],
        check=True, capture_output=True, text=True)
    return repo


def test_from_commit_writes_unmeasured_fallback_row(tmp_path: Path):
    """post-commit 兜底：直提也给 token 流水落行，度量项标 unmeasured。"""
    repo = _temp_repo(tmp_path)
    head = subprocess.run(
        ['git', '-C', str(repo), 'rev-parse', 'HEAD'],
        check=True, capture_output=True, text=True).stdout.strip()
    path = tmp_path / 'token_log.csv'

    assert _run(path, '--from-commit', 'HEAD', '--repo', str(repo),
                '--apply') == 0
    _, rows = _read(path)

    assert len(rows) == 1
    row = rows[0]
    assert row['task_id'] == f'commit_{head[:7]}'
    assert row['topic'] == 'feat(data): 兜底流水'
    assert row['task_class'] == 'data'
    assert row['source'] == 'manual'
    assert row['tool_calls'] == 'unmeasured'
    assert row['duration_min'] == 'unmeasured'
    assert 'direct_commit' in row['missing_reason']

    # 同一提交重复触发只保留一行。
    assert _run(path, '--from-commit', 'HEAD', '--repo', str(repo),
                '--apply') == 0
    assert len(_read(path)[1]) == 1


def _write_rows(path: Path, rows: list[dict[str, str]]) -> None:
    with path.open('w', encoding='utf-8', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS, lineterminator='\n')
        writer.writeheader()
        for row in rows:
            writer.writerow({field: row.get(field, '') for field in FIELDS})


def _base_row(task_id: str, **over: str) -> dict[str, str]:
    row = {
        'date': '2026-12-20', 'task_id': task_id, 'topic': '同主题单',
        'task_class': 'ops', 'source': 'manual', 'model': 'unmeasured',
        'tool_calls': 'unmeasured', 'duration_min': 'unmeasured',
        'input_tokens': 'unmeasured', 'output_tokens': 'unmeasured',
        'total_tokens': 'unmeasured', 'overrun': '否', 'attribution': '-',
        'missing_reason': '', 'project': '量化', 'legacy_kind': '',
    }
    row.update(over)
    return row


def test_collect_fills_peer_measured_values(tmp_path: Path):
    """同日同主题的兜底行从已有实测行继承调用数/耗时/模型，并留采集痕迹。"""
    path = tmp_path / 'token_log.csv'
    measured = _base_row('实测单', tool_calls='12', duration_min='30', model='m-1',
                         missing_reason='tokens:本机无逐会话 token 计量')
    fallback = _base_row('commit_abcdefg', source='finalize',
                         missing_reason='tool_calls:未取到;duration_min:未取到;'
                                        'model:无会话模型缓存;'
                                        'tokens:本机无逐会话 token 计量')
    _write_rows(path, [measured, fallback])

    assert _run(path, '--collect', '--apply') == 0
    _, rows = _read(path)

    assert rows[1]['tool_calls'] == '12'
    assert rows[1]['duration_min'] == '30'
    assert rows[1]['model'] == 'm-1'
    assert '已采集' in rows[1]['missing_reason']
    assert 'tokens:本机无逐会话 token 计量' in rows[1]['missing_reason']
    assert list((tmp_path).glob('token_log_collect_backup_*.csv'))


def test_collect_leaves_history_rows_untouched(tmp_path: Path):
    """历史不可补行（legacy_unmeasured / no_token_metering）不采集、不改写。"""
    path = tmp_path / 'token_log.csv'
    measured = _base_row('实测单', tool_calls='9', duration_min='7')
    history = _base_row('legacy-20261215-01', source='legacy', tool_calls='unmeasured',
                        duration_min='unmeasured',
                        missing_reason='legacy_unmeasured;no_token_metering')
    _write_rows(path, [measured, history])

    assert _run(path, '--collect', '--apply') == 0
    _, rows = _read(path)

    assert rows[1]['tool_calls'] == 'unmeasured'
    assert rows[1]['missing_reason'] == 'legacy_unmeasured;no_token_metering'


def test_append_inherits_measured_from_peer_row(tmp_path: Path):
    """新写入的兜底行同单已有实测值时直接继承，不再产出第二行缺测。"""
    path = tmp_path / 'token_log.csv'
    _write_rows(path, [_base_row('同主题单', tool_calls='15', duration_min='21')])

    assert _run(path, '--date', '2026-12-20', '--topic', '同主题单',
                '--task-id', 'commit_1234567', '--task-class', 'ops',
                '--calls', 'unmeasured', '--duration', 'unmeasured',
                '--apply') == 0
    _, rows = _read(path)

    assert len(rows) == 2
    assert rows[1]['tool_calls'] == '15'
    assert rows[1]['duration_min'] == '21'


def test_model_defaults_to_session_model_env(tmp_path: Path, monkeypatch):
    """未传 --model 时读 QUANT_SESSION_MODEL，避免再写「无会话模型缓存」。"""
    monkeypatch.setenv('QUANT_SESSION_MODEL', 'm-from-env')
    path = tmp_path / 'token_log.csv'

    assert _append(path) == 0
    _, rows = _read(path)

    assert rows[0]['model'] == 'm-from-env'


def test_classify_missing_reason_three_classes():
    """五类缺因文本压成三档：能采未采 / 需外部提供 / 历史不可补。"""
    from tools.token_cost_report import classify_missing_reason

    assert classify_missing_reason('no_token_metering') == 'history'
    assert classify_missing_reason('legacy_unmeasured;no_token_metering') == 'history'
    assert classify_missing_reason('model:无会话模型缓存') == 'collectable'
    assert classify_missing_reason('tokens:本机无逐会话 token 计量') == 'external'
    assert classify_missing_reason('tool_calls:未取到') == 'external'
    assert classify_missing_reason('-') == ''


def _blocked_ledger(tmp_path: Path) -> Path:
    """用「父路径是普通文件」模拟不可写账本（跨平台，不依赖 chmod）。"""
    blocker = tmp_path / 'blocked'
    blocker.write_text('not a dir', encoding='utf-8')
    return blocker / 'token_log.csv'


def _queue_raw(task_id: str = '排队单', **over: str) -> dict[str, str]:
    raw = {'date': '2026-12-17', 'task_id': task_id, 'topic': task_id,
           'task_class': 'ops', 'tool_calls': '3', 'duration_min': '1',
           'project': '量化'}
    raw.update(over)
    return raw


def test_unwritable_ledger_queues_then_flush_exactly_once(tmp_path: Path):
    blocked = _blocked_ledger(tmp_path)
    pending = tmp_path / 'token_pending.jsonl'
    result = tool.append_or_queue(blocked, _queue_raw(), pending=pending)
    assert result['state'] == 'queued'
    assert not blocked.exists()
    assert len(tool._read_pending(pending)) == 1

    ledger = tmp_path / 'token_log.csv'
    flushed = tool.flush_pending(ledger, pending)
    assert (flushed['pending'], flushed['flushed'], flushed['remaining']) == (1, 1, 0)
    assert not pending.exists()
    _, rows = _read(ledger)
    assert len(rows) == 1
    assert rows[0]['task_id'] == '排队单'

    # 队列已清空，再 flush 不产生新行。
    again = tool.flush_pending(ledger, pending)
    assert again['flushed'] == 0
    assert len(_read(ledger)[1]) == 1


def test_queue_dedupes_same_task_and_reflush_no_duplicate(tmp_path: Path):
    blocked = _blocked_ledger(tmp_path)
    pending = tmp_path / 'token_pending.jsonl'
    tool.append_or_queue(blocked, _queue_raw(tool_calls='3'), pending=pending)
    tool.append_or_queue(blocked, _queue_raw(tool_calls='7'), pending=pending)
    queued = tool._read_pending(pending)
    assert len(queued) == 1
    assert queued[0]['tool_calls'] == '7'

    ledger = tmp_path / 'token_log.csv'
    assert tool.flush_pending(ledger, pending)['flushed'] == 1
    # 同一行再入队再 flush：判 duplicate，账本仍只有一行。
    tool.queue_row(tool.validate_row(_queue_raw(tool_calls='7')), pending)
    result = tool.flush_pending(ledger, pending)
    assert result['states'] == ['duplicate']
    assert result['flushed'] == 1
    assert len(_read(ledger)[1]) == 1


def test_cli_flush_pending_reports_unwritable_ledger(tmp_path: Path, capsys):
    blocked = _blocked_ledger(tmp_path)
    pending = tmp_path / 'token_pending.jsonl'
    tool.append_or_queue(blocked, _queue_raw(), pending=pending)
    code = tool.main(['--file', str(blocked), '--pending', str(pending),
                      '--flush-pending'])
    assert code == 2
    assert '账本不可写' in capsys.readouterr().err
    assert pending.exists()


def test_cli_append_reports_queued_once(tmp_path: Path, capsys):
    blocked = _blocked_ledger(tmp_path)
    pending = tmp_path / 'token_pending.jsonl'
    assert tool.main(['--file', str(blocked), '--pending', str(pending),
                      '--task-id', '排队单', '--topic', '排队单',
                      '--task-class', 'ops', '--calls', '3',
                      '--duration', '1', '--apply']) == 0
    out = capsys.readouterr().out
    assert '已排队 1 行' in out
    assert '--flush-pending' in out


def test_cli_flush_twice_is_idempotent(tmp_path: Path):
    """一条测试流水：flush 跑两次，账本仍只有一行。"""
    ledger = tmp_path / 'token_log.csv'
    pending = tmp_path / 'token_pending.jsonl'
    tool.queue_row(tool.validate_row(_queue_raw('幂等单')), pending)
    for expected_rows in (1, 1):
        assert tool.main(['--file', str(ledger), '--pending', str(pending),
                          '--flush-pending']) == 0
        assert len(_read(ledger)[1]) == expected_rows
    assert not pending.exists()


def test_append_writes_only_repo_ledger_without_mirror(tmp_path: Path, monkeypatch):
    """账本只写仓库内 logs/token_log.csv，不再向仓库外镜像。"""
    default = tmp_path / 'default.csv'
    monkeypatch.setattr(tool, 'DEFAULT_LOG', default)
    monkeypatch.setattr(tool, 'LEDGER_PATH', default)
    tool.append_row(default, tool.validate_row(_queue_raw()), apply=True)
    assert len(_read(default)[1]) == 1
    assert not hasattr(tool, 'MIRROR_LOG')
    assert not hasattr(tool, 'mirror_log')


def test_engineering_class_registered_and_overrun_judged():
    """engineering 属 8 类之一，且超支判定能识别它（不改既有类限额）。"""
    from tools import token_budget
    from tools import token_cost_report as report

    assert 'engineering' in report.TASK_CLASSES
    assert report.TASK_CLASS_LABELS['engineering'] == '工程实现'
    entry = token_budget.load()['engineering']
    assert (entry['budget'], entry['baseline']) == (25, 25)
    tight = token_budget.classify_overrun(40, 25, task_class='engineering', baseline=25)
    assert tight['judgeable'] and tight['kind'] == 'structural'
    waste = token_budget.classify_overrun(40, 25, task_class='engineering',
                                          baseline=25, attribution='重复摸底')
    assert waste['kind'] == 'waste'


def test_daily_step_flushes_token_pending(tmp_path: Path, monkeypatch):
    """日更开头一步把排队流水写进账本；重复跑不产生重复行。"""
    from tools import daily_update as du

    keys = [key for key, _, _ in du.STEP_PLAN]
    assert keys[0] == 'token_flush'
    assert {key: critical for key, _, critical in du.STEP_PLAN}['token_flush'] is False

    ledger = tmp_path / 'token_log.csv'
    pending = tmp_path / 'token_pending.jsonl'
    monkeypatch.setattr(tool, 'DEFAULT_LOG', ledger)
    monkeypatch.setattr(tool, 'PENDING_QUEUE', pending)
    tool.queue_row(tool.validate_row(_queue_raw('日更单')), pending)
    ok, detail = du._step_token_flush()
    assert ok and '补写 1 行' in detail
    ok, detail = du._step_token_flush()
    assert ok and '补写 0 行' in detail
    assert len(_read(ledger)[1]) == 1
