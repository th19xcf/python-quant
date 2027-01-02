"""finalize_commit token 记账门禁：缺流水行 / 调用数偏差 >20% / >40 次无进度 / 全部满足。

门禁只做提交前置校验，不改现有提交语义；四类必测情形对应 2026-12-13 派单要求。
全部用临时目录模拟 CSV 与进度文件，不读写真实 ``logs/token_log.csv``。
"""
from __future__ import annotations

import argparse
import csv
import json
from datetime import date
from pathlib import Path

import pytest

from tools import finalize_commit as fc
from tools import token_cost_report as tcr
from tools import token_log_append as token_log

TOPIC = 'feat(tools): 收口加 token 记账门禁'
MESSAGE = TOPIC + '\n正文不参与主题'


def _write_log(path: Path, rows: list[dict[str, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('w', encoding='utf-8', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=token_log.FIELDS, lineterminator='\n')
        writer.writeheader()
        for row in rows:
            writer.writerow({field: row.get(field, '') for field in token_log.FIELDS})


def _row(topic: str, calls: str, *, day: str | None = None,
         duration: str = '20') -> dict[str, str]:
    return {
        token_log.COLUMNS['date']: day or date.today().isoformat(),
        token_log.COLUMNS['task_id']: 'commit_tmp0001',
        token_log.COLUMNS['topic']: topic,
        token_log.COLUMNS['task_class']: 'engineering',
        token_log.COLUMNS['calls']: calls,
        token_log.COLUMNS['duration']: duration,
    }


def _args(**kwargs) -> argparse.Namespace:
    base = {
        'topic': '',
        'calls': None,
        'minutes': None,
        'token_row': '',
        'skip_token_gate': False,
        'skip_token_gate_reason': '',
    }
    base.update(kwargs)
    return argparse.Namespace(**base)


@pytest.fixture(autouse=True)
def _no_skip_env(monkeypatch):
    monkeypatch.delenv(fc.TOKEN_GATE_SKIP_ENV, raising=False)


def test_rejects_when_daily_row_missing(tmp_path):
    """情形一：当日无该会话主题流水行 → 拒提交并打印补录命令与 CSV 行模板。"""
    log = tmp_path / 'token_log.csv'
    progress = tmp_path / 'progress.md'
    _write_log(log, [])  # 空账本（仅表头）：验证"缺流水行"而非"账本不存在"

    with pytest.raises(fc.FinalizeError) as excinfo:
        fc.check_token_gate(_args(calls=12), MESSAGE,
                            token_log_path=log, progress_path=progress)

    text = str(excinfo.value)
    assert '已拒绝提交' in text
    assert 'tools/token_log_append.py' in text
    assert ','.join(token_log.FIELDS) in text  # 应追加的 CSV 表头
    assert TOPIC in text


def test_rejects_calls_gap_over_twenty_percent(tmp_path):
    """情形二：流水 30 次 vs 声明 50 次（相差 40%）→ 拒提交并显示两个数字。"""
    log = tmp_path / 'token_log.csv'
    _write_log(log, [_row(TOPIC, '30')])

    with pytest.raises(fc.FinalizeError) as excinfo:
        fc.check_token_gate(_args(calls=50), MESSAGE,
                            token_log_path=log, progress_path=tmp_path / 'progress.md')

    text = str(excinfo.value)
    assert '30' in text and '50' in text
    assert '20%' in text


def test_passes_calls_gap_within_twenty_percent(tmp_path):
    """边界：流水 10 次 vs 声明 12 次（相差 16.7%）→ 放行。"""
    log = tmp_path / 'token_log.csv'
    _write_log(log, [_row(TOPIC, '10')])

    gate = fc.check_token_gate(_args(calls=12), MESSAGE,
                               token_log_path=log,
                               progress_path=tmp_path / 'progress.md')

    assert gate.skipped is False


def test_rejects_high_calls_without_progress(tmp_path):
    """情形三：调用数 >40 且无 progress.md / 无本主题记录 → 拒提交。"""
    log = tmp_path / 'token_log.csv'
    _write_log(log, [_row(TOPIC, '45')])
    progress = tmp_path / 'progress.md'

    with pytest.raises(fc.FinalizeError) as excinfo:
        fc.check_token_gate(_args(calls=45), MESSAGE,
                            token_log_path=log, progress_path=progress)
    assert 'progress.md' in str(excinfo.value)

    progress.write_text('# 进度\n- 别的会话主题\n', encoding='utf-8')
    with pytest.raises(fc.FinalizeError) as excinfo:
        fc.check_token_gate(_args(calls=45), MESSAGE,
                            token_log_path=log, progress_path=progress)
    assert '未记录会话主题' in str(excinfo.value)


def test_passes_when_row_tolerance_and_progress_all_satisfied(tmp_path):
    """情形四：流水行存在、偏差在容差内、>40 次有本主题进度 → 允许提交。"""
    log = tmp_path / 'token_log.csv'
    _write_log(log, [_row(TOPIC, '45')])
    progress = tmp_path / 'progress.md'
    progress.write_text(f'- 2026-12-13 {TOPIC}\n', encoding='utf-8')

    gate = fc.check_token_gate(_args(calls=45), MESSAGE,
                               token_log_path=log, progress_path=progress)

    assert gate.skipped is False
    assert gate.note == ''


# ---------------------------------------------------------------------------
# 必填实测字段（2027-01-02）：调用数 / 耗时缺任一项即硬阻断，多行按最近可解析值聚合。
# ---------------------------------------------------------------------------


def test_required_fields_present_passes(tmp_path):
    """两字段齐全 → 放行；同主题多行时按最近一个可解析数字聚合。"""
    log = tmp_path / 'token_log.csv'
    _write_log(log, [
        _row(TOPIC, '11', duration='19'),
        {**_row(TOPIC, 'unmeasured', duration=''),
         token_log.COLUMNS['task_id']: 'commit_tmp0002'},
        _row(TOPIC, '12', duration='20'),
    ])

    gate = fc.check_token_gate(_args(), MESSAGE, token_log_path=log,
                               progress_path=tmp_path / 'progress.md')

    assert gate.skipped is False


def test_required_fields_missing_calls_rejected(tmp_path):
    """调用数 unmeasured → 拒提交，报出缺项与待补行号。"""
    log = tmp_path / 'token_log.csv'
    _write_log(log, [_row(TOPIC, 'unmeasured')])

    with pytest.raises(fc.FinalizeError) as excinfo:
        fc.check_token_gate(_args(), MESSAGE, token_log_path=log,
                            progress_path=tmp_path / 'progress.md')

    text = str(excinfo.value)
    assert '工具调用数' in text
    assert '第 2 行' in text
    assert '已拒绝提交' in text


def test_required_fields_missing_duration_rejected(tmp_path):
    """耗时为空 → 拒提交，报出缺项与待补行号。"""
    log = tmp_path / 'token_log.csv'
    _write_log(log, [_row(TOPIC, '12', duration='unknown')])

    with pytest.raises(fc.FinalizeError) as excinfo:
        fc.check_token_gate(_args(calls=12), MESSAGE, token_log_path=log,
                            progress_path=tmp_path / 'progress.md')

    text = str(excinfo.value)
    assert '耗时' in text
    assert '第 2 行' in text


def test_token_row_json_supplies_declared_values(tmp_path):
    """--token-row 的 date/topic/calls/duration 优先于命令行缺省值。"""
    log = tmp_path / 'token_log.csv'
    _write_log(log, [_row(TOPIC, '44')])
    row_file = tmp_path / 'token_row.json'
    row_file.write_text(json.dumps({
        'date': date.today().isoformat(),
        'topic': TOPIC,
        'calls': 44,
        'duration': 18,
    }, ensure_ascii=False), encoding='utf-8')
    progress = tmp_path / 'progress.md'
    progress.write_text(f'- {TOPIC}\n', encoding='utf-8')

    gate = fc.check_token_gate(_args(token_row=str(row_file)), MESSAGE,
                               token_log_path=log, progress_path=progress)

    assert gate.skipped is False


def test_skip_requires_reason_and_returns_note(tmp_path):
    """逃生口默认关闭且必须留痕：无理由报错，有理由返回 skipped + note。"""
    log = tmp_path / 'token_log.csv'
    progress = tmp_path / 'progress.md'

    with pytest.raises(fc.FinalizeError) as excinfo:
        fc.check_token_gate(_args(skip_token_gate=True), MESSAGE,
                            token_log_path=log, progress_path=progress)
    assert '必须留痕' in str(excinfo.value)

    gate = fc.check_token_gate(
        _args(skip_token_gate=True,
              skip_token_gate_reason='链路验证'),  # noqa: S106 - 留痕理由，非密码
        MESSAGE, token_log_path=log, progress_path=progress,
    )
    assert gate.skipped is True
    assert gate.note == '链路验证'


def test_default_gate_reads_repo_ledger():
    """门禁读取与收尾写入同一唯一账本 logs/token_log.csv，不再向仓库外镜像。"""
    assert fc.TOKEN_GATE_LOG == fc.ROOT / 'logs' / 'token_log.csv'
    assert fc.TOKEN_LOG == fc.TOKEN_GATE_LOG
    assert not hasattr(fc, 'TOKEN_LOG_MIRROR')
    assert not hasattr(token_log, 'MIRROR_LOG')


def test_gate_and_write_use_repo_ledger_only(tmp_path, monkeypatch):
    """门禁读仓库账本放行，收尾写入只落该账本、不产生任何仓库外镜像。"""
    ledger = tmp_path / 'logs' / 'token_log.csv'
    _write_log(ledger, [_row(TOPIC, '12')])
    monkeypatch.setattr(token_log, 'LEDGER_PATH', ledger)
    monkeypatch.setattr(fc, 'TOKEN_LOG', ledger)

    gate = fc.check_token_gate(_args(calls=12), MESSAGE, token_log_path=ledger,
                               progress_path=tmp_path / 'progress.md')
    assert gate.skipped is False

    raw = _row(TOPIC, '12')
    raw[token_log.COLUMNS['task_id']] = 'commit_repo01'
    raw[token_log.COLUMNS['source']] = 'finalize'
    raw[token_log.COLUMNS['project']] = '量化'
    result = token_log.append_or_queue(
        ledger, raw, pending=tmp_path / 'token_pending.jsonl', apply=True)

    assert result['state'] == 'written'
    assert ledger.is_file()
    assert len(token_log._read_existing(ledger)) == 2


def test_passes_when_ledger_readable_and_hit(tmp_path):
    """账本可读且命中当日同主题流水行 → 放行。"""
    log = tmp_path / 'token_log.csv'
    _write_log(log, [_row(TOPIC, '12')])

    gate = fc.check_token_gate(_args(calls=12), MESSAGE, token_log_path=log,
                               progress_path=tmp_path / 'progress.md')

    assert gate.skipped is False


def test_rejects_when_ledger_unreadable(tmp_path):
    """账本不可读 → fail-closed 拒绝提交，报错信息带账本路径。"""
    missing = tmp_path / 'missing' / 'token_log.csv'

    with pytest.raises(fc.FinalizeError) as excinfo:
        fc.check_token_gate(_args(), MESSAGE, token_log_path=missing,
                            progress_path=tmp_path / 'progress.md')

    text = str(excinfo.value)
    assert '账本不存在' in text
    assert str(missing) in text


def test_skip_env_value_is_reason(tmp_path, monkeypatch):
    """环境变量逃生口：QUANT_SKIP_TOKEN_GATE 的值即留痕理由。"""
    monkeypatch.setenv(fc.TOKEN_GATE_SKIP_ENV, '紧急热修')

    gate = fc.check_token_gate(_args(), MESSAGE,
                               token_log_path=tmp_path / 'token_log.csv',
                               progress_path=tmp_path / 'progress.md')

    assert gate.skipped is True
    assert gate.note == '紧急热修'


# ---------------------------------------------------------------------------
# 逃生口责任人制度（2026-12-17 自查 #7）：留痕第 4 列必填，空责任人即「未签收」，
# 次日复核由 token_cost_report --reminder 自动升级为待派单条目。
# ---------------------------------------------------------------------------


def test_gate_owner_required_and_placeholder_rejected(monkeypatch):
    """责任人取 --token-gate-owner 优先、环境变量兜底；占位值一律判未填。"""
    monkeypatch.delenv(fc.TOKEN_GATE_OWNER_ENV, raising=False)
    assert fc._gate_owner(_args()) == ''
    assert fc._gate_owner(_args(token_gate_owner='unassigned')) == ''  # noqa: S106
    assert fc._gate_owner(_args(token_gate_owner='session-abc')) == 'session-abc'  # noqa: S106

    monkeypatch.setenv(fc.TOKEN_GATE_OWNER_ENV, 'owner-from-env')
    assert fc._gate_owner(_args()) == 'owner-from-env'
    assert fc._gate_owner(_args(token_gate_owner='session-abc')) == 'session-abc'  # noqa: S106


def test_require_gate_owner_raises_when_missing(monkeypatch):
    """跳过门禁但没给责任人 → 拒提交，报错信息给两种补法。"""
    monkeypatch.delenv(fc.TOKEN_GATE_OWNER_ENV, raising=False)

    with pytest.raises(fc.FinalizeError) as excinfo:
        fc._require_gate_owner(_args(skip_token_gate=True,
                                     skip_token_gate_reason='链路验证'))  # noqa: S106

    text = str(excinfo.value)
    assert '--token-gate-owner' in text and fc.TOKEN_GATE_OWNER_ENV in text
    owner = fc._require_gate_owner(_args(token_gate_owner='session-abc'))  # noqa: S106
    assert owner == 'session-abc'


def test_skip_log_writes_owner_as_fourth_column(tmp_path, monkeypatch):
    """带责任人跳过时，留痕第 4 列即责任人（复核侧据此销账）。"""
    log = tmp_path / 'token_gate_skip.log'
    monkeypatch.setattr(fc, 'TOKEN_GATE_SKIP_LOG', log)

    fc._log_token_gate_skip(fc.TokenGate(skipped=True, note='紧急热修'), TOPIC,
                            'session-abc')

    parts = log.read_text(encoding='utf-8').strip().split('\t')
    assert parts[1] == TOPIC
    assert parts[2] == '紧急热修'
    assert parts[3] == 'session-abc'


def test_empty_owner_marks_skip_unsigned(tmp_path):
    """第 4 列 unassigned / 历史缺列 → 责任人空，即「未签收」。"""
    log = tmp_path / 'skip.log'
    log.write_text('2026-12-16T10:00:00\t主题A\t理由A\tunassigned\n'
                   '2026-12-16T10:01:00\t主题B\t理由B\t张三\n'
                   '2026-12-16T10:02:00\t主题C\t理由C\n', encoding='utf-8')

    owners = {row['topic']: row['owner'] for row in tcr.read_gate_skips(log)}

    assert owners == {'主题A': '', '主题B': '张三', '主题C': ''}


def test_unsigned_skip_escalates_to_todo_ledger(tmp_path):
    """无责任人且已过当日 → 自动在待办台账追加一条「待派」，不覆盖历史行。"""
    todo = tmp_path / 'todo_ledger.csv'
    open_skips = {
        '2026-12-16|主题A': {'date': '2026-12-16', 'topic': '主题A', 'owner': '',
                            'escalated': False, 'todo_id': ''},
    }

    escalated = tcr._escalate_open_skips(open_skips, '2026-12-17', todo)

    assert len(escalated) == 1
    rows = list(csv.DictReader(todo.open(encoding='utf-8-sig', newline='')))
    assert rows and '逃生口未销账且无责任人' in rows[0]['title']
    assert rows[0]['owner_session'] == ''
    assert open_skips['2026-12-16|主题A']['escalated'] is True


def test_reminder_lists_unsigned_skip_as_need_dispatch():
    """日报名单把空责任人单列为「无责任人 / 需派单」。"""
    report = {'rows': 0, 'verdict': 'ok', 'structural_overruns': []}
    open_skips = {
        '2026-12-16|主题A': {'date': '2026-12-16', 'topic': '主题A', 'owner': '',
                            'escalated': False, 'todo_id': ''},
    }

    text = '\n'.join(tcr._reminder_lines(report, [], [], [], open_skips, []))

    assert '无责任人' in text
    assert '需派单' in text


def test_declared_model_env_fallback(monkeypatch):
    """模型名 --model 优先、环境变量兜底，减少「无会话模型缓存」缺失项。"""
    monkeypatch.delenv(fc.MODEL_ENV, raising=False)
    assert fc._declared_model(argparse.Namespace(model='')) == ''
    assert fc._declared_model(argparse.Namespace(model='deepseek-v4')) == 'deepseek-v4'
    monkeypatch.setenv(fc.MODEL_ENV, 'deepseek-v4-env')
    assert fc._declared_model(argparse.Namespace(model='')) == 'deepseek-v4-env'
