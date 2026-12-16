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


def _row(topic: str, calls: str, *, day: str | None = None) -> dict[str, str]:
    return {
        token_log.COLUMNS['date']: day or date.today().isoformat(),
        token_log.COLUMNS['task_id']: 'commit_tmp0001',
        token_log.COLUMNS['topic']: topic,
        token_log.COLUMNS['task_class']: 'engineering',
        token_log.COLUMNS['calls']: calls,
        token_log.COLUMNS['duration']: '20',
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


def test_default_gate_reads_unique_ledger():
    """门禁读取与收尾写入同一唯一账本 g:/data/资产中心/work/token_log.csv。"""
    assert fc.TOKEN_GATE_LOG == Path('g:/data/资产中心/work/token_log.csv')
    assert fc.TOKEN_LOG == fc.TOKEN_GATE_LOG
    assert fc.TOKEN_LOG != fc.ROOT / 'logs' / 'token_log.csv'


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
