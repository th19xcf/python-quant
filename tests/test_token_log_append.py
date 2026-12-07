"""token_log_append 的写入、去重、旧表补列、JSON 输入与字段校验。"""

from __future__ import annotations

import csv
import json
from pathlib import Path

from tools import token_log_append as tool

LEGACY_HEADER = '日期,会话主题,类型,工具调用数,耗时分钟,是否超支,归因类别'
FULL_HEADER = LEGACY_HEADER + ',项目标识'


def _run(path: Path, *extra: str) -> int:
    return tool.main(['--file', str(path), *extra])


def _read(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open(encoding='utf-8-sig', newline='') as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), list(reader)


def _append(path: Path, *extra: str) -> int:
    return _run(path, '--topic', '拆分增量核查', '--kind', '核查',
                '--calls', '98', '--duration', 'unknown', '--apply', *extra)


def test_append_creates_file_with_project(tmp_path: Path, capsys):
    path = tmp_path / 'token_log.csv'
    assert _append(path) == 0
    fields, rows = _read(path)
    assert fields == FULL_HEADER.split(',')
    assert len(rows) == 1
    assert rows[0]['会话主题'] == '拆分增量核查'
    assert rows[0]['项目标识'] == '量化'
    assert '已追加' in capsys.readouterr().out


def test_dry_run_does_not_create_file(tmp_path: Path):
    path = tmp_path / 'token_log.csv'
    assert _run(path, '--topic', 'T', '--kind', '探源',
                '--calls', '3', '--duration', '1') == 0
    assert not path.exists()


def test_legacy_header_gets_project_column(tmp_path: Path):
    path = tmp_path / 'token_log.csv'
    path.write_text(
        LEGACY_HEADER + '\n2026-12-05,旧单,索引维护,21,10,否,-\n', encoding='utf-8')
    assert _append(path) == 0
    fields, rows = _read(path)
    assert fields == FULL_HEADER.split(',')
    assert len(rows) == 2
    assert rows[0]['会话主题'] == '旧单'
    assert rows[0]['项目标识'] == ''
    assert rows[1]['项目标识'] == '量化'


def test_duplicate_same_date_topic_calls_not_written(tmp_path: Path, capsys):
    path = tmp_path / 'token_log.csv'
    assert _append(path) == 0
    assert _append(path) == 0  # 同日期 + 同主题
    _, rows = _read(path)
    assert len(rows) == 1
    assert '重复未写入' in capsys.readouterr().out


def test_update_same_task_overwrites_unknown(tmp_path: Path, capsys):
    """同一单把 unknown 耗时补成实测值时，就地更新而不是新增一行。"""
    path = tmp_path / 'token_log.csv'
    assert _append(path) == 0
    assert _run(path, '--topic', '拆分增量核查', '--kind', '核查',
                '--calls', '98', '--duration', '42', '--apply') == 0
    _, rows = _read(path)
    assert len(rows) == 1
    assert rows[0]['耗时分钟'] == '42'
    assert '已更新' in capsys.readouterr().out


def test_overrun_requires_attribution(tmp_path: Path):
    path = tmp_path / 'token_log.csv'
    assert _run(path, '--topic', 'T', '--kind', '探源', '--calls', '10',
                '--duration', '5', '--overrun', '是', '--apply') == 2
    assert _run(path, '--topic', 'T', '--kind', '探源', '--calls', '10',
                '--duration', '5', '--overrun', '是',
                '--attribution', '无效重试', '--apply') == 0


def test_invalid_fields_rejected(tmp_path: Path):
    path = tmp_path / 'token_log.csv'
    assert _run(path, '--topic', 'T', '--kind', '探源', '--calls', '10',
                '--duration', '5', '--date', '2026/12/06', '--apply') == 2
    assert _run(path, '--topic', 'T', '--kind', '探源', '--calls', '-1',
                '--duration', '5', '--apply') == 2
    assert _run(path, '--topic', '', '--kind', '探源', '--calls', '10',
                '--duration', '5', '--apply') == 2


def test_json_input(tmp_path: Path):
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
    assert rows[0]['会话主题'] == 'JSON 单'
    assert rows[0]['项目标识'] == '量化'
