"""token_cost_report 的四类复核输出与无数据兜底。

覆盖：无数据、全部正常、超支与归因归类、近两轮连降 / 反弹、异常值、提醒触发。
"""

from __future__ import annotations

import json
from pathlib import Path

from tools import token_cost_report as report

HEADER = '日期,会话主题,类型,工具调用数,耗时分钟,是否超支,归因类别'


def _write(path: Path, rows: list[list[object]]) -> Path:
    lines = [HEADER] + [','.join(str(item) for item in row) for row in rows]
    path.write_text('\n'.join(lines) + '\n', encoding='utf-8')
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
    (tmp_path / 'token_log.csv').write_text(HEADER + '\n', encoding='utf-8')
    code = _run(tmp_path)
    captured = capsys.readouterr()
    assert code == 0
    assert '无数据' in captured.err + captured.out


def test_all_normal(tmp_path, capsys):
    _write(tmp_path / 'token_log.csv', [
        ['2026-12-01', 'A1', '索引维护', 10, 5, '否', '-'],
        ['2026-12-01', 'A2', '索引维护', 12, 6, '否', '-'],
        ['2026-12-02', 'A3', '索引维护', 11, 5, '否', '-'],
        ['2026-12-02', 'B1', '探源', 20, 8, '否', '-'],
        ['2026-12-03', 'B2', '探源', 22, 9, '否', '-'],
        ['2026-12-03', 'B3', '探源', 21, 8, '否', '-'],
    ])
    assert _run(tmp_path) == 0
    out = capsys.readouterr().out
    assert '超支 0 单' in out
    assert '判定 **正常**' in out
    assert '索引维护' in out and '探源' in out


def test_overrun_attribution_and_unclassified(tmp_path, capsys):
    _write(tmp_path / 'token_log.csv', [
        ['2026-12-01', 'T1', '表字典', 10, 10, '否', '-'],
        ['2026-12-01', 'T2', '表字典', 10, 10, '否', '-'],
        ['2026-12-02', 'T3', '表字典', 10, 10, '否', '-'],
        ['2026-12-02', 'T4', '表字典', 10, 10, '否', '-'],
        ['2026-12-03', 'T5', '表字典', 10, 10, '否', '-'],
        ['2026-12-03', 'T6', '表字典', 40, 10, '是', '无效重试'],
        ['2026-12-04', 'T7', '表字典', 10, 30, '是', '其他'],
    ])
    assert _run(tmp_path) == 0
    out = capsys.readouterr().out
    assert '超支 2 单' in out
    assert '未归类 1' in out
    assert '| 无效重试 | 1 |' in out
    assert '归不进四类说明基线本身有问题' in out
    assert '判定 **需复核**' in out


def test_rounds_continuous_decline(tmp_path, capsys):
    rows = []
    for index in range(5):
        rows.append([f'2026-12-0{index + 1}', f'A{index}', '索引维护', 20, 10, '否', '-'])
    for index in range(5):
        rows.append([f'2026-12-0{index + 1}', f'B{index}', '索引维护', 10, 5, '否', '-'])
    _write(tmp_path / 'token_log.csv', rows)
    assert _run(tmp_path) == 0
    out = capsys.readouterr().out
    assert '判定 **连降**' in out
    assert '第 2 轮' in out


def test_rounds_rebound(tmp_path, capsys):
    rows = []
    for index in range(5):
        rows.append([f'2026-12-0{index + 1}', f'A{index}', '索引维护', 10, 5, '否', '-'])
    for index in range(5):
        rows.append([f'2026-12-0{index + 1}', f'B{index}', '索引维护', 20, 10, '否', '-'])
    _write(tmp_path / 'token_log.csv', rows)
    assert _run(tmp_path) == 0
    out = capsys.readouterr().out
    assert '判定 **反弹**' in out


def test_high_anomaly_flagged(tmp_path, capsys):
    rows = []
    for index in range(11):
        rows.append([f'2026-12-{index + 1:02d}', f'N{index}', '探源', 10, 5, '否', '-'])
    rows.append(['2026-12-20', '极值会话', '探源', 100, 5, '是', '重复摸底'])
    _write(tmp_path / 'token_log.csv', rows)
    assert _run(tmp_path) == 0
    out = capsys.readouterr().out
    assert '极值会话' in out
    assert '| 调用 |' in out


def test_reminder_trigger_and_silence(tmp_path, capsys):
    rows = [
        [f'2026-12-0{index + 1}', f'A{index}', '索引维护', 10 + index, 5, '否', '-']
        for index in range(6)
    ]
    _write(tmp_path / 'token_log.csv', rows)
    assert _run(tmp_path, '--reminder') == 0
    first = capsys.readouterr().out
    assert first.startswith('[token-cost]')
    assert '复核' in first
    assert (tmp_path / 'state.json').is_file()

    # 没有新增记录且未满 7 天：保持静默。
    assert _run(tmp_path, '--reminder') == 0
    assert capsys.readouterr().out == ''

    # 新增 5 单：再次触发。
    for index in range(5):
        rows.append([f'2026-12-1{index}', f'B{index}', '索引维护', 11, 5, '否', '-'])
    _write(tmp_path / 'token_log.csv', rows)
    assert _run(tmp_path, '--reminder') == 0
    assert capsys.readouterr().out.startswith('[token-cost]')

    # 强制模式：无新增也输出一行。
    assert _run(tmp_path, '--reminder', '--force-reminder') == 0
    assert capsys.readouterr().out.startswith('[token-cost]')


def test_metric_missing_detection(tmp_path, capsys):
    _write(tmp_path / 'token_log.csv', [
        ['2026-12-01', 'M1', '索引维护', '', 5, '否', '-'],
        ['2026-12-01', 'M2', '索引维护', 10, '', '否', '-'],
        ['2026-12-02', 'M3', '索引维护', 10, 5, '否', '-'],
        ['2026-12-02', 'M4', '索引维护', 10, 5, '否', '-'],
        ['2026-12-03', 'M5', '索引维护', 10, 5, '否', '-'],
    ])
    assert _run(tmp_path) == 0
    out = capsys.readouterr().out
    assert '缺调用 1 单' in out
    assert '缺耗时 1 单' in out
    assert '缺失率 40.0%' in out
    assert '判定 **需复核**' in out
    assert 'A 类' in out


def test_project_distribution_and_legacy_blank(tmp_path, capsys):
    header = HEADER + ',项目标识'
    rows = [
        ['2026-12-01', 'Q1', '索引维护', 10, 5, '否', '-', '量化'],
        ['2026-12-02', 'Q2', '索引维护', 12, 6, '否', '-', '量化'],
        ['2026-12-03', 'A1', '索引维护', 11, 5, '否', '-', '资产中心'],
        ['2026-12-04', 'L1', '索引维护', 10, 5, '否', '-', ''],
    ]
    lines = [header] + [','.join(str(item) for item in row) for row in rows]
    (tmp_path / 'token_log.csv').write_text('\n'.join(lines) + '\n', encoding='utf-8')
    assert _run(tmp_path) == 0
    out = capsys.readouterr().out
    assert '项目分布：' in out
    assert '量化 2 单' in out
    assert '资产中心 1 单' in out
    assert '未标注 1 单' in out


def test_json_output_structure(tmp_path, capsys):
    _write(tmp_path / 'token_log.csv', [
        ['2026-12-01', 'A1', '索引维护', 10, 5, '否', '-'],
        ['2026-12-01', 'A2', '索引维护', 12, 6, '否', '-'],
        ['2026-12-02', 'B1', '探源', 20, 8, '否', '-'],
        ['2026-12-02', 'B2', '探源', 22, 9, '否', '-'],
    ])
    assert _run(tmp_path, '--json') == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload['rows'] == 4
    assert len(payload['per_type']) == 2
    assert payload['verdict'] == '正常'
    assert payload['missing_rows'] == 0
    assert payload['missing_rate'] == 0.0
    assert payload['rounds']['round_size'] == 5
