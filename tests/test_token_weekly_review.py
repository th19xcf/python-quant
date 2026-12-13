from __future__ import annotations

import json
from pathlib import Path

from tools import token_weekly_review as review

HEADER = '日期,会话主题,类型,工具调用数,耗时分钟,是否超支,归因类别\n'


def _write_csv(path: Path, body: str) -> Path:
    path.write_text(HEADER + body, encoding='utf-8')
    return path


def _run(tmp_path: Path, log: Path, report_date: str = '2026-12-13',
         previous: Path | None = None) -> dict:
    out_dir = tmp_path / 'work'
    argv = ['--log', str(log), '--out-dir', str(out_dir), '--date', report_date]
    if previous is not None:
        argv += ['--previous', str(previous)]
    assert review.main(argv) == 0
    return json.loads((out_dir / f'{review.REPORT_PREFIX}_{report_date}.json')
                      .read_text(encoding='utf-8'))


def test_missing_header_or_field_errors_instead_of_skipping(tmp_path, capsys):
    """主流水缺表头 / 缺必需字段必须报错退出，不得静默当 0 单。"""
    out_dir = tmp_path / 'work'

    empty = tmp_path / 'empty.csv'
    empty.write_text('', encoding='utf-8')
    assert review.main(['--log', str(empty), '--out-dir', str(out_dir)]) == 1
    err = capsys.readouterr().err
    assert '缺少必需列' in err and '无数据' in err

    partial = tmp_path / 'partial.csv'
    partial.write_text('日期,会话主题\n2026-12-01,缺调用列\n', encoding='utf-8')
    assert review.main(['--log', str(partial), '--out-dir', str(out_dir)]) == 1
    err = capsys.readouterr().err
    assert '缺少必需列' in err and '工具调用数' not in err
    assert not list(out_dir.glob('*.json'))


def test_all_four_attributions_classified(tmp_path, capsys):
    log = _write_csv(tmp_path / 'log.csv', (
        '2026-12-01,摸底A,摸底,60,30,是,重复摸底\n'
        '2026-12-01,重建B,分析,55,40,是,上下文重建\n'
        '2026-12-02,灌水C,收尾,50,20,是,回报灌水\n'
        '2026-12-02,重试D,首判,70,35,是,无效重试\n'
        '2026-12-03,正常E,查数,20,5,否,-\n'))
    report = _run(tmp_path, log)
    counted = report['attribution']['counts']
    assert all(counted[name] == 1 for name in review.ATTRIBUTIONS)
    assert report['attribution']['unclassified'] == []
    assert report['attribution']['hint'] == ''
    assert report['metrics']['overall']['avg_calls'] == 51.0
    assert report['metrics']['overall']['overrun_rate'] == 0.8
    capsys.readouterr()


def test_unclassified_overrun_hints_fix_baseline(tmp_path, capsys):
    log = _write_csv(tmp_path / 'log.csv', (
        '2026-12-01,摸底A,摸底,60,30,是,重复摸底\n'
        '2026-12-02,说不清F,杂项,80,45,是,其他原因\n'))
    report = _run(tmp_path, log)
    unclassified = report['attribution']['unclassified']
    assert len(unclassified) == 1
    assert unclassified[0]['topic'] == '说不清F'
    assert report['attribution']['hint'] == review.UNCLASSIFIED_HINT
    md = (tmp_path / 'work' / f'{review.REPORT_PREFIX}_2026-12-13.md').read_text(
        encoding='utf-8')
    assert review.UNCLASSIFIED_HINT in md
    capsys.readouterr()


def test_two_consecutive_declines_is_final(tmp_path, capsys):
    log = _write_csv(tmp_path / 'log.csv', (
        '2026-12-10,降一,实现,30,10,否,-\n'
        '2026-12-11,降二,实现,40,12,否,-\n'))
    previous = tmp_path / f'{review.REPORT_PREFIX}_2026-12-06.json'
    previous.write_text(json.dumps({
        'date': '2026-12-06',
        'metrics': {'overall': {'avg_calls': 60.0}},
        'comparison': {'decline_streak': 1},
    }, ensure_ascii=False), encoding='utf-8')
    report = _run(tmp_path, log, previous=previous)
    assert report['comparison']['verdict'] == '定稿'
    assert report['comparison']['decline_streak'] == 2
    assert report['comparison']['calls_change_pct'] < 0
    capsys.readouterr()


def test_rebound_rolls_back_last_rule_change(tmp_path, capsys):
    log = _write_csv(tmp_path / 'log.csv', (
        '2026-12-05,规则治理收口,规则治理,20,8,否,-\n'
        '2026-12-11,反弹一,实现,70,20,否,-\n'
        '2026-12-12,反弹二,实现,80,25,否,-\n'))
    previous = tmp_path / f'{review.REPORT_PREFIX}_2026-12-06.json'
    previous.write_text(json.dumps({
        'date': '2026-12-06',
        'metrics': {'overall': {'avg_calls': 40.0}},
        'comparison': {'decline_streak': 2},
    }, ensure_ascii=False), encoding='utf-8')
    report = _run(tmp_path, log, previous=previous)
    comparison = report['comparison']
    assert comparison['verdict'] == '回滚'
    assert comparison['decline_streak'] == 0
    assert comparison['rollback_target']['topic'] == '规则治理收口'
    assert '回滚上一处改动' in comparison['note']
    capsys.readouterr()


def test_window_judgment_isolated_from_history_overruns(tmp_path, capsys):
    """判定只用本轮窗口：历史超支行不得进入本轮超支数与连降判定。"""
    history = ''.join(
        f'2026-11-{day:02d},历史{day},分析,200,30,是,重复摸底\n' for day in range(1, 9))
    log = _write_csv(tmp_path / 'log.csv', history + (
        '2026-12-10,本轮一,实现,20,5,否,-\n'
        '2026-12-11,本轮二,实现,30,6,否,-\n'))
    previous = tmp_path / f'{review.REPORT_PREFIX}_2026-12-06.json'
    previous.write_text(json.dumps({
        'date': '2026-12-06',
        'metrics': {'overall': {'avg_calls': 200.0}},
        'windows': {'current': {'metrics': {'overall': {'avg_calls': 40.0}}}},
        'comparison': {'decline_streak': 0},
    }, ensure_ascii=False), encoding='utf-8')
    out_dir = tmp_path / 'work'
    assert review.main([
        '--log', str(log), '--out-dir', str(out_dir), '--date', '2026-12-13',
        '--window-orders', '2', '--previous', str(previous)]) == 0
    report = json.loads((out_dir / f'{review.REPORT_PREFIX}_2026-12-13.json')
                        .read_text(encoding='utf-8'))
    assert report['windows']['current']['rows'] == 2
    assert report['windows']['current']['metrics']['overall']['overrun_count'] == 0
    assert report['windows']['history']['metrics']['overall']['overrun_count'] == 8
    assert report['comparison']['verdict'] == '下降（未定稿）'
    assert report['comparison']['decline_streak'] == 1
    assert '最近 2 单' in report['windows']['current']['label']
    md = (out_dir / f'{review.REPORT_PREFIX}_2026-12-13.md').read_text(encoding='utf-8')
    assert '## 一、本轮窗口' in md and '## 三、全历史窗口' in md
    capsys.readouterr()
