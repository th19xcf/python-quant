"""两仓一致性对账：一致通过、落后告警、缺失告警。"""

from __future__ import annotations

import json
import types
from pathlib import Path

import pytest

import tools.daily_update as du
from tools import backup_consistency_check as bcc


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding='utf-8')


def test_compare_passes_when_identical(tmp_path: Path) -> None:
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    _write(src / 'tools' / 'a.py', 'print(1)\n')
    _write(dst / 'tools' / 'a.py', 'print(1)\n')

    report = bcc.compare(src, dst, ['tools/a.py'])

    assert report.ok
    assert report.checked == 1
    assert report.missing == [] and report.behind == []


def test_compare_reports_behind_file(tmp_path: Path) -> None:
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    _write(src / 'config' / 'b.json', '{"v": 2}\n')
    _write(dst / 'config' / 'b.json', '{"v": 1}\n')

    report = bcc.compare(src, dst, ['config/b.json'])

    assert not report.ok
    assert report.behind == ['config/b.json']
    assert report.missing == []


def test_compare_reports_missing_file(tmp_path: Path) -> None:
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    _write(src / 'tools' / 'new_tool.py', 'x = 1\n')
    dst.mkdir()

    report = bcc.compare(src, dst, ['tools/new_tool.py'])

    assert not report.ok
    assert report.missing == ['tools/new_tool.py']


def test_compare_backup_only_file_is_extra_not_failure(tmp_path: Path) -> None:
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    src.mkdir()
    _write(dst / 'docs' / 'old.md', 'only backup\n')

    report = bcc.compare(src, dst, ['docs/old.md'])

    assert report.ok
    assert report.extra == ['docs/old.md']


def test_is_excluded_covers_rule_exclusions() -> None:
    for rel in ('data/local_store/x.parquet', 'work/logs/x.json', '_locks/a.lock',
                '_backup/snapshots/a', '.env', '.trae/attachments/a.md',
                'docs/evidence/summary/summary.json', 'tools/__pycache__/a.pyc'):
        assert bcc.is_excluded(rel), rel
    for rel in ('tools/a.py', 'config/b.json', 'docs/c.md'):
        assert not bcc.is_excluded(rel), rel


def test_mirror_scope_detects_missing_and_behind(tmp_path: Path) -> None:
    """镜像范围走文件系统枚举：git 看不到的 data/、reports/ 也要能被对出来。

    2026-12-13 实测事故：对账报两仓一致，同一时刻 data/local_store/meta 有 6 个
    文件落后、reports 缺 2 个——都因这些路径 .gitignore 掉了，git 范围看不见。
    """
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    _write(src / 'data' / 'local_store' / 'meta' / 'a.json', '{"v": 2}\n')
    _write(dst / 'data' / 'local_store' / 'meta' / 'a.json', '{"v": 1}\n')
    _write(src / 'data' / 'local_store' / 'meta' / 'b.parquet', 'x\n')
    _write(src / 'reports' / 'r1' / 'report.json', 'new\n')
    _write(dst / 'reports' / 'r1' / 'report.json', 'old\n')

    rels = bcc.collect_mirror_scope(src, dst)
    assert set(rels) == {
        'data/local_store/meta/a.json', 'data/local_store/meta/b.parquet',
        'reports/r1/report.json',
    }

    report = bcc.compare(src, dst, rels)
    assert not report.ok
    assert report.missing == ['data/local_store/meta/b.parquet']
    assert report.behind == ['data/local_store/meta/a.json', 'reports/r1/report.json']


def test_mirror_scope_skips_bytecode_and_absent_subdir(tmp_path: Path) -> None:
    """镜像范围同样跳过 __pycache__/*.pyc；只有一侧存在的子目录不报错。"""
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    _write(src / 'data' / 'local_store' / '__pycache__' / 'a.pyc', 'x')
    _write(src / 'data' / 'local_store' / 'ok.parquet', 'x\n')
    dst.mkdir()

    assert bcc.collect_mirror_scope(src, dst) == ['data/local_store/ok.parquet']


def test_write_report_contains_mismatch_lists(tmp_path: Path) -> None:
    report = bcc.ConsistencyReport(checked=2, missing=['m.py'], behind=['b.py'])
    path = bcc.write_report(report, out_dir=tmp_path)

    payload = json.loads(path.read_text(encoding='utf-8'))
    assert payload['missing'] == ['m.py']
    assert payload['behind'] == ['b.py']
    assert payload['ok'] is False


def test_daily_step_reports_warning_on_mismatch(monkeypatch, tmp_path: Path) -> None:
    payload = {'behind_count': 1, 'missing_count': 0, 'extra_count': 0,
               'report_path': str(tmp_path / 'r.json')}

    def fake_run(*_args, **_kwargs):
        return types.SimpleNamespace(returncode=1, stdout=json.dumps(payload),
                                     stderr='')

    monkeypatch.setattr(du.subprocess, 'run', fake_run)
    ok, detail = du._step_backup_consistency(types.SimpleNamespace(root=tmp_path))

    assert not ok
    assert '落后 1' in detail
    outcome = du._StepOutcome('backup_consistency', '两仓一致性对账', False,
                              ok, detail, 0.1)
    assert outcome.status == 'warning'


def test_daily_step_passes_when_consistent(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setattr(du.subprocess, 'run', lambda *a, **k: types.SimpleNamespace(
        returncode=0, stdout='{}', stderr=''))

    ok, detail = du._step_backup_consistency(types.SimpleNamespace(root=tmp_path))

    assert ok
    assert '一致' in detail


@pytest.mark.parametrize('key', ['backup', 'gate', 'backup_consistency', 'dataset_health'])
def test_step_ordering_backs_up_after_health(key: str) -> None:
    """dataset_health 会重写 artifacts/**，备份与门禁必须排在它之后。"""
    keys = [item[0] for item in du.STEP_PLAN]
    assert keys.index('backup_consistency') < keys.index('dataset_health')
    assert keys.index('dataset_health') < keys.index('backup')
    assert keys.index('backup') < keys.index('gate')


def test_daily_step_uses_no_mirror_scope(monkeypatch, tmp_path: Path) -> None:
    """P1：日更对账步只查 git 范围（--no-mirror），避免同步前镜像假告警与 200s+ 耗时。"""
    seen: dict[str, object] = {}

    def fake_run(argv, *_args, **_kwargs):
        seen['argv'] = argv
        return types.SimpleNamespace(returncode=0, stdout='{}', stderr='')

    monkeypatch.setattr(du.subprocess, 'run', fake_run)
    du._step_backup_consistency(types.SimpleNamespace(root=tmp_path))

    argv = seen['argv']
    assert '--no-mirror' in argv
    assert '--json' in argv


def test_ops_backup_step_reconciles_after_mirror() -> None:
    """P1：全量对账挂在镜像同步之后，命令顺序为 mirror → sync → 对账。"""
    from tools import ops_daily_chain as oc

    step = oc._backup_step()
    cmds = [' '.join(c) for c in step.commands]
    assert len(cmds) == 3
    assert 'mirror_backup.py' in cmds[0]
    assert 'sync_work_backup.py' in cmds[1]
    assert 'backup_consistency_check.py' in cmds[2]
    assert '--json' in cmds[2]
    assert '--no-mirror' not in cmds[2]
