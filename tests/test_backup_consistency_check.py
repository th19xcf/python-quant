"""两仓一致性对账：一致通过、落后告警、缺失告警。"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import types
from datetime import datetime, timedelta
from pathlib import Path

import pytest

import tools.daily_update as du
from tools import backup_consistency_check as bcc


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding='utf-8')


def _mirror(src: Path, dst: Path, rel: str) -> None:
    """按 ``copy2`` 镜像（保留 mtime，与真实备份同步一致）。"""
    (dst / rel).parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(src / rel, dst / rel)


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


def test_archive_expected_only_is_not_counted_as_extra(tmp_path: Path) -> None:
    """``_archive/`` 原件按设计只落备份仓：归入预期独有，不进 extra、不判红灯。"""
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    src.mkdir()
    rel = '_archive/公告原件/2026/a.html'
    _write(dst / rel, '<html/>\n')

    report = bcc.verify(src, dst, [rel], expected_only={rel})

    assert report.extra == []
    assert report.expected_extra == [rel]
    assert report.ok and not report.blocking
    assert report.as_dict()['expected_extra_count'] == 1


def test_collect_expected_only_scope_enumerates_backup_archive(tmp_path: Path) -> None:
    """预期独有区只枚举备份侧 ``_archive/``，不牵连其它目录。"""
    dst = tmp_path / 'dst'
    _write(dst / '_archive' / 'a.html', 'x\n')
    _write(dst / '_archive' / 'sub' / 'b.pdf', 'x\n')
    _write(dst / 'docs' / 'c.md', 'x\n')

    assert bcc.collect_expected_only_scope(dst) == {'_archive/a.html', '_archive/sub/b.pdf'}


def test_main_reports_archive_expected_count(tmp_path: Path, monkeypatch,
                                             capsys) -> None:
    """检查模式报告里单列「_archive 预期独有 N 件」，extra 仍为 0。"""
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    src.mkdir()
    _write(dst / '_archive' / 'a.html', 'x\n')
    monkeypatch.setattr(bcc, 'collect_scope', lambda *_a, **_k: [])

    rc = bcc.main(['--src', str(src), '--dst', str(dst),
                   '--manifest', str(tmp_path / 'manifest.json'),
                   '--out-dir', str(tmp_path / 'logs')])

    out = capsys.readouterr().out
    assert rc == 0
    assert '只在备份侧 0' in out
    assert '_archive 预期独有 1 件' in out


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


def test_ops_backup_step_merges_mirror_and_verify() -> None:
    """P1：链尾备份改为「sync_work → 单次遍历补齐+校验」，不再 mirror 后再全量哈希一遍。"""
    from tools import ops_daily_chain as oc

    step = oc._backup_step()
    cmds = [' '.join(c) for c in step.commands]
    assert len(cmds) == 2
    assert 'sync_work_backup.py' in cmds[0]
    assert 'backup_consistency_check.py' in cmds[1]
    assert '--sync' in cmds[1]
    assert '--json' in cmds[1]
    assert '--no-mirror' not in cmds[1]
    assert 'mirror_backup.py' not in ' '.join(cmds)


def test_sync_and_verify_fills_missing_in_one_pass(tmp_path: Path) -> None:
    """一次遍历补齐：镜像范围内缺失即 copy2，范围外只报 missing、绝不写入。"""
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    _write(src / 'tools' / 'a.py', 'x = 1\n')
    _write(src / 'config' / 'c.json', '{}\n')
    dst.mkdir()

    report = bcc.sync_and_verify(src, dst, ['tools/a.py', 'config/c.json'])

    assert (dst / 'tools' / 'a.py').read_text(encoding='utf-8') == 'x = 1\n'
    assert report.checked == 2
    assert report.missing == ['config/c.json']
    assert report.behind == []
    assert not report.ok


def test_sync_and_verify_rewrites_behind_and_keeps_outside_readonly(tmp_path: Path) -> None:
    """镜像范围内落后即补写并复算；范围外落后仍按 behind 报错、备份侧不被改写。"""
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    _write(src / 'reports' / 'r.md', 'new\n')
    _write(dst / 'reports' / 'r.md', 'old\n')
    _write(src / 'config' / 'c.json', '{"v": 2}\n')
    _write(dst / 'config' / 'c.json', '{"v": 1}\n')

    report = bcc.sync_and_verify(src, dst, ['reports/r.md', 'config/c.json'])

    assert (dst / 'reports' / 'r.md').read_text(encoding='utf-8') == 'new\n'
    assert (dst / 'config' / 'c.json').read_text(encoding='utf-8') == '{"v": 1}\n'
    assert report.behind == ['config/c.json']
    assert not report.ok


def test_manifest_skips_hash_when_size_and_mtime_match(tmp_path: Path, monkeypatch) -> None:
    """① 两侧 size 与 mtime 都与基线一致 → 第二次一次 sha256 都不算（复用）。"""
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    rel = 'tools/a.py'
    _write(src / rel, 'print(1)\n')
    _mirror(src, dst, rel)
    manifest_path = tmp_path / 'manifest.json'

    first = bcc.verify(src, dst, [rel], manifest=bcc.VerifyManifest(manifest_path))
    assert (first.recomputed, first.reused) == (1, 0)
    assert first.cache_state == 'missing'

    calls: list[Path] = []
    real = bcc.sha256
    monkeypatch.setattr(bcc, 'sha256', lambda path: calls.append(path) or real(path))
    second = bcc.verify(src, dst, [rel], manifest=bcc.VerifyManifest(manifest_path))

    assert (second.recomputed, second.reused) == (0, 1)
    assert second.ok and calls == []
    assert second.cache_state == 'loaded'
    assert second.bytes_reused == (src / rel).stat().st_size


def test_mtime_change_triggers_recompute(tmp_path: Path) -> None:
    """② 只有 mtime 变（内容未变）也必须重算，不能拿基线里的 sha256 顶替。"""
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    rel = 'config/b.json'
    _write(src / rel, '{"v": 1}\n')
    _mirror(src, dst, rel)
    manifest_path = tmp_path / 'manifest.json'
    assert bcc.verify(src, dst, [rel], manifest=bcc.VerifyManifest(manifest_path)).recomputed == 1

    before = (src / rel).stat()
    os.utime(src / rel, ns=(before.st_atime_ns, before.st_mtime_ns + 5_000_000_000))
    report = bcc.verify(src, dst, [rel], manifest=bcc.VerifyManifest(manifest_path))

    assert report.recomputed == 1 and report.reused == 0
    assert report.ok


def test_missing_manifest_falls_back_to_full_hash(tmp_path: Path) -> None:
    """③ 基线缺失 → 全部重算，并在输出里写明 cache_state=missing。"""
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    rels = ['tools/a.py', 'config/b.json']
    for rel in rels:
        _write(src / rel, f'{rel}\n')
        _mirror(src, dst, rel)
    manifest_path = tmp_path / 'absent.json'

    report = bcc.verify(src, dst, rels, manifest=bcc.VerifyManifest(manifest_path))

    assert report.recomputed == 2 and report.reused == 0
    assert report.cache_state == 'missing'
    assert '基线缺失' in report.cache_note
    assert manifest_path.is_file()          # 跑完即落基线，下一轮可复用


def test_root_mismatch_discards_manifest_entries(tmp_path: Path) -> None:
    """④ 两仓根与基线记录不一致（换机 / 换备份盘）→ 整份作废并全量重算。"""
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    rel = 'tools/a.py'
    _write(src / rel, 'x = 1\n')
    _mirror(src, dst, rel)
    manifest_path = tmp_path / 'manifest.json'
    bcc.verify(src, dst, [rel], manifest=bcc.VerifyManifest(manifest_path))

    other = tmp_path / 'other_dst'
    _mirror(src, other, rel)
    report = bcc.verify(src, other, [rel], manifest=bcc.VerifyManifest(manifest_path))

    assert report.recomputed == 1 and report.reused == 0
    assert report.cache_state == 'root_mismatch'
    assert '不一致' in report.cache_note


def test_coarse_mtime_entry_is_recomputed(tmp_path: Path) -> None:
    """⑤ mtime 只有整秒精度（zip / 网络盘拷贝）的条目不复用，单条重算并计入 coarse。"""
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    rel = 'reports/r.txt'
    _write(src / rel, 'aaaa\n')
    _mirror(src, dst, rel)
    stamp = (src / rel).stat()
    whole = (stamp.st_mtime_ns // 1_000_000_000) * 1_000_000_000
    os.utime(src / rel, ns=(stamp.st_atime_ns, whole))
    os.utime(dst / rel, ns=(stamp.st_atime_ns, whole))
    manifest_path = tmp_path / 'manifest.json'

    first = bcc.verify(src, dst, [rel], manifest=bcc.VerifyManifest(manifest_path))
    assert first.recomputed == 1

    second = bcc.verify(src, dst, [rel], manifest=bcc.VerifyManifest(manifest_path))
    assert (second.recomputed, second.reused, second.coarse) == (1, 0, 1)


def test_incremental_matches_full_at_same_moment(tmp_path: Path, monkeypatch) -> None:
    """⑥ 同一时刻跑增量与全量：三个数与 checked 完全一致（增量不牺牲正确性）。"""
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    _write(src / 'tools' / 'ok.py', 'x = 1\n')
    _mirror(src, dst, 'tools/ok.py')
    _write(src / 'config' / 'behind.json', '{"v": 2}\n')
    _write(dst / 'config' / 'behind.json', '{"v": 1}\n')
    _write(src / 'docs' / 'new.md', 'new\n')
    _write(dst / 'docs' / 'old.md', 'only backup\n')
    rels = ['tools/ok.py', 'config/behind.json', 'docs/new.md', 'docs/old.md']
    manifest_path = tmp_path / 'manifest.json'
    inc_manifest = bcc.VerifyManifest(manifest_path)
    bcc.verify(src, dst, rels, manifest=inc_manifest)          # 先建基线

    calls = {'n': 0}
    real = bcc.sha256

    def counting(path):
        calls['n'] += 1
        return real(path)

    monkeypatch.setattr(bcc, 'sha256', counting)
    incremental = bcc.verify(src, dst, rels, manifest=bcc.VerifyManifest(manifest_path))
    incremental_calls = calls['n']
    calls['n'] = 0
    full = bcc.verify(src, dst, rels, manifest=bcc.VerifyManifest(manifest_path), full=True)
    full_calls = calls['n']

    assert incremental.reused == 1 and incremental.recomputed == 2
    assert incremental_calls < full_calls                   # 增量确实少算哈希
    for field in ('checked', 'missing', 'behind', 'extra'):
        assert getattr(incremental, field) == getattr(full, field), field
    assert full.recomputed == 3 and full.reused == 0
    assert full.cache_state == 'full'


def test_full_flag_hashes_everything(tmp_path: Path, monkeypatch, capsys) -> None:
    """⑦ ``--full``（旧名 ``--full-hash``）强制全量：基线命中也不跳过。"""
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    rel = 'tools/a.py'
    _write(src / rel, 'print(1)\n')
    _mirror(src, dst, rel)
    monkeypatch.setattr(bcc, 'collect_scope', lambda *_a, **_k: [rel])
    argv = ['--src', str(src), '--dst', str(dst), '--manifest', str(tmp_path / 'm.json'),
            '--json', '--no-mirror']

    assert bcc.main(argv) == 0
    capsys.readouterr()
    for flag in ('--full', '--full-hash'):
        assert bcc.main(argv + [flag]) == 0
        payload = json.loads(capsys.readouterr().out)
        assert payload['recomputed'] == 1 and payload['reused'] == 0
        assert payload['cache_state'] == 'full'


def test_parallel_jobs_match_serial_result(tmp_path: Path) -> None:
    """差异件并发只改变耗时：并发与串行的清单、计数、补齐结果完全一致。"""
    src = tmp_path / 'src'
    for index in range(6):
        _write(src / 'data' / 'local_store' / 'quotes' / f's{index}.parquet', f'new{index}\n')
    _write(src / 'config' / 'git.json', '{"v": 2}\n')
    reports = {}
    for workers in (1, 4):
        dst = tmp_path / f'dst{workers}'
        for index in range(3):
            _write(dst / 'data' / 'local_store' / 'quotes' / f's{index}.parquet', 'old\n')
        _write(dst / 'config' / 'git.json', '{"v": 1}\n')
        rels = sorted([f'data/local_store/quotes/s{i}.parquet' for i in range(6)]
                      + ['config/git.json'])
        reports[workers] = bcc.sync_and_verify(src, dst, rels, workers=workers)
        for index in range(6):
            rel = f'data/local_store/quotes/s{index}.parquet'
            assert (dst / rel).read_text(encoding='utf-8') == (src / rel).read_text(encoding='utf-8')
    serial, parallel = reports[1], reports[4]
    for field in ('checked', 'copied', 'missing', 'behind', 'extra', 'hashed'):
        assert getattr(serial, field) == getattr(parallel, field), field
    assert serial.behind == parallel.behind == ['config/git.json']
    assert serial.copied == parallel.copied == 6


def test_periodic_full_due_after_interval() -> None:
    """周期闸门：无戳记 / 超期 / 戳记不可解析都要求全量，未满期与关闭档不要求。"""
    assert bcc.VerifyManifest(None).full_due(interval_days=7) is False   # 无基线不参与

    manifest = bcc.VerifyManifest(Path('unused-manifest.json'))          # 文件不存在
    assert manifest.full_due(interval_days=7) is True                    # 从未全量过
    now = datetime(2026, 12, 29, 12, 0, 0)
    manifest.last_full_at = (now - timedelta(days=10)).isoformat(timespec='seconds')
    assert manifest.full_due(interval_days=7, now=now) is True
    manifest.last_full_at = (now - timedelta(days=1)).isoformat(timespec='seconds')
    assert manifest.full_due(interval_days=7, now=now) is False
    assert manifest.full_due(interval_days=0, now=now) is False          # 0 关闭周期闸门
    manifest.last_full_at = 'not-a-date'
    assert manifest.full_due(interval_days=7, now=now) is True


def test_main_periodic_full_promotes_and_stamps(tmp_path: Path, monkeypatch, capsys) -> None:
    """镜像范围运行超期 → 自动全量（cache_state=periodic_full）并回写新戳记。"""
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    rel = 'data/local_store/meta/a.parquet'
    _write(src / rel, 'new\n')
    _mirror(src, dst, rel)
    monkeypatch.setattr(bcc, 'collect_scope', lambda *_a, **_k: [])
    monkeypatch.setenv('QUANT_BACKUP_LOCK_PATH', str(tmp_path / 'backup.lock'))
    manifest_path = tmp_path / 'manifest.json'
    payload = {'version': bcc.MANIFEST_VERSION,
               'roots': {'src': str(src.resolve()), 'dst': str(dst.resolve())},
               'last_full_at': (datetime.now() - timedelta(days=30)).isoformat(timespec='seconds'),
               'entries': {}}
    manifest_path.write_text(json.dumps(payload), encoding='utf-8')

    assert bcc.main(_main_argv(src, dst, tmp_path) + ['--json']) == 0
    out = json.loads(capsys.readouterr().out)
    assert out['cache_state'] == 'periodic_full' and out['recomputed'] == 1
    stamp = json.loads(manifest_path.read_text(encoding='utf-8'))['last_full_at']
    assert (datetime.now() - datetime.fromisoformat(stamp)) < timedelta(minutes=5)

    assert bcc.main(_main_argv(src, dst, tmp_path) + ['--json']) == 0
    out = json.loads(capsys.readouterr().out)
    assert out['cache_state'] == 'loaded' and out['recomputed'] == 0   # 戳记已刷新，回到增量


def test_main_no_mirror_does_not_stamp_periodic_full(tmp_path: Path, monkeypatch, capsys) -> None:
    """``--no-mirror``（日更 git 范围步）不参与周期闸门、也不回写戳记。"""
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    rel = 'tools/a.py'
    _write(src / rel, 'print(1)\n')
    _mirror(src, dst, rel)
    monkeypatch.setattr(bcc, 'collect_scope', lambda *_a, **_k: [rel])
    manifest_path = tmp_path / 'manifest.json'
    argv = ['--src', str(src), '--dst', str(dst), '--manifest', str(manifest_path),
            '--out-dir', str(tmp_path / 'logs'), '--json', '--no-mirror']

    assert bcc.main(argv) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload['cache_state'] == 'missing'
    assert json.loads(manifest_path.read_text(encoding='utf-8'))['last_full_at'] is None


def _main_argv(src: Path, dst: Path, tmp_path: Path) -> list[str]:
    """``main`` 的最小参数组合；锁文件隔离到 tmp，避免撞真实 ``_locks/backup.lock``。"""
    return ['--src', str(src), '--dst', str(dst),
            '--manifest', str(tmp_path / 'manifest.json'),
            '--out-dir', str(tmp_path / 'logs'), '--sync']


def test_main_syncs_mirror_lag_and_returns_zero(tmp_path: Path, monkeypatch, capsys) -> None:
    """① 纯磁盘镜像落后：``--sync`` 当场补齐并返回 0（不再红灯）。"""
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    rel = 'data/local_store/meta/a.parquet'
    _write(src / rel, 'new\n')
    _write(dst / rel, 'old\n')
    monkeypatch.setattr(bcc, 'collect_scope', lambda *_a, **_k: [])
    monkeypatch.setenv('QUANT_BACKUP_LOCK_PATH', str(tmp_path / 'backup.lock'))

    rc = bcc.main([*_main_argv(src, dst, tmp_path), '--json'])

    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload['copied'] == 1
    assert payload['blocking'] is False
    assert (dst / rel).read_text(encoding='utf-8') == 'new\n'


def test_main_reports_nonzero_with_list_when_sync_cannot_fix(tmp_path: Path,
                                                             monkeypatch, capsys) -> None:
    """② 补齐后仍不一致：返回非零并逐条打印文件清单（不只报一句）。"""
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    rel = 'data/local_store/meta/a.parquet'
    _write(src / rel, 'new\n')
    _write(dst / rel, 'old\n')
    monkeypatch.setattr(bcc, 'collect_scope', lambda *_a, **_k: ['config/c.json'])
    monkeypatch.setenv('QUANT_BACKUP_LOCK_PATH', str(tmp_path / 'backup.lock'))
    real = bcc.sha256
    # 模拟「copy2 成功但复算仍不等」：备份侧该文件无论内容都返回固定摘要。
    monkeypatch.setattr(bcc, 'sha256',
                        lambda path: 'deadbeef' if Path(path) == dst / rel else real(path))

    rc = bcc.main(_main_argv(src, dst, tmp_path))

    out = capsys.readouterr().out
    assert rc == 1
    assert f'BEHIND  {rel}' in out
    assert '补齐后仍不一致 1' in out


def test_main_git_scope_missing_is_red_without_auto_fix(tmp_path: Path,
                                                        monkeypatch, capsys) -> None:
    """③ git 跟踪文件缺失（镜像范围外）：直接非零，不尝试自动补齐。"""
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    _write(src / 'config' / 'c.json', '{}\n')
    dst.mkdir()
    monkeypatch.setattr(bcc, 'collect_scope', lambda *_a, **_k: ['config/c.json'])
    monkeypatch.setenv('QUANT_BACKUP_LOCK_PATH', str(tmp_path / 'backup.lock'))

    rc = bcc.main([*_main_argv(src, dst, tmp_path), '--no-mirror'])

    out = capsys.readouterr().out
    assert rc == 1
    assert 'MISSING config/c.json' in out
    assert not (dst / 'config' / 'c.json').exists()


def test_main_git_scope_extra_is_red(tmp_path: Path, monkeypatch, capsys) -> None:
    """git 跟踪范围的「只在备份侧」也判红灯（只登记、不删除）。"""
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    src.mkdir()
    _write(dst / 'docs' / 'old.md', 'only backup\n')
    monkeypatch.setattr(bcc, 'collect_scope', lambda *_a, **_k: ['docs/old.md'])
    monkeypatch.setenv('QUANT_BACKUP_LOCK_PATH', str(tmp_path / 'backup.lock'))

    rc = bcc.main([*_main_argv(src, dst, tmp_path), '--no-mirror'])

    out = capsys.readouterr().out
    assert rc == 1
    assert 'EXTRA   docs/old.md' in out
    assert (dst / 'docs' / 'old.md').is_file()


def test_finalize_consistency_syncs_mirror_in_process(tmp_path: Path, monkeypatch) -> None:
    """finalize 收尾对账在同一把锁内补齐镜像，不再另起子进程取第二把 backup.lock。"""
    from tools import finalize_commit as fc

    src, dst = tmp_path / 'src', tmp_path / 'dst'
    rel = 'data/local_store/meta/b.json'
    _write(src / rel, '{"v": 2}\n')
    _write(dst / rel, '{"v": 1}\n')
    monkeypatch.setattr(bcc, 'collect_scope', lambda *_a, **_k: [])
    monkeypatch.setattr(bcc, 'DEFAULT_MANIFEST', tmp_path / 'manifest.json')

    payload = fc.run_consistency_check(dst, src_root=src, require_clean_git=False)

    assert isinstance(payload, dict), payload
    assert payload['copied'] == 1
    assert payload['exit_code'] == 0
    assert 'git_clean' not in payload
    assert (dst / rel).read_text(encoding='utf-8') == '{"v": 2}\n'


# ----------------------------------------------------------------------
# --require-clean-git：备份仓 git 侧两项（工作区干净 / HEAD 与 origin/main 一致）
# ----------------------------------------------------------------------
def _git_cmd(cwd: Path, *args: str) -> str:
    """临时仓里跑 git（测试专用；不碰真备份仓、不 reset/clean）。"""
    proc = subprocess.run(['git', '-C', str(cwd), *args], capture_output=True, text=True,
                          encoding='utf-8', errors='replace', check=False)
    assert proc.returncode == 0, f'git {args} 失败：{proc.stderr}'
    return proc.stdout


def _synced_repo(tmp_path: Path) -> Path:
    """建一个「有 origin 且已推送一致」的临时备份仓，返回其路径。"""
    origin = tmp_path / 'origin.git'
    _git_cmd(tmp_path, 'init', '--bare', '-q', str(origin))
    repo = tmp_path / 'dst'
    repo.mkdir()
    _git_cmd(repo, 'init', '-q', '-b', 'main')
    _git_cmd(repo, 'config', 'user.email', 'test@example.com')
    _git_cmd(repo, 'config', 'user.name', 'test')
    _write(repo / 'tools' / 'a.py', 'print(1)\n')
    _git_cmd(repo, 'add', 'tools/a.py')
    _git_cmd(repo, 'commit', '-q', '-m', 'init')
    _git_cmd(repo, 'remote', 'add', 'origin', str(origin))
    _git_cmd(repo, 'push', '-q', '-u', 'origin', 'main')
    return repo


def _git_check_argv(src: Path, dst: Path, tmp_path: Path, *extra: str) -> list[str]:
    """git 侧判据的最小参数：只查 git 范围、锁与基线隔离到 tmp。"""
    return ['--src', str(src), '--dst', str(dst),
            '--manifest', str(tmp_path / 'manifest.json'),
            '--out-dir', str(tmp_path / 'logs'), '--no-mirror', *extra]


def test_require_clean_git_flags_dirty_backup_worktree(tmp_path: Path, monkeypatch,
                                                        capsys) -> None:
    """① 备份仓留未提交 ``M`` / ``??``：带开关返回 1，文案指明「工作区不干净」。"""
    src = tmp_path / 'src'
    repo = _synced_repo(tmp_path)
    _write(repo / 'tools' / 'a.py', 'print(2)\n')     # 已跟踪文件改动未提交
    _write(repo / 'tools' / 'b.py', 'x = 1\n')        # 未跟踪
    monkeypatch.setattr(bcc, 'collect_scope', lambda *_a, **_k: [])
    monkeypatch.setenv('QUANT_BACKUP_LOCK_PATH', str(tmp_path / 'backup.lock'))

    rc = bcc.main(_git_check_argv(src, repo, tmp_path, '--require-clean-git'))

    out = capsys.readouterr().out
    assert rc == 1
    assert '工作区不干净' in out
    assert 'M tools/a.py' in out and '?? tools/b.py' in out


def test_require_clean_git_flags_unpushed_commit(tmp_path: Path, monkeypatch, capsys) -> None:
    """② 备份仓有未推送提交：带开关返回 1，文案指明「未推送」。"""
    src = tmp_path / 'src'
    repo = _synced_repo(tmp_path)
    _write(repo / 'tools' / 'a.py', 'print(3)\n')
    _git_cmd(repo, 'commit', '-q', '-am', 'local only')  # 只提交不推送
    monkeypatch.setattr(bcc, 'collect_scope', lambda *_a, **_k: [])
    monkeypatch.setenv('QUANT_BACKUP_LOCK_PATH', str(tmp_path / 'backup.lock'))

    rc = bcc.main(_git_check_argv(src, repo, tmp_path, '--require-clean-git', '--json'))

    payload = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert rc == 1
    assert payload['git_ahead'] == 1 and payload['git_behind'] == 0
    assert '未推送' in payload['git_summary']


def test_require_clean_git_flags_remote_ahead(tmp_path: Path, monkeypatch, capsys) -> None:
    """③ HEAD 落后 origin/main（远端有新提交未拉取）：带开关返回 1，文案指明「未推送」。"""
    src = tmp_path / 'src'
    repo = _synced_repo(tmp_path)
    other = tmp_path / 'other'
    _git_cmd(tmp_path, 'clone', '-q', '-b', 'main', str(tmp_path / 'origin.git'), str(other))
    _git_cmd(other, 'config', 'user.email', 'test@example.com')
    _git_cmd(other, 'config', 'user.name', 'test')
    _write(other / 'tools' / 'a.py', 'print(4)\n')
    _git_cmd(other, 'commit', '-q', '-am', 'remote advance')
    _git_cmd(other, 'push', '-q', 'origin', 'main')
    _git_cmd(repo, 'fetch', '-q', 'origin')
    monkeypatch.setattr(bcc, 'collect_scope', lambda *_a, **_k: [])
    monkeypatch.setenv('QUANT_BACKUP_LOCK_PATH', str(tmp_path / 'backup.lock'))

    rc = bcc.main(_git_check_argv(src, repo, tmp_path, '--require-clean-git'))

    out = capsys.readouterr().out
    assert rc == 1
    assert '未推送' in out and '落后 1' in out


def test_require_clean_git_default_off_keeps_old_behavior(tmp_path: Path, monkeypatch,
                                                          capsys) -> None:
    """④ 不传开关：同一脏备份仓仍返回 0，JSON 不多出 git 键（默认行为逐位不变）。"""
    src = tmp_path / 'src'
    repo = _synced_repo(tmp_path)
    _write(repo / 'tools' / 'a.py', 'print(2)\n')
    monkeypatch.setattr(bcc, 'collect_scope', lambda *_a, **_k: [])
    monkeypatch.setenv('QUANT_BACKUP_LOCK_PATH', str(tmp_path / 'backup.lock'))

    rc = bcc.main(_git_check_argv(src, repo, tmp_path, '--json'))

    out = capsys.readouterr().out
    payload = json.loads(out.strip().splitlines()[-1])
    assert rc == 0
    assert payload['blocking'] is False
    assert 'git_clean' not in payload and 'git_summary' not in payload
    assert '备份仓 git' not in out


def test_require_clean_git_passes_when_clean_and_pushed(tmp_path: Path, monkeypatch,
                                                        capsys) -> None:
    """⑤ 干净且已推送：带开关返回 0，文案说明「工作区干净」。"""
    src = tmp_path / 'src'
    repo = _synced_repo(tmp_path)
    monkeypatch.setattr(bcc, 'collect_scope', lambda *_a, **_k: [])
    monkeypatch.setenv('QUANT_BACKUP_LOCK_PATH', str(tmp_path / 'backup.lock'))

    rc = bcc.main(_git_check_argv(src, repo, tmp_path, '--require-clean-git'))

    out = capsys.readouterr().out
    assert rc == 0
    assert '工作区干净' in out


def _main_repo_ahead(tmp_path: Path) -> Path:
    """主仓已提交 ``tools/a.py`` 新版本（对应备份仓 HEAD 仍是旧 blob）。"""
    src = tmp_path / 'src'
    src.mkdir()
    _git_cmd(src, 'init', '-q', '-b', 'main')
    _git_cmd(src, 'config', 'user.email', 'test@example.com')
    _git_cmd(src, 'config', 'user.name', 'test')
    _write(src / 'tools' / 'a.py', 'print(2)\n')
    _git_cmd(src, 'add', 'tools/a.py')
    _git_cmd(src, 'commit', '-q', '-m', 'main advance')
    return src


def test_require_clean_git_flags_commit_not_mirrored(tmp_path: Path, monkeypatch,
                                                     capsys) -> None:
    """⑥ 主仓已提交、备份仓 HEAD 仍是旧版本：内容三数可全绿，git 层必须报红。"""
    repo = _synced_repo(tmp_path)
    src = _main_repo_ahead(tmp_path)
    _write(repo / 'tools' / 'a.py', 'print(2)\n')  # 并发同步已写盘，内容与主仓一致
    monkeypatch.setattr(bcc, 'collect_scope', lambda *_a, **_k: [])
    monkeypatch.setenv('QUANT_BACKUP_LOCK_PATH', str(tmp_path / 'backup.lock'))

    rc = bcc.main(_git_check_argv(src, repo, tmp_path, '--require-clean-git', '--json'))

    payload = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert rc == 1
    assert payload['missing_count'] == 0 and payload['behind_count'] == 0
    assert payload['git_clean'] is False
    assert payload['git_head_gap'] == ['tools/a.py']
    assert '未镜像进备份仓提交' in payload['git_summary']


def test_git_state_separates_inflight_from_uncommitted(tmp_path: Path) -> None:
    """主仓同样未提交的在途改动单列 ``inflight``，不再与「已提交未入库」混判。"""
    repo = _synced_repo(tmp_path)
    src = _main_repo_ahead(tmp_path)
    _write(src / 'tools' / 'a.py', 'print(3)\n')  # 主仓在途
    _write(repo / 'tools' / 'a.py', 'print(2)\n')

    state = bcc.git_state(repo, source_root=src, paths=['tools/a.py'])

    assert state.dirty == []
    assert state.inflight == [' M tools/a.py']
    assert state.head_gap == ['tools/a.py']
    assert state.clean is False


def test_finalize_consistency_flags_commit_not_mirrored(tmp_path: Path, monkeypatch) -> None:
    """收尾链（``run_consistency_check``）把「已提交未镜像」纳入 blocking。"""
    from tools import finalize_commit as fc

    repo = _synced_repo(tmp_path)
    src = _main_repo_ahead(tmp_path)
    _write(repo / 'tools' / 'a.py', 'print(2)\n')
    monkeypatch.setattr(bcc, 'DEFAULT_MANIFEST', tmp_path / 'manifest.json')

    payload = fc.run_consistency_check(repo, src_root=src, source_paths=['tools/a.py'])

    assert isinstance(payload, dict), payload
    assert payload['exit_code'] == 1
    assert payload['git_head_gap'] == ['tools/a.py']

