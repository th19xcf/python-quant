"""两仓一致性对账：一致通过、落后告警、缺失告警。"""

from __future__ import annotations

import json
import os
import shutil
import types
from datetime import date, timedelta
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


def _day_with_shard(shard: int, *, match: bool) -> date:
    """找一个天序分片等于（或不等于）``shard`` 的日期。"""
    base = date(2026, 1, 1)
    for offset in range(2 * bcc.SHARD_COUNT):
        candidate = base + timedelta(days=offset)
        if (candidate.toordinal() % bcc.SHARD_COUNT == shard) is match:
            return candidate
    raise AssertionError(f'找不到 match={match} 的日期')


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
    """① size 与 mtime 两侧都与记录一致 → 跳过哈希（一次 sha256 都不算）。"""
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    rel = 'tools/a.py'
    _write(src / rel, 'print(1)\n')
    _mirror(src, dst, rel)
    manifest_path = tmp_path / 'manifest.json'
    day = _day_with_shard(bcc.shard_index(rel), match=False)

    first = bcc.verify(src, dst, [rel], manifest=bcc.VerifyManifest(manifest_path), day=day)
    assert (first.hashed, first.skipped) == (1, 0)

    calls: list[Path] = []
    real = bcc.sha256
    monkeypatch.setattr(bcc, 'sha256', lambda path: calls.append(path) or real(path))
    second = bcc.verify(src, dst, [rel], manifest=bcc.VerifyManifest(manifest_path), day=day)

    assert (second.hashed, second.skipped) == (0, 1)
    assert second.ok and calls == []


def test_preserved_mtime_rewrite_detected_on_shard_day(tmp_path: Path) -> None:
    """② 同尺寸且 mtime 被保留的静默改写：当日看不出，滚动分片命中日必须发现。"""
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    rel = 'reports/silent.txt'
    _write(src / rel, 'aaaa\n')
    _mirror(src, dst, rel)
    manifest_path = tmp_path / 'manifest.json'
    shard = bcc.shard_index(rel)
    off_day = _day_with_shard(shard, match=False)

    assert bcc.verify(src, dst, [rel], manifest=bcc.VerifyManifest(manifest_path),
                      day=off_day).ok
    target = dst / rel
    stat = target.stat()
    target.write_text('bbbb\n', encoding='utf-8')          # 同尺寸改写
    os.utime(target, ns=(stat.st_atime_ns, stat.st_mtime_ns))  # 篡改后保留 mtime

    miss = bcc.verify(src, dst, [rel], manifest=bcc.VerifyManifest(manifest_path),
                      day=off_day)
    assert miss.ok and miss.skipped == 1

    hit = bcc.verify(src, dst, [rel], manifest=bcc.VerifyManifest(manifest_path),
                     day=_day_with_shard(shard, match=True))
    assert hit.behind == [rel] and hit.hashed == 1 and hit.shard_checked == 1


def test_coverage_shortfall_degrades_to_full_hash(tmp_path: Path, monkeypatch) -> None:
    """③ 当日实算数低于覆盖率下限 → 自动降级全量，并写明原因。"""
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    rels = [f'docs/f{index}.md' for index in range(bcc.SHARD_COUNT)]
    for rel in rels:
        _write(src / rel, f'{rel}\n')
        _mirror(src, dst, rel)
    manifest_path = tmp_path / 'manifest.json'
    assert bcc.verify(src, dst, rels, manifest=bcc.VerifyManifest(manifest_path),
                      force_full=True).hashed == len(rels)

    # 模拟「分片划分失准」：全部文件落在分片 3，而当天分片是 4 → 一个都不在分片内。
    monkeypatch.setattr(bcc, 'shard_index', lambda *_a, **_k: 3)
    day = _day_with_shard(4, match=True)

    report = bcc.verify(src, dst, rels, manifest=bcc.VerifyManifest(manifest_path), day=day)

    assert report.degraded is True
    assert report.hashed == len(rels) and report.shard_total == 0
    assert '覆盖率下限' in report.degrade_reason


def test_full_hash_flag_hashes_everything(tmp_path: Path, monkeypatch, capsys) -> None:
    """④ ``--full-hash`` 强制全量：清单命中也不跳过，行为同旧版。"""
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    rel = 'tools/a.py'
    _write(src / rel, 'print(1)\n')
    _mirror(src, dst, rel)
    monkeypatch.setattr(bcc, 'collect_scope', lambda *_a, **_k: [rel])
    argv = ['--src', str(src), '--dst', str(dst), '--manifest', str(tmp_path / 'm.json'),
            '--json', '--no-mirror']

    assert bcc.main(argv) == 0
    capsys.readouterr()
    assert bcc.main(argv + ['--full-hash']) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload['hashed'] == 1 and payload['skipped'] == 0
    assert payload['degraded'] is False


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

    payload = fc.run_consistency_check(dst, src_root=src)

    assert isinstance(payload, dict), payload
    assert payload['copied'] == 1
    assert payload['exit_code'] == 0
    assert (dst / rel).read_text(encoding='utf-8') == '{"v": 2}\n'
