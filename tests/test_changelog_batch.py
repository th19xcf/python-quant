"""`src/data/changelog.py` 批量落盘的边界与并发契约测试。

覆盖：不足一批不落盘、满批自动落盘、退出（正常/异常）强制落盘、进程内顺序、
尾部完整性校验、线程安全、批内去重、以及一批只 fsync 一次。
"""

from __future__ import annotations

import csv
import threading
from pathlib import Path

import pytest

from src.data import changelog
from src.data.changelog import (
    FIELDS,
    append_event,
    batched_changelog,
    flush_changelog,
    read_events,
)


def _rows(path: Path) -> list[dict[str, str]]:
    with open(path, encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def _append(csv_file: Path, path: str, *, sha: str = "a" * 64,
            dedupe: float | None = 0) -> dict[str, str]:
    return append_event(
        action="update",
        path=path,
        task="batch_test",
        reason="批量落盘用例",
        sha256=sha,
        size_bytes=1,
        csv_file=csv_file,
        dedupe_window_seconds=dedupe,
    )


def test_below_batch_size_stays_in_buffer_until_flush(tmp_path):
    csv_file = tmp_path / "data_changelog.csv"
    with batched_changelog(max_lines=10, max_seconds=3600):
        for i in range(3):
            _append(csv_file, f"reports/p{i}.parquet")
        # 未满一批：文件里只有表头，3 条都还在内存缓冲
        assert _rows(csv_file) == []
    # 上下文退出强制刷盘
    assert [r["path"] for r in _rows(csv_file)] == [
        "reports/p0.parquet", "reports/p1.parquet", "reports/p2.parquet"]


def test_full_batch_flushes_without_exit(tmp_path):
    csv_file = tmp_path / "data_changelog.csv"
    with batched_changelog(max_lines=3, max_seconds=3600):
        for i in range(3):
            _append(csv_file, f"reports/p{i}.parquet")
        # 满批即落盘，不依赖上下文退出
        assert [r["path"] for r in _rows(csv_file)] == [
            "reports/p0.parquet", "reports/p1.parquet", "reports/p2.parquet"]


def test_exit_flushes_on_exception(tmp_path):
    csv_file = tmp_path / "data_changelog.csv"
    with pytest.raises(RuntimeError, match="boom"):
        with batched_changelog(max_lines=100, max_seconds=3600):
            _append(csv_file, "reports/x.parquet")
            assert _rows(csv_file) == []
            raise RuntimeError("boom")
    assert [r["path"] for r in _rows(csv_file)] == ["reports/x.parquet"]


def test_order_preserved_across_multiple_batches(tmp_path):
    csv_file = tmp_path / "data_changelog.csv"
    total = 250
    with batched_changelog(max_lines=200, max_seconds=3600):
        for i in range(total):
            _append(csv_file, f"reports/p{i:04d}.parquet", sha=f"{i:064x}")
    events = read_events(csv_file)
    assert [e["path"] for e in events] == [
        f"reports/p{i:04d}.parquet" for i in range(total)]


def test_truncated_tail_rejected_before_buffering(tmp_path):
    csv_file = tmp_path / "c.csv"
    csv_file.write_bytes(
        (",".join(FIELDS) + "\n").encode()
        + b"r1,2026-11-12T00:00:00,t,create,reports/a,1,")
    before = csv_file.read_bytes()
    with pytest.raises(ValueError, match="末行未以换行结尾"):
        with batched_changelog(max_lines=10, max_seconds=3600):
            _append(csv_file, "reports/a")
    assert csv_file.read_bytes() == before


def test_threaded_appends_are_serialized(tmp_path):
    csv_file = tmp_path / "data_changelog.csv"
    threads = 4
    per_thread = 50
    barrier = threading.Barrier(threads)

    def worker(idx: int) -> None:
        barrier.wait()
        for i in range(per_thread):
            _append(csv_file, f"reports/t{idx}_{i}.parquet", sha=f"{idx * 100 + i:064x}")

    with batched_changelog(max_lines=17, max_seconds=3600):
        workers = [threading.Thread(target=worker, args=(i,)) for i in range(threads)]
        for t in workers:
            t.start()
        for t in workers:
            t.join()

    events = read_events(csv_file)
    assert len(events) == threads * per_thread
    assert len({e["path"] for e in events}) == threads * per_thread
    with open(csv_file, encoding="utf-8", newline="") as f:
        parsed = list(csv.reader(f))
    assert all(len(cells) == len(FIELDS) for cells in parsed)


def test_dedupe_sees_pending_buffer_rows(tmp_path):
    csv_file = tmp_path / "data_changelog.csv"
    with batched_changelog(max_lines=100, max_seconds=3600):
        first = _append(csv_file, "reports/dup.parquet", dedupe=300)
        second = _append(csv_file, "reports/dup.parquet", dedupe=300)
        assert first["duplicate"] == "false"
        assert second["duplicate"] == "true"
    assert len(_rows(csv_file)) == 1


def test_one_fsync_per_batch(tmp_path, monkeypatch):
    csv_file = tmp_path / "data_changelog.csv"
    calls = []
    real_fsync = changelog.os.fsync

    def counting_fsync(fd):
        calls.append(fd)
        return real_fsync(fd)

    monkeypatch.setattr(changelog.os, "fsync", counting_fsync)
    with batched_changelog(max_lines=200, max_seconds=3600):
        for i in range(200):
            _append(csv_file, f"reports/p{i}.parquet")
    assert len(calls) == 1  # 200 条台账只刷 1 次盘


def test_flush_changelog_returns_written_rows(tmp_path):
    csv_file = tmp_path / "data_changelog.csv"
    with batched_changelog(max_lines=100, max_seconds=3600):
        for i in range(5):
            _append(csv_file, f"reports/p{i}.parquet")
        assert flush_changelog(csv_file) == 5
        assert flush_changelog(csv_file) == 0
    assert len(_rows(csv_file)) == 5
