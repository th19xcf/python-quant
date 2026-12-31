#!/usr/bin/env python3

"""原子写盘：同目录临时文件 → ``fsync`` → ``os.replace`` 覆盖目标。

支持 eager / lazy parquet、文本与二进制四类写入；写一半失败（断电、进程
被杀、磁盘满）时目标文件保持原样，不会留下半截 parquet / json / csv；
临时文件以 ``.<目标文件名>.tmp`` 命名，失败即清理，不在数据目录里遗留
``.tmp`` 垃圾。全仓正式数据写入必须走本模块（DG-9），禁止手写
「临时文件 + ``os.replace``」——那条路径没有 fsync。

**单文件原子，不等于多文件事务**：多个文件逐个原子写时，中途失败仍会
出现「前几个已更新、后几个还是旧值」的跨文件不一致，``os.replace`` 无法
保证这一层；调用方需自行评估该残留风险。

**变更台账自动埋点（2026-11-12）**：目标路径落在 ``data/local_store/**`` 时，
写盘成功后自动向 ``logs/data_changelog.csv`` 追加一条 ``create`` / ``update``
记录（写前不存在 → ``create``，存在 → ``update``，判定基于 ``os.replace``
之前的实际状态）。边界与坑：

- ``_staging/``、``_backup/``、``reports/``、``logs/``、``research/`` 一律不记；
  这些路径每天几百次写，记进去会淹掉台账，且本来就不是正式数据。
- ``delete`` / ``move`` 不做自动推断，仍由调用方显式调用
  :func:`src.data.changelog.record_delete` / :func:`record_move`。
- 写台账自身会用 :func:`suspend_changelog_recording` 显式关掉埋点，不依赖
  「日志路径恰好不在正式库」这种偶然正确。
- ``prev_sha256`` 优先取同目录（或祖先目录）``manifest.json`` 登记值，但必须
  ``bytes`` 与 ``mtime`` 同时与磁盘一致才敢用——manifest 是旁路文件，可能滞后
  于磁盘；两项任一不符或没有 manifest 就退回流式重算。exchanges 类 manifest
  只记 ``bytes`` / ``sha256`` 不记 ``mtime`` 的，按「无法校验」处理，仍然重算。
- 记账失败**不影响数据**：数据已原子落盘，记录失败时写
  ``logs/data_changelog_failures.csv`` 并向 stderr 告警，不抛异常——否则调用方
  会误判写盘失败而重试。``tools/check_changelog.py`` 会把该文件非空判为失败。
"""

from __future__ import annotations

import csv
import hashlib
import json
import logging
import os
import sys
import threading
import time
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Iterator

from src.utils.env_settings import changelog_operator, changelog_task

if TYPE_CHECKING:
    import polars as pl

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# 变更台账埋点
# ---------------------------------------------------------------------------

#: 埋点暂停深度；>0 时所有写入都不记账（台账自身写盘走这里）
_suspend_depth = 0

#: 记账失败记录（只增不改；非空即由 check_changelog 判红）
FAILURES_FIELDS = ['timestamp', 'target', 'kind', 'error_type', 'error_message']


@contextmanager
def suspend_changelog_recording() -> Iterator[None]:
    """显式关闭台账埋点（可重入）。

    ``logs/data_changelog.csv`` 本身也是通过本模块写盘的，必须用它把「写台账」
    这一步排除在记账之外；不能依赖「日志路径不在 data/local_store 下」这种
    路径判断的偶然性。
    """
    global _suspend_depth
    _suspend_depth += 1
    try:
        yield
    finally:
        _suspend_depth -= 1


def _formal_store_root() -> Path:
    # 刻意跟随 ``changelog.repo_root()``（测试会 monkeypatch 它以隔离到临时仓库），
    # 不能换成静态的 ``paths.default_store_root()``，否则台账写点判定会脱离临时仓库。
    from src.data.changelog import repo_root  # 延迟导入，避免与 changelog 循环依赖

    return Path(repo_root()) / 'data' / 'local_store'


def _is_formal_target(target: Path, store_root: Path) -> bool:
    """目标是否落在 ``data/local_store/**`` 的正式层（排除快照与 staging）。"""
    try:
        rel = os.path.relpath(os.path.abspath(target), os.path.abspath(store_root))
    except ValueError:  # Windows 跨盘符
        return False
    if rel == os.curdir or rel.startswith(os.pardir + os.sep) or os.path.isabs(rel):
        return False
    return not any(part in ('_backup', '_staging') for part in Path(rel).parts)


def _hash_file(path: Path, chunk: int = 4 << 20) -> str:
    digest = hashlib.sha256()
    with open(path, 'rb') as handle:
        for block in iter(lambda: handle.read(chunk), b''):
            digest.update(block)
    return digest.hexdigest()


#: 本进程内最近一次写盘的事实（路径 → bytes/mtime_ns/sha256/rows/columns）。
#: 只在同一进程内复用：调用方拿 ``(绝对路径, stat)`` 比对 ``size`` 与 ``mtime_ns``
#: 都一致才采信，跨进程/文件被再次改写一律不命中。构建子进程据此把 sha 交给
#: 日更 manifest 步复用，避免写完立刻再全量重读一次。
_WRITE_FACTS: dict[str, dict[str, Any]] = {}
_WRITE_FACTS_LOCK = threading.Lock()


def _facts_key(target: Path) -> str:
    return os.path.normcase(os.path.abspath(os.fspath(target)))


def remember_write_facts(
    target: Path | str, *, sha256: str, size_bytes: int, mtime_ns: int,
    rows: int | None = None, columns: list[str] | None = None,
) -> None:
    """记录本次写盘事实，供同进程后续 ``file_facts`` 复用（不落盘）。"""
    with _WRITE_FACTS_LOCK:
        _WRITE_FACTS[_facts_key(Path(target))] = {
            'sha256': sha256,
            'bytes': int(size_bytes),
            'mtime_ns': int(mtime_ns),
            'rows': None if rows is None else int(rows),
            'columns': list(columns) if columns is not None else None,
        }


def recent_write_facts(
    target: Path | str, stat: os.stat_result | None = None,
) -> dict[str, Any] | None:
    """返回本进程最近一次写盘事实；``size`` 或 ``mtime_ns`` 不符返回 ``None``。"""
    path = Path(target)
    try:
        current = stat if stat is not None else path.stat()
    except OSError:
        return None
    with _WRITE_FACTS_LOCK:
        entry = _WRITE_FACTS.get(_facts_key(path))
    if entry is None:
        return None
    if entry['bytes'] != int(current.st_size):
        return None
    if entry['mtime_ns'] != int(current.st_mtime_ns):
        return None
    return dict(entry)


def _ledger_sha(target: Path, size: int, mtime_ns: int, store_root: Path) -> str:
    """从 kind 台账 ``quotes/<kind>/ledger.json`` 取 sha256，命中才返回。

    切到 ``ledger`` 模式后新日期不再写逐件侧车，写前取旧 sha256 只能靠台账；
    条目 ``bytes`` 与 ``mtime_ns`` 与磁盘同时一致才采信，否则回退侧车/流式重算。
    """
    try:
        rel = target.relative_to(store_root).as_posix()
    except ValueError:
        return ''
    if not rel.startswith('quotes/'):
        return ''
    from src.data.local_store.store import quote_ledger_facts  # noqa: PLC0415

    entry = quote_ledger_facts(store_root, rel)
    if not entry or entry.get('bytes') != size or entry.get('mtime_ns') != mtime_ns:
        return ''
    sha = entry.get('sha256')
    return str(sha).lower() if sha else ''


def _sidecar_sha(target: Path, size: int, mtime_ns: int, store_root: Path) -> str:
    """从 kind 台账或同目录 ``<stem>.manifest.json`` 侧车取 sha256，命中才返回。

    quotes 的逐件记账在侧车里（``quotes/manifest.json`` 的 ``files`` 只是整数
    汇总，取不到单件 sha）；``ledger`` 模式下侧车停写，改由 kind 台账承接，
    因此先查台账、再查侧车。侧车没有 ``mtime`` 字段，因此用「侧车文件自己的
    mtime 严格晚于数据文件」证明它是在本次写盘之后生成的：数据文件若在侧车
    之后被再次改写，其 mtime 会更新，本判定自动失效并回退流式重算。
    """
    cached = _ledger_sha(target, size, mtime_ns, store_root)
    if cached:
        return cached
    sidecar = target.with_name(f'{target.stem}.manifest.json')
    try:
        side_stat = sidecar.stat()
    except OSError:
        return ''
    if side_stat.st_mtime_ns <= mtime_ns:
        return ''
    try:
        payload = json.loads(sidecar.read_text(encoding='utf-8'))
    except (OSError, ValueError, TypeError):
        return ''
    if not isinstance(payload, dict) or payload.get('bytes') != size:
        return ''
    sha = payload.get('sha256')
    if not sha:
        return ''
    declared = payload.get('path')
    if not declared or not _entry_matches(
            str(declared), sidecar.parent, store_root,
            os.path.normcase(os.path.abspath(target))):
        return ''
    return str(sha).lower()


def _manifest_sha(target: Path, store_root: Path) -> str:
    """从侧车或 manifest.json 取 ``target`` 的 sha256，对不上就回退流式重算。

    先看同目录 ``<stem>.manifest.json`` 侧车（quotes 逐件记账的真实落点），
    再向上逐级找 ``manifest.json``；后者要求 ``bytes`` 与 ``mtime`` 同时匹配，
    侧车则要求自身 mtime 晚于数据文件且 ``bytes`` 匹配。任一项不满足即视为
    不可用，调用方回退 ``_hash_file``。
    """
    stat = target.stat()
    size = stat.st_size
    mtime_ns = stat.st_mtime_ns
    cached = _sidecar_sha(target, size, mtime_ns, store_root)
    if cached:
        return cached
    mtime = datetime.fromtimestamp(stat.st_mtime).strftime('%Y-%m-%dT%H:%M:%S')
    parent = target.parent
    target_abs = os.path.normcase(os.path.abspath(target))
    while True:
        manifest = parent / 'manifest.json'
        try:
            if manifest.is_file():
                payload = json.loads(manifest.read_text(encoding='utf-8'))
                raw_files = payload.get('files')
                entries = raw_files.values() if isinstance(raw_files, dict) else (raw_files or [])
                for entry in entries:
                    if not isinstance(entry, dict):
                        continue
                    if entry.get('bytes') != size or entry.get('mtime') != mtime:
                        continue
                    sha = entry.get('sha256')
                    if not sha:
                        continue
                    declared = entry.get('path')
                    if declared and not _entry_matches(declared, parent, store_root, target_abs):
                        continue
                    return str(sha).lower()
        except (OSError, ValueError, TypeError):
            pass
        if parent == store_root or parent.parent == parent:
            break
        parent = parent.parent
    return ''


def _entry_matches(declared: str, manifest_dir: Path, store_root: Path, target_abs: str) -> bool:
    for base in (manifest_dir, store_root):
        candidate = os.path.normcase(os.path.abspath(os.path.join(base, declared)))
        if candidate == target_abs:
            return True
    return False


def _prev_sha256(target: Path, store_root: Path) -> str:
    cached = _manifest_sha(target, store_root)
    return cached or _hash_file(target)


def _task_name() -> str:
    named = changelog_task()
    if named:
        return named
    script = Path(sys.argv[0]).stem if sys.argv and sys.argv[0] else ''
    return script or 'unattributed'


def _prepare_record(target: Path, kind: str) -> dict[str, Any] | None:
    """写盘前抓「写前状态」；不在正式层或已暂停埋点时返回 None。"""
    if _suspend_depth:
        return None
    try:
        store_root = _formal_store_root()
        if not _is_formal_target(target, store_root):
            return None
        existed = target.exists()
        prev = _prev_sha256(target, store_root) if existed else ''
        return {'existed': existed, 'prev_sha256': prev, 'kind': kind}
    except Exception as exc:  # noqa: BLE001 - 记账不得影响数据写入
        _record_failure(target, kind, exc)
        from src.data.managers.data_fetcher import record_data_notice  # noqa: PLC0415
        record_data_notice(
            'atomic_write_prepare_record', exc,
            '写前状态抓取失败，本次写入未记入变更台账（数据照常写入但不留痕）',
            source='atomic_write')
        return None


def _finish_record(
    context: dict[str, Any] | None,
    target: Path,
    *,
    payload: bytes | None = None,
    sha256: str | None = None,
    size_bytes: int | None = None,
) -> None:
    """写盘成功后补记台账；任何异常都只落失败清单，不向调用方抛。

    ``sha256`` / ``size_bytes`` 由调用方在写盘时给出（内存载荷摘要或临时文件
    摘要），给出时不再重读目标文件；两者都没有才回退 ``_hash_file(target)``。
    """
    if context is None:
        return
    try:
        from src.data import changelog  # 延迟导入，避免循环依赖

        if sha256 is None:
            if payload is not None:
                sha256 = hashlib.sha256(payload).hexdigest()
            else:
                sha256 = _hash_file(target)
        if size_bytes is None:
            size_bytes = target.stat().st_size
        changelog.append_event(
            action='create' if not context['existed'] else 'update',
            path=str(target),
            task=_task_name(),
            reason=f"自动记账（{context['kind']} 原子写盘）",
            sha256=sha256,
            size_bytes=size_bytes,
            prev_sha256=context['prev_sha256'],
            operator=changelog_operator(),
            dedupe_window_seconds=0,
        )
    except Exception as exc:  # noqa: BLE001 - 数据已落盘，记账失败不能反噬
        _record_failure(target, context['kind'], exc)


def _record_failure(target: Path, kind: str, exc: BaseException) -> None:
    """记账失败落 ``logs/data_changelog_failures.csv`` 并告警，不抛异常。"""
    try:
        from src.data.changelog import repo_root

        path = Path(repo_root()) / 'logs' / 'data_changelog_failures.csv'
        path.parent.mkdir(parents=True, exist_ok=True)
        write_header = not path.exists() or path.stat().st_size == 0
        with open(path, 'a', encoding='utf-8', newline='') as handle:
            writer = csv.writer(handle, lineterminator='\n')
            if write_header:
                writer.writerow(FAILURES_FIELDS)
            writer.writerow([
                datetime.now().strftime('%Y-%m-%dT%H:%M:%S'),
                str(target), kind, type(exc).__name__, str(exc)[:500],
            ])
    except Exception:  # noqa: BLE001 - 连失败清单都写不了，只能退到 stderr
        sys.stderr.write(f'[changelog] 记账失败且失败清单不可写：{target}\n')
    sys.stderr.write(
        f'[changelog] 记账失败（数据已落盘）：{target}：{type(exc).__name__}: {exc}\n')


def _tmp_path(path: Path) -> Path:
    return path.with_name(f'.{path.name}.tmp')


def _fsync(path: Path) -> None:
    # Windows 上 fsync 需要可写句柄，故用 ``rb+`` 而不是 ``rb``
    with open(path, 'rb+') as handle:
        os.fsync(handle.fileno())


#: os.replace 遇到瞬时占用（杀软 / 索引器 / 其它读句柄）时的重试配置
_REPLACE_MAX_RETRIES = 5
_REPLACE_BASE_DELAY = 0.05
_REPLACE_MAX_DELAY = 0.8


#: 共享记账文件的进程间互斥锁目录：仓库根 ``_locks/``（不入库）。
#: 锁文件**不写** ``data/``——数据目录里多出锁文件会污染 manifest 的文件清单与
#: mtime 判据（``manifest`` 步按「预期外改动」判失败）。
_LOCK_DIR = Path(__file__).resolve().parents[2] / '_locks'
_LOCK_THREAD_GUARD = threading.Lock()
_LOCK_THREADS: dict[str, threading.Lock] = {}
#: 当前线程已持有的锁键：同一线程对同一目标的嵌套取锁直接放行。没有这一层，
#: 步骤外圈锁（组目录 manifest）会与内层 ``write_dataset`` 的补丁写入自锁死
#: （``threading.Lock`` 不可重入，``msvcrt`` 字节锁同进程不同句柄也会互斥）。
_LOCK_HELD = threading.local()


def _thread_lock(key: str) -> threading.Lock:
    """同一进程内按锁文件再排一道队（跨线程互斥，先于跨进程取锁）。"""
    with _LOCK_THREAD_GUARD:
        lock = _LOCK_THREADS.get(key)
        if lock is None:
            lock = threading.Lock()
            _LOCK_THREADS[key] = lock
        return lock


def _try_os_lock(handle: Any) -> bool:
    """非阻塞取跨进程独占锁；被占用返回 False（不抛异常）。"""
    handle.seek(0)
    if os.name == 'nt':
        import msvcrt  # noqa: PLC0415 - 仅 Windows

        try:
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError:
            return False
        return True
    import fcntl  # noqa: PLC0415 - 仅 POSIX

    # 平台分支，运行时已按 os.name 守护：Windows 在上面的分支已取锁返回，本段不执行；
    # mypy 在 Windows 解释器下解析不到 fcntl 的属性，只窄化忽略本行（非逻辑错误）。
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)  # type: ignore[attr-defined]
    except OSError:
        return False
    return True


def _release_os_lock(handle: Any) -> None:
    handle.seek(0)
    if os.name == 'nt':
        import msvcrt  # noqa: PLC0415 - 仅 Windows

        msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        return
    import fcntl  # noqa: PLC0415 - 仅 POSIX

    # 平台分支，运行时已按 os.name 守护：Windows 走上面的 msvcrt 分支并 return。
    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)  # type: ignore[attr-defined]


@contextmanager
def interprocess_lock(target: Path | str, *, timeout: float = 180.0,
                      poll: float = 0.05) -> Iterator[None]:
    """对共享写目标加进程间互斥（跨进程 + 跨线程），退出时释放。

    只用于「读-改-写」的共享记账文件：``meta/registry/auto_register.json`` 与各
    目录 ``manifest.json``。日更并行段里两个步骤若同时读改写同一份台账，后写者
    会把先写者的条目整段覆盖掉（丢更新），故写侧统一走这把锁。

    锁文件按目标绝对路径哈希命名、落在仓库 ``_locks/``；等锁超时抛
    ``TimeoutError``（调用方据此判失败），不静默跳过写入、也不降级为无锁写。
    """
    key = hashlib.sha1(str(Path(target).resolve()).encode('utf-8')).hexdigest()[:16]
    held = getattr(_LOCK_HELD, 'keys', None)
    if held is None:
        held = set()
        _LOCK_HELD.keys = held
    if key in held:
        yield
        return
    _LOCK_DIR.mkdir(parents=True, exist_ok=True)
    lock_path = _LOCK_DIR / f'{key}.lock'
    thread_lock = _thread_lock(key)
    deadline = time.monotonic() + max(timeout, 0.0)
    if not thread_lock.acquire(timeout=max(timeout, 0.0)):
        raise TimeoutError(f'等待同进程写锁超时：{target}')
    try:
        with open(lock_path, 'a+b') as handle:
            while True:
                if _try_os_lock(handle):
                    break
                if time.monotonic() >= deadline:
                    raise TimeoutError(f'等待进程间写锁超时（{timeout:.0f}s）：{target}')
                time.sleep(poll)
            held.add(key)
            try:
                yield
            finally:
                held.discard(key)
                try:
                    _release_os_lock(handle)
                except OSError:
                    pass
    finally:
        thread_lock.release()


def _replace_with_retry(src: Path, dst: Path) -> None:
    """``os.replace`` 外层有限重试，专治 Windows 瞬时句柄占用。

    2026-12-09 日更 fill 步骤写 ``meta/daily_index.manifest.json`` 时，
    ``os.replace`` 偶发 ``PermissionError: [WinError 5] 拒绝访问``；同一次运行
    后续对同一文件的替换全部成功，判定为瞬时句柄/访问拒绝而非只读属性或目录
    权限。故只对 ``PermissionError``（含 WinError 5 拒绝访问、32 共享冲突）
    做有限重试，退避 50ms→100ms→200ms→400ms→800ms；其它异常与最终失败一律
    原样抛出，避免把只读属性这类持久问题掩盖成「多试几次就好」。
    """
    delay = _REPLACE_BASE_DELAY
    last_exc: PermissionError | None = None
    for attempt in range(_REPLACE_MAX_RETRIES + 1):
        try:
            os.replace(src, dst)
            if attempt:
                logger.info(
                    '[atomic-write] os.replace 重试 %d 次后成功：%s -> %s',
                    attempt, src.name, dst.name)
            return
        except PermissionError as exc:
            last_exc = exc
            if attempt >= _REPLACE_MAX_RETRIES:
                break
            logger.debug(
                '[atomic-write] os.replace 第 %d 次被拒（%s），%.0fms 后重试：%s -> %s',
                attempt + 1, exc, delay * 1000, src.name, dst.name)
            time.sleep(delay)
            delay = min(delay * 2, _REPLACE_MAX_DELAY)
    logger.warning(
        '[atomic-write] os.replace 连续 %d 次被拒，放弃重试并原样抛出：%s -> %s：%s',
        _REPLACE_MAX_RETRIES + 1, src.name, dst.name, last_exc)
    assert last_exc is not None
    raise last_exc


#: path 位收到字符串时的长度上限；超过即判「文本写到了 path 位」
_GUARD_PATH_MAX = 512


def _require_write_args(kind: str, payload: object, path: object) -> None:
    """写盘前防呆：参数顺序写反时立刻抛错，不建目录、不落临时文件。

    只做 O(1) 的形态判定，不猜内容语义，因此对既有调用点零影响：

    - 载荷位类型不对（``write_text_atomic`` 首位收到 ``Path``、
      ``write_bytes_atomic`` 首位收到 ``str``/``Path``）即判顺序写反；
    - 目标位收到 ``str`` 但含换行或超长，说明「文本被写到了 path 位」。
    """
    expected = 'str' if kind == 'text' else 'bytes'
    ok_payload = (isinstance(payload, str) if kind == 'text'
                  else isinstance(payload, (bytes, bytearray, memoryview)))
    if not ok_payload:
        raise TypeError(
            f'write_{kind}_atomic 参数顺序疑似颠倒：第 1 个参数应为 {expected}，'
            f'实际收到 {type(payload).__name__}；签名是 '
            f'write_{kind}_atomic(payload, path)')
    if not isinstance(path, (str, Path)):
        raise TypeError(
            f'write_{kind}_atomic 参数顺序疑似颠倒：第 2 个参数应为 Path/str，'
            f'实际收到 {type(path).__name__}（像是把载荷写到了 path 位）')
    if isinstance(path, str) and ('\n' in path or len(path) > _GUARD_PATH_MAX):
        raise TypeError(
            f'write_{kind}_atomic 参数顺序疑似颠倒：path 位收到的是文本'
            f'（长度 {len(path)}，含换行={chr(10) in path}）')


def write_parquet_atomic(
    frame: pl.DataFrame | pl.LazyFrame, path: Path | str, *,
    compression: Any = 'zstd',
    compression_level: int | None = None,
    statistics: Any = True,
    row_group_size: int | None = None,
    allow_extra_columns: bool = False,
) -> None:
    """原子写 parquet：落临时文件、``fsync`` 后替换目标。

    ``frame`` 为 ``LazyFrame`` 时走 ``sink_parquet`` 流式落盘，避免把千万行
    中间结果 collect 回内存；两者走同一套临时文件与 fsync 收尾。

    目标落在正式库 ``data/local_store/quotes/**`` 时，写盘前强制校验行情
    schema（列集合 / 顺序 / dtype）：这是绕过 store API 的修复脚本唯一会被
    拦住的地方。确需额外列的调用点显式传 ``allow_extra_columns=True`` 并
    在调用处写明理由，不得整体关闭闸门。

    ``polars`` 延迟导入：只用 :func:`write_text_atomic` /
    :func:`write_bytes_atomic` 的轻量脚本（如巡检）不必为此拉起 polars。
    """
    import polars as pl

    from src.data.quote_schema import assert_formal_quote_schema

    assert_formal_quote_schema(
        path, frame, allow_extra_columns=allow_extra_columns)
    target = Path(path)
    record = _prepare_record(target, 'parquet')
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = _tmp_path(target)
    try:
        if isinstance(frame, pl.LazyFrame):
            frame.sink_parquet(
                str(tmp), compression=compression,
                compression_level=compression_level,
                statistics=statistics, row_group_size=row_group_size)
        else:
            frame.write_parquet(
                tmp, compression=compression,
                compression_level=compression_level,
                statistics=statistics, row_group_size=row_group_size)
        _fsync(tmp)
        # 临时文件即最终字节（os.replace 只换名不改内容）：在替换前取一次摘要，
        # 写后不再重读目标文件。size/mtime 也取替换前状态，避免与并发改写串味。
        tmp_stat = tmp.stat()
        digest = _hash_file(tmp)
        _replace_with_retry(tmp, target)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    rows: int | None = None
    columns: list[str] | None = None
    if not isinstance(frame, pl.LazyFrame):
        rows = frame.height
        columns = list(frame.columns)
    _finish_record(
        record, target, sha256=digest,
        size_bytes=tmp_stat.st_size)
    remember_write_facts(
        target, sha256=digest, size_bytes=tmp_stat.st_size,
        mtime_ns=tmp_stat.st_mtime_ns, rows=rows, columns=columns)


def write_bytes_atomic(payload: bytes, path: Path | str) -> None:
    """原子写二进制：落临时文件、``fsync`` 后替换目标。"""
    _require_write_args('bytes', payload, path)
    target = Path(path)
    record = _prepare_record(target, 'bytes')
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = _tmp_path(target)
    try:
        with open(tmp, 'wb') as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        tmp_stat = tmp.stat()
        _replace_with_retry(tmp, target)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    digest = hashlib.sha256(payload).hexdigest()
    _finish_record(
        record, target, sha256=digest, size_bytes=len(payload))
    remember_write_facts(
        target, sha256=digest, size_bytes=tmp_stat.st_size,
        mtime_ns=tmp_stat.st_mtime_ns)


def write_text_atomic(
    text: str, path: Path | str, *, encoding: str = 'utf-8',
) -> None:
    """原子写文本：落临时文件、``fsync`` 后替换目标。"""
    _require_write_args('text', text, path)
    target = Path(path)
    record = _prepare_record(target, 'text')
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = _tmp_path(target)
    try:
        with open(tmp, 'w', encoding=encoding, newline='') as handle:
            handle.write(text)
            handle.flush()
            os.fsync(handle.fileno())
        tmp_stat = tmp.stat()
        _replace_with_retry(tmp, target)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    payload = text.encode(encoding)
    digest = hashlib.sha256(payload).hexdigest()
    _finish_record(
        record, target, sha256=digest, size_bytes=len(payload))
    remember_write_facts(
        target, sha256=digest, size_bytes=tmp_stat.st_size,
        mtime_ns=tmp_stat.st_mtime_ns)
