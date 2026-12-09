"""数据变更台账（logs/data_changelog.csv）的唯一写入入口。

台账此前没有任何代码写入点：`data/local_store/**` 的变更记录靠任务收口时人工追加，
`reports/**` 则从未被记账，导致「某份报告何时被删、删的是哪一版」无法回答。
本模块把写入收敛到一个函数，并提供删除事件的便捷入口，避免再各写各的。

字段：run_id,timestamp,task,action,path,bytes,sha256,prev_sha256,operator,reason
- `path` 一律用**仓库相对路径 + 正斜杠**（`data/local_store/...`、`reports/...`）。绝对路径
  若落在仓库内会被相对化，落在仓库外直接抛错；反斜杠会被归一为正斜杠。无法相对化时
  绝不写半截。历史行保持原样，不做回写。
- `bytes` 为**数值字符串**；大小未知时写**空字段**，禁止写 `-1` 之类的哨兵值（会让
  `sum()` / `mean()` 得到负数污染）。
- `action` 只取 `create|update|delete`，越界值直接抛错。`move` 不作为一种落库取值：
  用 :func:`record_move` 拆成 `delete`（源）+ `create`（目标）两行，`create` 行的
  `prev_sha256` 填源文件哈希，从而保留「同一内容从哪移到哪」的 linkage。
  选择拆行而不是新增 `dst_path` 列的理由：不改变 10 列结构，读侧无需为旧文件做
  列数分支，每条记录仍然只有**一个**可校验的 64 位哈希。
- `reason` 是 2026-11-10 新增的末位列，用于记录删除/覆盖的成因；历史行该列为空。
- 行尾固定 LF、UTF-8 无 BOM。

约定（与 `logs/data_changelog.README.md` 一致）：只追加，不改历史行；`delete` 必须给出
删除前的 `sha256`，`prev_sha256` 可留空。

五条硬约束：
1. **列升级只改首行表头**：历史行按字节原样保留，列数不足的旧行由读侧 `read_events`
   补空容错，不允许把 9,821 行历史整行重写。
2. **同事件幂等**：同一 `action + path + task` 在 `DEFAULT_DEDUPE_WINDOW_SECONDS` 内重复调用
   只落一条，返回里带 `duplicate="true"`；窗口传 0 或 None 可关闭。
3. **哈希格式校验**：`sha256` 必须 64 位十六进制，落库统一小写；`delete` 不允许留空。
   截断哈希（如 16 位）会被拒绝，避免写入永远对不上任何文件的记录。
4. **追加前校验末行完整**：文件最后一个字节必须是 `\n`，否则拒绝追加（防止在上次
   写一半的残行后面继续拼接，造出永远无法解析的混合行）。
5. **批量落盘（默认关闭）**：用 :func:`batched_changelog` 包住高频写盘循环时，台账行
   先进入进程内缓冲；累计 ``_BATCH_MAX_LINES`` 条、或距首批超过 ``_BATCH_MAX_SECONDS``
   秒（惰性判定，在下一次追加时触发）时，整批在跨进程锁内一次 ``write`` + 一次
   ``fsync`` 落盘。上下文退出（含异常抛出）、:func:`flush_changelog`、
   :func:`read_events` 都会强制刷盘。**崩溃语义**：进程被强杀 / 掉电等未走正常退出
   的路径，最多丢失最后一批（≤N 条）台账行，这是为构建提速接受的取舍；正常异常
   退出由上下文 ``__exit__`` 兜底，解释器退出再由 ``atexit`` 兜一层。缓冲仍遵守
   DG-9 的追加式约定：只追加、不改历史行、不整文件重写；进程内顺序即落盘顺序。
"""

from __future__ import annotations

import argparse
import atexit
import csv
import hashlib
import io
import os
import re
import sys
import threading
import time
from contextlib import contextmanager
from pathlib import Path

from src.data.atomic_write import suspend_changelog_recording, write_bytes_atomic

FIELDS = [
    "run_id",
    "timestamp",
    "task",
    "action",
    "path",
    "bytes",
    "sha256",
    "prev_sha256",
    "operator",
    "reason",
]
ACTIONS = ("create", "update", "delete")
SHA256_RE = re.compile(r"^[0-9a-fA-F]{64}$")
DEFAULT_DEDUPE_WINDOW_SECONDS = 300.0
TS_FORMATS = ("%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S")

#: 批量落盘的默认阈值：累计多少条、多久（秒）刷一次。只在 ``batched_changelog``
#: 上下文内生效；上下文外每次追加仍即时 fsync，保持既有契约不变。
_BATCH_MAX_LINES = 200
_BATCH_MAX_SECONDS = 5.0


class _PendingBatch:
    """单个台账文件的一批待落盘行（保持进程内追加顺序）。"""

    __slots__ = ("target", "rows", "lines", "started", "width")

    def __init__(self, target: Path, width: int, started: float) -> None:
        self.target = target
        self.rows: list[dict[str, str]] = []
        self.lines: list[str] = []
        self.started = started
        self.width = width


#: 保护批次缓冲（进程内并发调用方）与刷盘动作；刷盘时仍在跨进程锁内写盘。
_state_lock = threading.RLock()
_batches: dict[str, _PendingBatch] = {}
_batch_depth = 0
_batch_max_lines = _BATCH_MAX_LINES
_batch_max_seconds = _BATCH_MAX_SECONDS
_atexit_registered = False


def repo_root() -> Path:
    """仓库根：src/data/changelog.py 往上两级。"""
    return Path(__file__).resolve().parents[2]


def changelog_path() -> Path:
    return repo_root() / "logs" / "data_changelog.csv"


def normalize_repo_path(path: str | os.PathLike[str]) -> str:
    """把路径规范成「仓库相对 + 正斜杠」。

    - 反斜杠归一为正斜杠；
    - 仓库内的绝对路径转成相对路径；
    - 仓库外 / 指向仓库根 / 含换行的路径直接抛错，绝不落半截记录。
    """
    raw = str(path).strip()
    if not raw:
        raise ValueError("path 不能为空")
    if "\n" in raw or "\r" in raw:
        raise ValueError(f"path 含换行，疑似把描述写进了 path：{raw!r}")
    root = os.path.abspath(str(repo_root()))
    candidate = raw if os.path.isabs(raw) else os.path.join(root, raw)
    try:
        rel = os.path.relpath(os.path.abspath(candidate), root)
    except ValueError as exc:  # Windows 跨盘符
        raise ValueError(f"path 无法相对化为仓库内路径：{raw!r}") from exc
    if rel in (os.curdir, os.pardir) or rel.startswith(os.pardir + os.sep) or os.path.isabs(rel):
        raise ValueError(f"path 无法相对化为仓库内路径：{raw!r}")
    return rel.replace(os.sep, "/")


def _assert_tail_intact(csv_path: Path) -> None:
    """追加前确认末行完整：文件最后一个字节必须是 ``\\n``。"""
    if not csv_path.exists() or csv_path.stat().st_size == 0:
        return
    with open(csv_path, "rb") as f:
        f.seek(-1, os.SEEK_END)
        last = f.read(1)
    if last != b"\n":
        raise ValueError(
            "台账末行未以换行结尾（疑似上次写入被截断），拒绝追加；"
            "请先人工核对并补全末行，不得在残行后继续拼接"
        )


def file_sha256(path: str | os.PathLike[str], chunk: int = 4 << 20) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            block = f.read(chunk)
            if not block:
                break
            h.update(block)
    return h.hexdigest()


def normalize_sha256(value: str, *, action: str) -> str:
    """校验 sha256：必须 64 位十六进制，落库统一小写；`delete` 必须给出哈希。

    长度不符 / 含非十六进制字符 / 截断一律抛错，避免写入永远对不上文件的记录。
    """
    text = (value or "").strip()
    if not text:
        if action == "delete":
            raise ValueError(
                f"delete 必须给出删除前的 sha256（期望 64 位十六进制，实际 {len(text)} 位）"
            )
        return ""
    if not SHA256_RE.match(text):
        raise ValueError(f"sha256 期望 64 位十六进制，实际 {len(text)} 位：{text!r}")
    return text.lower()


def _header_fields(csv_path: Path) -> list[str]:
    """只读首行，取当前表头的列名（文件不存在或为空时返回标准表头）。"""
    if not csv_path.exists():
        return list(FIELDS)
    with open(csv_path, encoding="utf-8", newline="") as f:
        first = f.readline()
    if not first.strip():
        return list(FIELDS)
    return next(csv.reader([first.rstrip("\r\n")]))


#: 只读首行判表头时的探测窗口；表头远小于它，命中即不必整读台账。
_HEADER_PROBE_BYTES = 4096


def _write_upgraded_header(csv_path: Path, rest: bytes) -> None:
    with suspend_changelog_recording():
        write_bytes_atomic(
            ",".join(FIELDS).encode("utf-8") + b"\n" + rest, csv_path)


def _upgrade_header(csv_path: Path) -> None:
    """只改写首行表头（9 列 → 10 列），其后的历史行按字节原样拷贝。

    先只读首行（≤4KB）判定表头：已是 10 列时直接返回，不再整读台账。此前每次
    append 都 ``read_bytes()`` 整份台账（91.9MB），日更 9,176 次侧车写累计读约
    843GB。只有确认表头是旧的 9 列时才退回整读并改写；首行异常长（窗口内无
    换行）同样退回整读，判定与原来一致。

    走 ``write_bytes_atomic``（临时文件 → fsync → 替换），失败时原文件保持不动。
    """
    try:
        if csv_path.stat().st_size == 0:
            return
    except OSError:
        return
    with open(csv_path, "rb") as f:
        probe = f.read(_HEADER_PROBE_BYTES)
    pos = probe.find(b"\n")
    if pos >= 0:
        header = next(csv.reader([probe[: pos + 1].decode("utf-8").rstrip("\r\n")]))
        if header == FIELDS:
            return
        if header != FIELDS[:-1]:
            raise ValueError(f"表头与预期不符，拒绝改写：{header}")
        raw = csv_path.read_bytes()
        newline = raw.find(b"\n")
        _write_upgraded_header(csv_path, b"" if newline < 0 else raw[newline + 1 :])
        return
    # 首行超出探测窗口：退回整读，保持原有判定（不降级为「跳过升级」）。
    raw = csv_path.read_bytes()
    newline = raw.find(b"\n")
    first = raw if newline < 0 else raw[: newline + 1]
    header = next(csv.reader([first.decode("utf-8").rstrip("\r\n")]))
    if header == FIELDS:
        return
    if header != FIELDS[:-1]:
        raise ValueError(f"表头与预期不符，拒绝改写：{header}")
    _write_upgraded_header(csv_path, b"" if newline < 0 else raw[newline + 1 :])


def read_events(csv_file: str | os.PathLike[str] | None = None) -> list[dict[str, str]]:
    """读取台账全部记录；列数不足的旧行按当前表头补空串，不抛错。

    读之前先把该文件在进程内缓冲的行刷盘，保证「写完立刻读」看得到自己刚写的内容。
    """
    target = Path(csv_file) if csv_file else changelog_path()
    flush_changelog(target)
    return _read_events_from_disk(target)


def _read_events_from_disk(target: Path) -> list[dict[str, str]]:
    """只读已落盘的台账（不触发缓冲刷盘），供去重与 ``read_events`` 复用。"""
    if not target.exists():
        return []
    events: list[dict[str, str]] = []
    with open(target, encoding="utf-8", newline="") as f:
        reader = csv.reader(f)
        header = next(reader, None)
        if not header:
            return []
        for cells in reader:
            if not cells:
                continue
            cells = (cells + [""] * len(header))[: len(header)]
            events.append(dict(zip(header, cells, strict=True)))
    return events


def _parse_ts(text: str) -> float | None:
    text = (text or "").strip()
    if not text:
        return None
    for fmt in TS_FORMATS:
        try:
            return time.mktime(time.strptime(text, fmt))
        except ValueError:
            continue
    return None


def _find_recent_duplicate(
    target: Path,
    *,
    action: str,
    path: str,
    task: str,
    window_seconds: float,
    ref_ts: float,
    pending: list[dict[str, str]] | None = None,
) -> dict[str, str] | None:
    """在「尚未刷盘的缓冲行 + 已落盘记录」里找窗口内同事件。

    缓冲行必须一起查：否则同一批内重复调用会都被写进去，破坏「窗口内只落一条」。
    """
    if window_seconds <= 0:
        return None
    candidates = list(pending or [])
    if target.exists():
        candidates.extend(_read_events_from_disk(target))
    for event in candidates:
        if (event.get("action"), event.get("path"), event.get("task")) != (
            action,
            path,
            task,
        ):
            continue
        ts = _parse_ts(event.get("timestamp", ""))
        if ts is not None and abs(ref_ts - ts) <= window_seconds:
            return event
    return None


def _lock_fd(fd: int) -> None:
    """对锁文件描述符加独占锁（跨进程串行化追加）。"""
    if os.name == "nt":
        import msvcrt

        msvcrt.locking(fd, msvcrt.LK_LOCK, 1)
    else:
        import fcntl

        fcntl.flock(fd, fcntl.LOCK_EX)  # type: ignore[attr-defined]  # 仅 POSIX；Windows 走上面的 msvcrt


def _unlock_fd(fd: int) -> None:
    if os.name == "nt":
        import msvcrt

        try:
            msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
        except OSError:
            pass
    else:
        import fcntl

        fcntl.flock(fd, fcntl.LOCK_UN)  # type: ignore[attr-defined]  # 仅 POSIX


def _append_lines(target: Path, lines: list[str]) -> None:
    """严格编码后，在跨进程锁内一次性写盘一批行（一个 ``write`` + 一次 ``fsync``）。

    历史事故（2026-11-13 / 11-18）：台账里出现 6 行单列残片（``0x89``、
    ``86 99 e7 9b 98 ef bc 89``），夹在完整记录之间，内容是被截断的相邻行
    ``reason`` 尾部。文本层缓冲 + 多进程并发追加是唯一能产生「半截 UTF-8
    字符 + 换行」的路径，故这里不再经过文本缓冲：先逐行严格编码成字节
    （孤立代理项等直接抛错，不会写出坏字节），再在锁文件保护下整批写盘。
    整批合并成一次 ``write`` 也顺带把 N 次 fsync 压成 1 次。
    """
    if not lines:
        return
    payload = b"".join(line.encode("utf-8") for line in lines)
    if not payload.endswith(b"\n"):
        raise ValueError("台账行必须以换行结尾")
    lock = target.with_name(target.name + ".lock")
    lock.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(lock, os.O_CREAT | os.O_RDWR)
    try:
        _lock_fd(fd)
        with open(target, "ab", buffering=0) as f:
            f.write(payload)
            os.fsync(f.fileno())
    finally:
        _unlock_fd(fd)
        os.close(fd)


def _append_line(target: Path, line: str) -> None:
    """单行追加（非批量路径的兼容入口）。"""
    _append_lines(target, [line])


def _ensure_target_ready(target: Path) -> int:
    """落盘前准备：末行完整性校验 + 表头升级（或建表头），返回当前列宽。

    批量模式下每个批次只在开头做一次；单条模式每次追加都做（与原语义一致）。
    """
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists():
        _assert_tail_intact(target)
        _upgrade_header(target)
    else:
        with open(target, "w", encoding="utf-8", newline="\n") as f:
            csv.writer(f, lineterminator="\n").writerow(FIELDS)
    return len(_header_fields(target))


def _serialize_row(row: dict[str, str], width: int, task: str) -> str:
    """按表头宽度序列化一行，并回读校验列数（字段含逗号/换行时 csv 会加引号）。"""
    values = [row[k] for k in FIELDS][:width]
    values += [""] * (width - len(values))
    # 先序列化再校验再落盘：字段含逗号/换行/引号时 csv.writer 会自动加引号，
    # 这里回读一遍确认列数等于表头宽度，避免留下「11 列的坏行」等下次核对方发现。
    buffer = io.StringIO()
    csv.writer(buffer, lineterminator="\n").writerow(values)
    line = buffer.getvalue()
    cells = next(csv.reader([line]))
    if len(cells) != width:
        raise ValueError(
            f"台账行结构异常：表头 {width} 列，序列化后 {len(cells)} 列；"
            f"字段含未转义的逗号/换行（task={task!r}）"
        )
    return line


# ----------------------------------------------------------------------
# 批量落盘
# ----------------------------------------------------------------------
def _batching_active() -> bool:
    return _batch_depth > 0


def _prepare_batch_locked(target: Path) -> _PendingBatch:
    """取（或新建）该台账文件的待落盘批次；超时的旧批次先刷掉。"""
    key = str(target)
    batch = _batches.get(key)
    if (batch is not None and _batch_max_seconds > 0
            and time.monotonic() - batch.started >= _batch_max_seconds):
        _flush_batch_locked(key)
        batch = None
    if batch is None:
        width = _ensure_target_ready(target)
        batch = _PendingBatch(target=target, width=width, started=time.monotonic())
        _batches[key] = batch
    return batch


def _flush_batch_locked(key: str) -> int:
    """把某个台账文件的待落盘批次写出（调用方须持有 ``_state_lock``）。"""
    batch = _batches.pop(key, None)
    if batch is None or not batch.lines:
        return 0
    count = len(batch.lines)
    _append_lines(batch.target, batch.lines)
    return count


def flush_changelog(csv_file: str | os.PathLike[str] | None = None) -> int:
    """强制把进程内缓冲的台账行刷盘，返回写出的行数。

    ``csv_file`` 为空时刷新全部缓冲文件。这同时是「退出/异常强制 flush」的入口：
    上下文 ``__exit__`` 与 ``atexit`` 都调用它。
    """
    with _state_lock:
        keys = list(_batches) if csv_file is None else [str(Path(csv_file))]
        return sum(_flush_batch_locked(key) for key in keys)


def _flush_all_on_exit() -> None:
    try:
        flush_changelog()
    except Exception as exc:  # noqa: BLE001 - 退出阶段只能告警，不能阻断解释器退出
        sys.stderr.write(f"[changelog] 退出时批次落盘失败：{type(exc).__name__}: {exc}\n")


@contextmanager
def batched_changelog(
    *, max_lines: int = _BATCH_MAX_LINES, max_seconds: float = _BATCH_MAX_SECONDS,
):
    """进入批量落盘模式（可嵌套）：批次刷盘失败会向上抛出，不静默丢行。

    - 累计 ``max_lines`` 条 → 立即整批落盘；
    - 距首批超过 ``max_seconds`` 秒 → 在下一次追加时惰性刷盘；
    - 退出上下文（正常或异常）→ 强制刷盘；解释器退出由 ``atexit`` 再兜一层。
    """
    global _batch_depth, _batch_max_lines, _batch_max_seconds, _atexit_registered
    with _state_lock:
        if _batch_depth == 0:
            _batch_max_lines = max(1, int(max_lines))
            _batch_max_seconds = max(0.0, float(max_seconds))
        _batch_depth += 1
        if not _atexit_registered:
            atexit.register(_flush_all_on_exit)
            _atexit_registered = True
    try:
        yield
    finally:
        with _state_lock:
            _batch_depth -= 1
            outermost = _batch_depth == 0
        if outermost:
            # 正在传播的异常优先：刷盘再失败只告警，不掩盖原异常。
            if sys.exc_info()[1] is None:
                flush_changelog()
            else:
                try:
                    flush_changelog()
                except Exception as flush_exc:  # noqa: BLE001
                    sys.stderr.write(
                        "[changelog] 批次落盘失败（原异常继续传播）："
                        f"{type(flush_exc).__name__}: {flush_exc}\n")



def append_event(
    *,
    action: str,
    path: str,
    task: str,
    reason: str,
    sha256: str,
    size_bytes: int | None,
    prev_sha256: str = "",
    operator: str = "system",
    run_id: str | None = None,
    timestamp: str | None = None,
    csv_file: str | os.PathLike[str] | None = None,
    dedupe_window_seconds: float | None = DEFAULT_DEDUPE_WINDOW_SECONDS,
) -> dict[str, str]:
    """追加一条台账记录并返回该行；窗口内重复事件不落盘，返回已有行 + `duplicate="true"`。"""
    if action not in ACTIONS:
        hint = "；move 请用 record_move（拆成 delete + create 两行）" if action == "move" else ""
        raise ValueError(f"action 只能是 {ACTIONS}，收到 {action!r}{hint}")
    path = normalize_repo_path(path)
    if size_bytes is not None:
        if isinstance(size_bytes, bool) or not isinstance(size_bytes, int):
            raise TypeError(f"size_bytes 必须是 int 或 None，收到 {type(size_bytes).__name__}")
        if size_bytes < 0:
            raise ValueError("bytes 大小未知时传 None（写空字段），不要传负数哨兵值")
    sha256 = normalize_sha256(sha256, action=action)
    target = Path(csv_file) if csv_file else changelog_path()

    target.parent.mkdir(parents=True, exist_ok=True)
    row = {
        "run_id": run_id or f"run_{time.strftime('%Y%m%d_%H%M%S')}",
        "timestamp": timestamp or time.strftime("%Y-%m-%dT%H:%M:%S"),
        "task": task,
        "action": action,
        "path": path,
        "bytes": "" if size_bytes is None else str(size_bytes),
        "sha256": sha256,
        "prev_sha256": prev_sha256,
        "operator": operator,
        "reason": reason,
    }
    # 台账写盘全程关闭埋点：即便将来把追加改成 atomic 写，也不会自我递归记账
    with suspend_changelog_recording():
        if _batching_active():
            with _state_lock:
                batch = _prepare_batch_locked(target)
                dup = _dedupe_hit(
                    target, row, dedupe_window_seconds, pending=batch.rows)
                if dup is not None:
                    return {**dup, "duplicate": "true"}
                line = _serialize_row(row, batch.width, task)
                batch.rows.append(row)
                batch.lines.append(line)
                if len(batch.lines) >= _batch_max_lines:
                    _flush_batch_locked(str(target))
                return {**row, "duplicate": "false"}
        width = _ensure_target_ready(target)
        dup = _dedupe_hit(target, row, dedupe_window_seconds)
        if dup is not None:
            return {**dup, "duplicate": "true"}
        _append_line(target, _serialize_row(row, width, task))
    return {**row, "duplicate": "false"}


def _dedupe_hit(
    target: Path,
    row: dict[str, str],
    dedupe_window_seconds: float | None,
    *,
    pending: list[dict[str, str]] | None = None,
) -> dict[str, str] | None:
    """窗口内重复判定；``pending`` 为尚未刷盘的缓冲行。"""
    if dedupe_window_seconds is None or dedupe_window_seconds <= 0:
        return None
    ref_ts = _parse_ts(row["timestamp"]) or time.time()
    return _find_recent_duplicate(
        target,
        action=row["action"],
        path=row["path"],
        task=row["task"],
        window_seconds=dedupe_window_seconds,
        ref_ts=ref_ts,
        pending=pending,
    )


def record_delete(
    *,
    path: str,
    task: str,
    reason: str,
    sha256: str | None = None,
    size_bytes: int | None = None,
    **kwargs: object,
) -> dict[str, str]:
    """删除事件入口：删之前调用，自动取当前字节数与 SHA256。"""
    path = normalize_repo_path(path)
    abs_path = repo_root() / path
    if size_bytes is None:
        size_bytes = os.path.getsize(abs_path)
    if sha256 is None:
        sha256 = file_sha256(abs_path)
    return append_event(
        action="delete",
        path=path,
        task=task,
        reason=reason,
        sha256=sha256,
        size_bytes=size_bytes,
        **kwargs,  # type: ignore[arg-type]
    )


def record_move(
    *,
    src_path: str,
    dst_path: str,
    task: str,
    reason: str,
    src_sha256: str | None = None,
    dst_sha256: str | None = None,
    src_size_bytes: int | None = None,
    dst_size_bytes: int | None = None,
    **kwargs: object,
) -> list[dict[str, str]]:
    """移动/改名事件入口：拆成 `delete`（源）+ `create`（目标）两行。

    两条记录不是跨行事务（``os.replace`` 只保证单文件原子）：若第二行写入失败，
    第一行的 delete 记录已落盘；调用方应保留产物并重试 `create` 一行，不得回滚历史行。
    """
    src = normalize_repo_path(src_path)
    dst = normalize_repo_path(dst_path)
    if src == dst:
        raise ValueError(f"move 的源与目标相同：{src}")
    src_abs = repo_root() / src
    dst_abs = repo_root() / dst
    if src_size_bytes is None:
        src_size_bytes = os.path.getsize(src_abs)
    if src_sha256 is None:
        src_sha256 = file_sha256(src_abs)
    if dst_size_bytes is None:
        dst_size_bytes = os.path.getsize(dst_abs)
    if dst_sha256 is None:
        dst_sha256 = file_sha256(dst_abs)

    kwargs.pop("prev_sha256", None)
    deleted = append_event(
        action="delete",
        path=src,
        task=task,
        reason=reason,
        sha256=src_sha256,
        size_bytes=src_size_bytes,
        **kwargs,  # type: ignore[arg-type]
    )
    created = append_event(
        action="create",
        path=dst,
        task=task,
        reason=reason,
        sha256=dst_sha256,
        size_bytes=dst_size_bytes,
        prev_sha256=src_sha256,
        **kwargs,  # type: ignore[arg-type]
    )
    return [deleted, created]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="向 logs/data_changelog.csv 追加一条变更记录")
    ap.add_argument(
        "--action",
        required=True,
        choices=[*ACTIONS, "move"],
        help="move 表示移动/改名，会拆成 delete（源）+ create（目标）两行",
    )
    ap.add_argument("--path", required=True, help="仓库相对路径，如 reports/xxx/panel.parquet")
    ap.add_argument("--dst-path", default="", help="--action move 时的目标路径")
    ap.add_argument("--task", required=True)
    ap.add_argument("--reason", required=True)
    ap.add_argument("--sha256", default="")
    ap.add_argument("--prev-sha256", default="")
    ap.add_argument("--bytes", type=int, default=None, help="字节数；未知时留空，不要传 -1")
    ap.add_argument("--operator", default="system")
    ap.add_argument(
        "--dedupe-window",
        type=float,
        default=DEFAULT_DEDUPE_WINDOW_SECONDS,
        help="同 action+path+task 的幂等窗口（秒），0 表示关闭",
    )
    ap.add_argument("--no-dedupe", action="store_true", help="等价于 --dedupe-window 0")
    args = ap.parse_args(argv)

    dedupe = 0 if args.no_dedupe else args.dedupe_window
    if args.action == "move":
        if not args.dst_path:
            ap.error("--action move 必须同时给出 --dst-path")
        rows = record_move(
            src_path=args.path,
            dst_path=args.dst_path,
            task=args.task,
            reason=args.reason,
            prev_sha256=args.prev_sha256,
            operator=args.operator,
            dedupe_window_seconds=dedupe,
        )
    else:
        rel = normalize_repo_path(args.path)
        size_bytes = args.bytes
        sha = args.sha256
        if size_bytes is None:
            size_bytes = os.path.getsize(repo_root() / rel)
        if not sha:
            sha = file_sha256(repo_root() / rel)
        rows = [
            append_event(
                action=args.action,
                path=rel,
                task=args.task,
                reason=args.reason,
                sha256=sha,
                size_bytes=size_bytes,
                prev_sha256=args.prev_sha256,
                operator=args.operator,
                dedupe_window_seconds=dedupe,
            )
        ]

    for row in rows:
        sys.stdout.write(",".join(row[k] for k in FIELDS) + "\n")
        if row.get("duplicate") == "true":
            sys.stdout.write("duplicate=true（窗口内已存在，未重复写入）\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
