from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stdout
from datetime import date, datetime
from pathlib import Path
from typing import Any, Callable, Iterable, Sequence

import polars as pl

from src.data.atomic_write import suspend_changelog_recording, write_text_atomic
from src.data.hash_cache import FactsCache, full_recompute_requested
from src.data.manifest_refresh import (
    file_facts,
    refresh_manifest_files,
    register_manifest_files,
)
from tools.daily.plan import _Plan
from tools.daily.runtime import _step_metrics
from tools.daily.steps_derived import _SymbolRef
from tools.daily.steps_gates import _PathRef
from tools.daily.stepspec import STEP_PLAN


def _main_module() -> Any:
    """主文件模块（按调用时取）：路径常量与跨段函数仍是它的单点定义。"""
    import tools.daily_update as main  # noqa: PLC0415 - 反向引用，避免循环导入

    return main


#: 数据仓根（``tools/daily_update.ROOT`` 的延迟引用）。
ROOT = _PathRef("ROOT")
#: 日更日志目录（测试打桩目标 ``du.WORK_LOG_DIR``），按名转发。
WORK_LOG_DIR = _SymbolRef("WORK_LOG_DIR")
#: 尾缺口登记表相对路径（主文件单点定义），按名转发。
TAIL_GAP_REGISTRY_REL = _SymbolRef("TAIL_GAP_REGISTRY_REL")
#: 主文件 ``logger``（测试替身可能接管），按调用时转发。
logger = _SymbolRef("logger")


def _append_console(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_append_console``（跨段函数）。"""
    return _main_module()._append_console(*args, **kwargs)


def _find_entry(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_find_entry``（留主文件的打桩目标）。"""
    return _main_module()._find_entry(*args, **kwargs)


def _in_formal_store(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_in_formal_store``（跨段函数）。"""
    return _main_module()._in_formal_store(*args, **kwargs)


def _log_event(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_log_event``（打桩目标）。"""
    return _main_module()._log_event(*args, **kwargs)


def _manifest_facts_cache_path(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_manifest_facts_cache_path``（路径派生函数）。"""
    return _main_module()._manifest_facts_cache_path(*args, **kwargs)


def _path_key(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_path_key``（留主文件的打桩目标）。"""
    return _main_module()._path_key(*args, **kwargs)


def manifest_parallel_workers() -> int:
    """按调用时转发主文件的 ``manifest_parallel_workers``（``du.`` 打桩目标）。

    本模块不再直接绑 ``env_settings`` 里的实现：那样 ``monkeypatch.setattr(du, ...)``
    的替身够不着 ``_step_manifest`` 的取值点，并行度会一直读到环境默认值。
    """
    return _main_module().manifest_parallel_workers()


def _quote_sidecar_ledger_only(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_quote_sidecar_ledger_only``（跨段函数）。"""
    return _main_module()._quote_sidecar_ledger_only(*args, **kwargs)


def _run_module(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_run_module``（跨段函数 / 打桩目标）。"""
    return _main_module()._run_module(*args, **kwargs)


def _sync_disk_scan_ledger(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_sync_disk_scan_ledger``（留主文件的打桩目标）。"""
    return _main_module()._sync_disk_scan_ledger(*args, **kwargs)


def _tool(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_tool``（跨段函数）。"""
    return _main_module()._tool(*args, **kwargs)


DATA_SUFFIXES = ('.parquet', '.csv', '.tsv', '.txt')


STAT_KEYS = ('rows', 'bytes', 'sha256')


STORE_PREFIX = 'data/local_store'


#: 末根距目标交易日超过该天数视为长期停更/退市，不进待补清单（与 fill_daily_gap 默认同口径）。
DEFAULT_MAX_GAP_DAYS = 90


#: 构建收尾会整目录重写的台账（内容随行情变动，逐件白名单不现实）。
SIDE_PREFIXES = ('meta/anomalies/', 'factors/rebuild/',
                 'meta/financials/parts/valuation/', 'meta/industry/',
                 # 派生表（市场宽度 / 状态向量）按目录整体重写：表 + 目录 manifest
                 'meta/breadth/', 'meta/state/',
                 # ST 逐日面板与涨跌停逐日由整目录产出（月分区 + manifest +
                 # comparison + reconcile + 增量状态），逐个枚举不如按目录放行。
                 'meta/st/daily/', 'meta/limit/',
                 # 两融明细按月分区整体重写（月分片 + completeness + manifest）
                 'meta/margin_detail/',
                 # 停复牌日表全量重算（表 + coverage + 目录 manifest）
                 'meta/suspension/')


#: 增量清点跳过 ``backtest_runs``：回测运行记录是结果归档（json/csv/log 与索引），
#: 不是数据表，日更既不产出也不消费它，计入会让「本次新增文件」混入非数据资产。
SKIP_DIRS = {'_backup', '__pycache__', 'backtest_runs'}


def _sha256_text(items: Iterable[str]) -> str:
    digest = hashlib.sha256()
    for item in items:
        digest.update(item.encode('utf-8'))
        digest.update(b'\n')
    return digest.hexdigest()


#: ``_coverage`` 进程内缓存：键为 parquet 的绝对路径，值为 (mtime_ns, size, 解析结果)。
#: build / manifest 之后同进程重读会因 stat 变化自动失效，不会返回旧快照。
_COVERAGE_CACHE: dict[str, tuple[tuple[int, int], dict[tuple[str, str], dict[str, Any]]]] = {}


def _coverage(root: Path) -> dict[tuple[str, str], dict[str, Any]]:
    """读 ``meta/daily_index.parquet`` 作为覆盖度（口径以该表为准）。

    进程内按 (mtime_ns, size) 缓存的只读快照：同一进程多处调用只解析一次 parquet；
    文件被重写时 stat 变化即失效重读。返回值只读消费，调用方不得就地修改。
    """
    import polars as pl  # noqa: PLC0415

    path = root / 'meta' / 'daily_index.parquet'
    try:
        stat = path.stat()
    except OSError:
        return {}
    key = str(path)
    stamp = (stat.st_mtime_ns, stat.st_size)
    cached = _COVERAGE_CACHE.get(key)
    if cached is not None and cached[0] == stamp:
        return cached[1]
    frame = pl.read_parquet(path, columns=['ts_code', 'data_type', 'rows', 'start', 'end'])
    data = {(row['data_type'], row['ts_code']): row for row in frame.to_dicts()}
    _COVERAGE_CACHE[key] = (stamp, data)
    return data


def _manifest_facts_cache(force_full: bool = False) -> FactsCache:
    """manifest 事实缓存：日更默认走增量复用，``QUANT_MANIFEST_FULL_HASH=1`` 强制全量重算。"""
    return FactsCache(
        _manifest_facts_cache_path(),
        read_cached=not (force_full or full_recompute_requested()))


def _walk(root: Path, marker_ts: float) -> dict[str, int]:
    """返回 mtime 晚于开工标记的文件 → 字节数（跳过 ``_backup``）。"""
    changed: dict[str, int] = {}
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [name for name in dirnames if name not in SKIP_DIRS]
        for name in filenames:
            if name.endswith(('.tmp', '.temp')):
                continue
            path = Path(dirpath) / name
            try:
                stat = path.stat()
            except OSError:
                continue
            if stat.st_mtime > marker_ts:
                changed[path.relative_to(root).as_posix()] = stat.st_size
    return changed


#: 源端未服务的已定性缺口（代码级）：`{ts_code: {local_end, reason, evidence}}`。
#: 只有 local_end 与登记值完全一致才豁免；标的再出现新的断裂会重新计入缺口。
UNSERVED_REL = 'meta/registry/unserved_sources.json'


def _split_known_unserved(root: Path, gaps: list[dict[str, Any]]
                          ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """把已登记「源端未服务/长期停牌」的缺口与真缺口分开。"""
    path = root / UNSERVED_REL
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return [], gaps
    known, rest = [], []
    for item in gaps:
        entry = payload.get(item['ts_code'])
        if entry and str(entry.get('local_end')) == str(item.get('local_end')):
            known.append({**item, 'reason': entry.get('reason', '')})
        else:
            rest.append(item)
    return known, rest


def _registered_source_lag_codes(root: Path) -> dict[tuple[str, str], str]:
    """``tail_gap_pending`` 里 status=source_lag 的待处理项覆盖的 (kind, code) 与缺口起点。

    ``dataset`` 是相对列存根的通配路径（如 ``quotes/index/sh/801*.parquet``），
    按通配命中真实分片，把该来源下所有标的映射到同一缺口起点；条目补齐销号后
    通配不再命中新分片，判定自动恢复。
    """
    payload = _load_tail_gap_registry(root)
    pending = payload.get('pending')
    covered: dict[tuple[str, str], str] = {}
    if not isinstance(pending, dict):
        return covered
    for entry in pending.values():
        if not isinstance(entry, dict) or entry.get('status') != 'source_lag':
            continue
        dataset = entry.get('dataset')
        if not isinstance(dataset, str) or not dataset:
            continue
        parts = Path(dataset).parts
        if len(parts) < 2:
            continue
        raw_gap = entry.get('gap')
        gap: dict[str, Any] = raw_gap if isinstance(raw_gap, dict) else {}
        start = str(gap.get('start') or '')[:10]
        kind = parts[1]
        for match in root.glob(dataset):
            if match.suffix == '.parquet':
                covered[(kind, match.stem)] = start
    return covered


def _split_source_lag(root: Path, gaps: list[dict[str, Any]]
                      ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """把 ``tail_gap_pending`` 已登记 source_lag 的缺口单列，与未登记真缺口分开。

    只放行「末根紧邻登记缺口起点」的标的（起点须为末根的下一交易日，周末与
    国庆/春节长假按交易日间隔判定）；同一标的若出现更早的断裂，说明除源端晚发布
    （T+1）外还有额外缺口，仍按真缺口留在 ``rest``，不被旧登记掩盖。
    """
    covered = _registered_source_lag_codes(root)
    if not covered:
        return [], gaps
    lag, rest = [], []
    for item in gaps:
        key = (str(item.get('data_type') or ''), str(item.get('ts_code') or ''))
        start = covered.get(key)
        local_end = str(item.get('local_end') or '')[:10]
        if start and local_end and _within_registered_tail_gap(
                local_end, start, root):
            lag.append({**item, 'reason': 'source_lag'})
        else:
            rest.append(item)
    return lag, rest


def _within_registered_tail_gap(local_end: str, start: str, root: Path) -> bool:
    """末根是否紧邻登记缺口起点（按交易日历算间隔），更早的断裂不算源端滞后。

    登记起点必须落在本地末根的**下一交易日**：周末、短假与国庆/春节长假
    （含调休，自然日间隔可达 7~10 天）在交易日口径下都只隔 1 个交易日，
    照常放行；起点跨过更多交易日说明分片内部还有缺日，仍按真缺口处理。
    """
    try:
        end = date.fromisoformat(local_end[:10])
        begin = date.fromisoformat(start[:10])
    except ValueError:
        return False
    if begin < end:
        return False
    from src.data.trading_calendar import next_trading_day  # noqa: PLC0415

    if begin == end:
        return True
    nxt = next_trading_day(end, root)
    return nxt is not None and begin == nxt


def _plan_gaps(coverage: dict[tuple[str, str], dict[str, Any]], latest: date,
               data_types: Sequence[str], codes: set[str] | None,
               max_gap_days: int | None = DEFAULT_MAX_GAP_DAYS
               ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """缺口清单：返回 (待补, 长期停更跳过)。闸门与 fill_daily_gap 的 max_gap_days 同口径。"""
    gaps: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    for (kind, code), row in coverage.items():
        if kind not in data_types:
            continue
        if codes is not None and code not in codes:
            continue
        local_end = row.get('end')
        if local_end is not None and local_end >= latest:
            continue
        item: dict[str, Any] = {
            'data_type': kind,
            'ts_code': code,
            'local_end': None if local_end is None else str(local_end),
            'target_date': str(latest),
            'gap_days': None if local_end is None else (latest - local_end).days,
        }
        if (max_gap_days is not None and item['gap_days'] is not None
                and item['gap_days'] > max_gap_days):
            skipped.append(item)
        else:
            gaps.append(item)
    covered = {key[1] for key in coverage}
    for code in sorted(codes or ()):
        if code in covered:
            continue
        gaps.append({
            'data_type': 'stock', 'ts_code': code, 'local_end': None,
            'target_date': str(latest), 'gap_days': None,
        })
    key = lambda item: (item['data_type'], item['ts_code'])  # noqa: E731
    return sorted(gaps, key=key), sorted(skipped, key=key)


def _run_audit_gate(root: Path, mode: str, target: date | None, *,
                    timeout: int) -> tuple[bool, str]:
    """数值门禁（双跑 / 对账）子进程入口：只读 ``data/``，重算产物只落系统临时目录。

    判定与阈值全部在 ``tools/daily_audit_gate.py`` 与 ``config/daily_audit_gates.json``
    单一维护，本入口只转发与汇总：rc≠0 即失败，不在日更侧放宽、也没有 warn-only 分支。
    超时按失败处理（重算失控不得静默通过）。
    """
    cmd = [sys.executable, _tool('daily_audit_gate.py'), '--mode', mode,
           '--root', str(root), '--json']
    if target is not None:
        cmd += ['--target', target.isoformat()]
    label = '双跑门禁' if mode == 'double-run' else '数值对账'
    try:
        proc = subprocess.run(cmd, cwd=str(ROOT), capture_output=True, text=True,
                              encoding='utf-8', errors='replace', timeout=timeout)
    except subprocess.TimeoutExpired:
        return False, f'{label}超时（>{timeout}s）'
    except (OSError, subprocess.SubprocessError) as exc:
        return False, f'{label}未跑通（{type(exc).__name__}）'
    payload: dict[str, Any] = {}
    try:
        payload = json.loads((proc.stdout or '').strip() or '{}')
    except ValueError:
        payload = {}
    summary = payload.get('summary') or {}
    detail = (f"{summary.get('tables', 0)} 表：pass {summary.get('pass', 0)}"
              f" / fail {summary.get('fail', 0)}"
              f" | 重算耗时 {payload.get('seconds', 0)}s")
    if proc.returncode == 0:
        return True, detail
    bad = [item for item in (payload.get('results') or [])
           if item.get('status') != 'pass'][:3]
    if bad:
        detail += ' | ' + '；'.join(
            f"{item.get('table')}: {str(item.get('detail'))[:180]}" for item in bad)
    elif payload.get('error'):
        detail += f" | {payload['error']}"
    return False, f'{detail}（rc={proc.returncode}）'


def _step_ui_rank_snapshot(plan: _Plan) -> tuple[bool, str]:
    """排行榜快照（非致命）：涨跌幅榜 / 成交额榜 / 自选的冷启动截面。

    只读 ``data/``、只写 ``work/cache/ui_rank_snapshot``（运行侧车数据，不入库、
    不进两仓对账）；失败只告警，页面下次首次加载会自行重建。
    """
    try:
        from src.ui.market_lists import rank_snapshot

        started = time.perf_counter()
        snap = rank_snapshot.build(plan.root, source='daily_update')
        seconds = time.perf_counter() - started
        if snap.state != rank_snapshot.STATE_REBUILT:
            return False, '扫描期间数据有写入，未发布快照（页面下次加载会重建）'
        return True, (f'{snap.rows.height} 行 / 交易日 {snap.trade_date} / '
                      f'耗时 {seconds:.1f}s → {rank_snapshot.cache_dir(plan.root)}')
    except Exception as exc:  # noqa: BLE001 - 快照失败不能反噬日更
        return False, f'{type(exc).__name__}: {exc}'


def _run_version(root: Path, changed) -> tuple[bool, str]:
    """记录数据版本，并给本次重建的派生表打「基于哪版数据」标记。

    只写 ``meta/data_version.json`` 与 ``meta/derived_versions.json``，不改数据、
    不触发任何重建或重跑；失败只告警，不影响日更结果。
    """
    try:
        from src.data.data_version import (
            audit_derived,
            format_audit_line,
            record_version,
            stamp_rebuilt,
        )
        record_version(root)
        stamped = stamp_rebuilt(root, changed)
        return True, f'{format_audit_line(audit_derived(root))} | 本次标记派生 {len(stamped)} 张'
    except Exception as exc:  # noqa: BLE001 - 标记失败不能反噬日更
        return False, f'{type(exc).__name__}: {exc}'


def _declared_nodes(payload: Any, rel: str, root: Path,
                    base: Path | None = None,
                    target: Path | None = None) -> list[dict[str, Any]]:
    """递归找出所有声明了 ``rel`` 且带统计字段的节点。

    ``target`` 为 ``(root / rel).resolve()``，由调用方只算一次并逐层下传；
    旧写法在每个候选节点上重复 resolve 同一目标路径。
    """
    hits: list[dict[str, Any]] = []
    resolved_target = target if target is not None else (root / rel).resolve()
    if isinstance(payload, dict):
        node = payload
        local_base = base
        declared_dir = node.get('dir')
        if isinstance(declared_dir, str):
            local_base = root.joinpath(*[p for p in declared_dir.replace('\\', '/').split('/')
                                         if p and p not in ('data', 'local_store')])
        if any(key in node for key in STAT_KEYS):
            declared = node.get('path') or node.get('source_parquet')
            if isinstance(declared, str):
                text = declared.replace('\\', '/')
                if text.startswith(STORE_PREFIX + '/'):
                    text = text[len(STORE_PREFIX) + 1:]
                if not os.path.isabs(text):
                    for prefix in (root, local_base, root.parent):
                        if prefix is None:
                            continue
                        candidate = (prefix / text).resolve()
                        if candidate == resolved_target:
                            hits.append(node)
                            break
        for value in node.values():
            if isinstance(value, (dict, list)):
                hits.extend(_declared_nodes(value, rel, root, local_base, resolved_target))
    elif isinstance(payload, list):
        for item in payload:
            hits.extend(_declared_nodes(item, rel, root, base, resolved_target))
    return hits


def _manifest_candidates(path: Path) -> list[Path]:
    """列出可能登记 ``path`` 的 manifest，按查找优先级返回。

    层级：① 同级 sidecar ``<file>.manifest.json``；② 父目录 ``manifest.json``；
    ③ 祖父目录 ``manifest.json``；④ 同目录其它 ``*manifest*.json``（如
    ``meta/multi_asset/futures_manifest.json``）。逐层未命中才进入下一层。
    """
    candidates = [path.with_suffix('.manifest.json'),
                  path.parent / 'manifest.json',
                  path.parent.parent / 'manifest.json']
    try:
        candidates.extend(sorted(
            item for item in path.parent.iterdir()
            if item.is_file() and item not in candidates
            and 'manifest' in item.name.lower()))
    except OSError:
        pass
    return candidates


class _ManifestIndex:
    """一次解析的 manifest 声明路径索引，回写与对账共用同一份解析结果。

    键为 :func:`_path_key` 的纯字符串归一结果，替代逐件 ``Path.resolve()``。只收录
    词法归一后能与目标相等的声明；未命中（软链、绝对路径声明、归一失败等）一律回退
    :func:`_find_entry` 的 resolve 旧逻辑，因此判定语义与产物格式保持不变。
    索引缓存的是解析对象本身：回写在原对象上就地改统计字段后，对账读到的是同一份
    已更新内容，不必再次读盘解析。
    """

    def __init__(self, root: Path) -> None:
        self.root = root
        self._lock = threading.Lock()
        self._payloads: dict[str, tuple[str, Any]] = {}
        self._missing: set[str] = set()
        self._declared: dict[str, dict[str, dict[str, Any]]] = {}
        self._filename: dict[str, dict[str, dict[str, Any]]] = {}
        self._ready: set[str] = set()
        #: 同目录其它 manifest 清单，按 ``_path_key(parent)`` 缓存（单次运行内复用）
        self._siblings: dict[str, tuple[Path, ...]] = {}

    def _read(self, manifest: Path) -> tuple[str, Any] | None:
        key = _path_key(manifest)
        if key is None:
            return None
        with self._lock:
            if key in self._payloads:
                return self._payloads[key]
            if key in self._missing:
                return None
        if not manifest.is_file():
            with self._lock:
                self._missing.add(key)
            return None
        try:
            text = manifest.read_text(encoding='utf-8')
            payload = json.loads(text)
        except (OSError, ValueError):
            with self._lock:
                self._missing.add(key)
            return None
        with self._lock:
            self._payloads[key] = (text, payload)
        return text, payload

    def _build(self, manifest: Path, payload: Any) -> None:
        key = _path_key(manifest)
        if key is None:
            return
        declared: dict[str, dict[str, Any]] = {}
        filename: dict[str, dict[str, Any]] = {}
        self._walk_declared(payload, None, declared)
        if isinstance(payload, dict) and manifest.name == 'manifest.json':
            files = payload.get('files')
            if isinstance(files, dict):
                for name, node in files.items():
                    if isinstance(node, dict) and any(
                            field in node for field in STAT_KEYS):
                        candidate = _path_key(manifest.parent / name)
                        if candidate is not None:
                            filename.setdefault(candidate, node)
        with self._lock:
            self._declared[key] = declared
            self._filename[key] = filename
            self._ready.add(key)

    def _declared_keys(self, node: dict[str, Any],
                       base: Path | None) -> list[str]:
        """一个节点可被哪几个词法归一路径命中（与 _declared_nodes 口诀一致）。"""
        if not any(name in node for name in STAT_KEYS):
            return []
        declared_path = node.get('path') or node.get('source_parquet')
        if not isinstance(declared_path, str):
            return []
        text = declared_path.replace('\\', '/')
        if text.startswith(STORE_PREFIX + '/'):
            text = text[len(STORE_PREFIX) + 1:]
        if os.path.isabs(text):
            return []
        keys: list[str] = []
        for prefix in (self.root, base, self.root.parent):
            if prefix is None:
                continue
            candidate = _path_key(prefix / text)
            if candidate is not None:
                keys.append(candidate)
        return keys

    def _walk_declared(self, value: Any, base: Path | None,
                       declared: dict[str, dict[str, Any]]) -> None:
        """递归登记声明路径，顺序与 _declared_nodes 一致（setdefault 保留首个）。"""
        if isinstance(value, dict):
            local_base = base
            declared_dir = value.get('dir')
            if isinstance(declared_dir, str):
                local_base = self.root.joinpath(*[
                    part for part in declared_dir.replace('\\', '/').split('/')
                    if part and part not in ('data', 'local_store')])
            for declared_key in self._declared_keys(value, local_base):
                declared.setdefault(declared_key, value)
            for child in value.values():
                if isinstance(child, (dict, list)):
                    self._walk_declared(child, local_base, declared)
        elif isinstance(value, list):
            for item in value:
                self._walk_declared(item, base, declared)

    def get(self, manifest: Path) -> tuple[str, Any] | None:
        """返回 ``(原文, 解析对象)``并确保索引已建；不存在/不可解析返回 ``None``。"""
        loaded = self._read(manifest)
        if loaded is None:
            return None
        key = _path_key(manifest)
        if key is not None:
            with self._lock:
                ready = key in self._ready
            if not ready:
                self._build(manifest, loaded[1])
        return loaded

    def preload(self, manifests: Iterable[Path], workers: int = 1) -> None:
        """并行预读并建索引；重复路径只处理一次。"""
        _parallel_map(self.get, list(dict.fromkeys(manifests)), workers)

    def invalidate(self, manifest: Path) -> None:
        """manifest 被外部整份重写后丢弃缓存，下次访问重新读盘。"""
        key = _path_key(manifest)
        if key is None:
            return
        parent_key = _path_key(manifest.parent)
        with self._lock:
            self._payloads.pop(key, None)
            self._missing.discard(key)
            self._declared.pop(key, None)
            self._filename.pop(key, None)
            self._ready.discard(key)
            if parent_key is not None:
                self._siblings.pop(parent_key, None)

    def _node(self, manifest: Path, target_key: str) -> dict[str, Any] | None:
        """在单个 manifest 的索引里查目标路径；未命中返回 ``None``。"""
        key = _path_key(manifest)
        if key is None or self.get(manifest) is None:
            return None
        node = (self._declared.get(key) or {}).get(target_key)
        if node is not None:
            return node
        if manifest.name == 'manifest.json':
            return (self._filename.get(key) or {}).get(target_key)
        return None

    def _sibling_manifests(self, path: Path) -> list[Path]:
        """同目录其它 ``*manifest*.json``（排序），按目录缓存。

        缓存只存目录级清单（排除 ``manifest.json``），当前文件的 sidecar 在返回时
        剔除，保证与 :func:`_manifest_candidates` 的候选集合一致。只对文件名含
        ``manifest`` 的目录项建候选并用 ``os.scandir`` 的目录项元数据判文件，避免
        对目录内全部产物逐条 ``is_file()``（行情目录可达数千条）。
        缓存只在本次索引对象内复用，不跨运行；目录内 manifest 新增或重写后由
        :meth:`invalidate` 清掉对应目录的缓存。
        """
        parent = path.parent
        parent_key = _path_key(parent)
        siblings: tuple[Path, ...] | None = None
        if parent_key is not None:
            with self._lock:
                siblings = self._siblings.get(parent_key)
        if siblings is None:
            names: list[str] = []
            try:
                with os.scandir(parent) as entries:
                    for entry in entries:
                        lowered = entry.name.lower()
                        if 'manifest' not in lowered or lowered == 'manifest.json':
                            continue
                        if not entry.is_file():
                            continue
                        names.append(entry.name)
            except OSError:
                names = []
            siblings = tuple(sorted(parent / name for name in names))
            if parent_key is not None:
                with self._lock:
                    self._siblings[parent_key] = siblings
        sidecar = path.with_suffix('.manifest.json').name.lower()
        return [item for item in siblings if item.name.lower() != sidecar]

    def find(self, rel: str) -> dict[str, Any] | None:
        """找声明 ``rel`` 的登记节点。

        先只查两个固定候选（sidecar → 父目录 ``manifest.json``），全走 O(1) 字典命中；
        两级都未命中才展开祖父目录与同目录其它 manifest。候选语义与
        :func:`_manifest_candidates` 的完整列表一致，只是把逐目录扫描推迟到必要场景。
        """
        path = self.root / rel
        target_key = _path_key(path)
        if target_key is not None:
            node = self._node(path.with_suffix('.manifest.json'), target_key)
            if node is not None:
                return node
            node = self._node(path.parent / 'manifest.json', target_key)
            if node is not None:
                return node
            node = self._node(path.parent.parent / 'manifest.json', target_key)
            if node is not None:
                return node
            for manifest in self._sibling_manifests(path):
                node = self._node(manifest, target_key)
                if node is not None:
                    return node
        # 词法归一未命中：回退 resolve 旧逻辑（软链等触盘差异仍保持旧语义）。
        return _find_entry(self.root, rel)


def _changed_data_facts(root: Path, changed: dict[str, int],
                        cache: FactsCache | None = None) -> dict[str, dict[str, Any]]:
    """对本次变更的数据件只算一次事实，供回写 / 对账 / 摘要复用（每件省 2 次 stat）。"""
    facts: dict[str, dict[str, Any]] = {}
    for rel in sorted(changed):
        if not rel.endswith(DATA_SUFFIXES) or rel.endswith('.manifest.json'):
            continue
        path = root / rel
        if path.is_file():
            facts[rel] = file_facts(path, cache)
    return facts


def _parallel_map(func: Callable[[Any], Any], items: Sequence[Any],
                  workers: int) -> list[Any]:
    """按 ``workers`` 受控并行执行 ``func``，结果顺序与 ``items`` 一致。

    ``workers <= 1`` 直接串行（保留旧行为与可复现性）；否则用线程池 ``map``，
    结果按输入顺序取回、首个异常按输入顺序抛出，不会因并行吞掉失败件。瓶颈是
    9k+ 件小 JSON 的独立读写，各件互不依赖，属 I/O 限制，线程即可迭加等待时间。
    """
    if workers <= 1 or len(items) <= 1:
        return [func(item) for item in items]
    with ThreadPoolExecutor(max_workers=workers,
                            thread_name_prefix='manifest') as pool:
        return list(pool.map(func, items))


def _refresh(root: Path, changed: dict[str, int],
             cache: FactsCache | None = None,
             facts: dict[str, dict[str, Any]] | None = None,
             workers: int = 1,
             index: _ManifestIndex | None = None) -> int:
    """把本次改动件按磁盘实测回写进各自的 manifest（sidecar 优先，其次目录级）。

    回写按目标 manifest 分组，组间写的是不同文件，可安全并行；同组的多件仍由
    单个 ``refresh_manifest_files`` 串行处理，不会并发写同一个 manifest。
    给出 ``index`` 时复用其已解析的对象（不再逐件读盘解析），回写就地更新同一份
    对象，后继对账直接读到更新后的内容。
    """
    grouped: dict[str, list[str]] = {}
    ledger_only = _quote_sidecar_ledger_only()
    for rel in sorted(changed):
        if not rel.startswith('quotes/') or not rel.endswith('.parquet'):
            continue
        # ``ledger`` 模式下行情逐件侧车整体停写（记账改由 kind 台账承接）。
        if ledger_only and _is_quote_side_rel(rel):
            continue
        # 侧车存在性不在这里逐件 stat：10k+ 件串行 is_file 实测约 5s（2026-12-11），
        # 改由 ``_refresh_one`` 在并行池里判，缺失的侧车照旧返回 0，语义不变。
        side_rel = Path(rel).with_suffix('.manifest.json').as_posix()
        grouped.setdefault(side_rel, []).append(rel)
    for rel in sorted(changed):
        # factors/ 与 meta/ 同为目录级 manifest：因子面板增量（factor_panel）写在 factors/，
        # 2026-11-20 起因未回写目录 manifest，回写校验报 rows/bytes/sha256 不符、门禁致命失败。
        # 后缀按 DATA_SUFFIXES 全收（不只 parquet）：对账核的就是这些后缀，
        # 只回写 parquet 会让 CSV 条目停在旧值（2026-12-28 treasury 10Y CSV
        # rows 5491/磁盘 5496 判致命失败）。未登记的 CSV 由回写函数静默跳过。
        if not rel.startswith(('meta/', 'factors/')) or not rel.endswith(DATA_SUFFIXES):
            continue
        parent_rel = (Path(rel).parent / 'manifest.json').as_posix()
        if (root / parent_rel).is_file():
            grouped.setdefault(parent_rel, []).append(rel)
    if 'meta/daily_index.parquet' in changed:
        grouped['meta/daily_index.manifest.json'] = ['meta/daily_index.parquet']

    def _refresh_one(item: tuple[str, list[str]]) -> int:
        manifest_rel, files = item
        manifest = root / manifest_rel
        # 存在性交给索引/``refresh_manifest_files`` 各判一次即可：缺失的侧车两边
        # 都按「无登记可回写」返回 0，这里再 stat 一遍纯属重复（10k+ 件时约 3s）。
        loaded = index.get(manifest) if index is not None else None
        if loaded is not None:
            return len(refresh_manifest_files(
                manifest, root, [root / name for name in files],
                facts_cache=cache, facts=facts, preloaded=loaded))
        return len(refresh_manifest_files(
            manifest, root, [root / name for name in files],
            facts_cache=cache, facts=facts))

    # 固定按 manifest 路径排序后再分发：结果值与串行逐组累加完全一致。
    counts = _parallel_map(_refresh_one, sorted(grouped.items()), workers)
    refreshed = sum(counts)
    if 'factors/manifest.json' in grouped:
        # 因子面板在目录 manifest 生成之后追加当日截面（同时改写自己的 manifest），
        # 只回写单件条目会让 totals 与 sidecar 的 sha256 双双落后（2026-12-01/12-02
        # 实测致命失败）。交给 factors 目录 manifest 的唯一产者整份重算。
        from src.data.factors_manifest import write_factors_manifest  # noqa: PLC0415
        write_factors_manifest(root)
        if index is not None:
            # 整份重写绕过了索引里的对象，丢弃缓存让对账重新读盘。
            index.invalidate(root / 'factors' / 'manifest.json')
    return refreshed


def _register_missing_entries(root: Path, facts: dict[str, dict[str, Any]],
                              index: _ManifestIndex) -> int:
    """把本次写盘新增、目录 manifest 尚无条目的实体表按实测补登（只追加）。

    处理范围限 ``meta/`` / ``factors/`` 的 parquet：行情件按侧车逐件登记，往
    ``quotes/`` 总账补散条目会破坏其目录级汇总口径；CSV / JSON 是审计与台账件，
    不是数据集。目标取同目录 ``manifest.json`` → 上级目录 ``manifest.json``，
    两处都没有时保持原有的「未登记」告警，不凭空造 manifest。
    """
    grouped: dict[Path, list[Path]] = {}
    for rel in sorted(facts):
        if not rel.endswith('.parquet') or not rel.startswith(('meta/', 'factors/')):
            continue
        path = root / rel
        for directory in (path.parent, path.parent.parent):
            candidate = directory / 'manifest.json'
            if candidate.is_file():
                grouped.setdefault(candidate, []).append(path)
                break
    added = 0
    for manifest, paths in sorted(grouped.items()):
        loaded = index.get(manifest)
        new = register_manifest_files(manifest, root, paths,
                                      facts=facts, preloaded=loaded)
        if not new:
            continue
        # 补登改写了 manifest，丢弃索引缓存，让对账读到更新后的内容。
        index.invalidate(manifest)
        for rel in new:
            logger.info('[daily] manifest 补登缺失条目：{}', rel)
        added += len(new)
    return added


def _summary_problems(root: Path) -> list[str]:
    """同级 manifest 汇总字段对账（只核自洽：分块求和 == 合计）。"""
    problems: list[str] = []
    quotes = root / 'quotes' / 'manifest.json'
    if quotes.is_file():
        try:
            payload = json.loads(quotes.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            payload = {}
        for kind, block in (payload.get('universe') or {}).items():
            detail = block.get('markets_detail') or {}
            if not isinstance(detail, dict) or not detail:
                continue
            for field in ('files', 'rows', 'bytes'):
                if field not in block:
                    continue
                total = sum(int(item.get(field) or 0) for item in detail.values())
                if total != int(block.get(field) or 0):
                    problems.append(
                        f'quotes/manifest.json universe.{kind}.{field} 分块和 {total} '
                        f'!= 合计 {block.get(field)}')
    factors = root / 'factors' / 'manifest.json'
    if factors.is_file():
        try:
            payload = json.loads(factors.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            payload = {}
        totals = payload.get('totals') if isinstance(payload, dict) else None
        if isinstance(totals, dict):
            entries = {name: item for name, item in (payload.get('files') or {}).items()
                       if isinstance(item, dict)}
            tables = {name: item for name, item in entries.items()
                      if item.get('kind') == 'parquet'
                      or str(name).lower().endswith('.parquet')}
            for field in ('rows', 'bytes'):
                if field in totals and sum(int(item.get(field) or 0) for item in tables.values()) != int(totals[field]):
                    problems.append(
                        f'factors/manifest.json totals.{field} 与 parquet 条目求和不符')
            for field, expected in (('parquet_files', len(tables)),
                                    ('other_files', len(entries) - len(tables))):
                if field in totals and int(totals[field] or 0) != expected:
                    problems.append(
                        f'factors/manifest.json totals.{field} 与条目数不符')
    return problems


def _verify(root: Path, changed: dict[str, int], expected: set[str],
            before: dict[tuple[str, str], dict[str, Any]],
            after: dict[tuple[str, str], dict[str, Any]],
            cache: FactsCache | None = None,
            facts: dict[str, dict[str, Any]] | None = None,
            workers: int = 1,
            index: _ManifestIndex | None = None,
            missing: Sequence[str] = ()) -> dict[str, Any]:
    """逐件核对 manifest 登记值与磁盘实测；``workers`` > 1 时受控并行。

    每件只读自己的 sidecar / 目录 manifest 与磁盘事实，件间互不依赖，可并行；
    ``_find_entry`` 与比较都是只读，共享的 ``FactsCache`` 已加锁。结果按 ``rel``
    排序聚合（``_parallel_map`` 保序），失败件逐件进 ``mismatches`` / ``unregistered``，
    与串行逐项一致。给出 ``index`` 时复用回写阶段的解析结果（含就地更新后的统计值），
    未命中仍回退旧 resolve 逻辑。
    """
    known = facts or {}
    ledger_only = _quote_sidecar_ledger_only()
    data_rels = [rel for rel in sorted(changed)
                 if rel.endswith(DATA_SUFFIXES) and not rel.endswith('.manifest.json')]

    def _verify_one(rel: str) -> tuple[str, bool, list[str], str, str]:
        """返回 ``(rel, 已登记, 不符项, 事实来源, 台账与侧车冲突)``。

        行情件优先读 kind 台账（切换 ``ledger`` 后新日期没有逐件侧车）；
        台账未登记才回退逐件侧车/目录 manifest，来源一并返回供汇总。
        """
        source = 'sidecar'
        node = None
        conflict = ''
        if _is_quote_side_rel(rel):
            node = _quote_ledger_node(root, rel)
            if node is not None:
                source = 'ledger'
                side = _find_entry(root, rel, index)
                if side is not None and _quote_sidecar_fresh(root, rel):
                    stale = [key for key in STAT_KEYS
                             if key in side and key in node and side[key] != node[key]]
                    if stale:
                        conflict = (f'{rel}:'
                                    + ','.join(f'{key}(ledger={node[key]} sidecar={side[key]})'
                                               for key in stale))
        if node is None:
            node = _find_entry(root, rel, index)
            if node is not None and not _is_quote_side_rel(rel):
                source = 'manifest'
        if node is None:
            return rel, False, [], source, conflict
        if rel in known:
            data_facts = known[rel]
        else:
            data_facts = file_facts(root / rel, cache)
        found = [f'{rel}:{key}(manifest={node[key]} disk={data_facts[key]})'
                 for key in STAT_KEYS
                 if key in node and node[key] != data_facts[key]]
        return rel, True, found, source, conflict

    mismatches: list[str] = []
    unregistered: list[str] = []
    conflicts: list[str] = []
    sources: dict[str, int] = {}
    checked = 0
    for rel, registered, found, source, conflict in _parallel_map(
            _verify_one, data_rels, workers):
        if conflict:
            conflicts.append(conflict)
        if not registered:
            unregistered.append(rel)
            continue
        checked += 1
        sources[source] = sources.get(source, 0) + 1
        mismatches.extend(found)
    if conflicts:
        logger.warning(
            '[daily] kind 台账与逐件侧车不一致 {} 件，以台账为准：{}',
            len(conflicts), conflicts[0])
    # ledger 模式下行情件既无台账又无侧车＝读侧无事实来源，属真故障，必须显式报错；
    # sidecar 模式保持既有「未登记」告警语义，不加严门禁。
    orphans = [rel for rel in unregistered
               if ledger_only and _is_quote_side_rel(rel)]
    unexpected = sorted(
        rel for rel in changed
        if rel not in expected and not rel.startswith(SIDE_PREFIXES)
        # kind 台账是派生记账（每 kind 一份 JSON），由 build / manifest 步写，
        # 不进逐件对账；不排除会被判「预期外改动」。
        and not _is_quote_kind_ledger(rel))
    added = deleted = 0
    for pair in set(before) | set(after):
        old = int((before.get(pair) or {}).get('rows') or 0)
        new = int((after.get(pair) or {}).get('rows') or 0)
        added += max(0, new - old)
        deleted += max(0, old - new)
    summary_problems = _summary_problems(root)
    missing_expected = sorted(set(missing))
    problems = (mismatches + [f'预期外改动 {rel}' for rel in unexpected]
                + [f'期望写入缺失 {rel}' for rel in missing_expected]
                + [f'台账与逐件侧车双双缺失 {rel}' for rel in orphans]
                + summary_problems)
    return {
        'added': added, 'deleted': deleted, 'problems': problems,
        'unregistered': unregistered, 'unexpected': unexpected,
        'expected_missing': missing_expected,
        'checked': checked,
        'failed': len({item.split(':')[0] for item in mismatches}),
        'mismatches': mismatches,
        'summary_problems': summary_problems,
        # 事实来源分布（ledger / sidecar / manifest）与台账-侧车冲突计数，
        # 供切换 ledger 前后核对「读侧已不再依赖逐件侧车」。
        'fact_sources': sources,
        'ledger_sidecar_conflicts': len(conflicts),
        'orphan_quotes': orphans,
    }


def _load_tail_gap_registry(root: Path) -> dict[str, Any]:
    path = root / TAIL_GAP_REGISTRY_REL
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        payload = {}
    if not isinstance(payload, dict):
        payload = {}
    if not isinstance(payload.get('pending'), dict):
        payload['pending'] = {}
    if not isinstance(payload.get('closed'), list):
        payload['closed'] = []
    return payload


#: 行情目录级总账：build 收尾回写一次；manifest 步对账前若行情又有变动则再回写。
QUOTES_MANIFEST_REL = 'quotes/manifest.json'


def _refresh_quotes_manifest(root: Path) -> bool:
    """按磁盘实测回写 ``quotes/manifest.json``（原子、幂等），返回是否真的写盘。

    build 收尾（第 4 步）已回写过一次，但其后的期货（第 6 步）等仍会追加行情行，
    总账会再落后（2026-11-27 实测 futures 登记 153,896 行 / 磁盘 153,956 行，差 +60）。
    失败只告警：交回既有汇总对账判据报差异，不把本步判死。
    """
    try:
        from src.data.local_store.build import refresh_quotes_manifest  # noqa: PLC0415

        return bool(refresh_quotes_manifest(root).get('changed'))
    except (OSError, ValueError, RuntimeError, TypeError) as exc:
        logger.error('[daily] quotes/manifest.json 回写失败（{}: {}），总账可能仍滞后',  # noqa: TRY400 - 纯搬迁，logger 经主文件转发（loguru 语义），不改文案与级别
                     type(exc).__name__, exc)
        return False


def _record_sidecar_refresh(refreshed: int, started: datetime, ended: datetime,
                            root: Path) -> None:
    """侧车 ``*.manifest.json`` 批量回写只记 1 条汇总（B）。

    逐件埋点会把 9,176 行/日写进台账，而侧车是派生记账，可由 manifest 步幂等重算；
    数据文件本身的 create/update 记账不受影响。汇总行带件数与起止时分，便于追溯。
    仅当 store 根就是正式库时记录：临时 store / ``--store-root`` 指向别处时，
    侧车本就不在正式层、不会被埋点，也就不该出现汇总行。
    """
    if refreshed <= 0 or not _in_formal_store(root):
        return
    try:
        from src.data import changelog  # noqa: PLC0415

        changelog.append_event(
            action='update',
            path='data/local_store',
            task='daily_update.sidecar_refresh',
            reason=(f'侧车 manifest 批量回写 {refreshed} 件'
                    f'（{started:%H:%M:%S}~{ended:%H:%M:%S}）；'
                    '逐件埋点按 manifest 步汇总，数据文件记账不变'),
            sha256='',
            size_bytes=None,
            dedupe_window_seconds=0,
        )
    except Exception as exc:  # noqa: BLE001 - 汇总记不上不得反噬已完成的回写
        logger.warning('[daily] 侧车回写汇总台账写入失败（{}: {}）',
                       type(exc).__name__, exc)


def _write_manifest_summary(summary: dict[str, Any]) -> Path | None:
    """把对账摘要落到 ``work/logs/manifest_reconcile_summary_<日期>.json``。

    供后继会话直接读结构化摘要（件数 / 通过失败 / 耗时 / gap / cache），不必回读
    1MB+ 全量 console 日志。落盘失败只告警，不影响已完成的回写与对账。
    """
    day = str(summary.get('date') or date.today().isoformat()).replace('-', '')
    path = WORK_LOG_DIR / f'manifest_reconcile_summary_{day}.json'
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(summary, ensure_ascii=False, indent=2),
                        encoding='utf-8')
    except OSError as exc:
        logger.warning('[daily] 对账摘要落盘失败（不影响判定）：{}', exc)
        return None
    _log_event({'event': 'manifest_reconcile_summary', 'pid': os.getpid(),
                'path': str(path), 'ok': summary.get('ok'),
                'changed_files': summary.get('changed_files'),
                'failed': (summary.get('verify') or {}).get('failed'),
                'total_s': (summary.get('timings_s') or {}).get('total')})
    return path


def _is_quote_side_rel(rel: str) -> bool:
    """是否为行情逐件文件（``quotes/<kind>/<market>/<code>.parquet``）。"""
    return rel.startswith('quotes/') and rel.endswith('.parquet')


def _quote_sidecar_fresh(root: Path, rel: str) -> bool:
    """逐件侧车是否写在该行情件之后（``ledger`` 模式下侧车只在新建时写一次）。

    侧车早于行情件＝建件时快照、不参与日更记账，不能拿来跟 kind 台账逐字段比：
    行情每天全库追加一行，按旧快照比会把 9k+ 件都算成「台账与侧车冲突」。
    """
    try:
        sidecar = (root / rel).with_suffix('.manifest.json')
        return sidecar.stat().st_mtime_ns >= (root / rel).stat().st_mtime_ns
    except OSError:
        return False


def _is_quote_kind_ledger(rel: str) -> bool:
    """是否为 kind 级台账（``quotes/<kind>/ledger.json``，派生记账，非数据表）。"""
    parts = rel.split('/')
    return (len(parts) == 3 and parts[0] == 'quotes'
            and parts[2] == 'ledger.json')


def _quote_ledger_node(root: Path, rel: str) -> dict[str, Any] | None:
    """行情件的 kind 台账条目（``rows/bytes/sha256/last_date``）；未登记返回 None。"""
    from src.data.local_store.store import quote_ledger_facts  # noqa: PLC0415

    return quote_ledger_facts(root, rel)


def _write_quote_ledgers(root: Path, facts: dict[str, dict[str, Any]]) -> dict[str, Any]:
    """ledger 模式：把本轮改动的行情逐件件写进 kind 级台账（停写侧车的承接方）。

    事实复用 manifest 步已算好的 ``rows`` / ``bytes`` / ``sha256``，不再逐件
    重哈希；台账条目 ``(bytes, mtime_ns)`` 命中上一版时整条复用。
    """
    from src.data.local_store.store import LocalQuoteStore  # noqa: PLC0415

    store = LocalQuoteStore(root)
    by_kind: dict[str, dict[str, dict[str, Any]]] = {}
    for rel, fact in facts.items():
        if not _is_quote_side_rel(rel):
            continue
        parts = rel.split('/')
        if len(parts) < 3:
            continue
        by_kind.setdefault(parts[1], {})[Path(rel).stem] = {
            'rows': fact.get('rows'), 'bytes': fact.get('bytes'),
            'sha256': fact.get('sha256'),
        }
    out: dict[str, Any] = {}
    for kind, updates in sorted(by_kind.items()):
        out[kind] = store.write_kind_ledger(kind, updates=updates)
    return out


def _quote_date_span(path: Path, column: str) -> tuple[str, str] | None:
    """行情件日期列的首末交易日；读不出返回 None（不猜）。"""
    try:
        series = pl.read_parquet(path, columns=[column])[column]
        low, high = series.min(), series.max()
    except (OSError, pl.exceptions.PolarsError):
        return None
    if low is None or high is None:
        return None
    return str(low)[:10], str(high)[:10]


def _new_quote_sidecar(root: Path, rel: str, fact: dict[str, Any]) -> dict[str, Any]:
    """为新增行情件按磁盘实测生成逐件侧车载荷（只写事实字段，语义留给产者）。"""
    path = root / rel
    columns = list(fact.get('columns') or [])
    payload: dict[str, Any] = {
        'path': rel,
        'ts_code': path.stem,
        'rows': fact.get('rows'),
        'bytes': fact.get('bytes'),
        'sha256': fact.get('sha256'),
    }
    if columns:
        payload['columns'] = columns
    date_column = next((name for name in ('date', 'trade_date') if name in columns), None)
    span = _quote_date_span(path, date_column) if date_column else None
    if span is not None:
        payload['stats'] = {
            'rows': fact.get('rows'), 'start': span[0], 'end': span[1]}
    payload['generated_at'] = datetime.now().isoformat(timespec='seconds')
    payload['note'] = ('自动补建：manifest 步按磁盘实测为新增行情件写逐件侧车；'
                       '只记 rows/bytes/sha256/columns 与 stats 的 rows/start/end，'
                       'dataset/authority/semantics 等语义字段留给产者补')
    return payload


def _create_missing_quote_sidecars(root: Path, facts: dict[str, dict[str, Any]]) -> int:
    """给本轮新增的行情件补建逐件侧车（已存在的一律不动），返回补建件数。

    ``ledger`` 模式下逐件侧车已整体停写（记账由 ``quotes/<kind>/ledger.json``
    承接），本函数同样停写：否则下一轮会把已停写/已删的侧车按本轮 changed 集
    全部补建回来，与「停写侧车」的开关语义自相矛盾。故该模式下直接跳过、零写盘。
    ``sidecar`` 模式下只补「缺失」、不改既有件；幂等，二次调用不再写盘。
    """
    if _quote_sidecar_ledger_only():
        logger.info('[daily] 行情逐件侧车停写（QUANT_QUOTES_SIDECAR_MODE=ledger）：'
                    '跳过新增件补建，记账以 kind 台账为准')
        return 0
    created = 0
    for rel in sorted(facts):
        if not _is_quote_side_rel(rel):
            continue
        sidecar = (root / rel).with_suffix('.manifest.json')
        if sidecar.exists():
            continue
        payload = _new_quote_sidecar(root, rel, facts[rel])
        text = json.dumps(payload, ensure_ascii=False, indent=2) + '\n'
        write_text_atomic(text, sidecar)
        created += 1
    return created


def _resweep_quote_sidecars(root: Path, cache: FactsCache | None, workers: int) -> int:
    """修正 quotes 侧车 ``stats`` 块里与磁盘不符的 ``rows`` / ``start`` / ``end``。

    侧车 ``stats`` 是人工登记块，行数是追加进去的、块本身没人回写：2026-12-26 实测
    10,961 件带 ``stats`` 的行情侧车里 9,165 件 ``rows`` 停在旧值、``end`` 停在
    2026-11-13（顶层 ``rows`` 已 6457 / ``stats.rows`` 6422），面板据此判断的末日
    比实际最新交易日落后 6 周。本函数按盘面实测收口：``rows`` 与事实一致即跳过
    （不读日期列、不写盘），不一致才交给 :func:`refresh_manifest_files` 重算。
    幂等，一致时零写盘。

    ``ledger`` 模式下逐件侧车已由 kind 台账（``quotes/<kind>/ledger.json``）承接，
    侧车只在新建时按实测写一次、此后不再按日同步：行情每天全库追加一行，同步
    ``stats`` 会把 9k+ 件侧车的 mtime 逐日刷新，镜像每次都要重拷整批
    （2026-12-30 实测 9,145 件修正 → 9,236 件 mtime 刷新 → 镜像 18,608 件未降）。
    故该模式下本函数直接跳过，统计口径以台账为准。
    """
    if _quote_sidecar_ledger_only():
        return 0
    sides = sorted((root / 'quotes').rglob('*.manifest.json'))

    def _one(manifest: Path) -> int:
        try:
            payload = json.loads(manifest.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            return 0
        stats = payload.get('stats')
        if not isinstance(stats, dict):
            return 0
        parquet = manifest.with_name(manifest.name.replace('.manifest.json', '.parquet'))
        if not parquet.is_file():
            return 0
        try:
            facts = file_facts(parquet, cache)
        except OSError:
            return 0
        if facts.get('rows') is not None and int(stats.get('rows') or -1) == int(facts['rows']):
            return 0
        return len(refresh_manifest_files(
            manifest, root, [parquet], facts_cache=cache,
            facts={parquet.relative_to(root).as_posix(): facts}))

    return sum(_parallel_map(_one, sides, workers))


def _step_manifest(plan: _Plan, args: argparse.Namespace,
                   state: dict[str, Any]) -> tuple[bool, str]:
    """回写本次改动件的 manifest，并做逐件对账与预期差集检查（致命步）。

    哈希/行数走 ``work/cache/manifest_facts.json`` 增量复用：``(path, size, mtime)``
    全一致才复用，任一项变化即重算；``QUANT_MANIFEST_FULL_HASH=1`` 可强制全量重算。
    复用的只是「同一文件的事实怎么取」，变更集判定与逐件对账判据均不改变。
    每件数据文件只取一次事实，回写 / 对账 / 摘要共用；侧车回写期间关闭逐件埋点，
    改为 1 条汇总（见 :func:`_record_sidecar_refresh`）。
    """
    root = plan.root
    workers = manifest_parallel_workers()
    t0 = time.perf_counter()
    # 直写盘数据集的 ledger 补登与行情总账回写都放在取变更集之前：两者都是本步
    # 的合法写盘，先做完再对账，才不会把自家写入判成「预期外改动」。
    _sync_disk_scan_ledger(root)
    t_ledger = time.perf_counter()
    cache = _manifest_facts_cache(bool(getattr(args, 'manifest_full_hash', False)))
    changed = _walk(root, plan.marker_ts)
    t_walk = time.perf_counter()
    if any(rel.startswith('quotes/') and rel.endswith('.parquet') for rel in changed):
        _refresh_quotes_manifest(root)
    # 行情总账由 build/本步回写，无逐件产者；不登记就会被判「预期外改动」
    # （2026-11-27 实测：差异 1 件 → 致命失败 exit=1）。
    plan.expected.add(QUOTES_MANIFEST_REL)
    data_facts = _changed_data_facts(root, changed, cache)
    # 新增行情件在本步内补建逐件侧车（只补缺失，不动既有件）：ledger 模式下该
    # 补建整体跳过（见 :func:`_create_missing_quote_sidecars`），记账改由 kind 台账承接。
    with suspend_changelog_recording():
        created_sidecars = _create_missing_quote_sidecars(root, data_facts)
    if created_sidecars:
        logger.info('[daily] 新增行情件补建逐件侧车 {} 件', created_sidecars)
    if _quote_sidecar_ledger_only():
        # ledger 模式：停写逐件侧车，本轮改动件的记账改由 kind 级台账承接。
        ledger = _write_quote_ledgers(root, data_facts)
        if ledger:
            logger.info('[daily] 行情 kind 台账已写：{}', ledger)
    t_facts = time.perf_counter()
    # 一次性解析本批改动件的 sidecar / 目录 manifest，回写与对账共用同一份结果：
    # 每件只解析一次、路径只做纯字符串归一，不再逐件 Path.resolve()（见 _ManifestIndex）。
    index = _ManifestIndex(root)
    manifests: list[Path] = []
    for rel in data_facts:
        path = root / rel
        manifests.append(path.with_suffix('.manifest.json'))
        manifests.append(path.parent / 'manifest.json')
    index.preload(manifests, workers)
    started = datetime.now()
    with suspend_changelog_recording():
        refreshed = _refresh(root, changed, cache, data_facts, workers=workers,
                             index=index)
    t_refresh = time.perf_counter()
    _record_sidecar_refresh(refreshed, started, datetime.now(), root)
    # 历史遗留：侧车 ``stats`` 块不随追加回写，休市档长期没有 manifest 步更没人收口。
    # 放在对账之前，同一轮就能把 rows/start/end 与盘面实测拉平；与上面的批量回写
    # 同口径挂起 changelog 逐件记录（9k+ 件逐条写盘会淹没变更流水）。
    with suspend_changelog_recording():
        stats_fixed = _resweep_quote_sidecars(root, cache, workers)
    # 新表（如地域成分 / 地域映射）此前只告警「未登记」而不入账：补登放在对账之前，
    # 本轮就能核到，且只追加缺失条目，已有条目与统计值一律不动。
    registered = _register_missing_entries(root, data_facts, index)
    report = _verify(root, changed, plan.expected, plan.coverage, _coverage(root),
                     cache, data_facts, workers=workers, index=index,
                     missing=getattr(plan, 'missing_expected', ()))
    t_verify = time.perf_counter()
    digest = _sha256_text(
        f'{rel}:'
        + (data_facts[rel]['sha256'] if rel in data_facts
           else file_facts(root / rel, cache)['sha256'])
        for rel in sorted(changed)
        if (root / rel).is_file())
    for rel in report['unregistered']:
        logger.warning('[daily] 未登记（manifest 无该件条目）：{}', rel)
    remaining, _ = _plan_gaps(_coverage(root), plan.latest, plan.data_types,
                              plan.codes, args.max_gap_days)
    known_unserved, remaining = _split_known_unserved(root, remaining)
    known_source_lag, remaining = _split_source_lag(root, remaining)
    if known_unserved:
        logger.info('[daily] 已知源端未服务缺口 {} 个（不计缺口，登记见 {}）',
                    len(known_unserved), UNSERVED_REL)
    if known_source_lag:
        logger.info('[daily] 已登记源端滞后缺口 {} 个（tail_gap_pending source_lag，'
                    '标注为「已登记待源端」不计未登记真缺口，登记见 {}）',
                    len(known_source_lag), TAIL_GAP_REGISTRY_REL)
    if remaining:
        logger.warning('[daily] 仍有缺口 {} 个（采集侧无新增/未服务，按 DG-35 不再复跑，'
                       '需补请另开批次）', len(remaining))
    state.update(changed=changed, report=report, digest=digest)
    cache.save()
    t_end = time.perf_counter()
    detail = (f'变更 {len(changed)} 件 | manifest 回写 {refreshed} 条 | '
              f'新建侧车 {created_sidecars} 件 | '
              f'侧车 stats 修正 {stats_fixed} 件 | '
              f'补登 {registered} 条 | '
              f"+{report['added']:,}/-{report['deleted']:,} 行 | 差异 {len(report['problems'])} | "
              f'哈希 重算 {cache.recomputed}/复用 {cache.hits} | 并发 {workers}')
    if report['problems']:
        detail += ' | ' + '；'.join(report['problems'][:3])
    try:
        cache_bytes = cache.path.stat().st_size
    except OSError:
        cache_bytes = None
    summary = {
        'schema': 1,
        'generated_at': datetime.now().isoformat(timespec='seconds'),
        'date': plan.latest.isoformat(),
        'workers': workers,
        'changed_files': len(changed),
        'data_files': len(data_facts),
        'refresh': {'manifests': refreshed, 'registered': registered},
        'verify': {
            'checked': report['checked'],
            'passed': report['checked'] - report['failed'],
            'failed': report['failed'],
            'mismatch_count': len(report['mismatches']),
            'unregistered_count': len(report['unregistered']),
            'unexpected_count': len(report['unexpected']),
            'expected_missing_count': len(report['expected_missing']),
            'summary_problem_count': len(report['summary_problems']),
            'problems': report['problems'][:200],
            'problems_truncated': max(0, len(report['problems']) - 200),
            'unregistered': report['unregistered'][:200],
            'unexpected': report['unexpected'][:200],
            'mismatches': report['mismatches'][:200],
        },
        'rows': {'added': report['added'], 'deleted': report['deleted']},
        'gap': {
            'remaining': len(remaining),
            'known_unserved': len(known_unserved),
            'known_source_lag': len(known_source_lag),
            'remaining_sample': [
                {k: item.get(k) for k in ('data_type', 'ts_code', 'local_end')}
                for item in remaining[:10]],
        },
        'timings_s': {
            'ledger_sync': round(t_ledger - t0, 2),
            'walk': round(t_walk - t_ledger, 2),
            'facts_hash': round(t_facts - t_walk, 2),
            'refresh': round(t_refresh - t_facts, 2),
            'verify': round(t_verify - t_refresh, 2),
            'digest_and_gap': round(t_end - t_verify, 2),
            'total': round(t_end - t0, 2),
        },
        'cache': {
            'path': cache.path.as_posix(),
            'bytes': cache_bytes,
            'hits': cache.hits,
            'misses': cache.misses,
            'recomputed': cache.recomputed,
        },
        'digest': digest,
        'ok': not report['problems'],
    }
    _write_manifest_summary(summary)
    return not report['problems'], detail


def _step_backup() -> tuple[bool, str]:
    code = _run_module([sys.executable, str(ROOT / 'tools' / 'backup_critical_assets.py')],
                       '不可重建资产备份')
    return code == 0, f'rc={code}'


def _step_mirror_sync(plan: _Plan) -> tuple[bool, str]:
    """数据镜像同步 + 两仓对账（非致命）：镜像落后当场补齐，补齐后仍不一致才告警。

    ``data/local_store``、``reports``、``_backup/snapshots`` 在备份仓是 ``.gitignore``
    的磁盘镜像，git 范围的对账看不到；只靠人工 ``--sync`` 时，重建大量分片后很容易
    整批漏同步（2026-12-19 实测备份侧落后 75 个文件）。本步带 ``--sync`` 跑一次对账：
    镜像范围内缺失/落后当场 ``copy2`` 并复算，git 跟踪文件的缺失/落后/只在备份侧
    与补齐后仍不一致的镜像文件才判失败，清单由对账工具写 ``work/logs/``。

    非致命（在 ``WARNING_STEP_KEYS`` 内）：命中差异记 warning 并进入收尾摘要的
    失败列表，不改日更退出码。2026-12-29 起镜像分两档：原始件每日判定，可重建派生物
    只在压实日同步（非压实日派生物记 ``deferred`` 并返回 ok），压实失败与原始件差异
    仍走 warning 通道。
    """
    proc = subprocess.run(
        [sys.executable, str(ROOT / 'tools' / 'backup_consistency_check.py'),
         '--json', '--sync'],
        cwd=str(ROOT), capture_output=True, text=True,
        encoding='utf-8', errors='replace')
    if proc.returncode == 3:
        return False, '已有备份在进行（backup.lock），本步未执行'
    if proc.returncode == 2:
        tail = (proc.stderr or proc.stdout or '').strip().splitlines()
        return False, f'镜像同步未跑通 rc={proc.returncode}：{tail[-1][:200] if tail else "无输出"}'
    try:
        payload = json.loads(proc.stdout)
    except ValueError:
        tail = (proc.stderr or proc.stdout or '').strip().splitlines()
        return False, f'对账输出不可解析：{tail[-1][:200] if tail else "无输出"}'
    copied = payload.get('copied', 0)
    if proc.returncode == 0:
        if payload.get('compaction_due'):
            return True, (f'镜像补齐 {copied} 个文件；派生物压实完成'
                          f'（{payload.get("compaction_reason", "?")}，水位戳已回写）')
        deferred = payload.get('deferred', 0)
        if deferred:
            stale = payload.get('compaction_stale_days', -1)
            age = (f'，距上次压实 {stale} 天'
                   if isinstance(stale, int) and stale >= 0 else '')
            failure = payload.get('compaction_last_failure') or {}
            if failure.get('failed_at'):
                # 压实失败次日 compaction_due 回到 not_due，输出若不做区分，
                # 「失败后的等待」与健康降档长得一样（红线②）。持续显式告警，
                # 直到压实真正成功清掉 last_failure。
                detail = (f'镜像补齐 {copied} 个文件；上次压实失败于 '
                          f'{failure.get("failed_at", "?")}'
                          f'（{failure.get("reason", "?")}），'
                          f'派生物 {deferred} 件仍未压实{age}；'
                          '压实日（间隔或本周最后交易日）将重试')
                logger.warning('[daily] 数据镜像同步告警：{}', detail)
                return False, detail
            return True, (f'镜像补齐 {copied} 个文件；派生物 {deferred} 件未到压实期'
                          f'（周期 {payload.get("compaction_interval_days", 0)} 天{age}，'
                          '跳过、不判落后）')
        return True, f'镜像补齐 {copied} 个文件，两仓一致'
    residual = list(payload.get('mirror_residual') or [])[:5]
    git_extra = list(payload.get('git_extra') or [])[:5]
    detail = (f"原始件缺失 {payload.get('raw_missing_count', 0)} / "
              f"落后 {payload.get('raw_behind_count', 0)}；"
              f"派生物缺失 {payload.get('derived_missing_count', 0)} / "
              f"落后 {payload.get('derived_behind_count', 0)}；"
              f"git 缺失 {payload.get('git_missing_count', 0)} / "
              f"落后 {payload.get('git_behind_count', 0)} / "
              f"只在备份侧 {payload.get('git_extra_count', 0)}；"
              f"镜像补齐 {copied} / 补后仍不一致 {payload.get('mirror_residual_count', 0)}")
    if payload.get('compaction_due'):
        # 压实失败必须显式点名，不得与「未到压实日」混为一谈（红线②）。
        detail = f"派生物压实失败（{payload.get('compaction_reason', '?')}）：" + detail
    samples = f"；样例 {', '.join([*git_extra, *residual])}" if (git_extra or residual) else ''
    detail += f"{samples}；清单 {payload.get('report_path', '?')}"
    logger.warning('[daily] 数据镜像同步告警：{}', detail)
    return False, detail


#: gate_<日>.json ``version_audit.stale`` 的派生表 → 日更链内可重建它的步骤键。
#: 依据 ``src.data.data_version.DERIVED_TABLES`` 注册表逐表核对各 producer 在
#: ``STEP_PLAN`` 命令字典里的实际落点（2027-01-02）：换手率派生随本地行情构建、
#: ETF 候选池随 pool 周更、分层表随 universe_layers 周更。不在映射内的表
#: （如 research_inputs/analysis_monthly）不在日更链内，只能研究工具手工重建。
GATE_STALE_TABLE_TO_STEP: dict[str, str] = {
    'meta/multi_asset/etf_pool.parquet': 'pool',
    'meta/breadth/breadth_daily.parquet': 'breadth',
    'meta/breadth/breadth_ma_daily.parquet': 'breadth_ma',
    'factors/stock_turnover.parquet': 'build',
    'meta/st/st_intervals.parquet': 'st',
    'meta/universe/layers/l5_pool.parquet': 'universe_layers',
    'meta/state/state_vector_daily.parquet': 'state_vector',
}


def _gate_resume_hint_from_report(payload: dict) -> str:
    """从已解析的 ``gate_<日>.json`` 生成精确续跑建议（纯函数，便于测试）。

    12-29 实测教训：gate 判 ``stale_two_days`` 失败后人工尾段整体重跑多花 369s，
    root cause 是「落后表未重建 → 人工整段重跑」。这里把 ``version_audit.stale``
    映射到日更链内的重建步骤，按 ``STEP_PLAN`` 顺序取最早步骤给出
    ``--resume-from`` 命令——resume-from 语义是从该步跑至尾段，天然覆盖
    「重建落后表 + 复验 gate」，并自动跳过 backup/consistency 等与重建无关的前序。
    """
    audit = (payload.get('checks') or {}).get('version_audit') or {}
    stale = [str(name) for name in (audit.get('stale') or [])]
    if not stale:
        return ''
    order = [spec[0] for spec in STEP_PLAN]
    mapped: dict[str, str] = {}
    outside: list[str] = []
    for table in stale:
        step = GATE_STALE_TABLE_TO_STEP.get(table)
        if step is None or step not in order:
            outside.append(table)
        else:
            mapped.setdefault(step, table)
    two_days = (audit.get('stale_two_days') or {}).get('tables') or []
    suffix = '；其中连续两日落后：' + '，'.join(
        sorted({str(name) for name in two_days})) if two_days else ''
    if not mapped:
        return (f'；stale 表均不在日更链内（{", ".join(outside)}），'
                f'无自动续跑建议，请人工处理{suffix}')
    steps = sorted(mapped, key=order.index)
    pair = '，'.join(f'{table}→{step}' for step, table in
                     sorted(mapped.items(), key=lambda kv: order.index(kv[0])))
    outside_note = f'；链外表（人工处理）：{", ".join(outside)}' if outside else ''
    return (f'；精确续跑：python tools/daily_update.py '
            f'--resume-from {steps[0]}（重建 {pair}）{outside_note}{suffix}')


def _gate_resume_hint(plan: _Plan) -> str:
    """读取当日 ``gate_<日>.json`` 生成续跑建议；报告缺失或不可解析返回空串。"""
    gate_path = ROOT / 'artifacts' / 'data_gate' / f'gate_{plan.latest:%Y%m%d}.json'
    try:
        payload = json.loads(gate_path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return ''
    try:
        return _gate_resume_hint_from_report(payload)
    except Exception:  # noqa: BLE001 - 建议生成失败不得影响 gate 判定本身
        return ''


def _step_gate(plan: _Plan) -> tuple[bool, str]:
    """每日数据门禁：同进程调用 ``tools/daily_data_gate.py``。

    判据、落盘与退出码口径完全不变（仍写 ``artifacts/data_gate/gate_<日>.json``、
    仍以 0/1 决定成败）；只把子进程改成同进程调用，使本轮 ``quality_gate``
    已加载的行情整帧能经共享扫描缓存直接复用，不再重读同一批 parquet。
    """
    from tools import daily_data_gate as module

    label = '每日数据门禁'
    buffer = io.StringIO()
    started = time.perf_counter()
    try:
        with redirect_stdout(buffer):
            code = module.main(['--store-root', str(plan.root)])
    except SystemExit as exc:  # argparse 不会触发，保底与子进程退出码同口径
        code = int(exc.code or 1)
    except Exception as exc:  # noqa: BLE001 - 与子进程崩溃同口径：记失败
        _step_metrics().note_call(label, time.perf_counter() - started)
        return False, f'门禁未跑通：{type(exc).__name__}: {exc}'
    _step_metrics().note_call(label, time.perf_counter() - started)
    _append_console(label, 'stdout', buffer.getvalue())
    detail = f'rc={code}'
    if code != 0:
        # 失败时给出精确续跑建议（stale 表 → 重建步骤 → --resume-from），
        # 替代 12-29 那种人工尾段整体重跑（实测多花 369s）。
        detail += _gate_resume_hint(plan)
    return code == 0, detail


def _step_backup_gate_artifacts() -> tuple[bool, str]:
    """门禁产物补备（非致命）：把 ``artifacts/data_gate/**`` 按备份资产口径补备。

    ``gate`` 步在 ``backup`` 之后才写 ``gate_<日>.json``，备份里永远缺当日版本，
    次日校验必然报「源与备份不一致」。这里复用 ``backup_critical_assets`` 的清单
    口径与复制实现补备该目录并就地更新 manifest；只写备份目录、不写 data/。
    失败（目录为空、manifest 缺失、复制异常）只返回 False 记 warning，
    不改变 ``gate`` 自身的判定与日更退出码。
    """
    try:
        from tools import backup_critical_assets as module
        payload = module.backup_gate_artifacts(ROOT, module.DEFAULT_DEST)
    except Exception as exc:  # noqa: BLE001 - 非致命步，任何异常只记 warning
        return False, f'门禁产物补备失败：{type(exc).__name__}: {exc}'
    return True, (f"补备 {payload['file_count']} 个门禁产物 / "
                  f"{payload['total_bytes']} B → {module.DEFAULT_DEST}")


def _step_token_flush() -> tuple[bool, str]:
    """token 流水队列补写（非致命）：``token_pending.jsonl`` → 仓库账本，并镜像副本。

    幂等：同一 ``date + task_id`` 重复执行只判 ``duplicate``，不新增行；队列清空后
    再跑仍为 0 行。账本不可写时只告警不改日更退出码（与 ``ledger_gate`` 同一通道）。
    """
    from tools import token_log_append as token_log

    try:
        result = token_log.flush_pending(token_log.DEFAULT_LOG)
    except (OSError, ValueError) as exc:
        return False, f'token 流水补写失败：{exc}'
    detail = (f"排队 {result['pending']} 行 → 补写 {result['flushed']} 行，"
              f"剩余 {result['remaining']} 行")
    return result['remaining'] == 0, detail


def _step_backup_consistency(plan: _Plan) -> tuple[bool, str]:
    """两仓一致性对账（非致命告警步）：增量比对 SHA256，落后或缺失即告警。

    清单由 ``tools/backup_consistency_check.py`` 写入 ``work/logs/``；本步只读，
    不改日更退出码，命中差异时由 ``_run_steps`` 记入 ``failed_noncritical``，
    再沿收尾体检的 warning 通道汇总（与 ``ledger_gate`` 同一通道）。对账默认走
    ``work/cache/.backup_verify_manifest.json`` 基线（size+mtime 未变即复用，
    只重算变化文件），要全量复核时手工加 ``--full``。
    """
    # 日更这步只查 git 跟踪范围（--no-mirror）：镜像目录 data/local_store 每天写近万
    # 文件，而真正的镜像同步在 ops_chain 07 backup 之后，跑在同步前只会看到「落后」
    # 假告警且耗时 200s+。带镜像的全量对账挪到镜像同步后执行（见 ops_daily_chain）。
    proc = subprocess.run(
        [sys.executable, str(ROOT / 'tools' / 'backup_consistency_check.py'),
         '--json', '--no-mirror'],
        cwd=str(ROOT), capture_output=True, text=True,
        encoding='utf-8', errors='replace')
    if proc.returncode == 0:
        return True, '两仓逐文件 SHA256 一致'
    if proc.returncode == 2:
        tail = (proc.stderr or proc.stdout or '').strip().splitlines()
        return False, f'对账未跑通 rc={proc.returncode}：{tail[-1][:200] if tail else "无输出"}'
    try:
        payload = json.loads(proc.stdout)
    except ValueError:
        tail = (proc.stderr or proc.stdout or '').strip().splitlines()
        return False, f'对账输出不可解析：{tail[-1][:200] if tail else "无输出"}'
    detail = (f"落后 {payload.get('behind_count', 0)} / 缺失 {payload.get('missing_count', 0)}"
              f" / 只在备份侧 {payload.get('extra_count', 0)}"
              f"；清单 {payload.get('report_path', '?')}")
    logger.warning('[daily] 两仓一致性告警：{}', detail)
    return False, detail
