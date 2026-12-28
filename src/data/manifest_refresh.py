#!/usr/bin/env python3

"""写盘后按磁盘实测回写 manifest 统计字段（通用实现）。

背景：多个产者在写正式表后不刷新同目录 manifest 的登记值，``rows`` / ``bytes`` /
``sha256`` 停在旧值，``tools/manifest_tool.py --check`` 读到的是过期登记，人工
核对也会被带偏。``src/data/st_history.py::refresh_manifest_files`` 已解决
``meta/st`` 一处，但只认「files 是 list、条目自带相对 store 根的 path」这一种
布局；本模块把它推广到现有的四种布局：

1. ``files`` 是 list，条目自带相对 store 根的 ``path``（meta/factors、meta/events）；
2. ``files`` 是 list，条目 ``path`` 只有文件名、目录由顶层 ``dir`` 给出
   （meta/anomalies）；
3. 顶层自述（``path`` + 统计字段），同目录另用 ``sibling_tables.files`` 记账
   另一张表（meta/breadth）；
4. 顶层自述但路径写在 ``files.parquet`` 里（meta/industry_pit）。

判定方式统一：**递归找出所有「声明了该文件且带统计字段」的节点**，命中即按磁盘
重算。只改统计字段（``rows`` / ``bytes`` / ``sha256`` / 已有的 ``columns`` /
``cols`` / ``date_range``），其余人工字段（``level`` / ``semantics`` /
``produced_by`` / ``authority`` / ``registered_reason`` / ``local_adjustments``
等）原样保留——本模块不写登记内容，也不新增条目：manifest 里没有该文件时保持
沉默（``required=True`` 时才报错），避免把「漏登记」伪装成「已登记」。

写盘走 :func:`src.data.atomic_write.write_text_atomic`（DG-9）；逐个登记节点比对
统计字段，全部与磁盘实测一致时既不序列化也不落盘，因此重复调用幂等，不会在
``logs/data_changelog.csv`` 里留下空记录，也不会把 10k+ 件侧车整体重写一遍。

用法（一次性回写，产物与产者解耦时用）::

    python -m src.data.manifest_refresh \\
        --manifest meta/events/manifest.json --file meta/events/events.parquet
"""

from __future__ import annotations

import argparse
import csv
import functools
import json
import os
import re
from pathlib import Path
from typing import TYPE_CHECKING, Any, Iterable

import polars as pl
from loguru import logger

from src.data.atomic_write import recent_write_facts, write_text_atomic
from src.utils.hashing import sha256_file

if TYPE_CHECKING:  # pragma: no cover - 仅类型标注
    from src.data.hash_cache import FactsCache

#: 视为「统计字段」的键：节点至少要带一个，才算声明了该文件的登记条目。
STAT_KEYS = ('rows', 'bytes', 'sha256', 'columns', 'cols', 'date_range')
#: 回写时无条件重算的键。
ALWAYS_KEYS = ('rows', 'bytes', 'sha256')
#: 目录级 ``totals`` 汇总块的键：一律由 ``files`` 条目现算，不手写、不增量累加。
TOTALS_KEYS = ('parquet_files', 'other_files', 'rows', 'bytes')


def recompute_totals(payload: dict[str, Any]) -> list[str]:
    """按 ``files`` 条目现算 ``totals``，返回被改写的键（无变化返回空列表）。

    ``totals`` 是 factors 这类目录级汇总块（parquet 件数 / 其它件数 / 行数 /
    字节数）。条目在生成后被别的步骤增删或回写时，手写值或增量累加都会与条目
    失配（2026-12-01/12-02 日更因 totals 落后判致命失败），故所有写路径都调用
    本函数整块重算。只在 ``files`` 是逐文件名字典且 ``totals`` 已带汇总键时生效，
    别的布局（``files`` 为整数、无 totals）原样不动。
    """
    files = payload.get('files')
    totals = payload.get('totals')
    if not isinstance(files, dict) or not isinstance(totals, dict):
        return []
    if not any(key in totals for key in TOTALS_KEYS):
        return []
    entries = [(name, item) for name, item in files.items() if isinstance(item, dict)]
    parquet = [(name, item) for name, item in entries
               if item.get('kind') == 'parquet' or str(name).lower().endswith('.parquet')]
    computed = {
        'parquet_files': len(parquet),
        'other_files': len(entries) - len(parquet),
        'rows': sum(int(item.get('rows') or 0) for _, item in parquet),
        'bytes': sum(int(item.get('bytes') or 0) for _, item in parquet),
    }
    changed: list[str] = []
    for key in TOTALS_KEYS:
        if key in totals and totals[key] != computed[key]:
            totals[key] = computed[key]
            changed.append(key)
    return changed
#: ``date_range`` 未登记 ``date_column`` 时按此顺序找日期列（与 manifest_tool 同序）。
DATE_COLUMNS = (
    'trade_date', 'date', 'end_date', 'ex_date', 'start_date', 'effective_date',
    'in_date', 'out_date', 'coverage_start', 'record_date', 'period', 'pay_date',
    'publish_date',
)
STORE_PREFIX = 'data/local_store'
#: CSV 表头里可能出现的日期列名（中英文），与 ``DATE_COLUMNS`` 一起用于识别日期列。
CSV_EXTRA_DATE_COLUMNS = ('日期', '日期列', 'date_col', 'trade_dt')
_DATE_TEXT_RE = re.compile(r'^(\d{4})[-/]?(\d{2})[-/]?(\d{2})')


def _as_day(text: str) -> str | None:
    """把 ``2026-12-25`` / ``20261225`` / ``2026/12/25`` 归一成 ISO 日；非日期返回 ``None``。"""
    match = _DATE_TEXT_RE.match(str(text).strip())
    if match is None:
        return None
    return f'{match.group(1)}-{match.group(2)}-{match.group(3)}'


def csv_date_column(path: Path, columns: list[str]) -> str | None:
    """挑出 CSV 的可识别日期列：先认已知列名，再认「首列整列都是日期写法」。

    只按列名或首列内容判定；认不出返回 ``None``，由调用方留空并写 note，不猜。
    """
    known = {name.lower() for name in DATE_COLUMNS + CSV_EXTRA_DATE_COLUMNS}
    for name in columns:
        if name.strip().lower() in known:
            return name
    if not columns:
        return None
    first = columns[0]
    sample: list[str] = []
    try:
        with path.open('r', encoding='utf-8-sig', newline='') as handle:
            for index, row in enumerate(csv.reader(handle)):
                if index == 0:
                    continue
                sample.append(row[0] if row else '')
                if len(sample) >= 50:
                    break
    except (OSError, UnicodeDecodeError, csv.Error):
        return None
    values = [item for item in sample if item.strip()]
    if values and all(_as_day(item) for item in values):
        return first
    return None


def csv_date_bounds(path: Path, column: str) -> list[str] | None:
    """CSV 日期列的最小 / 最大日；整列都解析不出日期时返回 ``None``（不猜）。"""
    values: list[str] = []
    try:
        with path.open('r', encoding='utf-8-sig', newline='') as handle:
            for row in csv.DictReader(handle):
                day = _as_day(row.get(column) or '')
                if day is not None:
                    values.append(day)
    except (OSError, UnicodeDecodeError, csv.Error):
        return None
    if not values:
        return None
    return [min(values), max(values)]


def file_facts(path: Path, cache: FactsCache | None = None) -> dict[str, Any]:
    """按磁盘实测取 rows / bytes / sha256 / columns（非 parquet 按文本表处理）。

    ``cache`` 给出时按 ``(path, size, mtime_ns)`` 复用已算事实：三项全一致才命中，
    任一项变化即重算（判据见 :mod:`src.data.hash_cache`）。
    """
    stat = path.stat()
    # 同进程刚经由 atomic_write 写过：size + mtime_ns 完全一致即可直接复用
    # 写盘时算出的 sha/rows/columns，省掉一次全量重读。跨进程写盘不命中，
    # 仍走下面的缓存/实测路径，判据不变。
    written = recent_write_facts(path, stat)
    if written and written.get('rows') is not None and written.get('columns') is not None:
        return {
            'bytes': int(stat.st_size),
            'sha256': str(written['sha256']),
            'rows': int(written['rows']),
            'columns': list(written['columns']),
        }
    if cache is not None:
        cached = cache.get(path, stat)
        if cached is not None:
            return cached
    facts: dict[str, Any] = {
        'bytes': stat.st_size,
        'sha256': sha256_file(path),
        'rows': None,
        'columns': None,
    }
    suffix = path.suffix.lower()
    if suffix == '.parquet':
        lazy = pl.scan_parquet(str(path))
        facts['columns'] = list(lazy.collect_schema().names())
        facts['rows'] = int(lazy.select(pl.len()).collect().item())
    elif suffix in ('.csv', '.tsv'):
        # 按 csv 模块逐条记录计数：字段内含换行/引号时行数与列数才与消费方一致，
        # 与 tools/manifest_tool.py::_csv_data_rows 同口径（首行视为表头）。
        with path.open('r', encoding='utf-8-sig', newline='') as handle:
            records = list(csv.reader(handle))
        facts['columns'] = [c.strip() for c in records[0]] if records else []
        facts['rows'] = max(len(records) - 1, 0)
    if cache is not None:
        cache.put(path, stat, facts)
    return facts


def _resolve(raw: str, store_root: Path, base: Path | None) -> Path:
    text = str(raw).strip().replace('\\', '/')
    if text.startswith(STORE_PREFIX + '/'):
        return store_root.joinpath(*text[len(STORE_PREFIX) + 1:].split('/'))
    candidate = Path(text)
    if candidate.is_absolute() or (len(text) > 1 and text[1] == ':'):
        return candidate
    if base is not None and ('/' not in text or (base / text).exists()):
        return base / text
    return store_root.joinpath(*[part for part in text.split('/') if part])


def _path_key(path: Path | str) -> str | None:
    """纯字符串路径键（绝对化 + 大小写归一），不触盘；失败返回 ``None``。"""
    try:
        return os.path.normcase(os.path.abspath(os.fspath(path)))
    except (OSError, ValueError):
        return None


@functools.lru_cache(maxsize=32768)
def _real_key(text: str) -> str | None:
    """软链兜底用的 ``resolve()`` 归一键，按路径字符串缓存。

    ``_same`` 在每个登记节点 × 每个待回写文件上都要判一次相等，而 ``resolve()``
    在 Windows 上是 ``_getfinalpathname`` 系统调用：2026-12-28 实测 21 万次相等判定
    触发 56 万次 syscall、吃掉 manifest 回写段 186 s（全段 199 s）。路径字符串集合
    在一轮内很小（变更件 + 登记条目），缓存后每条路径只解析一次，判定语义不变。
    """
    try:
        return os.path.normcase(str(Path(text).resolve()))
    except (OSError, ValueError):
        return None


def _same(left: Path, right: Path) -> bool:
    try:
        left_key = _path_key(left)
        if left_key is not None and left_key == _path_key(right):
            return True
        left_real = _real_key(os.fspath(left))
        right_real = _real_key(os.fspath(right))
        if left_real is not None and left_real == right_real:
            return True
        return str(left.absolute()).lower() == str(right.absolute()).lower()
    except OSError:
        return str(left.absolute()).lower() == str(right.absolute()).lower()


def _declared_path(node: dict[str, Any]) -> str | None:
    for key in ('path', 'source_parquet'):
        value = node.get(key)
        if isinstance(value, str) and value.lower().endswith(
                ('.parquet', '.csv', '.tsv', '.json', '.txt')):
            return value
    files = node.get('files')
    if isinstance(files, dict):
        value = files.get('parquet')
        if isinstance(value, str):
            return value
    return None


def _candidates(data: dict[str, Any], store_root: Path) -> list[tuple[dict[str, Any], str | None, Path | None]]:
    """递归收集 (节点, 同名键, 该层的目录基准)，含顶层自身。"""
    out: list[tuple[dict[str, Any], str | None, Path | None]] = [(data, None, store_root)]

    def walk(node: dict[str, Any], base: Path | None) -> None:
        declared_dir = node.get('dir')
        if isinstance(declared_dir, str):
            base = _resolve(declared_dir, store_root, base)
        for key, value in node.items():
            if isinstance(value, dict):
                out.append((value, key, base))
                walk(value, base)
            elif isinstance(value, list):
                for item in value:
                    if isinstance(item, dict):
                        out.append((item, None, base))
                        walk(item, base)

    walk(data, store_root)
    return out


def _declares(node: dict[str, Any], fallback: str | None, target: Path,
              store_root: Path, base: Path | None,
              target_key: str | None = None) -> bool:
    if not any(key in node for key in STAT_KEYS):
        return False
    declared = _declared_path(node)
    if declared is not None:
        resolved = _resolve(declared, store_root, base)
        # 快路径：纯字符串归一相等即命中（同一路径字符串必然 resolve 到同一处）；
        # 不等时仍走 _same 的 resolve 兜底，保留软链等旧语义。
        if target_key is not None and _path_key(resolved) == target_key:
            return True
        if _same(resolved, target):
            return True
    # ``files`` 以文件名为键的同目录写法：键名即声明（自带 path 的条目按 path 判，不走这里）
    return 'path' not in node and 'source_parquet' not in node \
        and bool(fallback) and fallback == target.name


def _date_bounds(path: Path, column: str) -> list[str] | None:
    if path.suffix.lower() in ('.csv', '.tsv'):
        return csv_date_bounds(path, column)
    try:
        series = pl.read_parquet(path, columns=[column])[column]
        low, high = series.min(), series.max()
    except (OSError, pl.exceptions.PolarsError):
        return None
    if low is None or high is None:
        return None
    return [str(low)[:10], str(high)[:10]]


def _resolve_date_column(node: dict[str, Any], columns: list[str]) -> str | None:
    """登记的 ``date_column`` 仍在列里就用它，否则取第一个已知日期列。"""
    column = node.get('date_column')
    if isinstance(column, str) and column in columns:
        return column
    return next((name for name in DATE_COLUMNS if name in columns), None)


def _apply(node: dict[str, Any], path: Path, facts: dict[str, Any]) -> list[str]:
    """按磁盘实测更新一个登记节点的统计字段，返回实际改动的键。"""
    changed: list[str] = []
    for key in ALWAYS_KEYS:
        value = facts.get(key)
        if value is None:
            continue
        if node.get(key) != value:
            node[key] = value
            changed.append(key)
    columns = facts.get('columns')
    if columns is None:
        return changed
    if 'columns' in node and list(node['columns']) != columns:
        node['columns'] = columns
        changed.append('columns')
    if 'cols' in node and node['cols'] != len(columns):
        node['cols'] = len(columns)
        changed.append('cols')
    if 'date_range' in node:
        column = _resolve_date_column(node, columns)
        if column is not None:
            bounds = _date_bounds(path, column)
            if bounds is not None and list(node['date_range']) != bounds:
                node['date_range'] = bounds
                changed.append('date_range')
    if 'min_trade_date' in node or 'max_trade_date' in node:
        changed += _apply_trade_date_bounds(node, path, columns)
    stats_node = node.get('stats')
    if isinstance(stats_node, dict):
        changed += _apply_stats_block(stats_node, path, facts)
    return changed


def _apply_stats_block(node: dict[str, Any], path: Path,
                       facts: dict[str, Any]) -> list[str]:
    """回写嵌套 ``stats`` 块里随追加漂移的 ``rows`` / ``start`` / ``end``。

    行情侧车的 ``stats`` 是人工登记块（``dup_dates`` / ``date_sorted`` /
    ``null_cells`` 等质量字段），追加行不会自动改它：2026-12-26 实测 10,961 件带
    ``stats`` 的行情侧车里 9,165 件 ``rows`` 停在旧值、``end`` 停在 2026-11-13，
    面板读到的末日与实际最新交易日相差 6 周。这里只重算随行数漂移的三项；质量
    字段留给产者，逐件重扫会让 manifest 步退化成全库重扫。
    """
    changed: list[str] = []
    rows = facts.get('rows')
    if rows is not None and node.get('rows') != rows:
        node['rows'] = rows
        changed.append('stats.rows')
    if 'start' not in node and 'end' not in node:
        return changed
    columns = facts.get('columns') or []
    column = _resolve_date_column(node, columns)
    bounds = _date_bounds(path, column) if column is not None else None
    if bounds is None:
        return changed
    low, high = bounds
    for key, value in (('start', low), ('end', high)):
        if key in node and node[key] != value:
            node[key] = value
            changed.append(f'stats.{key}')
    return changed


def _apply_trade_date_bounds(node: dict[str, Any], path: Path,
                             columns: list[str]) -> list[str]:
    """按磁盘实测刷新 ``min_trade_date`` / ``max_trade_date``，返回改动的键。"""
    column = _resolve_date_column(node, columns)
    bounds = _date_bounds(path, column) if column is not None else None
    if bounds is None:
        return []
    changed: list[str] = []
    low, high = bounds
    for key, value in (('min_trade_date', low), ('max_trade_date', high)):
        if key in node and node[key] != value:
            node[key] = value
            changed.append(key)
    return changed


def _dump_indent(text: str) -> int:
    for line in text.splitlines()[1:]:
        if line.strip():
            return len(line) - len(line.lstrip(' '))
    return 2


def _dump_payload(payload: dict[str, Any], original: str) -> str:
    """按原文缩进序列化，并在原文以换行结尾时补齐换行（逐字节比对用）。"""
    text = json.dumps(payload, ensure_ascii=False, indent=_dump_indent(original))
    if original.endswith('\n') and not text.endswith('\n'):
        text += '\n'
    return text


def refresh_manifest_files(manifest_path: Path | str, store_root: Path | str,
                           written: Iterable[Path | str], *,
                           required: bool = False,
                           facts_cache: FactsCache | None = None,
                           facts: dict[str, dict[str, Any]] | None = None,
                           preloaded: tuple[str, dict[str, Any]] | None = None,
                           ) -> list[str]:
    """把本次写盘的正式文件按磁盘实测回写进指定 manifest。

    ``manifest_path`` 不存在时直接返回空列表（测试用的临时 store 不凭空造登记）；
    ``required=True`` 时，manifest 存在但找不到某文件的登记条目即抛错——那属于
    漏登记，不是「无需回写」。返回实际命中并重算的路径（相对 ``store_root``）。

    ``facts`` 可把调用方已算好的 ``{相对 store 根的路径: file_facts 结果}`` 直接
    传进来复用，省掉一次 ``stat`` + 重算；未命中的文件仍按磁盘实测计算，判据不变。
    ``preloaded`` 给出 ``(原文, 解析对象)`` 时直接复用（批量回写免二次读盘解析），
    解析对象就地更新后由调用方共享给对账；给定时不再检查文件是否存在。
    """
    target = Path(manifest_path)
    if preloaded is not None:
        original, payload = preloaded
    else:
        if not target.is_file():
            return []
        original = target.read_text(encoding='utf-8')
        payload = json.loads(original)
    if not isinstance(payload, dict):
        raise TypeError(f'{target} 顶层不是 JSON 对象，无法回写统计字段')
    root = Path(store_root)
    nodes = _candidates(payload, root)
    refreshed: list[str] = []
    mutated = False
    for item in written:
        path = Path(item)
        rel = path.relative_to(root).as_posix() if path.is_relative_to(root) else str(path)
        known = facts.get(rel) if facts else None
        file_facts_data = known if known is not None else file_facts(path, facts_cache)
        target_key = _path_key(path)
        hits = [node for node, fallback, base in nodes
                if _declares(node, fallback, path, root, base, target_key)]
        if not hits:
            if required:
                raise RuntimeError(
                    f'{target} 没有 {rel} 的登记条目，本次写盘无法回写；'
                    '请先补登记再写盘（DG-3）')
            continue
        for node in hits:
            if _apply(node, path, file_facts_data):
                mutated = True
        refreshed.append(rel)
    if not refreshed:
        return []
    # 条目被回写后目录级 totals 必须同轮重算，否则汇总与条目求和不符。
    if recompute_totals(payload):
        mutated = True
    # 逐节点比对统计字段：全部与磁盘一致时连序列化都不做（10k+ 件侧车下
    # json.dumps 本身就是主要开销），更不落盘。
    if mutated:
        text = _dump_payload(payload, original)
        if text != original:
            write_text_atomic(text, target)
    return refreshed


#: 补登条目固定写入的 ``note``：说明该条目不是产者手写，而是登记步按磁盘实测补的。
REGISTER_NOTE = '自动补登：manifest 原无该件条目，由登记步按磁盘实测写入统计字段'


def _fill_csv_date_range(entry: dict[str, Any], path: Path, note: str) -> None:
    """给非 parquet 条目补 ``date_range``：认得出日期列就登记，认不出留空并改 note。

    只按列名 / 首列内容识别日期列，不猜（猜错会让 check 的 date_range 核对永久报假）。
    """
    columns = list(entry.get('columns') or [])
    column = csv_date_column(path, columns) if columns else None
    bounds = csv_date_bounds(path, column) if column else None
    if column and bounds:
        entry['date_column'] = column
        entry['date_range'] = bounds
    else:
        entry['note'] = f'{note}；日期列未识别，date_range 留空（不猜）'


def _entry_for(path: Path, rel: str, data: dict[str, Any], note: str) -> dict[str, Any]:
    """按磁盘实测事实生成一条补登条目；非 parquet 另补可识别的 ``date_range``。"""
    entry: dict[str, Any] = {
        'path': rel,
        'rows': data.get('rows'),
        'bytes': data.get('bytes'),
        'sha256': data.get('sha256'),
    }
    if data.get('columns') is not None:
        entry['columns'] = list(data['columns'])
    entry['note'] = note
    if path.suffix.lower() == '.csv':
        _fill_csv_date_range(entry, path, note)
    return entry


def register_manifest_files(manifest_path: Path | str, store_root: Path | str,
                            paths: Iterable[Path | str], *,
                            facts_cache: FactsCache | None = None,
                            facts: dict[str, dict[str, Any]] | None = None,
                            note: str = REGISTER_NOTE,
                            preloaded: tuple[str, dict[str, Any]] | None = None,
                            ) -> list[str]:
    """把磁盘上尚未登记的文件按实测**追加**进 manifest，返回本次新增的相对路径。

    与 :func:`refresh_manifest_files` 的分工：后者只改已有条目的统计值，本函数只补
    缺条目。判定与写入口径：

    * 已声明即跳过：命中任何嵌套节点（含 ``files`` 以文件名为键的写法）都不新增，
      避免同一文件出现两条登记；
    * 文件不存在即跳过：不写「登记了路径、磁盘上没有」的脏条目；
    * 幂等：同一批重复调用第二次起返回空列表，且不重写文件（与回写同口径，
      内容无变化不落盘）；
    * ``files`` 只支持 list / dict 两种容器；顶层自述（无 ``files`` 容器，如
      ``meta/breadth``）不追加，交其产者维护。

    ``facts`` 可复用调用方已算好的 ``{相对 store 根路径: file_facts 结果}``。
    """
    target = Path(manifest_path)
    if preloaded is not None:
        original, payload = preloaded
    else:
        if not target.is_file():
            return []
        original = target.read_text(encoding='utf-8')
        payload = json.loads(original)
    if not isinstance(payload, dict):
        raise TypeError(f'{target} 顶层不是 JSON 对象，无法补登条目')
    container = payload.get('files')
    if not isinstance(container, (list, dict)):
        return []
    root = Path(store_root)
    nodes = _candidates(payload, root)
    added: list[str] = []
    appended: set[str] = set()
    for item in paths:
        path = Path(item)
        if not path.is_file():
            continue
        if not isinstance(container, list) and path.parent != target.parent:
            # files 字典布局以文件名为键、只覆盖本目录；子目录件补进来会与同名文件冲突。
            continue
        target_key = _path_key(path)
        if target_key is not None and target_key in appended:
            continue
        if any(_declares(node, fallback, path, root, base, target_key)
               for node, fallback, base in nodes):
            continue
        rel = path.relative_to(root).as_posix() if path.is_relative_to(root) else str(path)
        known = facts.get(rel) if facts else None
        data = known if known is not None else file_facts(path, facts_cache)
        entry = _entry_for(path, rel, data, note)
        if isinstance(container, list):
            container.append(entry)
        else:
            container[path.name] = {k: v for k, v in entry.items() if k != 'path'}
        if target_key is not None:
            appended.add(target_key)
        added.append(rel)
    if not added:
        return []
    # 补登加了条目，totals 必须跟着条目现算，不得停在补登前的值。
    recompute_totals(payload)
    text = _dump_payload(payload, original)
    if text != original:
        write_text_atomic(text, target)
    return added


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='按磁盘实测回写 manifest 统计字段')
    parser.add_argument('--store-root', default=None, help='local_store 根（默认按项目定位）')
    parser.add_argument('--manifest', required=True, help='manifest 路径，相对 store 根或绝对路径')
    parser.add_argument('files', nargs='+', help='要回写的文件，相对 store 根或绝对路径')
    args = parser.parse_args(argv)

    if args.store_root:
        root = Path(args.store_root)
    else:
        from src.data.local_store.paths import default_store_root

        root = default_store_root()
    manifest = Path(args.manifest)
    if not manifest.is_absolute():
        manifest = root / manifest
    written = [Path(item) if Path(item).is_absolute() else root / item for item in args.files]
    missing = [str(path) for path in written if not path.is_file()]
    if missing:
        logger.error('文件不存在：{}', missing)
        return 2
    before = manifest.read_bytes() if manifest.is_file() else b''
    refreshed = refresh_manifest_files(manifest, root, written, required=True)
    after = manifest.read_bytes() if manifest.is_file() else b''
    logger.info('已回写 {} 条 -> {}', len(refreshed), manifest)
    for rel in refreshed:
        logger.info('  - {}', rel)
    logger.info('manifest 内容有变化' if before != after
                else 'manifest 内容无变化（登记值与磁盘一致）')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
