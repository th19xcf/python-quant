#!/usr/bin/env python3
r"""数据地图 / 文件地图生成器（``docs/数据地图.md`` / ``.csv`` / ``docs/文件地图.md``）。

用途：让新会话不必逐个打开 ``manifest.json`` 摸底，一张表即可查到
「表名 / 相对路径 / 行数 / 列（dtype）/ 推断主键 / date 列起止 / 分区 / 更新时间 /
manifest sha」，并能按主题或列名反查路径。

口径（写清来源，避免与体检、快照各写一套）：

- **表单元**：按 ``data/local_store/**/manifest.json`` 的目录归属划分，每份 parquet
  归到「最深的祖先 manifest 目录」；目录内 parquet 数超过 :data:`MAX_FILES_PER_TABLE`
  的按月/按标的族折叠为一行（路径写成目录），否则逐文件一行；
- **行数**：优先取 manifest 登记值（``rows`` / ``files[*].rows``），缺失时才读 parquet
  页脚 ``num_rows``；仍缺记 ``unknown``；
- **date 起止**：优先读页脚列统计 min/max（不读数据页），统计缺失回落 manifest 登记区间；
- **列与 dtype**：取该表最多 :data:`SCHEMA_SAMPLE` 个文件的 schema 并集（只读页脚 schema）；
- **主键**：按代码列 × 日期列的启发式推断，财务三表等显式登记在
  :data:`PRIMARY_KEY_OVERRIDES`；推断不出写 ``—``，不猜；
- **更新时间 / manifest sha**：只取 manifest 内的登记值，不取文件系统 mtime；
- **manifest 级指纹**：按路径排序的 ``路径 + manifest 内 sha + 登记行数 + schema 签名``
  有序序列取一次 sha256（前 16 位）写进地图头部。**不存 parquet 内容哈希、不重算
  parquet 数据页**：``--check`` 只读 manifest JSON 与页脚 schema，毫秒级比对，
  可抓「数据重写（sha 变）/ schema 加列（签名变）/ 表新增或消失（路径集合变）」；
- **幂等**：输出不含生成时刻与运行期易变字段，连跑两次逐字节一致；
- **覆盖度自检**：报告「已纳入 parquet 数 / 磁盘 parquet 总数」，未纳入的逐目录给原因。

只读约束：本脚本不写 ``data/**``，只写 ``docs/`` 下两张地图（``--apply`` 时，
且仅在内容变化时落盘）。

用法::

    python tools/build_data_map.py              # 只打印摘要，不落盘
    python tools/build_data_map.py --apply      # 生成两张地图
    python tools/build_data_map.py --check      # 比对地图与当前 manifest/目录树，漂移即非零退出
"""

from __future__ import annotations

import argparse
import csv
import difflib
import hashlib
import io
import json
import re
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import pyarrow.parquet as pq  # noqa: E402

STORE_REL = Path('data') / 'local_store'
DATA_MAP_MD = ROOT / 'docs' / '数据地图.md'
DATA_MAP_CSV = ROOT / 'docs' / '数据地图.csv'
FILE_MAP_MD = ROOT / 'docs' / '文件地图.md'
ENTRYPOINTS = ROOT / 'config' / 'tools_entrypoints.json'

#: 这些目录不是正式数据表（回滚快照 / 回测运行产物），不纳入数据地图。
EXCLUDE_PARTS: tuple[str, ...] = ('_backup', 'backtest_runs')
#: 一个表族允许的最大文件数，超过就按月/按标的折叠成一行。
MAX_FILES_PER_TABLE = 40
#: 每张表读取 schema 的文件数上限（取文件名的前 N 个，保证确定性）。
SCHEMA_SAMPLE = 3
#: 覆盖度目标（未达标时脚本在摘要里明确写「未达标」）。
COVERAGE_TARGET = 0.95
#: 写出下限：纳入数低于上一版登记数的该比例时拒绝写出（防截断覆盖）。
WRITE_FLOOR_RATIO = 0.9
#: 从已落盘地图头部解析「已纳入 X / 磁盘 Y 个 parquet」。
_COVERAGE_RE = re.compile(r'已纳入 ([\d,]+) / 磁盘 ([\d,]+) 个 parquet')

#: 日期列候选（按优先级）；命中即用于起止与主键推断。
DATE_COLUMNS: tuple[str, ...] = (
    'trade_date', 'date', 'end_date', 'ann_date', 'ex_date', 'signal_date',
    'publish_time', 'event_date', 'list_date', 'delist_date', 'in_date',
    'out_date', 'session_date', 'start_date', 'as_of', 'ts',
)
#: 标的列候选。
CODE_COLUMNS: tuple[str, ...] = (
    'ts_code', 'code', 'symbol', 'index_code', 'fund_code', 'sec_code',
)
#: 显式主键登记（表名后缀匹配，避免同一启发式在财务表上推错）。
PRIMARY_KEY_OVERRIDES: dict[str, tuple[str, ...]] = {
    'income': ('ts_code', 'end_date'),
    'balance': ('ts_code', 'end_date'),
    'cashflow': ('ts_code', 'end_date'),
    'fina_indicator': ('ts_code', 'end_date'),
    'stock_shares': ('ts_code', 'start_date'),
}
#: 主题归类：按相对路径前缀命中，未命中的归「其他」。
THEMES: tuple[tuple[str, tuple[str, ...]], ...] = (
    ('行情', ('quotes/',)),
    ('因子面板', ('factors/',)),
    ('财务', ('meta/financials',)),
    ('指数与行业', ('meta/index_', 'meta/industry')),
    ('估值', ('meta/index_valuation', 'meta/valuation')),
    ('分红与公司行为', ('meta/dividend', 'meta/fund_corporate')),
    ('日历', ('meta/trading_calendar', 'meta/calendar')),
    ('名录与交易状态', ('meta/st', 'meta/suspension', 'meta/limit',
                        'meta/universe', 'meta/stock_basic', 'meta/fund_basic',
                        'meta/clean', 'meta/anomalies', 'meta/registry')),
    ('事件', ('meta/events',)),
    ('两融与宏观', ('meta/margin', 'meta/macro')),
    ('候选池', ('meta/pools', 'meta/multi_asset')),
    ('宽度与状态', ('meta/breadth', 'meta/state')),
    ('研究输入', ('meta/research_inputs',)),
)

#: dtype 缩写（长名压短，便于一行放下列清单）。
_DTYPE_MAP: dict[str, str] = {
    'string': 'str', 'large_string': 'str', 'utf8': 'str',
    'int64': 'i64', 'int32': 'i32', 'int16': 'i16', 'int8': 'i8',
    'uint64': 'u64', 'uint32': 'u32',
    'double': 'f64', 'float': 'f32', 'halffloat': 'f16',
    'bool': 'bool', 'null': 'null',
    'date32[day]': 'date', 'date64[ms]': 'date',
}


@dataclass
class TableUnit:
    """数据地图的一行（一张表或一个分区族）。"""

    name: str
    path: str
    files: list[Path] = field(default_factory=list)
    rows: int | None = None
    rows_manifest: int | None = None
    bytes_total: int = 0
    columns: list[tuple[str, str]] = field(default_factory=list)
    primary_key: str = '—'
    date_col: str = ''
    date_min: str = ''
    date_max: str = ''
    partitions: str = ''
    updated_at: str = ''
    manifest_sha: str = ''
    theme: str = '其他'
    schema_sig: str = ''

    def fingerprint_line(self) -> str:
        rows = '' if self.rows_manifest is None else str(self.rows_manifest)
        return (f'{self.path}\t{self.manifest_sha}\t{rows}\t'
                f'{self.schema_sig}\t{self.bytes_total}')

    def to_csv_row(self) -> dict[str, str]:
        return {
            '主题': self.theme,
            '表名': self.name,
            '路径': self.path,
            '行数': '' if self.rows is None else str(self.rows),
            '行数_manifest': ('' if self.rows_manifest is None
                              else str(self.rows_manifest)),
            '字节数': str(self.bytes_total),
            '文件数': str(len(self.files)),
            '分区': self.partitions,
            '推断主键': self.primary_key,
            '日期列': self.date_col,
            'date_min': self.date_min,
            'date_max': self.date_max,
            '更新时间': self.updated_at,
            'manifest_sha': self.manifest_sha,
            'schema_sig': self.schema_sig,
            '列数': str(len(self.columns)),
            '列与dtype': ', '.join(f'{n}:{t}' for n, t in self.columns),
        }


# ---------------------------------------------------------------- 发现与归属

def _is_excluded(rel: Path) -> bool:
    return any(part in EXCLUDE_PARTS for part in rel.parts)


def _walk_parquet(store: Path) -> list[Path]:
    files = [p for p in store.rglob('*.parquet')
             if not _is_excluded(p.relative_to(store))]
    return sorted(files)


def _walk_manifests(store: Path) -> dict[Path, dict[str, Any]]:
    out: dict[Path, dict[str, Any]] = {}
    for path in sorted(store.rglob('manifest.json')):
        rel = path.relative_to(store)
        if _is_excluded(rel):
            continue
        try:
            out[path.parent] = json.loads(path.read_text(encoding='utf-8'))
        except (OSError, json.JSONDecodeError):
            out[path.parent] = {}
    return out


def _owner_of(parquet: Path, manifest_set: set[Path]) -> Path | None:
    """最近的祖先 manifest 目录（逐级上溯，避免 47×N 全量比较）。"""
    for parent in parquet.parents:
        if parent in manifest_set:
            return parent
    return None


def _iter_nodes(node: Any) -> list[Any]:
    out: list[Any] = []
    stack = [node]
    while stack:
        current = stack.pop()
        if isinstance(current, dict):
            out.append(current)
            stack.extend(current.values())
        elif isinstance(current, list):
            stack.extend(current)
    return out


def _declared_files(mdir: Path, data: dict[str, Any],
                    store: Path) -> tuple[set[Path], dict[str, dict[str, Any]]]:
    """manifest 内登记的 parquet（按目录相对 / 存储相对两种写法解析）。

    返回（存在的绝对路径集合, 文件名 → {sha256, rows} 登记值）。
    """
    paths: set[Path] = set()
    meta: dict[str, dict[str, Any]] = {}
    for node in _iter_nodes(data):
        text = node.get('path')
        if not isinstance(text, str) or not text.lower().endswith('.parquet'):
            continue
        name = text.replace('\\', '/').strip()
        for candidate in (mdir / name, store / name, ROOT / name):
            try:
                resolved = candidate.resolve()
            except OSError:
                continue
            if resolved.is_file() and (resolved.parent == mdir
                                       or mdir in resolved.parents):
                paths.add(resolved)
                sha = node.get('sha256')
                rows = node.get('rows')
                meta[resolved.name] = {
                    'sha256': sha if isinstance(sha, str) else '',
                    'rows': rows if isinstance(rows, int) else None,
                }
                break
    return paths, meta


def _manifest_time(data: dict[str, Any]) -> str:
    for key in ('generated_at', 'built_at', 'updated_at', 'registered_at'):
        value = data.get(key)
        if isinstance(value, str) and value:
            return value
    return ''


def _manifest_range(data: dict[str, Any]) -> tuple[str, str]:
    for key in ('date_range', 'range'):
        value = data.get(key)
        if isinstance(value, list) and len(value) == 2:
            return str(value[0]), str(value[1])
        if isinstance(value, dict):
            start = value.get('start') or value.get('min') or value.get('date_min')
            end = value.get('end') or value.get('max') or value.get('date_max')
            if start and end:
                return str(start), str(end)
    start = data.get('date_min') or data.get('coverage_start')
    end = data.get('date_max') or data.get('coverage_end') or data.get('max_date')
    if start and end:
        return str(start), str(end)
    if data.get('as_of'):
        return str(data['as_of']), str(data['as_of'])
    return '', ''


def _manifest_rows(data: dict[str, Any]) -> int | None:
    value = data.get('rows')
    if isinstance(value, int):
        return value
    counting = data.get('counting')
    if isinstance(counting, dict) and isinstance(counting.get('rows'), int):
        return counting['rows']
    return None


# ---------------------------------------------------------------- parquet 元数据

def _short_dtype(dtype: str) -> str:
    if dtype in _DTYPE_MAP:
        return _DTYPE_MAP[dtype]
    for prefix, short in (('timestamp', 'ts'), ('decimal', 'dec'),
                          ('date32', 'date'), ('date64', 'date')):
        if dtype.startswith(prefix):
            return short
    return dtype


def _schema(paths: list[Path]) -> list[tuple[str, str]]:
    columns: dict[str, str] = {}
    for path in paths[:SCHEMA_SAMPLE]:
        try:
            schema = pq.ParquetFile(path).schema_arrow
        except (OSError, ValueError):
            continue
        for item in schema:
            columns.setdefault(item.name, _short_dtype(str(item.type)))
    return list(columns.items())


def _schema_sig(columns: list[tuple[str, str]]) -> str:
    payload = '|'.join(f'{name}:{dtype}' for name, dtype in columns)
    return hashlib.sha256(payload.encode('utf-8')).hexdigest()[:16]


def _stat_text(value: Any) -> str:
    if value is None:
        return ''
    if isinstance(value, str):
        return value[:19]
    if hasattr(value, 'isoformat'):
        return str(value.isoformat())[:19]
    return str(value)


def _stat_range(path: Path, column: str) -> tuple[str, str]:
    """用页脚列统计取 min/max；统计缺失时返回空串。"""
    try:
        meta = pq.ParquetFile(path).metadata
        index = list(meta.schema.names).index(column)
    except (OSError, ValueError):
        return '', ''
    low = ''
    high = ''
    for group in range(meta.num_row_groups):
        stats = meta.row_group(group).column(index).statistics
        if stats is None or not stats.has_min_max:
            return '', ''
        for value in (stats.min, stats.max):
            text = _stat_text(value)
            if not text:
                continue
            low = text if not low or text < low else low
            high = text if not high or text > high else high
    return low, high


def _measure(unit: TableUnit) -> None:
    """缺 manifest 登记值时，读页脚元数据补行数与 date 起止（不读数据页）。"""
    rows = 0
    low = ''
    high = ''
    for path in unit.files:
        try:
            rows += pq.ParquetFile(path).metadata.num_rows
        except (OSError, ValueError):
            rows = -1
            break
        if unit.date_col:
            col_low, col_high = _stat_range(path, unit.date_col)
            if not col_low:
                continue
            low = col_low if not low or col_low < low else low
            high = col_high if not high or col_high > high else high
    if rows >= 0 and unit.rows is None:
        unit.rows = rows
    if unit.date_col and low and not unit.date_min:
        unit.date_min, unit.date_max = low[:10], high[:10]


# ---------------------------------------------------------------- 组装表单元

def _detect_date_col(columns: list[tuple[str, str]]) -> str:
    names = [name for name, _ in columns]
    return next((hint for hint in DATE_COLUMNS if hint in names), '')


def _detect_key(unit: TableUnit, name: str) -> str:
    stem = Path(name).stem
    for suffix, key in PRIMARY_KEY_OVERRIDES.items():
        if stem.endswith(suffix):
            return ' + '.join(key)
    names = [c for c, _ in unit.columns]
    code = next((c for c in CODE_COLUMNS if c in names), '')
    date = next((c for c in DATE_COLUMNS if c in names), '')
    if code and date:
        return f'{code} + {date}'
    return code or date or '—'


def _partition_label(files: list[Path]) -> str:
    if len(files) == 1:
        return '单文件'
    stems = sorted({p.stem for p in files})
    if all('_' in s and len(s.rsplit('_', 1)[-1]) == 6
           and s.rsplit('_', 1)[-1].isdigit() for s in stems):
        return '按月分区'
    if all('_' in s and len(s.rsplit('_', 1)[-1]) == 4
           and s.rsplit('_', 1)[-1].isdigit() for s in stems):
        return '按年分区'
    if len(stems) <= 12:
        return '按标的/分表'
    return f'多文件（{len(files)}）'


def _theme_of(rel: str) -> str:
    probe = rel + '/'
    for theme, prefixes in THEMES:
        if any(probe.startswith(prefix) for prefix in prefixes):
            return theme
    return '其他'


def _group_by_dir(files: list[Path]) -> dict[Path, list[Path]]:
    groups: dict[Path, list[Path]] = {}
    for path in files:
        groups.setdefault(path.parent, []).append(path)
    return groups


def _unit_meta(unit: TableUnit, meta: dict[str, dict[str, Any]],
               man_rows: int | None) -> None:
    declared = [meta.get(p.name, {}) for p in unit.files]
    shas = [str(item.get('sha256') or '') for item in declared]
    total = 0
    for path in unit.files:
        try:
            total += path.stat().st_size
        except OSError:
            continue
    unit.bytes_total = total
    if len(unit.files) == 1:
        unit.manifest_sha = (shas[0][:16] if shas[0] else '')
        unit.rows_manifest = (declared[0].get('rows')
                              if declared[0].get('rows') is not None
                              else man_rows)
        return
    unit.rows_manifest = man_rows
    joined = '|'.join(sorted(sha for sha in shas if sha))
    unit.manifest_sha = hashlib.sha256(joined.encode()).hexdigest()[:16] if joined else ''


def build_units(store: Path, light: bool = False) -> tuple[list[TableUnit],
                                                          dict[str, str]]:
    """返回（表单元，未纳入原因）。light=True 时不读页脚元数据（供 --check）。"""
    manifests = _walk_manifests(store)
    manifest_dirs = sorted(manifests)
    manifest_set = set(manifest_dirs)
    owned: dict[Path, list[Path]] = {mdir: [] for mdir in manifest_dirs}
    uncovered: dict[str, str] = {}
    for path in _walk_parquet(store):
        owner = _owner_of(path, manifest_set)
        if owner is None:
            rel_dir = path.parent.relative_to(store).as_posix()
            uncovered[rel_dir] = ('候选隔离区（_staging，不进正式地图）'
                                  if rel_dir.startswith('_staging')
                                  else '无目录级 manifest')
        else:
            owned[owner].append(path)

    units: list[TableUnit] = []
    for mdir in manifest_dirs:
        files = owned[mdir]
        if not files:
            continue
        data = manifests[mdir]
        declared, meta = _declared_files(mdir, data, store)
        declared &= set(files)
        man_rows = _manifest_rows(data)
        man_start, man_end = _manifest_range(data)
        updated_at = _manifest_time(data)
        start = len(units)
        if declared and len(files) <= MAX_FILES_PER_TABLE:
            for path in sorted(declared):
                units.append(TableUnit(
                    name=path.stem, path=path.relative_to(store).as_posix(),
                    files=[path], updated_at=updated_at, partitions='单文件'))
            leftover = sorted(set(files) - declared)
        else:
            leftover = files
        for parent, group in sorted(_group_by_dir(leftover).items()):
            rel = parent.relative_to(store).as_posix()
            units.append(TableUnit(name=rel, path=rel, files=group,
                                   updated_at=updated_at,
                                   partitions=_partition_label(group)))
        for unit in units[start:]:
            _fill_manifest_fields(unit, meta, man_rows, man_start, man_end,
                                  updated_at, set(unit.files) == set(files))

    for unit in units:
        unit.theme = _theme_of(unit.path)
        unit.columns = _schema(sorted(unit.files))
        unit.date_col = _detect_date_col(unit.columns)
        unit.schema_sig = _schema_sig(unit.columns)
        unit.rows = unit.rows_manifest
        unit.primary_key = _detect_key(unit, unit.name)
        if not light:
            _measure(unit)
    units.sort(key=lambda u: (u.theme, u.name, u.path))
    return units, uncovered


def _fill_manifest_fields(unit: TableUnit, meta: dict[str, dict[str, Any]],
                          man_rows: int | None, man_start: str, man_end: str,
                          updated_at: str, covers_all: bool) -> None:
    """目录级 rows/区间只在「该单元等于整个 manifest 目录」时套用，避免张冠李戴。"""
    _unit_meta(unit, meta, man_rows if covers_all else None)
    unit.updated_at = unit.updated_at or updated_at
    if len(unit.files) == 1 and man_start and man_end:
        unit.date_min, unit.date_max = man_start, man_end


# ---------------------------------------------------------------- 渲染

def _fingerprint(units: list[TableUnit]) -> str:
    ordered = sorted(units, key=lambda u: u.path)
    payload = '\n'.join(unit.fingerprint_line() for unit in ordered)
    return hashlib.sha256(payload.encode('utf-8')).hexdigest()[:16]


def _coverage(store: Path, units: list[TableUnit]) -> tuple[int, int]:
    covered = {p for unit in units for p in unit.files}
    total = set(_walk_parquet(store))
    return len(covered), len(total)


def _fmt_int(value: int | None) -> str:
    return 'unknown' if value is None else f'{value:,}'


def _render_md(units: list[TableUnit], uncovered: dict[str, str],
               covered: int, total: int, fingerprint: str) -> str:
    # 磁盘上一张 parquet 都没有 = 未验证，不能按 100% 判「达标」
    ratio = covered / total if total else 0.0
    state = '达标' if ratio >= COVERAGE_TARGET else '未达标'
    lines = [
        '# 数据地图（自动生成，勿手改）',
        '',
        '> 生成器：`python tools/build_data_map.py --apply`；校验：`--check`。',
        '> 口径：只读 `data/local_store/**/manifest.json` 与 parquet 页脚 schema/统计；'
        '一行 = 一张表或一个分区族。',
        f'> 覆盖度自检：已纳入 {covered:,} / 磁盘 {total:,} 个 parquet'
        f'（{ratio:.1%}，目标 ≥{COVERAGE_TARGET:.0%}，{state}）。',
        f'> manifest 指纹：`{fingerprint}`（按路径排序的 `路径 + manifest sha +'
        ' 登记行数 + schema 签名 + 文件字节合计` 序列取 sha256 前 16 位；'
        '`--check` 只读 manifest、页脚 schema 与文件大小，不扫数据页、不重算内容哈希，'
        '毫秒级）。',
        '> 幂等：输出不含生成时刻，连跑两次逐字节一致。',
        '',
        '## 一、主题索引',
        '',
        '| 主题 | 表数 | 表名 → 路径 |',
        '|---|---|---|',
    ]
    by_theme: dict[str, list[TableUnit]] = {}
    for unit in units:
        by_theme.setdefault(unit.theme, []).append(unit)
    for theme, group in by_theme.items():
        cells = '<br>'.join(f'`{u.name}` → `{u.path}`' for u in group)
        lines.append(f'| {theme} | {len(group)} | {cells} |')
    lines += ['', '## 二、列名反查', '',
              '| 列名 | 出现表数 | 表（最多列 6 张） |', '|---|---|---|']
    col_index: dict[str, list[str]] = {}
    for unit in units:
        for name, _ in unit.columns:
            col_index.setdefault(name, []).append(unit.name)
    for name in sorted(col_index):
        tables = col_index[name]
        shown = ', '.join(f'`{t}`' for t in sorted(tables)[:6])
        more = f' 等 {len(tables)} 张' if len(tables) > 6 else ''
        lines.append(f'| `{name}` | {len(tables)} | {shown}{more} |')
    lines += ['', '## 三、逐表清单']
    for theme, group in by_theme.items():
        lines += ['', f'### {theme}（{len(group)} 张）', '',
                  '| 表名 | 路径 | 行数 | 文件数 | 分区 | 推断主键 | date 起止 |'
                  ' 更新时间 | manifest sha | 列（dtype） |',
                  '|---|---|---|---|---|---|---|---|---|---|']
        for u in group:
            span = f'{u.date_min} ~ {u.date_max}' if u.date_min else 'unknown'
            cols = ', '.join(f'{n}:{t}' for n, t in u.columns) or 'unknown'
            lines.append(
                f'| `{u.name}` | `{u.path}` | {_fmt_int(u.rows)} |'
                f' {len(u.files)} | {u.partitions} | {u.primary_key} | {span} |'
                f' {u.updated_at or "unknown"} | {u.manifest_sha or "—"} |'
                f' {cols} |')
    lines += ['', '## 四、未纳入的 parquet', '']
    if uncovered:
        lines += ['| 目录 | 原因 |', '|---|---|']
        for rel, reason in sorted(uncovered.items()):
            lines.append(f'| `{rel}` | {reason} |')
    else:
        lines.append('无：磁盘上每个 parquet 都归到某份目录级 manifest。')
    lines.append('')
    return '\n'.join(lines)


def _render_csv(units: list[TableUnit]) -> str:
    buffer = io.StringIO()
    fields = list(TableUnit(name='', path='').to_csv_row())
    writer = csv.DictWriter(buffer, fieldnames=fields, lineterminator='\n')
    writer.writeheader()
    for unit in units:
        writer.writerow(unit.to_csv_row())
    return buffer.getvalue()


# ---------------------------------------------------------------- 文件地图

def _registry_counts() -> tuple[int, int]:
    if not ENTRYPOINTS.is_file():
        return 0, 0
    data = json.loads(ENTRYPOINTS.read_text(encoding='utf-8'))
    official = len(data.get('official_entrypoints', []))
    legacy = sum(len(g.get('scripts', [])) for g in data.get('legacy_groups', []))
    return official, legacy


#: 文件地图的目录行：(目录, 用途, 是否入库, 谁写, 保留/清理规则, 规则文件条目)。
FILE_MAP_ROWS: tuple[tuple[str, str, str, str, str, str], ...] = (
    ('src/', '业务代码：采集、构建、派生、回测、API/UI；唯一写 data/ 的实现层',
     '是', '开发（单测 + mypy 门禁）', '只随功能改；禁止当草稿区',
     '00-core §三；project_rules「配置项必须被消费」'),
    ('tools/', '可执行入口：正式入口对外、legacy 只被内部调用',
     '是', '开发（入口注册表）', '新增脚本必须登记 config/tools_entrypoints.json',
     '00-core §三；dispatch-template §A ⑬'),
    ('tests/', 'pytest 用例与夹具', '是', '开发',
     '随改动补用例；禁止提交真实数据大文件',
     'project_rules「规则落地与门禁」'),
    ('docs/', '定版口径、研究结论、治理解释、可复现证据', '是',
     '各任务会话', '只收准入四类；运行产物/明细表/一次性脚本一律迁出',
     'docs-content.md R19'),
    ('docs/evidence/', '按主题+日期的证据归档（对拍 JSON、判决、复跑命令）', '是',
     '各任务会话', '同主题当天只放一份；明细 CSV 随目录；≤5 MB/件',
     'docs-content.md §一④；dispatch-template §D'),
    ('work/', '运行期临时件、日志、可再生成中间产物、冻结件（oos_forward/预注册）',
     '否（默认忽略）', '各任务会话',
     '临时件可随时丢弃；需入库的报告必须迁到 docs/evidence/；交接写 work/handoff.md',
     'task-scheduling.md；dispatch-template §D'),
    ('data/', '本地权威数据根（唯一数据来源）', '否（不入库）', 'src/ 下写入脚本',
     '禁止删除/清空/删后重建；只追加、覆盖单文件、增量补齐',
     '00-core §一「数据目录禁止删除」'),
    ('data/local_store/', '47 份目录级 manifest 的正式表（parquet + sidecar）', '否',
     'src/data/** 构建器', '只按 manifest 增量更新；改动须 DG-35 一次改完',
     'data-governance-detail.md DG-35'),
    ('data/local_store/_backup/', '替换前的单文件回滚快照', '否', '替换脚本',
     '只增不删；不得当正式数据读', 'data-governance-detail.md DG-11'),
    ('data/local_store/_staging/', '候选隔离区（对拍通过前的新文件）', '否', '采集/构建脚本',
     '通过验收后原子替换进正式路径；不得被下游直接读',
     'data-governance-detail.md 候选隔离'),
    ('config/', '数据集契约、新鲜度契约、入口注册表、因子族表等配置', '是',
     '开发', '新增配置键必须同提交被关键路径读取 + 补用例',
     'project_rules「配置项必须被消费」'),
    ('artifacts/', '不可重建的运行产物（体检报告、回测导出等）', '否（部分）',
     '体检/回测脚本', '属备份范围；不要手工改', 'project_rules 备份范围 ③'),
    ('logs/', '运行日志、任务台账、巡检状态（机器读）', '否（部分）', '工具与调度',
     '只追加；台账类不删行，状态类可覆盖', '00-core §四；patrol.md'),
    ('.github/', 'CI 门禁：pytest 目标与独立检查 step', '是', '开发',
     '新增校验须同提交接入 CI 或日更步骤表', 'project_rules「规则落地与门禁」'),
    ('.trae/', '规则与技能：常驻规则、按需规则索引、技能包', '是', '规则治理',
     '只增不重写；删旧留新，冲突以 00-core 为准', '00-core §一；99-index.md'),
    ('examples/', '最小可运行示例与回测配方（demo / quickstart / recipes）', '是', '开发',
     '只放能跑通的示例；运行产物落 examples/output/（已忽略）', 'README.md'),
    ('migrations/', 'Alembic 迁移脚本与版本链', '是', '开发',
     '只追加版本文件；禁止改写已应用版本', 'alembic.ini'),
    ('outputs/', '回测与取证的中间输出（图表、明细 CSV、结论 md）', '否（部分）',
     '回测 / 研究脚本', '仅 png 已忽略；结论 md 应迁 docs/evidence/，明细 CSV 不长期跟踪',
     'docs-content.md §二'),
    ('plugins/', '可选插件：指标与 K 线可视化', '是', '开发',
     '随主链改；不得反向依赖 src/ui', 'README.md'),
    ('quick/', '临时速查与一次性技术审查交付物', '是（待收敛）', '各任务会话',
     '不应长期驻留；报告类迁 docs/evidence/，其余转 work/', 'docs-content.md §二'),
    ('research/', '研究脚本与事件研究链（events/）', '是', '研究任务',
     '脚本入库、数据不入库（parquet 已忽略）', 'docs-content.md R19；project_rules 数据边界'),
    ('scripts/', '本地运维脚本与 git hooks（非正式入口）', '是', '维护',
     '正式入口走 tools/；一次性脚本不得新增于此', 'docs/代码地图.md'),
)


def _render_file_map() -> str:
    official, legacy = _registry_counts()
    lines = [
        '# 文件地图（自动生成，勿手改）',
        '',
        '> 生成器：`python tools/build_data_map.py --apply`；校验：`--check`。',
        '> 粒度：目录 + 关键子目录；不逐文件罗列。定位表/路径先读本图与'
        ' `docs/数据地图.md`，不要直接 glob 摸底。',
        '',
        '| 目录 | 用途 | 是否入库 | 谁写 | 保留 / 清理规则 | 规则文件条目 |',
        '|---|---|---|---|---|---|',
    ]
    for row in FILE_MAP_ROWS:
        note = f'（正式入口 {official} 个 / legacy {legacy} 个）' \
            if row[0] == 'tools/' else ''
        lines.append(f'| `{row[0]}` | {row[1]}{note} | {row[2]} | {row[3]} | '
                     f'{row[4]} | {row[5]} |')
    lines += [
        '',
        '## 判定顺序',
        '',
        '1. 找表：先查 `docs/数据地图.md` 的主题索引 / 列名反查，拿到相对路径；',
        '2. 找代码：`docs/代码地图.md` 给「文件 → 函数 → 产出 → 调用方」；',
        '3. 找入口：`config/tools_entrypoints.json` 区分正式入口与 legacy；',
        '4. 找规则：`docs/` 只存放准四类，运行产物/明细表/一次性脚本不放这里。',
        '',
        '## 漂移检查',
        '',
        '`python tools/build_data_map.py --check` 会比对：上表目录是否存在、'
        '仓库顶层目录是否被覆盖、数据地图的 manifest 指纹与逐表登记是否一致；'
        '任一漂移即非零退出并列差异。日更以非致命步 `datamap` 调用。',
        '',
    ]
    return '\n'.join(lines)


# ---------------------------------------------------------------- 落盘与校验

def generate(root: Path = ROOT, light: bool = False,
             store_root: Path | None = None) -> tuple[
        str, str, str, str, int, int]:
    """返回（数据地图 md, csv, 文件地图 md, 指纹, 已纳入数, 磁盘总数）。

    ``root`` 是仓库根（用于定位 ``docs/`` 与默认数据根）；``store_root`` 显式给出
    列存根，供日更直接传 ``plan.root``（= ``data/local_store``），避免再拼一层。
    """
    store = store_root if store_root is not None else root / STORE_REL
    if not store.is_dir():
        raise RuntimeError(f'数据根不存在或不可读：{store}')
    units, uncovered = build_units(store, light=light)
    covered, total = _coverage(store, units)
    fingerprint = _fingerprint(units)
    return (_render_md(units, uncovered, covered, total, fingerprint),
            _render_csv(units), _render_file_map(), fingerprint, covered, total)


def _write_if_changed(path: Path, text: str) -> bool:
    if path.is_file() and path.read_text(encoding='utf-8') == text:
        return False
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding='utf-8', newline='\n')
    return True


def _parse_fingerprint(text: str) -> str:
    for line in text.splitlines()[:12]:
        marker = 'manifest 指纹：`'
        if marker in line:
            return line.split(marker, 1)[1].split('`', 1)[0]
    return ''


def _diff_lines(old: str, new: str, limit: int = 30) -> list[str]:
    diff = list(difflib.unified_diff(old.splitlines(), new.splitlines(),
                                     fromfile='已落盘', tofile='当前磁盘',
                                     lineterm='', n=0))
    return diff[:limit]


def _csv_index(text: str) -> dict[str, dict[str, str]]:
    reader = csv.DictReader(io.StringIO(text))
    return {row['路径']: row for row in reader}


def _check_map_integrity(problems: list[str], md_text: str,
                         recorded_rows: dict[str, dict[str, str]],
                         current_rows: dict[str, dict[str, str]]) -> None:
    """地图自身完整性：空地图 / 被截断的地图即使指纹自洽也判不通过。"""
    if not _COVERAGE_RE.search(md_text):
        problems.append('docs/数据地图.md 缺少「覆盖度自检」行，疑似被截断')
    else:
        try:
            recorded_pair = _recorded_coverage()
        except RuntimeError as exc:
            recorded_pair = None
            problems.append(str(exc))
        if recorded_pair is None:
            problems.append('docs/数据地图.md 覆盖登记行无法解析（空地图或文件不可读）')
        elif recorded_pair[0] <= 0 or recorded_pair[1] <= 0:
            problems.append(
                f'docs/数据地图.md 登记覆盖 {recorded_pair[0]}/{recorded_pair[1]} 个 parquet（空地图）')
        elif recorded_pair[0] / recorded_pair[1] < COVERAGE_TARGET:
            problems.append(
                f'docs/数据地图.md 覆盖 {recorded_pair[0]}/{recorded_pair[1]} '
                f'低于 {COVERAGE_TARGET:.0%}')
    for section in ('## 一、主题索引', '## 二、列名反查', '## 三、逐表清单'):
        if section not in md_text:
            problems.append(f'docs/数据地图.md 缺章节：{section}')
    if not recorded_rows:
        problems.append('docs/数据地图.csv 只有表头、没有表单元（空地图）')
    elif current_rows and len(recorded_rows) < len(current_rows) * WRITE_FLOOR_RATIO:
        problems.append(
            f'docs/数据地图.csv 表单元 {len(recorded_rows)} 个，'
            f'低于当前 {len(current_rows)} 个的 {WRITE_FLOOR_RATIO:.0%}')


def _check_data_map(problems: list[str], csv_text: str,
                    fingerprint: str) -> None:
    md_text = ''
    if not DATA_MAP_MD.is_file():
        problems.append('docs/数据地图.md 缺失，请跑 --apply')
    else:
        md_text = DATA_MAP_MD.read_text(encoding='utf-8')
        recorded = _parse_fingerprint(md_text)
        if recorded != fingerprint:
            problems.append(
                f'manifest 指纹漂移：已落盘 {recorded or "(缺失)"} → 当前 {fingerprint}')
    if not DATA_MAP_CSV.is_file():
        problems.append('docs/数据地图.csv 缺失，请跑 --apply')
        return
    recorded_rows = _csv_index(DATA_MAP_CSV.read_text(encoding='utf-8'))
    current_rows = _csv_index(csv_text)
    _check_map_integrity(problems, md_text, recorded_rows, current_rows)
    keys = ('行数_manifest', 'manifest_sha', 'schema_sig')
    for path in sorted(set(recorded_rows) | set(current_rows)):
        if path not in recorded_rows:
            problems.append(f'新增表未入库：{path}')
        elif path not in current_rows:
            problems.append(f'已消失的表：{path}')
        else:
            for key in keys:
                if recorded_rows[path][key] != current_rows[path][key]:
                    problems.append(
                        f'{path} 的 {key} 变化：'
                        f'{recorded_rows[path][key]} → {current_rows[path][key]}')


def _check_file_map(problems: list[str], file_md: str, root: Path) -> None:
    if not FILE_MAP_MD.is_file():
        problems.append('docs/文件地图.md 缺失，请跑 --apply')
    else:
        current = FILE_MAP_MD.read_text(encoding='utf-8')
        if current != file_md:
            problems.append('docs/文件地图.md 与当前目录树/入口注册表不一致：')
            problems.extend('  ' + line for line in
                            _diff_lines(current, file_md))
    for row in FILE_MAP_ROWS:
        rel = row[0].rstrip('/')
        if not (root / rel).exists():
            problems.append(f'文件地图登记的目录已不存在：{rel}')
    for name in ('src', 'tools', 'tests', 'docs', 'work', 'data', 'config',
                 'artifacts', 'logs', '.github', '.trae', 'examples',
                 'migrations', 'outputs', 'plugins', 'quick', 'research',
                 'scripts'):
        if (root / name).exists() and not any(
                row[0].rstrip('/') == name for row in FILE_MAP_ROWS):
            problems.append(f'仓库顶层目录未在文件地图登记：{name}')


def check(root: Path = ROOT, store_root: Path | None = None) -> int:
    started = time.perf_counter()
    try:
        _map_md, csv_text, file_md, fingerprint, covered, total = generate(
            root, light=True, store_root=store_root)
    except RuntimeError as exc:
        print(f'{exc}；--check 失败')
        return 1
    problems: list[str] = []
    _check_data_map(problems, csv_text, fingerprint)
    _check_file_map(problems, file_md, root)
    if total == 0:
        problems.append('磁盘 parquet 数为 0：数据根为空或不可读')
    elif covered / total < COVERAGE_TARGET:
        problems.append(f'覆盖度 {covered}/{total} 低于 {COVERAGE_TARGET:.0%}')
    elapsed = (time.perf_counter() - started) * 1000
    if problems:
        print('\n'.join(problems[:40]))
        print(f'--check 失败：{len(problems)} 项漂移，耗时 {elapsed:.0f} ms')
        return 1
    print(f'数据地图 / 文件地图与磁盘一致（覆盖 {covered}/{total}，'
          f'耗时 {elapsed:.0f} ms）')
    return 0


def _recorded_coverage() -> tuple[int, int] | None:
    """已落盘地图头部登记的（已纳入, 磁盘总数）。

    文件不存在返回 ``None``（首跑，允许写出）；文件存在但头部覆盖行解析不到
    （被截断 / 口径行改写）直接报错，不得让缩水闸门静默失效。
    """
    if not DATA_MAP_MD.is_file():
        return None
    match = _COVERAGE_RE.search(DATA_MAP_MD.read_text(encoding='utf-8')[:2048])
    if not match:
        raise RuntimeError(
            f'{DATA_MAP_MD} 存在但头部覆盖登记行无法解析，缩水闸门无法判定，拒绝写出地图')
    recorded = (int(match.group(1).replace(',', '')),
                int(match.group(2).replace(',', '')))
    if recorded[0] <= 0:
        raise RuntimeError(
            f'{DATA_MAP_MD} 头部登记已纳入 {recorded[0]} 个 parquet（应为正数），拒绝写出地图')
    return recorded


def _guard_before_write(covered: int, total: int) -> None:
    """空结果 / 大幅缩水一律拒绝写出，宁可不更新也不覆盖成空地图。"""
    if total <= 0 or covered <= 0:
        raise RuntimeError(
            f'扫描到 {covered} / 磁盘 {total} 个 parquet（疑似数据根不可读或传错），'
            '拒绝写出地图')
    recorded_pair = _recorded_coverage()
    if recorded_pair is None:  # 首跑：无上一版可比
        return
    recorded, _recorded_total = recorded_pair
    floor = int(recorded * WRITE_FLOOR_RATIO)
    if covered < floor:
        raise RuntimeError(
            f'覆盖 {covered} 个 parquet，低于上一版登记 {recorded} 的'
            f' {WRITE_FLOOR_RATIO:.0%}（{floor}），拒绝写出地图')


def refresh(root: Path = ROOT,
            store_root: Path | None = None) -> tuple[int, int, int]:
    """日更调用：重算并落盘（内容未变不重写），返回（写入数, 纳入, 磁盘总数）。"""
    md, csv_text, file_md, _fingerprint, covered, total = generate(
        root, store_root=store_root)
    _guard_before_write(covered, total)
    changed = sum((
        _write_if_changed(DATA_MAP_MD, md),
        _write_if_changed(DATA_MAP_CSV, csv_text),
        _write_if_changed(FILE_MAP_MD, file_md),
    ))
    return changed, covered, total


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description='生成 docs/数据地图.md|.csv 与 docs/文件地图.md（只读数据）')
    group = parser.add_mutually_exclusive_group()
    group.add_argument('--apply', action='store_true', help='写入两张地图')
    group.add_argument('--check', action='store_true',
                       help='比对地图与当前 manifest/目录树，漂移非零退出')
    args = parser.parse_args(argv)
    if args.check:
        return check(ROOT)
    if args.apply:
        changed, covered, total = refresh(ROOT)
        _fingerprint = _parse_fingerprint(
            DATA_MAP_MD.read_text(encoding='utf-8'))
        print(f'覆盖 {covered}/{total}，指纹 {_fingerprint}，'
              f'写入 {changed} 个文件（未变化不重写）')
        return 0
    md, csv_text, file_md, fingerprint, covered, total = generate(ROOT)
    print(f'覆盖 {covered}/{total}，指纹 {fingerprint}；数据地图 {len(md)} 字节，'
          f'文件地图 {len(file_md)} 字节（未落盘，加 --apply）')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
