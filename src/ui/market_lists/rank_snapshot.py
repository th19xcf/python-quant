"""涨跌幅榜 / 成交额榜 / 自选榜的冷启动快照（轻量 parquet + 数据版本签名）。

**为什么需要**：榜单口径是「全市场个股快照」（:func:`src.ui.sector.aggregate.
load_market_snapshot`），冷启动必须逐个打开 ``quotes/stock`` 下 5,926 个分片。
2026-12-22 实测该步 13.6~17.1 s，占整页冷启动（23~30 s）七成以上；而榜单只需要
**最新交易日的一根截面**。本模块把这份截面物化成约 5.6k 行的小 parquet，
页面直接读它（实测 ≈5 ms）。

**口径不变**：快照内容就是 ``load_market_snapshot`` 的 ``rows``（只裁掉榜单用不到的
``ret20`` 列），排序 / 文本化仍走 :mod:`src.ui.market_lists.assembly` 的
``_snapshot_panel``，因此与实时路径逐值一致（见 ``tests/test_ui_rank_snapshot.py``
的逐值对拍），不减标的、不截前 N 只。

**失效判据（数据版本签名）**：``meta/daily_index.parquet``（build 每次重写，覆盖
个股行情变化）、``meta/stock_basic.parquet``（名称）、``meta/financials/
valuation_daily.parquet``（市值）、``meta/data_version.json``（数据版本记录）四个
文件的 ``(size, mtime_ns)``。任一变化即判过期并当场重建；重建失败或并发写入
中途不一致时回落到实时计算，并把来源写进面板 notes——不会静默返回旧数据。

**落点**：默认列存根 → ``<仓库>/work/cache/ui_rank_snapshot/<列存根摘要>/``
（``work/*`` 已 gitignore）；非默认列存根（测试夹具、临时库）→ 系统临时目录
``quant_ui_rank_snapshot/<列存根摘要>/``，不向 ``data/`` 写任何文件。
"""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
import threading
from dataclasses import dataclass
from datetime import date, datetime
from functools import lru_cache
from pathlib import Path
from typing import Any

import polars as pl

from src.ui.sector.aggregate import MarketSnapshot, load_market_snapshot

#: 快照 schema 版本：字段口径变化时递增，旧快照自动判失效
SNAPSHOT_SCHEMA = 'ui_rank_snapshot/v1'
#: 快照文件名
SNAPSHOT_PARQUET = 'rank_snapshot.parquet'
SNAPSHOT_META = 'rank_snapshot.meta.json'
#: 快照列（榜单 / 自选所需，不含 ret20）
SNAPSHOT_COLUMNS: tuple[str, ...] = (
    'ts_code', 'name', 'close', 'pct_chg', 'amount', 'total_mv', 'circ_mv')
#: 失效判据读取的文件（相对列存根）；缺失记 None，不让缺表变成「永不过期」
SIGNATURE_RELS: tuple[str, ...] = (
    'meta/daily_index.parquet',
    'meta/stock_basic.parquet',
    'meta/financials/valuation_daily.parquet',
    'meta/data_version.json',
)

#: 快照状态码
STATE_HIT = 'hit'                # 命中有效快照
STATE_REBUILT = 'rebuilt'        # 快照缺失/过期/损坏，已重建
STATE_LIVE = 'live'              # 回落到实时计算（重建失败或 as_of 早于快照交易日）

_REPO_ROOT = Path(__file__).resolve().parents[3]
_DEFAULT_CACHE_DIR_NAME = 'ui_rank_snapshot'
_WRITE_LOCK = threading.Lock()
_CACHE_ROOT_OVERRIDE: Path | None = None


@dataclass(frozen=True)
class RankSnapshot:
    """一次读取结果：截面 + 来源状态（``state`` 用于面板注明是否命中快照）。"""

    trade_date: date | None
    rows: pl.DataFrame
    required_tables: tuple[str, ...] = ()
    notes: tuple[str, ...] = ()
    state: str = STATE_HIT
    generated_at: str = ''
    source: str = ''

    @property
    def is_empty(self) -> bool:
        return self.rows.height == 0

    def to_market_snapshot(self) -> MarketSnapshot:
        """转成 ``_snapshot_panel`` 认识的快照（口径与实时路径同一结构）。"""
        return MarketSnapshot(trade_date=self.trade_date, rows=self.rows,
                              required_tables=self.required_tables,
                              notes=self.notes)

    def describe(self) -> str:
        """面板 notes 用的一句话来源说明（快照命中/重建/实时）。"""
        if self.state == STATE_LIVE:
            return ('榜单按实时路径计算（未用快照：快照重建失败或请求日早于快照交易日），'
                    '耗时较长但数值口径一致。')
        label = '命中快照' if self.state == STATE_HIT else '已按新数据版本重建快照'
        when = self.generated_at or '未知'
        return (f'榜单取本地排行榜快照（{label}，生成于 {when}）；快照按数据版本签名'
                f'（{" / ".join(rel.split("/")[-1] for rel in SIGNATURE_RELS)}）'
                '自动失效重建，数值与实时计算逐值一致。')


def set_cache_root(path: str | Path | None) -> None:
    """覆盖快照落点（测试用）；传 ``None`` 恢复默认解析。"""
    global _CACHE_ROOT_OVERRIDE
    _CACHE_ROOT_OVERRIDE = None if path is None else Path(path)


def default_store_root() -> Path:
    from src.ui.sector.aggregate import default_store_root as _default

    return _default()


def _slug(base: Path) -> str:
    digest = hashlib.sha1(str(base.resolve()).encode('utf-8')).hexdigest()
    return digest[:12]


@lru_cache(maxsize=32)
def _layout(base_key: str) -> tuple[str, bool]:
    """``(列存根摘要, 是否默认列存根)``；本机 NTFS 单次 stat/resolve 约 0.7 ms，
    热路径每次要算 3~4 次，故按列存根字符串缓存（只影响落点，不影响正确性）。"""
    base = Path(base_key)
    try:
        is_default = base.resolve() == default_store_root().resolve()
    except OSError:
        is_default = False
    return _slug(base), is_default


def cache_dir(store_root: str | Path | None = None) -> Path:
    """快照目录：默认列存根落仓库 ``work/cache``，其余落系统临时目录。"""
    base = Path(store_root) if store_root is not None else default_store_root()
    slug, is_default = _layout(str(base))
    if _CACHE_ROOT_OVERRIDE is not None:
        return _CACHE_ROOT_OVERRIDE / slug
    if is_default:
        return _REPO_ROOT / 'work' / 'cache' / _DEFAULT_CACHE_DIR_NAME / slug
    return Path(tempfile.gettempdir()) / f'quant_{_DEFAULT_CACHE_DIR_NAME}' / slug


def signature(store_root: str | Path | None = None) -> dict[str, list[int] | None]:
    """数据版本签名：四个判据文件的 ``[size, mtime_ns]``，缺失记 ``None``。"""
    base = Path(store_root) if store_root is not None else default_store_root()
    sig: dict[str, list[int] | None] = {}
    for rel in SIGNATURE_RELS:
        try:
            stat = (base / rel).stat()
        except OSError:
            sig[rel] = None
        else:
            sig[rel] = [int(stat.st_size), int(stat.st_mtime_ns)]
    return sig


def cache_token(store_root: str | Path | None = None) -> str:
    """签名摘要：面板缓存键带它，同日数据一变即失效（不做全量 stat）。"""
    raw = json.dumps(signature(store_root), sort_keys=True, ensure_ascii=False)
    return hashlib.sha1(raw.encode('utf-8')).hexdigest()[:12]


# ------------------------------------------------------------------ 读写
def _read_meta(path: Path) -> dict[str, Any] | None:
    try:
        meta = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return None
    return meta if isinstance(meta, dict) else None


def _empty_frame() -> pl.DataFrame:
    return pl.DataFrame(schema={
        'ts_code': pl.String, 'name': pl.String, 'close': pl.Float64,
        'pct_chg': pl.Float64, 'amount': pl.Float64,
        'total_mv': pl.Float64, 'circ_mv': pl.Float64,
    })


def _snapshot_rows(live: MarketSnapshot) -> pl.DataFrame:
    if live.rows.height == 0:
        return _empty_frame()
    present = [name for name in SNAPSHOT_COLUMNS if name in live.rows.columns]
    frame = live.rows.select(present)
    for name in SNAPSHOT_COLUMNS:
        if name not in frame.columns:
            dtype = pl.String if name in {'ts_code', 'name'} else pl.Float64
            frame = frame.with_columns(pl.lit(None, dtype=dtype).alias(name))
    return frame.select(list(SNAPSHOT_COLUMNS))


def _content_hash(frame: pl.DataFrame) -> str:
    """内容摘要：把 meta 与 parquet 绑在一起，两进程交错写入也不会返回旧截面。"""
    if frame.height == 0:
        return 'empty'
    ordered = frame.select([name for name in SNAPSHOT_COLUMNS
                            if name in frame.columns])
    return str(int(ordered.hash_rows().sum() or 0))


def _atomic_write(path: Path, writer: Any) -> None:
    """同目录临时文件 → ``os.replace``，读侧永远看到完整文件。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f'{path.name}.{os.getpid()}.{threading.get_ident()}.tmp')
    try:
        writer(tmp)
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            tmp.unlink(missing_ok=True)


def build(store_root: str | Path | None = None, *, as_of: date | None = None,
          source: str = 'manual') -> RankSnapshot:
    """按实时口径算一次截面并落盘；数据在扫描期间变化则拒绝发布。"""
    base = Path(store_root) if store_root is not None else default_store_root()
    before = signature(base)
    # refresh=True：不走 aggregate 的进程内快照缓存，否则数据已变仍会拿到旧截面
    live = load_market_snapshot(base, as_of, refresh=True)
    after = signature(base)
    rows = _snapshot_rows(live)
    trade_date = live.trade_date
    meta: dict[str, Any] = {
        'schema': SNAPSHOT_SCHEMA,
        'trade_date': None if trade_date is None else trade_date.isoformat(),
        'rows': rows.height,
        'content_hash': _content_hash(rows),
        'generated_at': datetime.now().isoformat(timespec='seconds'),
        'source': source,
        'store_root': str(base),
        'signature': after,
        'required_tables': list(live.required_tables),
        'notes': list(live.notes),
    }
    if before != after:
        # 扫描期间有写入：本次结果可能是「混合版本」，只回落不发布。
        return RankSnapshot(trade_date=trade_date, rows=rows,
                            required_tables=live.required_tables,
                            notes=live.notes, state=STATE_LIVE,
                            generated_at=meta['generated_at'], source=source)
    target = cache_dir(base)
    with _WRITE_LOCK:
        _atomic_write(target / SNAPSHOT_PARQUET, rows.write_parquet)
        _atomic_write(target / SNAPSHOT_META,
                      lambda p: p.write_text(json.dumps(meta, ensure_ascii=False,
                                                        indent=1), encoding='utf-8'))
    return RankSnapshot(trade_date=trade_date, rows=rows,
                        required_tables=live.required_tables, notes=live.notes,
                        state=STATE_REBUILT, generated_at=meta['generated_at'],
                        source=source)


def _load_cached(base: Path) -> tuple[dict[str, Any], pl.DataFrame] | None:
    """读已落盘的快照；文件缺失、损坏或行数对不上都返回 ``None``。"""
    target = cache_dir(base)
    meta = _read_meta(target / SNAPSHOT_META)
    if meta is None:
        return None
    try:
        frame = pl.read_parquet(target / SNAPSHOT_PARQUET)
    except (OSError, pl.exceptions.PolarsError):
        return None
    if meta.get('rows') != frame.height:
        return None
    return meta, frame


def _is_valid(meta: dict[str, Any], frame: pl.DataFrame, base: Path,
              as_of: date | None) -> bool:
    if meta.get('schema') != SNAPSHOT_SCHEMA:
        return False
    if not set(SNAPSHOT_COLUMNS) <= set(frame.columns):
        return False
    if meta.get('signature') != signature(base):
        return False
    if meta.get('content_hash') != _content_hash(frame):
        return False
    raw_date = meta.get('trade_date')
    if raw_date is None:
        return as_of is None and frame.height == 0
    try:
        trade_date = date.fromisoformat(str(raw_date))
    except ValueError:
        return False
    # 请求日早于快照交易日时必须走实时路径，否则会把「未来」行情当成历史截面
    return as_of is None or trade_date <= as_of


def _as_rank(meta: dict[str, Any], frame: pl.DataFrame, state: str) -> RankSnapshot:
    raw_date = meta.get('trade_date')
    return RankSnapshot(
        trade_date=None if raw_date is None else date.fromisoformat(str(raw_date)),
        rows=frame,
        required_tables=tuple(meta.get('required_tables') or ()),
        notes=tuple(meta.get('notes') or ()),
        state=state,
        generated_at=str(meta.get('generated_at') or ''),
        source=str(meta.get('source') or ''),
    )


def read(store_root: str | Path | None = None, *, as_of: date | None = None,
         allow_build: bool = True, source: str = 'first_load') -> RankSnapshot:
    """取榜单截面：有效快照 → 命中；缺失/过期 → 重建；重建失败 → 实时兜底。

    快照只代表「最新交易日」这一份截面。``as_of`` 早于快照交易日（或快照已失效）
    时直接走实时路径且**不覆盖**快照文件，避免把最新截面写成历史截面。
    """
    base = Path(store_root) if store_root is not None else default_store_root()
    cached = _load_cached(base)
    if cached is not None and _is_valid(cached[0], cached[1], base, as_of):
        return _as_rank(cached[0], cached[1], STATE_HIT)
    if as_of is not None or not allow_build:
        return _live(base, as_of)
    try:
        built = build(base, as_of=None, source=source)
    except Exception:  # noqa: BLE001 - 快照失败必须回落，不能拖垮页面
        return _live(base, None)
    return built if built.state == STATE_REBUILT else _live(base, None)


def _live(base: Path, as_of: date | None) -> RankSnapshot:
    live = load_market_snapshot(base, as_of)
    if live.is_empty and not live.required_tables:
        # 缺表空态：仍按实时路径结论返回，不写快照（数据到位后下一次自动重建）
        return RankSnapshot(trade_date=live.trade_date, rows=live.rows,
                            required_tables=live.required_tables, notes=live.notes,
                            state=STATE_LIVE)
    return RankSnapshot(trade_date=live.trade_date, rows=_snapshot_rows(live),
                        required_tables=live.required_tables, notes=live.notes,
                        state=STATE_LIVE)


def clear_cache(store_root: str | Path | None = None) -> None:
    """删除该列存根的快照文件（测试与手动排障用，只动 ``work/cache`` 或临时目录）。"""
    target = cache_dir(store_root)
    for name in (SNAPSHOT_PARQUET, SNAPSHOT_META):
        (target / name).unlink(missing_ok=True)


__all__ = [
    'RankSnapshot', 'SNAPSHOT_COLUMNS', 'SNAPSHOT_SCHEMA', 'SIGNATURE_RELS',
    'STATE_HIT', 'STATE_LIVE', 'STATE_REBUILT', 'build', 'cache_dir',
    'cache_token', 'clear_cache', 'default_store_root', 'read', 'set_cache_root',
    'signature',
]
