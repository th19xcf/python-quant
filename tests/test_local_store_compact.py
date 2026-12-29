"""两段式行情压实器（月度压实）回归测试。

覆盖设计 P4 的四条安全要求：原子性 / 幂等 / 失败可见 / 不静默跳过，
以及「压实前读结果 vs 压实后读结果」逐值 diff=0（行数、日期集合、
六列价量、列顺序、dtype 全部精确相等，无任何容差）。
"""

import hashlib
import json
import shutil
from datetime import date, timedelta
from pathlib import Path

import polars as pl
import pytest

from src.data.local_store import compact as compact_module
from src.data.local_store.compact import (
    CompactError,
    CompactSchemaError,
    compact_kind,
    compact_symbol,
    quote_symbols,
)
from src.data.local_store.paths import LayoutConfigError, ShardNameError
from src.data.local_store.store import LocalQuoteStore

CODE = '600000.SH'
PRICE_COLUMNS = ('open', 'high', 'low', 'close', 'volume', 'amount')


def _write_layout(root, layout: str = 'sharded_v1') -> None:
    path = Path(root) / 'meta' / 'layout.json'
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({'quotes_layout': layout}), encoding='utf-8')


def _code_dir(root, code: str = CODE) -> Path:
    market = code.rsplit('.', 1)[-1].lower()
    return Path(root) / 'quotes' / 'stock' / market / code


def _frame(
    rows: int, start: date = date(2024, 1, 2), code: str = CODE,
    close_base: float = 10.0,
) -> pl.DataFrame:
    """合成行情帧：六列价量 + 两个因子副本，列序固定。"""
    dates = [start + timedelta(days=i) for i in range(rows)]
    closes = [close_base + i for i in range(rows)]
    return pl.DataFrame({
        'ts_code': [code] * rows,
        'date': dates,
        'open': closes,
        'high': [value + 0.5 for value in closes],
        'low': [value - 0.5 for value in closes],
        'close': closes,
        'volume': [1000.0 + i for i in range(rows)],
        'amount': [10000.0 + i for i in range(rows)],
        'qfq_factor': [1.0] * rows,
        'hfq_factor': [1.0] * rows,
    })


def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _seed(tmp_path, code: str = CODE) -> tuple[LocalQuoteStore, pl.DataFrame]:
    """history = 前 3 行；两片 current 含 1 行重叠修正，模拟源端最新值。"""
    _write_layout(tmp_path)
    base = _code_dir(tmp_path, code)
    base.mkdir(parents=True)
    full = _frame(rows=8, code=code)
    full.head(3).write_parquet(base / 'history.parquet')
    # 01-04 出现在 current 里且 close 已修正：合并口径必须取后写者（current）
    corrected = full.slice(2, 3).with_columns(
        (pl.col('close') + 0.25).alias('close'))
    corrected.write_parquet(base / 'current_20240105.parquet')
    full.slice(5, 3).write_parquet(base / 'current_20240108.parquet')
    return LocalQuoteStore(tmp_path), full


def _expected_seeded(full: pl.DataFrame) -> pl.DataFrame:
    """压实完成态：01-04~01-06 取 current 的修正值，其余按日期升序原样。"""
    return pl.concat([
        full.head(2),
        full.slice(2, 3).with_columns((pl.col('close') + 0.25).alias('close')),
        full.slice(5, 3),
    ]).sort('date')


def _assert_zero_diff(before: pl.DataFrame, after: pl.DataFrame) -> None:
    """逐值 diff=0：行数、日期集合、六列价量、列顺序、dtype 全部精确相等。"""
    assert after.height == before.height
    assert after['date'].to_list() == before['date'].to_list()
    assert set(after['date'].to_list()) == set(before['date'].to_list())
    assert after.columns == before.columns
    assert after.schema == before.schema
    for column in PRICE_COLUMNS:
        delta = (after[column] - before[column]).abs().max()
        assert delta == 0, f'{column} max|Δ|={delta}'
    assert after.equals(before)


def test_compact_merges_current_into_history_with_zero_diff(tmp_path):
    """压实：分片并入 history、删除分片、重写 index.json，读取结果逐值不变。"""
    store, full = _seed(tmp_path)
    base = _code_dir(tmp_path)
    expected = _expected_seeded(full)
    before = store.read_file('stock', CODE)
    assert before.equals(expected)

    result = compact_symbol(store, 'stock', CODE)

    assert result.compacted is True
    assert result.history_rewritten is True
    assert result.history_rows_before == 3
    assert result.merged_rows == 8
    assert result.history_rows_after == 8
    assert result.removed_shards == (
        'current_20240105.parquet', 'current_20240108.parquet')
    assert result.compact_lag_days == 5  # 01-04 → 01-09
    assert result.pending_compact_rows == 5
    assert store.current_shards('stock', CODE) == ()
    assert store.read_file('stock', CODE).equals(before)
    _assert_zero_diff(before, store.read_file('stock', CODE))
    assert pl.read_parquet(base / 'history.parquet').equals(expected)

    index = json.loads((base / 'index.json').read_text(encoding='utf-8'))
    assert set(index['shards']) == {'history.parquet'}
    assert index['compacted_through'] == '2024-01-09'
    assert index['rows'] == 8
    assert index['shards']['history.parquet']['sha256'] == _sha(
        base / 'history.parquet')
    assert not list((Path(tmp_path) / '_staging').rglob('*.tmp'))


def test_compact_creates_history_when_absent(tmp_path):
    """没有 history（新布局未压实过）：分片整体成为 history，读取逐值不变。"""
    _write_layout(tmp_path)
    base = _code_dir(tmp_path)
    base.mkdir(parents=True)
    full = _frame(rows=4)
    full.head(2).write_parquet(base / 'current_20240103.parquet')
    full.slice(2, 2).write_parquet(base / 'current_20240105.parquet')
    store = LocalQuoteStore(tmp_path)
    before = store.read_file('stock', CODE)

    result = compact_symbol(store, 'stock', CODE)

    assert result.history_rows_before == 0
    assert result.history_rows_after == 4
    assert store.current_shards('stock', CODE) == ()
    _assert_zero_diff(before, store.read_file('stock', CODE))
    assert store.shard_metrics('stock', CODE)['compact_lag_days'] is None


def test_compact_is_idempotent_and_second_run_touches_nothing(tmp_path):
    """重复压实：不产生重复行、history/index 字节不变、目录文件集合不变。"""
    store, _full = _seed(tmp_path)
    base = _code_dir(tmp_path)
    compact_symbol(store, 'stock', CODE)
    files_before = sorted(path.name for path in base.iterdir())
    history_sha = _sha(base / 'history.parquet')
    index_sha = _sha(base / 'index.json')

    result = compact_symbol(LocalQuoteStore(tmp_path), 'stock', CODE)

    assert result.compacted is False
    assert result.history_rewritten is False
    assert result.history_rows_after == result.history_rows_before == 8
    assert result.removed_shards == ()
    assert sorted(path.name for path in base.iterdir()) == files_before
    assert _sha(base / 'history.parquet') == history_sha
    assert _sha(base / 'index.json') == index_sha
    history = pl.read_parquet(base / 'history.parquet')
    assert history.height == history.unique(subset=['ts_code', 'date']).height


def test_compact_recovers_interrupted_delete_without_rewriting_history(tmp_path):
    """上次压实在「已改名、未删分片」处中断：只清分片，history 一字不动。"""
    store, full = _seed(tmp_path)
    base = _code_dir(tmp_path)
    expected = _expected_seeded(full)
    expected.write_parquet(base / 'history.parquet')  # 已并入但分片没删
    history_sha = _sha(base / 'history.parquet')
    before = store.read_file('stock', CODE)

    result = compact_symbol(store, 'stock', CODE)

    assert result.compacted is True
    assert result.history_rewritten is False
    assert result.removed_shards == (
        'current_20240105.parquet', 'current_20240108.parquet')
    assert _sha(base / 'history.parquet') == history_sha
    _assert_zero_diff(before, store.read_file('stock', CODE))


def test_compact_write_failure_keeps_history_and_current(tmp_path, monkeypatch):
    """原子性：写临时文件失败 → 报错带指标、旧 history 与全部分片原样可读。"""
    store, _full = _seed(tmp_path)
    base = _code_dir(tmp_path)
    history_sha = _sha(base / 'history.parquet')
    shards = [path.name for path in store.current_shards('stock', CODE)]
    before = store.read_file('stock', CODE)

    def boom(*_args, **_kwargs):
        raise OSError('disk full')

    monkeypatch.setattr(compact_module, 'write_parquet_atomic', boom)
    with pytest.raises(CompactError) as info:
        compact_symbol(store, 'stock', CODE)

    message = str(info.value)
    assert 'compact_lag_days=5' in message
    assert 'pending_compact_rows=5' in message
    assert info.value.metrics['compact_lag_days'] == 5
    assert info.value.metrics['pending_compact_rows'] == 5
    assert _sha(base / 'history.parquet') == history_sha
    assert [path.name for path in store.current_shards('stock', CODE)] == shards
    assert store.read_file('stock', CODE).equals(before)
    assert not list((Path(tmp_path) / '_staging').rglob('*.tmp'))


def test_compact_replace_failure_keeps_history_and_current(tmp_path, monkeypatch):
    """原子性：临时文件自检通过但替换失败 → 旧 history 未被覆盖、临时文件清掉。"""
    store, _full = _seed(tmp_path)
    base = _code_dir(tmp_path)
    history_sha = _sha(base / 'history.parquet')
    shards = [path.name for path in store.current_shards('stock', CODE)]
    before = store.read_file('stock', CODE)

    def boom(_tmp, _target):
        raise OSError('device busy')

    monkeypatch.setattr(compact_module, '_replace_atomic', boom)
    with pytest.raises(CompactError) as info:
        compact_symbol(store, 'stock', CODE)

    assert info.value.metrics['pending_compact_rows'] == 5
    assert _sha(base / 'history.parquet') == history_sha
    assert [path.name for path in store.current_shards('stock', CODE)] == shards
    assert store.read_file('stock', CODE).equals(before)
    assert not list((Path(tmp_path) / '_staging').rglob('*.tmp'))


def test_compact_rejects_unparsable_shard_name(tmp_path):
    """不静默跳过：分片名解析不出日期直接报错，且不删任何文件、不改 history。"""
    _write_layout(tmp_path)
    base = _code_dir(tmp_path)
    base.mkdir(parents=True)
    full = _frame(rows=4)
    full.head(2).write_parquet(base / 'history.parquet')
    full.slice(2, 2).write_parquet(base / 'current_20240105.parquet')
    shutil.copyfile(
        base / 'current_20240105.parquet', base / 'current_latest.parquet')
    store = LocalQuoteStore(tmp_path)
    history_sha = _sha(base / 'history.parquet')

    with pytest.raises(ShardNameError):
        compact_symbol(store, 'stock', CODE)

    assert _sha(base / 'history.parquet') == history_sha
    assert sorted(path.name for path in base.iterdir()) == [
        'current_20240105.parquet', 'current_latest.parquet',
        'history.parquet']


def test_compact_rejects_dtype_mismatch(tmp_path):
    """不静默跳过：dtype 不一致直接报错，不做隐式转换，history 与分片保留。"""
    store, _full = _seed(tmp_path)
    base = _code_dir(tmp_path)
    shard = base / 'current_20240105.parquet'
    pl.read_parquet(shard).with_columns(
        pl.col('close').cast(pl.Float32)).write_parquet(shard)
    history_sha = _sha(base / 'history.parquet')

    with pytest.raises(CompactSchemaError) as info:
        compact_symbol(store, 'stock', CODE)

    assert 'dtype 不一致' in str(info.value)
    assert info.value.metrics['pending_compact_rows'] == 5
    assert _sha(base / 'history.parquet') == history_sha
    assert len(store.current_shards('stock', CODE)) == 2


def test_compact_rejects_column_mismatch(tmp_path):
    """不静默跳过：列集合/列序不一致直接报错，history 与分片保留。"""
    store, _full = _seed(tmp_path)
    base = _code_dir(tmp_path)
    shard = base / 'current_20240108.parquet'
    pl.read_parquet(shard).with_columns(pl.lit(0).alias('extra')).write_parquet(shard)
    history_sha = _sha(base / 'history.parquet')

    with pytest.raises(CompactSchemaError) as info:
        compact_symbol(store, 'stock', CODE)

    assert '列不一致' in str(info.value)
    assert _sha(base / 'history.parquet') == history_sha
    assert len(store.current_shards('stock', CODE)) == 2


def test_compact_kind_compacts_all_and_flushes_coverage(tmp_path):
    """批量压实：逐只压实、收尾落一次覆盖度，index.json 只剩 history。"""
    _write_layout(tmp_path)
    codes = ['600000.SH', '000001.SZ']
    for code in codes:
        base = _code_dir(tmp_path, code)
        base.mkdir(parents=True)
        full = _frame(rows=4, code=code)
        full.head(2).write_parquet(base / 'history.parquet')
        full.slice(2, 2).write_parquet(base / 'current_20240104.parquet')
    store = LocalQuoteStore(tmp_path)
    assert quote_symbols(store, 'stock') == sorted(codes)

    results = compact_kind(store, 'stock')

    assert [r.ts_code for r in results] == sorted(codes)
    assert all(r.compacted and r.removed_shards for r in results)
    meta = pl.read_parquet(Path(tmp_path) / 'meta' / 'daily_index.parquet')
    for code in codes:
        cov = LocalQuoteStore(tmp_path).coverage('stock', code)
        assert (cov.rows, cov.start, cov.end) == (
            4, date(2024, 1, 2), date(2024, 1, 5))
        row = meta.filter(pl.col('ts_code') == code).row(0, named=True)
        assert row['file_size'] == (
            _code_dir(tmp_path, code) / 'history.parquet').stat().st_size
        index = json.loads(
            (_code_dir(tmp_path, code) / 'index.json').read_text(encoding='utf-8'))
        assert set(index['shards']) == {'history.parquet'}


def test_compact_kind_aggregates_failures_with_metrics(tmp_path, monkeypatch):
    """批量压实失败：其余标的照常压实，收尾统一报错并带两个指标。"""
    _write_layout(tmp_path)
    for code in ('600000.SH', '000001.SZ'):
        base = _code_dir(tmp_path, code)
        base.mkdir(parents=True)
        full = _frame(rows=4, code=code)
        full.head(2).write_parquet(base / 'history.parquet')
        full.slice(2, 2).write_parquet(base / 'current_20240104.parquet')
    store = LocalQuoteStore(tmp_path)
    original = compact_module.write_parquet_atomic

    def flaky(frame, path, **kwargs):
        if '600000.SH' in str(path):
            raise OSError('disk full')
        return original(frame, path, **kwargs)

    monkeypatch.setattr(compact_module, 'write_parquet_atomic', flaky)
    with pytest.raises(CompactError) as info:
        compact_kind(store, 'stock')

    assert list(info.value.failures) == ['600000.SH']
    assert 'compact_lag_days=2' in str(info.value)
    assert 'pending_compact_rows=4' in str(info.value)
    assert info.value.metrics['pending_compact_rows'] == 4
    assert len(store.current_shards('stock', '600000.SH')) == 1
    assert store.current_shards('stock', '000001.SZ') == ()


def test_compact_requires_sharded_layout(tmp_path):
    """缺省开关（flat_v1）下压实器直接报错，旧布局读写行为完全不变。"""
    store = LocalQuoteStore(tmp_path)
    frame = _frame(rows=3).drop('ts_code')
    store.write_daily('stock', CODE, frame, full=True)
    flat = tmp_path / 'quotes' / 'stock' / 'sh' / f'{CODE}.parquet'
    assert flat.is_file()
    flat_sha = _sha(flat)

    with pytest.raises(LayoutConfigError):
        compact_symbol(store, 'stock', CODE)

    assert _sha(flat) == flat_sha
    assert store.read_file('stock', CODE).equals(frame)
