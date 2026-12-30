"""kind 级台账（逐件侧车的替代记账）+「停写逐件侧车」开关。

覆盖：
1. 台账落点 ``quotes/<kind>/ledger.json``（不落 ``<market>/``，不进逐件扫描面）；
2. ``build_kind_ledger`` / ``write_kind_ledger``：各标的最新日期 / 行数 / sha256 /
   mtime 与内容未变时的幂等（不重写文件）；
3. 开关 ``QUANT_QUOTES_SIDECAR_MODE`` 两态：缺省 ``sidecar`` 照旧回写逐件侧车
   （现有链路完全不变），``ledger`` 停写逐件侧车并改由 kind 台账承接。
"""

from __future__ import annotations

import importlib
import json
from datetime import date
from pathlib import Path

import polars as pl

from src.data.local_store import paths
from src.data.local_store.store import LocalQuoteStore
from src.data.quote_schema import QUOTE_COLUMNS

STOCK_COLUMNS = QUOTE_COLUMNS['stock']
_PRICE_COLUMNS = [c for c in STOCK_COLUMNS if c not in ('date', 'ts_code')]


def _frame(code: str, days: list[date], close: float = 10.0) -> pl.DataFrame:
    """符合 stock 行情契约的最小帧（13 列 / 顺序 / dtype 全对）。"""
    n = len(days)
    data: dict[str, list[object]] = {'date': days, 'ts_code': [code] * n}
    for column in _PRICE_COLUMNS:
        data[column] = [close] * n
    return pl.DataFrame(data).select(STOCK_COLUMNS)


def _store_root(tmp_path: Path) -> Path:
    root = tmp_path / 'store'
    (root / 'quotes' / 'stock' / 'sz').mkdir(parents=True)
    return root


def test_kind_ledger_path(tmp_path):
    expected = tmp_path / 'quotes' / 'stock' / 'ledger.json'
    assert paths.kind_ledger_path(tmp_path, 'stock') == expected
    assert LocalQuoteStore(tmp_path).kind_ledger_path('stock') == expected


def test_write_kind_ledger_records_symbol_facts(tmp_path):
    root = _store_root(tmp_path)
    day = date(2026, 12, 29)
    for code in ('000001.SZ', '000002.SZ'):
        _frame(code, [day]).write_parquet(
            root / 'quotes' / 'stock' / 'sz' / f'{code}.parquet')
    store = LocalQuoteStore(root)
    first = store.write_kind_ledger('stock')
    assert first['changed'] is True and first['symbols'] == 2
    ledger_path = store.kind_ledger_path('stock')
    payload = json.loads(ledger_path.read_text(encoding='utf-8'))
    entry = payload['symbols']['000001.SZ']
    assert entry['last_date'] == '2026-12-29' and entry['rows'] == 1
    assert len(entry['sha256']) == 64 and entry['mtime_ns'] > 0
    before = (ledger_path.read_bytes(), ledger_path.stat().st_mtime_ns)
    second = store.write_kind_ledger('stock')
    assert second['changed'] is False
    assert (ledger_path.read_bytes(), ledger_path.stat().st_mtime_ns) == before
    # 构建期传入的写盘事实被采信（不重读文件也能落 rows / last_date）：
    # 先清掉上一版台账，否则 (bytes, mtime_ns) 命中会整条复用（那是设计行为）。
    ledger_path.unlink()
    payload = store.build_kind_ledger('stock', updates={
        '000001.SZ': {'last_date': '2026-12-31', 'rows': 7,
                      'bytes': entry['bytes'], 'sha256': 'a' * 64}})
    assert payload['symbols']['000001.SZ']['rows'] == 7
    assert payload['symbols']['000001.SZ']['last_date'] == '2026-12-31'


def test_sidecar_mode_switch_two_states(monkeypatch, tmp_path):
    """缺省继续回写逐件侧车（现有链路不变）；``ledger`` 停写并改由 kind 台账承接。"""
    daily_update = importlib.import_module('tools.daily_update')
    rel = 'quotes/stock/sz/000001.SZ.parquet'
    monkeypatch.delenv('QUANT_QUOTES_SIDECAR_MODE', raising=False)
    assert daily_update._quote_sidecar_ledger_only() is False
    calls: list[Path] = []

    def _spy(manifest, store_root, written, **_kwargs):
        calls.append(Path(manifest))
        return []

    monkeypatch.setattr(daily_update, 'refresh_manifest_files', _spy)
    daily_update._refresh(tmp_path, {rel: 1}, None, {}, workers=1)
    assert calls, '缺省 sidecar 模式必须照旧回写逐件侧车'
    calls.clear()
    monkeypatch.setenv('QUANT_QUOTES_SIDECAR_MODE', 'ledger')
    assert daily_update._quote_sidecar_ledger_only() is True
    daily_update._refresh(tmp_path, {rel: 1}, None, {}, workers=1)
    assert not calls, 'ledger 模式必须停写逐件侧车'
    root = _store_root(tmp_path)
    _frame('000001.SZ', [date(2026, 12, 29)]).write_parquet(
        root / 'quotes' / 'stock' / 'sz' / '000001.SZ.parquet')
    stats = daily_update._write_quote_ledgers(root, {rel: {'rows': 1, 'bytes': 1, 'sha256': 'x'}})
    ledger_path = paths.kind_ledger_path(root, 'stock')
    assert stats['stock']['changed'] is True and ledger_path.is_file()
    assert '000001.SZ' in json.loads(ledger_path.read_text(encoding='utf-8'))['symbols']
