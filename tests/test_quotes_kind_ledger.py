"""kind 级台账（逐件侧车的替代记账）+「停写逐件侧车」开关。

覆盖：
1. 台账落点 ``quotes/<kind>/ledger.json``（不落 ``<market>/``，不进逐件扫描面）；
2. ``build_kind_ledger`` / ``write_kind_ledger``：各标的最新日期 / 行数 / sha256 /
   mtime 与内容未变时的幂等（不重写文件）；
3. 开关 ``QUANT_QUOTES_SIDECAR_MODE`` 两态：缺省 ``sidecar`` 照旧回写逐件侧车
   （现有链路完全不变），``ledger`` 停写逐件侧车并改由 kind 台账承接；
   ``ledger`` 下「新增件补建侧车」也一并停写（否则下一轮会把侧车补回来）。
"""

from __future__ import annotations

import importlib
import json
import os
from datetime import date
from pathlib import Path

import polars as pl
import pytest

from src.data.local_store import paths
from src.data.local_store.store import LocalQuoteStore
from src.data.manifest_refresh import file_facts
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


def _isolate_env_file(monkeypatch, tmp_path: Path) -> None:
    """把 ``env_settings`` 的配置文件指向测试自建件，隔离根 `.env`。

    根 `.env` 已设 ``QUANT_QUOTES_SIDECAR_MODE=ledger``，只 ``delenv`` 清进程变量
    会回落到该文件，缺省态断言必然变红；这里不改真 `.env`，只换配置路径与缓存。
    """
    env_settings = importlib.import_module('src.utils.env_settings')
    monkeypatch.setattr(env_settings, 'ENV_FILE', tmp_path / '.env.isolated')
    monkeypatch.setattr(env_settings, '_env_file_cache', {'mtime': None, 'values': {}})


def test_sidecar_mode_switch_two_states(monkeypatch, tmp_path):
    """缺省继续回写逐件侧车（现有链路不变）；``ledger`` 停写并改由 kind 台账承接。"""
    daily_update = importlib.import_module('tools.daily_update')
    rel = 'quotes/stock/sz/000001.SZ.parquet'
    _isolate_env_file(monkeypatch, tmp_path)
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


def test_create_missing_sidecars_gated_by_ledger_mode(monkeypatch, tmp_path):
    """ledger 模式停写：本轮 changed 的行情件缺侧车也不补建；sidecar 模式照旧补建。"""
    daily_update = importlib.import_module('tools.daily_update')
    root = _store_root(tmp_path)
    rel = 'quotes/stock/sz/000001.SZ.parquet'
    parquet = root / rel
    _frame('000001.SZ', [date(2026, 12, 29)]).write_parquet(parquet)
    facts = {rel: file_facts(parquet)}
    sidecar = parquet.with_suffix('.manifest.json')

    monkeypatch.setenv('QUANT_QUOTES_SIDECAR_MODE', 'ledger')
    assert daily_update._create_missing_quote_sidecars(root, facts) == 0
    assert not sidecar.exists(), 'ledger 模式不得把已停写的侧车补建回来'

    monkeypatch.setenv('QUANT_QUOTES_SIDECAR_MODE', 'sidecar')
    assert daily_update._create_missing_quote_sidecars(root, facts) == 1
    assert sidecar.is_file()


# ----------------------------------------------------------------------
# 读侧接线：台账优先、侧车回退、两者缺失显式报错
# ----------------------------------------------------------------------
_CODE = '000001.SZ'
_REL = 'quotes/stock/sz/000001.SZ.parquet'


def _prepare(tmp_path: Path, *, ledger: bool, sidecar: bool,
             sidecar_rows: int | None = None) -> tuple[Path, Path, dict]:
    """造一只标的的行情件；按需写 kind 台账与逐件侧车，返回 (root, parquet, 磁盘事实)。"""
    root = _store_root(tmp_path)
    parquet = root / 'quotes' / 'stock' / 'sz' / f'{_CODE}.parquet'
    _frame(_CODE, [date(2026, 12, 29)]).write_parquet(parquet)
    if ledger:
        LocalQuoteStore(root).write_kind_ledger('stock')
    facts = file_facts(parquet)
    if sidecar:
        payload = {'path': _REL, 'rows': facts['rows'] if sidecar_rows is None else sidecar_rows,
                   'bytes': facts['bytes'], 'sha256': facts['sha256']}
        parquet.with_suffix('.manifest.json').write_text(
            json.dumps(payload), encoding='utf-8')
    return root, parquet, facts


def _verify(root: Path) -> dict:
    daily_update = importlib.import_module('tools.daily_update')
    return daily_update._verify(root, {_REL: 1}, {_REL}, {}, {})


def test_read_ledger_when_sidecar_missing_after_switch(monkeypatch, tmp_path):
    """① 台账存在 + 侧车缺失（切换后新日期）：仍能逐项判定，来源标 ledger。"""
    monkeypatch.setenv('QUANT_QUOTES_SIDECAR_MODE', 'ledger')
    root, parquet, _facts = _prepare(tmp_path, ledger=True, sidecar=False)
    assert not parquet.with_suffix('.manifest.json').exists()
    report = _verify(root)
    assert report['checked'] == 1 and report['unregistered'] == []
    assert report['problems'] == [] and report['failed'] == 0
    assert report['fact_sources'] == {'ledger': 1}


def test_ledger_wins_over_stale_sidecar_with_warning(monkeypatch, tmp_path):
    """② 台账与侧车值不一致：以台账为准判定通过，并留下可见告警。"""
    monkeypatch.setenv('QUANT_QUOTES_SIDECAR_MODE', 'ledger')
    root, _parquet, _facts = _prepare(tmp_path, ledger=True, sidecar=True,
                                      sidecar_rows=999)
    daily_update = importlib.import_module('tools.daily_update')
    warned: list[str] = []

    class _Logger:
        def warning(self, message, *args):
            warned.append(str(message).format(*args))

        def __getattr__(self, _name):  # pragma: no cover - 其余级别透传为空操作
            return lambda *_args, **_kwargs: None

    monkeypatch.setattr(daily_update, 'logger', _Logger())
    report = daily_update._verify(root, {_REL: 1}, {_REL}, {}, {})
    assert report['checked'] == 1 and report['failed'] == 0
    assert report['fact_sources'] == {'ledger': 1}
    assert report['ledger_sidecar_conflicts'] == 1
    assert any('以台账为准' in item for item in warned)


def test_fallback_to_sidecar_when_ledger_missing(tmp_path):
    """③ 台账缺失 + 侧车存在：回退逐件侧车，判定与有台账时等价。"""
    root, _parquet, _facts = _prepare(tmp_path, ledger=False, sidecar=True)
    report = _verify(root)
    assert report['checked'] == 1 and report['problems'] == []
    assert report['fact_sources'] == {'sidecar': 1}


def test_missing_both_is_explicit_error(monkeypatch, tmp_path):
    """④ 台账与侧车都缺失：ledger 模式下显式报错，不静默、不降级。"""
    monkeypatch.setenv('QUANT_QUOTES_SIDECAR_MODE', 'ledger')
    root, _parquet, _facts = _prepare(tmp_path, ledger=False, sidecar=False)
    report = _verify(root)
    assert report['orphan_quotes'] == [_REL]
    assert any('双双缺失' in item for item in report['problems'])
    assert report['checked'] == 0


def test_prev_sha256_from_ledger_without_hashing(tmp_path, monkeypatch):
    """写前取旧 sha256：无逐件侧车时改读 kind 台账，不触发流式重算。"""
    root, parquet, facts = _prepare(tmp_path, ledger=True, sidecar=False)
    from src.data import atomic_write

    def _boom(*_args, **_kwargs):
        raise AssertionError('命中台账时不应回退流式哈希')

    monkeypatch.setattr(atomic_write, '_hash_file', _boom)
    assert atomic_write._prev_sha256(parquet, root) == facts['sha256']


# ----------------------------------------------------------------------
# bootstrap 入口：以磁盘为真值，逐件侧车只做交叉校验（告警、不跳过）
# ----------------------------------------------------------------------
def _write_sidecar(parquet: Path, root: Path, *,
                   rows: int | None = None) -> dict:
    facts = file_facts(parquet)
    payload = {'path': parquet.relative_to(root).as_posix(),
               'rows': facts['rows'] if rows is None else rows,
               'bytes': facts['bytes'], 'sha256': facts['sha256']}
    parquet.with_suffix('.manifest.json').write_text(
        json.dumps(payload), encoding='utf-8')
    return payload


def _age_sidecar(parquet: Path, seconds: int) -> None:
    """把侧车 mtime 拨回 ``seconds`` 秒前（复现「侧车早于行情」）。"""
    sidecar = parquet.with_suffix('.manifest.json')
    stat = sidecar.stat()
    os.utime(sidecar, ns=(stat.st_atime_ns, stat.st_mtime_ns - seconds * 10**9))


def _snapshot(root: Path) -> dict[str, tuple[bytes, int]]:
    return {p.relative_to(root).as_posix(): (p.read_bytes(), p.stat().st_mtime_ns)
            for p in sorted(root.rglob('*')) if p.is_file()}


def test_bootstrap_generates_ledger_from_sidecars(tmp_path):
    from src.data.local_store.kind_ledger_bootstrap import bootstrap_kind_ledgers

    root = _store_root(tmp_path)
    day = date(2026, 12, 29)
    for code in ('000001.SZ', '000002.SZ'):
        parquet = root / 'quotes' / 'stock' / 'sz' / f'{code}.parquet'
        _frame(code, [day]).write_parquet(parquet)
        _write_sidecar(parquet, root)
    store = LocalQuoteStore(root)
    report_dir = tmp_path / 'reports'

    code, report = bootstrap_kind_ledgers(store, report_dir=report_dir)

    assert code == 0 and report['unreadable_total'] == 0
    ledger = json.loads(store.kind_ledger_path('stock').read_text(encoding='utf-8'))
    assert sorted(ledger['symbols']) == ['000001.SZ', '000002.SZ']
    entry = ledger['symbols']['000001.SZ']
    assert entry['last_date'] == '2026-12-29' and entry['rows'] == 1
    assert len(entry['sha256']) == 64 and entry['mtime_ns'] > 0
    assert report['kinds']['stock']['symbols'] == 2
    assert report['kinds']['stock']['cross_check']['rows_match'] == 2
    assert Path(report['report_path']).is_file()
    assert Path(report['report_path']).parent == report_dir
    assert {item['class'] for item in report['details']} == {'rows_match'}


def test_bootstrap_stale_sidecar_warns_but_still_writes(tmp_path):
    """侧车内容或 mtime 与磁盘不符：只告警计入清单，仍按磁盘实测写入台账。"""
    from src.data.local_store.kind_ledger_bootstrap import bootstrap_kind_ledgers

    root = _store_root(tmp_path)
    day = date(2026, 12, 29)
    rows_bad = root / 'quotes' / 'stock' / 'sz' / '000001.SZ.parquet'
    old = root / 'quotes' / 'stock' / 'sz' / '000002.SZ.parquet'
    _frame('000001.SZ', [day]).write_parquet(rows_bad)
    _frame('000002.SZ', [day]).write_parquet(old)
    _write_sidecar(rows_bad, root, rows=999)
    _write_sidecar(old, root)
    _age_sidecar(old, 3600)

    code, report = bootstrap_kind_ledgers(
        LocalQuoteStore(root), report_dir=tmp_path / 'reports')

    assert code == 0 and report['unreadable_total'] == 0
    ledger = json.loads(
        LocalQuoteStore(root).kind_ledger_path('stock').read_text(encoding='utf-8'))
    assert sorted(ledger['symbols']) == ['000001.SZ', '000002.SZ']
    # 台账取磁盘实测行数，不采信过期侧车。
    assert all(entry['rows'] == 1 for entry in ledger['symbols'].values())
    kinds = report['kinds']['stock']['cross_check']
    assert kinds == {'rows_match': 0, 'sidecar_stale': 2,
                     'sidecar_missing_fields': 0}
    reasons = {item['ts_code']: item['reason'] for item in report['details']}
    assert reasons['000001.SZ'] == 'rows_mismatch'
    assert reasons['000002.SZ'] == 'sidecar_older_than_parquet'


def test_bootstrap_missing_sidecar_counts_as_missing_fields(tmp_path):
    """侧车缺失/缺字段：计入「侧车缺字段」类，标的照旧入台账。"""
    from src.data.local_store.kind_ledger_bootstrap import bootstrap_kind_ledgers

    root = _store_root(tmp_path)
    day = date(2026, 12, 29)
    no_sidecar = root / 'quotes' / 'stock' / 'sz' / '000001.SZ.parquet'
    no_field = root / 'quotes' / 'stock' / 'sz' / '000002.SZ.parquet'
    _frame('000001.SZ', [day]).write_parquet(no_sidecar)
    _frame('000002.SZ', [day]).write_parquet(no_field)
    _write_sidecar(no_field, root)
    payload = json.loads(no_field.with_suffix('.manifest.json').read_text(encoding='utf-8'))
    payload.pop('sha256')
    no_field.with_suffix('.manifest.json').write_text(
        json.dumps(payload), encoding='utf-8')

    code, report = bootstrap_kind_ledgers(
        LocalQuoteStore(root), report_dir=tmp_path / 'reports')

    assert code == 0
    kinds = report['kinds']['stock']['cross_check']
    assert kinds == {'rows_match': 0, 'sidecar_stale': 0,
                     'sidecar_missing_fields': 2}
    reasons = {item['ts_code']: item['reason'] for item in report['details']}
    assert reasons['000001.SZ'] == 'sidecar_missing'
    assert reasons['000002.SZ'] == 'field_missing:sha256'
    ledger = json.loads(
        LocalQuoteStore(root).kind_ledger_path('stock').read_text(encoding='utf-8'))
    assert sorted(ledger['symbols']) == ['000001.SZ', '000002.SZ']


def test_bootstrap_refuses_existing_ledger_and_writes_nothing(tmp_path):
    from src.data.local_store.kind_ledger_bootstrap import bootstrap_kind_ledgers

    root = _store_root(tmp_path)
    parquet = root / 'quotes' / 'stock' / 'sz' / '000001.SZ.parquet'
    _frame('000001.SZ', [date(2026, 12, 29)]).write_parquet(parquet)
    _write_sidecar(parquet, root)
    store = LocalQuoteStore(root)
    store.write_kind_ledger('stock')
    before = _snapshot(tmp_path)

    code, report = bootstrap_kind_ledgers(
        store, report_dir=tmp_path / 'reports')

    assert code == 2 and report['status'] == 'refused'
    assert _snapshot(tmp_path) == before
    assert not (tmp_path / 'reports').exists()


def test_bootstrap_dry_run_writes_no_ledger(tmp_path):
    from src.data.local_store.kind_ledger_bootstrap import bootstrap_kind_ledgers

    root = _store_root(tmp_path)
    parquet = root / 'quotes' / 'stock' / 'sz' / '000001.SZ.parquet'
    _frame('000001.SZ', [date(2026, 12, 29)]).write_parquet(parquet)
    _write_sidecar(parquet, root)
    store = LocalQuoteStore(root)
    before = _snapshot(tmp_path)

    code, report = bootstrap_kind_ledgers(
        store, dry_run=True, report_dir=tmp_path / 'reports')

    assert code == 0 and report['dry_run'] is True
    assert report['kinds']['stock'] == {
        'symbols': 1, 'rows': 1,
        'cross_check': {'rows_match': 1, 'sidecar_stale': 0,
                        'sidecar_missing_fields': 0},
        'unreadable': 0,
        'write': False, 'reason': 'dry_run'}
    assert not store.kind_ledger_path('stock').exists()
    after = {k: v for k, v in _snapshot(tmp_path).items()
             if not k.startswith('reports/')}
    assert after == before


def test_bootstrap_unreadable_parquet_is_listed_and_skipped(tmp_path):
    """只有 parquet 本身读不出元数据才跳过，且单列原因、退出码 1。"""
    from src.data.local_store.kind_ledger_bootstrap import bootstrap_kind_ledgers

    root = _store_root(tmp_path)
    good = root / 'quotes' / 'stock' / 'sz' / '000001.SZ.parquet'
    _frame('000001.SZ', [date(2026, 12, 29)]).write_parquet(good)
    _write_sidecar(good, root)
    broken = root / 'quotes' / 'stock' / 'sz' / '000002.SZ.parquet'
    broken.write_bytes(b'not a parquet')

    code, report = bootstrap_kind_ledgers(
        LocalQuoteStore(root), report_dir=tmp_path / 'reports')

    assert code == 1 and report['unreadable_total'] == 1
    assert report['unreadable'][0]['ts_code'] == '000002.SZ'
    assert report['unreadable'][0]['reason']
    ledger = json.loads(
        LocalQuoteStore(root).kind_ledger_path('stock').read_text(encoding='utf-8'))
    assert sorted(ledger['symbols']) == ['000001.SZ']


def test_bootstrap_futures_uses_trade_date(tmp_path):
    """期货没有 ``date`` 列：末日按 ``trade_date`` 取，不能整类判成不可读。"""
    from src.data.local_store.kind_ledger_bootstrap import bootstrap_kind_ledgers

    root = tmp_path / 'store'
    parquet = root / 'quotes' / 'futures' / 'cffex' / 'IC1505.CFX.parquet'
    parquet.parent.mkdir(parents=True)
    columns = QUOTE_COLUMNS['futures']
    data: dict[str, list[object]] = {name: [1.0] for name in columns}
    data['ts_code'] = ['IC1505.CFX']
    data['trade_date'] = [date(2015, 5, 18)]
    pl.DataFrame(data).select(columns).write_parquet(parquet)
    _write_sidecar(parquet, root)

    code, report = bootstrap_kind_ledgers(
        LocalQuoteStore(root), report_dir=tmp_path / 'reports')

    assert code == 0 and report['kinds']['futures']['symbols'] == 1, report['skipped']
    ledger = json.loads(
        LocalQuoteStore(root).kind_ledger_path('futures').read_text(encoding='utf-8'))
    assert ledger['symbols']['IC1505.CFX']['last_date'] == '2015-05-18'


def test_bootstrap_rejects_report_dir_inside_data(tmp_path):
    """输出越界：清单落 ``data/`` 时在写台账前失败，不留半成品。"""
    from src.data.local_store.kind_ledger_bootstrap import bootstrap_kind_ledgers

    root = _store_root(tmp_path)
    parquet = root / 'quotes' / 'stock' / 'sz' / '000001.SZ.parquet'
    _frame('000001.SZ', [date(2026, 12, 29)]).write_parquet(parquet)
    _write_sidecar(parquet, root)
    store = LocalQuoteStore(root)

    with pytest.raises(PermissionError):
        bootstrap_kind_ledgers(
            store, report_dir=paths.project_root() / 'data')
    assert not store.kind_ledger_path('stock').exists()
