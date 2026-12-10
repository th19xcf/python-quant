"""数据资产自动快照的回归测试（行数=契约表数、日期口径与 freshness 一致）。"""

from datetime import date, datetime

from src.data.dataset_contracts import CONTRACTS
from src.data.quality import freshness as fq
from tools import data_asset_snapshot as snap

STORE = snap.ROOT / 'data' / 'local_store'


def _rows():
    return snap.build_snapshot(STORE, as_of=date(2026, 11, 27))


def test_default_output_is_fixed_docs_path():
    assert snap.DEFAULT_OUTPUT == snap.ROOT / 'docs' / '数据快照_auto.md'


def test_snapshot_rows_equal_contract_tables():
    rows = _rows()
    assert len(rows) == len(CONTRACTS) == 49
    assert [row.key for row in rows] == [contract.key for contract in CONTRACTS]


def test_latest_date_matches_freshness_source():
    """最新日期必须取 freshness 的权威字段，而不是契约的通用日期列。

    典型反例：``financials_income`` 契约日期列是 ``end_date``（报告期），
    freshness 权威字段是 ``ann_date``（可见日）；两者不同才算取数口径一致。
    """
    rows = {row.key: row for row in _rows()}
    for spec in snap._freshness_specs().values():
        contract_key = next(
            (key for key, alias in snap.FRESHNESS_ALIASES.items() if alias == spec.key),
            spec.key,
        )
        if contract_key not in rows:
            continue
        expected = snap._freshness_latest(STORE, spec)
        assert rows[contract_key].latest_date == expected, contract_key
    # 财务表的日期语义确实取自 ann_date（与契约 end_date 不同）
    income = rows['financials_income']
    ann_spec = snap._freshness_specs()['financials_income']
    assert income.latest_date == snap._freshness_latest(STORE, ann_spec)


def test_render_has_auto_marker_and_expected_columns():
    rows = _rows()[:2]
    text = snap.render_markdown(
        rows, generated_at=datetime(2026, 11, 30, 9, 0, 0), root=STORE,
        as_of=date(2026, 11, 30), anchor=date(2026, 11, 27),
    )
    assert '本文件自动生成，勿手改' in text
    assert '| 表名 | 最新日期 | 行数 | 滞后交易日数 | cadence | 是否登记缺口/停更 |' in text
    assert '生成时间：2026-11-30T09:00:00' in text


def test_daily_step_skips_non_trading_day():
    from types import SimpleNamespace

    from tools import daily_update as du

    plan = SimpleNamespace(root=STORE, latest=date(2026, 11, 29))
    ok, detail = du._step_data_snapshot(plan)
    assert ok is True and '非交易日' in detail


def test_skip_when_same_trading_day_already_generated(tmp_path):
    out = tmp_path / 'snapshot.md'
    out.write_text('> 生成时间：2026-11-27T18:00:00；\n', encoding='utf-8')
    path, rows, skipped = snap.generate_snapshot(
        tmp_path, out=out, as_of=date(2026, 11, 27),
        skip_if_generated_on=date(2026, 11, 27),
    )
    assert skipped is True and rows == []
    assert snap._generated_on(path) == date(2026, 11, 27)
    # 交易日不同则不跳过（这里只校验门控比较，不触发真实扫描）
    assert snap._generated_on(out) != date(2026, 11, 28)


def test_snapshot_is_mirrored_to_backup_and_idempotent(tmp_path, monkeypatch):
    """生成后立即镜像到备份仓：首次复制、二次同大小同 mtime 跳过。"""
    from tools import daily_update as du

    monkeypatch.setattr(du, 'ROOT', tmp_path)
    monkeypatch.setenv('QUANT_BACKUP_LOCK_PATH', str(tmp_path / '_locks' / 'backup.lock'))
    source = tmp_path / 'docs' / '数据快照_auto.md'
    source.parent.mkdir(parents=True)
    source.write_text('v1', encoding='utf-8')
    dst_root = tmp_path / 'backup'

    detail = du._mirror_snapshot_to_backup(source, dst_root=dst_root)
    target = dst_root / 'docs' / '数据快照_auto.md'
    assert target.read_text(encoding='utf-8') == 'v1'
    assert '已镜像到备份仓' in detail

    again = du._mirror_snapshot_to_backup(source, dst_root=dst_root)
    assert '已是当日版本' in again


def test_snapshot_mirror_degrades_when_backup_unavailable(tmp_path, monkeypatch):
    """备份仓不可用只记提示，不让快照步骤抛错。"""
    from tools import backup_root
    from tools import daily_update as du
    from tools.backup_root import BackupRootError

    monkeypatch.setattr(du, 'ROOT', tmp_path)
    source = tmp_path / 'docs' / '数据快照_auto.md'
    source.parent.mkdir(parents=True)
    source.write_text('v1', encoding='utf-8')

    def _raise() -> None:
        raise BackupRootError('未配置')

    monkeypatch.setattr(backup_root, 'resolve_backup_root', _raise)
    detail = du._mirror_snapshot_to_backup(source)
    assert '备份仓不可用' in detail

