"""地域映射生成工具测试（全离线，临时目录造 stock_basic 夹具）。

覆盖：脏 ``area``（行业门类 / 空值）过滤、未命中不猜省份、四项覆盖统计、
覆盖率阈值非零退出、正常落盘与列契约。
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import polars as pl

from tools import build_area_map as bam


def _write_stock_basic(root: Path, areas: list[str | None]) -> None:
    target = root / 'meta' / 'stock_basic.parquet'
    target.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        'ts_code': [f'6000{i:02d}.SH' for i in range(len(areas))],
        'area': areas,
    }, schema={'ts_code': pl.String, 'area': pl.String}).write_parquet(target)


# --------------------------------------------------------------- 判定规则
def test_classify_area_rules():
    assert bam.classify_area('C 制造业') == ('dirty_industry', None, None, None)
    assert bam.classify_area(' J 金融业') == ('dirty_industry', None, None, None)
    for empty in ('', '  ', '未知', '--', 'N/A', 'na', None):
        assert bam.classify_area(empty) == ('dirty_empty', None, None, None)
    assert bam.classify_area('火星') == ('unmapped', None, None, None)
    assert bam.classify_area('广东省') == ('mapped', '广东省', '440000', 'sina_area')
    assert bam.classify_area('广东') == ('mapped', '广东省', '440000', 'manual_alias')
    assert bam.classify_area('新疆') == ('mapped', '新疆维吾尔自治区', '650000',
                                       'manual_alias')


def test_shenzhen_kept_as_own_city_row():
    """深圳不并入广东：并入会让广东成分家数静默虚增。"""
    assert bam.classify_area('深圳') == ('mapped', '深圳市', '440300', 'manual_alias')
    assert bam.classify_area('深圳市') == ('mapped', '深圳市', '440300', 'manual_alias')


def test_build_area_map_stats_and_dirty_filter():
    areas = ['广东', 'C 制造业', '', '未知', '火星', '广东省', '深圳', None]
    frame, stats = bam.build_area_map(areas, date(2026, 12, 19))
    assert stats == {'total': 8, 'dirty_industry': 1, 'dirty_empty': 3,
                     'unmapped': 1, 'mapped': 3}
    assert frame.columns == list(bam.AREA_MAP_SCHEMA)
    assert sorted(frame['area'].to_list()) == ['广东', '广东省', '深圳']
    assert 'C 制造业' not in frame['area'].to_list(), '行业门类误写不得进映射表'
    levels = dict(zip(frame['area'].to_list(), frame['level'].to_list(), strict=True))
    assert levels['深圳'] == 'city' and levels['广东'] == 'province'
    assert bam.coverage(stats) == 0.375  # 1 - (1+3+1)/8


# --------------------------------------------------------------- 退出码
def test_missing_stock_basic_exits_3(tmp_path: Path):
    assert bam.run(['--store', str(tmp_path)]) == bam.EXIT_NO_DATA


def test_missing_area_column_exits_3(tmp_path: Path):
    target = tmp_path / 'meta' / 'stock_basic.parquet'
    target.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({'ts_code': ['600000.SH']}).write_parquet(target)
    assert bam.run(['--store', str(tmp_path)]) == bam.EXIT_NO_DATA


def test_low_coverage_exits_4_without_writing(tmp_path: Path):
    _write_stock_basic(tmp_path, ['广东'] + ['C 制造业'] * 5 + ['火星'] * 4)
    code = bam.run(['--store', str(tmp_path), '--apply'])
    assert code == bam.EXIT_COVERAGE
    assert not (tmp_path / 'meta' / 'region' / 'area_map.parquet').exists()


def test_coverage_gate_accepts_threshold_boundary(tmp_path: Path):
    """99/100 映射成功 -> 0.99 ≥ 0.98，允许落盘。"""
    _write_stock_basic(tmp_path, ['广东'] * 99 + ['火星'])
    code = bam.run(['--store', str(tmp_path), '--apply', '--updated-at', '2026-12-19'])
    assert code == bam.EXIT_OK
    table = pl.read_parquet(tmp_path / 'meta' / 'region' / 'area_map.parquet')
    assert table.height == 1
    row = table.row(0, named=True)
    assert row['area'] == '广东'
    assert row['province'] == '广东省'
    assert row['province_code'] == '440000'
    assert row['source'] == 'manual_alias'
    assert row['updated_at'] == date(2026, 12, 19)


def test_dry_run_does_not_write(tmp_path: Path):
    _write_stock_basic(tmp_path, ['广东', '江苏'])
    assert bam.run(['--store', str(tmp_path)]) == bam.EXIT_OK
    assert not (tmp_path / 'meta' / 'region' / 'area_map.parquet').exists()


def test_store_default_is_absolute_and_cwd_independent(tmp_path: Path,
                                                      monkeypatch) -> None:
    from src.data.local_store.paths import default_store_root
    monkeypatch.chdir(tmp_path)
    args = bam.build_parser().parse_args([])
    assert Path(args.store).is_absolute()
    assert Path(args.store) == default_store_root()


def test_explicit_dry_run_prints_plan_without_writing(tmp_path: Path, capsys) -> None:
    _write_stock_basic(tmp_path, ['广东', '江苏'])
    code = bam.run(['--store', str(tmp_path), '--dry-run'])
    assert code == bam.EXIT_OK
    out = capsys.readouterr().out
    target = (tmp_path / 'meta' / 'region' / 'area_map.parquet').resolve()
    assert '表=meta/region/area_map.parquet' in out
    assert f'目标={target}' in out
    assert '行数=2' in out
    assert '覆盖率=1.0000' in out
    assert not target.exists()
