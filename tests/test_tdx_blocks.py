#!/usr/bin/env python3

"""通达信板块文件解析适配：正常 / 空 / 截断 / 编码异常 / 未知类型 / CLI 契约。

fixture 全部为按通达信 ``hq_cache`` 二进制布局构造的最小文件，不依赖真实
通达信安装目录，也不访问行情服务器。
"""

from __future__ import annotations

import struct
from datetime import date
from pathlib import Path

import polars as pl
import pytest

from src.data.sources import tdx_blocks as tb

DAY = date(2026, 12, 19)


def _record(name: str, members: list[tuple[int, str]], raw_type: int = 1) -> bytes:
    """构造一条板块记录：名称 9 字节 GBK + 分类码 + 成分数 + 成分。"""
    raw_name = name.encode('gbk')[:tb.NAME_SIZE].ljust(tb.NAME_SIZE, b'\x00')
    body = b''.join(bytes([market]) + code.encode('ascii') for market, code in members)
    return raw_name + struct.pack('<HH', raw_type, len(members)) + body


def _block_file(*records: bytes) -> bytes:
    return b'\x00' * tb.HEADER_SIZE + b''.join(records)


def _write(cache: Path, name: str, payload: bytes) -> Path:
    cache.mkdir(parents=True, exist_ok=True)
    path = cache / name
    path.write_bytes(payload)
    return path


def test_parse_concept_file_normal() -> None:
    payload = _block_file(
        _record('人工智能', [(1, '600000'), (0, '000001')]),
        _record('半导体', [(1, '688981')]),
    )
    result = tb.parse_block_bytes(payload, 'block_gn.dat', 'concept', DAY)

    assert result.issues == []
    assert result.frame.columns == list(tb.OUTPUT_COLUMNS)
    assert result.frame.height == 3
    assert result.frame['sector_type'].unique().to_list() == ['concept']
    assert result.frame['source'].unique().to_list() == ['tdx']
    assert result.frame['snapshot_date'].unique().to_list() == [DAY]
    assert result.frame['in_date'].unique().to_list() == [DAY]
    assert result.frame['out_date'].unique().to_list() == [None]
    assert result.frame['ts_code'].to_list() == ['600000.SH', '000001.SZ', '688981.SH']
    assert set(result.frame['sector_id'].unique().to_list()) == {
        'concept:人工智能', 'concept:半导体'}


def test_block_dat_splits_region_and_style() -> None:
    payload = _block_file(
        _record('广东', [(0, '000001'), (1, '600000')]),
        _record('次新股', [(1, '603000')]),
    )
    result = tb.parse_block_bytes(payload, 'block.dat', 'style', DAY)

    kinds = dict(zip(result.frame['sector_name'].to_list(),
                     result.frame['sector_type'].to_list(), strict=True))
    assert kinds == {'广东': 'region', '次新股': 'style'}
    assert result.frame.filter(pl.col('sector_type') == 'region').height == 2


def test_block_dir_collects_known_files(tmp_path: Path) -> None:
    cache = tmp_path / 'T0002' / 'hq_cache'
    _write(cache, 'block_gn.dat', _block_file(_record('人工智能', [(1, '600000')])))
    _write(cache, 'block_zs.dat', _block_file(_record('沪深300', [(1, '510300')])))
    _write(cache, 'block_xx.dat', _block_file(_record('未知块', [(1, '600000')])))

    result = tb.parse_block_dir(tmp_path, DAY)

    assert sorted(result.frame['sector_type'].unique().to_list()) == ['concept', 'index']


def test_empty_file_is_recorded_not_raised(tmp_path: Path) -> None:
    result = tb.parse_block_file(_write(tmp_path, 'block_gn.dat', b''), snapshot_date=DAY)

    assert result.frame.height == 0
    assert result.frame.columns == list(tb.OUTPUT_COLUMNS)
    assert [issue.reason for issue in result.issues] == ['empty_file']


def test_header_only_file_has_no_rows_and_no_issue(tmp_path: Path) -> None:
    payload = b'\x00' * tb.HEADER_SIZE
    result = tb.parse_block_file(_write(tmp_path, 'block_gn.dat', payload), snapshot_date=DAY)

    assert result.frame.height == 0
    assert result.issues == []


def test_truncated_header_is_recorded(tmp_path: Path) -> None:
    result = tb.parse_block_file(
        _write(tmp_path, 'block_gn.dat', b'\x00' * 100), snapshot_date=DAY)

    assert result.frame.height == 0
    assert result.issues[0].reason == 'truncated_header:100'


def test_truncated_members_keeps_previous_blocks() -> None:
    good = _record('人工智能', [(1, '600000')])
    bad = _record('半导体', [(1, '688981'), (0, '000001')])[:-3]
    result = tb.parse_block_bytes(_block_file(good, bad), 'block_gn.dat', 'concept', DAY)

    assert result.frame['sector_name'].to_list() == ['人工智能']
    assert result.issues[0].reason == 'truncated_members:半导体:2'
    assert result.issues[0].offset == tb.HEADER_SIZE + len(good)


def test_encoding_anomaly_uses_replacement_and_keeps_member() -> None:
    broken_name = b'\xff\xfe\x80' + b'\x00' * 6
    payload = _block_file(
        broken_name + struct.pack('<HH', 1, 1) + bytes([1]) + b'600000')
    result = tb.parse_block_bytes(payload, 'block_gn.dat', 'concept', DAY)

    assert result.frame.height == 1
    assert result.frame['ts_code'].to_list() == ['600000.SH']
    assert '\ufffd' in result.frame['sector_name'][0]


def test_unknown_block_type_and_invalid_member_code() -> None:
    payload = _block_file(
        _record('未知块', [(9, 'ABCDEF'), (1, '600000')]),
        _record('', []),
    )
    result = tb.parse_block_bytes(payload, 'block_custom.dat', 'unknown', DAY)

    assert result.frame['sector_type'].unique().to_list() == ['unknown']
    assert result.frame['ts_code'].to_list() == ['600000.SH']
    assert result.issues[0].reason == 'invalid_member_code:未知块'


def test_from_dir_missing_raises(tmp_path: Path) -> None:
    with pytest.raises(tb.BlockFileNotFound):
        tb.parse_block_dir(tmp_path / 'not_installed', DAY)


def test_from_dir_without_block_files_raises(tmp_path: Path) -> None:
    (tmp_path / 'T0002' / 'hq_cache').mkdir(parents=True)
    with pytest.raises(tb.BlockFileNotFound):
        tb.parse_block_dir(tmp_path, DAY)


def test_cli_requires_source_argument() -> None:
    assert tb.main([]) == tb.EXIT_ARGS


def test_cli_missing_dir_exit_code(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    code = tb.main(['--from-dir', str(tmp_path / 'nope')])

    assert code == tb.EXIT_NO_FILE
    assert '通达信板块目录不存在' in capsys.readouterr().err


def test_cli_writes_outside_data_dir(tmp_path: Path) -> None:
    cache = tmp_path / 'T0002' / 'hq_cache'
    _write(cache, 'block_gn.dat', _block_file(_record('人工智能', [(1, '600000')])))
    out = tmp_path / 'members.parquet'

    assert tb.main(['--from-dir', str(tmp_path), '--out', str(out),
                    '--snapshot-date', '2026-12-19']) == tb.EXIT_OK
    frame = pl.read_parquet(out)
    assert frame.height == 1
    assert frame['snapshot_date'].to_list() == [DAY]


def test_write_output_rejects_repo_data_dir() -> None:
    frame = tb._empty_frame()
    repo_data = Path(tb.__file__).resolve().parents[3] / 'data' / 'x.csv'
    with pytest.raises(ValueError, match='禁止写入 data/'):
        tb.write_output(frame, repo_data)


def test_remote_without_pytdx(monkeypatch: pytest.MonkeyPatch,
                              capsys: pytest.CaptureFixture[str]) -> None:
    def _raise() -> None:
        raise tb.TdxRemoteUnavailable('pytdx 未安装（可选组 tdx）')

    monkeypatch.setattr(tb, '_import_pytdx', _raise)
    assert tb.main(['--remote']) == tb.EXIT_REMOTE_UNAVAILABLE
    assert 'pytdx 未安装' in capsys.readouterr().err


class _FakeApi:
    def __init__(self, rows: list[dict[str, str]], connect_ok: bool = True) -> None:
        self.rows = rows
        self.connect_ok = connect_ok

    def connect(self, host: str, port: int, time_out: int = 3) -> bool:
        return self.connect_ok

    def disconnect(self) -> None:
        return None

    def get_block_info(self, blockfile: int, start: int, size: int) -> list[dict[str, str]]:
        # 与真实服务器一致：各板块文件返回各自内容，这里只在 block.dat（0）给行
        return self.rows if blockfile == 0 else []


def _patch_api(monkeypatch: pytest.MonkeyPatch, api: _FakeApi) -> None:
    monkeypatch.setattr(tb, '_import_pytdx', lambda: (lambda: api))


def test_remote_unreachable_is_classified(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_api(monkeypatch, _FakeApi([], connect_ok=False))
    with pytest.raises(tb.TdxRemoteUnreachable):
        tb.fetch_remote_blocks(DAY, servers=[('127.0.0.1', 1)])


def test_remote_empty_is_classified(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_api(monkeypatch, _FakeApi([]))
    with pytest.raises(tb.TdxRemoteEmpty):
        tb.fetch_remote_blocks(DAY, servers=[('127.0.0.1', 1)])


def test_remote_rows_are_normalized(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_api(monkeypatch, _FakeApi([{'blockname': '广东', 'code': '1600000'}]))
    result = tb.fetch_remote_blocks(DAY, servers=[('127.0.0.1', 1)])

    assert result.frame.columns == list(tb.OUTPUT_COLUMNS)
    assert result.frame['ts_code'].to_list() == ['600000.SH']
    assert result.frame['sector_type'].to_list() == ['region']
    assert result.frame['source'].to_list() == ['tdx']


# ------------------------------------------------------- 列存写入需显式许可
def test_store_write_requires_explicit_flag(tmp_path: Path,
                                            monkeypatch: pytest.MonkeyPatch) -> None:
    store = tmp_path / 'store'
    (store / 'meta').mkdir(parents=True)
    monkeypatch.setattr(tb, 'store_root', lambda: store)
    frame = pl.DataFrame({'sector_id': ['region:广东省']})
    target = store / 'meta' / 'region_members.parquet'

    with pytest.raises(ValueError, match='allow-store-write'):
        tb.write_output(frame, target)
    assert not target.exists()

    assert tb.write_output(frame, target, allow_store_write=True) == target
    assert target.exists()
