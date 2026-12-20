"""概念 / 地域板块成分采集工具测试（全离线，只注入假取数器，不联网）。

覆盖探源报告要求的五类：分页拼接、空概念、退出码分级（无数据 / 被拦 /
参数不支持）、覆盖率闸门、快照与历史 diff 语义；另验证单连接串行与
「失败不重试」。
"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import polars as pl
import pytest

from tools import fetch_sector_members as fsm


class FakeClient:
    """按 URL 子串返回预置响应；未命中返回 ``null``（新浪空页语义）。"""

    def __init__(self, responses: dict[str, str] | None = None) -> None:
        self.responses = responses or {}
        self.urls: list[str] = []
        self.requests = 0

    def get_text(self, url: str) -> str:
        self.requests += 1
        self.urls.append(url)
        for key, value in self.responses.items():
            if key in url:
                if value == '__blocked__':
                    raise fsm.SourceBlocked(f'HTTP 502: {url}')
                return value
        return 'null'


def _member_page(codes: list[str]) -> str:
    items = [{'symbol': f'{"sh" if code.startswith("6") else "sz"}{code}',
              'code': code, 'name': '样本'} for code in codes]
    return json.dumps(items, ensure_ascii=False)


def _board_list(mapping: dict[str, str]) -> str:
    return 'var S_Finance_bankuai_sinaindustry = ' + json.dumps(mapping, ensure_ascii=False) + ';'


# ------------------------------------------------------------------ 解析
def test_parse_board_list_accepts_both_value_layouts():
    text = _board_list({
        'gn_hwqc': 'gn_hwqc,华为汽车,97,1.2,1000',
        'diyu_650000': '新疆维吾尔自治区,61,0.5,20',
    })
    assert fsm.parse_board_list(text) == [
        ('gn_hwqc', '华为汽车', 97),
        ('diyu_650000', '新疆维吾尔自治区', 61),
    ]


def test_parse_board_list_rejects_schema_change():
    """名称或成分家数缺失即判 schema 变更（退出码 4），不静默写空。"""
    with pytest.raises(fsm.SourceBlocked):
        fsm.parse_board_list(_board_list({'gn_a': 'gn_a,某概念'}))
    with pytest.raises(fsm.SourceBlocked):
        fsm.parse_board_list('<!DOCTYPE html><html>502</html>')


def test_parse_region_node_requires_division_code():
    assert fsm.parse_region_node('diyu_650000') == '650000'
    with pytest.raises(fsm.SourceBlocked):
        fsm.parse_region_node('gn_hwqc')
    with pytest.raises(fsm.SourceBlocked):
        fsm.parse_region_node('diyu_65')


# -------------------------------------------------------------- 分页拼接
def test_pagination_concatenates_pages():
    first = [f'60{i:04d}' for i in range(100)]
    second = [f'00{i:04d}' for i in range(37)]
    client = FakeClient({
        'page=1&num=100': _member_page(first),
        'page=2&num=100': _member_page(second),
    })
    codes = fsm.fetch_node_members(client, 'gn_a')
    assert len(codes) == 137
    assert codes[0] == '600000.SH'
    assert codes[-1] == '000036.SZ'
    assert client.requests == 2


def test_pagination_stops_when_page_is_short():
    client = FakeClient({'page=1&num=3': _member_page(['600000', '600001'])})
    assert len(fsm.fetch_node_members(client, 'gn_a', page_size=3)) == 2
    assert client.requests == 1


def test_pagination_stops_on_empty_page():
    client = FakeClient({'page=1&num=2': _member_page(['600000', '600001'])})
    codes = fsm.fetch_node_members(client, 'gn_a', page_size=2)
    assert len(codes) == 2
    assert client.requests == 2  # 满页后翻到第二页拿到 null 才停


# ---------------------------------------------------------------- 空概念
def test_empty_concept_contributes_no_rows():
    boards = [('gn_a', '概念A', 1), ('gn_empty', '空概念', 0)]
    rows = fsm.concept_rows(boards, {'gn_a': ['600000.SH']}, date(2026, 12, 19), 'sina_board')
    assert [row['sector_id'] for row in rows] == ['concept:概念A']
    assert rows[0]['sector_type'] == 'concept'
    assert rows[0]['sector_name'] == '概念A'
    assert rows[0]['market'] == 'SH'
    assert rows[0]['raw_type'] is None and rows[0]['block_file'] is None


def test_run_exits_3_when_board_list_empty(tmp_path: Path):
    client = FakeClient({'param=class': 'var x = {};'})
    code = fsm.run(['--store', str(tmp_path), '--scope', 'concept'], client=client)
    assert code == fsm.EXIT_NO_DATA


def test_run_exits_3_when_all_members_empty(tmp_path: Path):
    client = FakeClient({'param=class': _board_list({'gn_a': 'gn_a,概念A,2'})})
    code = fsm.run(['--store', str(tmp_path), '--scope', 'concept'], client=client)
    assert code == fsm.EXIT_NO_DATA


# ------------------------------------------------------------ 退出码分级
def test_run_exits_4_when_link_blocked(tmp_path: Path):
    client = FakeClient({'param=class': '__blocked__'})
    assert fsm.run(['--store', str(tmp_path), '--scope', 'concept'],
                   client=client) == fsm.EXIT_BLOCKED
    assert client.requests == 1, '链路被拦不得重试加压'


def test_run_exits_4_on_broken_member_page(tmp_path: Path):
    client = FakeClient({
        'param=class': _board_list({'gn_a': 'gn_a,概念A,1'}),
        'node=gn_a': '<html>502</html>',
    })
    assert fsm.run(['--store', str(tmp_path), '--scope', 'concept', '--limit', '1'],
                   client=client) == fsm.EXIT_BLOCKED


def test_eastmoney_has_no_region_channel(tmp_path: Path):
    client = FakeClient()
    code = fsm.run(['--store', str(tmp_path), '--scope', 'region',
                    '--source', 'eastmoney'], client=client)
    assert code == fsm.EXIT_USAGE
    assert client.requests == 0


def test_region_scope_collects_province_board(tmp_path: Path):
    client = FakeClient({
        'param=area': _board_list({'diyu_650000': '新疆维吾尔自治区,1,0.0,1'}),
        'node=diyu_650000': _member_page(['600000']),
    })
    code = fsm.run(['--store', str(tmp_path), '--scope', 'region',
                    '--apply', '--snapshot-date', '2026-12-19'], client=client)
    assert code == fsm.EXIT_OK
    table = pl.read_parquet(tmp_path / 'meta' / 'region_members.parquet')
    row = table.row(0, named=True)
    assert row['sector_type'] == 'region'
    assert row['sector_id'] == 'region:新疆维吾尔自治区'
    assert row['sector_name'] == '新疆维吾尔自治区'
    assert row['ts_code'] == '600000.SH'
    assert row['market'] == 'SH'
    assert row['source'] == 'sina_area'


# ---------------------------------------------------------------- 覆盖率
def _write_stock_basic(root: Path, codes: list[str]) -> None:
    target = root / 'meta' / 'stock_basic.parquet'
    target.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({'ts_code': codes}).write_parquet(target)


def test_coverage_below_threshold_exits_5_without_writing(tmp_path: Path):
    _write_stock_basic(tmp_path, [f'6000{i:02d}.SH' for i in range(10)])
    client = FakeClient({
        'param=class': _board_list({'gn_a': 'gn_a,概念A,1'}),
        'node=gn_a': _member_page(['600000']),
    })
    code = fsm.run(['--store', str(tmp_path), '--scope', 'concept',
                    '--apply', '--snapshot-date', '2026-12-19'], client=client)
    assert code == fsm.EXIT_COVERAGE
    assert not (tmp_path / 'meta' / 'concept_members.parquet').exists()


def test_coverage_unmeasured_is_not_pass(tmp_path: Path):
    """缺名录时不得当成通过：只告警，覆盖率记 None。"""
    client = FakeClient({
        'param=class': _board_list({'gn_a': 'gn_a,概念A,1'}),
        'node=gn_a': _member_page(['600000']),
    })
    code = fsm.run(['--store', str(tmp_path), '--scope', 'concept',
                    '--snapshot-date', '2026-12-19', '--json'], client=client)
    assert code == fsm.EXIT_OK
    assert fsm.coverage_ratio(pl.DataFrame({'ts_code': ['600000.SH']}), None) is None


# ------------------------------------------------------- 快照 + 历史 diff
def test_run_apply_writes_snapshot_columns(tmp_path: Path):
    client = FakeClient({
        'param=class': _board_list({'gn_a': 'gn_a,概念A,1'}),
        'node=gn_a': _member_page(['600000']),
    })
    code = fsm.run(['--store', str(tmp_path), '--scope', 'concept', '--apply',
                    '--snapshot-date', '2026-12-19'], client=client)
    assert code == fsm.EXIT_OK
    table = pl.read_parquet(tmp_path / 'meta' / 'concept_members.parquet')
    assert table.columns == list(fsm.CONCEPT_SCHEMA)
    row = table.row(0, named=True)
    assert row['sector_id'] == 'concept:概念A'
    assert row['ts_code'] == '600000.SH'
    assert row['in_date'] == date(2026, 12, 19)
    assert row['out_date'] is None
    assert row['snapshot_date'] == date(2026, 12, 19)


def test_merge_history_marks_in_and_out_dates():
    existing = pl.DataFrame([
        {'sector_type': 'concept', 'sector_id': 'concept:概念A', 'sector_name': '概念A',
         'ts_code': '600000.SH', 'market': 'SH', 'raw_type': None, 'block_file': None,
         'in_date': date(2026, 12, 18), 'out_date': None, 'source': 'sina_board',
         'snapshot_date': date(2026, 12, 18)},
    ], schema=fsm.CONCEPT_SCHEMA)
    new_rows = [{'sector_type': 'concept', 'sector_id': 'concept:概念A',
                 'sector_name': '概念A', 'ts_code': '600001.SH', 'market': 'SH',
                 'raw_type': None, 'block_file': None,
                 'in_date': date(2026, 12, 19), 'out_date': None, 'source': 'sina_board',
                 'snapshot_date': date(2026, 12, 19)}]
    merged = {row['ts_code']: row for row in
              fsm.merge_history(existing, new_rows, fsm.CONCEPT_KEYS, date(2026, 12, 19))}
    assert merged['600000.SH']['out_date'] == date(2026, 12, 19)
    assert merged['600001.SH']['in_date'] == date(2026, 12, 19)
    assert merged['600001.SH']['out_date'] is None


def test_merge_history_keeps_existing_in_date_for_retained_member():
    existing = pl.DataFrame([
        {'sector_type': 'concept', 'sector_id': 'concept:概念A', 'sector_name': '概念A',
         'ts_code': '600000.SH', 'market': 'SH', 'raw_type': None, 'block_file': None,
         'in_date': date(2026, 12, 1), 'out_date': None, 'source': 'sina_board',
         'snapshot_date': date(2026, 12, 1)},
    ], schema=fsm.CONCEPT_SCHEMA)
    new_rows = [{'sector_type': 'concept', 'sector_id': 'concept:概念A',
                 'sector_name': '概念A', 'ts_code': '600000.SH', 'market': 'SH',
                 'raw_type': None, 'block_file': None,
                 'in_date': date(2026, 12, 19), 'out_date': None, 'source': 'sina_board',
                 'snapshot_date': date(2026, 12, 19)}]
    merged = fsm.merge_history(existing, new_rows, fsm.CONCEPT_KEYS, date(2026, 12, 19))
    assert len(merged) == 1
    assert merged[0]['in_date'] == date(2026, 12, 1)
    assert merged[0]['snapshot_date'] == date(2026, 12, 19)


def test_output_schema_matches_tdx_blocks():
    """三路（新浪 / 东财 / 通达信）成分表必须同列同型，可直接纵向拼接。"""
    from src.data.sources import tdx_blocks as tb

    assert list(fsm.CONCEPT_SCHEMA) == list(tb.OUTPUT_COLUMNS)
    assert list(fsm.REGION_SCHEMA) == list(tb.OUTPUT_COLUMNS)
    assert fsm.CONCEPT_SCHEMA == tb._schema()


def test_legacy_concept_table_upgraded_to_unified_schema(tmp_path: Path):
    """旧版 7 列概念表首次升级时保留 in_date，不丢历史。"""
    legacy = pl.DataFrame([
        {'concept_id': 'gn_a', 'concept_name': '概念A', 'ts_code': '600000.SH',
         'in_date': date(2026, 12, 1), 'out_date': None, 'source': 'sina_board',
         'snapshot_date': date(2026, 12, 1)},
    ])
    upgraded = fsm._upgrade_legacy(legacy, 'concept', 'concept_id', 'concept_name')
    assert upgraded is not None
    assert list(upgraded.columns) == list(fsm.CONCEPT_SCHEMA)
    assert upgraded.row(0, named=True)['sector_id'] == 'concept:概念A'
    assert upgraded.row(0, named=True)['in_date'] == date(2026, 12, 1)


# ------------------------------------------------------------ 东财备用通道
def test_eastmoney_concept_channel():
    page = json.dumps({'result': {'pages': 1, 'data': [
        {'SECURITY_CODE': '600000', 'SECURITY_NAME_ABBR': '浦发银行',
         'BOARD_NAME': '茅指数', 'BOARD_CODE': 'BK0493'},
        {'SECURITY_CODE': '600519', 'SECURITY_NAME_ABBR': '贵州茅台',
         'BOARD_NAME': '茅指数', 'BOARD_CODE': 'BK0493'},
    ]}}, ensure_ascii=False)
    rows, pages = fsm.parse_eastmoney_page(page)
    assert pages == 1 and len(rows) == 2
    client = FakeClient({'reportName=RPT_F10_CORETHEME_BOARDTYPE': page})
    groups = fsm.fetch_eastmoney_concepts(client)
    assert groups['BK0493'][0] == '茅指数'
    assert groups['BK0493'][1] == ['600000.SH', '600519.SH']


# ------------------------------------------------------- 串行 + 节流 + 环境变量
def test_serial_client_throttles_after_first_request():
    sleeps: list[float] = []
    client = fsm.SerialHttpClient(min_interval=0.3, opener=lambda url, timeout: 'x',
                                  sleep=sleeps.append)
    client.get_text('https://example.invalid/a')
    assert sleeps == [], '首个请求不节流'
    client.get_text('https://example.invalid/b')
    assert len(sleeps) == 1 and sleeps[0] > 0


def test_client_interval_follows_env(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.delenv('QUANT_SOURCE_MIN_INTERVAL', raising=False)
    assert fsm.SerialHttpClient.from_env().min_interval == pytest.approx(0.05)
    monkeypatch.setenv('QUANT_SOURCE_MIN_INTERVAL', '0.25')
    assert fsm.SerialHttpClient.from_env().min_interval == pytest.approx(0.25)
    monkeypatch.setenv('QUANT_SOURCE_MIN_INTERVAL', '0')
    assert fsm.SerialHttpClient.from_env().min_interval == 0.0


# ------------------------------------------------------- store 默认 / dry-run
def test_store_default_is_absolute_and_cwd_independent(tmp_path: Path,
                                                       monkeypatch) -> None:
    from src.data.local_store.paths import default_store_root
    monkeypatch.chdir(tmp_path)
    args = fsm.build_parser().parse_args([])
    assert Path(args.store).is_absolute()
    assert Path(args.store) == default_store_root()


def test_explicit_dry_run_prints_plan_without_writing(tmp_path: Path, capsys) -> None:
    client = FakeClient({
        'param=area': _board_list({'diyu_650000': '新疆维吾尔自治区,1,0.0,1'}),
        'node=diyu_650000': _member_page(['600000']),
    })
    code = fsm.run(['--store', str(tmp_path), '--scope', 'region',
                    '--dry-run', '--snapshot-date', '2026-12-19'], client=client)
    assert code == fsm.EXIT_OK
    out = capsys.readouterr().out
    target = (tmp_path / 'meta' / 'region_members.parquet').resolve()
    assert '表=meta/region_members.parquet' in out
    assert f'目标={target}' in out
    assert '行数=1' in out
    assert '覆盖率=未测量' in out
    assert not target.exists()
