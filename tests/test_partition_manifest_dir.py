"""分区 manifest 的 ``dir`` 与裸文件名解析。

背景（2026-12-11）：``build_partition_manifest.py`` 只写裸文件名、不写 ``dir``，
``manifest_tool`` 无 ``dir`` 时按仓库根解析，``limit/daily`` / ``st/daily`` /
``margin_detail`` 共 729 条被误判 ``file_missing``。本用例锁两条：

* 生成侧：落盘必须同时写 ``dir``（相对列存根的目录），且 ``files[].path`` 仍是裸名；
* 消费侧：裸文件名先按 ``dir`` 解析，无 ``dir`` 时回退到 manifest 所在目录。
"""

import json
from datetime import date

import polars as pl

from src.data.dataset_contracts import iter_contracts
from tools.build_partition_manifest import build_payload, write_manifest
from tools.manifest_tool import FactsCache, check_manifest


def _part_parquet(path, days=3):
    path.parent.mkdir(parents=True, exist_ok=True)
    frame = pl.DataFrame({
        'trade_date': [date(2020, 1, day) for day in range(1, days + 1)],
        'ts_code': ['000001.SZ'] * days,
    })
    frame.write_parquet(path)


def _contract(key):
    return next(c for c in iter_contracts([key]) if c.key == key)


def _file_missing(root, manifest_rel):
    result = check_manifest(root / manifest_rel, root, FactsCache())
    return [i for i in result.issues if i.kind == 'file_missing']


def test_build_partition_manifest_writes_dir_and_bare_paths(tmp_path):
    """生成侧：manifest 必须带 dir，files[].path 仍是裸文件名，核对无假缺失。"""
    root = tmp_path / 'store'
    _part_parquet(root / 'meta' / 'st' / 'daily' / 'st_daily_202001.parquet')
    contract = _contract('st_daily')

    payload = build_payload(contract, root)
    assert payload['dir'] == 'meta/st/daily'
    assert [item['path'] for item in payload['files']] == ['st_daily_202001.parquet']

    write_manifest(contract, root)
    written = json.loads((root / 'meta/st/daily/manifest.json').read_text(encoding='utf-8'))
    assert written['dir'] == 'meta/st/daily'
    # 生成侧必须同时落语义四项（manifest_semantics 单一文本源），否则全库核对报未登记
    for key in ('dataset', 'source', 'authority', 'semantics'):
        assert written.get(key)
    assert _file_missing(root, 'meta/st/daily/manifest.json') == []


def test_manifest_tool_resolves_bare_name_with_dir(tmp_path):
    """消费侧：顶层 dir + 裸文件名必须解析到 dir 下的文件。"""
    root = tmp_path / 'store'
    _part_parquet(root / 'meta' / 'limit' / 'daily' / 'limit_daily_202001.parquet')
    manifest = root / 'meta' / 'limit' / 'daily' / 'manifest.json'
    manifest.write_text(json.dumps({
        'dir': 'meta/limit/daily',
        'rows': 3,
        'files': [{'path': 'limit_daily_202001.parquet', 'rows': 3}],
    }, ensure_ascii=False), encoding='utf-8')

    assert _file_missing(root, 'meta/limit/daily/manifest.json') == []


def test_manifest_tool_falls_back_to_manifest_dir_without_dir(tmp_path):
    """消费侧：无 dir 的历史 manifest，裸文件名回退到 manifest 所在目录。"""
    root = tmp_path / 'store'
    _part_parquet(root / 'meta' / 'margin_detail' / 'margin_detail_202001.parquet')
    manifest = root / 'meta' / 'margin_detail' / 'manifest.json'
    manifest.write_text(json.dumps({
        'rows': 3,
        'files': [{'path': 'margin_detail_202001.parquet', 'rows': 3}],
    }, ensure_ascii=False), encoding='utf-8')

    assert _file_missing(root, 'meta/margin_detail/manifest.json') == []


def test_build_partition_manifest_idempotent_keeps_dir(tmp_path):
    """重跑幂等：内容未变时保留 built_at，dir 不丢。"""
    root = tmp_path / 'store'
    _part_parquet(root / 'meta' / 'st' / 'daily' / 'st_daily_202001.parquet')
    contract = _contract('st_daily')
    write_manifest(contract, root)
    first = json.loads((root / 'meta/st/daily/manifest.json').read_text(encoding='utf-8'))

    message = write_manifest(contract, root)
    second = json.loads((root / 'meta/st/daily/manifest.json').read_text(encoding='utf-8'))
    assert '未变' in message
    assert first == second
    assert second['dir'] == 'meta/st/daily'


def test_sidecar_rows_excluded_from_totals_but_kept_in_files(tmp_path):
    """sidecar（completeness）只进 files 段记条数，不进顶层 rows / max_date / trading_days。

    背景（2026-12-22）：``meta/margin_detail`` 的 files 段把 completeness.parquet 的
    4,063 行并进数据集合计，顶层 rows 与磁盘实测差 31,455 行、max_date 落后 11 天。
    """
    root = tmp_path / 'store'
    _part_parquet(root / 'meta' / 'margin_detail' / 'margin_detail_202001.parquet', days=3)
    sidecar = root / 'meta' / 'margin_detail' / 'completeness.parquet'
    pl.DataFrame({
        'trade_date': [date(2020, 1, day) for day in range(1, 6)],
        'is_complete': [True] * 5,
    }).write_parquet(sidecar)
    contract = _contract('margin_detail')

    payload = build_payload(contract, root)

    assert payload['rows'] == 3
    assert payload['max_date'] == '2020-01-03'
    assert payload['trading_days'] == 3
    assert [item['path'] for item in payload['files']] == [
        'margin_detail_202001.parquet', 'completeness.parquet']
    main, aux = payload['files']
    assert 'role' not in main
    # 条数仍保留，供追溯；角色标记说明它不参与任何顶层合计
    assert aux['rows'] == 5
    assert aux['role'] == 'auxiliary'
    assert aux['note']


def test_sidecar_entry_verifies_against_disk(tmp_path):
    """落盘后 sidecar 条目仍可解析且 rows / bytes 与磁盘一致（核对工具零问题）。"""
    root = tmp_path / 'store'
    _part_parquet(root / 'meta' / 'margin_detail' / 'margin_detail_202001.parquet', days=3)
    pl.DataFrame({
        'trade_date': [date(2020, 1, day) for day in range(1, 6)],
        'is_complete': [True] * 5,
    }).write_parquet(root / 'meta' / 'margin_detail' / 'completeness.parquet')
    contract = _contract('margin_detail')
    write_manifest(contract, root)

    result = check_manifest(root / 'meta/margin_detail/manifest.json', root, FactsCache())
    assert [i for i in result.issues if i.kind in ('file_missing', 'rows', 'bytes')] == []
