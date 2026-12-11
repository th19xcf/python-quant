"""侧车里以 ``.parquet`` 结尾的描述文本不算数据路径。

背景（2026-12-12）：``manifest_tool.collect_records`` 把任何「以 ``.parquet``
结尾又含 ``/`` 的裸字符串」当成数据路径。申万行业指数侧车的 ``authority``
是一句话：「……列表元数据登记于 meta/index_basic.parquet」，于是 31 份侧车
各报一条假 ``file_missing``（``801*.manifest.json``）。本用例锁三条：

* 路径判据：整串必须是路径安全字符，描述文本一律不算路径；
* 消费侧：带这类描述文本的侧车核对无 ``file_missing``，且只收一条数据记录；
* 生成侧：``build_sw_industry_index.write_sidecar`` 落盘后同样核对通过。
"""

import json

import polars as pl

from tools.build_sw_industry_index import write_sidecar
from tools.manifest_tool import FactsCache, check_manifest, looks_like_path_token

AUTHORITY_PROSE = ('本分片是申万行业指数（801 段）在本地 quotes/index 的唯一正式层；'
                   '列表元数据登记于 meta/index_basic.parquet')


def _index_parquet(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        'date': ['2020-01-02', '2020-01-03'],
        'ts_code': ['801010.SH', '801010.SH'],
        'open': [3000.0, 3010.0], 'high': [3010.0, 3020.0],
        'low': [2990.0, 3005.0], 'close': [3005.0, 3015.0],
        'pre_close': [3005.0, 3005.0], 'volume': [1e8, 1.1e8],
        'amount': [2e9, 2.2e9], 'pct_chg': [0.0, 0.3328],
        'change': [0.0, 10.0], 'qfq_factor': [1.0, 1.0], 'hfq_factor': [1.0, 1.0],
    }).write_parquet(path)


def test_path_token_rejects_prose_and_accepts_paths():
    assert looks_like_path_token('quotes/index/sh/801010.SH.parquet')
    assert looks_like_path_token('data/local_store/meta/index_basic.parquet')
    assert not looks_like_path_token(AUTHORITY_PROSE)
    assert not looks_like_path_token('登记于 meta/index_basic.parquet')


def test_manifest_with_prose_value_has_no_file_missing(tmp_path):
    root = tmp_path / 'store'
    _index_parquet(root / 'quotes/index/sh/801010.SH.parquet')
    manifest = root / 'quotes/index/sh/801010.SH.manifest.json'
    manifest.write_text(json.dumps({
        'path': 'quotes/index/sh/801010.SH.parquet',
        'authority': AUTHORITY_PROSE,
        'rows': 2,
    }, ensure_ascii=False), encoding='utf-8')

    result = check_manifest(manifest, root, FactsCache())
    assert [i.__dict__ for i in result.issues if i.kind == 'file_missing'] == []
    # 两条记录：自述型 top + 顶层 path 裸字符串；描述文本不额外成 record。
    assert [r.label for r in result.records] == ['top', 'path']


def test_sw_index_sidecar_check_clean(tmp_path):
    root = tmp_path / 'store'
    parquet = root / 'quotes/index/sh/801010.SH.parquet'
    _index_parquet(parquet)
    frame = pl.read_parquet(parquet)
    write_sidecar(parquet, '801010.SH', frame, {'start': None, 'end': None, 'rows': 0})

    manifest = root / 'quotes/index/sh/801010.SH.manifest.json'
    written = json.loads(manifest.read_text(encoding='utf-8'))
    assert written['path'] == 'quotes/index/sh/801010.SH.parquet'
    assert written['authority'].endswith('（index_basic 表）')

    result = check_manifest(manifest, root, FactsCache())
    assert result.issues == []
    assert [r.label for r in result.records] == ['top', 'path']
