"""2026-12-20 一次性：为 manifest 未定位的 5 个新上市期货合约分片补侧车登记。

2026-09/12 上市的新合约（T2709 / TF2709 / TL2709 / TS2709 于 2026-12-14 上市，
AG2712 于 2026-12-16 上市）由日更期货步落盘，但
``tools/build_futures_continuous.py`` 只写盘不写侧车，``fetch_futures_daily.py``
也只写 staging，故 ``tools/manifest_tool.py --check`` 报「未定位 5 个」。

登记方式沿用 G-106 的逐分片侧车约定（``<ts_code>.manifest.json``，字段与既有
``quotes/futures/cffex/IC1505.CFX.manifest.json`` 一致），统计值全部取磁盘实测。
只新增侧车文件，不改已有 manifest、不触碰 parquet。
"""
from __future__ import annotations

import json
import sys
from datetime import datetime
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.data.atomic_write import write_text_atomic  # noqa: E402
from src.utils.hashing import sha256_file  # noqa: E402

STORE = ROOT / 'data' / 'local_store'
NOW = datetime.now().isoformat(timespec='seconds')

SHARDS = (
    'quotes/futures/cffex/T2709.CFX.parquet',
    'quotes/futures/cffex/TF2709.CFX.parquet',
    'quotes/futures/cffex/TL2709.CFX.parquet',
    'quotes/futures/cffex/TS2709.CFX.parquet',
    'quotes/futures/shfe/AG2712.SHF.parquet',
)

SOURCE = (
    '由 tools/build_futures_continuous.py 从 staging 单合约日线 1:1 落盘'
    '（_staging/multi_asset_tier2_20261110/daily/{exchange}/{ts_code}.parquet，'
    '与正式件逐字节同源），上游为 tools/fetch_futures_daily.py 采集的 '
    'tushare:fut_daily，合约白名单取 fut_basic(fut_type=1) 并已进入 '
    'meta/multi_asset/futures_contracts.parquet（list_date/delist_date 可查）。'
    '本侧车只记录该分片的磁盘实测统计（rows/bytes/sha256），不重建逐行来源。')

AUTHORITY = (
    'docs/数据权威路径清单.md 的期货分合约日线口径 + meta/multi_asset/futures_manifest.json：'
    'quotes/futures/{cffex,shfe,ine}/<ts_code>.parquet 是唯一分合约日线层，'
    '交易所口径含 settle 与 oi，新浪主力连续不得替代；本侧车是该正式层的分片记账，'
    '不自立权威。')

SEMANTICS = (
    '一行 = 一个合约的一个交易日；与 futures_continuous.parquet（按换月规则派生的连续序列）'
    '语义不同，不得互换。')

REASON = (
    'manifest_tool --check 2026-12-20 报「有 manifest 但未定位」：本件为 2026-12-14/16 '
    '新上市合约，日更期货步首次落盘时生产方未写侧车；写入点（build_futures_continuous '
    'staging 1:1 落盘）、合约清单（futures_contracts.parquet）与日更步骤 '
    '（daily_update STEP_PLAN futures）均有代码证据，故补分片侧车，不重建逐行来源。')


def facts(rel: str) -> dict:
    path = STORE / rel
    frame = pl.read_parquet(path)
    dates = frame['trade_date']
    if dates.dtype != pl.Utf8:
        dates = dates.cast(pl.Utf8)
    values = [d if '-' in d else f'{d[:4]}-{d[4:6]}-{d[6:]}' for d in dates.to_list()]
    return {
        'rows': frame.height,
        'bytes': path.stat().st_size,
        'sha256': sha256_file(path),
        'columns': list(frame.columns),
        'start': min(values),
        'end': max(values),
    }


def main() -> int:
    written: list[str] = []
    skipped: list[str] = []
    for rel in SHARDS:
        code = Path(rel).stem
        f = facts(rel)
        side = (STORE / rel).with_suffix('.manifest.json')
        if side.exists():
            skipped.append(rel)
            continue
        payload = {
            'path': rel,
            'ts_code': code,
            'dataset': (f'{code} 单合约日线（{f["rows"]} 行 / {f["start"]}~{f["end"]}）：'
                        '一行 = 一个合约的一个交易日，字段为交易所口径（含 settle 与 oi）。'),
            'source': SOURCE.format(exchange=Path(rel).parts[2], ts_code=code),
            'authority': AUTHORITY,
            'semantics': SEMANTICS,
            'rows': f['rows'],
            'bytes': f['bytes'],
            'sha256': f['sha256'],
            'columns': f['columns'],
            'stats': {'rows': f['rows'], 'start': f['start'], 'end': f['end']},
            'generated_at': NOW,
            'registered_reason': REASON,
        }
        write_text_atomic(json.dumps(payload, ensure_ascii=False, indent=2) + '\n', side)
        written.append(rel)
    sys.stdout.write(json.dumps({'written': len(written), 'skipped': len(skipped),
                                 'detail': written}, ensure_ascii=False) + '\n')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
