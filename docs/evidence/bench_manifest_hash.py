"""manifest 步哈希缓存冷/热实测（只读：不写 manifest、不动 data/）。

复刻日更 ``_step_manifest`` 里哈希/行数相关的三段（walk → 逐件 file_facts →
摘要 digest），缓存文件落在 work/cache/bench_*.json，不触碰生产缓存。
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.data.hash_cache import FactsCache  # noqa: E402
from src.data.manifest_refresh import file_facts  # noqa: E402
from tools import daily_update as du  # noqa: E402


def run_pass(store: Path, cache_path: Path, marker_ts: float, *, read_cached: bool) -> dict:
    cache = FactsCache(cache_path, read_cached=read_cached)
    t0 = time.perf_counter()
    changed = du._walk(store, marker_ts)
    walk_s = time.perf_counter() - t0

    t0 = time.perf_counter()
    for rel in changed:
        file_facts(store / rel, cache)
    facts_s = time.perf_counter() - t0

    t0 = time.perf_counter()
    du._sha256_text(f'{rel}:{file_facts(store / rel, cache)["sha256"]}'
                    for rel in sorted(changed) if (store / rel).is_file())
    digest_s = time.perf_counter() - t0

    t0 = time.perf_counter()
    cache.save()
    save_s = time.perf_counter() - t0
    return {
        'files': len(changed),
        'walk_s': round(walk_s, 2),
        'facts_s': round(facts_s, 2),
        'digest_s': round(digest_s, 2),
        'save_s': round(save_s, 2),
        'total_s': round(walk_s + facts_s + digest_s + save_s, 2),
        'sha256_computed': cache.recomputed,
        'cache_hits': cache.hits,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument('--store', default=str(ROOT / 'data' / 'local_store'))
    parser.add_argument('--hours', type=float, default=30.0,
                        help='窗口模式：只统计最近 N 小时内改动的件')
    parser.add_argument('--mode', choices=['full', 'window', 'both'], default='both')
    args = parser.parse_args()
    store = Path(args.store)
    out = {}

    for mode in (['full', 'window'] if args.mode == 'both' else [args.mode]):
        cache_path = ROOT / 'work' / 'cache' / f'bench_manifest_{mode}.json'
        if cache_path.exists():
            cache_path.unlink()
        marker = 0.0 if mode == 'full' else time.time() - args.hours * 3600
        cold = run_pass(store, cache_path, marker, read_cached=True)
        hot = run_pass(store, cache_path, marker, read_cached=True)
        out[mode] = {'cold': cold, 'hot': hot}
        print(f'[{mode}] cold={json.dumps(cold, ensure_ascii=False)}', flush=True)
        print(f'[{mode}] hot={json.dumps(hot, ensure_ascii=False)}', flush=True)

    record = ROOT / 'work' / 'cache' / 'bench_manifest_result.json'
    record.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding='utf-8')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
