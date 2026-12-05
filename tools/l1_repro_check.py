#!/usr/bin/env python
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/dataset_health_check.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""L1「引擎可复现」验收：同一 spec 跑两次，比对 equity_curve 与 trades 哈希。

只调用 ``src.backtest.runner.pipeline.execute``（与
``tools/run_backtest_spec.py --apply`` 同一条执行链），不复制撮合或成本逻辑；
输出可逐字比对的两段 sha256：

- equity_curve：每行 ``date|float.hex(equity)``，按引擎输出顺序拼接；
- trades：每笔 ``json.dumps(trade, sort_keys=True, default=str)``，按引擎输出顺序拼接。

同一份 spec / 同一交易日数据下两次输出一致时，两段哈希必须完全相同。
浮点用 ``float.hex`` 而不是十进制格式化，避免舍入掩盖真实差异。

用法::

    # 第一次
    .venv\\Scripts\\python.exe tools/l1_repro_check.py --spec <spec.json> \
        --out work/<dir>/run1.json --trades-out work/<dir>/run1_trades.csv
    # 第二次（另起进程）
    .venv\\Scripts\\python.exe tools/l1_repro_check.py --spec <spec.json> \
        --out work/<dir>/run2.json --trades-out work/<dir>/run2_trades.csv
    # 比对
    .venv\\Scripts\\python.exe tools/l1_repro_check.py --compare \
        work/<dir>/run1.json work/<dir>/run2.json
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from pathlib import Path

os.environ.setdefault('LOGURU_LEVEL', 'WARNING')

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.backtest.runner import pipeline, records
from src.backtest.runner import recipe as recipe_mod
from src.backtest.runner import spec as spec_mod


def _load(args: argparse.Namespace):
    if args.recipe is not None:
        path = args.recipe if args.recipe.is_absolute() else ROOT / args.recipe
        spec = recipe_mod.parse_recipe_file(path)
        return spec, recipe_mod.canonical_bytes(spec), path
    path = args.spec if args.spec.is_absolute() else ROOT / args.spec
    spec = spec_mod.load_spec(path)
    return spec, spec_mod.dump_spec(spec), path


def _day(value) -> str:
    return str(value)[:10]


def _source_fingerprint() -> str:
    """执行链相关源码的指纹：两次运行指纹相同才说明比对的是同一份代码。"""
    digest = hashlib.sha256()
    for sub in ('src/backtest', 'src/risk', 'src/data'):
        for path in sorted((ROOT / sub).rglob('*.py')):
            digest.update(path.relative_to(ROOT).as_posix().encode('utf-8'))
            digest.update(b'\0')
            digest.update(path.read_bytes())
            digest.update(b'\0')
    return digest.hexdigest()


def _hash_equity(curve) -> dict:
    digest = hashlib.sha256()
    pairs = [(row[0], row[1]) for row in curve]
    for day, equity in pairs:
        digest.update(f"{_day(day)}|{float(equity).hex()}\n".encode('utf-8'))
    return {
        'rows': len(pairs),
        'sha256': digest.hexdigest(),
        'first': f"{_day(pairs[0][0])}|{float(pairs[0][1]).hex()}" if pairs else None,
        'last': f"{_day(pairs[-1][0])}|{float(pairs[-1][1]).hex()}" if pairs else None,
    }


def _hash_trades(trades) -> dict:
    digest = hashlib.sha256()
    for trade in trades:
        digest.update(json.dumps(trade, ensure_ascii=False, sort_keys=True,
                                 default=str).encode('utf-8'))
        digest.update(b'\n')
    return {'rows': len(trades), 'sha256': digest.hexdigest()}


def _write_trades(path: Path, trades) -> None:
    cols = ['date', 'stock_code', 'signal', 'price', 'shares', 'cost',
            'capital', 'position', 'slippage_rate', 'fill_confidence']
    lines = [','.join(cols)]
    for trade in trades:
        row = []
        for col in cols:
            value = trade.get(col)
            if col in ('price', 'cost', 'capital', 'slippage_rate'):
                # repr 保留双精度全部有效位，便于逐笔复算到 0.01 元
                row.append('' if value is None else repr(float(value)))
            else:
                row.append('' if value is None else _day(value)
                           if col == 'date' else str(value))
        lines.append(','.join(row))
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text('\n'.join(lines) + '\n', encoding='utf-8', newline='\n')


def _write_nav(path: Path, curve) -> None:
    lines = ['date,equity_hex'] + [f"{_day(day)},{float(equity).hex()}"
                                   for day, equity in curve]
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text('\n'.join(lines) + '\n', encoding='utf-8', newline='\n')


def run(args: argparse.Namespace) -> int:
    spec, spec_bytes, source = _load(args)
    sha = hashlib.sha256(spec_bytes).hexdigest()
    result = pipeline.execute(spec)
    curve = result.get('nav') or []
    trades = result.get('trades') or []
    payload = {
        'spec': records.rel(source),
        'spec_sha256': sha,
        'pythonhashseed': os.environ.get('PYTHONHASHSEED'),
        'code_head': records.git_head()[:7],
        'source_sha256': _source_fingerprint(),
        'period': spec['_resolved']['period'],
        'equity_curve': _hash_equity(curve),
        'trades': _hash_trades(trades),
        'metrics': {k: result['metrics'].get(k) for k in
                    ('start', 'end', 'final_equity', 'annual', 'max_drawdown',
                     'trades', 'rebalances', 'cost_total')},
    }
    out = args.out if args.out.is_absolute() else ROOT / args.out
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + '\n',
                   encoding='utf-8', newline='\n')
    if args.trades_out:
        _write_trades(args.trades_out if args.trades_out.is_absolute()
                      else ROOT / args.trades_out, trades)
    if args.nav_out:
        _write_nav(args.nav_out if args.nav_out.is_absolute() else ROOT / args.nav_out,
                   curve)
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return 0


def compare(paths) -> int:
    a, b = (json.loads((p if p.is_absolute() else ROOT / p).read_text(encoding='utf-8'))
            for p in paths)
    checks = ['equity_curve', 'trades']
    ok = True
    for key in checks:
        same = a[key]['sha256'] == b[key]['sha256']
        ok = ok and same
        print(f"{key}: {'MATCH' if same else 'MISMATCH'} "
              f"A={a[key]['sha256']} B={b[key]['sha256']} rows={a[key]['rows']}/{b[key]['rows']}")
    print(f"spec_sha256: {a['spec_sha256']} / {b['spec_sha256']}")
    print(f"source_sha256: {a.get('source_sha256')} / {b.get('source_sha256')}")
    print(f"PYTHONHASHSEED: {a['pythonhashseed']} / {b['pythonhashseed']}")
    return 0 if ok else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description='L1 可复现验收：equity_curve / trades 哈希')
    src = parser.add_mutually_exclusive_group()
    src.add_argument('--spec', type=Path)
    src.add_argument('--recipe', type=Path)
    parser.add_argument('--out', type=Path, help='哈希与摘要 JSON')
    parser.add_argument('--trades-out', type=Path, help='逐笔成交 CSV')
    parser.add_argument('--nav-out', type=Path, help='净值曲线 CSV（hex 精度）')
    parser.add_argument('--compare', type=Path, nargs=2, metavar=('A', 'B'),
                        help='比对两次运行的 JSON')
    return parser


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    if args.compare:
        return compare(args.compare)
    if args.spec is None and args.recipe is None:
        print('错误：需要 --spec 或 --recipe', file=sys.stderr)
        return 2
    return run(args)


if __name__ == '__main__':
    sys.exit(main())
