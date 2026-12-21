#!/usr/bin/env python
"""三向口径对拍 CLI：本项目 run / golden 快照 / 外部回测软件导出。

三份结果都从文件读，不需要安装 rqalpha 等外部引擎；外部导出的列名差异用
字段映射配置适配（样例见 ``work/三向口径对拍骨架_2026-12-21.md``）::

    python tools/repro/reconcile.py --run work/run_result.json \\
        --golden work/golden_result.json \\
        --external work/rqalpha_export.csv --map work/field_map_rqalpha.json

退出码：0 全部一致 / 6 有差异（给出首个不一致位置）/ 3 来源缺失不可比
（列出缺什么）/ 2 参数或格式非法。缺外部导出时只报 ``not_executed``，
不生成任何替代数字。
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any, Sequence

os.environ.setdefault('LOGURU_LEVEL', 'WARNING')

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.backtest.repro import exits
from src.backtest.repro import reconcile as reconcile_mod

STATUS_EXIT = {
    reconcile_mod.STATUS_MATCHED: exits.EXIT_OK,
    reconcile_mod.STATUS_MISMATCH: exits.EXIT_INCONSISTENT,
    reconcile_mod.STATUS_NOT_EXECUTED: exits.EXIT_NEEDS_DATA,
}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description='三向口径对拍（本项目 / golden / 外部导出）')
    parser.add_argument('--run', type=Path, required=True,
                        help='本项目结果 JSON（metrics/equity/trades）')
    parser.add_argument('--golden', type=Path, required=True,
                        help='golden 快照 JSON（同一 schema）')
    parser.add_argument('--external', type=Path, default=None,
                        help='外部导出 CSV/JSON；缺省判 not_executed')
    parser.add_argument('--map', type=Path, default=None,
                        help='字段映射 JSON（{"date": "...", "symbol": "...", ...}）')
    parser.add_argument('--rel-tol', type=float,
                        default=reconcile_mod.DEFAULT_REL_TOLERANCE,
                        help='相对容差（默认 1e-6）')
    parser.add_argument('--abs-tol', type=float, default=0.0,
                        help='绝对容差（默认 0）')
    parser.add_argument('--json', action='store_true', help='以 JSON 输出')
    parser.add_argument('--out', type=Path, default=None,
                        help='把完整结果写到该 JSON 文件')
    return parser


def load_field_map(path: Path) -> dict[str, str]:
    """读字段映射：允许顶层裸映射或 ``{"field_map": {...}}`` 两种写法。"""
    payload = json.loads(path.read_text(encoding='utf-8'))
    if not isinstance(payload, dict):
        raise reconcile_mod.ReconcileError(f'字段映射必须是 JSON 对象：{path}')
    mapping = payload.get('field_map', payload)
    if not isinstance(mapping, dict):
        raise reconcile_mod.ReconcileError(f'field_map 必须是 JSON 对象：{path}')
    return {str(key): str(value) for key, value in mapping.items()}


def _print_human(payload: dict[str, Any]) -> None:
    tolerance = payload['tolerance']
    print(f"三向对拍：{payload['status']}（相对容差 {tolerance['rel']:g}，"
          f"绝对容差 {tolerance['abs']:g}）")
    for name, source in payload['sources'].items():
        print(f"  来源 {name}: {source['status']} "
              f"指标 {len(source['metrics'])} 项 / 净值 {source['equity_points']} 点"
              f" / 成交 {source['trades']} 笔"
              + (f" 缺少 {'；'.join(source['requires'])}"
                 if source['requires'] else ''))
    print('  逐项差异：')
    for row in payload['items']:
        values = ' / '.join(
            f"{name}={row[name]}" for name in reconcile_mod.SOURCES)
        print(f"    {row['item']}: {values} → {row['status']}")
    first = payload.get('first_mismatch')
    if first:
        print(f"  首个不一致：{first['pair']} {first['kind']} "
              f"{first['key']}（{first['field']}）"
              f" left={first['left']} right={first['right']}")
    if payload['requires']:
        print('  需要补充：' + '；'.join(payload['requires']))


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        field_map = load_field_map(args.map) if args.map else None
        payload = reconcile_mod.reconcile(
            args.run, args.golden, args.external, field_map=field_map,
            rel_tol=args.rel_tol, abs_tol=args.abs_tol)
    except (OSError, ValueError) as exc:
        print(f'错误：{type(exc).__name__}: {exc}', file=sys.stderr)
        return exits.EXIT_USAGE

    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(payload, ensure_ascii=False, indent=2),
                            encoding='utf-8')
    if args.json:
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        _print_human(payload)
    return STATUS_EXIT.get(str(payload.get('status')), exits.EXIT_ERROR)


if __name__ == '__main__':
    sys.exit(main())
