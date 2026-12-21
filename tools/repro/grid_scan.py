#!/usr/bin/env python
"""批量参数扫描 CLI（缺口 #25）：``--grid key=v1,v2`` 笛卡尔积 + 失败隔离。

参数键用点路径指向公开 spec 已有字段，例如::

    python tools/repro/grid_scan.py --spec work/spec.json \
        --grid cost.slippage_bps=5,10,15 --grid factor.quantile.buckets=5,10

单点失败（规格非法或执行报错）只标记该点，其余照常跑完；汇总 CSV 保留错误
原因。退出码区分全部成功 / 部分失败 / 全部失败。
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

os.environ.setdefault('LOGURU_LEVEL', 'WARNING')

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.backtest.reporting import grid_heatmap
from src.backtest.repro import exits, fingerprint, spec_io
from src.backtest.repro import grid as grid_mod
from src.backtest.runner.errors import SpecError
from src.data.atomic_write import write_text_atomic


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description='批量参数扫描（默认 dry-run；--apply 才跑回测）')
    source = parser.add_mutually_exclusive_group()
    source.add_argument('--recipe', type=Path, help='中文配方（.recipe.txt）')
    source.add_argument('--spec', type=Path, help='spec.json（机器中间产物）')
    parser.add_argument('--grid', action='append', default=[], metavar='KEY=V1,V2',
                        help='参数点路径与取值（可重复；多个 --grid 取笛卡尔积）')
    parser.add_argument('--workers', type=int, default=1, help='并行进程数')
    parser.add_argument('--check-serial', action='store_true',
                        help='同批点再串行跑一遍逐值比对（不一致退出 6）')
    parser.add_argument('--with-nav', action='store_true',
                        help='成功点额外保留净值序列（供 performance_report '
                             '--pbo-matrix 直出 PBO/DSR）')
    parser.add_argument('--csv', type=Path, default=None,
                        help='汇总 CSV 落点（缺省不写）')
    parser.add_argument('--apply', action='store_true', help='实跑；缺省只展开网格')
    parser.add_argument('--json', action='store_true', help='以 JSON 输出')
    parser.add_argument('--heatmap-from', type=Path, default=None,
                        help='既有网格结果（--apply --json 的输出或 --csv 汇总），'
                             '只出热图、不重跑回测')
    parser.add_argument('--heatmap-row', metavar='KEY', default=None,
                        help='热图行参数（点路径，须在网格内）')
    parser.add_argument('--heatmap-col', metavar='KEY', default=None,
                        help='热图列参数（点路径，须在网格内）')
    parser.add_argument('--heatmap-metric', default='annual',
                        choices=list(grid_heatmap.HEATMAP_METRICS),
                        help='热图数值指标（默认 annual；sharpe 需带 nav 的 JSON）')
    parser.add_argument('--heatmap-csv', type=Path, default=None,
                        help='矩阵 CSV 落点（首列行参数、其余列列参数）')
    parser.add_argument('--heatmap-html', type=Path, default=None,
                        help='plotly 热图 HTML 落点（无 plotly 时跳过并标 plot_optional）')
    parser.add_argument('--heatmap-md', type=Path, default=None,
                        help='Markdown 热图落点（含文本热力与缺格清单）')
    return parser


def _print_human(payload: dict) -> None:
    summary = payload['summary']
    print(f"网格扫描 {payload['name']}：{summary['total']} 点，"
          f"成功 {summary['ok']} / 失败 {summary['failed']}，状态 {payload['status']}")
    for row in payload['points']:
        params = ', '.join(f'{key}={row.get(key)}' for key in payload['grid'])
        print(f"  #{row['point']} {params} → {row['status']} "
              f"年化 {row.get('annual')} 回撤 {row.get('max_drawdown')}"
              + (f" 错误 {row.get('error')}" if row.get('error') else ''))
    best = summary.get('best_by_annual')
    if best:
        print(f"  最优（年化）：#{best['point']} {best['annual']} {best['params']}")


def _abs(path: Path) -> Path:
    """相对路径按仓库根解析（与 --csv 同口径）。"""
    return path if path.is_absolute() else ROOT / path


def _wants_heatmap(args: argparse.Namespace) -> bool:
    """是否请求了热图（任一行列参数或输出路径存在即算）。"""
    return any((args.heatmap_row, args.heatmap_col, args.heatmap_csv,
                args.heatmap_html, args.heatmap_md))


def _emit_heatmap(args: argparse.Namespace, scan: grid_heatmap.GridScan,
                  payload: dict | None = None) -> int:
    """按参数产出热图：CSV 矩阵 + 可选 HTML/Markdown + 文本热力。

    缺格只在矩阵里留空并记账，不补值；无 plotly 时标 ``plot_optional`` 并跳过
    HTML，不影响 CSV 与文本热力。
    """
    if not args.heatmap_row or not args.heatmap_col:
        print('错误：热图需要同时给 --heatmap-row 与 --heatmap-col（点路径）',
              file=sys.stderr)
        return exits.EXIT_USAGE
    heat = grid_heatmap.build_heatmap(
        scan, row_key=args.heatmap_row, col_key=args.heatmap_col,
        metric=args.heatmap_metric)
    if args.heatmap_csv is not None:
        grid_heatmap.write_matrix_csv(_abs(args.heatmap_csv), heat)
    if args.heatmap_md is not None:
        write_text_atomic(grid_heatmap.render_heatmap_markdown(heat),
                          _abs(args.heatmap_md))
    if args.heatmap_html is not None:
        html = grid_heatmap.render_heatmap_html(heat)
        if html is None:
            print('提示：未安装 plotly，跳过 HTML 热图并标 plot_optional；'
                  'CSV 矩阵与文本热力不受影响', file=sys.stderr)
        else:
            write_text_atomic(html, _abs(args.heatmap_html))
    block = heat.to_payload()
    if payload is not None:
        payload['heatmap'] = block
    if args.json:
        if payload is None:
            print(json.dumps({'mode': 'heatmap', **block},
                             ensure_ascii=False, indent=2))
        return exits.EXIT_OK
    print(grid_heatmap.render_text_heatmap(heat))
    print(f"热图 {heat.metric} 状态={heat.status} 指标来源={heat.metric_source} "
          f"缺格={grid_heatmap.missing_summary(heat)} "
          f"plot_optional={heat.plot_optional}")
    return exits.EXIT_OK


def _heatmap_from_file(args: argparse.Namespace) -> int:
    """只读既有网格结果出热图（不跑回测，不需要 --spec / --recipe）。"""
    try:
        scan = grid_heatmap.load_grid_scan(
            args.heatmap_from,
            param_keys=[key for key in (args.heatmap_row, args.heatmap_col) if key])
        return _emit_heatmap(args, scan)
    except ValueError as exc:
        print(f'错误：{exc}', file=sys.stderr)
        return exits.EXIT_USAGE


def main(argv=None, *, runner=None) -> int:
    args = build_parser().parse_args(argv)
    if args.heatmap_from is not None:
        return _heatmap_from_file(args)
    try:
        spec, _spec_bytes, _recipe_bytes, _source = spec_io.load_spec_input(
            args.recipe, args.spec)
        parsed = grid_mod.parse_grid(args.grid)
        points = grid_mod.expand_grid(parsed)
    except ValueError as exc:
        print(f'错误：{exc}', file=sys.stderr)
        return exits.EXIT_USAGE
    except SpecError as exc:
        print(f'错误：{exc}', file=sys.stderr)
        return exits.EXIT_USAGE

    if not args.apply:
        print(json.dumps({
            'mode': 'dry-run',
            'name': spec.get('name'),
            'grid': {key: parsed[key] for key in sorted(parsed)},
            'points': [{'point': i + 1, **point}
                       for i, point in enumerate(points)],
            'count': len(points),
            'note': 'dry-run：只展开网格、未跑回测；确认后加 --apply',
        }, ensure_ascii=False, indent=2))
        return exits.EXIT_OK

    try:
        payload = grid_mod.run_grid(spec, parsed, workers=args.workers,
                                    runner=runner,
                                    check_serial=args.check_serial,
                                    include_nav=args.with_nav)
    except ValueError as exc:
        print(f'错误：{exc}', file=sys.stderr)
        return exits.EXIT_USAGE
    except Exception as exc:  # noqa: BLE001  CLI 顶层兜底
        print(f'错误：{type(exc).__name__}: {exc}', file=sys.stderr)
        return exits.EXIT_ERROR
    consistency = payload.get('consistency')
    if consistency is not None and not consistency['ok']:
        first = consistency.get('first') or {}
        print(json.dumps(consistency, ensure_ascii=False, indent=2),
              file=sys.stderr)
        print(f"错误：并行与串行结果不一致（点 #{consistency.get('first_point')}），"
              f"首个差异 {first.get('field')}（行 {first.get('index')}）",
              file=sys.stderr)
        return exits.EXIT_INCONSISTENT

    if args.csv is not None:
        csv_path = args.csv if args.csv.is_absolute() else ROOT / args.csv
        grid_mod.write_summary_csv(csv_path, payload['points'], list(payload['grid']))
        payload['csv'] = spec_io.rel(csv_path)
    if _wants_heatmap(args):
        try:
            code = _emit_heatmap(
                args, grid_heatmap.scan_from_payload(payload, source='<apply>'),
                payload)
        except ValueError as exc:
            print(f'错误：{exc}', file=sys.stderr)
            return exits.EXIT_USAGE
        if code != exits.EXIT_OK:
            return code
    if args.json:
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        _print_human(payload)
    return exits.BATCH_EXIT.get(str(payload['status']), exits.EXIT_ERROR)


if __name__ == '__main__':
    sys.exit(main())
