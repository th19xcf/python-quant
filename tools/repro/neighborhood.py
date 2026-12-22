#!/usr/bin/env python
"""bootstrap 置信区间与参数邻域敏感性 CLI（回测缺口清单纯代码项）。

两个子命令::

    # 1. 对 run 目录或收益序列做 bootstrap（IID 与 block 两种口径）
    python tools/repro/neighborhood.py bootstrap \
        --run-dir data/local_store/backtest_runs/<run_id> --n-boot 1000 --seed 20261220

    # 2. 以 base spec 为中心做 ±step 参数邻域（默认 dry-run，--apply 才跑）
    python tools/repro/neighborhood.py params --spec work/spec.json \
        --neighbor cost.slippage_bps=5 --steps 2 --bound cost.slippage_bps=0:50 --apply

邻域点按单参数逐点扰动（OAT），不是笛卡尔积；越界（``--bound``）与不可执行
（规格校验失败或 ``assert_executable`` 拒绝）的组合保留在结果里并写原因，
不静默丢点。固定 ``--seed`` 后 bootstrap 结果逐位可复现。
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

os.environ.setdefault('LOGURU_LEVEL', 'WARNING')

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.backtest.repro import exits, spec_io
from src.backtest.repro import neighborhood as hood
from src.backtest.repro.grid import coerce_scalar
from src.backtest.runner.errors import SpecError


def _number(text: str, label: str) -> float:
    value = coerce_scalar(text)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f'{label} 必须是数字，收到 {text!r}')
    return float(value)


def parse_neighbors(pairs: List[str]) -> Dict[str, float]:
    """解析 ``key=step``；重复键、非数字 step、非正 step 一律报错。"""
    params: Dict[str, float] = {}
    for item in pairs:
        text = item.strip()
        if '=' not in text:
            raise ValueError(f'--neighbor 缺少 "="：{item!r}（正确写法 key=step）')
        key, _, raw = text.partition('=')
        key = key.strip()
        if not key:
            raise ValueError(f'--neighbor 缺少参数名：{item!r}')
        if key in params:
            raise ValueError(f'--neighbor 参数重复：{key}（同一参数只允许给一行）')
        step = _number(raw, f'参数 {key} 的 step')
        if step <= 0:
            raise ValueError(f'参数 {key} 的 step 必须为正数，收到 {step!r}')
        params[key] = int(step) if step.is_integer() else step
    if not params:
        raise ValueError('params 子命令至少给一个 --neighbor key=step')
    return params


def parse_bounds(pairs: List[str]) -> Dict[str, Tuple[float | None, float | None]]:
    """解析 ``key=min:max``；单侧可留空（``key=0:`` / ``key=:10``）。"""
    bounds: Dict[str, Tuple[float | None, float | None]] = {}
    for item in pairs:
        text = item.strip()
        if '=' not in text or ':' not in text.partition('=')[2]:
            raise ValueError(
                f'--bound 格式错误：{item!r}（正确写法 key=min:max，单侧可留空）')
        key, _, raw = text.partition('=')
        key = key.strip()
        if not key:
            raise ValueError(f'--bound 缺少参数名：{item!r}')
        if key in bounds:
            raise ValueError(f'--bound 参数重复：{key}')
        low_text, _, high_text = raw.partition(':')
        low = _number(low_text, f'{key} 的下界') if low_text.strip() else None
        high = _number(high_text, f'{key} 的上界') if high_text.strip() else None
        if low is not None and high is not None and low > high:
            raise ValueError(f'{key} 的下界 {low} 大于上界 {high}')
        bounds[key] = (low, high)
    return bounds


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description='bootstrap 置信区间与参数邻域敏感性（params 默认 dry-run）')
    sub = parser.add_subparsers(dest='command', required=True)

    boot = sub.add_parser('bootstrap', help='run 目录 / 收益序列的 bootstrap 置信区间')
    source = boot.add_mutually_exclusive_group(required=True)
    source.add_argument('--run-dir', type=Path,
                        help='run 目录（读 daily_nav.csv 的 date,equity）')
    source.add_argument('--series', type=Path,
                        help='收益 CSV（equity 列折算，或 ret/return 列直读）')
    boot.add_argument('--n-boot', type=int, default=hood.DEFAULT_N_BOOT,
                      help=f'重采样次数（缺省 {hood.DEFAULT_N_BOOT}）')
    boot.add_argument('--seed', type=int, default=None,
                      help='随机种子；缺省沿用 run 目录 metrics.json 记录的种子，'
                           f'读不到时用 {hood.DEFAULT_SEED}（同种子结果逐位可复现）')
    boot.add_argument('--block-length', type=int,
                      default=hood.DEFAULT_BLOCK_LENGTH,
                      help=f'block 分块长度（缺省 {hood.DEFAULT_BLOCK_LENGTH}）')
    boot.add_argument('--level', type=float, default=0.95,
                      help='置信水平（缺省 0.95）')
    boot.add_argument('--min-obs', type=int, default=hood.DEFAULT_MIN_OBS,
                      help=f'最小观测数，不足返回 requires_data（缺省 '
                           f'{hood.DEFAULT_MIN_OBS}）')
    boot.add_argument('--methods', default='iid,block',
                      help='口径列表，逗号分隔（iid / block）')
    boot.add_argument('--json', action='store_true', help='以 JSON 输出')

    near = sub.add_parser('params', help='base spec 的 ±step 参数邻域')
    spec_source = near.add_mutually_exclusive_group(required=True)
    spec_source.add_argument('--recipe', type=Path, help='中文配方（.recipe.txt）')
    spec_source.add_argument('--spec', type=Path, help='spec.json（机器中间产物）')
    near.add_argument('--neighbor', action='append', default=[],
                      metavar='KEY=STEP',
                      help='参数点路径与扰动步长（可重复，单参数 OAT）')
    near.add_argument('--steps', type=int, default=1,
                      help='单侧扰动步数（缺省 1，即 ±1 个 step）')
    near.add_argument('--bound', action='append', default=[],
                      metavar='KEY=MIN:MAX',
                      help='参数允许区间，越界点记 out_of_bounds（可重复）')
    near.add_argument('--workers', type=int, default=1, help='并行进程数')
    near.add_argument('--min-obs', type=int, default=hood.DEFAULT_MIN_OBS,
                      help=f'单点最小收益点数（缺省 {hood.DEFAULT_MIN_OBS}）')
    near.add_argument('--csv', type=Path, default=None, help='明细 CSV 落点（缺省不写）')
    near.add_argument('--apply', action='store_true', help='实跑；缺省只列邻域点')
    near.add_argument('--json', action='store_true', help='以 JSON 输出')
    return parser


def _methods(text: str) -> List[str]:
    methods = [item.strip() for item in text.split(',') if item.strip()]
    unknown = [item for item in methods if item not in hood.METHODS]
    if unknown:
        raise ValueError(f'--methods 含未知口径 {unknown}；可选 {list(hood.METHODS)}')
    return methods


def _resolve_seed(args: argparse.Namespace) -> tuple[int, str]:
    """种子优先级：``--seed`` > run 记录 ``random.effective_seed`` > 缺省常量。

    run 记录是执行时真正注入随机源的值，bootstrap 沿用它才算「seed 被消费」；
    ``--series`` 没有 run 记录，只能用 ``--seed`` 或缺省常量。
    """
    if args.seed is not None:
        return args.seed, 'cli'
    if args.run_dir is not None:
        recorded = hood.load_run_seed(args.run_dir)
        if recorded is not None:
            return recorded, 'run_record'
    return hood.DEFAULT_SEED, 'default'


def _print_bootstrap(payload: Dict[str, Any]) -> None:
    print(f"bootstrap：样本 {payload['observations']}，seed {payload['seed']}"
          f"（来源 {payload.get('seed_source', 'unknown')}），"
          f"n_boot {payload['n_boot']}，状态 {payload['status']}")
    for method in payload['methods']:
        section = payload.get(method) or {}
        if section.get('status') != 'ok':
            print(f"  {method}: {section.get('status')}（{section.get('reason')}）")
            continue
        block = (f"，分块 {section['block_length']}"
                 if method == 'block' else '')
        print(f"  {method}{block}：")
        for key in hood.METRIC_KEYS:
            point = section['point'].get(key)
            interval = section['ci'].get(key)
            if interval is None:
                print(f'    {key}: {point}（区间退化）')
                continue
            print(f"    {key}: {point:.6g} "
                  f"[{interval['low']:.6g}, {interval['high']:.6g}]")
    if payload.get('warnings'):
        print(f"  提示：{', '.join(payload['warnings'])}")


def _print_neighborhood(payload: Dict[str, Any]) -> None:
    summary = payload['summary']
    print(f"参数邻域 {payload['name']}：{summary['total']} 点，"
          f"成功 {summary['ok']} / 失败 {summary['failed']} / "
          f"不可执行 {summary['not_executed']} / 越界 {summary['out_of_bounds']} / "
          f"缺数据 {summary['requires_data']}，状态 {payload['status']}")
    for point in payload['points']:
        params = (', '.join(f'{key}={value}'
                            for key, value in point['params'].items()) or '基准')
        annual = point.get('annual')
        delta = point.get('delta_annual')
        text = f"  #{point['point']} {params} → {point['status']}"
        if isinstance(annual, (int, float)):
            text += f" 年化 {annual:.4f}"
        if isinstance(delta, (int, float)):
            text += f" Δ {delta:+.4f}"
        if point.get('reason'):
            text += f"（{point['reason']}）"
        print(text)


def _run_bootstrap(args: argparse.Namespace) -> int:
    seed, seed_source = _resolve_seed(args)
    loaded = (hood.load_run_returns(args.run_dir) if args.run_dir is not None
              else hood.load_returns_file(args.series))
    methods = _methods(args.methods)
    if loaded['status'] != 'ok':
        payload: Dict[str, Any] = {
            'schema': hood.BOOT_SCHEMA, 'status': 'requires_data',
            'source': loaded['source'], 'reason': loaded['reason'],
            'observations': 0, 'methods': methods,
            'n_boot': args.n_boot, 'seed': seed, 'seed_source': seed_source,
            'block_length': args.block_length}
        print(json.dumps(payload, ensure_ascii=False, indent=2)
              if args.json else
              f"bootstrap 未执行：{payload['reason']}（{payload['source']}）",
              file=sys.stdout if args.json else sys.stderr)
        return exits.EXIT_NEEDS_DATA
    payload = hood.bootstrap_report(
        loaded['returns'], methods=methods, n_boot=args.n_boot, seed=seed,
        block_length=args.block_length, level=args.level, min_obs=args.min_obs)
    payload['source'] = loaded['source']
    payload['seed_source'] = seed_source
    if args.json:
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        _print_bootstrap(payload)
    return (exits.EXIT_NEEDS_DATA if payload['status'] == 'requires_data'
            else exits.EXIT_OK)


def _run_params(args: argparse.Namespace, runner: Any = None) -> int:
    spec, _spec_bytes, _recipe_bytes, _source = spec_io.load_spec_input(
        args.recipe, args.spec)
    params = parse_neighbors(args.neighbor)
    bounds = parse_bounds(args.bound)
    if not args.apply:
        points = hood.build_neighbor_points(spec, params, steps=args.steps,
                                            bounds=bounds)
        print(json.dumps({
            'mode': 'dry-run',
            'name': spec.get('name'),
            'params': params,
            'steps': args.steps,
            'bounds': {key: list(value) for key, value in sorted(bounds.items())},
            'points': points,
            'count': len(points),
            'note': 'dry-run：只列邻域点、未跑回测；确认后加 --apply',
        }, ensure_ascii=False, indent=2))
        return exits.EXIT_OK
    payload = hood.run_neighborhood(
        spec, params, steps=args.steps, bounds=bounds, workers=args.workers,
        runner=runner, min_obs=args.min_obs)
    if args.csv is not None:
        csv_path = args.csv if args.csv.is_absolute() else ROOT / args.csv
        hood.write_neighbor_csv(csv_path, payload['points'])
        payload['csv'] = spec_io.rel(csv_path)
    if args.json:
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        _print_neighborhood(payload)
    return exits.BATCH_EXIT.get(str(payload['status']), exits.EXIT_ERROR)


def main(argv: List[str] | None = None, *, runner: Any = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.command == 'bootstrap':
            return _run_bootstrap(args)
        return _run_params(args, runner)
    except (TypeError, ValueError, SpecError) as exc:
        print(f'错误：{exc}', file=sys.stderr)
        return exits.EXIT_USAGE
    except Exception as exc:  # noqa: BLE001  CLI 顶层兜底：未预期错误统一退出 1
        print(f'错误：{type(exc).__name__}: {exc}', file=sys.stderr)
        return exits.EXIT_ERROR


if __name__ == '__main__':
    sys.exit(main())
