#!/usr/bin/env python
"""walk-forward 滚动评估 CLI（缺口 #17）。

按「训练窗口 → 紧随其后的验证窗口」滚动调用现有 runner，输出每折生效参数、
样本外指标、汇总稳定性（均值 / 标准差 / 胜率），并可选逐折落 manifest。
默认 dry-run 只打印窗口计划，``--apply`` 才真正跑回测。

用法::

    python tools/repro/walk_forward.py --recipe examples/backtest_recipes/v3_monthly.recipe.txt \
        --train-days 504 --test-days 126
    python tools/repro/walk_forward.py --spec work/spec.json --train-days 504 \
        --test-days 126 --workers 4 --check-serial --apply --json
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

from src.backtest.repro import execution, exits, spec_io, windows
from src.backtest.runner.errors import SpecError


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description='walk-forward 滚动评估（默认 dry-run；--apply 才跑回测）')
    source = parser.add_mutually_exclusive_group()
    source.add_argument('--recipe', type=Path, help='中文配方（.recipe.txt）')
    source.add_argument('--spec', type=Path, help='spec.json（机器中间产物）')
    parser.add_argument('--train-days', type=int, required=True,
                        help='训练窗口自然日长度')
    parser.add_argument('--test-days', type=int, required=True,
                        help='验证（样本外）窗口自然日长度')
    parser.add_argument('--step-days', type=int, default=None,
                        help='窗口前移天数（缺省 = test-days，即不重叠滚动）')
    parser.add_argument('--min-test-days', type=int, default=20,
                        help='尾窗截断后少于该天数即跳过（缺省 20）')
    parser.add_argument('--skip-train', action='store_true',
                        help='只跑样本外窗口（不产出训练折指标）')
    parser.add_argument('--workers', type=int, default=1,
                        help='并行进程数（>1 走进程池，串行与并行结果须逐值一致）')
    parser.add_argument('--check-serial', action='store_true',
                        help='先跑「串行 vs 并行」一致性断言，不一致即退出码 6')
    parser.add_argument('--manifest-dir', type=Path, default=None,
                        help='逐折写 manifest.json 的目录（默认不写）')
    parser.add_argument('--apply', action='store_true', help='实跑；缺省只打印窗口计划')
    parser.add_argument('--json', action='store_true', help='以 JSON 输出完整结果')
    return parser


def _plan_payload(spec, plans, args) -> dict:
    return {
        'mode': 'dry-run',
        'name': spec.get('name'),
        'period': (spec.get('_resolved') or {}).get('period'),
        'windows': {'train_days': args.train_days, 'test_days': args.test_days,
                    'step_days': args.step_days or args.test_days,
                    'min_test_days': args.min_test_days,
                    'skip_train': args.skip_train},
        'folds': [plan.as_dict() for plan in plans],
        'workers': args.workers,
        'note': 'dry-run：只算窗口、未跑回测；确认后加 --apply',
    }


def _print_human(payload: dict) -> None:
    window = payload['windows']
    print(f"walk-forward {payload['name']}：{window['count']} 折，"
          f"训练 {window['train_days']} 天 / 测试 {window['test_days']} 天 / "
          f"步长 {window['step_days']} 天，workers={payload['workers']}")
    for fold in payload['folds']:
        test = fold['test']
        metrics = test.get('metrics') or {}
        train = fold.get('train') or {}
        train_metrics = train.get('metrics') or {}
        print(f"  折 {fold['fold']}: "
              f"训练 {fold['window']['train'][0]}~{fold['window']['train'][1]} "
              f"年化 {train_metrics.get('annual')} | "
              f"样本外 {fold['window']['test'][0]}~{fold['window']['test'][1]} "
              f"年化 {metrics.get('annual')} 回撤 {metrics.get('max_drawdown')} "
              f"状态 {test.get('status')}")
    summary = payload['summary']['test']
    annual = summary['annual']
    print(f"样本外 annual：均值 {annual['mean']} / 标准差 {annual['std']} / "
          f"胜率 {annual['win_rate']}（{annual['n']} 折）；"
          f"年化衰减 {payload['summary']['annual_degradation']}")


def main(argv=None, *, runner=None) -> int:
    args = build_parser().parse_args(argv)
    try:
        spec, _spec_bytes, _recipe_bytes, _source = spec_io.load_spec_input(
            args.recipe, args.spec)
    except SpecError as exc:
        print(f'错误：{exc}', file=sys.stderr)
        return exits.EXIT_USAGE

    period = (spec.get('_resolved') or {}).get('period') or {}
    try:
        plans = windows.build_windows(
            str(period['start']), str(period['end']),
            train_days=args.train_days, test_days=args.test_days,
            step_days=args.step_days, min_test_days=args.min_test_days)
    except ValueError as exc:
        print(f'错误：{exc}', file=sys.stderr)
        return exits.EXIT_USAGE
    if not plans:
        print('错误：没有任何完整窗口，请减小 --train-days/--test-days '
              '或放宽 --min-test-days', file=sys.stderr)
        return exits.EXIT_USAGE

    if not args.apply:
        payload = _plan_payload(spec, plans, args)
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return exits.EXIT_OK

    if args.workers > 1 and args.check_serial:
        check = execution.check_consistency([spec], workers=args.workers,
                                            runner=runner)
        if not check['ok']:
            print(json.dumps(check, ensure_ascii=False, indent=2), file=sys.stderr)
            first = check.get('first') or {}
            print(f"错误：并行与串行结果不一致，首个差异 {first.get('field')} "
                  f"（行 {first.get('index')}）", file=sys.stderr)
            return exits.EXIT_INCONSISTENT

    try:
        payload = windows.run_walk_forward(
            spec, train_days=args.train_days, test_days=args.test_days,
            step_days=args.step_days, min_test_days=args.min_test_days,
            workers=args.workers, runner=runner, skip_train=args.skip_train,
            manifest_dir=args.manifest_dir)
    except ValueError as exc:
        print(f'错误：{exc}', file=sys.stderr)
        return exits.EXIT_USAGE
    except Exception as exc:  # noqa: BLE001  CLI 顶层兜底：失败也要给出非零退出码
        print(f'错误：{type(exc).__name__}: {exc}', file=sys.stderr)
        return exits.EXIT_ERROR

    if args.json:
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        _print_human(payload)
    return exits.BATCH_EXIT.get(str(payload.get('status')), exits.EXIT_ERROR)


if __name__ == '__main__':
    sys.exit(main())
