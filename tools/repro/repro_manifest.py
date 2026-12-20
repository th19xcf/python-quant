#!/usr/bin/env python
"""回测结果复现 CLI（缺口 #20）：写 manifest.json 与 `--verify-manifest` 复跑比对。

manifest 记录 spec 规范化内容与哈希、数据版本、代码提交、生效参数、环境版本
以及 trades / equity / metrics 三项规范化 SHA256；哈希已剔除时间戳与路径，
因此同一 spec 重跑两次逐字节一致。

用法::

    # 跑一次并把 manifest 与关键产物落到指定目录
    python tools/repro/repro_manifest.py --recipe examples/backtest_recipes/v3_monthly.recipe.txt \
        --apply --manifest-dir work/manifests

    # 按 manifest 复跑并比对（一致退出 0，不一致退出 7）
    python tools/repro/repro_manifest.py --verify-manifest work/manifests/<run>.manifest.json
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import sys
from pathlib import Path

os.environ.setdefault('LOGURU_LEVEL', 'WARNING')

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.backtest.repro import execution, exits, fingerprint, spec_io
from src.backtest.runner.errors import SpecError

DEFAULT_MANIFEST_DIR = Path('data/local_store/backtest_manifests')


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description='回测结果可复现：写 manifest.json / 按 manifest 复跑比对')
    source = parser.add_mutually_exclusive_group()
    source.add_argument('--recipe', type=Path, help='中文配方（.recipe.txt）')
    source.add_argument('--spec', type=Path, help='spec.json（机器中间产物）')
    parser.add_argument('--verify-manifest', type=Path, default=None,
                        help='按该 manifest 复跑并逐产物比对')
    parser.add_argument('--manifest-dir', type=Path, default=DEFAULT_MANIFEST_DIR,
                        help='manifest 与关键产物落点（默认 data/local_store/backtest_manifests）')
    parser.add_argument('--workers', type=int, default=1, help='并行进程数')
    parser.add_argument('--check-serial', action='store_true',
                        help='先做「串行 vs 并行」一致性断言（不一致退出 6）')
    parser.add_argument('--apply', action='store_true', help='实跑；缺省只打印计划')
    parser.add_argument('--json', action='store_true', help='以 JSON 输出')
    return parser


def _write_artifacts(directory: Path, run_id: str,
                     result: dict) -> dict:
    """关键产物落盘：trades.csv / equity.csv / metrics.json（便于人工对账）。"""
    directory.mkdir(parents=True, exist_ok=True)
    trades = result.get('trades') or []
    nav = result.get('nav') or []
    trades_path = directory / f'{run_id}.trades.csv'
    equity_path = directory / f'{run_id}.equity.csv'
    metrics_path = directory / f'{run_id}.metrics.json'
    fields = sorted({key for row in trades for key in row}) if trades else ['date']
    with trades_path.open('w', encoding='utf-8', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, extrasaction='ignore')
        writer.writeheader()
        for row in trades:
            writer.writerow(row)
    with equity_path.open('w', encoding='utf-8', newline='') as handle:
        rows_writer = csv.writer(handle)
        rows_writer.writerow(['date', 'equity'])
        for row in nav:
            rows_writer.writerow(list(row))
    metrics_path.write_text(
        json.dumps(result.get('metrics') or {}, ensure_ascii=False,
                   indent=2, sort_keys=True) + '\n',
        encoding='utf-8', newline='\n')
    return {'trades': str(trades_path), 'equity': str(equity_path),
            'metrics': str(metrics_path)}


def _run_one(spec: dict, workers: int, runner) -> execution.Outcome:
    return execution.run_specs([spec], workers=workers, runner=runner)[0]


def _write_mode(args, spec, spec_bytes, recipe_bytes) -> int:
    from src.backtest.runner import records

    run_id = records.make_run_id(str(spec.get('name')), records.git_head())
    if not args.apply:
        print(json.dumps({
            'mode': 'dry-run', 'run_id': run_id,
            'manifest': str(args.manifest_dir / f'{run_id}.manifest.json'),
            'spec_sha256': fingerprint.sha256_bytes(spec_bytes),
            'note': 'dry-run：未跑回测；确认后加 --apply',
        }, ensure_ascii=False, indent=2))
        return exits.EXIT_OK

    if args.workers > 1 and args.check_serial:
        check = execution.check_consistency([spec], workers=args.workers,
                                            runner=args.runner)
        if not check['ok']:
            first = check.get('first') or {}
            print(json.dumps(check, ensure_ascii=False, indent=2), file=sys.stderr)
            print(f"错误：并行与串行结果不一致，首个差异 {first.get('field')}"
                  f"（行 {first.get('index')}）", file=sys.stderr)
            return exits.EXIT_INCONSISTENT

    outcome = _run_one(spec, args.workers, args.runner)
    if outcome.status != 'ok':
        print(f'错误：回测失败：{outcome.error}', file=sys.stderr)
        return exits.EXIT_ERROR

    repro = spec_io.collect_repro(spec_bytes, recipe_bytes,
                                  Path(__file__).resolve())
    manifest = fingerprint.build_manifest(
        spec, outcome.result or {}, spec_bytes=spec_bytes, repro=repro,
        data_basis=records.store_data_basis(), run_id=run_id)
    manifest_dir = args.manifest_dir if args.manifest_dir.is_absolute() \
        else ROOT / args.manifest_dir
    manifest_path = fingerprint.write_manifest(
        manifest_dir / f'{run_id}.manifest.json', manifest)
    artifacts = _write_artifacts(manifest_dir, run_id, outcome.result or {})
    payload = {
        'status': 'ok', 'run_id': run_id,
        'manifest': spec_io.rel(manifest_path),
        'artifacts': {key: spec_io.rel(Path(value)) for key, value in artifacts.items()},
        'spec_sha256': manifest['spec']['sha256'],
        'artifact_sha256': {name: manifest['artifacts'][name]['sha256']
                            for name in fingerprint.ARTIFACT_NAMES},
        'combined_sha256': manifest['artifacts']['combined']['sha256'],
        'data_version': manifest['data']['version'].get('parquet_sha256'),
        'code_head': manifest['code']['short'],
        'verify_command': f'python tools/repro/repro_manifest.py '
                          f'--verify-manifest {spec_io.rel(manifest_path)}',
    }
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return exits.EXIT_OK


def _verify_mode(args, runner) -> int:
    from src.backtest.runner import spec as spec_mod

    manifest_path = args.verify_manifest
    manifest_path = manifest_path if manifest_path.is_absolute() \
        else ROOT / manifest_path
    try:
        manifest = fingerprint.load_manifest(manifest_path)
    except ValueError as exc:
        print(f'错误：{exc}', file=sys.stderr)
        return exits.EXIT_USAGE
    try:
        spec = spec_mod.validate_spec((manifest.get('spec') or {}).get('content'))
    except SpecError as exc:
        print(f'错误：manifest 里的 spec 无法通过校验：{exc}', file=sys.stderr)
        return exits.EXIT_USAGE
    spec_bytes = spec_mod.dump_spec(spec)

    outcome = _run_one(spec, args.workers, runner)
    if outcome.status != 'ok':
        print(f'错误：复跑失败：{outcome.error}', file=sys.stderr)
        return exits.EXIT_ERROR
    report = fingerprint.verify_manifest(manifest, outcome.result or {},
                                         spec_bytes=spec_bytes)
    payload = {'status': 'match' if report['ok'] else 'mismatch',
               'manifest': spec_io.rel(manifest_path),
               'ok': report['ok'], 'checked': report['checked'],
               'problems': report['problems'],
               'artifacts': report['artifacts']}
    if args.json or not report['ok']:
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        print(f"manifest 校验通过：{payload['manifest']}（{', '.join(report['checked'])}）")
    return exits.EXIT_OK if report['ok'] else exits.EXIT_MANIFEST_MISMATCH


def main(argv=None, *, runner=None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    args.runner = runner
    if args.verify_manifest is not None:
        if args.recipe is not None or args.spec is not None:
            print('错误：--verify-manifest 与 --recipe/--spec 互斥（spec 取自 manifest）',
                  file=sys.stderr)
            return exits.EXIT_USAGE
        return _verify_mode(args, runner)

    try:
        spec, spec_bytes, recipe_bytes, _source = spec_io.load_spec_input(
            args.recipe, args.spec)
    except SpecError as exc:
        print(f'错误：{exc}', file=sys.stderr)
        return exits.EXIT_USAGE
    try:
        return _write_mode(args, spec, spec_bytes, recipe_bytes)
    except Exception as exc:  # noqa: BLE001  CLI 顶层兜底
        print(f'错误：{type(exc).__name__}: {exc}', file=sys.stderr)
        return exits.EXIT_ERROR


if __name__ == '__main__':
    sys.exit(main())
