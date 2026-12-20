#!/usr/bin/env python3
# 唯一正式信任基准入口（2026-12-20 解冻，缺口 #23）：真实数据端到端基线。
# 不直连引擎：一律走统一 runner（与 tools/run_backtest_spec.py 同一条执行链），
# 落运行记录与 manifest 指纹；入口清单见 docs/tools正式入口与legacy清单_2026-12-05.md

"""回测信任基准：真实数据端到端基线（固定 spec + manifest + 中文摘要）。

用途：用一条写死的固定 spec，在真实本地列存上跑通「解析 → 统一 runner →
运行记录 → manifest 指纹」，留下可复跑的基线快照：数据版本、代码 commit、
生效参数、逐产物 ``rows`` / ``bytes`` / ``sha256``。缺数据时只报
``requires_data`` 与下一步，不产出、不编造任何数值。

固定口径（改口径必须改本文件常量，不允许命令行覆盖）：

* 区间：2023-01-03 ~ 2025-12-31，预热自 2022-12-01；
* 股票池：7 只大蓝筹显式清单，等权、月频；
* 成本：滑点 10bp、佣金万 2.5（最低 5 元）、历史印花税、冲击 0.015；
* 撮合：引擎默认档（涨跌停 / 停牌 / T+1 / 整手），不额外开启可交易性过滤。

用法::

    # 只看固定 spec 与将落盘的位置（不跑回测、不写文件）
    .venv\\Scripts\\python.exe tools/backtest_trust_benchmark.py

    # 实跑并落运行记录 + manifest.json + 中文摘要
    .venv\\Scripts\\python.exe tools/backtest_trust_benchmark.py --apply

    # 复跑并比对既有 manifest 指纹（差异即非零退出）
    .venv\\Scripts\\python.exe tools/backtest_trust_benchmark.py \\
        --verify data/local_store/backtest_runs/<run_id>/manifest.json
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any

os.environ.setdefault('LOGURU_LEVEL', 'WARNING')

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.backtest.repro import fingerprint  # noqa: E402
from src.backtest.runner import compute, pipeline, records  # noqa: E402
from src.backtest.runner import spec as spec_mod  # noqa: E402
from src.backtest.runner.errors import SpecError  # noqa: E402
from src.backtest.runner.industry_mode import IndustryCoverageError  # noqa: E402
from src.backtest.runner.progress import ProgressReporter  # noqa: E402
from src.data.local_store.paths import backtest_runs_dir  # noqa: E402

BASELINE_NAME = 'trust_baseline'
#: 固定股票池：7 只大蓝筹（与历史信任基准同组，只换成显式 spec 口径）。
UNIVERSE_CODES = (
    '000651.SZ', '000858.SZ', '300750.SZ',
    '600000.SH', '600036.SH', '600519.SH', '601318.SH',
)
PERIOD = {'warmup_start': '2022-12-01', 'start': '2023-01-03', 'end': '2025-12-31'}
INITIAL_CAPITAL = 1_000_000
#: 固定 spec 原文：口径唯一来源；校验与补默认值统一交给 runner 的 validate_spec。
BASELINE_SPEC: dict[str, Any] = {
    'spec_version': 'backtest_spec/v1',
    'name': BASELINE_NAME,
    'description': ('回测信任基准固定 spec：7 只大蓝筹等权、月频调仓、'
                    '引擎默认撮合档与统一成本口径（滑点 10bp / 佣金万 2.5 / 历史印花税）'),
    'period': dict(PERIOD),
    'universe': {'mode': 'explicit', 'codes': list(UNIVERSE_CODES)},
    'factor': None,
    'exclusions': [],
    'rebalance': {'frequency': 'monthly', 'first_date': PERIOD['start']},
    'portfolio': {
        'initial_capital': INITIAL_CAPITAL,
        'lot_size': 100,
        'cash_buffer': 0.01,
        'pooled_cash': True,
        'cash_annual_rate': 0.0,
    },
    'cost': {
        'slippage_bps': 10,
        'impact_coef': 0.015,
        'commission_rate': 0.00025,
        'min_commission': 5.0,
        'stamp_tax_basis': 'historical',
    },
    'experimental': False,
    'random_seed': 20261220,
}


def build_spec() -> dict[str, Any]:
    """构造并校验固定基线 spec（失败即抛 SpecError，不退化为默认值）。"""
    return spec_mod.validate_spec(dict(BASELINE_SPEC))


def missing_local_codes(spec: dict[str, Any]) -> list[str]:
    """显式股票池里本地列存缺失的代码；整库缺失时返回全部代码。"""
    available = set(compute.local_stock_codes())
    return sorted(set(spec['_resolved']['universe']['codes']) - available)


def requires_data_payload(spec: dict[str, Any],
                          missing: list[str]) -> dict[str, Any]:
    """缺数据时的统一回报：只给缺什么与下一步，不给任何数值。"""
    codes = spec['_resolved']['universe']['codes']
    return {
        'status': 'requires_data',
        'baseline': BASELINE_NAME,
        'store': records.rel(ROOT / 'data/local_store/quotes/stock'),
        'universe_size': len(codes),
        'missing_codes': missing,
        'reason': '本地列存缺少固定股票池中的行情 parquet',
        'next_steps': [
            '先补齐本地列存：data/local_store/quotes/stock/{sh,sz,bj}/<code>.parquet',
            '补齐后重跑：python tools/backtest_trust_benchmark.py --apply',
            '数据就绪前不得引用本基准的任何数值（本模式不产出数值）',
        ],
    }


def plan_payload(spec: dict[str, Any], spec_bytes: bytes,
                 runs_dir: Path) -> dict[str, Any]:
    """dry-run 计划：固定 spec 摘要 + 将写入的位置。"""
    resolved = spec['_resolved']
    return {
        'mode': 'dry-run',
        'baseline': spec['name'],
        'spec_sha256': fingerprint.sha256_bytes(spec_bytes),
        'period': resolved['period'],
        'universe': resolved['universe'],
        'rebalance': resolved['rebalance'],
        'portfolio': resolved['portfolio'],
        'cost': resolved['cost'],
        'tradability': resolved['tradability'],
        'extensions': resolved['extensions'],
        'runs_dir': records.rel(runs_dir),
    }


def _fmt_rate(value: Any) -> str:
    return 'unknown' if value is None else f'{float(value):.2%}'


def summary_text(manifest: dict[str, Any]) -> str:
    """中文摘要（Markdown）：口径 + 结果 + 产物指纹，随 run 落盘并可原样引用。"""
    params = manifest.get('params') or {}
    period = params.get('period') or {}
    cost = params.get('cost') or {}
    universe = params.get('universe') or {}
    data = manifest.get('data') or {}
    basis = data.get('basis') or {}
    version = data.get('version') or {}
    code = manifest.get('code') or {}
    metrics = manifest.get('metrics') or {}
    artifacts = manifest.get('artifacts') or {}
    lines = [
        '# 回测信任基准（真实数据端到端基线）',
        '',
        f"- run_id：`{manifest.get('run_id')}`",
        f"- 区间：{period.get('start')} ~ {period.get('end')}"
        f"（预热自 {period.get('warmup_start')}）",
        f"- 股票池：{len(universe.get('codes') or [])} 只显式等权，"
        f"{params.get('rebalance', {}).get('frequency')} 调仓",
        f"- 成本：滑点 {cost.get('slippage_bps')}bp、佣金 "
        f"{_fmt_rate(cost.get('commission_rate'))}（最低 {cost.get('min_commission')} 元）、"
        f"印花税 {cost.get('stamp_tax_basis')}、冲击 {cost.get('impact_coef')}",
        '- 撮合：引擎默认档（涨跌停 / 停牌 / T+1 / 整手），未额外开启可交易性过滤',
        f"- 代码提交：`{code.get('short')}`（脚本 {code.get('script', {}).get('path')} "
        f"sha256 `{str(code.get('script', {}).get('sha256'))[:12]}`）",
        f"- 数据版本：status={basis.get('status')}、version={basis.get('version')}、"
        f"as_of={basis.get('data_as_of')}",
        f"- 数据指纹：daily_index parquet sha256 "
        f"`{str(version.get('parquet_sha256'))[:12]}`",
        f"- spec_sha256：`{manifest.get('spec', {}).get('sha256')}`",
        '',
        '## 结果（runner 唯一口径，小数）',
        f"- 年化：{_fmt_rate(metrics.get('annual'))}；"
        f"最大回撤：{_fmt_rate(metrics.get('max_drawdown'))}",
        f"- 期末权益：{metrics.get('final_equity')} 元；成交笔数：{metrics.get('trades')}",
        f"- 双边换手（年化）：{metrics.get('turnover_two_way')}；"
        f"成本：{metrics.get('cost_bps')} bp",
        '',
        '## 产物指纹（规范化后 rows / bytes / sha256）',
    ]
    for name in ('trades', 'equity', 'metrics', 'combined'):
        item = artifacts.get(name) or {}
        size = f"bytes={item['bytes']}、" if 'bytes' in item else ''
        lines.append(f"- {name}：rows={item.get('rows')}、{size}"
                     f"sha256=`{item.get('sha256')}`")
    lines += [
        '',
        '## 复跑与验收',
        '- 复跑同一基线：`python tools/backtest_trust_benchmark.py --apply`（新 run 目录）',
        '- 逐产物比对：`python tools/backtest_trust_benchmark.py --verify '
        '<上个 run 的 manifest.json>`，指纹不一致即非零退出',
        '- 验收标准：trades / equity / metrics 三项 sha256 与上轮一致，'
        '且 spec_sha256、code commit、数据版本三项均有值（unknown 视为未验收）',
    ]
    return '\n'.join(lines) + '\n'


def run_apply(spec: dict[str, Any], spec_bytes: bytes, runs_dir: Path,
              *, no_progress: bool) -> int:
    """实跑一次并落运行记录、manifest 与中文摘要；缺数据返回 3。"""
    try:
        repro = records.collect_repro(spec_bytes, Path(__file__).resolve())
    except SpecError as exc:
        # 数据版本文件缺失属数据未就绪，不产出不可复现的 run。
        print(json.dumps({**requires_data_payload(spec, []),
                          'reason': f'无法采集数据版本：{exc}'},
                         ensure_ascii=False, indent=2))
        return 3
    data_basis = records.store_data_basis()
    run_id = records.make_run_id(spec['name'], repro['code_head']['full'])
    run_dir = runs_dir / run_id
    suffix = 2
    while run_dir.exists():
        run_dir = runs_dir / f'{run_id}_{suffix}'
        suffix += 1
    run_dir.mkdir(parents=True)
    reporter = ProgressReporter(run_dir, enabled=not no_progress,
                                data_basis=data_basis)
    try:
        result = pipeline.execute(spec, reporter)
        payload = records.write_run(run_dir, spec_bytes, result, repro, spec,
                                    data_basis=data_basis)
        reporter.finish(payload['metrics'])
        manifest = fingerprint.build_manifest(
            spec, result, spec_bytes=spec_bytes, repro=repro,
            data_basis=data_basis, run_id=run_dir.name)
        fingerprint.write_manifest(run_dir / 'manifest.json', manifest)
        (run_dir / 'summary.md').write_text(summary_text(manifest),
                                            encoding='utf-8', newline='\n')
        records.update_index(runs_dir, records.index_entry(payload, run_dir,
                                                           runs_dir))
    except IndustryCoverageError as exc:
        reporter.fail(str(exc))
        print(json.dumps(exc.as_payload(), ensure_ascii=False, indent=2))
        return 3
    finally:
        reporter.close()

    text = summary_text(manifest)
    print(text)
    print(json.dumps({
        'status': 'ok',
        'run_id': run_dir.name,
        'run_dir': records.rel(run_dir),
        'manifest': records.rel(run_dir / 'manifest.json'),
        'summary': records.rel(run_dir / 'summary.md'),
        'spec_sha256': manifest['spec']['sha256'],
        'code_head': manifest['code']['short'],
        'data_basis': {k: data_basis.get(k) for k in
                       ('status', 'version', 'data_as_of')},
        'artifacts': {k: {field: v[field] for field in
                          ('rows', 'bytes', 'sha256') if field in v}
                      for k, v in manifest['artifacts'].items()},
    }, ensure_ascii=False, indent=2))
    return 0


def run_verify(spec: dict[str, Any], spec_bytes: bytes,
               manifest_path: Path) -> int:
    """复跑一次并与既有 manifest 逐产物比对；一致 0，差异 1。"""
    try:
        manifest = fingerprint.load_manifest(manifest_path)
    except ValueError as exc:
        print(f'错误：{exc}', file=sys.stderr)
        return 2
    result = pipeline.execute(spec)
    check = fingerprint.verify_manifest(manifest, result, spec_bytes=spec_bytes)
    print(json.dumps({
        'status': 'ok' if check['ok'] else 'diff',
        'manifest': records.rel(manifest_path),
        'checked': check['checked'],
        'problems': check['problems'],
        'artifacts': {k: {field: v[field] for field in
                          ('rows', 'bytes', 'sha256') if field in v}
                      for k, v in check['artifacts'].items()},
    }, ensure_ascii=False, indent=2))
    if check['ok']:
        print('\n复跑一致：trades / equity / metrics 指纹与 spec_sha256 全部匹配。')
        return 0
    print(f"\n复跑不一致：{len(check['problems'])} 项差异，见上方 problems。",
          file=sys.stderr)
    return 1


def run_advice_cost() -> None:
    """推荐侧成本口径统一（往返成本率）的改前 / 改后对照，只读常量。"""
    # 改前口径快照：仅用于「改前 vs 改后」对照展示，不参与任何计算。
    # 改后取统一成本口径（A 股 21.7bp），与推荐侧 TradingCosts 同一来源。
    from src.advice.config import TradingCosts

    before = {'commission': 0.0005, 'stamp_tax': 0.0005, 'impact': 0.0002}
    old = 2 * before['commission'] + before['stamp_tax'] + 2 * before['impact']
    costs = TradingCosts()
    new = costs.round_trip_rate
    print('\n### 推荐侧成本口径统一（往返成本率）\n')
    print(f'- 改前（19bp 旧口径）：佣金 2×{before["commission"]:.2%} + 印花税 '
          f'{before["stamp_tax"]:.2%} + 冲击 2×{before["impact"]:.2%} = {old:.2%}')
    print(f'- 改后（统一口径 A 股 21.7bp）：佣金 2×{costs.commission_rate:.2%}'
          f' + 印花税 {costs.stamp_duty_rate:.2%}'
          f' + 过户费 2×{costs.transfer_fee_rate:.2%}'
          f' + 滑点 2×{costs.impact_rate:.2%} = {new:.2%}')
    print(f'- 每完成一次买入+卖出，净收益口径相差 {(old - new) * 100:.2f} 个百分点；'
          f'10 万元仓位约差 {(old - new) * 100_000:.0f} 元。')


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description='回测信任基准（真实数据端到端基线；默认 dry-run，--apply 才落盘）')
    parser.add_argument('--apply', action='store_true',
                        help='实跑固定 spec 并落运行记录 / manifest / 中文摘要')
    parser.add_argument('--verify', type=Path, default=None,
                        help='复跑并比对既有 manifest.json（不一致即非零退出）')
    parser.add_argument('--runs-dir', type=Path, default=backtest_runs_dir(),
                        help='运行记录根目录（默认 data/local_store/backtest_runs）')
    parser.add_argument('--no-progress', action='store_true',
                        help='关闭 progress.json 与净值增量文件（默认开启）')
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.apply and args.verify is not None:
        print('错误：--apply 与 --verify 互斥（verify 复跑不落新 run）',
              file=sys.stderr)
        return 2
    runs_dir = args.runs_dir if args.runs_dir.is_absolute() else ROOT / args.runs_dir
    try:
        spec = build_spec()
    except SpecError as exc:
        print(f'错误：固定 spec 校验失败：{exc}', file=sys.stderr)
        return 2
    spec_bytes = spec_mod.dump_spec(spec)

    missing = missing_local_codes(spec)
    if missing:
        print(json.dumps(requires_data_payload(spec, missing),
                         ensure_ascii=False, indent=2))
        return 3

    if args.verify is not None:
        path = args.verify if args.verify.is_absolute() else ROOT / args.verify
        return run_verify(spec, spec_bytes, path)
    if args.apply:
        return run_apply(spec, spec_bytes, runs_dir, no_progress=args.no_progress)

    print(json.dumps(plan_payload(spec, spec_bytes, runs_dir),
                     ensure_ascii=False, indent=2))
    print('\ndry-run：未跑回测、未写任何文件；确认后加 --apply。')
    return 0


if __name__ == '__main__':
    sys.exit(main())
