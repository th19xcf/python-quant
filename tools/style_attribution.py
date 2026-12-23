"""类 Barra 自建风格模型的组合收益归因入口（只读，输出到 ``work/``）。

流程：本地正式列存 → 风格暴露面板（``src.risk.style_exposure``）→ 逐日
√流通市值加权 WLS 估计行业与风格因子收益 → 用持仓快照把组合日收益分解为
「行业贡献 + 风格贡献 + 特质收益」。口径与限制见 ``src/risk/style_attribution.py``
模块文档；本脚本不写 ``data/``、不新增外购数据、不生成占位 parquet。

示例：
    python tools/style_attribution.py --start 2024-01-01 --end 2024-06-30
    python tools/style_attribution.py --run-dir data/local_store/backtest_runs/<run_id>
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

import polars as pl

from src.data.local_store.store import resolve_store_root
from src.data.st_history import intervals_for_backtest
from src.quant.analysis.attribution_local import is_test_run, require_positions
from src.risk.style_attribution import (
    CAVEATS,
    MIN_LIST_TRADING_DAYS,
    MIN_NAMES,
    StyleAttributionResult,
    attribute_portfolio,
    estimate_factor_returns,
    prepare_universe,
)
from src.risk.style_exposure import (
    build_style_exposure,
    load_local_style_features,
)
from src.utils.config import get_config

ROOT = Path(__file__).resolve().parents[1]
RUNS_SUBDIR = Path('backtest_runs')
DEFAULT_WARMUP_DAYS = 400
REQUIRES_DATA = 3
INVALID_RUN = 4


def _latest_run(base: Path) -> Path | None:
    """最近一条非测试 run（按 metrics.created_at 排序）；没有则返回 None。"""
    runs = base / RUNS_SUBDIR
    if not runs.is_dir():
        return None
    candidates: list[tuple[str, Path]] = []
    for metrics_path in runs.glob('*/metrics.json'):
        try:
            payload = json.loads(metrics_path.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            continue
        if is_test_run(str(payload.get('name') or '')):
            continue
        candidates.append((str(payload.get('created_at') or ''),
                           metrics_path.parent))
    if not candidates:
        return None
    return sorted(candidates)[-1][1]


def _run_period(run_dir: Path) -> tuple[str | None, str | None]:
    path = run_dir / 'metrics.json'
    if not path.is_file():
        return None, None
    payload = json.loads(path.read_text(encoding='utf-8'))
    period = payload.get('period') or {}
    if not isinstance(period, dict):
        return None, None
    return period.get('start'), period.get('end')


def _markdown_table(frame: pl.DataFrame, columns: list[str]) -> list[str]:
    header = '| ' + ' | '.join(columns) + ' |'
    divider = '|' + '---|' * len(columns)
    lines = [header, divider]
    for row in frame.select(columns).iter_rows(named=True):
        cells = []
        for column in columns:
            value = row[column]
            if isinstance(value, float):
                cells.append(f'{value:+.6f}')
            else:
                cells.append(str(value))
        lines.append('| ' + ' | '.join(cells) + ' |')
    return lines


def _render_report(result: StyleAttributionResult | None,
                   factor_summary: pl.DataFrame,
                   universe_stats: dict[str, int],
                   start: str, end: str,
                   used: tuple[str, ...], excluded: tuple[str, ...],
                   skipped: int) -> str:
    lines = [f'# 类 Barra 自建风格模型收益归因（{start} ~ {end}）', '']
    lines.append('## 1. 口径')
    lines.append('')
    lines.extend(f'- {item}' for item in CAVEATS)
    lines.append('')
    lines.append('## 2. 股票池筛选规则与剔除计数')
    lines.append('')
    lines.append('| 规则 | 行数 |')
    lines.append('|---|---|')
    for key, label in (('rows', '输入行数'), ('in_universe', '进入股票池'),
                       ('no_ret', '剔除：无有效日收益'),
                       ('no_mv', '剔除：市值缺失或≤0'),
                       ('no_industry', '剔除：无申万 L1 归属'),
                       ('new_listing', f'剔除：上市不足 {MIN_LIST_TRADING_DAYS} 日'),
                       ('st', '剔除：ST 区间')):
        lines.append(f'| {label} | {universe_stats.get(key, 0)} |')
    lines.append('')
    lines.append('## 3. 因子收益（日度 √流通市值加权 WLS）')
    lines.append('')
    lines.append(f'- 进入回归的风格：{", ".join(used) if used else "无"}')
    lines.append(f'- 未进入回归与贡献合计的风格（unavailable，不填 0）：'
                 f'{", ".join(excluded) if excluded else "无"}')
    lines.append(f'- 样本不足被跳过的交易日：{skipped} 日（下限 {MIN_NAMES} 只 / 行业 ≥ 2）')
    lines.append('')
    if factor_summary.is_empty():
        lines.append('（窗口内没有可估计的交易日）')
    else:
        lines.extend(_markdown_table(
            factor_summary,
            ['factor', 'kind', 'annualized', 'cumulative', 't_mean', 'n_days']))
    lines.append('')
    lines.append('## 4. 组合归因')
    lines.append('')
    if result is None:
        lines.append('（无可用持仓快照，未做组合分解；仅输出因子收益。）')
        return '\n'.join(lines) + '\n'
    last = result.cumulative.row(-1, named=True)
    lines.append(f'- 逐日闭合误差最大值：{result.closure_error:.3e}')
    lines.append(f'- 累计组合收益（复利）：{last["cum_portfolio_return"]:+.6f}')
    lines.append(f'- 累计行业贡献：{last["cum_industry"]:+.6f}')
    lines.append(f'- 累计风格贡献：{last["cum_style"]:+.6f}')
    lines.append(f'- 累计特质收益：{last["cum_specific"]:+.6f}')
    lines.append(f'- 复利与算术求和差（累计口径，不隐去）：{last["compounding_gap"]:+.3e}')
    lines.append('')
    lines.append('### 行业贡献')
    lines.append('')
    lines.extend(_markdown_table(
        result.industry, ['factor', 'cumulative', 't_mean', 'n_days'])
        if not result.industry.is_empty() else ['（无）'])
    lines.append('')
    lines.append('### 风格贡献')
    lines.append('')
    lines.extend(_markdown_table(
        result.styles, ['factor', 'cumulative', 't_mean', 'n_days'])
        if not result.styles.is_empty() else ['（无）'])
    lines.append('')
    lines.append('## 5. 说明')
    lines.append('')
    lines.extend(f'- {note}' for note in result.notes)
    return '\n'.join(lines) + '\n'


def run(run_dir: Path | None, start: str | None, end: str | None,
        out_dir: Path, *, warmup_days: int, min_names: int) -> dict[str, object]:
    base = resolve_store_root(get_config())
    if run_dir is None:
        run_dir = _latest_run(base)
    # 持仓是归因的必需输入：缺文件 / 缺列 / 无有效行一律显式报错，
    # 不降级成「只有因子收益、没有组合分解」的空表当成功。
    weights = require_positions(run_dir) if run_dir is not None else None
    period_start, period_end = _run_period(run_dir) if run_dir else (None, None)
    start = start or period_start
    end = end or period_end
    if not start or not end:
        raise SystemExit('缺少区间：请显式给 --start/--end，或提供带 period 的 run')
    start_day = datetime.strptime(start, '%Y-%m-%d').date()
    end_day = datetime.strptime(end, '%Y-%m-%d').date()
    warmup = (start_day - timedelta(days=int(warmup_days))).isoformat()

    panel = load_local_style_features(warmup, end)
    exposures = build_style_exposure(panel)
    codes = panel['ts_code'].unique().to_list()
    st_map = intervals_for_backtest(base, codes, warmup, end) or None
    panel, universe_stats = prepare_universe(panel, st_intervals=st_map)
    window = panel.filter(pl.col('date') >= start_day).filter(
        pl.col('date') <= end_day)

    factors = estimate_factor_returns(window, exposures, min_names=min_names)

    result: StyleAttributionResult | None = None
    if weights is not None:
        result = attribute_portfolio(weights, window, exposures, factors)

    out_dir.mkdir(parents=True, exist_ok=True)
    factors.daily.write_csv(out_dir / 'factor_returns_daily.csv')
    factors.summary.write_csv(out_dir / 'factor_returns_summary.csv')
    if result is not None:
        result.daily.write_csv(out_dir / 'attribution_daily.csv')
        result.industry.write_csv(out_dir / 'attribution_industry.csv')
        result.styles.write_csv(out_dir / 'attribution_styles.csv')
        result.cumulative.write_csv(out_dir / 'attribution_cumulative.csv')
    report = _render_report(
        result, factors.summary, universe_stats, start, end,
        factors.used_styles, factors.excluded_styles,
        len(factors.skipped_days))
    (out_dir / 'report.md').write_text(report, encoding='utf-8')
    summary: dict[str, object] = {
        'run_dir': str(run_dir) if run_dir else None,
        'start': start, 'end': end,
        'used_styles': list(factors.used_styles),
        'excluded_styles': list(factors.excluded_styles),
        'degraded_styles': list(factors.degraded_styles),
        'skipped_days': len(factors.skipped_days),
        'factor_days': factors.daily['date'].n_unique() if not factors.daily.is_empty() else 0,
        'universe_rows': universe_stats.get('in_universe', 0),
        'attributed_days': result.daily.height if result is not None else 0,
        'closure_error': result.closure_error if result is not None else None,
        'out_dir': str(out_dir),
    }
    if result is not None:
        summary['closure_mean'] = float(
            result.daily.select(
                (pl.col('industry_contrib') + pl.col('style_contrib')
                 + pl.col('specific') - pl.col('portfolio_return')).abs()
                .mean()).item() or 0.0)
        last = result.cumulative.row(-1, named=True)
        summary['compounding_gap'] = last['compounding_gap']
        summary['cum_portfolio_return'] = last['cum_portfolio_return']
        summary['cum_specific'] = last['cum_specific']
    return summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description='类 Barra 自建风格模型的收益归因（只读，输出 csv/markdown 到 work/）')
    parser.add_argument('--run-dir', help='回测 run 目录（含 positions.parquet）')
    parser.add_argument('--start', help='开始日 YYYY-MM-DD（默认取 run period.start）')
    parser.add_argument('--end', help='结束日 YYYY-MM-DD（默认取 run period.end）')
    parser.add_argument('--out-dir', help='输出目录，默认 work/style_attribution_<日期>')
    parser.add_argument('--warmup-days', type=int, default=DEFAULT_WARMUP_DAYS,
                        help=f'窗口前预热自然日数（默认 {DEFAULT_WARMUP_DAYS}）')
    parser.add_argument('--min-names', type=int, default=MIN_NAMES,
                        help=f'单日回归最少样本数（默认 {MIN_NAMES}）')
    parser.add_argument('--json', action='store_true', help='按 JSON 输出摘要')
    args = parser.parse_args(argv)
    out_dir = Path(args.out_dir) if args.out_dir else (
        ROOT / 'work' / f'style_attribution_{date.today().isoformat()}')
    try:
        summary = run(Path(args.run_dir) if args.run_dir else None,
                      args.start, args.end, out_dir,
                      warmup_days=args.warmup_days, min_names=args.min_names)
    except FileNotFoundError as exc:
        print(json.dumps({'status': 'requires_data', 'error': str(exc)},
                         ensure_ascii=False), file=sys.stderr)
        return REQUIRES_DATA
    except ValueError as exc:
        print(json.dumps({'status': 'invalid_run', 'error': str(exc)},
                         ensure_ascii=False), file=sys.stderr)
        return INVALID_RUN
    if args.json:
        print(json.dumps(summary, ensure_ascii=False, default=str))
    else:
        for key, value in summary.items():
            print(f'{key}: {value}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
