#!/usr/bin/env python3

"""因子评估命令行入口（原生 Alphalens 风格，无 alphalens 依赖）。

输入：parquet 长表因子面板（含代码/日期/因子列/建仓价列），或再给一份价格面板。
输出：Markdown / HTML tear sheet 与状态 JSON；只读研究评估，不写 ``data/``。

无数据（文件缺失、面板为空、缺列、有效交易日不足）时输出
``{"status": "requires_data", "reason": ...}``，不产生任何数值。

示例：
    python tools/factor_report.py --panel data/local_store/factors/factor_panel.parquet \
        --factor ep --date-col signal_date --price-panel prices.parquet --price-col close
"""

from __future__ import annotations

import argparse
import json
import math
import re
import sys
from datetime import datetime
from pathlib import Path
from typing import Any, Sequence

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.alpha.evaluation.factor_analysis import (  # noqa: E402
    FactorAnalysisConfig,
    FactorAnalysisResult,
    analyze_factor,
    render_html,
    render_markdown,
)


def _parse_periods(text: str) -> tuple[int, ...]:
    periods = tuple(int(part) for part in text.split(',') if part.strip())
    if not periods:
        raise argparse.ArgumentTypeError('periods 不能为空')
    return periods


def _parse_segments(text: str | None) -> tuple[tuple[str, str, str], ...]:
    if not text:
        return ()
    segments: list[tuple[str, str, str]] = []
    for index, item in enumerate(text.split(','), start=1):
        parts = [part.strip() for part in item.split(':')]
        if len(parts) == 2:
            label, start, end = f'segment{index}', parts[0], parts[1]
        elif len(parts) == 3:
            label, start, end = parts
        else:
            raise argparse.ArgumentTypeError(
                f'分段格式应为 start:end 或 label:start:end，实际为 {item!r}')
        segments.append((label, start, end))
    return tuple(segments)


def _sanitize(name: str) -> str:
    return re.sub(r'[^0-9A-Za-z_.-]+', '_', name).strip('_') or 'factor'


def _jsonable(value: Any) -> Any:
    """递归转换 numpy / NaN，保证 JSON 可序列化。"""
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(v) for v in value]
    if isinstance(value, float):
        return None if not math.isfinite(value) else value
    if hasattr(value, 'item'):
        return _jsonable(value.item())
    return value


def _load_panel(args: argparse.Namespace) -> tuple[pd.DataFrame | None, str | None]:
    panel_path = Path(args.panel)
    if not panel_path.exists():
        return None, f'因子面板不存在: {panel_path}'
    try:
        panel = pd.read_parquet(panel_path)
    except (OSError, ValueError) as exc:
        return None, f'因子面板读取失败: {exc}'
    if panel.empty:
        return None, f'因子面板为空: {panel_path}'
    if args.factor not in panel.columns:
        return None, f'因子面板缺少因子列 {args.factor!r}；实际列 {list(panel.columns)}'

    if args.price_panel:
        price_path = Path(args.price_panel)
        if not price_path.exists():
            return None, f'价格面板不存在: {price_path}'
        try:
            price_panel = pd.read_parquet(price_path)
        except (OSError, ValueError) as exc:
            return None, f'价格面板读取失败: {exc}'
        if price_panel.empty:
            return None, f'价格面板为空: {price_path}'
        required = [args.code_col, args.date_col, args.price_col]
        missing = [col for col in required if col not in price_panel.columns]
        if missing:
            return None, f'价格面板缺少列 {missing}；实际列 {list(price_panel.columns)}'
        if args.price_col not in panel.columns:
            panel = panel.merge(
                price_panel[required].drop_duplicates(
                    subset=[args.code_col, args.date_col], keep='last'),
                on=[args.code_col, args.date_col],
                how='inner',
            )
            if panel.empty:
                return None, '因子面板与价格面板按 (代码, 日期) 合并后为空'
    elif args.price_col not in panel.columns:
        return None, (
            f'因子面板缺少价格列 {args.price_col!r}，'
            '请用 --price-panel 指定单独的价格面板')
    return panel, None


def _emit(payload: dict[str, Any]) -> None:
    print(json.dumps(_jsonable(payload), ensure_ascii=False))


def _write_outputs(result: FactorAnalysisResult, args: argparse.Namespace,
                   ) -> dict[str, str | None]:
    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    base = args.report_name or f'factor_report_{_sanitize(result.factor)}_{stamp}'
    paths: dict[str, str | None] = {'markdown': None, 'html': None, 'json': None}
    if args.format in ('md', 'both'):
        markdown_path = out_dir / f'{base}.md'
        markdown_path.write_text(
            render_markdown(result, title=args.title), encoding='utf-8')
        paths['markdown'] = str(markdown_path)
    if args.format in ('html', 'both'):
        html_path = out_dir / f'{base}.html'
        html_path.write_text(
            render_html(result, title=args.title), encoding='utf-8')
        paths['html'] = str(html_path)
    json_path = out_dir / f'{base}.json'
    payload = {
        'status': 'ok',
        'meta': result.meta,
        'summary': result.summary.reset_index().to_dict(orient='records'),
        'yearly': result.yearly.to_dict(orient='records'),
        'segments': result.segments.to_dict(orient='records'),
        'turnover_mean': {
            'top_quantile': float(result.turnover['top_quantile'].mean()),
            'bottom_quantile': float(result.turnover['bottom_quantile'].mean()),
            'rank_autocorrelation': float(
                result.turnover['rank_autocorrelation'].mean()),
        },
    }
    json_path.write_text(
        json.dumps(_jsonable(payload), ensure_ascii=False, indent=2),
        encoding='utf-8')
    paths['json'] = str(json_path)
    return paths


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description='原生 Alphalens 风格因子评估（只读，不写 data/）')
    parser.add_argument('--panel', required=True, help='因子面板 parquet 路径')
    parser.add_argument('--factor', required=True, help='因子列名')
    parser.add_argument('--price-panel', default=None,
                        help='可选：单独的价格面板 parquet（与因子面板按代码/日期合并）')
    parser.add_argument('--date-col', default='date', help='日期列名，默认 date')
    parser.add_argument('--code-col', default='ts_code', help='代码列名，默认 ts_code')
    parser.add_argument('--price-col', default='open',
                        help='建仓价列名（后复权），默认 open')
    parser.add_argument('--periods', type=_parse_periods, default=(1, 5, 10, 20),
                        help='持有期（交易日），逗号分隔，默认 1,5,10,20')
    parser.add_argument('--quantiles', type=int, default=5, help='分层数，默认 5')
    parser.add_argument('--segments', type=_parse_segments, default=(),
                        help='分段汇总，格式 start:end 或 label:start:end，逗号分隔')
    parser.add_argument('--output-dir', default='reports/factor_analysis',
                        help='报告输出目录，默认 reports/factor_analysis')
    parser.add_argument('--report-name', default=None, help='报告文件名前缀')
    parser.add_argument('--title', default=None, help='报告标题')
    parser.add_argument('--format', choices=('md', 'html', 'both'), default='both',
                        help='输出格式，默认 both')
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    panel, error = _load_panel(args)
    if error:
        _emit({'status': 'requires_data', 'factor': args.factor,
               'reason': error})
        return 0

    config = FactorAnalysisConfig(
        factor_column=args.factor,
        periods=tuple(args.periods),
        quantiles=int(args.quantiles),
        entry_price=args.price_col,
        date_col=args.date_col,
        code_col=args.code_col,
        segments=tuple(args.segments),
    )
    try:
        result = analyze_factor(panel, config)
    except ValueError as exc:
        _emit({'status': 'requires_data', 'factor': args.factor,
               'reason': str(exc)})
        return 0

    try:
        paths = _write_outputs(result, args)
    except OSError as exc:
        _emit({'status': 'error', 'factor': args.factor,
               'reason': f'报告写入失败: {exc}'})
        return 1
    _emit({
        'status': 'ok',
        'factor': result.factor,
        'reports': paths,
        'n_dates': result.meta['n_dates'],
        'n_assets': result.meta['n_assets'],
        'coverage_mean': result.meta['coverage_mean'],
    })
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
