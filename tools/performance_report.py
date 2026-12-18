#!/usr/bin/env python3

"""绩效报告生成器（报告层）：净值 + 交易记录 → HTML / Markdown。

只读消费侧：不跑回测、不写 ``data/``、不改撮合与阈值口径。输入支持三种来源：

1. ``--result``：回测结果 JSON，净值按 ``equity_curve`` → ``nav`` → ``equity``
   顺序取第一个非空列表，交易取 ``trades``；
2. ``--equity``：净值 CSV（列 ``date,equity``，覆盖 JSON 里的净值）；
3. ``--trades``：交易 CSV（列 ``date,signal,price,shares[,cost,stock_code]``）。

无可用净值时输出 ``status=requires_data`` 并退出码 3，报告只含提示与数据质量，
不补造任何指标数值。

用法::

    python tools/performance_report.py --result reports/run.json
    python tools/performance_report.py --equity reports/nav.csv \\
        --trades reports/trades.csv --out-html reports/perf.html \\
        --out-md reports/perf.md --title "策略绩效报告"

退出码：0 = 完整报告；1 = 输入/参数错误；3 = requires_data。
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Any

import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.backtest.reporting import (  # noqa: E402
    build_performance_report,
    load_result_payload,
    render_html,
    render_markdown,
)
from src.backtest.reporting.report import run_metrics_from_meta  # noqa: E402
from src.data.atomic_write import write_text_atomic  # noqa: E402

EXIT_OK = 0
EXIT_INPUT_ERROR = 1
EXIT_REQUIRES_DATA = 3


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description='从净值曲线与交易记录生成绩效报告（HTML + Markdown）')
    parser.add_argument('--result', type=Path,
                        help='回测结果 JSON（含 equity_curve/nav 与 trades）')
    parser.add_argument('--equity', type=Path,
                        help='净值 CSV（列 date,equity），覆盖 JSON 内净值')
    parser.add_argument('--trades', type=Path,
                        help='交易 CSV（列 date,signal,price,shares[,cost,stock_code]）')
    parser.add_argument('--out-html', type=Path, help='HTML 输出路径')
    parser.add_argument('--out-md', type=Path, help='Markdown 输出路径')
    parser.add_argument('--title', default='回测绩效报告', help='报告标题')
    parser.add_argument('--frequency', default='daily',
                        choices=['daily', 'weekly', 'monthly'],
                        help='净值频率（决定风险指标年化因子）')
    parser.add_argument('--risk-free', type=float, default=0.0,
                        help='年化无风险利率（小数，默认 0）')
    parser.add_argument('--rolling-window', type=int, default=252,
                        help='滚动回撤窗口（按期数计，默认 252）')
    parser.add_argument('--top-drawdowns', type=int, default=5,
                        help='展示的最差回撤区间条数（默认 5）')
    parser.add_argument('--plotly', default='inline', choices=['inline', 'cdn'],
                        help='HTML 内 plotly.js 引入方式：inline 离线可用，cdn 文件更小')
    return parser


def _load_inputs(args: argparse.Namespace
                 ) -> tuple[Any, Any, dict[str, Any], list[str]]:
    """读取三类输入，返回 ``(净值记录, 交易记录, 元信息, 数据来源说明)``。"""
    equity_records: Any = None
    trades_records: Any = None
    meta: dict[str, Any] = {}
    sources: list[str] = []
    if args.result is not None:
        equity_records, trades_records, meta = load_result_payload(args.result)
        sources.append(str(args.result))
    if args.equity is not None:
        equity_records = pd.read_csv(args.equity)
        sources.append(str(args.equity))
    if args.trades is not None:
        trades_records = pd.read_csv(args.trades)
        sources.append(str(args.trades))
    return equity_records, trades_records, meta, sources


def _default_output(input_path: Path | None, suffix: str) -> Path | None:
    """未显式指定输出时，落在输入文件同目录（``<stem>_performance.<ext>``）。"""
    if input_path is None:
        return None
    return input_path.with_name(f'{input_path.stem}_performance.{suffix}')


def _describe(report: Any) -> str:
    """一行机器可读摘要：状态 + 关键标量 + 输出路径。"""
    parts = [f'status={report.status}']
    if report.missing:
        parts.append(f"missing={','.join(report.missing)}")
    summary = report.metrics.get('summary') if report.metrics else None
    if summary:
        parts.extend([
            f"start={summary['start']}",
            f"end={summary['end']}",
            f"annual={summary['annual_return']:.4f}",
            f"max_drawdown={summary['max_drawdown']:.4f}",
            f"sharpe={_fmt_optional(summary['sharpe'])}",
        ])
    return ' '.join(parts)


def _fmt_optional(value: float | None) -> str:
    return 'nan' if value is None else f'{value:.4f}'


def main(argv: list[str] | None = None) -> int:
    """命令行入口：读取输入、生成报告、写文件并打印一行摘要。"""
    args = _build_parser().parse_args(argv)
    if args.result is None and args.equity is None:
        print('错误：必须提供 --result 或 --equity 之一', file=sys.stderr)
        return EXIT_INPUT_ERROR

    try:
        equity_records, trades_records, meta, sources = _load_inputs(args)
    except (OSError, ValueError, TypeError) as exc:
        print(f'错误：读取输入失败 —— {exc}', file=sys.stderr)
        return EXIT_INPUT_ERROR

    title = args.title or meta.get('title') or meta.get('strategy_name') or '回测绩效报告'
    try:
        report = build_performance_report(
            equity_records, trades=trades_records, title=title,
            frequency=args.frequency, risk_free_rate=args.risk_free,
            rolling_window=args.rolling_window,
            top_drawdowns=args.top_drawdowns,
            source='; '.join(sources),
            run_metrics=run_metrics_from_meta(meta))
    except (ValueError, TypeError) as exc:
        print(f'错误：输入无法归一化 —— {exc}', file=sys.stderr)
        return EXIT_INPUT_ERROR

    base = args.result or args.equity
    html_path = args.out_html or _default_output(base, 'html')
    md_path = args.out_md or _default_output(base, 'md')
    if html_path is None or md_path is None:
        print('错误：无法推断输出路径，请显式给出 --out-html / --out-md',
              file=sys.stderr)
        return EXIT_INPUT_ERROR

    write_text_atomic(render_html(report, plotly_mode=args.plotly), html_path)
    write_text_atomic(render_markdown(report), md_path)
    print(f'{_describe(report)} html={html_path} md={md_path}')
    return EXIT_REQUIRES_DATA if report.requires_data else EXIT_OK


if __name__ == '__main__':
    raise SystemExit(main())
