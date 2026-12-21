#!/usr/bin/env python3

"""绩效报告生成器（报告层）：净值 + 交易记录 → HTML / Markdown。

只读消费侧：不跑回测、不写 ``data/``、不改撮合与阈值口径。输入支持三种来源：

1. ``--result``：回测结果 JSON，净值按 ``equity_curve`` → ``nav`` → ``equity``
   顺序取第一个非空列表，交易取 ``trades``；
2. ``--equity``：净值 CSV（列 ``date,equity``，覆盖 JSON 里的净值）；
3. ``--trades``：交易 CSV（列 ``date,signal,price,shares[,cost,stock_code,adv]``）；
4. ``--benchmark``：基准净值 CSV（IR/TE）；缺失时不填 0，标 ``requires_data``；
5. ``--pbo``：本地 PBO 结果 JSON（默认 ``reports/pbo/pbo_result.json``），
   缺失时标 ``not_executed`` 并给生成命令，不自行重算；
6. ``--pbo-matrix``：多试验收益矩阵（宽表/长表 CSV 或 JSON），给出时现场算
   CSCV 法 PBO 与 DSR，优先级高于 ``--pbo`` 结果文件；算不出同样标
   ``not_executed`` + 原因。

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
    build_execution_quality,
    build_performance_report,
    load_benchmark_csv,
    load_pbo_payload,
    load_result_payload,
    render_execution_quality_markdown,
    render_html,
    render_markdown,
    write_execution_detail_csv,
)
from src.backtest.reporting.extended_metrics import DEFAULT_PBO_PATH  # noqa: E402
from src.backtest.reporting.report import run_metrics_from_meta  # noqa: E402
from src.backtest.reporting.robustness import (  # noqa: E402
    DEFAULT_N_BLOCKS,
    load_returns_matrix,
)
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
                        help='交易 CSV（列 date,signal,price,shares[,cost,stock_code,adv]）')
    parser.add_argument('--benchmark', type=Path,
                        help='基准净值 CSV（列 date 与 equity/nav/close 之一），'
                             '用于 IR/TE；缺失时这两项标 requires_data')
    parser.add_argument('--pbo', type=Path,
                        help='本地 PBO 计算结果 JSON（默认取 '
                             f'{DEFAULT_PBO_PATH}）；缺失时标 not_executed 并给生成命令')
    parser.add_argument('--pbo-matrix', type=Path,
                        help='多试验收益矩阵（宽表/长表 CSV 或 JSON，行=期间、列=试验），'
                             '给出时现场算 CSCV PBO 与 DSR')
    parser.add_argument('--pbo-n-blocks', type=int, default=DEFAULT_N_BLOCKS,
                        help=f'CSCV 块数（偶数，默认 {DEFAULT_N_BLOCKS}；短样本自动降块）')
    parser.add_argument('--pbo-n-trials', type=int, default=None,
                        help='DSR 的试验数 N（默认取矩阵列数；单列时必须显式给出）')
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
    parser.add_argument('--exec-quality-md', type=Path,
                        help='成交质量看板 Markdown 落点（成交率/参与率/滑点/分桶，'
                             '需 --trades 或 --result 内 trades）')
    parser.add_argument('--exec-quality-csv', type=Path,
                        help='成交质量逐笔明细 CSV 落点（缺列写空，不填 0）')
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
        benchmark = report.metrics.get('benchmark') or {}
        pbo = report.metrics.get('pbo') or {}
        parts.extend([
            f"ir={_fmt_optional(benchmark.get('ir'))}",
            f"te={_fmt_optional(benchmark.get('te'))}",
            f"pbo={pbo.get('status', 'not_executed')}",
        ])
        if pbo.get('dsr') is not None:
            parts.append(f"dsr={pbo['dsr']:.4f}")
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

    benchmark_series = None
    benchmark_source = None
    pbo_matrix = None
    pbo_matrix_source = None
    try:
        if args.benchmark is not None:
            benchmark_series = load_benchmark_csv(args.benchmark).series
            benchmark_source = str(args.benchmark)
            sources.append(str(args.benchmark))
        pbo_path = args.pbo or (REPO_ROOT / DEFAULT_PBO_PATH)
        pbo_payload = None
        if Path(pbo_path).is_file():
            pbo_payload = load_pbo_payload(pbo_path)
            sources.append(str(pbo_path))
        if args.pbo_matrix is not None:
            loaded = load_returns_matrix(args.pbo_matrix)
            pbo_matrix = loaded.frame
            pbo_matrix_source = loaded.source
            sources.append(loaded.source)
    except (OSError, ValueError, TypeError) as exc:
        print(f'错误：读取基准/PBO 输入失败 —— {exc}', file=sys.stderr)
        return EXIT_INPUT_ERROR

    title = args.title or meta.get('title') or meta.get('strategy_name') or '回测绩效报告'
    try:
        report = build_performance_report(
            equity_records, trades=trades_records, title=title,
            benchmark=benchmark_series, benchmark_source=benchmark_source,
            pbo=pbo_payload,
            pbo_source=str(pbo_path) if pbo_payload is not None else None,
            pbo_matrix=pbo_matrix,
            pbo_matrix_source=pbo_matrix_source,
            pbo_n_blocks=args.pbo_n_blocks,
            pbo_n_trials=args.pbo_n_trials,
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
    line = _describe(report)
    if args.exec_quality_md is not None or args.exec_quality_csv is not None:
        if trades_records is None:
            print('错误：成交质量看板需要交易记录（--trades 或 --result 内 trades）',
                  file=sys.stderr)
            return EXIT_INPUT_ERROR
        try:
            board = build_execution_quality(trades_records)
        except (TypeError, ValueError) as exc:
            print(f'错误：成交质量看板计算失败 —— {exc}', file=sys.stderr)
            return EXIT_INPUT_ERROR
        if args.exec_quality_csv is not None:
            write_execution_detail_csv(args.exec_quality_csv, board)
        if args.exec_quality_md is not None:
            write_text_atomic(render_execution_quality_markdown(board),
                              args.exec_quality_md)
        line += (f" exec_quality={board['status']}"
                 f" missing={','.join(board['missing']) or 'none'}")
    print(f'{line} html={html_path} md={md_path}')
    return EXIT_REQUIRES_DATA if report.requires_data else EXIT_OK


if __name__ == '__main__':
    raise SystemExit(main())
