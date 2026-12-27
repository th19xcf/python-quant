#!/usr/bin/env python3
"""因子分层与 IC 链命令行入口（只读研究评估，不写 ``data/``）。

输入：因子面板与收益面板，均支持宽表（date × code）或长表（date + code + 数值列），
parquet / csv 皆可。默认把 t 日因子对 t+1 日已实现收益评估，禁止前视。

输出：逐日 IC / RankIC、IC 均值与 ICIR、分位分层组合（默认 5 层，可配 10）的
年化收益 / 超额 / 换手 / 多空净值；``--output-dir`` 落 JSON / CSV / Markdown。

**口径提示**：本链非判决口径；判决口径见 ``src/alpha/evaluation/``，基准
8.4781%/195 期。输出的年化绝对值不得直接当判决值。21 日网格须加
``--period-days 21``，否则会按「每期=1 交易日」放大年化约 21 倍。
``--legacy`` 复现改动前的旧行为（年化按每期 1 交易日、min_obs=3、旧排序域）。

缺数据或缺列时输出 ``{"status": "requires_data", ...}`` 并以退出码 3 结束，
不写任何数值产物。

示例：
    python tools/factor_ic.py --factor factor_panel.parquet \
        --returns ret_panel.parquet --output-dir work/factor_ic
    python tools/factor_ic.py --factor f.csv --factor-col ep \
        --returns r.csv --ret-col ret --quantiles 10
"""

from __future__ import annotations

import argparse
import io
import json
import sys
from collections.abc import Sequence
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.quant.factor_ic import (  # noqa: E402
    CALIBER_NOTE,
    RETURN_MODES,
    FactorICConfig,
    RequiresDataError,
    analyze_factor_ic,
    read_table,
)

EXIT_OK = 0
EXIT_CONFIG = 2
EXIT_REQUIRES_DATA = 3

METRICS_NAME = 'factor_ic_metrics.json'
IC_DAILY_NAME = 'factor_ic_daily.csv'
LAYER_DAILY_NAME = 'factor_layer_daily.csv'
REPORT_NAME = 'factor_ic_report.md'


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description='因子分层与 IC 链：逐日 IC/RankIC、ICIR、分位分层与多空净值')
    parser.add_argument('--factor', required=True,
                        help='因子面板路径（parquet/csv，宽表或长表）')
    parser.add_argument('--returns', required=True,
                        help='收益面板路径（parquet/csv，宽表或长表）')
    parser.add_argument('--factor-col', default=None,
                        help='长表因子数值列名（默认按别名或唯一剩余列推断）')
    parser.add_argument('--ret-col', default=None,
                        help='长表收益数值列名（默认按别名或唯一剩余列推断）')
    parser.add_argument('--quantiles', type=int, default=5,
                        help='分层数，默认 5，可配 10')
    parser.add_argument('--min-obs', type=int, default=5,
                        help='每日参与横截面相关的最少代码数，默认 5')
    parser.add_argument('--min-names-per-layer', type=int, default=2,
                        help='每层最少代码数，默认 2')
    parser.add_argument('--annualization', type=int, default=252,
                        help='年化交易日数，默认 252')
    parser.add_argument('--period-days', type=int, default=1,
                        help='每期实际交易日数：日频 1（默认），21 日网格传 21')
    parser.add_argument('--legacy', action='store_true',
                        help='复现改动前旧行为：min_obs=3、每期=1 交易日年化、旧排序域')
    parser.add_argument('--return-mode', choices=RETURN_MODES, default='next',
                        help='next=用下一交易日收益（默认）；given=收益面板已给前瞻收益')
    parser.add_argument('--output-dir', default=None,
                        help='输出目录；给出时落 JSON / 两个 CSV / Markdown')
    return parser


def _write_outputs(result, output_dir: Path) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    (output_dir / METRICS_NAME).write_text(
        json.dumps(result.to_dict(), ensure_ascii=False, indent=2) + '\n',
        encoding='utf-8')
    result.ic_daily.to_csv(output_dir / IC_DAILY_NAME)
    result.layer_daily.to_csv(output_dir / LAYER_DAILY_NAME)
    (output_dir / REPORT_NAME).write_text(
        result.to_markdown(), encoding='utf-8')


def _force_utf8_stdio() -> None:
    """把 stdout/stderr 固定为 UTF-8。

    Windows 下子进程写管道默认按 cp936 编码，父进程按 UTF-8 解码即抛
    ``UnicodeDecodeError``（``completed.stdout`` 变 None，随后 ``json.loads`` 崩）。
    优先用 ``reconfigure``，没有时用 ``io.TextIOWrapper`` 重新包装 ``buffer``。
    """
    for name in ('stdout', 'stderr'):
        stream = getattr(sys, name, None)
        if stream is None:
            continue
        encoding = (getattr(stream, 'encoding', '') or '').lower().replace('-', '')
        if encoding == 'utf8':
            continue
        reconfigure = getattr(stream, 'reconfigure', None)
        if callable(reconfigure):
            reconfigure(encoding='utf-8')
            continue
        buffer = getattr(stream, 'buffer', None)
        if buffer is not None:
            setattr(sys, name, io.TextIOWrapper(
                buffer, encoding='utf-8', line_buffering=True))


def main(argv: Sequence[str] | None = None) -> int:
    _force_utf8_stdio()
    args = build_parser().parse_args(argv)
    config = FactorICConfig(
        quantiles=args.quantiles,
        min_obs=args.min_obs,
        min_names_per_layer=args.min_names_per_layer,
        annualization=args.annualization,
        return_mode=args.return_mode,
        period_days=args.period_days,
        legacy=args.legacy,
    )
    try:
        config.validate()
        factor_panel: pd.DataFrame = read_table(args.factor)
        return_panel: pd.DataFrame = read_table(args.returns)
        result = analyze_factor_ic(
            factor_panel, return_panel, config=config,
            factor_col=args.factor_col, ret_col=args.ret_col)
    except RequiresDataError as exc:
        print(json.dumps(
            {'status': 'requires_data', 'reason': str(exc)},
            ensure_ascii=False))
        return EXIT_REQUIRES_DATA
    except (ValueError, KeyError) as exc:
        print(f'[factor_ic] 参数或输入不合法：{exc}', file=sys.stderr)
        return EXIT_CONFIG

    payload = result.to_dict()
    print(json.dumps(payload, ensure_ascii=False))
    print(f'[factor_ic] {CALIBER_NOTE}', file=sys.stderr)
    if args.output_dir:
        _write_outputs(result, Path(args.output_dir))
    return EXIT_OK


if __name__ == '__main__':
    raise SystemExit(main())
