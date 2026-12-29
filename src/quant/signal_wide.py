#!/usr/bin/env python3

r"""技术信号历史宽表 builder（清单 T8）。

产物（``--apply`` 后）
=====================
- ``data/local_store/signals/technical_wide/<year>.parquet``：一行 = (date, ts_code)
- ``data/local_store/signals/technical_wide/manifest.json``：rows / bytes / sha256 /
  columns / coverage，顶层 ``role=auxiliary``（辅助派生表，不参与基础表合计）

口径来源（只复用，不重写）
==========================
- 因子值：``src/quant/factor_lib/factors/technical.py`` 已登记的全部 11 个因子，
  直接调用登记簿 builder，不改公式、不改参数。
- 信号规则：``src/backtest/strategies/multi_resonance_timing_v3.py``
  ``MultiResonanceTimingV3Strategy.build_signal_frame`` 的 ``trigger_type``，
  五行动作原样映射为 5 个布尔列，不改阈值、不改确认窗口、不改优先级。

口径要点
========
1. 每只标的按自身全部历史 bar 计算指标，再按窗口裁剪输出行——保证窗口首日
   的 RSI / MACD / MA20 / 近 60 日高低点都已暖机，不会出现窗口内「人为缺暖机」。
2. 信号为规则原值（T 日收盘可知），不做 T+1 位移；本表不接入回测与择时 overlay。
3. 输入只读 ``data/local_store``，产物只写 ``signals/technical_wide/``。

用法::

    python -m src.data.signal_wide --start 2025-01-01 --apply
    python -m src.data.signal_wide --start 2025-01-01 --end 2026-12-31 \\
        --verify-samples 20
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date, datetime
from pathlib import Path
from typing import Any, Callable, cast

import polars as pl
from loguru import logger

from src.data.local_store.paths import quote_symbol_paths, quote_symbols
from src.data.local_store.store import market_of

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_STORE = ROOT / 'data' / 'local_store'
DATASET_DIR = Path('signals') / 'technical_wide'
METHOD_VERSION = 'technical_signal_wide_v1'

#: 与 technical.py 登记名一一对应；顺序即输出列序
TECH_FACTORS: tuple[str, ...] = (
    'tech_macd_hist',
    'tech_rsi_14',
    'tech_atr_14_pct',
    'tech_kdj_k',
    'tech_kdj_j',
    'tech_ema_bias_20',
    'tech_boll_pos_20',
    'tech_volume_ratio_5',
    'tech_mom_20',
    'tech_ma_gap_5_20',
    'tech_up_streak',
)

#: v3 的 ``trigger_type`` 中文名 -> 宽表布尔列名
SIGNAL_COLUMNS: dict[str, str] = {
    '买入共振': 'sig_buy_resonance',
    '卖出共振': 'sig_sell_resonance',
    '震荡低吸': 'sig_osc_low_buy',
    '震荡高抛': 'sig_osc_high_sell',
    '趋势持股': 'sig_trend_hold',
}

OUTPUT_COLUMNS: tuple[str, ...] = (
    'date', 'ts_code', 'trigger_type', *TECH_FACTORS, *SIGNAL_COLUMNS.values(),
)

_PRICE_COLUMNS = ['date', 'high', 'low', 'close', 'volume']


# ----------------------------------------------------------------------
# 单标的
# ----------------------------------------------------------------------
def compute_symbol(frame: pl.DataFrame, code: str) -> pl.DataFrame:
    """单只标的全历史 → 宽表行（指标在全部历史上算，调用方再按窗口裁剪）。"""
    from src.backtest.strategies.multi_resonance_timing_v3 import (  # noqa: PLC0415
        MultiResonanceTimingV3Strategy,
    )
    from src.quant.factor_lib import factors  # noqa: F401, PLC0415 —— 导入即登记
    from src.quant.factor_lib.registry import get_spec  # noqa: PLC0415

    panel = frame.sort('date').with_columns(
        pl.lit(code, dtype=pl.Utf8).alias('ts_code'))
    frame = MultiResonanceTimingV3Strategy().build_signal_frame(panel)

    exprs: list[Any] = []
    for name in TECH_FACTORS:
        built = cast('Callable[[pl.DataFrame], Any]', get_spec(name).builder)(frame)
        exprs.append(built.alias(name) if isinstance(built, pl.Series) else built.alias(name))
    frame = frame.with_columns(exprs).with_columns(
        [pl.col(name).cast(pl.Float64) for name in TECH_FACTORS])

    for trigger, column in SIGNAL_COLUMNS.items():
        frame = frame.with_columns(
            (pl.col('trigger_type') == trigger).fill_null(False).alias(column))
    return frame.select(OUTPUT_COLUMNS).sort(['date', 'ts_code'])


# ----------------------------------------------------------------------
# 构建
# ----------------------------------------------------------------------
def _parse_date(text: str | None) -> date | None:
    return None if text is None else date.fromisoformat(text)


def _superseded_codes(store: Path) -> set[str]:
    try:
        from src.data.quality.code_migration import load_entity_index  # noqa: PLC0415
        return set(load_entity_index(store).superseded)
    except Exception as exc:  # noqa: BLE001 - 辅助表不因旧码索引缺失而中断
        logger.warning('[signal_wide] 旧码索引不可用，跳过旧码剔除：{}', exc)
        return set()


def build(
    store: Path,
    *,
    start: date | None = None,
    end: date | None = None,
    limit_codes: int | None = None,
) -> tuple[dict[int, pl.DataFrame], dict[str, Any]]:
    """全市场逐标的计算 → 按年分桶。返回 (parts, stats)。"""
    codes = quote_symbols(store, 'stock', min_symbols=1,
                          context='signal_wide 个股行情')
    if limit_codes:
        codes = codes[:limit_codes]
    drop = _superseded_codes(store)

    buckets: dict[int, list[pl.DataFrame]] = {}
    stats: dict[str, Any] = {
        'quote_files': 0, 'codes': 0, 'excluded_superseded': 0,
        'failed': [],
    }
    for index, code in enumerate(codes, 1):
        if code in drop:
            stats['excluded_superseded'] += 1
            continue
        try:
            paths = [path for path in quote_symbol_paths(
                store, 'stock', market_of(code), code) if path.is_file()]
            if len(paths) == 1:
                # 旧单文件布局：与改造前逐值一致，不额外去重排序
                raw = pl.read_parquet(paths[0], columns=_PRICE_COLUMNS)
            else:
                # 分片布局 history + current：同一只标的按 date 去重取源端最新值
                raw = (pl.concat([pl.read_parquet(path, columns=_PRICE_COLUMNS)
                                  for path in paths])
                       .unique(subset=['date'], keep='last').sort('date'))
        except Exception as exc:  # noqa: BLE001 - 单只坏文件不中断全量
            stats['failed'].append({'ts_code': code,
                                    'reason': f'{type(exc).__name__}: {exc}'})
            continue
        stats['quote_files'] += len(paths)
        if raw.height == 0:
            continue
        out = compute_symbol(raw, code)
        if start is not None:
            out = out.filter(pl.col('date') >= start)
        if end is not None:
            out = out.filter(pl.col('date') <= end)
        if out.height == 0:
            continue
        stats['codes'] += 1
        out = out.with_columns(pl.col('date').dt.year().alias('_year'))
        for year in out['_year'].unique().sort().to_list():
            buckets.setdefault(int(year), []).append(
                out.filter(pl.col('_year') == year).drop('_year'))
        if index % 500 == 0:
            logger.info('[signal_wide] 已处理 {}/{} 只', index, len(codes))

    parts = {
        year: pl.concat(frames, how='vertical_relaxed').sort(['date', 'ts_code'])
        for year, frames in sorted(buckets.items())
    }
    return parts, stats


# ----------------------------------------------------------------------
# 落盘与 sidecar manifest
# ----------------------------------------------------------------------
def write_partitions(parts: dict[int, pl.DataFrame], dataset_dir: Path) -> list[Path]:
    from src.data.atomic_write import write_parquet_atomic  # noqa: PLC0415

    dataset_dir.mkdir(parents=True, exist_ok=True)
    written: list[Path] = []
    for year, frame in sorted(parts.items()):
        target = dataset_dir / f'{year}.parquet'
        write_parquet_atomic(frame.select(OUTPUT_COLUMNS), target)
        written.append(target)
        logger.info('[signal_wide] {} → {} 行', target.name, frame.height)
    return written


def write_manifest(
    dataset_dir: Path,
    *,
    window: dict[str, str | None],
    stats: dict[str, Any],
) -> Path:
    """按目录实际内容整份重写 manifest（含旧分区，只增不删）。"""
    from src.data.atomic_write import write_text_atomic  # noqa: PLC0415
    from src.utils.hashing import sha256_file  # noqa: PLC0415

    files = sorted(dataset_dir.glob('*.parquet'))
    entries: list[dict[str, Any]] = []
    codes: set[str] = set()
    dates: set[date] = set()
    total_rows = 0
    total_bytes = 0
    for path in files:
        rows = int(pl.scan_parquet(str(path)).select(pl.len()).collect().item())
        stat = pl.scan_parquet(str(path)).select(
            pl.col('date').min().alias('start'), pl.col('date').max().alias('end')
        ).collect().row(0, named=True)
        dates.update(pl.read_parquet(path, columns=['date'])['date'].unique().to_list())
        codes.update(pl.read_parquet(path, columns=['ts_code'])['ts_code'].unique().to_list())
        size = path.stat().st_size
        entries.append({
            'path': path.name, 'rows': rows,
            'start': str(stat['start'])[:10], 'end': str(stat['end'])[:10],
            'bytes': size, 'sha256': sha256_file(path),
        })
        total_rows += rows
        total_bytes += size

    coverage_ratio = (len(codes) / stats['quote_files']) if stats['quote_files'] else None
    payload = {
        'dataset': 'technical_signal_wide',
        'role': 'auxiliary',
        'semantics': '技术信号历史宽表：date×ts_code×signal，供风格分组×信号命中率分析',
        'produced_by': 'src/data/signal_wide.py',
        'method_version': METHOD_VERSION,
        'generated_at': datetime.now().isoformat(timespec='seconds'),
        'window': window,
        'rows': total_rows,
        'bytes': total_bytes,
        'columns': list(OUTPUT_COLUMNS),
        'coverage': {
            'codes': len(codes),
            'quote_files': stats['quote_files'],
            'coverage_ratio': round(coverage_ratio, 6) if coverage_ratio is not None else None,
            'date_min': min(dates).isoformat() if dates else None,
            'date_max': max(dates).isoformat() if dates else None,
            'trading_days': len(dates),
            'excluded_superseded': stats['excluded_superseded'],
            'failed_files': stats['failed'],
        },
        'signal_rules_source':
            'src/backtest/strategies/multi_resonance_timing_v3.py'
            '::MultiResonanceTimingV3Strategy.build_signal_frame（trigger_type 原值映射）',
        'factor_source': 'src/quant/factor_lib/factors/technical.py（11 个已登记因子）',
        'signal_columns': dict(SIGNAL_COLUMNS),
        'factor_columns': list(TECH_FACTORS),
        'files': entries,
        'rebuild': 'python -m src.data.signal_wide --start <start> --apply',
        'notes': [
            '信号为 T 日收盘可知值，未做 T+1 位移；本表不接入回测与择时 overlay',
            '指标在标的全部历史上计算后再按窗口裁剪，窗口首日无暖机缺口',
            'manifest 覆盖目录内全部 *.parquet（含历史窗口分区），只增不删',
        ],
    }
    target = dataset_dir / 'manifest.json'
    write_text_atomic(json.dumps(payload, ensure_ascii=False, indent=2) + '\n', target)
    return target


def apply(
    store: Path,
    parts: dict[int, pl.DataFrame],
    stats: dict[str, Any],
    *,
    window: dict[str, str | None],
) -> Path:
    dataset_dir = store / DATASET_DIR
    write_partitions(parts, dataset_dir)
    return write_manifest(dataset_dir, window=window, stats=stats)


# ----------------------------------------------------------------------
# 逐值对拍
# ----------------------------------------------------------------------
def verify_samples(
    store: Path, *, samples: int = 20, tolerance: float = 1e-9,
) -> dict[str, Any]:
    """从宽表抽 (date, ts_code)，与因子/规则层独立重算逐值对拍。"""
    from src.backtest.strategies.multi_resonance_timing_v3 import (  # noqa: PLC0415
        MultiResonanceTimingV3Strategy,
    )
    from src.tech_analysis.indicators import formulas as f  # noqa: PLC0415

    dataset_dir = store / DATASET_DIR
    files = sorted(dataset_dir.glob('*.parquet'))
    if not files:
        raise SystemExit(f'[signal_wide] 无宽表分区：{dataset_dir}')
    wide = pl.concat([pl.read_parquet(path) for path in files], how='vertical_relaxed')
    hit = wide.filter(pl.col('trigger_type') != '无')
    picked = (hit if hit.height >= samples else wide)
    step = max(picked.height // samples, 1)
    probe = picked.gather_every(step)[:samples]

    rows: list[dict[str, Any]] = []
    for item in probe.iter_rows(named=True):
        code = item['ts_code']
        # 单标的读路径按布局取值：旧布局单文件；分片布局 history + current，
        # 两段都读再按 date 去重（抽样日可能落在任一段）
        paths = [path for path in quote_symbol_paths(
            store, 'stock', market_of(code), code) if path.is_file()]
        if not paths:
            raise SystemExit(f'[signal_wide] 样本标的行情缺失：{code}')
        raw = (pl.read_parquet(paths[0], columns=_PRICE_COLUMNS)
               if len(paths) == 1
               else pl.concat([pl.read_parquet(path, columns=_PRICE_COLUMNS)
                               for path in paths])
               .unique(subset=['date'], keep='last')).sort('date')
        direct = raw.with_columns([
            f.rsi_expr('close', 14).alias('tech_rsi_14'),
            (f.macd_exprs('close', 12, 26, 9)['hist'] / pl.col('close'))
            .alias('tech_macd_hist'),
        ]).filter(pl.col('date') == item['date']).row(0, named=True)
        replay = (MultiResonanceTimingV3Strategy().build_signal_frame(raw)
                  .filter(pl.col('date') == item['date']).row(0, named=True))
        rows.append({
            'date': str(item['date'])[:10], 'ts_code': code,
            'trigger_match': replay['trigger_type'] == item['trigger_type'],
            'rsi_diff': abs(direct['tech_rsi_14'] - item['tech_rsi_14']),
            'macd_hist_diff': abs(direct['tech_macd_hist'] - item['tech_macd_hist']),
            'flags_match': all(
                bool(item[col]) == (item['trigger_type'] == trigger)
                for trigger, col in SIGNAL_COLUMNS.items()),
        })
    return {
        'samples': len(rows),
        'tolerance': tolerance,
        'trigger_mismatch': sum(not r['trigger_match'] for r in rows),
        'flags_mismatch': sum(not r['flags_match'] for r in rows),
        'rsi_max_diff': max(r['rsi_diff'] for r in rows),
        'macd_hist_max_diff': max(r['macd_hist_diff'] for r in rows),
        'pass': all(r['trigger_match'] and r['flags_match']
                    and r['rsi_diff'] <= tolerance and r['macd_hist_diff'] <= tolerance
                    for r in rows),
    }


# ----------------------------------------------------------------------
# CLI
# ----------------------------------------------------------------------
def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='构建技术信号历史宽表（清单 T8）')
    parser.add_argument('--store-root', default=str(DEFAULT_STORE))
    parser.add_argument('--start', default=None, help='输出窗口起始日 YYYY-MM-DD')
    parser.add_argument('--end', default=None, help='输出窗口结束日 YYYY-MM-DD')
    parser.add_argument('--limit-codes', type=int, default=None, help='只跑前 N 只（冒烟）')
    parser.add_argument('--apply', action='store_true', help='写正式路径与 manifest')
    parser.add_argument('--verify-samples', type=int, default=0,
                        help='落盘后抽 N 个日期×标的与因子层逐值对拍')
    args = parser.parse_args(argv)

    store = Path(args.store_root)
    start, end = _parse_date(args.start), _parse_date(args.end)
    parts, stats = build(store, start=start, end=end, limit_codes=args.limit_codes)
    window = {'start': args.start, 'end': args.end}
    if args.apply:
        target = apply(store, parts, stats, window=window)
        logger.info('[signal_wide] manifest -> {}', target)
    result: dict[str, Any] = {
        'parts': {year: frame.height for year, frame in parts.items()},
        'codes': stats['codes'],
        'quote_files': stats['quote_files'],
        'window': window,
    }
    if args.verify_samples:
        result['verify'] = verify_samples(store, samples=args.verify_samples)
    print(json.dumps(result, ensure_ascii=False))  # noqa: T201 —— 只回标量
    return 0


if __name__ == '__main__':
    sys.exit(main())
