#!/usr/bin/env python
"""TODO-0021：分红税分档后重跑 v3_monthly_cost0 与 lowvol_q1_monthly。

口径修正后的重算，不是新研究：配方、区间、基准、持仓规则全部沿用冻结配置，
只切换 dividend_tax（flat=0 旧口径 vs holding_period 新默认口径）。

产物落在本目录（work/，不入库）：每个 run 一个 JSON。
"""
from __future__ import annotations

import json
import sys
import time
from collections import Counter
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import polars as pl  # noqa: E402

from src.backtest.runner import compute, pipeline  # noqa: E402
from src.backtest.runner import recipe as recipe_mod  # noqa: E402
from src.backtest.runner import spec as spec_mod  # noqa: E402
from src.data.services.panel_inputs import (  # noqa: E402
    load_local_dividends,
    load_st_status,
)
from src.utils.dates import as_date  # noqa: E402

OUT = Path(__file__).resolve().parent

RECIPES = {
    'v3_monthly_cost0': ROOT / 'examples/backtest_recipes/v3_monthly_cost0.recipe.txt',
    'lowvol_q1_monthly': ROOT / 'examples/backtest_recipes/lowvol_q1_monthly.recipe.txt',
}

# 旧口径：统一 0 税（复现历史）；新口径：不写该段即政策默认分档
MODES = {
    'flat0': {'mode': 'flat', 'flat_rate': 0.0},
    'holding': None,
}

DIVIDEND_PARQUET = ROOT / 'data/local_store/factors/stock_dividend.parquet'


def build_spec(recipe_path: Path, mode: str) -> dict:
    spec0 = recipe_mod.parse_recipe_file(recipe_path)
    raw = {k: v for k, v in spec0.items() if k != '_resolved'}
    raw['dividend_tax'] = MODES[mode]
    return spec_mod.validate_spec(raw)


def run_one(spec: dict) -> dict:
    """复刻 pipeline.execute 的装配步骤，但保留 result 里的分红税明细。"""
    resolved = spec['_resolved']
    period = resolved['period']
    data = compute.load_universe(period, resolved['universe'])
    data, violations = compute.drop_contract_violations(data)
    if not data:
        raise RuntimeError('行情为空：契约预筛后没有可用标的')
    _, month_ends, prev_day = compute.build_calendar(data)
    days = compute.rebalance_days(
        month_ends, resolved['rebalance']['frequency'],
        date.fromisoformat(resolved['rebalance']['first_date']))
    if not days:
        raise RuntimeError('调仓日为空')
    quoted = compute.quoted_sets(data, days)
    st_status = load_st_status(None, data, None, period['warmup_start'],
                               period['end'], None, None)
    allowed = None
    if resolved['universe']['mode'] == 'explicit':
        allowed = set(resolved['universe']['codes'])
    ctx = compute.Context(data=data, days=days, quoted=quoted,
                          st_status=st_status or {}, allowed=allowed)
    tradability = None
    trad_cfg = resolved.get('tradability') or {}
    if trad_cfg.get('enabled'):
        from src.risk.tradability import TradabilityConfig, TradabilityFilter
        tradability = TradabilityFilter(
            TradabilityConfig(**trad_cfg),
            store_root=compute.ROOT / 'data' / 'local_store')
    path, skipped = pipeline.build_path(ctx, spec, tradability)
    if not path:
        raise RuntimeError('成分路径为空')
    schedules = pipeline.build_schedules(
        path, prev_day, resolved['portfolio']['cash_buffer'])
    dividends = load_local_dividends(list(data), None, None)
    industry_map = compute.load_industry_map(list(data), period['start'])
    result, _used, engine_seconds = pipeline.run_engine(
        data, schedules, spec, dividends, st_status, industry_map)
    metrics = pipeline.performance_metrics(result, spec, [len(v) for v in path.values()])
    return {
        'metrics': metrics,
        'engine_seconds': engine_seconds,
        'result': result,
        'violations': violations,
        'skipped': dict(skipped),
    }


def dividend_exposure(result: dict, start: str, end: str) -> dict:
    """分红暴露：捕获事件数 / 曾持有标的事件数、股息毛额与分档股数占比。"""
    ca = result.get('corporate_actions') or []
    held_events = [r for r in ca if float(r.get('cash_dividend_gross') or 0.0) > 0]

    tier_shares = Counter()
    tier_gross = Counter()
    for rec in held_events:
        cp = float(rec.get('cash_per_share') or 0.0)
        for tier, shares in (rec.get('dividend_tax_tiers') or {}).items():
            tier_shares[tier] += int(shares)
            tier_gross[tier] += cp * int(shares)

    # 分母：曾持有标的（按成交代码）在区间内的现金分红事件数（有效层）
    codes = sorted({t['ts_code'] for t in (result.get('trades') or []) if t.get('ts_code')})
    denom = 0
    if codes and DIVIDEND_PARQUET.exists():
        df = pl.read_parquet(DIVIDEND_PARQUET)
        cash = pl.col('cash_div_fix').fill_null(pl.col('cash_div'))
        df = df.filter(pl.col('ts_code').is_in(codes))
        df = df.filter(pl.col('no_ex_rights').fill_null(False) == False)  # noqa: E712
        df = df.with_columns(cash.alias('_cash'))
        df = df.filter(pl.col('_cash') > 0)
        if 'ex_date' in df.columns:
            def _iso(v):
                d = as_date(v)
                return d.isoformat() if d is not None else None

            df = df.with_columns(
                pl.col('ex_date').map_elements(_iso, return_dtype=pl.Utf8).alias('_exs'))
            df = df.filter(
                pl.col('_exs').is_not_null()
                & (pl.col('_exs') >= start) & (pl.col('_exs') <= end))
            denom = df.select(['ts_code', '_exs']).unique().height

    return {
        'held_codes': len(codes),
        'captured_cash_events': len(held_events),
        'universe_cash_events': denom,
        'capture_ratio': (len(held_events) / denom) if denom else None,
        'tier_shares': dict(tier_shares),
        'tier_gross': {k: round(v, 2) for k, v in tier_gross.items()},
        'tier_share_pct': (
            {k: round(v / sum(tier_shares.values()), 6)
             for k, v in tier_shares.items()} if tier_shares else {}),
        'dividend_gross_total': round(sum(tier_gross.values()), 2),
    }


def main() -> int:
    only = sys.argv[1] if len(sys.argv) > 1 else None
    for name, recipe in RECIPES.items():
        if only and name != only:
            continue
        for mode in MODES:
            out = OUT / f'{name}__{mode}.json'
            if out.exists():
                print(f'skip existing {out.name}', flush=True)
                continue
            t0 = time.time()
            spec = build_spec(recipe, mode)
            print(f'run {name} {mode} ...', flush=True)
            run = run_one(spec)
            m = run['metrics']
            res = run['result']
            payload = {
                'name': name,
                'mode': mode,
                'dividend_tax': spec['_resolved']['dividend_tax'],
                'metrics': m,
                'dividend_cash_gross_total': round(
                    float(res.get('dividend_cash_gross_total') or 0.0), 2),
                'dividend_cash_net_total': round(
                    float(res.get('dividend_cash_total') or 0.0), 2),
                'dividend_tax_total': round(
                    float(res.get('dividend_tax_total') or 0.0), 2),
                'dividend_exposure': dividend_exposure(res, m['start'], m['end']),
                'engine_seconds': round(run['engine_seconds'], 1),
                'elapsed_seconds': round(time.time() - t0, 1),
            }
            out.write_text(json.dumps(payload, ensure_ascii=False, indent=2),
                           encoding='utf-8')
            print(f'done {out.name} in {payload["elapsed_seconds"]}s '
                  f'final={m["final_equity"]} tax={payload["dividend_tax_total"]}',
                  flush=True)
    return 0


if __name__ == '__main__':
    sys.exit(main())
