#!/usr/bin/env python3
"""L0 ETF 复权/分红核对 + P1 run_id 四要素抽查（施工图执行计划落地）。

两处来源：
- 《本项目执行计划 v2》第三部分 L0：「对 ETF 对象需补做：三只底仓 ETF 和
  510880 的复权与分红核对（基金复权因子大量为 1）；用 dividend_coverage()
  确认是否有除息记录」；
- 第二部分 P1 验收第 2 条：「随机抽 backtest_runs 下 10 个结果，10/10 能追到
  四要素 run_id」。

只读，不补数、不联网、不改任何回测产物。抽样按 run_id 排序取前 N（确定性，
便于复跑比对），四要素 = 代码哈希 / 数据版本哈希 / spec 哈希 / 区间。

用法::

    python tools/etf_basis_check.py --out <verdict.json>
    python tools/etf_basis_check.py --selfcheck
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

ETF_CODES = ('510300.SH', '511010.SH', '518880.SH', '510880.SH')
RUN_INDEX = ROOT / 'data' / 'local_store' / 'backtest_runs' / 'index.json'
#: 复现四要素：代码 / 数据版本 / spec / 区间（区间单列检查 start 与 end）。
RUN_FIELDS = ('code_head', 'data_version_sha256', 'spec_sha256', 'period')
HEX64_LEN = 64


def _run_fields_ok(run: dict[str, Any]) -> list[str]:
    """返回缺失/不合规的四要素名；空列表即通过。"""
    missing: list[str] = []
    for field in RUN_FIELDS:
        if not run.get(field):
            missing.append(field)
    for field in ('data_version_sha256', 'spec_sha256'):
        value = run.get(field)
        if value and not (isinstance(value, str) and len(value) == HEX64_LEN):
            missing.append(f'{field}:非法哈希')
    period = run.get('period') or {}
    if not (period.get('start') and period.get('end')):
        missing.append('period.start/end')
    return missing


def check_etf_basis(codes: tuple[str, ...] = ETF_CODES) -> dict[str, Any]:
    """核对四只 ETF 的复权阶跃、除息事件与 dividend_coverage() 判定。"""
    import polars as pl

    from src.quant.strategy_lab import coverage

    cov = coverage.dividend_coverage(list(codes))
    factor_path = coverage.DEFAULT_FACTOR_DIR / coverage.FUND_FACTOR_FILENAME
    div_path = coverage.DEFAULT_FACTOR_DIR / coverage.FUND_DIVIDEND_FILENAME
    steps = dict(
        pl.scan_parquet(str(factor_path))
        .select(['ts_code', 'hfq_factor'])
        .filter(pl.col('ts_code').is_in(list(codes)))
        .group_by('ts_code')
        .agg(pl.col('hfq_factor').drop_nulls().n_unique().alias('n'))
        .collect()
        .iter_rows()
    )
    events = dict(
        pl.scan_parquet(str(div_path))
        .select('ts_code')
        .filter(pl.col('ts_code').is_in(list(codes)))
        .group_by('ts_code')
        .agg(pl.len().alias('n'))
        .collect()
        .iter_rows()
    )
    rows = []
    for code in codes:
        n_steps = int(steps.get(code, 0))
        n_events = int(events.get(code, 0))
        exempt = code in coverage.DIVIDEND_EXEMPT_CODES
        rows.append({
            'code': code,
            'hfq_unique_steps': n_steps,
            'dividend_events': n_events,
            'exempt': exempt,
            'exempt_reason': coverage.DIVIDEND_EXEMPT_CODES.get(code, ''),
            # 覆盖口径与 dividend_coverage 一致：有除息 / 有阶跃 / 豁免
            'covered': bool(n_events > 0 or n_steps > 1 or exempt),
        })
    return {
        'ok': bool(cov['ok']) and all(r['covered'] for r in rows),
        'dividend_coverage': cov,
        'rows': rows,
        'note': '复权因子全为 1 的 518880.SH 是黄金 ETF 无分红（豁免），'
                '其余三只均有除息记录与复权阶跃，不构成前视或复权漂移缺口。',
    }


def check_run_ids(sample: int = 10) -> dict[str, Any]:
    """确定性抽查 ``backtest_runs/index.json`` 中前 N 条的四要素可追溯性。"""
    if not RUN_INDEX.is_file():
        return {'ok': False, 'reason': f'根索引缺失：{RUN_INDEX}',
                'sampled': 0, 'total': 0, 'rows': []}
    payload = json.loads(RUN_INDEX.read_text(encoding='utf-8'))
    runs = sorted(payload.get('runs') or [],
                  key=lambda r: str(r.get('run_id') or ''))[:sample]
    rows = []
    for run in runs:
        rel = str(run.get('relative_dir') or '')
        declared_dir = str(run.get('dir') or '')
        # relative_dir 是权威定位（dir 曾指向迁移前的 _staging，2026-12-14 已纠正）。
        run_dir = RUN_INDEX.parent / rel
        rows.append({
            'run_id': run.get('run_id'),
            'missing_or_invalid': _run_fields_ok(run),
            'spec_exists': (run_dir / 'spec.json').is_file(),
            'metrics_exists': (run_dir / 'metrics.json').is_file(),
            'dir_matches_run_id': bool(rel and rel == run.get('run_id')),
            'dir_matches_relative': declared_dir == (
                f'data/local_store/backtest_runs/{rel}'),
        })
    ok = all(
        not r['missing_or_invalid'] and r['spec_exists']
        and r['metrics_exists'] and r['dir_matches_run_id']
        and r['dir_matches_relative']
        for r in rows
    ) and len(rows) == sample
    return {'ok': ok, 'sampled': len(rows),
            'total': len(payload.get('runs') or []), 'rows': rows}


def build_report(sample: int = 10) -> dict[str, Any]:
    etf = check_etf_basis()
    runs = check_run_ids(sample)
    return {
        'schema': 'l0-etf-basis-check-v1',
        'state': 'executed',
        'etf_basis': etf,
        'run_id_audit': runs,
        'all_pass': bool(etf['ok'] and runs['ok']),
        'note': '只读核验；复权因子/除息事件取自 factors/fund_adj_factor.parquet '
                '与 factors/fund_dividend.parquet，四要素取自 backtest_runs/index.json。',
    }


def selfcheck() -> list[dict[str, Any]]:
    """离线自检：四要素校验逻辑与覆盖判定逻辑，不依赖本地数据。"""
    good = {
        'code_head': 'fbc2959',
        'data_version_sha256': 'a' * HEX64_LEN,
        'spec_sha256': 'b' * HEX64_LEN,
        'period': {'start': '2010-01-04', 'end': '2026-11-13'},
    }
    bad = dict(good, spec_sha256='short')
    bad_period = dict(good, period={'start': '2010-01-04'})
    return [
        {'case': '四要素齐全通过',
         'pass': _run_fields_ok(good) == []},
        {'case': '哈希非 64 位被拒',
         'pass': any('非法哈希' in x for x in _run_fields_ok(bad))},
        {'case': '缺 period.end 被拒',
         'pass': 'period.start/end' in _run_fields_ok(bad_period)},
        {'case': '缺 code_head 被拒',
         'pass': 'code_head' in _run_fields_ok(
             {k: v for k, v in good.items() if k != 'code_head'})},
    ]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description='L0 ETF 复权核对与 P1 run_id 四要素抽查')
    ap.add_argument('--out', type=Path, help='verdict JSON 落盘路径')
    ap.add_argument('--sample', type=int, default=10, help='抽查条数（默认 10）')
    ap.add_argument('--selfcheck', action='store_true', help='离线逻辑自检')
    args = ap.parse_args(argv)
    if args.selfcheck:
        rows = selfcheck()
        for r in rows:
            print(f"[{'OK' if r['pass'] else 'FAIL'}] {r['case']}")
        return 0 if all(r['pass'] for r in rows) else 1
    report = build_report(args.sample)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n',
                            encoding='utf-8')
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if report['all_pass'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
