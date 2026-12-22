"""factor_panel `b_ocf_ttm` 量纲修正（TODO-0077，2026-12-22 批准执行）。

口径：`total_mv` 与 `operating_cf` 均以「元」计（实证：000001.SZ 2026-12-01
total_mv=2.3598e11 元、2025 年报 operating_cf=3.15858e11 元），
`b_ocf_ttm = operating_cf_ttm / total_mv` 为无量纲比率，与
`src/alpha/factors/research_candidates.py::v_cfp` 同定义。原公式多除 1e4，
整列小 1e4（旧中位 2.57e-6）。

只改 `b_ocf_ttm` 一列：
- 非空行 → 按当前三表重算值（与旧值恒差 1e4，逐值对拍相对误差 <=1e-9）；
- 原为空的行 → 保持为空（2026-12-16 的窗口屏蔽与缺失口径不改）；
- 重算为空但旧值非空的少量行 → 回退 `旧值 × 1e4` 并单独计数（不丢值）。

行集合与其余 11 列不动。落盘走 `write_dataset` + `_write_manifest`，
写前整表备份到 `factors/_backup/factor_panel_<ts>/`，失败整体回滚。

用法::

    .venv\\Scripts\\python.exe tools/_oneshot/rescale_factor_panel_bocf_20261222.py --apply \\
        --allow-standalone --standalone-reason "b_ocf_ttm 量纲修正 元/元"
"""
from __future__ import annotations

import json
import os
import shutil
import sys
import time
from datetime import datetime
from pathlib import Path

import polars as pl
from loguru import logger

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.utils.hashing import sha256_file  # noqa: E402
from tools.factor_panel import (  # noqa: E402
    DATA_ROOT,
    _paths,
    _write_manifest,
    build_panel,
)

COL = 'b_ocf_ttm'
OTHER_COLS = ['ep', 'bp', 'dy', 'roe_ttm', 'accruals', 'gross_margin',
              'equity_basis', 'industry_l1', 'ep_ind_pct']
WORK = ROOT / 'work'
OUT_JSON = WORK / 'factor_panel量纲修正_2026-12-22.json'


def _dist(series: pl.Series) -> dict:
    s = series.drop_nulls()
    qs = [0.01, 0.05, 0.25, 0.5, 0.75, 0.95, 0.99]
    return {'non_null': s.len(),
            'min': float(s.min()), 'p01': float(s.quantile(qs[0])),
            'p05': float(s.quantile(qs[1])), 'p25': float(s.quantile(qs[2])),
            'median': float(s.quantile(qs[3])), 'p75': float(s.quantile(qs[4])),
            'p95': float(s.quantile(qs[5])), 'p99': float(s.quantile(qs[6])),
            'max': float(s.max())}


def main() -> int:
    apply = '--apply' in sys.argv
    t0 = time.time()
    out_path = _paths(DATA_ROOT)['out']
    manifest_path = out_path.with_suffix('.manifest.json')

    # ---- 0. 整表备份 ----
    ts = datetime.now().strftime('%Y%m%d_%H%M%S')
    bdir = out_path.parent / '_backup' / f'factor_panel_{ts}'
    bdir.mkdir(parents=True, exist_ok=False)
    shutil.copy2(out_path, bdir / out_path.name)
    shutil.copy2(manifest_path, bdir / manifest_path.name)
    backup_sha = sha256_file(bdir / out_path.name)
    rows_before = int(pl.scan_parquet(out_path).select(pl.len()).collect().item())
    backup = pl.read_parquet(out_path)
    backup_info = {
        'dir': str(bdir), 'rows': rows_before, 'sha256': backup_sha,
        'bytes': (bdir / out_path.name).stat().st_size,
        'rollback': f'copy2 {bdir / out_path.name} -> {out_path}; '
                    f'copy2 {bdir / manifest_path.name} -> {manifest_path}',
    }
    (bdir / 'backup.json').write_text(
        json.dumps(backup_info, ensure_ascii=False, indent=1), encoding='utf-8')
    logger.info('[backup] {} rows={} sha256={}', bdir.name, rows_before,
                backup_sha[:16])

    dist_before = _dist(backup[COL])

    # ---- 1. 按新口径重算该列 ----
    rec = build_panel(None, root=DATA_ROOT).select(['ts_code', 'signal_date', COL])
    logger.info('[recompute] rows={} symbols={} dates={}', rec.height,
                rec['ts_code'].n_unique(), rec['signal_date'].n_unique())

    joined = backup.with_columns(pl.col(COL).alias('_old')).join(
        rec.rename({COL: '_new'}), on=['ts_code', 'signal_date'], how='left')
    del rec
    joined = joined.with_columns([
        # 原空 → 空（屏蔽不动）；重算空但旧非空 → 旧值 ×1e4（不丢值）；否则用重算值
        pl.when(pl.col('_old').is_null()).then(None)
        .when(pl.col('_new').is_null()).then(pl.col('_old') * 1e4)
        .otherwise(pl.col('_new')).alias(COL),
    ])
    fallback_rows = int(joined.filter(
        pl.col('_old').is_not_null() & pl.col('_new').is_null()).height)
    filled_rows = int(joined.filter(
        pl.col('_old').is_null() & pl.col('_new').is_not_null()).height)

    # ---- 2. 逐值对拍：新值 / 旧值 恒等于 1e4（仅校验重算行） ----
    cmp = joined.filter(pl.col('_old').is_not_null() & pl.col('_new').is_not_null()
                        & pl.col('_new').is_not_null())
    ratio_err = (cmp.select(
        ((pl.col(COL) / pl.col('_old') - 1e4).abs().max() / 1e4)
        .alias('rel_err')).item())
    changed_rows = int(joined.filter(
        (pl.col(COL) - pl.col('_old')).abs() > 0).height)
    symbols = int(joined.filter(
        (pl.col(COL) - pl.col('_old')).abs() > 0)['ts_code'].n_unique())
    del cmp

    final = joined.drop(['_old', '_new'])
    dist_after = _dist(final[COL])
    null_before = int(backup[COL].null_count())
    null_after = int(final[COL].null_count())

    logger.info('[diff] changed={} symbols={} ratio_rel_err={:.2e} '
                'fallback={} unmasked={} null {}->{}',
                changed_rows, symbols, ratio_err, fallback_rows, filled_rows,
                null_before, null_after)

    if not apply:
        logger.info('[dry-run] 未写盘；加 --apply --allow-standalone '
                    '--standalone-reason <理由>')
        return 0

    # ---- 3. 受控落盘 + manifest（失败整体回滚） ----
    from src.data.dataset_contracts import write_dataset  # noqa: PLC0415

    if final.height != rows_before:
        raise RuntimeError(f'行集合变化：备份 {rows_before} 行 vs 待写 {final.height} 行')
    try:
        write_dataset('factor_panel', final,
                      rel_path='factors/factor_panel.parquet', root=DATA_ROOT,
                      writer='tools/_oneshot/rescale_factor_panel_bocf_20261222.py')
        mf_path = _write_manifest(out_path, final.height, final.columns)
        mf = json.loads(mf_path.read_text(encoding='utf-8'))
        mf['note_20261222_b_ocf_scale'] = (
            '2026-12-22 修正 b_ocf_ttm 量纲（TODO-0077）：原公式误把 total_mv（元）'
            '当万元再乘 1e4，整列小 1e4；改为 operating_cf_ttm / total_mv（元/元）。'
            f'重算 {changed_rows} 行 / {symbols} 只，旧值×1e4 与新值相对误差 '
            f'{ratio_err:.2e}；原空行保持空（窗口屏蔽不变）、重算为空但旧值非空的 '
            f'{fallback_rows} 行回退旧值×1e4。行集合与其余列未改。'
            f'备份 {bdir}；证据 docs/evidence/20261222/factor_panel_b_ocf_ttm量纲修正_2026-12-22.md。')
        tmp = mf_path.with_name(mf_path.name + '.unit_tmp')
        tmp.write_text(json.dumps(mf, ensure_ascii=False, indent=2) + '\n',
                       encoding='utf-8')
        os.replace(tmp, mf_path)
    except BaseException:
        shutil.copy2(bdir / out_path.name, out_path)
        shutil.copy2(bdir / manifest_path.name, manifest_path)
        raise

    # ---- 4. 落盘后核对（逐件：行数 / 空值集 / 其余列 / 量纲） ----
    written = pl.read_parquet(out_path, columns=['ts_code', 'signal_date', COL, *OTHER_COLS])
    rows_after = written.height
    null_written = int(written[COL].null_count())
    other_changed = int(
        written.join(backup.select(['ts_code', 'signal_date', *OTHER_COLS]),
                     on=['ts_code', 'signal_date'], how='inner', suffix='_b')
        .select(pl.any_horizontal([
            (pl.col(c).is_null() != pl.col(f'{c}_b').is_null())
            | (pl.col(c).cast(pl.Utf8) != pl.col(f'{c}_b').cast(pl.Utf8))
            for c in OTHER_COLS]).sum()).item())
    back_ratio_err = float(
        written.join(backup.select(['ts_code', 'signal_date', COL]),
                     on=['ts_code', 'signal_date'], how='inner', suffix='_b')
        .filter(pl.col(COL).is_not_null())
        .select(((pl.col(COL) / pl.col(f'{COL}_b') - 1e4).abs().max() / 1e4)
                .alias('e')).item())
    if rows_after != rows_before or null_written != null_after or other_changed:
        raise RuntimeError(f'落盘核对不一致：rows {rows_before}->{rows_after} / '
                           f'null {null_after}->{null_written} / 越界列改动 {other_changed} 行')

    payload = {
        'backup': backup_info,
        'rows_before': rows_before, 'rows_after': rows_after,
        'changed_rows': changed_rows, 'changed_symbols': symbols,
        'ratio_rel_err_max': ratio_err,
        'fallback_rows': fallback_rows, 'unmasked_rows': filled_rows,
        'null_before': null_before, 'null_after': null_written,
        'dist_before': dist_before, 'dist_after': dist_after,
        'other_columns_changed_rows': other_changed,
        'readback_ratio_rel_err_max': back_ratio_err,
        'manifest_note_key': 'note_20261222_b_ocf_scale',
        'elapsed_s': round(time.time() - t0, 1),
    }
    OUT_JSON.write_text(json.dumps(payload, ensure_ascii=False, indent=1),
                        encoding='utf-8')
    logger.info('[done] {}', json.dumps({
        'rows': [rows_before, rows_after], 'changed_rows': changed_rows,
        'symbols': symbols, 'median': [dist_before['median'], dist_after['median']],
        'null': [null_before, null_written], 'other_changed': other_changed,
        'elapsed_s': payload['elapsed_s']}, ensure_ascii=False))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
