"""C4 伪异常 87 只补做窗口置空（2026-12-16）。

背景：2026-12-16 全量重建时按旧口径（报告期末）取「首份上市后报告公告日」，
窗口 >365 天的标的整只跳过屏蔽。诊断 ``work/超长窗口420只诊断_2026-12-16.md``
判定其中 87 只（``class=C4_pseudo_window``）按「上市后最早公告日」重算后
窗口 <=365 天，本应置空。

本单只做这一件事：
- 候选 = 诊断 CSV 的 C4 行；逐只从 ``income`` 独立复算首份公告日，取不到证据
  （无上市后报告行 / 首公告日早于上市日 / 滞后 >365 天）的剔除并列出。
- 只对这些标的在 ``list_date <= signal_date < first_ann`` 窗口内把
  ``roe_ttm`` / ``b_ocf_ttm`` / ``accruals`` / ``gross_margin`` 置空；
  窗口外与其余标的零改动，不删行、不改其他列。

用法::

    .venv\\Scripts\\python.exe tools/_oneshot/fix_pseudo_window_87_20261216.py --apply \\
        --allow-standalone --standalone-reason "C4 伪异常 87 只补做窗口置空"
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

from src.data.financials.store import read_list_dates  # noqa: E402
from src.utils.hashing import sha256_file  # noqa: E402
from tools.factor_panel import DATA_ROOT, _paths, _write_manifest  # noqa: E402

COLS = ['roe_ttm', 'b_ocf_ttm', 'accruals', 'gross_margin']
OTHER_COLS = ['ep', 'bp', 'dy', 'equity_basis', 'industry_l1', 'ep_ind_pct']
DIAG_CSV = ROOT / 'work' / '超长窗口420只诊断_2026-12-16.csv'
OUT_JSON = ROOT / 'work' / '伪异常87只补置空_2026-12-16.json'
WINDOW_DAYS = 365


def candidates() -> pl.DataFrame:
    """诊断 CSV 的 C4 行（只取需要的列）。"""
    df = pl.read_csv(DIAG_CSV, infer_schema_length=0)
    c4 = df.filter(pl.col('class') == 'C4_pseudo_window')
    return c4.select('ts_code', 'list_date', 'first_ann_post', 'first_period_post',
                     'ann_date_source')


def first_report_ann() -> pl.DataFrame:
    """按「上市后最早 ann_date 的报告期」独立复算首份公告日。"""
    inc = pl.read_parquet(_paths(DATA_ROOT)['income'],
                          columns=['ts_code', 'end_date', 'ann_date'])
    inc = inc.filter(pl.col('ann_date').is_not_null())
    ld = read_list_dates(DATA_ROOT).select('ts_code', 'list_date')
    inc = inc.join(ld, on='ts_code', how='left')
    post = inc.filter(pl.col('list_date').is_not_null()
                      & (pl.col('end_date') >= pl.col('list_date')))
    first = post.group_by('ts_code').agg(
        pl.col('ann_date').min().alias('first_ann'),
        pl.col('end_date').min().alias('first_period'))
    return first.join(ld, on='ts_code', how='left')


def diff_exprs(cols: list[str], suffix: str) -> dict[str, pl.Expr]:
    """逐列「空/非空变化或数值差 > 1e-12」；NaN 与 NaN 视为相等。"""
    out = {}
    for c in cols:
        x, y = pl.col(c), pl.col(f'{c}{suffix}')
        both_nan = x.is_nan().fill_null(False) & y.is_nan().fill_null(False)
        out[c] = ((x.is_null() != y.is_null())
                  | (x.is_not_null() & y.is_not_null() & ~both_nan & (x != y))
                  ).fill_null(False)
    return out


def verify_panel(path: Path, bdir: Path, ok: pl.DataFrame) -> dict:
    """落盘后与备份逐格对拍；越界 = 改动行不在 acted 标的的置空窗口内。"""
    written = pl.read_parquet(path, columns=['ts_code', 'signal_date', *COLS])
    backup4 = pl.read_parquet(bdir / path.name,
                              columns=['ts_code', 'signal_date', *COLS])
    j = written.join(backup4, on=['ts_code', 'signal_date'], how='inner', suffix='_b')
    flags = diff_exprs(COLS, '_b')
    anyf = pl.any_horizontal([flags[c] for c in COLS])
    r = j.select(anyf.sum().alias('rows'),
                 **{c: flags[c].sum() for c in COLS}).row(0, named=True)
    changed = j.filter(anyf).select('ts_code', 'signal_date')
    chk = changed.join(ok.select('ts_code', 'list_date', 'first_ann'),
                       on='ts_code', how='left')
    inscope = (pl.col('first_ann').is_not_null()
               & (pl.col('signal_date') >= pl.col('list_date'))
               & (pl.col('signal_date') < pl.col('first_ann')))
    return {
        'rows_after': written.height,
        'diff_rows': int(r['rows']),
        'diff_cells': int(sum(int(r[c]) for c in COLS)),
        'per_column_cells': {c: int(r[c]) for c in COLS},
        'diff_symbols': int(changed['ts_code'].n_unique()),
        'date_range': ([str(chk['signal_date'].min()), str(chk['signal_date'].max())]
                       if chk.height else [None, None]),
        'out_of_scope_rows': int(chk.filter(~inscope).height),
    }


def main() -> int:
    apply = '--apply' in sys.argv
    t0 = time.time()
    out_path = _paths(DATA_ROOT)['out']
    manifest_path = out_path.with_suffix('.manifest.json')

    # ---- 0. 候选 + 证据复算 ----
    cand = candidates()
    win = first_report_ann().join(
        cand.select('ts_code'), on='ts_code', how='inner')
    win = win.with_columns(
        (pl.col('first_ann') - pl.col('list_date')).dt.total_days().alias('lag_days'))
    ok = win.filter(pl.col('first_ann').is_not_null()
                    & (pl.col('first_ann') >= pl.col('list_date'))
                    & (pl.col('lag_days') <= WINDOW_DAYS))
    dropped = sorted(set(cand['ts_code'].to_list()) - set(ok['ts_code'].to_list()))
    logger.info('[evidence] cand={} acted={} dropped={}',
                cand.height, ok.height, len(dropped))
    if dropped:
        logger.warning('[evidence] 证据不足剔除：{}', dropped)

    if '--verify-only' in sys.argv:
        bdirs = [p for p in sorted((out_path.parent / '_backup').glob('factor_panel_*'))
                 if (p / out_path.name).exists()]
        vbd = bdirs[-1]
        vres = verify_panel(out_path, vbd, ok)
        payload = {'backup': {'dir': str(vbd)}, 'candidates': cand.height,
                   'acted': ok.height, 'dropped': dropped, 'verify': vres}
        OUT_JSON.write_text(json.dumps(payload, ensure_ascii=False, indent=1),
                            encoding='utf-8')
        logger.info('[verify] {}', json.dumps(vres, ensure_ascii=False))
        return 0

    # ---- 1. 整表备份 ----
    ts = datetime.now().strftime('%Y%m%d_%H%M%S')
    bdir = out_path.parent / '_backup' / f'factor_panel_{ts}'
    if apply:
        bdir.mkdir(parents=True, exist_ok=False)
        shutil.copy2(out_path, bdir / out_path.name)
        shutil.copy2(manifest_path, bdir / manifest_path.name)
    rows_before = int(pl.scan_parquet(out_path).select(pl.len()).collect().item())
    backup_info = {
        'dir': str(bdir),
        'parquet_sha256': sha256_file(out_path),
        'rows': rows_before,
        'bytes': out_path.stat().st_size,
        'rollback': f'copy2 {bdir / out_path.name} -> {out_path}; '
                    f'copy2 {bdir / manifest_path.name} -> {manifest_path}',
    }
    logger.info('[backup] rows={} sha256={}', rows_before,
                backup_info['parquet_sha256'][:16])

    # ---- 2. 窗口置空（只作用于 acted 标的） ----
    off = pl.read_parquet(out_path).with_row_index('_rid')
    m = off.join(ok.select('ts_code', 'list_date', 'first_ann'),
                 on='ts_code', how='left')
    inwin = (pl.col('list_date').is_not_null()
             & (pl.col('signal_date') >= pl.col('list_date'))
             & (pl.col('signal_date') < pl.col('first_ann')))
    mask_cells = {c: int(m.filter(inwin & pl.col(c).is_not_null()).height) for c in COLS}
    mask_rows = int(m.filter(inwin & pl.any_horizontal(
        [pl.col(c).is_not_null() for c in COLS])).height)
    changed = m.filter(inwin & pl.any_horizontal([pl.col(c).is_not_null() for c in COLS]))
    date_range = [str(changed['signal_date'].min()), str(changed['signal_date'].max())] \
        if changed.height else [None, None]
    symbols_touched = int(changed['ts_code'].n_unique())
    final = (m.with_columns([pl.when(inwin).then(None).otherwise(pl.col(c)).alias(c)
                             for c in COLS])
             .sort('_rid').drop(['_rid', 'list_date', 'first_ann']))
    del m, changed
    if final.height != rows_before:
        raise RuntimeError(f'行集合变化：备份 {rows_before} 行 vs 待写 {final.height} 行')
    logger.info('[mask] rows={} cells={} symbols={} dates={}',
                mask_rows, sum(mask_cells.values()), symbols_touched, date_range)

    if not apply:
        logger.info('[dry-run] 未写盘')
        return 0

    # ---- 3. 受控落盘 + manifest（失败整体回滚） ----
    from src.data.dataset_contracts import write_dataset  # noqa: PLC0415

    try:
        write_dataset('factor_panel', final,
                      rel_path='factors/factor_panel.parquet', root=DATA_ROOT,
                      writer='tools/_oneshot/fix_pseudo_window_87_20261216.py')
        mf_path = _write_manifest(out_path, final.height, final.columns)
        mf = json.loads(mf_path.read_text(encoding='utf-8'))
        mf['note_20261216_pseudo_window'] = (
            '2026-12-16 补做 C4 伪异常窗口置空：诊断 87 只（旧口径按报告期末取首份公告日，'
            '窗口 >365 天被整只跳过；按「上市后最早公告日」复算滞后 <=365 天）在 '
            'list_date <= signal_date < 首份公告日 窗口内把 roe_ttm / b_ocf_ttm / accruals / '
            f'gross_margin 置空（{mask_rows} 行 / {sum(mask_cells.values())} 格）；'
            '窗口外与其余标的未改。证据 docs/evidence/20261216/伪异常87只补置空_2026-12-16.md；'
            f'备份 {bdir}。')
        tmp = mf_path.with_name(mf_path.name + '.pseudo_tmp')
        tmp.write_text(json.dumps(mf, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
        os.replace(tmp, mf_path)
    except BaseException:
        shutil.copy2(bdir / out_path.name, out_path)
        shutil.copy2(bdir / manifest_path.name, manifest_path)
        raise

    # ---- 4. 落盘后对拍 ----
    verify = verify_panel(out_path, bdir, ok)
    if verify['diff_rows'] != mask_rows or verify['diff_cells'] != sum(mask_cells.values()):
        raise RuntimeError(f'对拍不一致：{verify} vs mask rows={mask_rows} '
                           f'cells={mask_cells}')
    if verify['out_of_scope_rows']:
        raise RuntimeError(f"越界改动 {verify['out_of_scope_rows']} 行")

    payload = {
        'backup': backup_info,
        'rows_before': rows_before,
        'candidates': cand.height,
        'acted': ok.height,
        'dropped': dropped,
        'window': {'mask_rows': mask_rows, 'mask_cells': mask_cells,
                   'mask_cells_total': sum(mask_cells.values()),
                   'symbols_touched': symbols_touched, 'date_range': date_range,
                   'lag_days_max': int(ok['lag_days'].max())},
        'verify': verify,
        'elapsed_s': round(time.time() - t0, 1),
    }
    OUT_JSON.write_text(json.dumps(payload, ensure_ascii=False, indent=1),
                        encoding='utf-8')
    logger.info('[done] {}', json.dumps(
        {'acted': ok.height, 'dropped': len(dropped),
         'mask_rows': mask_rows, 'mask_cells': sum(mask_cells.values()),
         'diff_rows': verify['diff_rows'], 'diff_cells': verify['diff_cells'],
         'dates': verify['date_range'], 'elapsed_s': payload['elapsed_s']},
        ensure_ascii=False))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
