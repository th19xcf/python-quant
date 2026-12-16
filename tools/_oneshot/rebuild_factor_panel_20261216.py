"""factor_panel 四列全量重算 + 日期级窗口屏蔽（2026-12-16 批准执行）。

口径：
- 读当前三表（income / balance / cashflow，含 2026-12-16 ann_date 修正与退市股
  补录），按 ``tools/factor_panel.py::build_panel`` 同口径全量重算四列：
  ``roe_ttm`` / ``b_ocf_ttm`` / ``accruals`` / ``gross_margin``。
- 只替换这四列：行集合与其余列保持正式表现状（不删行、不新增行）。
- 「list_date <= signal_date < 首份上市后报告公告日」窗口内四列置空；
  **只对窗口 <=365 天的标的执行**，窗口 >365 天的异常标的（名录/首报日存疑）
  不置空、保留计算值，并单独输出清单待后续处理；
  首份公告日取不到的标的跳过屏蔽并登记（不猜）。
- 落盘走 ``write_dataset``（须带 ``--allow-standalone`` 放行），parquet 与
  manifest 同步；任一失败整体回滚到备份版本。

只读 data/local_store 三表；写正式表前先整表备份到
``data/local_store/factors/_backup/factor_panel_<ts>/``。

用法::

    .venv\\Scripts\\python.exe tools/_oneshot/rebuild_factor_panel_20261216.py --apply \\
        --allow-standalone --standalone-reason "factor_panel 四列全量重算（ann_date 修正+退市补录）"
"""
from __future__ import annotations

import json
import os
import shutil
import sys
import time
from datetime import date, datetime
from pathlib import Path

import polars as pl
from loguru import logger

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.data.financials.store import read_list_dates  # noqa: E402
from src.utils.hashing import sha256_file  # noqa: E402
from tools.factor_panel import (  # noqa: E402
    DATA_ROOT,
    _paths,
    _write_manifest,
    build_panel,
)

COLS = ['roe_ttm', 'b_ocf_ttm', 'accruals', 'gross_margin']
OTHER_COLS = ['ep', 'bp', 'dy', 'equity_basis', 'industry_l1', 'ep_ind_pct']
TOL = 1e-12
WORK = ROOT / 'work'
OUT_JSON = WORK / 'factor_panel重建_2026-12-16.json'


def first_report_ann() -> tuple[pl.DataFrame, dict]:
    """(ts_code, list_date, first_ann, first_period) + 登记统计（取不到即登记跳过）。"""
    inc = pl.read_parquet(_paths(DATA_ROOT)['income'],
                          columns=['ts_code', 'end_date', 'ann_date'])
    inc = inc.filter(pl.col('ann_date').is_not_null())
    ld = read_list_dates(DATA_ROOT).select('ts_code', 'list_date')
    reg: dict = {'list_symbols': ld.height,
                 'list_date_null': int(ld['list_date'].is_null().sum())}
    inc = inc.join(ld, on='ts_code', how='left')
    reg['income_symbols'] = inc['ts_code'].n_unique()
    reg['income_symbols_no_list_date'] = int(
        inc.filter(pl.col('list_date').is_null())['ts_code'].n_unique())
    post = inc.filter(pl.col('list_date').is_not_null()
                      & (pl.col('end_date') >= pl.col('list_date')))
    reg['post_listing_rows'] = post.height
    fe = post.group_by('ts_code').agg(pl.col('end_date').min().alias('first_period'))
    reg['symbols_with_post_row'] = fe.height
    first = post.join(fe, on='ts_code').filter(pl.col('end_date') == pl.col('first_period'))
    first = first.group_by('ts_code').agg(
        pl.col('ann_date').min().alias('first_ann'),
        pl.col('end_date').min().alias('first_period'))
    first = first.join(ld, on='ts_code', how='left')
    reg['symbols_with_first_ann'] = first.height
    bad = first.filter(pl.col('first_ann') < pl.col('list_date'))
    reg['skipped_ann_before_list'] = bad.height
    no_row = ld.join(first.select('ts_code'), on='ts_code', how='anti')
    reg['skipped_no_post_row'] = no_row.height
    reg['skipped_no_post_row_codes'] = sorted(no_row['ts_code'].to_list())
    reg['skipped_ann_before_list_codes'] = sorted(bad['ts_code'].to_list())
    reg['skipped_total'] = int(no_row.height + bad.height + reg['list_date_null']
                               + reg['income_symbols_no_list_date'])
    # 窗口 >365 天的异常标的（名录 list_date / 首报日存疑）不屏蔽，单独出清单。
    win = first.filter(pl.col('first_ann') >= pl.col('list_date')).with_columns(
        (pl.col('first_ann') - pl.col('list_date')).dt.total_days().alias('lag_days'))
    long_win = win.filter(pl.col('lag_days') > 365)
    long_win.select(['ts_code', 'list_date', 'first_ann', 'lag_days']).sort(
        'lag_days', descending=True).write_csv(
        WORK / 'factor_panel长窗口未屏蔽_2026-12-16.csv')
    reg['window_gt365_symbols'] = long_win.height
    reg['window_masked_symbols'] = win.height - long_win.height
    return win, reg


def _diff_exprs(cols: list[str], suffix: str) -> dict[str, pl.Expr]:
    """逐列「空/非空变化或数值差 > TOL」的布尔表达式集合。"""
    out = {}
    for c in cols:
        x, y = pl.col(c), pl.col(f'{c}{suffix}')
        out[c] = ((x.is_null() != y.is_null())
                  | (x.is_not_null() & y.is_not_null() & ((x - y).abs() > TOL)))
    return out


def diff_stats(a: pl.DataFrame, b: pl.DataFrame, tag: str) -> dict:
    """a(新) vs b(备份) 逐格对拍；键集合须一致。"""
    ja = a.join(b, on=['ts_code', 'signal_date'], how='inner', suffix='_b')
    flags = _diff_exprs(COLS, '_b')
    exprs = {c: flags[c].sum() for c in COLS}
    exprs['_any'] = pl.any_horizontal([flags[c] for c in COLS]).sum()
    exprs['_rows'] = pl.len()
    r = ja.select(**exprs).row(0, named=True)
    rows = int(r.pop('_rows'))
    cells = int(sum(int(r[c]) for c in COLS))
    years = (ja.filter(pl.any_horizontal([flags[c] for c in COLS]))
             .group_by(pl.col('signal_date').dt.year().alias('year'))
             .agg(pl.len().alias('rows')).sort('year'))
    return {
        'tag': tag,
        'join_rows': rows,
        'diff_rows_any': int(r['_any']),
        'diff_rows_pct': round(int(r['_any']) / rows * 100, 4),
        'diff_cells_total': cells,
        'diff_cells_pct_of_grid': round(cells / (rows * len(COLS)) * 100, 4),
        'per_column_cells': {c: int(r[c]) for c in COLS},
        'per_column_pct_of_grid': {c: round(int(r[c]) / rows * 100, 4) for c in COLS},
        'by_year_rows': {int(y): int(n) for y, n in zip(
            years['year'].to_list(), years['rows'].to_list(), strict=False)},
    }


def coverage(frame: pl.DataFrame) -> dict:
    n = frame.height
    return {c: {'non_null': int(frame[c].is_not_null().sum()),
                'pct': round(int(frame[c].is_not_null().sum()) / n * 100, 4)}
            for c in COLS}


def l3_check_dates(dates: list) -> list:
    """L3 评测网格：2010-01-01 起每 21 个交易日一窗，取窗首日与信号日。"""
    d = sorted(x for x in set(dates) if x >= date(2010, 1, 1))
    k = len(d) // 21
    return sorted({d[i * 21] for i in range(k)} | {d[i * 21 - 1] for i in range(1, k + 1)})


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
    rows_before = int(pl.scan_parquet(out_path).select(pl.len()).collect().item())
    backup_info = {
        'dir': str(bdir),
        'parquet_sha256': sha256_file(bdir / out_path.name),
        'manifest_sha256': sha256_file(bdir / manifest_path.name),
        'rows': rows_before,
        'bytes': (bdir / out_path.name).stat().st_size,
        'rollback': f'copy2 {bdir / out_path.name} -> {out_path}; '
                    f'copy2 {bdir / manifest_path.name} -> {manifest_path}',
    }
    (bdir / 'backup.json').write_text(
        json.dumps(backup_info, ensure_ascii=False, indent=1), encoding='utf-8')
    logger.info('[backup] {} rows={} sha256={}', backup_info['dir'], rows_before,
                backup_info['parquet_sha256'][:16])

    # ---- 1. 全量重算四列（当前三表） ----
    rec = build_panel(None, root=DATA_ROOT)
    rec4 = rec.select(['ts_code', 'signal_date', *COLS])
    del rec
    logger.info('[recompute] rows={} symbols={} dates={}',
                rec4.height, rec4['ts_code'].n_unique(), rec4['signal_date'].n_unique())

    # ---- 2. 读正式表，替换四列（保留行集合与其余列） ----
    off = pl.read_parquet(out_path).with_row_index('_rid')
    unmatched = off.select('ts_code', 'signal_date').join(
        rec4.select('ts_code', 'signal_date'), on=['ts_code', 'signal_date'], how='anti')
    unmatch_rows = unmatched.height
    del unmatched
    joined = off.join(rec4, on=['ts_code', 'signal_date'], how='left')
    del rec4
    replaced = (joined.sort('_rid')
                .with_columns([pl.col(f'{c}_right').alias(c) for c in COLS])
                .drop(['_rid'] + [f'{c}_right' for c in COLS]))

    backup4 = pl.read_parquet(bdir / out_path.name,
                              columns=['ts_code', 'signal_date', *COLS])
    raw_diff = diff_stats(replaced, backup4, 'recompute_vs_backup')

    # ---- 3. 日期级窗口屏蔽 ----
    win, reg = first_report_ann()
    m = replaced.with_row_index('_rid').join(
        win.select('ts_code', 'list_date', 'first_ann', 'lag_days'),
        on='ts_code', how='left')
    inwin = (pl.col('list_date').is_not_null()
             & (pl.col('signal_date') >= pl.col('list_date'))
             & (pl.col('signal_date') < pl.col('first_ann'))
             & (pl.col('lag_days') <= 365))
    mask_rows = int(m.filter(pl.any_horizontal(
        [pl.col(c).is_not_null() for c in COLS]) & inwin).height)
    mask_cells = {c: int(m.filter(inwin & pl.col(c).is_not_null()).height) for c in COLS}
    final = (m.with_columns([pl.when(inwin).then(None).otherwise(pl.col(c)).alias(c)
                             for c in COLS])
             .sort('_rid').drop(['_rid', 'list_date', 'first_ann', 'lag_days']))
    del m, replaced

    cov_after = coverage(final)
    cov_before = coverage(backup4)
    logger.info('[mask] rows={} cells={} / coverage {}',
                mask_rows, sum(mask_cells.values()), cov_after)

    if not apply:
        logger.info('[dry-run] 未写盘；加 --apply --allow-standalone --standalone-reason <理由>')
        return 0

    # ---- 4. 受控落盘 + manifest（失败整体回滚） ----
    from src.data.dataset_contracts import write_dataset  # noqa: PLC0415

    if final.height != rows_before:
        raise RuntimeError(f'行集合变化：备份 {rows_before} 行 vs 待写 {final.height} 行')
    try:
        write_dataset('factor_panel', final,
                      rel_path='factors/factor_panel.parquet', root=DATA_ROOT,
                      writer='tools/_oneshot/rebuild_factor_panel_20261216.py')
        mf_path = _write_manifest(out_path, final.height, final.columns)
        mf = json.loads(mf_path.read_text(encoding='utf-8'))
        mf['note_20261216_rebuild'] = (
            '2026-12-16 受控全量重算四列（roe_ttm / b_ocf_ttm / accruals / gross_margin）：'
            '日更只按 signal_date upsert 当日分区，三表 ann_date 修正与退市股补录后历史分区'
            '全程停在旧值（诊断 2,330,329 行 / 12.835%）。本次按当前三表一次全量重算，并对'
            '「list_date <= signal_date < 首份上市后报告公告日」窗口置空四列（取不到首份公告日'
            '的标的跳过并登记，不猜）；行集合与其余列未改。'
            f'备份 {bdir}；证据 docs/evidence/20261216/factor_panel重建_2026-12-16.md。')
        tmp = mf_path.with_name(mf_path.name + '.rebuild_tmp')
        tmp.write_text(json.dumps(mf, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
        os.replace(tmp, mf_path)
    except BaseException:
        shutil.copy2(bdir / out_path.name, out_path)
        shutil.copy2(bdir / manifest_path.name, manifest_path)
        raise

    # ---- 5. 落盘后核对 ----
    written = pl.read_parquet(
        out_path, columns=['ts_code', 'signal_date', *COLS, *OTHER_COLS])
    rows_after = written.height
    final_diff = diff_stats(written, backup4, 'rebuilt_vs_backup')
    # L3 评测网格落点（两族 turnover_20 / ep 均不读四列，落点仅作影响登记）
    jck = written.select(['ts_code', 'signal_date', *COLS]).join(
        backup4, on=['ts_code', 'signal_date'], how='inner', suffix='_b')
    ck = l3_check_dates(jck['signal_date'].unique().to_list())
    jck = jck.filter(pl.col('signal_date').is_in(ck))
    flags = _diff_exprs(COLS, '_b')
    anyf = pl.any_horizontal([flags[c] for c in COLS])
    l3_grid = {
        'check_dates': len(ck),
        'rows_at_check_dates': jck.height,
        'diff_rows': int(jck.select(anyf.sum()).item()),
        'diff_cells': int(jck.select(flags[COLS[0]].sum()
                                     + flags[COLS[1]].sum()
                                     + flags[COLS[2]].sum()
                                     + flags[COLS[3]].sum()).item()),
        'symbols': int(jck.filter(anyf)['ts_code'].n_unique()),
        'per_column_cells': {c: int(jck.select(flags[c].sum()).item()) for c in COLS},
    }
    del jck, backup4
    jn = written.select(['ts_code', 'signal_date', *OTHER_COLS]).join(
        pl.read_parquet(bdir / out_path.name,
                        columns=['ts_code', 'signal_date', *OTHER_COLS]),
        on=['ts_code', 'signal_date'], how='inner', suffix='_b')
    other_changed = int(jn.select(pl.any_horizontal([
        (pl.col(c).is_null() != pl.col(f'{c}_b').is_null())
        | (pl.col(c).cast(pl.Utf8) != pl.col(f'{c}_b').cast(pl.Utf8))
        for c in OTHER_COLS]).sum()).item())
    del jn

    payload = {
        'backup': backup_info,
        'rows_before': rows_before, 'rows_after': rows_after,
        'recompute_unmatched_rows': unmatch_rows,
        'registration': reg,
        'window': {'mask_rows': mask_rows, 'mask_cells': mask_cells,
                   'mask_cells_total': sum(mask_cells.values()),
                   'coverage_before': cov_before, 'coverage_after': cov_after},
        'raw_recompute_diff': raw_diff,
        'final_diff': final_diff,
        'l3_grid': l3_grid,
        'other_columns_changed_rows': other_changed,
        'elapsed_s': round(time.time() - t0, 1),
    }
    OUT_JSON.write_text(json.dumps(payload, ensure_ascii=False, indent=1),
                        encoding='utf-8')
    logger.info('[done] {}', json.dumps({
        'rows': [rows_before, rows_after],
        'raw_diff_rows': raw_diff['diff_rows_any'],
        'final_diff_rows': final_diff['diff_rows_any'],
        'final_diff_pct': final_diff['diff_rows_pct'],
        'final_diff_cells': final_diff['diff_cells_total'],
        'mask_rows': mask_rows,
        'other_cols_changed': other_changed,
        'elapsed_s': payload['elapsed_s'],
    }, ensure_ascii=False))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
