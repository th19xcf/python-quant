"""``local_store.build`` 的纯函数层：派生列 / 行合并 / 事件列回接。

本模块只有「DataFrame 或 dict 进、DataFrame 或 bool 出」的函数，不做 IO、
不读缓存、不碰全局状态（2027-01-02 从同目录 ``build.py`` 拆出）。
``build.py`` 保留同名再导出，调用方与测试替身的 import 路径不变；
写盘、扫描、缓存、verify 主流程仍留在 ``build.py``。
"""

from typing import Any

import polars as pl


def _derive_price_change(frame: pl.DataFrame) -> pl.DataFrame:
    """按正式口径重算 ``pre_close / change / pct_chg``（输入须按 ``date`` 升序）。

    口径：``pre_close = close.shift(1) × (qfq_factor.shift(1) / qfq_factor)``；
    无因子列（指数、基金）时退化为 ``close.shift(1)``。首行（无前一日）
    ``pre_close`` 为 null，``pct_chg`` 在 ``pre_close`` 为 0/nulls 时为 null。

    同一个函数在 ``build_frame``（源端序列）与合并后（正式表序列）两处复用，
    保证两条路径的公式只有一份。
    """
    if frame.is_empty():
        return frame
    if 'qfq_factor' in frame.columns and 'hfq_factor' in frame.columns:
        pre_close = pl.col('close').shift(1) * (
            pl.col('qfq_factor').shift(1) / pl.col('qfq_factor'))
    else:
        pre_close = pl.col('close').shift(1)
    return frame.with_columns([
        pre_close.alias('pre_close'),
        (pl.col('close') - pre_close).alias('change'),
        pl.when(pre_close.is_not_null() & (pre_close != 0))
        .then((pl.col('close') / pre_close - 1) * 100)
        .otherwise(None).alias('pct_chg'),
    ])


_MERGE_COMPARE_COLUMNS = ('volume', 'amount', 'pre_close')


def _overlap_content_diff_dates(
    existing: pl.DataFrame, fresh: pl.DataFrame,
) -> list:
    """重叠日期里关键数值列与存量不一致的日期清单（内容判定）。

    源 ``.day`` 重新同步会同时刷新侧车 ``source_mtime_ns``，只比 mtime 分不清
    「真刷新」与「mtime 变了、行值仍是取整旧值」；这里逐行比内容：重叠日期上
    ``volume`` / ``amount`` / ``pre_close``（两侧都存在即比）任一不同即判差异。
    存量该列为 null 时不算差异（走 null 补齐，不算内容冲突）。
    """
    key_cols = [
        name for name in _MERGE_COMPARE_COLUMNS
        if name in existing.columns and name in fresh.columns
    ]
    if not key_cols:
        return []
    left = existing.select(['date', *key_cols]).unique('date')
    right = fresh.select(['date', *key_cols]).unique('date')
    overlap = left.join(right, on='date', suffix='_src')
    if overlap.is_empty():
        return []
    mask = pl.any_horizontal([
        pl.col(name).is_not_null()
        & pl.col(f'{name}_src').is_not_null()
        & (pl.col(name).cast(pl.Float64) != pl.col(f'{name}_src').cast(pl.Float64))
        for name in key_cols
    ])
    return overlap.filter(mask)['date'].to_list()


def _merge_incremental(
    existing: pl.DataFrame, fresh: pl.DataFrame, *, source_updated: bool = False,
) -> pl.DataFrame:
    """增量合并：同日按内容判定取哪一侧整行，其余只补缺失。

    旧实现 ``unique(subset=['date'], keep='last')`` 让新构建值整行覆盖旧值，
    人工修复过的历史行会在下一次增量构建时被源端旧值抹回（2026-11-11 18:07
    的增量构建即因此把 2026-11-10 修好的 3 行 ``pre_close`` 抹回旧值，见
    ``docs/行情重写核查_2026-11-11.md``）。

    现行规则（2026-12-23 起由「比 mtime」改为「比内容」）：
      * 重叠日期逐行比 ``volume`` / ``amount`` / ``pre_close``：不一致则以源端
        整行覆盖（挡住「mtime 已刷新、存量仍是取整旧值」的情形；2026-12-23 的
        5,395 只量额残留即此），一致则整行保留存量、只用源端补 null 单元格；
      * ``source_updated=True``（源 ``.day`` 的 ``st_mtime_ns`` 与侧车不一致，
        即源确实重新同步过）时重叠日期一律以源端为准，与内容判定同向更宽；
      * 源端新增日期照常追加，源端缺行不抹存量行。
    """
    if fresh.is_empty():
        return existing.sort('date')
    if existing.is_empty():
        return fresh.sort('date')
    if source_updated:
        overlap = existing.select('date').unique().join(
            fresh.select('date').unique(), on='date')
        take_source = set(overlap['date'].to_list())
    else:
        take_source = set(_overlap_content_diff_dates(existing, fresh))
    combined = pl.concat([existing, fresh], how='diagonal_relaxed')
    combined = combined.with_row_index('_merge_seq')
    from_existing = pl.col('_merge_seq') < existing.height
    if take_source:
        combined = combined.with_columns(
            pl.when(pl.col('date').is_in(sorted(take_source)))
            .then(pl.when(from_existing).then(1).otherwise(0))
            .otherwise(pl.when(from_existing).then(0).otherwise(1))
            .alias('_prio'))
        combined = combined.sort(['date', '_prio', '_merge_seq'])
    else:
        combined = combined.sort(['date', '_merge_seq'])
    return (
        combined
        .group_by('date', maintain_order=True)
        .agg([
            pl.col(name).drop_nulls().first().alias(name)
            for name in combined.columns
            if name not in ('date', '_merge_seq', '_prio')
        ])
        .sort('date')
    )


def _last_row_matches(local_last: dict[str, Any], source_row: dict[str, Any]) -> bool:
    """比较本地末行与源末记录是否逐字段一致（OHLC/成交量/成交额）。

    价格与成交额源端为 float32 宽化，本地按 float64 原样落地，因此用
    极小的相对容差即可；成交量两端都是 float64，同源重解析应完全一致。
    """
    if local_last['date'] != source_row['date']:
        return False
    for name in ('open', 'high', 'low', 'close', 'volume', 'amount'):
        a = float(local_last[name])
        b = float(source_row[name])
        if abs(a - b) > max(1e-6, abs(b) * 1e-9):
            return False
    return True


def _attach_local_only_columns(
    snapshot: pl.DataFrame | None,
    remote: pl.DataFrame,
) -> tuple[pl.DataFrame, dict[str, Any]]:
    """把只存在于本地快照的列按事件身份回接到远端帧。

    远端 MySQL ``stock_dividend`` 只有 ``_DIVIDEND_COLUMNS`` 那 15 列，
    整表覆盖会把本地增量列（``cash_div_diluted`` / ``source`` / ``*_fix`` 等）
    一起丢掉。这里按 ``(ts_code, ex_date)`` + 同日第 k 个事件对齐：两侧都先按
    ``(cash_div, share_div)`` 排序再取组内序号，避免同日多笔分红错位。

    未命中行的增量列只能为 null。非空值丢失的唯一成因是上面那条「组内行数」守卫
    （远端行数少于本地必然错位并直接抛错），其余情形快照行必然全部命中，因此
    不再重复做逐列 non-null 计数——那种计数在这个守卫之后永远不可能触发。
    """
    stats: dict[str, Any] = {'columns': [], 'matched_rows': 0, 'unmatched_rows': 0}
    if snapshot is None or snapshot.is_empty():
        return remote, stats
    extra = [c for c in snapshot.columns if c not in remote.columns]
    if not extra:
        return remote, stats
    stats['columns'] = extra

    key = ['ts_code', 'ex_date']
    # 同日多笔分红时用「事件自身可观测字段」排序后再取组内序号；只按 cash/share
    # 排序会在并列值上落到不确定顺序，导致增量列错位。sort 全部加 maintain_order
    # 保证同源数据两侧顺序一致。ex_date 为空的行（已公告未除权）同样要保留，
    # 故 join 时开 nulls_equal，否则这些行的增量列会被判成未命中。
    order = [*key] + [c for c in ('cash_div', 'share_div', 'report_date', 'pay_date')
                      if c in snapshot.columns and c in remote.columns]
    snap = (snapshot.sort(order, nulls_last=True, maintain_order=True)
            .with_columns(pl.int_range(pl.len()).over(key).alias('_ord')))
    left = (remote.sort(order, nulls_last=True, maintain_order=True)
            .with_columns(pl.int_range(pl.len()).over(key).alias('_ord')))
    # 组内序号对齐只在「同一 (ts_code, ex_date) 下两侧行数一致」时成立：远端少了
    # 行会让后面的行整体前移，增量列虽非空却挂到了别的事件上（静默错位）。故先守住
    # 本地行数不多于远端行数；远端新增事件不受影响（那些行增量列为空即正确）。
    lost = (snap.group_by(key).len()
            .join(left.group_by(key).len(), on=key, how='left',
                  suffix='_remote', nulls_equal=True)
            .filter(pl.col('len').fill_null(0) > pl.col('len_remote').fill_null(0)))
    if lost.height:
        raise RuntimeError(
            f'{lost.height} 个 (ts_code, ex_date) 组合在远端行数少于本地，'
            f'按事件对齐会错位，已中止覆盖（{", ".join(extra)} 会挂到错误事件）')
    attached = left.join(
        snap.select([*key, '_ord', pl.lit(True).alias('_hit'), *extra]),
        on=[*key, '_ord'], how='left', nulls_equal=True)
    matched = int(attached['_hit'].fill_null(False).sum())
    stats['matched_rows'] = matched
    stats['unmatched_rows'] = attached.height - matched

    # 保持快照既有列顺序，避免同一语义的表因一次覆盖而改变 schema 布局
    ordered = [c for c in snapshot.columns if c in attached.columns]
    ordered += [c for c in remote.columns if c not in set(ordered)]
    return attached.select(ordered), stats
