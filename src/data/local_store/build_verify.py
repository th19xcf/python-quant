"""``local_store.build`` verify 段的纯计算层：分类汇总 / 写前差异校验统计。

本模块只有「列表 / DataFrame / dict 进、dict 或 tuple 出」的函数，不做 IO、
不读缓存、不碰全局状态（2027-01-02 从同目录 ``build.py`` 拆出）。
``build.py`` 保留同名再导出，调用方与测试替身的 import 路径不变；
``verify_incremental_target`` / ``validate_remote_overwrite`` 的读文件、
写盘、日志与门面流程仍留在 ``build.py``。
"""

from datetime import date
from typing import Any, cast

import polars as pl

#: 目标日分类的计数键（``verify_incremental_target`` 日志与结果里保持原顺序）
_CLASSIFY_COUNTER_KEYS = (
    'at_target', 'source_stale', 'local_behind', 'not_built',
    'source_missing', 'unreadable', 'local_ahead_of_source', 'content_mismatch',
)


def _factor_mismatch_totals(result: dict[str, Any]) -> tuple[int, int]:
    codes = rows = 0
    for stats in result.values():
        if isinstance(stats, dict):
            codes += int(stats.get('mismatch_codes', 0) or 0)
            rows += int(stats.get('mismatch_rows', 0) or 0)
    return codes, rows


def _summarize_classification(
    classified: list[tuple[str, str, str, dict[str, Any]]],
    target_date: date,
) -> dict[str, Any]:
    """把逐个标的的 ``(kind, ts_code, status, info)`` 汇总成计数与样例。

    每类样例最多留 20 条（日志只打前 10 条），与 ``verify_incremental_target``
    原有的内联汇总逐行等价。
    """
    counters = {
        'at_target': 0, 'source_stale': 0, 'local_behind': 0,
        'not_built': 0, 'source_missing': 0, 'unreadable': 0,
        'local_ahead_of_source': 0, 'content_mismatch': 0,
    }
    behind: list[str] = []
    stale_samples: list[dict[str, Any]] = []
    ahead_samples: list[dict[str, Any]] = []
    stale_content: list[str] = []
    for kind, ts_code, status, info in classified:
        counters[status] += 1
        if status == 'source_stale' and len(stale_samples) < 20:
            stale_samples.append(info)
        elif status == 'local_ahead_of_source' and len(ahead_samples) < 20:
            ahead_samples.append(info)
        elif status == 'content_mismatch' and len(stale_content) < 20:
            stale_content.append(f'{ts_code}({kind})')
        elif status == 'local_behind' and len(behind) < 20:
            behind.append(f'{ts_code}(本地 {info["local_end"]} / 源 {info["source_last"]})')
    return {
        **counters,
        'target_date': target_date.isoformat(),
        'local_behind_samples': behind,
        'source_stale_samples': stale_samples,
        'local_ahead_samples': ahead_samples,
        'content_mismatch_samples': stale_content,
    }


def _overwrite_validation_stats(
    snapshot_factors: pl.DataFrame | None,
    snapshot_dividends: pl.DataFrame | None,
    factors: pl.DataFrame,
    dividends: pl.DataFrame,
    *,
    max_event_drop_rows: int = 0,
    max_event_drop_codes: int = 0,
    max_latest_date_regression_days: int = 0,
    max_factor_mismatch_codes: int = 0,
) -> dict[str, Any]:
    """逐项对比现有快照与远程库：分红事件条数、最新除权日、因子末值。

    默认阈值全为 0，即任何事件减少、除权日倒退、因子末值不一致都会记成
    violation；快照不存在（首次冷启动）时不做回退判定。纯计算：快照由调用方
    读好后传入，本函数不碰 Path。
    """
    stats: dict[str, Any] = {
        'snapshot_factor_rows': 0 if snapshot_factors is None else snapshot_factors.height,
        'snapshot_dividend_rows': 0 if snapshot_dividends is None else snapshot_dividends.height,
        'remote_factor_rows': factors.height,
        'remote_dividend_rows': dividends.height,
        'event_drop_rows': 0,
        'event_drop_codes': 0,
        'latest_date_regression_codes': 0,
        'max_latest_date_regression_days': 0,
        'factor_mismatch_codes': 0,
        'violations': [],
        'ok': True,
    }

    if snapshot_dividends is not None and not snapshot_dividends.is_empty():
        snap = (snapshot_dividends.filter(pl.col('ex_date').is_not_null())
                .group_by('ts_code')
                .agg(pl.len().alias('snap_n'),
                     pl.col('ex_date').max().alias('snap_max')))
        remote = (dividends.filter(pl.col('ex_date').is_not_null())
                  .group_by('ts_code')
                  .agg(pl.len().alias('remote_n'),
                       pl.col('ex_date').max().alias('remote_max')))
        joined = snap.join(remote, on='ts_code', how='left').with_columns(
            pl.col('remote_n').fill_null(0),
            pl.col('remote_max').fill_null(pl.date(1900, 1, 1)))
        dropped = joined.with_columns(
            (pl.col('snap_n') - pl.col('remote_n')).clip(lower_bound=0).alias('lost'))
        stats['event_drop_rows'] = int(dropped['lost'].sum())
        stats['event_drop_codes'] = int(dropped.filter(pl.col('lost') > 0).height)

        regressed = joined.with_columns(
            (pl.col('snap_max') - pl.col('remote_max')).dt.total_days().alias('gap')
        ).filter(pl.col('gap') > max_latest_date_regression_days)
        stats['latest_date_regression_codes'] = regressed.height
        if regressed.height:
            stats['max_latest_date_regression_days'] = int(
                cast(int, regressed['gap'].max()))

        if stats['event_drop_rows'] > max_event_drop_rows:
            stats['violations'].append(
                f'分红事件将减少 {stats["event_drop_rows"]} 行（阈值 {max_event_drop_rows}）')
        if stats['event_drop_codes'] > max_event_drop_codes:
            stats['violations'].append(
                f'{stats["event_drop_codes"]} 只票的分红事件减少（阈值 {max_event_drop_codes}）')
        if regressed.height:
            stats['violations'].append(
                f'{regressed.height} 只票最新除权日倒退，最大 '
                f'{stats["max_latest_date_regression_days"]} 天'
                f'（阈值 {max_latest_date_regression_days} 天）')

    if (snapshot_factors is not None and not snapshot_factors.is_empty()
            and not factors.is_empty()):
        snap_last = (snapshot_factors.sort('trade_date').group_by('ts_code')
                     .agg(pl.col('qfq_factor').last().alias('snap_qfq'),
                          pl.col('hfq_factor').last().alias('snap_hfq')))
        remote_last = (factors.sort('trade_date').group_by('ts_code')
                       .agg(pl.col('qfq_factor').last().alias('remote_qfq'),
                            pl.col('hfq_factor').last().alias('remote_hfq')))
        compared = snap_last.join(remote_last, on='ts_code', how='inner')
        mismatch = compared.filter(
            ((pl.col('snap_qfq') - pl.col('remote_qfq')).abs() > 1e-6)
            | ((pl.col('snap_hfq') - pl.col('remote_hfq')).abs() > 1e-6))
        stats['factor_mismatch_codes'] = mismatch.height
        if mismatch.height > max_factor_mismatch_codes:
            stats['violations'].append(
                f'{mismatch.height} 只票因子末值不一致（阈值 {max_factor_mismatch_codes}）')

    stats['ok'] = not stats['violations']
    return stats
