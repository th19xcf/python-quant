#!/usr/bin/env python3

r"""行业 PIT 逐日覆盖率只读探针（P1 #14 / G-091）。

只读，不写任何数据文件。回答四个问题：

1. ``meta/industry_pit`` 的覆盖率按什么口径算，16.8% 从哪来；
2. 哪些年份 / 月份在当日活跃标的口径下仍低于阈值；
3. 现有各来源分别还能补多少「标的×月」缺口、精度与成本如何；
4. 剩余缺口为什么补不了，以及「补到 ≥90%」还差什么。

用法::

    python -m src.data.industry_pit_probe
    python -m src.data.industry_pit_probe --store-root data/local_store
    python -m src.data.industry_pit_probe --json > /tmp/industry_pit_probe.json
    python -m src.data.industry_pit_probe --period-start 2010-01-04 --threshold 0.9

缺 ``meta/industry_pit/industry_pit_sw.parquet`` 或 ``meta/stock_basic.parquet``
时返回 ``status=requires_data``（退出码 3），并列出缺件路径；不会用当前快照
回填历史，也不会创建任何文件。
"""

from __future__ import annotations

import argparse
import json
import sys
from bisect import bisect_right
from calendar import monthrange
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any, Iterable

import polars as pl

from src.data.local_store.paths import default_store_root

PIT_REL = Path('meta/industry_pit/industry_pit_sw.parquet')
MANIFEST_REL = Path('meta/industry_pit/manifest.json')
COVERAGE_REL = Path('meta/industry_pit/industry_pit_sw_coverage.json')
CHANGE_REL = Path('meta/industry_pit/industry_change_pit.parquet')
RECENT_REL = Path('meta/industry_pit/industry_snapshot_recent.parquet')
TDX_HISTORY_REL = Path('meta/industry/industry_history.parquet')
CONCEPT_REL = Path('meta/concept_members.parquet')
REGION_REL = Path('meta/region_members.parquet')
STOCK_BASIC_REL = Path('meta/stock_basic.parquet')
SESSION_LEDGER_REL = Path('meta/trading_calendar/session_ledger.parquet')

DEFAULT_PERIOD_START = date(2010, 1, 4)
DEFAULT_THRESHOLD = 0.90
SW2003_EFFECTIVE_UNTIL = date(2014, 2, 20)


@dataclass(frozen=True)
class Interval:
    """一条行业归属区间；``out`` 为空表示开放区间。"""

    start: date
    end: date | None
    label: str | None


def _read_optional(path: Path, columns: Iterable[str] | None = None,
                   ) -> pl.DataFrame | None:
    """文件存在才读；不存在返回 ``None``，读取异常原样抛出。"""
    if not path.is_file():
        return None
    return pl.read_parquet(str(path), columns=list(columns) if columns else None)


def _cast_date(frame: pl.DataFrame, name: str) -> pl.DataFrame:
    if name not in frame.columns:
        return frame
    return frame.with_columns(pl.col(name).cast(pl.Date, strict=False).alias(name))


def _label_column(frame: pl.DataFrame) -> str | None:
    for name in ('industry_l1_name', 'industry_l1', 'industry_name'):
        if name in frame.columns:
            return name
    return None


def _intervals_by_code(frame: pl.DataFrame, *, start_col: str,
                       end_col: str, label_col: str) -> dict[str, list[Interval]]:
    """按标的整理区间，供逐日二分查询。"""
    out: dict[str, list[Interval]] = {}
    cols = [c for c in ('ts_code', start_col, end_col, label_col) if c in frame.columns]
    if not {'ts_code', start_col, label_col}.issubset(cols):
        return out
    picked = frame.select(cols).sort(['ts_code', start_col])
    for row in picked.iter_rows(named=True):
        code = row['ts_code']
        if not code:
            continue
        end = row.get(end_col)
        out.setdefault(str(code), []).append(
            Interval(row[start_col], end if isinstance(end, date) else None,
                     row.get(label_col)))
    return out


def _active_codes(basic: pl.DataFrame, day: date) -> set[str]:
    """当日按 ``list_date`` / ``delist_date`` 判定在市（含当日）的标的。"""
    frame = basic
    if 'list_date' in frame.columns and 'delist_date' in frame.columns:
        frame = frame.filter(
            pl.col('list_date').is_not_null()
            & (pl.col('list_date') <= day)
            & (pl.col('delist_date').is_null() | (pl.col('delist_date') >= day))
        )
    elif 'list_date' in frame.columns:
        frame = frame.filter(
            pl.col('list_date').is_not_null() & (pl.col('list_date') <= day))
    return set(frame['ts_code'].to_list())


def _labels_at(intervals: dict[str, list[Interval]], day: date,
               codes: Iterable[str], *, inclusive: bool) -> set[str]:
    """按区间取当日有非空标签的标的。

    ``inclusive=True`` 用表内权威语义 ``in_date <= day <= out_date``；
    ``inclusive=False`` 复现旧读侧 ``out_date > day`` 的边界写法（2026-12-20
    已修为 ``>=``），仅用于量化旧写法会少算多少。
    """
    covered: set[str] = set()
    for code in codes:
        items = intervals.get(code)
        if not items:
            continue
        starts = [item.start for item in items]
        index = bisect_right(starts, day) - 1
        if index < 0:
            continue
        item = items[index]
        if item.label is None or item.label == '':
            continue
        if item.end is None:
            covered.add(code)
        elif inclusive and item.end >= day:
            covered.add(code)
        elif not inclusive and item.end > day:
            covered.add(code)
    return covered


def _month_ends(start: date, end: date) -> list[date]:
    out: list[date] = []
    year, month = start.year, start.month
    while (year, month) <= (end.year, end.month):
        out.append(date(year, month, monthrange(year, month)[1]))
        month += 1
        if month > 12:
            year, month = year + 1, 1
    return out


def _session_dates(root: Path) -> list[date]:
    """交易日序列；日历不可用时返回空，由调用方退回月末自然日。

    ``session_ledger.parquet`` 只记例外日（1991 深市周六开市、节假日休市等），
    不是全量日历：直接按 ``status='session'`` 取样只会得到 58 个例外日，
    月末快照会全部落到 1993-01-03 单点（2026-12-22 实测）。故改走
    ``trading_calendar.get_calendar``，它已合并台账例外与官方未来日历。
    """
    try:
        from src.data.trading_calendar import get_calendar  # noqa: PLC0415
        return list(get_calendar(root).dates)
    except (OSError, RuntimeError, ValueError, TypeError):
        return []


def _month_snapshot_days(month_ends: list[date],
                         sessions: list[date]) -> list[tuple[date, date]]:
    """月末快照取「该月最后一个交易日」；无台账时退回月末自然日。"""
    if not sessions:
        return [(day, day) for day in month_ends]
    out: list[tuple[date, date]] = []
    for month_end in month_ends:
        index = bisect_right(sessions, month_end) - 1
        out.append((month_end, sessions[index] if index >= 0 else month_end))
    return out


def _ratio(covered: int, total: int) -> float | None:
    return round(covered / total, 4) if total else None


def _pct(value: float | None) -> str:
    return 'n/a' if value is None else f'{value:.2%}'


def _load_codes(path: Path) -> set[str]:
    """读规格代码清单：JSON 数组或每行一个代码。"""
    text = path.read_text(encoding='utf-8')
    stripped = text.lstrip()
    if stripped.startswith('['):
        raw = json.loads(stripped)
        values = [str(item) for item in raw]
    else:
        values = [line.strip() for line in text.splitlines()]
    return {value for value in values if value and not value.startswith('#')}


def _coverage_snapshot(intervals: dict[str, list[Interval]],
                       basic: pl.DataFrame, day: date) -> dict[str, Any]:
    active = _active_codes(basic, day)
    inclusive = _labels_at(intervals, day, active, inclusive=True)
    exclusive = _labels_at(intervals, day, active, inclusive=False)
    return {
        'date': day.isoformat(),
        'active': len(active),
        'covered': len(inclusive),
        'ratio': _ratio(len(inclusive), len(active)),
        # 旧读侧 `out_date > day` 在区间末日少算的标的数（已修为 >=）
        'legacy_exclusive_missing': len(inclusive - exclusive),
    }


def _daily_coverage(intervals: dict[str, list[Interval]],
                    basic: pl.DataFrame, sessions: list[date]) -> dict[str, Any]:
    """逐交易日统计「当日活跃但无 L1 名称」的天数与标的×日数。"""
    missing_days = 0
    missing_code_days = 0
    first_missing: str | None = None
    sample: list[dict[str, str]] = []
    for day in sessions:
        active = _active_codes(basic, day)
        covered = _labels_at(intervals, day, active, inclusive=True)
        missing = active - covered
        if not missing:
            continue
        missing_days += 1
        missing_code_days += len(missing)
        if first_missing is None:
            first_missing = day.isoformat()
            sample = [{'date': day.isoformat(), 'ts_code': code}
                      for code in sorted(missing)[:10]]
    return {
        'days': len(sessions),
        'covered_days': len(sessions) - missing_days,
        'missing_days': missing_days,
        'first_missing_day': first_missing,
        'missing_code_days': missing_code_days,
        'ratio': _ratio(len(sessions) - missing_days, len(sessions)),
        'sample': sample,
        'note': '仅在显式 --daily 时计算；逐日遍历，耗时高于月末快照',
    }


def _annual_coverage(intervals: dict[str, list[Interval]], basic: pl.DataFrame,
                     start_year: int, end_year: int) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for year in range(start_year, end_year + 1):
        snap = _coverage_snapshot(intervals, basic, date(year, 12, 31))
        snap['year'] = year
        rows.append(snap)
    return rows


def _monthly_coverage(intervals: dict[str, list[Interval]],
                      basic: pl.DataFrame, month_ends: list[date],
                      sessions: list[date]) -> tuple[list[dict[str, Any]], list[tuple[str, date]]]:
    rows: list[dict[str, Any]] = []
    gaps: list[tuple[str, date]] = []
    for month_end, snapshot_day in _month_snapshot_days(month_ends, sessions):
        snap = _coverage_snapshot(intervals, basic, snapshot_day)
        snap['month'] = month_end.strftime('%Y-%m')
        rows.append(snap)
        active = _active_codes(basic, snapshot_day)
        covered = _labels_at(intervals, snapshot_day, active, inclusive=True)
        gaps.extend((code, snapshot_day) for code in sorted(active - covered))
    return rows, gaps


def _gap_reasons(gaps: list[tuple[str, date]],
                 intervals: dict[str, list[Interval]]) -> dict[str, Any]:
    counts: dict[str, int] = {}
    samples: dict[str, list[dict[str, str]]] = {}

    def _hit(reason: str, code: str, day: date) -> None:
        counts[reason] = counts.get(reason, 0) + 1
        bucket = samples.setdefault(reason, [])
        if len(bucket) < 5:
            bucket.append({'ts_code': code, 'date': day.isoformat()})

    for code, day in gaps:
        items = intervals.get(code)
        if not items:
            _hit('code_absent_from_sw', code, day)
            continue
        if day < items[0].start:
            _hit('before_first_sw_record', code, day)
            continue
        starts = [item.start for item in items]
        index = bisect_right(starts, day) - 1
        item = items[index]
        if item.end is not None and item.end < day:
            _hit('between_intervals', code, day)
        elif item.label is None or item.label == '':
            _hit('label_null_in_source', code, day)
        else:
            _hit('unclassified', code, day)
    return {
        'counts': dict(sorted(counts.items(), key=lambda pair: -pair[1])),
        'samples': samples,
        'total': len(gaps),
    }


def _gap_frame(gaps: list[tuple[str, date]]) -> pl.DataFrame:
    return pl.DataFrame(
        {'ts_code': [code for code, _ in gaps],
         'day': [day for _, day in gaps]},
        schema={'ts_code': pl.String, 'day': pl.Date},
    )


def _count_fillable(gaps: pl.DataFrame, frame: pl.DataFrame | None, *,
                    code_col: str, start_col: str, end_col: str,
                    label_col: str) -> tuple[int, int]:
    """来源区间能覆盖的缺口「标的×月」数与标的数。"""
    if frame is None or frame.is_empty() or gaps.is_empty():
        return 0, 0
    required = {code_col, start_col, end_col, label_col}
    if not required.issubset(frame.columns):
        return 0, 0
    picked = frame.select([
        pl.col(code_col).alias('ts_code'),
        pl.col(start_col).cast(pl.Date, strict=False).alias('src_start'),
        pl.col(end_col).cast(pl.Date, strict=False).alias('src_end'),
        pl.col(label_col).alias('src_label'),
    ]).filter(pl.col('src_label').is_not_null() & (pl.col('src_label') != ''))
    joined = gaps.join(picked, on='ts_code', how='inner').filter(
        (pl.col('src_start') <= pl.col('day'))
        & (pl.col('src_end').is_null() | (pl.col('src_end') >= pl.col('day')))
    ).unique(subset=['ts_code', 'day'])
    return joined.height, joined['ts_code'].n_unique()


def _count_exact_snapshot(gaps: pl.DataFrame, frame: pl.DataFrame | None, *,
                          code_col: str, day_col: str, label_col: str,
                          level_col: str | None = None) -> tuple[int, int]:
    """只按快照日精确命中（适用于无区间的日快照）。"""
    if frame is None or frame.is_empty() or gaps.is_empty():
        return 0, 0
    if level_col and level_col in frame.columns:
        frame = frame.filter(pl.col(level_col) == 'L1')
    required = {code_col, day_col, label_col}
    if not required.issubset(frame.columns):
        return 0, 0
    picked = frame.select([
        pl.col(code_col).alias('ts_code'),
        pl.col(day_col).cast(pl.Date, strict=False).alias('day'),
        pl.col(label_col).alias('src_label'),
    ]).filter(pl.col('src_label').is_not_null() & (pl.col('src_label') != ''))
    joined = gaps.join(picked, on=['ts_code', 'day'], how='inner').unique(
        subset=['ts_code', 'day'])
    return joined.height, joined['ts_code'].n_unique()


def _date_range(frame: pl.DataFrame | None, columns: Iterable[str]) -> list[str] | None:
    if frame is None or frame.is_empty():
        return None
    lows: list[date] = []
    highs: list[date] = []
    for name in columns:
        if name not in frame.columns:
            continue
        values = [v for v in frame[name].to_list()
                  if isinstance(v, date) and v.year < 2100]
        if values:
            lows.append(min(values))
            highs.append(max(values))
    if not lows or not highs:
        return None
    return [min(lows).isoformat(), max(highs).isoformat()]


def _provenance() -> list[dict[str, str]]:
    """行业相关表的产出方与粒度（只登记代码事实，不写数据）。"""
    return [
        {
            'table': 'meta/industry_pit/industry_pit_sw.parquet',
            'produced_by': 'src/data/industry_pit.py::build',
            'schedule': ('tools/daily_update.py::_step_industry_pit（月频门控；'
                         '契约滞后超阈值时周频补建；需 --allow-remote-industry-pit）'),
            'granularity': 'in_date 生效日区间；out_date=下一条 in_date-1，'
                           '开放区间写 is_open_ended + 哨兵 9999-12-31',
        },
        {
            'table': 'meta/industry_pit/industry_snapshot_recent.parquet',
            'produced_by': 'src/data/quality/extended_builders.py::build_industry_pit',
            'schedule': '日更快照派生（非正式 PIT，禁止 as-of 早于首份快照回溯）',
            'granularity': '近期日快照变更点；只有 2026-11-03 起窗口',
        },
        {
            'table': 'meta/industry/industry_history.parquet',
            'produced_by': 'src/data/industry.py::build_snapshot',
            'schedule': 'tools/daily_update.py::_step_industry（按 as_of 追加）',
            'granularity': '通达信 T 代码树逐日快照；只向前累积',
        },
        {
            'table': 'meta/industry_pit/industry_change_pit.parquet',
            'produced_by': ('tools/_oneshot/backfill_reference_history.py::collect_industry'
                            '（巨潮事件；industry_pit.py 只读用于校验）'),
            'schedule': '人工/一次性补采，非常驻日更',
            'granularity': '巨潮变更事件区间；与申万同源交叉，不是独立分类事实表',
        },
        {
            'table': 'meta/concept_members.parquet / meta/region_members.parquet',
            'produced_by': 'tools/fetch_sector_members.py',
            'schedule': '日更快照（人工首次全量）',
            'granularity': '单时点板块成分；源端无历史，只从首次运行日起累积',
        },
    ]


def _source_estimates(root: Path, gaps: pl.DataFrame,
                      pit: pl.DataFrame) -> list[dict[str, Any]]:
    """逐来源给可补缺口估计；只有能覆盖缺口的来源才计正数。"""
    out: list[dict[str, Any]] = []

    def _add(**kwargs: Any) -> None:
        out.append(kwargs)

    _add(
        key='sw_official',
        label='申万官方分类变动历史（SwClass2021）',
        path=PIT_REL.as_posix(),
        present=(root / PIT_REL).is_file(),
        granularity='区间（in_date 生效日）',
        rows=pit.height,
        date_range=_date_range(pit, ('in_date', 'out_date')),
        fillable_gap_cells=0,
        fillable_codes=0,
        can_restore_history=True,
        precision='生效日级（PIT 权威）',
        cost='1 次 HTTP + build/validate（分钟级，已接月更）',
        reason='已是正式表本身；缺口在源端无记录，重复抓取不能新增',
        independent=False,
    )

    change = _read_optional(root / CHANGE_REL)
    change_cells, change_codes = _count_fillable(
        gaps, change, code_col='ts_code', start_col='effective_date',
        end_col='end_date', label_col='industry_name')
    _add(
        key='cninfo_change_pit',
        label='巨潮申万行业变更事件（industry_change_pit）',
        path=CHANGE_REL.as_posix(),
        present=change is not None,
        granularity='区间（effective_date）',
        rows=None if change is None else change.height,
        date_range=_date_range(change, ('effective_date', 'end_date')),
        fillable_gap_cells=change_cells,
        fillable_codes=change_codes,
        can_restore_history=True,
        precision='变更事件级；与申万表同源交叉，非独立证据',
        cost='逐代码 API（约 5.5k 次，限流/封禁风险高）',
        reason=('能覆盖部分缺口' if change_cells else
                '本地表无缺口区间记录；且与正式表同源，不能证明独立'),
        independent=False,
    )

    recent = _read_optional(root / RECENT_REL)
    recent_cells, recent_codes = _count_fillable(
        gaps, recent, code_col='ts_code', start_col='effective_date',
        end_col='end_date', label_col='industry_name')
    _add(
        key='tdx_recent_snapshot',
        label='通达信近期快照视图（industry_snapshot_recent）',
        path=RECENT_REL.as_posix(),
        present=recent is not None,
        granularity='近期日快照区间（非正式 PIT）',
        rows=None if recent is None else recent.height,
        date_range=_date_range(recent, ('effective_date', 'end_date')),
        fillable_gap_cells=recent_cells,
        fillable_codes=recent_codes,
        can_restore_history=False,
        precision='快照日级；禁止 as-of 早于首份快照回溯',
        cost='本地零成本（由 6 份日快照派生）',
        reason='只有 2026-11 起的近期窗口，不能补历史',
        independent=True,
    )

    history = _read_optional(root / TDX_HISTORY_REL)
    history_cells, history_codes = _count_exact_snapshot(
        gaps, history, code_col='code', day_col='as_of', label_col='industry_l1')
    _add(
        key='tdx_daily_snapshot',
        label='通达信日快照（industry_history）',
        path=TDX_HISTORY_REL.as_posix(),
        present=history is not None,
        granularity='逐日快照（as_of）',
        rows=None if history is None else history.height,
        date_range=_date_range(history, ('as_of',)),
        fillable_gap_cells=history_cells,
        fillable_codes=history_codes,
        can_restore_history=False,
        precision='快照日级；早于 2026-11-03 无层',
        cost='本地零成本（tdxhy.cfg 解析，秒级）',
        reason='只向前累积，历史行业归属不存在',
        independent=True,
    )

    for key, rel, label in (
        ('concept_members', CONCEPT_REL, '概念板块成分快照'),
        ('region_members', REGION_REL, '地域板块成分快照'),
    ):
        frame = _read_optional(root / rel)
        _add(
            key=key,
            label=label,
            path=rel.as_posix(),
            present=frame is not None,
            granularity='单时点快照（in_date/out_date 仅首见/末见）',
            rows=None if frame is None else frame.height,
            date_range=_date_range(frame, ('in_date', 'out_date', 'snapshot_date')),
            fillable_gap_cells=0,
            fillable_codes=0,
            can_restore_history=False,
            precision='非行业分类，不能替代申万一级',
            cost='全量分页约 213 请求（单连接串行）',
            reason='概念/地域不是行业分类；且源端无历史，只从首次运行日起累积',
            independent=True,
        )

    null_names = pit.filter(
        pl.col('industry_l1_name').is_null()
        | (pl.col('industry_l1_name') == '')
    ) if 'industry_l1_name' in pit.columns else pl.DataFrame()
    sw2003_rows = null_names.filter(
        pl.col('in_date') <= SW2003_EFFECTIVE_UNTIL).height if (
            not null_names.is_empty() and 'in_date' in null_names.columns) else 0
    _add(
        key='sw2003_l1_transcript',
        label='申万 2003 版一级名称标准文档转录',
        path='_staging/industry_pit_20261112/raw/sw2003_l1_tree_*.json',
        present=sw2003_rows > 0,
        granularity='静态名称表（23 个一级行业）',
        rows=sw2003_rows,
        date_range=[None, SW2003_EFFECTIVE_UNTIL.isoformat()],
        fillable_gap_cells=0,
        fillable_codes=0,
        can_restore_history=False,
        precision='只补 L1 名称；L2/L3 名称无机器可读源',
        cost='静态文件零成本，已由 build 消费',
        reason='表内仍为空名称的行数即剩余可补 L1；L2/L3 无法补',
        independent=False,
    )
    return out


def _wiring(project_root: Path) -> dict[str, Any]:
    path = project_root / 'tools' / 'daily_update.py'
    text = path.read_text(encoding='utf-8') if path.is_file() else ''
    return {
        'step_present': 'industry_pit_monthly' in text,
        'remote_gate_present': 'allow-remote-industry-pit' in text,
        'catch_up_present': 'industry_pit_lag_catchup' in text,
        'default_enabled': False,
        'note': ('日更步骤已接，但默认需要 --allow-remote-industry-pit；'
                 '未开时跳过，不是链路未接'),
    }


def _conclusion(payload: dict[str, Any], threshold: float) -> dict[str, Any]:
    coverage = payload['coverage']
    start = coverage['start_snapshot']
    annual = coverage['annual']
    monthly = coverage['monthly']
    active_ok = bool(annual) and all(
        row['ratio'] is not None and row['ratio'] >= threshold for row in annual)
    all_code_ratio = start['all_codes_ratio']
    active_start_ratio = start['active_ratio']
    denominator_artifact = (
        all_code_ratio is not None and active_start_ratio is not None
        and all_code_ratio < threshold <= active_start_ratio
    )
    monthly_ok = bool(monthly) and all(
        row['ratio'] is not None and row['ratio'] >= threshold for row in monthly)
    data_missing = not (active_ok and monthly_ok)
    if denominator_artifact and not data_missing:
        verdict = 'denominator_artifact'
    elif denominator_artifact and data_missing:
        verdict = 'denominator_artifact_plus_residual_gap'
    elif data_missing:
        verdict = 'real_data_gap'
    else:
        verdict = 'covered'
    fillable = sum(
        int(item['fillable_gap_cells'] or 0) for item in payload['sources'])
    if data_missing:
        months = payload['coverage']['missing_months']
        reasons = payload['gap_reasons']['counts']
        remaining = [
            f'{len(months)} 个月低于 {threshold:.0%}；首个 {months[0]["month"]}'
            if months else '年度覆盖率未全达阈值',
            f'缺口原因分布 {reasons}',
            f'现有来源最多覆盖 {fillable} 个「标的×月」缺口',
        ]
    else:
        remaining = ['已达阈值；剩余为源端无记录、退市股不保证、2003 版 L2/L3 名称无源']
    return {
        'verdict': verdict,
        'is_data_missing': data_missing,
        'is_pipeline_unwired': not payload['wiring']['step_present'],
        'denominator_artifact': denominator_artifact,
        'headline_16_8_explained_by': (
            'fixed-at-start 分母用了规格内全部代码，包含当日尚未上市、'
            '本就没有行业归属的标的' if denominator_artifact else
            '以实测为准：见 coverage.start_snapshot 与 annual'),
        'meets_90pct': not data_missing,
        'remaining_for_90pct': remaining,
    }


def probe(store_root: Path | str, *,
          period_start: date = DEFAULT_PERIOD_START,
          threshold: float = DEFAULT_THRESHOLD,
          as_of: date | None = None,
          history_start: date | None = None,
          codes: Iterable[str] | None = None,
          daily: bool = False) -> dict[str, Any]:
    """执行只读探测，返回可直接 JSON 序列化的结果。"""
    root = Path(store_root)
    as_of = as_of or date.today()
    missing: list[str] = []
    pit_path = root / PIT_REL
    basic_path = root / STOCK_BASIC_REL
    pit = _read_optional(pit_path)
    basic = _read_optional(basic_path)
    if pit is None:
        missing.append(PIT_REL.as_posix())
    if basic is None:
        missing.append(STOCK_BASIC_REL.as_posix())
    if pit is None or basic is None:
        return {
            'status': 'requires_data',
            'requires_data': missing,
            'store_root': str(root),
            'generated_at': datetime.now().isoformat(timespec='seconds'),
            'message': '缺正式 PIT 表或股票名录；本机补齐后再跑，探针不写任何数据',
            'inputs': {
                'industry_pit_sw': pit is not None,
                'stock_basic': basic is not None,
            },
            'sources': _source_estimates(root, pl.DataFrame(
                schema={'ts_code': pl.String, 'day': pl.Date}),
                pit if pit is not None else pl.DataFrame(
                    schema={'ts_code': pl.String, 'in_date': pl.Date,
                            'out_date': pl.Date, 'industry_l1_name': pl.String})),
            'provenance': _provenance(),
            'wiring': _wiring(Path(__file__).resolve().parents[2]),
        }

    pit = _cast_date(pit, 'in_date')
    pit = _cast_date(pit, 'out_date')
    basic = _cast_date(basic, 'list_date')
    basic = _cast_date(basic, 'delist_date')
    label_col = _label_column(pit)
    if label_col is None:
        missing.append(f'{PIT_REL.as_posix()} 缺 industry_l1_name/industry_l1/industry_name')
        return {
            'status': 'requires_data',
            'requires_data': missing,
            'store_root': str(root),
            'generated_at': datetime.now().isoformat(timespec='seconds'),
            'message': 'PIT 表没有可用于覆盖判定的行业标签列',
        }
    if label_col != 'industry_l1_name':
        pit = pit.with_columns(pl.col(label_col).alias('industry_l1_name'))

    intervals = _intervals_by_code(
        pit, start_col='in_date', end_col='out_date', label_col='industry_l1_name')
    all_codes = set(codes) if codes is not None else set(basic['ts_code'].to_list())
    start_active = _active_codes(basic, period_start)
    start_covered = _labels_at(intervals, period_start, all_codes, inclusive=True)
    start_active_covered = _labels_at(
        intervals, period_start, start_active, inclusive=True)

    # 默认从回测起点起算（与既有 2010–2026 分年口径一致）；要看更早历史用
    # --history-start 显式指定，避免 1990 年代源端稀疏把结论淹没。
    history_start = history_start or period_start
    month_ends = _month_ends(history_start, as_of)
    # 只保留 as_of 及以前的 session：日历尾部含官方/临时未来交易日，
    # 逐日口径把未来日算进去会虚增缺失天数。
    sessions = [day for day in _session_dates(root) if day <= as_of]
    monthly, gaps = _monthly_coverage(intervals, basic, month_ends, sessions)
    annual = _annual_coverage(intervals, basic, history_start.year, as_of.year)
    gap_df = _gap_frame(gaps)

    missing_years = [
        {'year': row['year'], 'ratio': row['ratio'],
         'active': row['active'], 'covered': row['covered']}
        for row in annual
        if row['ratio'] is not None and row['ratio'] < threshold
    ]
    missing_months = [
        {'month': row['month'], 'ratio': row['ratio'],
         'active': row['active'], 'covered': row['covered']}
        for row in monthly
        if row['ratio'] is not None and row['ratio'] < threshold
    ]
    total_active = sum(row['active'] for row in monthly)
    total_covered = sum(row['covered'] for row in monthly)
    payload: dict[str, Any] = {
        'status': 'ok',
        'requires_data': [],
        'store_root': str(root),
        'generated_at': datetime.now().isoformat(timespec='seconds'),
        'definitions': {
            'start_snapshot_all_codes': (
                '分母=代码清单（默认 stock_basic 全量，可用 --codes-file 传规格清单）；'
                '分子=period_start 当日区间生效且 industry_l1_name 非空的代码。'
                '16.8%（901/5,352）即此口径，分母含当日未上市、本无行业归属的代码'),
            'start_snapshot_active': (
                '分母=period_start 当日 list_date<=day<=delist_date 的代码；'
                '代表当日真实可交易标的的行业覆盖率'),
            'annual_active': '每年 12-31 按当日活跃代码统计，口径同 start_snapshot_active',
            'monthly_active': (
                '每月最后一个交易日（无交易日台账时退回月末自然日）按当日活跃代码统计；'
                '缺失月份=覆盖率低于阈值'),
            'cell': '「标的×月」一格；gap=当日活跃但无有效 L1 名称',
            'daily': ('可选 --daily：按交易日台账逐日遍历，统计缺失天数与'
                      '「标的×日」缺口；无台账时跳过'),
            'boundary': (
                '本探针按表内权威语义 in_date<=day<=out_date 计覆盖；'
                '读侧已于 2026-12-20 统一为 out_date>=day，'
                'legacy_reader_boundary 仅保留旧 > 写法的差值'),
            'sources': (
                '可补估计=来源区间能覆盖的 gap 格数；同源交叉不计独立证据，'
                '日快照/概念/地域只向前累积，历史补 0'),
        },
        'inputs': {
            'industry_pit_sw': True,
            'stock_basic': True,
            'trading_calendar': bool(sessions),
            'manifest': (root / MANIFEST_REL).is_file(),
            'coverage': (root / COVERAGE_REL).is_file(),
        },
        'coverage': {
            'universe_source': ('codes_file' if codes is not None
                                else 'meta/stock_basic.parquet 全量'),
            'start_snapshot': {
                'date': period_start.isoformat(),
                'all_codes': len(all_codes),
                'all_codes_covered': len(start_covered),
                'all_codes_ratio': _ratio(len(start_covered), len(all_codes)),
                'active': len(start_active),
                'active_covered': len(start_active_covered),
                'active_ratio': _ratio(
                    len(start_active_covered), len(start_active)),
            },
            'annual': annual,
            'monthly': monthly,
            'missing_years': missing_years,
            'missing_months': missing_months,
            'monthly_total': {
                'active': total_active,
                'covered': total_covered,
                'ratio': _ratio(total_covered, total_active),
            },
            'gap_summary': {
                'cells': len(gaps),
                'codes': len({code for code, _ in gaps}),
                'first': gaps[0][1].isoformat() if gaps else None,
                'last': gaps[-1][1].isoformat() if gaps else None,
            },
            'legacy_reader_boundary': {
                'exclusive_missing_cells': sum(
                    row['legacy_exclusive_missing'] for row in monthly),
                'note': ('旧读侧 out_date>day 会少算区间末日；2026-12-20 已修为 '
                         'out_date>=day，此处仅留作回归度量'),
            },
            'daily': _daily_coverage(intervals, basic, sessions) if daily else None,
        },
        'sources': _source_estimates(root, gap_df, pit),
        'gap_reasons': _gap_reasons(gaps, intervals),
        'provenance': _provenance(),
        'wiring': _wiring(Path(__file__).resolve().parents[2]),
    }
    payload['conclusion'] = _conclusion(payload, threshold)
    return payload


def _render_text(payload: dict[str, Any]) -> str:
    """把探测结果渲染成供人直接判读的短文本。"""
    lines: list[str] = [
        f"行业 PIT 覆盖率探针（只读） status={payload['status']}",
        f"store_root={payload['store_root']} generated_at={payload['generated_at']}",
    ]
    if payload['status'] != 'ok':
        lines.append(f"requires_data={payload.get('requires_data')}")
        lines.append(payload.get('message', ''))
        for source in payload.get('sources', []):
            lines.append(
                f"  - {source['key']}: present={source['present']} "
                f"can_restore_history={source['can_restore_history']}")
        return '\n'.join(lines)

    cov = payload['coverage']
    start = cov['start_snapshot']
    lines += [
        '',
        '[1] 覆盖率口径',
        f"  固定起始日（全代码口径）: {start['all_codes_covered']}/"
        f"{start['all_codes']} = {_pct(start['all_codes_ratio'])}  <- 16.8% 同口径",
        f"  固定起始日（当日活跃） : {start['active_covered']}/"
        f"{start['active']} = {_pct(start['active_ratio'])}",
        f"  月末活跃合计           : {cov['monthly_total']['covered']}/"
        f"{cov['monthly_total']['active']} = "
        f"{_pct(cov['monthly_total']['ratio'])}",
        f"  年度最低               : "
        f"{_pct(min((row['ratio'] for row in cov['annual'] if row['ratio'] is not None), default=None))}",
        f"  代码清单来源           : {cov['universe_source']}",
        f"  旧 out_date>day 少算（已修）: "
        f"{cov['legacy_reader_boundary']['exclusive_missing_cells']} 个「标的×月」",
    ]
    if cov.get('daily'):
        daily = cov['daily']
        lines.append(
            f"  逐日（交易日）         : {daily['covered_days']}/{daily['days']} 天，"
            f"缺 {daily['missing_days']} 天 / {daily['missing_code_days']} 个「标的×日」")
    lines += [
        '',
        f"[2] 低于阈值的年份: {cov['missing_years'] or '无'}",
        f"[3] 低于阈值的月份数: {len(cov['missing_months'])}"
        f"（前 20: {cov['missing_months'][:20]}）",
        f"    缺口合计 {cov['gap_summary']['cells']} 个「标的×月」 / "
        f"{cov['gap_summary']['codes']} 只 / "
        f"{cov['gap_summary']['first']}~{cov['gap_summary']['last']}",
        '',
        '[4] 各来源可补估计',
    ]
    for source in payload['sources']:
        lines.append(
            f"  - {source['key']}: present={source['present']} "
            f"rows={source['rows']} fillable_gap_cells={source['fillable_gap_cells']} "
            f"can_restore_history={source['can_restore_history']}")
        lines.append(f"    {source['reason']}")
    reasons = payload['gap_reasons']
    lines += ['', f"[5] 无法补齐原因: {reasons['counts'] or '无'}"]
    conclusion = payload['conclusion']
    lines += [
        '',
        '[6] 结论',
        f"  判定: {conclusion['verdict']}",
        f"  16.8% 归因: {conclusion['headline_16_8_explained_by']}",
        f"  数据缺件={conclusion['is_data_missing']} "
        f"链路未接={conclusion['is_pipeline_unwired']} "
        f"已达90%={conclusion['meets_90pct']}",
        f"  还差: {conclusion['remaining_for_90pct']}",
    ]
    return '\n'.join(lines)


def main(argv: list[str] | None = None) -> int:
    """命令行入口；``--json`` 输出机器可读结果。"""
    parser = argparse.ArgumentParser(description='行业 PIT 逐日覆盖率只读探针')
    parser.add_argument('--store-root', default=None)
    parser.add_argument('--period-start', default=DEFAULT_PERIOD_START.isoformat())
    parser.add_argument('--history-start', default=None)
    parser.add_argument('--threshold', type=float, default=DEFAULT_THRESHOLD)
    parser.add_argument('--as-of', default=None)
    parser.add_argument(
        '--codes-file', default=None,
        help='规格代码清单（JSON 数组或每行一个）；用于精确复现 16.8%% 的分母')
    parser.add_argument('--daily', action='store_true',
                        help='额外按交易日逐日统计（无交易日台账时跳过）')
    parser.add_argument('--json', action='store_true')
    args = parser.parse_args(argv)

    store_root = Path(args.store_root) if args.store_root else default_store_root()
    payload = probe(
        store_root,
        period_start=date.fromisoformat(args.period_start),
        threshold=args.threshold,
        as_of=date.fromisoformat(args.as_of) if args.as_of else None,
        history_start=date.fromisoformat(args.history_start)
        if args.history_start else None,
        codes=_load_codes(Path(args.codes_file)) if args.codes_file else None,
        daily=args.daily,
    )
    if args.json:
        sys.stdout.write(json.dumps(payload, ensure_ascii=False,
                                    indent=2, default=str) + '\n')
    else:
        sys.stdout.write(_render_text(payload) + '\n')
    return 0 if payload['status'] == 'ok' else 3


if __name__ == '__main__':
    raise SystemExit(main())
