#!/usr/bin/env python3

"""``EligibilitySummaryMixin``：静态快照汇总段（纯计算）。

从 ``src.data.quality.clean_set``（门面）拆出的第二步：类体逐字搬移，方法体一行
未改，门面按名再导出，``EligibilityEngine`` 的继承关系与
``tests/test_clean_set.py`` 的方法归属断言不变。宿主只提供数据与判定接口
（``codes`` / ``eligible`` / ``layer_at`` / ``_has_quote`` 等）；本模块不做 IO、
不碰缓存、不写文件。

``_as_date`` 以别名导入门面同语义实现：``src`` 下的 ``def _as_date`` 文件集合被
``tests/test_date_contract.py`` 锁定为 19 份，故实现落在 ``parts.dates``
（``as_date_ordinal``），类体调用点保持原样。
"""

from __future__ import annotations

from datetime import date
from typing import TYPE_CHECKING, Any, Iterable

from src.data.quality.clean_set_parts.dates import as_date_ordinal as _as_date
from src.data.quality.clean_set_parts.eligibility import (
    DATA_TYPES,
    VIEWS,
    VS_FULL_VIEWS,
    CodeInfo,
    ViewTier,
    _pre_1993_break,
)
from src.data.quality.clean_set_parts.reasons import REASON_CATEGORY
from src.data.quality.clean_set_parts.staleness import source_staleness


class EligibilitySummaryMixin:
    """静态快照统计：summary_at 与各统计段助手，由 EligibilityEngine 继承。"""

    if TYPE_CHECKING:
        # 宿主 EligibilityEngine 提供的数据与判定接口；此处只做静态声明，
        # 运行时不产生属性（全部由子类定义），仅供 mypy 检查本 mixin 的引用。
        codes: dict[str, CodeInfo]
        calendar: list[date]
        _calendar_all: tuple[date, ...]
        data_last: date | None
        calendar_latest: date | None

        @property
        def as_of_date(self) -> date: ...

        def eligible(
            self,
            ts_code: str,
            trade_date: str | date | int,
            tier: ViewTier = 'strict',
            *,
            include_suspected_st: bool | None = None,
        ) -> tuple[bool, list[str]]: ...

        def layer_at(self, code: str, trade_date: str | date | None = None) -> str: ...

        def _layer_hits(
            self, code: str, trade_date: str | date | None = None,
        ) -> set[str]: ...

        def _has_quote(self, info: CodeInfo, o: int) -> bool: ...

        def _has_factor(self, info: CodeInfo, o: int) -> bool: ...

        def _st_status(self, info: CodeInfo, o: int) -> bool | None: ...

    def summary_at(self, trade_date: str | date | None = None) -> dict[str, Any]:
        """静态快照统计：三档只数/行数、分层、剔除原因、年份分布。

        各统计段由独立助手按 ``as_of`` 计算（``_summary_membership`` 等），
        本方法只负责按报告口径顺序装配返回字典；全部助手共享同一个
        ``d`` 与同一份代码清单，保证同一份快照同源。
        """
        d = _as_date(trade_date) if trade_date else self.as_of_date
        o = d.toordinal()

        all_codes, view_codes, view_reasons, multi_reason_set = \
            self._summary_membership(d)
        views = self._summary_views(view_codes)
        layers = self._summary_layers(all_codes, d)
        reason_summary = self._summary_reasons(view_reasons)
        vs_full = self._summary_vs_full(view_codes['full'], d)
        matrix = self._summary_intersection_matrix(all_codes, d)
        defect_breakdown = self._summary_defect_breakdown(all_codes, o)
        st_active, st_active_with_quote = self._summary_st_counts(o)
        year_dist = self._summary_year_dist(all_codes, view_codes['strict'])
        universe = self._summary_universe()

        total_rows = sum(i.rows for i in self.codes.values())
        strict_rows = views['strict']['rows']
        return {
            'as_of': str(d),
            'freshness': source_staleness(
                self.data_last, self.calendar_latest,
                self._calendar_all or tuple(self.calendar)),
            'universe': universe,
            'views': views,
            'layers': layers,
            'reasons': reason_summary,
            'vs_full': vs_full,
            'intersection_matrix': matrix,
            'defect_breakdown': defect_breakdown,
            'st_active_at_as_of': st_active,
            'st_active_with_quote_at_as_of': st_active_with_quote,
            'st_intervals_ongoing_codes': sum(
                1 for i in self.codes.values() if i.st_intervals
            ),
            'multi_reason_codes': len(multi_reason_set),
            'strict_year_distribution': year_dist,
            'strict_rows_pct': (strict_rows / total_rows) if total_rows else 0.0,
        }

    # ------------------------------------------------------------------
    # summary_at 的统计段助手：每个助手只算一个统计项，输入同一份 as_of
    # 与代码清单，保证同一份快照同源。
    # ------------------------------------------------------------------
    def _rows_of(self, codes: Iterable[str]) -> int:
        """统计给定代码集合的行情行数合计。"""
        return sum(self.codes[c].rows for c in codes)

    def _summary_membership(
        self, d: date,
    ) -> tuple[list[str], dict[str, list[str]],
               dict[str, dict[str, set[str]]], set[str]]:
        """逐标的逐视图求值，得到各视图入选清单、命中原因与 strict 多原因集。"""
        all_codes = list(self.codes)
        view_codes: dict[str, list[str]] = {v: [] for v in VIEWS}
        view_reasons: dict[str, dict[str, set[str]]] = {
            v: {k: set() for k in REASON_CATEGORY} for v in VIEWS
        }
        multi_reason_set: set[str] = set()
        for code in all_codes:
            for view in VIEWS:
                ok, reasons = self.eligible(code, d, view)
                if ok:
                    view_codes[view].append(code)
                else:
                    for reason in reasons:
                        if reason in view_reasons[view]:
                            view_reasons[view][reason].add(code)
                    if view == 'strict' and len(reasons) > 1:
                        multi_reason_set.add(code)
        return all_codes, view_codes, view_reasons, multi_reason_set

    def _summary_views(self, view_codes: dict[str, list[str]]) -> dict[str, Any]:
        """三档视图的只数、行数与分类型构成。"""
        views: dict[str, Any] = {}
        for view in VIEWS:
            codes = view_codes[view]
            views[view] = {
                'codes': len(codes),
                'rows': self._rows_of(codes),
                'by_type': {
                    t: {
                        'codes': sum(1 for c in codes if self.codes[c].data_type == t),
                        'rows': sum(self.codes[c].rows for c in codes
                                    if self.codes[c].data_type == t),
                    }
                    for t in DATA_TYPES
                },
            }
        return views

    def _summary_layers(self, all_codes: list[str], d: date) -> dict[str, Any]:
        """互斥分层的只数、行数、起止日期与分类型构成。"""
        layer_codes: dict[str, list[str]] = {
            'data_defect': [], 'st': [], 'div_doubt': [], 'pending': [], 'remaining': []
        }
        for code in all_codes:
            layer_codes[self.layer_at(code, d)].append(code)
        layers: dict[str, Any] = {}
        for name, codes in layer_codes.items():
            starts = [s for c in codes if (s := self.codes[c].start) is not None]
            ends = [e for c in codes if (e := self.codes[c].end) is not None]
            layers[name] = {
                'codes': len(codes),
                'rows': self._rows_of(codes),
                'start': str(min(starts)) if starts else None,
                'end': str(max(ends)) if ends else None,
                'by_type': {
                    t: {
                        'codes': sum(1 for c in codes if self.codes[c].data_type == t),
                        'rows': sum(self.codes[c].rows for c in codes
                                    if self.codes[c].data_type == t),
                        'end_at_as_of': sum(
                            1 for c in codes
                            if self.codes[c].data_type == t and self.codes[c].end == d
                        ),
                    }
                    for t in DATA_TYPES
                },
            }
        return layers

    def _summary_reasons(
        self, view_reasons: dict[str, dict[str, set[str]]],
    ) -> dict[str, Any]:
        """按视图与原因分类汇总被剔除标的数。"""
        reason_summary: dict[str, Any] = {}
        for view in VIEWS:
            by_cat: dict[str, dict[str, int]] = {}
            for reason, hit_codes in view_reasons[view].items():
                cat = REASON_CATEGORY[reason]
                by_cat.setdefault(cat, {})[reason] = len(hit_codes)
            reason_summary[view] = by_cat
        return reason_summary

    def _summary_vs_full(self, full_codes: list[str], d: date) -> dict[str, Any]:
        """相对 full（当日有行情）的剔除口径，只统计 full 内部被剔的标的。"""
        full_set = set(full_codes)
        vs_full: dict[str, Any] = {}
        for view in VS_FULL_VIEWS:
            counts: dict[str, int] = {}
            excluded: set[str] = set()
            multi = 0
            for code in full_set:
                ok, reasons = self.eligible(code, d, view)
                if ok:
                    continue
                excluded.add(code)
                if len(reasons) > 1:
                    multi += 1
                for reason in reasons:
                    counts[reason] = counts.get(reason, 0) + 1
            vs_full[view] = {
                'excluded_codes': len(excluded),
                'multi_reason_codes': multi,
                'reasons': counts,
            }
        return vs_full

    def _summary_intersection_matrix(
        self, all_codes: list[str], d: date,
    ) -> dict[str, int]:
        """缺陷 / ST / 除权存疑 / 基金 pending 的命中组合计数。"""
        matrix: dict[str, int] = {}
        for code in all_codes:
            hits = self._layer_hits(code, d)
            key = '+'.join(sorted(hits)) if hits else 'none'
            matrix[key] = matrix.get(key, 0) + 1
        return matrix

    def _summary_defect_breakdown(
        self, all_codes: list[str], o: int,
    ) -> dict[str, int]:
        """缺陷原因命中面（含重叠，独立计数）。"""
        defect_breakdown = {
            'no_local_quote': 0,
            'source_stopped_at_as_of': 0,
            'factor_tail_at_as_of': 0,
            'event_jump_mismatch': 0,
            'factor_base_shift_or_ledger_flag': 0,
            'date_anomaly_at_as_of': 0,
            'content_inconsistent': 0,
            'duplicate_exdiv_key': 0,
            'pre_1993_break': 0,
        }
        for code in all_codes:
            info = self.codes[code]
            if 'structural_no_local_quote' in info.structural:
                defect_breakdown['no_local_quote'] += 1
            if 'structural_content_inconsistent' in info.structural:
                defect_breakdown['content_inconsistent'] += 1
            if 'structural_duplicate_exdiv_key' in info.structural:
                defect_breakdown['duplicate_exdiv_key'] += 1
            if info.stale_start is not None and o >= info.stale_start:
                defect_breakdown['source_stopped_at_as_of'] += 1
            if (
                (info.factor_tail_start is not None and o >= info.factor_tail_start)
                or (info.data_type == 'stock' and self._has_quote(info, o)
                    and not self._has_factor(info, o))
            ):
                defect_breakdown['factor_tail_at_as_of'] += 1
            if info.mismatch_start is not None and o >= info.mismatch_start:
                defect_breakdown['event_jump_mismatch'] += 1
            if info.strict_static:
                defect_breakdown['factor_base_shift_or_ledger_flag'] += 1
            if _pre_1993_break(info, o):
                defect_breakdown['pre_1993_break'] += 1
            if o in info.date_excl_standard or o in info.date_excl_strict:
                defect_breakdown['date_anomaly_at_as_of'] += 1
        return defect_breakdown

    def _summary_st_counts(self, o: int) -> tuple[int, int]:
        """as_of 当日 ST 生效只数，以及其中同时有行情的只数。"""
        st_active = sum(
            1 for info in self.codes.values()
            if info.st_intervals and self._st_status(info, o) is True
        )
        st_active_with_quote = sum(
            1 for info in self.codes.values()
            if info.st_intervals and self._has_quote(info, o)
            and self._st_status(info, o) is True
        )
        return st_active, st_active_with_quote

    def _summary_year_dist(
        self, all_codes: list[str], strict_codes: list[str],
    ) -> dict[str, dict[str, int]]:
        """按行情起始年分桶的股票只数（full 与 strict 对照）。"""
        buckets = ['<=1994', '1995-1999', '2000-2004', '2005-2009',
                   '2010-2014', '2015-2019', '2020-2024', '2025+']
        year_dist = {b: {'full': 0, 'strict': 0} for b in buckets}
        strict_set = set(strict_codes)
        for code in all_codes:
            info = self.codes[code]
            if info.data_type != 'stock' or info.start is None:
                continue
            b = self._year_bucket(info.start.year)
            year_dist[b]['full'] += 1
            if code in strict_set:
                year_dist[b]['strict'] += 1
        return year_dist

    def _summary_universe(self) -> dict[str, Any]:
        """全量池的只数、行数与分类型构成（不受视图过滤影响）。"""
        return {
            'codes': len(self.codes),
            'rows': sum(i.rows for i in self.codes.values()),
            'by_type': {
                t: {
                    'codes': sum(1 for i in self.codes.values() if i.data_type == t),
                    'rows': sum(i.rows for i in self.codes.values() if i.data_type == t),
                } for t in DATA_TYPES
            },
            'no_local_quote_codes': sum(
                1 for i in self.codes.values()
                if 'structural_no_local_quote' in i.structural
            ),
            'null_exdiv_duplicate_codes': len(getattr(self, 'null_exdiv_dup_codes', set())),
            'suspected_st_codes': len(getattr(self, 'suspected_st', set())),
        }

    @staticmethod
    def _year_bucket(year: int) -> str:
        """把行情起始年映射到报告用的年份桶。"""
        if year <= 1994:
            return '<=1994'
        if year <= 1999:
            return '1995-1999'
        if year <= 2004:
            return '2000-2004'
        if year <= 2009:
            return '2005-2009'
        if year <= 2014:
            return '2010-2014'
        if year <= 2019:
            return '2015-2019'
        if year <= 2024:
            return '2020-2024'
        return '2025+'
