#!/usr/bin/env python3

"""日更质量闸门：把行情 15 条契约规则压到「目标交易日 + 前一根 bar」。

``tools/daily_update.py`` 的 ``quality_gate`` 步每天调用一次：只读
``quotes/stock/**``，取每只标的最近两根 bar 跑 :data:`src.data.quality.rules.RULES`
中适用于股票的 15 条规则（``placeholder_bar`` 仅基金，不在内），只保留**目标
交易日**的违规——历史违规仍由手工 ``python -m src.data.quality check`` /
``baseline`` 管理，不在日更里重复报。

只读，不修改任何数据；违规明细由调用方落 ``reports/``（``.gitignore`` 已忽略
``/reports/``，不入库）。上一根 bar 只用于 ``pre_close`` / ``change`` /
``pct_chg`` 三条复算规则；停牌超过窗口的标的只有一根 bar，这三条按缺行跳过，
不制造结构性误报。
"""

from __future__ import annotations

import csv
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import polars as pl
from loguru import logger

from src.data.local_store.paths import quote_kind_files, scan_quotes
from src.data.quality.checker import coerce_date, prepare_frame
from src.data.quality.rules import RULES, QualityRule, RuleContext
from src.data.quote_schema import quote_symbol_floor

#: 每只标的读取窗口（自然日）：只为补齐「上一根 bar」，不改变任何规则判据。
LOOKBACK_DAYS = 45

#: 违规明细列（CSV 落盘口径，与 ``QualityViolation`` 字段同源，便于人工复核）。
VIOLATION_COLUMNS = ('ts_code', 'trade_date', 'rule_id', 'severity', 'field',
                     'value', 'detail')

#: 默认拦截的违规严重度：只认 :data:`src.data.quality.rules.RULES` 里**既有**的
#: ``error`` 级（关键列缺失、OHLC/volume 非法、未来交易日、重复键、复权因子非法、
#: 高低价关系），这些规则都有明确的二元判据。``warning`` 级（复算类 pre_close /
#: change / pct_chg、量价关系、占位桩）保持只告警。此处不新增判据、不改任何阈值。
BLOCKING_SEVERITIES = frozenset({'error'})


@dataclass
class DailyQuoteGateReport:
    """一次日更行情闸门的结果（只含目标交易日的违规）。"""

    trade_date: date | None
    codes_scanned: int = 0
    rows_scanned: int = 0
    missing_codes: list[str] = field(default_factory=list)
    violations: list[dict[str, Any]] = field(default_factory=list)
    by_rule: dict[str, int] = field(default_factory=dict)
    by_severity: dict[str, int] = field(default_factory=dict)
    report_files: dict[str, str] = field(default_factory=dict)

    @property
    def total(self) -> int:
        """目标交易日的违规条数。"""
        return len(self.violations)


def stock_rules() -> tuple[QualityRule, ...]:
    """适用于股票的规则（当前 15 条；``placeholder_bar`` 只对基金生效）。"""
    return tuple(rule for rule in RULES if 'stock' in rule.data_types)


def rule_severities() -> dict[str, str]:
    """股票规则 ID → 既有严重度（``error`` 拦截 / ``warning`` 只告警）。"""
    return {rule.rule_id: rule.severity for rule in stock_rules()}


def blocking_violations(report: DailyQuoteGateReport) -> dict[str, int]:
    """按规则统计需要拦截的违规条数。

    只统计 :data:`BLOCKING_SEVERITIES` 级规则；未登记的同名规则一律按不拦截处理
    （宁可漏拦也不因未知规则改口径）。放行时调用方用这份映射记录「放行了哪些规则、
    各多少条」，作为留证内容。
    """
    severities = rule_severities()
    return {
        rule_id: count for rule_id, count in report.by_rule.items()
        if severities.get(rule_id) in BLOCKING_SEVERITIES
    }


def _write_violations(path: Path, rows: list[dict[str, Any]]) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('w', encoding='utf-8', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=list(VIOLATION_COLUMNS))
        writer.writeheader()
        for row in rows:
            writer.writerow({key: row.get(key) for key in VIOLATION_COLUMNS})
    return path.as_posix()


def _scan_window(root: Path, trade_date: date,
                 lookback_days: int) -> pl.DataFrame:
    """读目标交易日往前 ``lookback_days`` 内全部个股行情（窗口过滤不变）。

    整帧按文件签名进共享扫描缓存：同一轮里 ``gate`` 的因子一致性校验与
    ``dataset_health`` 的行情表行数/空值统计会复用同一份已加载帧，不再各自
    重读同一批 parquet。扫描范围仍是全部分区，只保留窗口内的行。
    """
    from src.data.quality.scan_cache import current as _scan_cache  # noqa: PLC0415

    floor = quote_symbol_floor(root, 'stock')
    window_start = trade_date - timedelta(days=lookback_days)
    files = tuple(quote_kind_files(root, 'stock', min_files=floor,
                                   context='quality-gate 个股行情窗口'))
    condition = (
        (pl.col('date').cast(pl.Date) >= pl.lit(window_start, dtype=pl.Date))
        & (pl.col('date').cast(pl.Date) <= pl.lit(trade_date, dtype=pl.Date))
    )
    columns = tuple(pl.read_parquet_schema(str(files[0])).keys())
    full = _scan_cache().frame(
        'quotes_stock', files, columns,
        lambda: scan_quotes(root, 'stock', min_files=floor,
                            context='quality-gate 个股行情窗口').collect())
    return prepare_frame(full.filter(condition))


def _tail_bars(frame: pl.DataFrame, trade: date
               ) -> tuple[pl.DataFrame, list[str], int]:
    """每只标的「目标交易日 + 前一根 bar」，返回（尾帧, 缺目标日的标的, 覆盖只数）。

    等价于逐组 ``sort('date') → 末行判目标日 → tail(2)``，但只用两次全帧分组
    （末行日期 + 尾部两行）代替逐票 Python 循环；尾帧再按 ``(ts_code, date)``
    排序，使逐票规则在整帧上重跑时列顺序与逐组一致。
    """
    if 'ts_code' not in frame.columns:
        group = frame.sort('date')
        last = group['date'][-1] if group.height else None
        if last != trade:
            return group.head(0), [''], 0
        return group.tail(2), [], 1
    ordered = frame.sort(['ts_code', 'date'])
    lasts = ordered.group_by('ts_code').agg(pl.col('date').last().alias('_last'))
    is_trade = pl.lit(trade, dtype=pl.Date)
    present = lasts.filter(pl.col('_last') == is_trade)['ts_code']
    missing = [str(code) for code in
               lasts.filter(pl.col('_last') != is_trade)['ts_code'].sort().to_list()]
    tail = (ordered.filter(pl.col('ts_code').is_in(present.to_list()))
            .group_by('ts_code').tail(2)
            .sort(['ts_code', 'date']))
    return tail, missing, int(present.len())


def run_daily_quote_gate(root: Path | str, trade_date: Any, *,
                         output_dir: Path | str | None = None,
                         lookback_days: int = LOOKBACK_DAYS) -> DailyQuoteGateReport:
    """按目标交易日跑行情 15 条规则，返回违规明细（可选落 CSV 清单）。

    ``codes_scanned == 0`` 表示扫描为空（列存为空或路径不符），此时「零违规」
    不代表数据正常（DG-27），调用方须按告警处理。
    """
    trade = coerce_date(trade_date)
    if trade is None:
        raise ValueError(f'日更质量闸门需要明确的目标交易日：{trade_date!r}')
    root = Path(root)
    report = DailyQuoteGateReport(trade_date=trade)
    frame = _scan_window(root, trade, lookback_days)
    if frame.is_empty():
        logger.error(f'[quality-gate] {trade} 窗口内无个股行情，扫描 0 只标的；'
                     '此情形下「零违规」不代表数据正常，请检查列存路径')
        return report

    context = RuleContext(data_type='stock', latest_trade_date=trade)
    tail, report.missing_codes, report.codes_scanned = _tail_bars(frame, trade)
    report.rows_scanned = tail.height
    if tail.is_empty():
        return report

    groups: list[tuple[str, pl.DataFrame]] | None = None
    for rule in stock_rules():
        # 整帧预筛：逐票判据的比较对（同票相邻两根 bar）是整帧相邻行比较的子集，
        # 故整帧无违规即「该规则在所有标的上都无违规」，可省掉逐票重跑；
        # 整帧有命中才逐票原样重跑，逐条结论与输出字段与改前逐字一致。
        if rule.func(tail, context).is_empty():
            continue
        if groups is None:
            groups = [(str(key[0]) if key else '', group.sort('date'))
                      for key, group in
                      tail.partition_by('ts_code', as_dict=True).items()]
        for code, group in groups:
            bad = rule.func(group, context)
            if bad.is_empty():
                continue
            # 缺列类违规的 trade_date 为空：整只标的问题，归到目标交易日。
            bad = bad.filter(
                pl.col('trade_date').is_null()
                | (pl.col('trade_date') == pl.lit(trade, dtype=pl.Date))
            )
            for row in bad.iter_rows(named=True):
                report.violations.append({
                    'ts_code': code,
                    'trade_date': str(row.get('trade_date') or trade),
                    'rule_id': rule.rule_id,
                    'severity': rule.severity,
                    'field': row.get('field'),
                    'value': row.get('value'),
                    'detail': row.get('detail'),
                })
                report.by_rule[rule.rule_id] = report.by_rule.get(rule.rule_id, 0) + 1
                report.by_severity[rule.severity] = (
                    report.by_severity.get(rule.severity, 0) + 1)

    report.violations.sort(
        key=lambda item: (str(item['trade_date']), item['ts_code'], item['rule_id']))
    if output_dir is not None and report.violations:
        path = Path(output_dir) / 'violations.csv'
        report.report_files['violations'] = _write_violations(path, report.violations)
    if report.violations:
        logger.warning('[quality-gate] {} 行情违规 {} 条（{} 只标的，规则 {}）',
                       trade, report.total, report.codes_scanned,
                       ', '.join(f'{k}={v}' for k, v in sorted(report.by_rule.items())))
    return report
