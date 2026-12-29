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
    if 'ts_code' in frame.columns:
        groups = list(frame.partition_by('ts_code', as_dict=True).items())
    else:
        groups = [(('',), frame)]

    for key, group in groups:
        code = str(key[0]) if key else ''
        group = group.sort('date')
        last = group['date'][-1] if group.height else None
        if last != trade:
            # 目标交易日无 bar：停牌/退市/缺口，记入 missing 由调用方判断是否告警。
            report.missing_codes.append(code)
            continue
        tail = group.tail(2)
        report.codes_scanned += 1
        report.rows_scanned += tail.height
        for rule in stock_rules():
            bad = rule.func(tail, context)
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
