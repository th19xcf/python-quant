#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/daily_update.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md

r"""源端行为漂移探针（字段级口径监控 + 当月补采）。

背景：2025-12-05 交易源把空值悄悄改写成 ``volume=amount=0``，信用债接口
持续返回 EMPTY——两者都「不报错」，靠现有缺口/时效检查发现不了。本工具
每月对核心数据接口各取一日样本，做字段级分布统计，并与上月基线比：

- 非空率下降 > 5pp；
- 零值占比上升 > 10pp；
- 量级（非零绝对值中位数）×10 或 ×0.1。

超阈值才报 ``alert``，其余只记 ``info``。首次运行只建基线不报警；同月
重复运行覆盖当月条目、不累加；单连接串行 + 节流，命中限流立即停手并保留
已有基线（不清状态），口径参照 :mod:`src.data.quality.source_recovery`。

当月补采：``--fill-missing`` 只采本月尚无基线的接口，已成功的跳过、不重采
也不覆盖；按工作日 20:00 的定时任务应始终带此参数。月末最后一个交易日若
仍缺接口，升级为告警（loguru WARNING + ``source_drift_alerts.jsonl``），
分开报「本地网络」与「源端拒绝」。

基线落 ``data/local_store/meta/registry/source_drift_baseline.json``，
每个接口每月一条，保留最近 13 个月。

用法::

    python tools/source_drift_probe.py --fill-missing            # 每个工作日 20:00
    python tools/source_drift_probe.py --month 2026-11 --sample-date 2026-11-28
    python tools/source_drift_probe.py --dry-run --json          # 只打印不落盘
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Callable

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from loguru import logger  # noqa: E402

from src.data.atomic_write import write_text_atomic  # noqa: E402

#: 基线相对 local_store 的位置
BASELINE_REL = 'meta/registry/source_drift_baseline.json'
#: 月末缺口的告警流水（追加、留证）
ALERTS_REL = 'meta/registry/source_drift_alerts.jsonl'
#: 每接口保留的月份数
KEEP_MONTHS = 13

#: 报警阈值
NONNULL_DROP = 0.05   # 非空率下降超过 5 个百分点
ZERO_RISE = 0.10      # 零值占比上升超过 10 个百分点
MAG_HIGH = 10.0       # 量级放大 ≥ 10 倍
MAG_LOW = 0.1         # 量级缩小 ≤ 0.1 倍

#: 单连接串行，请求之间节流（秒）
THROTTLE = 2.0

_RATE_LIMIT_HINTS = ('ratelimit', 'rate limit', '限流', 'too many', '429', '请求过多')
#: 源端主动断开 / 拒绝
_SOURCE_REFUSAL_HINTS = ('remotedisconnected', 'remote end closed', 'connection aborted',
                         'server closed abruptly', 'missing close_notify', 'connection reset',
                         'broken pipe', 'eof occurred')
#: 本地网络 / 代理问题
_LOCAL_NETWORK_HINTS = ('name resolution', 'getaddrinfo', 'nodename nor servname',
                        'no route to host', 'network is unreachable', 'proxyerror',
                        'proxy error', 'connection refused', 'timed out', 'timeout')


@dataclass(frozen=True)
class InterfaceSpec:
    """一个待监控接口：抓函数 + 关注字段（空元组表示自动挑数值列）。"""

    key: str
    label: str
    fetcher: Callable[[date], Any]
    fields: tuple[str, ...] = ()


# ----------------------------------------------------------------------
# 8 个核心数据接口（单日样本，延迟导入 akshare）
# ----------------------------------------------------------------------
def _ymd(day: date) -> str:
    return f'{day:%Y%m%d}'


def _fetch_stock_daily(day: date) -> Any:
    import akshare as ak  # noqa: PLC0415

    return ak.stock_zh_a_hist(symbol='600000', period='daily', start_date=_ymd(day),
                              end_date=_ymd(day), adjust='')


def _fetch_index_daily(day: date) -> Any:
    import akshare as ak  # noqa: PLC0415

    return ak.index_zh_a_hist(symbol='000001', period='daily', start_date=_ymd(day),
                              end_date=_ymd(day))


def _fetch_etf_daily(day: date) -> Any:
    import akshare as ak  # noqa: PLC0415

    return ak.fund_etf_hist_em(symbol='510300', period='daily', start_date=_ymd(day),
                               end_date=_ymd(day), adjust='')


def _fetch_lof_daily(day: date) -> Any:
    import akshare as ak  # noqa: PLC0415

    return ak.fund_lof_hist_em(symbol='161725', period='daily', start_date=_ymd(day),
                               end_date=_ymd(day), adjust='')


def _fetch_margin_sse(day: date) -> Any:
    import akshare as ak  # noqa: PLC0415

    return ak.stock_margin_sse(_ymd(day), _ymd(day))


def _fetch_treasury_yield(day: date) -> Any:
    import akshare as ak  # noqa: PLC0415

    frame = ak.bond_china_yield(_ymd(day), _ymd(day))
    if frame is not None and '曲线名称' in getattr(frame, 'columns', []):
        frame = frame[frame['曲线名称'].astype(str).str.contains('国债', na=False)]
    return frame


def _fetch_credit_yield(day: date) -> Any:
    import akshare as ak  # noqa: PLC0415

    frame = ak.bond_china_yield(_ymd(day), _ymd(day))
    if frame is not None and '曲线名称' in getattr(frame, 'columns', []):
        frame = frame[frame['曲线名称'].astype(str).str.contains('中短期票据', na=False)]
    return frame


def _fetch_stock_dividend(day: date) -> Any:
    import akshare as ak  # noqa: PLC0415

    return ak.stock_fhps_em(date=f'{day.year}1231')


_PRICE_FIELDS = ('日期', '开盘', '收盘', '最高', '最低', '成交量', '成交额')

INTERFACES: dict[str, InterfaceSpec] = {
    s.key: s for s in [
        InterfaceSpec('stock_daily', 'A 股个股日线', _fetch_stock_daily, _PRICE_FIELDS),
        InterfaceSpec('index_daily', '指数日线', _fetch_index_daily, _PRICE_FIELDS),
        InterfaceSpec('etf_daily', 'ETF 日线', _fetch_etf_daily, _PRICE_FIELDS),
        InterfaceSpec('lof_daily', 'LOF 日线', _fetch_lof_daily, _PRICE_FIELDS),
        InterfaceSpec('margin_sse', '上交所融资融券', _fetch_margin_sse),
        InterfaceSpec('treasury_yield', '中债国债收益率曲线', _fetch_treasury_yield),
        InterfaceSpec('credit_yield', '中债中短期票据收益率曲线(AAA)', _fetch_credit_yield),
        InterfaceSpec('stock_dividend', '个股分红送配', _fetch_stock_dividend),
    ]
}


# ----------------------------------------------------------------------
# 字段级画像
# ----------------------------------------------------------------------
def _is_rate_limited(text: str) -> bool:
    lowered = text.lower()
    return any(hint in lowered for hint in _RATE_LIMIT_HINTS)


def classify_failure(text: str) -> str:
    """失败归因：``source_refusal`` / ``local_network`` / ``unknown``。"""
    lowered = text.lower()
    if any(hint in lowered for hint in _SOURCE_REFUSAL_HINTS):
        return 'source_refusal'
    if any(hint in lowered for hint in _LOCAL_NETWORK_HINTS):
        return 'local_network'
    return 'unknown'


def _profile_column(series: Any, total: int) -> dict[str, Any]:
    """单字段统计：非空率、零值占比、量级、唯一值数。"""
    import pandas as pd  # noqa: PLC0415

    nonnull = int(series.notna().sum())
    entry: dict[str, Any] = {
        'nonnull_rate': round(nonnull / total, 6) if total else 0.0,
        'unique': int(series.nunique(dropna=True)),
    }
    numeric = pd.to_numeric(series, errors='coerce')
    valid = numeric.dropna()
    if len(valid):
        entry['zero_ratio'] = round(float((valid == 0).mean()), 6)
        nonzero = valid[valid != 0].abs()
        entry['magnitude'] = round(float(nonzero.median()), 6) if len(nonzero) else 0.0
    return entry


def profile_frame(frame: Any, fields: tuple[str, ...] = ()) -> dict[str, Any]:
    """把一帧样本压成 {字段: 统计}；数值字段自动纳入，声明字段优先。"""
    total = int(len(frame))
    columns = list(getattr(frame, 'columns', []))
    wanted: list[str] = []
    for name in (*fields, *columns):
        if name in columns and name not in wanted:
            wanted.append(name)
    profile: dict[str, Any] = {}
    for name in wanted:
        profile[str(name)] = _profile_column(frame[name], total)
    return profile


def compare_profiles(prev: dict[str, Any], cur: dict[str, Any]) -> list[dict[str, Any]]:
    """对比两个月画像，仅返回超阈值项。字段缺失按非空率 0 处理。"""
    alerts: list[dict[str, Any]] = []
    for field in sorted(set(prev) | set(cur)):
        p, c = prev.get(field, {}), cur.get(field, {})
        p_nonnull, c_nonnull = float(p.get('nonnull_rate', 0.0)), float(c.get('nonnull_rate', 0.0))
        if p_nonnull - c_nonnull > NONNULL_DROP:
            alerts.append({'field': field, 'metric': 'nonnull_rate',
                           'baseline': p_nonnull, 'current': c_nonnull,
                           'delta': round(c_nonnull - p_nonnull, 6)})
        p_zero, c_zero = float(p.get('zero_ratio', 0.0)), float(c.get('zero_ratio', 0.0))
        if c_zero - p_zero > ZERO_RISE:
            alerts.append({'field': field, 'metric': 'zero_ratio',
                           'baseline': p_zero, 'current': c_zero,
                           'delta': round(c_zero - p_zero, 6)})
        p_mag, c_mag = p.get('magnitude'), c.get('magnitude')
        if p_mag and c_mag is not None:
            ratio = float(c_mag) / float(p_mag) if p_mag else None
            if ratio is not None and (ratio >= MAG_HIGH or ratio <= MAG_LOW):
                alerts.append({'field': field, 'metric': 'magnitude',
                               'baseline': p_mag, 'current': c_mag,
                               'ratio': round(ratio, 6)})
    return alerts


# ----------------------------------------------------------------------
# 基线读写
# ----------------------------------------------------------------------
def baseline_path(store_root: Path | str) -> Path:
    return Path(store_root) / BASELINE_REL


def alerts_path(store_root: Path | str) -> Path:
    return Path(store_root) / ALERTS_REL


def load_baseline(store_root: Path | str) -> dict[str, Any]:
    path = baseline_path(store_root)
    if not path.is_file():
        return {}
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return {}
    return payload if isinstance(payload, dict) else {}


def _save_baseline(store_root: Path | str, baseline: dict[str, Any]) -> None:
    path = baseline_path(store_root)
    path.parent.mkdir(parents=True, exist_ok=True)
    write_text_atomic(json.dumps(baseline, ensure_ascii=False, indent=2), path)


def update_baseline(baseline: dict[str, Any], key: str, month: str, entry: dict[str, Any], *,
                    keep_months: int = KEEP_MONTHS) -> None:
    """写入当月条目（同月覆盖、不累加），只保留最近 ``keep_months`` 个月。"""
    months = baseline.setdefault(key, {})
    if not isinstance(months, dict):
        months = baseline[key] = {}
    months[month] = entry
    for old in sorted(months)[:-keep_months]:
        months.pop(old, None)


def previous_month_entry(baseline: dict[str, Any], key: str, month: str) -> dict[str, Any] | None:
    """同接口早于 ``month`` 的最近一个月条目；无则 None（首次运行）。"""
    months = baseline.get(key)
    if not isinstance(months, dict):
        return None
    earlier = sorted(m for m in months if m < month)
    return months[earlier[-1]] if earlier else None


def _append_alert(store_root: Path | str, alert: dict[str, Any]) -> None:
    path = alerts_path(store_root)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('a', encoding='utf-8') as handle:
        handle.write(json.dumps(alert, ensure_ascii=False) + '\n')


# ----------------------------------------------------------------------
# 月末判定
# ----------------------------------------------------------------------
def is_last_trading_day_of_month(day: date) -> bool:
    """``day`` 是否为本月最后一个交易日（用统一交易日历，缺失时按工作日保守判断）。"""
    month_end = date(day.year + (1 if day.month == 12 else 0), (day.month % 12) + 1, 1) - timedelta(days=1)
    later = day + timedelta(days=1)
    while later <= month_end:
        if later.weekday() < 5:
            try:
                from src.data.trading_calendar import is_trading_day  # noqa: PLC0415

                if is_trading_day(later):
                    return False
            except Exception:  # noqa: BLE001 - 日历不可用时按工作日保守判断
                return False
        later += timedelta(days=1)
    return day.weekday() < 5


# ----------------------------------------------------------------------
# 探测主流程
# ----------------------------------------------------------------------
def _default_sample_date() -> date:
    today = date.today()
    while today.weekday() >= 5:  # 周末回退到最近工作日
        today = date.fromordinal(today.toordinal() - 1)
    return today


def run_probe(store_root: Path | str, *, month: str | None = None, sample_date: date | None = None,
              specs: dict[str, Any] | None = None, throttle: float = THROTTLE,
              sleep: Callable[[float], None] = time.sleep, dry_run: bool = False,
              fill_missing: bool = False, month_end: bool | None = None,
              now: datetime | None = None) -> dict[str, Any]:
    """对接口取一日样本、比基线、按阈值报警；返回本轮结果摘要。

    ``fill_missing=True``：本月已有基线的接口直接跳过，只补缺失项，且不覆盖
    已成功条目（工作日 20:00 定时任务应始终带此语义）。``month_end`` 为
    ``None`` 时自动判定采样日是否为本月最后一个交易日；月末仍缺接口则写入
    告警流水并打 WARNING，失败原因区分本地网络与源端拒绝。

    ``specs`` 可注入测试替身：值为 :class:`InterfaceSpec` 或 ``Callable[[date], frame]``。
    限流即停：不再请求后续接口，已完成接口的基线照常落盘，既有基线不清空。
    """
    root = Path(store_root)
    sample = sample_date or _default_sample_date()
    month_key = month or f'{sample.year}-{sample.month:02d}'
    specs = specs if specs is not None else INTERFACES
    baseline = load_baseline(root)
    moment = now or datetime.now()

    result: dict[str, Any] = {'month': month_key, 'sample_date': sample.isoformat(),
                              'baselined': [], 'alerts': [], 'empty': [], 'failed': [],
                              'skipped': [], 'rate_limited': False, 'month_end_alert': None}

    stop_reason: str | None = None
    for key, spec in specs.items():
        if fill_missing and month_key in (baseline.get(key) or {}):
            result['skipped'].append({'interface': key, 'reason': 'already_baselined_this_month'})
            continue
        if stop_reason is not None:
            result['skipped'].append({'interface': key, 'reason': stop_reason})
            continue
        fetcher = spec.fetcher if isinstance(spec, InterfaceSpec) else spec
        fields = spec.fields if isinstance(spec, InterfaceSpec) else ()
        try:
            frame = fetcher(sample)
        except Exception as exc:  # noqa: BLE001 - 接口异常按 failed，不当成无数据
            message = f'{type(exc).__name__}: {exc}'
            if _is_rate_limited(message):
                result['rate_limited'] = True
                result['failed'].append({'interface': key, 'reason': f'RATE_LIMIT {message}'[:220],
                                         'cause': 'source_refusal'})
                stop_reason = 'rate_limited_stop'
            else:
                result['failed'].append({'interface': key, 'reason': message[:220],
                                         'cause': classify_failure(message)})
            sleep(throttle)
            continue
        if frame is None or len(frame) == 0:
            result['empty'].append({'interface': key, 'reason': 'EMPTY（源端返回空）',
                                    'cause': 'source_empty'})
            sleep(throttle)
            continue

        profile = profile_frame(frame, fields)
        prev = previous_month_entry(baseline, key, month_key)
        if prev is None:
            result['baselined'].append(key)
        else:
            for alert in compare_profiles(prev.get('fields', {}), profile):
                result['alerts'].append({'interface': key, **alert})
        update_baseline(baseline, key, month_key,
                        {'sample_date': sample.isoformat(), 'rows': int(len(frame)),
                         'fields': profile})
        if key not in result['baselined']:
            result['baselined'].append(key)
        sleep(throttle)

    missing = [k for k in specs if month_key not in (baseline.get(k) or {})]
    if month_end is None:
        month_end = is_last_trading_day_of_month(sample)
    if month_end and missing:
        causes: dict[str, str] = {}
        for item in result['failed'] + result['empty']:
            if item['interface'] in missing:
                causes[item['interface']] = item.get('cause', 'unknown')
        for key in missing:
            causes.setdefault(key, 'not_probed')
        alert = {'month': month_key, 'sample_date': sample.isoformat(),
                 'missing': missing, 'causes': causes,
                 'at': moment.isoformat(timespec='seconds')}
        result['month_end_alert'] = alert
        if not dry_run:
            _append_alert(root, alert)
        logger.warning('[源端漂移] 月末仍缺 {} 个接口基线：{}；原因 {}',
                       len(missing), ','.join(missing), causes)

    baseline['_meta'] = {
        'updated_at': moment.isoformat(timespec='seconds'),
        'keep_months': KEEP_MONTHS,
        'last_run': {'month': month_key, 'sample_date': sample.isoformat(),
                     'baselined': result['baselined'], 'alerts': len(result['alerts']),
                     'empty': [x['interface'] for x in result['empty']],
                     'failed': [x['interface'] for x in result['failed']],
                     'missing': missing, 'rate_limited': result['rate_limited']},
    }
    if not dry_run:
        _save_baseline(root, baseline)
    result['dry_run'] = dry_run
    return result


def format_summary(result: dict[str, Any]) -> str:
    alert = result.get('month_end_alert')
    tail = ''
    if alert:
        tail = f"；月末缺口告警 {len(alert['missing'])} 个（{alert['causes']}）"
    return (f"[源端漂移] {result['month']} 采样 {result['sample_date']}："
            f"建基线 {len(result['baselined'])} / 报警 {len(result['alerts'])} / "
            f"空 {len(result['empty'])} / 失败 {len(result['failed'])} / "
            f"跳过 {len(result['skipped'])}"
            + ('（命中限流已停手，基线保留）' if result['rate_limited'] else '')
            + tail)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='源端字段级行为漂移探针（月频，支持当月补采）')
    parser.add_argument('--store-root', default=None, help='local_store 根（默认按项目配置）')
    parser.add_argument('--month', default=None, help='ISO 月 YYYY-MM（默认取采样日所在月）')
    parser.add_argument('--sample-date', default=None, help='采样日 YYYY-MM-DD（默认最近工作日）')
    parser.add_argument('--fill-missing', action='store_true',
                        help='只补本月尚无基线的接口；已成功的不重采、不覆盖（定时任务用）')
    parser.add_argument('--no-month-end-alert', action='store_true',
                        help='跳过月末缺口告警（仅调试用）')
    parser.add_argument('--dry-run', action='store_true', help='只计算并打印，不写基线')
    parser.add_argument('--json', action='store_true', help='以 JSON 输出本轮结果')
    args = parser.parse_args(argv)

    if args.store_root:
        root = Path(args.store_root)
    else:
        from src.data.local_store.paths import default_store_root  # noqa: PLC0415

        root = default_store_root()

    sample = date.fromisoformat(args.sample_date) if args.sample_date else None
    result = run_probe(root, month=args.month, sample_date=sample, dry_run=args.dry_run,
                       fill_missing=args.fill_missing,
                       month_end=False if args.no_month_end_alert else None)
    if args.json:
        print(json.dumps(result, ensure_ascii=False, indent=2))
    else:
        print(format_summary(result))
        for alert in result['alerts']:
            logger.warning('[源端漂移] {} {} {}：{} → {}', alert['interface'], alert['field'],
                           alert['metric'], alert['baseline'], alert['current'])
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
