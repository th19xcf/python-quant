#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/ops_daily_chain.py 链尾外部源探活步骤（本脚本由链调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""外部源探活（只读）：申万一级行业指数、沪深两融汇总。

目的
----
源端恢复或持续停更都要被看见，但不改变日更链结果：本步**永远 rc=0**，
判据不是「今天必须有新数据」，而是「与本地末日期相比源端是否推进」。

判据
----
1. 读本地已有末日期（SW 取 ``quotes/index/sh/801010.SH.parquet``，两融取
   ``meta/macro/cn_market_margin_daily.parquet``）；
2. 每源只发 1 个请求（串行、请求间节流、单请求超时 10s），取源端最新可用日期；
3. 源端最新日期 > 本地末日期 → ``ok``（推进，stalled=0）；
4. 未推进时按「本地末日期 → 参考交易日」的交易日数计 ``stalled_trading_days``
   （参考交易日 = 探活日当天若为交易日则取当天，否则取上一交易日）：
   ``<=4`` 判 ``ok_with_lag``（只留痕），``>=5`` 判 ``degraded``；
5. 请求失败（网络错误 / 403 / 429 / 非 200 / 空返回）→ ``probe_failed`` 并记原因，
   单次即止，不重试加压。

产物
----
状态文件 ``data/local_store/meta/external_source_probe.json``（只写这一份 meta 侧车，
不改任何正式数据表）；``degraded`` 时 stdout 追加一行 ``[gate] ...`` 写入该步日志。

用法::

    python tools/external_source_probe.py
    python tools/external_source_probe.py --reference-day 2026-12-16 --json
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

import polars as pl
import requests
import urllib3

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

STORE = ROOT / 'data' / 'local_store'
STATE_PATH = STORE / 'meta' / 'external_source_probe.json'
SW_SAMPLE = STORE / 'quotes' / 'index' / 'sh' / '801010.SH.parquet'
MARGIN_FILE = STORE / 'meta' / 'macro' / 'cn_market_margin_daily.parquet'

SW_TREND_URL = 'https://www.swsresearch.com/institute-sw/api/index_publish/trend/'
SSE_MARGIN_URL = 'https://query.sse.com.cn/marketdata/tradedata/queryMargin.do'
SW_HEADERS = {'User-Agent': ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) '
                             'AppleWebKit/537.36 (KHTML, like Gecko) '
                             'Chrome/114.0.0.0 Safari/537.36')}
SSE_HEADERS = {'Referer': 'https://www.sse.com.cn/',
               'User-Agent': ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) '
                              'AppleWebKit/537.36 (KHTML, like Gecko) '
                              'Chrome/88.0.4324.150 Safari/537.36')}

#: 单请求超时（秒）与请求之间的节流（秒）：两源共 2 个请求，串行不发压。
PROBE_TIMEOUT_SEC = 10.0
THROTTLE_SEC = 1.0
#: 连续多少个交易日未推进判 ``degraded``。
STALL_THRESHOLD = 5

urllib3.disable_warnings()


class ProbeError(RuntimeError):
    """探活失败（网络 / 403 / 429 / 非 200 / 空返回）。"""


def _local_last_date(path: Path, column: str = 'date') -> date | None:
    """本地分片的末日期；文件缺失或读取失败返回 None（不阻塞探活）。"""
    try:
        frame = pl.read_parquet(path, columns=[column])
        latest = frame[column].max()
    except (OSError, ValueError, pl.exceptions.PolarsError):
        return None
    if isinstance(latest, datetime):
        return latest.date()
    return latest if isinstance(latest, date) else None


def _as_date(value: Any) -> date | None:
    text = str(value).strip()[:10]
    for fmt in ('%Y-%m-%d', '%Y%m%d', '%Y/%m/%d'):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    return None


def _get_json(url: str, params: dict[str, str], headers: dict[str, str], *,
              verify: bool = True) -> dict[str, Any]:
    """单次 GET；任何非 200 或解析失败都抛 ProbeError（不重试）。"""
    try:
        resp = requests.get(url, params=params, headers=headers,
                            timeout=PROBE_TIMEOUT_SEC, verify=verify)
    except requests.RequestException as exc:
        raise ProbeError(f'网络错误 {type(exc).__name__}: {exc}') from exc
    if resp.status_code != 200:
        raise ProbeError(f'HTTP {resp.status_code}')
    try:
        payload = resp.json()
    except ValueError as exc:
        raise ProbeError(f'响应非 JSON：{exc}') from exc
    if not isinstance(payload, dict):
        raise ProbeError('响应结构异常（非对象）')
    return payload


def fetch_sw_latest() -> date:
    """申万宏源 trend 接口：单请求取 801010 全历史，返回行内最大 bargaindate。"""
    payload = _get_json(SW_TREND_URL, {'swindexcode': '801010', 'period': 'DAY'},
                        SW_HEADERS, verify=False)
    if str(payload.get('code')) != '200':
        raise ProbeError(f'源端 code={payload.get("code")} '
                         f'message={payload.get("message")}')
    rows = payload.get('data') or []
    dates = [_as_date(row.get('bargaindate')) for row in rows
             if isinstance(row, dict)]
    usable = [item for item in dates if item is not None]
    if not usable:
        raise ProbeError('返回空数组（源端对未知代码亦如此），按失败处理')
    return max(usable)


def _sse_row_date(row: Any) -> date | None:
    """SSE 汇总行取信用交易日期：dict 按键取，list 按第 2 列（与 akshare 一致）。"""
    if isinstance(row, dict):
        for key in ('opDate', 'CREDIT_TRADE_DATE', 'creditTradeDate', '信用交易日期'):
            if key in row:
                return _as_date(row[key])
        return None
    if isinstance(row, (list, tuple)) and len(row) > 1:
        return _as_date(row[1])
    return None


def fetch_margin_latest(reference_day: date | None = None) -> date:
    """上交所两融汇总接口：单请求取近 30 天，返回行内最大信用交易日期。"""
    end = reference_day or date.today()
    params = {
        'isPagination': 'true',
        'beginDate': (end - timedelta(days=30)).strftime('%Y%m%d'),
        'endDate': end.strftime('%Y%m%d'),
        'tabType': '',
        'stockCode': '',
        'pageHelp.pageSize': '5000',
        'pageHelp.pageNo': '1',
        'pageHelp.beginPage': '1',
        'pageHelp.cacheSize': '1',
        'pageHelp.endPage': '5',
    }
    payload = _get_json(SSE_MARGIN_URL, params, SSE_HEADERS)
    page_help = payload.get('pageHelp')
    rows = payload.get('result')
    if not rows and isinstance(page_help, dict):
        rows = page_help.get('data')
    rows = rows or []
    dates = [_sse_row_date(row) for row in rows]
    usable = [item for item in dates if item is not None]
    if not usable:
        raise ProbeError('返回空结果（近 30 天无信用交易日期）')
    return max(usable)


def reference_trading_day(day: date | None = None) -> date:
    """应有数据的最新交易日：当天为交易日取当天，否则取上一交易日。"""
    anchor = day or date.today()
    try:
        from src.data.trading_calendar import previous_trading_day  # noqa: PLC0415

        resolved = previous_trading_day(anchor, inclusive=True)
        if resolved is not None:
            return resolved
    except (RuntimeError, OSError, ValueError) as exc:
        sys.stderr.write(f'[probe] 交易日历不可用（{exc}），按工作日回退\n')
    cursor = anchor
    while cursor.weekday() >= 5:
        cursor -= timedelta(days=1)
    return cursor


def stalled_trading_days(local_last: date, reference_day: date) -> int:
    """``(local_last, reference_day]`` 的交易日数；日历不可用时按工作日近似。"""
    if reference_day <= local_last:
        return 0
    try:
        from src.data.trading_calendar import count_trading_days  # noqa: PLC0415

        return int(count_trading_days(local_last, reference_day))
    except (RuntimeError, OSError, ValueError) as exc:
        sys.stderr.write(f'[probe] 交易日历不可用（{exc}），按工作日回退\n')
    days = 0
    cursor = local_last + timedelta(days=1)
    while cursor <= reference_day:
        if cursor.weekday() < 5:
            days += 1
        cursor += timedelta(days=1)
    return days


def classify(local_last: date | None, source_last: date | None,
             reference_day: date) -> tuple[str, int]:
    """按「源端是否推进」定状态：推进 ok；未推进按停滞交易日数分 ok_with_lag / degraded。"""
    if local_last is None or source_last is None:
        return 'ok', 0
    if source_last > local_last:
        return 'ok', 0
    stalled = stalled_trading_days(local_last, reference_day)
    return ('degraded' if stalled >= STALL_THRESHOLD else 'ok_with_lag'), stalled


@dataclass(frozen=True)
class SourceSpec:
    key: str
    title: str
    local_path: Path
    fetch: Callable[..., date]


SOURCES: tuple[SourceSpec, ...] = (
    SourceSpec('sw_industry', '申万一级行业指数', SW_SAMPLE, fetch_sw_latest),
    SourceSpec('margin', '沪深两融汇总', MARGIN_FILE, fetch_margin_latest),
)


def probe_one(spec: SourceSpec, *, reference_day: date,
              fetch: Callable[..., date] | None = None) -> dict[str, Any]:
    """单源探活：失败只记 ``probe_failed`` + 原因，不抛出、不重试。"""
    now = datetime.now().isoformat(timespec='seconds')
    local_last = _local_last_date(spec.local_path)
    runner = fetch or spec.fetch
    try:
        source_last = runner()
    except ProbeError as exc:
        return {'source': spec.key, 'last_available_date': None, 'probe_at': now,
                'stalled_trading_days': 0, 'status': 'probe_failed',
                'error': str(exc)}
    status, stalled = classify(local_last, source_last, reference_day)
    return {'source': spec.key,
            'last_available_date': source_last.isoformat(),
            'probe_at': now,
            'stalled_trading_days': stalled,
            'status': status}


def run_probe(*, reference_day: date | None = None,
              state_path: Path | str | None = None,
              fetchers: dict[str, Callable[..., date]] | None = None,
              throttle: float = THROTTLE_SEC) -> list[dict[str, Any]]:
    """串行探活两个源并把结果写入状态文件；返回每源一条记录。"""
    anchor = reference_day or reference_trading_day()
    results: list[dict[str, Any]] = []
    for index, spec in enumerate(SOURCES):
        if index and throttle > 0:
            time.sleep(throttle)
        fetch = (fetchers or {}).get(spec.key)
        results.append(probe_one(spec, reference_day=anchor, fetch=fetch))
    write_state(results, reference_day=anchor, state_path=state_path)
    return results


def write_state(results: list[dict[str, Any]], *, reference_day: date,
                state_path: Path | str | None = None) -> Path:
    """原子写状态文件（仅此一份 meta 侧车，不动正式表）。"""
    target = Path(state_path) if state_path else STATE_PATH
    payload = {
        'schema': 1,
        'updated_at': datetime.now().isoformat(timespec='seconds'),
        'reference_day': reference_day.isoformat(),
        'sources': results,
    }
    try:
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_name(target.name + '.tmp')
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + '\n',
                       encoding='utf-8')
        tmp.replace(target)
    except OSError as exc:
        sys.stderr.write(f'[probe] 状态文件写入失败（{target}）：{exc}\n')
    return target


def format_lines(results: list[dict[str, Any]]) -> list[str]:
    """每源一行摘要；``degraded`` 追加一行 ``[gate]`` 标记。"""
    titles = {spec.key: spec.title for spec in SOURCES}
    lines: list[str] = []
    for item in results:
        name = titles.get(item['source'], item['source'])
        if item['status'] == 'probe_failed':
            lines.append(f'[probe] {item["source"]}（{name}）status=probe_failed '
                         f'reason={item.get("error", "")}')
            continue
        lines.append(f'[probe] {item["source"]}（{name}）'
                     f'last_available_date={item["last_available_date"]} '
                     f'stalled_trading_days={item["stalled_trading_days"]} '
                     f'status={item["status"]}')
        if item['status'] == 'degraded':
            lines.append(f'[gate] degraded: {item["source"]}（{name}）'
                         f'源端连续 {item["stalled_trading_days"]} 个交易日未推进')
    return lines


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog='python tools/external_source_probe.py',
        description='外部源探活（申万行业指数 / 两融）：只读、失败不改链结果')
    parser.add_argument('--reference-day', type=date.fromisoformat, default=None,
                        help='参考交易日（默认取当天/上一交易日）')
    parser.add_argument('--state-path', type=Path, default=None,
                        help=f'状态文件路径（默认 {STATE_PATH}）')
    parser.add_argument('--json', action='store_true', help='以 JSON 输出结果')
    args = parser.parse_args(argv)
    results = run_probe(reference_day=args.reference_day,
                        state_path=args.state_path)
    if args.json:
        print(json.dumps(results, ensure_ascii=False, indent=2))
    else:
        for line in format_lines(results):
            print(line)
    return 0


if __name__ == '__main__':
    sys.exit(main())
