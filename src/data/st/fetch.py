"""ST 原始数据采集（巨潮公告 + 深交所简称变更，限速 + 退避 + 断点续跑）。

从 :mod:`src.data.st_history` 原样切出：本模块只负责「联网取数 → 原始缓存落盘
→ 续跑断点」，不做区间重建、不写正式表。``st_history`` 保留门面并 re-export
全部名字，既有 import 路径与 CLI 入口不变。
"""
from __future__ import annotations

import json
import time
from datetime import date, datetime
from pathlib import Path
from typing import Any, Iterable

import polars as pl
import requests
from loguru import logger

from src.data.st.io_helpers import _load_frame, _write_parquet_atomic
from src.data.st.paths import raw_dir, state_path
from src.data.st.pure import (
    _RAW_NOTICE_SCHEMA,
    _RAW_SZ_SCHEMA,
    _TAG_RE,
    _code_to_ts,
)

CNINFO_URL = 'http://www.cninfo.com.cn/new/hisAnnouncement/query'
CNINFO_HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)',
    'Referer': 'http://www.cninfo.com.cn/new/commonUrl?url=disclosure/list/notice',
    'X-Requested-With': 'XMLHttpRequest',
}
CNINFO_KEYWORDS = ('风险警示', '特别处理')
CNINFO_PAGE_SIZE = 30
CNINFO_SLEEP = 0.35


def _cninfo_payload(keyword: str, year: int, page: int) -> dict[str, Any]:
    return {
        'pageNum': page, 'pageSize': CNINFO_PAGE_SIZE, 'column': 'sse',
        'tabName': 'fulltext', 'plate': '', 'stock': '', 'searchkey': keyword,
        'secid': '', 'category': '', 'trade': '',
        'seDate': f'{year}-01-01~{year}-12-31',
        'sortName': '', 'sortType': '', 'isHLtitle': 'true',
    }


def _post_with_retry(session: requests.Session, payload: dict[str, Any],
                     retries: int = 3) -> dict[str, Any]:
    delay = 2.0
    last_exc: Exception | None = None
    for attempt in range(retries + 1):
        try:
            resp = session.post(CNINFO_URL, data=payload, headers=CNINFO_HEADERS, timeout=25)
            if resp.status_code == 200:
                return dict(resp.json())
            last_exc = RuntimeError(f'cninfo HTTP {resp.status_code}')
            if resp.status_code not in (403, 429, 500, 502, 503, 504) or attempt >= retries:
                raise last_exc
        except (requests.RequestException, ValueError) as exc:  # 网络/JSON 解析失败
            last_exc = exc
            if attempt >= retries:
                raise
        logger.warning(f'[st] 巨潮请求失败，退避 {delay:.0f}s 重试: {last_exc}')
        time.sleep(delay)
        delay *= 2
    raise RuntimeError(f'cninfo 请求失败: {last_exc}')


def fetch_cninfo_chunk(keyword: str, year: int, session: requests.Session) -> dict[str, Any]:
    """抓取「关键词 + 年份」的全部公告页（单次 30 条/页）。"""
    rows: list[dict[str, Any]] = []
    total = 0
    page = 1
    while page <= 400:
        data = _post_with_retry(session, _cninfo_payload(keyword, year, page))
        if page == 1:
            total = int(data.get('totalRecordNum') or 0)
        for item in data.get('announcements') or []:
            stamp = item.get('announcementTime')
            rows.append({
                'notice_id': str(item.get('announcementId') or ''),
                'sec_code': str(item.get('secCode') or '').zfill(6),
                'sec_name': str(item.get('secName') or ''),
                'title': _TAG_RE.sub('', str(item.get('announcementTitle') or '')),
                'publish_date': date.fromtimestamp(float(stamp) / 1000.0) if stamp else None,
            })
        if not data.get('hasMore') or not data.get('announcements'):
            break
        if len(rows) >= total > 0:
            break
        page += 1
        time.sleep(CNINFO_SLEEP)
    complete = len(rows) >= total
    return {'keyword': keyword, 'year': year, 'total': total,
            'fetched': len(rows), 'complete': complete, 'rows': rows}


def _fetch_sz_official() -> list[dict[str, Any]]:
    import akshare as ak  # 重量级可选依赖，延迟导入

    frame = ak.stock_info_sz_change_name(symbol='简称变更')
    rows: list[dict[str, Any]] = []
    for item in frame.itertuples(index=False):
        change_date = item.变更日期
        rows.append({
            'code': _code_to_ts(str(item.证券代码)),
            'change_date': change_date if isinstance(change_date, date)
            else date.fromisoformat(str(change_date)[:10]),
            'name_prev': str(item.变更前简称),
            'name_new': str(item.变更后简称),
        })
    return rows


def sync_sources(store_root: Path | str, *, years: Iterable[int] | None = None,
                 force: bool = False, log_root: Path | str = Path('logs/st_history'),
                 with_sz: bool = True) -> dict[str, Any]:
    """抓取并落盘原始数据（增量：已完成的年份跳过，当年始终刷新）。"""
    root = Path(store_root)
    rdir = raw_dir(root)
    rdir.mkdir(parents=True, exist_ok=True)
    state: dict[str, Any] = {}
    if state_path(root).is_file():
        state = json.loads(state_path(root).read_text(encoding='utf-8'))

    run_id = datetime.now().strftime('%Y%m%d_%H%M%S')
    archive = Path(log_root) / run_id
    archive.mkdir(parents=True, exist_ok=True)
    report: dict[str, Any] = {'run_id': run_id, 'archive': str(archive), 'chunks': []}

    if with_sz:
        sz_rows = _fetch_sz_official()
        sz_frame = pl.DataFrame(sz_rows, schema=_RAW_SZ_SCHEMA)
        _write_parquet_atomic(sz_frame, rdir / 'sz_change_name.parquet')
        sz_frame.write_csv(archive / 'sz_change_name.csv')
        state['sz'] = {'fetched_at': datetime.now().isoformat(timespec='seconds'),
                       'rows': sz_frame.height}
        report['sz_rows'] = sz_frame.height

    today_year = date.today().year
    target_years = list(years) if years else list(range(2002, today_year + 1))
    notices = _load_frame(rdir / 'cninfo_notices.parquet', _RAW_NOTICE_SCHEMA)
    session = requests.Session()
    cn_state: dict[str, dict[str, Any]] = state.setdefault('cninfo', {})
    for keyword in CNINFO_KEYWORDS:
        bucket = cn_state.setdefault(keyword, {})
        for year in target_years:
            key = str(year)
            cached = bucket.get(key) or {}
            if not force and cached.get('complete') and year != today_year:
                continue
            chunk = fetch_cninfo_chunk(keyword, year, session)
            bucket[key] = {'total': chunk['total'], 'fetched': chunk['fetched'],
                           'complete': chunk['complete'],
                           'fetched_at': datetime.now().isoformat(timespec='seconds')}
            if chunk['rows']:
                new_frame = pl.DataFrame(chunk['rows'], schema=_RAW_NOTICE_SCHEMA)
                notices = pl.concat([notices, new_frame], how='vertical_relaxed')
            (archive / f'cninfo_{keyword}_{year}.json').write_text(
                json.dumps(chunk['rows'], ensure_ascii=False, default=str),
                encoding='utf-8')
            report['chunks'].append({'keyword': keyword, 'year': year,
                                     'total': chunk['total'], 'fetched': chunk['fetched'],
                                     'complete': chunk['complete']})
            logger.info(f'[st] {keyword} {year}: {chunk["fetched"]}/{chunk["total"]}')

    if notices.height:
        notices = notices.unique(subset=['notice_id'], keep='last').sort(['publish_date', 'notice_id'])
    _write_parquet_atomic(notices, rdir / 'cninfo_notices.parquet')
    state['updated_at'] = datetime.now().isoformat(timespec='seconds')
    state_file = state_path(root)
    state_file.parent.mkdir(parents=True, exist_ok=True)
    state_file.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding='utf-8')
    report['notice_rows'] = notices.height
    (archive / 'manifest.json').write_text(
        json.dumps(report, ensure_ascii=False, indent=2), encoding='utf-8')
    return report
