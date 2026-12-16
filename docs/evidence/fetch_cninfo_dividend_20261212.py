"""复核 603435.SH / 688835.SH 权益分派是否已实施（2026-12-12）。

只读抓取，不写任何数据表：
1. 巨潮 topSearch 取 orgId，再拉全量公告标题，落 docs/evidence/cninfo_ann_603435_688835.csv；
2. 下载预案/方案公告与股东会决议 PDF 并抽取文本到 work/ann_20261212/；
3. 打印每只公告总数、分红相关标题、东方财富 F10 的分红进度与三个日期。
"""
from __future__ import annotations

import csv
import datetime as dt
import json
from pathlib import Path

import pdfplumber
import requests

WORK = Path(__file__).resolve().parent
OUT = WORK / 'ann_20261212'
HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)',
    'Referer': 'http://www.cninfo.com.cn/',
}
CODES = ('603435', '688835')
DOCS = {
    '603435_plan': 'finalpage/2026-10-28/1225631218.PDF',
    '603435_res': 'finalpage/2026-11-13/1225669249.PDF',
    '688835_plan': 'finalpage/2026-10-31/1225650788.PDF',
    '688835_res': 'finalpage/2026-11-17/1225674593.PDF',
}


def cninfo_all(code: str, org_id: str) -> list[list[str]]:
    rows: list[list[str]] = []
    for page in range(1, 4):
        payload = {
            'pageNum': str(page), 'pageSize': '30', 'column': 'sse',
            'tabName': 'fulltext', 'plate': '', 'stock': f'{code},{org_id}',
            'searchkey': '', 'secdate': '', 'tdate': '', 'type': '',
            'isHLtitle': 'true',
        }
        js = requests.post(
            'http://www.cninfo.com.cn/new/hisAnnouncement/query',
            data=payload, headers=HEADERS, timeout=25).json()
        anns = js.get('announcements') or []
        if not anns:
            break
        for ann in anns:
            day = (dt.datetime.fromtimestamp(ann['announcementTime'] / 1000, dt.timezone.utc)
                   + dt.timedelta(hours=8)).strftime('%Y-%m-%d')
            rows.append([code, day, ann['announcementTitle'], ann.get('adjunctUrl', '')])
    return rows


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    rows: list[list[str]] = []
    for code in CODES:
        loc = requests.post(
            'http://www.cninfo.com.cn/new/information/topSearch/query',
            data={'keyWord': code, 'maxNum': '10'}, headers=HEADERS, timeout=20).json()
        org_id = loc[0]['orgId']
        got = cninfo_all(code, org_id)
        rows.extend(got)
        hits = [r for r in got if any(k in r[2] for k in ('分配', '分派', '除权', '股息', '红利'))]
        print(f'{code} orgId={org_id} 公告 {len(got)} 条，分红相关 {len(hits)} 条：')
        for r in hits:
            print('  ', r[1], r[2], r[3])
    with open(WORK / 'cninfo_ann_603435_688835.csv', 'w',
              encoding='utf-8-sig', newline='') as fh:
        writer = csv.writer(fh)
        writer.writerow(['code', 'date', 'title', 'url'])
        writer.writerows(rows)
    print(f'共 {len(rows)} 条 -> {WORK / "cninfo_ann_603435_688835.csv"}')

    for name, rel in DOCS.items():
        resp = requests.get('http://static.cninfo.com.cn/' + rel, headers=HEADERS, timeout=30)
        pdf_path = OUT / f'{name}.pdf'
        pdf_path.write_bytes(resp.content)
        with pdfplumber.open(pdf_path) as pdf:
            text = '\n'.join((pg.extract_text() or '') for pg in pdf.pages)
        (OUT / f'{name}.txt').write_text(text, encoding='utf-8')
        print(f'{name}: {resp.status_code} {len(resp.content)} bytes / {len(text)} chars')

    for code in ('SH603435', 'SH688835'):
        js = requests.get(
            'https://emweb.securities.eastmoney.com/PC_HSF10/BonusFinancing/PageAjax',
            params={'code': code}, headers=HEADERS, timeout=25).json()
        print(code, json.dumps(js.get('fhyx', []), ensure_ascii=False))


if __name__ == '__main__':
    main()
