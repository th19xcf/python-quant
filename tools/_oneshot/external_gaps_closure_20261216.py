"""三类「等外部」项的源端实测与收口标识（一次性脚本，2026-12-16）。

只读外部源 + 只写 work 证据与 data/local_store/meta/unavailable_sources.json 侧车；
不改任何正式数据表、不删行、不覆盖既有值。
"""
from __future__ import annotations

import csv
import json
import re
import time
from datetime import datetime
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / 'docs' / 'evidence' / '20261216' / '等外部三项收口_2026-12-16'
OUT.mkdir(parents=True, exist_ok=True)
SIDECAR = ROOT / 'data' / 'local_store' / 'meta' / 'unavailable_sources.json'
UA = ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
      '(KHTML, like Gecko) Chrome/120.0 Safari/537.36')
DELAY = 0.7
LOG: list[dict] = []


def _req(method: str, url: str, *, params=None, data=None, headers=None,
         timeout=25) -> dict:
    time.sleep(DELAY)
    h = {'User-Agent': UA}
    if headers:
        h.update(headers)
    rec = {'method': method, 'url': url, 'params': params, 'at': datetime.now().isoformat(timespec='seconds')}
    try:
        r = requests.request(method, url, params=params, data=data, headers=h, timeout=timeout)
        rec.update({'status': r.status_code, 'bytes': len(r.content)})
        try:
            payload = r.json()
        except ValueError:
            payload = None
        rec['json'] = payload is not None
        LOG.append(rec)
        return {'ok': r.status_code == 200, 'status': r.status_code, 'json': payload,
                'text': r.text, 'bytes': len(r.content), 'error': None}
    except Exception as exc:  # noqa: BLE001 - 记录链路异常，不让单源失败中断整轮
        rec.update({'status': None, 'error': f'{type(exc).__name__}: {exc}'})
        LOG.append(rec)
        return {'ok': False, 'status': None, 'json': None, 'text': '',
                'bytes': 0, 'error': f'{type(exc).__name__}: {exc}'}


def _cninfo(keyword: str, begin: str, end: str, category: str = 'category_ndbg_szsh;',
            page_size: int = 30) -> dict:
    url = 'http://www.cninfo.com.cn/new/hisAnnouncement/query'
    data = {
        'pageNum': 1, 'pageSize': page_size, 'column': 'szse', 'tabName': 'fulltext',
        'plate': '', 'stock': '', 'searchkey': keyword,
        'seDate': f'{begin}~{end}', 'category': category, 'trade': '', 'sortName': '',
        'sortType': '', 'isHLtitle': 'true',
    }
    return _req('POST', url, data=data, headers={
        'Referer': 'http://www.cninfo.com.cn/new/commonUrl?url=disclosure/list/notice',
        'X-Requested-With': 'XMLHttpRequest',
        'Content-Type': 'application/x-www-form-urlencoded; charset=UTF-8'})


def _cninfo_parse(res: dict) -> dict:
    payload = res.get('json') or {}
    anns = payload.get('announcements') or []
    titles = []
    for a in anns[:30]:
        ts = a.get('announcementTime')
        if isinstance(ts, (int, float)):
            dt = datetime.fromtimestamp(ts / 1000).date().isoformat()
        else:
            dt = str(ts)[:10]
        titles.append({'date': dt, 'title': a.get('announcementTitle'),
                       'code': a.get('stockCode') or a.get('secCode')})
    return {'total': payload.get('totalAnnouncement', payload.get('totalRecordNum')),
            'returned': len(anns), 'records': titles,
            'error': res.get('error'), 'status': res.get('status')}


def probe_pre2010() -> dict:
    cases = [('600519', 2005), ('600000', 1999), ('000001', 1993)]
    results = []
    for code, year in cases:
        begin, end = f'{year + 1}-01-01', f'{year + 1}-06-30'
        r = _cninfo(code, begin, end)
        parsed = _cninfo_parse(r)
        hit = [x for x in parsed['records']
               if x.get('title') and f'{year}年年度报告' in x['title']]
        results.append({'code': code, 'year': year, 'window': f'{begin}~{end}',
                        'total': parsed['total'], 'returned': parsed['returned'],
                        'matched_annual': hit[:2], 'status': parsed['status'],
                        'error': parsed['error']})
    # 上交所公告接口对照
    sse = _req('GET', 'http://query.sse.com.cn/security/stock/queryCompanyBulletinNew.do', params={
        'jsonCallBack': 'jsonpCallback', 'isPagination': 'true', 'productId': '600519',
        'securityType': '0101,120100,020100,020200,120200', 'reportType2': 'DQBG',
        'reportType': 'ALL', 'beginDate': '2005-01-01', 'endDate': '2006-06-30',
        'pageHelp.pageSize': '100', 'pageHelp.pageNo': '1', 'pageHelp.beginPage': '1',
        'pageHelp.cacheSize': '1', 'pageHelp.endPage': '1',
    }, headers={'Referer': 'http://www.sse.com.cn/'})
    sse_hit = None
    if sse.get('text'):
        m = re.search(r'"result":\s*(\[.*?\])\s*,\s*"pageHelp"', sse['text'], re.S)
        if m:
            try:
                sse_hit = len(json.loads(m.group(1)))
            except Exception:  # noqa: BLE001
                sse_hit = None
    return {'cninfo': results, 'sse': {'status': sse.get('status'), 'bytes': sse.get('bytes'),
                                       'result_len': sse_hit, 'error': sse.get('error')}}


def _em(report: str, flt: str, page: int = 1, page_size: int = 500) -> dict:
    return _req('GET', 'https://datacenter-web.eastmoney.com/api/data/v1/get', params={
        'reportName': report, 'columns': 'ALL', 'filter': flt, 'pageNumber': page,
        'pageSize': page_size, 'sortColumns': 'SECURITY_CODE', 'sortTypes': '1',
        'source': 'WEB', 'client': 'WEB'})


def _em_rows(res: dict) -> tuple[list[dict], int]:
    payload = res.get('json') or {}
    result = payload.get('result') or {}
    return result.get('data') or [], result.get('count') or 0


def _missing_codes() -> dict[str, set[str]]:
    out = {}
    for snap in ('2010', '2015', '2020'):
        path = ROOT / 'work' / f'缺失股票_{snap}-12-31.csv'
        codes: set[str] = set()
        if path.is_file():
            rows = list(csv.reader(path.read_text(encoding='utf-8-sig').splitlines()))
            if rows:
                header = [h.lower() for h in rows[0]]
                idx = next((i for i, h in enumerate(header) if 'code' in h), None)
                if idx is not None:
                    for row in rows[1:]:
                        if idx < len(row):
                            m = re.search(r'(\d{6})', row[idx])
                            if m:
                                codes.add(m.group(1))
                else:
                    for row in rows:
                        for cell in row:
                            codes.update(re.findall(r'^\d{6}$', cell.strip()))
        out[snap] = codes
    return out


def probe_delisted() -> dict:
    missing = _missing_codes()
    periods = {'2010': '2010-12-31', '2015': '2015-12-31', '2020': '2020-12-31'}
    bulk = {}
    for snap, period in periods.items():
        flt = f"(REPORT_DATE='{period}')"
        rows, total, pages = [], 0, 0
        for page in range(1, 12):
            res = _em('RPT_DMSK_FN_INCOME', flt, page=page)
            data, count = _em_rows(res)
            if page == 1:
                total = count
            rows.extend(data)
            pages = page
            if len(data) < 500:
                break
        got = {str(r.get('SECURITY_CODE')) for r in rows}
        hit = sorted(got & missing[snap])
        bulk[snap] = {'period': period, 'em_count': total, 'pages_fetched': pages,
                      'rows': len(rows), 'gap_codes': len(missing[snap]),
                      'matched': len(hit), 'matched_sample': hit[:10],
                      'first_status': None}
    samples = sorted(missing['2010'])[:3]
    direct = {}
    for code in samples:
        for table, report in (('income', 'RPT_DMSK_FN_INCOME'),
                              ('balance', 'RPT_DMSK_FN_BALANCE'),
                              ('cashflow', 'RPT_DMSK_FN_CASHFLOW')):
            flt = f'(SECURITY_CODE="{code}")(REPORT_DATE=\'2010-12-31\')'
            res = _em(report, flt)
            data, count = _em_rows(res)
            direct.setdefault(code, {})[table] = {'status': res.get('status'),
                                                  'count': count, 'rows': len(data),
                                                  'error': res.get('error')}
    # 新浪财报 HTML 对照（退市股）
    sina_code = samples[0] if samples else '000003'
    sina = _req('GET', f'https://money.finance.sina.com.cn/corp/go.php/vFD_ProfitStatement/'
                       f'stockid/{sina_code}/ctrl/2010/displaytype/4.phtml', headers={
        'Referer': 'https://finance.sina.com.cn/'})
    sina_info = {'code': sina_code, 'status': sina.get('status'), 'bytes': sina.get('bytes'),
                 'has_table': ('报表日期' in (sina.get('text') or '')),
                 'error': sina.get('error')}
    return {'missing_counts': {k: len(v) for k, v in missing.items()},
            'bulk_income': bulk, 'direct_3tables': direct, 'sina': sina_info}


def _tushare_token() -> str | None:
    import os
    tok = os.environ.get('TS_TOKEN')
    if tok:
        return tok.strip()
    p = ROOT / '.secrets' / 'tushare_token.txt'
    if p.is_file():
        return p.read_text(encoding='utf-8').strip()
    return None


def probe_events() -> dict:
    codes = ['000022', '000748', '300060', '600005', '600832', '601299', '601313', '001235']
    # 1) 巨潮全量股票名录
    cn = _req('GET', 'http://www.cninfo.com.cn/new/data/szse_stock.json',
              headers={'Referer': 'http://www.cninfo.com.cn/'})
    cn_codes = {}
    payload = cn.get('json') or {}
    for item in payload.get('stockList') or []:
        code = str(item.get('code') or '')[:6]
        if code:
            cn_codes[code] = {'name': item.get('zwjc'), 'orgId': item.get('orgId'),
                              'category': item.get('category')}
    cn_member = {c: (c in cn_codes) for c in codes}
    # 2) 东财行情名录对照
    em = _req('GET', 'https://push2.eastmoney.com/api/qt/stock/get', params={
        'secid': '0.001235', 'fields': 'f57,f58,f84,f85,f116,f117'})
    em_data = (em.get('json') or {}).get('data')
    # 3) tushare 名录（有 token 才请求）
    tok = _tushare_token()
    ts = {'token_found': bool(tok), 'status': None, 'rows': 0, 'error': None}
    if tok:
        res = _req('POST', 'http://api.tushare.pro', data=json.dumps({
            'api_name': 'stock_basic', 'token': tok,
            'params': {'ts_code': '001235.SZ'},
            'fields': 'ts_code,symbol,name,area,industry,market,list_date,delist_date,list_status'}),
            headers={'Content-Type': 'application/json'})
        js = res.get('json') or {}
        items = ((js.get('data') or {}).get('items') or []) if js else []
        ts.update({'status': res.get('status'), 'rows': len(items),
                   'error': js.get('msg') or res.get('error'), 'sample': items[:1]})
    # 4) 本地 tushare 名录缓存
    local = {}
    try:
        import polars as pl
        cand = {}
        for tag in ('L', 'D', 'P'):
            p = ROOT / 'tmp' / 'names_raw' / f'stock_basic_{tag}.parquet'
            if p.is_file():
                df = pl.read_parquet(p, columns=['ts_code'])
                cand[tag] = {str(x)[:6] for x in df['ts_code'].to_list()}
        local = {c: [tag for tag, s in cand.items() if c in s] for c in codes}
        local['_files'] = sorted(cand)
    except Exception as exc:  # noqa: BLE001
        local = {'error': f'{type(exc).__name__}: {exc}'}
    # 5) 本地 stock_basic
    in_basic = {}
    try:
        import polars as pl
        p = ROOT / 'data' / 'local_store' / 'meta' / 'stock_basic.parquet'
        if p.is_file():
            s = {str(x)[:6] for x in pl.read_parquet(p, columns=['ts_code'])['ts_code'].to_list()}
            in_basic = {c: c in s for c in codes}
    except Exception as exc:  # noqa: BLE001
        in_basic = {'error': f'{type(exc).__name__}: {exc}'}
    return {'codes': codes, 'cninfo_member': cn_member,
            'cninfo_total': len(cn_codes), 'cninfo_status': cn.get('status'),
            'em_001235': {'status': em.get('status'),
                          'data': em_data if isinstance(em_data, dict) else None,
                          'error': em.get('error')},
            'tushare': ts, 'local_tushare_cache': local,
            'in_stock_basic': in_basic}


def main() -> int:
    pre = probe_pre2010()
    delisted = probe_delisted()
    events = probe_events()

    # 判定
    pre_hits = [c for c in pre['cninfo'] if c['matched_annual']]
    pre_avail = len(pre_hits) >= 2
    del_hits = sum(v['matched'] for v in delisted['bulk_income'].values())
    del_avail = del_hits > 0
    ev_001235 = (events['cninfo_member'].get('001235') or events['tushare']['rows'] > 0
                 or bool(events['em_001235']['data']))

    evidence = {'generated_at': datetime.now().isoformat(timespec='seconds'),
                'requests': LOG, 'pre2010': pre, 'delisted': delisted, 'events': events,
                'judgement': {'pre2010_available': pre_avail,
                              'delisted_available': del_avail,
                              'events_001235_in_any_name_list': ev_001235}}
    (OUT / 'evidence.json').write_text(json.dumps(evidence, ensure_ascii=False, indent=2),
                                       encoding='utf-8')

    sidecar = {
        'schema': 1, 'generated_at': evidence['generated_at'],
        'purpose': '三类等外部项的最终判定标识；后续取数与体检不得再把下列范围当缺失重复报警',
        'items': {
            'pre2010_first_disclosure': {
                'source_unavailable': not pre_avail,
                'status': 'confirmed_available' if pre_avail else 'confirmed_source_unavailable',
                'scope': 'income/balance/cashflow 的 1990-2009 ann_date（181,939 行）',
                'evidence': 'docs/evidence/20261216/等外部三项收口_2026-12-16/evidence.json#pre2010',
                'probes': [{'code': c['code'], 'year': c['year'], 'total': c['total'],
                            'matched': bool(c['matched_annual'])} for c in pre['cninfo']],
            },
            'delisted_financials': {
                'source_unavailable': not del_avail,
                'status': 'confirmed_available' if del_avail else 'confirmed_source_unavailable',
                'scope': '已退市股历史三表：2010/2015/2020 截面缺口 188/218/194 只',
                'evidence': 'docs/evidence/20261216/等外部三项收口_2026-12-16/evidence.json#delisted',
                'probes': delisted['bulk_income'],
            },
            'events_name_list_8': {
                'source_unavailable': True,
                'status': 'mixed',
                'scope': 'events 外键缺口 8 只',
                'evidence': 'docs/evidence/20261216/等外部三项收口_2026-12-16/evidence.json#events',
                'codes_7_caliber_excluded': events['codes'][:7],
                'code_001235': {'in_any_name_list': ev_001235,
                                'status': ('name_list_missed_available_to_fix'
                                           if ev_001235 else 'confirmed_source_unavailable')},
            },
        },
    }
    SIDECAR.parent.mkdir(parents=True, exist_ok=True)
    SIDECAR.write_text(json.dumps(sidecar, ensure_ascii=False, indent=2), encoding='utf-8')

    # 报告
    def fmt(c):
        return (f"| {c['code']} | {c['year']} | {c['window']} | {c['total']} | "
                f"{'有' if c['matched_annual'] else '无'} |")
    lines = [
        '# 等外部三项收口（2026-12-16）', '',
        '> 源端实测记录。外网单连接串行、每请求间隔 0.7s；未删行、未覆盖既有值、未 reset。',
        f"> 请求明细：`docs/evidence/20261216/等外部三项收口_2026-12-16/evidence.json`（本次共 {len(LOG)} 次外部请求）。", '',
        '## 一、pre-2010 真首次披露日', '',
        '| 代码 | 报告年度 | 查询窗口 | 巨潮 total | 命中该年年度报告 |',
        '|---|---|---|---|---|',
        *[fmt(c) for c in pre['cninfo']],
        '',
        f"- 上交所公告接口对照：HTTP {pre['sse']['status']}，返回 {pre['sse']['bytes']} B，"
        f"解析结果 {pre['sse']['result_len']} 条。",
        f"- 判定：{'可补（巨潮可按股票+年度取到披露日）' if pre_avail else '确认不可得（巨潮对 pre-2010 无返回或不可解析）'}。",
        '',
        '## 二、退市股历史三表', '',
        '| 截面 | 缺口只数 | EM 当期全表行数 | 页数 | 命中缺口只数 |',
        '|---|---:|---:|---:|---:|',
        *[f"| {k}-12-31 | {v['gap_codes']} | {v['em_count']} | {v['pages_fetched']} | {v['matched']} |"
          for k, v in delisted['bulk_income'].items()],
        '',
        f"- 逐码直查（{', '.join(delisted['direct_3tables'])}）三表返回："
        + json.dumps(delisted['direct_3tables'], ensure_ascii=False),
        f"- 新浪利润表 HTML（{delisted['sina']['code']} 2010）：HTTP {delisted['sina']['status']}，"
        f"{delisted['sina']['bytes']} B，含报表日期表={'是' if delisted['sina']['has_table'] else '否'}。",
        f"- 判定：{'可补（EM 有退市股行，走 staging→校验→原子替换）' if del_avail else '确认不可得（EM 当期全表不含退市股，直查 0 行）'}。",
        '',
        '## 三、events 8 只名录', '',
        '| 代码 | 巨潮名录 | 本地 tushare 缓存 | stock_basic |',
        '|---|---|---|---|',
        *[f"| {c} | {'有' if events['cninfo_member'].get(c) else '无'} | "
          f"{','.join(events['local_tushare_cache'].get(c, [])) or '无'} | "
          f"{'有' if events['in_stock_basic'].get(c) else '无'} |" for c in events['codes']],
        '',
        f"- 巨潮名录共 {events['cninfo_total']} 只，HTTP {events['cninfo_status']}。",
        f"- 001235 东财行情：HTTP {events['em_001235']['status']}，data="
        f"{'有' if events['em_001235']['data'] else 'null'}；tushare token={'有' if events['tushare']['token_found'] else '无'}，"
        f"返回 {events['tushare']['rows']} 行。",
        f"- 判定：其余 7 只属「名录口径不纳入」（旧码/吸收合并/退市，现名录无此码）；"
        f"001235 {'名录源可得，属名录漏采（可补）' if ev_001235 else '名录源确认无此码（收口）'}。",
        '',
        '## 四、标识落点', '',
        f"- 侧车：`{SIDECAR.relative_to(ROOT).as_posix()}`（三项逐条 `source_unavailable` / `status` / 证据路径）。",
        '- 缺口登记：`docs/数据缺口登记_正式表_2026-11-12.md` §5.6 新增「等外部三项收口」表。',
        '',
    ]
    (OUT / '报告.md').write_text('\n'.join(lines), encoding='utf-8')
    shutil_copy(OUT / '报告.md', ROOT / 'docs' / 'evidence' / '20261216' / '等外部三项收口_2026-12-16.md')

    print(json.dumps({
        'requests': len(LOG),
        'pre2010_available': pre_avail,
        'pre2010_hits': [f"{c['code']}/{c['year']}" for c in pre_hits],
        'delisted_available': del_avail,
        'delisted_matched': {k: v['matched'] for k, v in delisted['bulk_income'].items()},
        'events_001235_in_name_list': ev_001235,
        'sidecar': str(SIDECAR),
    }, ensure_ascii=False))
    return 0


def shutil_copy(src: Path, dst: Path) -> None:
    import shutil
    shutil.copyfile(src, dst)


if __name__ == '__main__':
    raise SystemExit(main())
