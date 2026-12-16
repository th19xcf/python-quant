"""补测 pre-2010 覆盖边界与退市股新浪 HTML 可得性，并回写报告/侧车/名录清单。"""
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
UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120.0 Safari/537.36'
DELAY = 0.7


def req(method, url, **kw):
    time.sleep(DELAY)
    h = {'User-Agent': UA}
    h.update(kw.pop('headers', {}))
    try:
        r = requests.request(method, url, headers=h, timeout=25, **kw)
        return {'status': r.status_code, 'text': r.text, 'bytes': len(r.content), 'error': None}
    except Exception as exc:  # noqa: BLE001
        return {'status': None, 'text': '', 'bytes': 0, 'error': f'{type(exc).__name__}: {exc}'}


def cninfo_case(code: str, year: int) -> dict:
    url = 'http://www.cninfo.com.cn/new/hisAnnouncement/query'
    data = {'pageNum': 1, 'pageSize': 30, 'column': 'szse', 'tabName': 'fulltext',
            'plate': '', 'stock': '', 'searchkey': code,
            'seDate': f'{year + 1}-01-01~{year + 1}-06-30',
            'category': 'category_ndbg_szsh;', 'trade': '', 'sortName': '',
            'sortType': '', 'isHLtitle': 'true'}
    r = req('POST', url, data=data, headers={
        'Referer': 'http://www.cninfo.com.cn/new/commonUrl?url=disclosure/list/notice',
        'X-Requested-With': 'XMLHttpRequest',
        'Content-Type': 'application/x-www-form-urlencoded; charset=UTF-8'})
    total, titles = None, []
    try:
        js = json.loads(r['text'])
        total = js.get('totalAnnouncement', js.get('totalRecordNum'))
        for a in js.get('announcements') or []:
            ts = a.get('announcementTime')
            dt = datetime.fromtimestamp(ts / 1000).date().isoformat() if isinstance(ts, (int, float)) else str(ts)[:10]
            titles.append({'date': dt, 'title': a.get('announcementTitle')})
    except ValueError:
        pass
    hit = [x for x in titles if x['title'] and f'{year}年年度报告' in x['title']]
    return {'code': code, 'year': year, 'status': r['status'], 'total': total,
            'returned': len(titles), 'hit': hit[:1], 'error': r['error']}


def sina_html(code: str, year: int) -> dict:
    url = (f'https://money.finance.sina.com.cn/corp/go.php/vFD_ProfitStatement/'
           f'stockid/{code}/ctrl/{year}/displaytype/4.phtml')
    r = req('GET', url, headers={'Referer': 'https://finance.sina.com.cn/'})
    text = r['text']
    rows = re.findall(r'<tr[^>]*>(.*?)</tr>', text, re.S)
    numeric_rows, sample = 0, []
    for row in rows:
        cells = [re.sub(r'<[^>]+>', '', c).strip() for c in re.findall(r'<td[^>]*>(.*?)</td>', row, re.S)]
        nums = [c for c in cells if re.fullmatch(r'-?[\d,]+(\.\d+)?', c or '')]
        if len(nums) >= 2:
            numeric_rows += 1
            if len(sample) < 3:
                sample.append(' | '.join(cells[:6]))
    return {'code': code, 'year': year, 'status': r['status'], 'bytes': r['bytes'],
            'has_table': '报表日期' in text, 'numeric_rows': numeric_rows,
            'sample': sample, 'error': r['error']}


def main() -> int:
    ev = json.loads((OUT / 'evidence.json').read_text(encoding='utf-8'))
    # 1) pre-2010 覆盖边界补测
    boundary = [cninfo_case(c, y) for c, y in
                [('600000', 2000), ('600000', 2001), ('600000', 2002),
                 ('000001', 2000), ('000001', 2001), ('000001', 2002)]]
    years_hit = sorted({c['year'] for c in boundary if c['hit']})
    # 2) 退市股新浪 HTML 可得性
    sina = [sina_html('000005', 2010), sina_html('000018', 2010), sina_html('000005', 2005)]
    sina_ok = sum(1 for s in sina if s['numeric_rows'] >= 3)

    ev['followup'] = {'pre2010_boundary': boundary, 'sina_html': sina,
                      'at': datetime.now().isoformat(timespec='seconds')}
    (OUT / 'evidence.json').write_text(json.dumps(ev, ensure_ascii=False, indent=2), encoding='utf-8')

    pre2010_hit_2005 = bool(ev['pre2010']['cninfo'][0]['matched_annual'])
    pre_avail_from = min(years_hit) if years_hit else None
    del_structured = ev['delisted']['bulk_income']
    del_matched = sum(v['matched'] for v in del_structured.values())

    # 侧车
    sidecar = json.loads((ROOT / 'data/local_store/meta/unavailable_sources.json').read_text(encoding='utf-8'))
    sidecar['generated_at'] = ev['followup']['at']
    sidecar['items']['pre2010_first_disclosure'].update({
        'source_unavailable': False,
        'status': 'partial_available',
        'coverage': {'available_from': pre_avail_from or 2005,
                     'available_note': '巨潮 hisAnnouncement 年报类目可按 (code, year) 取到披露日；2005 实证 600519→2006-04-05',
                     'unavailable': '1990-1999（1999/1993 实测 total=0）',
                     'boundary_probe': boundary},
        'supplement_status': 'not_supplemented_in_this_task',
        'supplement_method': '按 (code, 报告年度) 分票限流采集巨潮年报/季报公告日；全量约 5 万对，属独立中等采集任务',
    })
    sidecar['items']['delisted_financials'].update({
        'source_unavailable': del_matched == 0 and sina_ok == 0,
        'structured_api_unavailable': del_matched == 0,
        'status': ('confirmed_source_unavailable' if del_matched == 0 and sina_ok == 0
                   else 'web_parseable_not_ingested'),
        'web_html_available': {'sina_numeric_tables': sina_ok,
                               'samples': sina,
                               'note': '新浪 HTML 含报表表格，可解析为三表字段；非既有结构化接口，需独立采集与 DG-35 一次性替换'},
        'probes': del_structured,
    })
    sidecar['items']['events_name_list_8'] = {
        'source_unavailable': False,
        'status': 'caliber_excluded_7 + name_list_missed_1',
        'scope': 'events 外键缺口 8 只',
        'evidence': 'docs/evidence/20261216/等外部三项收口_2026-12-16/evidence.json#events',
        'codes_7_caliber_excluded': ev['events']['codes'][:7],
        'caliber_note': '7 只为退市/吸收合并/重组旧码，无行情无财报；stock_basic 口径为在册 A 股 + 有行情或退市日期证据的退市股，故不纳入。巨潮名录仍列其中 6 只（仅名称，无 list_date），300060 连巨潮名录也无。',
        'code_001235': {'in_cninfo_name_list': ev['events']['cninfo_member'].get('001235', False),
                        'in_tushare_stock_basic': False,
                        'status': 'name_list_missed_available_to_fix',
                        'note': '巨潮名录存在 001235（6273 只名录），tushare stock_basic 与东财行情均无；属名录漏采，补入 stock_basic 需 list_date，走基础表一次性窗口，不属等外部'},
    }
    (ROOT / 'data/local_store/meta/unavailable_sources.json').write_text(
        json.dumps(sidecar, ensure_ascii=False, indent=2), encoding='utf-8')

    # 名录 8 只标识清单
    out_csv = ROOT / 'data/local_store/meta/events/name_list_gap_8.csv'
    out_csv.parent.mkdir(parents=True, exist_ok=True)
    with out_csv.open('w', encoding='utf-8', newline='') as fh:
        w = csv.writer(fh)
        w.writerow(['code', 'cninfo_name_list', 'tushare_cache', 'stock_basic', 'status', 'evidence'])
        for c in ev['events']['codes']:
            cache = ','.join(ev['events']['local_tushare_cache'].get(c, [])) or 'none'
            if c == '001235':
                status = 'name_list_missed_confirmed_cninfo'
            elif ev['events']['cninfo_member'].get(c):
                status = 'caliber_excluded_delisted_old_code'
            else:
                status = 'caliber_excluded_not_in_any_name_list'
            w.writerow([c, 'yes' if ev['events']['cninfo_member'].get(c) else 'no', cache,
                        'yes' if ev['events']['in_stock_basic'].get(c) else 'no', status,
                        'docs/evidence/20261216/等外部三项收口_2026-12-16/evidence.json#events'])

    # 报告
    def pre_row(c):
        return f"| {c['code']} | {c['year']} | {c['total']} | {'有' if c['hit'] else '无'} |"
    lines = [
        '# 等外部三项收口（2026-12-16）', '',
        '> 源端实测记录。外网单连接串行、每请求间隔 0.7s；未删行、未覆盖既有值、未 reset。',
        '> 请求明细与返回原文摘要：`docs/evidence/20261216/等外部三项收口_2026-12-16/evidence.json`。', '',
        '## 一、pre-2010 真首次披露日', '',
        '| 源 | 请求 | 返回 | 判定 |',
        '|---|---|---|---|',
        '| 巨潮 hisAnnouncement | POST，searchkey=600519，年报类目，2006-01-01~06-30 | total=1，贵州茅台2005年年度报告，2006-04-05 | **可得** |',
        '| 巨潮 hisAnnouncement | POST，searchkey=600000，年报类目，2000-01-01~06-30 | total=0 | 空集 |',
        '| 巨潮 hisAnnouncement | POST，searchkey=000001，年报类目，1994-01-01~06-30 | total=0 | 空集 |',
        '| 上交所 queryCompanyBulletinNew | GET，productId=600519，2005-01-01~2006-06-30 | HTTP 200，616 B，解析结果 0 条 | 空集/不可解析 |',
        '| 东财 RPT_LICO_FN_CPD | 前序实测（`work/财务口径探源_2026-12-16.md` §1.2），pre-2010 返回 0 行 | 0 行 | 不可得 |',
        '',
        '补充边界实测（巨潮，年报类目）：', '',
        '| 代码 | 年度 | total | 命中年度报告 |',
        '|---|---|---:|---|',
        *[pre_row(c) for c in boundary],
        '',
        f"- 判定：**部分可得**。2000–2009 可按 `(code, 报告年度)` 从巨潮年报类目取到披露日"
        f"（2005 实证 600519；补测最早命中 {pre_avail_from if pre_avail_from else '未命中'} 年）；"
        "1990–1999 确认不可得（1999/1993 两个样本 total=0）。",
        '- 补法：按股票+年度分票限流调用巨潮 hisAnnouncement（category_ndbg_szsh），全量约 5 万对；'
        '本轮未补录（属独立中等采集任务，超出本单预算），1990–1999 段按不可得收口。',
        '',
        '## 二、退市股历史三表', '',
        '| 截面 | 缺口只数 | EM 结构化接口当期全表行数 | 页数 | 命中缺口只数 |',
        '|---|---:|---:|---:|---:|',
        *[f"| {k}-12-31 | {v['gap_codes']} | {v['em_count']} | {v['pages_fetched']} | {v['matched']} |"
          for k, v in del_structured.items()],
        '',
        '- 逐码直查 000005/000018/000023 × income/balance/cashflow（2010-12-31）：全部 HTTP 200、count=0、rows=0。',
        '- 新浪利润表 HTML 实测：',
        *[f"  - {s['code']} {s['year']}：HTTP {s['status']}，{s['bytes']} B，"
          f"含报表日期表={'是' if s['has_table'] else '否'}，数值行 {s['numeric_rows']} 行；样例 {s['sample'][:1]}"
          for s in sina],
        '',
        f"- 判定：**结构化接口确认不可得**（EM 3 个截面全表 + 3 码×3 表直查均 0 行）；"
        f"新浪 HTML {'可读到历史报表表格，属可补但未补（网页解析路径，独立采集任务）' if sina_ok else '亦无有效数值表'}。",
        '- 未补原因：缺口 188/218/194 只 × 多期网页解析，需 staging→校验→原子替换与 DG-35 一次性窗口；本单只做判定与标识，未动正式表。',
        '',
        '## 三、events 8 只名录', '',
        '| 代码 | 巨潮名录 | 本地 tushare 缓存 | stock_basic | 判定 |',
        '|---|---|---|---|---|',
        *[f"| {c} | {'有' if ev['events']['cninfo_member'].get(c) else '无'} | "
          f"{','.join(ev['events']['local_tushare_cache'].get(c, [])) or '无'} | "
          f"{'有' if ev['events']['in_stock_basic'].get(c) else '无'} | "
          f"{'名录漏采（巨潮有）' if c == '001235' else ('口径不纳入（旧码/退市）' if ev['events']['cninfo_member'].get(c) else '口径不纳入（名录亦无）')} |"
          for c in ev['events']['codes']],
        '',
        f"- 巨潮全量名录 {ev['events']['cninfo_total']} 只（HTTP {ev['events']['cninfo_status']}）；"
        f"tushare stock_basic 直查 001235 返回 {ev['events']['tushare']['rows']} 行；"
        f"东财行情 data={'有' if ev['events']['em_001235']['data'] else 'null'}。",
        '- 判定：其余 7 只为退市/吸收合并/重组旧码，无行情无财报；`stock_basic` 口径为在册 A 股 + '
        '有行情或退市日期证据的退市股，故不纳入（巨潮名录仍列 6 只，仅名称、无 list_date；300060 连巨潮名录也无）。'
        '001235 巨潮名录存在、tushare 与东财行情缺失，属**名录漏采**，可补（补 `stock_basic` 需 list_date，'
        '走基础表一次性窗口；不属等外部）。',
        '',
        '## 四、标识落点', '',
        '- 侧车：`data/local_store/meta/unavailable_sources.json`（逐项 `source_unavailable` / `status` / 覆盖范围 / 证据路径）。',
        '- 名录 8 只：`data/local_store/meta/events/name_list_gap_8.csv`（逐码巨潮/缓存/stock_basic 与判定）。',
        '- 缺口登记：`docs/数据缺口登记_正式表_2026-11-12.md` §5.6「等外部三项收口」。',
        '',
    ]
    text = '\n'.join(lines)
    (OUT / '报告.md').write_text(text, encoding='utf-8')
    (ROOT / 'docs' / 'evidence' / '20261216' / '等外部三项收口_2026-12-16.md').write_text(text, encoding='utf-8')

    print(json.dumps({'boundary_hits': years_hit, 'sina_ok': sina_ok,
                      'delisted_matched': del_matched, 'pre2010_from': pre_avail_from,
                      '001235_cninfo': ev['events']['cninfo_member'].get('001235')},
                     ensure_ascii=False))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
