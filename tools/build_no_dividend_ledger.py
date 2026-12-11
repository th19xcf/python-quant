# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/daily_update.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""构建「已确认无分红 / 未确认覆盖」判定清单（只读原始因子与分红表，不覆盖记录）。

判定门槛（严格）：
* ``confirmed_no_dividend``：只认独立证据——分红接口对该代码返回明确空记录
  （代码在本地名录中存在、接口正常返回 0 行）。由 ``--probe`` 逐只串行取证。
  退市股另有分支：至少两个独立第三方源、全历史均为「不分配」、覆盖到摘牌前
  报告期且无退市后占位行（``delisted-2src-wide-v1``），才判确认无分红。
* ``local_dividend_missing``：股本变动表显示该代码在本地行情区间内有
  「送股/转增上市」生效日，但本地分红表无记录——属本地缺行，需按股本表补录
  送转并补采现金分红，**不是**源端未覆盖。
* ``unconfirmed_coverage``：其余无分红记录的标的。因子全 1 或全市场年度分红表
  无该代码都不算「确认无分红」，只能是「源端未覆盖/无法区分」。

输出：``data/local_store/meta/dividend_status/no_dividend_ledger.parquet``
（字段说明见同目录 ``README.md``）。
"""
from __future__ import annotations

import argparse
import json
import re
import time
from datetime import date, datetime
from pathlib import Path

import polars as pl

from src.data.atomic_write import write_parquet_atomic, write_text_atomic
from src.data.manifest_refresh import file_facts

ROOT = Path(__file__).resolve().parents[1]
STORE = ROOT / 'data' / 'local_store'
OUT_DIR = STORE / 'meta' / 'dividend_status'
OUT_PATH = OUT_DIR / 'no_dividend_ledger.parquet'

COLUMNS = ['ts_code', 'name', 'kind', 'status', 'judgement_basis',
           'evidence_source', 'evidence_date', 'decided_at',
           'probe_attempts', 'probe_result_seq', 'rule_version', 'evidence_kind']
RULE_VERSION = 'probe-2req-stable-v1'
#: 退市股「多源全历史均为不分配」判定口径：与在市标的的两源空返分离，
#: 要求至少两个独立第三方源、覆盖到摘牌前报告期、且不含退市后占位行。
RULE_VERSION_DELISTED = 'delisted-2src-wide-v1'
#: 台账持久取证仓：个股逐只取证 JSON 与 window_rejected 汇总都落在这里，
#: 月度全量重建直接复用，不依赖 work/ 临时目录。
STOCK_EVIDENCE_GLOB = 'probe_evidence_stock_*.json'
WINDOW_REJECTED_PATH = OUT_DIR / 'window_rejected_stock.csv'
FUND_PROBE_SOURCE = 'akshare:fund_open_fund_info_em(分红送配详情)'
#: 个股两源：东财详情（akshare 同源，``result=None`` 空结果已修正）+ 巨潮历史分红
STOCK_PROBE_SOURCE = ('em:RPT_SHAREBONUS_DET(akshare:stock_fhps_detail_em 同源，'
                      '空结果修正)+akshare:stock_dividend_cninfo')
#: 股本变动表里「送股/转增上市」的变动原因关键字。依据：股本区间事实表的
#: ``effective_date`` 取除权日（见 ``src/data/local_store/share_capital.py``
#: 模块文档「生效日选择」），因此该行落在本地行情区间内，就等价于本代码在
#: 区间内确实发生过送转除权，本地分红表必须有对应行。
SPLIT_REASON_PATTERN = r'送股|转增'
SHARES_SOURCE = 'meta/factors/stock_shares.parquet(change_reason 含送股/转增)'


def _load_evidence_json(path: Path) -> dict[str, dict]:
    """读持久个股取证 JSON（``probe_evidence_stock_*.json``）。

    记录字段与 CSV 对齐；额外支持 ``basis``（逐字保留的判定依据）与
    ``final_status``（该代码的最终状态），用于退市股等「证据在手但需原始件」
    的标的，重建时按原文直出，不被通用文案覆盖。
    """
    doc = json.loads(path.read_text(encoding='utf-8'))
    out: dict[str, dict] = {}
    for rec in doc.get('codes') or []:
        code = rec.get('ts_code') or ''
        if not code:
            continue
        em_seq = rec.get('em_seq')
        cn_seq = rec.get('cninfo_seq')
        if isinstance(em_seq, str):
            em_seq = [s for s in em_seq.split('/') if s]
        if isinstance(cn_seq, str):
            cn_seq = [s for s in cn_seq.split('/') if s]
        seq: list[str] = []
        seq.extend(f'em:{s}' for s in (em_seq or []))
        seq.extend(f'cninfo:{s}' for s in (cn_seq or []))
        rows = rec.get('rows')
        if rows is None:
            rows = max(int(rec.get('rows_em') or 0), int(rec.get('rows_cninfo') or 0))
        out[code] = {
            'source': rec.get('source') or '',
            'date': str(rec.get('evidence_date') or rec.get('probed_at') or '')[:10],
            'attempts': int(rec.get('attempts') or len(seq)),
            'seq': seq,
            'verdict': rec.get('verdict') or '',
            'error': rec.get('error') or '',
            'rows': int(rows or 0),
            'basis_override': rec.get('basis') or '',
            'final_status': rec.get('final_status') or '',
            'evidence_kind': rec.get('evidence_kind') or '',
            'no_dividend_sources': rec.get('no_dividend_sources') or [],
        }
    return out


def load_evidence(csv_path: str) -> dict[str, dict]:
    """读全量取证明细（ts_code/尝试次数/各次结果/判定/错误信息/探测时刻）。

    支持 CSV（基金 ``progress.csv``、个股 ``progress.csv``）与持久 JSON。
    """
    if Path(csv_path).suffix.lower() == '.json':
        return _load_evidence_json(Path(csv_path))
    frame = pl.read_csv(csv_path, infer_schema_length=0)
    out: dict[str, dict] = {}
    for rec in frame.to_dicts():
        # 兼容两种表头：outputs 中文明细 与 work/ 断点 progress.csv（英文）
        seq_txt = rec.get('各次结果') or rec.get('result_seq') or ''
        seq = [s for s in str(seq_txt).split('/') if s]
        if not seq and (rec.get('em_seq') or rec.get('cninfo_seq')):
            # 个股探针分源记录：东财在前、巨潮在后，逐次带来源前缀
            for source_key, label in (('em_seq', 'em'), ('cninfo_seq', 'cninfo')):
                seq.extend(f'{label}:{s}' for s in
                           str(rec.get(source_key) or '').split('/') if s)
        code = rec.get('ts_code') or rec.get('代码') or ''
        out[code] = {
            'source': rec.get('source') or '',
            'date': str(rec.get('探测时刻') or rec.get('probed_at') or '')[:10],
            'attempts': int(rec.get('尝试次数') or rec.get('attempts') or len(seq)),
            'seq': seq,
            'verdict': rec.get('判定') or rec.get('verdict') or '',
            'error': rec.get('错误信息') or rec.get('error') or '',
            'rows': int(rec.get('最大返回条数') or rec.get('max_rows') or 0),
            'basis_override': '',
            'final_status': '',
            'evidence_kind': '',
            'no_dividend_sources': [],
        }
    return out


def load_durable_stock_evidence(out_dir: Path | None = None) -> dict[str, dict]:
    """合并 ``meta/dividend_status/probe_evidence_stock_*.json``（后者覆盖前者）。"""
    root = out_dir or OUT_DIR
    merged: dict[str, dict] = {}
    if not root.is_dir():
        return merged
    for path in sorted(root.glob(STOCK_EVIDENCE_GLOB)):
        try:
            merged.update(_load_evidence_json(path))
        except (OSError, ValueError, TypeError):
            continue
    return merged


def load_window_rejected(path: Path | None = None) -> dict[str, dict]:
    """读「事件早于本地行情起点」汇总；默认取台账目录持久副本。"""
    path = path or WINDOW_REJECTED_PATH
    if not path.is_file():
        return {}
    return {rec['ts_code']: rec
            for rec in pl.read_csv(path, infer_schema_length=0).to_dicts()}


_VENDOR_HINTS = (
    ('sina', ('sina', '新浪')),
    ('ths', ('ths', '同花顺')),
    ('em', ('eastmoney', '东财', 'rpt_sharebonus', 'stock_fhps_detail_em')),
    ('cninfo', ('cninfo', '巨潮')),
)


def _source_vendor(source: str) -> str:
    """来源串 → 数据商短名；认不出时用原文，保证不同源不会被并成一个。"""
    text = str(source or '').lower()
    for vendor, keys in _VENDOR_HINTS:
        if any(key in text for key in keys):
            return vendor
    return text or 'unknown'


_VENDOR_LABEL = {'sina': '新浪', 'ths': '同花顺', 'em': '东财', 'cninfo': '巨潮'}


def _vendor_label(source: str) -> str:
    vendor = _source_vendor(source)
    return _VENDOR_LABEL.get(vendor, vendor)


def _year_of(text: str) -> int | None:
    match = re.search(r'(\d{4})', str(text or ''))
    return int(match.group(1)) if match else None


def delisted_no_dividend_check(ev: dict, list_status: str,
                               delist_date: date | None) -> tuple[bool, str]:
    """退市股「多源全历史均为不分配」判定；返回 (是否成立, 不成立原因)。

    门槛（四项同时满足才确认）：
    1. 标的已退市（名录 status != 'L' 且有摘牌日）；
    2. 至少两个**独立**第三方源（按数据商去重后 >= 2）；
    3. 每源 rows>0、现金分红与送转均为 0、无退市后占位行；
    4. 每源覆盖到摘牌前一年的报告期，且末条日期不晚于摘牌日。
    """
    if list_status == 'L' or not delist_date:
        return False, '非退市标的'
    if isinstance(delist_date, str):
        try:
            delist_date = date.fromisoformat(delist_date[:10])
        except ValueError:
            return False, '摘牌日无法解析'
    sources = ev.get('no_dividend_sources') or []
    if len(sources) < 2:
        return False, f'仅 {len(sources)} 个源'
    if len({_source_vendor(s.get('source') or '') for s in sources}) < 2:
        return False, '源不独立'
    delist_year = delist_date.year
    for src in sources:
        label = _vendor_label(src.get('source') or '')
        if int(src.get('rows') or 0) <= 0:
            return False, f'{label} 无记录'
        if (float(src.get('cash_div_max') or 0) > 0
                or float(src.get('share_div_max') or 0) > 0):
            return False, f'{label} 存在分红或送转'
        if int(src.get('post_delist_rows') or 0) > 0:
            return False, f'{label} 含退市后占位行'
        last_date = str(src.get('last_date') or '')[:10]
        if last_date:
            try:
                if date.fromisoformat(last_date) > delist_date:
                    return False, f'{label} 末条晚于摘牌日'
            except ValueError:
                pass
        covered = _year_of(src.get('period_last') or '') or _year_of(last_date)
        if covered is None or covered < delist_year - 1:
            return False, f'{label} 未覆盖到摘牌前一年'
    return True, ''


def all_one_codes(path: Path, factor_col: str = 'qfq_factor') -> dict[str, int]:
    """因子全为 1.0 的代码与行数。"""
    frame = pl.read_parquet(path, columns=['ts_code', factor_col])
    grouped = frame.group_by('ts_code').agg(
        pl.len().alias('rows'),
        pl.col(factor_col).min().alias('lo'),
        pl.col(factor_col).max().alias('hi'),
        pl.col(factor_col).null_count().alias('nulls'),
    )
    hit = grouped.filter(
        (pl.col('lo') == 1.0) & (pl.col('hi') == 1.0) & (pl.col('nulls') == 0))
    return dict(zip(hit['ts_code'].to_list(), hit['rows'].to_list(), strict=False))


def dividend_counts(path: Path) -> dict[str, int]:
    frame = pl.read_parquet(path, columns=['ts_code'])
    grouped = frame.group_by('ts_code').len()
    return dict(zip(grouped['ts_code'].to_list(), grouped['len'].to_list(), strict=False))


def _quote_window(quote_root: Path, code: str) -> tuple[date, date] | None:
    """本代码本地行情的 [首日, 末日]；无行情文件或空文件返回 None。"""
    market = code.rsplit('.', 1)[-1].lower()
    path = quote_root / market / f'{code}.parquet'
    if not path.exists():
        return None
    try:
        dates = pl.read_parquet(path, columns=['date'])['date']
    # 只吞「读文件失败」这一类：损坏 parquet 抛 PolarsError，缺文件/权限抛 OSError；
    # 其余异常（如列缺失）应照常上抛，避免把逻辑错误误判成无窗口。
    except (OSError, pl.exceptions.PolarsError):
        return None
    if dates.len() == 0:
        return None
    return dates.min(), dates.max()


def share_split_codes(shares_path: Path, quote_root: Path,
                      codes: set[str] | None = None) -> dict[str, list[str]]:
    """股本表在本地行情区间内有「送股/转增上市」的代码 → 生效日列表。

    这条规则替代「无分红记录就归 unconfirmed_coverage」的旧口径：股本变动表
    的生效日取除权日，事件落在行情区间内说明本代码确实送转过，本地分红表
    缺行属可补录，不应继续挂在「等外部」。命中后由调用方判
    ``local_dividend_missing``。
    """
    if not shares_path.exists():
        return {}
    frame = pl.read_parquet(
        shares_path, columns=['ts_code', 'effective_date', 'total_share', 'change_reason'])
    frame = frame.sort(['ts_code', 'effective_date']).with_columns(
        (pl.col('total_share') / pl.col('total_share').shift(1).over('ts_code') - 1)
        .alias('_ratio'))
    # 只认总股本确实增加的送转（ratio>0）。股权分置改革等「送股上市」常伴随
    # 总股本不变（ratio=0），不构成除权，不能据此判本地分红缺行。
    hit = frame.filter(
        pl.col('change_reason').fill_null('').str.contains(SPLIT_REASON_PATTERN)
        & (pl.col('_ratio') > 0.001))
    if codes is not None:
        hit = hit.filter(pl.col('ts_code').is_in(sorted(codes)))
    out: dict[str, list[str]] = {}
    for code in hit['ts_code'].unique().to_list():
        window = _quote_window(quote_root, code)
        if window is None:
            continue
        lo, hi = window
        dates = hit.filter(pl.col('ts_code') == code)['effective_date']
        inside = sorted({d.isoformat() for d in dates
                         if d is not None and lo <= d <= hi})
        if inside:
            out[code] = inside
    return out


def probe_fund(symbol: str) -> tuple[str, int | None, str]:
    """单只基金分红接口取证；返回 (状态, 行数, 错误)。"""
    import akshare as ak
    try:
        frame = ak.fund_open_fund_info_em(symbol=symbol, indicator='分红送配详情')
    except Exception as exc:  # noqa: BLE001 - 东财接口异常类型不稳定
        return 'error', None, f'{type(exc).__name__}: {exc}'
    return ('empty' if len(frame) == 0 else 'rows'), len(frame), ''


def probe_stock(symbol: str) -> tuple[str, int | None, str]:
    import akshare as ak
    try:
        frame = ak.stock_fhps_detail_em(symbol=symbol)
    except Exception as exc:  # noqa: BLE001
        return 'error', None, f'{type(exc).__name__}: {exc}'
    return ('empty' if len(frame) == 0 else 'rows'), len(frame), ''


def write_ledger_manifest() -> None:
    """按磁盘实测写侧车 manifest（台账重建后必须刷新，否则全库 check 报未定位）。"""
    facts = file_facts(OUT_PATH)
    payload = {
        'path': 'meta/dividend_status/no_dividend_ledger.parquet',
        'dataset': ('「已确认无分红 / 未确认覆盖」判定清单：一行 = 一只标的在某一判定状态下'
                    '的一条判定记录，字段说明见同目录 README.md。'),
        'source': ('由 tools/build_no_dividend_ledger.py 生成：confirmed_no_dividend 只认'
                   '独立探针取证（接口明确返回空记录）；股本表区间内送股/转增上市的判'
                   'local_dividend_missing（可补录）；其余归 unconfirmed_coverage。'
                   '本侧车只记录该表的磁盘实测统计（rows/bytes/sha256）。'),
        'authority': ('tools/build_no_dividend_ledger.py 是该清单的唯一产者，'
                      'src/data/managers/data_fetcher.py 只读消费；本侧车是分片记账，不自立权威。'),
        'semantics': ('一行 = 一条判定记录；status 取值 confirmed_no_dividend / '
                      'local_dividend_missing / unconfirmed_coverage。confirmed_no_dividend 只认'
                      '独立探针明确空返；local_dividend_missing 表示源端已有证据（分红记录或'
                      '股本表送转）而本地缺行、可补录；「因子全 1」或「年度分红表无该代码」都不构成'
                      '确认无分红，不得据此改写 status。evidence_kind 区分证据来源：'
                      'probe_stable_empty / source_records_out_of_window / shares_split_in_window / '
                      'probe_rows_local_missing / probe_error / delisted_pending_original / '
                      'delisted_multi_source_no_dividend / probe_empty_unverifiable / no_evidence；'
                      '只有 probe_*、out_of_window 与 delisted_multi_source_no_dividend 属已取证，'
                      'no_evidence 表示未验证。退市股走 delisted-2src-wide-v1：至少两个独立源、'
                      '覆盖到摘牌前报告期、无退市后占位行才判 confirmed_no_dividend。'),
        'rows': facts['rows'],
        'bytes': facts['bytes'],
        'sha256': facts['sha256'],
        'columns': facts['columns'],
        'generated_at': datetime.now().isoformat(timespec='seconds'),
    }
    write_text_atomic(json.dumps(payload, ensure_ascii=False, indent=2) + '\n',
                      OUT_PATH.with_suffix('.manifest.json'))


def build(probe_codes: list[str], delay: float,  # noqa: C901
          evidence: dict[str, dict] | None = None,
          preserve_non_stock: bool = False,
          window_rejected: dict[str, dict] | None = None) -> pl.DataFrame:
    fund_basic = pl.read_parquet(STORE / 'meta' / 'fund_basic.parquet',
                                 columns=['ts_code', 'name', 'fund_type'])
    window_rejected = window_rejected or {}
    # 持久副本兜底：月度全量重建不带 --window-rejected 时也要复用 12-07 的
    # 「事件早于本地行情起点」结论，不能退化成「有记录=本地缺行」。
    durable_window = load_window_rejected()
    if durable_window:
        durable_window.update(window_rejected)
        window_rejected = durable_window
    stock_basic = pl.read_parquet(STORE / 'meta' / 'stock_basic.parquet',
                                  columns=['ts_code', 'name'])
    fund_names = dict(zip(fund_basic['ts_code'].to_list(), fund_basic['name'].to_list(),
                          strict=False))
    fund_types = dict(zip(fund_basic['ts_code'].to_list(),
                          fund_basic['fund_type'].to_list(), strict=False))
    stock_names = dict(zip(stock_basic['ts_code'].to_list(),
                           stock_basic['name'].to_list(), strict=False))
    stock_status = {
        rec['ts_code']: (rec['status'], rec['delist_date'])
        for rec in pl.read_parquet(
            STORE / 'meta' / 'stock_basic.parquet',
            columns=['ts_code', 'status', 'delist_date']).to_dicts()
    }

    fund_one = all_one_codes(STORE / 'factors' / 'fund_adj_factor.parquet')
    stock_one = all_one_codes(STORE / 'factors' / 'stock_adj_factor.parquet')
    fund_div = dividend_counts(STORE / 'factors' / 'fund_dividend.parquet')
    stock_div = dividend_counts(STORE / 'factors' / 'stock_dividend.parquet')
    # 只为「无分红记录」的个股算，避免给全市场读行情窗口
    split_codes = share_split_codes(
        STORE / 'meta' / 'factors' / 'stock_shares.parquet',
        STORE / 'quotes' / 'stock',
        codes={c for c in stock_one if stock_div.get(c, 0) == 0})

    decided = date.today().isoformat()
    probed_evidence: dict[str, dict] = {}
    if evidence is None:
        evidence = {}
        for code in probe_codes:
            symbol = code.split('.')[0]
            is_fund = code in fund_types
            probe = probe_fund if is_fund else probe_stock
            source = FUND_PROBE_SOURCE if is_fund else STOCK_PROBE_SOURCE
            # 同一代码连查两次：单次空返回可能是接口瞬时空，两次都空才算确认无分红
            results = [probe(symbol) for _ in range(2)]
            time.sleep(delay)
            seq = [r[0] for r in results]
            counts = [r[1] for r in results if r[0] == 'rows' and r[1]]
            if counts:
                verdict = 'rows' if seq.count('rows') == 2 else 'unstable_source'
            elif 'error' in seq:
                verdict = 'error'
            else:
                verdict = 'stable_empty'
            evidence[code] = {
                'source': source, 'date': decided, 'attempts': len(results),
                'seq': seq, 'verdict': verdict,
                'error': next((r[2] for r in results if r[2]), ''),
                'rows': max(counts) if counts else 0,
            }
            probed_evidence[code] = {
                'results': [{'result': r[0], 'rows': r[1], 'error': r[2]}
                            for r in results],
                'source': source, 'date': decided,
            }

    def _probe_status(ev: dict) -> tuple[str, int | None]:
        """取证明细 → (状态键, 有记录条数)。"""
        verdict = ev.get('verdict') or ''
        if verdict == 'stable_empty':
            return 'empty', 0
        if verdict in ('rows', 'unstable_source'):
            return 'rows', ev.get('rows') or 0
        if verdict == 'error':
            return 'error', None
        return '', None

    rows: list[dict] = []
    for code, factor_rows in fund_one.items():
        if fund_div.get(code, 0) > 0:
            continue
        ev = evidence.get(code)
        result, probed_rows = _probe_status(ev) if ev else ('', None)
        if result == 'empty':
            status = 'confirmed_no_dividend'
            kind = 'probe_stable_empty'
            basis = (f'{ev["source"]} 连续 {ev["attempts"]} 次正常返回 0 行'
                     f'（各次 {"→".join(ev["seq"])}，代码存在、无分红事件）；'
                     f'本地因子 {factor_rows} 行全 1.0')
            source, ev_date = ev['source'], ev['date']
        elif result == 'rows':
            status = 'local_dividend_missing'
            kind = 'probe_rows_local_missing'
            stable = '' if ev.get('verdict') == 'rows' else '（一次有记录一次空，源端不稳定）'
            basis = (f'{ev["source"]} 对该代码返回 {probed_rows} 条分红记录{stable}'
                     f'（各次 {"→".join(ev["seq"])}），'
                     f'本地 fund_dividend 0 条、因子 {factor_rows} 行全 1.0，'
                     '属本地分红/因子缺失，需补采重建')
            source, ev_date = ev['source'], ev['date']
        else:  # 无取证或取证失败/不一致：一律未确认
            status = 'unconfirmed_coverage'
            kind = 'probe_error' if ev else 'no_evidence'
            if ev:
                basis = (f'{ev["source"]} 逐只取证 {ev["attempts"]} 次仍报错'
                         f'（{ev.get("error", "")[:120]}），'
                         '不能区分「确实未分红」与「源端未覆盖」')
                source, ev_date = ev['source'], ev['date']
            else:
                basis = ('本地分红表无记录；未取得逐只证据（全市场年度分红表 '
                         'akshare:fund_fh_em 无该代码不能区分「确实未分红」与「源端未覆盖」）')
                source, ev_date = ('factors/fund_dividend.parquet (akshare:fund_fh_em)',
                                   None)
        rows.append({
            'ts_code': code, 'name': fund_names.get(code) or '未知',
            'kind': fund_types.get(code) or '未知',
            'status': status, 'judgement_basis': basis,
            'evidence_source': source, 'evidence_date': ev_date, 'decided_at': decided,
            'probe_attempts': ev.get('attempts') if ev else None,
            'probe_result_seq': ('/'.join(ev.get('seq') or []) if ev else None),
            'rule_version': RULE_VERSION if ev else None,
            'evidence_kind': kind,
        })

    for code, factor_rows in stock_one.items():
        if stock_div.get(code, 0) > 0:
            continue
        ev = evidence.get(code)
        result, probed_rows = _probe_status(ev) if ev else ('', None)
        src = (ev.get('source') if ev else '') or STOCK_PROBE_SOURCE
        list_status, delist_date = stock_status.get(code, ('', None))
        win = window_rejected.get(code)
        split_dates = split_codes.get(code)
        if ev and ev.get('basis_override'):
            # 取证结论直出：逐字保留原证据文案（退市股等需原始件的标的），
            # 重建时不再套用通用空白文案。
            status = ev.get('final_status') or 'unconfirmed_coverage'
            kind = ev.get('evidence_kind') or 'delisted_pending_original'
            basis = ev['basis_override']
            source, ev_date = src, ev.get('date')
        elif (list_status != 'L' and delist_date is not None
              and ev and ev.get('no_dividend_sources')):
            # 退市股多源全历史核查：达到门槛才确认「无分红」，否则保留待原始件
            ok, reason = delisted_no_dividend_check(ev, list_status, delist_date)
            if ok:
                parts = [
                    f'{_vendor_label(s.get("source") or "")} '
                    f'{int(s.get("rows") or 0)} 期'
                    f'（{s.get("period_first") or ""}~{s.get("period_last") or ""}）'
                    for s in ev['no_dividend_sources']]
                status = 'confirmed_no_dividend'
                kind = 'delisted_multi_source_no_dividend'
                basis = (f'退市股多源全历史无分红：{"、".join(parts)} 均为 '
                         '0 派息/0 送转，覆盖到摘牌前报告期且无退市后占位行'
                         f'（摘牌 {delist_date}）；本地 stock_dividend 无记录，'
                         f'因子 {factor_rows} 行全 1.0')
                source = ' + '.join(
                    str(s.get('source') or '') for s in ev['no_dividend_sources'])
                ev_date = ev.get('date')
            else:
                status = 'unconfirmed_coverage'
                kind = 'delisted_pending_original'
                basis = (f'退市股多源核查未达确认门槛（{reason}）：需退市前年报等'
                         '原始件确认「不分配」；本地 stock_dividend 无记录')
                source, ev_date = src, ev.get('date')
        elif split_dates:
            # 股本表已证区间内送转过：本地分红缺行，可补录，不能归「等外部」
            shown = '、'.join(split_dates[:5]) + (
                ' 等' if len(split_dates) > 5 else '')
            status = 'local_dividend_missing'
            kind = 'shares_split_in_window'
            basis = (f'股本变动表显示本代码在本地行情区间内有 {len(split_dates)} 次'
                     f'「送股/转增上市」生效（{shown}），但本地 stock_dividend 无记录；'
                     '属本地分红缺行，需按股本表补录送转并补采现金分红')
            source, ev_date = SHARES_SOURCE, split_dates[-1]
        elif win is not None and (not list_status or list_status == 'L'):
            # 源端记录全部早于本代码本地行情起点（上市前/前身代码，北交所代码换段）：
            # 本代码行情区间内无分红事件，因子全 1.0 正确；外部历史记录不写入本表
            status = 'confirmed_no_dividend'
            kind = 'source_records_out_of_window'
            basis = (f'{src} 返回 {win["records"]} 条记录，但除息日 '
                     f'{win["first_ex_date"]}~{win["last_ex_date"]} 全部早于本代码'
                     f'本地行情起点（{win["reason"].split("起点")[-1].strip()}），'
                     f'本代码行情区间内无分红事件，因子 {factor_rows} 行全 1.0 正确；'
                     '上市前/前身代码（含北交所代码换段）的历史记录不写入本地分红表')
            source, ev_date = src, (ev['date'] if ev else None)
        elif win is not None:
            # 退市股不适用销标记：即使源端记录都早于行情起点，也需原始件
            status = 'unconfirmed_coverage'
            kind = 'delisted_pending_original'
            basis = (f'{src} 返回 {win["records"]} 条记录但均在行情区间之前，'
                     f'该代码已于 {delist_date} 退市；按退市股规则保留待原始件')
            source, ev_date = src, (ev['date'] if ev else None)
        elif result == 'empty' and (not list_status or list_status != 'L'):
            # 退市股/名录未收录：两源空返不能区分「无分红」与「源端未覆盖」
            status = 'unconfirmed_coverage'
            kind = 'delisted_pending_original' if list_status else 'probe_empty_unverifiable'
            guard = (f'该代码已于 {delist_date} 退市，源端对退市标的不覆盖'
                     if list_status else '本地 stock_basic 未收录该代码，无法核验在市状态')
            basis = (f'{src} 逐只各 2 次均正常空返（{"→".join(ev["seq"])}），'
                     f'但{guard}，空返不能区分「确实无分红」与「源端未覆盖」')
            source, ev_date = src, ev['date']
        elif result == 'empty':
            status = 'confirmed_no_dividend'
            kind = 'probe_stable_empty'
            basis = (f'{src} 两源各连续 2 次正常返回 0 行'
                     f'（{"→".join(ev["seq"])}，代码在市、无分红事件）；'
                     f'本地因子 {factor_rows} 行全 1.0')
            source, ev_date = src, ev['date']
        elif result == 'rows':
            status = 'local_dividend_missing'
            kind = 'probe_rows_local_missing'
            stable = '' if ev.get('verdict') == 'rows' else '（一次有记录一次空，源端不稳定）'
            basis = (f'{src} 对该代码返回 {probed_rows} 条分红记录{stable}'
                     f'（{"→".join(ev["seq"])}），'
                     f'本地 stock_dividend 0 条、因子 {factor_rows} 行全 1.0，'
                     '属本地分红/因子缺失，需补采重建')
            source, ev_date = src, ev['date']
        else:
            status = 'unconfirmed_coverage'
            if ev:
                kind = 'probe_error'
                basis = (f'{src} 逐只取证 {ev["attempts"]} 次未取得稳定结果'
                         f'（{"→".join(ev["seq"])}；{ev.get("error", "")[:120]}），'
                         '不能确认无分红')
                source, ev_date = src, ev['date']
            else:
                kind = 'no_evidence'
                basis = ('本地分红表无记录；未取得逐只证据（未验证，'
                         '不得视为「已确认无分红」）')
                source, ev_date = 'factors/stock_dividend.parquet', None
        rows.append({
            'ts_code': code, 'name': stock_names.get(code) or '未知', 'kind': '个股',
            'status': status, 'judgement_basis': basis,
            'evidence_source': source, 'evidence_date': ev_date, 'decided_at': decided,
            'probe_attempts': ev.get('attempts') if ev else None,
            'probe_result_seq': ('/'.join(ev.get('seq') or []) if ev else None),
            'rule_version': (RULE_VERSION_DELISTED
                             if kind == 'delisted_multi_source_no_dividend'
                             else (RULE_VERSION if ev else None)),
            'evidence_kind': kind,
        })

    frame = pl.DataFrame(rows, schema={
        'ts_code': pl.Utf8, 'name': pl.Utf8, 'kind': pl.Utf8, 'status': pl.Utf8,
        'judgement_basis': pl.Utf8, 'evidence_source': pl.Utf8,
        'evidence_date': pl.Utf8, 'decided_at': pl.Utf8,
        'probe_attempts': pl.Int64, 'probe_result_seq': pl.Utf8,
        'rule_version': pl.Utf8, 'evidence_kind': pl.Utf8,
    }).sort(['status', 'kind', 'ts_code'])
    if preserve_non_stock and OUT_PATH.exists():
        # 只重建个股部分：基金侧（ETF/LOF/分级/未知）记录原样保留，不重写
        old = pl.read_parquet(OUT_PATH)
        if 'evidence_kind' not in old.columns:
            old = old.with_columns(
                pl.when(pl.col('status') == 'confirmed_no_dividend')
                .then(pl.lit('probe_stable_empty'))
                .when(pl.col('status') == 'local_dividend_missing')
                .then(pl.lit('probe_rows_local_missing'))
                .otherwise(pl.lit('no_evidence')).alias('evidence_kind'))
        frame = pl.concat([old.filter(pl.col('kind') != '个股'),
                           frame.filter(pl.col('kind') == '个股')],
                          how='vertical_relaxed').sort(['status', 'kind', 'ts_code'])
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    write_parquet_atomic(frame, OUT_PATH, compression='zstd', statistics=True)
    write_ledger_manifest()
    if probed_evidence:
        probe_log = OUT_DIR / f'probe_evidence_{decided}.json'
        existing = {}
        if probe_log.exists():
            try:
                existing = json.loads(probe_log.read_text(encoding='utf-8'))
            except (OSError, ValueError):
                existing = {}
        existing.update({k: {**v, 'probed_at': datetime.now().isoformat(timespec='seconds')}
                         for k, v in probed_evidence.items()})
        probe_log.write_text(json.dumps(existing, ensure_ascii=False, indent=2),
                             encoding='utf-8')
    return frame


def main() -> None:
    parser = argparse.ArgumentParser(description='构建无分红判定清单')
    parser.add_argument('--probe', default='', help='逐只取证的代码，逗号分隔')
    parser.add_argument('--delay', type=float, default=0.6, help='逐只取证间隔秒数')
    parser.add_argument('--evidence', action='append', default=[],
                        help='全量取证明细 CSV/JSON，可重复（基金 progress.csv 等）')
    parser.add_argument('--stock-evidence', action='append', default=[],
                        help='个股逐只取证 CSV/JSON，可重复；与 --evidence 同等对待')
    parser.add_argument('--preserve-non-stock', action='store_true',
                        help='只重建个股部分，基金侧记录原样保留')
    parser.add_argument('--window-rejected', default='',
                        help='补数时被判为「事件早于本地行情起点」的汇总 CSV（ts_code/records/...）')
    args = parser.parse_args()
    codes = [c.strip() for c in args.probe.split(',') if c.strip()]
    if codes:
        # 逐只现探：与既有行为一致，取证结果覆盖持久证据
        evidence = None
    else:
        # 先取台账目录持久个股取证，再由显式传入的 CSV/JSON 覆盖
        evidence = load_durable_stock_evidence()
        for path in [*args.evidence, *args.stock_evidence]:
            evidence.update(load_evidence(path))
        evidence = evidence or None
    window_rejected = {}
    if args.window_rejected:
        window_rejected = load_window_rejected(Path(args.window_rejected))
    frame = build(codes, args.delay, evidence=evidence,
                  preserve_non_stock=args.preserve_non_stock,
                  window_rejected=window_rejected)
    summary = frame.group_by(['status', 'kind']).agg(pl.len().alias('n')).sort(
        ['status', 'kind'])
    print(frame.height, 'rows ->', OUT_PATH)
    print(summary)
    print(frame.group_by('status').agg(pl.len().alias('n')).sort('status'))


if __name__ == '__main__':
    main()
