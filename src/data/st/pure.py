"""ST 历史区间的纯计算层（无 IO、无缓存、无全局可变状态）。

从 :mod:`src.data.st_history` 原样切出，语义与搬迁前逐字一致：本模块只做
「输入 DataFrame / 日期 → 输出 DataFrame / 日期」的确定性变换，不读文件、
不写文件、不联网、不持缓存。``st_history`` 保留门面并 re-export 全部名字，
既有 import 路径与测试替身不受影响。

注意：``_segments_to_intervals`` 与 ``_merge_snapshot`` 的 ``fetched_at`` 取
``datetime.now()``（搬迁前即如此，落盘时间戳口径不动），除此以外全部函数
对同一输入返回同一结果。
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any, Iterable

import polars as pl

from src.data.interval_semantics import (
    OPEN_END_SENTINEL,
    OPEN_END_SENTINEL_WHITELIST,
)
from src.utils.code_converter import infer_market

FLAG_ST = 'st'
FLAG_STAR = '*st'
FLAG_DELISTED = 'delisted'
FLAG_ANY = '*'
#: 同一生效日的多个状态按严重程度取最高者（空串=非 ST）
_FLAG_RANK = {'': 0, FLAG_ST: 1, FLAG_STAR: 2}

STATUS_ST = 'st'
STATUS_NON_ST = 'non_st'
STATUS_UNKNOWN = 'unknown'

SOURCE_SZ_OFFICIAL = 'szse_change_name'
SOURCE_CNINFO = 'cninfo_notice'
SOURCE_SH_DELIST = 'sse_delist'
SOURCE_SNAPSHOT = 'snapshot_anchor'
SOURCE_REVIEWED = 'tushare_namechange_reviewed'

#: coverage 的 ``source``：窗口由常规构建得出（未做证据下延）
COV_SOURCE_MERGED = 'merged'
#: coverage 的 ``source``：窗口下界取最早裁定 ST 段起点，行情存在性作佐证
COV_SOURCE_SEGMENT_QUOTE = 'coverage_ext_segment_quote'
#: coverage 的 ``source``：窗口下界取最早裁定 ST 段起点，上市日作佐证
COV_SOURCE_SEGMENT_LISTING = 'coverage_ext_segment_listing'
#: coverage 的 ``source``：窗口下界取最早裁定 ST 段起点，公告/名称史作佐证
COV_SOURCE_SEGMENT_EVIDENCE = 'coverage_ext_segment_evidence'
_EXT_SOURCE = {
    'quote': COV_SOURCE_SEGMENT_QUOTE,
    'listing': COV_SOURCE_SEGMENT_LISTING,
    'evidence': COV_SOURCE_SEGMENT_EVIDENCE,
}

#: 裁定行的 ``verification`` 取值：本地行情可校验时留空；无行情时必须显式标注。
VERIFICATION_INDIRECT = 'indirect'      # 用名称史/公告等间接证据自证过
VERIFICATION_UNVERIFIED = 'unverified'  # 无行情且无间接证据，结论按「未验证」处理
#: 无行情裁定行生效时给 ``source`` 加的后缀，使「未验证」在正式表里可见。
UNVERIFIED_SOURCE_SUFFIX = '_unverified'
#: 同一事件在新旧代码各一条、且旧码区间起点晚于新码首个交易日（迁移后事件，
#: 旧码当时已不交易，属公告源重复记录）时给旧码行追加的 ``source`` 标记：
#: ``|superseded_by:<新码>``。只标记不删行，方向与 ``name_history`` 的
#: ``carried_from:<旧码>`` 相反（那边是旧码事件沿用到新码，这边是新码已有同事件）。
#: 旧码区间起点早于新码首个交易日的属迁移前事件，由新码承接，旧码行照常计入。
SUPERSEDED_SOURCE_PREFIX = 'superseded_by:'

PRECISION_EXACT = 'exact'
PRECISION_ANNOUNCEMENT = 'announcement'
PRECISION_SNAPSHOT = 'snapshot'
PRECISION_INFERRED = 'inferred'

# 巨潮公告检索在 2005 年前明显不完整（2002 年仅 4 条「风险警示」），
# 沪市/北交所只在 2005 年之后按「无公告即非 ST」推断，之前保持 unknown。
CNINFO_SAFE_START = date(2005, 1, 1)

_TAG_RE = re.compile(r'<[^>]+>')
_SPACE_RE = re.compile(r'[\s\u3000]+')
_ST_PREFIX_RE = re.compile(r'^(S?\*ST|SST|PT|ST)')
_DATE_IN_TITLE_RE = re.compile(r'自(\d{4})年(\d{1,2})月(\d{1,2})日起')
_DELIST_RE = re.compile(r'^(退市|.*退)$')

# 公告标题里的噪声：进展/提示/可能/申请/中介意见等都不是生效事件
_TITLE_NOISE = (
    '进展', '措施', '提示', '可能', '拟', '申请', '核查意见', '法律意见',
    '独立财务顾问', '意见', '说明', '回复', '不予', '异常波动', '风险提示',
    '停牌核查', '关注函', '更正', '补充公告', '预告', '撤销申请', '陈述', '存在',
)

_IMPL_ST = re.compile(r'(?:实施|实行)(?:其他风险警示|其他特别处理|特别处理)')
_IMPL_STAR = re.compile(r'(?:实施|实行)(?:退市风险警示|警示存在终止上市风险的特别处理)')
_LIFT_STAR = re.compile(r'(?:撤销|撤消|解除)(?:.{0,8}?)(?:退市风险警示)')
_LIFT_ST = re.compile(r'(?:撤销|撤消|解除)(?:.{0,8}?)(?:其他风险警示|其他特别处理|特别处理)')
_LIFT_ANY = re.compile(r'(?:撤销|撤消|解除)(?:.{0,8}?)(?:风险警示)')

#: 内部构造区间用的核心列（源数据 → 区间段）；落盘时再补证据列。
_INTERVAL_SCHEMA = {
    'ts_code': pl.Utf8, 'start_date': pl.Date, 'end_date': pl.Date,
    'flag': pl.Utf8, 'source': pl.Utf8, 'precision': pl.Utf8,
    'fetched_at': pl.Datetime,
}
#: 落盘列（核心 7 列 + 人工裁定带来的证据列）。重建时按此 schema 输出，
#: 避免新增列被截断。
_INTERVAL_OUTPUT_SCHEMA = {
    **_INTERVAL_SCHEMA, 'evidence': pl.Utf8, 'raw_fetched_at': pl.Datetime,
}
#: 人工裁定输入（``meta/st/raw/reviewed_conflicts.parquet``）的列。
_REVIEWED_SCHEMA = {
    **_INTERVAL_SCHEMA, 'evidence': pl.Utf8, 'raw_fetched_at': pl.Datetime,
    'adjudication': pl.Utf8,
}
_COVERAGE_SCHEMA = {
    'ts_code': pl.Utf8, 'coverage_start': pl.Date, 'coverage_end': pl.Date,
    'source': pl.Utf8, 'fetched_at': pl.Datetime,
}
_RAW_NOTICE_SCHEMA = {
    'notice_id': pl.Utf8, 'sec_code': pl.Utf8, 'sec_name': pl.Utf8,
    'title': pl.Utf8, 'publish_date': pl.Date,
}
_RAW_SZ_SCHEMA = {
    'code': pl.Utf8, 'change_date': pl.Date, 'name_prev': pl.Utf8, 'name_new': pl.Utf8,
}
_ORG_SCHEMA = {'code': pl.Utf8, 'org_id': pl.Utf8}
_CLOSURE_SCHEMA = {'ts_code': pl.Utf8, 'close_date': pl.Date, 'evidence': pl.Utf8}

# ----------------------------------------------------------------------
# 名称归一与分类
# ----------------------------------------------------------------------
def clean_name(value: Any) -> str:
    """去掉 HTML 标签、全角/半角空白，便于前缀判定。"""
    if value is None:
        return ''
    text = _TAG_RE.sub('', str(value))
    return _SPACE_RE.sub('', text).upper()

def flag_from_name(value: Any) -> str:
    """按证券简称前缀返回 ``st`` / ``*st`` / ``delisted`` / 空串。"""
    name = clean_name(value)
    if not name:
        return ''
    if name.startswith('退市') or name.endswith('退'):
        return FLAG_DELISTED
    match = _ST_PREFIX_RE.match(name)
    if not match:
        return ''
    prefix = match.group(1)
    return FLAG_STAR if '*ST' in prefix else FLAG_ST

def classify_title(title: Any) -> list[tuple[str, str]]:
    """把公告标题解析成 ``[(flag, action)]``；action ∈ {impl, lift}。"""
    text = clean_name(title)
    if not text or any(marker in text for marker in _TITLE_NOISE):
        return []
    actions: list[tuple[str, str]] = []
    if _IMPL_STAR.search(text):
        actions.append((FLAG_STAR, 'impl'))
    if _IMPL_ST.search(text):
        actions.append((FLAG_ST, 'impl'))
    if _LIFT_STAR.search(text):
        actions.append((FLAG_STAR, 'lift'))
    if _LIFT_ST.search(text):
        actions.append((FLAG_ST, 'lift'))
    if not actions and _LIFT_ANY.search(text):
        # 「撤销风险警示」未点明类型：闭合当前打开的任意 ST 区间
        actions.append((FLAG_ANY, 'lift'))
    # 「撤销退市风险警示并实行其他特别处理」这类同日切换：先摘星再戴帽
    actions.sort(key=lambda item: 0 if item[1] == 'lift' else 1)
    return actions

def _event_date(title: str, publish: date) -> date:
    match = _DATE_IN_TITLE_RE.search(clean_name(title))
    if match:
        with_date = date(int(match.group(1)), int(match.group(2)), int(match.group(3)))
        return with_date
    # 公告多在收盘后发布、次一交易日生效；+1 天在交易日序列上等价
    return publish + timedelta(days=1)

def _code_to_ts(code: str) -> str:
    """6 位代码 → 标准 ``ts_code``；市场判定统一走 ``infer_market``。

    历史缺陷：早期按首位 ``9`` 一律判 ``.SH``，把 920xxx 北交所代码映射成
    ``920575.SH`` 这类幽灵码，取数静默返回空。现由 :mod:`src.utils.code_converter`
    单点判定（92→BJ、900→SH、4/8→BJ、6/9/5→SH、其余→SZ）。
    """
    digits = str(code).strip()[-6:]
    if len(digits) != 6 or not digits.isdigit():
        return ''
    try:
        return f'{digits}.{infer_market(digits)}'
    except ValueError:  # pragma: no cover - 长度/数字已在上方校验
        return ''

# ----------------------------------------------------------------------
# 区间构建
# ----------------------------------------------------------------------
@dataclass
class _Timeline:
    ts_code: str
    listing: date
    segments: list[tuple[date, str]]  # (起始日, flag)
    source: str

def _changes_from_sz(frame: pl.DataFrame) -> dict[str, tuple[str, list[tuple[date, str]]]]:
    """深市官方简称变更 → ``{code: (上市时简称flag, [(变更日, 新flag)])}``。"""
    out: dict[str, tuple[str, list[tuple[date, str]]]] = {}
    for key, rows in frame.group_by('code'):
        code = str(key[0]) if isinstance(key, tuple) else str(key)
        items = sorted(rows.to_dicts(), key=lambda r: (r['change_date'], r['name_new']))
        # 同一天多条（A/B 股同步改名等）取最后一条
        by_date: dict[date, str] = {}
        for item in items:
            by_date[item['change_date']] = flag_from_name(item['name_new'])
        out[code] = (flag_from_name(items[0]['name_prev']), sorted(by_date.items()))
    return out

def _segments_from_notices(notices: pl.DataFrame, *, include_sz: bool = False
                           ) -> dict[str, list[tuple[date, str, str]]]:
    """巨潮公告 → 每标的 (生效日, flag, action)。

    默认剔除深市（深市有官方简称变更表，精度更高）；交叉校验时需要保留深市，
    以便用公告法的结果检验官方表的召回率。
    """
    out: dict[str, list[tuple[date, str, str]]] = {}
    for row in notices.to_dicts():
        ts_code = _code_to_ts(row['sec_code'])
        if not ts_code or (not include_sz and ts_code.endswith('.SZ')) \
                or row['publish_date'] is None:
            continue
        actions = classify_title(row['title'])
        if not actions:
            continue
        effective = _event_date(row['title'], row['publish_date'])
        out.setdefault(ts_code, []).extend(
            (effective, flag, action) for flag, action in actions)
    for code in out:
        out[code].sort(key=lambda item: (item[0], 0 if item[2] == 'lift' else 1))
    return out

def _build_timeline(code: str, prev_flag: str,
                    changes: list[tuple[date, str]], listing: date,
                    today: date, source: str) -> tuple[_Timeline, date | None]:
    """把「上市时简称 + 变更序列」压成状态段（跳过重复状态与退市）。"""
    state_segments: list[tuple[date, str]] = []
    delist_date: date | None = None
    for start, flag in [(listing, prev_flag), *changes]:
        if flag == FLAG_DELISTED:
            delist_date = start
            # 退市当日闭合此前 ST 区间（退市后不可交易，覆盖窗口到此为止）
            if state_segments and state_segments[-1][1] != '':
                state_segments.append((start, ''))
            break
        start = max(start, listing)
        if state_segments and state_segments[-1][1] == flag:
            continue
        state_segments.append((start, flag))
    return _Timeline(code, listing, state_segments, source), delist_date

def _cninfo_timeline(code: str, events: list[tuple[date, str, str]], listing: date,
                     today: date) -> tuple[list[tuple[date, str]], None]:
    start = max(listing, CNINFO_SAFE_START)
    # 同一生效日先归并成一个最终状态：当日有「实施」则取其中最高级别，
    # 只有撤销才落到空串。曾把「实施退市风险警示及继续被实施其他风险警示」
    # 解析成 *st、st 两段同日起点，前一段被后一段减一天闭合，产出
    # end=start-1 的倒置空区间（d7 顺序错 25 条）。
    by_day: list[tuple[date, list[tuple[str, str]]]] = []
    for effective, flag, action in events:
        if effective < start:
            continue
        if by_day and by_day[-1][0] == effective:
            by_day[-1][1].append((flag, action))
        else:
            by_day.append((effective, [(flag, action)]))

    segments: list[tuple[date, str]] = []
    for effective, actions in by_day:
        current = segments[-1][1] if segments else ''
        lifted = any(action == 'lift' and flag in (FLAG_ANY, current)
                     for flag, action in actions)
        impls = [flag for flag, action in actions if action == 'impl']
        if impls:
            # 当日多份「实施」公告只落最终简称：取最高级别（*st > st）。
            # 低级别同样覆盖当前状态，例如「撤销退市风险警示并继续实施其他
            # 风险警示」只解析出 st 实施，须把 *st 降为 st。
            flag = max(impls, key=_FLAG_RANK.__getitem__)
        elif lifted:
            flag = ''
        else:
            continue
        # 空 flag 段只用来闭合上一段 ST；状态未变则不新开段
        if flag == current and (segments or flag == ''):
            continue
        segments.append((effective, flag))
    return segments, None

def _segments_to_intervals(code: str, segments: list[tuple[date, str]], coverage_end: date,
                           today: date, source: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for index, (start, flag) in enumerate(segments):
        if flag not in (FLAG_ST, FLAG_STAR):
            continue
        nxt = segments[index + 1][0] if index + 1 < len(segments) else None
        end = nxt - timedelta(days=1) if nxt else None
        if end is not None and end > coverage_end:
            end = coverage_end
        rows.append({
            'ts_code': code, 'start_date': start, 'end_date': end, 'flag': flag,
            'source': source,
            'precision': PRECISION_EXACT if source == SOURCE_SZ_OFFICIAL
            else PRECISION_ANNOUNCEMENT,
            'fetched_at': datetime.now(),
        })
    return rows

def _event_end_key(day: date | None) -> date | None:
    """区间终点的事件键：未结束（NULL 或 9999-12-31 哨兵）统一记为 ``None``。"""
    return None if day is None or day in OPEN_END_SENTINEL_WHITELIST else day

def _is_post_migration_event(start: date | None, new_first_trade: date | None) -> bool:
    """旧码区间起点是否落在新码开始交易之后（迁移后事件）。

    迁移后旧码已不交易，此时旧码上的同事件记录只能是公告源的重复；新码首个
    交易日未知时无法证伪，按既有规则（同事件即去重）处理。
    """
    if new_first_trade is None or start is None:
        return True
    return start > new_first_trade

def mark_superseded_legacy_events(
        frame: pl.DataFrame,
        pairs: Iterable[tuple[str, str] | tuple[str, str, date | None]]
) -> tuple[pl.DataFrame, int]:
    """同一事件在旧码与新码各一条时，保留现用代码那条，旧码行只做标记。

    事件键 = ``(flag, start_date, end_date)``：同一公告日经同一 ``_event_date``
    解析必得同一生效日（``start_date``），``flag`` 即变动类型；「同公司」由
    ``meta/code_migration.parquet`` 已登记的旧→新映射保证，不按代码前缀猜。
    另加一条判定：旧码区间起点晚于新码首个交易日（迁移后事件，旧码当时已不
    交易）才不承接、给旧码行打标；起点早于新码首个交易日的属迁移前事件，由
    新码承接，旧码行照常计入。新码首个交易日缺失（二元组或第三项为 ``None``）
    时按既有规则处理。
    命中时在旧码行的 ``source`` 后追加 ``|superseded_by:<新码>``（幂等），
    行与区间值都不删、不改，供审计追溯；按代码计 ST 规模时跳过该标记行。
    """
    if frame.height == 0:
        return frame, 0
    codes = set(frame['ts_code'].to_list())
    targets: dict[
        str, tuple[str, set[tuple[str, date, date | None]], date | None]] = {}
    for pair in pairs:
        old, new = pair[0], pair[1]
        first_trade = pair[2] if len(pair) > 2 else None
        if old not in codes or new not in codes:
            continue
        keys = {
            (str(row['flag']), row['start_date'], _event_end_key(row['end_date']))
            for row in frame.filter(pl.col('ts_code') == new).to_dicts()
        }
        if keys:
            targets[old] = (new, keys, first_trade)
    if not targets:
        return frame, 0
    marked = 0
    out: list[dict[str, Any]] = []
    for row in frame.to_dicts():
        source = str(row.get('source') or '')
        target = targets.get(str(row['ts_code']))
        if target is not None and SUPERSEDED_SOURCE_PREFIX not in source:
            new, keys, first_trade = target
            key = (str(row['flag']), row['start_date'],
                   _event_end_key(row['end_date']))
            if key in keys and _is_post_migration_event(
                    row['start_date'], first_trade):
                row = {**row, 'source': f'{source}|{SUPERSEDED_SOURCE_PREFIX}{new}'}
                marked += 1
        out.append(row)
    return pl.DataFrame(out, schema=frame.schema), marked

def _close_snapshot_rows(rows: list[dict[str, Any]], code: str, snap_day: date,
                         *, only_snapshot: bool
                         ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """把覆盖 ``snap_day`` 的区间停在 ``snap_day - 1``，返回 ``(已闭合, 已丢弃)``。

    ``only_snapshot=True`` 时只处理由快照锚定的区间（``unknown`` 不得动官方/
    公告源产出的区间，也不得把区间延展到 unknown 当日）。

    区间起算日恰好等于 ``snap_day`` 时，快照当日状态与区间起点直接矛盾：该区间
    一个有效日期都覆盖不到，按快照为准整行丢弃，不落出 ``start > end`` 的空区间。
    """
    closed: list[dict[str, Any]] = []
    dropped: list[dict[str, Any]] = []
    for row in [item for item in rows if item['ts_code'] == code]:
        if only_snapshot and row['source'] != SOURCE_SNAPSHOT:
            continue
        if row['end_date'] is not None and row['end_date'] < snap_day:
            continue
        if row['start_date'] >= snap_day:
            rows.remove(row)
            dropped.append(row)
        else:
            row['end_date'] = snap_day - timedelta(days=1)
            closed.append(row)
    return closed, dropped

def _close_open_intervals(frame: pl.DataFrame,
                          closure: pl.DataFrame) -> tuple[pl.DataFrame, int]:
    """按 ``closure_evidence`` 闭合仍未结束的区间，兼容 NULL 与 9999-12-31。"""
    if not closure.height or not frame.height:
        return frame, 0
    mapping = {row['ts_code']: row['close_date'] for row in closure.to_dicts()}
    rows = frame.to_dicts()
    fixed = 0
    for row in rows:
        close_day = mapping.get(row['ts_code'])
        if (row['end_date'] is None or row['end_date'] >= OPEN_END_SENTINEL) \
                and close_day and close_day > row['start_date']:
            row['end_date'] = close_day - timedelta(days=1)
            row['precision'] = PRECISION_INFERRED
            fixed += 1
    return pl.DataFrame(rows, schema=frame.schema), fixed

def _merge_snapshot(interval_frame: pl.DataFrame, coverage_frame: pl.DataFrame,
                    snapshot: pl.DataFrame, snap_day: date,
                    today: date) -> tuple[pl.DataFrame, pl.DataFrame, dict[str, Any]]:
    """把快照当日状态并入区间表：缺区间则补锚点，冲突则以快照为准闭合。

    调用方必须按快照日期升序逐日调用；``unknown`` 只闭合由快照锚定的开区间
    （停在最后已知日），不延展、也不回填后一日状态。
    """
    anchors = 0
    closes = 0
    dropped_total = 0
    conflicts: list[dict[str, Any]] = []
    extra_coverage: list[dict[str, Any]] = []
    known = set(coverage_frame['ts_code'].to_list())
    rows = interval_frame.to_dicts()
    cov_rows = coverage_frame.to_dicts()
    for item in snapshot.to_dicts():
        code = str(item['code'])
        status = item['status']
        flag = flag_from_name(item['name'])
        if status == STATUS_UNKNOWN:
            closed, _ = _close_snapshot_rows(rows, code, snap_day, only_snapshot=True)
            for row in closed:
                closes += 1
                conflicts.append({
                    'ts_code': code, 'snapshot': 'unknown', 'action': 'closed',
                    'interval_flag': row['flag'],
                    'interval_start': row['start_date'].isoformat()})
            continue
        if status not in (STATUS_ST, STATUS_NON_ST):
            continue
        if status == STATUS_NON_ST:
            closed, dropped = _close_snapshot_rows(
                rows, code, snap_day, only_snapshot=False)
            for row in closed:
                row['precision'] = PRECISION_SNAPSHOT
                closes += 1
                conflicts.append({
                    'ts_code': code, 'snapshot': 'non_st', 'action': 'closed',
                    'interval_flag': row['flag'],
                    'interval_start': row['start_date'].isoformat()})
            for row in dropped:
                dropped_total += 1
                conflicts.append({
                    'ts_code': code, 'snapshot': 'non_st', 'action': 'dropped',
                    'interval_flag': row['flag'],
                    'interval_start': row['start_date'].isoformat()})
            continue
        # 以下 status == STATUS_ST
        covering = [row for row in rows
                    if row['ts_code'] == code and row['start_date'] <= snap_day
                    and (row['end_date'] is None or row['end_date'] >= snap_day)]
        if not covering and flag:
            rows.append({
                'ts_code': code, 'start_date': snap_day, 'end_date': None,
                'flag': flag, 'source': SOURCE_SNAPSHOT,
                'precision': PRECISION_SNAPSHOT, 'fetched_at': datetime.now(),
            })
            anchors += 1
            if code not in known:
                extra_coverage.append({
                    'ts_code': code, 'coverage_start': snap_day,
                    'coverage_end': today, 'source': SOURCE_SNAPSHOT,
                    'fetched_at': datetime.now()})
        for cov_row in cov_rows:
            if cov_row['ts_code'] != code:
                continue
            if code in known and not covering and flag:
                cov_row['coverage_start'] = min(cov_row['coverage_start'], snap_day)
            if cov_row['source'] == 'em_name_history_clean' \
                    and cov_row['coverage_start'] < snap_day:
                # 名称登记册的「从未 ST」负证据被当日快照推翻：
                # 只从快照日起算可知窗口，之前一律 unknown
                cov_row['coverage_start'] = snap_day
                cov_row['source'] = SOURCE_SNAPSHOT
    interval_frame = pl.DataFrame(rows, schema=_INTERVAL_SCHEMA)
    coverage_frame = pl.DataFrame(cov_rows, schema=_COVERAGE_SCHEMA)
    if extra_coverage:
        coverage_frame = pl.concat([
            coverage_frame,
            pl.DataFrame(extra_coverage, schema=_COVERAGE_SCHEMA)], how='vertical')
    return interval_frame, coverage_frame, {
        'anchors': anchors, 'closes': closes, 'dropped': dropped_total,
        'conflicts': conflicts}

def _with_output_columns(frame: pl.DataFrame) -> pl.DataFrame:
    """补齐落盘列（``evidence`` / ``raw_fetched_at``），缺列时填 null。"""
    for name, dtype in _INTERVAL_OUTPUT_SCHEMA.items():
        if name not in frame.columns:
            frame = frame.with_columns(pl.lit(None, dtype=dtype).alias(name))
    return frame.select(list(_INTERVAL_OUTPUT_SCHEMA))

def _merge_reviewed_contiguous(rows: pl.DataFrame) -> pl.DataFrame:
    """裁定层内的连续性合并：同标的、同 flag、``end+1 == 下一段 start`` 合并。

    只作用于人工裁定的新增段，**不动源端已产出的区间**。precision 取两者中
    较弱的一档（合并后的段界由两份证据共同决定，宁严不宽）。
    """
    order = {PRECISION_EXACT: 0, PRECISION_ANNOUNCEMENT: 1, PRECISION_INFERRED: 2}
    out: list[dict[str, Any]] = []
    for row in rows.sort(['ts_code', 'start_date']).to_dicts():
        prev = out[-1] if out else None
        if (prev is not None and prev['ts_code'] == row['ts_code']
                and prev['flag'] == row['flag'] and prev['end_date'] is not None
                and row['start_date'] is not None
                and prev['end_date'] + timedelta(days=1) == row['start_date']):
            prev['end_date'] = row['end_date']
            prev['evidence'] = ' ; '.join(
                part for part in (prev['evidence'], row['evidence']) if part)
            if order.get(row['precision'], 9) > order.get(prev['precision'], 9):
                prev['precision'] = row['precision']
            continue
        out.append(dict(row))
    return pl.DataFrame(out, schema=_REVIEWED_SCHEMA)

def _first_evidence_dates(
    sz_changes: dict[str, tuple[str, list[tuple[date, str]]]],
    notice_events: dict[str, list[tuple[date, str, str]]],
) -> dict[str, date]:
    """每个标的最早一条名称变更/公告日期（上市日缺失时的区间起点兜底）。"""
    out: dict[str, date] = {}
    for code, (_, changes) in sz_changes.items():
        if changes:
            out[code] = changes[0][0]
    for code, events in notice_events.items():
        if events:
            day = min(item[0] for item in events)
            out[code] = min(out.get(code, day), day)
    return out

def _extend_coverage_to_evidence(
    coverage_frame: pl.DataFrame, interval_frame: pl.DataFrame,
    listings: dict[str, tuple[date, str]],
) -> tuple[pl.DataFrame, dict[str, Any]]:
    """把早于可信起点的 ST 段纳入 coverage 窗口（下界取段起点）。

    沪市/北交所按巨潮公告重建区间时，2005 年前公告不全，区间起点被
    ``CNINFO_SAFE_START`` 截断；人工裁定补回的早期 ST 段因此落在 coverage
    窗口之外，回测取不到。

    **下界取最早裁定 ST 段的起点，而不是上市日**：读侧对 coverage 之外的
    日期按 unknown 处理且区别对待（``src/advice/risk_filters.py`` fail-closed
    剔除、回测 ``execution_core`` 记 ``st_unknown_bars`` 并降 fill_confidence），
    若把下界下延到上市日，段前的日子会从 unknown 变成「已知非 ST」，凭空
    放大确定性。上市日只用来佐证「段起点不早于上市」，不参与窗口取值。

    仅对「确实存在早于窗口的 ST 段、且上市日不晚于段起点」的标的生效；
    证据来源写进 ``source``，未生效的行保持原值，无证据的计入 ``skipped``。
    """
    first_st: dict[str, date] = {}
    if interval_frame.height:
        grouped = interval_frame.group_by('ts_code').agg(
            pl.col('start_date').min().alias('first_st'))
        first_st = {row['ts_code']: row['first_st'] for row in grouped.to_dicts()}
    rows = coverage_frame.to_dicts()
    by_source: dict[str, int] = {}
    skipped: list[dict[str, Any]] = []
    for row in rows:
        code = row['ts_code']
        start = first_st.get(code)
        # 深市窗口本就以行情首行/上市日为起点，不存在 2005 截断
        if code.endswith('.SZ') or start is None or start >= row['coverage_start']:
            continue
        info = listings.get(code)
        if info is None or info[0] > start:
            skipped.append({
                'ts_code': code, 'first_st': start.isoformat(),
                'coverage_start': row['coverage_start'].isoformat(),
                'reason': 'no_listing_evidence' if info is None
                else 'evidence_after_segment'})
            continue
        _, kind = info
        row['coverage_start'] = start
        row['source'] = _EXT_SOURCE[kind]
        by_source[row['source']] = by_source.get(row['source'], 0) + 1
    return pl.DataFrame(rows, schema=_COVERAGE_SCHEMA), {
        'changed': sum(by_source.values()), 'by_source': by_source,
        'skipped': skipped}

_NULL_ASSERTED_COVERAGE_COLUMNS: tuple[str, ...] = ('coverage_start', 'coverage_end')

def _null_counts(frame: pl.DataFrame) -> dict[str, int]:
    return {col: int(frame[col].null_count()) for col in _NULL_ASSERTED_COVERAGE_COLUMNS}

def _no_replay_stats(frame: pl.DataFrame) -> dict[str, Any]:
    """未应用覆盖层时的「零变化」统计：键集与 ``assert_replay_preserves_nulls`` 一致。"""
    nulls = _null_counts(frame)
    return {
        'applied': 0, 'appended': 0, 'rejected_after_last_quote': [],
        'indirect_verified': [], 'unverified': [], 'missing_verification': [],
        'null_counts_before': nulls,
        'null_counts_after': dict(nulls),
        'null_counts_appended': dict.fromkeys(_NULL_ASSERTED_COVERAGE_COLUMNS, 0),
        'non_null_to_null_rows': dict.fromkeys(_NULL_ASSERTED_COVERAGE_COLUMNS, 0),
        'untouched_rows': frame.height,
    }

def assert_replay_preserves_nulls(before: pl.DataFrame, after: pl.DataFrame,
                                  patch_codes: set[str],
                                  appended: pl.DataFrame) -> dict[str, Any]:
    """覆盖层写回的后置断言（DG-31）：未命中的行不得被写成 null。

    历史事故：``coalesce`` 少了兜底时 5,824 行 ``coverage_start`` 被写成 null，而当时
    的断言用「改动行数 != 裁定行数」，null 参与比较得 null 被过滤，断言空过。所以
    这里不看「改动了几行」，只核三件事：

    ① 行数守恒：``after`` 行数 = ``before`` 行数 + ``appended`` 行数；
    ② 空值守恒：逐列 ``after`` 的 null 数 = ``before`` 的 null 数 + ``appended`` 的 null 数，
       且全表「非空 → 空」的翻转数必须为 0（这就是「空值 0 → N」的判据）；
    ③ 未命中行逐值不变：``patch_codes`` 之外的标的，两列必须与 ``before`` 逐值相等。

    断言失败直接抛 ``AssertionError``，不允许带空值的表落盘。
    """
    cols = _NULL_ASSERTED_COVERAGE_COLUMNS
    before_nulls = _null_counts(before)
    after_nulls = _null_counts(after)
    appended_nulls = _null_counts(appended)

    # ① 行数守恒
    if after.height != before.height + appended.height:
        raise AssertionError(
            f'覆盖层写回行数不守恒: {before.height} + {appended.height} != {after.height}')

    # ② 空值计数守恒（逐列，含 appended 自身贡献的 null）
    for col in cols:
        expected = before_nulls[col] + appended_nulls[col]
        if after_nulls[col] != expected:
            raise AssertionError(
                f'覆盖层写回把 {col} 的空值从 {before_nulls[col]}（+appended '
                f'{appended_nulls[col]}）改成了 {after_nulls[col]}')

    common = before.select(['ts_code', *cols]).join(
        after.select(['ts_code', *cols]), on='ts_code', how='inner', suffix='_after')
    flipped = {col: int(common.filter(
        pl.col(col).is_not_null() & pl.col(f'{col}_after').is_null()).height)
        for col in cols}
    for col, count in flipped.items():
        if count:
            raise AssertionError(
                f'覆盖层写回把 {count} 行 {col} 从非空写成 null（DG-31 兜底缺失）')

    # ③ 未命中行逐值不变
    known = sorted(patch_codes)
    untouched_before = before.filter(~pl.col('ts_code').is_in(known)).sort('ts_code')
    untouched_after = after.filter(~pl.col('ts_code').is_in(known)).sort('ts_code')
    if untouched_before.height != untouched_after.height:
        raise AssertionError(
            f'未命中行数变化: {untouched_before.height} -> {untouched_after.height}')
    for col in cols:
        if not untouched_before[col].equals(untouched_after[col]):
            diff = int((untouched_before[col] != untouched_after[col]).sum())
            raise AssertionError(f'未命中标的的 {col} 被改写（{diff} 行）')

    return {
        'null_counts_before': before_nulls,
        'null_counts_after': after_nulls,
        'null_counts_appended': appended_nulls,
        'non_null_to_null_rows': flipped,
        'untouched_rows': untouched_before.height,
    }

def _classify_reviewed_rows(rows: list[dict[str, Any]],
                            last_quotes: dict[str, date]) -> dict[str, list[dict[str, Any]]]:
    """把裁定行按「本地行情可校验 / 间接自证 / 未验证」分类（只读）。

    - 起点晚于本地行情末根日期：窗口落在交易期之外，判无效（``rejected_after_last_quote``）；
    - 本地无行情且 ``verification=indirect``：名称史/公告等间接证据已自证，记入
      ``indirect_verified``，仍生效；
    - 本地无行情且 ``verification=unverified``：记入 ``unverified``，生效但对外标记未验证；
    - 本地无行情且未写 ``verification``：记入 ``missing_verification``，按未验证处理，
      供体检/测试发现「新增裁定但没有登记验证状态」。
    """
    out: dict[str, list[dict[str, Any]]] = {
        'rejected_after_last_quote': [], 'indirect_verified': [],
        'unverified': [], 'missing_verification': [],
    }
    for row in rows:
        item = {
            'ts_code': row['ts_code'],
            'coverage_start': row['coverage_start'].isoformat(),
            'coverage_end': (row['coverage_end'].isoformat()
                             if row['coverage_end'] is not None else None),
            'source': row['source'],
            'verification': row.get('verification'),
            'verification_note': row.get('verification_note'),
        }
        last = last_quotes.get(row['ts_code'])
        if last is not None:
            if row['coverage_start'] > last:
                out['rejected_after_last_quote'].append(
                    {**item, 'last_quote': last.isoformat()})
            continue
        status = row.get('verification')
        if status == VERIFICATION_INDIRECT:
            out['indirect_verified'].append(item)
        elif status == VERIFICATION_UNVERIFIED:
            out['unverified'].append(item)
        else:
            out['missing_verification'].append(item)
    return out

def _normalize(code: str) -> str:
    text = str(code).strip().upper()
    if '.' in text:
        return text
    return _code_to_ts(text) or text

def _carve_non_st(st_pieces: list[dict[str, Any]], window_start: date,
                  window_end: date) -> list[dict[str, Any]]:
    """在可信窗口内挖掉 ST 子区间，其余显式标为非 ST，保证区间不重叠。"""
    out: list[dict[str, Any]] = []
    cursor = window_start
    for seg in sorted(st_pieces, key=lambda p: p['start_date']):
        if seg['start_date'] > cursor:
            out.append({'start_date': cursor,
                        'end_date': min(window_end, seg['start_date'] - timedelta(days=1)),
                        'is_st': False})
        out.append(seg)
        cursor = max(cursor, seg['end_date'] + timedelta(days=1))
    if cursor <= window_end:
        out.append({'start_date': cursor, 'end_date': window_end, 'is_st': False})
    return out

def _score_pairs(official: dict[str, list[tuple[date, str]]],
                 derived: dict[str, list[tuple[date, str]]]
                 ) -> tuple[int, int, int, list[dict[str, Any]]]:
    tp = fp = fn = 0
    details: list[dict[str, Any]] = []

    def state_at(segments: list[tuple[date, str]], day: date) -> bool | None:
        state: bool | None = None
        for start, flag in segments:
            if start > day:
                break
            state = flag in (FLAG_ST, FLAG_STAR)
        return state

    for code, segments in official.items():
        for day, flag in segments:
            if day < CNINFO_SAFE_START:
                continue
            expect = flag in (FLAG_ST, FLAG_STAR)
            got = state_at(derived.get(code, []), day) if code in derived else None
            if got is None:
                fn += int(expect)
                continue
            if got and expect:
                tp += 1
            elif got:
                fp += 1
                details.append({'code': code, 'date': day.isoformat(),
                                'issue': 'false_st'})
            elif expect:
                fn += 1
                details.append({'code': code, 'date': day.isoformat(),
                                'issue': 'missed_st'})
    return tp, fp, fn, details

def _daily_series(intervals: pl.DataFrame,
                  calendar: list[date]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """按交易日统计 ST 只数与环比突变日。"""
    deltas: dict[date, int] = {}
    for row in intervals.to_dicts():
        # 旧码/新码同事件：旧码行只做标记，不重复计入按代码计的 ST 规模
        if SUPERSEDED_SOURCE_PREFIX in str(row.get('source') or ''):
            continue
        deltas[row['start_date']] = deltas.get(row['start_date'], 0) + 1
        if row['end_date'] is not None:
            after = row['end_date'] + timedelta(days=1)
            deltas[after] = deltas.get(after, 0) - 1
    points = sorted(deltas.items())
    out: list[dict[str, Any]] = []
    count = 0
    index = 0
    for day in calendar:
        while index < len(points) and points[index][0] <= day:
            count += points[index][1]
            index += 1
        out.append({'date': day.isoformat(), 'st_count': count})
    jumps = []
    for prev, cur in zip(out, out[1:], strict=False):
        diff = cur['st_count'] - prev['st_count']
        if abs(diff) > 20:
            jumps.append({'date': cur['date'], 'delta': diff,
                          'st_count': cur['st_count']})
    return out, jumps
