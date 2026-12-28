#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 无稳定 CLI 契约（内部计算 / 研究模块），只读运行；不纳入 mypy 与冒烟门禁
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""从公告事件表 title 抽取强度、报告期、是否首次公告，生成派生表。

只读 events.parquet，写 data/local_store/meta/events/events_enriched.parquet，不改原始表。

用法::

    .venv\\Scripts\\python.exe tools\\extract_event_strength.py
    .venv\\Scripts\\python.exe tools\\extract_event_strength.py --sample-out work/_check_sample.csv
"""

from __future__ import annotations

import argparse
import hashlib
import re
from pathlib import Path

import pandas as pd

_REPO_ROOT = Path(__file__).resolve().parents[1]
SRC = _REPO_ROOT / 'data' / 'local_store' / 'meta' / 'events' / 'events.parquet'
DST = _REPO_ROOT / 'data' / 'local_store' / 'meta' / 'events' / 'events_enriched.parquet'

# 金额：数字 + 亿元/亿/万元/万，排除吨/亩/千瓦等实物量口径
RE_AMOUNT = re.compile(r'(?:约|超|逾|不低于|不超过|超过)?\s*([0-9]+(?:\.[0-9]+)?)\s*(亿元|亿|万元|万)')
RE_AMOUNT_TAIL_UNIT = re.compile(r'^\s*(吨|亩|千瓦|平方米|人|户|家|股|份|个|台|套|公里|年)')
# 比例：需带变动类上下文，且排除「5%以上」这类持股规模表述
RE_PCT = re.compile(
    r'(达到|超过|累计|减持|增持|触及|变动|稀释|合计|比例为|比例达)'
    r'[^0-9%％]{0,8}([0-9]+(?:\.[0-9]+)?)\s*[%％]')
RE_PCT_REJECT_CTX = re.compile(r'(低于|不足|降至|下降至|减持至|稀释至|以下|少于)')
RE_AMOUNT_REJECT_CTX = re.compile(r'(万吨|万亩|万千瓦|万平方米|亿元资产|亿股|万股|万元注册资本)')

# 报告期
RE_DATE8 = re.compile(r'^\s*(20\d{2})(\d{2})(\d{2})(?![0-9])')
RE_YEAR_TERM = re.compile(
    r'(20\d{2})\s*年?\s*(半年度|年度|年报|中报|前三季度|第三季度|第三季报|一季度|第一季度|中期)')
RE_TERM_END = {
    '年度': '12-31', '年报': '12-31',
    '半年度': '06-30', '中报': '06-30', '中期': '06-30',
    '一季度': '03-31', '第一季度': '03-31',
    '前三季度': '09-30', '第三季度': '09-30', '第三季报': '09-30',
}
# 非报告期语境：分红回报规划、激励计划年度等
RE_RP_REJECT = re.compile(r'回报规划|未来三年|未来三年（|激励计划|期权激励|员工持股计划')

# 首次公告判定
FOLLOW_MARKERS = (
    '进展', '完成', '完毕', '结果', '届满', '过半', '终止', '中止', '停止', '补充', '更正',
    '延期', '调整', '修订', '回复', '说明', '核查意见', '法律意见', '专项报告', '专项审核',
    '业绩承诺', '减值测试', '贷款', '批复', '问询', '注销', '解禁', '上市流通', '除权除息',
    '实施公告', '权益分派实施', '实施进展', '自查', '督导', '持续督导', '公告的更正',
    '行权', '解锁', '授予', '名单', '意见',
)
FIRST_MARKERS = (
    '预披露', '预案', '首次', '拟', '筹划', '计划', '提示性', '中标', '签订', '签署', '决定书', '立案',
)
# 减持/增持：非进展类披露即视为首次
TYPE_DEFAULT_FIRST = {'减持', '增持'}


def _extract_amount(title: str) -> tuple[float | None, str | None, str | None]:
    for m in RE_AMOUNT.finditer(title):
        tail = title[m.end():]
        if RE_AMOUNT_TAIL_UNIT.match(tail):
            continue
        ctx = title[max(0, m.start() - 8):m.end()]
        if RE_AMOUNT_REJECT_CTX.search(ctx):
            continue
        num = float(m.group(1))
        unit_raw = m.group(2)
        mult = 1e8 if unit_raw.startswith('亿') else 1e4
        return num * mult, 'CNY', m.group(0).strip()
    return None, None, None


def _extract_pct(title: str) -> tuple[float | None, str | None, str | None]:
    for m in RE_PCT.finditer(title):
        tail = title[m.end():]
        if tail.startswith('以上') or tail.startswith('以上的'):
            continue
        ctx = title[max(0, m.start() - 14):m.end()]
        if RE_PCT_REJECT_CTX.search(ctx):
            continue
        return float(m.group(2)), 'pct', m.group(0).strip()
    return None, None, None


def extract_strength(event_type: str, title: str) -> tuple[float | None, str | None, str | None]:
    if event_type in {'减持', '增持'}:
        num, unit, raw = _extract_pct(title)
        if num is not None:
            return num, unit, raw
        return _extract_amount(title)
    if event_type == '重大合同/中标':
        return _extract_amount(title)
    if event_type == '并购重组':
        return _extract_amount(title)
    if event_type == '监管处罚':
        return _extract_amount(title)
    return None, None, None


def extract_report_period(title: str) -> tuple[str | None, str | None]:
    if RE_RP_REJECT.search(title):
        return None, None
    m = RE_DATE8.match(title)
    if m:
        year, month, day = m.group(1), m.group(2), m.group(3)
        if month in {'03', '06', '09', '12'} and day in {'31', '30'}:
            return f'{year}-{month}-{day}', m.group(0).strip()
    m = RE_YEAR_TERM.search(title)
    if m:
        return f'{m.group(1)}-{RE_TERM_END[m.group(2)]}', m.group(0).strip()
    return None, None


def extract_first(event_type: str, title: str) -> bool | None:
    if event_type == '回购':
        return True if '预案' in title else False
    if any(mark in title for mark in FOLLOW_MARKERS):
        return False
    if event_type in TYPE_DEFAULT_FIRST:
        return True
    if any(mark in title for mark in FIRST_MARKERS):
        return True
    return None


def build(df: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for event_type, title in zip(df['event_type'], df['title'].fillna('')):
        num, unit, raw = extract_strength(event_type, title)
        rp, rp_raw = extract_report_period(title)
        first = extract_first(event_type, title)
        rows.append((num, unit, raw, rp, rp_raw, first))
    extra = pd.DataFrame(rows, columns=[
        'strength_num', 'strength_unit', 'strength_raw',
        'report_period', 'report_period_raw', 'is_first_announcement'])
    extra['report_period'] = pd.to_datetime(extra['report_period'], errors='coerce').dt.date
    extra['strength_num'] = pd.to_numeric(extra['strength_num'], errors='coerce')
    base = df.reset_index(drop=True)
    # 源表 report_period 全空，派生表沿用该列名承载从标题解析的结果
    if 'report_period' in base.columns and base['report_period'].isna().all():
        base = base.drop(columns=['report_period'])
    out = pd.concat([base, extra], axis=1)
    return out


def main() -> int:
    parser = argparse.ArgumentParser(description='事件标题强度/报告期抽取（只读源表，写派生表）')
    parser.add_argument('--src', default=str(SRC))
    parser.add_argument('--dst', default=str(DST))
    parser.add_argument('--sample-out', default=None, help='人工核对抽样 CSV 落盘路径')
    parser.add_argument('--sample-size', type=int, default=40)
    args = parser.parse_args()

    src = Path(args.src)
    dst = Path(args.dst)
    src_sha_before = hashlib.sha256(src.read_bytes()).hexdigest()
    df = pd.read_parquet(src)
    out = build(df)
    assert len(out) == len(df), '行数不一致'

    dst.parent.mkdir(parents=True, exist_ok=True)
    out.to_parquet(dst, index=False)
    src_sha_after = hashlib.sha256(src.read_bytes()).hexdigest()
    print(f'源表未被修改: {src_sha_before == src_sha_after}')
    print(f'派生表: {dst} rows={len(out)} cols={len(out.columns)} '
          f'bytes={dst.stat().st_size} sha256={hashlib.sha256(dst.read_bytes()).hexdigest()[:16]}')

    total = len(out)
    print('\n类型\t总数\tstrength%\treport_period%\tfirst%')
    for et, g in out.groupby('event_type'):
        print(f'{et}\t{len(g)}\t{g["strength_num"].notna().mean()*100:.1f}\t'
              f'{g["report_period"].notna().mean()*100:.1f}\t'
              f'{g["is_first_announcement"].notna().mean()*100:.1f}')
    print(f'ALL\t{total}\t{out["strength_num"].notna().mean()*100:.1f}\t'
          f'{out["report_period"].notna().mean()*100:.1f}\t'
          f'{out["is_first_announcement"].notna().mean()*100:.1f}')

    if args.sample_out:
        per = max(1, args.sample_size // out['event_type'].nunique())
        parts = [g.sample(min(per, len(g)), random_state=11) for _, g in out.groupby('event_type')]
        sample = pd.concat(parts)
        sample[['event_id', 'event_type', 'title', 'strength_num', 'strength_unit',
                'strength_raw', 'report_period', 'report_period_raw',
                'is_first_announcement']].to_csv(args.sample_out, index=False, encoding='utf-8-sig')
        print(f'抽样 {len(sample)} 条 -> {args.sample_out}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
