"""错误导向数据审计（只读）。

与既有「缺口导向」体检互补：不回答「有没有」，只回答「多出来的行 / 错位的值 /
错的分母」。十类检测全部只读，不改 ``data/**``，输出汇总报告与逐类命中明细 CSV。

用法::

    python tools/error_oriented_audit.py --report docs/evidence/20261216/数据错误审计_2026-12-16.md

类别与判据见 ``CATEGORIES``；已有 R1–R8 自洽规则与号段检查的命中统一标「已登记」。
"""
from __future__ import annotations

import argparse
import csv
import glob
import json
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
STORE = ROOT / 'data' / 'local_store'
SAMPLE_LIMIT = 20
DEFAULT_REPORT = (ROOT / 'docs' / 'evidence' / f'{date.today():%Y%m%d}'
                  / f'数据错误审计_{date.today().isoformat()}.md')
DEFAULT_OUT = (ROOT / 'docs' / 'evidence' / f'{date.today():%Y%m%d}'
               / f'数据错误审计_{date.today().isoformat()}')

#: 已登记项的来源（命中时按此标注，不当作新发现）
KNOWN = {
    'pre_ipo_fin': '财务口径探源 2026-12-16（docs/evidence/财务口径探源_2026-12-16.md §2.2.5）',
    'ann_shift': 'G-090 / 财务口径探源 2026-12-16 §1',
    'coverage_denom': '财务口径探源 2026-12-16 §2.1（43%/70% 分母错误）',
    'r7_dup_div': 'R7 自洽规则 / TD-A-18（002566 已于 2026-12-07 修正）',
    'r1_adj': 'R1 自洽规则（最近快照 2026-12-07 命中 144 行）/ 复权口径收口 §9-A',
    'adj_break3': '复权口径收口 2026-12-12 §9 重开条件 5（3 行断层）',
    'code_suffix': 'R5 / dataset_health code_suffix（号段-后缀一致性）',
    'multi_source': 'valuation_daily 多源合表属既定设计口径（source 列逐行可溯）',
}


#: 量纲类豁免使用的 rule_id（与 ``meta/anomalies/quality_exemptions.csv`` 对齐）
DIMENSION_RULE_IDS = ('volume_unit_shares', 'amount_scale_unresolved')


def dimension_exemption_keys(rule_ids: tuple[str, ...] = DIMENSION_RULE_IDS,
                             path: Path | str | None = None) -> pl.DataFrame:
    """按 rule_id 从豁免表取 ``(ts_code, date)`` 键集；文件缺失返回空表。"""
    from src.data.quality.exemptions import DEFAULT_EXEMPTION_PATH, read_exemptions  # noqa: PLC0415
    target = DEFAULT_EXEMPTION_PATH if path is None else path
    today = date.today()
    rows = [
        {'ts_code': record.ts_code.upper(), 'date': record.trade_date}
        for record in read_exemptions(target)
        if record.rule_id in rule_ids and record.active_on(today)
    ]
    schema = {'ts_code': pl.Utf8, 'date': pl.Utf8}
    if not rows:
        return pl.DataFrame(schema=schema)
    return (pl.DataFrame(rows, schema=schema)
            .with_columns(pl.col('date').str.to_date('%Y-%m-%d', strict=False))
            .filter(pl.col('date').is_not_null())
            .unique())


def split_dimension_hits(frame: pl.DataFrame | pl.LazyFrame,
                         keys: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame]:
    """把命中行按豁免键集拆成 ``(已豁免, 未豁免)``；空键集时全部未豁免。"""
    lazy = frame.lazy() if isinstance(frame, pl.DataFrame) else frame
    if keys.height == 0:
        return lazy.head(0).collect(), lazy.collect()
    keys_lazy = keys.lazy()
    exempted = lazy.join(keys_lazy, on=['ts_code', 'date'], how='semi').collect()
    remaining = lazy.join(keys_lazy, on=['ts_code', 'date'], how='anti').collect()
    return exempted, remaining


def _dtype_date(frame: pl.DataFrame, column: str) -> pl.DataFrame:
    if column not in frame.columns:
        return frame
    if frame.schema[column] == pl.Utf8:
        return frame.with_columns(pl.col(column).str.to_date(strict=False))
    if frame.schema[column] != pl.Date:
        return frame.with_columns(pl.col(column).cast(pl.Date, strict=False))
    return frame


def _norm(path: Path, columns: list[str] | None = None) -> pl.DataFrame:
    frame = pl.read_parquet(path, columns=columns)
    for column in ('date', 'end_date', 'ann_date', 'trade_date', 'list_date',
                   'delist_date', 'ex_date', 'report_date'):
        frame = _dtype_date(frame, column)
    return frame


@dataclass
class Finding:
    cid: int
    slug: str
    name: str
    logic: str
    tables: str
    affects: str
    action: str
    rows: int = 0
    codes: int = 0
    known: str = ''
    external: str = ''
    unit: str = '行'
    exempted_rows: int = 0
    extra_note: str = ''
    details: list[dict[str, Any]] = field(default_factory=list)

    def add_exempted(self, table: str, fieldname: str, rows: int,
                     samples: list[dict[str, Any]], note: str = '') -> None:
        """记录已豁免命中：进明细，但不计入 ``rows``（不再当告警）。"""
        if rows <= 0:
            return
        self.exempted_rows += rows
        self.details.append({
            '类别': f'{self.cid} {self.name}',
            '表名': table,
            '字段': fieldname,
            '行数': rows,
            '样例主键': json.dumps(samples[:SAMPLE_LIMIT], ensure_ascii=False, default=str),
            '备注': note,
            '状态': 'exempted：命中豁免基线，不计入会算错数',
        })

    def add(self, table: str, fieldname: str, rows: int,
            samples: list[dict[str, Any]], note: str = '', status: str = '') -> None:
        if rows <= 0:
            return
        self.rows += rows
        status_text = status or (f'已登记：{self.known}' if self.known else '新发现')
        self.details.append({
            '类别': f'{self.cid} {self.name}',
            '表名': table,
            '字段': fieldname,
            '行数': rows,
            '样例主键': json.dumps(samples[:SAMPLE_LIMIT], ensure_ascii=False, default=str),
            '备注': note,
            '状态': status_text,
        })


def _count(lf: pl.LazyFrame) -> int:
    return int(lf.select(pl.len()).collect().item())


def _head(lf: pl.LazyFrame, keys: list[str]) -> list[dict[str, Any]]:
    try:
        return lf.select(keys).head(SAMPLE_LIMIT).collect().to_dicts()
    except pl.exceptions.PolarsError:  # 缺列 / 类型不符时只退回空样例
        return []


def _codes(lf: pl.LazyFrame) -> int:
    return int(lf.select(pl.col('ts_code').n_unique()).collect().item())


def _quote_lf() -> pl.LazyFrame:
    files = sorted(glob.glob(str(STORE / 'quotes' / 'stock' / '*' / '*.parquet')))
    return pl.scan_parquet(files)


def _stock_basic() -> pl.DataFrame:
    return _norm(STORE / 'meta' / 'stock_basic.parquet',
                 ['ts_code', 'list_date', 'delist_date', 'status'])


def _fin(name: str) -> pl.DataFrame:
    return _norm(STORE / 'meta' / 'financials' / f'{name}.parquet',
                 ['ts_code', 'end_date', 'ann_date', 'source'])


def audit() -> list[Finding]:
    sb = _stock_basic()
    findings: list[Finding] = []

    # ---------------- 1 时间边界越界 ----------------
    f1 = Finding(
        1, 'time_boundary', '时间边界越界',
        '报告期/行情日早于上市日或晚于退市日（按 stock_basic 生命周期过滤）',
        'income/balance/cashflow、quotes/stock、suspension_daily',
        '会：未叠加 list_date 过滤的 asof 联接会把上市前报表当可见；退市后行情会产生幽灵 bar',
        '修：财务加 list_date 过滤；行情越界行标废或复核 list_date',
        known=KNOWN['pre_ipo_fin'])
    sb2 = sb.select(['ts_code', 'list_date', 'delist_date'])
    for name in ('income', 'balance', 'cashflow'):
        fin = _fin(name).join(sb2, on='ts_code', how='left')
        pre = fin.filter(pl.col('list_date').is_not_null() & (pl.col('end_date') < pl.col('list_date')))
        post = fin.filter(pl.col('delist_date').is_not_null() & (pl.col('end_date') > pl.col('delist_date')))
        f1.add(f'{name}.parquet', 'end_date<list_date', pre.height,
               pre.select(['ts_code', 'end_date', 'list_date']).head(SAMPLE_LIMIT).to_dicts(),
               '上市前财务（前视风险，已登记）')
        f1.add(f'{name}.parquet', 'end_date>delist_date', post.height,
               post.select(['ts_code', 'end_date', 'delist_date']).head(SAMPLE_LIMIT).to_dicts(),
               '退市后仍留财务行', '新发现：退市日或报告期需复核')
    q = _quote_lf()
    qb = q.join(sb2.lazy(), on='ts_code', how='left')
    pre_q = qb.filter(pl.col('date') < pl.col('list_date'))
    post_q = qb.filter(pl.col('delist_date').is_not_null() & (pl.col('date') > pl.col('delist_date')))
    f1.add('quotes/stock', 'date<list_date', _count(pre_q),
           _head(pre_q, ['ts_code', 'date', 'list_date']), '上市前行情（可能为占位行）')
    f1.add('quotes/stock', 'date>delist_date', _count(post_q),
           _head(post_q, ['ts_code', 'date', 'delist_date']), '退市后行情')
    findings.append(f1)

    # ---------------- 2 PIT 一致性 ----------------
    f2 = Finding(
        2, 'pit', 'PIT 一致性',
        '年报 ann_date-end_date 滞后 >400 天、ann_date<=end_date，以及同 (ts_code,end_date) 三表 ann_date 不一致',
        'income/balance/cashflow',
        'pre-2010 后移/前视会改变可见日；2010+ 年报 lag>400 为可见日偏晚（保守、不产生前视），'
        '但会拉长 PIT 滞后；2010+ 三表不一致会让同日三表可见时点不同',
        '修：pre-2010 用法定披露截止日；2010+ 年报 lag>400 核对是否取到后续公告日，'
        '必要时改首次披露日或法定截止日',
        known=KNOWN['ann_shift'], external='真首次披露日需巨潮/Tushare/Choice 外部件（pre-2010）')
    fins = {}
    for name in ('income', 'balance', 'cashflow'):
        fin = _fin(name).with_columns(
            lag=(pl.col('ann_date') - pl.col('end_date')).dt.total_days())
        fins[name] = fin
        annual = fin.filter((pl.col('end_date').dt.month() == 12) & (pl.col('lag') > 400))
        annual_old = annual.filter(pl.col('end_date').dt.year() < 2010)
        annual_new = annual.filter(pl.col('end_date').dt.year() >= 2010)
        f2.add(f'{name}.parquet', 'ann_date-end_date>400(年报,pre-2010)', annual_old.height,
               annual_old.select(['ts_code', 'end_date', 'ann_date', 'lag']).head(SAMPLE_LIMIT).to_dicts(),
               'pre-2010 ann_date 后移一期（已登记 G-090）')
        f2.add(f'{name}.parquet', 'ann_date-end_date>400(年报,2010+)', annual_new.height,
               annual_new.select(['ts_code', 'end_date', 'ann_date', 'lag']).head(SAMPLE_LIMIT).to_dicts(),
               '2010–2024 每年 82–1,062 行，source 均为 akshare 财报接口；方向为可见日偏晚（保守）',
               '新发现：逐条核是否取到后续公告日')
        backward = fin.filter(pl.col('lag') <= 0)
        f2.add(f'{name}.parquet', 'ann_date<=end_date', backward.height,
               backward.select(['ts_code', 'end_date', 'ann_date']).head(SAMPLE_LIMIT).to_dicts(),
               '公告日不晚于报告期（前视/错值，已登记 G-090）')
    key = ['ts_code', 'end_date']
    merged = (fins['income'].select(key + [pl.col('ann_date').alias('a_i')])
              .join(fins['balance'].select(key + [pl.col('ann_date').alias('a_b')]), on=key, how='inner')
              .join(fins['cashflow'].select(key + [pl.col('ann_date').alias('a_c')]), on=key, how='inner'))
    mismatch = merged.filter(~((pl.col('a_i') == pl.col('a_b')) & (pl.col('a_b') == pl.col('a_c'))))
    for label, part in (('pre-2010', mismatch.filter(pl.col('end_date').dt.year() < 2010)),
                        ('2010+', mismatch.filter(pl.col('end_date').dt.year() >= 2010))):
        f2.add('三表同键', f'ann_date 不一致({label})', part.height,
               part.select(['ts_code', 'end_date', 'a_i', 'a_b', 'a_c']).head(SAMPLE_LIMIT).to_dicts(),
               'pre-2010 已登记；2010+ 若命中需逐条核源',
               '已登记：G-090（pre-2010 三表不一致）' if label == 'pre-2010'
               else '新发现：2010+ 三表不一致，逐条核源')
    findings.append(f2)

    # ---------------- 3 重复计入 ----------------
    f3 = Finding(
        3, 'duplicate', '重复计入',
        '同主键多行：行情 (ts_code,date)、财务 (ts_code,end_date)、估值/换手 (ts_code,trade_date)、'
        '分红同 (ts_code,ex_date) 同比例（R7）',
        'quotes/stock、income/balance/cashflow、valuation_daily、stock_turnover、stock_dividend',
        '会：同键重复在 group_by/asof 中双计，均值/分位/复权事件求和都会偏',
        '修：去重保留权威源一行；R7 重复已登记',
        known=KNOWN['r7_dup_div'])
    dup = (q.group_by(['ts_code', 'date']).len().filter(pl.col('len') > 1))
    f3.add('quotes/stock', 'ts_code+date', _count(dup.lazy()),
           _head(dup.lazy(), ['ts_code', 'date', 'len']), '行情主键重复')
    for name in ('income', 'balance', 'cashflow'):
        fin = fins[name]
        d = fin.group_by(['ts_code', 'end_date']).len().filter(pl.col('len') > 1)
        f3.add(f'{name}.parquet', 'ts_code+end_date', d.height,
               d.head(SAMPLE_LIMIT).to_dicts(), '财务同报告期多行')
    val = _norm(STORE / 'meta' / 'financials' / 'valuation_daily.parquet',
                ['ts_code', 'trade_date', 'source'])
    d = val.group_by(['ts_code', 'trade_date']).len().filter(pl.col('len') > 1)
    f3.add('valuation_daily.parquet', 'ts_code+trade_date', d.height,
           d.head(SAMPLE_LIMIT).to_dicts(), '估值同键多行')
    turn = _norm(STORE / 'factors' / 'stock_turnover.parquet',
                 ['ts_code', 'trade_date', 'source', 'turn'])
    d = turn.group_by(['ts_code', 'trade_date']).len().filter(pl.col('len') > 1)
    f3.add('stock_turnover.parquet', 'ts_code+trade_date', d.height,
           d.head(SAMPLE_LIMIT).to_dicts(), '换手同键多行')
    div = _norm(STORE / 'factors' / 'stock_dividend.parquet',
                ['ts_code', 'ex_date', 'cash_div', 'share_div', 'progress'])
    d = (div.filter(pl.col('ex_date').is_not_null() & (pl.col('progress') != '已被替代'))
         .group_by(['ts_code', 'ex_date', 'cash_div', 'share_div']).len().filter(pl.col('len') > 1))
    f3.add('stock_dividend.parquet', 'ts_code+ex_date+同比例', d.height,
           d.head(SAMPLE_LIMIT).to_dicts(), 'R7 同事件重复计入（已登记）')
    events = _norm(STORE / 'meta' / 'events' / 'events.parquet',
                   ['ts_code', 'event_type', 'ann_date', 'report_period'])
    d = events.group_by(['ts_code', 'event_type', 'ann_date', 'report_period']).len().filter(pl.col('len') > 1)
    f3.add('events.parquet', 'ts_code+event_type+ann_date+report_period', d.height,
           d.head(SAMPLE_LIMIT).to_dicts(), '事件同键多行（需排除同标题多条披露）')
    findings.append(f3)

    # ---------------- 4 量纲异常 ----------------
    f4 = Finding(
        4, 'dimension', '量纲异常',
        '行情 amount/(volume*close) 的个股中位数与逐日偏离、股本相邻记录跳变 >50 倍、'
        '市值与流通市值倒挂',
        'quotes/stock、stock_shares、valuation_daily',
        '会：单位混用（股/手、元/万元）造成 100 倍级误差，直接污染成交额、换手、市值因子',
        '修：定位单位混用行并统一到契约单位；无法判定的标废')
    r = (q.select(['ts_code', 'date', 'close', 'volume', 'amount'])
         .with_columns(ratio=pl.col('amount') / (pl.col('volume') * pl.col('close')).round(6))
         .filter((pl.col('volume') > 0) & (pl.col('close') > 0) & pl.col('ratio').is_not_null()))
    med = r.group_by('ts_code').agg(pl.col('ratio').median().alias('med'))
    bad_med = med.filter((pl.col('med') < 0.5) | (pl.col('med') > 200))
    f4.add('quotes/stock', 'amount/(volume*close) 个股中位数', _count(bad_med),
           _head(bad_med, ['ts_code', 'med']), '整只股票单位不可能（应为 1 或 100 量级）')
    jump = (r.join(med, on='ts_code', how='left')
            .filter((pl.col('ratio') / pl.col('med') > 20) | (pl.col('ratio') / pl.col('med') < 0.05)))
    is_0613 = ((pl.col('date').dt.year() == 2006) & (pl.col('date').dt.month() == 7)
               & (pl.col('date').dt.day() == 13))
    jump_old = jump.filter(pl.col('date').dt.year() < 2000)
    jump_0613 = jump.filter(is_0613)
    jump_other = jump.filter((pl.col('date').dt.year() >= 2000) & ~is_0613)
    dim_keys = dimension_exemption_keys()
    matched = 0
    if dim_keys.height:
        matched = int(jump.select(['ts_code', 'date']).unique()
                      .join(dim_keys.lazy(), on=['ts_code', 'date'], how='semi')
                      .select(pl.len()).collect().item())
    for label, part_lf, note, status in (
            ('pre-2000', jump_old,
             '早期与现行 volume/amount 单位口径不同（rules.py 已说明结构性差异）',
             '已登记：早期单位口径差异（结构性，不整段修）'),
            ('2006-07-13', jump_0613,
             '源端 amount 坏值（rules.py:262 已按行登记 26 行）',
             '已登记：2006-07-13 amount 坏值'),
            ('2000+ 其他日', jump_other,
             '日内量纲跳变（非已知两段）', '新发现：逐条核源')):
        exempted, remaining = split_dimension_hits(part_lf, dim_keys)
        f4.add('quotes/stock', f'单日量纲相对偏离({label})', remaining.height,
               remaining.select(['ts_code', 'date', 'ratio', 'med']).head(SAMPLE_LIMIT).to_dicts(),
               note, status)
        f4.add_exempted('quotes/stock', f'单日量纲相对偏离({label})', exempted.height,
                        exempted.select(['ts_code', 'date', 'ratio', 'med']).head(SAMPLE_LIMIT).to_dicts(),
                        '豁免表命中（rule_id=volume_unit_shares / amount_scale_unresolved）')
    f4.extra_note = (
        f'已读取豁免表量纲键 {dim_keys.height} 条，其中 {matched} 条落在本类命中行内并标 exempted；'
        '其余键说明其偏离未达 20× 阈值，不影响计数。个股中位数检查（bad_med）不参与按行豁免。')
    shares = _norm(STORE / 'meta' / 'factors' / 'stock_shares.parquet',
                   ['ts_code', 'effective_date', 'total_share'])
    s = shares.sort(['ts_code', 'effective_date']).with_columns(
        prev=pl.col('total_share').shift(1).over('ts_code'),
        prev_date=pl.col('effective_date').shift(1).over('ts_code'))
    s = s.with_columns(rate=pl.col('total_share') / pl.col('prev'))
    bad = s.filter((pl.col('rate') > 50) | (pl.col('rate') < 0.02) | (pl.col('total_share') <= 0))
    f4.add('stock_shares.parquet', 'total_share 相邻跳变>50x/<=0', bad.height,
           bad.select(['ts_code', 'effective_date', 'total_share', 'prev', 'rate']).head(SAMPLE_LIMIT).to_dicts(),
           '股本单位混用或错值', '新发现：逐条核源')
    vv = _norm(STORE / 'meta' / 'financials' / 'valuation_daily.parquet',
               ['ts_code', 'trade_date', 'total_mv', 'circ_mv'])
    inv = vv.filter(pl.col('circ_mv').is_not_null() & pl.col('total_mv').is_not_null()
                    & (pl.col('circ_mv') > pl.col('total_mv') * 1.001))
    f4.add('valuation_daily.parquet', 'circ_mv>total_mv', inv.height,
           inv.head(SAMPLE_LIMIT).to_dicts(), '流通市值大于总市值')
    findings.append(f4)

    # ---------------- 5 跨源混用 ----------------
    f5 = Finding(
        5, 'cross_source', '跨源混用',
        '同 (ts_code,trade_date) 多 source、同 (ts_code,end_date) 多 source；'
        '估值 pe/pb 口径随 source 切换',
        'valuation_daily、stock_turnover、income/balance/cashflow、stock_dividend',
        '会：peTTM 与局部分子分母口径不同，切源日会产生截面排名断层；换手多源同理',
        '修：固定单一权威口径或显式标注口径列；仅用于统计不处理（已登记为设计口径）',
        known=KNOWN['multi_source'], unit='种口径')
    d = val.group_by(['ts_code', 'trade_date']).agg(pl.col('source').n_unique().alias('n')).filter(pl.col('n') > 1)
    f5.add('valuation_daily.parquet', '同键 source 数>1', d.height,
           d.head(SAMPLE_LIMIT).to_dicts(), '同键多源并存')
    src = val.group_by('source').len().sort('len', descending=True)
    f5.add('valuation_daily.parquet', 'source 口径套数', src.height,
           src.head(5).to_dicts(),
           '多套 pe/pb 口径并存（非重复行；全表各行只落一套口径）')
    f5.rows += 0
    d = turn.group_by(['ts_code', 'trade_date']).agg(pl.col('source').n_unique().alias('n')).filter(pl.col('n') > 1)
    f5.add('stock_turnover.parquet', '同键 source 数>1', d.height,
           d.head(SAMPLE_LIMIT).to_dicts(), '换手双源并存')
    for name in ('income', 'balance', 'cashflow'):
        d = fins[name].group_by(['ts_code', 'end_date']).agg(pl.col('source').n_unique().alias('n')).filter(pl.col('n') > 1)
        f5.add(f'{name}.parquet', '同键 source 数>1', d.height,
               d.head(SAMPLE_LIMIT).to_dicts(), '财报同报告期多源')
    findings.append(f5)

    # ---------------- 6 分母/口径 ----------------
    f6 = Finding(
        6, 'denominator', '分母/口径',
        '财务覆盖率分别用「stock_basic 全量」与「报告期末已上市」作分母，差额 >10pp 的年份',
        'income、stock_basic',
        '不直接改因子值，但会把覆盖率低估 43%/70% 并驱动错误的补数决策；覆盖判定会误判',
        '修：覆盖率统一改用「当期已上市」为分母，并剔除上市前财务行',
        known=KNOWN['coverage_denom'], external='已退市股历史三表需外部件（源端当前快照不回补）',
        unit='年')
    inc = fins['income'].join(sb2, on='ts_code', how='left')
    listed = inc.filter(pl.col('list_date').is_null() | (pl.col('end_date') >= pl.col('list_date')))
    cov = inc.with_columns(year=pl.col('end_date').dt.year()).group_by('year').agg(
        pl.col('ts_code').n_unique().alias('raw'))
    cov2 = listed.with_columns(year=pl.col('end_date').dt.year()).group_by('year').agg(
        pl.col('ts_code').n_unique().alias('valid'))
    cov = cov.join(cov2, on='year', how='left').sort('year')
    total = sb.height
    rows = []
    from datetime import date as _date  # noqa: PLC0415
    for year, raw, valid in cov.iter_rows():
        end = _date(int(year), 12, 31)
        denom = sb.filter((pl.col('list_date') <= end)
                          & (pl.col('delist_date').is_null() | (pl.col('delist_date') >= end))).height
        if denom < 50:  # 早期上市数过少，pp 差被放大，不判口径问题
            continue
        full_rate = (raw or 0) / total * 100
        valid_rate = (valid or 0) / denom * 100
        if valid_rate - full_rate > 10:
            rows.append({'ts_code': '-', 'end_date': f'{year}-12-31',
                         'full_denom': total, 'full_rate': round(full_rate, 1),
                         'listed_denom': denom, 'valid_rate': round(valid_rate, 1),
                         'gap_pp': round(valid_rate - full_rate, 1)})
    f6.add('income+stock_basic', '覆盖率分母（全量 vs 当期上市）', len(rows),
           rows, '差额 >10pp 的年份（分母取全量即低估）')
    findings.append(f6)

    # ---------------- 7 引用完整性 ----------------
    f7 = Finding(
        7, 'integrity', '引用完整性',
        '各表 ts_code 不在 stock_basic 的外键缺失；号段-后缀错配（R5/code_suffix）',
        'quotes/stock、financials、valuation、dividend、adj、shares、turnover、limit、events',
        '会：外键缺失导致 asof/筛选静默丢票；后缀错配让代码解析为空（幽灵码）',
        '修：补 stock_basic 或修正代码；号段错配已登记并已每日扫描',
        known=KNOWN['code_suffix'])
    tables = {
        'quotes/stock': q.select('ts_code').unique(),
        'valuation_daily.parquet': val.lazy().select('ts_code').unique(),
        'stock_turnover.parquet': turn.lazy().select('ts_code').unique(),
        'income.parquet': fins['income'].lazy().select('ts_code').unique(),
        'balance.parquet': fins['balance'].lazy().select('ts_code').unique(),
        'cashflow.parquet': fins['cashflow'].lazy().select('ts_code').unique(),
        'stock_dividend.parquet': div.lazy().select('ts_code').unique(),
        'stock_shares.parquet': shares.lazy().select('ts_code').unique(),
        'events.parquet': events.lazy().select('ts_code').unique(),
    }
    for table, lf in tables.items():
        miss = lf.join(sb.select('ts_code').lazy(), on='ts_code', how='anti')
        note = ('外键缺失（events 含 B 股/北交所代码，stock_basic 仅 A 股，属范围差异）'
                if table == 'events.parquet' else '外键缺失')
        f7.add(table, 'ts_code 不在 stock_basic', _count(miss),
               _head(miss, ['ts_code']), note, '新发现：补 stock_basic 或明确表范围')
    from src.data.quality.code_suffix import scan_store, wrong_suffix_codes  # noqa: PLC0415
    suffix = scan_store(STORE)
    f7.add('全库固定表清单', '号段-后缀错配', int(suffix['violation_count']),
           suffix['violations'][:SAMPLE_LIMIT], 'R5/号段检查（已登记）')
    bad_sb = wrong_suffix_codes(sb['ts_code'].to_list())
    f7.add('stock_basic.parquet', '号段-后缀错配', len(bad_sb),
           [{'ts_code': c} for c in bad_sb[:SAMPLE_LIMIT]], '基准码表自身后缀')
    findings.append(f7)

    # ---------------- 8 物理上界 ----------------
    f8 = Finding(
        8, 'bounds', '物理上界',
        '成交量/成交额/换手为负，OHLC 非正或高低倒挂，|pct_chg|>100%，'
        '非首日 |pct_chg|>45%，换手 >1000%',
        'quotes/stock、stock_turnover',
        '会：负值/倒挂直接让收益、波动、涨跌停判定失真',
        '修：按行复核源端；确认坏值标废，不整列截断')
    neg = q.filter((pl.col('volume') < 0) | (pl.col('amount') < 0))
    f8.add('quotes/stock', 'volume/amount<0', _count(neg),
           _head(neg, ['ts_code', 'date', 'volume', 'amount']), '负成交')
    ohlc = q.filter((pl.col('close') <= 0) | (pl.col('open') <= 0) | (pl.col('high') <= 0)
                    | (pl.col('low') <= 0) | (pl.col('high') < pl.col('low'))
                    | (pl.col('high') < pl.max_horizontal('open', 'close') - 1e-6)
                    | (pl.col('low') > pl.min_horizontal('open', 'close') + 1e-6))
    f8.add('quotes/stock', 'OHLC 非正/高低倒挂', _count(ohlc),
           _head(ohlc, ['ts_code', 'date', 'open', 'high', 'low', 'close']), '价格结构不可能')
    big = q.filter(pl.col('pct_chg').abs() > 100)
    big_old = big.filter(pl.col('date').dt.year() < 2010)
    big_new = big.filter(pl.col('date').dt.year() >= 2010)
    f8.add('quotes/stock', '|pct_chg|>100%(pre-2010)', _count(big_old),
           _head(big_old, ['ts_code', 'date', 'pct_chg']),
           '2007 股改/重组复牌无涨跌幅为主，属历史制度段',
           '已登记：早期无涨跌幅制度段（逐条可见 CSV）')
    f8.add('quotes/stock', '|pct_chg|>100%(2010+)', _count(big_new),
           _head(big_new, ['ts_code', 'date', 'pct_chg']), '评测窗口内物理级涨跌幅',
           '新发现：逐条核源')
    qb2 = q.join(sb2.lazy(), on='ts_code', how='left').with_columns(
        first_day=(pl.col('date') - pl.col('list_date')).dt.total_days())
    odd = qb2.filter((pl.col('pct_chg').abs() > 45) & (pl.col('first_day') > 30))
    f8.add('quotes/stock', '非首日 |pct_chg|>45%', _count(odd),
           _head(odd, ['ts_code', 'date', 'pct_chg', 'first_day']),
           '超板级 30% 上界（含 PT/退市整理/重组复牌等合法无涨跌幅日，需逐条核）',
           '新发现：逐条核源')
    bad_turn = turn.filter((pl.col('turn') < 0) | (pl.col('turn') > 1000))
    f8.add('stock_turnover.parquet', 'turn<0 或 >1000%', _count(bad_turn.lazy()),
           _head(bad_turn.lazy(), ['ts_code', 'trade_date', 'turn']), '换手率越界',
           '新发现：逐条核源')
    findings.append(f8)

    # ---------------- 9 复权一致性 ----------------
    f9 = Finding(
        9, 'adjust', '复权一致性',
        '行情内嵌 qfq/hfq 与 stock_adj_factor 同键对拍；因子恒定/断层；R1 事件对账',
        'quotes/stock、stock_adj_factor、universe_price_jumps',
        '会：引擎读内嵌因子、因子表另作分析时两边不一致，复权收益与回测净值分叉',
        '修：以 stock_adj_factor 为唯一权威源重建内嵌列；断层按 §9 重开条件处理',
        known=KNOWN['r1_adj'])
    af = pl.scan_parquet(STORE / 'factors' / 'stock_adj_factor.parquet')
    joined = (q.select(['ts_code', 'date', 'qfq_factor', 'hfq_factor'])
              .rename({'qfq_factor': 'qfq_q', 'hfq_factor': 'hfq_q'})
              .join(af.rename({'trade_date': 'date'}), on=['ts_code', 'date'], how='inner'))
    cnt = joined.select(
        ((pl.col('qfq_q') - pl.col('qfq_factor')).abs() > 1e-6).sum().alias('qfq'),
        ((pl.col('hfq_q') - pl.col('hfq_factor')).abs() > 1e-6).sum().alias('hfq'),
    ).collect().row(0)
    diff = joined.filter((pl.col('qfq_q') - pl.col('qfq_factor')).abs() > 1e-6)
    f9.add('quotes vs stock_adj_factor', 'qfq_factor 不一致(>1e-6)', int(cnt[0] or 0),
           _head(diff, ['ts_code', 'date', 'qfq_q', 'qfq_factor']), '内嵌因子与因子表分叉',
           '新发现：以 stock_adj_factor 重建内嵌列')
    diff2 = joined.filter((pl.col('hfq_q') - pl.col('hfq_factor')).abs() > 1e-6)
    f9.add('quotes vs stock_adj_factor', 'hfq_factor 不一致(>1e-6)', int(cnt[1] or 0),
           _head(diff2, ['ts_code', 'date', 'hfq_q', 'hfq_factor']), '内嵌因子与因子表分叉',
           '新发现：以 stock_adj_factor 重建内嵌列')
    flat = af.group_by('ts_code').agg((pl.col('hfq_factor').max() - pl.col('hfq_factor').min()).alias('rng'),
                                      pl.len().alias('n'))
    flat_hit = flat.filter((pl.col('rng').abs() < 1e-9) & (pl.col('n') >= 20))
    flat_n = _count(flat_hit)
    f9.add('stock_adj_factor.parquet', 'hfq 恒为 1.0（>=20 日）', flat_n,
           _head(flat_hit, ['ts_code', 'rng', 'n']),
           'R1/A 类（已登记；2026-12-07 口径 139 只，本次多 1 只需核对是否新增）')
    jumps_path = STORE / 'meta' / 'universe' / 'universe_price_jumps.parquet'
    if jumps_path.exists():
        jumps = pl.read_parquet(jumps_path)
        if 'label' in jumps.columns:
            known_codes = ['000587.SZ', '000757.SZ', '000627.SZ']
            known = jumps.filter((pl.col('label') == 'corporate_action_missed')
                                 & pl.col('ts_code').is_in(known_codes))
            cols = [c for c in ('ts_code', 'date', 'label') if c in known.columns]
            f9.add('universe_price_jumps.parquet', '在用池 3 行断层', known.height,
                   known.select(cols).head(SAMPLE_LIMIT).to_dicts(),
                   '复权口径收口 §9 重开条件 5（表内该标签共 140 行，其余为基金/早期/已退市）')
    findings.append(f9)

    # ---------------- 10 停牌与成交量矛盾 ----------------
    f10 = Finding(
        10, 'suspension', '停牌与成交量矛盾',
        '停牌表 is_suspended=True 当日 volume>0；未停牌且在上市期内、前后一日有量的孤立零成交',
        'suspension_daily、quotes/stock',
        '会：停牌日成交/零成交被当成可交易 bar，回测撮合与换手/波动计算失真',
        '修：停牌日强制 volume=0 并禁止撮合；孤立零成交逐条核源（可能为半天停牌/源端缺行）')
    susp = _norm(STORE / 'meta' / 'suspension' / 'suspension_daily.parquet',
                 ['ts_code', 'trade_date', 'asset_class', 'is_suspended'])
    susp = susp.filter((pl.col('asset_class') == 'stock') & pl.col('is_suspended'))
    susp_keys = susp.lazy().select(['ts_code', pl.col('trade_date').alias('date')])
    conflict = (q.select(['ts_code', 'date', 'volume', 'amount'])
                .join(susp_keys, on=['ts_code', 'date'], how='inner')
                .filter(pl.col('volume') > 0))
    f10.add('suspension_daily+quotes', '停牌日 volume>0', _count(conflict),
           _head(conflict, ['ts_code', 'date', 'volume', 'amount']), '停牌与成交直接矛盾')
    qz = (q.select(['ts_code', 'date', 'volume', 'amount'])
          .sort(['ts_code', 'date'])
          .with_columns(prev=pl.col('volume').shift(1).over('ts_code'),
                        nxt=pl.col('volume').shift(-1).over('ts_code')))
    zero = qz.filter((pl.col('volume') == 0) & (pl.col('prev') > 0) & (pl.col('nxt') > 0))
    zero = (zero.join(sb2.lazy(), on='ts_code', how='left')
            .filter((pl.col('date') >= pl.col('list_date'))
                    & (pl.col('delist_date').is_null() | (pl.col('date') <= pl.col('delist_date')))))
    zero = zero.join(susp_keys, on=['ts_code', 'date'], how='anti')
    f10.add('quotes/stock', '未停牌孤立零成交', _count(zero),
           _head(zero, ['ts_code', 'date', 'volume', 'prev', 'nxt']), '前后有量的单日零成交')
    findings.append(f10)

    return findings


def write_outputs(findings: list[Finding], report: Path, out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    fields = ['类别', '表名', '字段', '行数', '样例主键', '备注', '状态']
    for f in findings:
        path = out_dir / f'明细_{f.cid:02d}_{f.slug}.csv'
        with path.open('w', encoding='utf-8', newline='') as handle:
            writer = csv.DictWriter(handle, fieldnames=fields)
            writer.writeheader()
            for row in f.details:
                writer.writerow(row)
    summary = {
        'as_of': '2026-12-16',
        'read_only': True,
        'categories': [{
            'id': f.cid, 'slug': f.slug, 'name': f.name, 'rows': f.rows,
            'exempted_rows': f.exempted_rows,
            'known': f.known, 'external': f.external, 'affects': f.affects,
            'action': f.action, 'details': f.details,
        } for f in findings],
        'total_rows': sum(f.rows for f in findings),
        'total_exempted_rows': sum(f.exempted_rows for f in findings),
    }
    (out_dir / 'summary.json').write_text(
        json.dumps(summary, ensure_ascii=False, indent=2, default=str), encoding='utf-8')
    top = sorted(findings, key=lambda x: x.rows, reverse=True)[:3]
    lines = [
        '# 数据错误审计（只读）2026-12-16', '',
        '范围：`data/local_store` 全量只读扫描。本报告只落盘，不改任何数据、表或口径。'
        f'逐类命中明细 CSV：`{out_dir.relative_to(ROOT).as_posix()}/`。', '',
        '与既有体检的分工：既有体检是「缺口导向」（有没有、覆盖到哪年）；本审计是'
        '「错误导向」（多出来的行、错位的值、错的分母）。R1–R8 自洽规则与号段检查的命中'
        '统一标「已登记」，不重复当新发现。', '',
        '## 一、总览', '',
        '| # | 类别 | 命中规模 | 状态 | 影响回测/因子 | 建议处置 |',
        '|---:|---|---:|---|---|---|',
    ]
    for f in findings:
        new = sum(1 for d in f.details if d['状态'].startswith('新发现'))
        old = len(f.details) - new
        if f.rows == 0:
            status = '无命中'
        elif new and old:
            status = f'部分新发现（{new} 项新，{old} 项已登记）'
        elif new:
            status = '新发现/需逐条核'
        else:
            status = f'已登记（{f.known}）' if f.known else '已登记'
        if f.external:
            status += '；需外部件'
        lines.append(f'| {f.cid} | {f.name} | {f.rows} {f.unit}'
                     + (f'（另豁免 {f.exempted_rows}）' if f.exempted_rows else '')
                     + f' | {status} | {f.affects} | {f.action} |')
    lines += ['', f'总命中规模：**{sum(f.rows for f in findings)}**（跨类求和，含同一行在'
              f'不同类别重复计入；已豁免 '
              f'{sum(f.exempted_rows for f in findings)} 行单列，不计入此数）；前三类：'
              + '、'.join(f'{x.name} {x.rows} {x.unit}' for x in top) + '。', '',
              '## 二、逐类明细', '']
    for f in findings:
        lines += [f'### {f.cid}. {f.name}', '',
                  f'- **检测逻辑**：{f.logic}',
                  f'- **涉及表**：{f.tables}',
                  f'- **命中规模**：{f.rows} {f.unit} / {len(f.details)} 个检查项',
                  '- **状态**：' + ('无命中' if f.rows == 0 else (
                      f'已登记（{f.known}）' if f.known and not any(
                          d['状态'].startswith('新发现') for d in f.details)
                      else '见下表逐项状态（新发现项需逐条核）')),
                  f'- **是否影响回测/因子数值**：{f.affects}',
                  f'- **建议处置**：{f.action}']
        if f.exempted_rows:
            lines.append(f'- **已豁免（不计入）**：{f.exempted_rows} 行，状态标 `exempted`')
        if f.extra_note:
            lines.append(f'- **豁免口径**：{f.extra_note}')
        if f.external:
            lines.append(f'- **需外部件**：{f.external}')
        if f.details:
            lines += ['', '| 表名 | 字段/口径 | 行数 | 样例主键 |', '|---|---|---:|---|']
            for d in f.details[:12]:
                sample = d['样例主键']
                if len(sample) > 160:
                    sample = sample[:157] + '...'
                lines.append(f"| {d['表名']} | {d['字段']} | {d['行数']} | `{sample}` |")
        lines.append('')
    lines += ['## 三、口径与边界', '',
              '1. 全部检测只读，未写 `data/**`，未重建任何派生表。',
              '2. `stock_basic` 生命周期用于边界判定；上市日/退市日本身若有误，会同时影响'
              '「时间边界」与「物理上界（非首日）」两类结果，需人工复核登记质量。',
              '3. 停牌表只覆盖被识别为停牌的记录；「未停牌孤立零成交」已排除上市前/退市后'
              '与停牌行，仍可能含半天停牌或源端缺 bar，逐条核对后才可标废。',
              '4. 需外部件的判定（pre-2010 真首次披露日、退市股历史三表）未做推测填充。',
              '5. 量纲类豁免（rule_id=`volume_unit_shares` / `amount_scale_unresolved`）来自'
              '`meta/anomalies/volume_unit_shares_1990_1992.csv`（1,461 行）与'
              '`amount_scale_unresolved.csv`（143 行），按 `(ts_code, date)` 并入'
              '`meta/anomalies/quality_exemptions.csv`；本审计只读该表，命中行标 `exempted`、'
              '不进「会算错数」计数。豁免只改告警口径，不改任何行情值。',
              '6. 与 `clean_set.py` 的 `structural_pre_1993_break` 分工不同、不互相覆盖：'
              '前者按**区间**——1993-01-01 之前整段不参与回测；后者按**行**——精确到 '
              '`(ts_code, date)`。1990–1992 的量纲异常行同时落在两者之内（区间外已不参与回测，'
              '豁免表使其不再触发审计告警）；1993 年后的 amount 错位行没有区间保护，'
              '豁免表是唯一标识其「已知、不改值」的机制。', '']
    report.write_text('\n'.join(lines), encoding='utf-8')


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='错误导向数据审计（只读）')
    parser.add_argument('--report', type=Path, default=DEFAULT_REPORT)
    parser.add_argument('--out-dir', type=Path, default=DEFAULT_OUT)
    args = parser.parse_args(argv)
    findings = audit()
    write_outputs(findings, args.report, args.out_dir)
    for f in findings:
        print(f'{f.cid:02d} {f.slug:14s} rows={f.rows:<8d} exempted={f.exempted_rows:<6d} '
              f'known={bool(f.known)} external={bool(f.external)}')
    print(f'total={sum(f.rows for f in findings)} '
          f'exempted={sum(f.exempted_rows for f in findings)} report={args.report}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
