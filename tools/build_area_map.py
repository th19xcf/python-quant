#!/usr/bin/env python3
"""地域映射表生成：省份来源自动探测 → ``meta/region/area_map.parquet``。

规则来源：探源报告《概念与地域数据探源_2026-12-19.md》3.2 节。

来源探测（按优先级，命中即停，命中项写进输出与 ``--json``）
============================================================
1. ``meta/stock_basic.parquet`` 的 ``area`` / ``province`` / ``region`` /
   ``area_name`` / ``省份`` / ``地区``（tushare 口径为 ``area``）；
2. ``meta/region_members.parquet`` 的 ``sector_name``（新浪 ``param=area``
   地域板块成分，一股一省；只取 ``sector_type=region`` 且未退出 ``out_date`` 的行）。

本地 ``meta/stock_basic.parquet`` 由 ``tools/build_stock_basic.py`` 从行情/简称
推导，**没有** ``area`` 列（列见该脚本 ``COLUMNS``），故只剩第 2 条可用；
两条都未命中时报错并列出已尝试的表/列与下一步同步命令，不猜省份。

- 基准省份清单取自新浪 ``param=area`` 的 31 个省级板块（2026-12-19 快照，
  行政区划码为键），在本文以静态表固化，不在本工具里联网。
- ``area`` 脏值清洗与 ``src/data/services/sync_stock.py::_is_industry_category_value``
  同口径（单门类字母 + 空白 + 门类名，如 ``C 制造业``）；空串 / ``未知`` /
  ``--`` / ``N/A`` 归空值；两者都不猜省份。
- 别名归一后仍未命中的值计入 ``unmapped``，**不猜、不塞默认省**。
- 输出四项覆盖统计 ``total / dirty_industry / dirty_empty / unmapped``；
  ``1 - (dirty_industry + dirty_empty + unmapped) / total`` 低于
  ``--min-coverage``（默认 0.98）即非零退出，且不落盘。

``深圳`` 的归属：探源报告要求人工裁定并登记。本工具选择保留为独立城市行
（``province=深圳市``、``province_code=440300``、``level=city``），
不并入 ``广东省``——并入会让广东成分家数静默虚增。

产物列：``area, province, province_code, level, source, updated_at``。

退出码：0 成功；2 参数错误；3 未找到省份来源（已尝试表/列会逐条打印）；
4 覆盖率低于阈值（不落盘）。

用法::

    python tools/build_area_map.py --dry-run
    python tools/build_area_map.py --apply
    python tools/build_area_map.py --source-table meta/region_members.parquet \
        --column sector_name --apply

``--store`` 默认取 ``default_store_root()`` 的绝对路径（与 cwd 无关，显式传参
优先）。``--dry-run`` 打印将写入的表、行数、覆盖率与目标绝对路径后退出 0，
不写盘；不带 ``--apply`` 时行为相同。
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import polars as pl  # noqa: E402

from src.data.atomic_write import write_parquet_atomic  # noqa: E402
from src.data.local_store.paths import default_store_root  # noqa: E402

EXIT_OK = 0
EXIT_USAGE = 2
EXIT_NO_DATA = 3
EXIT_COVERAGE = 4

STOCK_BASIC_REL = Path('meta') / 'stock_basic.parquet'
REGION_MEMBERS_REL = Path('meta') / 'region_members.parquet'
AREA_MAP_REL = Path('meta') / 'region' / 'area_map.parquet'

#: 省份列候选名（按优先级）；``area`` 为 tushare ``stock_basic`` 口径
AREA_COLUMNS: tuple[str, ...] = ('area', 'province', 'region', 'area_name', '省份', '地区')
#: 地址列：整串地址不是省级值，不自动采用，只在报错里提示可用 ``--column`` 显式指定
ADDRESS_COLUMNS: tuple[str, ...] = ('addr', 'address')
#: 探测顺序：先名录同表，再地域板块成分快照；命中即停
PROBE_ORDER: tuple[tuple[Path, tuple[str, ...]], ...] = (
    (STOCK_BASIC_REL, AREA_COLUMNS),
    (REGION_MEMBERS_REL, ('sector_name', *AREA_COLUMNS)),
)
#: 下一步建议里的同步命令（找不到任何来源时原样打印）
NEXT_STEPS: tuple[str, ...] = (
    'python tools/fetch_sector_members.py --scope region --apply'
    '  # 生成 meta/region_members.parquet（新浪 param=area，一股一省）',
    'python tools/build_area_map.py --apply  # 再生成 meta/region/area_map.parquet',
    'python tools/build_area_map.py --source-table <表路径> --column <列名> --apply'
    '  # 本机已有含省份列的表时显式指定',
)

AREA_MAP_SCHEMA: dict[str, Any] = {
    'area': pl.String, 'province': pl.String, 'province_code': pl.String,
    'level': pl.String, 'source': pl.String, 'updated_at': pl.Date,
}

#: 31 个省级行政区（不含港澳台）与行政区划码：2026-12-19 新浪 ``param=area`` 快照
PROVINCES: tuple[tuple[str, str], ...] = (
    ('北京市', '110000'), ('天津市', '120000'), ('河北省', '130000'),
    ('山西省', '140000'), ('内蒙古自治区', '150000'), ('辽宁省', '210000'),
    ('吉林省', '220000'), ('黑龙江省', '230000'), ('上海市', '310000'),
    ('江苏省', '320000'), ('浙江省', '330000'), ('安徽省', '340000'),
    ('福建省', '350000'), ('江西省', '360000'), ('山东省', '370000'),
    ('河南省', '410000'), ('湖北省', '420000'), ('湖南省', '430000'),
    ('广东省', '440000'), ('广西壮族自治区', '450000'), ('海南省', '460000'),
    ('重庆市', '500000'), ('四川省', '510000'), ('贵州省', '520000'),
    ('云南省', '530000'), ('西藏自治区', '540000'), ('陕西省', '610000'),
    ('甘肃省', '620000'), ('青海省', '630000'), ('宁夏回族自治区', '640000'),
    ('新疆维吾尔自治区', '650000'),
)

#: 计划单列市等 ``area`` 实测值：保留为独立城市行，不并入所属省
CITIES: tuple[tuple[str, str], ...] = (('深圳市', '440300'),)
#: 城市写法 -> 规范城市名
CITY_ALIASES: dict[str, str] = {'深圳': '深圳市', '深圳市': '深圳市'}

#: 短名 / 常见写法 -> 规范省名（source 记 manual_alias）
AREA_ALIASES: dict[str, str] = {
    '北京': '北京市', '天津': '天津市', '河北': '河北省', '山西': '山西省',
    '内蒙古': '内蒙古自治区', '辽宁': '辽宁省', '吉林': '吉林省',
    '黑龙江': '黑龙江省', '上海': '上海市', '江苏': '江苏省', '浙江': '浙江省',
    '安徽': '安徽省', '福建': '福建省', '江西': '江西省', '山东': '山东省',
    '河南': '河南省', '湖北': '湖北省', '湖南': '湖南省', '广东': '广东省',
    '广西': '广西壮族自治区', '海南': '海南省', '重庆': '重庆市', '四川': '四川省',
    '贵州': '贵州省', '云南': '云南省', '西藏': '西藏自治区', '陕西': '陕西省',
    '甘肃': '甘肃省', '青海': '青海省', '宁夏': '宁夏回族自治区',
    '新疆': '新疆维吾尔自治区',
    '内蒙': '内蒙古自治区', '桂': '广西壮族自治区', '藏': '西藏自治区',
    '宁': '宁夏回族自治区', '新': '新疆维吾尔自治区',
}

#: 与 ``sync_stock.py::_is_industry_category_value`` 同口径的行业门类误写
_INDUSTRY_CATEGORY = re.compile(r'^\s*[A-Za-z]\s')
#: 空值字面量（大小写不敏感比较，见 ``_is_empty``）
_EMPTY_VALUES = frozenset({'', '未知', '--', 'n/a', 'na', 'null', 'none'})

_PROVINCE_CODES = dict(PROVINCES)
_CITY_CODES = dict(CITIES)


def _is_empty(value: str) -> bool:
    return value == '' or value.lower() in _EMPTY_VALUES


def classify_area(value: str | None) -> tuple[str, str | None, str | None, str | None]:
    """把单个 ``area`` 值判类。

    返回 ``(bucket, province, province_code, source)``，``bucket`` 取值
    ``mapped`` / ``dirty_industry`` / ``dirty_empty`` / ``unmapped``；
    非 ``mapped`` 时后三项为 ``None``（不猜省份）。
    """
    raw = '' if value is None else str(value).strip()
    if _INDUSTRY_CATEGORY.match(raw):
        return 'dirty_industry', None, None, None
    if _is_empty(raw):
        return 'dirty_empty', None, None, None
    if raw in _PROVINCE_CODES:
        return 'mapped', raw, _PROVINCE_CODES[raw], 'sina_area'
    target = AREA_ALIASES.get(raw)
    if target is not None:
        return 'mapped', target, _PROVINCE_CODES[target], 'manual_alias'
    city = CITY_ALIASES.get(raw)
    if city is not None:
        return 'mapped', city, _CITY_CODES[city], 'manual_alias'
    return 'unmapped', None, None, None


def build_area_map(areas: Sequence[str | None],
                   updated_at: date) -> tuple[pl.DataFrame, dict[str, int]]:
    """按规则生成映射表与四项覆盖统计；重复 ``area`` 只出一行。"""
    stats = {'total': 0, 'dirty_industry': 0, 'dirty_empty': 0,
             'unmapped': 0, 'mapped': 0}
    rows: dict[str, dict[str, Any]] = {}
    for value in areas:
        stats['total'] += 1
        bucket, province, code, source = classify_area(value)
        stats[bucket] += 1
        if bucket != 'mapped' or province is None or code is None or source is None:
            continue
        area = str(value).strip()
        if area in rows:
            continue
        level = 'city' if code in _CITY_CODES.values() else 'province'
        rows[area] = {
            'area': area, 'province': province, 'province_code': code,
            'level': level, 'source': source, 'updated_at': updated_at,
        }
    frame = (pl.DataFrame(list(rows.values()), schema=AREA_MAP_SCHEMA)
             if rows else pl.DataFrame(schema=AREA_MAP_SCHEMA))
    if frame.height:
        frame = frame.sort('area')
    return frame, stats


def coverage(stats: dict[str, int]) -> float:
    """按行口径的映射覆盖率；分母为 0 视为未覆盖。"""
    total = stats['total']
    if total <= 0:
        return 0.0
    bad = stats['dirty_industry'] + stats['dirty_empty'] + stats['unmapped']
    return 1 - bad / total


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description='由本地省份来源（stock_basic 的 area/province/region 等，'
                    '或 region_members.sector_name）生成 meta/region/area_map.parquet')
    parser.add_argument('--store', default=str(default_store_root()),
                        help='列存根目录（默认 default_store_root() 绝对路径，与 cwd 无关；显式传参优先）')
    parser.add_argument('--min-coverage', type=float, default=0.98,
                        help='最低映射覆盖率（默认 0.98，低于即非零退出）')
    parser.add_argument('--updated-at', default=None,
                        help='写入 updated_at 的日期 YYYY-MM-DD（默认今天）')
    parser.add_argument('--source-table', default=None,
                        help='显式指定来源表（相对 store 根目录或绝对路径；'
                             '缺省按 stock_basic → region_members 顺序探测）')
    parser.add_argument('--column', default=None,
                        help='显式指定省份列名（缺省按 area/province/region/... 顺序探测）')
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--apply', action='store_true',
                      help='实际落盘（缺省只打印统计，不写盘）')
    mode.add_argument('--dry-run', action='store_true',
                      help='打印将写入的表、行数、覆盖率与目标绝对路径，不写盘')
    parser.add_argument('--json', action='store_true', help='以 JSON 输出摘要')
    return parser


@dataclass(frozen=True)
class Probe:
    """一次来源探测的结果（全部写进输出与 ``--json``，便于本机自证）。"""
    table: str
    path: str
    exists: bool
    columns: tuple[str, ...]
    matched: str | None
    status: str
    note: str

    def as_dict(self) -> dict[str, Any]:
        return {
            'table': self.table, 'path': self.path, 'exists': self.exists,
            'matched_columns': list(self.columns),
            'matched': self.matched, 'status': self.status, 'note': self.note,
        }


@dataclass(frozen=True)
class AreaSource:
    """命中的省份来源：表、列、展示名与逐行取值。"""

    table: str
    column: str
    origin: str
    values: list[str | None]


def _extract_values(frame: pl.DataFrame,
                    column: str) -> tuple[list[str | None] | None, str]:
    """取省份取值；``sector_name`` 只取地域行，无法确认地域即返回 ``None``。"""
    data = frame
    if column == 'sector_name':
        if 'sector_type' in data.columns:
            data = data.filter(pl.col('sector_type') == 'region')
        elif 'sector_id' in data.columns:
            data = data.filter(
                pl.col('sector_id').cast(pl.String).str.starts_with('region:'))
        else:
            return None, '缺 sector_type / sector_id，无法确认是地域板块行'
        if 'out_date' in data.columns:
            data = data.filter(pl.col('out_date').is_null())
    if data.height == 0:
        return None, '可用行为 0'
    return data[column].cast(pl.String).to_list(), 'ok'


def _probe_candidates(table: str | None,
                      column: str | None) -> list[tuple[Path, tuple[str, ...]]]:
    """显式指定优先，否则用 ``PROBE_ORDER`` 的默认探测顺序。"""
    if table:
        columns = (column,) if column else (*AREA_COLUMNS, 'sector_name')
        return [(Path(table), columns)]
    if column:
        return [(STOCK_BASIC_REL, (column,))]
    return list(PROBE_ORDER)


def probe_sources(store: Path, *, column: str | None = None,
                  table: str | None = None) -> tuple[AreaSource | None, list[Probe]]:
    """按优先级探测省份来源；返回 (命中来源或 ``None``, 探测记录列表)。"""
    probes: list[Probe] = []
    for rel, columns in _probe_candidates(table, column):
        path = rel if rel.is_absolute() else Path(store) / rel
        display = rel.as_posix()
        if not path.is_file():
            probes.append(Probe(display, str(path), False, (), None, 'missing',
                                '文件不存在'))
            continue
        frame = pl.read_parquet(path)
        present = tuple(name for name in columns if name in frame.columns)
        missing = [name for name in columns if name not in frame.columns]
        if not present:
            addresses = [name for name in ADDRESS_COLUMNS if name in frame.columns]
            hint = (f'；含 {" / ".join(addresses)} 列（整串地址不是省级值，'
                    '如确认可用请 --column 显式指定）' if addresses else '')
            probes.append(Probe(
                display, str(path), True, (), None, 'no_column',
                f'无 {" / ".join(columns)} 列；'
                f'实际列 {" / ".join(frame.columns) or "（无列）"}{hint}'))
            continue
        for name in present:
            values, note = _extract_values(frame, name)
            if values is None:
                probes.append(Probe(display, str(path), True, present, name,
                                    'unusable', note))
                continue
            probes.append(Probe(
                display, str(path), True, present, name, 'used',
                f'命中；未探测列 {" / ".join(missing) or "-"}'))
            return AreaSource(display, name, f'{Path(display).stem}.{name}', values), probes
    return None, probes


def _report_no_source(store: Path, probes: Sequence[Probe], as_json: bool) -> None:
    """一个来源都没命中：列清已尝试的表/列与下一步命令，不猜省份。"""
    probes = list(probes)
    print(f"[requires_data] 未找到省份来源（根目录 {store}），已尝试：")
    for index, probe in enumerate(probes, start=1):
        state = '存在' if probe.exists else '不存在'
        print(f'  {index}. {probe.table}：{state}；{probe.note}')
    print('下一步（按顺序执行）：')
    for index, step in enumerate(NEXT_STEPS, start=1):
        print(f'  {index}) {step}')
    if as_json:
        print(json.dumps({
            'status': 'requires_data',
            'probes': [probe.as_dict() for probe in probes],
            'next_steps': list(NEXT_STEPS),
        }, ensure_ascii=False))


def run(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(list(argv) if argv is not None else None)
    store = Path(args.store)
    source, probes = probe_sources(
        store, column=args.column, table=args.source_table)
    if source is None:
        _report_no_source(store, probes, args.json)
        return EXIT_NO_DATA

    updated_at = date.today() if not args.updated_at else date.fromisoformat(args.updated_at)
    frame, stats = build_area_map(source.values, updated_at)
    ratio = coverage(stats)
    print(f'source={source.origin}({source.table}:{source.column}) rows_in={len(source.values)}')
    print(f'total={stats["total"]} dirty_industry={stats["dirty_industry"]} '
          f'dirty_empty={stats["dirty_empty"]} unmapped={stats["unmapped"]} '
          f'mapped={stats["mapped"]} coverage={ratio:.4f} rows={frame.height}')

    summary: dict[str, Any] = {
        **stats, 'coverage': round(ratio, 4), 'rows': frame.height,
        'source': source.origin, 'source_table': source.table,
        'source_column': source.column,
        'probes': [probe.as_dict() for probe in probes],
        'updated_at': str(updated_at), 'applied': False,
    }
    if ratio < args.min_coverage:
        print(f'[blocked] 覆盖率 {ratio:.4f} < {args.min_coverage}，'
              '不落盘（先修 area 脏值或补别名）')
        if args.json:
            print(json.dumps(summary, ensure_ascii=False))
        return EXIT_COVERAGE

    target = Path(args.store) / AREA_MAP_REL
    if args.apply:
        write_parquet_atomic(frame, target)
        summary['applied'] = True
        summary['path'] = str(target)
        print(f'[applied] {target}')
    else:
        summary['path'] = str(target.resolve())
        print(f'[dry-run] 表={AREA_MAP_REL.as_posix()} 行数={frame.height} '
              f'覆盖率={ratio:.4f} 目标={target.resolve()}')
        print('[dry-run] 未写盘（加 --apply 落盘）')
    if args.json:
        print(json.dumps(summary, ensure_ascii=False))
    return EXIT_OK


def main() -> None:
    sys.exit(run())


if __name__ == '__main__':
    main()
