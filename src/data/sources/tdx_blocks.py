#!/usr/bin/env python3
# ruff: noqa: T201 - CLI 面向终端输出

"""通达信本地板块文件解析适配（概念 / 地区 / 风格 / 指数）。

数据源（默认全部为本地文件，不联网）：

- ``{tdx_root}/T0002/hq_cache/block_gn.dat`` 概念板块
- ``{tdx_root}/T0002/hq_cache/block.dat`` 地区板块与风格 / 指数分类
- ``{tdx_root}/T0002/hq_cache/block_fg.dat`` 风格板块（可选）
- ``{tdx_root}/T0002/hq_cache/block_zs.dat`` 指数板块（可选）

文件结构（通达信客户端缓存，二进制）：

- 文件头 384 字节，无有效信息，直接跳过；
- 其后为变长记录：板块名 9 字节 GBK、分类码 2 字节 uint16、成分数 2 字节
  uint16、成分 ``count × 7`` 字节（1 字节市场码 + 6 字节 ASCII 代码）；
- 单条记录上限 ``13 + 400 × 7 = 2813`` 字节；板块名为空即视为文件结束。

板块类型判定（不硬猜分类码含义，分类码原样保留在 ``raw_type``）：

1. 文件名给默认类型：``block_gn.dat`` → ``concept``、``block_fg.dat`` →
   ``style``、``block_zs.dat`` → ``index``、``block.dat`` → ``style``；
2. ``block.dat`` 中板块名命中省级行政区名单（含港澳台）判为 ``region``；
3. 文件名不在上述白名单 → ``unknown``，并在 ``issues`` 里记一条。

输出为长表「板块类型 × 板块名 × 成分代码」，列见 ``OUTPUT_COLUMNS``，与
``tools/fetch_sector_members.py``（新浪 / 东财）共用
``src/data/sector_schema.py`` 的统一 11 列，三路可直接纵向拼接。本地文件不含
有效期，``in_date`` 取 ``snapshot_date``、``out_date`` 恒为空，由下游按 PIT
表口径使用。``raw_type`` / ``block_file`` 是通达信专有列，另两路写空。

本模块只解析、只写调用方显式指定的 ``--out`` 路径，不写 ``data/``。

``--remote`` 模式依赖可选组 ``poetry install --with tdx``（``pytdx==1.72``），
从行情服务器按板块文件编号拉取板块信息；沙箱内未安装 ``pytdx`` 且无外网，
该模式只保留接口与失败分类（不可用 / 不可达 / 返回空），未做联网实测。
"""

from __future__ import annotations

import argparse
import struct
import sys
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any, Iterable

import polars as pl
from loguru import logger

from src.data.local_store.paths import store_root
from src.data.sector_schema import (
    SECTOR_MEMBER_COLUMNS,
    SECTOR_MEMBER_SCHEMA,
    sector_id,
)

#: 通达信板块文件头长度
HEADER_SIZE = 384
#: 板块名长度（GBK 字节）
NAME_SIZE = 9
#: 记录头长度：板块名 9 + 分类码 2 + 成分数 2
RECORD_HEAD_SIZE = NAME_SIZE + 2 + 2
#: 单个成分长度：市场码 1 + 代码 6
MEMBER_SIZE = 7
#: 单板块成分数上限（通达信客户端约定）
MAX_MEMBERS = 400
#: 通达信市场码 → 交易所后缀（与 ``src/data/industry.py`` 同口径）
MARKETS = {0: 'SZ', 1: 'SH', 2: 'BJ'}

#: 板块类型取值
SECTOR_TYPES = ('concept', 'region', 'style', 'index')
UNKNOWN_TYPE = 'unknown'

#: 板块文件名 → 默认板块类型（``block.dat`` 里地区靠名称再细分）
BLOCK_FILE_TYPES = {
    'block_gn.dat': 'concept',
    'block_fg.dat': 'style',
    'block_zs.dat': 'index',
    'block.dat': 'style',
}

#: 省级行政区（通达信地区板块名），用于把 ``block.dat`` 里的地区板块挑出来
REGION_NAMES = (
    '北京', '天津', '上海', '重庆', '河北', '山西', '内蒙古', '辽宁', '吉林',
    '黑龙江', '江苏', '浙江', '安徽', '福建', '江西', '山东', '河南', '湖北',
    '湖南', '广东', '广西', '海南', '四川', '贵州', '云南', '西藏', '陕西',
    '甘肃', '青海', '宁夏', '新疆', '香港', '澳门', '台湾',
)

#: 输出列（长表，与新浪 / 东财两路共用的统一 schema，见 ``src/data/sector_schema.py``）
OUTPUT_COLUMNS: tuple[str, ...] = SECTOR_MEMBER_COLUMNS

#: 数据源标记（下游据此区分通达信板块与其它来源）
SOURCE = 'tdx'

#: 远程模式：板块文件名 → 行情服务器板块编号（pytdx ``get_block_info``）
REMOTE_BLOCKFILES = {
    'block.dat': 0,
    'block_gn.dat': 1,
    'block_fg.dat': 2,
    'block_zs.dat': 3,
}

#: 远程模式默认行情服务器（仅 ``--remote`` 使用）
REMOTE_SERVERS: tuple[tuple[str, int], ...] = (
    ('119.147.212.81', 7709),
    ('124.71.187.122', 7709),
)

#: 退出码
EXIT_OK = 0
EXIT_ARGS = 2
EXIT_NO_FILE = 3
EXIT_REMOTE_UNAVAILABLE = 4
EXIT_REMOTE_UNREACHABLE = 5
EXIT_REMOTE_EMPTY = 6


class BlockFileNotFound(FileNotFoundError):
    """``--from-dir`` 指向的通达信目录不存在或不含 ``T0002/hq_cache``。"""


class TdxRemoteUnavailable(RuntimeError):
    """未安装可选依赖 ``pytdx``，远程模式无法启动。"""


class TdxRemoteUnreachable(RuntimeError):
    """所有行情服务器均连不上（服务器不可达 / 链路被拦）。"""


class TdxRemoteEmpty(RuntimeError):
    """服务器可达但返回空板块（源端确实没有，不是链路问题）。"""


@dataclass(frozen=True)
class ParseIssue:
    """解析异常记录（不抛错，随结果一起返回）。"""

    block_file: str
    offset: int
    reason: str


@dataclass
class ParseResult:
    """解析结果：长表 + 异常记录。"""

    frame: pl.DataFrame
    issues: list[ParseIssue] = field(default_factory=list)


def resolve_hq_cache_dir(tdx_dir: str | Path) -> Path:
    """把用户给的通达信安装目录 / ``hq_cache`` 目录统一成 ``hq_cache`` 路径。"""
    path = Path(str(tdx_dir))
    if path.name == 'hq_cache':
        return path
    cache = path / 'T0002' / 'hq_cache'
    return cache if cache.is_dir() else path


def block_file_type(path: Path | str) -> str:
    """按文件名判定默认板块类型；未知文件名返回 ``unknown``。"""
    return BLOCK_FILE_TYPES.get(Path(str(path)).name, UNKNOWN_TYPE)


def _decode_name(raw: bytes) -> str:
    """GBK 解码板块名；非法字节用替换符占位，不中断解析。"""
    return raw.split(b'\x00', 1)[0].decode('gbk', errors='replace').strip()


def _classify(name: str, default_type: str) -> str:
    """板块名 + 文件默认类型 → 板块类型。"""
    if name in REGION_NAMES:
        return 'region'
    return default_type


def _member_row(market_code: int, code_raw: bytes) -> tuple[str, str] | None:
    """解析单个成分；代码非法返回 ``None``。"""
    code = code_raw.decode('ascii', errors='replace')
    if len(code) != 6 or not code.isdigit():
        return None
    market = MARKETS.get(market_code)
    return (f'{code}.{market}' if market else code), market or UNKNOWN_TYPE


def parse_block_bytes(
    data: bytes,
    block_file: str,
    default_type: str,
    snapshot_date: date,
) -> ParseResult:
    """解析单个板块文件字节流，返回长表与异常记录。

    ``block_file`` 只用于记录来源文件名；``default_type`` 是文件名推出的默
    认板块类型。
    """
    rows: list[dict[str, Any]] = []
    issues: list[ParseIssue] = []
    total = len(data)
    if total == 0:
        return ParseResult(_empty_frame(), [ParseIssue(block_file, 0, 'empty_file')])
    if total < HEADER_SIZE:
        issues.append(ParseIssue(block_file, 0, f'truncated_header:{total}'))

    pos = HEADER_SIZE
    while pos < total:
        if pos + RECORD_HEAD_SIZE > total:
            issues.append(ParseIssue(block_file, pos, 'truncated_record_head'))
            break
        name = _decode_name(data[pos:pos + NAME_SIZE])
        raw_type = struct.unpack_from('<H', data, pos + NAME_SIZE)[0]
        count = struct.unpack_from('<H', data, pos + NAME_SIZE + 2)[0]
        members_start = pos + RECORD_HEAD_SIZE
        if not name:
            # 尾部填充区（全 0）或空板块名：视为文件结束
            break
        if count > MAX_MEMBERS:
            issues.append(ParseIssue(block_file, pos, f'invalid_member_count:{count}'))
            break
        members_end = members_start + count * MEMBER_SIZE
        if members_end > total:
            issues.append(ParseIssue(
                block_file, pos, f'truncated_members:{name}:{count}'))
            break

        sector_type = _classify(name, default_type)
        sector_key = sector_id(sector_type, name)
        for index in range(count):
            offset = members_start + index * MEMBER_SIZE
            member = _member_row(data[offset], data[offset + 1:offset + MEMBER_SIZE])
            if member is None:
                issues.append(ParseIssue(
                    block_file, offset, f'invalid_member_code:{name}'))
                continue
            ts_code, market = member
            rows.append({
                'sector_type': sector_type,
                'sector_id': sector_key,
                'sector_name': name,
                'ts_code': ts_code,
                'market': market,
                'raw_type': raw_type,
                'block_file': block_file,
                'in_date': snapshot_date,
                'out_date': None,
                'snapshot_date': snapshot_date,
                'source': SOURCE,
            })
        pos = members_end

    frame = pl.DataFrame(rows, schema=_schema()) if rows else _empty_frame()
    return ParseResult(frame, issues)


def _schema() -> dict[str, Any]:
    return dict(SECTOR_MEMBER_SCHEMA)


def _empty_frame() -> pl.DataFrame:
    """空结果也返回带 schema 的表，避免下游区分 None 与空表。"""
    return pl.DataFrame(schema=_schema())


def parse_block_file(
    path: str | Path,
    default_type: str | None = None,
    snapshot_date: date | None = None,
) -> ParseResult:
    """解析单个板块文件。"""
    file_path = Path(str(path))
    result = parse_block_bytes(
        file_path.read_bytes(),
        file_path.name,
        default_type or block_file_type(file_path),
        snapshot_date or date.today(),
    )
    if result.issues:
        logger.warning(f'[tdx_blocks] {file_path.name} 解析异常 {len(result.issues)} 条')
    return result


def parse_block_dir(
    tdx_dir: str | Path,
    snapshot_date: date | None = None,
) -> ParseResult:
    """解析通达信目录下全部已知板块文件；目录无效抛 ``BlockFileNotFound``。"""
    cache_dir = resolve_hq_cache_dir(tdx_dir)
    if not cache_dir.is_dir():
        raise BlockFileNotFound(
            f'通达信板块目录不存在: {cache_dir}（需含 T0002/hq_cache）')

    day = snapshot_date or date.today()
    frames: list[pl.DataFrame] = []
    issues: list[ParseIssue] = []
    found = False
    for file_name in BLOCK_FILE_TYPES:
        path = cache_dir / file_name
        if not path.is_file():
            continue
        found = True
        result = parse_block_file(path, block_type_defaults(file_name), day)
        frames.append(result.frame)
        issues.extend(result.issues)

    if not found:
        raise BlockFileNotFound(
            f'{cache_dir} 下没有 block.dat / block_gn.dat 等板块文件')

    frame = pl.concat(frames, how='vertical_relaxed') if frames else _empty_frame()
    frame = frame.select(OUTPUT_COLUMNS)
    return ParseResult(frame, issues)


def block_type_defaults(file_name: str) -> str:
    """文件名 → 默认板块类型（``--remote`` 与本地解析共用）。"""
    return BLOCK_FILE_TYPES.get(file_name, UNKNOWN_TYPE)


def summarize(frame: pl.DataFrame) -> dict[str, int]:
    """按板块类型统计成分行数（CLI 只回标量）。"""
    if frame.height == 0:
        return {}
    grouped = frame.group_by('sector_type').agg(pl.len().alias('rows'))
    return {row['sector_type']: int(row['rows']) for row in grouped.iter_rows(named=True)}


def _import_pytdx() -> Any:
    """延迟导入可选依赖 ``pytdx``；缺失时抛 ``TdxRemoteUnavailable``。"""
    try:
        from pytdx.hq import TdxHq_API  # noqa: PLC0415
    except ImportError as exc:  # 可选依赖未安装
        raise TdxRemoteUnavailable(
            'pytdx 未安装（可选组 tdx），--remote 不可用；'
            '请用 --from-dir 解析本地 T0002/hq_cache 下的板块文件，'
            '或执行 poetry install --with tdx') from exc
    return TdxHq_API


def fetch_remote_blocks(
    snapshot_date: date | None = None,
    servers: Iterable[tuple[str, int]] | None = None,
) -> ParseResult:
    """从行情服务器拉板块信息（仅取数，不落库）。

    失败分类：
    - ``TdxRemoteUnavailable``：未安装 ``pytdx``；
    - ``TdxRemoteUnreachable``：所有服务器连不上（不可达 / 链路被拦）；
    - ``TdxRemoteEmpty``：服务器有响应但四个板块文件都返回 0 条。
    """
    api_cls = _import_pytdx()
    day = snapshot_date or date.today()
    rows: list[dict[str, Any]] = []
    issues: list[ParseIssue] = []
    connected = False

    for host, port in servers or REMOTE_SERVERS:
        api = api_cls()
        try:
            if not api.connect(host, port, time_out=3):
                continue
        # 兜底理由：网络层异常一律归为不可达，不编造任何抓取结果
        except Exception as exc:  # noqa: BLE001
            logger.warning(f'[tdx_blocks] {host}:{port} 连接失败: {exc}')
            continue
        connected = True
        try:
            for file_name, block_id in REMOTE_BLOCKFILES.items():
                items = api.get_block_info(blockfile=block_id, start=0, size=1000) or []
                default_type = block_type_defaults(file_name)
                for item in items:
                    code = str(item.get('code', ''))
                    member = _remote_member(code)
                    if member is None:
                        issues.append(ParseIssue(file_name, 0, f'invalid_member_code:{code}'))
                        continue
                    ts_code, market = member
                    name = str(item.get('blockname', '')).strip()
                    if not name:
                        continue
                    sector_type = _classify(name, default_type)
                    rows.append({
                        'sector_type': sector_type,
                        'sector_id': f'{sector_type}:{name}',
                        'sector_name': name,
                        'ts_code': ts_code,
                        'market': market,
                        'raw_type': block_id,
                        'block_file': file_name,
                        'in_date': day,
                        'out_date': None,
                        'snapshot_date': day,
                        'source': SOURCE,
                    })
        finally:
            try:
                api.disconnect()
            except Exception as exc:  # noqa: BLE001 - 断开失败不影响已取结果
                logger.debug(f'[tdx_blocks] {host}:{port} 断开异常: {exc}')
        if rows:
            break

    if not connected:
        raise TdxRemoteUnreachable(
            f'所有行情服务器均不可达（{list(servers or REMOTE_SERVERS)}），'
            '无法区分是服务器下线还是链路被拦，未产生任何抓取结果')
    if not rows:
        raise TdxRemoteEmpty('服务器可达但四个板块文件均返回 0 条，判定源端返回空')
    return ParseResult(pl.DataFrame(rows, schema=_schema()).select(OUTPUT_COLUMNS), issues)


def _remote_member(code: str) -> tuple[str, str] | None:
    """远程板块成员代码归一：``'1600000'`` 形式带市场前缀，否则按 6 位代码。"""
    if len(code) == 7 and code[0] in ('0', '1', '2'):
        market = MARKETS.get(int(code[0]))
        if market:
            return f'{code[1:]}.{market}', market
    if len(code) == 6 and code.isdigit():
        return code, UNKNOWN_TYPE
    return None


def write_output(frame: pl.DataFrame, out: str | Path, *,
                 allow_store_write: bool = False) -> Path:
    """把长表写到调用方指定路径。

    仓库 ``data/`` 一律拒绝；若目标位于列存根（``store_root()``）下，默认
    也拒绝，必须显式 ``allow_store_write=True``（CLI 为 ``--allow-store-write``）。
    """
    path = Path(str(out))
    resolved = path.resolve()
    data_root = (Path(__file__).resolve().parents[3] / 'data').resolve()
    store_path = store_root().resolve()
    if store_path == resolved or store_path in resolved.parents:
        if not allow_store_write:
            raise ValueError(
                f'禁止写入 data/ 列存目录：{resolved}'
                '（确认要写入列存请显式加 --allow-store-write）')
    elif data_root in resolved.parents:
        raise ValueError(f'禁止写入 data/: {resolved}')
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.suffix == '.parquet':
        frame.write_parquet(path)
    else:
        frame.write_csv(path)
    return path


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description='通达信本地板块文件解析（概念 / 地区 / 风格 / 指数）')
    parser.add_argument('--from-dir', default=None,
                        help='通达信安装目录或 T0002/hq_cache 目录')
    parser.add_argument('--remote', action='store_true',
                        help='从行情服务器拉板块信息（需 pytdx，仅取数不落库）')
    parser.add_argument('--out', default=None,
                        help='可选输出路径（.parquet/.csv）；仓库 data/ 默认拒绝，'
                             '列存根下需配 --allow-store-write')
    parser.add_argument('--allow-store-write', action='store_true',
                        help='允许 --out 写入列存根目录（默认拒绝并提示）')
    parser.add_argument('--snapshot-date', default=None, help='快照日期 YYYY-MM-DD')
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        day = date.fromisoformat(args.snapshot_date) if args.snapshot_date else date.today()
    except ValueError:
        print(f'错误：--snapshot-date 需为 YYYY-MM-DD，收到 {args.snapshot_date}',
              file=sys.stderr)
        return EXIT_ARGS

    if args.remote and args.from_dir:
        print('错误：--remote 与 --from-dir 只能二选一', file=sys.stderr)
        return EXIT_ARGS
    if not args.remote and not args.from_dir:
        print('错误：需指定 --from-dir（本地通达信目录）或 --remote', file=sys.stderr)
        return EXIT_ARGS

    try:
        if args.remote:
            result = fetch_remote_blocks(day)
        else:
            result = parse_block_dir(args.from_dir, day)
    except BlockFileNotFound as exc:
        print(f'错误：{exc}', file=sys.stderr)
        return EXIT_NO_FILE
    except TdxRemoteUnavailable as exc:
        print(f'错误：{exc}', file=sys.stderr)
        return EXIT_REMOTE_UNAVAILABLE
    except TdxRemoteUnreachable as exc:
        print(f'错误：{exc}', file=sys.stderr)
        return EXIT_REMOTE_UNREACHABLE
    except TdxRemoteEmpty as exc:
        print(f'错误：{exc}', file=sys.stderr)
        return EXIT_REMOTE_EMPTY

    counts = summarize(result.frame)
    print(f'行数={result.frame.height} 板块={result.frame["sector_id"].n_unique() if result.frame.height else 0}'
          f' 类型={counts} 异常={len(result.issues)} 来源={SOURCE}')
    if args.out:
        try:
            print(f'已写出 {write_output(result.frame, args.out, allow_store_write=args.allow_store_write)}')
        except ValueError as exc:
            print(f'错误：{exc}', file=sys.stderr)
            return EXIT_ARGS
    return EXIT_OK


if __name__ == '__main__':
    raise SystemExit(main())
