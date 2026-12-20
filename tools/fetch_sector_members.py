#!/usr/bin/env python3
"""概念板块成分与地域板块成分采集（快照表，不含历史）。

口径来源：探源报告《概念与地域数据探源_2026-12-19.md》。四个通道实测结论是
「只有当前成分、接口无日期参数、返回无快照字段」，因此本工具产出的是
**单时点快照表**，``in_date`` / ``out_date`` 只能从首次运行日起前向累积，
历史区间永久缺失，历史回测不得引用本表。

数据源：

- 概念清单 / 成分：新浪 ``q/view/newFLJK.php?param=class`` +
  ``Market_Center.getHQNodeData`` 分页（``num<=100``），主通道。
- 地域清单 / 成分：新浪同域 ``param=area``，键为 ``diyu_<行政区划码>``，
  31 个省级板块。
- 备用通道：东财 datacenter ``RPT_F10_CORETHEME_BOARDTYPE``
  （``--source eastmoney``，**仅概念**；该接口没有地域板块）。

产物（相对 ``--store``；默认取 ``default_store_root()`` 的绝对路径，
与 cwd 无关）::

    meta/concept_members.parquet
    meta/region_members.parquet
        两张表同列同型（统一 schema 见 ``src/data/sector_schema.py``）：
        sector_type, sector_id, sector_name, ts_code, market, raw_type,
        block_file, in_date, out_date, snapshot_date, source
        其中 sector_type 取 concept / region；sector_id = "<sector_type>:<板块名>"；
        raw_type / block_file 是通达信本地板块文件专有列，本工具写空值，
        以保证与 ``src/data/sources/tdx_blocks.py`` 的输出可直接纵向拼接。

采集纪律：单连接串行、每次请求前按 ``QUANT_SOURCE_MIN_INTERVAL``（默认 0.05s）
节流、同一 URL 只请求一次且失败不重试（禁止加压），下一轮或换源处理。

退出码：

====  ==========================================================
0     成功
2     参数错误（argparse / 通道不支持，如 ``--source eastmoney`` 拉地域）
3     源端无数据（清单为空或全部成分页为空）
4     链路被拦（连接失败 / HTTP 错误 / 响应不是预期 JSON / 缺字段）
5     概念成分覆盖率低于 ``--min-coverage``，本次不落盘
====  ==========================================================

用法::

    python tools/fetch_sector_members.py --dry-run
    python tools/fetch_sector_members.py --apply
    python tools/fetch_sector_members.py --scope concept --apply --min-coverage 0.5
    python tools/fetch_sector_members.py --scope region --apply
    python tools/fetch_sector_members.py --source eastmoney --scope concept --apply

``--min-coverage`` 是「成分代码 ∩ 本地在市名录」的覆盖率闸门，用来挡住半截
抓取；两类的真实上限不同，不能用同一个数：概念是多标签分类，新浪概念清单
（2026-12-20 实测 172 个板块、10,226 行、213 次请求全部成功）对在市名录的
覆盖率只有 0.54，用默认 0.95 会让每次全量刷新都退出码 5；地域是一股一省，
覆盖率接近 1。故概念全量请显式给 ``--min-coverage 0.5``（不要为此改默认值，
默认值对地域仍有效）。东财备用通道 2026-12-20 实测 958 个板块混有「2026 一季报
预增」等财报事件板块且含非 A 股代码（``A19082``），语义不等价于概念板块，
仅作应急，不并入新浪口径。

``--dry-run`` 会打印将要写入的表名、行数、覆盖率与目标绝对路径后退出 0，
**不写盘**；不带 ``--apply`` 时行为与之相同，便于无副作用试跑。
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from datetime import date
from pathlib import Path
from typing import Any, Protocol
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import polars as pl  # noqa: E402

from src.data.atomic_write import write_parquet_atomic  # noqa: E402
from src.data.local_store.paths import default_store_root  # noqa: E402
from src.data.sector_schema import (  # noqa: E402
    SECTOR_KEYS,
    SECTOR_MEMBER_COLUMNS,
    SECTOR_MEMBER_SCHEMA,
    market_of,
    sector_id,
)
from src.utils.code_converter import to_ts_code  # noqa: E402
from src.utils.env_settings import source_min_interval  # noqa: E402
from tools.build_area_map import classify_area  # noqa: E402

EXIT_OK = 0
EXIT_USAGE = 2
EXIT_NO_DATA = 3
EXIT_BLOCKED = 4
EXIT_COVERAGE = 5

#: 新浪板块清单（``param=class`` 概念 / ``param=area`` 地域）
SINA_LIST_URL = 'https://vip.stock.finance.sina.com.cn/q/view/newFLJK.php?param={param}'
#: 新浪板块成分分页（``num<=100``）
SINA_NODE_URL = (
    'https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/'
    'Market_Center.getHQNodeData?page={page}&num={num}&sort=symbol&asc=1&node={node}')
#: 东财 datacenter 个股×题材（备用通道，无地域、无时间字段）
EM_DATACENTER_URL = (
    'https://datacenter-web.eastmoney.com/api/data/v1/get?reportName='
    'RPT_F10_CORETHEME_BOARDTYPE&columns=SECURITY_CODE,SECURITY_NAME_ABBR,'
    'BOARD_NAME,BOARD_CODE&pageNumber={page}&pageSize={size}&source=WEB&client=WEB')

USER_AGENT = 'Mozilla/5.0 (compatible; quant-sector-snapshot/1.0)'
PAGE_SIZE = 100
EM_PAGE_SIZE = 500
#: 单板块翻页硬上限：161 个概念实测每家数 1–2 页，200 页足够且能挡住死循环
MAX_PAGES = 200
MAX_EM_PAGES = 1000

CONCEPT_REL = Path('meta') / 'concept_members.parquet'
REGION_REL = Path('meta') / 'region_members.parquet'
STOCK_BASIC_REL = Path('meta') / 'stock_basic.parquet'

CONCEPT_SCHEMA: dict[str, Any] = SECTOR_MEMBER_SCHEMA
REGION_SCHEMA: dict[str, Any] = SECTOR_MEMBER_SCHEMA

CONCEPT_KEYS = SECTOR_KEYS
REGION_KEYS = SECTOR_KEYS


class SourceBlocked(RuntimeError):
    """链路被拦 / 响应不是预期结构：退出码 4，不落盘、不重试。"""


class TextClient(Protocol):
    """取数客户端契约：单连接串行返回文本。"""

    def get_text(self, url: str) -> str:
        """返回 URL 的文本响应体。"""


# ------------------------------------------------------------------ HTTP
#: 响应头无 charset 时的缺省编码：新浪板块接口实际返回 GBK/gb2312，gb18030 是其超集
FALLBACK_CHARSET = 'gb18030'


def _charset_from_header(content_type: str | None) -> str | None:
    """从 ``Content-Type`` 里取 charset（大小写不敏感），无则返回 None。"""
    if not content_type:
        return None
    match = re.search(r'charset\s*=\s*["\']?([\w.:-]+)', content_type, re.IGNORECASE)
    return match.group(1) if match else None


def decode_response(payload: bytes, charset: str | None = None) -> str:
    """按响应头 charset 解码，缺省 ``gb18030``；失败即抛错，不用 ignore/replace 掩盖。

    2026-12-20 事故：新浪板块接口返回 GBK，旧实现固定 UTF-8 + ``errors='replace'``，
    得到 ``ɽ��ʡ`` 一类乱码，31 个省级板块塌缩成 16 个不同值、``area_map`` 映射率
    归零。此处先按头解码、再退 ``gb18030``；两者都失败说明响应体异常或编码变更，
    走退出码 4，而不是静默写脏值。
    """
    candidates = [charset] if charset else []
    if FALLBACK_CHARSET not in candidates:
        candidates.append(FALLBACK_CHARSET)
    tried: list[str] = []
    for encoding in candidates:
        if encoding is None:
            continue
        tried.append(encoding)
        try:
            return payload.decode(encoding)
        except (LookupError, UnicodeDecodeError):
            continue
    raise SourceBlocked(
        f'响应体解码失败（已尝试 {",".join(tried) or "无"}），拒绝用 ignore/replace 掩盖')


def _http_get_bytes(url: str, timeout: float) -> tuple[bytes, str | None]:
    """单次 GET，返回 ``(原始字节, Content-Type 原值)``；失败直接抛 ``SourceBlocked``。"""
    # noqa 说明：URL 全部是本模块内的 https 常量模板，不接受外部输入
    request = Request(url, headers={'User-Agent': USER_AGENT})  # noqa: S310
    try:
        with urlopen(request, timeout=timeout) as response:  # noqa: S310
            payload: bytes = response.read()
            content_type = response.headers.get('Content-Type')
    except HTTPError as exc:
        raise SourceBlocked(f'HTTP {exc.code} {exc.reason}: {url}') from exc
    except (URLError, TimeoutError, OSError) as exc:
        raise SourceBlocked(f'连接失败 {exc!r}: {url}') from exc
    return payload, content_type


class SerialHttpClient:
    """单连接串行客户端：相邻请求按 ``min_interval`` 节流，失败不重试。"""

    def __init__(self, *, min_interval: float = 0.0, timeout: float = 10.0,
                 opener: Callable[[str, float], tuple[bytes, str | None]] = _http_get_bytes,
                 sleep: Callable[[float], None] = time.sleep) -> None:
        self.min_interval = min_interval
        self.timeout = timeout
        self.opener = opener  # 返回 (字节, Content-Type 原值)，解码在 get_text 内统一做
        self.sleep = sleep
        self.requests = 0
        self._last = 0.0
        self._started = False

    @classmethod
    def from_env(cls, *, timeout: float = 10.0) -> SerialHttpClient:
        """按 ``QUANT_SOURCE_MIN_INTERVAL``（默认 0.05s）构造。"""
        return cls(min_interval=source_min_interval(), timeout=timeout)

    def get_text(self, url: str) -> str:
        """串行取一次文本；间隔不足时先 sleep 补足，再按 charset 解码。"""
        if self._started and self.min_interval > 0:
            wait = self.min_interval - (time.monotonic() - self._last)
            if wait > 0:
                self.sleep(wait)
        self.requests += 1
        try:
            payload, content_type = self.opener(url, self.timeout)
        finally:
            self._last = time.monotonic()
            self._started = True
        return decode_response(payload, _charset_from_header(content_type))


# -------------------------------------------------------------- 解析
def _extract_json_object(text: str) -> str:
    """从新浪 ``var X = {...};`` 脚本里截出 JSON 对象文本。"""
    start = text.find('{')
    end = text.rfind('}')
    if start < 0 or end <= start:
        raise SourceBlocked('新浪板块清单响应体里没有 JSON 对象（疑似拦截页或空响应）')
    return text[start:end + 1]


def _first_digit_token(tokens: Sequence[str]) -> str | None:
    for token in tokens:
        if token.isdigit():
            return token
    return None


def parse_board_list(text: str) -> list[tuple[str, str, int]]:
    """解析新浪板块清单为 ``[(key, 名称, 成分家数)]``。

    实测两种取值格式：``"gn_hwqc,华为汽车,97,..."``（键在首位）与
    ``"新疆维吾尔自治区,61,..."``（名称在首位、键由字典给出）；两种都接受，
    但名称与成分家数任一缺失即判 schema 变更（退出码 4），不静默写空。
    """
    body = _extract_json_object(text)
    try:
        payload = json.loads(body)
    except ValueError as exc:
        raise SourceBlocked('新浪板块清单不是合法 JSON') from exc
    if not isinstance(payload, dict):
        raise SourceBlocked('新浪板块清单顶层不是对象')
    rows: list[tuple[str, str, int]] = []
    for key, raw in payload.items():
        if not isinstance(key, str) or not isinstance(raw, str):
            raise SourceBlocked(f'新浪板块清单条目类型异常：{key!r}')
        tokens = [token.strip() for token in raw.split(',')]
        if tokens and tokens[0] == key:
            name = tokens[1] if len(tokens) > 1 else ''
            rest = tokens[2:]
        else:
            name = tokens[0] if tokens else ''
            rest = tokens[1:]
        count_token = _first_digit_token(rest)
        if not name or count_token is None:
            raise SourceBlocked(f'新浪板块清单条目缺名称或成分家数：{key}')
        rows.append((key, name, int(count_token)))
    return rows


def _member_items(text: str, node: str) -> list[dict[str, Any]]:
    """成分页 -> 条目列表；新浪空页返回字面量 ``null``。"""
    stripped = text.strip()
    if stripped in ('', 'null', '[]'):
        return []
    try:
        payload = json.loads(stripped)
    except ValueError as exc:
        raise SourceBlocked(f'成分页不是 JSON：node={node}') from exc
    if payload is None:
        return []
    if not isinstance(payload, list):
        raise SourceBlocked(f'成分页顶层不是数组：node={node}')
    items: list[dict[str, Any]] = []
    for entry in payload:
        if not isinstance(entry, dict):
            raise SourceBlocked(f'成分条目不是对象：node={node}')
        items.append(entry)
    return items


def _member_ts_code(item: Mapping[str, Any], node: str) -> str:
    raw = ''
    for field in ('symbol', 'code'):
        value = item.get(field)
        if isinstance(value, str) and value.strip():
            raw = value.strip()
            break
    if not raw:
        raise SourceBlocked(f'成分条目缺 symbol/code：node={node}')
    try:
        return to_ts_code(raw)
    except ValueError as exc:
        raise SourceBlocked(f'成分代码无法归一 {raw!r}：node={node}') from exc


def fetch_node_members(client: TextClient, node: str, *,
                       page_size: int = PAGE_SIZE,
                       max_pages: int = MAX_PAGES) -> list[str]:
    """分页拉取单个板块的全部成分 ``ts_code``（首页到不足一页即停）。"""
    codes: list[str] = []
    for page in range(1, max_pages + 1):
        url = SINA_NODE_URL.format(page=page, num=page_size, node=node)
        items = _member_items(client.get_text(url), node)
        if not items:
            break
        codes.extend(_member_ts_code(item, node) for item in items)
        if len(items) < page_size:
            break
    return codes


def parse_region_node(node: str) -> str:
    """``diyu_650000`` -> ``650000``；键名变化即判 schema 变更。"""
    prefix, _, code = node.partition('_')
    if prefix != 'diyu' or len(code) != 6 or not code.isdigit():
        raise SourceBlocked(f'地域板块键不是 diyu_<6位行政区划码>：{node!r}')
    return code


def parse_eastmoney_page(text: str) -> tuple[list[dict[str, Any]], int]:
    """解析东财 datacenter 一页 -> (行, 总页数)。"""
    try:
        payload = json.loads(text)
    except ValueError as exc:
        raise SourceBlocked('东财 datacenter 响应不是 JSON') from exc
    if not isinstance(payload, dict):
        raise SourceBlocked('东财 datacenter 响应顶层不是对象')
    result = payload.get('result')
    if result is None:
        return [], 0
    if not isinstance(result, dict):
        raise SourceBlocked('东财 datacenter 响应 result 不是对象')
    data = result.get('data')
    if data is None:
        return [], 0
    if not isinstance(data, list):
        raise SourceBlocked('东财 datacenter 响应 result.data 不是数组')
    try:
        pages = int(result.get('pages') or 0)
    except (TypeError, ValueError) as exc:
        raise SourceBlocked('东财 datacenter 响应 pages 不是整数') from exc
    rows: list[dict[str, Any]] = []
    for entry in data:
        if not isinstance(entry, dict):
            raise SourceBlocked('东财 datacenter 行不是对象')
        rows.append(entry)
    return rows, pages


def fetch_eastmoney_concepts(client: TextClient, *,
                             page_size: int = EM_PAGE_SIZE,
                             max_pages: int = MAX_EM_PAGES,
                             limit: int = 0) -> dict[str, tuple[str, list[str]]]:
    """东财备用通道：返回 ``{board_code: (board_name, [ts_code])}``。"""
    boards: dict[str, tuple[str, list[str]]] = {}
    for page in range(1, max_pages + 1):
        url = EM_DATACENTER_URL.format(page=page, size=page_size)
        rows, pages = parse_eastmoney_page(client.get_text(url))
        if not rows:
            break
        for row in rows:
            code = str(row.get('SECURITY_CODE') or '').strip()
            name = str(row.get('BOARD_NAME') or '').strip()
            board = str(row.get('BOARD_CODE') or '').strip()
            if not code or not name or not board:
                raise SourceBlocked(f'东财 datacenter 行缺 SECURITY_CODE/BOARD_NAME/BOARD_CODE：{row!r}')
            try:
                ts_code = to_ts_code(code)
            except ValueError as exc:
                raise SourceBlocked(f'东财 datacenter 证券代码无法归一：{code!r}') from exc
            _, members = boards.setdefault(board, (name, []))
            members.append(ts_code)
        if pages and page >= pages:
            break
        if len(rows) < page_size:
            break
    if limit > 0:
        boards = dict(list(boards.items())[:limit])
    return boards


# ------------------------------------------------------ 快照表构造
def concept_rows(boards: Sequence[tuple[str, str, int]],
                 codes_by_id: Mapping[str, Sequence[str]],
                 snapshot_date: date, source: str) -> list[dict[str, Any]]:
    """概念快照行：一个概念零成分时不出行（不占位、不填 0）。"""
    rows: list[dict[str, Any]] = []
    for concept_id, concept_name, _count in boards:
        for ts_code in codes_by_id.get(concept_id, ()):
            rows.append({
                'sector_type': 'concept',
                'sector_id': sector_id('concept', concept_name),
                'sector_name': concept_name,
                'ts_code': ts_code,
                'market': market_of(ts_code),
                'raw_type': None, 'block_file': None,
                'in_date': snapshot_date, 'out_date': None,
                'source': source, 'snapshot_date': snapshot_date,
            })
    return rows


def region_rows(boards: Sequence[tuple[str, str, str, int]],
                codes_by_code: Mapping[str, Sequence[str]],
                snapshot_date: date, source: str) -> list[dict[str, Any]]:
    """地域快照行：``boards`` 为 ``[(province_code, province, node, 家数)]``。"""
    rows: list[dict[str, Any]] = []
    for province_code, province, _node, _count in boards:
        for ts_code in codes_by_code.get(province_code, ()):
            rows.append({
                'sector_type': 'region',
                'sector_id': sector_id('region', province),
                'sector_name': province,
                'ts_code': ts_code,
                'market': market_of(ts_code),
                'raw_type': None, 'block_file': None,
                'in_date': snapshot_date, 'out_date': None,
                'source': source, 'snapshot_date': snapshot_date,
            })
    return rows


def merge_history(existing: pl.DataFrame | None,
                  new_rows: Sequence[dict[str, Any]],
                  keys: tuple[str, str],
                  snapshot_date: date) -> list[dict[str, Any]]:
    """与本地已有表做 diff：新增记 ``in_date``、消失记 ``out_date``。

    源端无 ``updated_since``，只能全量重拉后本地 diff；已退出行原样保留，
    不删除历史。无本地表时全部视为首次观测。
    """
    if existing is None or existing.height == 0:
        return [dict(row) for row in new_rows]
    new_keys = {tuple(row[column] for column in keys) for row in new_rows}
    in_dates: dict[tuple[Any, ...], Any] = {}
    kept: list[dict[str, Any]] = []
    for record in existing.iter_rows(named=True):
        item = dict(record)
        row_key = tuple(item[column] for column in keys)
        if item.get('out_date') is not None:
            kept.append(item)
            continue
        if row_key in new_keys:
            in_dates[row_key] = item.get('in_date')
            continue
        item['out_date'] = snapshot_date
        item['snapshot_date'] = snapshot_date
        kept.append(item)
    for row in new_rows:
        item = dict(row)
        item['in_date'] = in_dates.get(tuple(item[column] for column in keys), snapshot_date)
        item['out_date'] = None
        kept.append(item)
    return kept


def to_frame(rows: Sequence[dict[str, Any]], schema: dict[str, Any]) -> pl.DataFrame:
    if not rows:
        return pl.DataFrame(schema=schema)
    return pl.DataFrame([dict(row) for row in rows], schema=schema)


def coverage_ratio(members: pl.DataFrame,
                   stock_basic: pl.DataFrame | None) -> float | None:
    """成分 ``ts_code`` 与本地在市名录的交集占比；名录缺失返回 None（未测量）。"""
    if stock_basic is None or stock_basic.height == 0 or 'ts_code' not in stock_basic.columns:
        return None
    universe = set(stock_basic['ts_code'].cast(pl.String).to_list())
    if not universe:
        return None
    if members.height == 0:
        return 0.0
    covered = set(members['ts_code'].cast(pl.String).to_list()) & universe
    return len(covered) / len(universe)


def _load_optional(path: Path, columns: Sequence[str] | None = None) -> pl.DataFrame | None:
    if not path.exists():
        return None
    return pl.read_parquet(path, columns=list(columns) if columns else None)


def _upgrade_legacy(frame: pl.DataFrame | None, sector_type: str,
                    id_col: str, name_col: str) -> pl.DataFrame | None:
    """旧版列结构（``concept_id`` / ``province_code``）升级为统一 11 列。

    首版工具落盘用的是源端专有列名，统一 schema 后需就地映射，保留既有
    ``in_date`` / ``out_date``，不丢历史。
    """
    if frame is None or 'sector_id' in frame.columns:
        return frame
    return frame.select([
        pl.lit(sector_type).alias('sector_type'),
        pl.format('{}:{}', pl.lit(sector_type), pl.col(name_col)).alias('sector_id'),
        pl.col(name_col).alias('sector_name'),
        pl.col('ts_code'),
        pl.col('ts_code').str.split('.').list.last().alias('market'),
        pl.lit(None, dtype=pl.Int32).alias('raw_type'),
        pl.lit(None, dtype=pl.String).alias('block_file'),
        pl.col('in_date'), pl.col('out_date'), pl.col('snapshot_date'),
        pl.col('source'),
    ])


# --------------------------------------------------------------- CLI
def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description='概念/地域板块成分快照采集（不含历史；东财 datacenter 为概念备用通道）')
    parser.add_argument('--store', default=str(default_store_root()),
                        help='列存根目录（默认 default_store_root() 绝对路径，与 cwd 无关；显式传参优先）')
    parser.add_argument('--scope', choices=('all', 'concept', 'region'), default='all',
                        help='采集范围（默认 all；地域建议周更）')
    parser.add_argument('--source', choices=('sina', 'eastmoney'), default='sina',
                        help='通道（默认 sina；eastmoney 仅支持概念）')
    parser.add_argument('--snapshot-date', default=None,
                        help='快照日 YYYY-MM-DD（默认今天）')
    parser.add_argument('--limit', type=int, default=0,
                        help='只采前 N 个板块（人工小批试跑，0=全量）')
    parser.add_argument('--page-size', type=int, default=PAGE_SIZE,
                        help=f'新浪分页大小（<=100，默认 {PAGE_SIZE}）')
    parser.add_argument('--min-coverage', type=float, default=0.95,
                        help='概念成分对本地在市名录的最低覆盖率（默认 0.95）')
    parser.add_argument('--min-interval', type=float, default=None,
                        help='相邻请求最小间隔秒；缺省读 QUANT_SOURCE_MIN_INTERVAL')
    parser.add_argument('--timeout', type=float, default=10.0, help='单次请求超时秒')
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--apply', action='store_true',
                      help='实际落盘（缺省只打印计划，不写盘）')
    mode.add_argument('--dry-run', action='store_true',
                      help='打印将写入的表、行数、覆盖率与目标绝对路径，不写盘')
    parser.add_argument('--json', action='store_true', help='以 JSON 输出摘要')
    parser.add_argument('--rebuild', action='store_true',
                        help='忽略本地已有表、按本次快照整表重建（修复历史脏值/编码事故用；'
                             '缺省与旧表做 diff 保留历史进出日期）')
    return parser


def _parse_snapshot(raw: str | None) -> date:
    return date.today() if not raw else date.fromisoformat(raw)


def _collect_sina_concepts(client: TextClient, page_size: int,
                           limit: int) -> tuple[list[tuple[str, str, int]],
                                               dict[str, list[str]]]:
    boards = parse_board_list(client.get_text(SINA_LIST_URL.format(param='class')))
    if limit > 0:
        boards = boards[:limit]
    codes = {board[0]: fetch_node_members(client, board[0], page_size=page_size)
             for board in boards}
    return boards, codes


def _collect_sina_regions(client: TextClient, page_size: int,
                          limit: int) -> tuple[list[tuple[str, str, str, int]],
                                              dict[str, list[str]]]:
    listed = parse_board_list(client.get_text(SINA_LIST_URL.format(param='area')))
    boards = [(parse_region_node(node), name, node, count) for node, name, count in listed]
    if limit > 0:
        boards = boards[:limit]
    codes = {code: fetch_node_members(client, node, page_size=page_size)
             for code, _name, node, _count in boards}
    return boards, codes


def _concept_snapshot(client: TextClient, args: argparse.Namespace,
                      snapshot: date, store: Path) -> tuple[pl.DataFrame | None, int, int]:
    """概念快照 -> (表, 板块数, 退出码)；源端无数据返回退出码 3。"""
    if args.source == 'eastmoney':
        groups = fetch_eastmoney_concepts(client, limit=args.limit)
        boards = [(code, name, len(members))
                  for code, (name, members) in groups.items()]
        codes = {code: members for code, (_n, members) in groups.items()}
        source_tag = 'em_datacenter'
    else:
        boards, codes = _collect_sina_concepts(client, args.page_size, args.limit)
        source_tag = 'sina_board'
    if not boards:
        print('[blocked] 概念清单为空：源端无数据')
        return None, 0, EXIT_NO_DATA
    rows = concept_rows(boards, codes, snapshot, source_tag)
    if not rows:
        print('[blocked] 概念成分全为空：源端无数据')
        return None, 0, EXIT_NO_DATA
    existing = None if args.rebuild else _upgrade_legacy(
        _load_optional(store / CONCEPT_REL), 'concept', 'concept_id', 'concept_name')
    frame = to_frame(merge_history(existing, rows, CONCEPT_KEYS, snapshot), CONCEPT_SCHEMA)
    return frame, len(boards), EXIT_OK


def _validate_region_names(boards: Sequence[tuple[str, str, str, int]]) -> list[str]:
    """地域板块名必须能被省份归一化命中，否则判编码错误 / 口径变更。"""
    return sorted({name for _code, name, _node, _count in boards
                   if classify_area(name)[0] != 'mapped'})


def _region_snapshot(client: TextClient, args: argparse.Namespace,
                     snapshot: date, store: Path) -> tuple[pl.DataFrame | None, int, int]:
    """地域快照 -> (表, 板块数, 退出码)；源端无数据返回退出码 3。"""
    boards, codes = _collect_sina_regions(client, args.page_size, args.limit)
    if not boards:
        print('[blocked] 地域板块清单为空：源端无数据')
        return None, 0, EXIT_NO_DATA
    unknown = _validate_region_names(boards)
    if unknown:
        joined = '、'.join(unknown[:5])
        print('[blocked] 地域板块名未命中省份归一化（疑似编码错误或源端口径变更），'
              f'本次不落盘：{joined}（共 {len(unknown)} 个）')
        return None, 0, EXIT_BLOCKED
    rows = region_rows(boards, codes, snapshot, 'sina_area')
    if not rows:
        print('[blocked] 地域成分全为空：源端无数据')
        return None, 0, EXIT_NO_DATA
    existing = None if args.rebuild else _upgrade_legacy(
        _load_optional(store / REGION_REL), 'region', 'province_code', 'province')
    frame = to_frame(merge_history(existing, rows, REGION_KEYS, snapshot), REGION_SCHEMA)
    return frame, len(boards), EXIT_OK


def _coverage_gate(frame: pl.DataFrame, store: Path,
                   min_coverage: float) -> tuple[float | None, int]:
    """概念覆盖率闸门 -> (覆盖率, 退出码)；名录缺失视为未测量而非通过。"""
    ratio = coverage_ratio(frame, _load_optional(store / STOCK_BASIC_REL))
    if ratio is None:
        print('[warn] 缺 meta/stock_basic.parquet，概念覆盖率未测量（不当成通过）')
        return None, EXIT_OK
    if ratio < min_coverage:
        print(f'[blocked] 概念覆盖率 {ratio:.4f} < {min_coverage}，保留上一版不替换')
        return ratio, EXIT_COVERAGE
    return ratio, EXIT_OK


def run(argv: Sequence[str] | None = None,
        client: TextClient | None = None) -> int:
    """执行一次快照采集，返回进程退出码。"""
    args = build_parser().parse_args(list(argv) if argv is not None else None)
    if args.source == 'eastmoney' and args.scope == 'region':
        print('[warn] 东财 datacenter 无地域板块，--scope region 只支持 --source sina')
        return EXIT_USAGE
    if args.page_size > PAGE_SIZE:
        print(f'[warn] 新浪分页上限 {PAGE_SIZE}，--page-size 已收敛')
        args.page_size = PAGE_SIZE

    snapshot = _parse_snapshot(args.snapshot_date)
    store = Path(args.store)
    http = client if client is not None else SerialHttpClient.from_env(timeout=args.timeout)
    summary: dict[str, Any] = {
        'snapshot_date': str(snapshot), 'source': args.source, 'scope': args.scope,
        'snapshot_only': True, 'applied': False, 'written': [],
        'coverage': None, 'concept_rows': 0, 'region_rows': 0,
    }
    writes: list[tuple[pl.DataFrame, Path]] = []

    try:
        if args.scope in ('all', 'concept'):
            frame, boards, code = _concept_snapshot(http, args, snapshot, store)
            if code != EXIT_OK or frame is None:
                return code
            summary['concept_boards'] = boards
            summary['concept_rows'] = frame.height
            writes.append((frame, store / CONCEPT_REL))
        if args.scope in ('all', 'region'):
            frame, boards, code = _region_snapshot(http, args, snapshot, store)
            if code != EXIT_OK or frame is None:
                return code
            summary['region_boards'] = boards
            summary['region_rows'] = frame.height
            writes.append((frame, store / REGION_REL))
    except SourceBlocked as exc:
        print(f'[blocked] 链路被拦或响应结构变化，本次不落盘：{exc}')
        return EXIT_BLOCKED

    concept_frame = writes[0][0] if args.scope in ('all', 'concept') else None
    if concept_frame is not None:
        ratio, code = _coverage_gate(concept_frame, store, args.min_coverage)
        summary['coverage'] = None if ratio is None else round(ratio, 4)
        if code != EXIT_OK:
            return code

    if args.apply:
        for frame, path in writes:
            write_parquet_atomic(frame, path)
            summary['written'].append(str(path))
        summary['applied'] = True
    else:
        planned = []
        for frame, path in writes:
            rel = path.relative_to(store).as_posix()
            cov = summary['coverage'] if rel == CONCEPT_REL.as_posix() else None
            cov_text = '未测量' if cov is None else f'{cov:.4f}'
            planned.append({'table': rel, 'rows': frame.height,
                            'coverage': cov, 'target': str(path.resolve())})
            print(f'[dry-run] 表={rel} 行数={frame.height} 覆盖率={cov_text} '
                  f'目标={path.resolve()}')
        summary['planned'] = planned
        print('[dry-run] 未写盘（加 --apply 落盘）')

    print(f"[summary] snapshot={snapshot} source={args.source} scope={args.scope} "
          f"concept_rows={summary['concept_rows']} region_rows={summary['region_rows']} "
          f"coverage={summary['coverage']} written={len(summary['written'])} "
          f"requests={getattr(http, 'requests', 'unknown')} snapshot_only=True")
    if args.json:
        print(json.dumps(summary, ensure_ascii=False))
    return EXIT_OK


def main() -> None:
    sys.exit(run())


if __name__ == '__main__':
    main()
