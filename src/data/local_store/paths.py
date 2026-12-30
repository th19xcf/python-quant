#!/usr/bin/env python3

r"""本地数据路径的唯一定义处。

历史上 ``store.py`` / ``share_capital.py`` / ``turnover.py`` /
``finance_service.py`` 各自用 ``parents[3] / 'data' / 'local_store'`` 或裸
字符串 ``Path('data/local_store')``，导致两个问题：

- 相对路径依赖进程 cwd，从其他目录启动 CLI 时会读错目录；
- 自定义 ``DATA__LOCAL_STORE_PATH`` 时，部分模块仍写回默认目录。

本模块收口三件事：项目根、默认/配置解析后的列存根、以及巡检报告等
artifacts 目录。**不导入** ``store.py`` 或任何业务模块，避免循环依赖，
因此可被任意层（含 ``src.data.local_store`` 包初始化阶段）安全引用。
"""

from __future__ import annotations

import json
import os
import re
from datetime import date, datetime
from pathlib import Path
from typing import Any, Sequence

import polars as pl

#: 列存根目录的环境变量覆盖键（与 ``DataSettings`` 的嵌套前缀一致）。
ENV_STORE_PATH = 'DATA__LOCAL_STORE_PATH'

#: 配置里的默认列存路径（相对项目根）。
DEFAULT_STORE_PATH = 'data/local_store'
#: 新鲜度巡检报告输出目录（相对项目根，已被 .gitignore 排除）。
DEFAULT_FRESHNESS_ARTIFACTS = 'artifacts/data_freshness'
#: 不可重建资产备份目录（相对项目根，已被 .gitignore 排除）。
DEFAULT_BACKUP_DIR = 'backups/critical_assets'
#: 回测运行记录根（结果资产，随 ``data/local_store`` 一并镜像备份且被 .gitignore 覆盖）。
#: 写侧 runner、读侧工作台与清单页都从这里取，不再各写一份字符串。
DEFAULT_BACKTEST_RUNS = 'data/local_store/backtest_runs'

#: 布局开关文件（相对列存根）：``{"quotes_layout": "flat_v1" | "switching" | "sharded_v1"}``。
LAYOUT_META_RELPATH = 'meta/layout.json'
#: 旧布局：``quotes/<kind>/<market>/<ts_code>.parquet`` 单文件。
QUOTES_LAYOUT_FLAT = 'flat_v1'
#: 新布局：``quotes/<kind>/<market>/<ts_code>/{history,current}.parquet`` 两段 + ``index.json``。
QUOTES_LAYOUT_SHARDED = 'sharded_v1'
#: 切换中（S3 两次目录改名之间）；按旧布局解析，改名窗口毫秒级。
QUOTES_LAYOUT_SWITCHING = 'switching'
#: 合法取值集合（缺字段按 ``flat_v1``，其余取值一律报错）。
QUOTES_LAYOUT_VALUES = (QUOTES_LAYOUT_FLAT, QUOTES_LAYOUT_SHARDED, QUOTES_LAYOUT_SWITCHING)

#: 分片文件名约定（新布局）。
QUOTE_HISTORY_NAME = 'history.parquet'
#: 增量段分片名前缀；合法分片名形如 ``current_YYYYMMDD.parquet``。
QUOTE_CURRENT_PREFIX = 'current'
#: 侧车名（替代旧布局的 ``<ts_code>.manifest.json``）。
QUOTE_INDEX_NAME = 'index.json'

#: kind 级台账文件名（每 kind 一份，登记各标的最新日期/行数/sha256/mtime）；
#: 落 ``quotes/<kind>/ledger.json``。刻意不叫 ``manifest.json``：
#: ``quotes/**/*.manifest.json`` 的既有扫描面会把目录台账当逐件侧车再回写一遍。
QUOTE_KIND_LEDGER_NAME = 'ledger.json'
#: ``current`` 分片名的严格格式：``current_`` + 8 位日期 + ``.parquet``。
QUOTE_CURRENT_SHARD_RE = re.compile(r'^current_(\d{8})\.parquet$')


class LayoutConfigError(ValueError):
    """``meta/layout.json`` 存在但取值非法（拼错 / 未知布局 / 非法 JSON）。

    静默降级成旧布局会让「以为切了」的读侧跑到错误路径上（DG-27），故直接抛。
    """


class ShardNameError(ValueError):
    """``current`` 分片名解析不出日期（缺日期 / 日期非法 / 命名变形）。

    名字一旦解析不出日期，合并顺序就只能退回字符串序；字符串序在命名变形时
    会静默算错值（``current.parquet`` 恒排最前，压住后写的日分片），故直接抛错。
    """


def current_shard_name(shard_day: date) -> str:
    """按日期生成 ``current`` 分片名（日期 = 该分片数据的末日）。"""
    return f'{QUOTE_CURRENT_PREFIX}_{shard_day:%Y%m%d}.parquet'


def current_shard_date(name: str) -> date:
    """把 ``current`` 分片名解析成日期；解析不出直接抛 :class:`ShardNameError`。"""
    match = QUOTE_CURRENT_SHARD_RE.match(str(name))
    if match is None:
        raise ShardNameError(
            f'current 分片名解析不出日期: {name!r}；'
            f'期望 {QUOTE_CURRENT_PREFIX}_YYYYMMDD.parquet')
    try:
        return datetime.strptime(match.group(1), '%Y%m%d').date()
    except ValueError as exc:
        raise ShardNameError(
            f'current 分片名日期非法: {name!r}（{match.group(1)}）: {exc}') from exc


def quotes_layout(root: Path | str) -> str:
    """读取布局开关；文件或字段缺失一律等价于旧布局 ``flat_v1``。

    非法取值抛 :class:`LayoutConfigError`，不降级——降级会把路径写错伪装成
    「该标的没数据」。
    """
    path = Path(root) / LAYOUT_META_RELPATH
    if not path.is_file():
        return QUOTES_LAYOUT_FLAT
    try:
        raw = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError) as exc:
        raise LayoutConfigError(f'布局开关不可读: {path}: {exc}') from exc
    if not isinstance(raw, dict):
        raise LayoutConfigError(f'布局开关应为 JSON 对象: {path}')
    value = raw.get('quotes_layout', QUOTES_LAYOUT_FLAT)
    if value not in QUOTES_LAYOUT_VALUES:
        raise LayoutConfigError(
            f'布局开关取值非法: {path} quotes_layout={value!r}；'
            f'允许的取值为 {list(QUOTES_LAYOUT_VALUES)}')
    return str(value)


def project_root() -> Path:
    """返回项目根目录（本文件位于 ``src/data/local_store/`` 下三层）。"""
    return Path(__file__).resolve().parents[3]


def default_store_root() -> Path:
    """默认列存根目录（项目根/data/local_store），与 cwd 无关。"""
    return project_root() / DEFAULT_STORE_PATH


def backtest_runs_dir() -> Path:
    """回测运行记录根目录（项目根/data/local_store/backtest_runs）。

    该目录放 run 归档资产（spec 快照、metrics、净值、日志、索引），不是数据表，
    不参与日更与 manifest 盘点；读写两侧唯一来源见本函数。
    """
    return project_root() / DEFAULT_BACKTEST_RUNS


def artifacts_dir(*parts: str) -> Path:
    """项目内 artifacts 下子目录（绝对路径）。"""
    return project_root() / 'artifacts' / Path(*parts) if parts else project_root() / 'artifacts'


def freshness_artifacts_dir() -> Path:
    """每日补数收尾 freshness 报告目录。"""
    return artifacts_dir('data_freshness')


def backup_dir() -> Path:
    """不可重建资产备份目录。"""
    return project_root() / DEFAULT_BACKUP_DIR


def _absolutize(raw: Any) -> Path:
    """把配置值统一成绝对路径：相对路径一律以项目根为基准。"""
    path = Path(str(raw))
    if not path.is_absolute():
        path = project_root() / path
    return path


def resolve_store_root(config: Any) -> Path:
    """按配置解析列存根目录；相对路径一律以项目根为基准。

    ``config`` 可以是 ``Config``、``DataSettings`` 或任意 duck-typed 对象；
    读取不到 ``data.local_store_path`` 时退回 :func:`default_store_root`。
    """
    settings = getattr(config, 'data', config)
    raw = getattr(settings, 'local_store_path', '') or DEFAULT_STORE_PATH
    return _absolutize(raw)


# ---------------------------------------------------------------------------
# 行情扫描面：布局感知的 glob / 单标的读路径 / 下限断言
# ---------------------------------------------------------------------------
# 背景：旧布局 ``quotes/<kind>/<market>/<ts_code>.parquet`` 是深度 3，新布局
# ``quotes/<kind>/<market>/<ts_code>/{history,current_*.parquet}`` 是深度 4。
# 全仓曾散落 ``glob('*/*.parquet')`` 与 ``rglob('*.parquet')`` 两种写法，切换
# 布局后前者会**静默落空返回 0 行**（质检、合约、体检跟着空转），后者会把
# ``history`` 与 ``current`` 同时计一遍（重复计数）。因此行情扫描面统一走本
# 节函数：深度由 :func:`quotes_layout` 决定，调用方不得再写字面量深度。

#: 行情表的行键（去重与合并口径，与 ``LocalQuoteStore._read_shards`` 一致）。
QUOTE_ROW_KEYS: tuple[str, ...] = ('ts_code', 'date')

#: 各 kind 的标的数下限（glob 兜底断言；低于即抛 :class:`QuoteGlobError`）。
#: 取值依据：2026-12-30 对 ``data/local_store/quotes/`` 只读实测件数
#: stock 5,928 / index 1,367 / fund 2,672 / futures 1,012，阈值取约 55%~60%
#: 的保守下界——只拦「glob 落空 / 目录写错 / 布局深度改错」这类量级塌陷，
#: 不拦正常退市、停牌、增删标的导致的小幅波动。未登记的 kind 退回 1（只拦空）。
QUOTE_MIN_SYMBOLS: dict[str, int] = {
    'stock': 3500,
    'index': 800,
    'fund': 1500,
    'futures': 600,
}
#: 未登记 kind 的下限：只要求「至少一件」，保证空 glob 仍然硬失败。
QUOTE_MIN_SYMBOLS_DEFAULT = 1


class QuoteGlobError(RuntimeError):
    """行情 glob 落空或数量低于下限。

    这是布局改造里最大的一类风险：深度写错后 ``glob`` 不报错、只返回空集合，
    下游把「目录读不到」误当成「今天没有数据」。故一律硬失败并带上定位信息。
    """


def quotes_kind_dir(root: Path | str, kind: str) -> Path:
    """``quotes/<kind>`` 目录（不含 market，唯一拼接处）。"""
    return Path(root) / 'quotes' / kind


def kind_ledger_path(root: Path | str, kind: str) -> Path:
    """kind 级台账路径 ``quotes/<kind>/ledger.json``（每 kind 一份）。"""
    return quotes_kind_dir(root, kind) / QUOTE_KIND_LEDGER_NAME


def quotes_glob(root: Path | str, kind: str, market: str = '*') -> str:
    """布局感知的行情文件 glob 串（POSIX），可直接给 ``glob.glob`` /
    ``pl.scan_parquet``。旧布局深度 3，新布局深度 4。"""
    base = quotes_kind_dir(root, kind) / market
    if quotes_layout(root) == QUOTES_LAYOUT_SHARDED:
        return f'{base.as_posix()}/*/*.parquet'
    return f'{base.as_posix()}/*.parquet'


def require_quote_count(
    items: Sequence[Any], kind: str, context: str, min_count: int | None = None,
) -> list[Any]:
    """数量下限断言：低于阈值直接抛 :class:`QuoteGlobError`。

    ``min_count`` 缺省取 :data:`QUOTE_MIN_SYMBOLS`；调用方对子集（单市场、
    单日期）需要更松的阈值时显式传入并在注释里写清依据。
    """
    floor = QUOTE_MIN_SYMBOLS.get(kind, QUOTE_MIN_SYMBOLS_DEFAULT) \
        if min_count is None else int(min_count)
    items = list(items)
    if len(items) < floor:
        raise QuoteGlobError(
            f'{context}: 行情数量 {len(items)} 低于下限 {floor}（kind={kind}）；'
            'glob 落空或布局深度写错，拒绝静默返回 0 行')
    return items


def quote_kind_files(
    root: Path | str, kind: str, market: str = '*', *,
    min_files: int | None = None, context: str = '',
) -> list[Path]:
    """列出该 kind 的全部行情 parquet 文件（布局感知 + 下限断言）。

    新布局下 ``history`` 与 ``current`` 分片都会列出：本函数服务「文件数 /
    字节数 / 存在性」类口径；需要按行聚合时用 :func:`scan_quotes`（已去重）。
    """
    base = quotes_kind_dir(root, kind)
    inner = ('*/*.parquet' if quotes_layout(root) == QUOTES_LAYOUT_SHARDED
             else '*.parquet')
    files = sorted(p for p in base.glob(f'{market}/{inner}') if p.is_file()) \
        if base.is_dir() else []
    return require_quote_count(
        files, kind, context or f'quotes/{kind}/{market}', min_files)


def quote_symbols(
    root: Path | str, kind: str, *, min_symbols: int | None = None,
    context: str = '',
) -> list[str]:
    """该 kind 下的标的代码列表（升序，布局感知 + 下限断言）。

    旧布局取 ``<ts_code>.parquet`` 的 stem，新布局取 ``<ts_code>/`` 目录名——
    这里必须用标的维而不是文件维，否则新布局会把 ``history`` / ``current``
    当代码名，或对同一标的一次算出两行（重复计数）。
    """
    base = quotes_kind_dir(root, kind)
    labels = f'quotes/{kind} symbols'
    if not base.is_dir():
        return require_quote_count([], kind, context or labels, min_symbols)
    if quotes_layout(root) == QUOTES_LAYOUT_SHARDED:
        names = sorted(p.name for p in base.glob('*/*') if p.is_dir())
    else:
        names = sorted(p.stem for p in base.glob('*/*.parquet') if p.is_file())
    return require_quote_count(
        names, kind, context or labels, min_symbols)


def quote_symbol_paths(
    root: Path | str, kind: str, market: str, code: str,
) -> tuple[Path, ...]:
    """单标的读路径（布局感知）：旧布局单文件；新布局 ``history`` + 各 ``current``。

    ``history`` 固定排第一、``current`` 按**解析出的日期**升序在后（与
    ``LocalQuoteStore.read_paths`` 同口径）。路径不存在也照常返回，交由调用方
    按原有判据报错，避免「返回空元组」把缺失伪装成「未上市」。
    """
    base = quotes_kind_dir(root, kind) / market
    if quotes_layout(root) != QUOTES_LAYOUT_SHARDED:
        return (base / f'{code}.parquet',)
    directory = base / code
    paths = [directory / QUOTE_HISTORY_NAME]
    if directory.is_dir():
        found = [(current_shard_date(p.name), p)
                 for p in directory.glob(f'{QUOTE_CURRENT_PREFIX}*.parquet')]
        paths.extend(p for _, p in sorted(found, key=lambda item: item[0]))
    return tuple(paths)


def scan_quotes(
    root: Path | str, kind: str, market: str = '*', columns: Sequence[str] | None = None,
    *, min_files: int | None = None, context: str = '',
) -> pl.LazyFrame:
    """扫描一个 kind 的全部行情分片，新布局下按 ``(ts_code, date)`` 去重。

    去重只在 ``sharded_v1`` 生效（``history`` 与 ``current`` 在压实中断窗口会
    有同日两行，``keep='last'`` 取源端最新值）；旧布局单文件无重复，保持零额外
    开销，默认布局下的执行计划与改造前一致。
    """
    files = quote_kind_files(
        root, kind, market, min_files=min_files,
        context=context or f'scan quotes/{kind}/{market}')
    if quotes_layout(root) == QUOTES_LAYOUT_SHARDED:
        # 同一标的按 history → current(日期升序) 排：keep='last' 才能稳定取到
        # 后写段；文件名的纯字典序会把 current_* 排到 history 前，导致旧值胜出。
        files = sorted(files, key=lambda p: (
            p.parent.as_posix(), p.name != QUOTE_HISTORY_NAME, p.name))
    frames = [pl.scan_parquet(str(p)) for p in files]
    # 分片顺序即文件顺序（history 在前、current 按日期升序）：逐件纵向拼接才稳定，
    # 直接 scan_parquet(list) 不保证文件间行序，keep='last' 会随机取到旧段。
    frame = frames[0] if len(frames) == 1 else pl.concat(frames)
    if columns:
        # polars>=2 已移除 ``scan_parquet(columns=...)``，列裁剪改走投影。
        frame = frame.select(list(columns))
    if quotes_layout(root) == QUOTES_LAYOUT_SHARDED:
        frame = frame.unique(subset=list(QUOTE_ROW_KEYS), keep='last')
    return frame


def require_quote_rows(
    rows: Any, kind: str, context: str, min_rows: int = 1,
) -> int:
    """行数下限断言（``rows`` 可以是 int 或带 ``height`` 的帧）。"""
    height = rows if isinstance(rows, int) else int(getattr(rows, 'height', 0))
    if height < int(min_rows):
        raise QuoteGlobError(
            f'{context}: 行情行数 {height} 低于下限 {min_rows}（kind={kind}）；'
            'glob 落空或布局深度写错，拒绝静默返回 0 行')
    return height


def store_root(config: Any = None) -> Path:
    """列存根目录的唯一解析入口（``None`` 时依次取环境变量与默认根）。

    无 ``config`` 时的回退顺序：``DATA__LOCAL_STORE_PATH`` 环境变量（相对
    路径同样以项目根为基准）→ :func:`default_store_root`。保留该回退是为了
    兼容不持有配置对象的脚本与测试调用方。

    新增代码一律调用本函数或 :func:`default_store_root`，不得再自行拼接
    ``'data/local_store'``——那会绕开配置与环境变量，形成双轨。
    """
    if config is not None:
        return resolve_store_root(config)
    raw = os.environ.get(ENV_STORE_PATH, '').strip()
    if raw:
        return _absolutize(raw)
    return default_store_root()
