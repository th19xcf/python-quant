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

import os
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

#: kind 级台账文件名（每 kind 一份，登记各标的最新日期/行数/sha256/mtime）；
#: 落 ``quotes/<kind>/ledger.json``。刻意不叫 ``manifest.json``：
#: ``quotes/**/*.manifest.json`` 的既有扫描面会把目录台账当逐件侧车再回写一遍。
QUOTE_KIND_LEDGER_NAME = 'ledger.json'
def project_root() -> Path:
    """返回项目根目录（本文件位于 ``src/data/local_store/`` 下三层）。"""
    return Path(__file__).resolve().parents[3]


#: 验证 / 测试脚本允许写的目录（相对项目根）：脚本产物一律落 ``work/_scratch``。
SCRATCH_WRITE_ROOTS = ('work/_scratch',)


def assert_scratch_output(path: Path | str, root: Path | str | None = None) -> Path:
    """断言验证 / 测试脚本的输出路径不在正式数据区内。

    2026-12-29 有验证脚本误写生产 ``data/local_store`` 的教训：脚本产物只准落
    ``work/_scratch``（或调用方显式给的临时根），其余路径一律抛
    :class:`PermissionError`，让越界写盘在开跑前失败，而不是写坏正式数据。
    """
    target = Path(path)
    resolved = target.resolve()
    data_root = project_root() / 'data'
    if resolved == data_root or data_root in resolved.parents:
        raise PermissionError(
            f'脚本禁止写入正式数据目录: {resolved}（data/ 只读消费）')
    allowed = [project_root() / rel for rel in SCRATCH_WRITE_ROOTS]
    if root is not None:
        allowed.append(Path(root))
    for base in allowed:
        base_resolved = base.resolve()
        if resolved == base_resolved or base_resolved in resolved.parents:
            return target
    raise PermissionError(
        f'脚本输出路径越界: {resolved}；允许的根为 {[str(b) for b in allowed]}')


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
# 行情扫描面：统一 glob / 单标的读路径 / 下限断言
# ---------------------------------------------------------------------------
# 行情目录固定为 ``quotes/<kind>/<market>/<ts_code>.parquet``（深度 3）。全仓
# 曾散落 ``glob('*/*.parquet')`` 与 ``rglob('*.parquet')`` 两种写法，后者会把
# 相邻侧车一起计进来（重复计数）。因此行情扫描面统一走本节函数，调用方不得
# 再写字面量深度。

#: 行情表的行键（去重与合并口径）。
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
    """行情文件 glob 串（POSIX，深度 3），可直接给 ``glob.glob`` /
    ``pl.scan_parquet``。"""
    base = quotes_kind_dir(root, kind) / market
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

    逐件列出 parquet（深度 3）：本函数服务「文件数 / 字节数 / 存在性」类
    口径；需要按行聚合时用 :func:`scan_quotes`。
    """
    base = quotes_kind_dir(root, kind)
    files = sorted(p for p in base.glob(f'{market}/*.parquet') if p.is_file()) \
        if base.is_dir() else []
    return require_quote_count(
        files, kind, context or f'quotes/{kind}/{market}', min_files)


def quote_symbols(
    root: Path | str, kind: str, *, min_symbols: int | None = None,
    context: str = '',
) -> list[str]:
    """该 kind 下的标的代码列表（升序，布局感知 + 下限断言）。

    取 ``<ts_code>.parquet`` 的 stem：用标的维而不是文件维，避免对同一标的
    重复计数。
    """
    base = quotes_kind_dir(root, kind)
    labels = f'quotes/{kind} symbols'
    if not base.is_dir():
        return require_quote_count([], kind, context or labels, min_symbols)
    names = sorted(p.stem for p in base.glob('*/*.parquet') if p.is_file())
    return require_quote_count(
        names, kind, context or labels, min_symbols)


def quote_symbol_paths(
    root: Path | str, kind: str, market: str, code: str,
) -> tuple[Path, ...]:
    """单标的读路径：``quotes/<kind>/<market>/<ts_code>.parquet``。

    路径不存在也照常返回，交由调用方按原有判据报错，避免「返回空元组」把缺失
    伪装成「未上市」。
    """
    return (quotes_kind_dir(root, kind) / market / f'{code}.parquet',)


def scan_quotes(
    root: Path | str, kind: str, market: str = '*', columns: Sequence[str] | None = None,
    *, min_files: int | None = None, context: str = '',
) -> pl.LazyFrame:
    """扫描一个 kind 的全部行情文件（单文件布局，无重复行，不做去重）。"""
    files = quote_kind_files(
        root, kind, market, min_files=min_files,
        context=context or f'scan quotes/{kind}/{market}')
    frame = pl.scan_parquet([str(p) for p in files])
    if columns:
        # polars>=2 已移除 ``scan_parquet(columns=...)``，列裁剪改走投影。
        frame = frame.select(list(columns))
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
