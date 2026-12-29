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
from typing import Any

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
