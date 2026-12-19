#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/daily_update.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md

"""生成「不可用标的」排除清单（只读）。

产出 ``data/local_store/meta/universe/universe_exclusions.parquet`` 与
``universe_exclusions.json``。基础表默认读本地快照（缺失才回退 MySQL），
行情 parquet 只读。

用法::

    .venv\\Scripts\\python.exe tools\\build_universe_exclusions.py
    .venv\\Scripts\\python.exe tools\\build_universe_exclusions.py --skip-mysql --no-tdx
    .venv\\Scripts\\python.exe tools\\build_universe_exclusions.py --no-db --no-tdx
"""

import argparse
import sys
from pathlib import Path

import polars as pl
from loguru import logger
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.data.local_store.store import resolve_store_root  # noqa: E402
from src.data.quality.tradable_universe import build_exclusions  # noqa: E402
from src.database.db_manager import DatabaseManager  # noqa: E402
from src.utils.config import get_config  # noqa: E402
from src.utils.env_settings import skip_mysql_enabled  # noqa: E402

BASIC_TABLES = {
    'stock': 'SELECT ts_code FROM stock_basic',
    'index': 'SELECT ts_code FROM index_basic',
    'fund': 'SELECT ts_code FROM fund_basic',
}

#: 基础表本地正式快照；本地命中即不连 MySQL，缺表或为空才按类回退。
BASIC_LOCAL_PATHS = {
    'stock': Path('meta') / 'stock_basic.parquet',
    'index': Path('meta') / 'index_basic.parquet',
    'fund': Path('meta') / 'fund_basic.parquet',
}


def _env_skip_mysql() -> bool:
    """环境变量开关：置位后一律不回退 MySQL（供日更整体脱库）。

    统一委托 :func:`src.utils.env_settings.skip_mysql_enabled`，与 ``src``
    侧共用同一套解析优先级与布尔取值，不再本地重写一份实现。
    """
    return skip_mysql_enabled()


def _load_local_basic_tables(store_root: Path) -> dict[str, list[str]]:
    """读本地三张基础表的代码集合；缺表或为空返回空列表并记 warning。"""
    result: dict[str, list[str]] = {}
    for asset_class, relative in BASIC_LOCAL_PATHS.items():
        path = store_root / relative
        if not path.is_file():
            logger.warning(f'本地基础表缺失: {asset_class} -> {path}')
            result[asset_class] = []
            continue
        codes = [
            str(code) for code in
            pl.read_parquet(path, columns=['ts_code'])['ts_code'].drop_nulls().unique().to_list()
            if code
        ]
        if not codes:
            logger.warning(f'本地基础表为空: {asset_class} -> {path}')
        result[asset_class] = codes
    return result


def _load_basic_tables_from_db() -> dict[str, list[str]]:
    """从 MySQL 读取三张基础表的代码集合（仅本地缺失时回退使用）。"""
    cfg = get_config()
    dbm = DatabaseManager(cfg)
    dbm.connect()
    try:
        session = dbm.get_session()
        result = {
            asset_class: [row[0] for row in session.execute(text(sql)).all()]
            for asset_class, sql in BASIC_TABLES.items()
        }
    finally:
        dbm.cleanup()
    return result


def _load_basic_tables(
    store_root: Path, *, allow_mysql: bool = True,
) -> dict[str, list[str]]:
    """本地优先读取基础表；本地缺表/为空才逐类回退 MySQL 并记 warning。"""
    local = _load_local_basic_tables(store_root)
    missing = [asset_class for asset_class, codes in local.items() if not codes]
    if not missing:
        logger.info('基础表已从本地读取: {}', {k: len(v) for k, v in local.items()})
        return local
    if not allow_mysql:
        logger.warning(
            f'--skip-mysql：本地基础表缺失/为空 {missing}，跳过对应 '
            'no_quotes/no_basic_info（不回退 MySQL）')
        return local
    logger.warning(f'本地基础表缺失/为空 {missing}，回退 MySQL 补齐')
    try:
        db = _load_basic_tables_from_db()
    except SQLAlchemyError as exc:
        logger.warning(f'MySQL 回退读取失败，保留本地已有部分: {exc}')
        return local
    for asset_class in missing:
        local[asset_class] = db.get(asset_class, [])
    logger.info(f'基础表来源: 本地 + MySQL 回退 {missing} -> '
                f'{ {k: len(v) for k, v in local.items()} }')
    return local


def main() -> int:
    parser = argparse.ArgumentParser(description='生成不可用标的排除清单（只读）')
    parser.add_argument('--store-root', default=None, help='本地列存根目录')
    parser.add_argument('--tdx-root', default=None, help='通达信 vipdoc 目录')
    parser.add_argument('--output', default=None, help='输出目录（默认 meta/universe）')
    parser.add_argument('--as-of', default=None, help='数据快照日（默认取 daily_index 最大末日）')
    parser.add_argument('--no-db', action='store_true', help='跳过基础表（不生成 no_quotes/no_basic_info）')
    parser.add_argument('--skip-mysql', action='store_true',
                        help='只读本地基础表，绝不回退 MySQL；本地缺失时 warning 并跳过该类')
    parser.add_argument('--no-tdx', action='store_true', help='跳过 TDX（不生成内部缺口/截断两类）')
    args = parser.parse_args()

    cfg = get_config()
    store_root = Path(args.store_root) if args.store_root else resolve_store_root(cfg)
    tdx_root = None
    if not args.no_tdx:
        raw = args.tdx_root or getattr(cfg.data, 'tdx_data_path', '')
        if raw:
            tdx_root = Path(raw)
        else:
            logger.warning('未配置通达信路径且未传 --tdx-root，跳过缺口/截断两类')

    basics = None
    if not args.no_db:
        allow_mysql = not (args.skip_mysql or _env_skip_mysql())
        try:
            basics = _load_basic_tables(store_root, allow_mysql=allow_mysql)
        except SQLAlchemyError as exc:
            logger.warning('基础表读取失败，跳过 no_quotes/no_basic_info: {}', exc)

    summary = build_exclusions(
        store_root,
        tdx_root=tdx_root,
        basic_tables=basics,
        output_dir=args.output,
        as_of=args.as_of,
    )
    logger.info(
        '完成: {} 只标的有排除记录；block={} / all={}；strict 覆盖率 {}%',
        summary['excluded_union']['all_reason_codes'],
        summary['excluded_union']['blocking_codes'],
        summary['excluded_union']['all_reason_codes'],
        round(summary['coverage_after_exclusion']['strict']
              ['all']['code_retention'] * 100, 1),
    )
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
