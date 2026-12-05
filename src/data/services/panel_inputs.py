"""回测数据准备的中立入口：ST 时间维表与本地分红快照。

从 ``src.usecases.run_backtest`` 下沉而来，行为与签名逐位不变；目的是让
``src.backtest`` / ``src.quant.strategy_lab`` 不再为读取这两类数据反向依赖
``src.core`` 的私有函数。

本模块只依赖 data 层与配置；分红快照读取（``load_local_dividend_frames``）
已从 ``src.backtest.engine.corporate_actions`` 下沉到本模块，不再有 data →
backtest 的反向依赖。
"""

from __future__ import annotations

from typing import Any, Dict, Iterable, Union

import polars as pl
from loguru import logger


def load_local_dividend_frames(
    codes: Iterable[str], config: Any = None,
) -> dict[str, pl.DataFrame]:
    """从本地分红快照读取各标的的分红记录（只读，失败时返回空表）。

    2026-12-05 从 ``src.backtest.engine.corporate_actions`` 下沉：本函数只读
    data 层本地列存，不依赖回测引擎，放在 data 层后可消除 data → backtest
    的反向依赖。运行时主路径只走 ``LocalFactorStore``，不做远程/数据库回退。
    """
    from src.data.local_store import get_local_factor_store
    from src.utils.code_converter import is_index_code

    try:
        store = get_local_factor_store(config)
    except (ImportError, OSError, ValueError, TypeError) as exc:
        logger.warning(f"本地分红快照不可用，跳过除权事件: {exc}")
        return {}

    from src.data.local_store.expectation import MissingLocalDataError  # noqa: PLC0415

    if getattr(store, 'enabled', False) and not store.has_dividend_snapshot():
        dividend_path = getattr(store, 'dividend_path', None)
        # 本地列存已启用却没有任何分红快照：回测若按「无除权事件」继续，
        # 现金分红与送转全部缺失，收益会被系统性虚增（601258.SH 一类问题的
        # 另一种形态）。此处直接失败，而不是告警后继续。
        raise MissingLocalDataError(
            f'[corporate-actions] 本地分红快照不存在: {dividend_path}；'
            '本地列存已启用，回测不能按「无除权事件」继续')
    frames: dict[str, pl.DataFrame] = {}
    missing: list[str] = []
    for code in codes:
        if not code or is_index_code(code):
            continue
        try:
            frame = store.dividends(code)
        except (OSError, ValueError, TypeError) as exc:
            logger.warning(f"读取 {code} 分红快照失败，跳过: {exc}")
            continue
        if frame is not None and not frame.is_empty():
            frames[code] = frame
        else:
            missing.append(code)
    if missing:
        logger.warning(
            f'[corporate-actions] {len(missing)} 只标的未命中分红记录，'
            f'回测按「无分红」处理（结果可能失真）；示例 {missing[:5]}'
        )
    return frames


def load_st_status(
    st_status: Dict[str, Any] | None,
    data: Union[pl.DataFrame, Dict[str, pl.DataFrame]] | None,
    ts_code: str | None,
    start_date: str | None,
    end_date: str | None,
    db: Any,
    db_manager: Any,
    warnings_out: list[dict] | None = None,
) -> Dict[str, Any] | None:
    """ST 时间维表：未显式传入时按标的与日期范围加载。

    ``warnings_out`` 收集降级事件：P0-4 起加载失败不再只写日志后静默按
    "未知/无事件"处理，调用方必须能从回测结果里看到 ``data_quality.degraded``。

    优先读本地历史区间表（``meta/st``，含可信窗口内的显式非 ST 段），
    本地无记录再回退数据库维表；两者都没有才按未知处理。
    """
    if st_status is not None:
        return st_status
    if data is None:
        return None
    if isinstance(data, dict):
        codes = list(data.keys())
    else:
        codes = [ts_code] if ts_code else []
    if not codes:
        return None
    try:
        from src.data import st_history
        from src.data.local_store.store import resolve_store_root
        from src.utils.config import get_config

        local = st_history.intervals_for_backtest(
            resolve_store_root(get_config()), codes, start_date, end_date)
        if local:
            return local
    # 兜底理由：本地区间表读取失败时继续走数据库维表，不阻断回测
    except Exception as e:  # noqa: BLE001
        logger.warning(f"读取本地 ST 历史区间表失败，回退数据库维表: {e}")
        if warnings_out is not None:
            warnings_out.append({
                'stage': 'st_local_history', 'severity': 'fallback',
                'fallback': 'database_dimension', 'error': f'{type(e).__name__}: {e}',
            })
    st_db = db if db is not None else db_manager
    if st_db is None:
        return None
    try:
        from src.data.services.st_status_service import StStatusService

        return StStatusService(db_manager=st_db).get_status_intervals(
            codes, start_date, end_date,
        )
    # ST 维表加载失败会按「ST 状态未知」处理，涨跌停档位不可信 → 降级
    except Exception as e:  # noqa: BLE001
        logger.warning(f"加载 ST 时间维表失败，按未知处理: {e}")
        if warnings_out is not None:
            warnings_out.append({
                'stage': 'st_database_dimension', 'severity': 'degraded',
                'impact': 'ST 状态未知，涨跌停按板块默认幅度判定',
                'error': f'{type(e).__name__}: {e}',
            })
        return None


def load_local_dividends(
    codes: list[str], db: Any, db_manager: Any,
    warnings_out: list[dict] | None = None,
) -> Dict[str, pl.DataFrame]:
    """从本地列存分红快照加载除权事件（只读；任何失败均降级为空并留痕）。

    不经过 ``DatabaseManager`` / 远程接口：分红数据缺失只意味着本次回测不记账
    除权事件，不会阻塞回测，也不会静默从远端补数。
    """
    if not codes:
        return {}
    config = getattr(db, 'config', None) or getattr(db_manager, 'config', None)
    if config is None:
        try:
            from src.utils.config import Config
            config = Config()
        # 配置不可用 → 本次回测不记账任何分红，净值会偏离真实可交易结果
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"分红配置不可用，跳过除权事件: {exc}")
            if warnings_out is not None:
                warnings_out.append({
                    'stage': 'dividend_config', 'severity': 'degraded',
                    'impact': '不记账现金分红/送转/配股',
                    'error': f'{type(exc).__name__}: {exc}',
                })
            return {}
    try:
        frames = load_local_dividend_frames(codes, config)
        if not frames and warnings_out is not None:
            # 快照整体缺失/未命中不再静默：结果里必须能看到降级标记
            warnings_out.append({
                'stage': 'dividend_local_snapshot',
                'severity': 'degraded',
                'impact': '所有标的除权事件按「无事件」处理，现金分红/送转缺失',
                'error': f'分红快照未命中任何标的（请求 {len(codes)} 只）',
            })
        return frames
    # 快照损坏/缺失依旧跑完回测，但结果必须标记 degraded
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"加载本地分红快照失败，跳过除权事件: {exc}")
        if warnings_out is not None:
            warnings_out.append({
                'stage': 'dividend_local_snapshot', 'severity': 'degraded',
                'impact': '除权除息事件按「无事件」处理，现金分红/送转缺失',
                'error': f'{type(exc).__name__}: {exc}',
            })
        return {}
