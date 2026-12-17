#!/usr/bin/env python3

"""质量链的离线安全默认：未显式开启配置时不连远程 MySQL。

背景：质量/洁净集链路原先在「本地快照缺失或缓存过期」时默认建连远程库，
在离线环境里表现为长时间超时或把陈旧远程值当成当前数据。读侧远程兜底
统一由 ``data.remote_database_fallback``（默认 False）控制，本模块只提供
质量链共用的判定，避免各文件各写一份开关逻辑。
"""

from __future__ import annotations

from typing import Any

from src.utils.env_settings import skip_mysql_enabled


def remote_quality_db_enabled(config: Any = None) -> bool:
    """质量链是否允许读远程 MySQL：默认 False，``QUANT_SKIP_MYSQL`` 强制 False。

    ``config`` 可以是 ``Config``、``DataSettings`` 或任意 duck-typed 对象；
    缺 ``remote_database_fallback`` 字段时按 False 处理（未显式声明即离线）。
    """
    if skip_mysql_enabled():
        return False
    if config is None:
        from src.utils.config import get_config  # noqa: PLC0415

        config = get_config()
    settings = getattr(config, 'data', config)
    return getattr(settings, 'remote_database_fallback', False) is True
