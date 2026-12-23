"""将 numpy / NaN / datetime 等值递归转换为可 JSON 序列化的原生 Python 对象。

此前 ``_jsonable`` 在 ``src/alpha/evaluation/alphalens_adapter.py`` 与
``tools/factor_report.py`` 中各自独立实现（逐字节相同），现收敛为此处的
唯一实现，两边改为导入复用。

注意：``tools/l3_ledger.py`` 另有一个同名但语义不同的 ``_jsonable``（借助
``json.dumps(..., default=str)`` 兜底任意类型，用于台账哈希摘要，会把数值
转成字符串表示），服务于不同场景，不在本次收敛范围内，予以保留。
"""
from __future__ import annotations

import math
from datetime import date, datetime
from typing import Any

import pandas as pd


def jsonable(value: Any) -> Any:
    """递归转换 numpy / NaN / datetime 等值，返回可 ``json.dumps`` 的对象。

    - dict：键统一转 ``str``，值递归处理。
    - list / tuple：递归处理每个元素（tuple 归一为 list）。
    - float：非有限值（NaN/Inf）转为 ``None``，否则原样返回。
    - ``pd.NaT``：转为 ``None``，与 NaN 口径一致。
    - datetime / date（含 ``pd.Timestamp``）：转为 ISO 8601 字符串。
    - numpy 标量 / 数组 / Series：先 ``tolist()`` 或 ``item()`` 取出原生值再递归。
    - 其余不可序列化对象：``str()`` 兜底。
    """
    if value is None:
        return None
    if isinstance(value, dict):
        return {str(k): jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [jsonable(v) for v in value]
    if isinstance(value, float):
        return None if not math.isfinite(value) else value
    if isinstance(value, (bool, int, str)):
        return value
    if value is pd.NaT:
        return None
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if hasattr(value, 'tolist'):
        return jsonable(value.tolist())
    if hasattr(value, 'item'):
        return jsonable(value.item())
    return str(value)
