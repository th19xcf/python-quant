"""``src.utils.json_coerce.jsonable`` 的直接单测（离线，无 data/local_store 依赖）。

覆盖分支：NaN/Inf 与 NaT、numpy 标量与数组、datetime/date（含 pandas 时间类型）、
嵌套 dict/list 递归、不可序列化对象 str 兜底，以及最终结果可被 ``json.dumps``。
"""
from __future__ import annotations

import json
import math
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from src.utils.json_coerce import jsonable


def test_nan_and_inf_become_none() -> None:
    assert jsonable(float('nan')) is None
    assert jsonable(float('inf')) is None
    assert jsonable(float('-inf')) is None
    assert jsonable(1.5) == 1.5
    # numpy 浮点是 float 子类，走同一分支
    assert jsonable(np.float64('nan')) is None
    assert jsonable(np.float32('inf')) is None


def test_nat_becomes_none() -> None:
    assert jsonable(pd.NaT) is None
    assert jsonable(np.datetime64('NaT', 'ns')) is None


def test_numpy_scalars_unwrap_to_python_builtin() -> None:
    assert jsonable(np.int64(7)) == 7
    assert isinstance(jsonable(np.int64(7)), int)
    assert jsonable(np.float32(1.5)) == pytest.approx(1.5)
    assert jsonable(np.bool_(True)) is True


def test_numpy_arrays_become_lists() -> None:
    assert jsonable(np.array([1.0, 2.0])) == [1.0, 2.0]
    # 多元素数组不能走 .item()，必须整体转 list（旧实现会抛 ValueError）
    assert jsonable(np.array([1.0, np.nan, 3.0])) == [1.0, None, 3.0]
    assert jsonable(np.array([[1, 2], [3, 4]])) == [[1, 2], [3, 4]]
    assert jsonable(np.array(3)) == 3


def test_datetime_and_date_to_isoformat() -> None:
    assert jsonable(date(2020, 1, 2)) == '2020-01-02'
    assert jsonable(datetime(2020, 1, 2, 3, 4, 5)) == '2020-01-02T03:04:05'
    assert jsonable(pd.Timestamp('2020-01-02 03:04:05')) == '2020-01-02T03:04:05'
    # numpy 时间标量先 tolist 成 date 再转字符串
    assert jsonable(np.datetime64('2020-01-02', 'D')) == '2020-01-02'


def test_nested_dict_and_list_are_recursive() -> None:
    payload = {
        'a': [np.float64('nan'), (1, np.int64(2))],
        3: {'b': float('inf'), 'c': pd.NaT},
        'd': np.array([1.0]),
    }
    assert jsonable(payload) == {
        'a': [None, [1, 2]],
        '3': {'b': None, 'c': None},
        'd': [1.0],
    }
    # 非字符串键统一转 str，tuple 归一为 list
    result = jsonable({1: (2, 3)})
    assert result == {'1': [2, 3]}
    assert isinstance(result, dict)


def test_unserializable_object_falls_back_to_str() -> None:
    assert jsonable(Path('a') / 'b') == str(Path('a') / 'b')
    assert jsonable(Decimal('1.25')) == '1.25'

    class _Opaque:
        def __str__(self) -> str:
            return 'opaque'

    assert jsonable(_Opaque()) == 'opaque'
    assert jsonable({'_Opaque': _Opaque()}) == {'_Opaque': 'opaque'}


def test_output_is_json_serializable() -> None:
    payload = {
        'ic': float('nan'),
        'icir': np.float64(0.85),
        'nav': np.array([1.0, 1.1]),
        'start': date(2020, 1, 2),
        'nested': {'weights': [np.float32(0.5), pd.NaT]},
        'extra': Decimal('3.5'),
    }
    text = json.dumps(jsonable(payload), ensure_ascii=False, sort_keys=True)
    assert json.loads(text) == {
        'ic': None,
        'icir': 0.85,
        'nav': [1.0, 1.1],
        'start': '2020-01-02',
        'nested': {'weights': [0.5, None]},
        'extra': '3.5',
    }
    assert 'nan' not in text.lower()
    # 入参不被修改（纯函数）：原 NaN 仍是 NaN，原数组仍是 numpy 数组
    assert math.isnan(payload['ic'])
    assert isinstance(payload['nav'], np.ndarray)
