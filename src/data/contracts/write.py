"""写入路径的纯计算层：schema / 帧校验与日期格式化（不读盘、不落盘）。

真正写盘入口（``write_dataset`` / ``write_dataset_at`` / ``check_write_context``）
与台账、manifest 补丁仍留在 ``src.data.dataset_contracts``。
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Any

import polars as pl

from src.data.contracts.model import ContractViolation, DatasetContract


def _schema_map(frame_or_schema: Any) -> dict[str, str]:
    if isinstance(frame_or_schema, dict):
        return {str(k): str(v) for k, v in frame_or_schema.items()}
    if isinstance(frame_or_schema, (pl.DataFrame, pl.LazyFrame)):
        schema = (frame_or_schema.collect_schema()
                  if isinstance(frame_or_schema, pl.LazyFrame) else frame_or_schema.schema)
        return {str(k): str(v) for k, v in schema.items()}
    return {str(k): str(v) for k, v in frame_or_schema.items()}


def validate_schema(contract: DatasetContract, schema: Any, *,
                    allow_extra_columns: bool | None = None) -> None:
    """校验列集合 / 列序 / dtype；不读数据。"""
    actual = _schema_map(schema)
    allow_extra = (contract.allow_extra_columns if allow_extra_columns is None
                   else allow_extra_columns)
    expected = contract.columns
    missing = [c for c in expected if c not in actual]
    extra = [c for c in actual if c not in expected]
    problems: list[str] = []
    if missing:
        problems.append(f'缺列 {missing}')
    if extra and contract.strict and not allow_extra:
        problems.append(f'多列 {extra}（确需额外列的场合显式 allow_extra_columns=True）')
    if contract.strict:
        ordered = tuple(c for c in actual if c in expected)
        if ordered != expected:
            problems.append(f'列顺序不符：期望 {list(expected)}，实际 {list(ordered)}')
    for column, want in contract.dtypes.items():
        got = actual.get(column)
        if got is not None and got != want:
            problems.append(f'{column} dtype 期望 {want}，实际 {got}')
    if problems:
        raise ContractViolation(
            f'{contract.key}（{contract.label}）schema 不符合契约：' + '；'.join(problems))


def validate_frame(contract: DatasetContract, frame: pl.DataFrame, *,
                   allow_extra_columns: bool | None = None) -> None:
    """写入前完整校验：schema + 日期列类型 + 关键列空值。"""
    if frame.is_empty():
        raise ContractViolation(f'{contract.key} 拒绝写入空表（空表不产生登记项）')
    validate_schema(contract, frame, allow_extra_columns=allow_extra_columns)
    if contract.date_column not in frame.columns:
        raise ContractViolation(f'{contract.key} 缺日期列 {contract.date_column!r}')
    actual_dtype = str(frame.schema[contract.date_column])
    # 期货沿用交易所原生列名，日期列声明为 String（见 quote_schema），此处放行
    if actual_dtype != 'Date' and contract.dtypes.get(contract.date_column) != 'String':
        raise ContractViolation(
            f'{contract.key} 日期列 {contract.date_column!r} 必须为 Date，'
            f'实际 {actual_dtype}')
    nulls = frame.select(
        [pl.col(c).null_count().alias(c) for c in contract.non_nullable]).row(0, named=True)
    bad = {c: n for c, n in nulls.items() if n}
    if bad:
        raise ContractViolation(f'{contract.key} 关键列存在空值：{bad}')


def _iso(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return str(value)[:10]
