#!/usr/bin/env python3

"""复权因子依赖指纹：记录与校验下游产物所消费的 ``stock_adj_factor`` 版本。

背景：``factors/stock_adj_factor.parquet`` 一旦被重建（补录分红/送转、修正除权），
所有基于复权价的下游产物（``breadth_daily`` / ``breadth_ma_daily`` …）历史值都会变化。
本模块把因子文件的 SHA256 写进各产物元数据，并提供 :func:`stale_products`
在当前因子 hash 与记录不一致时判定「需重跑」，供体检告警与测试复用。
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

#: 依赖的复权因子文件（相对列存根）
ADJ_FACTOR_REL = Path('factors') / 'stock_adj_factor.parquet'


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, 'rb') as handle:
        for block in iter(lambda: handle.read(1 << 20), b''):
            digest.update(block)
    return digest.hexdigest()


def adj_factor_fingerprint(store_root: str | Path) -> dict[str, Any]:
    """当前 ``stock_adj_factor`` 的版本指纹；文件缺失返回空 dict。"""
    path = Path(store_root) / ADJ_FACTOR_REL
    if not path.is_file():
        return {}
    return {
        'path': ADJ_FACTOR_REL.as_posix(),
        'sha256': _sha256(path),
        'bytes': path.stat().st_size,
    }


#: 消费复权价的下游产物：名称 → (元数据文件, 读取记录指纹的函数)
_PRODUCTS: tuple[tuple[str, Path, str], ...] = (
    ('breadth_daily', Path('meta') / 'breadth' / 'coverage.json', 'source_adj_factor'),
    ('breadth_ma_daily', Path('meta') / 'breadth' / 'manifest.json', 'source_dependencies'),
)


def _recorded(doc: dict[str, Any], key: str) -> dict[str, Any] | None:
    value = doc.get(key)
    if key == 'source_dependencies' and isinstance(value, dict):
        value = value.get('stock_adj_factor')
    return value if isinstance(value, dict) else None


def stale_products(store_root: str | Path) -> list[dict[str, Any]]:
    """比对记录指纹与当前因子 hash，返回需重跑/未记录的产物清单。

    返回项 ``state``：``stale``（hash 不一致）、``unrecorded``（产物存在但没记录指纹）。
    元数据文件缺失的产物不计入（可能尚未生成）。
    """
    root = Path(store_root)
    current = adj_factor_fingerprint(root)
    issues: list[dict[str, Any]] = []
    for name, rel, key in _PRODUCTS:
        path = root / rel
        if not path.is_file():
            continue
        try:
            doc = json.loads(path.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            continue
        rec = _recorded(doc, key)
        if rec is None:
            issues.append({'product': name, 'state': 'unrecorded', 'metadata': rel.as_posix()})
        elif rec.get('sha256') != current.get('sha256'):
            issues.append({
                'product': name, 'state': 'stale', 'metadata': rel.as_posix(),
                'recorded': str(rec.get('sha256', ''))[:12],
                'current': str(current.get('sha256', ''))[:12],
            })
    return issues


__all__ = ('ADJ_FACTOR_REL', 'adj_factor_fingerprint', 'stale_products')
