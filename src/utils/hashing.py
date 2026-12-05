"""文件/字节 SHA256 摘要的唯一实现。

此前 ``src/backtest/runner/records.py``、``src/data/dataset_contracts.py``、
``src/data/manifest_refresh.py``、``tools/eval_fixed_benchmark.py`` 与
``scripts/verify_data_20261104.py`` 各自实现了一份 ``sha256_file``，分块大小
与写盘方式略有差异；任一份漂移都会让 manifest 校验静默失效。统一收敛到本模块。
"""

from __future__ import annotations

import hashlib
from pathlib import Path

_CHUNK_SIZE = 1 << 20


def sha256_file(path: Path | str) -> str:
    """分块读取文件并返回 SHA256 十六进制摘要。"""
    digest = hashlib.sha256()
    with open(path, 'rb') as handle:
        for chunk in iter(lambda: handle.read(_CHUNK_SIZE), b''):
            digest.update(chunk)
    return digest.hexdigest()


def sha256_bytes(payload: bytes) -> str:
    """返回字节串的 SHA256 十六进制摘要。"""
    return hashlib.sha256(payload).hexdigest()


__all__ = ['sha256_file', 'sha256_bytes']
