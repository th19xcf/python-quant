"""权威路径覆盖面校验的空集判定：0 个 parquet 分组必须是未验证，不得判全覆盖。"""

from __future__ import annotations

import sys
from pathlib import Path

from tools import check_authority_coverage as cac


def _write_doc(path: Path) -> None:
    path.write_text('## 权威路径\n\n| 表 |\n|---|\n', encoding='utf-8')


def test_empty_store_is_unverified(tmp_path: Path, monkeypatch) -> None:
    doc = tmp_path / 'doc.md'
    _write_doc(doc)
    empty_store = tmp_path / 'store'
    empty_store.mkdir()
    monkeypatch.setattr(cac, 'STORE', empty_store)
    monkeypatch.setattr(sys, 'argv', ['check_authority_coverage', '--doc', str(doc)])
    assert cac.main() == 1
