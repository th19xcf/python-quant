"""system_selfcheck 返工信号：只统计「返工语境」命中，复跑命令/回滚预案不算返工。"""
from __future__ import annotations

from tools import system_selfcheck as ss


def test_scan_rework_counts_only_rework_context(tmp_path, monkeypatch):
    """同一关键词：出现在复跑命令/回滚预案里不计，出现在返工/失败语境里才计。"""
    monkeypatch.setattr(ss, 'ROOT', tmp_path)
    doc = tmp_path / 'evidence.md'
    doc.write_text(
        '复跑命令：python tools/rebuild.py\n'
        '回滚预案：从 _backup 目录 copy2 回去\n'
        '重跑后行数不一致，已返工修复\n',
        encoding='utf-8')

    result = ss.scan_rework([doc])

    counts = {item['word']: item['count'] for item in result['keywords']}
    assert counts == {'重跑': 1, '返工': 1}
    assert result['scanned'] == 1


def test_scan_rework_skips_doc_without_context(tmp_path, monkeypatch):
    """只写「回退方式」的说明文不计入返工信号。"""
    monkeypatch.setattr(ss, 'ROOT', tmp_path)
    doc = tmp_path / 'guide.md'
    doc.write_text('回退方式：git revert 或从备份恢复\n', encoding='utf-8')

    result = ss.scan_rework([doc])

    assert result['keywords'] == []
