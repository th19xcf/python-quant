"""`tools/finalize_commit.py` 文本参数不得把文件路径当内联文本。

背景：`--message` 收到路径时曾静默把路径字符串写进提交信息（提交 d6dd40eb），
这里固定住根因修复：路径形态取值必须报错退出。
"""

from __future__ import annotations

import pytest

from tools import finalize_commit as fc


@pytest.mark.parametrize(
    'value',
    [
        'work\\_scratch_msg.txt',
        'work/_scratch_msg.txt',
        './work/msg.md',
        '../notes.json',
        'docs/ops/提交信息更正记录.md',
        'C:\\temp\\msg.txt',
        'D:/tmp/msg.csv',
        'msg.json',
        'README.md',
    ],
)
def test_message_path_like_rejected(value: str, capsys: pytest.CaptureFixture[str]) -> None:
    """路径形态的 --message：拒绝且退出码非 0。"""
    code = fc.main(['--paths', 'docs/x.md', '--message', value])
    stderr = capsys.readouterr().err
    assert code != 0
    assert '--message' in stderr
    assert '只接受内联文本' in stderr


def test_message_existing_path_rejected(tmp_path, monkeypatch, capsys) -> None:
    """无空格且磁盘存在的取值：即使无后缀也必须拒（决定性证据）。"""
    monkeypatch.chdir(tmp_path)
    target = tmp_path / 'msg_body'
    target.write_text('内容', encoding='utf-8')
    code = fc.main(['--paths', 'docs/x.md', '--message', 'msg_body'])
    stderr = capsys.readouterr().err
    assert code != 0
    assert '同名文件/目录在磁盘上确实存在' in stderr


@pytest.mark.parametrize(
    'value',
    [
        'fix: 修正基准回撤符号',
        'chore(tools): 收尾脚本',
        'docs: 更新 README.md 段落',
        'feat(backtest): add benchmark excess column',
        'fix: 修正 docs/ 目录说明',
    ],
)
def test_message_inline_text_passes(value: str) -> None:
    """正常内联中英文信息（含空格、含路径片段）必须通过，不误伤。"""
    assert fc.validate_message(value) == value


def test_message_only_whitespace_still_rejected() -> None:
    """已有的空信息校验不受影响。"""
    with pytest.raises(fc.FinalizeError):
        fc.validate_message('   ')


def test_title_path_like_rejected(capsys: pytest.CaptureFixture[str]) -> None:
    """同类文本参数 --title / --topic 也拒绝路径形态取值。"""
    code = fc.main(['--paths', 'docs/x.md', '--message', 'fix: 校正', '--title', 'work/title.txt'])
    stderr = capsys.readouterr().err
    assert code != 0
    assert '--title' in stderr
