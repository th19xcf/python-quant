"""板块成分导航上下文：中间切换、首尾边界、恢复默认（不依赖 Qt）。"""

from __future__ import annotations

from src.ui.sector.navigation import SectorNavContext

_MEMBERS = [
    ('600000.SH', '浦发银行'),
    ('000001.SZ', '平安银行'),
    ('600519.SH', '贵州茅台'),
    ('300750.SZ', '宁德时代'),
]


def _context(code: str) -> SectorNavContext:
    return SectorNavContext.from_members(_MEMBERS, code)


def test_middle_moves_within_member_order():
    context = _context('000001.SZ')

    assert context.index == 1
    assert context.target('prev') == ('600000.SH', '浦发银行')
    assert context.target('next') == ('600519.SH', '贵州茅台')
    # 顺序与弹窗表格一致：中间向前再向后回到同一只
    back = context.with_current(context.target('prev')[0]).with_current('000001.SZ')
    assert back.index == 1


def test_head_has_no_prev_and_tail_has_no_next_without_wrap():
    head = _context('600000.SH')
    tail = _context('300750.SZ')

    assert head.can_move('prev') is False
    assert head.target('prev') is None
    assert head.can_move('next') is True
    assert tail.can_move('next') is False
    assert tail.target('next') is None
    assert tail.can_move('prev') is True


def test_context_outside_members_is_cleared_by_caller():
    context = _context('600000.SH')
    outside = context.with_current('601318.SH')

    # 不在名单内：contains 为假，主窗口据此回退默认列表
    assert outside.contains('601318.SH') is False
    assert outside.can_move('prev') is False and outside.can_move('next') is False


def test_unsuffixed_code_and_duplicates_are_normalised():
    context = SectorNavContext.from_members(
        [('600000', '浦发银行'), ('600000.SH', '浦发银行'), ('000001.SZ', '平安银行')],
        '600000.SH')

    assert context.codes == ('600000', '000001.SZ')
    assert context.index == 0
    assert context.name_of('600000.SH') == '浦发银行'
