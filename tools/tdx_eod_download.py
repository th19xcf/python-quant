# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/daily_update.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""通达信盘后日线下载：启动/接管 TdxW → 盘后数据下载 → 等待完成 → 校验落盘。

设计要点
- 触发走通达信功能键 ``.933``（盘后数据下载）：先投递点号唤起“键盘精灵”，
  再把搜索词写成 ``.933`` 并回车打开对话框。全部按键用窗口消息投递——实测
  SendInput 在计划任务/受限进程里返回 0 且不报错，注入式按键不可用。
- 对话框是标准 Win32 控件，全部用窗口消息驱动，不依赖坐标点击。
- 完成判定不依赖窗口是否关闭：按钮由“取消下载”回退为“开始下载”且状态文字出现
  “下载完毕.”才算完成；随后以 H 盘 lday 的末根交易日做落盘校验（同日重复下载时
  通达信不重写文件，此时以探针末根全部等于目标日为准）。
- 失败必须显式：任何阶段失败都会写 ``work/logs/tdx_eod_download_YYYYMMDD.json``
  （status=failed + failed_phase + error）并以非 0 退出；日更会读取该状态提前失败。

用法
    python tools/tdx_eod_download.py                  # 15:45 触发下载并校验
    python tools/tdx_eod_download.py --verify-only    # 16:30 只校验（不碰界面）
    python tools/tdx_eod_download.py --skip-open      # 对话框已打开时驱动并校验
    python tools/tdx_eod_download.py --expect-date 20261201 --dry-run

退出码：0 成功；1 失败；2 环境/前置条件不满足。
"""
from __future__ import annotations

import argparse
import ctypes
import ctypes.wintypes as wt
import datetime as dt
import json
import os
import struct
import subprocess
import sys
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
LOG_DIR = PROJECT_ROOT / 'work' / 'logs'
TDX_EXE_NAME = 'TdxW.exe'
TDX_MAIN_CLASS = 'TdxW_MainFrame_Class'

SHOW_WINDOW_RESTORE = 9
WM_COMMAND = 0x0111
WM_CLOSE = 0x0010
BM_CLICK = 0x00F5
BM_GETCHECK = 0x00F0
BM_SETCHECK = 0x00F1
BST_CHECKED = 1
BN_CLICKED = 0
PBM_GETPOS = 0x0408
TCM_GETCURSEL = 0x130B

# 盘后数据下载对话框控件 ID（探针实测，中信证券至信新版 V9.28）
CTRL_TAB = 32954
CTRL_CHECK_DAILY = 1424
CTRL_CHECK_ALL_A = 1420
CTRL_BUTTON_START = 1
CTRL_BUTTON_CLOSE = 2

# 键盘精灵（#32770，标题 Tdx）的搜索框与结果列表控件 ID（探针实测）
WIZARD_EDIT_ID = 1024
WIZARD_LIST_ID = 1026

DAY_RECORD_BYTES = 32

# 消息驱动输入：SendInput 在计划任务/受限进程里会静默失败（返回 0，无报错），
# 改为向目标窗口投递按键消息，不依赖前台锁，也不会被注入拦截。
WM_KEYDOWN = 0x0100
WM_KEYUP = 0x0101
WM_CHAR = 0x0102
WM_SETTEXT = 0x000C
WM_MDIGETACTIVE = 0x0229
EN_CHANGE = 0x0300
LB_GETCOUNT = 0x018B
LB_GETTEXT = 0x0189
LB_GETTEXTLEN = 0x018A
LB_SETCURSEL = 0x0186
VK_OEM_PERIOD = 0xBE
VK_RETURN = 0x0D
#: 盘后数据下载的功能键（点号 + 933）：先按点号打开键盘精灵，再按 933 定位功能项。
EOD_HOTKEY_TEXT = '.933'
EOD_HOTKEY_LABEL = '盘后数据下载'

user32 = ctypes.windll.user32
kernel32 = ctypes.windll.kernel32

EnumWindowsProc = ctypes.WINFUNCTYPE(wt.BOOL, wt.HWND, wt.LPARAM)
EnumChildProc = ctypes.WINFUNCTYPE(wt.BOOL, wt.HWND, wt.LPARAM)


class PhaseError(RuntimeError):
    """带阶段名的失败，便于状态文件定位。"""

    def __init__(self, phase: str, message: str) -> None:
        super().__init__(message)
        self.phase = phase


# ----------------------------------------------------------------------
# 基础 Win32 封装
# ----------------------------------------------------------------------
def _window_text(hwnd: int) -> str:
    n = user32.GetWindowTextLengthW(hwnd)
    if n <= 0:
        return ''
    buf = ctypes.create_unicode_buffer(n + 1)
    user32.GetWindowTextW(hwnd, buf, n + 1)
    return buf.value


def _class_name(hwnd: int) -> str:
    buf = ctypes.create_unicode_buffer(256)
    user32.GetClassNameW(hwnd, buf, 256)
    return buf.value


def _pid_of(hwnd: int) -> int:
    pid = wt.DWORD()
    user32.GetWindowThreadProcessId(hwnd, ctypes.byref(pid))
    return int(pid.value)


def _top_windows(pid: int | None = None) -> list[dict]:
    rows: list[dict] = []

    def cb(hwnd, _l):
        if not user32.IsWindowVisible(hwnd):
            return True
        owner = _pid_of(hwnd)
        if pid is not None and owner != pid:
            return True
        rows.append({'hwnd': hwnd, 'pid': owner, 'title': _window_text(hwnd),
                     'class': _class_name(hwnd)})
        return True

    user32.EnumWindows(EnumWindowsProc(cb), 0)
    return rows


def _children(hwnd: int) -> list[int]:
    rows: list[int] = []

    def cb(h, _l):
        rows.append(h)
        return True

    user32.EnumChildWindows(hwnd, EnumChildProc(cb), 0)
    return rows


def _find_child(dlg: int, *, text: str | None = None, ctrl_id: int | None = None) -> int:
    for h in _children(dlg):
        if ctrl_id is not None and user32.GetDlgCtrlID(h) == ctrl_id:
            return h
        if text is not None and _window_text(h) == text:
            return h
    return 0


def _find_main_window() -> int:
    hwnd = user32.FindWindowW(TDX_MAIN_CLASS, None)
    if hwnd:
        return int(hwnd)
    for row in _top_windows():
        if '至信' in row['title'] and 'TdxW' in row['class']:
            return int(row['hwnd'])
    for row in _top_windows():
        if '至信' in row['title']:
            return int(row['hwnd'])
    return 0


def _find_dialog(pid: int | None = None) -> int:
    hwnd = user32.FindWindowW(None, '盘后数据下载')
    if hwnd and (pid is None or _pid_of(hwnd) == pid):
        return int(hwnd)
    for row in _top_windows(pid):
        if row['title'] == '盘后数据下载':
            return int(row['hwnd'])
    return 0


def _force_foreground(hwnd: int) -> bool:
    """AttachThreadInput 抢占前台；Windows 前台锁下比裸 SetForegroundWindow 可靠。"""
    user32.ShowWindow(hwnd, SHOW_WINDOW_RESTORE)
    fg = user32.GetForegroundWindow()
    tid_fg = user32.GetWindowThreadProcessId(fg, None)
    tid_self = kernel32.GetCurrentThreadId()
    attached = bool(user32.AttachThreadInput(tid_self, tid_fg, True))
    user32.SetForegroundWindow(hwnd)
    user32.BringWindowToTop(hwnd)
    if attached:
        user32.AttachThreadInput(tid_self, tid_fg, False)
    time.sleep(0.4)
    return user32.GetForegroundWindow() == hwnd


# ----------------------------------------------------------------------
# 消息驱动按键（SendInput 在计划任务里返回 0 且不报错，实测不可用）
# ----------------------------------------------------------------------
class _GUITHREADINFO(ctypes.Structure):
    _fields_ = [('cbSize', wt.DWORD), ('flags', wt.DWORD), ('hwndActive', wt.HWND),
                ('hwndFocus', wt.HWND), ('hwndCapture', wt.HWND),
                ('hwndMenuOwner', wt.HWND), ('hwndMoveSize', wt.HWND),
                ('hwndCaret', wt.HWND), ('rcCaret', wt.RECT)]


def _gui_focus(hwnd: int) -> int:
    """取窗口所在线程的焦点句柄；该线程不在前台时返回 0。"""
    tid = user32.GetWindowThreadProcessId(hwnd, None)
    info = _GUITHREADINFO()
    info.cbSize = ctypes.sizeof(_GUITHREADINFO)
    user32.GetGUIThreadInfo(tid, ctypes.byref(info))
    return int(info.hwndFocus or info.hwndActive or 0)


def _post_key(hwnd: int, vk: int, char: int = 0) -> None:
    """向窗口投递一次按键（KEYDOWN + CHAR + KEYUP）。"""
    scan = user32.MapVirtualKeyW(vk, 0)
    lp = 1 | (scan << 16)
    user32.PostMessageW(hwnd, WM_KEYDOWN, vk, lp)
    if char:
        user32.PostMessageW(hwnd, WM_CHAR, char, lp)
    user32.PostMessageW(hwnd, WM_KEYUP, vk, lp | (1 << 30) | (1 << 31))


def _first_descendant(hwnd: int, class_name: str) -> int:
    for h in _children(hwnd):
        if _class_name(h) == class_name:
            return h
    return 0


def _mdi_client(main: int) -> int:
    for h in _children(main):
        if _class_name(h) == 'MDIClient':
            return h
    return 0


def _active_view(main: int) -> int:
    """当前活动 MDI 子窗（主窗口标题即它的标题）。"""
    mdi = _mdi_client(main)
    if not mdi:
        return 0
    return int(user32.SendMessageW(mdi, WM_MDIGETACTIVE, 0, 0))


def _quote_view_handle(main: int) -> int:
    mdi = _mdi_client(main)
    if not mdi:
        return 0
    for frame in _children(mdi):
        if _window_text(frame).startswith('行情报价'):
            return _first_descendant(frame, 'AfxFrameOrView100') or frame
    return 0


def _key_targets(main: int) -> list[tuple[int, str]]:
    """按优先级列出能接收按键消息的窗口：(句柄, 来源)。

    只接受通达信自有视图窗口：刚启动时焦点可能落在 OimeTsfNotifyWindow / IME
    等系统窗口上，向它们投递按键不会产生任何效果。
    """

    def usable(hwnd: int) -> bool:
        cls = _class_name(hwnd)
        return bool(cls) and not cls.startswith('Chrome_') and (
            cls.startswith('Afx') or cls == TDX_MAIN_CLASS)

    targets: list[tuple[int, str]] = []
    focus = _gui_focus(main)
    if focus and usable(focus):
        targets.append((focus, f'焦点 {_class_name(focus)}'))
    quote = _quote_view_handle(main)
    if quote and all(quote != h for h, _ in targets):
        targets.append((quote, f'行情报价视图 {_class_name(quote)}'))
    active = _active_view(main)
    if active:
        view = _first_descendant(active, 'AfxFrameOrView100') or active
        if usable(view) and all(view != h for h, _ in targets):
            targets.append((view, f'活动视图 {_class_name(view)}'))
    if all(main != h for h, _ in targets):
        targets.append((main, f'主窗口 {_class_name(main)}'))
    return targets


def _find_wizard(pid: int) -> int:
    for row in _top_windows(pid):
        if row['title'] in ('Tdx', '键盘精灵'):
            return int(row['hwnd'])
    return 0


def _wizard_list(lb: int) -> tuple[int, list[str]]:
    count = int(user32.SendMessageW(lb, LB_GETCOUNT, 0, 0))
    items: list[str] = []
    for i in range(count):
        n = int(user32.SendMessageW(lb, LB_GETTEXTLEN, i, 0))
        buf = ctypes.create_unicode_buffer(max(n, 0) + 1)
        user32.SendMessageW(lb, LB_GETTEXT, i, buf)
        items.append(buf.value)
    return count, items


# ----------------------------------------------------------------------
# 启动 / 弹窗处理 / 打开对话框
# ----------------------------------------------------------------------
def _view_ready(main: int) -> bool:
    """行情视图窗口是否已创建（刚启动时主窗口先出现、视图随后才建好）。"""
    for h in _children(main):
        if _class_name(h) == 'AfxFrameOrView100' and user32.IsWindowVisible(h):
            return True
    return False


def _wait_view_ready(main: int, timeout: float) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if _view_ready(main):
            return True
        time.sleep(0.5)
    return False


def ensure_tdx(home: Path, timeout: float) -> tuple[int, int, list[str]]:
    """返回 (主窗口, pid, 动作记录)。"""
    actions: list[str] = []
    hwnd = _find_main_window()
    if hwnd:
        actions.append(f'复用已运行 TdxW pid={_pid_of(hwnd)}')
        if _wait_view_ready(hwnd, 10.0):
            actions.append('行情视图就绪')
        return hwnd, _pid_of(hwnd), actions
    exe = home / TDX_EXE_NAME
    if not exe.is_file():
        raise PhaseError('launch', f'通达信主程序不存在：{exe}')
    subprocess.Popen([str(exe)], cwd=str(home))
    actions.append(f'启动 {exe}')
    deadline = time.time() + timeout
    while time.time() < deadline:
        hwnd = _find_main_window()
        if hwnd:
            actions.append('主窗口就绪')
            if _wait_view_ready(hwnd, 30.0):
                actions.append('行情视图就绪')
            time.sleep(1.0)
            return hwnd, _pid_of(hwnd), actions
        time.sleep(1.0)
    raise PhaseError('launch', f'启动后 {timeout:.0f}s 内未出现通达信主窗口')


def dismiss_popups(pid: int, timeout: float = 20.0) -> list[str]:
    """关闭“通告”等启动弹窗；遇到登录/更新类无法自动处理的弹窗直接报错。"""
    actions: list[str] = []
    deadline = time.time() + timeout
    while time.time() < deadline:
        pending = False
        for row in _top_windows(pid):
            title = row['title']
            if not title:
                continue
            if '通告' in title:
                user32.PostMessageW(row['hwnd'], WM_CLOSE, 0, 0)
                actions.append(f'关闭弹窗：{title}')
                pending = True
                time.sleep(0.6)
            elif any(key in title for key in ('更新', '升级')):
                clicked = _dismiss_dialog_by_text(row['hwnd'], ('以后再说', '暂不更新', '取消', '关闭', '稍后'))
                if clicked:
                    actions.append(f'关闭更新弹窗：{title}（{clicked}）')
                else:
                    raise PhaseError('popup', f'检测到更新弹窗但找不到关闭按钮：{title}')
                pending = True
            elif '登录' in title:
                raise PhaseError('popup', f'检测到登录弹窗，需人工登录：{title}')
        if not pending:
            return actions
    raise PhaseError('popup', f'{timeout:.0f}s 内弹窗仍未处理完')


def _dismiss_dialog_by_text(dlg: int, labels: tuple[str, ...]) -> str:
    for h in _children(dlg):
        label = _window_text(h)
        if label in labels:
            user32.SendMessageW(h, BM_CLICK, 0, 0)
            return label
    user32.PostMessageW(dlg, WM_CLOSE, 0, 0)
    return 'WM_CLOSE'


def _try_open_wizard(main: int, timeout: float, info: dict) -> int:
    """轮流向候选窗口投递点号键，出现键盘精灵即返回；超时返回 0。

    通达信刚启动时视图尚未初始化，单轮投递会落空，故按 0.8s 间隔多轮重试。
    """
    pid = _pid_of(main)
    wizard = _find_wizard(pid)
    if wizard:
        return wizard
    deadline = time.time() + timeout
    while time.time() < deadline:
        targets = _key_targets(main)
        info['focus'] = targets[0][1] if targets else ''
        for hwnd, source in targets:
            info['target'] = f'{hwnd}（{source}）'
            _post_key(hwnd, VK_OEM_PERIOD, ord('.'))
            wait_end = min(deadline, time.time() + 2.0)
            while time.time() < wait_end:
                wizard = _find_wizard(pid)
                if wizard:
                    info['actions'].append(f'向 {source} 投递点号后出现键盘精灵')
                    return wizard
                time.sleep(0.25)
        time.sleep(0.8)
    return 0


def _close_blocking_view(main: int, info: dict) -> bool:
    """活动视图是 webview（分析图表/系统页面）时，键盘会被页面吞掉，关闭它退回行情报价。"""
    active = _active_view(main)
    if not active:
        return False
    title = _window_text(active)
    info['active_view'] = f'{title}（{_class_name(active)}）'
    if title.startswith('行情报价'):
        return False
    user32.PostMessageW(active, WM_CLOSE, 0, 0)
    time.sleep(1.2)
    _force_foreground(main)
    info['actions'].append(f'关闭吞键的 webview 视图：{title}')
    return True


def open_download_dialog(main: int, timeout: float = 20.0) -> tuple[int, dict]:
    """消息驱动打开“盘后数据下载”：投递点号 → 键盘精灵写入 .933 → 回车。

    .933 是该版本“盘后数据下载”的功能键：点号先唤起键盘精灵，933 定位功能项。
    实测 SendInput 在计划任务/受限进程里返回 0 且无报错，故全程用 PostMessage；
    消息投递不依赖前台锁，只要能定位到接收按键的视图窗口即可。
    """
    pid = _pid_of(main)
    dlg = _find_dialog(pid)
    if dlg:
        return dlg, {'reused': True, 'actions': ['复用已打开的“盘后数据下载”对话框']}

    info: dict = {'focus': '', 'target': '', 'wizard': 0, 'list_count': 0,
                  'list_items': [], 'active_view': '', 'actions': []}
    foreground = _force_foreground(main)
    info['actions'].append('切前台：' + ('成功' if foreground else '失败（消息投递不依赖前台）'))

    wizard = _try_open_wizard(main, timeout, info)
    if not wizard and _close_blocking_view(main, info):
        wizard = _try_open_wizard(main, timeout, info)
    if not wizard:
        raise PhaseError(
            'open_dialog',
            '投递点号后未出现键盘精灵；焦点=' + (info['focus'] or '未知') +
            '，活动视图=' + (info['active_view'] or '未知') +
            '，已尝试=' + ' / '.join(info['actions']))

    edit = _find_child(wizard, ctrl_id=WIZARD_EDIT_ID)
    lb = _find_child(wizard, ctrl_id=WIZARD_LIST_ID)
    if not edit or not lb:
        user32.PostMessageW(wizard, WM_CLOSE, 0, 0)
        raise PhaseError('open_dialog', f'键盘精灵缺少搜索框/结果列表（edit={edit} list={lb}）')

    # 程序化改写搜索词并补发 EN_CHANGE：键盘精灵据此刷新结果列表（实测有效）
    user32.SendMessageW(edit, WM_SETTEXT, 0, EOD_HOTKEY_TEXT)
    user32.SendMessageW(wizard, WM_COMMAND,
                        (EN_CHANGE << 16) | user32.GetDlgCtrlID(edit), edit)
    deadline = time.time() + 3.0
    count, items = 0, []
    while time.time() < deadline:
        count, items = _wizard_list(lb)
        if any(EOD_HOTKEY_LABEL in v for v in items):
            break
        time.sleep(0.3)
    info['list_count'] = count
    info['list_items'] = items[:5]
    hit = next((i for i, v in enumerate(items) if EOD_HOTKEY_LABEL in v), -1)
    if hit < 0:
        user32.PostMessageW(wizard, WM_CLOSE, 0, 0)
        raise PhaseError(
            'open_dialog',
            f'键盘精灵里 {EOD_HOTKEY_TEXT} 未匹配到“{EOD_HOTKEY_LABEL}”（{count} 项：{items[:3]}）')

    user32.SendMessageW(lb, LB_SETCURSEL, hit, 0)
    for _ in range(3):
        _post_key(edit, VK_RETURN, 0x0D)
        wait_end = time.time() + 4.0
        while time.time() < wait_end:
            dlg = _find_dialog(pid)
            if dlg:
                info['wizard'] = wizard
                info['actions'].append(f'键盘精灵命中第 {hit} 项后回车打开对话框')
                return dlg, info
            time.sleep(0.3)
        user32.SendMessageW(lb, LB_SETCURSEL, hit, 0)
    user32.PostMessageW(wizard, WM_CLOSE, 0, 0)
    raise PhaseError(
        'open_dialog',
        f'键盘精灵已匹配“{EOD_HOTKEY_LABEL}”（{info["list_items"][:1]}）但回车未打开对话框')


# ----------------------------------------------------------------------
# 驱动对话框
# ----------------------------------------------------------------------
def _ensure_checked(dlg: int, hwnd: int) -> None:
    if hwnd and user32.SendMessageW(hwnd, BM_GETCHECK, 0, 0) != BST_CHECKED:
        user32.SendMessageW(hwnd, BM_SETCHECK, BST_CHECKED, 0)
        user32.SendMessageW(dlg, WM_COMMAND,
                            (BN_CLICKED << 16) | user32.GetDlgCtrlID(hwnd), hwnd)


def _static_texts(dlg: int) -> list[str]:
    return [t for h in _children(dlg) if _class_name(h) == 'Static'
            for t in (_window_text(h),) if t.strip()]


def _status_text(dlg: int) -> str:
    """取对话框底部的短状态文字（“正在下载…”/“下载完毕.”），排除超长说明段。"""
    texts = _static_texts(dlg)
    for candidate in reversed(texts):
        text = candidate.strip()
        if len(text) > 40:
            continue
        if any(key in text for key in ('下载', '请选择', '失败', '错误', '连接')):
            return text
    return ''


def _prepare_dialog(dlg: int) -> tuple[dict, int]:
    """锁定日线页与两个勾选项，返回 (信息, 开始按钮句柄)。

    不改写日期段：该对话框的 DatePick32 控件在收到程序化 DTM 消息时会让
    TdxW 在 COMCTL32 里访问越界崩溃（实测多次复现），而对话框打开时日期段
    默认就是目标交易日；日期是否正确最终由 lday 落盘校验兜底。
    """
    info: dict = {'tab_index': None, 'date_from': 'default', 'date_to': 'default',
                  'progress_samples': [], 'status_final': ''}
    deadline = time.time() + 20.0
    tab = start = daily = all_a = 0
    while time.time() < deadline:
        tab = user32.GetDlgItem(dlg, CTRL_TAB)
        start = _find_child(dlg, text='开始下载', ctrl_id=CTRL_BUTTON_START)
        daily = _find_child(dlg, text='日线和实时行情数据', ctrl_id=CTRL_CHECK_DAILY)
        all_a = _find_child(dlg, text='下载所有A股类品种的日线数据', ctrl_id=CTRL_CHECK_ALL_A)
        if start and daily and all_a:
            break
        time.sleep(0.4)
    if not start or not daily or not all_a:
        raise PhaseError(
            'trigger',
            f'下载对话框控件未就绪（开始={start} 日线勾选={daily} 全部A={all_a}）')
    time.sleep(0.5)
    if tab:
        info['tab_index'] = int(user32.SendMessageW(tab, TCM_GETCURSEL, 0, 0))
        if info['tab_index'] != 0:
            raise PhaseError('trigger', f'下载对话框当前不在“沪深京日线”页（tab={info["tab_index"]}）')

    _ensure_checked(dlg, daily)
    _ensure_checked(dlg, all_a)
    # 勾选会重建部分控件，重新取一次开始按钮
    start = _find_child(dlg, text='开始下载', ctrl_id=CTRL_BUTTON_START) or start
    return info, start


def _wait_for_download(dlg: int, start: int, timeout: float, info: dict) -> dict:
    """轮询按钮/状态文字，直到“下载完毕.”或超时。"""
    deadline = time.time() + timeout
    last_progress = None
    stopped_at = None
    while time.time() < deadline:
        label = _window_text(start)
        status = _status_text(dlg)
        progress = user32.SendMessageW(user32.GetDlgItem(dlg, 501), PBM_GETPOS, 0, 0)
        if progress != last_progress:
            info['progress_samples'].append(progress)
            last_progress = progress
        if any(key in status for key in ('失败', '错误', '无法连接', '未连接')):
            raise PhaseError('wait', f'下载失败：{status}')
        if '下载完毕' in status and label != '取消下载':
            info['status_final'] = status
            return info
        if label == '开始下载' and '正在下载' not in status:
            # 按钮已回退但状态文字还没刷新：给 15s 宽限，避免误报中断。
            if stopped_at is None:
                stopped_at = time.time()
            elif time.time() - stopped_at > 15:
                raise PhaseError('wait', f'下载中断，状态为“{status or "未知"}”')
        else:
            stopped_at = None
        time.sleep(2.0)

    cancel = _find_child(dlg, text='取消下载')
    if cancel:
        user32.SendMessageW(cancel, BM_CLICK, 0, 0)
    raise PhaseError('wait', f'下载 {timeout:.0f}s 未完成，已尝试取消')


def drive_dialog(dlg: int, timeout: float) -> dict:
    """勾选日线+全部A股、开始下载并等待完成（日期沿用对话框默认当日）。"""
    info, start = _prepare_dialog(dlg)
    user32.SendMessageW(start, BM_CLICK, 0, 0)

    deadline = time.time() + 30
    while time.time() < deadline:
        label = _window_text(start)
        status = _status_text(dlg)
        if '取消下载' in label or '正在下载' in status:
            return _wait_for_download(dlg, start, timeout, info)
        if '请选择下载项' in status:
            raise PhaseError('trigger', '开始下载被拒：请选择下载项（勾选项未生效）')
        time.sleep(0.5)
    raise PhaseError('trigger', '点击开始下载后 30s 内未进入下载状态')


def close_dialog(dlg: int) -> None:
    """关闭下载对话框。

    实测在部分状态下 BM_CLICK“关闭”按钮会让 TdxW 在 COMCTL32 里崩溃，
    WM_CLOSE 走同一条关闭路径但稳定得多。
    """
    user32.PostMessageW(dlg, WM_CLOSE, 0, 0)


# ----------------------------------------------------------------------
# 落盘校验
# ----------------------------------------------------------------------
def _last_record_date(path: Path) -> dt.date | None:
    try:
        size = path.stat().st_size
        if size < DAY_RECORD_BYTES:
            return None
        with path.open('rb') as fh:
            fh.seek(size - DAY_RECORD_BYTES)
            raw = fh.read(DAY_RECORD_BYTES)
    except OSError:
        return None
    value = struct.unpack('<I', raw[:4])[0]
    try:
        return dt.datetime.strptime(str(value), '%Y%m%d').date()
    except ValueError:
        return None


def scan_day_files(home: Path, since: dt.datetime) -> dict:
    lday_roots = {market: home / 'vipdoc' / market / 'lday' for market in ('sh', 'sz', 'bj')}
    total = 0
    updated = 0
    newest = None
    samples: dict[str, list[dict]] = {market: [] for market in lday_roots}
    for market, root in lday_roots.items():
        if not root.is_dir():
            continue
        for entry in os.scandir(root):
            if not entry.name.endswith('.day'):
                continue
            total += 1
            try:
                mtime = dt.datetime.fromtimestamp(entry.stat().st_mtime)
            except OSError:
                continue
            if newest is None or mtime > newest:
                newest = mtime
            if mtime >= since:
                updated += 1
                if len(samples[market]) < 5:
                    last = _last_record_date(Path(entry.path))
                    samples[market].append({'code': entry.name, 'mtime': mtime.isoformat(timespec='seconds'),
                                            'last_record': str(last) if last else None})
    return {'total': total, 'updated': updated, 'newest_mtime': newest, 'samples': samples}


def verify_landing(home: Path, since: dt.datetime, expected: dt.date,
                   min_updated: int) -> dict:
    scan = scan_day_files(home, since)
    probes = {}
    for market, code in (('sh', '600000'), ('sz', '000001'), ('sh', '000001'), ('sz', '399001')):
        path = home / 'vipdoc' / market / 'lday' / f'{market}{code}.day'
        if path.is_file():
            probes[f'{market}{code}'] = str(_last_record_date(path) or '')
    problems: list[str] = []
    if not probes:
        problems.append(f'找不到探针日线文件（{home}/vipdoc/*/lday）')
    for name, last in probes.items():
        if last != str(expected):
            problems.append(f'{name} 末根 {last or "缺失"} != {expected}')
    updated_samples = [row for rows in scan['samples'].values() for row in rows]
    for row in updated_samples:
        if row['last_record'] != str(expected):
            problems.append(f'{row["code"]} 末根 {row["last_record"]} != {expected}')
    if scan['updated'] >= min_updated:
        pass
    elif scan['updated'] == 0:
        # 通达信对“已是最新”的数据不会重写 .day（同日重复下载实测 0 件更新）。
        # 此时探针末根已全部等于目标交易日，说明落盘完整，不再强求 mtime。
        scan['reused_existing'] = True
    else:
        problems.append(f'更新文件数 {scan["updated"]} < 阈值 {min_updated}')
    scan['probes'] = probes
    scan['expected'] = str(expected)
    scan['problems'] = problems
    scan['ok'] = not problems
    return scan


# ----------------------------------------------------------------------
# 状态落盘
# ----------------------------------------------------------------------
def _write_status(payload: dict) -> Path:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    path = LOG_DIR / f'tdx_eod_download_{payload["trade_date"].replace("-", "")}.json'
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding='utf-8')
    human = LOG_DIR / f'tdx_eod_download_{payload["trade_date"].replace("-", "")}.log'
    with human.open('a', encoding='utf-8') as fh:
        line = (f'[{payload.get("finished_at") or "-"}] status={payload.get("status")} '
                f'phase={payload.get("failed_phase") or "-"} '
                f'updated={payload.get("updated_files")} error={payload.get("error") or "-"}\n')
        fh.write(line)
    return path


# ----------------------------------------------------------------------
# 主流程
# ----------------------------------------------------------------------
def _default_trade_day(now: dt.date) -> dt.date:
    day = now
    while day.weekday() >= 5:
        day -= dt.timedelta(days=1)
    return day


def run(args: argparse.Namespace) -> int:
    started_at = dt.datetime.now()
    trade_day = (dt.datetime.strptime(args.expect_date, '%Y%m%d').date()
                 if args.expect_date else _default_trade_day(started_at.date()))
    payload: dict = {
        'task': 'tdx_eod_download',
        'trade_date': str(trade_day),
        'status': 'failed',
        'started_at': started_at.isoformat(timespec='seconds'),
        'finished_at': None,
        'duration_seconds': None,
        'mode': 'verify_only' if args.verify_only else 'download',
        'phases': {},
        'failed_phase': None,
        'error': None,
        'updated_files': None,
        'total_files': None,
        'expected_trade_date': str(trade_day),
    }

    if args.verify_only:
        since = (dt.datetime.combine(trade_day, dt.time(15, 45))
                 if not args.since else dt.datetime.fromisoformat(args.since))
        scan = verify_landing(args.home, since, trade_day, args.min_updated)
        payload.update({
            'phases': {'verify': {'ok': scan['ok'], 'since': since.isoformat(timespec='seconds'),
                                  'problems': scan['problems']}},
            'updated_files': scan['updated'],
            'total_files': scan['total'],
            'samples': scan['samples'],
            'probes': scan['probes'],
            'status': 'ok' if scan['ok'] else 'failed',
            'failed_phase': None if scan['ok'] else 'verify',
            'error': None if scan['ok'] else '；'.join(scan['problems'][:4]),
        })
        return _finish(payload, 0 if scan['ok'] else 1)

    dlg = 0
    download_started = None
    download_finished = None
    try:
        main, pid, actions = ensure_tdx(args.home, args.launch_timeout)
        payload['phases']['launch'] = {'ok': True, 'actions': actions, 'pid': pid}
        payload['phases']['popup'] = {'ok': True, 'actions': dismiss_popups(pid)}
        if args.skip_open:
            dlg = _find_dialog(pid)
            if not dlg:
                raise PhaseError('open_dialog', '--skip-open 指定跳过打开，但当前没有“盘后数据下载”窗口')
            payload['phases']['open_dialog'] = {'ok': True, 'hwnd': dlg}
        else:
            if args.force_open and _find_dialog(pid):
                close_dialog(_find_dialog(pid))
                time.sleep(0.8)
            dlg, open_info = open_download_dialog(main, timeout=args.open_timeout)
            payload['phases']['open_dialog'] = {'ok': True, 'hwnd': dlg, **open_info}

        download_started = dt.datetime.now()
        info = drive_dialog(dlg, args.timeout)
        download_finished = dt.datetime.now()
        payload['phases']['trigger'] = {'ok': True, 'date_from': info['date_from'],
                                        'date_to': info['date_to'], 'tab_index': info['tab_index']}
        payload['phases']['wait'] = {
            'ok': True,
            'duration_seconds': round((download_finished - download_started).total_seconds(), 1),
            'status_text': info['status_final'],
            'progress_samples': info['progress_samples'][:20],
        }
        close_dialog(dlg)

        scan = verify_landing(args.home, download_started - dt.timedelta(seconds=10),
                              trade_day, args.min_updated)
        payload.update({
            'updated_files': scan['updated'],
            'total_files': scan['total'],
            'samples': scan['samples'],
            'probes': scan['probes'],
        })
        payload['phases']['verify'] = {'ok': scan['ok'], 'problems': scan['problems']}
        if not scan['ok']:
            raise PhaseError('verify', '；'.join(scan['problems'][:4]))
        payload['status'] = 'ok'
        return _finish(payload, 0)
    except PhaseError as exc:
        payload['failed_phase'] = exc.phase
        payload['error'] = str(exc)
        payload['status'] = 'failed'
        if dlg:
            try:
                close_dialog(dlg)
            except Exception as close_exc:  # noqa: BLE001 - 收尾失败不掩盖主因
                print(f'[tdx] 关闭对话框失败：{close_exc}', file=sys.stderr)
        return _finish(payload, 1)
    except Exception as exc:  # noqa: BLE001 - 任何异常都要落盘且非静默
        payload['failed_phase'] = payload.get('failed_phase') or 'unexpected'
        payload['error'] = f'{type(exc).__name__}: {exc}'
        return _finish(payload, 1)


def _finish(payload: dict, code: int) -> int:
    finished = dt.datetime.now()
    payload['finished_at'] = finished.isoformat(timespec='seconds')
    started = dt.datetime.fromisoformat(payload['started_at'])
    payload['duration_seconds'] = round((finished - started).total_seconds(), 1)
    path = _write_status(payload)
    print(json.dumps({k: payload.get(k) for k in
                      ('status', 'trade_date', 'mode', 'updated_files', 'total_files',
                       'failed_phase', 'error', 'duration_seconds')}, ensure_ascii=False))
    print(f'[tdx] status_file={path}')
    return code


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description='通达信盘后日线下载 + 落盘校验')
    parser.add_argument('--home', type=Path, default=None,
                        help='通达信安装目录（默认按 QUANT_TDX_ROOT / DATA__TDX_DATA_PATH 解析）')
    parser.add_argument('--expect-date', default=None,
                        help='目标交易日 YYYYMMDD（默认今天，周末回退到周五）')
    parser.add_argument('--verify-only', action='store_true',
                        help='只校验落盘，不启动/操作通达信')
    parser.add_argument('--since', default=None,
                        help='verify-only 的 mtime 下限（默认目标日 15:45），ISO 格式')
    parser.add_argument('--timeout', type=float, default=900.0, help='下载等待上限秒数')
    parser.add_argument('--open-timeout', type=float, default=20.0, help='打开对话框上限秒数')
    parser.add_argument('--launch-timeout', type=float, default=180.0, help='启动 TDX 上限秒数')
    parser.add_argument('--min-updated', type=int, default=3000,
                        help='判定成功所需的最少更新文件数')
    parser.add_argument('--skip-open', action='store_true',
                        help='对话框已打开时跳过键盘打开步骤（验证/重试）')
    parser.add_argument('--force-open', action='store_true',
                        help='打开前先关闭已存在的下载对话框')
    args = parser.parse_args(argv)
    if args.home is None:
        from src.utils.config import resolve_tdx_install_dir  # noqa: PLC0415

        args.home = resolve_tdx_install_dir()
    return args


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    if not args.home.is_dir():
        print(f'[tdx] 通达信目录不存在：{args.home}', file=sys.stderr)
        return 2
    return run(args)


if __name__ == '__main__':
    raise SystemExit(main())
