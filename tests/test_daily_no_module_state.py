"""AST 守卫：``tools/daily/`` 子包内禁止模块级可变状态与 ``global``。

依据 ``work/records/结构债拆分设计_2027-01-02.md`` §4.2：``runners`` 派发表不拆，
各步骤模块只导出 ``func(plan, args, state) -> (bool, str)`` 纯签名，禁止把跨步状态
改成模块级全局——一旦改成全局，``--dry-run`` 全绿而真实日更可能崩或静默跳过某步。

判定：模块级赋值只允许字面量常量（``str`` / ``int`` / ``float`` / ``bool`` / ``None``
/ ``bytes`` 及其 ``tuple``、``frozenset({...})``）；``dict`` / ``list`` / ``set`` 字面量、
推导式、以及任何计算式都必须显式登记进 ``ALLOWED`` 并写清理由。``global`` 一律禁止。
"""

from __future__ import annotations

import ast
import pathlib

import pytest

DAILY_DIR = pathlib.Path(__file__).resolve().parents[1] / 'tools' / 'daily'

#: 显式白名单：文件名 → 模块级名字 → 允许的理由（新增条目必须写清为什么不是字面量）。
ALLOWED: dict[str, dict[str, str]] = {
    'common.py': {
        'logger': '主文件 logger 的延迟引用（__getattr__ 转发 du.logger），只读；不搬一份是'
                  '为了让测试替身 du.logger 继续生效（M11）',
        'DAILY_LOG': '主文件路径常量的延迟引用（read_text 经 __getattr__ 转发 du.DAILY_LOG），'
                     '只读；该常量是测试打桩目标，写死一份会让替身失效',
        'STEP_PERIODIC_OUTPUTS': '主文件周期输出登记表的延迟引用（.get 转发），只读查表，M11 原样搬迁',
        'PERIODIC_MUST_WRITE': '主文件周期必写清单的延迟引用（__contains__ 转发），只读查表',
    },
    'stepspec.py': {
        'STEP_PARALLEL_POOLS': '两个 frozenset 求并集，只读（M1 原样搬迁）',
        'STEP_SHARED_MANIFEST_LOCKS': '只读查表：步骤 → 共享 manifest，建完即不再写入',
        'STEP_REQUIRED_MODULES': '只读查表：步骤 → 必需 SDK，建完即不再写入',
    },
    'runtime.py': {
        '_DETAIL_COUNT_PATTERNS': 'tuple 常量，元素是 re.compile 的不可变 Pattern',
        '_STEP_METRICS': 'threading.local：执行体要求的线程本地指标（设计 §1.3-2）',
        '_LOG_LOCK': 'threading.Lock：并行段 JSONL 整行写入锁（设计 §1.3-2）',
    },
    'report.py': {
        'WORK_LOG_DIR': '主文件路径常量的延迟引用（__truediv__ 转发 du.WORK_LOG_DIR），只读；'
                        '不搬一份 Path 是为了让测试替身 du.WORK_LOG_DIR 继续生效',
    },
    'steps_gates.py': {
        'ROOT': '主文件 ROOT 的延迟引用（__fspath__/__truediv__/属性转发 du.ROOT），只读；'
                '不搬一份 Path 是因为 __file__ 深度会变、且测试替身 du.ROOT 会失效',
        'QUALITY_GATE_REPORTS': 'ROOT 派生的主文件路径常量，同样按名转发 du.QUALITY_GATE_REPORTS',
        'CALENDAR_COVERAGE_GAPS_REL': 'ROOT 派生的主文件路径常量，同样按名转发',
    },
    'steps_quotes.py': {
        'ROOT': '主文件 ROOT 的延迟引用（M5 同一 _PathRef），只读；测试替身 du.ROOT 继续生效',
        'TAIL_GAP_REGISTRY_REL': '字符串常量的延迟引用（仍由主文件单点定义）：按名转发后'
                                 '替身 du.TAIL_GAP_REGISTRY_REL 依旧命中',
        'TDX_DOWNLOAD_STATUS_DIR': '`Path(__file__).parents[1]` 派生，搬进子包会落到 tools/，'
                                   '故按名转发 du.TDX_DOWNLOAD_STATUS_DIR（亦是测试打桩目标）',
        'CLOSE_CUTOFF': '收盘判定时刻 `dtime(15, 5)`，不可变的时间常量，M6 原样搬迁',
        'DIVIDEND_MONTHLY_TIMEOUT_S': '`3 * 3600` 计算式常量（秒数），不可变，M6 原样搬迁',
        'TDX_PREFLIGHT_PROBES': 'dict 只读查表：品类 → 预检样本，建完即不再写入（M6 原样搬迁）',
        'TDX_KIND_LABELS': 'dict 只读查表：品类 → 中文标签，建完即不再写入（M6 原样搬迁）',
        'AUX_BASIC_OUTPUTS': 'dict 只读查表：名录品类 → 产出文件对，建完即不再写入（M6 原样搬迁）',
        'logger': 'loguru logger 的延迟引用：按名转发 du.logger，测试用替身对象接管 .info/.warning',
        'LocalQuoteStore': '主文件 import 的行情存储类，按调用时转发 du.LocalQuoteStore（测试替身）',
        'daily_fill_workers': 'worker 数解析函数，按调用时转发 du.daily_fill_workers（测试替身）',
    },
    'steps_derived.py': {
        'ROOT': '主文件 ROOT 的延迟引用（M7 同一 _PathRef），只读；测试替身 du.ROOT 继续生效',
        'logger': 'loguru logger 的延迟引用：按名转发 du.logger，测试用替身对象接管 .info/.warning',
        'INDEX_VALUATION_CATCHUP_GRACE_DAYS': '`MONTH_END_PUBLISH_GRACE_DAYS` 的别名（src 里的'
                                              '不可变 int 常量），M7 原样搬迁，只读',
    },
    'steps_ops.py': {
        'ROOT': '主文件 ROOT 的延迟引用（M8 同一 _PathRef），只读；测试替身 du.ROOT 继续生效',
        'WORK_LOG_DIR': '主文件路径常量的延迟引用（测试打桩目标 du.WORK_LOG_DIR），只读',
        'TAIL_GAP_REGISTRY_REL': '字符串常量的延迟引用（仍由主文件单点定义）：按名转发后'
                                 '替身 du.TAIL_GAP_REGISTRY_REL 依旧命中',
        'logger': 'loguru logger 的延迟引用：按名转发 du.logger，测试用替身对象接管 .info/.warning',
        'SKIP_DIRS': 'set 只读查表：增量清点跳过的目录名，建完即不再写入（M8 原样搬迁）',
        'GATE_STALE_TABLE_TO_STEP': 'dict 只读查表：陈旧表 → 触发步骤，建完即不再写入（M8 原样搬迁）',
        '_COVERAGE_CACHE': 'dict 进程内缓存（按 parquet stat 失效），模块级唯一可变状态，'
                           '与主文件搬迁前同一写法（M8 原样搬迁）',
    },
    'steps_periodic.py': {
        'ROOT': '主文件 ROOT 的延迟引用（M9 同一 _PathRef），只读；测试替身 du.ROOT 继续生效',
    },
}

#: 一经出现即判违规的模块级字面量类型（均可原地写入）。
MUTABLE_LITERALS = (ast.Dict, ast.List, ast.Set, ast.ListComp, ast.DictComp, ast.SetComp)


def _daily_sources() -> list[tuple[str, str]]:
    """返回 ``tools/daily/*.py`` 的 ``(文件名, 源码)``，按文件名排序。"""
    return [(path.name, path.read_text(encoding='utf-8'))
            for path in sorted(DAILY_DIR.glob('*.py'))]


def _module_assigns(tree: ast.Module) -> list[tuple[str, ast.expr]]:
    """收集模块级简单名赋值 ``(名字, 右值)``。"""
    found: list[tuple[str, ast.expr]] = []
    for node in tree.body:
        if isinstance(node, ast.Assign):
            found.extend((target.id, node.value) for target in node.targets
                         if isinstance(target, ast.Name))
        elif (isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name)
              and node.value is not None):
            found.append((node.target.id, node.value))
    return found


def _is_literal_constant(value: ast.expr) -> bool:
    """右值是否只由字面量常量组成（``tuple`` / ``frozenset({...})`` 只读容器放行）。"""
    if isinstance(value, ast.Constant):
        return isinstance(value.value, (str, int, float, bool, bytes)) or value.value is None
    if isinstance(value, ast.Tuple):
        return all(_is_literal_constant(item) for item in value.elts)
    if isinstance(value, ast.UnaryOp) and isinstance(value.operand, ast.Constant):
        return True
    if (isinstance(value, ast.Call) and isinstance(value.func, ast.Name)
            and value.func.id == 'frozenset'):
        return all(_is_literal_constant(item) for arg in value.args for item in _flatten(arg))
    return False


def _flatten(arg: ast.expr) -> list[ast.expr]:
    """把 ``frozenset({...})`` 的容器参数摊平成元素列表。"""
    if isinstance(arg, (ast.Set, ast.Tuple, ast.List)):
        return list(arg.elts)
    return [arg]


def _violations(source: str, filename: str = '<source>') -> list[str]:
    """返回该源码的违规描述：模块级非字面量状态（未白名单）与任何 ``global``。"""
    tree = ast.parse(source, filename=filename)
    allowed = ALLOWED.get(filename, {})
    problems = [
        f'{filename}:{node.lineno} 出现 global 声明（禁止用全局持有跨步状态）'
        for node in ast.walk(tree) if isinstance(node, ast.Global)
    ]
    for name, value in _module_assigns(tree):
        if name in allowed:
            continue
        if isinstance(value, MUTABLE_LITERALS):
            problems.append(
                f'{filename} 模块级可变字面量 {name}（dict/list/set），'
                '应改为只读常量或登记进 ALLOWED')
        elif not _is_literal_constant(value) and name not in allowed:
            problems.append(
                f'{filename} 模块级非字面量状态 {name}，'
                '应改为只读常量或登记进 ALLOWED 并写明理由')
    return problems


def test_daily_subpackage_has_no_module_level_mutable_state() -> None:
    """``tools/daily/**`` 不得出现模块级可变状态（白名单外零容忍）。"""
    problems: list[str] = []
    for filename, source in _daily_sources():
        problems.extend(_violations(source, filename))
    assert not problems, '\n'.join(problems)


def test_allowlist_entries_all_used() -> None:
    """白名单不得腐烂：登记的名字必须在对应文件里真实存在且确实非字面量。"""
    stale: list[str] = []
    for filename, allowed in ALLOWED.items():
        source = dict(_daily_sources()).get(filename)
        assert source is not None, f'白名单指向不存在的文件：{filename}'
        assigns = dict(_module_assigns(ast.parse(source, filename=filename)))
        for name in allowed:
            value = assigns.get(name)
            if value is None:
                stale.append(f'{filename}: 白名单名字 {name} 不存在')
            elif _is_literal_constant(value):
                stale.append(f'{filename}: 白名单名字 {name} 已是字面量常量，可移出白名单')
    assert not stale, '\n'.join(stale)


@pytest.mark.parametrize('snippet', [
    'STATE = {}\n',
    'STEPS = []\n',
    'SEEN = set()\n',
    'PAIRS = {key: value for key, value in (("a", 1),)}\n',
])
def test_guard_rejects_module_level_mutable_literal(snippet: str) -> None:
    """自测：``dict`` / ``list`` / ``set`` / 推导式宣言一律被判定为违规。"""
    assert _violations(snippet)


def test_guard_rejects_global_statement() -> None:
    """自测：函数内 ``global`` 声明即违规（跨步状态只能显式传参）。"""
    source = 'STATE = 0\n\n\ndef bump():\n    global STATE\n    STATE += 1\n'
    assert any('global' in item for item in _violations(source))


def test_guard_allows_literal_constants() -> None:
    """自测：字面量常量与 ``frozenset`` 只读容器放行，不误报。"""
    source = (
        "NAME = 'daily'\n"
        'COUNT = 3\n'
        'RATIO = 0.5\n'
        'KEYS = (\'a\', \'b\')\n'
        "POOL = frozenset({'a', 'b'})\n"
    )
    assert not _violations(source)
