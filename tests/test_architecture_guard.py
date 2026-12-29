#!/usr/bin/env python3

"""
架构守卫：禁止上层新增对下层的直接 import

规则：
- 禁止 src/ui/ 下任何 .py 文件 import src.database.*、src.tech_analysis.*
  或 src.data.tdx_day_parser.*（TDX 解析统一经 DataManager 转达）
- 禁止 src/advice/ 下任何 .py 文件直连数据源实现（src.data.tencent /
  src.data.managers / src.data.sources / src.data.tdx_day_parser / src.database）；
  advice 只允许读正式数据层（local_store / quality / risk_flags / industry /
  financials / events / services / atomic_write），采集与解析留在 data 层内部。
- 现有违规列入 FROZEN_WHITELIST 冻结，只减不增：
  - 出现白名单之外的新违规 → 测试失败
  - 白名单中的违规被消除 → 测试失败并提示收紧白名单（防止回潮）

随 pytest 全量套件自动执行，无需额外工具。
"""

import ast
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
UI_ROOT = REPO_ROOT / 'src' / 'ui'
ADVICE_ROOT = REPO_ROOT / 'src' / 'advice'

# 被禁止的 import 根模块
FORBIDDEN_ROOTS = ('src.database', 'src.tech_analysis', 'src.data.tdx_day_parser')

# advice 层被禁止直连的数据源实现（正式数据层读取不在此列）
ADVICE_FORBIDDEN_ROOTS = (
    'src.database',
    'src.data.tencent',
    'src.data.managers',
    'src.data.sources',
    'src.data.tdx_day_parser',
)

# 冻结白名单：(相对 src/ui 的文件路径, 被禁止的模块)，仅允许减少
FROZEN_WHITELIST = frozenset({
    ('async_processing.py', 'src.tech_analysis.technical_analyzer'),
    ('chart_components/chart_data_preparer.py', 'src.tech_analysis.indicators.trend'),
    ('chart_components/indicator_renderer.py', 'src.tech_analysis.indicator_calculator'),
})

# advice 层冻结白名单：(相对 src/advice 的文件路径, 被禁止的模块)，仅允许减少
# 2026-11-12 实测：src/advice 对上述五个根模块的直接 import 为 0 条，故初始为空。
ADVICE_FROZEN_WHITELIST: frozenset[tuple[str, str]] = frozenset()


def _is_forbidden(module: str, roots: tuple[str, ...] = FORBIDDEN_ROOTS) -> bool:
    return any(module == root or module.startswith(root + '.') for root in roots)


def find_forbidden_imports(
    source: str,
    rel_path: str,
    roots: tuple[str, ...] = FORBIDDEN_ROOTS,
    pkg_base: tuple[str, ...] = ('src', 'ui'),
) -> set:
    """
    解析源码 AST，找出其中对禁止根模块的全部 import（含函数内延迟 import）。

    Args:
        source: Python 源码文本
        rel_path: 相对扫描根的路径（正斜杠），用于相对 import 解析
        roots: 被禁止的模块根
        pkg_base: 扫描根的包前缀，用于把相对 import 还原为绝对模块名

    Returns:
        set: (rel_path, 被禁止的模块名) 二元组
    """
    tree = ast.parse(source)
    # 当前文件所在包路径，用于解析相对 import（from ... import 形式）
    pkg_parts = pkg_base + tuple(Path(rel_path).parent.parts)
    if pkg_parts[-1] == '.':
        pkg_parts = pkg_parts[:-1]

    found = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if _is_forbidden(alias.name, roots):
                    found.add((rel_path, alias.name))
        elif isinstance(node, ast.ImportFrom):
            module = node.module or ''
            if node.level:
                # 相对 import：level=1 为当前包，逐级向上
                base = pkg_parts[:len(pkg_parts) - (node.level - 1)]
                module = '.'.join(list(base) + ([module] if module else []))
            if module and _is_forbidden(module, roots):
                found.add((rel_path, module))
    return found


def _collect_ui_violations() -> set:
    violations = set()
    for py_file in sorted(UI_ROOT.rglob('*.py')):
        rel_path = py_file.relative_to(UI_ROOT).as_posix()
        violations |= find_forbidden_imports(py_file.read_text(encoding='utf-8-sig'), rel_path)
    return violations


def test_no_new_ui_business_imports():
    """src/ui/** 不得新增对 src.database / src.tech_analysis / src.data.tdx_day_parser 的 import"""
    current = _collect_ui_violations()

    new_violations = current - FROZEN_WHITELIST
    assert not new_violations, (
        '检测到 UI 层新增对业务/数据层的 import（违反分层守卫规则）：\n'
        + '\n'.join(f'  src/ui/{f} -> {m}' for f, m in sorted(new_violations))
        + '\n请改由应用服务层（src/api）中转，或确属合理时与本团队确认后加入白名单。'
    )

    stale = FROZEN_WHITELIST - current
    assert not stale, (
        '以下白名单违规已被消除，请同步从 FROZEN_WHITELIST 中移除（白名单只减不增）：\n'
        + '\n'.join(f'  src/ui/{f} -> {m}' for f, m in sorted(stale))
    )


def test_scanner_detects_violations():
    """自测：扫描器能识别顶层/函数内/相对 import 三种违规形态"""
    src = (
        'import src.database.db_manager\n'
        'from src.tech_analysis.indicator_calculator import calculate_ma_polars\n'
        'def f():\n'
        '    from src.database.models.stock import StockBasic\n'
        'from ...tech_analysis.utils import x\n'
        'from src.api.business_api import ok\n'  # 合法，不应命中
        'from src.utils.logger import logger\n'  # 合法，不应命中
    )
    found = find_forbidden_imports(src, 'chart_components/dummy.py')
    modules = {m for _, m in found}
    assert 'src.database.db_manager' in modules
    assert 'src.tech_analysis.indicator_calculator' in modules
    assert 'src.database.models.stock' in modules
    assert 'src.tech_analysis.utils' in modules
    assert not any(m.startswith('src.api') or m.startswith('src.utils') for m in modules)


def _collect_advice_violations() -> set:
    violations = set()
    for py_file in sorted(ADVICE_ROOT.rglob('*.py')):
        rel_path = py_file.relative_to(ADVICE_ROOT).as_posix()
        violations |= find_forbidden_imports(
            py_file.read_text(encoding='utf-8-sig'), rel_path,
            ADVICE_FORBIDDEN_ROOTS, ('src', 'advice'),
        )
    return violations


def test_advice_does_not_import_data_sources_directly():
    """src/advice/** 不得直连数据源实现，只允许读正式数据层"""
    current = _collect_advice_violations()

    new_violations = current - ADVICE_FROZEN_WHITELIST
    assert not new_violations, (
        '检测到 advice 层直连数据源实现（违反分层守卫规则）：\n'
        + '\n'.join(f'  src/advice/{f} -> {m}' for f, m in sorted(new_violations))
        + '\n采集/解析应留在 src/data 内部，advice 只读 local_store / quality / '
        'risk_flags / industry / financials / events / services 等正式数据层。'
    )

    stale = ADVICE_FROZEN_WHITELIST - current
    assert not stale, (
        '以下 advice 层违规已被消除，请同步从 ADVICE_FROZEN_WHITELIST 中移除（白名单只减不增）：\n'
        + '\n'.join(f'  src/advice/{f} -> {m}' for f, m in sorted(stale))
    )


def test_advice_scanner_detects_violations():
    """自测：advice 扫描器只拦数据源实现，不误伤正式数据层读取"""
    src = (
        'import src.data.tencent.daily_fill\n'
        'from src.data.managers.data_fetcher import DataFetcher\n'
        'from src.data.sources.akshare_source import AkShareSource\n'
        'from src.database.db_manager import DBManager\n'
        'from src.data.local_store.store import LocalQuoteStore\n'  # 合法
        'from src.data.atomic_write import write_text_atomic\n'  # 合法
        'from src.data.risk_flags import risk_flags\n'  # 合法
        'from src.data.managers_extra import not_forbidden\n'  # 合法：前缀边界
    )
    found = find_forbidden_imports(src, 'dummy.py', ADVICE_FORBIDDEN_ROOTS, ('src', 'advice'))
    modules = {m for _, m in found}
    assert 'src.data.tencent.daily_fill' in modules
    assert 'src.data.managers.data_fetcher' in modules
    assert 'src.data.sources.akshare_source' in modules
    assert 'src.database.db_manager' in modules
    assert not any(
        m.startswith('src.data.local_store') or m.startswith('src.data.atomic_write')
        or m.startswith('src.data.risk_flags') or m.startswith('src.data.managers_extra')
        for m in modules
    ), f'正式数据层读取被误拦: {sorted(modules)}'


def test_ui_has_no_tdx_binary_parser_copy():
    """
    UI 层不得保留 TDX 二进制解析副本

    历史上 src/ui/async_processing.py 用逐记录 struct.unpack + mmap 重写了一遍
    .day 解析，既比 src.data.tdx_day_parser 的 np.frombuffer 慢数倍，又把
    volume/amount 字段读反。解析必须唯一收口到 tdx_day_parser，且 UI 只经
    DataManager.load_tdx_day_file 间接触达，不直接 import 解析器。
    """
    src = UI_ROOT.joinpath('async_processing.py').read_text(encoding='utf-8-sig')
    assert 'struct.unpack(' not in src, 'async_processing.py 不应再逐记录 unpack'
    assert 'mmap' not in src, 'async_processing.py 不应再自行做内存映射解析'
    assert 'from src.data.tdx_day_parser import' not in src, \
        'async_processing.py 必须经 DataManager 委托，不得直接 import 解析器'
    assert 'load_tdx_day_file' in src, \
        'async_processing.py 应通过 DataManager.load_tdx_day_file 委托解析'


#: 通用分层守卫：源包 → 禁止依赖的目标包（2026-12-05 从 ui/advice 扩到核心层；
#: 2026-12-09 补 data→tech_analysis、tech_analysis→database、api→data/tech_analysis）
#: 依赖方向 api/core/utils → data → backtest/risk → advice → usecases → ui。
LAYER_GUARD: dict[str, tuple[str, ...]] = {
    'core': ('data', 'backtest', 'risk', 'advice', 'usecases', 'database',
             'quant', 'recommendation', 'alpha', 'tech_analysis', 'ui', 'api'),
    'utils': ('data', 'backtest', 'risk', 'advice', 'usecases', 'database',
              'quant', 'recommendation', 'alpha', 'tech_analysis', 'ui'),
    'api': ('data', 'tech_analysis'),
    'data': ('backtest', 'advice', 'usecases', 'ui', 'recommendation', 'tech_analysis'),
    'backtest': ('advice', 'usecases', 'ui', 'recommendation'),
    'tech_analysis': ('database',),
    'usecases': ('ui',),
}

# 冻结白名单：(源包/相对路径, 被禁止模块)，只减不增；2026-12-05 初始为空。
# 2026-12-29 登记 2 条 data/signal_wide.py（技术信号历史宽表 builder）：
# 1) → src.backtest.strategies.multi_resonance_timing_v3：宽表的 trigger_type 必须与
#    v3 策略的唯一权威实现逐值一致，另抄一份公式会立即漂移（该表 manifest 的
#    对拍口径就是「按策略重放」）；builder 只调用策略的向量化入口
#    build_signal_frame，不触发任何回测撮合与状态。
# 2) → src.tech_analysis.indicators：只出现在 verify_samples 的逐值对拍里，用于
#    与 factor_lib 实现互相独立复核；若改走 src.quant.factor_lib 就失去独立性。
# 影响面：仅 signal_wide 宽表与它的 manifest / 对拍脚本，data 层不反向被 backtest /
# tech_analysis import，无循环依赖；消除路径是把 v3 信号定义下沉到 data 可依赖的
# 中立模块（src.quant），属策略重构，单独立单，届时同步删这两条。
LAYER_FROZEN_WHITELIST: frozenset[tuple[str, str]] = frozenset({
    ('data/signal_wide.py', 'src.backtest.strategies.multi_resonance_timing_v3'),
    ('data/signal_wide.py', 'src.tech_analysis.indicators'),
})


def _collect_layer_violations() -> set:
    """扫描分层守卫覆盖的包，返回 (源包/相对路径, 被禁止模块) 集合。"""
    violations = set()
    src_root = REPO_ROOT / 'src'
    for pkg, forbidden in LAYER_GUARD.items():
        root = src_root / pkg
        if not root.exists():
            continue
        roots = tuple('src.' + name for name in forbidden)
        for py_file in sorted(root.rglob('*.py')):
            rel_path = py_file.relative_to(root).as_posix()
            found = find_forbidden_imports(
                py_file.read_text(encoding='utf-8-sig'), rel_path, roots, ('src', pkg),
            )
            for rel, module in found:
                violations.add((f'{pkg}/{rel}', module))
    return violations


def test_layer_dependencies_respect_declared_direction():
    """core/data/backtest/tech_analysis/utils/usecases 不得新增对上层包的 import"""
    current = _collect_layer_violations()

    new_violations = current - LAYER_FROZEN_WHITELIST
    assert not new_violations, (
        '检测到跨层反向依赖（违反分层守卫规则）：\n'
        + '\n'.join(f'  src/{f} -> {m}' for f, m in sorted(new_violations))
        + '\n请用依赖倒置或移层解决，不要新增白名单（白名单只减不增）。'
    )

    stale = LAYER_FROZEN_WHITELIST - current
    assert not stale, (
        '以下白名单违规已被消除，请同步从 LAYER_FROZEN_WHITELIST 中移除：\n'
        + '\n'.join(f'  src/{f} -> {m}' for f, m in sorted(stale))
    )


STRATEGY_ROOT = REPO_ROOT / 'src' / 'backtest' / 'strategies'

#: 整段向量化入口：每次回测只调用一次、对整列计算，不是逐 Bar 回调。
VECTORIZED_ENTRYPOINTS = frozenset({'generate_signals_vectorized', 'build_signal_frame'})
#: 逐 Bar 回调入口：引擎每根 K 线调用一次，必须只读预计算列。
PER_BAR_ENTRYPOINTS = frozenset({'generate_signal'})


def _call_graph(tree: ast.AST) -> dict[str, set[str]]:
    """模块内「函数名 → 直接调用的同模块函数名」（self.x() / x() 两种写法）。"""
    defs = {n.name: n for n in ast.walk(tree)
            if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))}
    graph: dict[str, set[str]] = {}
    for name, node in defs.items():
        called = set()
        for inner in ast.walk(node):
            if isinstance(inner, ast.Call):
                target = (inner.func.attr if isinstance(inner.func, ast.Attribute)
                          else getattr(inner.func, 'id', None))
                if target in defs and target != name:
                    called.add(target)
        graph[name] = called
    return graph


def _reachable(graph: dict[str, set[str]], roots: frozenset[str]) -> set[str]:
    seen: set[str] = set()
    stack = [r for r in roots if r in graph]
    while stack:
        name = stack.pop()
        if name in seen:
            continue
        seen.add(name)
        stack.extend(graph.get(name, ()))
    return seen


def _vectorized_only_methods(tree: ast.AST) -> set[str]:
    """只被整段向量化入口（直接或间接）调用、且逐 Bar 入口够不到的方法。

    这些方法的循环 / rolling 是 O(N) 的一次性整列计算，不属于守卫要拦的退化；
    逐 Bar 入口能走到的方法仍然全部扫描，一个都不放过。
    """
    graph = _call_graph(tree)
    return _reachable(graph, VECTORIZED_ENTRYPOINTS) - _reachable(graph, PER_BAR_ENTRYPOINTS)


def find_non_vectorized_signal_patterns(source: str, rel_path: str) -> list:
    """
    解析策略源码 AST，找出逐 Bar 回调里重算历史窗口的写法。

    逐 Bar 调用的方法（generate_signal 及其辅助方法）只允许读取引擎预计算
    好的 row 列；一旦出现切片、rolling_* 或循环，回测就会从 O(N) 退化为 O(N^2)。

    Returns:
        list: (rel_path, 方法名, 违规形态, 行号)
    """
    tree = ast.parse(source)
    vectorized_only = _vectorized_only_methods(tree)
    violations = []
    for node in ast.walk(tree):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        if node.name in ('__init__', 'set_params'):
            continue
        if node.name in vectorized_only:
            continue
        for inner in ast.walk(node):
            if isinstance(inner, (ast.For, ast.While)):
                violations.append((rel_path, node.name, 'loop', inner.lineno))
            elif isinstance(inner, ast.Subscript) and isinstance(inner.slice, ast.Slice):
                violations.append((rel_path, node.name, 'slice', inner.lineno))
            elif isinstance(inner, ast.Attribute) and inner.attr.startswith('rolling'):
                violations.append((rel_path, node.name, inner.attr, inner.lineno))
    return violations


def test_strategy_signals_are_vectorized():
    """
    策略逐 Bar 回调不得基于历史窗口重算，指标必须来自引擎预计算列

    回归：若策略在 generate_signal 内切片/rolling，N 根 K 线会退化为 O(N^2)。
    指标预计算由 BaseBacktestEngine._precompute_indicators 在回测循环前完成。
    """
    violations = []
    for py_file in sorted(STRATEGY_ROOT.glob('*.py')):
        rel_path = py_file.relative_to(REPO_ROOT).as_posix()
        violations.extend(
            find_non_vectorized_signal_patterns(py_file.read_text(encoding='utf-8-sig'), rel_path)
        )

    assert not violations, (
        '策略逐 Bar 回调中检测到历史窗口重算（违反 O(N) 守卫）：\n'
        + '\n'.join(f'  {f}:{ln} {name} 使用 {kind}' for f, name, kind, ln in violations)
        + '\n请改为读取引擎预计算列，或在 _precompute_indicators 中新增向量化表达式。'
    )

    # 自测：扫描器必须能识别切片 / rolling / 循环三种退化形态
    bad_source = (
        'class Bad:\n'
        '    def generate_signal(self, data, index):\n'
        '        window = data["close"][:index]\n'
        '        ma = data["close"].rolling_mean(5)\n'
        '        for x in window:\n'
        '            pass\n'
        '        return "hold"\n'
    )
    kinds = {kind for _, _, kind, _ in find_non_vectorized_signal_patterns(bad_source, 'bad.py')}
    assert {'loop', 'slice', 'rolling_mean'} <= kinds

    # 自测：向量化入口专用的辅助方法放行；逐 Bar 入口能走到的辅助方法照样拦截
    mixed_source = (
        'class Mixed:\n'
        '    def generate_signals_vectorized(self, df):\n'
        '        return self._prep(df)\n'
        '    def _prep(self, df):\n'
        '        for x in df:\n'
        '            pass\n'
        '    def generate_signal(self, row, index):\n'
        '        return self._peek(row)\n'
        '    def _peek(self, row):\n'
        '        return row["close"][:3]\n'
    )
    flagged = {name for _, name, _, _ in
               find_non_vectorized_signal_patterns(mixed_source, 'mixed.py')}
    assert flagged == {'_peek'}, flagged


if __name__ == '__main__':
    raise SystemExit(pytest.main([__file__, '-q']))
