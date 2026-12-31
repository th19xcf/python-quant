#!/usr/bin/env python3
r"""包级 import 依赖图生成器（``docs/代码依赖图.md``）。

用途：给出 ``src/`` 15 个顶层包与 ``tools/`` 之间的**包粒度**有向依赖，
回答「谁依赖谁、依赖多重、有没有循环」，供架构文档核对与重构前评估。
与 ``docs/代码地图.md`` 分工：代码地图讲「文件 → 符号 → 产出 → 调用方」，
本图只讲包与包之间的 import 关系，两者互不替代。

口径：

- **节点**：``src/<pkg>``（``src`` 下的一级目录）与 ``tools``（``tools/*.py`` 整体
  算一个节点）；``src/main.py`` 等顶层模块归 ``src`` 节点。``__pycache__`` 不参与；
- **边**：``ast`` 解析每个文件的 ``import`` / ``from ... import`` 语句，把被导入的
  模块映射到节点；**同节点内的 import 忽略**（包内耦合不算跨包依赖）；
- **引用次数**：一条 import 语句对该目标节点计 1 次（同句多别名不重复计），
  函数体内的延迟 import 同样计入，因为它确实是运行时依赖；
- **相对导入**：按文件所在包上溯 ``level`` 解析，与 ``src.`` 绝对导入等价处理；
- **循环依赖**：对包级边做 Tarjan 强连通分量，分量内节点数 > 1 或存在自环即算
  循环，逐个列出（只报告，不改代码）；
- **人工段**：``MANUAL:BEGIN`` 与 ``MANUAL:END`` 两行标记之间是人工维护内容（如拆环
  约定），重写时从既有文件原样带回；既有文件没有该段就不写，不留空段；
- **架构文档计数段**：``docs/架构与数据流.md`` 里 ``DEP-STATS:BEGIN`` 与 ``DEP-STATS:END``
  之间的「包 / 文件数 / 主要依赖 / Mermaid」由本脚本回写（``--apply``），人工写的
  「一句话职责」列按包名原样带回，段外文字一律不动；``--check`` 同时校验该段；
- **幂等**：输出不含生成时刻与文件系统时间，连跑两次逐字节一致。

只读约束：本脚本只读 ``src/**/*.py`` 与 ``tools/*.py``，只写 ``docs/`` 下两份 md
（``--apply`` 时，且仅在内容变化时落盘）。

用法::

    python tools/build_dep_graph.py             # 只打印摘要，不落盘
    python tools/build_dep_graph.py --apply     # 生成 docs/代码依赖图.md
    python tools/build_dep_graph.py --check     # 比对依赖图与当前源码，漂移即非零退出
    python tools/build_dep_graph.py --write-baseline  # 按实测环内边重写基线
"""

from __future__ import annotations

import argparse
import ast
import difflib
import json
import sys
import time
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEP_MAP_MD = ROOT / 'docs' / '代码依赖图.md'
#: 架构文档：其中的模块计数表由本脚本回写（标记块内），人工叙述段不动。
ARCH_DOC = ROOT / 'docs' / '架构与数据流.md'
#: 环内边基线：只准减少，新增包级环内边即判回归（由 ``--write-baseline`` 生成）。
BASELINE_PATH = ROOT / 'config' / 'dep_graph_cycle_baseline.json'

#: 人工段标记：整文件重写时，两行标记之间的内容从既有文件原样带回。
MANUAL_BEGIN = '<!-- MANUAL:BEGIN -->'
MANUAL_END = '<!-- MANUAL:END -->'

#: 架构文档计数段的标记：两行之间由脚本整段回写，段外人工叙述一律不动。
STATS_BEGIN = '<!-- DEP-STATS:BEGIN -->'
STATS_END = '<!-- DEP-STATS:END -->'

#: 顶层模块节点（``src/main.py`` 这类直接放在 ``src/`` 下的文件）。
SRC_ROOT_NODE = 'src'
#: ``tools/*.py`` 聚合成的单节点。
TOOLS_NODE = 'tools'


@dataclass
class Graph:
    """包级依赖图：节点 = 包名，边 = (源包, 目标包) → 引用次数。"""

    nodes: dict[str, int] = field(default_factory=dict)   # 节点 → 参与统计的文件数
    edges: Counter[tuple[str, str]] = field(default_factory=Counter)

    def counts(self) -> tuple[int, int, int]:
        """返回（节点数, 边数, 引用次数合计）。"""
        return len(self.nodes), len(self.edges), sum(self.edges.values())


# ---------------------------------------------------------------- 扫描

def _iter_sources(root: Path) -> list[Path]:
    """``src/**/*.py`` + ``tools/*.py``（跳过 ``__pycache__``）。"""
    files = [p for p in (root / 'src').rglob('*.py') if '__pycache__' not in p.parts]
    files += sorted((root / 'tools').glob('*.py'))
    return sorted({p.resolve() for p in files if p.is_file()})


def node_of(rel: Path) -> str | None:
    """仓库相对路径 → 节点名；不在统计范围内的返回 ``None``。"""
    parts = rel.parts
    if len(parts) >= 2 and parts[0] == 'src':
        return SRC_ROOT_NODE if len(parts) == 2 else f'src/{parts[1]}'
    if len(parts) == 2 and parts[0] == 'tools':
        return TOOLS_NODE
    return None


def _module_parts(rel: Path) -> list[str]:
    """文件 → 其模块名分段（``src/data/store.py`` → ``['src', 'data', 'store']``）。"""
    parts = list(rel.with_suffix('').parts)
    if parts and parts[-1] == '__init__':
        parts = parts[:-1]
    return parts


def _absolute_targets(node: ast.AST, module_parts: list[str]) -> list[str]:
    """把一条 import 语句展开成候选模块名（含 ``from M import 子模块`` 形式）。"""
    if isinstance(node, ast.Import):
        return [alias.name for alias in node.names]
    if not isinstance(node, ast.ImportFrom):
        return []
    level = node.level or 0
    base = node.module or ''
    if level:
        # level=1 表示当前文件所在包，逐级上溯
        package = module_parts[:-1]
        if level - 1 > len(package):
            return []
        package = package[:len(package) - (level - 1)] if level > 1 else package
        base = '.'.join(package + ([base] if base else []))
    targets = [base] if base else []
    targets += [f'{base}.{alias.name}' if base else alias.name
                for alias in node.names]
    return targets


def _node_for_module(name: str) -> str | None:
    """点号模块名 → 节点名；``src.data.xxx`` → ``src/data``，``tools.*`` → ``tools``。"""
    parts = name.split('.')
    if not parts or not parts[0]:
        return None
    if parts[0] == 'src':
        if len(parts) == 1:
            return SRC_ROOT_NODE
        return f'src/{parts[1]}'
    if parts[0] == 'tools':
        return TOOLS_NODE
    return None


def parse_file(path: Path, rel: Path) -> set[str]:
    """解析单个文件，返回它引用的节点集合（同节点自身不计）。"""
    source = path.read_text(encoding='utf-8', errors='replace')
    try:
        tree = ast.parse(source, filename=str(rel))
    except SyntaxError:
        return set()
    own = node_of(rel)
    module_parts = _module_parts(rel)
    seen: set[str] = set()
    for node in ast.walk(tree):
        for name in _absolute_targets(node, module_parts):
            target = _node_for_module(name)
            if target and target != own:
                seen.add(target)
    return seen


def collect(root: Path = ROOT) -> Graph:
    """扫描源码，组装包级依赖图。"""
    graph = Graph()
    package_dirs = sorted(p for p in (root / 'src').iterdir()
                          if p.is_dir() and p.name != '__pycache__')
    for path in package_dirs:
        graph.nodes[f'src/{path.name}'] = 0
    graph.nodes[SRC_ROOT_NODE] = 0
    graph.nodes[TOOLS_NODE] = 0
    for path in _iter_sources(root):
        rel = path.relative_to(root)
        own = node_of(rel)
        if own is None:
            continue
        graph.nodes[own] = graph.nodes.get(own, 0) + 1
        for target in sorted(parse_file(path, rel)):
            if graph.nodes.get(target, 0) or target in graph.nodes:
                graph.edges[(own, target)] += 1
    graph.nodes = {name: count for name, count in graph.nodes.items() if count}
    graph.edges = Counter({edge: n for edge, n in graph.edges.items()
                           if edge[0] in graph.nodes and edge[1] in graph.nodes})
    return graph


# ---------------------------------------------------------------- 循环检测

def detect_cycles(nodes: list[str],
                  edges: list[tuple[str, str]]) -> list[list[str]]:
    """Tarjan 强连通分量：返回循环依赖组（自环算单节点组），按组内首元素排序。"""
    adjacency: dict[str, list[str]] = {name: [] for name in nodes}
    for src, dst in edges:
        adjacency.setdefault(src, []).append(dst)
        adjacency.setdefault(dst, [])
    index_of: dict[str, int] = {}
    low: dict[str, int] = {}
    stack: list[str] = []
    on_stack: set[str] = set()
    groups: list[list[str]] = []
    counter = [0]

    def strongconnect(start: str) -> None:
        # 迭代实现，避免深依赖链触发 Python 递归上限
        work: list[tuple[str, int]] = [(start, 0)]
        while work:
            name, child_pos = work.pop()
            if child_pos == 0:
                index_of[name] = low[name] = counter[0]
                counter[0] += 1
                stack.append(name)
                on_stack.add(name)
            children = adjacency.get(name, [])
            if child_pos < len(children):
                work.append((name, child_pos + 1))
                child = children[child_pos]
                if child not in index_of:
                    work.append((child, 0))
                elif child in on_stack:
                    low[name] = min(low[name], index_of[child])
                continue
            if low[name] == index_of[name]:
                group: list[str] = []
                while True:
                    member = stack.pop()
                    on_stack.discard(member)
                    group.append(member)
                    if member == name:
                        break
                if len(group) > 1 or (name, name) in edges:
                    groups.append(sorted(group))
            # 只有仍在栈上的节点才回传 lowlink；已出栈的属于别的强连通分量
            if work and name in on_stack:
                parent = work[-1][0]
                low[parent] = min(low[parent], low[name])

    for name in sorted(adjacency):
        if name not in index_of:
            strongconnect(name)
    return sorted(groups)


def cycle_edges(graph: Graph) -> dict[tuple[str, str], int]:
    """环内边：两端同属一个包级强连通分量的 import 边（边 → 引用次数）。"""
    groups = detect_cycles(sorted(graph.nodes), sorted(graph.edges))
    group_of = {node: pos for pos, group in enumerate(groups) for node in group}
    return {(src, dst): count for (src, dst), count in graph.edges.items()
            if src in group_of and group_of[src] == group_of.get(dst)}


def baseline_drift(current: Iterable[tuple[str, str]],
                   baseline: Iterable[tuple[str, str]]
                   ) -> tuple[list[tuple[str, str]], list[tuple[str, str]]]:
    """对比实测环内边与基线，返回（新增边, 基线残留边），均按名字排序。"""
    current_set = {(edge[0], edge[1]) for edge in current}
    baseline_set = {(edge[0], edge[1]) for edge in baseline}
    return sorted(current_set - baseline_set), sorted(baseline_set - current_set)


def write_baseline(root: Path = ROOT, path: Path | None = None) -> Path:
    """按当前实测值重写环内边基线；拆环后用同一命令向下更新。"""
    target = path or BASELINE_PATH
    edges = cycle_edges(collect(root))
    payload = {
        'generated_by': 'python tools/build_dep_graph.py --write-baseline',
        'rule': ('环内边 = 两端同属一个包级强连通分量的 import 边；'
                 '只许减少，新增即判失败'),
        'edges': [list(edge) for edge in sorted(edges)],
    }
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + '\n',
                      encoding='utf-8', newline='\n')
    return target


# ---------------------------------------------------------------- 渲染

def _mermaid_id(name: str) -> str:
    return ''.join(ch if ch.isalnum() else '_' for ch in name)


def extract_manual(text: str) -> str | None:
    """从既有文件取人工段（含两行标记）；无标记或标记不闭合返回 ``None``。"""
    start = text.find(MANUAL_BEGIN)
    if start < 0:
        return None
    end = text.find(MANUAL_END, start)
    if end < 0:
        return None
    return text[start:end + len(MANUAL_END)].strip('\n')


def extract_stats_block(text: str) -> str | None:
    """从 ``docs/架构与数据流.md`` 取计数段（含两行标记）；无标记或未闭合返回 ``None``。"""
    start = text.find(STATS_BEGIN)
    if start < 0:
        return None
    end = text.find(STATS_END, start)
    if end < 0:
        return None
    return text[start:end + len(STATS_END)]


def extract_responsibilities(text: str) -> dict[str, str]:
    """从既有计数段解析「包 → 一句话职责」，重写计数时原样带回人工写的职责列。"""
    block = extract_stats_block(text) or ''
    mapping: dict[str, str] = {}
    for line in block.splitlines():
        cells = [cell.strip() for cell in line.split('|')]
        if len(cells) < 6 or not cells[1].startswith('`'):
            continue
        name = cells[1].strip('` ').strip()
        duty = cells[3]
        if name and duty and duty != '—':
            mapping[name] = duty
    return mapping


def _short_name(name: str) -> str:
    """``src/data`` → ``data``（依赖列只写短名，与人工叙述习惯一致）。"""
    return name.rsplit('/', 1)[-1]


def render_stats_block(graph: Graph,
                       responsibilities: dict[str, str] | None = None) -> str:
    """渲染架构文档的模块计数段（含标记；幂等，无时间戳）。

    ``responsibilities`` 是既有文档里人工写的「一句话职责」，按包名原样带回；
    缺失的包写 ``—``，绝不改写人工文字。
    """
    node_count, edge_count, ref_total = graph.counts()
    cycles = detect_cycles(sorted(graph.nodes), sorted(graph.edges))
    package_count = sum(1 for name in graph.nodes if name.startswith('src/'))
    duties = responsibilities or {}
    out_edges: dict[str, list[tuple[str, int]]] = {name: [] for name in graph.nodes}
    in_totals: dict[str, list[int]] = {name: [] for name in graph.nodes}
    for (src, dst), count in graph.edges.items():
        out_edges[src].append((dst, count))
        in_totals[dst].append(count)

    lines = [
        STATS_BEGIN,
        f'**实际 {package_count} 个顶层包**（`src/` 下一级目录）+ `src/main.py` /'
        f' `src/__init__.py` 归 `src` 节点',
        f'+ `tools/*.py` 聚合为 `tools` 节点 = {node_count} 个节点、{edge_count} 条边、'
        f'{ref_total} 次跨包引用、循环依赖 {len(cycles)} 组。',
        '本段计数由 `python tools/build_dep_graph.py --apply` 自动回写、`--check` 校验；'
        '职责列与段外文字为人工维护，勿手改计数。',
        '',
        '| 包 | 文件数 | 一句话职责 | 主要依赖（引用次数） |',
        '|---|---|---|---|',
    ]
    for name in sorted(graph.nodes, key=lambda item: (-graph.nodes[item], item)):
        deps = sorted(out_edges[name], key=lambda item: (-item[1], item[0]))[:4]
        dep_text = ' / '.join(f'{_short_name(dst)}({count})' for dst, count in deps)
        if not dep_text:
            refs = in_totals[name]
            dep_text = f'—（被 {len(refs)} 个节点引用 {sum(refs)} 次）'
        lines.append(f'| `{name}` | {graph.nodes[name]} | {duties.get(name, "—")} |'
                     f' {dep_text} |')
    lines += [
        '',
        '依赖图（全量跨包边，数字 = import 语句数；入度/出度排名与全量边表见'
        ' `docs/代码依赖图.md`）：',
        '',
        '```mermaid',
        'graph LR',
    ]
    for name in sorted(graph.nodes):
        lines.append(f'    {_mermaid_id(name).upper()}["{name}（{graph.nodes[name]} 文件）"]')
    for (src, dst), count in sorted(graph.edges.items()):
        lines.append(f'    {_mermaid_id(src).upper()} -->|{count}|'
                     f' {_mermaid_id(dst).upper()}')
    lines += ['```', STATS_END]
    return '\n'.join(lines)


def replace_stats_block(text: str, block: str) -> str:
    """用 ``block`` 替换架构文档里的计数段；原文件没有标记段即抛错（避免整篇重写）。"""
    current = extract_stats_block(text)
    if current is None:
        raise ValueError(f'缺少 {STATS_BEGIN} / {STATS_END} 标记段')
    return text.replace(current, block, 1)


def _degrees(graph: Graph) -> tuple[dict[str, int], dict[str, int]]:
    out_degree: dict[str, int] = dict.fromkeys(graph.nodes, 0)
    in_degree: dict[str, int] = dict.fromkeys(graph.nodes, 0)
    for (src, dst), count in graph.edges.items():
        out_degree[src] = out_degree.get(src, 0) + count
        in_degree[dst] = in_degree.get(dst, 0) + count
    return out_degree, in_degree


def render(graph: Graph, manual: str | None = None) -> str:
    """生成 ``docs/代码依赖图.md`` 全文（幂等，无时间戳）。

    ``manual`` 是既有文件里取出的人工段（含两行标记），原样追加到文末；传
    ``None`` 表示没有可沿用的段落，此时不写空段。
    """
    node_count, edge_count, ref_total = graph.counts()
    cycles = detect_cycles(sorted(graph.nodes), sorted(graph.edges))
    out_degree, in_degree = _degrees(graph)
    out_edges: dict[str, list[str]] = {name: [] for name in graph.nodes}
    in_edges: dict[str, list[str]] = {name: [] for name in graph.nodes}
    for (src, dst), count in graph.edges.items():
        out_edges[src].append(f'`{dst}`({count})')
        in_edges[dst].append(f'`{src}`({count})')

    lines = [
        '# 代码依赖图（自动生成，勿手改）',
        '',
        '> 生成器：`python tools/build_dep_graph.py --apply`；校验：`--check`。',
        '> 口径：`ast` 解析 `src/**/*.py` 与 `tools/*.py` 的 import，按包聚合；'
        '节点 = `src/<pkg>` 与 `tools`，边上的数字 = 该包被引用的语句数；'
        '包内 import 与跨节点自环以外的细节不展开。',
        f'> 规模：{node_count} 个节点、{edge_count} 条边、{ref_total} 次引用；'
        f'循环依赖 {len(cycles)} 组。',
        '> 幂等：输出不含生成时刻，连跑两次逐字节一致。',
        '',
        '## 一、依赖图',
        '',
        '```mermaid',
        'graph LR',
    ]
    for name in sorted(graph.nodes):
        lines.append(f'    {_mermaid_id(name)}["{name}<br/>{graph.nodes[name]} 文件"]')
    for (src, dst), count in sorted(graph.edges.items()):
        lines.append(f'    {_mermaid_id(src)} -->|{count}| {_mermaid_id(dst)}')
    lines += [
        '```',
        '',
        '## 二、边表',
        '',
        '| source | target | 引用次数 |',
        '|---|---|---|',
    ]
    for (src, dst), count in sorted(graph.edges.items(),
                                    key=lambda item: (-item[1], item[0])):
        lines.append(f'| `{src}` | `{dst}` | {count} |')
    lines += [
        '',
        '## 三、入度 / 出度排名',
        '',
        '| 节点 | 文件数 | 出度（引用次数） | 出边 | 入度（被引用次数） | 入边 |',
        '|---|---|---|---|---|---|',
    ]
    ranking = sorted(graph.nodes,
                     key=lambda name: (-in_degree.get(name, 0), name))
    for name in ranking:
        lines.append(
            f'| `{name}` | {graph.nodes[name]} | {out_degree.get(name, 0)} |'
            f' {", ".join(sorted(out_edges[name])) or "—"} |'
            f' {in_degree.get(name, 0)} |'
            f' {", ".join(sorted(in_edges[name])) or "—"} |')
    lines += ['', '## 四、循环依赖', '']
    if cycles:
        lines += ['| # | 成员 | 说明 |', '|---|---|---|']
        for pos, group in enumerate(cycles, start=1):
            lines.append(f'| {pos} | {", ".join(f"`{n}`" for n in group)} |'
                         f' 组内包互相 import，需人工确认是否可分层 |')
    else:
        lines.append('无：包级依赖图是有向无环图（DAG）。')
    lines.append('')
    if manual:
        lines += [manual, '']
    return '\n'.join(lines)


# ---------------------------------------------------------------- 落盘与校验

def _write_if_changed(path: Path, text: str) -> bool:
    if path.is_file() and path.read_text(encoding='utf-8') == text:
        return False
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding='utf-8', newline='\n')
    return True


def _render_for(graph: Graph, target: Path) -> str:
    """渲染全文，并把既有文件里的人工段原样带到同一位置。"""
    manual = (extract_manual(target.read_text(encoding='utf-8'))
              if target.is_file() else None)
    return render(graph, manual)


def refresh_arch(graph: Graph, arch_path: Path | None = None) -> bool:
    """把计数段回写进 ``docs/架构与数据流.md``（段外文字不动），返回是否写入。"""
    target = arch_path or ARCH_DOC
    if not target.is_file():
        return False
    text = target.read_text(encoding='utf-8')
    block = render_stats_block(graph, extract_responsibilities(text))
    return _write_if_changed(target, replace_stats_block(text, block))


def refresh(root: Path = ROOT, md_path: Path | None = None,
            arch_path: Path | None = None) -> tuple[bool, int, int]:
    """重算并落盘（内容未变不重写），返回（是否有写入, 边数, 循环组数）。"""
    graph = collect(root)
    target = md_path or DEP_MAP_MD
    text = _render_for(graph, target)
    cycles = detect_cycles(sorted(graph.nodes), sorted(graph.edges))
    written = _write_if_changed(target, text)
    written = refresh_arch(graph, arch_path) or written
    return written, len(graph.edges), len(cycles)


def _arch_problems(graph: Graph, arch_path: Path | None = None) -> list[str]:
    """架构文档计数段与当前源码不一致的问题清单（空表示一致）。"""
    target = arch_path or ARCH_DOC
    if not target.is_file():
        return [f'{target} 缺失，请跑 --apply']
    text = target.read_text(encoding='utf-8')
    block = extract_stats_block(text)
    if block is None:
        return [f'{target.name} 缺少 {STATS_BEGIN} / {STATS_END} 计数标记段']
    expected = render_stats_block(graph, extract_responsibilities(text))
    if expected in text:
        return []
    return [f'{target.name} 的模块计数段与当前源码不一致（重跑 --apply 回写）', *(
        '  ' + line for line in list(difflib.unified_diff(
            block.splitlines(), expected.splitlines(),
            fromfile='已落盘计数段', tofile='当前源码计数', lineterm='', n=0))[:20])]


def check(root: Path = ROOT, md_path: Path | None = None,
          arch_path: Path | None = None) -> int:
    """比对已落盘依赖图与架构文档计数段同当前源码；不一致非零退出并列出差异。"""
    started = time.perf_counter()
    target = md_path or DEP_MAP_MD
    graph = collect(root)
    text = _render_for(graph, target)
    node_count, edge_count, ref_total = graph.counts()
    problems: list[str] = []
    if not target.is_file():
        problems.append(f'{target} 缺失，请跑 --apply')
    else:
        current = target.read_text(encoding='utf-8')
        if current != text:
            problems.append(f'{target.name} 与当前源码不一致：')
            problems.extend('  ' + line for line in list(difflib.unified_diff(
                current.splitlines(), text.splitlines(),
                fromfile='已落盘', tofile='当前源码', lineterm='', n=0))[:30])
    problems.extend(_arch_problems(graph, arch_path))
    elapsed = (time.perf_counter() - started) * 1000
    if problems:
        print('\n'.join(problems[:40]))
        print(f'--check 失败：{len(problems)} 项漂移，耗时 {elapsed:.0f} ms')
        return 1
    print(f'依赖图与架构文档计数均与当前源码一致（{node_count} 节点 / {edge_count} 边 /'
          f' {ref_total} 次引用，耗时 {elapsed:.0f} ms）')
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description='生成 docs/代码依赖图.md（包级 import 依赖，只读源码）')
    group = parser.add_mutually_exclusive_group()
    group.add_argument('--apply', action='store_true', help='写入 docs/代码依赖图.md')
    group.add_argument('--check', action='store_true',
                       help='比对依赖图与当前源码，漂移非零退出')
    group.add_argument('--write-baseline', action='store_true',
                       help='按当前实测环内边重写 config/依赖基线 JSON')
    args = parser.parse_args(argv)
    if args.check:
        return check(ROOT)
    if args.write_baseline:
        target = write_baseline(ROOT)
        count = len(cycle_edges(collect(ROOT)))
        print(f'写入 {target.name}：{count} 条环内边')
        return 0
    if args.apply:
        written, edge_count, cycle_count = refresh(ROOT)
        print(f'写入 {DEP_MAP_MD.name} 与 {ARCH_DOC.name} 计数段：{edge_count} 条边、'
              f'{cycle_count} 组循环依赖'
              f'（{"已更新" if written else "内容未变，未重写"}）')
        return 0
    graph = collect(ROOT)
    node_count, edge_count, ref_total = graph.counts()
    cycles = detect_cycles(sorted(graph.nodes), sorted(graph.edges))
    print(f'{node_count} 节点 / {edge_count} 边 / {ref_total} 次引用，'
          f'循环依赖 {len(cycles)} 组（未落盘，加 --apply）')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
