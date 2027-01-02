"""包级依赖图守卫：包集合、``--check`` 漂移、循环依赖检测三点。

生成器 ``tools/build_dep_graph.py`` 是架构文档 ``docs/架构与数据流.md`` 的
判断依据，因此它自己必须有门禁：

- 节点集合必须等于 ``src/`` 下真实的一级目录（多一个 / 少一个都要失败，
  防止扫描静默漏包）；
- ``--check`` 必须能抓到已落盘文件与源码不一致（不允许恒真）；
- 循环依赖检测要能被证伪也能被证实（合成图上跑，避免依赖真仓库恰好有环）。
"""

import importlib.util
import json
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
TOOL = REPO_ROOT / 'tools' / 'build_dep_graph.py'
BASELINE = REPO_ROOT / 'config' / 'dep_graph_cycle_baseline.json'


def _load_tool():
    spec = importlib.util.spec_from_file_location('build_dep_graph', TOOL)
    module = importlib.util.module_from_spec(spec)
    # 必须先登记进 sys.modules：@dataclass 解析注解时要回查 cls.__module__
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


dep_graph = _load_tool()


def _expected_packages() -> set[str]:
    packages = {f'src/{path.name}' for path in (REPO_ROOT / 'src').iterdir()
                if path.is_dir() and path.name != '__pycache__'}
    return packages | {'src', 'tools'}


def test_nodes_match_src_packages():
    """节点集合 = src 一级目录 + src 顶层模块节点 + tools 节点。"""
    graph = dep_graph.collect(REPO_ROOT)
    assert set(graph.nodes) == _expected_packages()
    assert all(count > 0 for count in graph.nodes.values()), '有节点没统计到文件'


def test_edges_are_cross_package():
    """边必须是跨节点、两端都是已登记节点、次数为正。"""
    graph = dep_graph.collect(REPO_ROOT)
    assert graph.edges, '没有解析出任何跨包依赖，扫描口径可能失效'
    for (src, dst), count in graph.edges.items():
        assert src != dst, f'包内 import 不应计入：{src}'
        assert src in graph.nodes and dst in graph.nodes
        assert count > 0


def test_check_detects_stale_file(tmp_path):
    """文件内容与源码不一致时 --check 返回非 0，写入当前结果后返回 0。"""
    stale = tmp_path / '代码依赖图.md'
    stale.write_text('# 旧版依赖图\n\n无循环依赖\n', encoding='utf-8')
    assert dep_graph.check(REPO_ROOT, stale) != 0

    stale.write_text(dep_graph.render(dep_graph.collect(REPO_ROOT)),
                     encoding='utf-8')
    assert dep_graph.check(REPO_ROOT, stale) == 0


def test_check_fails_when_file_missing(tmp_path):
    """文件缺失同样判失败，不允许「没有文件就算通过」。"""
    assert dep_graph.check(REPO_ROOT, tmp_path / '不存在.md') != 0


def test_manual_block_survives_repeated_writes(tmp_path):
    """人工段连跑两次写盘都不丢，且 --check 不会因它恒判不一致。"""
    target = tmp_path / '代码依赖图.md'
    graph = dep_graph.collect(REPO_ROOT)
    target.write_text(dep_graph.render(graph), encoding='utf-8')
    # 没有人工段时不得凭空写出空段
    assert dep_graph.MANUAL_BEGIN not in target.read_text(encoding='utf-8')

    manual = (f'{dep_graph.MANUAL_BEGIN}\n## 五、拆环约定\n\n- 人工内容\n'
              f'{dep_graph.MANUAL_END}')
    target.write_text(dep_graph.render(graph, manual), encoding='utf-8')
    for _ in range(2):
        assert dep_graph.refresh(REPO_ROOT, target)[0] is False
        assert manual in target.read_text(encoding='utf-8')
    assert dep_graph.check(REPO_ROOT, target) == 0


def _arch_doc(tmp_path: Path, text_of_block: str) -> Path:
    arch = tmp_path / '架构与数据流.md'
    arch.write_text(f'# 架构\n\n人工段落不动\n\n{text_of_block}\n\n人工段二\n',
                    encoding='utf-8')
    return arch


def test_check_fails_when_arch_doc_counts_drift(tmp_path):
    """架构文档计数被改坏时 --check 失败，改回即通过（先红后绿）。"""
    graph = dep_graph.collect(REPO_ROOT)
    block = dep_graph.render_stats_block(graph)
    arch = _arch_doc(tmp_path, block)
    assert dep_graph.check(REPO_ROOT, dep_graph.DEP_MAP_MD, arch) == 0

    ref_total = graph.counts()[2]
    broken = block.replace(f'{ref_total} 次跨包引用', f'{ref_total + 1} 次跨包引用')
    assert broken != block
    arch.write_text(f'# 架构\n\n人工段落不动\n\n{broken}\n\n人工段二\n',
                    encoding='utf-8')
    assert dep_graph.check(REPO_ROOT, dep_graph.DEP_MAP_MD, arch) != 0

    arch.write_text(f'# 架构\n\n人工段落不动\n\n{block}\n\n人工段二\n',
                    encoding='utf-8')
    assert dep_graph.check(REPO_ROOT, dep_graph.DEP_MAP_MD, arch) == 0


def test_check_fails_when_arch_doc_markers_missing(tmp_path):
    """人工段落里没有计数标记段时判失败，不允许「没这一段就算通过」。"""
    arch = _arch_doc(tmp_path, '**实际 16 个顶层包** = 18 个节点、80 条边、640 次跨包引用。')
    assert dep_graph.check(REPO_ROOT, dep_graph.DEP_MAP_MD, arch) != 0


def test_refresh_arch_backfills_counts_and_keeps_manual_text(tmp_path):
    """refresh 回写计数段：数字按实测更新，段外人工文字与职责列原样保留。"""
    graph = dep_graph.collect(REPO_ROOT)
    stale = dep_graph.render_stats_block(
        graph).replace('次跨包引用', '次跨包引用（过期）')
    arch = _arch_doc(tmp_path, stale)
    assert dep_graph.check(REPO_ROOT, dep_graph.DEP_MAP_MD, arch) != 0

    dep_md = tmp_path / '代码依赖图.md'
    assert dep_graph.refresh(REPO_ROOT, dep_md, arch)[0] is True
    text = arch.read_text(encoding='utf-8')
    assert '人工段落不动' in text and '人工段二' in text
    assert dep_graph.check(REPO_ROOT, dep_md, arch) == 0


def test_detect_cycles_both_ways():
    """有环要报出来，无环（含长链、菱形）必须报 0 组。"""
    assert dep_graph.detect_cycles(['a', 'b'], [('a', 'b'), ('b', 'a')]) == [['a', 'b']]
    assert dep_graph.detect_cycles(['a'], [('a', 'a')]) == [['a']]

    dag = [('a', 'b'), ('b', 'c'), ('a', 'c'), ('d', 'a')]
    assert dep_graph.detect_cycles(['a', 'b', 'c', 'd'], dag) == []


def _load_baseline() -> set[tuple[str, str]]:
    payload = json.loads(BASELINE.read_text(encoding='utf-8'))
    return {tuple(edge) for edge in payload['edges']}


def test_no_new_package_cycle_edges():
    """包级环内边只许减少：新增即失败，并指出源包 → 目标包。"""
    current = set(dep_graph.cycle_edges(dep_graph.collect(REPO_ROOT)))
    added, removed = dep_graph.baseline_drift(current, _load_baseline())
    assert not added, (
        '出现新的包级环内边（禁止新增循环依赖）：\n'
        + '\n'.join(f'  {src} -> {dst}' for src, dst in added))
    assert not removed, (
        '基线仍登记已不存在的环内边，请运行 '
        'python tools/build_dep_graph.py --write-baseline 下调基线：\n'
        + '\n'.join(f'  {src} -> {dst}' for src, dst in removed))


def test_baseline_guard_rejects_new_edge():
    """人为去掉基线中的一条边，守卫必须报出「哪条边、哪个包到哪个包」。

    ``data -> quant`` 拆除后仓库已无包级环内边（基线为空），真实 ``collect()`` 取不到
    样本；这里照 ``test_cycle_edges_excludes_acyclic_edges`` 的写法用合成 ``Graph`` 造
    一条环内边，守卫仍需被证伪过——既不靠「留一条真环」过关，也不允许删断言空过。
    """
    graph = dep_graph.Graph(nodes={'a': 1, 'b': 1})
    graph.edges.update({('a', 'b'): 1, ('b', 'a'): 2})
    current = set(dep_graph.cycle_edges(graph))
    assert current, '合成图没有环内边，守卫本身失效'
    edge = sorted(current)[0]
    added, removed = dep_graph.baseline_drift(current, current - {edge})
    assert added == [edge] and removed == []


def test_cycle_edges_excludes_acyclic_edges():
    """只有两端同处一个强连通分量的边才算环内边。"""
    graph = dep_graph.Graph(nodes={'a': 1, 'b': 1, 'c': 1})
    graph.edges.update({('a', 'b'): 2, ('b', 'a'): 1, ('b', 'c'): 5})
    assert dep_graph.cycle_edges(graph) == {('a', 'b'): 2, ('b', 'a'): 1}
