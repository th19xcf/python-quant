"""V-13 模块级覆盖率门槛的配置自检。

目的：全局门禁（本地 ``fail_under = 71``，未接入 CI）与
``[tool.coverage-gates]`` 的模块门槛都是「删掉一行就静默失效」的配置。本文件把
它们钉成棘轮：配置被删、被改小、或门槛登记到未达标的模块上，都会立刻判红。

对应落地记录：V-13（全局门槛抬到实测向下取整，关键模块按实测值另设独立阶梯）。
"""

import json
import tomllib
from pathlib import Path

import pytest

from tools import check_module_coverage as gate

REPO_ROOT = Path(__file__).resolve().parents[1]
PYPROJECT = REPO_ROOT / 'pyproject.toml'

# 已登记门槛的模块 → 门槛值。2026-11-22 全量实测：src/backtest 73.21%（被 runner、
# visualization 稀释）、src/backtest/engine 89.52%、src/risk 94.13%、
# src/data/quality 77.03%、src/data/local_store 88.90%。整包按 73 登记、撮合内核单列 89，
# 避免可视化/编排把关键路径门槛拉低；数值只允许上调，未达标模块不得为了让门禁变绿而调低。
EXPECTED_MODULE_GATES = {
    'src/backtest': 73,
    'src/backtest/engine': 89,
    'src/risk': 85,
    'src/data/quality': 76,
    'src/data/local_store': 85,
}

# 2026-12-06 分档门槛（CI 定向子集，语句 + 分支口径）。当前四块均 <90，
# 门槛取「有数据 / 无数据」两次实测的较小值向下取整；整体 73 不变。
# 数据口径块 2026-12-06 随 f66d7ce 实测上调 18 → 95（只允许上调，不得回调）。
EXPECTED_OVERALL_FLOOR = 73
EXPECTED_BLOCK_FLOORS = {
    'core_execution': 75,
    'risk': 88,
    'data_contracts': 95,
    'core_usecases': 57,
}

# 各块在测试里至少命中的文件（数据口径按单文件精确匹配，路径写错即 n/a）。
_BLOCK_FILES = {
    'core_execution': 'src\\backtest\\engine\\x.py',
    'risk': 'src\\risk\\rules.py',
    'data_contracts': 'src\\data\\services\\panel_inputs.py',
    'core_usecases': 'src\\core\\x.py',
}


def _pyproject() -> dict:
    return tomllib.loads(PYPROJECT.read_text(encoding='utf-8'))


def test_local_global_gate_pinned():
    """本地全局门槛钉在实测向下取整值。

    2026-11-21 行口径实测 71.04% → 71；2026-11-23 开启 branch = true 后口径变为
    「(语句 + 分支) 覆盖率」，同一套测试实测 68.05% → 68。这是度量口径切换后的
    重新定基，不是下调门槛消红；此后仍只允许上调。
    """
    report = _pyproject()['tool']['coverage']
    assert report['run'].get('branch') is True, '门槛 68 只对分支口径成立，branch 不得关闭'
    assert report['report']['fail_under'] == 68


def test_module_gates_registry_is_pinned():
    """模块门槛登记表必须与已确认清单逐项相等（多一个、少一个都判红）"""
    assert gate.load_gates(PYPROJECT) == EXPECTED_MODULE_GATES


def test_core_chain_gates_at_least_85():
    """撮合内核与风控门槛不得低于 85：低于 85 属「下调门槛消红」，DG-26 禁止

    ``src/backtest`` 整包按实测 73.51% 登记为 73（runner / visualization 稀释），
    ``src/data/quality`` 按 76.78% 登记为 76；两者的防倒退由上面的登记表
    逐项相等保证（改小任何一项都会判红）。
    """
    gates = gate.load_gates(PYPROJECT)
    for module in ('src/backtest/engine', 'src/risk'):
        assert gates[module] >= 85, f'{module} 门槛被下调到 {gates[module]}%'


def _write_coverage_json(path: Path, files: dict) -> None:
    path.write_text(json.dumps({'files': files, 'totals': {}}), encoding='utf-8')


def _summary(covered: int, total: int) -> dict:
    return {'summary': {'covered_lines': covered, 'num_statements': total,
                        'missing_lines': total - covered,
                        'percent_covered': 100.0 * covered / total if total else 100.0}}


def test_aggregate_uses_statements_and_module_prefix_only(tmp_path):
    """聚合只在模块目录内、按语句数加权，不受目录外文件与百分比的干扰"""
    files = {
        'src\\risk\\rules.py': _summary(90, 100),          # 计入：90/100
        'src\\risk\\sub\\deep.py': _summary(10, 20),       # 计入：10/20（子目录也属该模块）
        'src\\risk_extra\\other.py': _summary(0, 50),      # 不计入：前缀不是 src/risk/
        'src\\backtest\\x.py': _summary(0, 10),            # 不计入
    }
    assert gate.aggregate(files, 'src/risk') == (100, 120)
    assert gate.percent(100, 120) == pytest.approx(83.3333, rel=1e-4)


def test_gate_passes_at_threshold(tmp_path):
    """恰好等于门槛即通过（各档均不得判红）"""
    cov = tmp_path / 'coverage.json'
    _write_coverage_json(cov, {
        'src\\risk\\rules.py': _summary(85, 100),
        # 其余已登记模块也要在场：缺文件会被判成「n/a → 不达标」
        'src\\backtest\\strategies\\x.py': _summary(85, 100),
        'src\\backtest\\engine\\base_engine.py': _summary(89, 100),
        'src\\data\\quality\\checker.py': _summary(76, 100),
        'src\\data\\local_store\\store.py': _summary(85, 100),
    })
    assert gate.main(['--coverage-json', str(cov), '--pyproject', str(PYPROJECT)]) == 0


def test_gate_fails_below_threshold(tmp_path, capsys):
    """低于门槛必须退出 1 并打出分子分母"""
    cov = tmp_path / 'coverage.json'
    _write_coverage_json(cov, {
        'src\\risk\\rules.py': _summary(84, 100),
        'src\\backtest\\strategies\\x.py': _summary(90, 100),
        'src\\backtest\\engine\\base_engine.py': _summary(90, 100),
        'src\\data\\quality\\checker.py': _summary(80, 100),
    })
    assert gate.main(['--coverage-json', str(cov), '--pyproject', str(PYPROJECT)]) == 1
    out = capsys.readouterr().out
    assert 'FAIL src/risk' in out
    assert '84/100' in out


def test_gate_fails_when_config_missing(tmp_path):
    """配置段被删时必须报错退出 1，而不是静默通过"""
    bare = tmp_path / 'pyproject.toml'
    bare.write_text('[tool.coverage.report]\nfail_under = 63\n', encoding='utf-8')
    cov = tmp_path / 'coverage.json'
    _write_coverage_json(cov, {'src\\risk\\rules.py': _summary(100, 100)})
    with pytest.raises(SystemExit):
        gate.main(['--coverage-json', str(cov), '--pyproject', str(bare)])


def test_gate_fails_when_report_missing(tmp_path):
    """覆盖率报告缺失时必须退出 1，不能被当成「全达标」"""
    assert gate.main(['--coverage-json', str(tmp_path / 'nope.json'),
                      '--pyproject', str(PYPROJECT)]) == 1


def _branch_summary(covered: int, total: int, covered_branches: int = 0,
                    num_branches: int = 0) -> dict:
    """构造含分支字段的 summary（分档门槛按语句 + 分支判定）。"""
    return {'summary': {'covered_lines': covered, 'num_statements': total,
                        'covered_branches': covered_branches, 'num_branches': num_branches,
                        'missing_lines': total - covered}}


_DATA_SCOPES = (
    'src\\data\\services\\panel_inputs.py',
    'src\\data\\services\\st_status_service.py',
    'src\\data\\quality\\code_migration.py',
    'src\\data\\quality\\quarantine.py',
    'src\\data\\quality\\stale_status.py',
)


def _passing_block_files(*, core_execution: int = 75, risk: int = 88,
                         core_usecases: tuple[int, int] = (57, 100)) -> dict:
    """构造四块恰好达标的报告：核心 75/100、风控 88/100、core 用例按给定值。

    整体 = (75 + 88 + 57) / 300 = 73.33% ≥ 73；数据口径只让 panel_inputs 有 95/100。
    """
    core_covered, core_total = core_usecases
    files = {
        _BLOCK_FILES['core_execution']: _branch_summary(core_execution, 100),
        _BLOCK_FILES['risk']: _branch_summary(risk, 100),
        'src\\core\\market_rules.py': _branch_summary(core_covered, core_total),
        'src\\usecases\\run_backtest.py': _branch_summary(0, 0),
    }
    for scope in _DATA_SCOPES:
        files[scope] = _branch_summary(95, 100) if scope.endswith('panel_inputs.py') \
            else _branch_summary(0, 0)
    return files


def test_block_gates_registry_is_pinned():
    """四块门槛与整体 73 必须与已确认清单逐项相等（改小即判红）"""
    overall, blocks = gate.load_block_config(PYPROJECT)
    assert overall['floor'] == EXPECTED_OVERALL_FLOOR
    assert {name: config['floor'] for name, config in blocks.items()} == EXPECTED_BLOCK_FLOORS
    for name, config in blocks.items():
        assert config['scopes'], f'{name} 的 scopes 不得为空'


def test_block_gates_pass_at_thresholds(tmp_path):
    """四块与整体恰好达线时全部通过"""
    cov = tmp_path / 'coverage.json'
    _write_coverage_json(cov, _passing_block_files())
    assert gate.main(['--blocks', '--coverage-json', str(cov),
                      '--pyproject', str(PYPROJECT)]) == 0


def test_block_gate_fails_below_own_floor(tmp_path, capsys):
    """某块低于各自下限时退出 1，并打印块名、当前值、下限

    整体此时 (75 + 87 + 57) / 300 = 73.0% 仍达标，用于验证分档失败不被整体掩盖。
    """
    cov = tmp_path / 'coverage.json'
    _write_coverage_json(cov, _passing_block_files(risk=87))
    assert gate.main(['--blocks', '--coverage-json', str(cov),
                      '--pyproject', str(PYPROJECT)]) == 1
    out = capsys.readouterr().out
    assert 'PASS 整体' in out
    assert 'FAIL 风控' in out
    assert '87/100' in out
    assert '下限 88%' in out


def test_block_gate_uses_statement_plus_branch(tmp_path, capsys):
    """语句全绿但分支不足同样判红：口径是语句 + 分支，不是纯行覆盖"""
    cov = tmp_path / 'coverage.json'
    files = _passing_block_files()
    files[_BLOCK_FILES['risk']] = _branch_summary(100, 100, covered_branches=0, num_branches=100)
    _write_coverage_json(cov, files)
    assert gate.main(['--blocks', '--coverage-json', str(cov),
                      '--pyproject', str(PYPROJECT)]) == 1
    assert 'FAIL 风控' in capsys.readouterr().out


def test_overall_floor_enforced_even_when_blocks_pass(tmp_path, capsys):
    """四块均达标但整体跌破 73 时仍退出 1：整体下限不被分档覆盖

    core 用例分母放到 1,000 且只有 57%，整体 = 733 / 1,200 = 61.1%。
    """
    cov = tmp_path / 'coverage.json'
    _write_coverage_json(cov, _passing_block_files(core_usecases=(570, 1000)))
    assert gate.main(['--blocks', '--coverage-json', str(cov),
                      '--pyproject', str(PYPROJECT)]) == 1
    out = capsys.readouterr().out
    assert 'FAIL 整体' in out
    assert 'PASS 风控' in out
    assert 'PASS core 与 usecases' in out


def test_block_fails_when_scope_missing(tmp_path, capsys):
    """某块一条文件都没命中（路径写错 / 改名）时必须判红，不能按 100% 静默通过"""
    cov = tmp_path / 'coverage.json'
    files = _passing_block_files()
    for scope in _DATA_SCOPES:
        files.pop(scope)
    _write_coverage_json(cov, files)
    assert gate.main(['--blocks', '--coverage-json', str(cov),
                      '--pyproject', str(PYPROJECT)]) == 1
    out = capsys.readouterr().out
    assert 'FAIL 数据口径' in out
    assert 'n/a' in out


def test_gate_fails_when_module_not_present_in_report(tmp_path, capsys):
    """登记了门槛但报告里一条文件都没命中时必须判红。

    这是「路径写错 / 目录改名 / 用例没收集到」的静默通过形态：分母为 0 时
    百分比按约定是 100.0，直接比大小就会显示 PASS，等于门槛根本没生效。
    """
    cov = tmp_path / 'coverage.json'
    # 只有 src/risk 的文件，src/backtest/engine 与 src/data/quality 一条都没有
    _write_coverage_json(cov, {'src\\risk\\rules.py': _summary(100, 100)})
    assert gate.main(['--coverage-json', str(cov), '--pyproject', str(PYPROJECT)]) == 1
    out = capsys.readouterr().out
    assert 'FAIL src/backtest/engine' in out
    assert 'FAIL src/data/quality' in out
    assert 'n/a' in out
