"""可选依赖隔离回归：把审计里的「屏蔽 akshare/numba」实验固化为用例。

审计结论（2026-12-05）：屏蔽 ``akshare`` + ``numba`` 后，回测内核
``src.backtest.engine.execution_core`` 仍可独立导入（核心引擎分层干净）。
原报告指出推荐链路 ``src.advice`` 与 ``src.tech_analysis.indicators.trend``
会在 import 期因顶层重依赖失败；现已改为惰性导入，本用例固定「导入不受影响、
真正使用时给出清晰 ImportError」的约定。
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

_BLOCK_SCRIPT = r"""
import importlib.abc
import sys

BLOCK = {'akshare', 'numba'}


class Blocker(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in BLOCK:
            raise ImportError('[blocked] ' + fullname)
        return None


sys.meta_path.insert(0, Blocker())

results = {}
for mod in ('src.backtest.engine.execution_core', 'src.advice',
            'src.tech_analysis.indicators.trend'):
    try:
        __import__(mod)
        results[mod] = 'ok'
    except ImportError as exc:
        results[mod] = 'ImportError: ' + str(exc)
    except Exception as exc:  # noqa: BLE001 - 子进程只回传诊断
        results[mod] = type(exc).__name__ + ': ' + str(exc)

# 惰性依赖在真正使用时应给出带安装提示的 ImportError，而不是裸失败
from src.data.financials import collector
from src.tech_analysis.indicators import trend

try:
    collector._akshare()
    results['akshare_error'] = 'no-error'
except ImportError as exc:
    results['akshare_error'] = str(exc)

try:
    trend._sar_core(None, None, None, 0.02, 0.2)
    results['numba_error'] = 'no-error'
except ImportError as exc:
    results['numba_error'] = str(exc)

for key, value in results.items():
    print(key + '\t' + value)
"""


def test_core_engine_imports_without_akshare_or_numba():
    """核心引擎与推荐/指标链路均可在缺少可选依赖时导入，使用时才报清晰错误。"""
    root = Path(__file__).resolve().parents[1]
    completed = subprocess.run(
        [sys.executable, '-c', _BLOCK_SCRIPT], cwd=root,
        capture_output=True, text=True, timeout=180, check=False,
    )
    assert completed.returncode == 0, completed.stderr[-2000:]

    results = dict(
        line.split('\t', 1)
        for line in completed.stdout.strip().splitlines() if line
    )
    assert results['src.backtest.engine.execution_core'] == 'ok'
    assert results['src.advice'] == 'ok'
    assert results['src.tech_analysis.indicators.trend'] == 'ok'
    assert 'akshare' in results['akshare_error']
    assert 'pip install' in results['akshare_error']
    assert 'numba' in results['numba_error']
    assert 'pip install' in results['numba_error']
