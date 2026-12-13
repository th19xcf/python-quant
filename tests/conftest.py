"""
pytest 全局配置

UI 相关测试使用 Qt 离屏平台，避免依赖真实显示器。
环境变量必须在导入 PySide6 之前设置，因此放在 conftest 顶部。
"""

import functools
import importlib
import json
import os
import sys
import warnings

_external_qpa_platform = os.environ.get("QT_QPA_PLATFORM")
if _external_qpa_platform and _external_qpa_platform.lower() != "offscreen":
    warnings.warn(
        f"检测到外部已设置 QT_QPA_PLATFORM={_external_qpa_platform!r}，"
        "UI 测试可能跑在真实显示环境；如需离屏请显式设置 QT_QPA_PLATFORM=offscreen",
        stacklevel=2,
    )

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
os.environ.setdefault("PYQTGRAPH_QT_OPENGL", "software")

from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
OFFLINE_REGISTRY = ROOT / 'config' / 'test_offline_registry.json'


def _store_root() -> Path:
    """``DATA__LOCAL_STORE_PATH`` 指定的列存根目录（缺省为仓库内默认路径）。"""
    raw = (os.environ.get('DATA__LOCAL_STORE_PATH') or '').strip()
    if not raw:
        return ROOT / 'data' / 'local_store'
    path = Path(raw)
    return path if path.is_absolute() else ROOT / path


def data_store_available() -> bool:
    """真实列存是否可用。

    CI 检出不含被 ``.gitignore`` 忽略的 ``data/local_store``，那里只应跑
    「不依赖真实列存」的用例。判据是 ``quotes`` 域下至少有一条 parquet，
    避免把空目录误认成有数据；``QUANT_TEST_FORCE_OFFLINE=1`` 可在本机模拟
    离线环境做自查。
    """
    if os.environ.get('QUANT_TEST_FORCE_OFFLINE') == '1':
        return False
    quotes = _store_root() / 'quotes'
    if not quotes.is_dir():
        return False
    return next(quotes.rglob('*.parquet'), None) is not None


@functools.lru_cache(maxsize=1)
def _offline_registry() -> dict:
    """读取 ``config/test_offline_registry.json``（缺失时退化为空登记表）。"""
    if not OFFLINE_REGISTRY.is_file():
        return {'registered': frozenset(), 'requires_data': {}, 'known_failures': {}}
    payload = json.loads(OFFLINE_REGISTRY.read_text(encoding='utf-8'))
    registered = frozenset(entry['path'] if isinstance(entry, dict) else entry
                           for entry in payload.get('registered', []))
    requires_data = {nodeid: (entry.get('reason') or '')
                     for nodeid, entry in payload.get('requires_data', {}).items()}
    known_failures = dict(payload.get('known_failures', {}))
    return {'registered': registered,
            'requires_data': requires_data,
            'known_failures': known_failures}


def _relative_test_path(path: Path) -> str | None:
    try:
        return path.resolve().relative_to(ROOT).as_posix()
    except ValueError:  # pragma: no cover - 只收集仓库内 tests/ 下的用例
        return None


def pytest_collection_modifyitems(config, items):
    """离线环境自动跳过依赖真实列存的用例，并对未登记测试文件告警。

    跳过依据登记表 ``requires_data``（nodeid → 原因），不逐文件改源码；结
    构上仍支持在用例上显式写 ``@pytest.mark.requires_data``。未登记的新测
    试文件只发 ``PytestWarning``，不影响退出码。
    """
    registry = _offline_registry()
    registered = registry['registered']
    requires_data = registry['requires_data']
    unregistered: set[str] = set()
    marked = []
    for item in items:
        rel = _relative_test_path(Path(str(item.path)))
        if rel is not None and rel not in registered:
            unregistered.add(rel)
        reason = requires_data.get(item.nodeid)
        if reason is not None:
            item.add_marker(pytest.mark.requires_data(reason))
        if item.get_closest_marker('requires_data'):
            marked.append(item)
    if unregistered:
        warnings.warn(
            '以下测试文件未登记 config/test_offline_registry.json：'
            + '、'.join(sorted(unregistered))
            + '（若依赖 data/local_store 请登记 requires_data，否则补登记 category=offline）',
            pytest.PytestWarning,
            stacklevel=1,
        )
    if data_store_available():
        return
    skip = pytest.mark.skip(reason='离线环境缺少 data/local_store 真实列存')
    for item in marked:
        item.add_marker(skip)


@pytest.fixture(autouse=True)
def _isolate_advice_artifacts(tmp_path_factory, monkeypatch):
    """把推荐链路的默认写盘目录重定向到临时目录。

    `pipeline.generate` 调 `run_ic_monitor` 时未传 `out_dir`，默认写到仓库
    `reports/advice/ic_monitor`；全量 pytest 会因此把夹具快照写进真实产物。
    """
    root = tmp_path_factory.mktemp('advice_artifacts')
    base = root / 'reports' / 'advice'

    def _monitor_dir() -> Path:
        return base / 'ic_monitor'

    def _daily_dir(project_root=None) -> Path:
        return base / 'daily'

    def _default_dirs() -> tuple[Path, Path]:
        return base, base / 'state'

    from src.advice import ic_monitor, pipeline

    usecase = importlib.import_module('src.usecases.get_daily_recommendations')

    monkeypatch.setattr(ic_monitor, '_monitor_dir', _monitor_dir)
    monkeypatch.setattr(pipeline, 'default_daily_dir', _daily_dir)
    monkeypatch.setattr(usecase, '_default_dirs', _default_dirs)



@pytest.fixture(autouse=True)
def _allow_standalone_dataset_write(request, monkeypatch):
    """写入层闸门（``dataset_contracts.check_write_context``，2026-11-22 接入）要求
    调度令牌或显式放行。单测不经 ``tools/daily_update.py`` 调度，统一按「独立写」
    放行；ledger 落在各测试自己的 store 根（通常是 tmp_path）。

    需要验证闸门本身拒绝行为的用例，加 ``@pytest.mark.write_gate`` 即可跳过放行。
    """
    if request.node.get_closest_marker('write_gate'):
        return
    monkeypatch.delenv('QUANT_RUN_TOKEN', raising=False)
    monkeypatch.setenv('QUANT_ALLOW_STANDALONE', '1')
    monkeypatch.setenv('QUANT_STANDALONE_REASON', 'pytest')


@pytest.fixture(autouse=True)
def _isolate_daily_structured_artifacts(tmp_path_factory, monkeypatch):
    """把日更的结构化产物（对账摘要 / 状态卡）重定向到临时目录。

    ``tools.daily_update.WORK_LOG_DIR`` 默认落在仓库 ``work/logs``；单测直接调
    ``_step_manifest`` 时会用假日期覆盖正式摘要（2026-12-11 实测：82 次 pytest 写把
    ``manifest_reconcile_summary_20261127.json`` 反复覆盖成测试夹具）。这里统一改道，
    正式目录只留真实 run 的产物。
    """
    try:
        module = importlib.import_module('tools.daily_update')
    except ImportError:  # pragma: no cover - 模块不可导入时由对应用例自行失败
        return
    base = tmp_path_factory.mktemp('daily_artifacts')
    monkeypatch.setattr(module, 'WORK_LOG_DIR', base)


@pytest.fixture(scope="session", autouse=True)
def _shutdown_shared_backtest_resources():
    """会话收尾显式回收回测长驻取数资源（线程池/子进程池）。

    只靠 ``run_backtest`` 的 ``atexit`` 兜底会把回收推迟到解释器 finalize：
    ``concurrent.futures`` 的线程池已由 ``threading._register_atexit(_python_exit)``
    先行 join，再 shutdown 已拆解的池在 Windows 上会触发 0xC0000409（``__fastfail``，
    无 traceback）。这里在 pytest 仍能正常执行 Python 的阶段调用幂等 ``shutdown()``。

    只在模块已被用例导入时才调用，避免为收尾额外承担导入开销与副作用。
    """
    yield
    module = sys.modules.get('src.usecases.run_backtest')
    if module is not None:
        module.shutdown()


@pytest.fixture(scope="session")
def qapp():
    """会话级 QApplication，供 UI 测试复用。"""
    from PySide6.QtWidgets import QApplication

    app = QApplication.instance() or QApplication([])
    yield app
