"""实盘启动护栏与 GUI 收尾退出码的用例（外部审查 2026-12-26 第 13/14 条）。"""

from __future__ import annotations

import inspect
import json
from types import SimpleNamespace

import pytest

from src.utils.live_guard import (
    LiveStartupError,
    assert_live_startup,
    check_live_startup,
)


def _write_limits(tmp_path, payload: dict) -> str:
    path = tmp_path / 'portfolio_risk_limits.json'
    path.write_text(json.dumps(payload), encoding='utf-8')
    return str(path)


def _db(host: str = '127.0.0.1', ssl_ca: str = '') -> SimpleNamespace:
    return SimpleNamespace(host=host, ssl_ca=ssl_ca)


def test_shadow_missing_is_rejected(tmp_path):
    """缺 shadow 键 = 未声明，不得当成已关闭。"""
    path = _write_limits(tmp_path, {'enabled': True})
    problems = check_live_startup(path, _db())
    assert any('shadow' in item for item in problems)
    with pytest.raises(LiveStartupError):
        assert_live_startup(path, _db())


def test_shadow_true_is_rejected(tmp_path):
    path = _write_limits(tmp_path, {'enabled': True, 'shadow': True})
    with pytest.raises(LiveStartupError, match='影子期未显式关闭'):
        assert_live_startup(path, _db())


def test_limits_disabled_is_rejected(tmp_path):
    path = _write_limits(tmp_path, {'enabled': False, 'shadow': False})
    with pytest.raises(LiveStartupError, match='未启用'):
        assert_live_startup(path, _db())


def test_missing_config_is_rejected(tmp_path):
    problems = check_live_startup(tmp_path / 'nope.json', _db())
    assert any('缺失' in item for item in problems)


def test_remote_plaintext_mysql_is_rejected(tmp_path):
    """非本机 + 无 CA：明文连接，启动被拒。"""
    path = _write_limits(tmp_path, {'enabled': True, 'shadow': False})
    with pytest.raises(LiveStartupError, match='明文'):
        assert_live_startup(path, _db(host='10.0.0.5', ssl_ca=''))


def test_remote_with_ca_is_allowed(tmp_path):
    path = _write_limits(tmp_path, {'enabled': True, 'shadow': False})
    assert check_live_startup(path, _db(host='10.0.0.5', ssl_ca='/etc/ca.pem')) == []


def test_local_plaintext_is_allowed(tmp_path):
    """本机明文是既有部署形态，不阻塞实盘。"""
    path = _write_limits(tmp_path, {'enabled': True, 'shadow': False})
    assert check_live_startup(path, _db(host='localhost', ssl_ca='')) == []
    assert_live_startup(path, _db(host='127.0.0.1', ssl_ca=''))


def test_main_has_no_os_exit():
    """GUI 退出不得再用 os._exit 跳过 atexit / 刷盘。"""
    from src import main as main_module

    assert 'os._exit(' not in inspect.getsource(main_module)


def test_shutdown_preserves_exit_code():
    """显式收尾后仍以原退出码退出。"""
    from src import main as main_module

    with pytest.raises(SystemExit) as excinfo:
        main_module._shutdown_and_exit(3, join_timeout=0)
    assert excinfo.value.code == 3


def test_shutdown_preserves_zero_code():
    from src import main as main_module

    with pytest.raises(SystemExit) as excinfo:
        main_module._shutdown_and_exit(0, join_timeout=0)
    assert excinfo.value.code == 0
