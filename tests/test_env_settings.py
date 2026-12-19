"""运行时环境变量收口（P2-2）的启动校验、默认值与开关行为测试。"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

import pytest

from src.utils import env_settings
from src.utils.env_settings import (
    ENV_SPECS,
    EnvConfigError,
    EnvSpec,
    build_workers,
    daily_fill_workers,
    daily_lock_max_hours,
    get_env,
    indicator_params_override,
    limit_input_mode,
    mem_trace_enabled,
    skip_mysql_enabled,
    sw_allow_insecure,
    validate_env_settings,
)


@pytest.fixture(autouse=True)
def _isolate_dotenv(monkeypatch: pytest.MonkeyPatch) -> None:
    """测试只依赖显式设置的环境变量，不受本机 .env 影响。"""
    monkeypatch.setattr(env_settings, 'ENV_FILE', Path('工作区不存在.env'))


def test_missing_required_env_raises_clear_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv('QUANT_TEST_REQUIRED', raising=False)
    spec = EnvSpec(
        name='QUANT_TEST_REQUIRED', kind='str', required=True,
        description='测试用必填变量',
    )
    with pytest.raises(EnvConfigError) as excinfo:
        validate_env_settings([spec])
    message = str(excinfo.value)
    assert 'QUANT_TEST_REQUIRED' in message
    assert '缺少必填环境变量' in message


def test_invalid_type_raises_clear_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv('QUANT_DAILY_LOCK_MAX_HOURS', 'abc')
    with pytest.raises(EnvConfigError) as excinfo:
        validate_env_settings([ENV_SPECS['QUANT_DAILY_LOCK_MAX_HOURS']])
    message = str(excinfo.value)
    assert 'QUANT_DAILY_LOCK_MAX_HOURS' in message
    assert 'abc' in message

    monkeypatch.setenv('QUANT_LIMIT_INPUT', 'legacy')
    with pytest.raises(EnvConfigError) as excinfo:
        get_env('QUANT_LIMIT_INPUT')
    assert 'legacy' in str(excinfo.value)


def test_defaults_apply_when_env_absent(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (
        'QUANT_LIMIT_INPUT',
        'QUANT_DAILY_LOCK_MAX_HOURS',
        'SW_ALLOW_INSECURE',
        'QUANT_MEM_TRACE',
        'QUANT_INDICATOR_PARAMS_PATH',
    ):
        monkeypatch.delenv(name, raising=False)
    assert limit_input_mode() == 'table'
    assert daily_lock_max_hours() == 12.0
    assert sw_allow_insecure() is False
    assert mem_trace_enabled() is False
    assert indicator_params_override() is None
    # 显式空串与未设置等价（保留历史默认行为）
    monkeypatch.setenv('QUANT_LIMIT_INPUT', '  ')
    assert limit_input_mode() == 'table'


def test_validate_env_settings_resolves_all_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ENV_SPECS:
        monkeypatch.delenv(name, raising=False)
    resolved = validate_env_settings()
    assert resolved['QUANT_LIMIT_INPUT'] == 'table'
    assert resolved['QUANT_DAILY_LOCK_MAX_HOURS'] == 12.0


def test_daily_fill_workers_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv('QUANT_DAILY_FILL_WORKERS', raising=False)
    assert daily_fill_workers() == 4
    monkeypatch.setenv('QUANT_DAILY_FILL_WORKERS', '6')
    assert daily_fill_workers() == 6
    monkeypatch.setenv('QUANT_DAILY_FILL_WORKERS', '0')
    assert daily_fill_workers() == 1


def test_build_workers_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv('QUANT_BUILD_WORKERS', raising=False)
    assert build_workers() == 4
    monkeypatch.setenv('QUANT_BUILD_WORKERS', '8')
    assert build_workers() == 8
    monkeypatch.setenv('QUANT_BUILD_WORKERS', '0')
    assert build_workers() == 1


def test_limit_input_switch_changes_behavior(monkeypatch: pytest.MonkeyPatch) -> None:
    from src.backtest.engine.limit_table_rules import limit_table_enabled

    monkeypatch.setenv('QUANT_LIMIT_INPUT', 'table')
    assert limit_table_enabled() is True
    monkeypatch.setenv('QUANT_LIMIT_INPUT', 'self')
    assert limit_table_enabled() is False


def test_indicator_path_switch_changes_behavior(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    from src.ui.indicator_parameters import params_path

    target = tmp_path / 'custom_indicator_params.json'
    monkeypatch.setenv('QUANT_INDICATOR_PARAMS_PATH', str(target))
    assert params_path() == target
    monkeypatch.delenv('QUANT_INDICATOR_PARAMS_PATH', raising=False)
    assert params_path() != target


def test_mem_trace_and_changelog_switches(monkeypatch: pytest.MonkeyPatch) -> None:
    from src.utils.env_settings import changelog_operator

    monkeypatch.setenv('QUANT_MEM_TRACE', '1')
    assert mem_trace_enabled() is True
    monkeypatch.setenv('QUANT_MEM_TRACE', '0')
    assert mem_trace_enabled() is False

    monkeypatch.setenv('QUANT_CHANGELOG_OPERATOR', 'tester')
    assert changelog_operator() == 'tester'
    monkeypatch.delenv('QUANT_CHANGELOG_OPERATOR', raising=False)
    assert changelog_operator() == 'system'


# ---------------------------------------------------------------------------
# 双轨合并：QUANT_SKIP_MYSQL 只保留 env_settings 一个解析入口
# ---------------------------------------------------------------------------

#: registry 默认值快照：默认值属于既有行为，改动必须同步本表并说明理由。
EXPECTED_DEFAULTS = {
    'QUANT_LIMIT_INPUT': 'table',
    'QUANT_CHANGELOG_TASK': '',
    'QUANT_CHANGELOG_OPERATOR': 'system',
    'QUANT_INDICATOR_PARAMS_PATH': '',
    'QUANT_MA_PERIODS_PATH': '',
    'SW_CA_BUNDLE': '',
    'SW_ALLOW_INSECURE': False,
    'TDX_ONLINE_SERVERS': '',
    'QUANT_MANIFEST_FULL_HASH': False,
    'QUANT_MANIFEST_HASH_CACHE': '',
    'QUANT_MANIFEST_PARALLEL_WORKERS': 1,
    'QUANT_DAILY_FILL_WORKERS': 4,
    'QUANT_BUILD_WORKERS': 4,
    'QUANT_SOURCE_MIN_INTERVAL': 0.05,
    'QUANT_MEM_TRACE': False,
    'QUANT_SKIP_MYSQL': False,
    'QUANT_CLOSE_FUND_DIVIDEND_PENDING_SCOPE': '',
    'QUANT_CLOSE_FUND_DIVIDEND_PENDING': '',
    'QUANT_ALLOW_STANDALONE': '',
    'QUANT_STANDALONE_REASON': '',
    'QUANT_RUN_TOKEN': '',
    'QUANT_RUN_TOKEN_FILE': '',
    'QUANT_DAILY_LOCK_MAX_HOURS': 12.0,
    'QUANT_MAINT_LOCK_MAX_HOURS': 12.0,
    'QUANT_TOOL_CALLS': '',
    'QUANT_SESSION_USAGE_ROOT': '',
}


def _skip_mysql_readers() -> dict[str, Callable[[], bool]]:
    """三处历史读点：统一后必须给出同一结果（不允许再有第二套解析）。"""
    from src.main import _env_skip_mysql as from_main  # noqa: PLC0415
    from tools.build_universe_exclusions import _env_skip_mysql as from_tool  # noqa: PLC0415

    return {
        'env_settings.skip_mysql_enabled': skip_mysql_enabled,
        'src.main._env_skip_mysql': from_main,
        'tools.build_universe_exclusions._env_skip_mysql': from_tool,
    }


def test_skip_mysql_both_tracks_agree_on_value_matrix(monkeypatch: pytest.MonkeyPatch) -> None:
    """两轨一致性：同一取值在 registry 与两处入口读点结果完全相同。"""
    readers = _skip_mysql_readers()
    for raw in ('1', 'true', 'yes', 'on', 'TRUE', ' On '):
        monkeypatch.setenv('QUANT_SKIP_MYSQL', raw)
        results = {name: fn() for name, fn in readers.items()}
        assert set(results.values()) == {True}, (raw, results)
    for raw in ('0', 'false', 'no', 'off', 'OFF'):
        monkeypatch.setenv('QUANT_SKIP_MYSQL', raw)
        results = {name: fn() for name, fn in readers.items()}
        assert set(results.values()) == {False}, (raw, results)


def test_skip_mysql_on_is_true_everywhere(monkeypatch: pytest.MonkeyPatch) -> None:
    """问题复现点：``on`` 在各处都应为真（历史上入口脚本静默当作假/registry 报错）。"""
    monkeypatch.setenv('QUANT_SKIP_MYSQL', 'on')
    assert skip_mysql_enabled() is True
    for name, fn in _skip_mysql_readers().items():
        assert fn() is True, name


def test_skip_mysql_invalid_bool_raises_clear_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """非法布尔值：各处统一抛出带变量名与取值的 EnvConfigError，不静默回落。"""
    monkeypatch.setenv('QUANT_SKIP_MYSQL', 'enabled')
    for name, fn in _skip_mysql_readers().items():
        with pytest.raises(EnvConfigError) as excinfo:
            fn()
        message = str(excinfo.value)
        assert 'QUANT_SKIP_MYSQL' in message and 'enabled' in message, name
    with pytest.raises(EnvConfigError):
        validate_env_settings([ENV_SPECS['QUANT_SKIP_MYSQL']])


def test_skip_mysql_priority_env_over_dotenv_over_default(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    """优先级固定：进程环境变量 > 配置文件（.env） > 默认值，且三条路径一致。"""
    env_file = tmp_path / '.env'
    env_file.write_text('QUANT_SKIP_MYSQL=on\n', encoding='utf-8')
    monkeypatch.setattr(env_settings, 'ENV_FILE', env_file)
    monkeypatch.setattr(env_settings, '_env_file_cache', {'mtime': None, 'values': {}})

    monkeypatch.delenv('QUANT_SKIP_MYSQL', raising=False)
    assert {fn() for fn in _skip_mysql_readers().values()} == {True}  # .env > 默认

    monkeypatch.setenv('QUANT_SKIP_MYSQL', '0')
    assert {fn() for fn in _skip_mysql_readers().values()} == {False}  # 环境变量 > .env

    monkeypatch.delenv('QUANT_SKIP_MYSQL', raising=False)
    monkeypatch.setattr(env_settings, 'ENV_FILE', Path('工作区不存在.env'))
    assert {fn() for fn in _skip_mysql_readers().values()} == {False}  # 默认不变


def test_registry_defaults_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    """默认值逐值不变：registry 解析出的默认值与迁移前快照完全一致。"""
    for name in ENV_SPECS:
        monkeypatch.delenv(name, raising=False)
    assert validate_env_settings() == EXPECTED_DEFAULTS
