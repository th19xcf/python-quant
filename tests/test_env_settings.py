"""运行时环境变量收口（P2-2）的启动校验、默认值与开关行为测试。"""

from __future__ import annotations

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
