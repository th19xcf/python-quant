"""取数层限流口径（2026-12-19）：AkShare / BaoStock 不再零间隔。

口径来源：``QUANT_SOURCE_MIN_INTERVAL`` 默认 0.05s，沿用仓库既有全局限速约定
（``src/data/tencent/client.py`` 默认 min_interval=0.05、
``docs/数据分层与维护说明_2026-11-15.md``「全局限速 min_interval=0.05s 不变」）。
本文件只验证「有实际节流值 + 可配置覆盖 + 单连接串行语义不变」，不测吞吐。
"""

from __future__ import annotations

import importlib
from pathlib import Path

import pytest

from src.data.sources import akshare_schema, baostock_schema
from src.utils import env_settings
from src.utils.env_settings import EnvConfigError, source_min_interval


@pytest.fixture(autouse=True)
def _isolate_dotenv(monkeypatch: pytest.MonkeyPatch) -> None:
    """不受本机 .env 影响：间隔口径只看显式环境变量与默认值。"""
    monkeypatch.setattr(env_settings, 'ENV_FILE', Path('工作区不存在.env'))
    monkeypatch.delenv('QUANT_SOURCE_MIN_INTERVAL', raising=False)


def test_default_interval_is_documented_repo_convention() -> None:
    """默认 0.05s（≤20 QPS）：与腾讯客户端默认值同源，而不是另猜一个数。"""
    assert source_min_interval() == 0.05
    from src.data.tencent.client import TencentClient

    assert TencentClient().limiter.min_interval == 0.05
    assert akshare_schema.REQUEST_LIMITER.min_interval == 0.05
    assert baostock_schema._QUERY_LIMITER.min_interval == 0.05


def test_source_limiters_are_not_zero_and_keep_serial_semantics() -> None:
    """回归：取数层不得退回 ``min_interval=0.0``；限速器仍是全局单实例。"""
    assert akshare_schema.REQUEST_LIMITER.min_interval > 0
    assert baostock_schema._QUERY_LIMITER.min_interval > 0
    # 单连接串行：每次请求都经同一个全局 RateLimiter（max_retries 口径不变）
    assert akshare_schema.REQUEST_LIMITER.max_retries == 3
    assert baostock_schema._QUERY_LIMITER.max_retries == 3


def test_env_override_applies_to_both_sources(monkeypatch: pytest.MonkeyPatch) -> None:
    """``QUANT_SOURCE_MIN_INTERVAL`` 覆盖两个源的间隔；0 可显式关闭节流。"""
    monkeypatch.setenv('QUANT_SOURCE_MIN_INTERVAL', '0.3')
    try:
        assert source_min_interval() == 0.3
        ak = importlib.reload(akshare_schema)
        bao = importlib.reload(baostock_schema)
        assert ak.REQUEST_LIMITER.min_interval == 0.3
        assert bao._QUERY_LIMITER.min_interval == 0.3
        monkeypatch.setenv('QUANT_SOURCE_MIN_INTERVAL', '0')
        assert importlib.reload(akshare_schema).REQUEST_LIMITER.min_interval == 0.0
    finally:
        monkeypatch.delenv('QUANT_SOURCE_MIN_INTERVAL', raising=False)
        importlib.reload(akshare_schema)
        importlib.reload(baostock_schema)
    assert akshare_schema.REQUEST_LIMITER.min_interval == 0.05
    assert baostock_schema._QUERY_LIMITER.min_interval == 0.05


def test_negative_interval_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv('QUANT_SOURCE_MIN_INTERVAL', '-1')
    with pytest.raises(EnvConfigError):
        source_min_interval()
