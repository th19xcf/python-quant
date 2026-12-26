"""实盘启动护栏：影子期未显式关闭、或远程 MySQL 明文时拒绝启动。

来由
----
外部审查（2026-12-26，工程侧第 13/14 条）指出两处静默降级：随包配置
``config/portfolio_risk_limits.json`` 为 ``shadow=true``（组合限额只记账不拦截）；
``DATABASE__SSL_CA`` 留空时到非本机库的连接为明文。研究 / 回测链路照旧只记账，
本模块只服务实盘启动入口（``python -m src.main --live``），
**不改任何阈值、不改回测与风控口径**。

判定口径（三条全部通过才放行）
------------------------------
1. ``shadow`` 必须在配置文件里**显式**写成 ``false``；缺键或 ``true`` 一律拒绝——
   缺键会被 dataclass 默认值解释为「未声明」，不能当成已关闭。
2. ``enabled`` 必须为 ``true``；组合限额关闭等于没有限额。
3. 数据库 host 属本机（``localhost`` / ``127.0.0.1`` / ``::1``）时允许明文；
   非本机必须配置 ``DATABASE__SSL_CA``，否则拒绝。
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

#: 视为本机、允许明文 MySQL 的 host 集合（与 ``DatabaseSettings`` 告警口径一致）
LOCAL_HOSTS = frozenset({'localhost', '127.0.0.1', '::1'})


class LiveStartupError(RuntimeError):
    """实盘启动护栏未通过；``src.main`` 按启动失败处理（退出码 1）。"""


def _resolve_config_path(risk_limits_path: str | Path | None) -> Path:
    if risk_limits_path is not None:
        return Path(risk_limits_path)
    from src.risk.portfolio_limits import DEFAULT_CONFIG_PATH

    return DEFAULT_CONFIG_PATH


def _read_payload(path: Path) -> dict[str, Any]:
    """读原始 JSON：护栏必须看到「显式写出的键」，不能只看反序列化后的默认值。"""
    if not path.is_file():
        return {}
    payload = json.loads(path.read_text(encoding='utf-8'))
    if not isinstance(payload, dict):
        raise LiveStartupError(f'组合风险限额配置顶层必须是对象：{path}')
    return payload


def check_live_startup(risk_limits_path: str | Path | None = None,
                       database: Any = None) -> list[str]:
    """返回实盘启动阻塞项清单；空列表表示可以进入实盘。"""
    path = _resolve_config_path(risk_limits_path)
    payload = _read_payload(path)
    problems: list[str] = []
    if not payload:
        problems.append(f'组合风险限额配置缺失：{path}（无法确认影子期已关闭）')
    else:
        if payload.get('enabled') is not True:
            problems.append(
                f'组合风险限额未启用（enabled={payload.get("enabled")!r}）：实盘必须开限额')
        if payload.get('shadow') is not False:
            problems.append(
                f'影子期未显式关闭（shadow={payload.get("shadow")!r}）：'
                f'须在 {path} 显式写 "shadow": false')

    if database is None:
        from src.utils.config import get_config

        database = get_config().database
    host = str(getattr(database, 'host', '') or '')
    ssl_ca = str(getattr(database, 'ssl_ca', '') or '')
    if host not in LOCAL_HOSTS and not ssl_ca:
        problems.append(
            f'MySQL 明文连接：host={host or "unknown"} 非本机且 DATABASE__SSL_CA 为空')
    return problems


def assert_live_startup(risk_limits_path: str | Path | None = None,
                        database: Any = None) -> None:
    """实盘启动前置断言：任一阻塞项命中即抛 :class:`LiveStartupError`。"""
    problems = check_live_startup(risk_limits_path, database)
    if problems:
        raise LiveStartupError('实盘启动被拒：' + '；'.join(problems))


__all__ = [
    'LOCAL_HOSTS',
    'LiveStartupError',
    'assert_live_startup',
    'check_live_startup',
]
