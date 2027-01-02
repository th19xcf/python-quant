from __future__ import annotations

import json
import sys
from typing import Any

from tools.daily.plan import _Plan
from tools.daily.steps_gates import _PathRef


def _main_module() -> Any:
    """主文件模块（按调用时取）：路径常量与跨段函数仍是它的单点定义。"""
    import tools.daily_update as main  # noqa: PLC0415 - 反向引用，避免循环导入

    return main


#: 数据仓根（``tools/daily_update.ROOT`` 的延迟引用）。
ROOT = _PathRef("ROOT")


def _period_gate(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_period_gate``（跨段壳：steps_periodic+steps_quotes 共用）。"""
    return _main_module()._period_gate(*args, **kwargs)


def _register_periodic_outputs(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_register_periodic_outputs``（跨段壳）。"""
    return _main_module()._register_periodic_outputs(*args, **kwargs)


def _run_module(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_run_module``（运行器，仍由主文件单点定义）。"""
    return _main_module()._run_module(*args, **kwargs)


def _skip(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_skip``（跨段函数）。"""
    return _main_module()._skip(*args, **kwargs)


def _weekly_mark(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_weekly_mark``（跨段壳）。"""
    return _main_module()._weekly_mark(*args, **kwargs)


def _step_derived_builder(plan: _Plan, dataset: str, script: str,
                          label: str) -> tuple[bool, str]:
    """本地派生表日更：跑 ``tools/<script> --apply``，末根未前进不算失败。

    幂等键：按交易日重写整表，断点分块续算；落盘后由构建脚本自行补登 ledger。
    """
    import polars as pl  # noqa: PLC0415

    from src.data.dataset_contracts import contract_for_key  # noqa: PLC0415

    contract = contract_for_key(dataset)
    target = plan.root / contract.pattern
    try:
        before = target.stat().st_mtime_ns
    except OSError:
        before = 0
    code = _run_module([sys.executable, str(ROOT / 'tools' / script),
                        '--store-root', str(plan.root), '--apply'], label)
    if code != 0:
        return False, f'{script} rc={code}'
    try:
        after = target.stat().st_mtime_ns
    except OSError:
        return False, '未落盘'
    if after == before:
        return True, '无新增未落盘'
    frame = pl.read_parquet(target, columns=[contract.date_column])
    last = str(frame[contract.date_column].max())[:10]
    return True, f'末日 {last} | {frame.height:,} 行 | 已补齐'


def _weekly_gate(plan: _Plan, key: str) -> tuple[bool, str]:
    """通用周频门控：非交易日，或本 ISO 周已执行，则跳过。"""
    if plan.latest.weekday() >= 5:
        return True, f'非交易日（{plan.latest}）'
    iso = plan.latest.isocalendar()
    week = f'{iso[0]}-W{iso[1]:02d}'
    path = plan.root / 'meta' / 'registry' / 'weekly_steps.json'
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        payload = {}
    if payload.get(key) == week:
        return True, f'本周已执行（{week}）'
    return False, week


def _step_weekly_run(plan: _Plan, key: str, label: str,
                     commands: list[list[str]], timeout: float = 7200) -> tuple[bool, str]:
    """按周门控串行执行若干命令（非致命）。"""
    skip, info = _weekly_gate(plan, key)
    if skip:
        return _skip(info)
    ok = False
    try:
        for cmd in commands:
            code = _run_module(cmd, label, timeout=timeout)
            if code != 0:
                return False, f'rc={code}'
        ok = True
    finally:
        # 失败也要登记：子进程可能已写出部分文件，不登记会二次误判预期外改动；
        # 只有成功时才判「期望写入缺失」，避免失败步再叠一层误判。
        _register_periodic_outputs(plan, key, complete=ok)
    _weekly_mark(plan, key, info)
    return True, f'本周已重建（{info}）'


def _step_periodic_run(plan: _Plan, key: str, label: str, commands: list[list[str]],
                       cadence: str, timeout: float = 7200) -> tuple[bool, str]:
    """按周/月门控串行执行若干命令（非致命）。"""
    skip, period = _period_gate(plan, key, cadence)
    if skip:
        return _skip(period)
    ok = False
    try:
        for cmd in commands:
            code = _run_module(cmd, label, timeout=timeout)
            if code != 0:
                return False, f'rc={code}'
        ok = True
    finally:
        _register_periodic_outputs(plan, key, complete=ok)
    _weekly_mark(plan, key, period)
    return True, f'本周期已重建（{period}）'


def _step_periodic_probe(plan: _Plan, key: str, label: str, commands: list[list[str]],
                         cadence: str, timeout: float = 3600) -> tuple[bool, str]:
    """按周/月门控执行；rc=3（源端 EMPTY）视为正常并标记本周期。"""
    skip, period = _period_gate(plan, key, cadence)
    if skip:
        return _skip(period)
    ok = False
    try:
        for cmd in commands:
            code = _run_module(cmd, label, timeout=timeout)
            if code == 3:
                _weekly_mark(plan, key, period)
                return _skip('源端返回 EMPTY，本周期跳过')
            if code != 0:
                return False, f'rc={code}'
        ok = True
    finally:
        _register_periodic_outputs(plan, key, complete=ok)
    _weekly_mark(plan, key, period)
    return True, f'本周期已重建（{period}）'
