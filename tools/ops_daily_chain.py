#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/maintenance_entry.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
r"""每日收盘链：把分散的定时任务按固定顺序串成一条（先只建、不切换调度）。

门控（按交易日历统一判定，不依赖多个 cron）
------------------------------------------
- 交易日：全量日更 → 门禁/保鲜复查 → 待办闭环门禁 → 源端漂移补采 → 拐点纸面记录；
- 休市日（含周末与法定节假日，节假日落在工作日也算休市）：维护档
  （备份同步、账本与 ledger_gate、数据一致性巡检、公司行为与名录、代码质量门禁），
  不跑行情拉取、因子重算、信号与回测；
- 每日备份兜底已并入两档：交易日链尾执行，休市日由维护档首组执行；
- 首个交易日为月初：追加分红全量刷新与前向月度回填；
- 周一：追加 token 效率复核与 D8 外部规则探测（周频，与是否交易日无关）。

命令一律复用现有脚本，不新增业务实现
----------------------------------
- 交易日全量：``tools/maintenance_entry.py --force daily``（内部即
  ``tools/daily_update.py --apply --allow-remote``，沿用入口锁与路由）；
- 休市日维护：``tools/maintenance_entry.py --force maintenance``；
- 门禁/保鲜：``tools/daily_data_gate.py``（已含 freshness 巡检）；
- 源端漂移：``tools/source_drift_probe.py``；
- L3 lineage：``tools/l3_lineage_check.py --check``（只读门禁）；
- 备份对账：``tools/mirror_backup.py`` + ``tools/sync_work_backup.py``；
- 拐点纸面：``work/纸面验证_2日_2026-11-22/settle.py`` + ``scan.py --append``；
- 月首交易日：``tools/refresh_dividend_monthly.py --apply``、
  ``tools/oos_forward_monthly.py --mode auto``；
- 周一：``tools/dispatch_cost_report.py --days 7 --min-calls 30``；
  ``tools/external_rule_monitor.py --check --strict`` + ``--probe --strict``。

失败策略
--------
全量（daily）与维护档（maintenance）均为 critical：失败即标红，并跳过所有依赖
当日数据的后续步骤；其它步骤失败只记录、继续执行。最后统一汇总。

留痕
----
``work/logs/ops_chain_YYYYMMDD.log``：首行记录档位（full / maintenance），每步
开始/结束/耗时/退出码各一行。

用法::
    python tools/ops_daily_chain.py --dry-run
    python tools/ops_daily_chain.py --date 2026-11-28 --dry-run
    python tools/ops_daily_chain.py
"""

from __future__ import annotations

import argparse
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

LOG_DIR = ROOT / 'work' / 'logs'
PY = sys.executable
WEEKDAYS = ('周一', '周二', '周三', '周四', '周五', '周六', '周日')
PAPER_DIR = 'work/纸面验证_2日_2026-11-22'


@dataclass(frozen=True)
class Step:
    """一个链上步骤；``commands`` 内的命令串行，首个非零即止。"""

    key: str
    title: str
    commands: tuple[tuple[str, ...], ...]
    critical: bool = False
    needs_data: bool = False


@dataclass(frozen=True)
class Plan:
    day: date
    tier: str  # full（交易日全量）/ maintenance（休市日维护档）
    gates: tuple[str, ...]
    steps: tuple[Step, ...]


@dataclass
class StepResult:
    step: Step
    status: str  # ok / failed / skipped
    rc: int | None
    elapsed: float
    note: str = ''


def _market_status(day: date) -> tuple[bool, str]:
    """唯一交易日判定入口（与 ``maintenance_entry`` 共用同一函数）。"""
    try:
        from src.data.trading_calendar import trading_status  # noqa: PLC0415

        return trading_status(day)
    except Exception as exc:  # noqa: BLE001 - 日历异常不应让链条失效
        sys.stderr.write(f'[chain] 交易日历不可用（{exc}），按周一~周五回退\n')
        return day.weekday() < 5, '交易日历不可用，按工作日回退'


def _first_trading_day_of_month(day: date) -> date | None:
    """当月首个交易日（用同一判定入口逐日推进，供月频步骤挂载）。"""
    cursor = day.replace(day=1)
    while cursor.month == day.month:
        if _market_status(cursor)[0]:
            return cursor
        cursor += timedelta(days=1)
    return None


def _latest_trading_day(day: date) -> date:
    """不晚于 ``day`` 的最近交易日；纸面记录的信号日取它，避免停在周末。"""
    try:
        from src.data.trading_calendar import previous_trading_day  # noqa: PLC0415

        resolved = previous_trading_day(day, inclusive=True)
        if resolved is not None:
            return resolved
    except Exception as exc:  # noqa: BLE001 - 日历异常不应让链条失效
        sys.stderr.write(f'[chain] 交易日历不可用（{exc}），按周一~周五回退\n')
    while day.weekday() >= 5:
        day -= timedelta(days=1)
    return day


def _daily_steps(day: date) -> tuple[Step, ...]:
    signal_day = _latest_trading_day(day).isoformat()
    return (
        Step('daily', '日更（每日数据维护单入口）',
             ((PY, 'tools/maintenance_entry.py', '--force', 'daily'),),
             critical=True),
        Step('gate', '门禁/保鲜结果复查',
             ((PY, 'tools/daily_data_gate.py'),),
             needs_data=True),
        Step('todo', '待办闭环门禁（待派 = 0）',
             ((PY, 'tools/todo_ledger.py', 'gate'),)),
        Step('l3_lineage', 'L3 lineage 机械校验（只读）',
             ((PY, 'tools/l3_lineage_check.py', '--check'),)),
        Step('drift', '源端漂移基线补采',
             ((PY, 'tools/source_drift_probe.py'),),
             needs_data=True),
        Step('paper', '拐点纸面前向记录（结算 + 扫描）',
             ((PY, f'{PAPER_DIR}/settle.py'),
              (PY, f'{PAPER_DIR}/scan.py', '--date', signal_day, '--append')),
             needs_data=True),
    )


def _backup_step() -> Step:
    """交易日链尾的备份对账兜底（休市日由维护档首组执行）。"""
    return Step('backup', '备份仓对账兜底',
                ((PY, 'tools/mirror_backup.py'), (PY, 'tools/sync_work_backup.py')))


def _maintenance_step(day: date) -> Step:
    """休市日维护档：备份/账本/巡检/公司行为/质量门禁，全部与行情无关。"""
    return Step('maintenance', '休市日维护档（备份/账本/巡检/公司行为/质量门禁）',
                ((PY, 'tools/maintenance_entry.py', '--force', 'maintenance',
                  '--date', day.isoformat()),),
                critical=True)


def _monthly_steps() -> tuple[Step, ...]:
    return (
        Step('dividend', '分红月度全量刷新',
             ((PY, 'tools/refresh_dividend_monthly.py', '--apply'),),
             needs_data=True),
        Step('oos', '前向记录月度回填',
             ((PY, 'tools/oos_forward_monthly.py', '--mode', 'auto'),),
             needs_data=True),
    )


def _monday_steps() -> tuple[Step, ...]:
    return (
        Step('token', 'token 效率复核',
             ((PY, 'tools/dispatch_cost_report.py', '--days', '7',
               '--min-calls', '30'),)),
        Step('external_rule', 'D8 外部规则变更探测（周频）',
             ((PY, 'tools/external_rule_monitor.py', '--check', '--strict'),
              (PY, 'tools/external_rule_monitor.py', '--probe', '--strict'))),
    )


def _quarterly_steps() -> tuple[Step, ...]:
    return (
        Step('a5_reconcile', 'A5 与 limit-check 定期比对 + 越界归因（季度）',
             ((PY, 'tools/a5_limit_reconcile.py', '--mode', 'all',
               '--output-dir', 'work/a5_reconcile/quarterly'),)),
    )


def build_plan(day: date) -> Plan:
    """按交易日历选出当日档位与步骤；``gates`` 记录命中的每一条依据。"""
    gates: list[str] = []
    steps: list[Step] = []
    trading, reason = _market_status(day)
    if trading:
        tier = 'full'
        gates.append(f'交易日：全量（{reason}）')
        steps.extend(_daily_steps(day))
        gates.append('每日：备份仓对账兜底')
        steps.append(_backup_step())
    else:
        tier = 'maintenance'
        gates.append(f'休市日：维护档（{reason}）')
        steps.append(_maintenance_step(day))

    month_open = _first_trading_day_of_month(day)
    if tier == 'full' and month_open == day:
        gates.append('月首交易日：追加分红全量刷新与前向月度回填')
        steps.extend(_monthly_steps())
        if day.month in (1, 4, 7, 10):
            gates.append('季度首月：追加 A5 与 limit-check 定期比对')
            steps.extend(_quarterly_steps())
    if day.weekday() == 0:
        gates.append('周一：追加 token 效率复核与 D8 外部规则探测')
        steps.extend(_monday_steps())
    return Plan(day=day, tier=tier, gates=tuple(gates), steps=tuple(steps))


def log_path_for(day: date) -> Path:
    return LOG_DIR / f'ops_chain_{day:%Y%m%d}.log'


def _stamp() -> str:
    return datetime.now().isoformat(timespec='seconds')


def _append_log(log_path: Path, line: str) -> None:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    try:
        with log_path.open('a', encoding='utf-8') as handle:
            handle.write(f'{_stamp()} {line}\n')
    except OSError as exc:
        sys.stderr.write(f'[chain] 日志写入失败（{log_path}）：{exc}\n')


def run_plan(plan: Plan, *, log_path: Path | None = None,
             runner=None) -> tuple[int, list[StepResult]]:
    """顺序执行计划；返回 (退出码, 每步结果)。``runner`` 仅供测试注入。"""
    run = runner or subprocess.run
    log_path = log_path or log_path_for(plan.day)
    _append_log(log_path, f'[plan] tier={plan.tier} gates={";".join(plan.gates)} '
                          f'steps={len(plan.steps)}')
    results: list[StepResult] = []
    data_ready = True
    for index, step in enumerate(plan.steps, 1):
        label = f'{index:02d} {step.key}'
        if not data_ready and step.needs_data:
            results.append(StepResult(step, 'skipped', None, 0.0, '依赖日更，已跳过'))
            _append_log(log_path, f'[skip] {label} {step.title}（依赖日更，已跳过）')
            continue
        _append_log(log_path, f'[start] {label} {step.title}')
        started = time.perf_counter()
        rc = 0
        for cmd in step.commands:
            rc = run(list(cmd), cwd=str(ROOT), check=False).returncode
            if rc != 0:
                break
        elapsed = time.perf_counter() - started
        status = 'ok' if rc == 0 else 'failed'
        note = ''
        if rc == 3 and step.key in ('daily', 'maintenance'):
            # maintenance_entry 撞到活跃锁时的退出码：日更/维护档已在别的实例里跑，
            # 不是失败，也不应计入失败数；依赖步骤仍按「数据未就绪」跳过。
            status = 'skipped'
            note = '另一实例持锁，日更已在运行'
        results.append(StepResult(step, status, rc, elapsed, note))
        _append_log(log_path, f'[end] {label} rc={rc} elapsed={elapsed:.1f}s')
        if rc != 0 and step.critical:
            data_ready = False
            if status == 'skipped':
                _append_log(log_path, f'[skip] {label} {note}；后续依赖步骤将跳过')
            else:
                _append_log(log_path, f'[red] {label} critical 失败，后续依赖步骤将跳过')
    failed = any(item.status == 'failed' for item in results)
    return (1 if failed else 0), results


def summarize(plan: Plan, results: list[StepResult], log_path: Path) -> list[str]:
    """≤6 行汇总：日期/门控、成功、失败、跳过、红、日志路径。"""
    ok = [item.step.key for item in results if item.status == 'ok']
    failed = [f'{item.step.key}(rc={item.rc})'
              for item in results if item.status == 'failed']
    skipped = [item.step.key for item in results if item.status == 'skipped']
    red = [item.step.key for item in results
           if item.status == 'failed' and item.step.critical]
    lines = [
        f'[chain] {plan.day} {WEEKDAYS[plan.day.weekday()]} '
        f'档位={plan.tier} 门控：{"；".join(plan.gates)}',
        '[chain] 成功：' + (', '.join(ok) or '无'),
        '[chain] 失败：' + (', '.join(failed) or '无'),
        '[chain] 跳过：' + (', '.join(skipped) or '无'),
    ]
    if red:
        lines.append('[chain] 红：' + ', '.join(red) + ' → 依赖步骤已跳过')
    try:
        shown = log_path.relative_to(ROOT)
    except ValueError:
        shown = log_path
    lines.append(f'[chain] 日志：{shown}')
    return lines


def print_dry_run(plan: Plan) -> None:
    """只打印今日会跑哪些步骤、依据哪条门控、调用什么命令。"""
    print(f'[chain] 日期 {plan.day} {WEEKDAYS[plan.day.weekday()]} '
          f'档位={plan.tier} 门控：{"；".join(plan.gates)}')
    print(f'[chain] 共 {len(plan.steps)} 步（dry-run，不执行）')
    if not plan.steps:
        return
    for index, step in enumerate(plan.steps, 1):
        tag = ' [critical]' if step.critical else ''
        print(f'[chain]   {index:02d} {step.key} {step.title}{tag}')
        for cmd in step.commands:
            print('[chain]      ' + ' '.join(cmd))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog='python tools/ops_daily_chain.py',
        description='每日收盘链：按日期门控串行日更/复查/补采/备份/纸面记录',
    )
    parser.add_argument('--date', type=date.fromisoformat, default=None,
                        help='用于门控判断的日期（YYYY-MM-DD，默认今天）')
    parser.add_argument('--dry-run', action='store_true',
                        help='只打印计划，不执行、不写日志')
    args = parser.parse_args(argv)
    day = args.date or date.today()
    plan = build_plan(day)
    if args.dry_run:
        print_dry_run(plan)
        return 0
    log_path = log_path_for(day)
    rc, results = run_plan(plan, log_path=log_path)
    for line in summarize(plan, results, log_path):
        print(line)
    return rc


if __name__ == '__main__':
    sys.exit(main())
