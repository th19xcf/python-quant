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
- 首个交易日为月初：追加分红全量刷新与前向月度回填；季度首月追加 A5 对拍；
- 周期补跑：状态记在 ``work/logs/ops_chain_periodic_state.json``（各周期上次成功日），
  月首/季度窗口已过且本期尚无成功记录时，在下一个交易日补跑，日志用 ``[catch-up]``
  标记、汇总里补跑步骤带 ``(补跑)`` 后缀，与当日正常步骤区分；
- 周一：追加 token 效率复核与 D8 外部规则探测（周频，与是否交易日无关）。

命令一律复用现有脚本，不新增业务实现
----------------------------------
- 交易日全量：``tools/maintenance_entry.py --force daily``（内部即
  ``tools/daily_update.py --apply --allow-remote --allow-remote-industry-pit``，
  沿用入口锁与路由）；
- 休市日维护：``tools/maintenance_entry.py --force maintenance``；
- 门禁/保鲜：``tools/daily_data_gate.py``（已含 freshness 巡检）；
- 源端漂移：``tools/source_drift_probe.py``；
- L3 lineage：``tools/l3_lineage_check.py --check``（只读门禁）；
- 备份同步与全量对账：``tools/sync_work_backup.py`` +
  ``tools/backup_consistency_check.py --json --sync``（单次遍历完成补齐与逐文件校验）；
  日更内 ``gate`` 步已产出 ``artifacts/data_gate/gate_YYYYMMDD.json`` 时，02 gate 直接
  复用该产物，缺失/日期不符/schema 不符才回退执行 ``tools/daily_data_gate.py``；
- 拐点纸面：``tools/paper_forward_2d/settle.py`` + ``scan.py --append``；
- 月首交易日：``tools/refresh_dividend_monthly.py --apply --allow-standalone
  --standalone-reason ...``（链上独立运行，写入按设计记入 standalone ledger）、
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
开始/结束/耗时/退出码各一行；每条子命令各记 ``[cmd]`` / ``[cmd-end]`` 两行
（命令、退出码、耗时），子进程 stdout/stderr 落
``work/logs/ops_chain_YYYYMMDD_<step>.log``，步骤失败时再追加一行 ``[error]``
聚合（失败命令序号、rc、输出尾部），使 ``rc=1`` 可直接定位，不必事后对账反推。

用法::
    python tools/ops_daily_chain.py --dry-run
    python tools/ops_daily_chain.py --date 2026-11-28 --dry-run
    python tools/ops_daily_chain.py
"""

from __future__ import annotations

import argparse
import json
import os
import re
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
PAPER_DIR = 'tools/paper_forward_2d'
#: 周期步骤 → 周期键；standalone 补跑回填时据此判断本期成员是否都已成功。
STEP_PERIOD = {'dividend': 'monthly', 'oos': 'monthly', 'a5_reconcile': 'quarterly'}
#: 日更内 ``gate`` 步写出的当日门禁报告目录（链上 02 gate 优先复用，避免同一 gate 跑两遍）。
GATE_ARTIFACT_DIR = ROOT / 'artifacts' / 'data_gate'
#: 单步命令默认超时（秒）：取值足够大，只兜住卡死，不误杀公告抓取/全量重建这类正常长步。
DEFAULT_STEP_TIMEOUT_SEC = 7200.0
#: 覆盖默认超时的环境变量（秒）。
TIMEOUT_ENV = 'QUANT_OPS_CHAIN_STEP_TIMEOUT'


@dataclass(frozen=True)
class Step:
    """一个链上步骤；``commands`` 内的命令串行，首个非零即止。"""

    key: str
    title: str
    commands: tuple[tuple[str, ...], ...]
    critical: bool = False
    needs_data: bool = False
    #: 周期分组（monthly / quarterly）；非周期步骤为 None，仅周期组全成功才记状态。
    period: str | None = None
    #: True 表示正常窗口已过、本次为补跑，用于日志与汇总标记。
    catch_up: bool = False
    #: True 表示优先复用日更产出的 ``artifacts/data_gate/gate_YYYYMMDD.json``；
    #: 产物缺失、日期不符或 schema 不符时回退执行本步命令（fail-closed）。
    gate_artifact: bool = False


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


def _first_trading_day_of(year: int, month: int) -> date | None:
    """指定年月的首个交易日（用同一判定入口逐日推进，供月频/季频步骤挂载）。"""
    cursor = date(year, month, 1)
    while cursor.month == month:
        if _market_status(cursor)[0]:
            return cursor
        cursor += timedelta(days=1)
    return None


def _first_trading_day_of_month(day: date) -> date | None:
    return _first_trading_day_of(day.year, day.month)


def _quarter_open(day: date) -> date | None:
    """当季首个交易日（季首月的首个交易日）。"""
    first_month = (day.month - 1) // 3 * 3 + 1
    return _first_trading_day_of(day.year, first_month)


def periodic_state_path() -> Path:
    """周期步骤上次成功日的状态文件（与链日志同目录）。"""
    return LOG_DIR / 'ops_chain_periodic_state.json'


def load_periodic_state(path: Path | str | None = None) -> dict[str, str]:
    """读取 ``{周期: 上次成功日 ISO 字符串}``；文件缺失/损坏按空状态处理。"""
    target = Path(path) if path else periodic_state_path()
    try:
        payload = json.loads(target.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return {}
    if not isinstance(payload, dict):
        return {}
    return {key: value for key, value in payload.items() if isinstance(value, str)}


def _state_date(state: dict[str, str], period: str) -> date | None:
    raw = state.get(period)
    if not raw:
        return None
    try:
        return date.fromisoformat(raw)
    except ValueError:
        return None


def _period_done(state: dict[str, str], period: str, day: date,
                 same_window) -> bool:
    """本期窗口是否已有成功记录（按月/按季比较，跨期自动重跑）。"""
    recorded = _state_date(state, period)
    return recorded is not None and same_window(recorded, day)


def _same_month(left: date, right: date) -> bool:
    return (left.year, left.month) == (right.year, right.month)


def _same_quarter(left: date, right: date) -> bool:
    return (left.year, (left.month - 1) // 3) == (right.year, (right.month - 1) // 3)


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
             needs_data=True, gate_artifact=True),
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
    """交易日链尾的备份同步 + 增量对账兜底（休市日由维护档首组执行）。

    命令顺序有语义：先 ``sync_work_backup`` 补齐 ``work/`` 范围，再跑
    ``backup_consistency_check.py --json --sync`` —— 后者把「镜像补齐」与「逐文件
    SHA256 校验」合成一次遍历（源/备两侧每文件只读一次，缺失或落后当场补齐并复算），
    不再「先 ``mirror_backup`` 全量哈希一遍、再由对账全量哈希一遍」。校验面不变：
    git 范围 + ``mirror_backup.DEFAULT_SUBDIRS`` 全量枚举；差异仍按 missing/behind
    非零退出。对账默认读 ``work/cache/.backup_verify_manifest.json`` 基线，size+mtime
    未变的文件复用结论、只重算变化项（全量复核用手工 ``--full``）。日更里的同名步
    只查 git 范围（--no-mirror），两者不重复。
    """
    return Step('backup', '备份仓同步与增量对账兜底（单次遍历补齐+校验）',
                ((PY, 'tools/sync_work_backup.py'),
                 (PY, 'tools/backup_consistency_check.py', '--json', '--sync')))


def _probe_step() -> Step:
    """链尾只读探活（申万行业指数 / 两融）：每源 1 个请求，失败不改链结果。

    只写 ``data/local_store/meta/external_source_probe.json`` 与自身步骤日志，
    不动任何正式数据表；命令本身永远 rc=0，``degraded`` 仅以 ``[gate]`` 行留痕。
    """
    return Step('ext_probe', '外部源探活（申万行业指数 / 两融，只读）',
                ((PY, 'tools/external_source_probe.py'),))


def _maintenance_step(day: date) -> Step:
    """休市日维护档：备份/账本/巡检/公司行为/质量门禁，全部与行情无关。"""
    return Step('maintenance', '休市日维护档（备份/账本/巡检/公司行为/质量门禁）',
                ((PY, 'tools/maintenance_entry.py', '--force', 'maintenance',
                  '--date', day.isoformat()),),
                critical=True)


def _monthly_steps(day: date, *, catch_up: bool = False) -> tuple[Step, ...]:
    suffix = '（补跑）' if catch_up else ''
    return (
        Step('dividend', f'分红月度全量刷新{suffix}',
             ((PY, 'tools/refresh_dividend_monthly.py', '--apply',
               '--allow-standalone',
               '--standalone-reason', f'ops_daily_chain 月频分红刷新{suffix}',
               '--chain-date', day.isoformat()),),
             needs_data=True, period='monthly', catch_up=catch_up),
        Step('oos', f'前向记录月度回填{suffix}',
             ((PY, 'tools/oos_forward_monthly.py', '--mode', 'auto'),),
             needs_data=True, period='monthly', catch_up=catch_up),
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


def _quarterly_steps(*, catch_up: bool = False) -> tuple[Step, ...]:
    suffix = '（补跑）' if catch_up else ''
    return (
        Step('a5_reconcile', f'A5 与 limit-check 定期比对 + 越界归因（季度）{suffix}',
             ((PY, 'tools/a5_limit_reconcile.py', '--mode', 'all',
               '--output-dir', 'work/a5_reconcile/quarterly'),),
             period='quarterly', catch_up=catch_up),
    )


def build_plan(day: date, state: dict[str, str] | None = None) -> Plan:
    """按交易日历与周期状态选出当日档位与步骤；``gates`` 记录命中的每一条依据。

    ``state`` 为周期步骤上次成功日（``load_periodic_state`` 的结果）：窗口当天
    正常执行；窗口已过且本期尚无成功记录时，在下一个交易日补跑；本期已成功则
    不再重复。
    """
    gates: list[str] = []
    steps: list[Step] = []
    periodic_state = dict(state or {})
    trading, reason = _market_status(day)
    if trading:
        tier = 'full'
        gates.append(f'交易日：全量（{reason}）')
        steps.extend(_daily_steps(day))
        gates.append('每日：备份仓对账兜底')
        steps.append(_backup_step())
        gates.append('链尾：外部源探活（只读，不改链结果）')
        steps.append(_probe_step())
    else:
        tier = 'maintenance'
        gates.append(f'休市日：维护档（{reason}）')
        steps.append(_maintenance_step(day))

    if tier == 'full':
        month_open = _first_trading_day_of_month(day)
        if not _period_done(periodic_state, 'monthly', day, _same_month):
            if month_open == day:
                gates.append('月首交易日：追加分红全量刷新与前向月度回填')
                steps.extend(_monthly_steps(day))
            elif month_open is not None and month_open < day:
                gates.append(
                    f'月频补跑：月首交易日 {month_open.isoformat()} 未完成，本次补跑')
                steps.extend(_monthly_steps(day, catch_up=True))
        quarter_open = _quarter_open(day)
        if not _period_done(periodic_state, 'quarterly', day, _same_quarter):
            if quarter_open == day:
                gates.append('季度首月：追加 A5 与 limit-check 定期比对')
                steps.extend(_quarterly_steps())
            elif quarter_open is not None and quarter_open < day:
                gates.append(
                    f'季度补跑：季首交易日 {quarter_open.isoformat()} 未完成，本次补跑')
                steps.extend(_quarterly_steps(catch_up=True))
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


def step_output_log(log_path: Path, step_key: str) -> Path:
    """单步子进程输出文件（与链日志同目录，按步骤分开）。"""
    return log_path.with_name(f'{log_path.stem}_{step_key}.log')


def _tail_lines(path: Path, limit: int = 3, width: int = 240) -> str:
    """取输出文件末尾若干非空行（用于 ``[error]`` 聚合，读失败返回空串）。"""
    try:
        lines = [line.strip() for line in
                 path.read_text(encoding='utf-8', errors='replace').splitlines()
                 if line.strip()]
    except OSError:
        return ''
    return ' | '.join(line[:width] for line in lines[-limit:])


def gate_artifact_rc(day: date, out_dir: Path | None = None) -> tuple[int, str] | None:
    """读日更当日的门禁产物，返回 ``(rc, 说明)``；不可复用返回 ``None``。

    只有「文件存在 + JSON 可解析 + ``as_of`` 等于当日 + ``checks`` 非空且每条都有
    ``passed`` + 顶层 ``passed`` 是布尔」全部满足才复用；任一不满足即返回 ``None``，
    由调用方回退执行原 gate 命令（fail-closed，绝不因产物异常而跳过门禁）。
    """
    path = (out_dir or GATE_ARTIFACT_DIR) / f'gate_{day:%Y%m%d}.json'
    if not path.is_file():
        return None
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return None
    if not isinstance(payload, dict) or payload.get('as_of') != day.isoformat():
        return None
    if not isinstance(payload.get('passed'), bool):
        return None
    checks = payload.get('checks')
    if not isinstance(checks, dict) or not checks:
        return None
    if any(not isinstance(item, dict) or 'passed' not in item for item in checks.values()):
        return None
    bad = [name for name, item in checks.items() if not item['passed']]
    if bad or not payload['passed']:
        return 1, f'复用日更 gate 产物 {path.name}：未通过（{",".join(bad) or "passed=false"}）'
    return 0, f'复用日更 gate 产物 {path.name}：全部检查通过'


def _step_timeout_from_env(default: float = DEFAULT_STEP_TIMEOUT_SEC) -> float | None:
    """环境变量给出的单步超时（秒）；非法值按默认，``<=0`` 表示不限。"""
    raw = os.environ.get(TIMEOUT_ENV, '').strip()
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError:
        return default
    return value if value > 0 else None


def _run_one(log_path: Path, label: str, index: int, total: int,
             cmd: tuple[str, ...], out_path: Path, run,
             timeout: float | None = None) -> tuple[int, float]:
    """执行单条命令：命令与耗时写链日志，子进程输出追加到 ``out_path``。

    ``timeout`` 给出时给子进程加可配置超时；超时按 ``rc=124`` 结束本步并写明该步
    日志路径（超时只是止损，不替代原有失败判定：没有任何超时结果被当成成功）。
    """
    _append_log(log_path, f'[cmd] {label} ({index}/{total}) $ {" ".join(cmd)}')
    started = time.perf_counter()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    extra = {'timeout': timeout} if timeout else {}
    try:
        with out_path.open('a', encoding='utf-8', errors='replace') as sink:
            completed = run(list(cmd), cwd=str(ROOT), check=False,
                            stdout=sink, stderr=subprocess.STDOUT, **extra)
        rc = completed.returncode
    except TypeError:
        # 测试注入的 runner 不接受输出重定向：退化为只取退出码。
        rc = run(list(cmd), cwd=str(ROOT), check=False).returncode
    except subprocess.TimeoutExpired:
        elapsed = time.perf_counter() - started
        _append_log(log_path,
                    f'[timeout] {label} ({index}/{total}) 超过 {timeout:.0f}s 已终止 '
                    f'out={out_path.name}')
        _append_log(log_path, f'[cmd-end] {label} ({index}/{total}) rc=124 '
                              f'elapsed={elapsed:.1f}s out={out_path.name}')
        return 124, elapsed
    elapsed = time.perf_counter() - started
    _append_log(log_path, f'[cmd-end] {label} ({index}/{total}) rc={rc} '
                          f'elapsed={elapsed:.1f}s out={out_path.name}')
    return rc, elapsed


def run_plan(plan: Plan, *, log_path: Path | None = None,
             runner=None, state_path: Path | None = None,
             step_timeout: float | None = None
             ) -> tuple[int, list[StepResult]]:
    """顺序执行计划；返回 (退出码, 每步结果)。

    ``runner`` 仅供测试注入；``state_path`` 给出时，周期组全部成功才把当日写入
    状态文件（供下次判断是否补跑），为 None 则只执行不记账。``step_timeout`` 为单步
    命令超时秒数（None 表示不限），超时按 ``rc=124`` 记失败。
    """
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
        if step.catch_up:
            _append_log(log_path,
                        f'[catch-up] {label} {step.title}（正常窗口已过，本次补跑）')
        _append_log(log_path, f'[start] {label} {step.title}')
        started = time.perf_counter()
        out_path = step_output_log(log_path, step.key)
        try:
            out_path.write_text(f'{_stamp()} [run] {label} {step.title}\n',
                                encoding='utf-8')
        except OSError as exc:
            sys.stderr.write(f'[chain] 输出日志初始化失败（{out_path}）：{exc}\n')
        rc = 0
        failed_at = 0
        reused = gate_artifact_rc(plan.day) if step.gate_artifact else None
        if reused is not None:
            rc, reuse_detail = reused
            _append_log(log_path, f'[reuse] {label} {reuse_detail}（未重复执行本步命令）')
        commands = () if reused is not None else step.commands
        for cmd_index, cmd in enumerate(commands, 1):
            rc, _elapsed = _run_one(log_path, label, cmd_index,
                                    len(commands), cmd, out_path, run,
                                    timeout=step_timeout)
            if rc != 0:
                failed_at = cmd_index
                break
        elapsed = time.perf_counter() - started
        status = 'ok' if rc == 0 else 'failed'
        note = '补跑' if step.catch_up else ''
        if reused is not None:
            note = f'复用日更 gate 产物（rc={rc}）'
        if rc == 3 and step.key in ('daily', 'maintenance'):
            # maintenance_entry 撞到活跃锁时的退出码：日更/维护档已在别的实例里跑，
            # 不是失败，也不应计入失败数；依赖步骤仍按「数据未就绪」跳过。
            status = 'skipped'
            note = '另一实例持锁，日更已在运行'
        results.append(StepResult(step, status, rc, elapsed, note))
        _append_log(log_path, f'[end] {label} rc={rc} elapsed={elapsed:.1f}s')
        if rc != 0:
            _append_log(
                log_path,
                f'[error] {label} 第 {failed_at}/{len(step.commands)} 条命令失败 '
                f'rc={rc} out={out_path.name} 尾部：'
                f'{_tail_lines(out_path) or "（无输出）"}')
        if rc != 0 and step.critical:
            data_ready = False
            if status == 'skipped':
                _append_log(log_path, f'[skip] {label} {note}；后续依赖步骤将跳过')
            else:
                _append_log(log_path, f'[red] {label} critical 失败，后续依赖步骤将跳过')
    if state_path is not None:
        _record_periodic_success(plan, results, log_path, state_path)
    failed = any(item.status == 'failed' for item in results)
    return (1 if failed else 0), results


def _save_periodic_state(state_path: Path, state: dict[str, str],
                         log_path: Path, updated: list[str]) -> bool:
    """把周期成功日原子落盘并记一行 ``[periodic]``；无更新或写失败返回 False。"""
    if not updated:
        return False
    try:
        state_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = state_path.with_name(state_path.name + '.tmp')
        tmp.write_text(json.dumps(state, ensure_ascii=False, indent=2, sort_keys=True)
                       + '\n', encoding='utf-8')
        tmp.replace(state_path)
    except OSError as exc:
        sys.stderr.write(f'[chain] 周期状态写入失败（{state_path}）：{exc}\n')
        return False
    _append_log(log_path, '[periodic] 记录成功：' + ', '.join(
        f'{period}={state[period]}' for period in updated))
    return True


def _record_periodic_success(plan: Plan, results: list[StepResult],
                             log_path: Path, state_path: Path) -> None:
    """周期组全部成功后写入上次成功日；任一步失败/跳过则不记，留待下次补跑。"""
    state = load_periodic_state(state_path)
    updated: list[str] = []
    for period in dict.fromkeys(step.period for step in plan.steps if step.period):
        members = [item for item in results if item.step.period == period]
        if not members or any(item.status != 'ok' for item in members):
            continue
        if state.get(period) != plan.day.isoformat():
            state[period] = plan.day.isoformat()
            updated.append(period)
    _save_periodic_state(state_path, state, log_path, updated)


def _step_end_rcs(day: date, log_path: Path | None = None) -> dict[str, list[int]]:
    """解析当日链条日志里每个步骤的 ``[end] ... rc=``，返回 ``{步骤: [rc, ...]}``。"""
    path = log_path or log_path_for(day)
    try:
        text = path.read_text(encoding='utf-8')
    except OSError:
        return {}
    found: dict[str, list[int]] = {}
    for match in re.finditer(r'\[end\] \d+ (\S+) rc=(-?\d+)', text):
        found.setdefault(match.group(1), []).append(int(match.group(2)))
    return found


def record_step_recovery(day: date, step_key: str, *, rc: int = 0,
                         reason: str = '', work_dir: str = '',
                         log_path: Path | None = None,
                         state_path: Path | None = None) -> bool:
    """standalone 补跑成功后回填链条台账（只追加，不改写既有行）。

    仅当当日日志里该步骤确有非零 ``rc`` 的 ``[end]`` 记录时才追加
    ``[reconcile]`` 行，正常成功路径不产生噪音；同期其余成员当日也有 ``rc=0``
    记录时补记周期成功，避免下个交易日把已完成的本期再补跑一次。
    返回是否真的追加了对账记录。
    """
    log = log_path or log_path_for(day)
    rcs = _step_end_rcs(day, log)
    if rc != 0 or not any(value != 0 for value in rcs.get(step_key, [])):
        return False
    line = (f'[reconcile] {step_key} rc={rc} 原始失败→standalone 补跑成功'
            f'（{reason or "手工补跑"}）')
    if work_dir:
        line += f'；work_dir={work_dir}'
    _append_log(log, line)

    period = STEP_PERIOD.get(step_key)
    if period is None:
        return True
    members = [key for key, group in STEP_PERIOD.items() if group == period]
    ok = {key: (key == step_key or any(value == 0 for value in rcs.get(key, [])))
          for key in members}
    if not all(ok.values()):
        pending = [key for key, value in ok.items() if not value]
        _append_log(log, f'[reconcile] {period} 暂不记成功：'
                         f'{", ".join(pending)} 当日无 rc=0 记录')
        return True
    state = load_periodic_state(state_path)
    same_window = _same_quarter if period == 'quarterly' else _same_month
    if _period_done(state, period, day, same_window):
        _append_log(log, f'[reconcile] {period} 本期已有成功记录'
                         f'（{state.get(period)}），不重复记')
        return True
    state[period] = day.isoformat()
    _save_periodic_state(state_path or periodic_state_path(), state, log, [period])
    return True


def summarize(plan: Plan, results: list[StepResult], log_path: Path) -> list[str]:
    """≤6 行汇总：日期/门控、成功、失败、跳过、红、日志路径。"""
    ok = [f'{item.step.key}(补跑)' if item.step.catch_up else item.step.key
          for item in results if item.status == 'ok']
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
    parser.add_argument('--step-timeout', type=float, default=None,
                        help=f'单步命令超时秒数（默认 {DEFAULT_STEP_TIMEOUT_SEC:.0f}，'
                             f'可用环境变量 {TIMEOUT_ENV} 覆盖，0 表示不限）')
    args = parser.parse_args(argv)
    day = args.date or date.today()
    plan = build_plan(day, state=load_periodic_state())
    if args.dry_run:
        print_dry_run(plan)
        return 0
    log_path = log_path_for(day)
    timeout = args.step_timeout
    if timeout is None:
        timeout = _step_timeout_from_env()
    elif timeout <= 0:
        timeout = None
    rc, results = run_plan(plan, log_path=log_path,
                           state_path=periodic_state_path(),
                           step_timeout=timeout)
    for line in summarize(plan, results, log_path):
        print(line)
    return rc


if __name__ == '__main__':
    sys.exit(main())
