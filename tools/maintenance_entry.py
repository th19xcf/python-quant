#!/usr/bin/env python3
r"""数据维护统一入口：按当天是否交易日自动路由「全量日更 / 休市日维护档」，并用入口锁防撞车。

两档共用同一个交易日判定入口 ``src.data.trading_calendar.trading_status``：

- **交易日 → 全量**：``tools/daily_update.py --apply --allow-remote
  --allow-remote-industry-pit``（现有 57 步 STEP_PLAN）；
- **休市日 → 维护档**：只跑与行情无关的备份、账本门禁、数据一致性巡检、
  公司行为与名录、代码质量门禁；不跑行情拉取、因子重算、信号与回测类步骤。

``--force`` 仅是手动覆盖档位的开关：``--force daily`` 在休市日会被拒绝并**打印原因、
退出码 0**（不报错、不产生空候选告警）；``--force maintenance`` 可在交易日手动跑维护档。

锁口径与 ``tools/daily_update.py`` 一致：``_locks/maintenance_entry.lock`` 用
``O_CREAT|O_EXCL`` 独占创建，内容含 pid 与 started_at；后到的一方**不等待、不重试**，
直接退出（退出码 3）并向 ``logs/maintenance_entry.log`` 追加一行「已有实例在跑」。
判定统一走 :func:`src.utils.entry_lock.assess_lock`：**持锁进程存活即视为活跃**
（``QUANT_MAINT_LOCK_MAX_HOURS`` 默认 12h 的超龄只作告警，不改判定）；进程已不存在
才按陈旧锁归档为 ``*.stale.<时间戳>`` 后接管；确需强夺活跃锁必须显式加
``--force-takeover``。入口同时检查 ``_locks/daily_update.lock``，避免有人绕过
本入口直接跑日更时两套流程并发写 ``data/local_store``。

用法::

    # 自动判定（交易日跑全量，休市日跑维护档）
    python tools/maintenance_entry.py
    # 手动强制（补跑用）
    python tools/maintenance_entry.py --force daily
    python tools/maintenance_entry.py --force maintenance
    # 只看判定与步骤，不取锁、不执行
    python tools/maintenance_entry.py --dry-run
    # 指定日期判定（补跑某天时核对路由）
    python tools/maintenance_entry.py --date 2026-11-28 --dry-run
    # 透传参数给所选流程（``--`` 之后原样附加）
    python tools/maintenance_entry.py --force daily -- --detach --target-holdings
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.utils.entry_lock import (  # noqa: E402
    assess_lock,
    holder_mismatch,
    pid_alive,
    read_lock_payload,
)
from src.utils.env_settings import maintenance_lock_max_hours  # noqa: E402

#: 入口锁：同一时间只允许一个维护实例；与日更锁分文件，互不覆盖。
LOCK_PATH = ROOT / '_locks' / 'maintenance_entry.lock'
#: 日更自己的入口锁：直接跑 daily_update 时也会持有，这里并查。
DAILY_LOCK_PATH = ROOT / '_locks' / 'daily_update.lock'
#: 单行日志（start / skip / end）。
LOG_PATH = ROOT / 'logs' / 'maintenance_entry.log'
LOCK_MAX_AGE_HOURS = maintenance_lock_max_hours()

#: 退出码：2=参数错误，3=已有实例在跑（撞锁），其余原样透传所选流程的退出码。
EXIT_USAGE = 2
EXIT_LOCK_BUSY = 3

#: 交易日流程：现有日更入口，参数与 docs/分红数据刷新指南.md 一致。
#: ``--allow-remote-industry-pit`` 是行业 PIT 月更的独立联网开关：不随全局
#: ``--allow-remote`` 放开，其他联网步骤仍只认全局开关。
DAILY_STEPS: tuple[tuple[str, list[str]], ...] = (
    ('daily_update', [sys.executable, 'tools/daily_update.py', '--apply', '--allow-remote',
                      '--allow-remote-industry-pit', '--no-tdx-landing-guard']),
)


def _last_trading_day(day: date) -> date:
    """不晚于 ``day`` 的最近交易日；周度批在周六跑，样本截止不能停在周末。"""
    try:
        from src.data.trading_calendar import previous_trading_day  # noqa: PLC0415

        resolved = previous_trading_day(day, inclusive=True)
        if resolved is not None:
            return resolved
    except Exception as exc:  # noqa: BLE001 - 日历异常不应让入口失效
        sys.stderr.write(f'[maint] 交易日历不可用（{exc}），按周一~周五回退\n')
    while day.weekday() >= 5:
        day -= timedelta(days=1)
    return day


#: 维护档复用日更子集步骤（执行顺序由 ``STEP_PLAN`` 决定，与本元组顺序无关）：
#: 名录/退市（code_table）、分红除权（dividend）、covered_codes 对齐（factor_cover）、
#: manifest 回写（manifest，2026-12-26 并入：休市档此前不回写侧车，``stats.end``
#: 会一直停在人工登记那天）、
#: 数据一致性巡检（freshness / backup_consistency / dataset_health / todo_scan）、
#: 账本门禁（ledger_gate）、交易日历剩余覆盖告警（calendar_coverage）与
#: 交易所年度休市公告探测（exchange_holiday_probe，周频非致命）。
#: 明确不含行情拉取、因子重算、信号与回测类步骤。
MAINTENANCE_ONLY: tuple[str, ...] = (
    'code_table', 'dividend', 'factor_cover', 'manifest',
    'freshness', 'backup_consistency', 'dataset_health', 'ledger_gate', 'todo_scan',
    'calendar_coverage', 'exchange_holiday_probe',
    # 休市档必须带当日行情探针：日历判休市时全量档被拒绝，行情步根本不跑，
    # 「日历判休市但市场其实开市」只有在这里才可能被发现（只读 1 根指数 bar）。
    'market_probe')


def maintenance_steps(day: date) -> tuple[tuple[str, list[str]], ...]:
    """休市日维护档：五组步骤，全部与行情无关。

    ① 备份同步；② 数据一致性巡检与公司行为/名录（复用 ``daily_update --only``
    子集，``--end`` 取不晚于当天的最近交易日，避免探测当日行情）；③ 代码质量门禁
    （L3 lineage 只读校验）；④ 账本门禁（待派 = 0）。

    ④ 排在末位：门禁失败仍让整轮退出码非 0（不降级、不改成只告警），但只读巡检
    与 manifest 回写先跑完——一条未派单不应该让整轮维护没有任何产出。
    """
    py = sys.executable
    last = _last_trading_day(day).isoformat()
    return (
        ('① backup', [py, 'tools/mirror_backup.py']),
        ('① sync_work_backup', [py, 'tools/sync_work_backup.py']),
        ('② consistency_corporate', [py, 'tools/daily_update.py', '--apply',
                                     '--allow-remote', '--end', last,
                                     '--only', ','.join(MAINTENANCE_ONLY)]),
        ('③ l3_lineage', [py, 'tools/l3_lineage_check.py', '--check']),
        ('④ todo_ledger', [py, 'tools/todo_ledger.py', 'gate']),
    )


def _now() -> datetime:
    return datetime.now()


def _log(line: str) -> None:
    """追加一行到统一日志；写日志失败不阻断维护流程。"""
    LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    stamp = _now().isoformat(timespec='seconds')
    try:
        with LOG_PATH.open('a', encoding='utf-8') as handle:
            handle.write(f'{stamp} {line}\n')
    except OSError as exc:
        sys.stderr.write(f'[maint] 日志写入失败（{LOG_PATH}）：{exc}\n')


def _pid_alive(pid: int) -> bool:
    """进程存活判定（不发信号，避免误杀）；判定口径统一在 ``src.utils.entry_lock``。"""
    return pid_alive(pid)


def _market_status(day: date) -> tuple[bool, str]:
    """唯一交易日判定入口（走 ``src.data.trading_calendar.trading_status``）。"""
    try:
        from src.data.trading_calendar import trading_status  # noqa: PLC0415

        return trading_status(day)
    except Exception as exc:  # noqa: BLE001 - 日历异常不应让入口失效
        sys.stderr.write(f'[maint] 交易日历不可用（{exc}），按周一~周五判定\n')
        return day.weekday() < 5, '交易日历不可用，按工作日回退'


def _is_trading_day(day: date) -> bool:
    return _market_status(day)[0]


def decide_mode(day: date, forced: str | None) -> str:
    """返回 ``'daily'``（交易日全量）或 ``'maintenance'``（休市日维护档）。

    ``forced`` 仅覆盖档位选择；休市日的全量请求由 :func:`main` 统一拒绝。
    """
    if forced in ('daily', 'maintenance'):
        return forced
    return 'daily' if _is_trading_day(day) else 'maintenance'


def _read_lock(path: Path) -> dict:
    """读锁文件内容；缺失或非法返回空字典（判定只看进程存活，读不到按陈旧处理）。"""
    return read_lock_payload(path)


def _age_text(info: dict[str, Any]) -> str:
    """持锁时长的日志文本；``started_at`` 不可解析时如实写「未知」。"""
    age = info.get('age_hours')
    return '持锁时长未知' if age is None else f'已 {age:.1f}h'


def _log_over_age(info: dict[str, Any], label: str) -> None:
    """超龄只告警：存活即活跃，阈值不改变判定（与日更同一口径）。"""
    if not info.get('over_age'):
        return
    _log(f'[warn] {label}持锁{_age_text(info)}，超 {LOCK_MAX_AGE_HOURS:g}h 阈值仅告警；'
         f'存活即活跃，确需强夺请加 --force-takeover')


def _holder(path: Path) -> dict[str, Any] | None:
    """返回活跃持锁者信息；无锁、陈旧锁（进程已不存在）返回 ``None``。

    统一口径见 :func:`src.utils.entry_lock.assess_lock`：**进程存活即活跃**，
    持锁超过 ``LOCK_MAX_AGE_HOURS`` 只置 ``over_age`` 供调用方告警，不改变结论
    （旧实现把「存活但超龄」当陈旧并直接接管，与日更相反）。
    """
    state = assess_lock(path, LOCK_MAX_AGE_HOURS, alive_check=_pid_alive)
    if not state.active:
        return None
    return {'pid': state.pid, 'started_at': state.started_at or '?',
            'lock': str(path), 'age_hours': state.age_hours,
            'over_age': state.over_age}


def acquire_lock(mode: str, day: date, *,
                 force_takeover: bool = False) -> Path | None:
    """取入口锁；撞到活跃锁返回 ``None``（调用方退出码 3）。

    进程已不存在 → 陈旧锁归档为 ``*.stale.<时间戳>`` 后接管（与日更一致）；
    进程仍存活即活跃、超龄只告警，确需强夺必须显式 ``force_takeover``
    （CLI ``--force-takeover``）。日更入口锁（``DAILY_LOCK_PATH``）只挡不强夺：
    它由 ``tools/daily_update.py`` 自己持有，强夺请直接用该入口的 ``--force-takeover``。
    """
    for other in (DAILY_LOCK_PATH,):
        busy = _holder(other)
        if busy:
            _log(f'[skip] 已有实例在跑（日更入口锁）holder_pid={busy["pid"]} '
                 f'started={busy["started_at"]} lock={busy["lock"]}')
            _log_over_age(busy, '日更入口锁')
            return None

    LOCK_PATH.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        'pid': os.getpid(),
        'started_at': _now().isoformat(timespec='seconds'),
        'mode': mode,
        'trade_day': day.isoformat(),
    }
    for _ in range(2):
        try:
            fd = os.open(str(LOCK_PATH), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except FileExistsError:
            busy = _holder(LOCK_PATH)
            if busy:
                if not force_takeover:
                    _log(f'[skip] 已有实例在跑 holder_pid={busy["pid"]} '
                         f'started={busy["started_at"]} lock={busy["lock"]}')
                    _log_over_age(busy, '入口锁')
                    return None
                _log(f'[force] 强制接管入口锁：原持有者 pid={busy["pid"]} 仍存活'
                     f'（started={busy["started_at"]}，{_age_text(busy)}，'
                     f'lock={busy["lock"]}）；原因 --force-takeover')
            state = assess_lock(LOCK_PATH, LOCK_MAX_AGE_HOURS, alive_check=_pid_alive)
            archived = LOCK_PATH.with_name(
                f'{LOCK_PATH.name}.stale.{_now():%Y%m%d%H%M%S}')
            try:
                os.replace(LOCK_PATH, archived)
            except OSError:
                continue
            _log(f'[stale] 陈旧锁已归档（pid={state.pid} 存活={state.alive} '
                 f'{_age_text({"age_hours": state.age_hours})}）→ {archived.name}')
            continue
        with os.fdopen(fd, 'w', encoding='utf-8') as handle:
            json.dump(payload, handle, ensure_ascii=False)
        return LOCK_PATH
    raise SystemExit(f'[maint] 两次尝试仍未取得入口锁：{LOCK_PATH}')


def release_lock(path: Path) -> None:
    """释放入口锁：只删自己持有的锁，别人的锁只记日志、不动文件。

    ``--force-takeover`` 之后原持有者仍会在 ``finally`` 里释放锁；若不校验持有者，
    它会把新持锁者的锁删掉，第三路进程随即可以进来并发写 ``data/local_store``。
    """
    if not path.is_file():
        return
    reason = holder_mismatch(_read_lock(path))
    if reason:
        _log(f'[warn] 跳过释放入口锁（{path}）：{reason}；保留文件待持有者自行释放')
        return
    try:
        path.unlink()
    except FileNotFoundError:
        return
    except OSError as exc:
        sys.stderr.write(f'[maint] 锁释放失败（需人工清理 {path}）：{exc}\n')


def steps_for(mode: str, day: date, passthrough: list[str]) -> tuple[tuple[str, list[str]], ...]:
    """按档位取步骤清单；透传参数只附加到最后一步（日更本身/维护档末步）。"""
    base = list(DAILY_STEPS if mode == 'daily' else maintenance_steps(day))
    if passthrough:
        label, cmd = base[-1]
        base[-1] = (label, [*cmd, *passthrough])
    return tuple(base)


def run_steps(steps: tuple[tuple[str, list[str]], ...], *, dry_run: bool = False,
              continue_on_error: bool = False) -> tuple[int, list[str]]:
    """顺序执行；返回 (退出码, 失败步骤标签)。

    ``continue_on_error=False`` 时任一非零即停（日更只有一个子进程，原样透传其退出码）；
    ``True`` 时记录失败继续跑完，最后返回 1 作为汇总退出码（周度批按 prompt 要求）。
    """
    failures: list[str] = []
    for label, cmd in steps:
        print(f'[maint] >> {label}: {" ".join(cmd)}', flush=True)
        if dry_run:
            continue
        started = time.perf_counter()
        rc = subprocess.run(cmd, cwd=str(ROOT), check=False).returncode
        print(f'[maint] << {label}: rc={rc} elapsed={time.perf_counter() - started:.1f}s',
              flush=True)
        if rc != 0:
            failures.append(f'{label}（rc={rc}）')
            if not continue_on_error:
                return rc, failures
    if failures:
        return 1, failures
    return 0, failures


def _parse(argv: list[str] | None) -> tuple[argparse.Namespace, list[str]]:
    raw = list(sys.argv[1:] if argv is None else argv)
    passthrough: list[str] = []
    if '--' in raw:
        split = raw.index('--')
        raw, passthrough = raw[:split], raw[split + 1:]
    parser = argparse.ArgumentParser(
        prog='python tools/maintenance_entry.py',
        description='数据维护统一入口：交易日跑全量日更，休市日跑维护档',
    )
    parser.add_argument('--force', choices=('daily', 'maintenance'),
                        help='强制指定跑哪档（手动补跑用）；缺省按当天是否交易日自动判定')
    parser.add_argument('--date', type=date.fromisoformat, default=None,
                        help='用于判定路由的日期（YYYY-MM-DD，默认今天）')
    parser.add_argument('--dry-run', action='store_true',
                        help='只打印判定与步骤，不取锁、不执行')
    parser.add_argument('--force-takeover', action='store_true',
                        help='强制接管仍存活的入口锁（超龄只告警、不自动接管）；'
                             '接管后原进程退出不会删新锁')
    args = parser.parse_args(raw)
    return args, passthrough


def main(argv: list[str] | None = None) -> int:
    args, passthrough = _parse(argv)
    day = args.date or date.today()
    is_trading, reason = _market_status(day)
    mode = decide_mode(day, args.force)
    print(f'[maint] 日期 {day} {day.strftime("%A")} → {mode}'
          f'（{"强制" if args.force else "按交易日历自动判定"}；{reason}）', flush=True)

    # 休市日不得跑全量：打印原因并退出 0，不报错、不产生空候选告警。
    if mode == 'daily' and not is_trading:
        print(f'[maint] {day} 非交易日（{reason}），拒绝执行全量日更；退出 0', flush=True)
        if not args.dry_run:
            _log(f'[skip] mode=daily day={day} reason={reason}')
        return 0

    steps = steps_for(mode, day, passthrough)

    if args.dry_run:
        for label, cmd in steps:
            print(f'[maint]   {label}: {" ".join(cmd)}')
        return 0

    lock = acquire_lock(mode, day,
                        force_takeover=bool(getattr(args, 'force_takeover', False)))
    if lock is None:
        sys.stderr.write(f'[maint] 已有实例在跑，本次退出（退出码 {EXIT_LOCK_BUSY}）；'
                         f'见 {LOG_PATH}\n')
        return EXIT_LOCK_BUSY

    started = time.perf_counter()
    _log(f'[start] mode={mode} day={day} pid={os.getpid()}')
    try:
        rc, failures = run_steps(steps, continue_on_error=(mode == 'maintenance'))
        if failures:
            print(f'[maint] 失败清单（{len(failures)}/{len(steps)}）：'
                  f'{"；".join(failures)}', flush=True)
            _log(f'[fail] mode={mode} day={day} steps={";".join(failures)}')
    finally:
        _log(f'[end] mode={mode} day={day} pid={os.getpid()} '
             f'elapsed={time.perf_counter() - started:.1f}s')
        release_lock(lock)
    return rc


if __name__ == '__main__':
    sys.exit(main())
