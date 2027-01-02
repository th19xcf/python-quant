"""日更执行运行时：单步执行体、并行池分段与步骤指标（M2 搬迁）。

M2 纯搬迁自 ``tools/daily_update.py``（2027-01-02）：``_execute_step`` /
``_run_steps`` / ``_run_steps_parallel`` / ``_run_pool_steps`` /
``_parallel_segments`` 与 ``_StepOutcome`` / ``_StepMetrics``（含 ``_STEP_METRICS``
线程本地与 ``_LOG_LOCK``）、以及步骤状态口径常量逐字搬来；锁获取顺序、
``HEAVY_IO_STEPS`` 互斥包裹、池成员、并行度、步骤执行顺序一字未改。

边界：``runners`` 派发表与 ``_with_shared_manifest_locks``（派发表外圈装饰器）
仍留在 ``tools/daily_update.py``（拆它会出「dry-run 全绿、真实日更崩或静默跳过」）；
M14（2027-01-02）再把入口锁的 ``_acquire_lock`` / ``_release_lock`` 逐字搬入本模块：
锁路径 ``LOCK_PATH``、锁龄上限 ``LOCK_MAX_AGE_HOURS``、``_pid_alive`` / ``_log_event`` /
``_unfinished_run`` / ``_lock_mtime`` 一律按调用时向主文件按名取，获取顺序与超时语义未改。

``_log_event`` / ``DAILY_LOG`` / ``_dependency_gaps`` / ``_source_lag_reason`` 仍归
主文件（单点日志路径与依赖表要能被测试替身经 ``du.`` 替换），本模块在
``_execute_step`` 内按名引用它们。本模块不持有跨步业务状态，``state`` 由调用方传入。
"""

from __future__ import annotations

import json
import os
import re
import threading
import time
import traceback
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Iterable, Sequence

from loguru import logger

from src.utils.entry_lock import assess_lock, holder_mismatch, read_lock_payload
from tools.daily.stepspec import (
    HEAVY_IO_STEPS,
    SOURCE_LAG_STEP_KEYS,
    STALE_DOWNSTREAM_KEYS,
    STEP_PARALLEL_POOLS,
    WARNING_STEP_KEYS,
)

#: ``source_lag`` 的重试提示：表达「源端晚发布」而非「不覆盖」。critical 步命中时
#: 仍按 failed 计、退出码非 0；只有非 critical 下游才降级为 warning。
SOURCE_LAG_RETRY_HINT = '源端当日数据滞后（多为 T+1 发布），建议稍后重跑'
#: 步骤「本轮未执行」标记：``_skip()`` 把前缀贴在 detail 上，``_run_steps`` 据此记
#: ``skipped``；未运行/跳过不得混进 ``ok``，也不得与 ``source_lag``（源端滞后）或
#: 真失败混为一谈。前缀在记 outcome 前剥掉，控制台与状态卡看到的仍是原明细。
SKIP_TAG = '[unrun] '
#: 预检未就绪而本轮不执行的步骤 category：与 ``_skip()`` 同归 ``skipped``（不冒充成功，
#: 也不算 source_lag / 真故障），仅用 category 区分「为什么没跑」。
PRECHECK_SKIP_CATEGORY = 'precheck_not_ready'
#: 步骤「执行通过但有告警」标记：``_step_quality_gate`` 只有 ``warning`` 级违规时用，
#: ``_run_steps`` 据此记 ``warning`` 终态（不进 failed、不改退出码）。
WARNING_TAG = '[warn] '
WARNING_CATEGORY = 'quality_warning'
#: 步骤「外部依赖缺失」：与 ``_skip()`` 的正常跳过、``precheck_not_ready`` 的通达信
#: 未落地、``source_lag`` 的源端滞后都不同——它表达「运行环境缺件，该步根本没跑」，
#: 必须计入失败（critical 步）或告警（非 critical 步），不得静默当跳过。
#: 也不同于研究入口的 ``requires_data``（数据不足属正常业务终态、退出码 3、不编数）。
DEPENDENCY_MISSING_PREFIX = '依赖缺失·该步未执行'
DEPENDENCY_MISSING_CATEGORY = 'dependency_missing'


@dataclass(frozen=True)
class _StepOutcome:
    key: str
    name: str
    critical: bool
    ok: bool
    detail: str
    seconds: float
    category: str = ''
    skipped: bool = False
    traceback: str = ''
    # 分段观测：起止时刻、子进程退出码、本步派生的子进程次数与耗时（外部请求代理指标）、
    # 从 detail 抽出的量化产出。默认值让既有构造方式（位置参数 9 个）保持可用。
    started_at: str = ''
    ended_at: str = ''
    rc: int | None = None
    calls: int = 0
    call_seconds: float = 0.0
    counts: dict[str, int] = field(default_factory=dict)

    @property
    def status(self) -> str:
        """步骤状态：ok / skipped / warning / failed。

        ``skipped`` 是「本轮没跑」的独立终态（参数跳过、未允许联网、未到期、已对齐、
        预检未就绪），不得冒充成功；``source_lag``（源端晚发布）只有**非** critical
        步才降级为 warning，critical 步仍记 failed 并以非 0 退出（「今天没跑完」不能
        伪装成成功）。跳过原因看 ``category``（如 ``precheck_not_ready``）。

        ``dependency_missing``（外部依赖缺失、该步未执行）按 critical 归 failed 或
        warning，绝不归 skipped；``quality_warning``（执行通过但只有 warning 级违规）
        记 warning，不进 failed、不改退出码。
        """
        if self.ok and self.skipped:
            return 'skipped'
        if self.ok and self.category == WARNING_CATEGORY:
            return 'warning'
        if self.ok:
            return 'ok'
        if self.category == DEPENDENCY_MISSING_CATEGORY:
            return 'failed' if self.critical else 'warning'
        if self.category == 'source_lag':
            # critical 步命中源端滞后 = 该致命步骤本轮未达成目标，必须非 0 退出；
            # 只有非 critical 的读行情下游才允许记 amber。
            return 'failed' if self.critical else 'warning'
        if not self.critical and self.key in WARNING_STEP_KEYS:
            return 'warning'
        return 'failed'


def _step_exit_code(detail: str) -> int | None:
    """从步骤明细里取子进程退出码（``rc=N``）；无子进程的判据失败返回 None。"""
    match = re.search(r'\brc=(-?\d+)\b', detail or '')
    return int(match.group(1)) if match else None


#: 分段历史里明细只留首行、且不超过该长度（够看「失败摘要」，不撑爆一行 JSONL）。
DETAIL_LINE_MAX_CHARS = 200

#: 从明细里抽量化产出的白名单：键 → 正则（第一条命中为准）。只抽能跨轮比较的数字，
#: 用于区分「慢是因为数据多」与「卡在外部请求」；抽不到就不记，不写占位值。
_DETAIL_COUNT_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ('files', re.compile(r'变更 (\d[\d,]*) 件')),
    ('diffs', re.compile(r'差异 (\d[\d,]*) 件')),
    ('rows', re.compile(r'(\d[\d,]*) 行')),
    ('written', re.compile(r'写入 (\d[\d,]*) 个文件')),
    ('covered', re.compile(r'覆盖 (\d[\d,]*)/\d[\d,]*')),
    ('total', re.compile(r'覆盖 \d[\d,]*/(\d[\d,]*)')),
    ('rows_written', re.compile(r'回写 (\d[\d,]*) 条')),
    ('missing', re.compile(r'缺失 (\d[\d,]*)')),
    ('codes', re.compile(r'(\d[\d,]*) 只')),
)


def _detail_line(detail: str, limit: int = DETAIL_LINE_MAX_CHARS) -> str:
    """明细压成一行（只取首行并截断），供事件与分段历史保留「失败摘要一行」。"""
    lines = (detail or '').strip().splitlines()
    return lines[0][:limit] if lines else ''


def _detail_counts(detail: str) -> dict[str, int]:
    """从步骤明细里抽量化产出（件数 / 行数 / 覆盖数等）；抽不到返回空 dict。"""
    counts: dict[str, int] = {}
    for name, pattern in _DETAIL_COUNT_PATTERNS:
        match = pattern.search(detail or '')
        if not match:
            continue
        try:
            counts[name] = int(match.group(1).replace(',', ''))
        except ValueError:
            continue
    return counts


class _StepMetrics:
    """单个步骤的量化观测：本步派生的子进程次数、累计耗时与调用标签。

    子进程是外部请求（采集脚本）与重任务（构建 / 重建）的唯一入口，因此
    ``calls`` / ``call_seconds`` 能把「卡在外部请求」与「本地算得久」区分开。
    """

    def __init__(self) -> None:
        self.calls = 0
        self.call_seconds = 0.0
        self.labels: list[str] = []

    def reset(self) -> None:
        self.calls = 0
        self.call_seconds = 0.0
        self.labels = []

    def note_call(self, label: str, seconds: float) -> None:
        self.calls += 1
        self.call_seconds += max(seconds, 0.0)
        if label and len(self.labels) < 8:
            self.labels.append(label)

    def snapshot(self) -> dict[str, Any]:
        return {'calls': self.calls, 'call_seconds': round(self.call_seconds, 2),
                'labels': list(self.labels)}


#: 线程局部：``_run_steps`` 单线程串行跑步骤，``_parallel_map`` 的线程另有自己的实例，
#: 不会把并行子任务的调用记到当前步骤上。
_STEP_METRICS = threading.local()
#: JSONL 事件日志的写入锁：并行段多线程同时写同一份日志时保证整行不交错。
_LOG_LOCK = threading.Lock()


def _step_metrics() -> _StepMetrics:
    metrics = getattr(_STEP_METRICS, 'value', None)
    if metrics is None:
        metrics = _StepMetrics()
        _STEP_METRICS.value = metrics
    return metrics


def _execute_step(key: str, name: str, critical: bool,
                  func: Callable[[], tuple[bool, str]], *,
                  skips: dict[str, str], stale: frozenset[str], verbose: bool,
                  root: Path | None, state: dict[str, Any] | None,
                  source_lag: bool,
                  precheck_stale: bool) -> tuple[_StepOutcome, bool, bool]:
    """执行单个步骤，返回 ``(outcome, source_lag, precheck_stale)``。

    这是串行 :func:`_run_steps` 与并行段 :func:`_run_pool_steps` 的唯一执行体：
    单步状态判定、``skipped`` / ``warning`` / ``dependency_missing`` / ``source_lag``
    分类、分段观测（起止/rc/子进程次数）与 ``state`` 记账全部只此一份，避免两条
    路径的口径分叉。跨步状态（``source_lag`` / ``precheck_stale``）以入参进出，
    串行与并行都由调用方维护。
    """
    started = time.perf_counter()
    started_at = datetime.now().isoformat(timespec='seconds')
    metrics = _step_metrics()
    metrics.reset()
    _log_event({'event': 'step_start', 'pid': os.getpid(), 'step': key,
                'name': name, 'critical': critical, 'ts': started_at})
    category = ''
    skipped_step = False
    warned_step = False
    tb_text = ''
    if key in skips:
        ok, detail = True, skips[key]
        category = PRECHECK_SKIP_CATEGORY
        skipped_step = True
        precheck_stale = True
    else:
        gaps = _dependency_gaps(key, root)
        if gaps:
            # 缺件直接判「该步未执行」：不计 skipped（那等于冒充正常跳过）。
            ok, detail = False, f'{DEPENDENCY_MISSING_PREFIX}（{"；".join(gaps)}）'
            category = DEPENDENCY_MISSING_CATEGORY
        else:
            try:
                ok, detail = func()
            except Exception as exc:  # noqa: BLE001 - 单步异常不得中断后续步骤
                ok, detail = False, f'{type(exc).__name__}: {exc}'
                if verbose:
                    tb_text = traceback.format_exc()
            # ``_skip()`` 标记的「本轮未执行」：ok=True 但终态是 skipped，不计成功。
            if detail.startswith(SKIP_TAG):
                detail = detail[len(SKIP_TAG):]
                skipped_step = True
            # ``WARNING_TAG`` 标记的「执行通过但只有告警」：终态记 warning。
            elif detail.startswith(WARNING_TAG):
                detail = detail[len(WARNING_TAG):]
                warned_step = True
    elapsed = time.perf_counter() - started
    if not ok and not category:
        reason = _source_lag_reason(key, detail) if key in SOURCE_LAG_STEP_KEYS else None
        if reason is not None:
            category = 'source_lag'
            detail = f'{detail} | 源端当日数据滞后：{reason}，{SOURCE_LAG_RETRY_HINT}'
        elif (source_lag or precheck_stale) and key in stale:
            # 上游行情停在 T-1 时，下游读旧行情的失败不跟着报红，只记 amber。
            category = 'source_lag'
            detail = f'{detail} | 源端当日数据滞后：本次基于 T-1 行情计算'
    if category == 'source_lag':
        source_lag = True
    if warned_step and not category:
        category = WARNING_CATEGORY
    ended_at = datetime.now().isoformat(timespec='seconds')
    rc = _step_exit_code(detail)
    calls = metrics.snapshot()
    metrics.reset()
    counts = _detail_counts(detail)
    outcome = _StepOutcome(
        key, name, critical, ok, detail, elapsed, category, skipped_step, tb_text,
        started_at=started_at, ended_at=ended_at, rc=rc,
        calls=calls['calls'], call_seconds=calls['call_seconds'], counts=counts)
    # 分步耗时观测：与 run_start / run_end 同一份 JSONL，省去事后拼 console log。
    # 起止时刻 / rc / 跳过 / 子进程次数 / 量化产出同条留给分段历史与 Top N 归因。
    _log_event({'event': 'step_end', 'pid': os.getpid(), 'step': key, 'name': name,
                'critical': critical, 'ok': ok, 'status': outcome.status,
                'category': category or None,
                'skipped': outcome.status == 'skipped',
                'rc': rc,
                'started_at': started_at,
                'ended_at': ended_at,
                'seconds': round(elapsed, 2),
                'calls': calls['calls'],
                'call_seconds': calls['call_seconds'],
                'labels': calls['labels'],
                'counts': counts or None,
                'detail': _detail_line(detail),
                'ts': ended_at})
    if state is not None and not ok and not critical and category != 'source_lag':
        state.setdefault('failed_noncritical', []).append({
            'step': key, 'name': name, 'exit': _step_exit_code(detail),
            'detail': detail})
    if state is not None and category == 'source_lag':
        state.setdefault('source_lag', []).append({
            'step': key, 'name': name, 'exit': _step_exit_code(detail),
            'detail': detail})
    logger.info('[daily] 步骤 {} {}：{}', key, outcome.status, detail)
    return outcome, source_lag, precheck_stale


def _run_steps(steps: Sequence[tuple[str, str, bool, Callable[[], tuple[bool, str]]]],
               state: dict[str, Any] | None = None, *,
               skipped: dict[str, str] | None = None,
               stale_keys: Iterable[str] | None = None,
               verbose: bool = False,
               root: Path | None = None,
               jobs: int = 1) -> list[_StepOutcome]:
    """按顺序执行步骤：单步失败或异常只记录，继续跑后续步骤。

    传入 ``state`` 时把非致命失败（步名 + 退出码）写进 ``state['failed_noncritical']``，
    供收尾体检走既有 warning 通道汇总；退出码口径不变。

    ``skipped`` 给出预检未就绪、本轮不执行的步骤（键 → 原因）：记 ``skipped`` 终态并标
    ``category=PRECHECK_SKIP_CATEGORY``；其下游读旧行情的失败仍按 ``source_lag`` amber，
    ``stale_keys`` 覆盖「基于 T-1 行情」的下游白名单（缺省沿用 ``STALE_DOWNSTREAM_KEYS``）。

    ``verbose`` 打开时把异常步的完整 traceback 挂到 outcome 上，供状态卡 ``detail``
    留证（默认关闭，控制台明细与判定口径不变）。

    ``root`` 给出 store 根时，执行前先按 :data:`STEP_REQUIRED_MODULES` /
    :data:`STEP_REQUIRED_TABLES` 判依赖：缺件即记 ``dependency_missing``，该步根本
    不执行（不再把 ImportError / 空表当正常结果），并按 critical 计失败或告警。

    ``jobs > 1`` 时改走 :func:`_run_steps_parallel`：只把两段零写冲突的只读池放
    线程池并发，其余步骤（含联网车道）顺序不变；``jobs = 1`` 与历史行为完全一致。
    """
    if jobs and jobs > 1 and len(steps) > 1:
        return _run_steps_parallel(steps, state, skipped=skipped, stale_keys=stale_keys,
                                   verbose=verbose, root=root, jobs=jobs)
    outcomes: list[_StepOutcome] = []
    source_lag = False
    precheck_stale = False
    skips = skipped or {}
    stale = STALE_DOWNSTREAM_KEYS if stale_keys is None else frozenset(stale_keys)
    for key, name, critical, func in steps:
        outcome, source_lag, precheck_stale = _execute_step(
            key, name, critical, func, skips=skips, stale=stale, verbose=verbose,
            root=root, state=state, source_lag=source_lag,
            precheck_stale=precheck_stale)
        outcomes.append(outcome)
    return outcomes


def _parallel_segments(
        steps: Sequence[tuple[str, str, bool, Callable[[], tuple[bool, str]]]],
        jobs: int) -> list[tuple[bool, list[tuple[str, str, bool,
                                                  Callable[[], tuple[bool, str]]]]]]:
    """把步骤序列切成「串行段 / 并行池段」，保持原顺序。

    只有 :data:`STEP_PARALLEL_POOLS` 里登记、且连续出现 ≥2 步的段才并行；其余
    （数据脊椎、联网车道、manifest / backup / gate 汇合点、以及被依赖顺序绑住的
    ``version`` → ``ui_rank_snapshot``）一律保持串行，与现状逐字一致。
    """
    segments: list[tuple[bool, list]] = []
    for item in steps:
        is_pool = item[0] in STEP_PARALLEL_POOLS
        if segments and segments[-1][0] == is_pool:
            segments[-1][1].append(item)
        else:
            segments.append((is_pool, [item]))
    return [(flag and len(group) > 1 and jobs > 1, group)
            for flag, group in segments]


def _run_pool_steps(group: Sequence[tuple[str, str, bool, Callable[[], tuple[bool, str]]]],
                    state: dict[str, Any] | None, *, skips: dict[str, str],
                    stale: frozenset[str], verbose: bool, root: Path | None,
                    source_lag: bool, precheck_stale: bool,
                    jobs: int) -> tuple[list[_StepOutcome], bool, bool]:
    """并行跑一个只读池段，outcome 仍按计划顺序返回。

    :data:`HEAVY_IO_STEPS` 里的重 IO 步额外套一层互斥：池内同一时刻只跑一个重步，
    轻 IO 步不受限制、与重步错峰重叠（实测见该常量的注释）。

    线程池本身出错（线程创建失败等）即整体退回串行：已完成步骤保留结果不重跑，
    未完成的按原顺序串行补跑，行为与 ``jobs=1`` 一致（步骤函数自身的异常在
    :func:`_execute_step` 内已收敛为 outcome，不会走到这里）。
    """
    results: dict[int, _StepOutcome] = {}
    futures: list[Any] = []
    heavy_lock = threading.Lock()

    def _throttled(item: tuple[str, str, bool, Callable[[], tuple[bool, str]]]
                   ) -> Callable[[], tuple[bool, str]]:
        key, _name, _critical, func = item
        if key not in HEAVY_IO_STEPS:
            return func

        def _serialized() -> tuple[bool, str]:
            with heavy_lock:
                return func()
        return _serialized

    try:
        with _main_module().ThreadPoolExecutor(
                max_workers=max(1, min(jobs, len(group))),
                                thread_name_prefix='daily-step') as pool:
            futures = [
                pool.submit(_execute_step, item[0], item[1], item[2], _throttled(item),
                            skips=skips, stale=stale, verbose=verbose, root=root,
                            state=state, source_lag=source_lag,
                            precheck_stale=precheck_stale)
                for item in group]
            for index, future in enumerate(futures):
                results[index] = future.result()[0]
    except Exception as exc:  # noqa: BLE001 - 线程池自身故障：整体退回串行
        logger.warning('[daily] 并行段退回串行：{}: {}', type(exc).__name__, exc)
        _log_event({'event': 'pool_fallback', 'pid': os.getpid(),
                    'steps': [item[0] for item in group],
                    'reason': f'{type(exc).__name__}: {exc}',
                    'ts': datetime.now().isoformat(timespec='seconds')})
        for index, future in enumerate(futures):
            if index in results or future.cancelled():
                continue
            if future.done() and future.exception() is None:
                results[index] = future.result()[0]
    outcomes: list[_StepOutcome] = []
    for index, (key, name, critical, func) in enumerate(group):
        outcome = results.get(index)
        if outcome is None:
            outcome, source_lag, precheck_stale = _execute_step(
                key, name, critical, func, skips=skips, stale=stale, verbose=verbose,
                root=root, state=state, source_lag=source_lag,
                precheck_stale=precheck_stale)
        outcomes.append(outcome)
    return outcomes, source_lag, precheck_stale


def _run_steps_parallel(
        steps: Sequence[tuple[str, str, bool, Callable[[], tuple[bool, str]]]],
        state: dict[str, Any] | None = None, *,
        skipped: dict[str, str] | None = None,
        stale_keys: Iterable[str] | None = None,
        verbose: bool = False,
        root: Path | None = None,
        jobs: int = 4) -> list[_StepOutcome]:
    """分段执行：串行段原样交给 :func:`_run_steps`，只读池段走线程池。

    并行段内的步骤都不是 ``source_lag`` 来源步、也不在「读旧行情下游」白名单里，
    故段内不改变跨步状态；分段只影响同一段内步骤的起跑时刻，判定口径与串行一致。
    """
    skips = skipped or {}
    stale = STALE_DOWNSTREAM_KEYS if stale_keys is None else frozenset(stale_keys)
    outcomes: list[_StepOutcome] = []
    source_lag = False
    precheck_stale = False
    for parallel, group in _parallel_segments(steps, jobs):
        if not parallel:
            outcomes.extend(_run_steps(group, state, skipped=skips, stale_keys=stale,
                                       verbose=verbose, root=root))
            continue
        group_outcomes, source_lag, precheck_stale = _run_pool_steps(
            group, state, skips=skips, stale=stale, verbose=verbose, root=root,
            source_lag=source_lag, precheck_stale=precheck_stale, jobs=jobs)
        outcomes.extend(group_outcomes)
    return outcomes


def _main_module() -> Any:
    """主文件模块（按调用时取）：日志路径与依赖 / 源端滞后判据仍是它的单点定义。"""
    import tools.daily_update as main  # noqa: PLC0415 - 反向引用，避免循环导入

    return main


def _log_event(payload: dict[str, Any]) -> None:
    """步骤事件写进主文件的统一 JSONL（``DAILY_LOG`` 单点定义；测试替身经 ``du.`` 生效）。"""
    _main_module()._log_event(payload)


def _dependency_gaps(key: str, root: Path | None) -> list[str]:
    """外部依赖缺口；判据与 ``STEP_REQUIRED_MODULES`` 表留在主文件（可被测试替身替换）。"""
    return _main_module()._dependency_gaps(key, root)


def _source_lag_reason(key: str, detail: str) -> str | None:
    """失败是否属「源端未发布」；判据留在主文件，搬运后不复制一份。"""
    return _main_module()._source_lag_reason(key, detail)


def _acquire_lock(token: dict[str, Any], target: str | None = None, *,
                  force_takeover: bool = False) -> Path:
    """入口锁 + run 令牌：同一时间只允许一个写数据进程。

    持锁进程仍存活（``true``）时**一律不自动接管**，即使已超过
    :data:`LOCK_MAX_AGE_HOURS`——超龄不等于卡死，自动接管会让两次日更同时
    写 ``data/local_store/**``，故超龄只写进 ``lock_blocked`` 事件的
    ``over_age`` 作告警。确需强夺时由调用方显式传 ``force_takeover``
    （CLI ``--force-takeover``），并把原持有者 pid、持锁时长与原因写进
    ``lock_force_takeover`` 事件。只有 pid 已不存在才按陈旧锁归档接管。

    判定统一走 :func:`src.utils.entry_lock.assess_lock`（与
    ``tools/maintenance_entry.py`` 同一口径）。

    ``target`` 是本次想跑的目标交易日（拿不到时给 'auto（未探测）'）。被活跃锁挡下
    时也要落一条 ``lock_blocked`` 事件——外界据此区分「没跑」与「被挡」。
    """
    main = _main_module()
    lock_path = main.LOCK_PATH
    max_age = main.LOCK_MAX_AGE_HOURS
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    for _ in range(2):
        try:
            fd = os.open(str(lock_path), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except FileExistsError:
            state = assess_lock(lock_path, max_age,
                                alive_check=main._pid_alive)
            pid = state.pid
            age = state.age_hours
            age_text = '未记录' if age is None else f'{age:.1f}'
            if state.active:
                if not force_takeover:
                    lock_mtime = main._lock_mtime()
                    main._log_event({'event': 'lock_blocked', 'pid': os.getpid(),
                                'holder_pid': pid, 'lock_mtime': lock_mtime,
                                'holder_started_at': state.started_at,
                                'holder_age_hours': None if age is None else round(age, 2),
                                'over_age': state.over_age,
                                'target_date': target or 'auto（未探测）',
                                'lock_path': str(lock_path),
                                'ts': datetime.now().isoformat(timespec='seconds')})
                    message = (f'[daily] 已有数据更新进程在运行（pid {pid}，起始 '
                               f'{state.started_at or "?"}，已 {age_text}h，锁 '
                               f'{lock_path}）；超龄也不自动接管，确需强夺请加 '
                               f'--force-takeover；本次退出（见 lock_blocked）')
                    logger.error(message)
                    raise SystemExit(message) from None
                # 显式强夺：原持有者仍存活，必须留全「谁、多久、为什么」再归档。
                reason = '--force-takeover（调用方确认原持有者已卡死）'
                logger.error('[daily] 强制接管入口锁：原持有者 pid {} 仍存活（起始 {}，'
                             '已 {}h，锁 mtime {}），原因 {}；见 lock_force_takeover',
                             pid, state.started_at or '?', age_text, main._lock_mtime(), reason)
                main._log_event({'event': 'lock_force_takeover', 'pid': os.getpid(),
                            'holder_pid': pid,
                            'holder_started_at': state.started_at,
                            'holder_age_hours': None if age is None else round(age, 2),
                            'over_age': state.over_age,
                            'lock_mtime': main._lock_mtime(), 'reason': reason,
                            'target_date': target or 'auto（未探测）',
                            'lock_path': str(lock_path),
                            'ts': datetime.now().isoformat(timespec='seconds')})
            if not state.alive:
                # 「锁在、pid 已不存在、日志无对应 run_end」= 上一轮被硬杀且没收尾：
                # 不能静默接管，先落一条可检索的告警事件（含 pid、锁 mtime、最后事件）。
                unfinished, last_event = main._unfinished_run(pid)
                if unfinished:
                    lock_mtime = main._lock_mtime()
                    logger.error('[daily] 上一轮未收尾（pid {} 已不存在，锁 mtime {}，'
                                 '最后事件 {}），按陈旧锁归档后继续；见 stale_lock_unfinished_run',
                                 pid, lock_mtime, last_event)
                    main._log_event({'event': 'stale_lock_unfinished_run', 'pid': pid,
                                'lock_mtime': lock_mtime, 'last_event': last_event,
                                'started_at': state.started_at,
                                'ts': datetime.now().isoformat(timespec='seconds')})
            archived = lock_path.with_name(
                f'{lock_path.name}.stale.{datetime.now():%Y%m%d%H%M%S}')
            os.replace(lock_path, archived)
            logger.warning('[daily] 陈旧锁（pid {}，存活 {}，{}h）已归档到 {}，继续执行',
                           pid, state.alive, age_text, archived)
            main._log_event({'event': 'stale_lock', 'pid': pid, 'alive': state.alive,
                        'hours': None if age is None else round(age, 2),
                        'archived': archived.name})
            continue
        with os.fdopen(fd, 'w', encoding='utf-8') as handle:
            json.dump(token, handle, ensure_ascii=False)
        main._log_event({'event': 'lock_acquired', **token})
        return lock_path
    raise SystemExit(f'[daily] 两次尝试仍未取得入口锁：{lock_path}')


def _release_lock(path: Path, token: dict[str, Any] | None = None) -> None:
    """释放入口锁：只删**自己持有**的锁，别人的锁只记录不删除。

    ``--force-takeover`` 之后原持有者仍会在 ``finally`` 里释放锁，若不校验持有者
    就会把新持锁者的锁删掉（锁消失后第三路进程可直接进来，两路并发写
    ``data/local_store/**``）。校验项见 :func:`src.utils.entry_lock.holder_mismatch`：
    ``pid`` + 传入 ``token`` 时的 ``run_id`` / ``started_at``。不符时落一条
    ``lock_release_skipped`` 事件并保留文件，由真实持有者自行释放。
    """
    main = _main_module()
    payload = read_lock_payload(path)
    reason = holder_mismatch(payload, token=token)
    if reason:
        logger.warning('[daily] 跳过释放入口锁（{}）：{}；保留文件，等持有者自行释放',
                       path, reason)
        main._log_event({'event': 'lock_release_skipped', 'pid': os.getpid(),
                    'holder_pid': payload.get('pid'),
                    'reason': reason, 'lock_path': str(path),
                    'ts': datetime.now().isoformat(timespec='seconds')})
        return
    try:
        path.unlink()
    except FileNotFoundError:
        return
    except OSError as exc:
        logger.warning('[daily] 锁释放失败（需人工清理 {}）：{}', path, exc)
        return
    main._log_event({'event': 'lock_released', 'pid': os.getpid()})


