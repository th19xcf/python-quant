#!/usr/bin/env python3

r"""源端恢复探测与登记自动撤销（防抖：连续两个 ISO 周命中才撤销）。

背景：``meta/registry/unserved_sources.json`` 的 24 条代码级缺口和
:mod:`src.data.quality.dataset_cadence` 的停更表，此前都只能人工撤销。
本模块把「源端恢复后撤销登记」做成可复跑的闭环：

- 每次探测登记项自己的源端末根；只有源端末根**晚于**登记 ``local_end``
  （代码级）或**返回非 EMPTY**（停更表）才算一次命中；
- 命中按 ISO 周去重，同周重复探测不累加；
- **连续两个 ISO 周都命中**才撤销登记，只命中一次只记 info；
- 撤销代码级缺口 = 从 ``unserved_sources.json`` 删除该条，让保鲜/日更重新
  按正常缺口告警；撤销停更表 = 写入 ``stale_revoked.json``（供
  ``dataset_cadence.is_stale`` 判 False）并按登记入口重建一次；
- 每次探测与撤销都落 ``source_recovery_state.json`` / ``source_recovery_log.jsonl``，
  保留「哪条、何时、两次命中的证据」。

探测口径遵循证据原则：接口异常 / 限流记 ``failed``，返回空记 ``empty``，
两者都不算命中；无法自动探测的停更表（manual_not_wired 等）记 ``skipped``，
不伪造恢复信号。

用法::

    # 只探测、记录，不撤销（首次上线体检用）
    python -m src.data.quality.source_recovery --probe --store-root data/local_store

    # 探测并执行撤销（日更保鲜收尾自动调用；周内已探过会跳过）
    python -m src.data.quality.source_recovery --probe --apply
"""

from __future__ import annotations

import argparse
import json
import shlex
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Callable

from loguru import logger

from src.data.atomic_write import write_text_atomic
from src.data.quality.dataset_cadence import CADENCE, STALE
from src.utils.dates import as_date

STATE_REL = 'meta/registry/source_recovery_state.json'
LOG_REL = 'meta/registry/source_recovery_log.jsonl'
UNSERVED_REL = 'meta/registry/unserved_sources.json'
STALE_REVOKED_REL = 'meta/registry/stale_revoked.json'

#: 连续命中多少个 ISO 周才撤销（防抖）
CONSECUTIVE_WEEKS = 2
#: 探测间隔（秒）：单连接串行 + 节流
PROBE_THROTTLE = 2.0
#: 单轮最多探测条数：东财 push2 约 10 次即限流，分日摊开（同一 ISO 周只计一次）
DEFAULT_MAX_PROBES = 6

_RATE_LIMIT_HINTS = ('ratelimit', 'rate limit', '限流', 'too many', '429', '请求过多')

#: 只有「源端返回空」类停更表能自动探测恢复；其余需人工判定后撤销
PROBEABLE_STALE = frozenset({'cn_credit_yield_curve'})

#: 中短票 AAA 曲线名（与 tools/build_credit_yield_curve.py::CREDIT 同口径）
CREDIT_CURVE = '中债中短期票据收益率曲线(AAA)'


@dataclass(frozen=True)
class ProbeResult:
    """单次源端探测结果。status: hit / empty / failed / skipped。"""

    status: str
    source_end: str | None = None
    detail: str = ''


# ----------------------------------------------------------------------
# ISO 周与状态读写
# ----------------------------------------------------------------------
def iso_week(day: date) -> str:
    year, week, _ = day.isocalendar()
    return f'{year}-W{week:02d}'


def _next_week(week: str) -> str:
    year, number = week.split('-W')
    return iso_week(date.fromisocalendar(int(year), int(number), 1) + timedelta(days=7))


def _as_datetime(value: date | datetime | None) -> datetime:
    if value is None:
        return datetime.now()
    if isinstance(value, datetime):
        return value
    return datetime(value.year, value.month, value.day, 12, 0, 0)


def _load_json(path: Path, default: Any) -> Any:
    if not path.is_file():
        return default
    try:
        return json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return default


def _dump_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    write_text_atomic(json.dumps(payload, ensure_ascii=False, indent=2), path)


def state_path(store_root: Path | str) -> Path:
    return Path(store_root) / STATE_REL


def load_state(store_root: Path | str) -> dict[str, dict[str, Any]]:
    payload = _load_json(state_path(store_root), {})
    return payload if isinstance(payload, dict) else {}


def save_state(store_root: Path | str, state: dict[str, dict[str, Any]]) -> None:
    _dump_json(state_path(store_root), state)


def _log_event(store_root: Path | str, event: dict[str, Any]) -> None:
    path = Path(store_root) / LOG_REL
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('a', encoding='utf-8') as handle:
        handle.write(json.dumps(event, ensure_ascii=False) + '\n')


# ----------------------------------------------------------------------
# 命中记账（同周去重、连续周累加）
# ----------------------------------------------------------------------
def record_probe(state: dict[str, dict[str, Any]], key: str, result: ProbeResult, *,
                 kind: str, now: date | datetime | None = None) -> dict[str, Any]:
    """把一次探测写进状态；返回该条目的最新记录。

    - 非命中：``streak`` 归零（源端又空了/探测失败，不能沿用旧命中）；
    - 同周重复命中：不累加；
    - 紧邻上一命中周：``streak + 1``；
    - 隔周命中：重新从 1 计。
    """
    moment = _as_datetime(now)
    week = iso_week(moment.date())
    record = state.setdefault(key, {
        'kind': kind, 'streak': 0, 'last_hit_week': None, 'hit_weeks': [],
        'first_hit_at': None, 'last_hit_at': None, 'last_probe': None,
        'last_probe_week': None,
    })
    record['kind'] = kind
    record['last_probe_week'] = week
    record['last_probe'] = {
        'at': moment.isoformat(timespec='seconds'),
        'status': result.status,
        'source_end': result.source_end,
        'detail': result.detail,
    }
    if result.status != 'hit':
        record.update(streak=0, last_hit_week=None, hit_weeks=[])
        return record
    previous = record.get('last_hit_week')
    if previous == week:
        return record
    if previous is not None and _next_week(previous) == week:
        record['streak'] = int(record.get('streak') or 0) + 1
    else:
        record['streak'] = 1
        record['first_hit_at'] = moment.isoformat(timespec='seconds')
        record['hit_weeks'] = []
    record['last_hit_week'] = week
    record['last_hit_at'] = moment.isoformat(timespec='seconds')
    record['hit_weeks'] = (list(record.get('hit_weeks') or []) + [week])[-CONSECUTIVE_WEEKS:]
    return record


def _probed_this_week(record: dict[str, Any] | None, week: str) -> bool:
    if not record:
        return False
    return record.get('last_probe_week') == week


# ----------------------------------------------------------------------
# 源端探测（默认实现：akshare，延迟导入）
# ----------------------------------------------------------------------
def _frame_max_date(frame: Any) -> date | None:
    columns = list(getattr(frame, 'columns', []))
    column = next((name for name in ('日期', 'date', 'trade_date') if name in columns), None)
    if column is None:
        return None
    best: date | None = None
    for value in frame[column].tolist():
        parsed = as_date(value)
        if parsed is not None and (best is None or parsed > best):
            best = parsed
    return best


def _first_non_empty(frame: Any) -> bool:
    return frame is not None and len(frame) > 0


def _is_rate_limited(text: str) -> bool:
    lowered = text.lower()
    return any(hint in lowered for hint in _RATE_LIMIT_HINTS)


def _probe_code(code: str, data_type: str, local_end: str) -> ProbeResult:
    """探单只标的源端末根，与登记 ``local_end`` 比较。"""
    try:
        local_date = date.fromisoformat(str(local_end)[:10])
    except ValueError:
        return ProbeResult('failed', None, f'local_end 非法: {local_end!r}')
    start, end = local_date + timedelta(days=1), date.today()
    if start > end:
        return ProbeResult('empty', None, f'待探区间为空 {start}>{end}')
    symbol = str(code).split('.')[0]
    start_text, end_text = f'{start:%Y%m%d}', f'{end:%Y%m%d}'
    try:
        import akshare as ak  # noqa: PLC0415 - 延迟导入，构建/测试不必拉起网络栈
    except Exception as exc:  # noqa: BLE001
        from src.data.managers.data_fetcher import record_data_notice  # noqa: PLC0415
        record_data_notice(
            'source_recovery_probe_import', exc,
            'akshare 不可用，源端停更探测记为 failed（本次未采集）',
            source='source_recovery')
        return ProbeResult('failed', None, f'akshare 不可用: {type(exc).__name__}: {exc}'[:200])

    attempts: list[tuple[str, Callable[[], Any]]] = []
    if data_type == 'stock':
        attempts.append(('stock_zh_a_hist', lambda: ak.stock_zh_a_hist(
            symbol=symbol, period='daily', start_date=start_text, end_date=end_text, adjust='')))
    elif data_type == 'fund':
        attempts.append(('fund_etf_hist_em', lambda: ak.fund_etf_hist_em(
            symbol=symbol, period='daily', start_date=start_text, end_date=end_text, adjust='')))
        attempts.append(('fund_lof_hist_em', lambda: ak.fund_lof_hist_em(
            symbol=symbol, period='daily', start_date=start_text, end_date=end_text, adjust='')))
    elif data_type == 'index':
        attempts.append(('index_zh_a_hist', lambda: ak.index_zh_a_hist(
            symbol=symbol, period='daily', start_date=start_text, end_date=end_text)))
        attempts.append(('stock_zh_index_daily_em', lambda: ak.stock_zh_index_daily_em(
            symbol=('sh' if str(code).upper().endswith('.SH') else 'sz') + symbol)))
    else:
        return ProbeResult('skipped', None, f'未知 data_type={data_type!r}')

    errors: list[str] = []
    empty_seen = False
    for name, call in attempts:
        try:
            frame = call()
        except Exception as exc:  # noqa: BLE001 - 接口不可用按 failed，不当成无数据
            message = f'{name}: {type(exc).__name__}: {exc}'
            if _is_rate_limited(message):
                return ProbeResult('failed', None, f'RATE_LIMIT {message}'[:220])
            errors.append(message[:160])
            continue
        if not _first_non_empty(frame):
            empty_seen = True
            errors.append(f'{name}: EMPTY')
            continue
        latest = _frame_max_date(frame)
        if latest is None:
            errors.append(f'{name}: 无日期列')
            continue
        if latest > local_date:
            return ProbeResult('hit', latest.isoformat(), f'{name} 末根 {latest} > local_end {local_date}')
        return ProbeResult('empty', latest.isoformat(), f'{name} 末根 {latest} 未晚于 local_end')
    if empty_seen:
        return ProbeResult('empty', None, '; '.join(errors)[-300:])
    return ProbeResult('failed', None, '; '.join(errors)[-300:] or '无可用探测接口')


def probe_stale_source(key: str, since: str) -> ProbeResult:
    """停更表的「周频探测是否仍返回 EMPTY」。当前只有信用债曲线可自动探。"""
    if key not in PROBEABLE_STALE:
        return ProbeResult('skipped', None, f'{key} 非源端空值类停更，需人工撤销')
    if key != 'cn_credit_yield_curve':
        return ProbeResult('skipped', None, f'{key} 暂无自动探测口径')
    try:
        start = date.fromisoformat(since) + timedelta(days=1)
    except ValueError:
        return ProbeResult('failed', None, f'since 非法: {since!r}')
    end = date.today()
    if start > end:
        return ProbeResult('empty', None, f'待探区间为空 {start}>{end}')
    try:
        import akshare as ak  # noqa: PLC0415

        raw = ak.bond_china_yield(f'{start:%Y%m%d}', f'{end:%Y%m%d}')
    except Exception as exc:  # noqa: BLE001
        from src.data.managers.data_fetcher import record_data_notice  # noqa: PLC0415
        record_data_notice(
            'source_recovery_probe_fetch', exc,
            '信用债曲线探测请求失败，记为 failed（本次未采集）',
            source='source_recovery')
        return ProbeResult('failed', None, f'bond_china_yield: {type(exc).__name__}: {exc}'[:200])
    if not _first_non_empty(raw):
        return ProbeResult('empty', None, 'bond_china_yield 返回空（EMPTY rc=3 口径）')
    if '曲线名称' in getattr(raw, 'columns', []):
        raw = raw[raw['曲线名称'].astype(str).str.contains('中短期票据', na=False)]
        if not _first_non_empty(raw):
            return ProbeResult('empty', None, '本次响应无中短票曲线行')
    latest = _frame_max_date(raw)
    if latest is not None and latest > date.fromisoformat(since):
        return ProbeResult('hit', latest.isoformat(), f'源端回补至 {latest}（since={since}）')
    return ProbeResult('empty', latest.isoformat() if latest else None,
                       f'源端仍无晚于 {since} 的中短票行')


# ----------------------------------------------------------------------
# 扫描 / 撤销
# ----------------------------------------------------------------------
def _make_unserved_probe(
    code_probe: Callable[[str, str, str], ProbeResult], code: str,
    entry: dict[str, Any],
) -> Callable[[], ProbeResult]:
    """把 unserved 登记项绑定成无参探测闭包（显式类型，避免 lambda 推断失败）。"""
    def _probe() -> ProbeResult:
        return code_probe(code, str(entry.get('data_type') or 'stock'),
                          str(entry['local_end']))
    return _probe


def _make_stale_probe(
    stale_probe: Callable[[str, str], ProbeResult], name: str, since: str,
) -> Callable[[], ProbeResult]:
    """把 stale 登记项绑定成无参探测闭包。"""
    def _probe() -> ProbeResult:
        return stale_probe(name, since)
    return _probe


def scan(store_root: Path | str, *, unserved_probe: Callable[[str, str, str], ProbeResult] | None = None,
         stale_probe: Callable[[str, str], ProbeResult] | None = None,
         now: date | datetime | None = None, force: bool = False,
         week_gate: bool = True,
         max_probes: int | None = DEFAULT_MAX_PROBES
         ) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]]]:
    """探测登记项并记账；返回 (本轮结果清单, 最新状态)。

    - ``week_gate=True``：同一 ISO 周已探过的条目跳过（不重复发请求）；
    - ``max_probes``：单轮最多探测条数，最久未探的优先，命中限流即停并把
      剩余条目标记 ``rate_limited_stop``（不记 failed，不清零既有 streak）。
    """
    root = Path(store_root)
    moment = _as_datetime(now)
    week = iso_week(moment.date())
    state = load_state(root)
    outcomes: list[dict[str, Any]] = []
    code_probe = unserved_probe or _probe_code
    stale_probe_fn = stale_probe or probe_stale_source

    tasks: list[tuple[str, str, Callable[[], ProbeResult]]] = []
    registry = _load_json(root / UNSERVED_REL, {})
    if isinstance(registry, dict):
        for code, entry in sorted(registry.items()):
            if not isinstance(entry, dict) or not entry.get('local_end'):
                continue
            tasks.append((f'unserved:{code}', 'unserved',
                          _make_unserved_probe(code_probe, code, entry)))
    for name, entry in sorted(STALE.items()):
        if name not in PROBEABLE_STALE:
            outcomes.append({'key': f'stale:{name}', 'status': 'skipped',
                             'detail': f'not_probeable:{entry.status}'})
            continue
        tasks.append((f'stale:{name}', 'stale',
                      _make_stale_probe(stale_probe_fn, name, entry.since)))

    def _recency(task: tuple[str, str, Callable[[], ProbeResult]]) -> tuple[str, str]:
        probe = (state.get(task[0]) or {}).get('last_probe') or {}
        return (str(probe.get('at') or ''), task[0])

    tasks.sort(key=_recency)
    probed = 0
    stop_reason: str | None = None
    for key, kind, thunk in tasks:
        if week_gate and not force and _probed_this_week(state.get(key), week):
            outcomes.append({'key': key, 'status': 'skipped', 'detail': 'same_iso_week'})
            continue
        if stop_reason is not None:
            outcomes.append({'key': key, 'status': 'skipped', 'detail': stop_reason})
            continue
        if max_probes is not None and probed >= max_probes:
            outcomes.append({'key': key, 'status': 'skipped', 'detail': 'probe_budget'})
            continue
        result = thunk()
        probed += 1
        if result.status == 'failed' and _is_rate_limited(result.detail):
            # 限流属链路问题，不记 failed、不清 streak，剩余本轮不再加压
            outcomes.append({'key': key, 'status': 'skipped', 'detail': 'rate_limited_stop'})
            stop_reason = 'rate_limited_stop'
            continue
        record = record_probe(state, key, result, kind=kind, now=moment)
        outcomes.append({'key': key, 'status': result.status, 'detail': result.detail,
                         'streak': record.get('streak')})
        time.sleep(PROBE_THROTTLE)

    save_state(root, state)
    return outcomes, state


def _entrypoint_argv(entrypoint: str) -> list[list[str]]:
    """把登记入口拆成无 shell 的参数列表。

    入口格式固定为 ``python tools/xxx.py ...``，多条用 ``&&`` 连接。只允许调用
    仓库内 ``tools/`` 下的 Python 脚本；其他可执行文件或含 ``..`` 的路径直接拒绝，
    不把登记字符串交给 shell 解释。
    """
    segments: list[list[str]] = []
    for raw in entrypoint.split('&&'):
        argv = shlex.split(raw.strip())
        if not argv:
            continue
        if argv[0] not in {'python', 'python.exe'}:
            raise ValueError(f'重建入口只允许 python 调用，实际为 {argv[0]!r}')
        if len(argv) < 2:
            raise ValueError('重建入口缺少脚本路径')
        script = Path(argv[1])
        if not argv[1].startswith('tools/') or script.suffix != '.py':
            raise ValueError(f'重建入口只允许 tools/*.py，实际为 {argv[1]!r}')
        if '..' in script.parts:
            raise ValueError(f'重建入口路径不允许包含 ..：{argv[1]!r}')
        segments.append([sys.executable, *argv[1:]])
    return segments


def _rebuild(key: str) -> str:
    """按登记入口重建一次；返回结果摘要（失败只告警）。"""
    entry = CADENCE.get(key)
    if entry is None:
        return f'{key} 无登记入口'
    try:
        segments = _entrypoint_argv(entry.entrypoint)
    except ValueError as exc:
        return f'{key} 入口非法: {exc}'
    if not segments:
        return f'{key} 无登记入口'
    tail: list[str] = []
    for argv in segments:
        try:
            proc = subprocess.run(argv, capture_output=True, text=True,
                                  encoding='utf-8', errors='replace', timeout=1800)
        except Exception as exc:  # noqa: BLE001
            return f'{key} 重建异常: {type(exc).__name__}: {exc}'
        tail = (proc.stdout or proc.stderr or '').strip().splitlines()
        if proc.returncode != 0:
            return f'{key} 重建 rc={proc.returncode}: {tail[-1] if tail else "无输出"}'
    return f'{key} 重建完成: {tail[-1] if tail else "无输出"}'


def apply_revocations(store_root: Path | str, state: dict[str, dict[str, Any]], *,
                      now: date | datetime | None = None, rebuild: bool = False
                      ) -> list[dict[str, Any]]:
    """对连续两周期命中的条目执行撤销，返回动作清单。"""
    root = Path(store_root)
    moment = _as_datetime(now)
    actions: list[dict[str, Any]] = []

    unserved_path = root / UNSERVED_REL
    registry = _load_json(unserved_path, {})
    registry_dirty = False
    revoked_stale: dict[str, Any] = _load_json(root / STALE_REVOKED_REL, {})
    if not isinstance(revoked_stale, dict):
        revoked_stale = {}
    stale_dirty = False
    rebuild_targets: list[str] = []

    for key in list(state):
        record = state[key]
        if not isinstance(record, dict) or int(record.get('streak') or 0) < CONSECUTIVE_WEEKS:
            continue
        kind, _, name = key.partition(':')
        evidence = {'hit_weeks': list(record.get('hit_weeks') or []),
                    'streak': record.get('streak'),
                    'last_probe': record.get('last_probe')}
        if kind == 'unserved' and isinstance(registry, dict) and name in registry:
            entry = registry.pop(name)
            registry_dirty = True
            event = {'at': moment.isoformat(timespec='seconds'), 'action': 'revoke_unserved',
                     'key': name, 'local_end': entry.get('local_end'),
                     'source_end': (record.get('last_probe') or {}).get('source_end'),
                     **evidence}
            _log_event(root, event)
            logger.warning('[源端恢复] 撤销代码级缺口 {}：{} → 源端 {}；证据 {}',
                           name, entry.get('local_end'),
                           (record.get('last_probe') or {}).get('source_end'),
                           ','.join(str(w) for w in (evidence['hit_weeks'] or [])))
            actions.append({'action': 'revoke_unserved', 'key': name, **evidence})
            state.pop(key, None)
        elif kind == 'stale' and name in STALE:
            revoked_stale[name] = {
                'revoked_at': moment.isoformat(timespec='seconds'),
                'since': STALE[name].since,
                'source_end': (record.get('last_probe') or {}).get('source_end'),
                'hit_weeks': evidence['hit_weeks'],
            }
            stale_dirty = True
            _log_event(root, {'at': moment.isoformat(timespec='seconds'),
                              'action': 'revoke_stale', 'key': name,
                              'since': STALE[name].since, **evidence})
            logger.warning('[源端恢复] 清除停更标记 {}：since={} 源端 {}；证据 {}',
                           name, STALE[name].since,
                           (record.get('last_probe') or {}).get('source_end'),
                           ','.join(str(w) for w in (evidence['hit_weeks'] or [])))
            actions.append({'action': 'revoke_stale', 'key': name, **evidence})
            state.pop(key, None)
            rebuild_targets.append(name)

    if registry_dirty:
        _dump_json(unserved_path, registry)
    if stale_dirty:
        _dump_json(root / STALE_REVOKED_REL, revoked_stale)
    if state:
        save_state(root, state)
    elif state_path(root).is_file():
        save_state(root, state)

    for name in rebuild_targets:
        if rebuild:
            line = _rebuild(name)
            logger.warning('[源端恢复] {}', line)
            actions.append({'action': 'rebuild', 'key': name, 'detail': line})
        else:
            actions.append({'action': 'rebuild_pending', 'key': name})
    return actions


def format_summary(outcomes: list[dict[str, Any]], actions: list[dict[str, Any]]) -> str:
    counts: dict[str, int] = {}
    for item in outcomes:
        counts[item['status']] = counts.get(item['status'], 0) + 1
    revoked = sum(1 for item in actions if item['action'].startswith('revoke_'))
    return (f'[源端恢复] 探测 {len(outcomes)} 条：命中 {counts.get("hit", 0)} / '
            f'空 {counts.get("empty", 0)} / 失败 {counts.get("failed", 0)} / '
            f'跳过 {counts.get("skipped", 0)}；撤销 {revoked} 条')


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='源端恢复探测与登记自动撤销（两周期防抖）')
    parser.add_argument('--store-root', default=None, help='local_store 根（默认按项目配置）')
    parser.add_argument('--probe', action='store_true', help='执行源端探测（联网）')
    parser.add_argument('--apply', action='store_true', help='对连续两周期命中的条目执行撤销')
    parser.add_argument('--no-rebuild', action='store_true', help='撤销停更表时不自动重建')
    parser.add_argument('--force', action='store_true', help='忽略同周去重，强制重新探测')
    parser.add_argument('--max-probes', type=int, default=DEFAULT_MAX_PROBES,
                        help=f'单轮最多探测条数（默认 {DEFAULT_MAX_PROBES}，0 表示不限）')
    parser.add_argument('--json', action='store_true', help='以 JSON 输出本轮结果')
    args = parser.parse_args(argv)

    if args.store_root:
        root = Path(args.store_root)
    else:
        from src.data.local_store.paths import default_store_root  # noqa: PLC0415

        root = default_store_root()

    if not args.probe:
        state = load_state(root)
        if args.json:
            print(json.dumps(state, ensure_ascii=False, indent=2))
        else:
            for key, record in sorted(state.items()):
                print(f"{key}\tstreak={record.get('streak')}\t"
                      f"last={record.get('last_probe_week')}")
        return 0

    outcomes, state = scan(root, force=args.force, week_gate=not args.force,
                           max_probes=args.max_probes or None)
    actions = (apply_revocations(root, state, rebuild=not args.no_rebuild)
               if args.apply else [])
    if args.json:
        print(json.dumps({'outcomes': outcomes, 'actions': actions},
                         ensure_ascii=False, indent=2))
    else:
        print(format_summary(outcomes, actions))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
