"""涨跌停价契约校验的「校验范围」决策：默认只校验本次重写的月分区。

背景：日更 ``limit_daily`` 一步每天对 264 个月分区（约 1634 万行）做全表契约
校验，而当天真正被重写（``build_limit_board --incremental --since``）的只有
``since`` 起的少数月分区。本模块把「校验哪些分区」的判据集中在一处，供
``python -m src.data.quality limit-check`` 使用。

判据（必须升级为全表的条件，写死在此、不散落在调用方）：

- ``E1`` 显式请求：``--scope full``。
- ``E2`` 重建为全量：上游回报 ``mode != 'incremental'``（本次重写了全部历史）。
- ``E3`` 无可用状态：状态文件缺失 / 损坏 / schema 不认（首轮、被清理）。
- ``E4`` 口径依据变化：本次 ``data_version`` 与上次全表校验时不同（旁证表、
  规则版本等上游指纹变了，历史分区的结论不再可继承）。
- ``E5`` 周期兜底：距上次全表校验 ≥ :data:`FULL_INTERVAL_DAYS` 天（含从无记录）。
- ``E6`` 覆盖过宽：重写月分区为空，或月数 > :data:`MAX_SCOPE_MONTHS`。
- ``E7`` 分区缺失：请求的分区内有文件不存在（升级为全表，避免把「文件缺失」
  当成「没有违规」）。

为什么不需要「since 早于上次全表即升级」：分区口径校验的正是本次**全部**被重写
的月分区，而每个历史月分区在它被重写的那一轮都被分区口径校验过一遍；因此
「上次全表 + 之后每一轮的分区校验」覆盖了全表口径的所有行。周期兜底（E5）负责
兜住「某轮分区校验被跳过 / 状态文件丢失」这类断链。

状态文件路径：``work/logs/limit_contract_scope.json``（与日更状态卡同目录，
不进库）。只记最近一次全表校验的时刻与 ``data_version``，以及最近一轮的模式。
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any

SCHEMA = 1
#: 全表校验的周期兜底间隔（天）
FULL_INTERVAL_DAYS = 7
#: 分区口径最多覆盖的月分区数，超过即按全表更划算
MAX_SCOPE_MONTHS = 12
#: 状态文件（相对仓库根），与 ``work/logs`` 下日更状态卡同级
STATE_REL = Path('work') / 'logs' / 'limit_contract_scope.json'


def state_path(repo_root: Path | str | None = None) -> Path:
    """状态文件绝对路径：缺省按本文件位置回推仓库根。"""
    base = Path(repo_root) if repo_root else Path(__file__).resolve().parents[3]
    return base / STATE_REL


@dataclass(frozen=True)
class ScopeDecision:
    """一轮校验的范围结论。"""

    mode: str                       # 'full' | 'partition'
    months: tuple[str, ...] = ()    # 分区口径下要校验的月（YYYYMM）
    reason: str = ''                # 升级原因码（E1..E8）或 'periodic-ok'
    detail: str = ''                # 人读补充说明

    @property
    def is_full(self) -> bool:
        return self.mode == 'full'

    def label(self) -> str:
        """状态卡/日志里的一行模式标签。"""
        if self.is_full:
            return f'全表({self.reason})'
        return f'分区({",".join(self.months)})'


@dataclass
class ScopeState:
    """状态文件内容（缺字段容忍为空）。"""

    last_full_at: str | None = None
    last_full_date: str | None = None
    last_full_data_version: str | None = None
    last_run: dict[str, Any] = field(default_factory=dict)


def load_state(path: Path | None = None) -> ScopeState | None:
    """读状态文件；缺失或损坏返回 ``None``（按 E3 升级全表）。"""
    target = path or state_path()
    try:
        raw = json.loads(target.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return None
    if not isinstance(raw, dict) or raw.get('schema') != SCHEMA:
        return None
    return ScopeState(
        last_full_at=raw.get('last_full_at'),
        last_full_date=raw.get('last_full_date'),
        last_full_data_version=raw.get('last_full_data_version'),
        last_run=raw.get('last_run') or {},
    )


def decide_scope(*, requested: str = 'auto',
                 rebuild_mode: str | None = None,
                 months: tuple[str, ...] | list[str] = (),
                 missing_months: tuple[str, ...] = (),
                 data_version: str | None = None,
                 state: ScopeState | None = None,
                 now: date | None = None) -> ScopeDecision:
    """按 E1–E7 判本轮范围；返回结论，不写盘。"""
    months_t = tuple(dict.fromkeys(str(m) for m in months))
    today = now or date.today()

    if requested == 'full':
        return ScopeDecision('full', reason='E1', detail='显式 --scope full')
    if requested == 'partition':
        if months_t:
            return ScopeDecision('partition', months=months_t, reason='E0',
                                 detail='显式分区口径')
        return ScopeDecision('full', reason='E6', detail='显式分区口径但未解析到月份')
    if rebuild_mode and rebuild_mode != 'incremental':
        return ScopeDecision('full', reason='E2',
                             detail=f'上游重建为 {rebuild_mode}（重写了全部历史）')
    if state is None:
        return ScopeDecision('full', reason='E3', detail='无可用校验范围状态（首轮/状态被清理）')
    if missing_months:
        return ScopeDecision('full', reason='E7',
                             detail=f'分区缺失 {",".join(missing_months)}')
    if data_version and state.last_full_data_version \
            and data_version != state.last_full_data_version:
        return ScopeDecision('full', reason='E4',
                             detail=f'data_version {state.last_full_data_version}→{data_version}')
    last_full = _parse_date(state.last_full_date) or _parse_date(state.last_full_at)
    if last_full is None or (today - last_full).days >= FULL_INTERVAL_DAYS:
        return ScopeDecision('full', reason='E5',
                             detail=f'距上次全表 {last_full or "无记录"}（周期 {FULL_INTERVAL_DAYS} 天）')
    if not months_t or len(months_t) > MAX_SCOPE_MONTHS:
        return ScopeDecision('full', reason='E6',
                             detail=f'重写月分区 {len(months_t)} 个（上限 {MAX_SCOPE_MONTHS}）')
    return ScopeDecision('partition', months=months_t, reason='E0',
                         detail='仅校验本次重写的月分区')


def record(path: Path, decision: ScopeDecision, *, now: datetime | None = None,
           data_version: str | None = None) -> ScopeState:
    """把本轮结论写回状态文件（全表口径顺带刷新周期兜底的起算点）。"""
    at = now or datetime.now()
    previous = load_state(path)
    state = ScopeState(
        last_full_at=previous.last_full_at if previous else None,
        last_full_date=previous.last_full_date if previous else None,
        last_full_data_version=previous.last_full_data_version if previous else None,
    )
    if decision.is_full:
        state.last_full_at = at.isoformat(timespec='seconds')
        state.last_full_date = at.date().isoformat()
        state.last_full_data_version = data_version
    state.last_run = {
        'at': at.isoformat(timespec='seconds'),
        'mode': decision.mode,
        'months': list(decision.months),
        'reason': decision.reason,
        'detail': decision.detail,
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({
        'schema': SCHEMA,
        'last_full_at': state.last_full_at,
        'last_full_date': state.last_full_date,
        'last_full_data_version': state.last_full_data_version,
        'last_run': state.last_run,
    }, ensure_ascii=False, indent=2), encoding='utf-8')
    return state


def months_from_since(since: date | str | None, present: set[str],
                      latest: date | str | None = None) -> tuple[str, ...]:
    """把重写窗口 ``since..latest`` 映射成 ``present`` 里的月分区令牌。

    ``build_limit_board --incremental`` 只重写 ``since`` 起的月分区（见
    ``src/data/limit_board.py:build``），因此重写范围就是这些月。
    """
    if since is None or latest is None:
        return ()
    start = since if isinstance(since, date) else date.fromisoformat(str(since))
    end = latest if isinstance(latest, date) else date.fromisoformat(str(latest))
    out: list[str] = []
    cursor = date(start.year, start.month, 1)
    while cursor <= end:
        token = f'{cursor.year:04d}{cursor.month:02d}'
        if token in present:
            out.append(token)
        cursor = (date(cursor.year + 1, 1, 1) if cursor.month == 12
                  else date(cursor.year, cursor.month + 1, 1))
    return tuple(out)


def last_run_label(root: Path | str | None = None) -> str:
    """上一轮校验模式的短标签（供日更状态卡拼一行），无状态时返回空串。"""
    state = load_state(state_path(root))
    if state is None or not state.last_run:
        return ''
    mode = str(state.last_run.get('mode') or '')
    if mode == 'full':
        return f'[全表{str(state.last_run.get("reason") or "")}]'
    if mode == 'partition':
        months = ','.join(str(m) for m in (state.last_run.get('months') or []))
        return f'[分区 {months}]'
    return ''


def _parse_date(value: Any) -> date | None:
    if not value:
        return None
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


__all__ = [
    'FULL_INTERVAL_DAYS',
    'MAX_SCOPE_MONTHS',
    'ScopeDecision',
    'ScopeState',
    'decide_scope',
    'last_run_label',
    'load_state',
    'months_from_since',
    'record',
    'state_path',
]
