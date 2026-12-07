"""待证 / 挂起项状态变化监控（只读计数）。

跟踪 ``docs/待办台账.md`` 中三项「挂起（等外部）」缺口的规模与标记状态：

* ``td_a12_unresolved_rows``：TD-A-12 指定的 9 行是否仍带
  ``limit_basis='g_share_unresolved'``；
* ``td_a12_600691_can_buy``：600691.SH 的 *ST 档待决状态；
* ``a11_factor_without_action_rows``：TD-A-14 的 A11 未匹配公司行为行数；
* ``dividend_missing_ex_date_rows``：TD-A-13 的缺 ``ex_date`` 行数
  （已标记 ``NON_EVENT_PROGRESS`` 的被替代/终态行不计入）。

只统计计数，不重扫业务全表、不改任何数据。「报警一次」由
:func:`run_pending_state_check` 实现：状态快照保存上次计数，与本次不同
才返回变化，并把快照更新为新值，直到再次变化才再次告警。
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any

import polars as pl
from loguru import logger

#: TD-A-12 的 9 行（除权日, 代码），与 docs/需外部输入待办_2026-12-06.md 一致
TD_A12_ROWS: tuple[tuple[date, str], ...] = (
    (date(2015, 6, 2), '002592.SZ'),
    (date(2015, 7, 9), '600691.SH'),
    (date(2022, 7, 14), '603661.SH'),
    (date(2023, 5, 31), '002919.SZ'),
    (date(2023, 6, 7), '002908.SZ'),
    (date(2026, 5, 11), '002975.SZ'),
    (date(2026, 5, 13), '002560.SZ'),
    (date(2026, 6, 9), '688368.SH'),
    (date(2026, 7, 1), '300873.SZ'),
)
#: TD-A-12 中另需裁决 *ST 档的行
TD_A12_600691 = (date(2015, 7, 9), '600691.SH')
#: 缺 ex_date 统计的起始报告期（与 TD-A-13 既有口径一致）
DIVIDEND_MISSING_START = date(2010, 1, 4)
#: TD-A-13 已核实为非事件的 progress 标记：无除权日需求，不计入缺口
NON_EVENT_PROGRESS = ('已被替代', '取消分配（终态）', '股东大会否决（终态）')
#: 状态快照默认位置（不入库，由日更体检维护）
DEFAULT_STATE_PATH = Path('logs') / 'pending_items_state.json'

#: 每个计数变化时给出的可能原因，供告警直接可读
_CAUSES: dict[str, str] = {
    'td_a12_unresolved_rows':
        '涨跌停表被重建/回填或行情更新；核对是否取得交易所参考价、'
        'can_buy 是否随之变化',
    'td_a12_600691_can_buy':
        '600691 的 *ST 档已裁决或该行被改写；核对 2015-07-09 档位权威依据',
    'a11_factor_without_action_rows':
        '因子表重建或分红/股本行为更新；核对新增或消除事件的来源',
    'dividend_missing_ex_date_rows':
        '实施公告回填、源端补出除权日或新增待补事件；按 progress 拆分核实',
}

_COUNTER_LABELS: dict[str, str] = {
    'td_a12_unresolved_rows': 'TD-A-12 9 行 unresolved',
    'td_a12_600691_can_buy': 'TD-A-12 600691 可买状态',
    'a11_factor_without_action_rows': 'TD-A-14 A11 未匹配行',
    'dividend_missing_ex_date_rows': 'TD-A-13 缺 ex_date 行',
}

_CHANGE_SCHEMA = {
    'item': pl.Utf8,
    'before': pl.Utf8,
    'after': pl.Utf8,
    'released': pl.Boolean,
    'cause': pl.Utf8,
}


@dataclass
class PendingChange:
    """单个计数的变化。"""

    item: str
    before: Any
    after: Any
    cause: str
    released: bool = False

    def line(self) -> str:
        arrow = ' -> '
        text = (f'{_COUNTER_LABELS.get(self.item, self.item)} '
                f'{self.before}{arrow}{self.after}')
        if self.released:
            text += '（标记解除）'
        return f'{text}；可能原因：{self.cause}'


@dataclass
class PendingResult:
    """一次监控执行的结果。"""

    counts: dict[str, Any]
    changes: list[PendingChange] = field(default_factory=list)
    status: str = 'pass'  # baseline / pass / changed
    state_path: str = ''
    detail: str = ''

    @property
    def has_changes(self) -> bool:
        return bool(self.changes)

    def warning_lines(self) -> list[str]:
        return [f'[WARN] 待证/挂起项变化 · {c.line()}' for c in self.changes]

    def as_dict(self) -> dict[str, Any]:
        return {
            'status': self.status,
            'counts': self.counts,
            'changes': [
                {'item': c.item, 'before': c.before, 'after': c.after,
                 'released': c.released, 'cause': c.cause}
                for c in self.changes
            ],
            'state_path': self.state_path,
            'detail': self.detail,
        }


def collect_pending_counts(root: Path | str, a11_unmatched: int | None,
                           asof: date) -> dict[str, Any]:
    """读取三项挂起缺口的关键计数；读不到的项返回 ``None``。

    ``a11_unmatched`` 由调用方复用 A11 体检结果传入，避免重复全表扫描。
    """
    base = Path(root)
    counts: dict[str, Any] = {
        'td_a12_unresolved_rows': None,
        'td_a12_600691_can_buy': None,
        'a11_factor_without_action_rows': a11_unmatched,
        'dividend_missing_ex_date_rows': None,
    }
    files = sorted(base.glob('meta/limit/daily/limit_daily_[0-9]*.parquet'))
    if files:
        target_date, target_code = TD_A12_600691
        frame = (
            pl.scan_parquet([str(p) for p in files])
            .select('trade_date', 'ts_code', 'limit_basis', 'can_buy')
            .filter(
                (pl.col('limit_basis') == 'g_share_unresolved')
                | ((pl.col('ts_code') == target_code)
                   & (pl.col('trade_date') == target_date)))
            .collect()
        )
        unresolved = set(
            frame.filter(pl.col('limit_basis') == 'g_share_unresolved')
            .select('trade_date', 'ts_code').iter_rows())
        counts['td_a12_unresolved_rows'] = sum(
            1 for key in TD_A12_ROWS if key in unresolved)
        target = frame.filter(
            (pl.col('ts_code') == target_code)
            & (pl.col('trade_date') == target_date))
        counts['td_a12_600691_can_buy'] = (
            bool(target['can_buy'][0]) if target.height else None)

    dividend_path = base / 'factors' / 'stock_dividend.parquet'
    if dividend_path.is_file():
        dividend = pl.read_parquet(dividend_path, columns=[
            'ts_code', 'report_date', 'ex_date', 'cash_div', 'share_div', 'progress'])
        report_date = (pl.col('report_date').cast(pl.Utf8)
                       .str.strptime(pl.Date, '%Y-%m-%d', strict=False))
        counts['dividend_missing_ex_date_rows'] = dividend.filter(
            pl.col('ex_date').is_null()
            & ((pl.col('cash_div').fill_null(0) > 0)
               | (pl.col('share_div').fill_null(0) > 0))
            & (report_date >= DIVIDEND_MISSING_START)
            & (report_date <= asof)
            & (pl.col('progress').is_null()
               | ~pl.col('progress').is_in(list(NON_EVENT_PROGRESS)))
        ).height
    return counts


def _is_released(item: str, before: Any, after: Any) -> bool:
    """计数归零或 600691 由可买变不可买，视为该标记被解除。"""
    if before is None or after is None:
        return False
    if item == 'td_a12_600691_can_buy':
        return bool(before) and not bool(after)
    return int(after) == 0 and int(before) != 0


def evaluate_pending_state(counts: dict[str, Any],
                           previous: dict[str, Any]) -> list[PendingChange]:
    """比较两次计数，返回变化列表；计数相同返回空列表。"""
    changes: list[PendingChange] = []
    for item, after in counts.items():
        if item not in previous:
            continue
        before = previous[item]
        if before == after:
            continue
        changes.append(PendingChange(
            item=item, before=before, after=after,
            cause=_CAUSES.get(item, '未登记原因，请人工核对'),
            released=_is_released(item, before, after)))
    return changes


def _load_state(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {}
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError) as exc:
        logger.warning(f'待证/挂起项状态快照不可读，按首次建立基线处理：{exc}')
        return {}
    return payload if isinstance(payload, dict) else {}


def _write_state(path: Path, counts: dict[str, Any], asof: date) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        'version': 1,
        'updated_at': datetime.now().isoformat(timespec='seconds'),
        'asof': asof.isoformat(),
        'counts': counts,
    }
    tmp = path.with_suffix(path.suffix + '.tmp')
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2),
                   encoding='utf-8')
    tmp.replace(path)


def _write_changes(path: Path, changes: list[PendingChange]) -> str:
    rows = [{
        'item': c.item,
        'before': '' if c.before is None else str(c.before),
        'after': '' if c.after is None else str(c.after),
        'released': c.released,
        'cause': c.cause,
    } for c in changes]
    frame = pl.DataFrame(rows, schema=_CHANGE_SCHEMA, orient='row')
    path.parent.mkdir(parents=True, exist_ok=True)
    frame.write_csv(str(path))
    return path.as_posix()


def run_pending_state_check(root: Path | str, a11_unmatched: int | None,
                            asof: date,
                            state_path: Path | str | None = None,
                            out_dir: Path | str | None = None
                            ) -> PendingResult:
    """统计三项计数并与上次快照比较；变化时告警一次并更新快照。"""
    state = Path(state_path) if state_path else DEFAULT_STATE_PATH
    counts = collect_pending_counts(root, a11_unmatched, asof)
    previous_payload = _load_state(state)
    previous = previous_payload.get('counts') or {}
    first_run = not previous
    changes = [] if first_run else evaluate_pending_state(counts, previous)
    _write_state(state, counts, asof)
    if out_dir is not None:
        _write_changes(Path(out_dir) / 'pending_items_changes.csv', changes)

    if first_run:
        status = 'baseline'
        detail = ('已建立基线：' + '、'.join(
            f'{key}={value}' for key, value in counts.items()))
    elif changes:
        status = 'changed'
        detail = f'计数变化 {len(changes)} 项：' + '；'.join(
            change.line() for change in changes)
    else:
        status = 'pass'
        detail = ('4 项计数与上次一致：' + '、'.join(
            f'{key}={value}' for key, value in counts.items()))

    result = PendingResult(counts=counts, changes=changes, status=status,
                           state_path=state.as_posix(), detail=detail)
    if changes:
        for line in result.warning_lines():
            logger.warning(line)
    return result


__all__ = [
    'DEFAULT_STATE_PATH',
    'DIVIDEND_MISSING_START',
    'PendingChange',
    'PendingResult',
    'TD_A12_600691',
    'TD_A12_ROWS',
    'collect_pending_counts',
    'evaluate_pending_state',
    'run_pending_state_check',
]
