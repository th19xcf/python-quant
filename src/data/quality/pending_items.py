"""待证 / 挂起项状态变化监控（只读计数）。

跟踪 ``docs/待办台账.md`` 中「挂起（等外部）」缺口的规模与标记状态，
体检报告把它渲染成「外部缺口摘要」：

* ``td_a12_unresolved_rows`` / ``td_a12_600691_can_buy``：TD-A-12 官方参考价
  待补 9 行，以及 600691.SH 的 *ST 档待决状态；
* ``dividend_unconfirmed_coverage_codes``：TD-A-15 无分红台账
  ``unconfirmed_coverage`` 标的只数（按 ``ts_code`` 去重）。该计数**不按
  上市/退市状态过滤**，退市股只是当前残留子集，故键名不带「退市」；
* ``a11_factor_without_action_rows`` / ``a11_residual_codes``：TD-A-14 的
  A11 登记表残留待证行数/只数（取最新登记表的 ``pending_external`` 行）；
  ``a11_live_unmatched_rows`` 为实时复算未匹配行数，与登记表 pending 行比对；
  ``a11_registry_rows`` 为登记表审计总行（已解决+非缺口+pending），
  **不等于**未匹配行数，避免把总行数误读成实时缺口；
* ``dividend_missing_ex_date_rows``：TD-A-13 缺 ``ex_date`` 行数
  （已标记 ``NON_EVENT_PROGRESS`` 的被替代/终态行不计入），并按
  送转待证 / 比例不符 / 等实施 / 已判定不处理分组；
* ``calendar_provisional_trading_days`` / ``calendar_provisional_active`` /
  ``calendar_official_remaining_days``：TD-A-11 2027 provisional 覆盖；
* ``st_unverified_coverage_rows``：TD-B-22 未验证覆盖率裁定只数。

只统计计数，不重扫业务全表、不改任何数据。「报警一次」由
:func:`run_pending_state_check` 实现：状态快照保存上次计数，与本次不同
才返回变化，并把快照更新为新值，直到再次变化才再次告警；计数上升时
额外提示「可能是本地可查项被误归外部」。
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any

import polars as pl
from loguru import logger

from src.data.trading_calendar import (
    OFFICIAL_FUTURE_REL,
    PROVISIONAL_FUTURE_REL,
)


def _as_date(value: Any) -> date | None:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        try:
            return date.fromisoformat(value[:10])
        except ValueError:
            return None
    return None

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
NON_EVENT_PROGRESS = ('已被替代', '取消分配（终态）', '股东大会否决（终态）', '未实施（终态）')
#: TD-A-13 送转待证：2026-12-07 本地交叉核查已全部定案（4 行已被替代、5 行未实施），
#: 保留空常量供新增待证行登记；证据 docs/evidence/stock_dividend_exdate_20261207/外部缺口交叉核查_2026-12-07.csv
SHARE_PENDING_KEYS: tuple[tuple[str, date], ...] = ()
#: TD-A-13 比例不符待证：600114.SH 2026-01-07 已于 2026-12-07 定案为同事件重复行（已被替代）。
RATIO_MISMATCH_KEYS: tuple[tuple[str, date], ...] = ()
#: 缺除权日分组：已决议待实施 / 已预披露待实施
WAITING_PROGRESS = ('董事会决议通过',)
PRE_DISCLOSED_PROGRESS = ('股东大会决议通过',)
#: A11 残留登记表（按日期后缀取最新一份）
A11_REGISTRY_GLOB = 'meta/registry/a11_factor_without_action_*.csv'
#: A11 登记表 pending 行与实时复算未匹配行的允许偏差，超过即报「两套数」
A11_LIVE_REGISTRY_TOLERANCE = 0
#: 状态快照默认位置（不入库，由日更体检维护）
DEFAULT_STATE_PATH = Path('logs') / 'pending_items_state.json'
#: 仅展示差值、不参与「变化即告警」的倒计时类计数
INFORMATIONAL_COUNTERS = frozenset({'calendar_official_remaining_days'})
#: 计数上升时提示「可能是本地可查项被误归外部」的口径
RISE_ANOMALY_COUNTERS = frozenset({
    'td_a12_unresolved_rows',
    'a11_factor_without_action_rows',
    'a11_live_unmatched_rows',
    'dividend_unconfirmed_coverage_codes',
    'dividend_missing_ex_date_rows',
    'dividend_missing_share_pending_rows',
    'dividend_missing_ratio_mismatch_rows',
    'dividend_missing_waiting_implement_rows',
    'dividend_missing_pre_disclosed_rows',
    'dividend_missing_not_processed_rows',
    'st_unverified_coverage_rows',
})

#: 每个计数变化时给出的可能原因，供告警直接可读
_CAUSES: dict[str, str] = {
    'td_a12_unresolved_rows':
        '涨跌停表被重建/回填或行情更新；核对是否取得交易所参考价、'
        'can_buy 是否随之变化',
    'td_a12_600691_can_buy':
        '600691 的 *ST 档已裁决或该行被改写；核对 2015-07-09 档位权威依据',
    'dividend_unconfirmed_coverage_codes':
        '无分红台账复核或源端原始件回补；核对 unconfirmed_coverage 只数是否下降',
    'a11_factor_without_action_rows':
        'A11 残留登记表更新或因子表重建；核对 pending_external 行是否下降',
    'a11_residual_codes':
        'A11 残留登记表更新；核对涉及只数是否下降',
    'a11_live_unmatched_rows':
        '因子表重建或公司行为/行情更新；与登记表 pending 行比较，确认是否有新未匹配行',
    'a11_registry_rows':
        'A11 残留登记表被重新生成；仅表示审计总行（已解决+非缺口+pending），'
        '不是未匹配行数',
    'dividend_missing_ex_date_rows':
        '实施公告回填、源端补出除权日或新增待补事件；按分组拆分核实',
    'dividend_missing_share_pending_rows':
        '送转待证行回补或新增送转计划；核对比例/上市日证据',
    'dividend_missing_ratio_mismatch_rows':
        '比例不符行回补或新增比例冲突；核对公告比例',
    'dividend_missing_waiting_implement_rows':
        '日更回填除权日或新增董事会决议计划；下降属正常推进',
    'dividend_missing_pre_disclosed_rows':
        '预披露/股东大会决议通过行转为实施或新增预披露；核对公告',
    'dividend_missing_not_processed_rows':
        '占位/终态行清理或新增待判定行；核对是否误把可查行归入不处理',
    'calendar_provisional_trading_days':
        'provisional 日历重新生成或节假日口径变化；核对 2027 交易日数',
    'calendar_provisional_active':
        '官方 2027 日历已覆盖 provisional 段而自动让位，或官方源又被回退',
    'st_unverified_coverage_rows':
        'reviewed_coverage 裁定补充或新增未验证只数；核对是否取得行情/权威起止',
}

_COUNTER_LABELS: dict[str, str] = {
    'td_a12_unresolved_rows': '官方参考价待补（TD-A-12）',
    'td_a12_600691_can_buy': '600691 *ST 档可买状态',
    'dividend_unconfirmed_coverage_codes': '无分红台账未确认覆盖只数（TD-A-15）',
    'a11_factor_without_action_rows': 'A11 登记表残留 pending 行（TD-A-14）',
    'a11_residual_codes': 'A11 登记表残留 pending 只数',
    'a11_live_unmatched_rows': 'A11 实时未匹配行（复算）',
    'a11_registry_rows': 'A11 登记表审计总行（已解决+非缺口+pending）',
    'dividend_missing_ex_date_rows': '缺除权日残留行（TD-A-13）',
    'dividend_missing_share_pending_rows': '缺除权日·送转待证',
    'dividend_missing_ratio_mismatch_rows': '缺除权日·比例不符',
    'dividend_missing_waiting_implement_rows': '缺除权日·待实施',
    'dividend_missing_pre_disclosed_rows': '缺除权日·预披露/已决议',
    'dividend_missing_not_processed_rows': '缺除权日·已判定不处理',
    'calendar_provisional_trading_days': '2027 provisional 交易日数（TD-A-11）',
    'calendar_provisional_active': '2027 provisional 是否仍在用',
    'calendar_official_remaining_days': '官方日历剩余自然日',
    'st_unverified_coverage_rows': '未验证覆盖率裁定（TD-B-22）',
}

#: 计数键到中文类别的公开映射（体检报告「外部缺口摘要」直接复用）
COUNTER_LABELS = _COUNTER_LABELS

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
    previous: dict[str, Any] = field(default_factory=dict)
    changes: list[PendingChange] = field(default_factory=list)
    anomalies: list[str] = field(default_factory=list)
    status: str = 'pass'  # baseline / pass / changed
    state_path: str = ''
    detail: str = ''

    @property
    def has_changes(self) -> bool:
        return bool(self.changes)

    def diff(self, item: str) -> str:
        """当前值相对上次快照的差值（首记/非数值给文字）。"""
        if item not in self.previous:
            return '首记'
        before, after = self.previous[item], self.counts.get(item)
        if isinstance(before, bool) or isinstance(after, bool):
            return f'{before}→{after}'
        if isinstance(before, (int, float)) and isinstance(after, (int, float)):
            return f'{after - before:+d}'
        return f'{before}→{after}'

    def warning_lines(self) -> list[str]:
        lines = [f'[WARN] 外部缺口变化 · {c.line()}' for c in self.changes]
        lines += [f'[WARN] 外部缺口异常 · {text}' for text in self.anomalies]
        return lines

    def as_dict(self) -> dict[str, Any]:
        return {
            'status': self.status,
            'counts': self.counts,
            'previous': self.previous,
            'changes': [
                {'item': c.item, 'before': c.before, 'after': c.after,
                 'released': c.released, 'cause': c.cause}
                for c in self.changes
            ],
            'anomalies': self.anomalies,
            'state_path': self.state_path,
            'detail': self.detail,
        }


def _dividend_group_counts(dividend: pl.DataFrame, asof: date) -> dict[str, int]:
    """TD-A-13 缺 ``ex_date`` 行按台账分档计数（9/1/117/8/16）。"""
    report_date = (pl.col('report_date').cast(pl.Utf8)
                   .str.strptime(pl.Date, '%Y-%m-%d', strict=False))
    missing = dividend.filter(
        pl.col('ex_date').is_null()
        & ((pl.col('cash_div').fill_null(0) > 0)
           | (pl.col('share_div').fill_null(0) > 0))
        & (report_date >= DIVIDEND_MISSING_START)
        & (report_date <= asof)
        & (pl.col('progress').is_null()
           | ~pl.col('progress').is_in(list(NON_EVENT_PROGRESS)))
    )
    share_pending = set(SHARE_PENDING_KEYS)
    ratio_mismatch = set(RATIO_MISMATCH_KEYS)
    groups = {
        'dividend_missing_share_pending_rows': 0,
        'dividend_missing_ratio_mismatch_rows': 0,
        'dividend_missing_waiting_implement_rows': 0,
        'dividend_missing_pre_disclosed_rows': 0,
        'dividend_missing_not_processed_rows': 0,
    }
    for row in missing.select('ts_code', 'report_date', 'progress').iter_rows(
            named=True):
        day = _as_date(row['report_date'])
        key = (row['ts_code'], day)
        progress = row['progress']
        if progress in WAITING_PROGRESS:
            groups['dividend_missing_waiting_implement_rows'] += 1
        elif progress in PRE_DISCLOSED_PROGRESS:
            groups['dividend_missing_pre_disclosed_rows'] += 1
        elif key in share_pending:
            groups['dividend_missing_share_pending_rows'] += 1
        elif key in ratio_mismatch:
            groups['dividend_missing_ratio_mismatch_rows'] += 1
        else:
            groups['dividend_missing_not_processed_rows'] += 1
    groups['dividend_missing_ex_date_rows'] = missing.height
    return groups


def _a11_residual_counts(root: Path) -> dict[str, int | None]:
    """读最新 A11 残留登记表：pending_external 行/只数与登记总行数。"""
    files = sorted(Path(root).glob(A11_REGISTRY_GLOB))
    if not files:
        return {'a11_factor_without_action_rows': None,
                'a11_residual_codes': None,
                'a11_registry_rows': None}
    try:
        frame = pl.read_csv(files[-1], columns=['ts_code', 'status'])
    except (OSError, pl.exceptions.PolarsError) as exc:
        logger.warning(f'A11 残留登记表不可读，按缺值处理：{exc}')
        return {'a11_factor_without_action_rows': None,
                'a11_residual_codes': None,
                'a11_registry_rows': None}
    residual = frame.filter(pl.col('status') == 'pending_external')
    return {
        'a11_factor_without_action_rows': residual.height,
        'a11_residual_codes': residual['ts_code'].n_unique(),
        'a11_registry_rows': frame.height,
    }


def _calendar_counts(root: Path, asof: date) -> dict[str, Any]:
    """TD-A-11：provisional 覆盖天数、是否仍在用、官方剩余自然日。"""
    base = Path(root)
    official_end: date | None = None
    official = base / OFFICIAL_FUTURE_REL
    if official.is_file():
        try:
            frame = pl.read_parquet(official, columns=['trade_date'])
            days: list[date] = [
                day for day in (_as_date(v) for v in frame['trade_date'].to_list())
                if day is not None]
            official_end = max(days) if days else None
        except (OSError, pl.exceptions.PolarsError) as exc:
            logger.warning(f'官方未来交易日历不可读，按缺值处理：{exc}')
    provisional = base / PROVISIONAL_FUTURE_REL
    prov_days: list[date] = []
    if provisional.is_file():
        try:
            payload = json.loads(provisional.read_text(encoding='utf-8'))
            if isinstance(payload, dict) and payload.get('provisional'):
                prov_days = [
                    day for day in (_as_date(v) for v in payload.get('trading_dates') or [])
                    if day is not None]
        except (OSError, ValueError) as exc:
            logger.warning(f'provisional 日历不可读，按缺值处理：{exc}')
    active = any(official_end is None or day > official_end for day in prov_days)
    return {
        'calendar_provisional_trading_days': len(prov_days) if prov_days else None,
        'calendar_provisional_active': active,
        'calendar_official_remaining_days': (
            (official_end - asof).days if official_end else None),
    }


def _st_unverified_count(root: Path) -> int | None:
    path = Path(root) / 'meta' / 'st' / 'raw' / 'reviewed_coverage.parquet'
    if not path.is_file():
        return None
    try:
        frame = pl.read_parquet(path, columns=['verification'])
    except (OSError, pl.exceptions.PolarsError) as exc:
        logger.warning(f'ST reviewed_coverage 不可读，按缺值处理：{exc}')
        return None
    return frame.filter(pl.col('verification') == 'unverified').height


def _unconfirmed_coverage_codes(root: Path) -> int | None:
    """无分红台账 ``unconfirmed_coverage`` 只数（按 ``ts_code`` 去重，不分上市/退市）。"""
    path = (Path(root) / 'meta' / 'dividend_status'
            / 'no_dividend_ledger.parquet')
    if not path.is_file():
        return None
    try:
        frame = pl.read_parquet(path, columns=['ts_code', 'status'])
    except (OSError, pl.exceptions.PolarsError) as exc:
        logger.warning(f'无分红台账不可读，按缺值处理：{exc}')
        return None
    return frame.filter(pl.col('status') == 'unconfirmed_coverage')[
        'ts_code'].n_unique()


def collect_pending_counts(root: Path | str, a11_unmatched: int | None,
                           asof: date) -> dict[str, Any]:
    """读取各「等外部」缺口计数；读不到的项返回 ``None``。

    ``a11_unmatched`` 由调用方复用 A11 体检结果传入，避免重复全表扫描。
    """
    base = Path(root)
    counts: dict[str, Any] = {
        'td_a12_unresolved_rows': None,
        'td_a12_600691_can_buy': None,
        'dividend_unconfirmed_coverage_codes': _unconfirmed_coverage_codes(base),
        'a11_live_unmatched_rows': a11_unmatched,
        'dividend_missing_ex_date_rows': None,
        'st_unverified_coverage_rows': _st_unverified_count(base),
    }
    counts.update(_a11_residual_counts(base))
    counts.update(_calendar_counts(base, asof))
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
        counts.update(_dividend_group_counts(dividend, asof))
    else:
        counts.update({
            'dividend_missing_ex_date_rows': None,
            'dividend_missing_share_pending_rows': None,
            'dividend_missing_ratio_mismatch_rows': None,
            'dividend_missing_waiting_implement_rows': None,
            'dividend_missing_pre_disclosed_rows': None,
            'dividend_missing_not_processed_rows': None,
        })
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
        if item in INFORMATIONAL_COUNTERS:
            continue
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


def _is_rise(item: str, before: Any, after: Any) -> bool:
    if item not in RISE_ANOMALY_COUNTERS:
        return False
    if isinstance(before, bool) or isinstance(after, bool):
        return False
    if not isinstance(before, (int, float)) or not isinstance(after, (int, float)):
        return False
    return after > before


def detect_anomalies(counts: dict[str, Any],
                     previous: dict[str, Any],
                     changes: list[PendingChange]) -> list[str]:
    """识别「本可本地推进却上升」的异常，提示先本地复核再判挂起。"""
    anomalies: list[str] = []
    for change in changes:
        if _is_rise(change.item, change.before, change.after):
            label = _COUNTER_LABELS.get(change.item, change.item)
            anomalies.append(
                f'{label} 由 {change.before} 升至 {change.after}：'
                '可能是本地可查项被误归外部（新增未登记行或本地数据已可补），'
                '先本地复核再判挂起')
    live = counts.get('a11_live_unmatched_rows')
    registry = counts.get('a11_factor_without_action_rows')
    if isinstance(live, int) and isinstance(registry, int):
        if live - registry > A11_LIVE_REGISTRY_TOLERANCE:
            anomalies.append(
                f'A11 实时未匹配 {live} 行 > 登记表 pending {registry} 行'
                f'（差 {live - registry} 行）：有未入表的新缺口，'
                '先本地复核再判挂起')
        elif registry - live > A11_LIVE_REGISTRY_TOLERANCE:
            anomalies.append(
                f'A11 登记表 pending {registry} 行 > 实时未匹配 {live} 行'
                f'（差 {registry - live} 行）：登记表未随实时口径刷新，'
                '核对是否需按当前数据重生成登记表')
    return anomalies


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
    """统计外部缺口计数并与上次快照比较；变化/异常时告警并更新快照。"""
    state = Path(state_path) if state_path else DEFAULT_STATE_PATH
    counts = collect_pending_counts(root, a11_unmatched, asof)
    previous_payload = _load_state(state)
    previous = previous_payload.get('counts') or {}
    first_run = not previous
    changes = [] if first_run else evaluate_pending_state(counts, previous)
    anomalies = detect_anomalies(counts, previous, changes)
    _write_state(state, counts, asof)
    if out_dir is not None:
        _write_changes(Path(out_dir) / 'pending_items_changes.csv', changes)

    if first_run:
        status = 'baseline'
        detail = ('已建立基线：' + '、'.join(
            f'{key}={value}' for key, value in counts.items()))
    else:
        parts = []
        if changes:
            parts.append(f'计数变化 {len(changes)} 项：' + '；'.join(
                change.line() for change in changes))
        if anomalies:
            parts.append(f'异常上升 {len(anomalies)} 项：' + '；'.join(anomalies))
        status = 'changed' if parts else 'pass'
        detail = '；'.join(parts) if parts else (
            f'{len(counts)} 项计数与上次一致')

    result = PendingResult(counts=counts, previous=previous, changes=changes,
                           anomalies=anomalies, status=status,
                           state_path=state.as_posix(), detail=detail)
    for line in result.warning_lines():
        logger.warning(line)
    return result


__all__ = [
    'COUNTER_LABELS',
    'DEFAULT_STATE_PATH',
    'DIVIDEND_MISSING_START',
    'INFORMATIONAL_COUNTERS',
    'PendingChange',
    'PendingResult',
    'RATIO_MISMATCH_KEYS',
    'RISE_ANOMALY_COUNTERS',
    'SHARE_PENDING_KEYS',
    'TD_A12_600691',
    'TD_A12_ROWS',
    'collect_pending_counts',
    'detect_anomalies',
    'evaluate_pending_state',
    'run_pending_state_check',
]
