"""三向口径对拍骨架：本项目 run / golden 快照 / 外部回测软件导出。

只做「读三份结果 → 对齐日期与标的 → 逐项差异」，不生成也不补造任何一份
结果：外部导出缺失或缺列时返回 ``not_executed`` 并列出缺什么，绝不填零。
三个来源都只消费 JSON / CSV 文件，因此对拍不需要安装 rqalpha 之类的外部
引擎；外部列名差异全部通过字段映射（``field_map``）适配，映射样例见
``work/三向口径对拍骨架_2026-12-21.md``。

逐项口径：收益（``total_return``）、回撤（``max_drawdown``）、换手
（``turnover``）、成交笔数（``trade_count``）、成本（``total_cost``）。
浮点默认按相对误差 1e-6 判定，可用 ``rel_tol`` / ``abs_tol`` 覆盖。
"""
from __future__ import annotations

import csv
import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Mapping, Sequence

DEFAULT_REL_TOLERANCE = 1e-6

#: 逐项差异表的固定行序（收益 / 回撤 / 换手 / 成交笔数 / 成本）。
METRIC_ITEMS = ('total_return', 'max_drawdown', 'turnover',
                'trade_count', 'total_cost')

RUN = 'run'
GOLDEN = 'golden'
EXTERNAL = 'external'
SOURCES = (RUN, GOLDEN, EXTERNAL)

STATUS_MATCHED = 'matched'
STATUS_MISMATCH = 'mismatch'
STATUS_NOT_EXECUTED = 'not_executed'
STATUS_NOT_COMPARED = 'not_compared'
STATUS_OK = 'ok'

#: 单个来源内部最多保留多少条差异明细（计数仍为全量）。
DETAIL_LIMIT = 20

_DATE_ALIASES = ('date', 'trade_date', 'datetime', 'time', 'day')
_SYMBOL_ALIASES = ('symbol', 'code', 'order_book_id', 'instrument', 'asset')
_QTY_ALIASES = ('quantity', 'qty', 'shares', 'volume', 'size', 'last_quantity')
_COST_ALIASES = ('cost', 'fee', 'commission', 'transaction_cost',
                 'total_cost', 'tax')
_EQUITY_ALIASES = ('equity', 'nav', 'net_value', 'unit_net_value',
                   'portfolio_value', 'total_value')
_METRIC_PREFIX = 'metrics.'


class ReconcileError(ValueError):
    """输入结构无法解析（非缺失，而是格式错误）。"""


@dataclass
class TradeRow:
    """按「日期 + 标的」聚合后的一笔成交（多笔同键成交合并求和）。"""

    date: str
    symbol: str
    quantity: float = 0.0
    cost: float = 0.0


@dataclass
class Snapshot:
    """单个来源归一化后的结果；``status != ok`` 时只带缺口说明。"""

    source: str
    status: str = STATUS_OK
    path: str | None = None
    metrics: dict[str, float] = field(default_factory=dict)
    equity: dict[str, float] = field(default_factory=dict)
    trades: dict[str, TradeRow] = field(default_factory=dict)
    requires: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)

    def as_summary(self) -> dict[str, Any]:
        return {
            'status': self.status,
            'path': self.path,
            'metrics': dict(self.metrics),
            'equity_points': len(self.equity),
            'trades': len(self.trades),
            'requires': list(self.requires),
            'notes': list(self.notes),
        }


def _as_float(value: Any) -> float | None:
    """数字、数字字符串（含千分位）转 float；其它一律视为缺失。"""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        text = value.strip().replace(',', '')
        if not text:
            return None
        try:
            return float(text)
        except ValueError:
            return None
    return None


def _metric_number(value: Any) -> float | None:
    """指标值取值：数字直接取，嵌套块按 total→value→mean→annual 顺序取。"""
    direct = _as_float(value)
    if direct is not None:
        return direct
    if isinstance(value, Mapping):
        for key in ('total', 'value', 'mean', 'annual'):
            if key in value:
                nested = _as_float(value[key])
                if nested is not None:
                    return nested
    return None


def normalize_date(value: Any) -> str | None:
    """归一化到 ``YYYY-MM-DD``；无法识别返回 None（由调用方登记缺口）。"""
    if value is None:
        return None
    text = str(value).strip()
    digits = re.sub(r'\D', '', text)
    if len(digits) < 8:
        return None
    return f'{digits[0:4]}-{digits[4:6]}-{digits[6:8]}'


def normalize_symbol(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip().upper()
    return text or None


def _pick(row: Mapping[str, Any], key: str,
          field_map: Mapping[str, str] | None,
          aliases: Sequence[str]) -> Any:
    """按「映射列名 → 规范名 → 常见别名」顺序取列，取不到返回 None。"""
    if field_map and key in field_map:
        name = field_map[key]
        if name in row:
            return row[name]
    for name in (key, *aliases):
        if name in row:
            return row[name]
    return None


def _read_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding='utf-8'))
    except (OSError, json.JSONDecodeError) as exc:
        raise ReconcileError(f'无法解析 {path}：{exc}') from exc


def _read_rows(path: Path) -> list[dict[str, str]]:
    delimiter = '\t' if path.suffix.lower() in ('.tsv', '.tab') else ','
    try:
        with path.open(encoding='utf-8-sig', newline='') as handle:
            return [dict(row) for row in csv.DictReader(handle, delimiter=delimiter)]
    except OSError as exc:
        raise ReconcileError(f'无法读取 {path}：{exc}') from exc


def _equity_from_payload(payload: Any) -> dict[str, float]:
    """净值序列支持 {日期: 值}、[{date, nav}]、[[日期, 值]] 三种形态。"""
    series: dict[str, float] = {}
    if isinstance(payload, Mapping):
        pairs: Sequence[Any] = list(payload.items())
    elif isinstance(payload, list):
        pairs = payload
    else:
        return series
    for row in pairs:
        if isinstance(row, Mapping):
            day = normalize_date(_pick(row, 'date', None, _DATE_ALIASES))
            value = _metric_number(_pick(row, 'equity', None, _EQUITY_ALIASES))
        elif isinstance(row, (list, tuple)) and len(row) >= 2:
            day, value = normalize_date(row[0]), _as_float(row[1])
        else:
            continue
        if day and value is not None:
            series[day] = value
    return series


def _trades_from_rows(rows: Sequence[Mapping[str, Any]],
                      field_map: Mapping[str, str] | None,
                      snapshot: Snapshot) -> None:
    """逐行抽取成交并聚合到 (日期, 标的)；缺日期或标的的行只登记不猜测。"""
    skipped = 0
    for row in rows:
        day = normalize_date(_pick(row, 'date', field_map, _DATE_ALIASES))
        symbol = normalize_symbol(_pick(row, 'symbol', field_map, _SYMBOL_ALIASES))
        if not day or not symbol:
            skipped += 1
            continue
        quantity = _as_float(_pick(row, 'quantity', field_map, _QTY_ALIASES)) or 0.0
        cost = _as_float(_pick(row, 'cost', field_map, _COST_ALIASES)) or 0.0
        if quantity == 0 and cost == 0:
            # 外部导出常带「当日持仓不变」的零成交行，不构成一笔成交。
            continue
        key = f'{day}|{symbol}'
        trade = snapshot.trades.setdefault(key, TradeRow(date=day, symbol=symbol))
        trade.quantity += quantity
        trade.cost += cost
    if skipped:
        snapshot.notes.append(f'{skipped} 行成交缺日期或标的，未参与对拍')


def _metrics_from_payload(payload: Mapping[str, Any],
                          field_map: Mapping[str, str] | None,
                          snapshot: Snapshot) -> None:
    block = payload.get('metrics')
    if not isinstance(block, Mapping):
        return
    for item in METRIC_ITEMS:
        value = _metric_number(_pick(block, f'{_METRIC_PREFIX}{item}',
                                     field_map, (item,)))
        if value is not None:
            snapshot.metrics[item] = value


def _load_canonical(source: str, value: Any) -> Snapshot:
    """读本项目 run 或 golden 快照（同一套 schema：metrics/equity/trades）。"""
    if isinstance(value, Mapping):
        snapshot = Snapshot(source=source)
        payload: Mapping[str, Any] = value
    else:
        path = Path(value)
        snapshot = Snapshot(source=source, path=str(path))
        if not path.is_file():
            snapshot.status = STATUS_NOT_EXECUTED
            snapshot.requires.append(f'{source} 结果文件：{path}')
            return snapshot
        payload = _read_json(path)
        if not isinstance(payload, Mapping):
            raise ReconcileError(f'{source} 结果必须是 JSON 对象：{path}')

    _metrics_from_payload(payload, None, snapshot)
    equity = payload.get('equity')
    if equity is None:
        equity = payload.get('nav')
    snapshot.equity = _equity_from_payload(equity)
    trades = payload.get('trades')
    if isinstance(trades, list):
        _trades_from_rows([row for row in trades if isinstance(row, Mapping)],
                          None, snapshot)
    elif trades is not None:
        snapshot.notes.append('trades 不是数组，已忽略')
    return snapshot


def _load_external(value: Any,
                   field_map: Mapping[str, str] | None) -> Snapshot:
    """读外部导出（CSV / JSON），列名差异全部由 ``field_map`` 适配。"""
    path = Path(value)
    snapshot = Snapshot(source=EXTERNAL, path=str(path))
    if not path.is_file():
        snapshot.status = STATUS_NOT_EXECUTED
        snapshot.requires.append(f'外部导出文件：{path}')
        return snapshot

    mapping = dict(field_map or {})
    if path.suffix.lower() in ('.csv', '.tsv', '.tab'):
        rows = _read_rows(path)
        columns = set(rows[0]) if rows else set()
        date_col = mapping.get('date', 'date')
        symbol_col = mapping.get('symbol', 'symbol')
        missing = [name for name, col in (('date', date_col),
                                          ('symbol', symbol_col))
                   if col not in columns]
        if missing:
            snapshot.status = STATUS_NOT_EXECUTED
            snapshot.requires.extend(
                f'外部导出列 {mapping.get(name, name)}（规范名 {name}）'
                for name in missing)
            snapshot.notes.append(
                f'{path.name} 实际列：{", ".join(sorted(columns)) or "（空文件）"}')
            return snapshot
        _trades_from_rows(rows, mapping, snapshot)
        for item in METRIC_ITEMS:
            column = mapping.get(f'{_METRIC_PREFIX}{item}')
            if not column or column not in columns:
                continue
            for row in reversed(rows):
                value = _as_float(row.get(column))
                if value is not None:
                    snapshot.metrics[item] = value
                    break
        equity_col = mapping.get('equity')
        if equity_col and equity_col in columns:
            series: dict[str, float] = {}
            for row in rows:
                day = normalize_date(row.get(date_col))
                value = _as_float(row.get(equity_col))
                if day and value is not None:
                    series[day] = value
            snapshot.equity = series
        return snapshot

    payload = _read_json(path)
    if isinstance(payload, list):
        _trades_from_rows([row for row in payload if isinstance(row, Mapping)],
                          mapping, snapshot)
        return snapshot
    if not isinstance(payload, Mapping):
        raise ReconcileError(f'外部导出必须是 JSON 对象/数组或 CSV：{path}')
    _metrics_from_payload(payload, mapping, snapshot)
    snapshot.equity = _equity_from_payload(payload.get('equity'))
    trades = payload.get('trades')
    if isinstance(trades, list):
        _trades_from_rows([row for row in trades if isinstance(row, Mapping)],
                          mapping, snapshot)
    elif trades is not None:
        snapshot.notes.append('trades 不是数组，已忽略')
    return snapshot


def _close(left: float, right: float, rel_tol: float, abs_tol: float) -> bool:
    return abs(left - right) <= abs_tol + rel_tol * max(abs(left), abs(right))


def _rel_diff(left: float, right: float) -> float:
    scale = max(abs(left), abs(right))
    return 0.0 if scale == 0 else abs(left - right) / scale


def _item_value(snapshot: Snapshot, item: str) -> float | None:
    if item == 'trade_count' and item not in snapshot.metrics:
        return float(len(snapshot.trades)) if snapshot.trades else None
    return snapshot.metrics.get(item)


def _compare_items(left: Snapshot, right: Snapshot,
                   rel_tol: float, abs_tol: float) -> tuple[
                       list[dict[str, Any]], list[dict[str, Any]]]:
    rows: list[dict[str, Any]] = []
    diffs: list[dict[str, Any]] = []
    for item in METRIC_ITEMS:
        left_value = _item_value(left, item)
        right_value = _item_value(right, item)
        if left_value is None or right_value is None:
            rows.append({'item': item, 'left': left_value, 'right': right_value,
                         'rel_diff': None, 'status': STATUS_NOT_COMPARED})
            continue
        rel_diff = _rel_diff(left_value, right_value)
        matched = _close(left_value, right_value, rel_tol, abs_tol)
        rows.append({'item': item, 'left': left_value, 'right': right_value,
                     'rel_diff': rel_diff,
                     'status': STATUS_MATCHED if matched else STATUS_MISMATCH})
        if not matched:
            diffs.append({'kind': 'metric', 'key': item, 'field': item,
                          'date': None, 'left': left_value, 'right': right_value,
                          'rel_diff': rel_diff})
    return rows, diffs


def _compare_equity(left: Snapshot, right: Snapshot,
                    rel_tol: float, abs_tol: float) -> dict[str, Any]:
    shared = sorted(set(left.equity) & set(right.equity))
    diffs: list[dict[str, Any]] = []
    max_rel = 0.0
    for day in shared:
        left_value, right_value = left.equity[day], right.equity[day]
        rel_diff = _rel_diff(left_value, right_value)
        max_rel = max(max_rel, rel_diff)
        if not _close(left_value, right_value, rel_tol, abs_tol):
            diffs.append({'kind': 'equity', 'key': day, 'field': 'equity',
                          'date': day, 'left': left_value,
                          'right': right_value, 'rel_diff': rel_diff})
    return {
        'status': STATUS_MATCHED if not diffs else STATUS_MISMATCH,
        'points': len(shared),
        'mismatches': len(diffs),
        'max_rel_diff': max_rel,
        'missing_left': sorted(set(right.equity) - set(left.equity))[:DETAIL_LIMIT],
        'missing_right': sorted(set(left.equity) - set(right.equity))[:DETAIL_LIMIT],
        'first': diffs[0] if diffs else None,
        'diffs': diffs[:DETAIL_LIMIT],
    }


def _compare_trades(left: Snapshot, right: Snapshot,
                    rel_tol: float, abs_tol: float) -> dict[str, Any]:
    shared = sorted(set(left.trades) & set(right.trades))
    diffs: list[dict[str, Any]] = []
    for key in shared:
        left_trade, right_trade = left.trades[key], right.trades[key]
        for attr in ('quantity', 'cost'):
            left_value = getattr(left_trade, attr)
            right_value = getattr(right_trade, attr)
            if _close(left_value, right_value, rel_tol, abs_tol):
                continue
            diffs.append({'kind': 'trade', 'key': key, 'field': attr,
                          'date': left_trade.date, 'left': left_value,
                          'right': right_value,
                          'rel_diff': _rel_diff(left_value, right_value)})
    only_left = sorted(set(left.trades) - set(right.trades))
    only_right = sorted(set(right.trades) - set(left.trades))
    diffs.extend({'kind': 'trade_missing', 'key': key, 'field': 'trade',
                  'date': key.split('|')[0], 'left': 1.0, 'right': 0.0,
                  'rel_diff': 1.0} for key in only_left)
    diffs.extend({'kind': 'trade_missing', 'key': key, 'field': 'trade',
                  'date': key.split('|')[0], 'left': 0.0, 'right': 1.0,
                  'rel_diff': 1.0} for key in only_right)
    diffs.sort(key=lambda row: (str(row['date']), str(row['key']),
                                str(row['field'])))
    return {
        'status': STATUS_MATCHED if not diffs else STATUS_MISMATCH,
        'keys': len(shared),
        'mismatches': len(diffs),
        'only_left': only_left[:DETAIL_LIMIT],
        'only_right': only_right[:DETAIL_LIMIT],
        'first': diffs[0] if diffs else None,
        'diffs': diffs[:DETAIL_LIMIT],
    }


def _compare_pair(left: Snapshot, right: Snapshot,
                  rel_tol: float, abs_tol: float) -> dict[str, Any]:
    name = f'{left.source}_vs_{right.source}'
    if left.status != STATUS_OK or right.status != STATUS_OK:
        return {
            'pair': name,
            'status': STATUS_NOT_EXECUTED,
            'items': [],
            'equity': None,
            'trades': None,
            'first_mismatch': None,
            'requires': list(left.requires) + list(right.requires),
        }
    items, diffs = _compare_items(left, right, rel_tol, abs_tol)
    equity = _compare_equity(left, right, rel_tol, abs_tol)
    trades = _compare_trades(left, right, rel_tol, abs_tol)
    for part in (equity, trades):
        if part['first']:
            diffs.append(part['first'])
    ordered = sorted(diffs, key=lambda row: (
        {'metric': 0, 'equity': 1}.get(str(row['kind']), 2),
        str(row['date'] or ''), str(row['key'])))
    status = STATUS_MATCHED if not diffs else STATUS_MISMATCH
    return {
        'pair': name,
        'status': status,
        'items': items,
        'equity': equity,
        'trades': trades,
        'first_mismatch': ordered[0] if ordered else None,
        'requires': [],
    }


def _item_table(snapshots: Mapping[str, Snapshot],
                pairs: Mapping[str, dict[str, Any]]) -> list[dict[str, Any]]:
    """逐项差异表：一行一个口径项，带三个来源的原始值与各对的判定。"""
    table: list[dict[str, Any]] = []
    for item in METRIC_ITEMS:
        row: dict[str, Any] = {'item': item}
        for source in SOURCES:
            row[source] = _item_value(snapshots[source], item)
        judgements: dict[str, str] = {}
        for name, result in pairs.items():
            cell = next((entry for entry in result['items']
                         if entry['item'] == item), None)
            judgements[name] = (STATUS_NOT_EXECUTED if result['status'] ==
                                STATUS_NOT_EXECUTED or cell is None
                                else str(cell['status']))
        row['pairs'] = judgements
        if STATUS_MISMATCH in judgements.values():
            row['status'] = STATUS_MISMATCH
        elif STATUS_NOT_COMPARED in judgements.values():
            row['status'] = STATUS_NOT_COMPARED
        elif STATUS_NOT_EXECUTED in judgements.values():
            row['status'] = STATUS_NOT_EXECUTED
        else:
            row['status'] = STATUS_MATCHED
        table.append(row)
    return table


def reconcile(run: Any, golden: Any, external: Any = None, *,
              field_map: Mapping[str, str] | None = None,
              rel_tol: float = DEFAULT_REL_TOLERANCE,
              abs_tol: float = 0.0) -> dict[str, Any]:
    """三向对拍入口；``run`` / ``golden`` 收 dict 或 JSON 路径，``external``
    收 CSV / JSON 路径（可为 None）。

    返回 ``status``：``mismatch``（有任一对不一致）/ ``matched``（所有可比的
    对都一致）/ ``not_executed``（有来源缺失或不可比，``requires`` 说明缺什么）。
    """
    if rel_tol < 0 or abs_tol < 0:
        raise ValueError('容差必须为非负数')
    snapshots = {
        RUN: _load_canonical(RUN, run),
        GOLDEN: _load_canonical(GOLDEN, golden),
        EXTERNAL: (_load_external(external, field_map) if external is not None
                   else Snapshot(source=EXTERNAL, status=STATUS_NOT_EXECUTED,
                                 requires=['外部导出文件（CSV/JSON）；'
                                           '未提供时该来源不参与对拍'])),
    }
    pairs = {
        'run_vs_golden': _compare_pair(snapshots[RUN], snapshots[GOLDEN],
                                       rel_tol, abs_tol),
        'run_vs_external': _compare_pair(snapshots[RUN], snapshots[EXTERNAL],
                                         rel_tol, abs_tol),
        'golden_vs_external': _compare_pair(snapshots[GOLDEN],
                                            snapshots[EXTERNAL],
                                            rel_tol, abs_tol),
    }
    pair_status = {name: result['status'] for name, result in pairs.items()}
    if STATUS_MISMATCH in pair_status.values():
        status = STATUS_MISMATCH
    elif STATUS_NOT_EXECUTED in pair_status.values():
        status = STATUS_NOT_EXECUTED
    else:
        status = STATUS_MATCHED
    requires: list[str] = []
    for snapshot in snapshots.values():
        requires.extend(snapshot.requires)
    for result in pairs.values():
        requires.extend(str(item) for item in result['requires'])
    first: dict[str, Any] | None = None
    for name, result in pairs.items():
        if result['first_mismatch']:
            first = dict(result['first_mismatch'], pair=name)
            break
    return {
        'status': status,
        'tolerance': {'rel': rel_tol, 'abs': abs_tol},
        'sources': {name: snapshots[name].as_summary() for name in SOURCES},
        'items': _item_table(snapshots, pairs),
        'pairs': {name: {key: value for key, value in result.items()
                         if key != 'items'} for name, result in pairs.items()},
        'first_mismatch': first,
        'requires': sorted(set(requires)),
        'notes': [f'{name}: {note}' for name in SOURCES
                  for note in snapshots[name].notes],
    }
