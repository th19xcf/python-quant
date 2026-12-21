"""成交质量看板：交易记录 → 成交率 / 参与率 / 滑点 / 分桶统计（Markdown + CSV）。

边界
----
- 只读交易与行情快照列，不跑回测、不重算撮合、不写 ``data/``。
- 缺列即 ``requires_data`` 并在 ``missing`` 列名：不按 0 补齐、不用成交额倒推
  ADV、不用收盘价冒充 VWAP（都会循环自证）。
- 口径：
  * 成交率 = Σ ``filled_shares`` / Σ ``requested_shares``（缺任一列即 requires_data）；
  * 参与率 = 成交额 / ADV，成交额 = 成交价 × 成交股数；
  * 滑点（相对到达价）= ``sign × (price − arrival_price) / arrival_price × 1e4``，
    相对 VWAP 同理；``sign`` 买入 +1、卖出 −1，正值一律表示「对自己不利」；
  * 分桶按左闭右开区间，最后一桶含上界；边界值落在上侧那一桶。
- 未成交 / 部分成交：优先用显式状态列（``filled`` / ``partial`` /
  ``blocked`` / ``rejected`` / ``expired`` / ``overwritten``），没有状态列时
  按 ``filled_shares`` 与 ``requested_shares`` 推导。
"""

from __future__ import annotations

import csv
import math
from typing import Any, Mapping, Sequence

import numpy as np
import pandas as pd

SCHEMA = 'backtest-execution-quality/v1'
STATUS_OK = 'ok'
STATUS_EMPTY = 'empty'
STATUS_REQUIRES_DATA = 'requires_data'

FILLED = 'filled'
PARTIAL = 'partial'
UNFILLED = 'unfilled'
#: 引擎未成交状态 → 统一记 ``unfilled``
UNFILLED_STATUSES = frozenset({'blocked', 'rejected', 'expired', 'overwritten',
                               'cancelled', 'canceled'})

#: ADV 分桶上界（货币单位，元）：左闭右开，最后一桶 ≥ 上界
ADV_BUCKET_EDGES: tuple[float, ...] = (5e7, 2e8, 1e9)
#: 市值分桶上界（元）
CAP_BUCKET_EDGES: tuple[float, ...] = (5e9, 2e10, 1e11)

REQUESTED_ALIASES = ('requested_shares', 'target_shares', 'order_shares')
FILLED_ALIASES = ('filled_shares', 'fill_shares', 'shares')
PRICE_ALIASES = ('price', 'exec_price', 'fill_price')
ARRIVAL_ALIASES = ('arrival_price', 'decision_price', 'ref_price')
VWAP_ALIASES = ('vwap', 'market_vwap')
ADV_ALIASES = ('adv',)
CAP_ALIASES = ('market_cap', 'float_market_cap', 'mkt_cap')
STATUS_ALIASES = ('fill_status', 'order_status', 'status')
SIGNAL_ALIASES = ('signal', 'side', 'direction')

#: 明细 CSV 列（顺序固定，可直接落盘）
DETAIL_COLUMNS = ('date', 'stock_code', 'signal', 'price', 'requested_shares',
                  'filled_shares', 'fill_status', 'notional', 'adv',
                  'participation_rate', 'arrival_price', 'slippage_bps_arrival',
                  'vwap', 'slippage_bps_vwap', 'market_cap', 'adv_bucket',
                  'cap_bucket')


def _pick(frame: pd.DataFrame, aliases: Sequence[str]) -> str | None:
    """按别名顺序取第一个命中的列名。"""
    for name in aliases:
        if name in frame.columns:
            return name
    return None


def _numeric(frame: pd.DataFrame, column: str | None) -> pd.Series | None:
    """列转 float（非数值 → NaN）；列缺失返回 ``None``。"""
    if column is None:
        return None
    return pd.to_numeric(frame[column], errors='coerce').astype(float)


def bucket_index(value: float | None, edges: Sequence[float]) -> int | None:
    """左闭右开分桶下标；``None`` / NaN 返回 ``None``。"""
    if value is None:
        return None
    number = float(value)
    if not math.isfinite(number):
        return None
    for index, edge in enumerate(edges):
        if number < float(edge):
            return index
    return len(edges)


def bucket_label(index: int | None, edges: Sequence[float]) -> str:
    """桶标签：``[下界, 上界)``，两端开区间用 ``—`` 表示。"""
    if index is None:
        return 'unknown'
    lower = '—' if index == 0 else _num(float(edges[index - 1]))
    upper = '—' if index == len(edges) else _num(float(edges[index]))
    return f'[{lower}, {upper})' if index < len(edges) else f'[{lower}, —)'


def _num(value: float) -> str:
    """金额/数值的紧凑写法（万 / 亿）。"""
    if not math.isfinite(value):
        return 'nan'
    for unit, scale in (('亿', 1e8), ('万', 1e4)):
        if abs(value) >= scale:
            return f'{value / scale:g}{unit}'
    return f'{value:g}'


def _status_of(row_status: Any, filled: float | None,
               requested: float | None) -> str | None:
    """成交状态：显式状态列优先，其次按成交量推导；都无法判定返回 ``None``。"""
    text = '' if row_status is None else str(row_status).strip().lower()
    if text in UNFILLED_STATUSES:
        return UNFILLED
    if text == PARTIAL:
        return PARTIAL
    if text == FILLED:
        return FILLED
    if filled is None:
        return None
    if filled <= 0:
        return UNFILLED
    if requested is not None and filled < requested:
        return PARTIAL
    return FILLED


def _sign(value: Any) -> float | None:
    """方向符号：买入 +1、卖出 −1；无法判定返回 ``None``。"""
    text = '' if value is None else str(value).strip().lower()
    if text in {'buy', 'b', 'long', '买入'}:
        return 1.0
    if text in {'sell', 's', 'short', '卖出'}:
        return -1.0
    return None


def _bps(price: float | None, reference: float | None,
         sign: float | None) -> float | None:
    """滑点（bp）：``sign × (price − reference) / reference × 1e4``。"""
    if price is None or reference is None or sign is None:
        return None
    if not math.isfinite(price) or not math.isfinite(reference) or reference <= 0:
        return None
    return sign * (price - reference) / reference * 1e4


def _stats(values: Sequence[float]) -> dict[str, Any]:
    """一列数值的集中统计；空序列返回 ``requires_data`` 与全 ``None``。"""
    clean = [float(value) for value in values if math.isfinite(float(value))]
    if not clean:
        return {'status': STATUS_REQUIRES_DATA, 'count': 0, 'mean': None,
                'median': None, 'p90': None, 'max': None, 'min': None}
    array = np.asarray(clean, dtype=float)
    return {
        'status': STATUS_OK,
        'count': int(array.size),
        'mean': float(array.mean()),
        'median': float(np.median(array)),
        'p90': float(np.percentile(array, 90)),
        'max': float(array.max()),
        'min': float(array.min()),
    }


def _to_frame(records: Any) -> pd.DataFrame:
    if isinstance(records, pd.DataFrame):
        return records.reset_index(drop=True).copy()
    if isinstance(records, (list, tuple)):
        return pd.DataFrame(list(records)) if records else pd.DataFrame()
    raise TypeError(
        f'交易记录必须是 DataFrame 或 list[dict]，实际 {type(records).__name__}')


def _cell(series: pd.Series | None, position: int) -> Any:
    """取第 ``position`` 个值：列缺失或非有限值一律返回 ``None``。"""
    if series is None:
        return None
    value = series.iloc[position]
    if isinstance(value, (float, np.floating)):
        return None if not math.isfinite(float(value)) else float(value)
    return value


def _detail_rows(frame: pd.DataFrame, columns: Mapping[str, str | None],
                 adv_edges: Sequence[float],
                 cap_edges: Sequence[float]) -> list[dict[str, Any]]:
    """逐笔明细（含派生列），NaN 统一写 ``None`` 以便后续判缺。"""
    price = _numeric(frame, columns['price'])
    filled = _numeric(frame, columns['filled'])
    requested = _numeric(frame, columns['requested'])
    adv = _numeric(frame, columns['adv'])
    arrival = _numeric(frame, columns['arrival'])
    vwap = _numeric(frame, columns['vwap'])
    cap = _numeric(frame, columns['cap'])
    rows: list[dict[str, Any]] = []
    for position in range(len(frame)):
        price_value = _cell(price, position)
        filled_value = _cell(filled, position)
        requested_value = _cell(requested, position)
        adv_value = _cell(adv, position)
        signal = (frame.iloc[position][columns['signal']]
                  if columns['signal'] else None)
        notional = (price_value * filled_value
                    if price_value is not None and filled_value is not None
                    else None)
        participation = (notional / adv_value
                         if notional is not None and adv_value not in (None, 0)
                         else None)
        sign = _sign(signal)
        # 没有成交就没有成交滑点：未成交行不参与滑点统计（也不填 0）
        traded = filled_value is not None and filled_value > 0
        adv_index = bucket_index(adv_value, adv_edges)
        cap_index = bucket_index(_cell(cap, position), cap_edges)
        rows.append({
            'date': frame.iloc[position].get('date'),
            'stock_code': (frame.iloc[position]['stock_code']
                           if 'stock_code' in frame.columns else None),
            'signal': signal,
            'price': price_value,
            'requested_shares': requested_value,
            'filled_shares': filled_value,
            'fill_status': _status_of(
                frame.iloc[position][columns['status']]
                if columns['status'] else None,
                filled_value, requested_value),
            'notional': notional,
            'adv': adv_value,
            'participation_rate': participation,
            'arrival_price': _cell(arrival, position),
            'slippage_bps_arrival': (
                _bps(price_value, _cell(arrival, position), sign)
                if traded else None),
            'vwap': _cell(vwap, position),
            'slippage_bps_vwap': (
                _bps(price_value, _cell(vwap, position), sign)
                if traded else None),
            'market_cap': _cell(cap, position),
            'adv_bucket': bucket_label(adv_index, adv_edges),
            'cap_bucket': bucket_label(cap_index, cap_edges),
        })
    return rows


def _bucket_table(rows: Sequence[dict[str, Any]], *, key: str,
                  edges: Sequence[float]) -> list[dict[str, Any]]:
    """按分桶列汇总：笔数、成交额、参与率中位数、滑点中位数、成交率。"""
    groups: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        groups.setdefault(str(row[key]), []).append(row)
    order = [bucket_label(index, edges) for index in range(len(edges) + 1)]
    table: list[dict[str, Any]] = []
    for label in order:
        items = groups.get(label)
        if not items:
            continue
        requested = [row['requested_shares'] for row in items
                     if row['requested_shares'] is not None]
        filled = [row['filled_shares'] for row in items
                  if row['filled_shares'] is not None]
        participation = _stats([row['participation_rate'] for row in items
                                if row['participation_rate'] is not None])
        slippage = _stats([row['slippage_bps_vwap'] for row in items
                           if row['slippage_bps_vwap'] is not None])
        fill_rate = (sum(filled) / sum(requested)
                     if requested and filled and sum(requested) > 0 else None)
        table.append({
            'bucket': label,
            'count': len(items),
            'notional': float(sum(row['notional'] for row in items
                                  if row['notional'] is not None)),
            'participation_median': participation['median'],
            'participation_p90': participation['p90'],
            'slippage_vwap_median_bps': slippage['median'],
            'fill_rate': fill_rate,
        })
    return table


def build_execution_quality(records: Any, *,
                            adv_edges: Sequence[float] = ADV_BUCKET_EDGES,
                            cap_edges: Sequence[float] = CAP_BUCKET_EDGES
                            ) -> dict[str, Any]:
    """交易记录 → 成交质量看板（指标 + 分桶 + 逐笔明细）。

    Args:
        records: 交易 / 订单记录（DataFrame 或 ``list[dict]``）；未成交订单
            允许 ``filled_shares`` 为 0，不会被剔除。
        adv_edges: ADV 分桶上界（元，左闭右开）。
        cap_edges: 市值分桶上界（元，左闭右开）。

    Returns:
        含 ``status`` / ``missing`` / ``summary`` / ``buckets`` / ``rows`` 的字典；
        缺列只在 ``missing`` 与对应块 ``reason`` 里说明，不产生任何补造数值。
    """
    frame = _to_frame(records)
    board: dict[str, Any] = {
        'schema': SCHEMA,
        'status': STATUS_EMPTY,
        'trade_count': int(len(frame)),
        'missing': [],
        'notes': [],
        'summary': {},
        'buckets': {'adv': [], 'market_cap': []},
        'adv_edges': list(adv_edges),
        'cap_edges': list(cap_edges),
        'rows': [],
    }
    if frame.empty:
        board['notes'].append('交易记录为空，成交质量无法计算')
        return board

    columns: dict[str, str | None] = {
        'price': _pick(frame, PRICE_ALIASES),
        'filled': _pick(frame, FILLED_ALIASES),
        'requested': _pick(frame, REQUESTED_ALIASES),
        'adv': _pick(frame, ADV_ALIASES),
        'arrival': _pick(frame, ARRIVAL_ALIASES),
        'vwap': _pick(frame, VWAP_ALIASES),
        'cap': _pick(frame, CAP_ALIASES),
        'status': _pick(frame, STATUS_ALIASES),
        'signal': _pick(frame, SIGNAL_ALIASES),
    }
    missing: list[str] = board['missing']
    for field, canonical in (('price', 'price'), ('filled', 'filled_shares'),
                             ('requested', 'requested_shares'),
                             ('adv', 'adv'), ('arrival', 'arrival_price'),
                             ('vwap', 'vwap'), ('cap', 'market_cap'),
                             ('signal', 'signal')):
        if columns[field] is None:
            missing.append(canonical)

    detail = _detail_rows(frame, columns, adv_edges, cap_edges)
    board['rows'] = detail

    requested_total = sum(row['requested_shares'] for row in detail
                          if row['requested_shares'] is not None)
    filled_total = sum(row['filled_shares'] for row in detail
                       if row['filled_shares'] is not None)
    counts = {FILLED: 0, PARTIAL: 0, UNFILLED: 0}
    for row in detail:
        if row['fill_status'] in counts:
            counts[row['fill_status']] += 1
    fill_status_known = any(row['fill_status'] is not None for row in detail)
    fill_rate = (filled_total / requested_total
                 if columns['requested'] is not None and requested_total > 0
                 else None)
    board['summary']['fill'] = {
        'status': STATUS_OK if fill_status_known else STATUS_REQUIRES_DATA,
        'requested_shares': requested_total if columns['requested'] else None,
        'filled_shares': filled_total if columns['filled'] else None,
        'fill_rate': fill_rate,
        'order_count': len(detail),
        'filled_count': counts[FILLED] if fill_status_known else None,
        'partial_count': counts[PARTIAL] if fill_status_known else None,
        'unfilled_count': counts[UNFILLED] if fill_status_known else None,
        'reason': '' if fill_status_known else
        '缺少 requested_shares / filled_shares / 状态列，成交率不计算',
    }

    participation = _stats([row['participation_rate'] for row in detail
                            if row['participation_rate'] is not None])
    board['summary']['participation'] = {
        **participation,
        'reason': '' if participation['status'] == STATUS_OK else
        ('缺少 adv 列（该票成交额均值），参与率不估算；'
         '请在交易 CSV 增加 adv 列后重跑'
         if columns['adv'] is None else '成交额或 ADV 不可用，参与率不计算'),
    }
    for key, field, column_key in (('slippage_arrival', 'slippage_bps_arrival',
                                    'arrival'),
                                   ('slippage_vwap', 'slippage_bps_vwap',
                                    'vwap')):
        stats = _stats([row[field] for row in detail if row[field] is not None])
        canonical = 'arrival_price' if column_key == 'arrival' else 'vwap'
        board['summary'][key] = {
            **stats,
            'reason': '' if stats['status'] == STATUS_OK else
            (f'缺少 {canonical} 列，该基准滑点不可算'
             if columns[column_key] is None
             else f'{canonical} 不可用，该基准滑点不计算'),
        }

    board['buckets']['adv'] = _bucket_table(detail, key='adv_bucket',
                                            edges=adv_edges)
    board['buckets']['market_cap'] = _bucket_table(detail, key='cap_bucket',
                                                   edges=cap_edges)
    if not board['buckets']['adv']:
        board['notes'].append('ADV 不可用，ADV 分桶为空（不补造桶）')
    if not board['buckets']['market_cap']:
        board['notes'].append('市值不可用，市值分桶为空（不补造桶）')

    blocks = [board['summary']['fill'], board['summary']['participation'],
              board['summary']['slippage_arrival'],
              board['summary']['slippage_vwap']]
    # 四块里任一块缺列即整体 requires_data：成交质量看板不能只看成交率下结论
    board['status'] = (STATUS_OK if all(block['status'] == STATUS_OK
                                        for block in blocks)
                       else STATUS_REQUIRES_DATA)
    return board


def _pct(value: Any) -> str:
    return '—' if value is None else f'{float(value) * 100:.2f}%'


def _bps_text(value: Any) -> str:
    return '—' if value is None else f'{float(value):.2f} bp'


def _stat_line(label: str, block: Mapping[str, Any], key: str,
               fmt: str = 'num') -> list[str]:
    value = block.get(key)
    text = {'num': '—' if value is None else f'{float(value):.4g}',
            'pct': _pct(value), 'bps': _bps_text(value)}[fmt]
    return [label, text]


def render_execution_quality_markdown(board: Mapping[str, Any], *,
                                      title: str = '成交质量看板') -> str:
    """看板 Markdown 摘要：四块指标 + 两张分桶表 + 口径说明。"""
    fill = board['summary'].get('fill', {})
    participation = board['summary'].get('participation', {})
    arrival = board['summary'].get('slippage_arrival', {})
    vwap = board['summary'].get('slippage_vwap', {})
    lines = [f'# {title}', '',
             f"- 状态：{board['status']}；成交笔数：{board['trade_count']}",
             f"- 缺列：{'、'.join(board['missing']) if board['missing'] else '无'}"]
    for note in board.get('notes', []):
        lines.append(f'- 注：{note}')
    lines.extend(['', '## 一、成交率（filled / requested）', ''])
    if fill.get('status') != STATUS_OK:
        lines.append(f"`requires_data`：{fill.get('reason', '缺少成交量列')}；"
                     '不填 0、不估算。')
    else:
        lines.extend(['| 指标 | 值 |', '|---|---|'])
        lines.append('| 成交率 | ' + _pct(fill.get('fill_rate')) + ' |')
        lines.append('| 委托股数合计 | '
                     + ('—' if fill.get('requested_shares') is None
                        else f"{fill['requested_shares']:.0f}") + ' |')
        lines.append('| 成交股数合计 | '
                     + ('—' if fill.get('filled_shares') is None
                        else f"{fill['filled_shares']:.0f}") + ' |')
        lines.append(f"| 全部成交 / 部分成交 / 未成交 | "
                     f"{fill.get('filled_count')} / {fill.get('partial_count')}"
                     f" / {fill.get('unfilled_count')} |")

    lines.extend(['', '## 二、参与率（成交额 / ADV）', ''])
    if participation.get('status') != STATUS_OK:
        lines.append(f"`requires_data`：{participation.get('reason', '缺少 ADV')}；"
                     '不估算。')
    else:
        lines.extend(['| 指标 | 值 |', '|---|---|'])
        for label, key, fmt in (('笔数', 'count', 'num'),
                                ('均值', 'mean', 'pct'),
                                ('中位数', 'median', 'pct'),
                                ('P90', 'p90', 'pct'),
                                ('最大', 'max', 'pct')):
            lines.append('| ' + ' | '.join(_stat_line(label, participation,
                                                      key, fmt)) + ' |')

    lines.extend(['', '## 三、滑点（相对到达价 / VWAP）', ''])
    for head, block, label in (('相对到达价', arrival, 'arrival_price'),
                               ('相对 VWAP', vwap, 'vwap')):
        lines.append(f'### {head}')
        lines.append('')
        if block.get('status') != STATUS_OK:
            lines.append(f"`requires_data`：{block.get('reason', f'缺少 {label}')}；"
                         '不填 0。')
            lines.append('')
            continue
        lines.extend(['| 指标 | 值 |', '|---|---|'])
        for stat_label, key in (('笔数', 'count'), ('均值', 'mean'),
                                ('中位数', 'median'), ('P90', 'p90'),
                                ('最大', 'max')):
            fmt = 'num' if key == 'count' else 'bps'
            lines.append('| ' + ' | '.join(
                _stat_line(stat_label, block, key, fmt)) + ' |')
        lines.append('')

    for head, key, note in (('四、ADV 分桶', 'adv', 'ADV'),
                            ('五、市值分桶', 'market_cap', '市值')):
        lines.extend([f'## {head}', ''])
        table = board['buckets'].get(key) or []
        if not table:
            lines.extend([f'`requires_data`：{note}列缺失或全为空，分桶为空；'
                          '不补造桶。', ''])
            continue
        lines.extend(['| 桶 | 笔数 | 成交额 | 参与率中位数 | P90 | '
                      '滑点中位数 | 成交率 |', '|---|---|---|---|---|---|---|'])
        for item in table:
            lines.append(
                f"| {item['bucket']} | {item['count']} | "
                f"{_num(item['notional'])} | "
                f"{_pct(item['participation_median'])} | "
                f"{_pct(item['participation_p90'])} | "
                f"{_bps_text(item['slippage_vwap_median_bps'])} | "
                f"{_pct(item['fill_rate'])} |")
        lines.append('')

    lines.extend([
        '## 六、口径说明', '',
        '- 成交率 = Σ成交股数 / Σ委托股数；缺 `requested_shares` 即 requires_data；',
        '- 参与率 = 成交价 × 成交股数 / ADV（ADV 为该票当日成交额均值）；',
        '- 滑点 = sign ×（成交价 − 基准价）/ 基准价 × 1e4，买入 +1、卖出 −1，'
        '正值一律为不利方向；',
        f'- 分桶左闭右开、最后一桶含上界：ADV {list(adv_edges_text(board))}，'
        f'市值见明细列；',
        '- 未成交 / 部分成交优先取状态列，缺状态列时按成交量推导；'
        '所有缺项只写 requires_data，不产生假值。',
    ])
    return '\n'.join(lines) + '\n'


def adv_edges_text(board: Mapping[str, Any]) -> Sequence[float]:
    """看板内 ADV 分桶上界（供口径说明回显）；未记录时返回默认值。"""
    edges = board.get('adv_edges')
    return tuple(edges) if edges else ADV_BUCKET_EDGES


def write_execution_detail_csv(path: Any, board: Mapping[str, Any]) -> Any:
    """逐笔明细 CSV（固定列序）；缺失值写空串，不写 0 或判据外数值。"""
    target = path
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open('w', encoding='utf-8', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=list(DETAIL_COLUMNS),
                                extrasaction='ignore')
        writer.writeheader()
        for row in board.get('rows') or []:
            writer.writerow({key: ('' if row.get(key) is None or
                                   (isinstance(row.get(key), float) and
                                    not math.isfinite(row[key]))
                                   else row.get(key))
                             for key in DETAIL_COLUMNS})
    return target
