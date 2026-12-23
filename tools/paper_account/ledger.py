#!/usr/bin/env python3
"""账本落盘（纸上交易切片 A）：positions.parquet + nav.csv + manifest 侧车。

- 落点 ``live/paper/{account_id}/``（本地运行产物，不入库；``live/`` 已忽略）。
- 幂等键 ``(account_id, trade_date, engine_version)``：同日重跑只覆盖同日行，
  历史行只增不改；不写 ``data/``、不回写 ``reports/advice/`` 与 ``live/`` 其它目录。
- manifest 侧车自证 ``rows`` / ``bytes`` / ``sha256`` / ``coverage`` /
  ``engine_version`` / ``input_digest``。
"""

from __future__ import annotations

import hashlib
import json
import os
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable, Mapping

import pandas as pd

from tools.paper_account.matching import INITIAL_CAPITAL, SpecError

POSITION_COLUMNS = ['account_id', 'trade_date', 'ts_code', 'shares',
                    'cost_basis', 'close', 'mv']
NAV_COLUMNS = ['trade_date', 'cash', 'mv', 'equity', 'ret_d', 'ret_cum',
               'n_pos', 'turnover']


def account_dir(root: str | Path, account_id: str) -> Path:
    return Path(root) / account_id


def load_positions(root: str | Path, account_id: str) -> list[dict[str, Any]]:
    """读最近交易日的持仓（无账本时返回空列表）。"""
    path = account_dir(root, account_id) / 'positions.parquet'
    if not path.is_file():
        return []
    frame = pd.read_parquet(path)
    if frame.empty:
        return []
    latest = str(frame['trade_date'].max())
    return frame[frame['trade_date'] == latest].to_dict('records')


def load_nav(root: str | Path, account_id: str) -> pd.DataFrame:
    path = account_dir(root, account_id) / 'nav.csv'
    if not path.is_file():
        return pd.DataFrame(columns=NAV_COLUMNS)
    return pd.read_csv(path, dtype={'trade_date': str})


def apply_fills(book: Iterable[Mapping[str, Any]], cash: float,
                fills: Iterable[Mapping[str, Any]],
                closes: Mapping[str, float], *, account_id: str,
                trade_date: str) -> dict[str, Any]:
    """把当日成交记入持仓与现金，并按收盘价估值。

    ``book`` 为 ``[{ts_code, shares, cost_basis}]``，``cost_basis`` 是含买入
    费用的总成本。卖出按剩余股数比例结转成本。现金不足、超卖、缺收盘价一律
    抛 :class:`SpecError`，不静默缩量或跳过。
    """
    positions = {str(p['ts_code']): {'shares': int(p['shares']),
                                     'cost_basis': float(p['cost_basis'])}
                 for p in book}
    traded = 0.0
    for fill in fills:
        if fill.get('status') != 'filled':
            continue
        code = str(fill['ts_code'])
        shares = int(fill['shares'])
        notional = float(fill['notional'])
        cost = float(fill['fee']) + float(fill['slip'])
        pos = positions.setdefault(code, {'shares': 0, 'cost_basis': 0.0})
        traded += notional
        if fill['side'] == 'buy':
            cash -= notional + cost
            pos['shares'] += shares
            pos['cost_basis'] += notional + cost
        else:
            if shares > pos['shares']:
                raise SpecError(f'{trade_date} {code} 卖出 {shares} 股超过持仓 '
                                f'{pos["shares"]} 股，拒绝记账')
            keep = pos['shares'] - shares
            ratio = keep / pos['shares'] if pos['shares'] else 0.0
            cash += notional - cost
            pos['shares'] = keep
            pos['cost_basis'] = pos['cost_basis'] * ratio
    if cash < -1e-6:
        raise SpecError(f'{trade_date} 现金为负（{cash:.2f}），目标权重合计超出现金约束')

    rows: list[dict[str, Any]] = []
    market_value = 0.0
    for code in sorted(positions):
        pos = positions[code]
        if pos['shares'] <= 0:
            continue
        close = closes.get(code)
        if close is None:
            raise SpecError(f'{trade_date} {code} 缺收盘价，无法估值')
        mv = float(close) * pos['shares']
        market_value += mv
        rows.append({'account_id': account_id, 'trade_date': trade_date,
                     'ts_code': code, 'shares': pos['shares'],
                     'cost_basis': round(pos['cost_basis'], 2),
                     'close': float(close), 'mv': round(mv, 2)})
    return {'positions': rows, 'cash': round(cash, 2),
            'mv': round(market_value, 2), 'traded': round(traded, 2)}


def write_ledger(root: str | Path, account_id: str, trade_date: str,
                 positions: list[Mapping[str, Any]], nav_row: Mapping[str, Any],
                 *, engine_version: str, input_digest: Mapping[str, Any],
                 expected_days: int | None = None) -> dict[str, Any]:
    """按日幂等写入 positions / nav，并重算 manifest 侧车。"""
    base = account_dir(root, account_id)
    base.mkdir(parents=True, exist_ok=True)
    pos_path = base / 'positions.parquet'
    nav_path = base / 'nav.csv'

    frame = pd.read_parquet(pos_path) if pos_path.is_file() else pd.DataFrame(
        columns=POSITION_COLUMNS)
    frame = frame[frame['trade_date'].astype(str) != trade_date]
    merged = pd.concat([frame, pd.DataFrame(positions, columns=POSITION_COLUMNS)],
                       ignore_index=True)
    merged = merged.sort_values(['trade_date', 'ts_code'], kind='stable')
    merged = merged.reindex(columns=POSITION_COLUMNS)
    _atomic_parquet(merged, pos_path)

    nav = load_nav(root, account_id)
    nav = nav[nav['trade_date'].astype(str) != trade_date]
    nav = pd.concat([nav, pd.DataFrame([nav_row], columns=NAV_COLUMNS)],
                    ignore_index=True)
    nav = nav.sort_values('trade_date', kind='stable')
    nav.to_csv(nav_path, index=False, encoding='utf-8', lineterminator='\n')

    days = sorted(set(merged['trade_date'].astype(str)) | set(nav['trade_date'].astype(str)))
    manifest = {
        'account_id': account_id,
        'engine_version': engine_version,
        'updated_at': datetime.now().isoformat(timespec='seconds'),
        'files': {
            'positions.parquet': _file_stat(pos_path, len(merged)),
            'nav.csv': _file_stat(nav_path, len(nav)),
        },
        'rows': len(merged) + len(nav),
        'bytes': pos_path.stat().st_size + nav_path.stat().st_size,
        'sha256': _sha256(pos_path),
        'coverage': {
            'start': days[0] if days else None,
            'end': days[-1] if days else None,
            'expected_days': len(days) if expected_days is None else int(expected_days),
            'actual_days': len(days),
        },
        'input_digest': dict(input_digest),
    }
    _write_json(base / 'manifest.json', manifest)
    return manifest


def _atomic_parquet(frame: pd.DataFrame, path: Path) -> None:
    tmp = path.with_name(path.name + '.tmp')
    frame.to_parquet(tmp, index=False)
    os.replace(tmp, path)


def _file_stat(path: Path, rows: int) -> dict[str, Any]:
    return {'rows': int(rows), 'bytes': path.stat().st_size,
            'sha256': _sha256(path)}


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open('rb') as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b''):
            digest.update(chunk)
    return digest.hexdigest()


def _write_json(path: Path, payload: Mapping[str, Any]) -> None:
    tmp = path.with_name(path.name + '.tmp')
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + '\n',
                   encoding='utf-8')
    os.replace(tmp, path)


def nav_row(trade_date: str, cash: float, mv: float, turnover_amount: float,
            prev_equity: float | None, n_pos: int,
            initial_capital: float = INITIAL_CAPITAL) -> dict[str, Any]:
    equity = cash + mv
    ret_d = (equity / prev_equity - 1.0) if prev_equity and prev_equity > 0 else 0.0
    return {'trade_date': trade_date, 'cash': round(cash, 2), 'mv': round(mv, 2),
            'equity': round(equity, 2), 'ret_d': round(ret_d, 6),
            'ret_cum': round(equity / initial_capital - 1.0, 6),
            'n_pos': int(n_pos),
            'turnover': round(turnover_amount / prev_equity, 6)
                        if prev_equity and prev_equity > 0 else 0.0}
