#!/usr/bin/env python3

"""生产侧滚动 IC 失效监控。

每日推荐收尾时，用**已加载的历史面板**复算冻结信号（``score``）对未来 h 日
收益的 RankIC，按 ``window_days`` 个交易日聚合成滚动窗口，交给
``factor_eval.ic_monitor`` 判定是否失效。

点时约束：只用 t 日及以前的特征 + 已实现的未来收益；最后 h+1 个交易日的标签
尚未实现（需要 ``open[t+1]`` 与 ``open[t+1+h]``），不参与统计，因此不会偷看未来。

标签口径（``label_basis=open_t1``）：``open[t+1+h] / open[t+1] - 1``，与
``src/quant/factor_lib/evaluate.py::forward_returns`` 同口径——t 日信号按次日
开盘成交，持有 h 日后开盘卖出。缺 ``open`` 列直接报错，不回退 close→close。

输出：
- ``reports/advice/ic_monitor/{YYYYMMDD}_{tier}.json``：当日快照（窗口序列+判定）
- ``reports/advice/ic_monitor/history.jsonl``：逐日追加，便于事后追溯

2026-12-19 前的历史快照与历史行按 close→close（``close_t0``）落库；``read_history``
读入时补标原口径、不重算覆盖，同日同档位的旧口径快照也不会被新快照静默覆盖。
"""

from __future__ import annotations

import json
from datetime import date, datetime
from pathlib import Path
from typing import Any

import polars as pl
from loguru import logger

from src.advice.factor_eval import MIN_PAIRS, _rank_ic, ic_monitor

DEFAULT_WINDOW_DAYS = 20
DEFAULT_CONSECUTIVE = 3
DEFAULT_THRESHOLD = 0.0
# ``MIN_PAIRS``（单窗口最少有效样本对）唯一真源在 ``src.advice.factor_eval``，
# 此处只重导出：监控与评估若各写一份，同一窗口一边判「样本不足」一边判「失效」。
#: 尾部不满窗口至少要有半个窗口的天数才参与判定，避免 1~2 天的残窗误报
DEFAULT_MIN_DAYS: int | None = None

#: 各档位的标签视界（交易日），与持有期而不是有效期对齐
TIER_HORIZON: dict[str, int] = {'short': 5, 'mid': 20, 'long': 60}

#: 标签口径版本：``open_t1`` = ``open[t+1+h]/open[t+1]-1``（次日开盘买、持有 h 日开盘卖）
LABEL_BASIS = 'open_t1'
#: 旧口径：2026-12-19 前按 ``close[t+h]/close[t]-1`` 落库，只用于标注历史记录
LEGACY_LABEL_BASIS = 'close_t0'


def _monitor_dir() -> Path:
    path = Path(__file__).resolve().parents[2] / 'reports' / 'advice' / 'ic_monitor'
    path.mkdir(parents=True, exist_ok=True)
    return path


def _existing_label_basis(path: Path) -> str | None:
    """已有快照的标签口径；文件不存在返回 ``None``。

    旧快照没有 ``label_basis`` 字段（2026-12-19 前按 close→close 落库），
    一律视为 ``close_t0``——宁可另存新文件，也不覆盖无法确认口径的历史。
    """
    if not path.exists():
        return None
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, json.JSONDecodeError):
        logger.warning(f'[IC监控] 已有快照无法解析，按旧口径处理：{path}')
        return LEGACY_LABEL_BASIS
    if not isinstance(payload, dict):
        return LEGACY_LABEL_BASIS
    return str(payload.get('label_basis') or LEGACY_LABEL_BASIS)


def _forward_label(horizon: int) -> pl.Expr:
    """``open[t+1+h] / open[t+1] - 1``：t 日信号次日开盘买入、持有 h 日后开盘卖出。"""
    entry = pl.col('open').shift(-1).over('ts_code')
    exit_ = pl.col('open').shift(-(horizon + 1)).over('ts_code')
    return exit_ / entry - 1.0


def rolling_ic_series(scored: pl.DataFrame, horizon: int,
                      window_days: int = DEFAULT_WINDOW_DAYS,
                      min_pairs: int = MIN_PAIRS,
                      min_days: int | None = DEFAULT_MIN_DAYS,
                      ) -> tuple[list[dict[str, Any]], list[float]]:
    """冻结分数 vs 已实现未来收益 → 滚动窗口 IC 均值序列。

    ``min_days`` 控制尾部残窗是否参与判定（默认 ``window_days // 2``）：
    最后一个窗口常因标签缺失只剩几天，若直接进判定会被单日噪声触发误报。
    残窗仍保留在明细里（便于追溯），但不计入返回的均值序列。

    Returns:
        (窗口明细, 参与判定的窗口 IC 均值列表)；明细含起止日期、天数、
        均值与最小/最大日 IC。

    Raises:
        ValueError: ``scored`` 缺 ``open`` 列。标签口径是
            ``open[t+1+h]/open[t+1]-1``，缺列时不得回退 close→close
            （两口径的 IC 不可比，静默回退会把旧口径混进新序列）。
    """
    if scored.is_empty() or 'score' not in scored.columns:
        return [], []
    if 'open' not in scored.columns:
        raise ValueError(
            'IC 监控标签需要 open 列（open[t+1+h]/open[t+1]-1），不回退 close')
    label = '__fwd_monitor'
    frame = scored.select(['date', 'ts_code', 'score', 'open']).sort(['ts_code', 'date'])
    frame = frame.with_columns(_forward_label(horizon).alias(label))
    ic = _rank_ic(frame, 'score', label)
    if ic.is_empty():
        return [], []
    # group_by 的输出顺序不保证；滚动窗口必须按交易日切块
    # 截面退化（corr 为 null/NaN）的日子不参与窗口，避免污染均值
    ic = ic.filter(pl.col('ic').is_not_null() & pl.col('ic').is_finite()) \
        .sort('date')

    windowed = ic.with_row_index('_i').with_columns(
        (pl.col('_i') // window_days).alias('_window'))
    grouped = windowed.group_by('_window').agg([
        pl.col('date').min().alias('start'),
        pl.col('date').max().alias('end'),
        pl.len().alias('days'),
        pl.col('ic').mean().alias('ic_mean'),
        pl.col('ic').min().alias('ic_min'),
        pl.col('ic').max().alias('ic_max'),
    ]).sort('_window')

    rows: list[dict[str, Any]] = [
        {
            'start': str(item['start']),
            'end': str(item['end']),
            'days': int(item['days']),
            'ic_mean': float(item['ic_mean']),
            'ic_min': float(item['ic_min']),
            'ic_max': float(item['ic_max']),
        }
        for item in grouped.to_dicts()
    ]
    floor = max(1, window_days // 2) if min_days is None else max(1, min_days)
    values: list[float] = [float(row['ic_mean']) for row in rows
                           if row['days'] >= floor]
    return rows, values


def run_ic_monitor(scored: pl.DataFrame, tier: str, *, trade_date: date,
                   horizon: int | None = None,
                   window_days: int = DEFAULT_WINDOW_DAYS,
                   threshold: float = DEFAULT_THRESHOLD,
                   consecutive: int = DEFAULT_CONSECUTIVE,
                   min_days: int | None = DEFAULT_MIN_DAYS,
                   out_dir: Path | None = None,
                   persist: bool = True) -> dict[str, Any]:
    """计算并落盘某一档位的 IC 监控快照，返回判定结果。

    告警条件（与评估脚本一致）：
    - 最近 ``consecutive`` 个窗口的 IC 均值全部 < 0；或
    - 最近 ``consecutive`` 个窗口的均值 < ``threshold``（默认 0，即前者覆盖）。

    ``min_days`` 默认取半个窗口：尾部因标签缺失只剩 1~2 天的残窗不参与判定。
    """
    label = horizon or TIER_HORIZON.get(tier, 20)
    floor = max(1, window_days // 2) if min_days is None else max(1, min_days)
    windows, values = rolling_ic_series(scored, label, window_days,
                                       min_days=floor)
    status = ic_monitor(pl.Series('ic', values) if values else pl.Series('ic', [],
                                                                       dtype=pl.Float64),
                        threshold=threshold, consecutive=consecutive)
    snapshot = {
        'trade_date': str(trade_date),
        'tier': tier,
        'horizon_days': label,
        'label_basis': LABEL_BASIS,
        'window_days': window_days,
        'min_window_days': floor,
        'threshold': threshold,
        'consecutive': consecutive,
        'n_windows': len(windows),
        'n_usable_windows': len(values),
        'latest_window_ic': values[-1] if values else None,
        'recent_ic': values[-consecutive:],
        'windows': windows,
        'status': status,
        'generated_at': datetime.now().isoformat(timespec='seconds'),
    }
    message = (f'[IC监控] tier={tier} horizon={label} '
               f'窗口={window_days}日 近{consecutive}窗均值='
               f'{snapshot["recent_ic"]} 判定={status["reason"]}')
    if status['failed']:
        logger.warning(message)
    else:
        logger.info(message)

    if persist:
        directory = out_dir or _monitor_dir()
        directory.mkdir(parents=True, exist_ok=True)
        path = directory / f'{trade_date:%Y%m%d}_{tier}.json'
        existing = _existing_label_basis(path)
        if existing is not None and existing != LABEL_BASIS:
            # 同日同档位的旧口径快照不能被新口径静默覆盖：新快照另存，
            # 旧文件原样保留，两代结果都能按 label_basis 区分
            path = directory / f'{trade_date:%Y%m%d}_{tier}.{LABEL_BASIS}.json'
            logger.warning(f'[IC监控] {trade_date:%Y%m%d}_{tier}.json 为 '
                           f'{existing} 口径，新快照另存为 {path.name}，旧记录保留')
        path.write_text(json.dumps(snapshot, ensure_ascii=False, indent=2),
                        encoding='utf-8')
        with (directory / 'history.jsonl').open('a', encoding='utf-8') as handle:
            handle.write(json.dumps({
                'trade_date': snapshot['trade_date'], 'tier': tier,
                'horizon_days': label, 'label_basis': LABEL_BASIS,
                'n_windows': len(windows),
                'n_usable_windows': len(values),
                'recent_ic': snapshot['recent_ic'],
                'failed': status['failed'], 'reason': status['reason'],
                'generated_at': snapshot['generated_at'],
            }, ensure_ascii=False) + '\n')
        snapshot['path'] = str(path)
    return snapshot


def read_history(path: Path | None = None) -> list[dict[str, Any]]:
    """读取 ``history.jsonl``（只读，不回写、不重算）。

    旧记录（2026-12-19 前）没有 ``label_basis`` 字段，按原口径 ``close_t0``
    补标并置 ``label_basis_inferred=True``：新旧口径的 IC 不可直接比较，
    混用前必须先看这个字段。禁止用新口径重算后覆盖原记录。
    """
    target = path or (_monitor_dir() / 'history.jsonl')
    if not target.exists():
        return []
    records: list[dict[str, Any]] = []
    for line in target.read_text(encoding='utf-8').splitlines():
        text = line.strip()
        if not text:
            continue
        try:
            record = json.loads(text)
        except json.JSONDecodeError:
            logger.warning(f'[IC监控] 历史行无法解析，已跳过：{text[:80]}')
            continue
        if not isinstance(record, dict):
            continue
        if 'label_basis' not in record:
            record['label_basis'] = LEGACY_LABEL_BASIS
            record['label_basis_inferred'] = True
        records.append(record)
    return records


def ic_gate_decision(snapshot: dict[str, Any]) -> tuple[bool, str]:
    """把 IC 监控判定转成出单门禁。

    ``failed=true`` 时返回 ``(True, 原因)``：调用方必须跳过本期新建仓
    （不产出 BUY），只保留已持仓的持有/卖出管理。这是最保守且可解释的
    处置——已有持仓仍需按风控退出，但不再用失效档位去开新仓。

    其余情况（含"样本不足"）返回 ``(False, '')``，不拦截出单。
    """
    status = snapshot.get('status') or {}
    if not status.get('failed'):
        return False, ''
    recent = snapshot.get('recent_ic') or []
    tail = '、'.join(f'{value:+.3f}' for value in recent) if recent else '无'
    return True, (
        f"IC门禁触发：{snapshot.get('tier', '?')}·"
        f"{snapshot.get('horizon_days', '?')}日 RankIC 近窗均值 {tail} 全部失效"
        f"（{status.get('reason', '')}），本期不出新建仓建议，"
        f"仅保留持仓的持有/卖出管理")


def monitor_note(snapshot: dict[str, Any]) -> str:
    """把监控结果压成一条可写进推荐清单的备注。"""
    status = snapshot['status']
    recent = snapshot.get('recent_ic') or []
    tail = '、'.join(f'{value:+.3f}' for value in recent) if recent else '无'
    flag = '告警' if status['failed'] else '正常'
    return (f"IC监控({snapshot['tier']}·{snapshot['horizon_days']}日·"
            f"{snapshot['window_days']}日窗)：{flag}，近窗均值 {tail}；"
            f"{status['reason']}")


__all__ = [
    'DEFAULT_CONSECUTIVE',
    'DEFAULT_THRESHOLD',
    'DEFAULT_WINDOW_DAYS',
    'LABEL_BASIS',
    'LEGACY_LABEL_BASIS',
    'TIER_HORIZON',
    'ic_gate_decision',
    'monitor_note',
    'read_history',
    'rolling_ic_series',
    'run_ic_monitor',
]
