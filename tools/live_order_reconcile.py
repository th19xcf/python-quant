#!/usr/bin/env python3
"""L8 订单文件与三方对账骨架（施工图 P2）。

不改动 ``tools/oos_forward_monthly.py``（LEGACY 冻结）与 README 规定的
前向记录七列：本工具**只读** ``work/oos_forward/records.csv``，从中派生
订单文件与对账表，落到独立目录 ``live/``。

三方对账：模型理论值（records 的目标权重）/ 实际成交（外部导入 csv）/
R4 回测值（``--mode engine`` 由引擎直出，或外部导入）。``--mode engine``
按记录里的同一批权重跑一次 R4 回测（T+1 开盘、全约束、费用/滑点/冲击），
产出 ``live/r4/{tag}.csv``（date,ts_code,shares）与订单明细
``live/orders/engine_{tag}.csv``，直接喂给 ``--mode settle --r4``。

用法::

    python tools/live_order_reconcile.py --mode signal --date 2026-12-10 --capital 1000000
    python tools/live_order_reconcile.py --mode engine --sleeve etf_base --end 2026-12-17
    python tools/live_order_reconcile.py --mode closure --result <回测结果.json>
    python tools/live_order_reconcile.py --mode settle --date 2026-12-10 --actual <csv> --r4 <csv>
    python tools/live_order_reconcile.py --mode selfcheck
    python tools/live_order_reconcile.py --status --date 2026-12-10

``--mode engine`` 在跑完 R4 后直接做目标 / 成交 / 持仓三方对账（适配层
``src.backtest.reporting.order_adapter``），不再需要人工把 R4 股数整理成
CSV 再喂回 ``--mode settle``；``--mode closure`` 消费已有的回测结果 JSON，
同样直出订单与对账表。``--mode settle`` 仅保留给「外部实际成交」这一侧。
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Callable

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:  # 允许 `python tools/live_order_reconcile.py` 直接跑
    sys.path.insert(0, str(ROOT))
RECORD = ROOT / 'work' / 'oos_forward' / 'records.csv'
LIVE = ROOT / 'live'
ORDERS = LIVE / 'orders'
RECON = LIVE / 'reconciliation'
R4 = LIVE / 'r4'

ORDER_COLS = ['date', 'ts_code', 'sleeve', 'target_weight',
              'model_price', 'target_shares']
RECON_COLS = ['date', 'ts_code', 'sleeve', 'model_shares', 'actual_shares',
              'r4_shares', 'share_diff', 'match']


def load_signals(path: Path = RECORD, *, on_date: str | None = None) -> list[dict[str, Any]]:
    """只读前向记录，返回信号行（不修改源 csv）。"""
    import csv

    if not path.is_file():
        return []
    with path.open(encoding='utf-8', newline='') as f:
        rows = [dict(r) for r in csv.DictReader(f)]
    if on_date:
        rows = [r for r in rows if r.get('date') == on_date]
    # 只取目标权重非空的行（settle 回填后实际收益列有值，不影响）
    return [r for r in rows if r.get('weight') not in (None, '')]


def derive_orders(signals: list[dict[str, Any]], *, capital: float,
                  price_of: Callable[[str, str], float | None],
                  lot_size: int = 100) -> list[dict[str, Any]]:
    """从信号派生订单：目标股数按 lot 向下取整，零头留现金。

    非零权重而价格缺失（``None`` / ``<=0``）时直接抛错：缺价若是静默按 0 股
    处理，会生成伪订单并污染月度三方对账。零权重行表示目标空仓，缺价仍给
    0 股。
    """
    out: list[dict[str, Any]] = []
    for r in signals:
        code = r['ts_code']
        day = r['date']
        px = price_of(code, day)
        weight = float(r['weight'])
        if weight != 0 and (px is None or px <= 0):
            raise ValueError(
                f'{day} {code} 缺成交价（price={px!r}），拒绝生成 0 股伪订单')
        price = float(px) if px else 0.0
        shares = int((capital * weight / price) // lot_size) * lot_size if price > 0 else 0
        out.append({
            'date': day, 'ts_code': code, 'sleeve': r.get('sleeve', ''),
            'target_weight': f'{weight:.6f}', 'model_price': f'{price:.4f}',
            'target_shares': shares,
        })
    return out


def reconcile(orders: list[dict[str, Any]],
              actual: dict[tuple[str, str], int],
              r4: dict[tuple[str, str], int]) -> dict[str, Any]:
    """三方对账：模型 / 实际 / R4，逐笔比对股数，汇总撮合率与差异。"""
    rows: list[dict[str, Any]] = []
    matched = 0
    for o in orders:
        key = (o['date'], o['ts_code'])
        model = int(o['target_shares'])
        act = actual.get(key)
        back = r4.get(key)
        ok = act is not None and back is not None and act == model and back == model
        matched += 1 if ok else 0
        rows.append({
            'date': o['date'], 'ts_code': o['ts_code'], 'sleeve': o['sleeve'],
            'model_shares': model,
            'actual_shares': '' if act is None else act,
            'r4_shares': '' if back is None else back,
            'share_diff': '' if act is None else act - model,
            'match': ok,
        })
    n = len(rows)
    return {
        'rows': rows,
        'order_count': n,
        'matched': matched,
        'match_rate': (matched / n) if n else float('nan'),
        'pass': bool(n) and matched == n,  # 份额对账差异必须为 0
    }


def _write_csv(path: Path, rows: list[dict[str, Any]], cols: list[str]) -> None:
    import csv

    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('w', encoding='utf-8', newline='') as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        for r in rows:
            w.writerow({c: r.get(c, '') for c in cols})


def _read_shares(path: Path) -> dict[tuple[str, str], int]:
    import csv

    out: dict[tuple[str, str], int] = {}
    if not path.is_file():
        return out
    with path.open(encoding='utf-8', newline='') as f:
        for r in csv.DictReader(f):
            out[(r['date'], r['ts_code'])] = int(r['shares'])
    return out


def _fund_price(code: str, day: str) -> float | None:
    """生产价格来源：fund 前复权收盘（只读）。缺文件 / 缺当日行返回 ``None``。"""
    import pandas as pd

    mkt = 'sh' if code.endswith('.SH') else 'sz'
    p = ROOT / 'data' / 'local_store' / 'quotes' / 'fund' / mkt / f'{code}.parquet'
    if not p.is_file():
        return None
    df = pd.read_parquet(p)
    dcol = next((c for c in df.columns if 'date' in c.lower()), None)
    if dcol is None:
        return None
    sub = df[df[dcol].astype(str).str.startswith(day)]
    if sub.empty:
        return None
    if 'open' in sub.columns:
        return float(sub['open'].iloc[0])
    return None


def selfcheck() -> list[dict[str, Any]]:
    """离线自检：派生 + 三方对账的通过/失败分支。"""
    signals = [
        {'date': '2026-12-10', 'ts_code': '510300.SH', 'weight': '0.333333', 'sleeve': 'etf_base'},
        {'date': '2026-12-10', 'ts_code': '510880.SH', 'weight': '0.000000', 'sleeve': 'dividend'},
    ]
    px = {('510300.SH', '2026-12-10'): 4.0, ('510880.SH', '2026-12-10'): 3.0}
    orders = derive_orders(signals, capital=100_000,
                           price_of=lambda c, d: px.get((c, d), 0.0))
    model = {(o['date'], o['ts_code']): o['target_shares'] for o in orders}
    ok = reconcile(orders, model, model)
    bad = reconcile(orders, {(k): v + 100 for k, v in model.items()}, model)
    try:
        derive_orders(signals, capital=100_000, price_of=lambda c, d: 0.0)
        missing_price_rejected = False
    except ValueError:
        missing_price_rejected = True
    from src.backtest.reporting.order_adapter import reconcile_result

    empty = reconcile_result({})
    return [
        {'case': '订单派生按 lot 取整', 'pass': orders[0]['target_shares'] == 8300
         and orders[1]['target_shares'] == 0},
        {'case': '三方完全一致 → 通过', 'pass': ok['pass'] and ok['match_rate'] == 1.0},
        {'case': '实际与模型差 100 股 → 拒绝', 'pass': bad['pass'] is False},
        {'case': '缺价拒绝生成 0 股伪订单', 'pass': missing_price_rejected},
        {'case': '空订单判 empty 而非通过',
         'pass': empty['status'] == 'empty' and empty['pass'] is False},
    ]


def schedules_from_signals(
    by_day: dict[Any, dict[str, float]],
    prev_day: dict[Any, Any],
) -> dict[str, dict[Any, tuple[str, float]]]:
    """把「决策日 → 各标的权重」的模型信号转成引擎调度表。

    与 ``pipeline.build_schedules`` 同语义（前一交易日下减仓腿、决策日下
    买入腿、被剔除标的减到 0），区别是按行给权重、不假设等权。首个决策日
    之前没有仓位（回测从空仓起跑），缺 ``prev_day`` 时只下买入腿。
    """
    schedules: dict[str, dict[Any, tuple[str, float]]] = {}
    held: set[str] = set()
    for day in sorted(by_day):
        weights = by_day[day]
        sell_day = prev_day.get(day)
        if sell_day is not None:
            for code in sorted(held | set(weights)):
                target = float(weights.get(code, 0.0))
                schedules.setdefault(code, {})[sell_day] = ('sell', target)
        for code in sorted(weights):
            schedules.setdefault(code, {})[day] = ('buy', float(weights[code]))
        held = set(weights)
    return schedules


def engine_export(signals: list[dict[str, Any]], *, capital: float, end: str,
                  sleeve: str | None = None,
                  impact_coef: float | None = None,
                  data: dict[str, Any] | None = None) -> dict[str, Any]:
    """按模型信号权重跑一次 R4 回测，直出订单明细与 R4 目标持仓股数。

    引擎仍是 ``pipeline.run_engine``（不另写一套）；R4 档成本开关取
    ``execution_ladder.real_cost_for('R4', BASE_COST)``（费率 + 滑点 +
    整手 + 涨跌停/停牌拦截，T+1 开盘成交）。冲击系数不设默认值：实盘口径
    已含在滑点内（``BASE_COST.impact_coef=0``，见 MC-2026-12-14），需要
    复现阶梯容量档时由调用方显式传 ``impact_coef``。模型权重与资金口径
    不做任何改写；``data`` 可注入合成面板做离线测试。

    行业映射与其它回测路径同源同口径：按信号起点取 ``industry_pit_sw``
    的 PIT 区间（``compute.load_industry_map``，不新写读表逻辑），不把
    后续行业归属回填历史；场内基金无申万行业时由 pipeline 守卫记账放行。
    """
    from datetime import date as day_type

    from src.backtest.runner import compute, pipeline
    from src.backtest.runner.order_export import export_orders, target_shares_rows
    from tools.execution_ladder import BASE_COST, real_cost_for

    rows = [r for r in signals if str(r.get('weight') or '') != '']
    if sleeve:
        rows = [r for r in rows if r.get('sleeve') == sleeve]
    if not rows:
        raise ValueError('无可用信号行（weight 为空或 sleeve 不匹配）')
    by_day: dict[Any, dict[str, float]] = {}
    for row in rows:
        day = day_type.fromisoformat(str(row['date'])[:10])
        by_day.setdefault(day, {})[str(row['ts_code'])] = float(row['weight'])
    dates = sorted(by_day)
    start, end_day = dates[0], day_type.fromisoformat(end[:10])
    if end_day <= start:
        raise ValueError(f'--end({end}) 必须晚于首个信号日({start})')
    for day, weights in by_day.items():
        total = sum(weights.values())
        if total > 1.0:
            raise ValueError(f'{day} 目标权重合计 {total:.6f} > 1，拒绝静默缩量')
    codes = sorted({code for weights in by_day.values() for code in weights})
    if data is None:
        from src.quant.strategy_lab.switch_timing import load_legs
        data = load_legs(codes, start, end_day)
    calendar, _, prev_day = compute.build_calendar(data)
    missing = [d.isoformat() for d in dates if d not in set(calendar)]
    if missing:
        raise ValueError(f'信号日不在行情日历内：{missing[:5]}')
    fill_day_of = {calendar[i]: calendar[i + 1]
                   for i in range(len(calendar) - 1)}
    no_fill = [d.isoformat() for d in dates if d not in fill_day_of]
    if no_fill:
        raise ValueError(f'信号日之后没有成交日（延长 --end）：{no_fill[:5]}')
    cost = real_cost_for('R4', BASE_COST)
    if impact_coef is not None:
        cost['impact_coef'] = float(impact_coef)
    spec = {'_resolved': {
        'portfolio': {
            'initial_capital': capital, 'lot_size': 100,
            'pooled_cash': True, 'cash_buffer': 0.01,
            'cash_annual_rate': 0.015,
        },
        'cost': cost,
        'period': {'start': start.isoformat(), 'end': end_day.isoformat()},
        'dividend_tax': {'enabled': False},
    }}
    result, used, secs = pipeline.run_engine(
        data, schedules_from_signals(by_day, prev_day), spec, None,
        compute.load_industry_map(list(data), start), None,
        constraints='full')
    from src.backtest.reporting.order_adapter import reconcile_result

    return {
        'orders': export_orders(result),
        'r4_rows': target_shares_rows(result, dates=dates, codes=codes,
                                      fill_day_of=fill_day_of),
        # 回测结果直出三方对账（目标 / 成交 / 持仓），不落手工 CSV 再读回
        'reconciliation': reconcile_result(result),
        'dates': [d.isoformat() for d in dates],
        'codes': codes,
        'used_codes': used,
        'engine_seconds': round(secs, 2),
        'sleeve': sleeve or 'all',
    }


def closure_from_result(path: Path) -> dict[str, Any]:
    """消费已有回测结果 JSON：直出订单明细与三方对账（不读手工 CSV）。

    只读结果文件里的 ``trades`` / ``position_snapshots`` 与各类未成交订单，
    由报告层适配层（``src.backtest.reporting.order_adapter``）完成对账，
    本工具不重算撮合与成本。
    """
    from src.backtest.reporting.order_adapter import reconcile_result
    from src.backtest.runner.order_export import export_orders

    payload = json.loads(path.read_text(encoding='utf-8'))
    if not isinstance(payload, dict):
        raise TypeError(f'{path} 顶层必须是 JSON 对象')
    orders = export_orders(payload)
    return {'orders': orders,
            'reconciliation': reconcile_result(payload, orders=orders)}


def _rel(path: Path) -> str:
    """按仓库根展示路径；测试注入临时目录时退回绝对路径。"""
    try:
        return path.relative_to(ROOT).as_posix()
    except ValueError:
        return path.as_posix()


def _run_closure(path: Path) -> int:
    """``--mode closure``：结果 JSON → 订单 + 三方对账两表。"""
    from src.backtest.reporting.order_adapter import RECON_COLUMNS
    from src.backtest.runner.order_export import ORDER_COLUMNS

    try:
        payload = closure_from_result(path)
    except (OSError, TypeError, ValueError) as exc:
        print(f'[error] {exc}')
        return 1
    rec = payload['reconciliation']
    order_path = ORDERS / f'closure_{path.stem}.csv'
    recon_path = RECON / f'closure_{path.stem}.csv'
    _write_csv(order_path, payload['orders'], list(ORDER_COLUMNS))
    _write_csv(recon_path, rec['rows'], list(RECON_COLUMNS))
    print(f"[closure] 订单 {len(payload['orders'])} 笔 / 对账 {rec['order_count']} 行"
          f" 一致 {rec['matched']}（{rec['status']}）→ {_rel(recon_path)}")
    return 0 if rec['pass'] else 1


def _run_engine(args: argparse.Namespace) -> int:
    """``--mode engine``：跑 R4 后直出订单、R4 股数与三方对账。"""
    from src.backtest.reporting.order_adapter import RECON_COLUMNS
    from src.backtest.runner.order_export import ORDER_COLUMNS, R4_COLUMNS

    try:
        payload = engine_export(load_signals(), capital=args.capital,
                                end=args.end, sleeve=args.sleeve,
                                impact_coef=args.impact_coef)
    except ValueError as exc:
        print(f'[error] {exc}')
        return 1
    tag = f'{args.sleeve or "all"}_{args.end}'
    detail_path = ORDERS / f'engine_{tag}.csv'
    r4_path = R4 / f'{tag}.csv'
    recon_path = RECON / f'engine_{tag}.csv'
    rec = payload['reconciliation']
    _write_csv(detail_path, payload['orders'], list(ORDER_COLUMNS))
    _write_csv(r4_path, payload['r4_rows'], list(R4_COLUMNS))
    _write_csv(recon_path, rec['rows'], list(RECON_COLUMNS))
    filled = sum(1 for row in payload['orders'] if row['status'] == 'filled')
    print(f"[engine] {payload['sleeve']} 决策日 {len(payload['dates'])} 个"
          f"（{payload['dates'][0]}~{payload['dates'][-1]}）："
          f"成交 {filled} 笔 / 订单 {len(payload['orders'])} 笔 / "
          f"R4 目标股数 {len(payload['r4_rows'])} 行 → {_rel(r4_path)}")
    print(f"[reconcile] 目标/成交/持仓 三方 {rec['matched']}/{rec['order_count']}"
          f" 一致（{rec['status']}）→ {_rel(recon_path)}")
    return 0 if rec['pass'] else 1


#: ``--status`` 退出码：0 = 一致 / 空订单；1 = 其它不符（含未结算 awaiting_settlement）；
#: 2 = 持仓不符；3 = 缺价
STATUS_EXIT_OK = 0
STATUS_EXIT_MISMATCH = 1
STATUS_EXIT_POSITION_MISMATCH = 2
STATUS_EXIT_REQUIRES_DATA = 3


def _recon_rows(on_date: str | None) -> list[dict[str, Any]]:
    """只读已落盘的对账表（settle 8 列 / 适配层 9 列），按日期过滤。"""
    import csv

    rows: list[dict[str, Any]] = []
    if not RECON.is_dir():
        return rows
    for path in sorted(RECON.glob('*.csv')):
        with path.open(encoding='utf-8', newline='') as f:
            for row in csv.DictReader(f):
                if on_date and row.get('date') != on_date:
                    continue
                rows.append(row)
    return rows


def _verdict(rows: list[dict[str, Any]]) -> tuple[str, int]:
    """对账表行 → (状态, 退出码)：持仓不符与缺价分开报，不合成一个「不符」。"""
    bad = [row for row in rows
           if str(row.get('match')).strip().lower() not in ('true', '1', 'yes')]
    if not bad:
        return 'match', STATUS_EXIT_OK
    reasons = {str(row.get('reason') or '').strip() for row in bad}
    if 'position_mismatch' in reasons:
        return 'position_mismatch', STATUS_EXIT_POSITION_MISMATCH
    if 'missing_price' in reasons:
        return 'requires_data', STATUS_EXIT_REQUIRES_DATA
    return 'mismatch', STATUS_EXIT_MISMATCH


def _status(args: argparse.Namespace) -> int:
    """``--status``：报告对账就绪状态，并按对账结果给退出码。

    优先读已落盘的对账表（``live/reconciliation/*.csv``）：全行一致返回 0，
    持仓不符（``position_mismatch``）返回 2，缺价（``missing_price``）返回 3，
    其它不符返回 1。没有对账表时按信号派生订单探缺价（缺价返回 3），派生通过
    但未结算（``awaiting_settlement``）返回 1：未完成即计入非 0，不再以 0 冒充
    「已对账」。空订单（无信号行且无对账行）返回 0。
    """
    signals = load_signals(RECORD, on_date=args.date) if args.date else load_signals(RECORD)
    import csv as _csv
    filled = 0
    if RECORD.is_file():
        with RECORD.open(encoding='utf-8', newline='') as f:
            filled = sum(1 for r in _csv.DictReader(f) if r.get('actual_return'))
    order_file = (ORDERS / f'{args.date}.csv') if args.date else None
    recon_rows = _recon_rows(args.date)
    requires_data_reason = ''
    if recon_rows:
        reconcile_state, exit_code = _verdict(recon_rows)
    elif not signals:
        reconcile_state, exit_code = 'empty', STATUS_EXIT_OK
    else:
        try:
            derive_orders(signals, capital=args.capital, price_of=_fund_price)
        except ValueError as exc:
            reconcile_state, exit_code = 'requires_data', STATUS_EXIT_REQUIRES_DATA
            requires_data_reason = str(exc)
        else:
            # 未结算属「本轮未完成」，按未完成计入 1（其它不符）；0 只留给
            # 「一致 / 空订单」两种已闭环情形，避免日更与门禁把未结算读成通过。
            reconcile_state, exit_code = 'awaiting_settlement', STATUS_EXIT_MISMATCH
    report = {
        'schema': 'l8-reconcile-status-v1',
        'state': 'awaiting_settlement' if filled == 0 else 'ready',
        'reconcile_state': reconcile_state,
        'reconciled_rows': len(recon_rows),
        'exit_code': exit_code,
        'date': args.date,
        'signals': len(signals),
        'filled_actual_rows': filled,
        'order_file': str(order_file) if order_file and order_file.is_file() else None,
        'backfill_policy': 'README: 次月末回填 actual_return/benchmark_return/diff；'
                           '只允许回填收益列，不得改 date/ts_code/weight/sleeve。',
        'settle_requires': ['--actual <实际成交csv: date,ts_code,shares>',
                            '--r4 <R4回测csv: date,ts_code,shares>'],
        'note': '未回填真实收益/实际成交前，不做三方对账、不编造份额与收益数字；'
                '退出码 2=持仓不符，3=缺价，1=其它不符（含未结算），0=一致或空订单。',
    }
    if requires_data_reason:
        report['requires_data_reason'] = requires_data_reason
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return exit_code


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description='L8 订单与三方对账骨架')
    ap.add_argument('--mode',
                    choices=['signal', 'settle', 'selfcheck', 'engine', 'closure'],
                    default='selfcheck')
    ap.add_argument('--status', action='store_true',
                    help='输出对账就绪状态（不编造未回填数据）')
    ap.add_argument('--date', help='决策日 YYYY-MM-DD')
    ap.add_argument('--capital', type=float, default=1_000_000.0)
    ap.add_argument('--actual', help='实际成交 csv（列：date,ts_code,shares）')
    ap.add_argument('--r4', help='R4 回测 csv（列：date,ts_code,shares；'
                                '--mode engine 可直接产出）')
    ap.add_argument('--sleeve', help='--mode engine 只跑指定 sleeve（默认全部行）')
    ap.add_argument('--end', help='--mode engine 的回测结束日 YYYY-MM-DD'
                                 '（须晚于最后一个决策日）')
    ap.add_argument('--impact-coef', type=float,
                    help='--mode engine 的冲击系数（不传即沿用 BASE_COST，'
                         '实盘口径为 0：冲击已含在滑点内）')
    ap.add_argument('--result', help='--mode closure 的回测结果 JSON')
    ap.add_argument('--json', action='store_true')
    args = ap.parse_args(argv)

    if args.status:
        return _status(args)

    if args.mode == 'selfcheck':
        rows = selfcheck()
        ok = all(r['pass'] for r in rows)
        if args.json:
            print(json.dumps({'all_pass': ok, 'checks': rows}, ensure_ascii=False, indent=2))
        else:
            for r in rows:
                print(f"[{'OK' if r['pass'] else 'FAIL'}] {r['case']}")
        return 0 if ok else 1

    if args.mode == 'closure':
        if not args.result:
            ap.error('--mode closure 需 --result（回测结果 JSON）')
        return _run_closure(Path(args.result))

    if args.mode == 'engine':
        if not args.end:
            ap.error('--mode engine 需 --end（最后一个决策日之后的交易日）')
        return _run_engine(args)

    if not args.date:
        ap.error('--signal/--settle 需 --date')

    signals = load_signals(on_date=args.date)
    if not signals:
        print(f'[warn] {args.date} 无信号行')
        return 1

    if args.mode == 'signal':
        try:
            orders = derive_orders(signals, capital=args.capital, price_of=_fund_price)
        except ValueError as exc:
            print(f'[error] {exc}')
            return 1
        _write_csv(ORDERS / f'{args.date}.csv', orders, ORDER_COLS)
        print(f'[signal] {args.date} 派生 {len(orders)} 笔订单 → {ORDERS / (args.date + ".csv")}')
        return 0

    # settle：需要实际与 R4 两侧
    if not args.actual or not args.r4:
        ap.error('--settle 需 --actual 与 --r4')
    try:
        orders = derive_orders(signals, capital=args.capital, price_of=_fund_price)
    except ValueError as exc:
        print(f'[error] {exc}')
        return 1
    result = reconcile(orders, _read_shares(Path(args.actual)), _read_shares(Path(args.r4)))
    _write_csv(RECON / f'{args.date}.csv', result['rows'], RECON_COLS)
    print(f'[settle] {args.date} 对账 {result["order_count"]} 笔，'
          f'匹配 {result["matched"]}，撮合率 {result["match_rate"]:.2%}，'
          f'判定 {"PASS" if result["pass"] else "FAIL"}')
    return 0 if result['pass'] else 1


if __name__ == '__main__':
    from src.utils.fail_closed import fail_closed_main

    raise SystemExit(fail_closed_main(main))
