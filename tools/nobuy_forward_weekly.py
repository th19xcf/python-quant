#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：无（只读研究/展示/一次性工具，冻结保留）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""「不买名单」前向记录（周度）：只记录实际结果，不调参、不生成交易建议。2026-11-28 起。

规则冻结自 `work/不买名单剔除_2026-11-26/预注册.md`（R1~R4 阈值不变），信号与持有收益
直接复用该目录 `run.py` 的函数，保证前向与回测口径一致。

用法（项目根目录、venv；建议每周最后一个交易日收盘后或下周初运行）::

    python tools/nobuy_forward_weekly.py            # 记录新周信号 + 结算已到期的周
    python tools/nobuy_forward_weekly.py --dry-run  # 只打印，不写文件

输出（只追加，不改写历史行）：
- work/nobuy_forward/signals.csv   每个信号周：池子数、各规则命中数、留下的数量
- work/nobuy_forward/records.csv   每个已结算周：B / A(R1~R4) / R1+R3 / 被剔除组的持有收益与超额
- work/nobuy_forward/excluded_YYYY-MM-DD.csv  当周被 R1~R4 剔除的股票明细（便于人工核对）

起点：信号周末 ≥ 2026-11-27（规则冻结后的首个周五）；之前的周一律不记录，避免回测期混入。
第一个可结算的周是 2026-11-27（要等 2026-12-04 之后的首个交易日开盘卖出）。
结算口径：信号周后第 1 根 bar 开盘买入 → 下一信号周后第 1 根可卖 bar 开盘卖出，按周换手
扣 21.9bp 往返（与回测一致）；尚未到期的周只记信号、不结算。
"""
from __future__ import annotations

import argparse
import importlib.util
import json
import sys
import time
from datetime import date
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
RESEARCH = ROOT / 'work' / '不买名单剔除_2026-11-26'
OUT = ROOT / 'work' / 'nobuy_forward'
FIRST_SIGNAL = date(2026, 11, 27)      # 第一个前向信号周末（冻结后首个周五）
LOOKBACK = date(2025, 6, 1)            # 只需近一年多行情即可算 12-1 动量等

_spec = importlib.util.spec_from_file_location('nobuy_run', RESEARCH / 'run.py')
R = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(R)
G = R.G
VARIANTS = {'A_R1-R4': ('r1', 'r2', 'r3', 'r4'), 'A_R1+R3': ('r1', 'r3')}


def _guard_daily_update() -> None:
    """日更正在运行时退出（避免读到写入中的行情文件）。

    2026-11-28：改为与 daily_update 自身同一判据——看入口锁文件 ``_locks/daily_update.lock``
    是否存在、持锁进程是否存活。不再按日志里的 acquired/released 配对：被硬杀的日更不写
    lock_released，日志会残留（11-24~11-27 实测 7 条），而锁文件会在下一轮日更启动时被
    归档为 ``*.stale.*``，是更准确的信号源。
    """
    from tools.daily_update import LOCK_PATH, _pid_alive  # noqa: PLC0415

    if not LOCK_PATH.is_file():
        return
    try:
        info = json.loads(LOCK_PATH.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        info = {}
    pid = int(info.get('pid') or 0)
    if _pid_alive(pid):
        raise SystemExit(f'日更仍在运行（pid {pid}，起始 {info.get("started_at", "?")}，'
                         f'锁 {LOCK_PATH}），等日更结束后再运行')
    print(f'[forward] 锁文件存在但持锁进程 {pid} 已退出（上一轮日更未收尾），继续；'
          f'下次日更启动时会自动归档该锁')

def _read(path: Path) -> pl.DataFrame | None:
    return pl.read_csv(path, try_parse_dates=True) if path.is_file() else None


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--dry-run', action='store_true')
    args = ap.parse_args()
    _guard_daily_update()
    t0 = time.perf_counter()
    R.LOAD_START, R.START = LOOKBACK, FIRST_SIGNAL
    R.END = date.today()
    df, weeks, cal = R.load()
    weeks = [w for w in weeks if w >= FIRST_SIGNAL]
    if not weeks:
        print(f'[forward] 尚无 {FIRST_SIGNAL} 之后的信号周末')
        return 0
    df = R.features(df)
    sig = R.signal_frame(df, weeks)
    hold = R.holding_returns(df, weeks)
    # 只结算「下一信号周之后已有交易日」的周：否则 holding_returns 会把尚未到来的卖出日
    # 误按「之后无 bar（退市）→ 最后收盘」处理，提前用收盘价结算。
    last_day = max(cal)
    nxt = dict(zip(weeks, weeks[1:]))
    settle = [w for w, n in nxt.items() if n < last_day]
    hold = hold.filter(pl.col('date').is_in(settle))

    OUT.mkdir(parents=True, exist_ok=True)
    sig_path, rec_path = OUT / 'signals.csv', OUT / 'records.csv'
    old_sig, old_rec = _read(sig_path), _read(rec_path)
    done_sig = set(old_sig['date'].to_list()) if old_sig is not None else set()
    done_rec = set(old_rec['date'].to_list()) if old_rec is not None else set()

    # ---- 信号 ----
    hit = sig.with_columns(pl.any_horizontal([pl.col(r) for r in VARIANTS['A_R1-R4']]).alias('out'))
    srows = (hit.group_by('date').agg([
        pl.len().alias('pool'), *[pl.col(r).sum().alias(r) for r in ('r1', 'r2', 'r3', 'r4', 'r5')],
        pl.col('out').sum().alias('excluded_R1_R4'),
        pl.any_horizontal([pl.col('r1'), pl.col('r3')]).sum().alias('excluded_R1_R3')])
        .with_columns((1 - pl.col('excluded_R1_R4') / pl.col('pool')).alias('kept_ratio_R1_R4'))
        .filter(~pl.col('date').is_in(list(done_sig))).sort('date'))
    for d in srows['date'].to_list():
        ex = hit.filter((pl.col('date') == d) & pl.col('out')).select([G, 'r1', 'r2', 'r3', 'r4'])
        if not args.dry_run:
            ex.write_csv(OUT / f'excluded_{d}.csv')

    # ---- 结算 ----
    # 2026-11-28：首周尚无可结算的周时 hold 为空，run_group 会因空表的日期列为 null 类型而
    # join 失败；没有可结算周就直接跳过结算（研究脚本 run.py 冻结，不在那里改）。
    if hold.is_empty():
        recs = pl.DataFrame()
    else:
        B = R.run_group(sig, hold, None).select(['date', pl.col('net').alias('B'), pl.col('n').alias('n_B')])
        recs = B
        for name, rules in VARIANTS.items():
            g = R.run_group(sig, hold, rules).select(['date', pl.col('net').alias(name), pl.col('n').alias(f'n_{name}')])
            recs = recs.join(g, on='date', how='left')
        # 被剔除组（R1~R4 命中者）等权毛收益：检验「剔除的确实更差」
        outg = (hit.filter(pl.col('out')).select(['date', G]).join(hold, on=['date', G], how='inner')
                .group_by('date').agg([pl.col('r').mean().alias('excluded_gross'), pl.len().alias('n_excluded')]))
        recs = (recs.join(outg, on='date', how='left')
                .with_columns([(pl.col('A_R1-R4') - pl.col('B')).alias('excess_R1_R4'),
                               (pl.col('A_R1+R3') - pl.col('B')).alias('excess_R1_R3')])
                .filter(~pl.col('date').is_in(list(done_rec))).sort('date'))

    print(f'[forward] 新信号周 {srows.height}：'
          + '; '.join(f'{r["date"]} 池 {r["pool"]} 剔除 {r["excluded_R1_R4"]}（留 {r["kept_ratio_R1_R4"]:.0%}）'
                      for r in srows.to_dicts()))
    print(f'[forward] 新结算周 {recs.height}'
          + ('' if recs.is_empty() else '：' + '; '.join(
              f'{r["date"]} B {r["B"]:+.2%} A {r["A_R1-R4"]:+.2%} 超额 {r["excess_R1_R4"]:+.2%}'
              for r in recs.to_dicts())))
    if args.dry_run:
        print('[forward] dry-run：未写文件')
        return 0
    if srows.height:
        out_sig = srows if old_sig is None else pl.concat([old_sig, srows], how='diagonal_relaxed')
        out_sig.write_csv(sig_path)
    if recs.height:
        out_rec = recs if old_rec is None else pl.concat([old_rec, recs], how='diagonal_relaxed')
        out_rec.write_csv(rec_path)
    if old_rec is not None or recs.height:
        allr = _read(rec_path)
        if allr is not None and allr.height:
            cum = float((1 + allr['excess_R1_R4']).product() - 1)
            print(f'[forward] 累计 {allr.height} 周，R1~R4 累计超额 {cum:+.2%}，'
                  f'胜率 {float((allr["excess_R1_R4"] > 0).mean()):.0%}')
    print(f'[forward] 完成（{time.perf_counter() - t0:.0f}s）→ {OUT}')
    return 0


if __name__ == '__main__':
    sys.exit(main())
