#!/usr/bin/env python3
"""L3 规模压测：批量跑单标的 case，记录耗时、峰值内存与逐阶段占比。

职责边界：

- 只做「选样 → 批量跑 S8 编排 → 计时/采样/汇总」，不改 S2–S7 任何算法；
- 阶段计时通过包装既有模块函数实现（冻结、取数、窗口、成交、统计、诊断），
  被计时的仍是 ``tools/l3_pipeline.run_case`` 的生产路径；
- 影子模式固定写入 ``work/shadow/runs/``，不落 ``docs/evidence``。

用法::

    # 选样：按真实取数区间核验覆盖，输出确定性清单
    python tools/l3_scale_bench.py select --count 1000 \
        --data-end 2026-12-04 --start 2010-01-04 --out work/l3_scale/symbols.json
    # 压测
    python tools/l3_scale_bench.py run --symbols-file work/l3_scale/symbols.json \
        --data-end 2026-12-04 --start 2010-01-04 --limit 500 \
        --out work/l3_scale/bench_500.json
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import threading
import time
from datetime import date
from pathlib import Path
from typing import Any, Callable

logger = logging.getLogger(__name__)

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import polars as pl  # noqa: E402

from tools import l3_cross_section as cross_section  # noqa: E402
from tools import l3_diagnostics_chain as diagnostics_chain  # noqa: E402
from tools import l3_execution as execution  # noqa: E402
from tools import l3_frozen_sample as frozen_sample  # noqa: E402
from tools import l3_pipeline as pipeline  # noqa: E402
from tools import l3_shadow_guard as guard  # noqa: E402
from tools import l3_stats as stats  # noqa: E402
from tools import l3_windows as windows_mod  # noqa: E402

BENCH_VERSION = "L3-SCALE-BENCH-v1"
QUOTE_ROOT = ROOT / "data" / "local_store" / "quotes" / "stock"
STAGES = ("freeze", "load", "windows", "cross_section", "execution",
          "statistics", "diagnostics")


class _Timers:
    """阶段累计计时；包装函数失败也照常记账后原样抛出。"""

    def __init__(self) -> None:
        self.seconds = dict.fromkeys(STAGES, 0.0)
        self.calls = dict.fromkeys(STAGES, 0)

    def wrap(self, name: str, func: Callable[..., Any]) -> Callable[..., Any]:
        def timed(*args, **kwargs):
            start = time.perf_counter()
            try:
                return func(*args, **kwargs)
            finally:
                self.seconds[name] += time.perf_counter() - start
                self.calls[name] += 1

        return timed


class _PeakMemory:
    """后台采样进程 RSS 峰值（psutil 每 50ms 一次）。"""

    def __init__(self, interval: float = 0.05) -> None:
        import psutil

        self._process = psutil.Process()
        self._interval = interval
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self.peak = self._process.memory_info().rss

    def _loop(self) -> None:
        while not self._stop.wait(self._interval):
            rss = self._process.memory_info().rss
            if rss > self.peak:
                self.peak = rss

    def __enter__(self) -> _PeakMemory:
        self._thread.start()
        return self

    def __exit__(self, *exc) -> None:
        self._stop.set()
        self._thread.join(timeout=2.0)
        rss = self._process.memory_info().rss
        if rss > self.peak:
            self.peak = rss


def _coverage(root: Path, start: str, end: str) -> list[str]:
    codes: list[str] = []
    for path in sorted(root.rglob("*.parquet")):
        try:
            frame = pl.read_parquet(path, columns=["date"])
        # 只跳过「分片读不出」：损坏 parquet 抛 PolarsError，缺文件/权限抛 OSError；
        # 取数阶段的真实缺数由 _verified 统一核验，这里不吞逻辑错误。
        except (OSError, pl.exceptions.PolarsError):
            continue
        if frame.height == 0:
            continue
        if (str(frame["date"].min())[:10] <= start
                and str(frame["date"].max())[:10] >= end):
            codes.append(path.name.replace(".parquet", ""))
    return sorted(codes)


def _verified(codes: list[str], start: str, end: str) -> dict[str, bool]:
    """按生产取数单入口核验覆盖，避免用 parquet 原始区间误判。"""
    from src.usecases.run_backtest import _get_shared_data_fetcher

    fetcher, _db = _get_shared_data_fetcher()
    verified: dict[str, bool] = {}
    for offset in range(0, len(codes), 200):
        chunk = codes[offset:offset + 200]
        try:
            frames = fetcher.get_stock_batch(
                chunk, start, end, frequency="1d", adjustment_type="qfq",
                as_of=date.fromisoformat(end))
        # 取数是批量边界：单批可能因限流、网络或数据源临时故障抛任意异常，
        # 必须吞掉该批并判整批未通过，不能让单批失败中断整轮选样。
        except Exception as exc:  # noqa: BLE001 - 批量边界兜底，显式记录后受控继续
            logger.warning("取数批次失败，按整批未通过处理（%d 只）：%s",
                           len(chunk), exc)
            for code in chunk:
                verified[code] = False
            continue
        for code in chunk:
            frame = frames.get(code)
            verified[code] = bool(
                frame is not None and frame.height > 0
                and str(frame["date"].min())[:10] <= start
                and str(frame["date"].max())[:10] >= end)
    return verified


def select_symbols(count: int, *, start: str, data_end: str,
                   root: Path = QUOTE_ROOT) -> dict[str, Any]:
    """先按 parquet 区间筛候选，再用生产取数核验；返回确定性清单与损耗。"""
    candidates = _coverage(root, start, data_end)
    verified = _verified(candidates, start, data_end)
    kept = [code for code in candidates if verified.get(code)]
    return {
        "version": BENCH_VERSION,
        "start": start,
        "data_end": data_end,
        "candidates": len(candidates),
        "verified": len(kept),
        "symbols": kept[:count],
    }


def _spec(code: str, start: str) -> dict[str, Any]:
    return {
        "hold_period_h": 21,
        "signal_definition": {
            "input_fields": ["close", "high", "low", "open", "volume"],
            "lookback": 20,
            "lag": 1,
            "transform_params": {
                "winsorize": "none",
                "winsorize_threshold": None,
                "standardize": "zscore",
                "missing": "drop",
                "formula_digest": "c" * 64,
                "formula_canonicalizer_version": "L3-FORMULA-CANON-v1",
                "formula_digest_algorithm": "sha256",
                "formula_registry_version": "L3-FORMULA-REG-v1",
            },
        },
        "ic_definition": {"method": "spearman"},
        "stock_universe": {"codes": [code], "start": start},
        "nw_lag_rule": "lag=floor(4*(T_eff/100)^(2/9))",
        "n_groups": 10,
        "segment_splits": [["2010-01-01", "2015-12-31"],
                           ["2016-01-01", "2020-12-31"],
                           ["2021-01-01", "2026-12-31"]],
        "nominal_portfolio": {"name": "ts_long_flat",
                              "etf_round_trip_bp": 16.5},
        "null_distribution": {"method": "circular_shift", "B": 500,
                              "block_len": 21, "batch_key": "l3-scale-bench"},
        "exit_rules": {"eliminate_on_veto": True,
                       "suspend_on_low_power": True,
                       "return_on_insufficient": True},
        "etf_round_trip_bp": 16.5,
        "direction": "long",
        "v_rule": "V1",
        "benchmark_definition": {"name": "fixed_hold", "value": 0.0},
    }


def _case(code: str, start: str) -> dict[str, Any]:
    return {
        "family_id": f"l3-scale-ts-{code}",
        "batch_key": "l3-scale-bench",
        "sample_start": start,
        "signal": {"weight": 1.0, "start_index": 1},
        "spec": _spec(code, start),
    }


def run_scale(symbols: list[str], *, start: str, data_end: str,
              out_root: Path | None = None,
              stats_snapshot: Path | None = None) -> dict[str, Any]:
    timers = _Timers()
    originals = [
        (name, module, attr, getattr(module, attr))
        for name, module, attr in (
            ("freeze", frozen_sample, "build_frozen_sample"),
            ("load", frozen_sample, "load_frozen_sample"),
            ("windows", windows_mod, "build_windows"),
            ("cross_section", cross_section, "build_cross_section"),
            ("execution", execution, "execute"),
            ("statistics", stats, "evaluate"),
            ("diagnostics", diagnostics_chain, "evaluate"),
        )
    ]
    for name, module, attr, func in originals:
        setattr(module, attr, timers.wrap(name, func))

    cases = [_case(code, start) for code in symbols]
    if out_root is None:
        out_root = guard.SHADOW_ROOT / "runs" / "scale_bench"
    out_root = Path(out_root)
    snapshot: dict[str, Any] | None = (
        {} if stats_snapshot is not None else None)
    current: dict[str, Any] = {"family_id": None}
    original_run_case = pipeline.run_case
    if snapshot is not None:
        # 只记录每个 case 的 P3 完整返回（stats.evaluate），不改任何计算。
        captured_eval = stats.evaluate

        def _track_case(case, **kwargs):
            current["family_id"] = case.get("family_id")
            try:
                return original_run_case(case, **kwargs)
            finally:
                current["family_id"] = None

        def _capture(*args, **kwargs):
            result = captured_eval(*args, **kwargs)
            key = current["family_id"]
            if key is not None:
                snapshot[key] = result
            return result

        pipeline.run_case = _track_case
        stats.evaluate = _capture
    try:
        with _PeakMemory() as memory:
            started = time.perf_counter()
            summary = pipeline.run_batch(
                cases, data_end=data_end, mode="shadow", out_root=out_root,
                ledger_path=out_root / "l3_trial_ledger.json",
                limit_table=True)
            elapsed = time.perf_counter() - started
    finally:
        for _name, module, attr, func in originals:
            setattr(module, attr, func)
        pipeline.run_case = original_run_case

    if snapshot is not None and stats_snapshot is not None:
        stats_snapshot.parent.mkdir(parents=True, exist_ok=True)
        import gzip

        with gzip.open(stats_snapshot, "wt", encoding="utf-8") as handle:
            json.dump({"version": BENCH_VERSION, "start": start,
                       "data_end": data_end, "n": len(cases),
                       "cases": snapshot}, handle, ensure_ascii=False,
                      sort_keys=True)
            handle.write("\n")

    results = summary["cases"]
    failed = [row for row in results if row.get("status") == "failed"]
    stopped = [row for row in results if row.get("status") == "stopped"]
    codes_seen: dict[str, int] = {}
    for row in failed:
        key = f"{row.get('stage')}:{row.get('code')}"
        codes_seen[key] = codes_seen.get(key, 0) + 1
    n = len(results)
    return {
        "version": BENCH_VERSION,
        "n": n,
        "elapsed_s": round(elapsed, 3),
        "avg_s_per_symbol": round(elapsed / n, 4) if n else None,
        "peak_rss_mb": round(memory.peak / (1024 * 1024), 1),
        "completed": len(summary["completed"]),
        "stopped": len(stopped),
        "failed": len(failed),
        "failure_rate": round(len(failed) / n, 4) if n else None,
        "failure_codes": dict(sorted(codes_seen.items(),
                                     key=lambda item: -item[1])),
        "failure_samples": [
            {"family_id": row["family_id"], "stage": row.get("stage"),
             "code": row.get("code"), "reason": str(row.get("reason"))[:160]}
            for row in failed[:5]],
        "stop_samples": [
            {"family_id": row["family_id"], "stage": row.get("stage"),
             "code": row.get("code")}
            for row in stopped[:5]],
        "stage_seconds": {name: round(value, 3)
                          for name, value in timers.seconds.items()},
        "stage_calls": dict(timers.calls),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python tools/l3_scale_bench.py",
        description="L3 规模压测：选样 + 批量单标的运行 + 耗时/内存/阶段占比")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sel = sub.add_parser("select", help="按真实取数覆盖选样并输出清单")
    sel.add_argument("--count", type=int, required=True)
    sel.add_argument("--start", required=True)
    sel.add_argument("--data-end", required=True)
    sel.add_argument("--out", type=Path, required=True)
    run = sub.add_parser("run", help="按清单批量压测并输出汇总")
    run.add_argument("--symbols-file", type=Path, required=True)
    run.add_argument("--start", required=True)
    run.add_argument("--data-end", required=True)
    run.add_argument("--limit", type=int)
    run.add_argument("--out-root", type=Path)
    run.add_argument("--out", type=Path, required=True)
    run.add_argument("--stats-snapshot", type=Path,
                     help="可选：把每个 case 的 P3 stats.evaluate 完整返回写入 "
                          "gzip JSON，用于优化前后逐字段比对")
    args = parser.parse_args(argv)

    if args.cmd == "select":
        payload = select_symbols(args.count, start=args.start,
                                 data_end=args.data_end)
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(payload, ensure_ascii=False, indent=2)
                            + "\n", encoding="utf-8")
        print(json.dumps({key: payload[key] for key in
                          ("candidates", "verified", "start", "data_end")},
                         ensure_ascii=False) + f" selected={len(payload['symbols'])}")
        return 0

    doc = json.loads(Path(args.symbols_file).read_text(encoding="utf-8"))
    symbols = list(doc.get("symbols") or [])
    if not symbols:
        print("[l3-scale] ERROR symbols 清单为空")
        return 2
    if args.limit:
        symbols = symbols[:args.limit]
    result = run_scale(symbols, start=args.start, data_end=args.data_end,
                       out_root=args.out_root,
                       stats_snapshot=args.stats_snapshot)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(result, ensure_ascii=False, indent=2)
                        + "\n", encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return 0 if result["failed"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = ["run_scale", "select_symbols"]
