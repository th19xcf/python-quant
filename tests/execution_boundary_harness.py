"""EventBacktestRunner 撮合边界的行为等价性基线与逐笔 diff 入口。

本模块只做两件事：
1. 用固定的小面板驱动 ``EventBacktestRunner``，把 10 个撮合边界场景的
   **逐笔成交与订单事件**（日期 / 代码 / 方向 / 数量 / 价格 / 费用 /
   拒单原因 / 账户现金与持仓）归一成稳定 JSON；其中 T+1 当日买入禁卖
   在引擎里属账本级守卫（信号 T 收盘 → T+1 开盘，正常信号流不触发），
   故该场景直接驱动 ``AccountBook``，其余 9 个场景走完整 runner；
2. 提供 CLI，对任意一次运行输出与基线做逐字段 diff，差异定位到
   ``scenario.trades[i].price`` 这一级。

基线文件：``tests/golden/execution_boundary_baseline.json``（机器消费，
随测试入库）。变更 ``src/backtest/engine/execution_core.py`` 的撮合语义后，
只有确认新行为正确才允许重生成基线；重生成前先看 diff 报出的每个字段。

用法（在仓库根目录）：
    ./.venv/Scripts/python.exe tests/execution_boundary_harness.py save
    ./.venv/Scripts/python.exe tests/execution_boundary_harness.py verify
    ./.venv/Scripts/python.exe tests/execution_boundary_harness.py capture out.json
    ./.venv/Scripts/python.exe tests/execution_boundary_harness.py diff out.json

``diff`` 的 actual 文件既可以是本模块 ``capture`` 的产物，也可以是
``{"scenarios": {...}}`` 包装（与基线同构）。退出码 0 表示逐笔一致，
1 表示存在差异（逐行打印字段级差异）。

当前基线建立在 ``383b571``（涨跌停表开关与卖单 TTL 修复之后）的 HEAD
行为上：卖单受阻重试默认 ``blocked_sell_ttl_days=5``，涨跌停判定走
``ExecutionRules`` 的 A 侧自算（裸 runner 默认 ``limit_table=False``，
与生产 pipeline 的表驱动路径共用同一套 ``is_tradable`` 接口）。
"""
from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any, Dict, List

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import polars as pl  # noqa: E402

BASELINE = Path(__file__).resolve().parent / "golden" / "execution_boundary_baseline.json"

class IndexSignalStrategy:
    """在指定 bar 索引发出固定信号，用于精确控制撮合时点。"""

    name = "index_signal"

    def __init__(self, signals: Dict[int, str]):
        self.signals = dict(signals)

    def generate_signal(self, row: Dict[str, Any], index: int) -> str:
        return self.signals.get(index, "hold")


def _iso(value: Any) -> Any:
    if isinstance(value, (pd.Timestamp,)):
        return value.isoformat()
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return value


def _frame(
    opens: List[float | None],
    closes: List[float | None],
    volumes: List[float] | None = None,
    start: str = "2023-01-02",
) -> pl.DataFrame:
    """构造单标的日线面板；None 表示该 bar 缺价（如上市首日无前收）。"""
    days = len(closes)
    dates = pd.date_range(start, periods=days, freq="B")
    open_arr = np.asarray(
        [np.nan if v is None else v for v in opens], dtype=float)
    close_arr = np.asarray(
        [np.nan if v is None else v for v in closes], dtype=float)
    high = np.fmax(open_arr, close_arr)
    low = np.fmin(open_arr, close_arr)
    volume = (np.full(days, 1_000_000.0) if volumes is None
              else np.asarray(volumes, dtype=float))
    return pl.DataFrame({
        "date": dates,
        "open": open_arr,
        "high": high,
        "low": low,
        "close": close_arr,
        "volume": volume,
    })


def _with_ma(frame: pl.DataFrame) -> pl.DataFrame:
    """只补 MAStrategy 读取的两列，与引擎 ``_precompute_indicators`` 同口径。"""
    return frame.with_columns([
        pl.col("close").rolling_mean(5, min_samples=5).alias("ma_5"),
        pl.col("close").rolling_mean(20, min_samples=20).alias("ma_20"),
    ])


def _regular_panel() -> Dict[str, pl.DataFrame]:
    """复用 ``tests/golden`` 的 large_8x250 随机面板（同 seed、同生成式）。

    small_2x60 的两只标的在该 seed 下分别全程 sell / 全程 buy，只能覆盖
    单边路径；large_8x250 有 8 只标的、140 笔常规买卖，覆盖正常换手。
    """
    rng = np.random.default_rng(20261107)
    days = 250
    dates = pd.date_range("2021-01-04", periods=days, freq="B")
    panel: Dict[str, pl.DataFrame] = {}
    for i in range(8):
        close = np.maximum(10.0 + np.cumsum(rng.normal(0, 0.08, days)), 1.0)
        open_ = close * (1 + rng.normal(0, 0.004, days))
        high = np.maximum(open_, close) * (1 + np.abs(rng.normal(0, 0.003, days)))
        low = np.minimum(open_, close) * (1 - np.abs(rng.normal(0, 0.003, days)))
        frame = pl.DataFrame({
            "date": dates, "open": open_, "high": high, "low": low,
            "close": close, "volume": np.full(days, 1_000_000.0),
        })
        panel[f"{600000 + i:06d}.SH"] = _with_ma(frame)
    return panel


def _runner_kwargs(ttl: int = 5) -> Dict[str, Any]:
    return {
        "blocked_sell_ttl_days": ttl,
        # 裸引擎默认 A 侧自算涨跌停；风控显式关闭，避免 ADV 容量规则把
        # 撮合边界测试变成流动性测试。
        "on_missing_risk": "off",
    }


def build_scenarios() -> Dict[str, Dict[str, Any]]:
    """返回 10 个场景的完整输入（每次调用都是新对象，避免状态串扰）。

    默认 ``kind`` 为 ``runner``：走 ``EventBacktestRunner.run`` 的完整撮合；
    ``kind='account_book_t_plus_1'`` 的场景直接驱动账本，用于锁定引擎
    信号流结构上不可触发的 T+1 当日回转守卫。
    """
    scenarios: Dict[str, Dict[str, Any]] = {}

    scenarios["limit_up_buy_blocked"] = {
        "universe": {"600000.SH": _frame(
            opens=[100.0, 110.0, 110.0], closes=[100.0, 110.0, 110.0])},
        "signals": {0: "buy"},
        "st_status": {"600000.SH": False},
        "runner": _runner_kwargs(),
    }

    scenarios["limit_down_sell_retry_fills"] = {
        "universe": {"600000.SH": _frame(
            opens=[100.0, 100.0, 90.0, 81.0, 81.0],
            closes=[100.0, 100.0, 90.0, 81.0, 81.0])},
        "signals": {0: "buy", 1: "sell"},
        "st_status": {"600000.SH": False},
        "runner": _runner_kwargs(),
    }

    # 连续 6 个一字跌停：默认 TTL=5，第 6 次受阻超过上限 → limit_locked_ttl
    scenarios["blocked_sell_ttl_expired"] = {
        "universe": {"600000.SH": _frame(
            opens=[100.0, 100.0, 90.0, 81.0, 72.90, 65.61, 59.05, 53.15],
            closes=[100.0, 100.0, 90.0, 81.0, 72.90, 65.61, 59.05, 53.15])},
        "signals": {0: "buy", 1: "sell"},
        "st_status": {"600000.SH": False},
        "runner": _runner_kwargs(),
    }

    scenarios["suspended_sell_retry_fills"] = {
        "universe": {"600000.SH": _frame(
            opens=[100.0] * 5, closes=[100.0] * 5,
            volumes=[1e6, 1e6, 0.0, 1e6, 1e6])},
        "signals": {0: "buy", 1: "sell"},
        "st_status": {"600000.SH": False},
        "runner": _runner_kwargs(),
    }

    scenarios["st_unknown_gap_up_fills"] = {
        "universe": {"600000.SH": _frame(
            opens=[100.0, 106.0, 106.0], closes=[100.0, 106.0, 106.0])},
        "signals": {0: "buy"},
        # 不给 ST 状态 → 未知：按主板 10% 判定，+6% 可成交但置信度降级
        "st_status": {},
        "runner": _runner_kwargs(),
    }

    # 上市首日无可用前收：首根 bar 缺 close（prev_close 不建立），次根
    # +44% 开盘不按涨停拦截。这是当前 HEAD 对「无前收」的真实行为。
    scenarios["ipo_first_day_no_prev_close"] = {
        "universe": {"600000.SH": _frame(
            opens=[None, 144.0, 144.0], closes=[None, 144.0, 144.0])},
        "signals": {0: "buy"},
        "st_status": {"600000.SH": False},
        "runner": _runner_kwargs(),
    }

    # T+1 当日买入禁卖：引擎结构与信号流均为 T 收盘 → T+1 开盘，正常
    # 撮合不会触发，故直接驱动 AccountBook 锁定守卫——当日买入后同日卖出
    # 抛「违反 T+1」，次日解禁可全部卖出。
    scenarios["t_plus_1_same_day_sell_blocked"] = {
        "kind": "account_book_t_plus_1",
        "code": "600000.SH",
        "initial_capital": 100_000.0,
        "price": 10.0,
        "shares": 100,
        "day1": "2024-01-02",
        "day2": "2024-01-03",
    }

    # 跌停一字板卖不出顺延：开盘即跌停（一字板，volume>0 非停牌），卖单
    # 逐日受阻重试；默认 blocked_sell_ttl_days=5，第 6 次受阻超限 →
    # blocked_by='limit_down'、reason='limit_locked_ttl' 作废。
    scenarios["one_word_limit_down_sell_ttl_expired"] = {
        "universe": {"600000.SH": _frame(
            opens=[200.0, 200.0, 180.0, 162.0, 145.80, 131.22, 118.098, 106.2882],
            closes=[200.0, 200.0, 180.0, 162.0, 145.80, 131.22, 118.098, 106.2882])},
        "signals": {0: "buy", 1: "sell"},
        "st_status": {"600000.SH": False},
        "runner": _runner_kwargs(ttl=5),
    }

    # 资金不足拒单：单价 100 万，即使 1 手（100 股）也需 1 亿，远超 100 万
    # 初始资金 → 可负担股数为 0，买单作废并记 reason='insufficient_cash'。
    scenarios["insufficient_cash_buy_rejected"] = {
        "universe": {"600000.SH": _frame(
            opens=[1_000_000.0, 1_000_000.0, 1_000_000.0],
            closes=[1_000_000.0, 1_000_000.0, 1_000_000.0])},
        "signals": {0: "buy"},
        "st_status": {"600000.SH": False},
        "runner": _runner_kwargs(),
    }

    regular = _regular_panel()
    scenarios["regular_large_8x250"] = {
        "universe": regular,
        "signals": None,  # 用 MA(5,20)
        "st_status": dict.fromkeys(regular, False),
        "runner": _runner_kwargs(),
    }
    return scenarios


def _normalize(result: Dict[str, Any]) -> Dict[str, Any]:
    trades = [
        {
            "date": _iso(t["date"]),
            "code": t["stock_code"],
            "side": t["signal"],
            "shares": t["shares"],
            "price": t["price"],
            "cost": t["cost"],
            "cash": t["capital"],
            "position": t["position"],
            "fill_confidence": t.get("fill_confidence"),
        }
        for t in result.get("trades", [])
    ]

    def events(key: str) -> List[Dict[str, Any]]:
        out = []
        for item in result.get(key, []):
            row = {
                "date": _iso(item.get("date")),
                "code": item.get("ts_code") or item.get("stock_code"),
                "side": item.get("side") or item.get("signal"),
                "reason": item.get("reason"),
                "qty": item.get("qty"),
                "fill_confidence": item.get("fill_confidence"),
            }
            if item.get("blocked_by") is not None:
                row["blocked_by"] = item["blocked_by"]
            if item.get("blocked_days") is not None:
                row["blocked_days"] = item["blocked_days"]
            out.append(row)
        return out

    return {
        "trades": trades,
        "expired_orders": events("expired_orders"),
        "blocked_orders": events("blocked_orders"),
        "rejected_orders": events("rejected_orders"),
        "overwritten_orders": events("overwritten_orders"),
        "positions": dict(sorted(result.get("positions", {}).items())),
        "final_equity": result.get("final_equity"),
        "st_unknown": result.get("st_unknown"),
        "fill_confidence": result.get("fill_confidence"),
        "expired_reason_counts": dict(
            sorted(result.get("expired_reason_counts", {}).items())),
        "blocked_reason_counts": dict(
            sorted(result.get("blocked_reason_counts", {}).items())),
    }


def _run_account_book_t_plus_1(spec: Dict[str, Any]) -> Dict[str, Any]:
    """直接驱动账本锁定 T+1 当日回转守卫，返回与 runner 同构的归一结果。

    引擎是「信号 T 收盘 → T+1 开盘」的结构，正常信号流不会出现同日买又卖，
    故这里以账本级行为为准：day1 买入当日试图卖出必须抛「违反 T+1」，账本
    不被改写；day2 解禁后同量卖出成交、持仓清零。
    """
    from datetime import date

    from src.backtest.engine.execution_types import AccountBook

    code = spec["code"]
    price = float(spec["price"])
    shares = int(spec["shares"])
    day1 = date.fromisoformat(spec["day1"])
    day2 = date.fromisoformat(spec["day2"])
    book = AccountBook(spec["initial_capital"], [code])

    book.buy(code, price, shares, 0.0, trade_date=day1)
    trades: List[Dict[str, Any]] = [{
        "date": _iso(day1), "code": code, "side": "buy", "shares": shares,
        "price": price, "cost": 0.0, "cash": book.cash[code],
        "position": book.position(code), "fill_confidence": "high",
    }]

    rejected: List[Dict[str, Any]] = []
    try:
        book.sell(code, price, shares, 0.0, trade_date=day1)
    except ValueError as exc:
        # 守卫拒绝发生在记账之前：账本现金/持仓保持不变
        rejected.append({
            "date": _iso(day1), "code": code, "side": "sell",
            "reason": "t_plus_1", "qty": shares,
            "fill_confidence": "high", "message": str(exc),
        })

    book.sell(code, price, shares, 0.0, trade_date=day2)
    trades.append({
        "date": _iso(day2), "code": code, "side": "sell", "shares": shares,
        "price": price, "cost": 0.0, "cash": book.cash[code],
        "position": book.position(code), "fill_confidence": "high",
    })

    return {
        "trades": trades,
        "expired_orders": [],
        "blocked_orders": [],
        "rejected_orders": rejected,
        "overwritten_orders": [],
        "positions": dict(sorted(book.positions.items())),
        "final_equity": book.total_equity(),
        "st_unknown": False,
        "fill_confidence": "high",
        "expired_reason_counts": {},
        "blocked_reason_counts": {},
    }


def run_scenario(spec: Dict[str, Any]) -> Dict[str, Any]:
    if spec.get("kind") == "account_book_t_plus_1":
        return _run_account_book_t_plus_1(spec)

    from src.backtest.costs.cost_model import CostModel
    from src.backtest.engine.execution_core import EventBacktestRunner
    from src.backtest.performance.performance_analyzer import PerformanceAnalyzer
    from src.backtest.strategies.ma_strategy import MAStrategy

    universe = spec["universe"]
    if spec["signals"] is None:
        strategies = {code: MAStrategy(5, 20) for code in universe}
    else:
        strategy = IndexSignalStrategy(spec["signals"])
        strategies = dict.fromkeys(universe, strategy)

    runner = EventBacktestRunner(
        cost_model=CostModel(),
        performance_analyzer=PerformanceAnalyzer(),
        **spec["runner"],
    )
    result = runner.run(
        universe=universe,
        strategies=strategies,
        initial_capital=1_000_000.0,
        lot_size=100,
        st_status=spec["st_status"],
    )
    return _normalize(result)


def capture() -> Dict[str, Any]:
    """按场景名返回归一后的逐笔结果（基线同构）。"""
    return {name: run_scenario(spec) for name, spec in build_scenarios().items()}


def compare(expected: Any, actual: Any, path: str = "") -> List[str]:
    """逐字段比较，返回可定位到 ``scenario.trades[i].field`` 的差异行。"""
    problems: List[str] = []
    if isinstance(expected, dict) and isinstance(actual, dict):
        for key in sorted(set(expected) | set(actual)):
            child = f"{path}.{key}" if path else str(key)
            if key not in expected:
                problems.append(f"{child}: 基线缺失，实际多出 {actual[key]!r}")
            elif key not in actual:
                problems.append(f"{child}: 实际缺失（基线={expected[key]!r}）")
            else:
                problems.extend(compare(expected[key], actual[key], child))
        return problems
    if isinstance(expected, list) and isinstance(actual, list):
        if len(expected) != len(actual):
            problems.append(
                f"{path}: 条数不一致 基线={len(expected)} 实际={len(actual)}")
        for index in range(min(len(expected), len(actual))):
            problems.extend(
                compare(expected[index], actual[index], f"{path}[{index}]"))
        return problems
    # 标量：严格相等。1 分钱差异必须报出，不做容差归一。
    if expected != actual:
        problems.append(f"{path}: 基线={expected!r} 实际={actual!r}")
    return problems


def load_baseline() -> Dict[str, Any]:
    if not BASELINE.exists():
        raise SystemExit(f"基线不存在，请先执行 save：{BASELINE}")
    payload = json.loads(BASELINE.read_text(encoding="utf-8"))
    return payload.get("scenarios", payload)


def diff_against_baseline(actual: Dict[str, Any]) -> List[str]:
    return compare(load_baseline(), actual)


def _load_actual(path: str) -> Dict[str, Any]:
    payload = json.loads(Path(path).read_text(encoding="utf-8"))
    return payload.get("scenarios", payload)


def main(argv: List[str]) -> int:
    if not argv or argv[0] not in {"save", "verify", "capture", "diff"}:
        sys.stdout.write(__doc__ or "")
        return 2
    command = argv[0]
    if command in {"save", "capture"}:
        payload = capture()
        if command == "capture":
            out = Path(argv[1] if len(argv) > 1 else "execution_boundary_actual.json")
            out.write_text(json.dumps(payload, ensure_ascii=False,
                                      sort_keys=True, indent=1),
                           encoding="utf-8")
            sys.stdout.write(f"CAPTURED -> {out}\n")
            return 0
        base = {
            "note": "EventBacktestRunner 撮合边界逐笔基线；字段差异即行为漂移",
            "env": {"python": sys.version.split()[0],
                    "pandas": pd.__version__, "polars": pl.__version__},
            "scenarios": payload,
        }
        BASELINE.write_text(json.dumps(base, ensure_ascii=False,
                                       sort_keys=True, indent=1),
                            encoding="utf-8")
        sys.stdout.write(f"SAVED -> {BASELINE} "
                         f"scenarios={len(base['scenarios'])}\n")
        return 0

    actual = capture() if command == "verify" else _load_actual(argv[1])
    problems = diff_against_baseline(actual)
    if not problems:
        sys.stdout.write(f"OK: {len(actual)} 个场景逐笔一致\n")
        return 0
    sys.stdout.write(f"DIFF: {len(problems)} 处差异\n")
    sys.stdout.write("\n".join(problems) + "\n")
    return 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
