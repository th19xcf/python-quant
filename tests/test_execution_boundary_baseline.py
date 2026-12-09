"""EventBacktestRunner 撮合边界的逐笔行为等价性门禁。

基线由 [execution_boundary_harness.py](file:///e:/code/python/quant/tests/execution_boundary_harness.py)
生成，覆盖封板买不进、连续跌停卖不出、卖单 TTL 到期、停牌、ST 未知、
上市首日无前收、常规多标的场景，以及 T+1 当日买入禁卖、跌停一字板超 TTL
卖单作废、资金不足拒单三条交易约束。

本文件只读 ``src/``：阴性对照通过 ``monkeypatch`` 在运行时注入偏差，
测试结束自动回退，不改任何源文件、不留文件痕迹。

基线漂移时先跑：
    ./.venv/Scripts/python.exe tests/execution_boundary_harness.py verify
逐行定位到 ``scenario.trades[i].field``；确认新行为正确后再 ``save``。
"""
from __future__ import annotations

import copy
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))

from execution_boundary_harness import (  # noqa: E402
    BASELINE,
    capture,
    compare,
    diff_against_baseline,
    load_baseline,
)


@pytest.fixture(scope="session")
def actual() -> dict:
    return capture()


def test_boundary_baseline_matches(actual):
    """当前 HEAD 的逐笔结果必须与基线一致。"""
    problems = diff_against_baseline(actual)
    assert not problems, "撮合边界行为已漂移：\n" + "\n".join(problems)


def test_baseline_covers_all_required_boundaries(actual):
    """基线必须真的覆盖任务要求的 10 类场景，防止场景被误删成空壳。"""
    required = {
        "limit_up_buy_blocked",
        "limit_down_sell_retry_fills",
        "blocked_sell_ttl_expired",
        "suspended_sell_retry_fills",
        "st_unknown_gap_up_fills",
        "ipo_first_day_no_prev_close",
        "regular_large_8x250",
        "t_plus_1_same_day_sell_blocked",
        "one_word_limit_down_sell_ttl_expired",
        "insufficient_cash_buy_rejected",
    }
    assert required <= set(actual)
    assert len(required) == len(actual)

    # 封板买不进：无成交，买单按 not_tradable 作废
    assert actual["limit_up_buy_blocked"]["trades"] == []
    assert [e["reason"] for e in actual["limit_up_buy_blocked"]["expired_orders"]] \
        == ["not_tradable"]

    # 连续跌停卖不出：受阻 2 天后恢复成交
    retry = actual["limit_down_sell_retry_fills"]
    assert [t["side"] for t in retry["trades"]] == ["buy", "sell"]
    assert retry["blocked_reason_counts"] == {"limit_down": 2}
    assert retry["expired_reason_counts"] == {}
    assert retry["trades"][1]["price"] == 81.0

    # 卖单 TTL 到期：第 6 次受阻超过默认 TTL=5 → limit_locked_ttl
    expired = actual["blocked_sell_ttl_expired"]
    assert [t["side"] for t in expired["trades"]] == ["buy"]
    assert len(expired["blocked_orders"]) == 6
    assert expired["blocked_reason_counts"] == {"limit_down": 6}
    ttl = expired["expired_orders"][0]
    assert ttl["reason"] == "limit_locked_ttl"
    assert ttl["blocked_by"] == "limit_down"
    assert ttl["blocked_days"] == 6

    # 停牌卖不出：受阻 1 天后恢复成交
    suspended = actual["suspended_sell_retry_fills"]
    assert [t["side"] for t in suspended["trades"]] == ["buy", "sell"]
    assert suspended["blocked_reason_counts"] == {"suspended": 1}
    assert suspended["expired_orders"] == []

    # ST 未知：+6% 开盘按主板 10% 可成交，但置信度降为 low
    st = actual["st_unknown_gap_up_fills"]
    assert len(st["trades"]) == 1
    assert st["st_unknown"] is True
    assert st["trades"][0]["fill_confidence"] == "low"

    # 上市首日无前收：+44% 开盘不被涨停拦截
    ipo = actual["ipo_first_day_no_prev_close"]
    assert len(ipo["trades"]) == 1
    assert ipo["trades"][0]["price"] == 144.0
    assert ipo["expired_orders"] == []

    # 常规场景：8 只标的正常换手，成交覆盖多空两侧
    regular = actual["regular_large_8x250"]
    assert len(regular["trades"]) >= 100
    assert {t["side"] for t in regular["trades"]} == {"buy", "sell"}
    assert len({t["code"] for t in regular["trades"]}) == 8

    # T+1 当日买入禁卖：当日卖单被账本守卫拒绝，次日解禁后成交、持仓清零
    t1 = actual["t_plus_1_same_day_sell_blocked"]
    assert [t["side"] for t in t1["trades"]] == ["buy", "sell"]
    assert [t["date"] for t in t1["trades"]] == ["2024-01-02", "2024-01-03"]
    blocked = t1["rejected_orders"]
    assert len(blocked) == 1
    assert blocked[0]["side"] == "sell"
    assert blocked[0]["reason"] == "t_plus_1"
    assert "违反 T+1" in blocked[0]["message"]
    assert t1["positions"] == {"600000.SH": 0}

    # 跌停一字板卖不出：开盘即跌停连续 6 日受阻重试，超 TTL=5 到期作废
    one_word = actual["one_word_limit_down_sell_ttl_expired"]
    assert [t["side"] for t in one_word["trades"]] == ["buy"]
    assert [o["blocked_days"] for o in one_word["blocked_orders"]] \
        == [1, 2, 3, 4, 5, 6]
    assert one_word["blocked_reason_counts"] == {"limit_down": 6}
    ttl_one_word = one_word["expired_orders"][0]
    assert ttl_one_word["reason"] == "limit_locked_ttl"
    assert ttl_one_word["blocked_by"] == "limit_down"
    assert ttl_one_word["blocked_days"] == 6
    assert one_word["expired_reason_counts"] == {"limit_locked_ttl": 1}

    # 资金不足拒单：可负担股数为 0，买单作废并记原因码 insufficient_cash
    poor = actual["insufficient_cash_buy_rejected"]
    assert poor["trades"] == []
    assert [o["reason"] for o in poor["expired_orders"]] == ["insufficient_cash"]
    assert poor["expired_reason_counts"] == {"insufficient_cash": 1}
    assert poor["positions"] == {"600000.SH": 0}


def test_diff_detects_one_cent_cost_change(monkeypatch):
    """阴性对照：买入费用 +1 分钱必须被逐字段 diff 抓到（monkeypatch 自动回退）。"""
    from src.backtest.costs.cost_model import CostModel

    original = CostModel.calculate_buy_cost

    def bumped(self, *args, **kwargs):
        return original(self, *args, **kwargs) + 0.01

    monkeypatch.setattr(CostModel, "calculate_buy_cost", bumped)
    problems = diff_against_baseline(capture())
    assert problems, "1 分钱成本偏差未被基线发现"
    assert any(".cost:" in p or ".cash:" in p for p in problems), problems


def test_diff_detects_reason_string_change(monkeypatch):
    """阴性对照：拒单原因字符串变化必须被 diff 抓到（monkeypatch 自动回退）。"""
    from src.backtest.engine.execution_core import EventBacktestRunner

    original = EventBacktestRunner._append_expired

    def patched(expired_orders, **kwargs):
        kwargs = dict(kwargs)
        kwargs["reason"] = f"{kwargs['reason']}_mutated"
        return original(expired_orders, **kwargs)

    monkeypatch.setattr(
        EventBacktestRunner, "_append_expired", staticmethod(patched))
    problems = diff_against_baseline(capture())
    assert problems, "拒单原因字符串变化未被基线发现"
    assert any("reason:" in p for p in problems), problems


def test_diff_localizes_field_and_values():
    """diff 必须给到具体字段路径与两侧取值，不能只报「不一致」。"""
    expected = copy.deepcopy(load_baseline())
    actual = copy.deepcopy(expected)
    actual["regular_large_8x250"]["trades"][0]["price"] += 0.01
    problems = compare(expected, actual)
    assert problems
    line = next(p for p in problems
                if "regular_large_8x250.trades[0].price" in p)
    assert "基线=" in line and "实际=" in line


def test_baseline_file_is_machine_readable():
    """基线必须是可入库的 JSON，并带场景数与运行环境。"""
    payload = json.loads(BASELINE.read_text(encoding="utf-8"))
    assert payload["scenarios"]
    assert payload["env"]["python"]
    assert len(payload["scenarios"]) == 10
