"""只读：77 行最终判定（事件类型 + 三分结论），输出 docs/evidence/gshare77_final.csv。"""
from __future__ import annotations
import polars as pl
from datetime import date

df = pl.read_csv("docs/evidence/gshare77.csv", infer_schema_length=0)
# 列类型修正
for c in ["prev_close", "open", "high", "low", "close", "pct_chg", "qfq_chg",
          "gap_days", "n_susp_days"]:
    df = df.with_columns(pl.col(c).cast(pl.Float64, strict=False))

L3_START, L3_END = date(2010, 1, 4), date(2026, 12, 4)


def board_pct(board, st, d):
    if board == "创业板":
        base = 0.20 if d >= date(2020, 8, 24) else 0.10
    elif board == "科创板":
        base = 0.20
    else:
        base = 0.10
    if base == 0.10 and board in ("沪市主板", "深市主板") and st in ("st", "st_wide"):
        return 0.05
    return base


def rhu(x):
    # 四舍五入到分
    return int((x * 100 + 0.5) // 1) / 100.0 if x >= 0 else -((-x * 100 + 0.5) // 1) / 100.0


out = []
for r in df.iter_rows(named=True):
    d = date.fromisoformat(r["trade_date"])
    gap = r["gap_days"]
    board = r["board"]; st = r["st_status"]
    pct = board_pct(board, st, d)
    prev = r["prev_close"]
    close = r["close"]; high = r["high"]; low = r["low"]
    ulp = rhu(prev * (1 + pct)) if prev else None
    dlp = rhu(prev * (1 - pct)) if prev else None
    at_up = bool(close is not None and ulp is not None and close >= ulp - 0.0001
                 and high is not None and close == high)
    at_down = bool(close is not None and dlp is not None and close <= dlp + 0.0001
                   and low is not None and close == low)
    one_word = bool(r["one_word"] in ("True", "true", True))
    # 事件类型
    if gap is not None and gap >= 365:
        ev = "暂停上市后恢复上市"
    elif r["is_gs_name"] in ("True", "true", True):
        ev = "股权分置改革期(G/S名称)"
    elif r["ex_date_hit"] in ("True", "true", True) and (r["qfq_chg"] or 0) != 0:
        ev = "除权除息(已登记)"
    elif r["name_transition"] in ("True", "true", True):
        ev = "名称切换/复牌"
    else:
        ev = "未登记公司行为(本地无记录)"
    # 三分
    if ev == "暂停上市后恢复上市":
        verdict = "A-不设限正确"
        reason = "停牌≥1年，恢复上市首日不设涨跌幅"
    elif at_up:
        verdict = "B-应设限需禁买"
        reason = f"收盘封在涨停(本地涨停价{ulp})，无涨跌停放行导至可买涨停"
    elif at_down:
        verdict = "C-依据不足"
        reason = f"疑一字/收在跌停(本地跌停价{dlp})，影响卖出非买入；除权基准缺，无法排除"
    elif ev == "除权除息(已登记)":
        verdict = "A-不设限正确"
        reason = "已登记除权，当日未触板，买卖放行与实况一致"
    elif (r["pct_chg"] or 0) < 0:
        verdict = "A-不设限正确"
        reason = "大幅下跌属除权/对价参考价重置，当日未触涨停，买入放行无实际误伤"
    else:
        verdict = "C-依据不足"
        reason = "无本地公司行为记录，事件与参考价均无法确认"
    l3 = L3_START <= d <= L3_END
    is000 = r["ts_code"].startswith("000")
    out.append({
        "trade_date": r["trade_date"], "ts_code": r["ts_code"], "board": board,
        "st_status": st, "gap_days": gap, "n_susp_days": r["n_susp_days"],
        "prev_close": prev, "close": close, "high": high, "low": low,
        "pct_chg": r["pct_chg"], "qfq_chg": r["qfq_chg"],
        "limit_up_wouldbe": ulp, "limit_down_wouldbe": dlp,
        "at_up": at_up, "at_down": at_down, "one_word": one_word,
        "name_today": r["name_today"], "prior_name": r["prior_name"],
        "name_transition": r["name_transition"], "is_gs_name": r["is_gs_name"],
        "ex_near": r["ex_near"], "event_type": ev, "verdict": verdict,
        "reason": reason, "in_l3": l3, "is_000xxx": is000,
    })

odf = pl.DataFrame(out)
odf.write_csv("docs/evidence/gshare77_final.csv")

print("=== 事件类型 ===")
print(odf.group_by("event_type").len().sort("len", descending=True))
print("=== 三分 ===")
print(odf.group_by("verdict").len().sort("len", descending=True))
print("=== 事件 × 三分 ===")
print(odf.group_by(["event_type", "verdict"]).len().sort("len", descending=True))
print("=== 标的数（去重） ===")
print("总标的", odf["ts_code"].n_unique())
for v in odf["verdict"].unique().to_list():
    sub = odf.filter(pl.col("verdict") == v)
    print(v, "行", sub.height, "标的", sub["ts_code"].n_unique())
print("=== L3 区间 ===")
l3 = odf.filter(pl.col("in_l3"))
print("L3 行数", l3.height, "标的", l3["ts_code"].n_unique())
print(l3.group_by("verdict").len().sort("len", descending=True))
print("=== L3 逐行 ===")
for r in l3.sort("trade_date").iter_rows(named=True):
    print(r["trade_date"], r["ts_code"], r["board"], r["st_status"],
          "gap", r["gap_days"], "pct", round(r["pct_chg"], 2),
          "ul", r["limit_up_wouldbe"], "atup", r["at_up"],
          "|", r["event_type"], "|", r["verdict"], "|000", r["is_000xxx"])
print("=== B 类全 77 明细 ===")
for r in odf.filter(pl.col("verdict").str.starts_with("B")).sort("trade_date").iter_rows(named=True):
    print(r["trade_date"], r["ts_code"], r["name_today"], "pct", round(r["pct_chg"],2),
          "prev", r["prev_close"], "ul", r["limit_up_wouldbe"], "|", r["event_type"])
