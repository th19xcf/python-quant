"""只读：为 77 行汇总判定证据，输出 docs/evidence/gshare77.csv（含 qfq 变化、涨跌停形态、事件）。"""
from __future__ import annotations
import glob, bisect
import polars as pl
from datetime import date

STORE = "data/local_store"
COLS = ["trade_date", "ts_code", "board", "st_status", "listing_phase",
        "prev_close", "prev_close_source", "limit_pct", "limit_basis",
        "can_buy", "can_sell"]
files = sorted(glob.glob(f"{STORE}/meta/limit/daily/limit_daily_*.parquet"))
df = (pl.scan_parquet(files).filter(pl.col("limit_basis") == "g_share_unresolved")
      .select(COLS).collect().sort(["trade_date", "ts_code"]))
EX_RIGHTS = {
    ("2015-06-02", "002592.SZ"), ("2015-07-09", "600691.SH"),
    ("2022-07-14", "603661.SH"), ("2023-05-31", "002919.SZ"),
    ("2023-06-07", "002908.SZ"), ("2026-05-11", "002975.SZ"),
    ("2026-05-13", "002560.SZ"), ("2026-06-09", "688368.SH"),
    ("2026-07-01", "300873.SZ"),
}
rows = [r for r in df.iter_rows(named=True)
        if (r["trade_date"].isoformat(), r["ts_code"]) not in EX_RIGHTS]

nh = pl.read_parquet(f"{STORE}/meta/name_history.parquet")
nh_by: dict[str, list] = {}
for r in nh.sort(["ts_code", "start_date"]).iter_rows(named=True):
    nh_by.setdefault(r["ts_code"], []).append(r)

sp = pl.read_parquet(f"{STORE}/meta/suspension/suspension_daily.parquet",
                     columns=["ts_code", "trade_date"])
susp_by: dict[str, list[date]] = {}
for code, day in sp.iter_rows(named=False):
    if day is not None:
        susp_by.setdefault(code, []).append(day)
for v in susp_by.values():
    v.sort()

sd = pl.read_parquet(f"{STORE}/factors/stock_dividend.parquet",
                     columns=["ts_code", "ex_date", "cash_div", "share_div", "progress"])
exd_by: dict[str, list] = {}
for r in sd.iter_rows(named=True):
    if r["ex_date"] is not None:
        exd_by.setdefault(r["ts_code"], []).append(r)

sti = pl.read_parquet(f"{STORE}/meta/st/st_intervals.parquet",
                      columns=["ts_code", "start_date", "end_date", "flag"])
sti_by: dict[str, list] = {}
for r in sti.iter_rows(named=True):
    sti_by.setdefault(r["ts_code"], []).append(r)

ev = pl.read_parquet(f"{STORE}/meta/events/events.parquet",
                     columns=["ts_code", "event_type", "ann_date", "title"])
ev_by: dict[str, list] = {}
for r in ev.iter_rows(named=True):
    if r["ann_date"] is not None:
        ev_by.setdefault(r["ts_code"], []).append(r)


def quote_full(code: str, day: date):
    mkt = code.split(".")[1].lower()
    try:
        q = pl.read_parquet(f"{STORE}/quotes/stock/{mkt}/{code}.parquet").sort("date")
    except FileNotFoundError:
        return None, None
    idx = q.with_row_index("i").filter(pl.col("date") == day)
    if idx.height == 0:
        return None, None
    i = idx["i"][0]
    return q.row(i, named=True), (q.row(i - 1, named=True) if i > 0 else None)


out = []
for r in rows:
    code = r["ts_code"]; day = r["trade_date"]
    qrow, qprev = quote_full(code, day)
    prev_date = qprev["date"] if qprev else None
    gap = (day - prev_date).days if prev_date else None
    n_susp = 0
    arr = susp_by.get(code, [])
    if arr and prev_date:
        n_susp = max(0, bisect.bisect_left(arr, day) - bisect.bisect_right(arr, prev_date))
    # qfq 变化（今日 vs 前一 bar）：除权除息会让 qfq_factor 当日跳变
    qfq_prev = qprev["qfq_factor"] if qprev else None
    qfq_today = qrow["qfq_factor"] if qrow else None
    qfq_chg = None
    if qfq_prev and qfq_today:
        qfq_chg = round(qfq_today / qfq_prev - 1, 6)
    # 名称
    name_today = prior_name = name_reason = None; name_start = None
    for s in nh_by.get(code, []):
        if s["start_date"] <= day:
            name_today = s["name"]; name_start = s["start_date"]; name_reason = s["change_reason"]
    for s in reversed(nh_by.get(code, [])):
        if s["start_date"] < day:
            prior_name = s["name"]; break
    name_transition = (name_start == day) if name_start else False
    is_gs_name = bool(name_today) and (name_today.startswith("G") or (
        name_today.startswith("S") and not name_today.upper().startswith("ST")))
    # 除权日 ±10 天
    ex_near = [e for e in exd_by.get(code, [])
               if e["ex_date"] is not None and abs((e["ex_date"] - day).days) <= 10]
    ex_hit = any(e["ex_date"] == day for e in ex_near)
    ex_text = ";".join(f"{e['ex_date']}|cash={e['cash_div']}|share={e['share_div']}|{e['progress']}"
                       for e in ex_near)
    # ST
    st_hit = ""
    for s in sti_by.get(code, []):
        if s["start_date"] <= day and (s["end_date"] is None or day <= s["end_date"]):
            st_hit = s["flag"]; break
    # 事件 ±10 天
    ev_near = [e for e in ev_by.get(code, []) if abs((e["ann_date"] - day).days) <= 10]
    ev_text = ";".join(f"{e['ann_date']}|{e['event_type']}" for e in ev_near[:6])
    # 形态
    up_shape = bool(qrow) and qrow["close"] is not None and qrow["high"] is not None and qrow["close"] == qrow["high"]
    down_shape = bool(qrow) and qrow["close"] is not None and qrow["low"] is not None and qrow["close"] == qrow["low"]
    one_word = bool(qrow) and qrow["open"] == qrow["high"] == qrow["low"]
    out.append({
        "trade_date": day.isoformat(), "ts_code": code, "board": r["board"],
        "st_status": r["st_status"], "st_interval": st_hit,
        "prev_close": r["prev_close"], "prev_close_source": r["prev_close_source"],
        "prev_bar_date": prev_date.isoformat() if prev_date else None, "gap_days": gap,
        "n_susp_days": n_susp,
        "open": qrow["open"] if qrow else None, "high": qrow["high"] if qrow else None,
        "low": qrow["low"] if qrow else None, "close": qrow["close"] if qrow else None,
        "volume": qrow["volume"] if qrow else None,
        "pct_chg": qrow["pct_chg"] if qrow else None,
        "qfq_prev": qfq_prev, "qfq_today": qfq_today, "qfq_chg": qfq_chg,
        "name_today": name_today, "name_start": name_start.isoformat() if name_start else None,
        "prior_name": prior_name, "name_reason": name_reason,
        "name_transition": name_transition, "is_gs_name": is_gs_name,
        "ex_date_hit": ex_hit, "ex_near": ex_text,
        "events_near": ev_text,
        "up_shape": up_shape, "down_shape": down_shape, "one_word": one_word,
        "can_buy": r["can_buy"], "can_sell": r["can_sell"],
    })

odf = pl.DataFrame(out).sort(["trade_date", "ts_code"])
odf.write_csv("docs/evidence/gshare77.csv")
print("rows", odf.height)

# 粗略分组计数
def cls(r):
    if r["qfq_chg"] not in (None, 0) or r["ex_date_hit"]:
        return "ex_rights_qfq"
    if r["gap_days"] and r["gap_days"] >= 30:
        return "resume_long"
    if r["gap_days"] and r["gap_days"] >= 2 and r["n_susp_days"] > 0:
        return "resume_short"
    if r["is_gs_name"] or r["name_transition"]:
        return "gshare_name"
    return "unknown_no_gap_no_qfq"

g = odf.with_columns(pl.Series("cls", [cls(r) for r in odf.iter_rows(named=True)]))
print(g.group_by("cls").len().sort("len", descending=True))
print("--- unknown rows ---")
print(g.filter(pl.col("cls") == "unknown_no_gap_no_qfq").select(
    ["trade_date", "ts_code", "gap_days", "n_susp_days", "pct_chg", "name_today",
     "qfq_prev", "qfq_today", "ex_near", "up_shape"]))
