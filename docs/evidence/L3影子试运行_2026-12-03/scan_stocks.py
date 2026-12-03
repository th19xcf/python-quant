"""探明用：个股池逐只做 MA 趋势择时，找真实落入挂起带 [0.80,0.85) 的标的。
只用于覆盖 L3 状态机分支的影子探针，不构成研究结论；不改阈值。"""
import math, sys
import numpy as np
import polars as pl
from scipy.stats import kurtosis, norm, skew
from pathlib import Path

H, COST, EULER = 21, 8.25e-4, 0.5772156649015329
ROOT = Path("data/local_store/quotes/stock")


def dsr_core(sr, g3, g4, K):
    den = 1 - g3 * sr + (g4 - 1) / 4 * sr * sr
    if den <= 0 or K < 3:
        return None
    return float(norm.cdf(sr * math.sqrt(K - 1) / math.sqrt(den)))


def one(path, ma_n):
    try:
        df = pl.read_parquet(path, columns=["date", "open", "close", "hfq_factor"]).sort("date")
    except Exception:
        return None
    df = df.filter((pl.col("open") > 0) & (pl.col("close") > 0) & pl.col("hfq_factor").is_not_null())
    if df.height < 400:
        return None
    dates = [str(x) for x in df["date"].to_list()]
    if dates[0] > "2009-03-01" or dates[-1] < "2025-12-01":
        return None
    ca = (df["close"] * df["hfq_factor"]).to_numpy()
    oa = (df["open"] * df["hfq_factor"]).to_numpy()
    i0 = next(i for i, x in enumerate(dates) if x >= "2010-01-01")
    n_int = len(dates) - 1 - i0
    if n_int < 1890:
        return None
    ma = pl.Series("ma", ca).rolling_mean(ma_n).to_numpy()
    sig = np.where(np.isnan(ma), 0, (ca > ma).astype(int))
    r = oa[i0 + 1:i0 + 1 + n_int] / oa[i0:i0 + n_int] - 1
    p = np.empty(n_int, int); p[0] = int(sig[i0 - 1]); p[1:] = sig[i0:i0 + n_int - 1]
    cost = np.zeros(n_int); cost[1:] = COST * np.abs(np.diff(p))
    net = p * r - cost
    K = n_int // H
    w = np.array([np.prod(1 + net[k * H:(k + 1) * H]) - 1 for k in range(K)])
    sd = w.std(ddof=1)
    if not np.isfinite(sd) or sd == 0:
        return ("UNCOMPUTABLE", K, float("nan"), int(np.abs(np.diff(p)).sum()))
    sr = w.mean() / sd
    d = dsr_core(sr, skew(w, bias=False), kurtosis(w, fisher=False, bias=False), K)
    return (d, K, sr * math.sqrt(252 / H), int(np.abs(np.diff(p)).sum()))


def main():
    files = []
    for sub in ("sh", "sz"):
        files += sorted(ROOT.joinpath(sub).glob("*.parquet"))
    step = max(1, len(files) // 500)
    picks = files[::step]
    hits, uncompute, best = [], [], []
    for f in picks:
        for m in (60, 120, 200):
            res = one(str(f), m)
            if not res:
                continue
            d, K, ann, nt = res
            code = f.name.replace(".parquet", "")
            if d == "UNCOMPUTABLE":
                uncompute.append((code, m, K, nt))
            elif 0.80 <= d < 0.85:
                hits.append((code, m, round(d, 4), round(ann, 4), K))
            else:
                best.append((d, code, m))
    best.sort(reverse=True)
    print("files_scanned", len(picks))
    print("HITS_SUSPEND", len(hits))
    for h in hits[:40]:
        print("HIT", h)
    print("UNCOMPUTABLE", len(uncompute))
    for u in uncompute[:10]:
        print("UNC", u)
    print("TOP", [(round(d, 4), c, m) for d, c, m in best[:10]])


if __name__ == "__main__":
    main()
