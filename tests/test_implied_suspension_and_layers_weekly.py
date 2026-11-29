"""停牌推断判据扩展 + 分层周频门控的回归用例（2026-11-29）。"""

from __future__ import annotations

import json
from datetime import date

import polars as pl

from tools import build_implied_suspension as implied_mod
from tools import daily_update as daily_mod


def test_implied_scan_catches_zero_volume_flat_bar(tmp_path):
    """零量平价 bar（源端 2025-12-05 后的新占位形态）必须命中。"""
    folder = tmp_path / "quotes" / "fund" / "sz"
    folder.mkdir(parents=True)

    def write(code: str, high: float, close: float, volume, amount) -> None:
        pl.DataFrame(
            {
                "ts_code": [code],
                "date": [date(2026, 11, 27)],
                "open": [1.0],
                "high": [high],
                "low": [1.0],
                "close": [close],
                "volume": [volume],
                "amount": [amount],
            },
            schema_overrides={"date": pl.Date, "volume": pl.Float64, "amount": pl.Float64},
        ).write_parquet(folder / f"{code}.parquet")

    write("159999.SZ", 1.0, 1.0, 0.0, 0.0)      # 零量平价 → 命中
    write("159998.SZ", 1.02, 1.01, 0.0, 0.0)    # 零量但非平价 → 放行
    write("159997.SZ", 1.0, 1.0, None, None)    # 历史 NULL 占位 → 仍命中

    hits = implied_mod.scan_asset(tmp_path, "fund")
    reasons = dict(zip(hits["ts_code"].to_list(), hits["reason"].to_list(), strict=True))

    assert hits.height == 2
    assert "zero_volume_flat" in reasons["159999.SZ"]
    assert "volume_null" in reasons["159997.SZ"]
    assert "159998.SZ" not in reasons


def test_weekly_gate_skips_same_iso_week(tmp_path):
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"as_of": "2026-11-24"}), encoding="utf-8")
    skip, why = daily_mod._weekly_skip(manifest, date(2026, 11, 26))
    assert skip is True
    assert "本周已建" in why


def test_weekly_gate_rebuilds_in_new_week(tmp_path):
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"as_of": "2026-11-24"}), encoding="utf-8")
    skip, _ = daily_mod._weekly_skip(manifest, date(2026, 11, 30))
    assert skip is False


def test_weekly_gate_skips_weekend_and_missing_manifest(tmp_path):
    skip, why = daily_mod._weekly_skip(tmp_path / "missing.json", date(2026, 11, 29))
    assert skip is True
    assert "非交易日" in why
    # 缺 manifest（首次构建）不得被门控挡掉
    skip, _ = daily_mod._weekly_skip(tmp_path / "missing.json", date(2026, 11, 30))
    assert skip is False
