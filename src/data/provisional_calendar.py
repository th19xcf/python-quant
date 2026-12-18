#!/usr/bin/env python3

r"""生成 provisional 临时交易日历（官方休市公告尚未发布时的过渡来源）。

为什么需要
==========
``official_future.parquet`` 的权威来源是交易所休市安排/行情接口；接口未更新时
未来段会直接断在当年年末，``trading_status`` 把次年的工作日全判「未覆盖」。
本模块在官方来源缺位时生成一份**显式标记 provisional** 的临时日历：

- 表内 ``provisional=true`` 且写 ``source`` 来源标识，与官方日历可区分；
- 无法确定的工作日写入 ``uncertain_dates``，读取端按休市处理，绝不默认成交易日；
- 官方来源一旦覆盖同一日期，``trading_calendar`` 自动让位给 official。

2027 年依据
===========
国务院办公厅已于 2026-11-05 公布《关于2027年部分节假日安排的通知》，逐日给出
七个节假日的放假调休日期；但截至 2026-12-06，上交所/深交所 2027 年年度休市
公告与 ``akshare.tool_trade_date_hist_sina`` 权威日历接口均尚未覆盖 2027
（接口实测 max=2026-12-31）。因此本文件把国务院通知日期落为 provisional，
待交易所公告/接口更新后由 ``tools/build_trading_calendar.py --apply`` 替换。

用法::

    .venv\\Scripts\\python.exe -m src.data.provisional_calendar --apply
    .venv\\Scripts\\python.exe -m src.data.provisional_calendar --check
"""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, cast

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.data.atomic_write import write_text_atomic  # noqa: E402
from src.data.local_store.paths import default_store_root  # noqa: E402
from src.data.trading_calendar import PROVISIONAL_FUTURE_REL  # noqa: E402
from src.utils.dates import as_date  # noqa: E402

DATASET = "provisional_future_trading_calendar"
SOURCE = "provisional:gov_cn_2027_notice"
SOURCE_RECORDS: tuple[dict[str, Any], ...] = (
    {
        "title": "国务院办公厅关于2027年部分节假日安排的通知",
        "publisher": "国务院办公厅",
        "published_at": "2026-11-05",
        "url": "http://cpc.people.com.cn/n1/2026/1106/c64387-40828788.html",
        "usage": "2027 年元旦/春节/清明/劳动节/端午/中秋/国庆放假调休日期（逐日）",
    },
    {
        "title": "休市安排（年度）",
        "publisher": "上海证券交易所",
        "published_at": None,
        "url": "https://www.sse.com.cn/disclosure/dealinstruc/closed/",
        "usage": "截至 2026-12-06 仅列 2026 年安排，2027 年公告未发布",
    },
)
NOTE = (
    "provisional 临时日历：来源为国务院办公厅 2027 年节假日安排，"
    "交易所 2027 年年度休市公告与权威日历接口尚未发布；"
    "官方来源覆盖同一日期后本文件自动失效，并由 official_future 替换。"
)
RULE = (
    "交易日 = 周一至周五 − 节假日休市窗口内的工作日；周末一律休市；"
    "国务院通知列出的周末调休上班日，交易所仍按周末休市。"
)

#: 2027 年节假日窗口（依据国务院办公厅 2026-11-05 通知逐条落表）。
#: ``makeup_workdays`` 是通知里的周末上班日，交易所仍休市，故不进入交易日。
HOLIDAYS_2027: tuple[dict[str, Any], ...] = (
    {"name": "元旦", "start": "2027-01-01", "end": "2027-01-03", "makeup_workdays": ()},
    {
        "name": "春节",
        "start": "2027-02-05",
        "end": "2027-02-13",
        "makeup_workdays": ("2027-01-31", "2027-02-14"),
    },
    {
        "name": "清明节",
        "start": "2027-04-03",
        "end": "2027-04-05",
        "makeup_workdays": (),
    },
    {
        "name": "劳动节",
        "start": "2027-05-01",
        "end": "2027-05-05",
        "makeup_workdays": ("2027-05-08",),
    },
    {
        "name": "端午节",
        "start": "2027-06-09",
        "end": "2027-06-09",
        "makeup_workdays": (),
    },
    {
        "name": "中秋节",
        "start": "2027-09-15",
        "end": "2027-09-15",
        "makeup_workdays": (),
    },
    {
        "name": "国庆节",
        "start": "2027-10-01",
        "end": "2027-10-07",
        "makeup_workdays": ("2027-09-26", "2027-10-09"),
    },
)


def _iter_days(start: date, end: date) -> list[date]:
    out: list[date] = []
    cursor = start
    while cursor <= end:
        out.append(cursor)
        cursor += timedelta(days=1)
    return out


def build_payload(
    year: int = 2027, *, generated_at: str | None = None
) -> dict[str, Any]:
    """按节假日窗口生成 provisional 日历 payload（逐日、可复现）。"""
    if year != 2027:
        raise ValueError(f"仅内置 2027 年节假日窗口，收到 year={year}")

    holidays: list[dict[str, Any]] = []
    closed: set[date] = set()
    makeup: set[date] = set()
    for item in HOLIDAYS_2027:
        # 内置节假日窗口为合法 ISO 文本；strict=True 保持原 date.fromisoformat 的抛错语义
        start = cast(date, as_date(item["start"], strict=True))
        end = cast(date, as_date(item["end"], strict=True))
        days = _iter_days(start, end)
        closed_weekdays = [d for d in days if d.weekday() < 5]
        closed.update(closed_weekdays)
        makeup.update(
            cast(date, as_date(d, strict=True)) for d in item["makeup_workdays"]
        )
        holidays.append(
            {
                "name": item["name"],
                "start": start.isoformat(),
                "end": end.isoformat(),
                "closed_weekdays": [d.isoformat() for d in closed_weekdays],
                "makeup_workdays": list(item["makeup_workdays"]),
            }
        )

    first, last = date(year, 1, 1), date(year, 12, 31)
    trading = [
        d for d in _iter_days(first, last) if d.weekday() < 5 and d not in closed
    ]
    uncertain: list[dict[str, str]] = []

    payload: dict[str, Any] = {
        "dataset": DATASET,
        "provisional": True,
        "year": year,
        "source": SOURCE,
        "source_title": SOURCE_RECORDS[0]["title"],
        "source_url": SOURCE_RECORDS[0]["url"],
        "published_at": SOURCE_RECORDS[0]["published_at"],
        "generated_at": (
            generated_at or datetime.now().replace(microsecond=0).isoformat()
        ),
        "sources": [dict(item) for item in SOURCE_RECORDS],
        "rule": RULE,
        "note": NOTE,
        "holidays": holidays,
        "trading_day_count": len(trading),
        "trading_dates": [d.isoformat() for d in trading],
        "uncertain_dates": uncertain,
        "makeup_workdays": sorted(d.isoformat() for d in makeup),
    }
    _validate(payload)
    return payload


def _validate(payload: dict[str, Any]) -> None:
    """落盘前自检：标记、年份、工作日、互斥、数量守恒。"""
    if payload.get("provisional") is not True:
        raise ValueError("provisional 标记缺失")
    if not str(payload.get("source") or "").startswith("provisional:"):
        raise ValueError("source 必须带 provisional: 前缀")
    year = int(payload["year"])
    trading = {cast(date, as_date(d, strict=True)) for d in payload["trading_dates"]}
    uncertain = {
        cast(date, as_date(d["date"], strict=True))
        for d in payload.get("uncertain_dates") or []
        if isinstance(d, dict) and d.get("date")
    }
    if not trading:
        raise ValueError("trading_dates 为空")
    if any(d.year != year or d.weekday() >= 5 for d in trading):
        raise ValueError("trading_dates 含非本年或周末日期")
    if trading & uncertain:
        raise ValueError("trading_dates 与 uncertain_dates 重叠")
    expected = len(
        [d for d in _iter_days(date(year, 1, 1), date(year, 12, 31)) if d.weekday() < 5]
    )
    closed = expected - len(trading) - len(uncertain)
    if closed <= 0:
        raise ValueError("节假日剔除数为 0，检查节假日窗口")


def _target(root: Path) -> Path:
    return root / PROVISIONAL_FUTURE_REL


def _backup(path: Path) -> Path:
    backup_dir = ROOT / "_backup" / "trading_calendar"
    backup_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    backup = backup_dir / f"{path.stem}.{stamp}{path.suffix}"
    index = 1
    while backup.exists():
        backup = backup_dir / f"{path.stem}.{stamp}_{index}{path.suffix}"
        index += 1
    shutil.copy2(path, backup)
    return backup


def write_payload(
    payload: dict[str, Any], root: Path | str, *, apply: bool = False
) -> bool:
    """校验后原子写入；内容一致时跳过（幂等）。返回是否发生变化。"""
    _validate(payload)
    target = _target(Path(root))
    text = json.dumps(payload, ensure_ascii=False, indent=2) + "\n"
    if target.is_file() and target.read_text(encoding="utf-8") == text:
        print("内容一致，跳过写入（幂等）")
        return False
    print(f"provisional 交易日: {payload['trading_day_count']}")
    print(f"无法确定日期:      {len(payload['uncertain_dates'])}")
    print(
        f"覆盖区间:          {payload['trading_dates'][0]} → "
        f"{payload['trading_dates'][-1]}"
    )
    print(f"目标:              {target}")
    if not apply:
        print("dry-run：未写盘（加 --apply 执行）")
        return False
    if target.is_file():
        print(f"原文件已备份: {_backup(target)}")
    write_text_atomic(text, target)
    return True


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="生成 provisional 临时交易日历")
    parser.add_argument("--store-root", default=None, help="本地列存根目录")
    parser.add_argument("--year", type=int, default=2027, help="年份（默认 2027）")
    parser.add_argument("--fetched-at", default="", help="generated_at（默认当前时间）")
    parser.add_argument("--apply", action="store_true", help="真正写盘")
    parser.add_argument(
        "--check", action="store_true", help="与现有文件比对，不一致返回 1"
    )
    args = parser.parse_args(argv)

    root = Path(args.store_root) if args.store_root else default_store_root()
    payload = build_payload(args.year, generated_at=args.fetched_at or None)
    target = _target(root)
    if args.check:
        if not target.is_file():
            print("--check: 现有文件不存在")
            return 1
        existing = json.loads(target.read_text(encoding="utf-8"))
        return 0 if existing == payload else 1
    write_payload(payload, root, apply=args.apply)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
