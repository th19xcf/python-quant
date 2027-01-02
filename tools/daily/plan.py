"""日更计划模型与续跑键（M4 搬迁）。

M4 纯搬迁自 ``tools/daily_update.py``（2027-01-02）：``_resume_step_keys`` 与
``_Plan`` 两个符号逐字搬来——续跑截断口径、字段顺序与默认值、注释一字未改；
M14（2027-01-02）再把 ``_build_plan`` 逐字搬入本模块（M4 时因它与 ``_Plan`` 同段
而暂留）；``STEP_PLAN`` 仍由 :mod:`tools.daily.stepspec` 单点持有，``runners`` 派发表
仍留在主文件。

边界：本模块只放「计划是什么」与「按计划切续跑键」两件纯计算，不持有任何跨步
状态，也不读写文件；执行体（``_run_apply``）与 CLI 仍由主文件按名调用。
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any

from src.data.local_store.paths import default_store_root
from src.data.local_store.store import LocalFactorStore, LocalQuoteStore
from tools.daily.stepspec import STEP_PLAN


def _resume_step_keys(resume_from: str, only: Sequence[str] = ()) -> tuple[str, ...]:
    """``--resume-from`` 的步骤集合：从该步起至 ``STEP_PLAN`` 末尾的顺序尾段。

    只按顺序截断、不做依赖裁剪：失败前已成功的上游步骤（排在目标步之前）全部
    跳过；排在目标步之后的步骤一律重跑——包括与目标步无数据依赖的分支，宁可
    多跑也不漏跑。``--only`` 同时给出时取交集。未知键由 ``main`` 先行拦截。
    """
    keys = [spec[0] for spec in STEP_PLAN]
    return tuple(key for key in keys[keys.index(resume_from):]
                 if not only or key in only)


@dataclass(frozen=True)
class _Plan:
    root: Path
    config: Any
    store: LocalQuoteStore
    factor_store: LocalFactorStore
    data_types: list[str]
    codes: set[str] | None
    latest: date
    coverage: dict[tuple[str, str], dict[str, Any]]
    gaps: list[dict[str, Any]]
    skipped: list[dict[str, Any]]
    inputs: dict[str, Any]
    expected: set[str]
    plan_quote: set[str]
    range_label: str
    marker_ts: float
    #: 期望写入集合里「该有却没有」的登记件（由周期步登记时记入，manifest 步判失败）。
    missing_expected: list[str] = field(default_factory=list)


def _main_module() -> Any:
    """主文件模块（按调用时取）：计划所需的覆盖率判据与写目标白名单仍是它的单点定义。"""
    import tools.daily_update as main  # noqa: PLC0415 - 反向引用，避免循环导入

    return main


def _build_plan(args: argparse.Namespace) -> _Plan:
    main = _main_module()
    root = Path(args.store_root) if args.store_root else Path(default_store_root())
    if not root.is_dir():
        raise SystemExit(f'local_store 根不存在：{root}')
    data_types = [item.strip() for item in args.data_types.split(',') if item.strip()]
    codes = main._load_codes(args)

    from src.utils.config import Config  # noqa: PLC0415

    config = Config()
    store = LocalQuoteStore(root)
    factor_store = LocalFactorStore(root, enabled=True)
    marker_ts = datetime.now().timestamp()

    coverage = main._coverage(root)
    latest = args.end
    if latest is None:
        if args.allow_remote and args.apply:
            from src.data.tencent.client import TencentClient  # noqa: PLC0415
            from src.data.tencent.daily_fill import resolve_latest_trade_date  # noqa: PLC0415

            latest = resolve_latest_trade_date(TencentClient())
        else:
            latest = main._latest_local(coverage)
    if latest is None:
        raise SystemExit('无法确定目标交易日：请显式给 --end，或加 --allow-remote 在 apply 时自动探测')

    gaps, skipped = main._plan_gaps(coverage, latest, data_types, codes, args.max_gap_days)
    inputs = main._input_set(coverage, codes=codes, data_types=data_types,
                        start=args.start, end=latest)
    expected = {store.quote_path(item['data_type'], item['ts_code']).relative_to(root).as_posix()
                for item in gaps}
    plan_quote = set(expected)
    for rel in list(expected):
        if not main._quote_sidecar_ledger_only():
            expected.add(Path(rel).with_suffix('.manifest.json').as_posix())
    expected.update(main.SIDE_OUTPUTS)
    expected.update(main.AUX_VALUATION_OUTPUTS)
    expected.update(main.AUX_DIVIDEND_OUTPUTS)
    expected.update(main.AUX_CODE_TABLE_OUTPUTS)
    expected.update(main.AUX_ETF_SHARE_OUTPUTS)
    expected |= main._aux_expected(root, args.basic_refresh_days, args.pool_refresh_days)
    if codes:
        # --codes 模式下 build 会无条件重写这些标的，属显式声明的写目标。
        known: dict[str, set[str]] = {}
        for (kind, code) in coverage:
            known.setdefault(code, set()).add(kind)
        for code in sorted(codes):
            for kind in sorted(known.get(code) or {'stock'}):
                rel = store.quote_path(kind, code).relative_to(root).as_posix()
                expected.add(rel)
                if not main._quote_sidecar_ledger_only():
                    expected.add(Path(rel).with_suffix('.manifest.json').as_posix())
                plan_quote.add(rel)

    return _Plan(root=root, config=config, store=store, factor_store=factor_store,
                 data_types=data_types, codes=codes, latest=latest,
                 coverage=coverage, gaps=gaps,
                 skipped=skipped, inputs=inputs, expected=expected,
                 plan_quote=plan_quote,
                 range_label=f'{(args.start or "全部")}~{latest}', marker_ts=marker_ts)
