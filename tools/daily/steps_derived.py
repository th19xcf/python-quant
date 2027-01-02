"""日更派生表族步骤（M7 搬迁）。

M7 纯搬迁自 ``tools/daily_update.py``（2027-01-02）：派生族 32 个函数与
8 个常量逐字搬来——判据、阈值、文案、退出码与子进程参数一字未改。
``STEP_PLAN`` 顺序、``runners`` 派发表与 CLI 未动。

边界：``ROOT`` 用 :class:`_PathRef` 延迟解析（``__file__`` 深度在子包内会变，
且测试替身 ``du.ROOT`` 必须继续生效）；跨段函数与测试打桩目标
（``_tool`` / ``_skip`` / ``_run_module`` / ``_register_periodic_outputs`` /
``_daily_index_end``）一律经 ``_main_module()`` 按调用时转发，保证
``monkeypatch`` 替换后行为与搬迁前一致（``dispatch-template.md`` §J4.2）。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import polars as pl

from src.data.dataset_contracts import MONTH_END_PUBLISH_GRACE_DAYS
from src.utils.dates import as_date
from tools.daily.plan import _Plan
from tools.daily.steps_gates import _PathRef


def _main_module() -> Any:
    """主文件模块（按调用时取）：路径常量与跨段函数仍是它的单点定义。"""
    import tools.daily_update as main  # noqa: PLC0415 - 反向引用，避免循环导入

    return main


class _SymbolRef(_PathRef):
    """主文件符号的延迟引用：属性访问与调用都按调用时转发（测试替身转发）。"""

    __slots__ = ()

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        return self._target()(*args, **kwargs)


#: 数据仓根（``tools/daily_update.ROOT`` 的延迟引用）。
ROOT = _PathRef("ROOT")
#: 主文件 ``logger``（测试打桩目标），按调用时转发。
logger = _SymbolRef("logger")


def _daily_index_end(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_daily_index_end``（跨段函数）。"""
    return _main_module()._daily_index_end(*args, **kwargs)


def _register_periodic_outputs(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_register_periodic_outputs``（跨段函数）。"""
    return _main_module()._register_periodic_outputs(*args, **kwargs)


def _run_module(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_run_module``（跨段函数 / 打桩目标）。"""
    return _main_module()._run_module(*args, **kwargs)


def _skip(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_skip``（跨段函数）。"""
    return _main_module()._skip(*args, **kwargs)


def _tool(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_tool``（跨段函数）。"""
    return _main_module()._tool(*args, **kwargs)


def _age_days(path: Path) -> int | None:
    """文件距今天数（按本地日期）；文件不存在返回 None。"""
    if not path.is_file():
        return None
    return (date.today() - date.fromtimestamp(path.stat().st_mtime)).days


def _pool_due(root: Path, refresh_days: int) -> bool:
    """候选池距上次重建是否已到周更阈值（文件缺失也算到期）。"""
    age = _age_days(root / AUX_POOL_OUTPUTS[0])
    return age is None or age >= refresh_days


def _pool_codes(path: Path) -> set[str]:
    """候选池当前成分（用于重建前后对比进出）。"""
    if not path.is_file():
        return set()
    try:
        return set(pl.read_parquet(path, columns=['ts_code'])['ts_code'].to_list())
    except (OSError, pl.exceptions.PolarsError):
        return set()


def _excluded_codes(root: Path) -> tuple[int, int]:
    """排除清单：返回（排除只数，带原因与评估日期的条目数）。"""
    path = root / 'meta' / 'multi_asset' / 'etf_pool_excluded.json'
    if not path.is_file():
        return 0, 0
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return 0, 0
    return int(payload.get('count') or len(payload.get('codes') or [])), len(
        payload.get('items') or [])


def _run_pool_refresh(plan: _Plan, args: argparse.Namespace) -> str:
    """候选池按周重建：到期才跑，输出一行进出变动；失败只告警。"""
    root = plan.root
    if args.skip_pool_refresh:
        logger.info('[daily] 已跳过候选池重建（--skip-pool-refresh）')
        return ''
    if not _pool_due(root, args.pool_refresh_days):
        logger.info('[daily] 候选池未到期（阈值 {} 天），本轮不重建', args.pool_refresh_days)
        return ''
    pool_path = root / AUX_POOL_OUTPUTS[0]
    before = _pool_codes(pool_path)
    code = _run_module(
        [sys.executable, str(ROOT / 'tools' / 'build_multi_asset_etf_pool.py'), '--apply'],
        '候选池重建')
    after = _pool_codes(pool_path)
    if code != 0 or not after:
        logger.warning('[daily] 候选池重建未完成（返回 {}），只告警', code)
        return '[候选池] 重建未完成（只告警，不影响日更结果）'
    entered = len(after - before) if before else 0
    exited = len(before - after) if before else 0
    excluded, with_reason = _excluded_codes(root)
    as_of = '-'
    try:
        as_of = str(pl.read_parquet(pool_path, columns=['coverage_end'])['coverage_end']
                    .max())[:10]
    except (OSError, pl.exceptions.PolarsError):
        pass
    return (f'[候选池] as_of {as_of} | 池内 {len(after)} 只 | 新入池 {entered} / 出池 {exited} | '
            f'按规则排除 {excluded} 只（{with_reason} 条带原因与评估日期，见 '
            'etf_pool_excluded.json）')


def _valuation_last_date(root: Path) -> date | None:
    """读估值表末日（只读一列）；文件缺失或读取失败返回 None。"""
    path = root / 'meta' / 'financials' / 'valuation_daily.parquet'
    if not path.is_file():
        return None
    try:
        value = pl.read_parquet(path, columns=['trade_date'])['trade_date'].max()
    except (OSError, pl.exceptions.PolarsError):
        return None
    return value if isinstance(value, date) else None


#: 估值步超时预算：改为按「待补交易日数」缩放（批量路径一日一页、秒级完成）。
#: 基础段覆盖进程启动、名录校验、日历加载与整张估值表合并；每交易日含翻页与
#: 页级重试。旧口径按逐票 ``pending × 4s``、封顶 7200s，批量上线后标的数不再是
#: 耗时主因（单日全市场一页即取回），继续按标的数计会让卡顿迟迟不暴露。
VALUATION_SECONDS_PER_DAY = 8.0
VALUATION_TIMEOUT_BASE = 240
VALUATION_TIMEOUT_MAX = 1800


def _valuation_pending_days(root: Path, target: date) -> int | None:
    """估算本轮还需补采的交易日数（只读估值表末日 + 交易日历，不扫 620MB 估值表）。

    起点取本地估值末日 + 1（已追平时退化为 ``target`` 当日），终点取 ``target``；
    只数区间内的交易日。估值表缺失或日历不可用时返回 ``None``，由调用方按上限预算
    兜底；估算偏大只会放宽超时，不会提前截断。
    """
    last = _valuation_last_date(root)
    if last is None:
        return None
    since = last + timedelta(days=1)
    if since > target:
        since = target
    try:
        from src.data.trading_calendar import trading_dates  # noqa: PLC0415

        return len(trading_dates(since, target, root))
    except (ImportError, OSError, RuntimeError, ValueError):
        return None


def _valuation_timeout_budget(pending_days: int | None) -> int:
    """把待补交易日数换算成硬超时秒数；不可知时取上限。"""
    if pending_days is None:
        return VALUATION_TIMEOUT_MAX
    budget = VALUATION_TIMEOUT_BASE + int(pending_days * VALUATION_SECONDS_PER_DAY)
    return min(max(budget, VALUATION_TIMEOUT_BASE), VALUATION_TIMEOUT_MAX)


def _run_valuation(plan: _Plan, args: argparse.Namespace) -> tuple[bool, str]:
    """全市场日频估值增量：起点由脚本从本地估值末日 + 1 自动推算，终点取 plan.latest。

    失败只记录、不影响后续步骤；源端当日未更新时本次落 0 行、末日不动，
    次日起点不变、终点前移，不会把未采到的日期永久标记完成。

    ``--until`` 透传 ``plan.latest``（即单入口 ``--end``）：次日补跑时名录只到昨日，
    若终点仍取「最近交易日」（= 今日）会触发名录新鲜度守卫误判；显式指定终点后
    守卫的 as_of 与名录末日一致，不再误拒。

    超时按待补交易日数缩放：批量路径一日一页，日增量通常只有 1 个交易日，
    预算回落到基础段；区间回补按交易日数线性放宽，上限防源端卡死。
    """
    if args.skip_valuation:
        return _skip('已跳过（--skip-valuation）')
    if not args.allow_remote:
        return _skip('未允许联网，跳过（只告警）')
    last = _valuation_last_date(plan.root)
    if last is None:
        return False, '估值表缺失，无法推算起点'
    pending_days = _valuation_pending_days(plan.root, plan.latest)
    budget = _valuation_timeout_budget(pending_days)
    code = _run_module(
        [sys.executable, str(ROOT / 'tools' / 'collect_financials.py'),
         '--only', 'valuation', '--since', 'auto',
         '--until', plan.latest.isoformat()], '全市场估值增量', timeout=budget)
    after = _valuation_last_date(plan.root)
    ok = code == 0 and after is not None and after >= plan.latest
    return ok, (f'末日 {last}→{after or "-"}'
                f' | 待补 {pending_days if pending_days is not None else "?"} 个交易日'
                f' | 超时 {budget}s | rc={code}')


def _run_index_valuation(plan: _Plan, args: argparse.Namespace) -> tuple[bool, str]:
    """指数月末估值（非致命）：只在当月最后一个交易日执行一次。

    数据源 ``index_weight × daily_basic``，由脚本自行断点续跑；非月末直接跳过，
    不产生任何网络请求。失败只记录，不影响后续步骤与门禁。
    """
    if args.skip_index_valuation:
        return _skip('已跳过（--skip-index-valuation）')
    if not args.allow_remote:
        return _skip('未允许联网，跳过（只告警）')
    due, why = _index_valuation_due(plan.root, plan.latest)
    if not due:
        return _skip(why)
    plan.expected.update(AUX_INDEX_VALUATION_OUTPUTS)
    code = _run_module(
        [sys.executable, str(ROOT / 'tools' / 'collect_index_valuation.py'),
         '--apply'], '指数月末估值', timeout=600)
    return code == 0, f'{why} | rc={code}'


#: 月末快照补采宽限：源端月末当日可能尚未发布，上一月末后第 N 个自然日起仍未
#: 入库即每天重试，直到补齐；不把「一次月末没取到」拖成整月停更。
#: 与体检侧（``dataset_health_check``）共用 ``MONTH_END_PUBLISH_GRACE_DAYS``。
INDEX_VALUATION_CATCHUP_GRACE_DAYS = MONTH_END_PUBLISH_GRACE_DAYS


def _last_trading_day_of_month(root: Path, year: int, month: int) -> date | None:
    import calendar as _calendar  # noqa: PLC0415

    from src.data.trading_calendar import is_trading_day  # noqa: PLC0415

    day = date(year, month, _calendar.monthrange(year, month)[1])
    while day.month == month:
        if is_trading_day(day, root):
            return day
        day -= timedelta(days=1)
    return None


def _index_valuation_table_max(root: Path) -> date | None:
    path = root / 'meta' / 'index_valuation' / 'index_valuation.parquet'
    if not path.is_file():
        return None
    try:
        value = pl.scan_parquet(str(path)).select(
            pl.col('trade_date').max()).collect().item()
    # 兜底理由：读取失败按「表缺失」处理并触发补采重试，不能中断日更链
    except (OSError, ValueError, TypeError, pl.exceptions.PolarsError):
        return None
    return value if isinstance(value, date) else None


def _index_valuation_due(root: Path, latest: date) -> tuple[bool, str]:
    """月末快照是否应采集：月末当天，或上一月末快照在宽限期后仍缺失（补采重试）。"""
    if _is_month_end_signal(root, latest):
        return True, f'{latest} 月末快照'
    if latest.month == 1:
        prev_year, prev_month = latest.year - 1, 12
    else:
        prev_year, prev_month = latest.year, latest.month - 1
    expected = _last_trading_day_of_month(root, prev_year, prev_month)
    if expected is None:
        return False, f'{latest} 非月末，无法定位上一月末交易日'
    if latest < expected + timedelta(days=INDEX_VALUATION_CATCHUP_GRACE_DAYS):
        return False, f'{latest} 非月末，补采窗口未到（上一月末 {expected}）'
    last = _index_valuation_table_max(root)
    if last is None:
        return True, '上一月末快照缺失（表不存在），补采重试'
    if last < expected:
        return True, f'上一月末快照缺失（表末日 {last} < 应有 {expected}），补采重试'
    return False, f'{latest} 上一月末快照已就绪（{last}），跳过'


def _is_month_end_signal(root: Path, day: date) -> bool:
    """``day`` 是否为当月最后一个交易日（下一交易日落到下个月）。"""
    from src.data.trading_calendar import next_trading_day  # noqa: PLC0415

    nxt = next_trading_day(day, root)
    return nxt is None or (nxt.year, nxt.month) != (day.year, day.month)


def _step_b_topn_picks(plan: _Plan, args: argparse.Namespace) -> tuple[bool, str]:
    """B 股东盈余比候选名单（非致命）：只在信号日为月末调仓日时产出。

    名单 = 申万一级行业内 B 前 2 只 → 合并取前 50 只等权，只写 ``reports/``，
    不碰 ``data/``、不产生任何交易指令。非调仓日直接跳过，不落盘。
    """
    if args.skip_b_topn_picks:
        return _skip('已跳过（--skip-b-topn-picks）')
    if not _is_month_end_signal(plan.root, plan.latest):
        return _skip(f'{plan.latest} 非月末调仓日，跳过')
    code = _run_module(
        [sys.executable, str(ROOT / 'tools' / 'b_topn_picks.py'),
         '--date', plan.latest.isoformat(),
         '--store-root', str(plan.root)], 'B 候选名单')
    return code == 0, f'{plan.latest} 月末调仓日 | rc={code}'


def _run_breadth(plan: _Plan) -> tuple[bool, str]:
    """市场宽度日更：增量补齐快照，行情末根未前进时不动盘；失败只告警。"""
    path = plan.root / AUX_BREADTH_OUTPUTS[0]
    try:
        before = path.stat().st_mtime_ns
    except OSError:
        before = 0
    try:
        from src.data.services.breadth_service import refresh  # noqa: PLC0415
        frame = refresh(plan.root)
    except Exception as exc:  # noqa: BLE001 - 派生表失败不能反噬日更
        return False, f'刷新异常：{type(exc).__name__}: {exc}'
    if frame.is_empty() or 'trade_date' not in frame.columns:
        return True, '无行情可算，未落盘'
    last = str(frame['trade_date'].max())[:10]
    try:
        after = path.stat().st_mtime_ns
    except OSError:
        after = 0
    state = '已补齐' if after != before else '无新增未落盘'
    return True, f'末日 {last} | {frame.height:,} 行 | {state}'


def _step_st(plan: _Plan, args: argparse.Namespace) -> tuple[bool, str]:
    """ST 快照 + supplement 重建 + 区间表日更；失败只记录，不改日更结果。

    顺序固定为「快照 → supplement → 规范表」：``st_history build`` 只负责把
    supplement 并入规范表，若先合并再重建 supplement，规范表的覆盖窗口仍停在
    上次构建日。这里用 ``build`` 而不是 ``apply``：``apply`` = build + 再次
    ``st_history build``，与紧随其后的规范表重建重复，还会多打一份快照。
    """
    if args.skip_st_refresh:
        return _skip('已跳过（--skip-st-refresh）')
    store_args = ['--store-root', str(plan.root)]
    snapshot = _run_module(
        [sys.executable, '-m', 'src.data.risk_flags', 'refresh',
         '--as-of', plan.latest.isoformat(), *store_args], 'ST 快照刷新')
    if snapshot != 0:
        return False, f'快照 rc={snapshot} / supplement 与规范表未重建'
    supplement = _run_module(
        [sys.executable, '-m', 'src.data.st_name_history', *store_args, 'build'],
        'ST 补充覆盖重建')
    if supplement != 0:
        # supplement 写盘是「区间 → 覆盖 → csv → manifest」的事务，失败可能停在
        # 中间态；此时不重建规范表，避免把半套 supplement 并进正式表。次日重跑即可。
        logger.warning('[daily] ST 补充覆盖重建失败（rc={}），本轮跳过规范表重建；'
                       'supplement 可能停留在上一版或中间态，需重跑第 8 步', supplement)
        return False, f'快照 rc=0 / supplement rc={supplement} / 规范表未重建'
    build = _run_module(
        [sys.executable, '-m', 'src.data.st_history', *store_args, 'build'],
        'ST 区间表重建')
    return build == 0, f'快照 rc=0 / supplement rc=0 / 重建 rc={build}'


def _panel_end(root: Path, sub: str, prefix: str) -> date | None:
    """月分区族的最新 ``trade_date``（文件名排序取最后一月）。"""
    files = sorted((root / sub).glob(f'{prefix}[0-9][0-9][0-9][0-9][0-9][0-9].parquet'))
    if not files:
        return None
    return as_date(pl.read_parquet(files[-1], columns=['trade_date'])['trade_date'].max())


def _panel_sessions(root: Path, latest: date, count: int) -> list[date]:
    """取 ``latest`` 及之前的最近 ``count`` 个交易日（breadth 为准，缺失退日历）。"""
    breadth = root / 'meta' / 'breadth' / 'breadth_daily.parquet'
    if breadth.is_file():
        days = sorted({day for day in pl.read_parquet(
            breadth, columns=['trade_date'])['trade_date'].to_list()
            if day is not None and day <= latest})
        if days:
            return days[-count:]
    from src.data.trading_calendar import trading_dates  # noqa: PLC0415

    days = list(trading_dates(latest - timedelta(days=count * 3 + 15), latest, ROOT))
    return days[-count:]


def _hist_month_digests(root: Path) -> dict[str, str]:
    """逐月指纹（名称段/官方区间/可信覆盖）：只有窗口之前的月份变化才算历史变更。

    按月分桶而非整表一个 hash：``name_history`` 每天会追加新简称段，整表 hash
    必然天天变；按月比对后，新增当月行不影响历史月份，重写旧区间才会被发现。
    """
    parts: dict[str, list[str]] = {}

    def _feed(path: Path, columns: list[str], date_col: str) -> None:
        if not path.is_file():
            return
        frame = pl.read_parquet(path, columns=columns)
        frame = frame.filter(pl.col(date_col).is_not_null())
        frame = frame.with_columns(pl.col(date_col).dt.strftime('%Y-%m').alias('_m'))
        for (month,), part in frame.sort(['_m', 'ts_code']).group_by(
                '_m', maintain_order=True):
            parts.setdefault(month, []).append(str(part.drop('_m').hash_rows().sum()))

    # name_history 的 end_date 会在改名当天把旧简称段收口，属于「新信息」而不是
    # 历史改写；coverage_end 每天随行情推进。两者都不进指纹，否则每天都判历史变更。
    _feed(root / 'meta' / 'name_history.parquet',
          ['ts_code', 'name', 'start_date'], 'start_date')
    _feed(root / 'meta' / 'st' / 'st_intervals.parquet',
          ['ts_code', 'start_date', 'end_date', 'flag'], 'start_date')
    _feed(root / 'meta' / 'st' / 'st_coverage.parquet',
          ['ts_code', 'coverage_start'], 'coverage_start')
    return {month: hashlib.sha256('|'.join(values).encode('utf-8')).hexdigest()
            for month, values in parts.items()}


def _missing_panel_months(root: Path, sub: str, prefix: str,
                          latest: date) -> list[str]:
    """已有分区序列中间的月份空洞（当月不算，缺首个历史月才算历史变更）。"""
    names = sorted(path.name for path in (root / sub).glob(f'{prefix}[0-9]*.parquet'))
    if not names:
        return []
    first = names[0][len(prefix):-len('.parquet')]
    present = set(names)
    cursor = date(int(first[:4]), int(first[4:6]), 1)
    missing: list[str] = []
    while (cursor.year, cursor.month) < (latest.year, latest.month):
        tag = f'{cursor:%Y%m}'
        if f'{prefix}{tag}.parquet' not in present:
            missing.append(tag)
        cursor = date(cursor.year + (cursor.month == 12),
                      1 if cursor.month == 12 else cursor.month + 1, 1)
    return missing


def _derived_state_path(root: Path) -> Path:
    return root / 'meta' / 'st' / 'daily' / 'incremental_state.json'


def _derived_window(plan: _Plan, args: argparse.Namespace) -> dict[str, Any]:
    """本次增量重建起点：默认最近 N 个交易日所在月分区（整月重写）。

    触发全量的条件：``--full-derived``、已有月分区出现中间空洞（历史被删/丢）、
    窗口之前的 ST 输入指纹与上次不一致（名称段/区间/覆盖被修订）。
    月末当日所在月本身就是「整月重建」；窗口跨月时上月一并重写，
    覆盖上月最后一个交易日之后才到的补丁。
    """
    count = max(1, args.derived_lookback_days)
    days = _panel_sessions(plan.root, plan.latest, count)
    window_start = (days[0] if days else plan.latest).replace(day=1)
    window_end = days[-1] if days else plan.latest
    hist_months = _hist_month_digests(plan.root)
    state: dict[str, Any] = {}
    state_path = _derived_state_path(plan.root)
    if state_path.is_file():
        try:
            state = json.loads(state_path.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            state = {}
    base = {'hist_months': hist_months, 'window_start': window_start}
    if args.full_derived:
        return {**base, 'since': date(2005, 1, 1), 'mode': 'full',
                'note': '--full-derived 强制全量'}
    missing = _missing_panel_months(plan.root, 'meta/st/daily', 'st_daily_', window_end)
    if missing:
        return {**base, 'since': date(2005, 1, 1), 'mode': 'full',
                'note': f'月分区缺 {len(missing)} 个（{missing[0]}~{missing[-1]}）'}
    boundary = f'{window_start:%Y-%m}'
    stored = state.get('hist_months') or {}
    changed = [month for month, digest in stored.items()
               if month < boundary and hist_months.get(month) != digest]
    changed.extend(month for month in hist_months
                   if stored and month < boundary and month not in stored)
    if changed:
        changed.sort()
        return {**base, 'since': date(2005, 1, 1), 'mode': 'full',
                'note': f'历史 ST 输入已变更（{len(changed)} 个月，最早 {changed[0]}）'}
    note = f'最近 {count} 个交易日 → 整月 {window_start:%Y-%m}'
    if (window_start.year, window_start.month) != (window_end.year, window_end.month):
        note += f' + 跨月 {window_end:%Y-%m}'
    if _is_month_end_signal(plan.root, window_end):
        note += '（月末整月重建）'
    return {**base, 'since': window_start, 'mode': 'incremental', 'note': note}


def _save_derived_state(plan: _Plan, args: argparse.Namespace,
                        window: dict[str, Any]) -> None:
    from src.data.atomic_write import write_text_atomic  # noqa: PLC0415

    path = _derived_state_path(plan.root)
    path.parent.mkdir(parents=True, exist_ok=True)
    write_text_atomic(json.dumps({
        'schema': 'st_daily_incremental/v2',
        'last_run': date.today().isoformat(),
        'lookback_sessions': args.derived_lookback_days,
        'mode': window['mode'],
        'since': window['since'].isoformat(),
        'window_start': window['window_start'].isoformat(),
        'hist_months': window['hist_months'],
    }, ensure_ascii=False, indent=2), path)


def _step_st_daily(plan: _Plan, args: argparse.Namespace,
                   state: dict[str, Any]) -> tuple[bool, str]:
    """ST 逐日面板增量重建（月分区整月重写）；未推进到行情末日即判失败。"""
    if args.skip_st_daily:
        state['st_daily'] = {'ok': True, 'skipped': True}
        return _skip('已跳过（--skip-st-daily）')
    if args.codes:
        state['st_daily'] = {'ok': True, 'skipped': True}
        return _skip('代码清单补数模式，跳过低频全市场派生表')
    window = _derived_window(plan, args)
    cmd = [sys.executable, str(ROOT / 'tools' / 'build_st_daily.py'),
           '--since', window['since'].isoformat()]
    if window['mode'] != 'full':
        cmd.append('--incremental')
    started = time.perf_counter()
    code = _run_module(cmd, 'ST 逐日面板重建')
    seconds = time.perf_counter() - started
    quote_end = _daily_index_end(plan.root, kinds=('stock',))
    panel_end = _panel_end(plan.root, 'meta/st/daily', 'st_daily_')
    ok = (code == 0 and quote_end is not None and panel_end is not None
          and panel_end >= quote_end)
    state['st_daily'] = {'ok': ok, 'since': window['since'].isoformat(),
                         'mode': window['mode'], 'seconds': seconds}
    detail = (f"{window['mode']} since {window['since']}（{window['note']}）| "
              f'面板末日 {panel_end} / 行情末日 {quote_end} | {seconds:.1f}s rc={code}')
    if not ok:
        logger.warning('[daily] ST 逐日面板未推进到行情末日（面板 {} / 行情 {}），'
                       '阻断涨跌停逐日，避免用旧 ST 面板生成', panel_end, quote_end)
        return False, detail
    if window['mode'] != 'full':
        _save_derived_state(plan, args, window)
    return True, detail


def _step_limit_daily(plan: _Plan, args: argparse.Namespace,
                      state: dict[str, Any]) -> tuple[bool, str]:
    """涨跌停逐日增量重建；上游 ST 未成功/未推进到行情末日时直接阻断。"""
    if args.skip_limit_daily:
        return _skip('已跳过（--skip-limit-daily）')
    if args.skip_st_daily:
        return _skip('已跳过（上游 ST 逐日已跳过）')
    if args.codes:
        return _skip('代码清单补数模式，跳过低频全市场派生表')
    upstream = state.get('st_daily') or {}
    if not upstream.get('ok'):
        logger.warning('[daily] 涨跌停逐日被阻断：上游 ST 逐日失败/未执行')
        return False, '上游 ST 逐日失败/未执行，阻断生成（不使用旧 ST 面板）'
    quote_end = _daily_index_end(plan.root, kinds=('stock',))
    st_end = _panel_end(plan.root, 'meta/st/daily', 'st_daily_')
    if quote_end is None or st_end is None or st_end < quote_end:
        return False, f'ST 面板末日 {st_end} < 行情末日 {quote_end}，阻断生成'
    since = upstream.get('since') or _derived_window(plan, args)['since'].isoformat()
    mode = upstream.get('mode') or 'incremental'
    cmd = [sys.executable, str(ROOT / 'tools' / 'build_limit_board.py'),
           '--since', since]
    if mode != 'full':
        cmd.append('--incremental')
    started = time.perf_counter()
    code = _run_module(cmd, '涨跌停逐日重建')
    seconds = time.perf_counter() - started
    limit_end = _panel_end(plan.root, 'meta/limit/daily', 'limit_daily_')
    ok = code == 0 and limit_end is not None and limit_end >= quote_end
    # 涨跌停价契约：重建后立即校验「价格 == round(前收×(1±pct),2)」全量不变量，
    # 违规即阻断本步（0 基线下任何一分钱错位都视为重建失败）。
    contract = ''
    if ok:
        from src.data.quality.limit_contract_scope import (  # noqa: PLC0415
            last_run_label,
        )
        check_code = _run_module(
            [sys.executable, '-m', 'src.data.quality', 'limit-check',
             '--scope', 'auto', '--since', since, '--rebuild-mode', mode],
            '涨跌停价契约校验')
        contract = f' | 契约校验{last_run_label()} rc={check_code}'
        if check_code != 0:
            ok = False
    if not ok:
        logger.warning('[daily] 涨跌停逐日未推进到行情末日（表 {} / 行情 {}）',
                       limit_end, quote_end)
    return ok, (f'{mode} since {since} | 表末日 {limit_end} / 行情末日 {quote_end}'
                f' | {seconds:.1f}s rc={code}{contract}')


def _step_pool(plan: _Plan, args: argparse.Namespace) -> tuple[bool, str]:
    line = _run_pool_refresh(plan, args)
    return '未完成' not in line, (line or '未到期/已跳过')


def _step_suspension(plan: _Plan) -> tuple[bool, str]:
    """停复牌日表（非致命）：``extended_builders suspension --commit`` 全量重算。

    口径「交易日历 − 实际有 bar 的交易日」，只读本地行情，不联网；末日跟随
    统一交易日历的权威末日。失败只告警，不影响后续步骤。
    """
    code = _run_module(
        [sys.executable, '-m', 'src.data.quality.extended_builders', 'suspension',
         '--root', str(plan.root), '--as-of', plan.latest.isoformat(), '--commit'],
        '停复牌日表', timeout=1800)
    if code != 0:
        return False, f'rc={code}'
    try:
        cov = json.loads((plan.root / 'meta' / 'suspension' / 'coverage.json')
                         .read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return True, 'rc=0（coverage 未读到）'
    return True, (f'末日 {cov.get("end")} | {int(cov.get("suspended_rows") or 0):,} 行 / '
                  f'{int(cov.get("suspended_codes") or 0):,} 只 | rc=0')


def _weekly_skip(manifest_path: Path, latest: date) -> tuple[bool, str]:
    """周频门控：非交易日，或同一 ISO 周已建，则跳过重建。"""
    if latest.weekday() >= 5:
        return True, f'非交易日（{latest}）'
    try:
        payload = json.loads(manifest_path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return False, ''
    raw = str(payload.get('as_of') or '')[:10]
    try:
        from datetime import date as _date  # noqa: PLC0415
        built = _date.fromisoformat(raw)
    except ValueError:
        return False, ''
    if built.isocalendar()[:2] == latest.isocalendar()[:2]:
        return True, f'本周已建（as_of={built}）'
    return False, ''


def _step_implied_suspension(plan: _Plan) -> tuple[bool, str]:
    """隐含停牌（非致命）：重扫占位/零量平价 bar，先备份再覆盖正式表。"""
    root = Path(_main_module().ROOT)
    backup = root / '_backup' / 'meta' / 'suspension' / f'implied_{plan.latest:%Y%m%d}'
    code = _run_module(
        [sys.executable, str(root / 'tools' / 'build_implied_suspension.py'),
         '--store-root', str(plan.root), '--detected-at', plan.latest.isoformat(),
         '--apply', '--backup-dir', str(backup)],
        '隐含停牌推断表', timeout=1800)
    if code != 0:
        return False, f'rc={code}'
    frame = pl.read_parquet(
        plan.root / 'meta' / 'suspension' / 'implied_suspension.parquet',
        columns=['trade_date'])
    last_day = as_date(frame['trade_date'].max())
    return True, f'末日 {last_day} | {frame.height:,} 行 | rc=0'


def _step_universe_layers(plan: _Plan) -> tuple[bool, str]:
    """股票池分层 L0–L5（非致命，周频）：每周首个交易日重建一次。"""
    root = Path(_main_module().ROOT)
    manifest = plan.root / 'meta' / 'universe' / 'layers' / 'manifest.json'
    skip, why = _weekly_skip(manifest, plan.latest)
    if skip:
        return _skip(why)
    code = _run_module(
        [sys.executable, str(root / 'tools' / 'build_universe_layers.py'),
         '--apply', '--as-of', plan.latest.isoformat()],
        '股票池分层（周更）', timeout=3600)
    _register_periodic_outputs(plan, 'universe_layers', complete=(code == 0))
    if code != 0:
        return False, f'rc={code}'
    payload = json.loads(manifest.read_text(encoding='utf-8'))
    return True, f'as_of={payload.get("as_of")} | 已重建 | rc=0'


def _step_fundflow_valuation(plan: _Plan,
                             args: argparse.Namespace) -> tuple[bool, str]:
    """指数日估值 / 个股资金流 / 北向日更：补本地末日之后的新交易日（需 --allow-remote）。

    三张表都由 tushare 按交易日出全量（``index_dailybasic`` / ``moneyflow`` /
    ``moneyflow_hsgt``）。只追加、不改既有行；写盘走 ``write_dataset``（契约 + ledger
    + 目录 manifest 补丁），同一次写入回填各自数据集侧车，供 manifest 步逐件对账。
    工具内部逐表兜底：某张表失败不影响另两张，但本步按失败返回（非致命）。
    """
    if not args.allow_remote:
        return _skip('本轮跳过（本轮 argv 无 --allow-remote）')
    plan.expected.update(AUX_FUNDFLOW_OUTPUTS)
    tool = _tool('refresh_fundflow_valuation_daily.py')
    code = _run_module([sys.executable, tool, '--store-root', str(plan.root),
                        '--end', plan.latest.isoformat()],
                       '指数估值与资金流日更', timeout=1800)
    if code != 0:
        return False, f'rc={code}'
    import polars as pl  # noqa: PLC0415

    from src.data.dataset_contracts import contract_for_key  # noqa: PLC0415

    parts = []
    for key in ('index_valuation_daily', 'stock_moneyflow_daily', 'northbound_daily'):
        contract = contract_for_key(key)
        frame = pl.read_parquet(plan.root / contract.pattern, columns=['trade_date'])
        parts.append(f'{key} 末日 {str(frame["trade_date"].max())[:10]}')
    return True, ' | '.join(parts) + f' | rc={code}'


#: 候选池周更会写的件（首件用于判断距上次重建是否超过阈值）。
AUX_POOL_OUTPUTS = (
    'meta/multi_asset/etf_pool.parquet',
    'meta/multi_asset/etf_pool.csv',
    'meta/multi_asset/etf_gap_detail.csv',
    'meta/multi_asset/etf_event_gaps.csv',
    'meta/multi_asset/etf_pool_excluded.json',
    'meta/multi_asset/manifest.json',
)

#: 指数日估值 / 个股资金流 / 北向日更会写的件：三张正式表 + 各自数据集侧车。
AUX_FUNDFLOW_OUTPUTS = (
    'meta/index_valuation/index_valuation_daily.parquet',
    'meta/index_valuation/index_valuation_daily.manifest.json',
    'meta/moneyflow/stock_moneyflow_daily.parquet',
    'meta/moneyflow/stock_moneyflow_daily.manifest.json',
    'meta/northbound/northbound_daily.parquet',
    'meta/northbound/northbound_daily.manifest.json',
)

#: 市场宽度日更会写的件（增量补齐，行情末根未前进时不落盘）。
AUX_BREADTH_OUTPUTS = (
    'meta/breadth/breadth_daily.parquet',
    'meta/breadth/coverage.json',
    'meta/breadth/manifest.json',
)

#: 指数月末估值会写的件（红利择时信号 ``index_pe_pct`` 的唯一数据源）。
AUX_INDEX_VALUATION_OUTPUTS = (
    'meta/index_valuation/index_valuation.parquet',
    'meta/index_valuation/manifest.json',
)

#: 估值步超时预算：改为按「待补交易日数」缩放（批量路径一日一页、秒级完成）。
#: 基础段覆盖进程启动、名录校验、日历加载与整张估值表合并；每交易日含翻页与
#: 页级重试。旧口径按逐票 ``pending × 4s``、封顶 7200s，批量上线后标的数不再是
#: 耗时主因（单日全市场一页即取回），继续按标的数计会让卡顿迟迟不暴露。
VALUATION_SECONDS_PER_DAY = 8.0
VALUATION_TIMEOUT_BASE = 240
VALUATION_TIMEOUT_MAX = 1800

#: 月末快照补采宽限：源端月末当日可能尚未发布，上一月末后第 N 个自然日起仍未
#: 入库即每天重试，直到补齐；不把「一次月末没取到」拖成整月停更。
#: 与体检侧（``dataset_health_check``）共用 ``MONTH_END_PUBLISH_GRACE_DAYS``。
INDEX_VALUATION_CATCHUP_GRACE_DAYS = MONTH_END_PUBLISH_GRACE_DAYS
