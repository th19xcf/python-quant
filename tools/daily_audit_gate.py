"""日更两道数值门禁：双跑（隔离重算逐行比对）与对账（表 ↔ 登记/上游索引）。

由来（2026-12-22）：近期静默错误都是「跑完不报错」——``st_intervals`` 25 条倒置区间、
``execution_ladder`` 失败率恒 0.0、``rebalances`` 口径按标的放大 71 倍，日更全程绿灯。
现有步骤只断言「执行成功」，没有任何一步对「结果是否正确」负责。本模块补两道闸门，
接入 ``tools/daily_update.py`` 的只读收尾段，critical、失败即非零退出。

两种模式（配置 ``config/daily_audit_gates.json``）::

    --mode double-run   对配置里的核心表在**隔离临时目录**重算一次，与正式产物做
                        规范化行内容哈希比对。只读 ``data/``（日线行情另读通达信源
                        ``.day``），重算产物只落 ``work/_scratch/`` 临时目录（结束后
                        删除），不改写任何已入库数据。按标的拆成上万个小文件的表用
                        ``aggregate=true``：先按 keys 取两侧交集，再整体做一次行哈希。
    --mode reconcile    对核心表与「写入期登记（manifest rows）」+「上游覆盖索引
                        （meta/daily_index.parquet）」+「结构不变量」核对行数、标的数、
                        日期覆盖首尾；差异按「表 + 行样本」落到具体位置。

当前覆盖（2026-12-22 扩到其余核心表）::

    double-run  st_intervals（ST 区间）/ limit_daily（涨跌停逐日）/
                quotes_daily（个股日线行情，最近 20 个交易日、全标的）/
                stock_dividend（分红派生列，官方 derive_total_dividend 派生链）
    reconcile   limit_daily / suspension_daily / st_intervals /
                stock_dividend（行数+标的+主键）/ etf_share_daily（指数/ETF 份额：
                无本地可重算源，故用对账而非伪造双跑）

阈值口径（不允许拍脑袋定数，见配置文件 ``basis``）::

    ① 结构恒等：派生表一行 = 上游一条 bar；区间起点不得晚于终点；主键唯一——容差恒为 0；
    ② 写入期登记：manifest 里 rows / date_range 是落盘那一刻登记的同一个值；
    ③ 登记过的源端发布节奏：``source_lag_trading_days``（如 tushare 份额 T+1 发布），
       只在 basis 写明实测依据时使用，落后超过登记天数同样判红；
    ④ 末日落后只能区分两种原因：落后于上游覆盖末日 = 我方少算（红）；等于上游
       末日但落后目标交易日 = 源端未发布（记录，不红）。

判定口径::

    - 表缺失 / 空表 / 配置为空一律 ``fail``（分母为 0 不算 pass）；
    - 双跑与对账任一表 fail 即整体 rc=1；``unknown`` 不参与放行；
    - 汇总 JSON 的 ``results[]`` 逐表带 ``status`` / ``detail`` / ``samples`` / ``seconds``。

用法::

    .venv\\Scripts\\python.exe tools/daily_audit_gate.py --mode double-run --json
    .venv\\Scripts\\python.exe tools/daily_audit_gate.py --mode reconcile --target 2026-12-22
"""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import sys
import tempfile
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime
from pathlib import Path
from typing import Any, Callable, cast

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_STORE = ROOT / 'data' / 'local_store'
DEFAULT_CONFIG = ROOT / 'config' / 'daily_audit_gates.json'


# ----------------------------------------------------------------------
# 规范化行内容哈希
# ----------------------------------------------------------------------
def _cell(value: Any, round_decimals: int | None = None) -> str:
    """单元格规范化为稳定字符串（None / 布尔 / 日期 / 浮点各自固定写法）。

    ``round_decimals`` 只作用于浮点：把 IEEE754 表示噪声（float32 宽化、
    历史修补行留下的 1e-8 级尾差）归一成同一写法。它不是业务容差——舍入位数
    由各表 ``basis`` 说明，且远细于字段实际精度。
    """
    if value is None:
        return r'\N'
    if isinstance(value, bool):
        return '1' if value else '0'
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, float):
        if value != value:
            return 'NaN'
        return repr(round(value, round_decimals) if round_decimals is not None
                    else value)
    return str(value)


def _row_strings(frame: pl.DataFrame, columns: list[str],
                 round_decimals: int | None = None) -> list[str]:
    """按列集合逐行规范化；行序不参与比较（比对前排序）。"""
    return ['|'.join(_cell(value, round_decimals) for value in row)
            for row in frame.select(columns).iter_rows()]


def frame_digest(frame: pl.DataFrame, columns: list[str],
                 round_decimals: int | None = None) -> str:
    """规范化行内容哈希：列集合固定 + 行内容排序后取 SHA256（行序无关）。"""
    digest = hashlib.sha256()
    for line in sorted(_row_strings(frame, columns, round_decimals)):
        digest.update(line.encode('utf-8'))
        digest.update(b'\n')
    return digest.hexdigest()


def compare_frames(stored: pl.DataFrame, recomputed: pl.DataFrame,
                   columns: list[str], keys: list[str] | None = None,
                   round_decimals: int | None = None) -> dict[str, Any]:
    """逐行多重集比对：返回两侧行数、差异行数与可读样本（按 keys 排序）。"""
    left = Counter(_row_strings(stored, columns, round_decimals))
    right = Counter(_row_strings(recomputed, columns, round_decimals))
    only_stored = left - right
    only_recomputed = right - left
    order = [columns.index(key) for key in (keys or []) if key in columns]

    def _sample(counter: Counter[str], column_names: list[str]) -> list[str]:
        rows = sorted(counter.elements(),
                      key=lambda line: [line.split('|')[index] for index in order]
                      if order else line)
        return rows[:3]

    names = list(columns)
    return {
        'stored_rows': sum(left.values()),
        'recomputed_rows': sum(right.values()),
        'diff_rows': sum(only_stored.values()) + sum(only_recomputed.values()),
        'only_stored': sum(only_stored.values()),
        'only_recomputed': sum(only_recomputed.values()),
        'samples_only_stored': [dict(zip(names, line.split('|'), strict=False))
                                for line in _sample(only_stored, names)],
        'samples_only_recomputed': [dict(zip(names, line.split('|'), strict=False))
                                    for line in _sample(only_recomputed, names)],
    }


# ----------------------------------------------------------------------
# 读表
# ----------------------------------------------------------------------
def _store_paths(root: Path, rel: str) -> list[Path]:
    path = root / rel
    if path.is_dir():
        return sorted(path.glob('*.parquet'))
    return [path] if path.is_file() else []


def load_stored_frame(root: Path, rel: str, *,
                      date_column: str | None = None,
                      date_min: date | None = None,
                      date_max: date | None = None) -> pl.DataFrame:
    """按相对路径读正式产物（单文件或目录下全部分区），可按日期窗口裁剪。"""
    files = _store_paths(root, rel)
    if not files:
        raise FileNotFoundError(f'正式产物不存在：{rel}')
    frame = pl.concat([pl.read_parquet(item) for item in files],
                      how='diagonal_relaxed')
    if date_column and (date_min or date_max):
        column = pl.col(date_column)
        if date_min is not None:
            frame = frame.filter(column >= pl.lit(date_min))
        if date_max is not None:
            frame = frame.filter(column <= pl.lit(date_max))
    return frame


def _as_date(value: Any) -> date | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


def _date_bounds(frame: pl.DataFrame, column: str) -> tuple[date | None, date | None]:
    if frame.height == 0 or column not in frame.columns:
        return None, None
    series = frame.select(pl.col(column).min().alias('low'),
                          pl.col(column).max().alias('high')).row(0)
    return _as_date(series[0]), _as_date(series[1])


# ----------------------------------------------------------------------
# 双跑：重算适配器（只读 data/，只写临时目录）
# ----------------------------------------------------------------------
def _st_as_of(root: Path) -> date | None:
    """ST 区间重建的确定性 as_of：正式表覆盖窗口的最大 coverage_end。

    生产侧 ``src.data.st_history build`` 用 ``date.today()``；同一交易日重算时
    两者相等；用覆盖末日而不是运行时刻，避免跨零点重跑把开区间终点推成新的一天。
    """
    path = root / 'meta' / 'st' / 'st_coverage.parquet'
    if not path.is_file():
        return None
    frame = pl.read_parquet(path, columns=['coverage_end'])
    if frame.height == 0:
        return None
    return _as_date(frame.select(pl.col('coverage_end').max()).item())


def _recompute_st_intervals(root: Path, tmp: Path, spec: dict[str, Any]
                           ) -> dict[str, pl.DataFrame]:
    """``build_store(output_dir=tmp)`` 重算；写入闸门按「独立写入」显式放行到临时目录。

    ``write_dataset`` 的写入闸门要求调度令牌；本重算的落点是系统临时目录（不是
    ``data/``），故用 ``QUANT_ALLOW_STANDALONE`` 显式放行并留下理由，重算结束即还原。
    """
    import os  # noqa: PLC0415 - 仅重算期间改环境

    from src.data.st_history import build_store  # noqa: PLC0415 - 重算时才导入

    as_of = _st_as_of(root)
    previous = {name: os.environ.get(name)
                for name in ('QUANT_ALLOW_STANDALONE', 'QUANT_STANDALONE_REASON')}
    os.environ['QUANT_ALLOW_STANDALONE'] = '1'
    os.environ['QUANT_STANDALONE_REASON'] = '双跑门禁隔离重算（只写系统临时目录，不碰 data/）'
    try:
        build_store(root, output_dir=tmp, as_of=as_of)
    finally:
        for name, value in previous.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value
    return {rel: pl.read_parquet(tmp / rel) for rel in spec['outputs']}


def _recompute_limit_daily(root: Path, tmp: Path, spec: dict[str, Any]
                          ) -> dict[str, pl.DataFrame]:
    """用 ``limit_board.build()`` 落盘前的同一口径重算最近 N 个交易日。

    ``build()`` = ``_prepare`` → （可选按代码过滤）→ ``_apply_marks`` → 按 trade_date
    过滤排序 → 写月分区；重算复刻这条链但不写 store，产物落临时目录后再比对。
    """
    from src.data import limit_board as lb  # noqa: PLC0415 - 重算时才导入

    sessions = lb._sessions(root)
    if not sessions:
        raise RuntimeError('交易日历为空，无法确定重算窗口')
    window = int(spec.get('window_trading_days') or 20)
    start = sessions[-window] if len(sessions) >= window else sessions[0]
    frame, counters = lb._prepare(root, start, sessions[-1])
    marks = lb._apply_marks(frame, counters)
    marks = marks.filter(pl.col('trade_date') >= start) \
        .sort(['trade_date', 'ts_code'])
    out = tmp / 'limit_daily.parquet'
    out.parent.mkdir(parents=True, exist_ok=True)
    marks.write_parquet(out)
    return {spec['outputs'][0]: pl.read_parquet(out)}


def _sessions_of(root: Path) -> list[date]:
    """真实交易日序列（唯一来源 ``src.data.limit_board._sessions``：breadth 优先、
    缺失退回行情日期），供各重算窗口与源端滞后判据共用，不另写第二份日历。"""
    from src.data.limit_board import _sessions  # noqa: PLC0415 - 重算时才导入

    return _sessions(root)


def _tdx_root() -> Path:
    """通达信 lday 根目录（与 ``daily_update`` / ``build`` 同一个配置键）。"""
    from src.utils.config import Config  # noqa: PLC0415 - 重算时才导入

    raw = str(getattr(getattr(Config(), 'data', None), 'tdx_data_path', '') or '')
    if not raw:
        raise RuntimeError('配置缺 data.tdx_data_path，无法重算日线行情')
    return Path(raw)


def _recompute_quotes_daily(root: Path, tmp: Path, spec: dict[str, Any]
                           ) -> tuple[dict[str, pl.DataFrame], dict[str, Any]]:
    """个股日线行情：用 ``build.build_frame`` 重算最近 N 个交易日并逐票比对。

    口径链与生产写盘同一份代码：``build_frame``（源 ``.day`` → 因子快照 →
    派生列 → ``_normalize_kline``）→ ``filter_intraday_rows`` →
    ``filter_nontrading_rows``；差异只在「窗口起点之前不需要重算遍」这一点，
    故 ``max_days = window + 4`` 只取文件尾部若干条记录（``parse_day_file`` 的
    既有参数），窗口内每行的前收仍由紧邻的上一交易日算出，与全量构建逐值相同。
    重算只读 ``data/`` 与通达信源文件，不写任何库内文件。

    第二条返回值是**覆盖封口**：对每个源 ``.day`` 逐只给出「窗口内有无可比数据」
    的分类与可核对依据（源端末根日期 vs 窗口起点 / 覆盖索引末日），把「没比到」
    拆成「合法剔除」与「真缺失」，明细见配置 basis。
    """
    from src.data.local_store.build import build_frame, discover_local_files  # noqa: PLC0415
    from src.data.local_store.session_guard import (  # noqa: PLC0415
        filter_intraday_rows,
        filter_nontrading_rows,
        should_skip_today,
        store_calendar_dates,
    )
    from src.data.local_store.store import (  # noqa: PLC0415
        LocalFactorStore,
        LocalQuoteStore,
    )
    from src.data.sources.base import DataSourceBase  # noqa: PLC0415
    from src.data.tdx_day_parser import read_first_last_trade_date  # noqa: PLC0415

    data_type = str(spec.get('data_type') or 'stock')
    window = int(spec.get('window_trading_days') or 20)
    sessions = _sessions_of(root)
    if not sessions:
        raise RuntimeError('交易日历为空，无法确定重算窗口')
    start = sessions[-window] if len(sessions) >= window else sessions[0]
    tdx = _tdx_root()
    if not tdx.is_dir():
        raise FileNotFoundError(f'通达信目录不存在：{tdx}')
    targets = discover_local_files(tdx, data_type)
    if not targets:
        raise RuntimeError(f'通达信 {tdx} 下没有 {data_type} 源文件')
    quote_store = LocalQuoteStore(root)
    factor_store = LocalFactorStore(root, enabled=True)
    calendar_dates = store_calendar_dates(root)
    max_days = window + 4
    guard_active = should_skip_today()
    today = date.today()
    index_path = root / 'meta' / 'daily_index.parquet'
    if not index_path.is_file():
        raise FileNotFoundError('缺少覆盖索引 meta/daily_index.parquet，无法判定缺失')
    index = pl.read_parquet(index_path, columns=['ts_code', 'data_type', 'end'])
    store_ends = {str(row['ts_code']): _as_date(row['end'])
                  for row in index.filter(pl.col('data_type') == data_type)
                  .iter_rows(named=True)}

    def _one(item: tuple[str, str, Path]) -> dict[str, Any]:
        kind, ts_code, path = item
        src_last = _as_date(read_first_last_trade_date(path)[1])
        store_end = store_ends.get(ts_code)
        frame = build_frame(kind, ts_code, path, factor_store, max_days=max_days)
        if not frame.is_empty():
            frame = filter_intraday_rows(frame, force=False)
            frame = filter_nontrading_rows(frame, calendar_dates)[0]
            frame = frame.filter(pl.col('date') >= start)
            # 写盘收尾同一步：新上市标的的首行没有前一日，正式表里 pre_close /
            # change / pct_chg 是 0.0（_rebuild_target 对 stock/index 调本函数）。
            frame = DataSourceBase._fill_derived_nulls(frame)
        # 分类只按可核对的两侧日期：源端 .day 末根（首尾各读 32 字节）与覆盖索引
        # 末日（build 判 stale 用的同一份登记）。不看代码清单，不做白名单。
        if src_last is None:
            reason = 'empty_source'
        elif src_last < start:
            reason = 'source_stopped'
        elif guard_active and src_last == today:
            reason = 'today_unsettled'
        elif store_end is None or store_end < src_last:
            reason = 'missing'
        else:
            reason = 'compared'
        rel = None
        if not frame.is_empty():
            rel = quote_store.quote_path(kind, ts_code).relative_to(root).as_posix()
        return {'ts_code': ts_code, 'src_last': src_last, 'store_end': store_end,
                'reason': reason, 'rel': rel, 'frame': frame if rel else None}

    workers = int(spec.get('workers') or 8)
    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        rows = list(pool.map(_one, targets))
    frames = {row['rel']: row['frame'] for row in rows if row['rel']}
    counts = Counter(row['reason'] for row in rows)
    missing = [row for row in rows if row['reason'] == 'missing']
    samples = [f'{row["ts_code"]}|源端末根={row["src_last"]}|正式件末日={row["store_end"]}'
               for row in missing[:5]]
    failures: list[str] = []
    if missing:
        failures.append(
            f'真缺失 {len(missing)} 只：源端 .day 末根不早于窗口起点 {start}，'
            f'但正式件未登记或末日落后源端；样本 ' + '；'.join(samples))
    report = {
        'window': [start.isoformat(), sessions[-1].isoformat()],
        'source_codes': len(rows),
        'compared_codes': counts.get('compared', 0),
        'missing_codes': len(missing),
        'missing_samples': samples,
        'excluded': {name: counts.get(name, 0) for name in
                     ('empty_source', 'source_stopped', 'today_unsettled')},
        'failures': failures,
    }
    return frames, report


def _recompute_stock_dividend(root: Path, tmp: Path, spec: dict[str, Any]
                             ) -> dict[str, pl.DataFrame]:
    """个股分红派生列：重跑官方 ``derive_total_dividend`` 的 derive + apply_changes。

    输入只有表内基础列（原始 ``cash_div`` / ``*_fix`` / ``no_ex_rights``）与
    股本区间事实 ``meta/factors/stock_shares.parquet``，无随机项、无远端调用。
    ``apply_changes`` 的官方语义是「只替换受影响行的派生列，未受影响行原样写回
    存量值」，故重算结果与正式表在未受影响行上按定义相等；可比对覆盖面 =
    受影响行（有效层 ``cash_div_fix`` 覆盖原始值的行），基础列被改动会把该行
    推入受影响集合，从而在比对里现形。
    """
    from tools.derive_total_dividend import (  # noqa: PLC0415 - 重算时才导入
        affected_rows,
        apply_changes,
        derive,
        load_shares,
    )

    table = root / str(spec['outputs'][0])
    stored = pl.read_parquet(table)
    shares = load_shares(root / str(spec.get('shares')
                                     or 'meta/factors/stock_shares.parquet'))
    affected = affected_rows(stored)
    recomputed = apply_changes(stored, derive(stored, shares), affected)
    return {str(spec['outputs'][0]): recomputed}


ADAPTERS: dict[str, Callable[
    [Path, Path, dict[str, Any]],
    dict[str, pl.DataFrame] | tuple[dict[str, pl.DataFrame], dict[str, Any]]]] = {
    'st_intervals': _recompute_st_intervals,
    'limit_daily': _recompute_limit_daily,
    'quotes_daily': _recompute_quotes_daily,
    'stock_dividend': _recompute_stock_dividend,
}


def _scratch_root(table: str) -> Path:
    """隔离临时目录：``work/_scratch/``（``/work/*`` 已被 .gitignore 忽略）。

    不放系统 ``%TEMP%``：那条路径在受限执行环境里常被拒写（实测
    ``PermissionError: os error 5``），而重算失败会把门禁判红。只写本目录、
    结束即整目录删除，不碰 ``data/``。
    """
    base = ROOT / 'work' / '_scratch'
    base.mkdir(parents=True, exist_ok=True)
    return Path(tempfile.mkdtemp(prefix=f'double_run_{table}_', dir=str(base)))


def _compare_one(root: Path, rel: str, frame: pl.DataFrame, spec: dict[str, Any],
                 item: dict[str, Any], failures: list[str]) -> None:
    """单件比对（单文件 / 目录 / 逐票文件共用）：行哈希 + 差异样本落 item。"""
    date_column = spec.get('date_column')
    low, high = _date_bounds(frame, date_column) if date_column else (None, None)
    stored = load_stored_frame(root, rel, date_column=date_column,
                               date_min=low, date_max=high)
    columns = list(frame.columns)
    ignored = [name for name in (spec.get('ignore_columns') or [])
               if name in columns]
    columns = [name for name in columns if name not in ignored]
    missing = [name for name in columns if name not in stored.columns]
    if missing:
        failures.append(f'{rel} 正式产物缺列 {missing}')
        return
    digits = spec.get('round_decimals')
    digits = int(digits) if digits is not None else None
    detail = compare_frames(stored, frame, columns, spec.get('keys'), digits)
    digest_stored = frame_digest(stored, columns, digits)
    digest_new = frame_digest(frame, columns, digits)
    item['outputs'].append({
        'path': rel,
        'stored_digest': digest_stored[:12],
        'recomputed_digest': digest_new[:12],
        **detail,
    })
    if digest_stored != digest_new:
        where = ''
        samples = detail['samples_only_stored'] or detail['samples_only_recomputed']
        if samples:
            where = '；样本 ' + json.dumps(samples[0], ensure_ascii=False)[:200]
        failures.append(
            f'{rel} 哈希 {digest_stored[:12]}≠{digest_new[:12]}'
            f'（差异 {detail["diff_rows"]} 行：多余 {detail["only_stored"]}'
            f'/ 缺失 {detail["only_recomputed"]}）{where}')


def _compare_aggregate(root: Path, frames: dict[str, pl.DataFrame],
                       spec: dict[str, Any], item: dict[str, Any],
                       failures: list[str]) -> None:
    """逐票（逐分区）文件的聚合比对：先按 keys 取两侧交集，再整体做一次行哈希。

    用于按标的拆成上万个小文件的表（日线行情）。只在 ``(ts_code, date)``
    两侧都有时才比对：仅存于正式表的行没有源端对应（源端停更后由其它来源
    补齐 / 外部导入），比对它们等于拿「无输入」当差异，交由对账的末日判据负责。
    """
    keys = list(spec.get('keys') or [])
    if not keys:
        raise RuntimeError('aggregate 模式必须给出比对键 keys')
    if not frames:
        raise RuntimeError('重算结果为空（源端无窗口内记录）')
    merged = pl.concat(list(frames.values()), how='diagonal_relaxed')
    date_column = spec.get('date_column')
    low, high = _date_bounds(merged, date_column) if date_column else (None, None)
    digits = spec.get('round_decimals')
    digits = int(digits) if digits is not None else None

    def _load(rel: str) -> pl.DataFrame | None:
        try:
            return load_stored_frame(root, rel, date_column=date_column,
                                     date_min=low, date_max=high)
        except FileNotFoundError:
            return None

    workers = int(spec.get('workers') or 8)
    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        parts = list(pool.map(_load, list(frames)))
    present = [part for part in parts if part is not None and part.height]
    missing_files = len(parts) - len(present)
    if not present:
        raise RuntimeError(f'{len(frames)} 个正式产物全部缺失，无法比对')
    stored = pl.concat(present, how='diagonal_relaxed')
    common = stored.join(merged.select(keys).unique(), on=keys, how='semi')
    columns = [name for name in merged.columns
               if name not in (spec.get('ignore_columns') or [])]
    missing = [name for name in columns if name not in common.columns]
    if missing:
        failures.append(f'正式产物缺列 {missing}')
        return
    detail = compare_frames(common, merged, columns, keys, digits)
    digest_stored = frame_digest(common, columns, digits)
    digest_new = frame_digest(merged, columns, digits)
    entry = {
        'path': f'{spec.get("outputs") and spec["outputs"][0]}（{len(frames)} 件）',
        'stored_digest': digest_stored[:12],
        'recomputed_digest': digest_new[:12],
        'excluded_rows': stored.height - common.height,
        'missing_files': missing_files,
        **detail,
    }
    item['outputs'].append(entry)
    if digest_stored != digest_new:
        samples = detail['samples_only_stored'] or detail['samples_only_recomputed']
        where = ('；样本 ' + json.dumps(samples[0], ensure_ascii=False)[:200]
                 if samples else '')
        failures.append(
            f'{entry["path"]} 哈希 {digest_stored[:12]}≠{digest_new[:12]}'
            f'（差异 {detail["diff_rows"]} 行：多余 {detail["only_stored"]}'
            f'/ 缺失 {detail["only_recomputed"]}）{where}')


def run_double_run(root: Path, config: dict[str, Any], *,
                   target: date | None = None,
                   only: set[str] | None = None) -> dict[str, Any]:
    """逐表重算并与正式产物比对；任一表不一致即整体失败。"""
    specs = [item for item in (config.get('double_run') or {}).get('tables', [])
             if not only or item.get('table') in only]
    results: list[dict[str, Any]] = []
    if not specs:
        return {'mode': 'double-run', 'summary': {'tables': 0, 'pass': 0, 'fail': 0},
                'results': [], 'error': '配置里没有可双跑的表'}
    for spec in specs:
        table = str(spec.get('table') or '?')
        started = time.perf_counter()
        item: dict[str, Any] = {'table': table, 'outputs': [], 'basis': spec.get('basis')}
        tmp = _scratch_root(table)
        try:
            adapter = ADAPTERS.get(str(spec.get('adapter') or ''))
            if adapter is None:
                raise KeyError(f'未注册的重算适配器 {spec.get("adapter")!r}')
            produced = adapter(root, tmp, spec)
            report: dict[str, Any] = {}
            if isinstance(produced, tuple):
                recomputed, report = produced
            else:
                recomputed = produced
            item['coverage'] = report
            failures: list[str] = list(report.get('failures') or [])
            if spec.get('aggregate'):
                _compare_aggregate(root, recomputed, spec, item, failures)
            else:
                for rel, frame in recomputed.items():
                    _compare_one(root, rel, frame, spec, item, failures)
            item['status'] = 'fail' if failures else 'pass'
            coverage_note = ''
            if report:
                excluded = sum((report.get('excluded') or {}).values())
                window = cast('list[Any]', report.get('window'))
                coverage_note = (f' | 覆盖 {report.get("compared_codes")}'
                                 f'/{report.get("source_codes")} 只，合法剔除 {excluded}'
                                 f'、真缺失 {report.get("missing_codes")}'
                                 f'（窗口 {window[0]}~'
                                 f'{window[1]}）')
            item['detail'] = ('；'.join(failures) + coverage_note) if failures else (
                '一致 | ' + ' | '.join(
                    f'{entry["path"]} {entry["stored_rows"]} 行 {entry["stored_digest"]}'
                    for entry in item['outputs']) + coverage_note)
        except Exception as exc:  # noqa: BLE001 - 单表异常按下红处理，不中断其它表
            item['status'] = 'fail'
            item['detail'] = f'{type(exc).__name__}: {exc}'
        finally:
            shutil.rmtree(tmp, ignore_errors=True)
        item['seconds'] = round(time.perf_counter() - started, 2)
        results.append(item)
    return _finish('double-run', results, target)


# ----------------------------------------------------------------------
# 对账：登记值 / 上游覆盖索引 / 结构不变量
# ----------------------------------------------------------------------
def _manifest_rows(manifest: dict[str, Any], rel: str) -> int | None:
    """manifest 里该产物的登记行数（单文件精确匹配；目录按分区求和）。

    兼容两种登记布局：``files`` 为列表（逐件带 ``path``，派生表目录 manifest
    常用）与 ``files`` 为字典（键为文件名，值带 ``rows``，``factors/manifest.json``
    这类「按表登记」的清单常用）。
    """
    files = manifest.get('files') or []
    if isinstance(files, dict):
        node = files.get(Path(rel).name) or files.get(rel) or {}
        if isinstance(node, dict) and node.get('rows') is not None:
            return int(node['rows'])
        return int(manifest['rows']) if manifest.get('rows') is not None else None
    if rel.endswith('.parquet'):
        name = Path(rel).name
        hits = [item for item in files
                if str(item.get('path')) == rel or str(item.get('path')).endswith(f'/{name}')]
        if hits:
            return sum(int(item.get('rows') or 0) for item in hits)
        return int(manifest['rows']) if manifest.get('rows') is not None else None
    directory = Path(rel).as_posix()
    hits = [item for item in files
            if not str(item.get('path')).startswith('meta/')
            or str(item.get('path')).startswith(directory)]
    if manifest.get('dir') == directory and files:
        return sum(int(item.get('rows') or 0) for item in files)
    if hits:
        return sum(int(item.get('rows') or 0) for item in hits)
    return int(manifest['rows']) if manifest.get('rows') is not None else None


def _upstream_index(root: Path, data_types: list[str]) -> tuple[set[str], date | None]:
    """上游覆盖索引（meta/daily_index.parquet）的代码集与覆盖末日。"""
    path = root / 'meta' / 'daily_index.parquet'
    if not path.is_file():
        raise FileNotFoundError('缺少上游覆盖索引 meta/daily_index.parquet')
    frame = pl.read_parquet(path).filter(pl.col('data_type').is_in(data_types))
    if frame.height == 0:
        raise RuntimeError(f'上游覆盖索引无 data_type={data_types} 的行')
    codes = set(frame['ts_code'].to_list())
    high = frame.select(pl.col('end').max()).item()
    return codes, _as_date(high)


def _invariant_interval_order(frame: pl.DataFrame, columns: list[str]
                              ) -> tuple[int, list[dict[str, Any]]]:
    """区间起点不得晚于终点（start_date <= end_date），违规数必须为 0。"""
    start_column, end_column = columns
    bad = frame.filter(pl.col(start_column).is_not_null()
                       & pl.col(end_column).is_not_null()
                       & (pl.col(start_column) > pl.col(end_column)))
    return bad.height, bad.head(3).to_dicts()


def _invariant_unique_key(frame: pl.DataFrame, columns: list[str]
                         ) -> tuple[int, list[dict[str, Any]]]:
    """主键必须唯一：重复键的行数（按 keys 分组，多余行数之和）必须为 0。"""
    if not columns:
        raise ValueError('unique_key 需要给出 unique_key_columns')
    groups = frame.group_by(columns).len().filter(pl.col('len') > 1)
    violations = int((groups['len'] - 1).sum()) if groups.height else 0
    samples = (groups.sort('len', descending=True).head(3)
               .rename({'len': '重复行数'}).to_dicts())
    return violations, samples


INVARIANTS: dict[str, Callable[[pl.DataFrame, list[str]], tuple[int, list[dict[str, Any]]]]] = {
    'interval_order': _invariant_interval_order,
    'unique_key': _invariant_unique_key,
}


def _lagged_session(root: Path, end: date, lag: int) -> date | None:
    """``end`` 之前第 ``lag`` 个交易日（lag=1 即上一交易日）。"""
    sessions = [item for item in _sessions_of(root) if item <= end]
    if len(sessions) <= lag:
        return None
    return sessions[-1 - lag]


def run_reconcile(root: Path, config: dict[str, Any], *,  # noqa: C901 - 逐项判据线性展开更好对读
                  target: date | None = None,
                  only: set[str] | None = None) -> dict[str, Any]:
    """逐表核对行数 / 标的数 / 日期覆盖首尾 / 结构不变量。"""
    specs = [item for item in (config.get('reconcile') or {}).get('tables', [])
             if not only or item.get('table') in only]
    results: list[dict[str, Any]] = []
    if not specs:
        return {'mode': 'reconcile', 'summary': {'tables': 0, 'pass': 0, 'fail': 0},
                'results': [], 'error': '配置里没有可对账的表'}
    for spec in specs:
        table = str(spec.get('table') or '?')
        rel = str(spec.get('path') or '')
        started = time.perf_counter()
        item: dict[str, Any] = {'table': table, 'path': rel, 'checks': [],
                                'basis': spec.get('basis')}
        failures: list[str] = []
        notes: list[str] = []
        try:
            frame = load_stored_frame(root, rel)
            rows = frame.height
            if rows == 0:
                failures.append('表为空（分母为 0 不算 pass）')
            item['rows'] = rows
            # ① 行数 vs 写入期登记
            manifest_path = spec.get('manifest')
            if manifest_path:
                manifest = json.loads((root / manifest_path).read_text(encoding='utf-8'))
                expected = _manifest_rows(manifest, rel)
                item['rows_manifest'] = expected
                if expected is None:
                    failures.append(f'{manifest_path} 未登记该产物行数')
                elif expected != rows:
                    failures.append(f'行数 {rows} ≠ manifest 登记 {expected}'
                                    f'（差 {rows - expected:+d}）')
                else:
                    notes.append(f'行数 {rows}=manifest')
            # ② 标的数 vs 上游覆盖索引
            code_column = spec.get('code_column') or 'ts_code'
            data_types = spec.get('upstream_data_type') or []
            if data_types and code_column in frame.columns:
                upstream_codes, upstream_end = _upstream_index(root, list(data_types))
                actual_codes = set(frame[code_column].drop_nulls().to_list())
                extra = sorted(actual_codes - upstream_codes)
                missing = len(upstream_codes - actual_codes)
                item['codes'] = len(actual_codes)
                item['codes_extra'] = len(extra)
                item['codes_missing'] = missing
                if extra:
                    failures.append(f'标的数 {len(actual_codes)}，其中 {len(extra)} 个'
                                    f'不在上游覆盖索引内：{",".join(extra[:5])}')
                else:
                    notes.append(f'标的 {len(actual_codes)} ⊆ 上游 {len(upstream_codes)}'
                                 f'（未覆盖 {missing}）')
                # ③ 日期覆盖首尾 vs 上游末日（区分「我方少算」与「源端未发布」）
                date_column = spec.get('date_column')
                if date_column and date_column in frame.columns:
                    _, local_end = _date_bounds(frame, date_column)
                    item['date_end'] = local_end.isoformat() if local_end else None
                    item['upstream_end'] = upstream_end.isoformat() if upstream_end else None
                    lag = int(spec.get('source_lag_trading_days') or 0)
                    allowed = (_lagged_session(root, upstream_end, lag)
                               if (lag and upstream_end is not None) else None)
                    item['source_lag_allowed_end'] = (
                        allowed.isoformat() if allowed else None)
                    if local_end is None:
                        failures.append(f'{date_column} 全空')
                    elif upstream_end is not None and local_end < upstream_end:
                        if allowed is not None and local_end >= allowed:
                            notes.append(
                                f'末日 {local_end} 相对上游 {upstream_end} 落后不超过'
                                f'登记源端发布滞后 {lag} 个交易日'
                                f'（允许至 {allowed}）→ 源端未发布，非我方错误')
                        else:
                            failures.append(
                                f'末日 {local_end} 落后上游覆盖末日 {upstream_end}'
                                f'（我方少算/漏算）')
                    elif target is not None and local_end < target:
                        notes.append(f'末日 {local_end} 落后目标 {target}，'
                                     f'与上游末日一致 → 源端未发布（非我方错误）')
                    else:
                        notes.append(f'末日 {local_end} 已对齐上游 {upstream_end}')
                # ③' 只覆盖部分日期的表（如停牌表只登记停牌行）：行级 max 不是覆盖上界，
                # 用构建期声明的 coverage.json 的 end 与上游末日比对。
                coverage_json = spec.get('coverage_json')
                if coverage_json and upstream_end is not None:
                    declared = json.loads(
                        (root / coverage_json).read_text(encoding='utf-8'))
                    local_end = _as_date(declared.get('end'))
                    item['declared_end'] = local_end.isoformat() if local_end else None
                    item['upstream_end'] = upstream_end.isoformat()
                    if local_end is None:
                        failures.append(f'{coverage_json} 未登记 end')
                    elif local_end < upstream_end:
                        failures.append(f'声明覆盖末日 {local_end} 落后上游覆盖末日'
                                        f' {upstream_end}（我方少算/漏算）')
                    elif target is not None and local_end < target:
                        notes.append(f'声明末日 {local_end} 落后目标 {target}，'
                                     f'与上游末日一致 → 源端未发布（非我方错误）')
                    else:
                        notes.append(f'声明末日 {local_end} 已对齐上游 {upstream_end}')
            # ④ 结构不变量
            for name in spec.get('invariants') or []:
                check = INVARIANTS.get(str(name))
                if check is None:
                    failures.append(f'未注册的不变量 {name!r}')
                    continue
                # 列来自「<不变量名>_columns」，interval_order 沿用既有的
                # interval_columns 键；不在测试或配置里维护第二份列清单。
                columns = (spec.get(f'{name}_columns')
                           or spec.get('interval_columns') or [])
                violations, samples = check(frame, list(columns))
                item['checks'].append({'name': name, 'violations': violations,
                                       'samples': samples})
                if violations:
                    failures.append(f'{name} 违规 {violations} 条；样本 '
                                    + json.dumps(samples[:2], ensure_ascii=False,
                                                 default=str)[:200])
                else:
                    notes.append(f'{name} 违规 0')
            item['status'] = 'fail' if failures else 'pass'
            item['detail'] = '；'.join(failures) if failures else '；'.join(notes)
        except Exception as exc:  # noqa: BLE001 - 单表异常按下红处理，不中断其它表
            item['status'] = 'fail'
            item['detail'] = f'{type(exc).__name__}: {exc}'
        item['seconds'] = round(time.perf_counter() - started, 2)
        results.append(item)
    return _finish('reconcile', results, target)


def _finish(mode: str, results: list[dict[str, Any]],
            target: date | None) -> dict[str, Any]:
    passed = sum(1 for item in results if item['status'] == 'pass')
    return {
        'mode': mode,
        'target': target.isoformat() if target else None,
        'summary': {'tables': len(results), 'pass': passed,
                    'fail': len(results) - passed},
        'results': results,
    }


# ----------------------------------------------------------------------
# 入口
# ----------------------------------------------------------------------
def _render(payload: dict[str, Any]) -> str:
    summary = payload.get('summary') or {}
    head = (f'[{payload["mode"]}] {summary.get("tables", 0)} 表 / '
            f'pass {summary.get("pass", 0)} / fail {summary.get("fail", 0)}')
    if payload.get('error'):
        return f'{head} | {payload["error"]}'
    lines = [head]
    for item in payload['results']:
        mark = 'PASS' if item['status'] == 'pass' else 'FAIL'
        lines.append(f'  {mark} {item["table"]} {item["seconds"]}s | {item["detail"]}')
    return '\n'.join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='日更数值门禁（双跑 / 对账）')
    parser.add_argument('--mode', required=True, choices=('double-run', 'reconcile'))
    parser.add_argument('--root', default=str(DEFAULT_STORE))
    parser.add_argument('--config', default=str(DEFAULT_CONFIG))
    parser.add_argument('--target', default=None, help='目标交易日 YYYY-MM-DD')
    parser.add_argument('--only', default='', help='逗号分隔表名')
    parser.add_argument('--json', action='store_true')
    args = parser.parse_args(argv)

    config = json.loads(Path(args.config).read_text(encoding='utf-8'))
    target = date.fromisoformat(args.target) if args.target else None
    only = {item.strip() for item in args.only.split(',') if item.strip()}
    runner = run_double_run if args.mode == 'double-run' else run_reconcile
    payload = runner(Path(args.root), config, target=target, only=only or None)
    payload['seconds'] = round(sum(item['seconds'] for item in payload['results']), 2)
    if args.json:
        print(json.dumps(payload, ensure_ascii=False, indent=2, default=str))
    else:
        print(_render(payload))
    failed = (payload.get('summary') or {}).get('fail', 0)
    return 1 if failed or payload.get('error') else 0


if __name__ == '__main__':
    from src.utils.fail_closed import fail_closed_main

    sys.exit(fail_closed_main(main))
