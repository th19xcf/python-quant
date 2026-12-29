"""收益归因：本地装配与 CLI 入口（只读，不新跑回测、不写 data/）。

数据来源：

- 回测 run：``data/local_store/backtest_runs/<run_id>/`` 的 ``metrics.json`` 与
  ``daily_nav.csv``（只含 date, equity）；
- 基准指数：``quotes/index/**/000300.SH.parquet``，与 run 区间对齐；
- 目标持仓与行业归属：复用 ``portfolio_risk_local`` 的读取函数；
- 市值/PB 分位与行业占比：``meta/financials/valuation_daily.parquet`` 与
  ``meta/industry_pit/industry_pit_sw.parquet``（按交易日截面）。

现有 run 无逐期持仓、无逐笔成交、无基准成分行业权重，因此只做 run 级超额 +
行业暴露 + 风格暴露，页面标注「口径降级」。
"""

from __future__ import annotations

import argparse
import json
from bisect import bisect_right
from collections.abc import Callable, Mapping
from datetime import date, datetime
from pathlib import Path

import polars as pl
from loguru import logger

from src.data.local_store.paths import (
    quote_symbol_paths,
    require_quote_rows,
    scan_quotes,
)
from src.data.local_store.store import market_of, resolve_store_root
from src.quant.analysis.attribution_state import (
    BENCHMARK_LABELS,
    AttributionState,
    BrinsonPeriod,
    BrinsonResult,
    RunSummary,
    brinson_period,
    build_brinson,
    build_state,
    excess_stats,
    industry_exposure,
    style_exposure,
)
from src.quant.analysis.portfolio_risk_local import (
    BENCHMARK_CODE,
    collect_holdings,
    industry_map,
    latest_holdings_file,
    read_weights,
)
from src.utils.config import get_config

#: run 根目录（相对本地列存）
RUNS_SUBDIR = Path('backtest_runs')
#: 缺失数据项（页面原样展示）
MISSING_ITEMS = (
    '逐期持仓权重（run 只落 daily_nav.csv）',
    '逐笔成交明细（metrics 只有成交笔数与买卖金额汇总）',
    '基准成分行业权重（000300 无成分权重表）',
)
#: 归因对象要求的最少净值行数：跳过数十行的冒烟 run
MIN_NAV_ROWS = 250
#: 逐期持仓表（records.POSITIONS_FILE），老 run 没有它即走降级口径
POSITIONS_FILE = 'positions.parquet'
#: 可切基准
BENCHMARK_CHOICES = ('equal_all', 'csi_all', 'equal_industry', 'csi300')
#: 测试/冒烟 run 名称关键字：命中的 run 不进入归因候选（避免拿冒烟样本出结论）
TEST_RUN_KEYWORDS = ('app_ui_click', 'migrate_smoke', 'ui_click', 'smoke', 'fixture')
#: 沪深 300 月末成分权重（trade_date 为 YYYYMMDD 字符串）
INDEX_WEIGHTS_SUBDIR = Path('meta') / 'index_members'
INDEX_WEIGHTS_FILE = 'index_weight_monthly.parquet'
CSI300_CODE = '000300.SH'
#: 中证全指（仅指数行情，无成分权重；2011-08-02 起）
CSI_ALL_CODE = '000985.SH'
CSI_ALL_START = '2011-08-02'


def _default_root() -> Path:
    return resolve_store_root(get_config())


def is_test_run(name: str) -> bool:
    """run 名称是否属测试/冒烟（含关键字即排除）。"""
    lowered = name.lower()
    return any(keyword in lowered for keyword in TEST_RUN_KEYWORDS)


def _regularity(payload: dict, run_dir: Path) -> tuple[int, int, int, int, str]:
    """候选排序键：非实验 > 含持仓 > 区间达标 > 净值行数 > created_at。"""
    meta = payload.get('positions') or {}
    position_rows = int(meta.get('rows') or 0) if isinstance(meta, dict) else 0
    has_positions = int(position_rows > 0 and (run_dir / POSITIONS_FILE).is_file())
    rows = int(payload.get('nav_rows') or 0)
    return (int(not payload.get('experimental')), has_positions,
            int(rows >= MIN_NAV_ROWS), rows,
            str(payload.get('created_at') or ''))


def _latest_run(base: Path) -> tuple[Path | None, dict, int]:
    """选归因 run：先剔除测试/冒烟名称，再按「含持仓 → 区间达标 → 行数 →
    created_at」排序取第一条；没有任何非测试 run 时返回 None，不退回测试数据。

    返回 (run 目录, metrics, 被跳过的测试 run 条数)。
    """
    runs_dir = base / RUNS_SUBDIR
    if not runs_dir.is_dir():
        return None, {}, 0
    skipped = 0
    candidates: list[tuple[tuple[int, int, int, int, str], Path, dict]] = []
    for metrics_path in runs_dir.glob('*/metrics.json'):
        try:
            payload = json.loads(metrics_path.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            continue
        name = str(payload.get('name') or '')
        if is_test_run(name):
            skipped += 1
            continue
        candidates.append(
            (_regularity(payload, metrics_path.parent), metrics_path.parent, payload))
    if not candidates:
        return None, {}, skipped
    candidates.sort(key=lambda item: item[0], reverse=True)
    _, run_dir, payload = candidates[0]
    return run_dir, payload, skipped


def _read_nav(run_dir: Path) -> tuple[list[float], list[str]]:
    path = run_dir / 'daily_nav.csv'
    if not path.is_file():
        return [], []
    frame = pl.read_csv(path, infer_schema_length=0)
    if 'equity' not in frame.columns:
        return [], []
    values = [float(item) for item in frame['equity'].to_list() if item not in ('', None)]
    dates = [str(item) for item in frame['date'].to_list()] if 'date' in frame.columns else []
    return values, dates


def _nav_interval_returns(
    run_dir: Path,
    pairs: list[tuple[str, str]],
) -> dict[tuple[str, str], float]:
    """run 净值在快照区间的收益（含成本）：``equity(end) / equity(start) - 1``。

    取「不晚于快照日」的最后一个净值点，避免快照日无净值时整段缺失。
    """
    values, dates = _read_nav(run_dir)
    if not values or len(values) != len(dates):
        return {}
    order = sorted(range(len(dates)), key=lambda index: dates[index])
    nav_dates = [dates[index] for index in order]
    nav_values = [values[index] for index in order]
    result: dict[tuple[str, str], float] = {}
    for start, end in pairs:
        i = bisect_right(nav_dates, start) - 1
        j = bisect_right(nav_dates, end) - 1
        if i >= 0 and j >= 0 and nav_values[i] > 0:
            result[(start, end)] = nav_values[j] / nav_values[i] - 1.0
    return result


def _bench_closes(base: Path, start: str | None, end: str | None) -> list[float]:
    files = [path for path in
             quote_symbol_paths(base, 'index', market_of(BENCHMARK_CODE), BENCHMARK_CODE)
             if path.is_file()]
    if not files:
        return []
    # 单标的读路径按布局取值：旧布局单文件；分片布局 history + current 两段
    frame = (pl.read_parquet(files[0], columns=['date', 'close'])
             if len(files) == 1
             else pl.concat([pl.read_parquet(path, columns=['date', 'close'])
                             for path in files]).unique(subset=['date'], keep='last'))
    frame = frame.drop_nulls('close').sort('date')
    if start:
        frame = frame.filter(pl.col('date') >= pl.lit(start).str.to_date())
    if end:
        frame = frame.filter(pl.col('date') <= pl.lit(end).str.to_date())
    return [float(item) for item in frame['close'].to_list()]


def load_positions(run_dir: Path) -> pl.DataFrame | None:
    """读取 positions.parquet；老 run 没有该文件时返回 None（走降级口径）。"""
    path = run_dir / POSITIONS_FILE
    if not path.is_file():
        return None
    frame = pl.read_parquet(path)
    if frame.is_empty() or 'weight' not in frame.columns:
        return None
    frame = frame.drop_nulls(['weight']).filter(pl.col('weight') > 0)
    return frame if not frame.is_empty() else None


#: 归因读取 positions.parquet 的必要列：与 ``records._write_positions`` 落盘口径一致
POSITION_REQUIRED_COLUMNS = ('date', 'code', 'weight')


def require_positions(run_dir: Path) -> pl.DataFrame:
    """严格读取 ``positions.parquet``：缺文件 / 缺列 / 无有效行一律报错。

    ``load_positions`` 的 ``None`` 语义留给页面降级路径；归因入口（``--run-dir``）
    不能把「缺持仓」当成功，否则会拿空持仓算出无分解的空表。
    """
    path = Path(run_dir) / POSITIONS_FILE
    if not path.is_file():
        raise FileNotFoundError(
            f'归因所需持仓文件缺失：{path}；'
            f'需要列：{"、".join(POSITION_REQUIRED_COLUMNS)}')
    frame = pl.read_parquet(path)
    missing = [column for column in POSITION_REQUIRED_COLUMNS
               if column not in frame.columns]
    if missing:
        raise ValueError(
            f'{path} 缺少归因必要列：{"、".join(missing)}；'
            f'实际列：{"、".join(frame.columns)}')
    frame = frame.drop_nulls(['weight']).filter(pl.col('weight') > 0)
    if frame.is_empty():
        raise ValueError(f'{path} 无有效持仓行（weight 全为空或 ≤0），无法归因')
    return frame


def snapshot_dates(positions: pl.DataFrame) -> list[str]:
    """持仓快照日期（升序，字符串）。"""
    return [str(item) for item in positions['date'].unique().sort().to_list()]


def _pit_frame(base: Path) -> pl.DataFrame | None:
    path = base / 'meta' / 'industry_pit' / 'industry_pit_sw.parquet'
    if not path.is_file():
        return None
    return pl.read_parquet(
        path, columns=['ts_code', 'industry_l1_name', 'in_date', 'out_date'])


def _industry_asof(pit: pl.DataFrame | None, day: date) -> dict[str, str]:
    """按交易日 PIT 取申万一级名称。"""
    if pit is None:
        return {}
    frame = (
        pit.filter(pl.col('in_date') <= day)
        .filter(pl.col('out_date').is_null() | (pl.col('out_date') >= day))
        .filter(pl.col('industry_l1_name').is_not_null())
        .unique(subset=['ts_code'], keep='last')
    )
    return dict(zip(frame['ts_code'].to_list(),
                    frame['industry_l1_name'].to_list(), strict=False))


def _period_returns(
    base: Path,
    pairs: list[tuple[str, str]],
) -> dict[tuple[str, str], dict[str, float]]:
    """相邻快照之间的区间累计收益（后复权）：``adj(end) / adj(start) - 1``。

    必须用两个快照日的价格直接相除：若先在全交易日上 ``shift(1)`` 再筛快照日，
    拿到的是快照日当天的单日收益，跨月长区间会被压缩成一天（口径错误）。
    """
    if not pairs:
        return {}
    wanted = sorted({day for pair in pairs for day in pair})
    wanted_days = [datetime.strptime(item, '%Y-%m-%d').date() for item in wanted]
    frame = (
        scan_quotes(base, 'stock',
                    columns=['date', 'ts_code', 'close', 'hfq_factor'],
                    min_files=1, context='attribution 区间收益')
        .filter(pl.col('date').is_in(wanted_days))
        .collect()
    )
    require_quote_rows(frame, 'stock', 'attribution 区间收益', min_rows=1)
    frame = (
        frame
        .with_columns((pl.col('close') * pl.col('hfq_factor')).alias('adj'))
        .filter(pl.col('adj').is_not_null() & (pl.col('adj') > 0))
    )
    adj_by_date: dict[str, dict[str, float]] = {}
    for day, group in frame.group_by('date'):
        key = str(day[0]) if isinstance(day, tuple) else str(day)
        adj_by_date[key] = dict(zip(group['ts_code'].to_list(),
                                    group['adj'].to_list(), strict=False))
    result: dict[tuple[str, str], dict[str, float]] = {}
    for start, end in pairs:
        begin = adj_by_date.get(start, {})
        finish = adj_by_date.get(end, {})
        result[(start, end)] = {
            code: finish[code] / value - 1.0
            for code, value in begin.items()
            if code in finish
        }
    return result


def _index_weights_frame(base: Path, index_code: str) -> pl.DataFrame | None:
    """读取指数月末成分权重（缺失时返回 None，调用侧退回指数收益口径）。"""
    path = base / INDEX_WEIGHTS_SUBDIR / INDEX_WEIGHTS_FILE
    if not path.is_file():
        return None
    return (
        pl.read_parquet(path, columns=['index_code', 'ts_code', 'trade_date', 'weight'])
        .filter(pl.col('index_code') == index_code)
        .drop_nulls(['weight'])
        .filter(pl.col('weight') > 0)
    )


def _index_weights_asof(frame: pl.DataFrame | None, day: date) -> dict[str, float]:
    """取 day 之前最近一期（月末）成分权重并归一化到合计 1。"""
    if frame is None or frame.is_empty():
        return {}
    key = day.strftime('%Y%m%d')
    eligible = frame.filter(pl.col('trade_date') <= key)
    if eligible.is_empty():
        return {}
    latest = eligible['trade_date'].max()
    snap = eligible.filter(pl.col('trade_date') == latest)
    total = float(snap['weight'].sum())
    if total <= 0:
        return {}
    return {code: float(weight) / total for code, weight in
            zip(snap['ts_code'].to_list(), snap['weight'].to_list(), strict=False)}


def _bench_weights(
    returns: Mapping[str, float],
    industry_of: Mapping[str, str],
    mode: str,
) -> dict[str, float]:
    """基准权重：全市场等权 / 行业等权（行业先等权、行业内再等权）。"""
    codes = list(returns)
    if not codes:
        return {}
    if mode == 'equal_industry':
        buckets: dict[str, list[str]] = {}
        for code in codes:
            buckets.setdefault(industry_of.get(code, '未归类'), []).append(code)
        share = 1.0 / len(buckets)
        return {code: share / len(members)
                for members in buckets.values() for code in members}
    return {code: 1.0 / len(codes) for code in codes}


def _index_return(base: Path, start: str, end: str,
                  code: str = BENCHMARK_CODE) -> float:
    """基准指数在 [start, end] 区间的收益（无成分权重时用）。"""
    files = [path for path in quote_symbol_paths(base, 'index', market_of(code), code)
             if path.is_file()]
    if not files:
        return 0.0
    frame = (pl.read_parquet(files[0], columns=['date', 'close'])
             if len(files) == 1
             else pl.concat([pl.read_parquet(path, columns=['date', 'close'])
                             for path in files]).unique(subset=['date'], keep='last'))
    frame = frame.drop_nulls('close').sort('date')
    start_day = datetime.strptime(start, '%Y-%m-%d').date()
    end_day = datetime.strptime(end, '%Y-%m-%d').date()
    before = frame.filter(pl.col('date') <= start_day)
    after = frame.filter(pl.col('date') <= end_day)
    if before.is_empty() or after.is_empty():
        return 0.0
    begin = float(before['close'][-1])
    finish = float(after['close'][-1])
    return finish / begin - 1.0 if begin > 0 else 0.0


def _periods_per_year(dates: list[str]) -> float:
    if len(dates) < 2:
        return 12.0
    first = datetime.strptime(dates[0], '%Y-%m-%d').date()
    last = datetime.strptime(dates[-1], '%Y-%m-%d').date()
    years = max((last - first).days / 365.25, 1e-6)
    return (len(dates) - 1) / years


def build_brinson_from_positions(
    base: Path,
    positions: pl.DataFrame,
    benchmark: str = 'equal_all',
):
    """用 positions.parquet 做逐期 Brinson 两段分解；快照不足两期返回 None。"""
    dates = snapshot_dates(positions)
    if len(dates) < 2:
        return None
    pairs = list(zip(dates, dates[1:], strict=False))
    returns_by_pair = _period_returns(base, pairs)
    pit = _pit_frame(base)
    if benchmark == 'csi_all':
        # 中证全指：只有指数行情（2011-08-02 起），无成分权重，三效应留空
        csi_periods: list[BrinsonPeriod] = []
        for start, end in pairs:
            if start < CSI_ALL_START:
                continue
            rows = positions.filter(pl.col('date') == start)
            returns = returns_by_pair.get((start, end), {})
            portfolio = sum(float(weight) * returns.get(code, 0.0)
                            for code, weight in zip(rows['code'].to_list(),
                                                    rows['weight'].to_list(), strict=False))
            csi_periods.append(BrinsonPeriod(
                start, end, None, None, None, portfolio,
                _index_return(base, start, end, CSI_ALL_CODE)))
        if not csi_periods:
            return None
        span = [csi_periods[0].start] + [item.end for item in csi_periods]
        return build_brinson(csi_periods, BENCHMARK_LABELS['csi_all'],
                             _periods_per_year(span))
    index_weights = _index_weights_frame(base, CSI300_CODE) if benchmark == 'csi300' else None
    periods: list[BrinsonPeriod] = []
    for start, end in pairs:
        rows = positions.filter(pl.col('date') == start)
        weights_p = dict(zip(rows['code'].to_list(),
                             rows['weight'].to_list(), strict=False))
        returns = returns_by_pair.get((start, end), {})
        start_day = datetime.strptime(start, '%Y-%m-%d').date()
        industry_of = _industry_asof(pit, start_day)
        weights_b = (_index_weights_asof(index_weights, start_day)
                     if benchmark == 'csi300'
                     else _bench_weights(returns, industry_of, benchmark))
        if benchmark == 'csi300' and not weights_b:
            # 无成分权重时才退回指数收益口径，逐期分解留空
            portfolio = sum(weight * returns.get(code, 0.0)
                            for code, weight in weights_p.items())
            periods.append(BrinsonPeriod(
                start, end, None, None, None,
                portfolio, _index_return(base, start, end)))
            continue
        allocation, selection, interaction, portfolio, baseline = brinson_period(
            weights_p, weights_b, returns, industry_of)
        periods.append(BrinsonPeriod(
            start, end, allocation, selection, interaction, portfolio, baseline))
    return build_brinson(
        periods, BENCHMARK_LABELS.get(benchmark, benchmark), _periods_per_year(dates))


def export_brinson_detail(brinson: BrinsonResult, path: Path) -> Path:
    """逐期分解写入 run 目录 CSV（只落盘，不回读上下文）。"""
    rows: list[dict[str, object]] = []
    for item in brinson.periods:
        if item.allocation is None or item.selection is None or item.interaction is None:
            excess = None
        else:
            excess = item.allocation + item.selection + item.interaction
        rows.append({
            'period_start': item.start,
            'period_end': item.end,
            'allocation': item.allocation,
            'selection': item.selection,
            'interaction': item.interaction,
            'portfolio_return': item.portfolio_return,
            'benchmark_return': item.benchmark_return,
            'excess': excess,
        })
    frame = pl.DataFrame(rows, schema={
        'period_start': pl.Utf8, 'period_end': pl.Utf8,
        'allocation': pl.Float64, 'selection': pl.Float64,
        'interaction': pl.Float64, 'portfolio_return': pl.Float64,
        'benchmark_return': pl.Float64, 'excess': pl.Float64,
    })
    path.parent.mkdir(parents=True, exist_ok=True)
    frame.write_csv(path)
    return path


def _industry_share(base: Path, asof: str | None) -> dict[str, float]:
    """全 A 等权行业占比 = 该行业成分股数 / 有行业归属的股票数。"""
    if asof is None:
        return {}
    path = base / 'meta' / 'industry_pit' / 'industry_pit_sw.parquet'
    if not path.is_file():
        return {}
    day = datetime.strptime(asof, '%Y-%m-%d').date()
    frame = (
        pl.read_parquet(path, columns=['ts_code', 'industry_l1_name', 'in_date', 'out_date'])
        .filter(pl.col('in_date') <= day)
        .filter(pl.col('out_date').is_null() | (pl.col('out_date') >= day))
        .filter(pl.col('industry_l1_name').is_not_null())
        .unique(subset=['ts_code'], keep='last')
    )
    total = frame.height
    if total == 0:
        return {}
    counts = frame.group_by('industry_l1_name').len()
    return {name: count / total for name, count in
            zip(counts['industry_l1_name'].to_list(), counts['len'].to_list(), strict=False)}


def _percentiles(base: Path, asof: str | None) -> tuple[dict[str, float], dict[str, float]]:
    """当日截面市值分位与 PB 分位（0~100，PB<=0 视为缺失）。"""
    if asof is None:
        return {}, {}
    path = base / 'meta' / 'financials' / 'valuation_daily.parquet'
    if not path.is_file():
        return {}, {}
    day = datetime.strptime(asof, '%Y-%m-%d').date()
    frame = (
        pl.scan_parquet(str(path))
        .filter(pl.col('trade_date') == day)
        .select(['ts_code', 'total_mv', 'pb'])
        .collect()
    )
    if frame.is_empty():
        return {}, {}
    frame = frame.with_columns(
        (pl.col('total_mv').rank('average') / pl.len() * 100).alias('mv_pct'),
        pl.when(pl.col('pb') > 0).then(pl.col('pb')).otherwise(None).alias('pb'),
    ).with_columns(
        (pl.col('pb').rank('average') / pl.col('pb').is_not_null().sum() * 100).alias('pb_pct'),
    )
    mv_map = {code: float(pct) for code, pct in
              zip(frame['ts_code'].to_list(), frame['mv_pct'].to_list(), strict=False)
              if pct is not None}
    pb_map = {code: float(pct) for code, pct in
              zip(frame['ts_code'].to_list(), frame['pb_pct'].to_list(), strict=False)
              if pct is not None}
    return mv_map, pb_map


def _holdings(base: Path) -> dict[str, object]:
    snapshot = latest_holdings_file()
    if snapshot is None:
        return {'weights': {}, 'industry_of': {}, 'asof': None,
                'source': 'reports/target_holdings/（未生成）'}
    weights, asof = read_weights(snapshot)
    return {
        'weights': weights,
        'industry_of': industry_map(base, list(weights), asof),
        'asof': asof,
        'source': str(snapshot).replace('\\', '/'),
    }


def latest_run_inputs(
    root: Path | str | None = None,
) -> tuple[str | None, dict[str, str]]:
    """归因输入的稳定指纹：选中 run 的 id 与 metrics / positions 的 mtime+size。"""
    from src.quant.analysis.analysis_cache import file_stamp

    base = Path(root) if root is not None else _default_root()
    run_dir, metrics, _ = _latest_run(base)
    if run_dir is None:
        return None, {}
    run_id = str(metrics.get('run_id') or run_dir.name)
    files = {name: file_stamp(run_dir / name)
             for name in ('metrics.json', POSITIONS_FILE)}
    return run_id, files


def build_attribution(root: Path | str | None = None,
                      asof: str | None = None,
                      benchmark: str = 'equal_all', *,
                      brinson_loader: Callable[
                          [str, Callable[[], BrinsonResult | None]],
                          BrinsonResult | None,
                      ] | None = None) -> AttributionState:
    """装配 run、基准与持仓：有 positions.parquet 走完整 Brinson，否则降级。

    ``brinson_loader(name, compute)`` 可选：按档取缓存，命中即返回、未命中才现算，
    使换基准只补算缺的那一档。
    """
    base = Path(root) if root is not None else _default_root()
    run_dir, metrics, skipped = _latest_run(base)
    nav, _ = _read_nav(run_dir) if run_dir is not None else ([], [])
    period = metrics.get('period') or {}
    start = period.get('start') if isinstance(period, dict) else None
    end = period.get('end') if isinstance(period, dict) else None

    run = None
    if run_dir is not None:
        run = RunSummary(
            run_id=str(metrics.get('run_id') or run_dir.name),
            name=str(metrics.get('name') or ''),
            start=str(start or ''),
            end=str(end or ''),
            experimental=bool(metrics.get('experimental')),
        )
    # 跳转前自检：选中 run 若命中测试关键字，显式报错而不是静默出数
    if run is not None and is_test_run(run.name):
        raise ValueError(
            f'该 run 属测试/冒烟 run，禁止进入归因：{run.name}（{run.run_id}）')
    bench = _bench_closes(base, start, end) if run else []
    excess = excess_stats(nav, bench) if nav and bench else None
    mode = benchmark if benchmark in BENCHMARK_CHOICES else 'equal_all'

    positions = load_positions(run_dir) if run_dir is not None else None
    computed: dict[str, BrinsonResult | None] = {}
    dual: tuple[BrinsonResult, ...] = ()
    brinson: BrinsonResult | None = None
    if positions is not None:
        def obtain(name: str) -> BrinsonResult | None:
            def compute() -> BrinsonResult | None:
                return build_brinson_from_positions(base, positions, name)

            if brinson_loader is None:
                return compute()
            return brinson_loader(name, compute)

        # 双主基准：全市场等权 + 中证全指（中证全指仅收益基准，三效应留空）
        computed = {name: obtain(name) for name in ('equal_all', 'csi_all')}
        dual = tuple(item for item in computed.values() if item is not None)
        brinson = computed[mode] if mode in computed else obtain(mode)

    holdings = _holdings(base)
    holdings_asof = holdings['asof'] if isinstance(holdings['asof'], str) else None
    weights = holdings['weights'] if isinstance(holdings['weights'], dict) else {}
    industries = industry_exposure(
        weights,
        holdings['industry_of'] if isinstance(holdings['industry_of'], dict) else {},
        _industry_share(base, holdings_asof),
    )
    mv_map, pb_map = _percentiles(base, holdings_asof)
    styles = style_exposure(weights, mv_map, pb_map) if weights and (mv_map or pb_map) else ()

    notes = [
        f'归因对象：{run.name}（{run.run_id}，{run.start}~{run.end}）'
        if run else '暂无可用正式回测，请先跑一次正式 spec。',
        f'基准：{BENCHMARK_CODE}；持仓快照：{holdings_asof or "未生成"}'
        f'（{holdings["source"]}）。',
        f'已跳过 {skipped} 条测试/冒烟 run（关键字：{"、".join(TEST_RUN_KEYWORDS)}）。',
        'run 选择：剔除测试/冒烟名称后，按「含持仓 → 区间达标 → 净值行数 → '
        'created_at」排序取第一条。',
    ]
    missing: tuple[str, ...] = ()
    if run is not None and run.experimental:
        notes.append(
            f'零成本实验 run：{metrics.get("cost_note") or "不得用于正式结论"}。')
    if computed.get('csi_all') is not None:
        notes.append(
            '中证全指（000985.SH）自 2011-08-02 起，早于该日的区间已截断；'
            '本地无成分权重，行业配置/选择/交叉三效应不计算。')
    if run is None:
        degraded = True
        notes.append('未选中任何非测试 run，页面不展示测试数据的分解结果。')
    elif brinson is not None:
        degraded = False
        notes.append(
            f'完整 Brinson：基准 {brinson.benchmark}，{len(brinson.periods)} 个调仓区间；'
            '逐期用区间期初权重与区间收益分解，行业用申万 PIT。')
    else:
        degraded = True
        missing = MISSING_ITEMS
        notes.append(
            '口径降级：该 run 无 positions.parquet（只有净值序列），'
            'Brinson 两段分解不可做；此处为 run 级超额 + 单期暴露。')
    return build_state(
        asof=holdings_asof or end,
        run=run,
        excess=excess,
        industries=industries,
        styles=styles,
        degraded=degraded,
        missing=missing,
        notes=notes,
        brinson=brinson,
        benchmark=BENCHMARK_LABELS.get(mode, mode),
        benchmarks=dual,
    )


def build_excess_decomposition(
    root: Path | str | None,
    run_dir: Path | str,
    zero_run_dir: Path | str,
    out_path: Path | str | None = None,
) -> dict[str, float | int | str]:
    """把「组合相对全市场等权」的累计超额拆成 成本 / 剔除标的 / 残差 三块。

    - 成本拖累：同一 spec 零成本 run 与正式 run 的净值区间收益差（含费用、滑点）；
    - 剔除标的效应：实盘持仓集合等权 − 全市场可交易等权（equal_all 口径，含被剔标的）；
    - 残差：倒推项，含选股权重、整手取整、现金缓冲、月末信号与执行日错位等。

    三项之和与正式 run 的 equal_all 累计超额恒等（闭合差额写入返回值）。
    """
    base = Path(root) if root is not None else _default_root()
    full_dir = Path(run_dir)
    zero_dir = Path(zero_run_dir)
    positions = load_positions(full_dir)
    positions_zero = load_positions(zero_dir)
    if positions is None or positions_zero is None:
        raise ValueError('两次 run 都必须有 positions.parquet')
    full = build_brinson_from_positions(base, positions, 'equal_all')
    zero = build_brinson_from_positions(base, positions_zero, 'equal_all')
    if full is None or zero is None:
        raise ValueError('run 的持仓快照不足两期，无法拆解')
    full_map = {item.start: item for item in full.periods}
    zero_map = {item.start: item for item in zero.periods}
    common = sorted(set(full_map) & set(zero_map))
    if not common:
        raise ValueError('两次 run 没有共同区间，无法拆解')
    pairs = [(start, full_map[start].end) for start in common]
    returns_by_pair = _period_returns(base, pairs)
    full_nav = _nav_interval_returns(full_dir, pairs)
    zero_nav = _nav_interval_returns(zero_dir, pairs)
    rows: list[dict[str, object]] = []
    total = cost = universe = 0.0
    for start in common:
        item = full_map[start]
        zero_item = zero_map[start]
        frame = positions.filter(pl.col('date') == start)
        returns = returns_by_pair.get((start, item.end), {})
        codes = [code for code in frame['code'].to_list() if code in returns]
        ew_holdings = (sum(returns[code] for code in codes) / len(codes)
                       if codes else 0.0)
        ew_all = sum(returns.values()) / len(returns) if returns else 0.0
        period_total = item.portfolio_return - item.benchmark_return
        period_cost = (full_nav.get((start, item.end), 0.0)
                       - zero_nav.get((start, item.end), 0.0))
        period_universe = ew_holdings - ew_all
        total += period_total
        cost += period_cost
        universe += period_universe
        rows.append({
            'period_start': start,
            'period_end': item.end,
            'portfolio_return': item.portfolio_return,
            'portfolio_return_cost0': zero_item.portfolio_return,
            'nav_return': full_nav.get((start, item.end), 0.0),
            'nav_return_cost0': zero_nav.get((start, item.end), 0.0),
            'ew_holdings': ew_holdings,
            'ew_all': ew_all,
            'excess': period_total,
            'cost': period_cost,
            'universe': period_universe,
            'residual': period_total - period_cost - period_universe,
        })
    residual = total - cost - universe
    closure = (cost + universe + residual) - total
    target = (Path(out_path) if out_path is not None
              else full_dir / 'attribution_cost_decomposition.csv')
    frame = pl.DataFrame(rows, schema={
        'period_start': pl.Utf8, 'period_end': pl.Utf8,
        'portfolio_return': pl.Float64, 'portfolio_return_cost0': pl.Float64,
        'nav_return': pl.Float64, 'nav_return_cost0': pl.Float64,
        'ew_holdings': pl.Float64, 'ew_all': pl.Float64,
        'excess': pl.Float64, 'cost': pl.Float64, 'universe': pl.Float64,
        'residual': pl.Float64,
    })
    target.parent.mkdir(parents=True, exist_ok=True)
    frame.write_csv(target)
    return {
        'periods': len(common),
        'total_excess': total,
        'cost_drag': cost,
        'universe_effect': universe,
        'residual': residual,
        'closure_diff': closure,
        'zero_run': zero_dir.name,
        'detail_csv': str(target),
    }


def run_cli(asof: str | None = None, panel_root: str | None = None,
            benchmark: str = 'equal_all') -> None:
    state = build_attribution(panel_root, asof, benchmark)
    if state.run is not None:
        logger.info('归因 run：{}｜{}~{}', state.run.run_id, state.run.start, state.run.end)
    if state.brinson is not None:
        item = state.brinson
        logger.info('完整 Brinson（基准 {}，{} 期）：配置 {}｜选择 {}｜交叉 {}｜合计超额 {}',
                    item.benchmark, len(item.periods), _pct(item.allocation),
                    _pct(item.selection), _pct(item.interaction), _pct(item.excess))
        logger.info('累计：组合 {}｜基准 {}｜IR {}｜α {}｜t {}',
                    _pct(item.portfolio_return), _pct(item.benchmark_return),
                    _num(item.information_ratio), _pct(item.alpha), _num(item.alpha_t))
    else:
        logger.info('完整 Brinson：该 run 无 positions.parquet，走降级口径')
    if state.excess is not None:
        stats = state.excess
        logger.info(
            'run 超额：年化 {}｜基准 {}｜超额 {}｜beta {}｜跟踪误差 {}｜信息比率 {}',
            _pct(stats.annual_return), _pct(stats.bench_annual),
            _pct(stats.excess_annual), _num(stats.beta),
            _pct(stats.tracking_error), _num(stats.information_ratio),
        )
    else:
        logger.info('run 超额：净值或基准序列不足，未计算')
    for row in state.industries:
        logger.info('行业暴露：{} 权重 {}｜基准 {}｜偏离 {}',
                    row.name, _pct(row.weight), _pct(row.baseline), _pct(row.diff))
    for row in state.styles:
        logger.info('风格暴露：{} {}｜基准 {}｜偏离 {}',
                    row.name, _num(row.weight), _num(row.baseline), _num(row.diff))
    for note in state.notes:
        logger.info('说明：{}', note)


def _pct(value: float | None) -> str:
    return '—' if value is None else f'{value * 100:+.2f}%'


def _num(value: float | None) -> str:
    return '—' if value is None else f'{value:+.2f}'


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='收益归因（只读本地数据）')
    parser.add_argument('--asof', help='持仓快照截止日，格式 YYYY-MM-DD')
    parser.add_argument('--panel-root', help='本地列存根目录，默认按配置解析')
    parser.add_argument('--benchmark', choices=BENCHMARK_CHOICES, default='equal_all',
                        help='基准：全市场等权 / 中证全指 / 行业等权 / 沪深 300')
    parser.add_argument('--decompose-run', help='正式 run 目录（超额三块拆解主对象）')
    parser.add_argument('--decompose-zero-run', help='零成本实验 run 目录')
    parser.add_argument('--decompose-out', help='逐期拆解 CSV 输出路径')
    args = parser.parse_args(argv)
    if args.decompose_run and args.decompose_zero_run:
        result = build_excess_decomposition(
            args.panel_root, args.decompose_run, args.decompose_zero_run,
            args.decompose_out)
        for key, value in result.items():
            logger.info('{}: {}', key, value)
        return 0
    run_cli(asof=args.asof, panel_root=args.panel_root, benchmark=args.benchmark)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
