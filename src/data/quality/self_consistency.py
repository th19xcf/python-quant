"""数值自洽性只读体检（advisory）。

把「数据口收集时才靠人工逐项自证」的数值矛盾固化成可重复执行的规则集：

R1 ``adj_factor_event_conflict``  复权因子与公司行为矛盾（恒 1.0 / 变化幅度不足）
R2 ``coverage_start_violation``   reviewed coverage 起点晚于行情末根 / 首次出现日
R3 ``dividend_status_conflict``   取消/否决记录与同比例实施记录并存
R4 ``a11_pending_backfillable``   A11 残留登记表中按事件复算已能对上却仍挂 pending
R5 ``code_suffix_consistency``    号段-后缀一致性（已由 dataset_health 的 code_suffix 覆盖）
R6 ``ledger_status_stale``        待办台账标「在跑」但无 owner 或长期无动作
R7 ``dividend_duplicate_effective`` 同标的同除权日同比例的有效分红记录重复

约定：
- 全部只读，不改 ``data/**``；结果由 ``tools/dataset_health_check.py`` 并入每日体检摘要，
  并单写 ``artifacts/dataset_health/self_consistency_<日期>.md``。
- advisory：本模块不给退出码，调用方不得把命中数挂到 CI 退出码上。
- 每条规则可在 ``config/self_consistency_rules.json`` 中逐条启停与覆盖阈值。
"""
from __future__ import annotations

import bisect
import csv
import json
import math
import time
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

import polars as pl

ROOT = Path(__file__).resolve().parents[3]
DEFAULT_CONFIG_PATH = ROOT / 'config' / 'self_consistency_rules.json'
DEFAULT_OUT_DIR = ROOT / 'artifacts' / 'dataset_health'

#: 因子恒定的判定容差（后复权因子为浮点，理论上应严格相等）
FLAT_TOLERANCE = 1e-9
#: 送转/配股触发「变化幅度不足」的最小理论摊薄比例（10 送 2 及以上）
MIN_EXPECTED_DILUTION = 0.10
#: 实际因子涨幅不足理论摊薄的该比例即判「不相称」
MIN_REALIZED_FRACTION = 0.50
#: 取消/否决与实施行的相近时间窗（自然日）；今日已知案例最大 333 天
DIVIDEND_WINDOW_DAYS = 366
#: 比例相同的判定容差（现金分红元/股、送转股/股）
RATIO_TOLERANCE = 1e-6
#: A11 事件复算「能对上」的最大相对误差
A11_MAX_CALC_ERR = 0.01
#: 待办台账「在跑」超过该天数未更新视为无近期动作
LEDGER_STALE_DAYS = 14

_IMPLEMENTED_PROGRESS = ('实施分配', '实施', '已实施')
_CANCEL_KEYWORDS = ('取消分配', '股东大会否决')
_CANCEL_RESOLVED = '已被替代'
_SPLIT_SHARE_REASONS = ('送股', '转增', '拆股', '送转', '合并')

RULE_TITLES = {
    'adj_factor_event_conflict': '复权因子与公司行为矛盾',
    'coverage_start_violation': '覆盖起点越界',
    'dividend_status_conflict': '取消/否决与实施记录并存',
    'a11_pending_backfillable': 'A11 可回填项仍挂 pending',
    'code_suffix_consistency': '号段-后缀一致性（接入确认）',
    'ledger_status_stale': '台账「在跑」无负责人/无近期动作',
    'dividend_duplicate_effective': '同除权日同比例重复计入',
}

RULE_CRITERIA = {
    'adj_factor_event_conflict': (
        '行情区间内存在送转/配股除权事件（stock_dividend.ex_date，按 share_div_fix 覆盖'
        'share_div、排除 no_ex_rights 与比例≤0）或拆分型股本变动（stock_shares.'
        'change_reason 含送股/转增/拆股/送转/合并），则后复权因子不得恒定'
        f'（极差 < {FLAT_TOLERANCE:g}）；且理论摊薄 ≥10% 时，事件后首个因子变化日的'
        '涨幅不得低于理论摊薄的 50%（停牌导致变化落在复牌首日，不按日历天数设上限）'),
    'coverage_start_violation': (
        'reviewed_coverage.coverage_start 不得晚于该标的本地行情末根日期'
        '（窗口落在交易期之外），且不得带 evidence 标记 snapshot_anchor_shift'
        '（把快照锚点当最早 ST 段起点）；「首个 ST 段晚于首个交易日」属 ST 覆盖正常口径，不判越界'),
    'dividend_status_conflict': (
        'progress 含「取消分配/股东大会否决」的行，若同标的在 ±366 自然日内存在'
        '现金与送转比例完全相同的「实施分配/实施/已实施」行（容差 1e-6），'
        '应标为被替代或清理重复占位；已标「已被替代」的视为已处理'),
    'a11_pending_backfillable': (
        'A11 残留登记表最新一份中 status 为 pending* 且按事件复算 calc_err ≤1% 的行，'
        '本地已能自证，不应继续挂 pending；无 calc_err 列的旧格式只统计不判命中'),
    'code_suffix_consistency': (
        '92xxxx 只允许 .BJ，900/901/902 只允许 .SH，43/83/87 允许 .BJ 或 .NQ；'
        '该扫描已由 dataset_health 的 code_suffix 项接入，本规则只确认接入状态，不重复扫描'),
    'ledger_status_stale': (
        'docs/ops/todo_ledger.csv 中 status=在跑 的行必须有 owner_session，'
        f'且 updated_at 距观察日不超过 {LEDGER_STALE_DAYS} 天'),
    'dividend_duplicate_effective': (
        '同一 ts_code 的同一 ex_date 下，ex_date 非空且 progress 非「已被替代」的记录中，'
        f'若至少两条的 cash_div 与 share_div 完全相同（容差 {RATIO_TOLERANCE:g}），'
        '判为同事件重复计入（复权按 ex_date 求和会双计）；同除权日不同比例视为独立事件，不命中'),
}

RULE_ACTIONS = {
    'adj_factor_event_conflict': '核对送转/配股公告与因子重建链路；事件成立则重算该标的因子',
    'coverage_start_violation': '把 coverage_start 校正到行情起点，或补该标的行情/登记缺口',
    'dividend_status_conflict': '人工确认后把被替代行标「已被替代」，终态行保留并注记',
    'a11_pending_backfillable': '按事件+价格复算结果把该行回填为 resolved，无需等外部原始件',
    'code_suffix_consistency': '无需动作：已由 dataset_health 的 code_suffix 项每日扫描',
    'ledger_status_stale': '补 owner_session 或改回待派/待验收；无实际动作不应长期占「在跑」',
    'dividend_duplicate_effective': (
        '人工确认后保留实施行，把旧占位行 progress 标「已被替代」、清空 ex_date 并在 '
        'source 追加 superseded_by，再重建该标的复权因子与行情前收'),
}


@dataclass
class RuleResult:
    key: str
    title: str
    status: str  # ok / hit / skipped / error
    hits: int
    codes: int
    rows: int
    detail: str
    criteria: str
    action: str
    samples: list[dict[str, Any]] = field(default_factory=list)
    elapsed_ms: int = 0

    def as_dict(self) -> dict[str, Any]:
        return {
            'key': self.key, 'title': self.title, 'status': self.status,
            'hits': self.hits, 'codes': self.codes, 'rows': self.rows,
            'detail': self.detail, 'criteria': self.criteria, 'action': self.action,
            'samples': self.samples, 'elapsed_ms': self.elapsed_ms,
        }

    def line(self) -> str:
        flag = '' if self.status == 'ok' else f' [{self.status}]'
        return (f'{self.key}（{self.title}）：{self.detail}，'
                f'命中 {self.hits} 行/{self.codes} 只，{self.elapsed_ms} ms{flag}')


def _default_config() -> dict[str, Any]:
    return {
        'enabled': True,
        'rules': {
            'adj_factor_event_conflict': {
                'enabled': True, 'flat_tolerance': FLAT_TOLERANCE,
                'min_expected_dilution': MIN_EXPECTED_DILUTION,
                'min_realized_fraction': MIN_REALIZED_FRACTION,
            },
            'coverage_start_violation': {
                'enabled': True, 'include_trading_tables': False},
            'dividend_status_conflict': {
                'enabled': True, 'window_days': DIVIDEND_WINDOW_DAYS,
                'ratio_tolerance': RATIO_TOLERANCE},
            'a11_pending_backfillable': {
                'enabled': True, 'max_calc_err': A11_MAX_CALC_ERR},
            'code_suffix_consistency': {'enabled': True},
            'ledger_status_stale': {
                'enabled': True, 'stale_days': LEDGER_STALE_DAYS},
            'dividend_duplicate_effective': {
                'enabled': True, 'ratio_tolerance': RATIO_TOLERANCE},
        },
    }


def load_config(path: Path | str | None = None) -> dict[str, Any]:
    """读规则开关与阈值；文件缺失或损坏时回落默认值（体检不应因此中断）。"""
    config = _default_config()
    target = Path(path) if path else DEFAULT_CONFIG_PATH
    if not target.is_file():
        return config
    try:
        payload = json.loads(target.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return config
    if not isinstance(payload, dict):
        return config
    config['enabled'] = bool(payload.get('enabled', True))
    overrides = payload.get('rules') or {}
    if isinstance(overrides, dict):
        for key, value in overrides.items():
            if key in config['rules'] and isinstance(value, dict):
                config['rules'][key].update(value)
    return config


def _disabled(key: str, reason: str) -> RuleResult:
    return RuleResult(
        key=key, title=RULE_TITLES[key], status='skipped', hits=0,
        codes=0, rows=0, detail=reason,
        criteria=RULE_CRITERIA[key], action=RULE_ACTIONS[key])


def _missing(key: str, detail: str) -> RuleResult:
    return RuleResult(
        key=key, title=RULE_TITLES[key], status='skipped', hits=0,
        codes=0, rows=0, detail=detail,
        criteria=RULE_CRITERIA[key], action=RULE_ACTIONS[key])


def _as_date(value: Any) -> date | None:
    if isinstance(value, date):
        return value
    if value is None:
        return None
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


def _quote_bounds(root: Path, codes: list[str]) -> pl.DataFrame:
    """按标的逐个读行情文件取起止日。

    只读覆盖清单涉及的几十只，避免整树扫 quotes/stock（约 5 千文件、12 秒）。
    """
    rows: list[dict[str, Any]] = []
    for code in codes:
        market = code.rsplit('.', 1)[-1].lower() if '.' in code else ''
        path = root / 'quotes' / 'stock' / market / f'{code}.parquet'
        if not path.is_file():
            continue
        dates = pl.read_parquet(path, columns=['date'])['date']
        dates = dates.drop_nulls()
        if dates.is_empty():
            continue
        rows.append({'ts_code': code, 'quote_min': dates.min(),
                     'quote_max': dates.max()})
    return pl.DataFrame(rows, schema={
        'ts_code': pl.String, 'quote_min': pl.Date, 'quote_max': pl.Date},
        orient='row')


def _trading_bounds(root: Path) -> pl.DataFrame | None:
    """涨跌停日表的逐标的首次出现日；表缺失时返回 None。"""
    files = sorted((root / 'meta' / 'limit' / 'daily').glob('limit_daily_*.parquet'))
    if not files:
        return None
    try:
        frame = (pl.scan_parquet([str(p) for p in files])
                 .select('ts_code', 'trade_date')
                 .group_by('ts_code')
                 .agg(pl.col('trade_date').min().alias('trade_min'))
                 .collect())
    except Exception:  # noqa: BLE001 - 交易表口径异常时退回只看行情
        return None
    return frame


def _r1_adj_factor(root: Path, options: dict[str, Any]) -> RuleResult:
    key = 'adj_factor_event_conflict'
    factor_path = root / 'factors' / 'stock_adj_factor.parquet'
    div_path = root / 'factors' / 'stock_dividend.parquet'
    shares_path = root / 'meta' / 'factors' / 'stock_shares.parquet'
    if not factor_path.is_file():
        return _missing(key, 'factors/stock_adj_factor.parquet 缺失')
    if not div_path.is_file():
        return _missing(key, 'factors/stock_dividend.parquet 缺失')

    flat_tol = float(options.get('flat_tolerance', FLAT_TOLERANCE))
    min_dilution = float(options.get('min_expected_dilution', MIN_EXPECTED_DILUTION))
    min_realized = float(options.get('min_realized_fraction', MIN_REALIZED_FRACTION))

    bounds = (pl.scan_parquet(factor_path)
              .select('ts_code', 'trade_date', 'hfq_factor')
              .group_by('ts_code')
              .agg(pl.col('trade_date').min().alias('quote_min'),
                   pl.col('trade_date').max().alias('quote_max'),
                   (pl.col('hfq_factor').max()
                    - pl.col('hfq_factor').min()).alias('factor_range'),
                   pl.len().alias('factor_rows'))
              .collect())

    div = pl.read_parquet(
        div_path, columns=['ts_code', 'ex_date', 'share_div', 'share_div_fix',
                           'no_ex_rights', 'rights_issue_ratio', 'cash_div'])
    # 复权计算以 share_div_fix 覆盖原始 share_div；no_ex_rights 表示该事件不影响
    # 除权价，按 0 处理；原始比例为空的占位行同样跳过。
    effective_share = pl.coalesce(
        [pl.col('share_div_fix'), pl.col('share_div')]).fill_null(0.0)
    div = div.with_columns(effective_share.alias('eff_share'))
    div = div.filter(
        pl.col('ex_date').is_not_null()
        & ~pl.col('no_ex_rights').fill_null(False)
        & ((pl.col('eff_share') > 0)
           | (pl.col('rights_issue_ratio').fill_null(0) > 0)))
    # 同日多行按送转比例求和，与复权计算器的 merge_same_day_events 同口径
    div = div.group_by(['ts_code', 'ex_date']).agg(
        pl.col('eff_share').sum().alias('share_div'),
        pl.col('rights_issue_ratio').fill_null(0).sum().alias('rights_issue_ratio'))
    events = div.join(bounds, on='ts_code', how='inner').filter(
        (pl.col('ex_date') >= pl.col('quote_min'))
        & (pl.col('ex_date') <= pl.col('quote_max')))

    shares_events = pl.DataFrame(schema={'ts_code': pl.String, 'ex_date': pl.Date})
    if shares_path.is_file():
        try:
            shares = pl.read_parquet(
                shares_path, columns=['ts_code', 'effective_date',
                                      'total_share', 'change_reason'])
            reason = pl.col('change_reason').fill_null('')
            pattern = '|'.join(_SPLIT_SHARE_REASONS)
            shares = (shares.sort(['ts_code', 'effective_date'])
                      .with_columns(pl.col('total_share')
                                    .diff().over('ts_code').alias('delta'))
                      .filter(pl.col('delta').is_not_null()
                              & (pl.col('delta').abs() > 0)
                              & reason.str.contains(pattern)))
            shares_events = (shares.join(bounds, on='ts_code', how='inner')
                             .filter((pl.col('effective_date') >= pl.col('quote_min'))
                                     & (pl.col('effective_date') <= pl.col('quote_max')))
                             .select('ts_code',
                                     pl.col('effective_date').alias('ex_date'))
                             .unique())
        except Exception:  # noqa: BLE001 - 股本表口径异常不阻断其余规则
            shares_events = pl.DataFrame(
                schema={'ts_code': pl.String, 'ex_date': pl.Date})

    flat_codes = bounds.filter(pl.col('factor_range') < flat_tol)['ts_code']
    event_codes = set(events['ts_code'].to_list()) | set(
        shares_events['ts_code'].to_list())
    flat_hits = sorted(code for code in flat_codes.to_list() if code in event_codes)

    # 变化幅度不足：只对送转事件做（配股因子变化由发行价决定；现金分红留 A11 复核）
    changes = (pl.scan_parquet(factor_path)
               .select('ts_code', 'trade_date', 'hfq_factor')
               .sort(['ts_code', 'trade_date'])
               .with_columns(
                   pl.col('hfq_factor').shift(1).over('ts_code').alias('prev_factor'),
                   pl.col('trade_date').shift(1).over('ts_code').alias('prev_date'),
                   pl.col('hfq_factor').diff().over('ts_code').alias('delta'))
               .filter(pl.col('delta').is_not_null()
                       & (pl.col('delta').abs() > 1e-12))
               .collect())
    by_code: dict[str, tuple[list[date], list[float]]] = {}
    for row in changes.iter_rows(named=True):
        dates, ratios = by_code.setdefault(row['ts_code'], ([], []))
        dates.append(row['trade_date'])
        # 涨幅 = 当日因子 / 前一日因子
        ratios.append(row['hfq_factor'] / row['prev_factor'])
    under: list[dict[str, Any]] = []
    for row in events.iter_rows(named=True):
        # 配股的理论因子变化由发行价折价决定（不是 1+配股比），只用送转判定
        expected = 1 + (row['share_div'] or 0)
        if expected - 1 < min_dilution:
            continue
        series = by_code.get(row['ts_code'])
        realized = 1.0
        if series:
            dates, ratios = series
            # 取「事件日及之后首个因子变化」：停牌时该变化落在复牌首日，
            # 不能按日历天数设上限，也不能取窗口内最后一个变化（可能只是后续现金分红）
            idx = bisect.bisect_left(dates, row['ex_date'])
            if idx < len(dates):
                realized = ratios[idx]
        if realized - 1 < min_realized * (expected - 1):
            under.append({
                'kind': 'underreact', 'ts_code': row['ts_code'],
                'ex_date': str(row['ex_date']),
                'expected_ratio': round(float(expected), 6),
                'realized_ratio': round(float(realized), 6)})

    hits = len(flat_hits) + len(under)
    samples: list[dict[str, Any]] = [
        {'kind': 'factor_flat', 'ts_code': code}
        for code in flat_hits[:8]]
    samples += under[:8]
    codes = len(flat_hits) + len({item['ts_code'] for item in under})
    detail = (f'送转/配股事件 {events.height} 行、拆分型股本变动 '
              f'{shares_events.height} 行；因子恒定 {len(flat_hits)} 只，'
              f'变化幅度不足 {len(under)} 行；命中合计 {hits}')
    return RuleResult(
        key=key, title=RULE_TITLES[key], status='hit' if hits else 'ok',
        hits=hits, codes=codes, rows=hits, detail=detail,
        criteria=RULE_CRITERIA[key], action=RULE_ACTIONS[key], samples=samples)


def _r2_coverage(root: Path, options: dict[str, Any]) -> RuleResult:
    key = 'coverage_start_violation'
    cov_path = root / 'meta' / 'st' / 'raw' / 'reviewed_coverage.parquet'
    if not cov_path.is_file():
        return _missing(key, 'meta/st/raw/reviewed_coverage.parquet 缺失')
    if not (root / 'quotes' / 'stock').is_dir():
        return _missing(key, 'quotes/stock 缺失，无法核对行情起点')

    cov = pl.read_parquet(cov_path, columns=['ts_code', 'coverage_start'])
    cov = cov.filter(pl.col('coverage_start').is_not_null())
    codes = cov['ts_code'].unique().to_list()
    bounds = _quote_bounds(root, codes)
    merged = cov.join(bounds, on='ts_code', how='left')
    if bool(options.get('include_trading_tables', False)):
        # 涨跌停日表由行情派生、起点必然不早于行情首日，默认不扫（省 12 秒）
        trading = _trading_bounds(root)
        if trading is not None:
            merged = merged.join(trading, on='ts_code', how='left')
        else:
            merged = merged.with_columns(
                pl.lit(None, dtype=pl.Date).alias('trade_min'))
    else:
        merged = merged.with_columns(pl.lit(None, dtype=pl.Date).alias('trade_min'))

    merged = merged.with_columns(
        pl.min_horizontal('quote_min', 'trade_min').alias('first_seen'))
    no_data = merged.filter(pl.col('first_seen').is_null())
    checkable = merged.filter(pl.col('first_seen').is_not_null())
    after_last = checkable.filter(
        pl.col('quote_max').is_not_null()
        & (pl.col('coverage_start') > pl.col('quote_max')))
    after_first = checkable.filter(
        pl.col('coverage_start') > pl.col('first_seen'))
    hits_frame = pl.concat([after_last, after_first]).unique(
        subset=['ts_code', 'coverage_start'])
    samples = [
        {'ts_code': row['ts_code'],
         'coverage_start': str(row['coverage_start']),
         'quote_min': str(row['quote_min']) if row['quote_min'] else None,
         'quote_max': str(row['quote_max']) if row['quote_max'] else None,
         'first_seen': str(row['first_seen'])}
        for row in hits_frame.head(8).iter_rows(named=True)]
    detail = (f'coverage {cov.height} 只：可核对 {checkable.height} 只，'
              f'无本地行情/交易记录 {no_data.height} 只；命中 {hits_frame.height} 只')
    return RuleResult(
        key=key, title=RULE_TITLES[key],
        status='hit' if hits_frame.height else 'ok',
        hits=hits_frame.height, codes=hits_frame.height, rows=hits_frame.height,
        detail=detail, criteria=RULE_CRITERIA[key], action=RULE_ACTIONS[key],
        samples=samples)


def _r3_dividend(root: Path, options: dict[str, Any]) -> RuleResult:
    key = 'dividend_status_conflict'
    path = root / 'factors' / 'stock_dividend.parquet'
    if not path.is_file():
        return _missing(key, 'factors/stock_dividend.parquet 缺失')
    window = int(options.get('window_days', DIVIDEND_WINDOW_DAYS))
    tol = float(options.get('ratio_tolerance', RATIO_TOLERANCE))
    columns = ['ts_code', 'ex_date', 'cash_div', 'share_div', 'progress',
               'report_period', 'plan_notice_date']
    frame = pl.read_parquet(path, columns=columns)
    progress = pl.col('progress').fill_null('')
    cancels = frame.filter(
        pl.any_horizontal([progress.str.contains(k) for k in _CANCEL_KEYWORDS])
        & (progress != _CANCEL_RESOLVED))
    impls = frame.filter(progress.is_in(list(_IMPLEMENTED_PROGRESS))
                         & pl.col('ex_date').is_not_null())

    hits: list[dict[str, Any]] = []
    unresolved = 0
    for row in cancels.iter_rows(named=True):
        anchor = (_as_date(row['ex_date'])
                  or _as_date(row['plan_notice_date'])
                  or _as_date(row['report_period']))
        if anchor is None:
            unresolved += 1
            continue
        same = impls.filter(pl.col('ts_code') == row['ts_code'])
        cancel_period = _as_date(row['report_period'])
        for impl in same.iter_rows(named=True):
            gap = abs((impl['ex_date'] - anchor).days)
            impl_period = _as_date(impl['report_period'])
            # 前一报告期的实施行与本年取消只是比例巧合，不算被替代
            if cancel_period is None or impl_period is None \
                    or impl_period < cancel_period:
                continue
            cash_ok = abs(float(row['cash_div'] or 0)
                          - float(impl['cash_div'] or 0)) <= tol
            share_ok = abs(float(row['share_div'] or 0)
                           - float(impl['share_div'] or 0)) <= tol
            if gap <= window and cash_ok and share_ok:
                hits.append({
                    'ts_code': row['ts_code'],
                    'cancel_ex_date': str(row['ex_date']) if row['ex_date'] else None,
                    'cancel_report_period': (str(row['report_period'])
                                             if row['report_period'] else None),
                    'progress': row['progress'],
                    'superseded_by_ex_date': str(impl['ex_date']),
                    'days': gap,
                })
                break
    samples = hits[:8]
    detail = (f'取消/否决行 {cancels.height} 行（其中 {unresolved} 行无日期锚点）；'
              f'命中同比例实施行 {len(hits)} 行')
    return RuleResult(
        key=key, title=RULE_TITLES[key], status='hit' if hits else 'ok',
        hits=len(hits), codes=len({h['ts_code'] for h in hits}), rows=len(hits),
        detail=detail, criteria=RULE_CRITERIA[key], action=RULE_ACTIONS[key],
        samples=samples)


def _latest_a11_registry(root: Path) -> Path | None:
    files = sorted((root / 'meta' / 'registry').glob(
        'a11_factor_without_action_*.csv'))
    return files[-1] if files else None


def _r4_a11(root: Path, options: dict[str, Any]) -> RuleResult:
    key = 'a11_pending_backfillable'
    path = _latest_a11_registry(root)
    if path is None:
        return _missing(key, 'meta/registry/a11_factor_without_action_*.csv 缺失')
    max_err = float(options.get('max_calc_err', A11_MAX_CALC_ERR))
    frame = pl.read_csv(path, infer_schema_length=0)
    if 'status' not in frame.columns:
        return _missing(key, f'{path.name} 缺 status 列')
    status = pl.col('status').fill_null('').str.to_lowercase()
    pending = frame.filter(status.str.contains('pending'))
    if 'calc_err' not in frame.columns:
        detail = (f'{path.name}：pending {pending.height} 行，但缺 calc_err 列，'
                  '无法判断可回填（旧格式只统计不判命中）')
        return RuleResult(
            key=key, title=RULE_TITLES[key], status='skipped', hits=0,
            codes=pending['ts_code'].n_unique() if pending.height else 0,
            rows=pending.height, detail=detail, criteria=RULE_CRITERIA[key],
            action=RULE_ACTIONS[key], samples=[])
    err = pl.col('calc_err').cast(pl.Float64, strict=False)
    hits_frame = pending.with_columns(err.alias('calc_err_f')).filter(
        pl.col('calc_err_f').is_not_null() & (pl.col('calc_err_f') <= max_err))
    samples = [
        {'ts_code': row['ts_code'], 'trade_date': row.get('trade_date'),
         'calc_err': round(float(row['calc_err_f']), 6)}
        for row in hits_frame.head(8).iter_rows(named=True)]
    detail = (f'{path.name}：pending {pending.height} 行，其中 calc_err≤'
              f'{max_err:g} 可回填 {hits_frame.height} 行；命中 {hits_frame.height}')
    return RuleResult(
        key=key, title=RULE_TITLES[key],
        status='hit' if hits_frame.height else 'ok',
        hits=hits_frame.height, codes=hits_frame['ts_code'].n_unique(),
        rows=hits_frame.height, detail=detail, criteria=RULE_CRITERIA[key],
        action=RULE_ACTIONS[key], samples=samples)


def _r5_code_suffix(root: Path) -> RuleResult:
    key = 'code_suffix_consistency'
    module = ROOT / 'src' / 'data' / 'quality' / 'code_suffix.py'
    health = ROOT / 'tools' / 'dataset_health_check.py'
    if not module.is_file():
        return _missing(key, 'src/data/quality/code_suffix.py 缺失')
    wired = False
    if health.is_file():
        text = health.read_text(encoding='utf-8', errors='ignore')
        wired = 'scan_store' in text and 'code_suffix' in text
    detail = ('已接入 dataset_health 的 code_suffix 项（同一扫描），本规则不重复造'
              if wired else 'code_suffix 扫描未在 dataset_health 中找到调用，需接入')
    return RuleResult(
        key=key, title=RULE_TITLES[key], status='ok' if wired else 'hit',
        hits=0 if wired else 1, codes=0, rows=0, detail=detail,
        criteria=RULE_CRITERIA[key], action=RULE_ACTIONS[key],
        samples=[] if wired else [{'missing_wiring': 'tools/dataset_health_check.py'}])


def _r6_ledger(root: Path, as_of: date, options: dict[str, Any]) -> RuleResult:
    key = 'ledger_status_stale'
    path = Path(options.get('ledger_path')
                or (ROOT / 'docs' / 'ops' / 'todo_ledger.csv'))
    if not path.is_file():
        return _missing(key, 'docs/ops/todo_ledger.csv 缺失')
    stale_days = int(options.get('stale_days', LEDGER_STALE_DAYS))
    rows: list[dict[str, Any]] = []
    with path.open('r', encoding='utf-8', newline='') as handle:
        for row in csv.DictReader(handle):
            if str(row.get('status') or '').strip() != '在跑':
                continue
            owner = str(row.get('owner_session') or '').strip()
            updated = _as_date(row.get('updated_at'))
            age = (as_of - updated).days if updated else None
            reason = ''
            if not owner:
                reason = '无 owner_session'
            elif age is None:
                reason = 'updated_at 不可解析'
            elif age > stale_days:
                reason = f'updated_at 落后 {age} 天（阈值 {stale_days}）'
            if reason:
                rows.append({
                    'id': row.get('id'), 'title': row.get('title'),
                    'owner_session': owner or None,
                    'updated_at': row.get('updated_at'), 'reason': reason})
    detail = f'在跑行命中 {len(rows)} 条（无负责人或超过 {stale_days} 天无更新）'
    return RuleResult(
        key=key, title=RULE_TITLES[key], status='hit' if rows else 'ok',
        hits=len(rows), codes=0, rows=len(rows), detail=detail,
        criteria=RULE_CRITERIA[key], action=RULE_ACTIONS[key],
        samples=rows[:8])


def _r7_dividend_duplicate(root: Path, options: dict[str, Any]) -> RuleResult:
    key = 'dividend_duplicate_effective'
    path = root / 'factors' / 'stock_dividend.parquet'
    if not path.is_file():
        return _missing(key, 'factors/stock_dividend.parquet 缺失')
    tol = float(options.get('ratio_tolerance', RATIO_TOLERANCE))
    decimals = max(0, min(9, int(round(-math.log10(tol))))) if tol > 0 else 6
    frame = pl.read_parquet(
        path, columns=['ts_code', 'ex_date', 'cash_div', 'share_div', 'progress'])
    effective = frame.filter(
        pl.col('ex_date').is_not_null()
        & (pl.col('progress').fill_null('') != _CANCEL_RESOLVED))
    # 同除权日同比例：复权按 (ts_code, ex_date) 求和时会双计；不同比例视为独立事件
    keys = ['ts_code', 'ex_date']
    grouped = (effective.with_columns([
        pl.col('cash_div').fill_null(0.0).round(decimals).alias('_cash'),
        pl.col('share_div').fill_null(0.0).round(decimals).alias('_share'),
    ])
        .group_by([*keys, '_cash', '_share']).len()
        .filter(pl.col('len') > 1))
    hits_frame = (grouped.group_by(keys)
                  .agg(pl.col('len').sum().alias('rows'),
                       pl.col('_cash').first().alias('cash_div'),
                       pl.col('_share').first().alias('share_div')))
    same_date = effective.group_by(keys).len().filter(pl.col('len') > 1)
    differing = same_date.join(
        hits_frame.select(keys), on=keys, how='anti')
    samples = [
        {'ts_code': row['ts_code'], 'ex_date': str(row['ex_date']),
         'rows': int(row['rows']), 'cash_div': row['cash_div'],
         'share_div': row['share_div']}
        for row in hits_frame.sort(['ts_code', 'ex_date']).head(8)
        .iter_rows(named=True)]
    detail = (f'有效分红记录 {effective.height} 行；同除权日同比例重复 '
              f'{hits_frame.height} 组 / {int(hits_frame["rows"].sum()) if hits_frame.height else 0} 行；'
              f'同除权日不同比例 {differing.height} 组（独立事件，不命中）')
    return RuleResult(
        key=key, title=RULE_TITLES[key],
        status='hit' if hits_frame.height else 'ok',
        hits=hits_frame.height, codes=hits_frame['ts_code'].n_unique(),
        rows=int(hits_frame['rows'].sum()) if hits_frame.height else 0,
        detail=detail, criteria=RULE_CRITERIA[key], action=RULE_ACTIONS[key],
        samples=samples)


def _guarded(result_factory, key: str) -> RuleResult:
    start = time.perf_counter()
    try:
        result = result_factory()
    except Exception as exc:  # noqa: BLE001 - 单条规则失败不得影响其余规则与日更退出码
        result = RuleResult(
            key=key, title=RULE_TITLES[key], status='error', hits=0,
            codes=0, rows=0, detail=f'规则执行失败：{exc}',
            criteria=RULE_CRITERIA[key], action=RULE_ACTIONS[key])
    result.elapsed_ms = int((time.perf_counter() - start) * 1000)
    return result


def run_rules(root: Path | str, as_of: date | None = None,
              enabled: list[str] | None = None,
              config_path: Path | str | None = None) -> list[RuleResult]:
    """执行全部（或被选中）的只读规则，返回按 R1~R7 顺序的结果。"""
    base = Path(root)
    today = as_of or date.today()
    config = load_config(config_path)
    if not config.get('enabled', True):
        return []
    rules = config.get('rules') or {}
    selected = set(enabled) if enabled else None
    results: list[RuleResult] = []
    for key, factory in (
        ('adj_factor_event_conflict',
         lambda: _r1_adj_factor(base, rules['adj_factor_event_conflict'])),
        ('coverage_start_violation',
         lambda: _r2_coverage(base, rules['coverage_start_violation'])),
        ('dividend_status_conflict',
         lambda: _r3_dividend(base, rules['dividend_status_conflict'])),
        ('a11_pending_backfillable',
         lambda: _r4_a11(base, rules['a11_pending_backfillable'])),
        ('code_suffix_consistency',
         lambda: _r5_code_suffix(base)),
        ('ledger_status_stale',
         lambda: _r6_ledger(base, today, rules['ledger_status_stale'])),
        ('dividend_duplicate_effective',
         lambda: _r7_dividend_duplicate(
             base, rules['dividend_duplicate_effective'])),
    ):
        if selected is not None and key not in selected:
            continue
        if not bool(rules.get(key, {}).get('enabled', True)):
            results.append(_disabled(key, '配置中已停用（config/self_consistency_rules.json）'))
            continue
        results.append(_guarded(factory, key))
    return results


def render_markdown(results: list[RuleResult], as_of: date,
                    total_elapsed_ms: int | None = None) -> str:
    hits = sum(r.hits for r in results)
    lines = [
        f'# 数值自洽性体检 {as_of.isoformat()}',
        '',
        f'- 规则数：{len(results)}；命中合计：{hits} 行/只'
        + (f'；总耗时 {total_elapsed_ms} ms' if total_elapsed_ms is not None else ''),
        '- 性质：只读 advisory，不阻断日更/CI 退出码；逐条可停用'
        '（`config/self_consistency_rules.json`）',
        '',
        '| 规则 | 状态 | 命中(行) | 涉及(只) | 耗时(ms) | 判据摘要 |',
        '|---|---|---:|---:|---:|---|',
    ]
    for r in results:
        lines.append(
            f'| {r.key}（{r.title}） | {r.status} | {r.hits} | {r.codes} '
            f'| {r.elapsed_ms} | {r.criteria} |')
    for r in results:
        lines += ['', f'## {r.key}（{r.title}）', '',
                  f'- 结论：{r.status}；{r.detail}',
                  f'- 判据：{r.criteria}',
                  f'- 建议动作：{r.action}']
        if r.samples:
            lines += ['', '抽样示例：', '']
            lines += [f'- {json.dumps(item, ensure_ascii=False)}'
                      for item in r.samples]
    return '\n'.join(lines) + '\n'


def summary_line(results: list[RuleResult]) -> str:
    if not results:
        return '数值自洽性：未启用'
    hit_rules = [r for r in results if r.hits]
    if not hit_rules:
        return f'数值自洽性：{len(results)} 条规则全部未命中'
    parts = '、'.join(f'{r.key}={r.hits}' for r in hit_rules)
    return f'数值自洽性：命中 {len(hit_rules)}/{len(results)} 条（{parts}）'
