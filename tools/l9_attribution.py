#!/usr/bin/env python3
"""L9 归因层：ETF 底仓 + 红利 sleeve 的收益拆解（施工图新增层）。

执行计划 Third Part §L9 要求：
- ``etf_base``：三只 ETF 等权组合拆成股票 / 债券 / 黄金三部分贡献 + 再平衡收益；
- ``dividend``：拆成「一直满仓持有 510880」+「PB 择时增减」两部分；
  **若择时贡献 ≤0 必须写进 verdict**；
- 完整归因另含三类输出（本轮新增，均只读、缺字段即 ``requires_data``）：
  ``industry`` 行业贡献（按 ``industry`` 列分组）、``style`` 风格贡献
  （``style_<name>_exposure`` 列 × 风格因子收益）、``right_tail`` 右尾贡献
  （正向收益行的上分位贡献与占比，按构造非负）。
- 验收：``gap = 组合独立计算的总收益 − 资产类加权和``，相差 < 2pp 才算通过。
  组合总收益必须来自与分项无关的路径：优先 live 组合净值序列
  ``live/portfolio/nav.csv``（``nav`` / ``equity`` / ``total_value``）的首尾比，
  其次前向记录里的组合级 ``portfolio_return`` / ``total_return`` 列；两者都不
  可用时 gap 记 ``null``、状态 ``not_independently_verifiable``，**不退回
  ``Σ(权重×实际收益)`` 自证**（两侧同源会让系统性偏差互相抵消）。

数据来自只读前向记录 ``work/oos_forward/records.csv``（L8）。当记录尚未
回填实际收益时，verdict 明确写 ``not_executed``，**不编造归因数字**。

用法::

    python tools/l9_attribution.py --json        # 出归因 verdict（或 not_executed）
    python tools/l9_attribution.py --selfcheck   # 口径自检（含对账基准用例）
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any, cast

ROOT = Path(__file__).resolve().parents[1]
RECORD = ROOT / 'work' / 'oos_forward' / 'records.csv'
NAV = ROOT / 'live' / 'portfolio' / 'nav.csv'
STYLE_RETURNS = ROOT / 'work' / 'oos_forward' / 'style_returns.csv'
OUT = ROOT / 'docs' / 'evidence' / 'l9_attribution_verdict.json'

BASE_CODES = {'510300.SH': 'equity', '511010.SH': 'bond', '518880.SH': 'gold'}
DIV_CODE = '510880.SH'
TOLERANCE_PP = 2.0
NAV_VALUE_COLUMNS = ('nav', 'equity', 'total_value')
INDUSTRY_FIELD = 'industry'
STYLE_PREFIX = 'style_'
STYLE_SUFFIX = '_exposure'
RIGHT_TAIL_Q = 0.2
MIN_TAIL_ROWS = 5
ADDITIVITY_EPS = 1e-12


def load_filled(path: Path = RECORD) -> list[dict[str, Any]]:
    """只读已回填实际收益的前向行（按 sleeve_version 分段）。"""
    import csv

    if not path.is_file():
        return []
    with path.open(encoding='utf-8', newline='') as f:
        rows = [dict(r) for r in csv.DictReader(f)]
    return [r for r in rows if r.get('actual_return') not in (None, '')]


def attribute_base(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """etf_base 按股票/债券/黄金拆分；各资产贡献 = Σ(权重 × 实际收益)。"""
    contrib = {'equity': 0.0, 'bond': 0.0, 'gold': 0.0}
    n = 0
    for r in rows:
        code = r.get('ts_code', '')
        if r.get('sleeve', '') != 'etf_base' or code not in BASE_CODES:
            continue
        w, ret = float(r.get('weight') or 0.0), float(r.get('actual_return') or 0.0)
        contrib[BASE_CODES[code]] += w * ret
        n += 1
    total = sum(contrib.values())
    return {'contributions': {k: round(v, 6) for k, v in contrib.items()},
            'sum': round(total, 6), 'rows': n}


def attribute_dividend(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """dividend 拆成满仓持有 + PB 择时增减；择时贡献 = 实际 − 满仓基准。

    满仓基准需要同期 510880 的原始（未加权）收益，前向记录的 actual_return
    已按 weight 折算且扣成本，故此处只能从 ``sleeve_version`` 断点前后分离：
    v2 权重 0 → 择时贡献 = 0（已淘汰，不再持有）。真实择时贡献必须等 v1
    段回填且与满仓对照列齐全后才能计算，缺数据时标记 ``insufficient``。
    """
    v1 = [r for r in rows if r.get('sleeve') == DIV_CODE or r.get('ts_code') == DIV_CODE]
    v1 = [r for r in v1 if r.get('sleeve_version') != 'v2' and r.get('actual_return')]
    v2 = [r for r in rows if r.get('ts_code') == DIV_CODE
          and r.get('sleeve_version') == 'v2' and r.get('actual_return')]
    return {
        'full_hold_return': None if not v1 else round(
            sum(float(r['actual_return']) for r in v1), 6),
        'timing_contribution': None,  # 缺满仓对照列，不能从加权收益反推
        'status': 'insufficient' if v1 else 'disabled_v2_only',
        'v1_rows': len(v1), 'v2_rows': len(v2),
        'note': 'v2 起 PB 择时已淘汰、权重 0，择时贡献为 0；v1 段择时贡献需满仓对照列，'
                '当前前向记录未登记该列，不可从加权收益反推。',
    }


def _is_blank(value: Any) -> bool:
    return value is None or str(value).strip() == ''


def attribute_industry(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """行业贡献：按 ``industry`` 列分组，组贡献 = Σ(权重 × 实际收益)。

    加总关系：``sum``（已归类之和）``+ unclassified`` = ``total``（全部行加权和）。
    任一行缺 ``industry`` 不静默补值，计入 ``unclassified`` 并暴露行数；
    ``weight`` / ``actual_return`` 缺值同样跳过并计入 ``skipped_rows``。
    """
    contrib: dict[str, float] = {}
    unclassified = 0.0
    raw_total = 0.0
    n_classified = n_unclassified = n_skipped = 0
    for row in rows:
        weight, ret = row.get('weight'), row.get('actual_return')
        if _is_blank(weight) or _is_blank(ret):
            n_skipped += 1
            continue
        try:
            weighted = float(cast(float, weight)) * float(cast(float, ret))
        except (TypeError, ValueError):
            n_skipped += 1
            continue
        raw_total += weighted
        label = str(row.get(INDUSTRY_FIELD) or '').strip()
        if not label:
            unclassified += weighted
            n_unclassified += 1
            continue
        contrib[label] = contrib.get(label, 0.0) + weighted
        n_classified += 1
    if not n_classified:
        return {
            'status': 'requires_data' if n_unclassified or n_skipped
                      else 'not_executed',
            'required_fields': ['industry', 'weight', 'actual_return'],
            'reason': ('输入行缺 industry 列或该列全空，行业贡献不出数；'
                       '不从 ts_code 推断或回填行业标签'
                       if n_unclassified or n_skipped else
                       '无带 weight / actual_return 的输入行'),
            'rows': 0, 'unclassified_rows': n_unclassified,
            'contributions': {},
        }
    return {
        'status': 'ok',
        'contributions': {k: round(v, 6) for k, v in sorted(contrib.items())},
        'sum': round(sum(contrib.values()), 6),
        'unclassified': round(unclassified, 6),
        'total': round(raw_total, 6),
        'rows': n_classified,
        'unclassified_rows': n_unclassified,
        'skipped_rows': n_skipped,
        'additive': abs(sum(contrib.values()) + unclassified - raw_total)
                    <= ADDITIVITY_EPS,
    }


def _style_factors(rows: list[dict[str, Any]]) -> dict[str, str]:
    """从 ``style_<name>_exposure`` 列名提取 {因子名: 列名} 清单。"""
    factors: dict[str, str] = {}
    for column in {key for row in rows for key in row}:
        if column.startswith(STYLE_PREFIX) and column.endswith(STYLE_SUFFIX):
            name = column[len(STYLE_PREFIX):-len(STYLE_SUFFIX)]
            if name:
                factors[name] = column
    return factors


def attribute_style(rows: list[dict[str, Any]],
                    style_returns: dict[str, float] | None = None) -> dict[str, Any]:
    """风格贡献：``style_<name>_exposure`` × 同期 ``<name>`` 风格因子收益。

    输入需同时具备每行风格暴露列与 ``style_returns``（按月 / 按期的因子收益）;
    任一缺失即 ``requires_data``，**不用行业或资产类收益替代风格收益**。
    加总关系：``sum``（各曝光对收益的加权暴露 × 因子收益之和）应等于
    ``total``（Σ 暴露列 × 因子收益），``additive`` 记录两者是否在 1e-12 内。
    """
    returns = {k: float(v) for k, v in (style_returns or {}).items()}
    factors = _style_factors(rows)
    missing_returns = sorted(set(factors) - set(returns))
    missing_exposure = sorted(set(returns) - set(factors))
    if not factors:
        return {
            'status': 'requires_data' if rows else 'not_executed',
            'required_fields': ['style_<name>_exposure', 'style_returns.<name>'],
            'reason': '输入行无 style_<name>_exposure 暴露列，风格贡献不出数；'
                      '不以行业或资产类收益替代风格因子收益',
            'factors': [], 'contributions': {},
        }
    if missing_returns or missing_exposure:
        missing_ret = missing_returns or '无'
        missing_exp = missing_exposure or '无'
        return {
            'status': 'requires_data',
            'required_fields': ['style_returns.' + name for name in missing_returns]
                               + ['style_' + name + '_exposure'
                                  for name in missing_exposure],
            'reason': f'风格暴露列与因子收益未一一对应：缺收益 {missing_ret}，'
                      f'缺暴露 {missing_exp}；不补值、不出数',
            'factors': sorted(factors),
            'missing_returns': missing_returns,
            'missing_exposure': missing_exposure,
            'contributions': {},
        }
    contrib: dict[str, float] = {}
    total = 0.0
    used = 0
    skipped = 0
    for row in rows:
        try:
            exposures = {name: float(row[column]) for name, column in factors.items()}
        except (KeyError, TypeError, ValueError):
            skipped += 1
            continue
        used += 1
        for name, exposure in exposures.items():
            value = exposure * returns[name]
            contrib[name] = contrib.get(name, 0.0) + value
            total += value
    if not used:
        return {
            'status': 'requires_data',
            'required_fields': sorted(factors.values()),
            'reason': '风格暴露列存在但无任何行可解析为数值，风格贡献不出数',
            'factors': sorted(factors), 'contributions': {},
        }
    return {
        'status': 'ok',
        'contributions': {k: round(v, 6) for k, v in sorted(contrib.items())},
        'sum': round(sum(contrib.values()), 6),
        'total': round(total, 6),
        'factors': sorted(factors),
        'style_returns': {k: round(returns[k], 6) for k in sorted(factors)},
        'rows': used,
        'skipped_rows': skipped,
        'additive': abs(sum(contrib.values()) - total) <= ADDITIVITY_EPS,
    }


def attribute_right_tail(rows: list[dict[str, Any]], *,
                         quantile: float = RIGHT_TAIL_Q) -> dict[str, Any]:
    """右尾贡献：正向收益行中收益最高的 ``quantile`` 部分贡献了多少总正收益。

    定义（全部按 ``weight × actual_return`` 计）：
    - ``positive_total``：所有行的正向贡献之和（≤0 的行按 0 计）；
    - ``tail_positive``：按实际收益降序取前 ``max(1, ⌊n × quantile⌋)`` 行的正向贡献之和；
    - ``contribution`` = ``tail_positive``（按构造非负）；
    - ``share`` = ``tail_positive / positive_total``（分母为 0 时记 0.0）。
    样本不足 ``MIN_TAIL_ROWS`` 行或全为负向收益时返回 ``requires_data``，
    不放大样本、不以 0 冒充「无右尾」。
    """
    weighted: list[tuple[float, float]] = []  # (实际收益, 加权贡献)
    skipped = 0
    for row in rows:
        weight, ret = row.get('weight'), row.get('actual_return')
        if _is_blank(weight) or _is_blank(ret):
            skipped += 1
            continue
        try:
            ret_value = cast(float, ret)
            weighted.append((float(ret_value), float(cast(float, weight)) * float(ret_value)))
        except (TypeError, ValueError):
            skipped += 1
    if not weighted:
        return {
            'status': 'not_executed',
            'required_fields': ['weight', 'actual_return'],
            'reason': '无带 weight / actual_return 的已回填行，右尾贡献不出数',
            'observations': 0,
        }
    if len(weighted) < MIN_TAIL_ROWS:
        return {
            'status': 'requires_data',
            'required_fields': ['weight', 'actual_return'],
            'reason': f'样本 {len(weighted)} 行 < 最少 {MIN_TAIL_ROWS} 行，'
                      '右尾贡献不出数；不放大样本',
            'observations': len(weighted),
            'min_observations': MIN_TAIL_ROWS,
            'skipped_rows': skipped,
        }
    positive_total = sum(max(value, 0.0) for _, value in weighted)
    if positive_total <= 0:
        return {
            'status': 'requires_data',
            'required_fields': ['actual_return'],
            'reason': '全部行加权收益 ≤0，无正向收益可拆右尾；不以 0 冒充结果',
            'observations': len(weighted),
            'positive_total': 0.0,
            'skipped_rows': skipped,
        }
    ranked = sorted(weighted, key=lambda item: item[0], reverse=True)
    k = max(1, min(len(ranked), int(len(ranked) * quantile) or 1))
    tail = ranked[:k]
    tail_positive = sum(max(value, 0.0) for _, value in tail)
    return {
        'status': 'ok',
        'quantile': quantile,
        'observations': len(weighted),
        'tail_observations': k,
        'contribution': round(tail_positive, 6),
        'positive_total': round(positive_total, 6),
        'share': round(tail_positive / positive_total, 6),
        'tail_min_return': round(tail[-1][0], 6),
        'skipped_rows': skipped,
    }


def load_style_returns(path: Path = STYLE_RETURNS) -> dict[str, float]:
    """只读风格因子收益 ``work/oos_forward/style_returns.csv``（列：style,return）。

    缺文件或列不合法时返回空字典，由 ``attribute_style`` 判 ``requires_data``。
    """
    import csv

    if not path.is_file():
        return {}
    with path.open(encoding='utf-8', newline='') as f:
        reader = csv.DictReader(f)
        if not {'style', 'return'} <= set(reader.fieldnames or []):
            return {}
        result: dict[str, float] = {}
        for row in reader:
            name = (row.get('style') or '').strip()
            raw = (row.get('return') or '').strip()
            if not name or not raw:
                continue
            try:
                result[name] = float(raw)
            except ValueError:
                continue
    return result


def load_portfolio_nav(path: Path = NAV) -> list[tuple[str, float]]:
    """只读 live 组合净值序列 ``(date, 净值)``，作为独立总收益来源。

    接受 ``nav`` / ``equity`` / ``total_value`` 任一列；缺文件、缺列或无有效
    数值时返回空列表，由调用方判 ``not_independently_verifiable``，不在此处
    退化为任何加权求和。
    """
    import csv

    if not path.is_file():
        return []
    series: dict[str, float] = {}
    with path.open(encoding='utf-8', newline='') as f:
        reader = csv.DictReader(f)
        columns = reader.fieldnames or []
        value_col = next((c for c in NAV_VALUE_COLUMNS if c in columns), None)
        if value_col is None or 'date' not in columns:
            return []
        for row in reader:
            date = (row.get('date') or '').strip()
            raw = (row.get(value_col) or '').strip()
            if not date or not raw:
                continue
            try:
                series[date] = float(raw)
            except ValueError:
                continue
    return sorted(series.items())


def portfolio_total_return(nav: list[tuple[str, float]]) -> float | None:
    """净值序列首尾比算组合总收益；不足两期或首值非正时无定义。"""
    if len(nav) < 2:
        return None
    first, last = nav[0][1], nav[-1][1]
    if first <= 0:
        return None
    return last / first - 1.0


def _independent_total(rows: list[dict[str, Any]],
                       nav: list[tuple[str, float]]) -> tuple[float | None, str]:
    """组合总收益只走独立路径；取不到返回 ``None``，不做加权求和兜底。

    独立路径与分项（``Σ 权重×实际收益``）不同源：
    ① live 净值序列首尾比，直接来自账户/组合层净值；
    ② 前向记录的组合级收益列，按日期几何链式累乘。
    """
    total = portfolio_total_return(nav)
    if total is not None:
        return total, 'live_portfolio_nav'
    for column in ('portfolio_return', 'total_return'):
        by_date: dict[str, float] = {}
        for index, row in enumerate(rows):
            value = row.get(column)
            if value is None:
                continue
            raw = str(value).strip()
            if not raw:
                continue
            try:
                by_date[str(row.get('date') or index)] = float(raw)
            except ValueError:
                continue
        if by_date:
            accumulated = 1.0
            for key in sorted(by_date):
                accumulated *= 1.0 + by_date[key]
            return accumulated - 1.0, f'records.{column}'
    return None, 'unavailable'


def build_verdict(rows: list[dict[str, Any]] | None = None, *,
                  nav: list[tuple[str, float]] | None = None,
                  style_returns: dict[str, float] | None = None) -> dict[str, Any]:
    """组合独立总收益对账；``nav`` 为 None 时读默认 live 净值文件。

    完整归因的 ``industry`` / ``style`` / ``right_tail`` 三类输出与资产类拆分
    并列：缺字段或样本不足时各自返回 ``requires_data`` / ``not_executed``，
    不影响资产类对账结果，也不以 0 或推断值填充。
    """
    rows = load_filled() if rows is None else rows
    if not rows:
        return {
            'schema': 'l9-attribution-verdict-v3',
            'state': 'not_executed',
            'industry': {'status': 'not_executed',
                         'required_fields': ['industry'],
                         'reason': '无已回填实际收益行'},
            'style': {'status': 'not_executed',
                      'required_fields': ['style_<name>_exposure',
                                          'style_returns.<name>'],
                      'reason': '无已回填实际收益行'},
            'right_tail': {'status': 'not_executed',
                           'required_fields': ['weight', 'actual_return'],
                           'reason': '无已回填实际收益行'},
            'reason': '前向记录无已回填实际收益行（2026-12 起记录、次月回填），'
                      '归因不出数；本 verdict 仅登记口径，不编造数字。',
            'readiness': {
                'filled_rows': 0,
                'required_for_execution': 'records.csv 的 actual_return 列出现非空值'
                                         '（README: 次月末回填）',
                'required_for_acceptance': 'live/portfolio/nav.csv 至少两期净值，'
                                          '或 records 出现组合级 portfolio_return 列'
                                          '（独立总收益，不与分项同源）',
                'earliest_eval': '2027-01 月末（2026-12 信号的次月回填后）',
                'mechanism': '回填后本工具自动从 not_executed 切到 partial 并出归因，'
                             '无需改代码；v2 红利 sleeve 权重 0，择时贡献恒为 0。',
            },
            'acceptance': {'tolerance_pp': TOLERANCE_PP, 'evaluated': False},
        }
    if nav is None:
        nav = load_portfolio_nav()
    if style_returns is None:
        style_returns = load_style_returns()
    base = attribute_base(rows)
    div = attribute_dividend(rows)
    attributed = base['sum'] + (div['full_hold_return'] or 0.0)
    total, total_source = _independent_total(rows, nav)
    if total is None:
        gap_pp: float | None = None
        evaluated = False
        within = False
    else:
        gap_pp = round((total - attributed) * 100, 4)
        evaluated = True
        within = abs(gap_pp) < TOLERANCE_PP
    return {
        'schema': 'l9-attribution-verdict-v3',
        'state': 'partial',
        'etf_base': base,
        'dividend': div,
        'industry': attribute_industry(rows),
        'style': attribute_style(rows, style_returns),
        'right_tail': attribute_right_tail(rows),
        'attributed_sum': round(attributed, 6),
        'total': None if total is None else round(total, 6),
        'total_source': total_source,
        'benchmark_independent': evaluated,
        'gap_definition': 'portfolio_total - attributed_sum',
        'reconciliation_gap_pp': gap_pp,
        'acceptance': {
            'tolerance_pp': TOLERANCE_PP,
            'pass': within if evaluated else None,
            'evaluated': evaluated,
            'status': (('pass' if within else 'fail') if evaluated
                       else 'not_independently_verifiable'),
            'benchmark_source': total_source,
            'note': ('组合总收益来自独立路径（live 净值首尾比 / 组合级收益列），'
                     'gap<2pp 方可判验收通过'
                     if evaluated else
                     '缺 live 净值与组合级收益列，组合总收益无独立来源；'
                     'gap 记 null，不退回 Σ(权重×实际收益) 自证，不判通过'),
        },
    }


def selfcheck() -> list[dict[str, Any]]:
    rows = [
        {'ts_code': '510300.SH', 'sleeve': 'etf_base', 'sleeve_version': 'v1',
         'weight': '0.500000', 'actual_return': '0.030000'},
        {'ts_code': '511010.SH', 'sleeve': 'etf_base', 'sleeve_version': 'v1',
         'weight': '0.500000', 'actual_return': '0.010000'},
        {'ts_code': '510880.SH', 'sleeve': 'dividend', 'sleeve_version': 'v2',
         'weight': '0.000000', 'actual_return': '0.000000'},
    ]
    # 独立路径：组合净值首尾比 1.02/1.00 = 2%，与加权和 0.5*3%+0.5*1% 对齐
    nav_aligned = [('2026-10-31', 1.0), ('2026-11-30', 1.02)]
    # 独立路径：净值涨 5%，加权和仍 2%，差异 3pp 必须暴露
    nav_divergent = [('2026-10-31', 1.0), ('2026-11-30', 1.05)]
    v = build_verdict(rows, nav=[])  # 自检不依赖本机是否已有 live 净值文件
    base = attribute_base(rows)
    va = build_verdict(rows, nav=nav_aligned)
    vd = build_verdict(rows, nav=nav_divergent)
    industry_rows = [
        {'weight': '0.5', 'actual_return': '0.03', 'industry': '银行'},
        {'weight': '0.5', 'actual_return': '0.01', 'industry': '医药'},
    ]
    style_rows = [
        {'weight': '0.6', 'actual_return': '0.02',
         'style_value_exposure': '0.5', 'style_momentum_exposure': '0.1'},
        {'weight': '0.4', 'actual_return': '0.01',
         'style_value_exposure': '-0.2', 'style_momentum_exposure': '0.3'},
    ]
    style_returns = {'value': 0.04, 'momentum': 0.02}
    tail_rows = [
        {'weight': '0.1', 'actual_return': f'{0.01 * i:.6f}'}
        for i in range(1, 11)
    ]
    industry = attribute_industry(industry_rows)
    style = attribute_style(style_rows, style_returns)
    tail = attribute_right_tail(tail_rows)
    return [
        {'case': '无回填数据 → not_executed 不编造',
         'pass': build_verdict([])['state'] == 'not_executed'},
        {'case': 'etf_base 三类贡献求和',
         'pass': abs(base['sum'] - (0.5 * 0.03 + 0.5 * 0.01)) < 1e-9},
        {'case': 'v2 红利择时不计择时贡献',
         'pass': v['dividend']['status'] == 'disabled_v2_only'
         and v['dividend']['timing_contribution'] is None},
        {'case': '缺独立总收益来源 → gap 记 null、不判通过',
         'pass': v['benchmark_independent'] is False
         and v['reconciliation_gap_pp'] is None
         and v['acceptance']['pass'] is None
         and v['acceptance']['status'] == 'not_independently_verifiable'},
        {'case': '独立净值与加权和一致 → gap≈0 且判通过',
         'pass': va['total_source'] == 'live_portfolio_nav'
         and va['benchmark_independent'] is True
         and abs(va['reconciliation_gap_pp']) < TOLERANCE_PP
         and va['acceptance']['pass'] is True},
        {'case': '独立净值偏离加权和 → gap 暴露且判 fail',
         'pass': abs(vd['reconciliation_gap_pp'] - 3.0) < 1e-6
         and vd['acceptance']['pass'] is False
         and vd['acceptance']['status'] == 'fail'},
        {'case': '缺 industry/style/右尾样本 → requires_data 不填数',
         'pass': v['industry']['status'] == 'requires_data'
         and v['style']['status'] == 'requires_data'
         and v['right_tail']['status'] == 'requires_data'
         and v['industry']['contributions'] == {}},
        {'case': '行业贡献可加总',
         'pass': industry['status'] == 'ok'
         and industry['additive'] is True
         and abs(industry['sum'] - 0.02) < 1e-9},
        {'case': '风格贡献可加总',
         'pass': style['status'] == 'ok'
         and style['additive'] is True
         and abs(style['sum'] - 0.02) < 1e-9},
        {'case': '右尾贡献非负且不超过总正收益',
         'pass': tail['status'] == 'ok'
         and 0.0 <= tail['contribution'] <= tail['positive_total']
         and abs(tail['contribution'] - 0.019) < 1e-9},
    ]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description='L9 归因 verdict（只读前向记录）')
    ap.add_argument('--json', action='store_true')
    ap.add_argument('--selfcheck', action='store_true')
    ap.add_argument('--apply', action='store_true', help='写出 verdict JSON')
    args = ap.parse_args(argv)

    if args.selfcheck:
        rows = selfcheck()
        ok = all(r['pass'] for r in rows)
        payload = {'all_pass': ok, 'checks': rows}
        print(json.dumps(payload, ensure_ascii=False, indent=2) if args.json
              else '\n'.join(f"[{'OK' if r['pass'] else 'FAIL'}] {r['case']}" for r in rows))
        return 0 if ok else 1

    v = build_verdict()
    if args.apply:
        OUT.parent.mkdir(parents=True, exist_ok=True)
        OUT.write_text(json.dumps(v, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
        print(f'[apply] verdict → {OUT}')
    print(json.dumps(v, ensure_ascii=False, indent=2))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
