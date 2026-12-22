# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/daily_update.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""正式因子面板构建入口。

把本地正式表（valuation_daily / income / balance / cashflow /
stock_shares / industry_pit_sw）合成为一张长面板，写入
``data/local_store/factors/factor_panel.parquet``。

CLI：
    python tools/factor_panel.py --dry-run           # 只打印行数/因子覆盖
    python tools/factor_panel.py --dry-run --mode incremental --date 2026-11-19  # 只打印当日行数
    python tools/factor_panel.py --apply --mode incremental --date 2026-11-19    # 当日截面 upsert
    python tools/factor_panel.py --apply             # 全量（valuation_daily 驱动，历史回补）

增量模式（``--mode incremental``）只计算目标交易日的当日截面，按 ``signal_date``
分区 upsert：该日期已有分区则覆盖、无则按日期顺序插入，其余分区流式原样搬运，
不重算历史。写盘一律「临时文件 → ``os.replace``」，失败不破坏原 parquet。

输出 schema：
    ts_code / signal_date / ep / bp / dy / b_ocf_ttm / roe_ttm / accruals
    / gross_margin / equity_basis / industry_l1 / ep_ind_pct / ...

所有财务字段均按 ``ann_date`` PIT 口径，绝不按 ``end_date`` 对齐。

估值空段回退：``valuation_daily`` 的 ``pb`` / ``dv_ratio`` 空段为 **2015–2017**
（2010–2014 与 2018 起为原生 baostock pbMRQ、非空），用预生成的
``valuation_pre2018_patch.parquet`` 回退补齐 ``bp`` / ``dy``，只作用于
``signal_date < 2018-01-01`` 且只填空值，不改动 ``valuation_daily`` 本身。
补丁的 ``bp`` 分母是「股东权益合计（含少数股东权益）」，比原生 baostock pbMRQ
（归母）系统性偏低约 1.6%，故用 ``equity_basis`` 显式标记：2015–2017 回填行标
``total_equity_incl_minority``，其余年份的原生行标 ``parent_equity``，
禁止跨段混为同口径（``dy`` 公式与原采集器一致，无口径偏差）。
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

import polars as pl
from loguru import logger

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

#: RD-9 标注口径与财务快照指纹（G-072），与 src/advice、src/alpha 的因子输出同一份常量。
from src.data.financials.store import FIN_SNAPSHOT, PIT_LAG_UNKNOWN  # noqa: E402
from src.utils.hashing import sha256_file  # noqa: E402

#: 默认正式表根（全量本地权威，无 staging 依赖）；``--store-root`` 可覆盖。
DATA_ROOT = ROOT / 'data/local_store'


def _paths(base: Path) -> dict[str, Path]:
    fin = base / 'meta' / 'financials'
    return {
        'valuation': fin / 'valuation_daily.parquet',
        #: 2015-2017 估值回退补丁（valuation_daily 的 pb/dv_ratio 空段即 2015-2017）
        'valuation_patch': fin / 'valuation_pre2018_patch.parquet',
        'income': fin / 'income.parquet',
        'balance': fin / 'balance.parquet',
        'cashflow': fin / 'cashflow.parquet',
        'industry': base / 'meta' / 'industry_pit' / 'industry_pit_sw.parquet',
        'out': base / 'factors' / 'factor_panel.parquet',
    }


#: 补丁生效上界（不含）：只回填 signal_date < 2018-01-01；补丁数据本身覆盖 2015-2017。
PRE2018_CUTOFF = date(2018, 1, 1)
#: ``equity_basis`` 取值：补丁口径（净资产含少数股东权益）与原生口径（归母）。
PATCH_EQUITY_BASIS = 'total_equity_incl_minority'
NATIVE_EQUITY_BASIS = 'parent_equity'

# ---- 因子字段注册 ----
# (输出列名, 计算公式描述, 来源表列表)
FACTOR_SPEC = [
    ('ep',          '1 / pe (pe > 0)',                      ['valuation']),
    ('bp',          '1 / pb (pb > 0)；2015-2017 用补丁（含少数股东权益），其余原生 baostock pbMRQ', ['valuation', 'valuation_patch']),
    ('dy',          'dv_ratio 直接取；2015-2017 用补丁 dp，其余取原生 dv_ratio', ['valuation', 'valuation_patch']),
    ('b_ocf_ttm',   '经营现金流TTM(元) / 总市值(元)（无量纲比率）', ['cashflow', 'valuation']),
    ('roe_ttm',     '归母净利TTM / 所有者权益（asof）',      ['income', 'balance']),
    ('accruals',    '(净利单季 − 经营CF单季) / 总资产 asof', ['income', 'cashflow', 'balance']),
    ('gross_margin','gross_profit / revenue * 100（asof）',  ['income']),
]


# ---------------------------------------------------------------------------
# 单季差分 + TTM 滚动（累计财报 → 单季 → 近 4 期和）
# ---------------------------------------------------------------------------

def _cum_to_quarterly(df: pl.DataFrame, value_col: str,
                      period_col: str = 'end_date') -> pl.DataFrame:
    """累计财报列 → 单季值（polars 向量化，跨年自动重置）。

    规则：
    - Q1 (month=3) 直接取原值
    - H1 (month=6) = H1 − Q1 同年
    - 9M (month=9) = 9M − H1 同年
    - 年报 (month=12) = 年报 − 9M 同年
    - 缺一期时 gap 自然为 null，由上游补齐逻辑处理

    返回新增 ``<value_col>_q`` 列的 df。
    """
    work = df.select(['ts_code', period_col, value_col]).with_columns([
        pl.col(period_col).dt.month().alias('month'),
        pl.col(period_col).dt.year().alias('year'),
    ])
    # 同年同代码，上一累计期（month 差 3 且 month 更小）
    prev = work.with_columns([
        pl.col(value_col).shift(1).over(['ts_code', 'year']).alias('_prev_val'),
        pl.col('month').shift(1).over(['ts_code', 'year']).alias('_prev_month'),
    ])
    prev = prev.with_columns(
        pl.when(pl.col('month') == 3)
        .then(pl.col(value_col))          # Q1
        .when((pl.col('month') - pl.col('_prev_month') == 3)
              & pl.col('_prev_val').is_not_null())
        .then(pl.col(value_col) - pl.col('_prev_val'))   # H1 / 9M / 年报
        .otherwise(None)
        .alias(f'{value_col}_q')
    )
    return prev.select(['ts_code', period_col, 'year', 'month', value_col, f'{value_col}_q'])


def ttm_from_quarterly(quarterly: pl.DataFrame, value_col: str,
                       date_col: str = 'ann_date',
                       end_col: str = 'end_date') -> pl.DataFrame:
    """单季值 → TTM 滚动（按 ann_date PIT 取最近 4 期单季求和）。

    输入 quarterly 必须含 ts_code / end_date / ann_date / ``<value_col>_q``。
    返回 ts_code / ann_date / ttm / end_date（TTM 的「最新报告期 end_date」）。
    """
    q = quarterly.filter(pl.col(f'{value_col}_q').is_not_null()).sort(['ts_code', date_col])
    ttm = q.with_columns(
        pl.col(f'{value_col}_q').rolling_sum(window_size=4).over('ts_code').alias('ttm')
    ).select(['ts_code', date_col, 'ttm', end_col])
    return ttm


# ---------------------------------------------------------------------------
# as-of 合并（按 ann_date / trade_date 对齐到信号日面板）
# ---------------------------------------------------------------------------

def asof_merge(panel: pl.DataFrame, factor: pl.DataFrame,
               value_cols: list[str],
               on: str = 'ts_code',
               panel_date: str = 'signal_date',
               factor_date: str = 'ann_date') -> pl.DataFrame:
    """对 panel 按 (ts_code, signal_date) 左连接 factor，取 factor_date <= signal_date 的最近一条。

    polars 原生 ``asof_join`` 按 key 分组 + 最近日期匹配，比 Python 循环快几个数量级。
    factor_date 只作匹配键，不作为值列带出（显式 drop 避免 ``_right`` 后缀冲突）。
    """
    factor = factor.select([on, factor_date, *value_cols]).sort([on, factor_date])
    panel = panel.sort([on, panel_date])
    out = panel.join_asof(
        factor, left_on=panel_date, right_on=factor_date, by=on,
    )
    # join_asof 会把 right 的 date 列带进来（自动加后缀），显式删掉避免累计冲突
    drop = [c for c in out.columns if c.endswith('_right')]
    if drop:
        out = out.drop(drop)
    # 恢复 panel 原顺序（按 signal_date, ts_code）
    return out.sort(['signal_date', 'ts_code'])


def _apply_pre2018_patch(panel: pl.DataFrame, patch_path: Path) -> pl.DataFrame:
    """用 2015-2017 估值补丁回填 ``bp`` / ``dy``，并写入 ``equity_basis`` 口径标记。

    空段为 2015–2017；2010–2014 与 2018 起为原生 baostock pbMRQ（归母）口径。

    - 只作用于 ``signal_date < PRE2018_CUTOFF``，且只回填当前为空的行，
      不覆盖正式估值表已有的值；补丁缺失时原样返回（不改变既有口径）。
    - ``bp`` 分母为「股东权益合计（含少数股东权益）」，比 2010–2014 / 2018 起
      原生 baostock pbMRQ（归母）系统性偏低：回填行标
      ``total_equity_incl_minority``，原生行标 ``parent_equity``，下游据此识别
      「补齐但带偏差」，不得跨段混为同口径。
    """
    if not patch_path.is_file():
        logger.warning('2015-2017 估值补丁不存在（{}），bp/dy 维持原样', patch_path)
        return panel.with_columns(
            pl.when(pl.col('bp').is_not_null()).then(pl.lit(NATIVE_EQUITY_BASIS))
            .otherwise(None).alias('equity_basis'))

    patch = (
        pl.read_parquet(patch_path,
                        columns=['ts_code', 'trade_date', 'bp', 'dp', 'equity_basis'])
        .filter(pl.col('trade_date') < PRE2018_CUTOFF)
        .select([
            'ts_code',
            pl.col('trade_date').alias('signal_date'),
            pl.col('bp').alias('bp_patch'),
            pl.col('dp').alias('dy_patch'),
            pl.col('equity_basis').alias('_patch_equity_basis'),
        ])
    )
    joined = panel.join(patch, on=['ts_code', 'signal_date'], how='left')
    bp_patched = pl.col('bp').is_null() & pl.col('bp_patch').is_not_null()
    dy_patched = pl.col('dy').is_null() & pl.col('dy_patch').is_not_null()
    counts = joined.select(
        bp_patched.sum().alias('bp'), dy_patched.sum().alias('dy')).row(0)
    out = joined.with_columns([
        pl.when(bp_patched).then(pl.col('bp_patch')).otherwise(pl.col('bp')).alias('bp'),
        pl.when(dy_patched).then(pl.col('dy_patch')).otherwise(pl.col('dy')).alias('dy'),
        pl.when(bp_patched).then(pl.col('_patch_equity_basis'))
        .when(pl.col('bp').is_not_null()).then(pl.lit(NATIVE_EQUITY_BASIS))
        .otherwise(None).alias('equity_basis'),
    ]).drop(['bp_patch', 'dy_patch', '_patch_equity_basis'])
    logger.info('2015-2017 估值补丁：bp 回填 {} 行 / dy 回填 {} 行（口径标记 {}）',
                int(counts[0]), int(counts[1]), PATCH_EQUITY_BASIS)
    return out


# ---------------------------------------------------------------------------
# 主构建流程
# ---------------------------------------------------------------------------

def build_panel(signal_dates: list[date] | None = None,
                root: Path | None = None) -> pl.DataFrame:
    """读正式表 → 合因子 → 输出长面板。

    signal_dates: 给定则只保留这些日期；None 则全量（valuation_daily 覆盖）。
    root: local_store 根，缺省 ``DATA_ROOT``。
    """
    paths = _paths(root or DATA_ROOT)
    logger.info('读估值驱动表 valuation_daily ...')
    val = pl.scan_parquet(paths['valuation']).select([
        pl.col('ts_code'),
        pl.col('trade_date').cast(pl.Date).alias('signal_date'),
        pl.col('pe').cast(pl.Float64),
        pl.col('pb').cast(pl.Float64),
        pl.col('dv_ratio').cast(pl.Float64),
        pl.col('total_mv').cast(pl.Float64),
    ])
    if signal_dates:
        val = val.filter(pl.col('signal_date').is_in(signal_dates))
    val = val.collect()
    logger.info('valuation_daily 驱动面板：{} 行 / {} 只 / {} 日',
                val.height, val['ts_code'].n_unique(), val['signal_date'].n_unique())

    # ---- 1. 纯估值因子（直接算） ----
    panel = val.with_columns([
        pl.when(pl.col('pe') > 0).then(pl.lit(1.0) / pl.col('pe'))
        .otherwise(None).alias('ep'),
        pl.when(pl.col('pb') > 0).then(pl.lit(1.0) / pl.col('pb'))
        .otherwise(None).alias('bp'),
        pl.col('dv_ratio').alias('dy'),
    ]).drop(['pe', 'pb', 'dv_ratio'])

    # ---- 1b. 2015-2017 估值回退补丁（bp / dy；空段即 2015-2017）----
    panel = _apply_pre2018_patch(panel, paths['valuation_patch'])

    # ---- 2. TTM 财务表预计算 ----
    # income
    logger.info('预计算 income 单季/TTM ...')
    inc_raw = pl.read_parquet(paths['income'], columns=[
        'ts_code', 'end_date', 'ann_date',
        'parent_net_profit', 'net_profit', 'revenue', 'gross_profit',
    ]).filter(pl.col('ann_date').is_not_null())
    inc_q = _cum_to_quarterly(inc_raw, 'parent_net_profit')
    inc_q = inc_q.join(_cum_to_quarterly(inc_raw, 'net_profit').select(
        ['ts_code', 'end_date', 'net_profit_q']),
        on=['ts_code', 'end_date'], how='left')
    inc_q = inc_q.join(_cum_to_quarterly(inc_raw, 'revenue').select(
        ['ts_code', 'end_date', 'revenue_q']),
        on=['ts_code', 'end_date'], how='left')
    inc_q = inc_q.join(_cum_to_quarterly(inc_raw, 'gross_profit').select(
        ['ts_code', 'end_date', 'gross_profit_q']),
        on=['ts_code', 'end_date'], how='left')
    # 加 ann_date 回关联
    inc_q = inc_q.join(inc_raw.select(['ts_code', 'end_date', 'ann_date']),
                       on=['ts_code', 'end_date'], how='left')
    inc_ttm = ttm_from_quarterly(inc_q, 'parent_net_profit').rename({'ttm': 'parent_net_profit_ttm'})
    net_profit_ttm = ttm_from_quarterly(inc_q, 'net_profit').rename({'ttm': 'net_profit_ttm'})

    # cashflow
    logger.info('预计算 cashflow 单季/TTM ...')
    cf_raw = pl.read_parquet(paths['cashflow'], columns=['ts_code', 'end_date', 'ann_date', 'operating_cf'])
    cf_q = _cum_to_quarterly(cf_raw, 'operating_cf')
    cf_q = cf_q.join(cf_raw.select(['ts_code', 'end_date', 'ann_date']),
                     on=['ts_code', 'end_date'], how='left')
    cf_ttm = ttm_from_quarterly(cf_q, 'operating_cf').rename({'ttm': 'operating_cf_ttm'})

    # balance（直接 asof 取，无需差分）
    logger.info('读 balance ...')
    bal = pl.read_parquet(paths['balance'], columns=['ts_code', 'end_date', 'ann_date', 'total_assets', 'total_equity'])

    # ---- 3. as-of 合并到面板 ----
    logger.info('asof 合并 income TTM ...')
    panel = asof_merge(panel, inc_ttm, ['parent_net_profit_ttm'],
                       panel_date='signal_date', factor_date='ann_date')
    logger.info('asof 合并 net_profit TTM ...')
    panel = asof_merge(panel, net_profit_ttm, ['net_profit_ttm'],
                       panel_date='signal_date', factor_date='ann_date')
    logger.info('asof 合并 cashflow TTM ...')
    panel = asof_merge(panel, cf_ttm, ['operating_cf_ttm'],
                       panel_date='signal_date', factor_date='ann_date')
    logger.info('asof 合并 balance ...')
    panel = asof_merge(panel, bal, ['total_assets', 'total_equity'],
                       panel_date='signal_date', factor_date='ann_date')

    # ---- 4. 合成 TTM 比率因子 ----
    logger.info('合成 TTM 比率因子 ...')
    panel = panel.with_columns([
        # b_ocf_ttm = 经营现金流TTM / 总市值：两侧同为「元」，直接相除得无量纲比率
        # （valuation_daily.total_mv 与 cashflow.operating_cf 均以元计，禁止再乘 1e4，
        #  否则整列小 1e4；口径与 src/alpha/factors/research_candidates.py 的 v_cfp 一致）
        (pl.col('operating_cf_ttm') / pl.col('total_mv')).alias('b_ocf_ttm'),
        # roe_ttm = 归母净利TTM / 所有者权益
        (pl.col('parent_net_profit_ttm') / pl.col('total_equity') * 100.0).alias('roe_ttm'),
    ])

    # ---- 5. accruals + gross_margin（单季口径，需 income_q/cashflow_q asof 最近一期）----
    logger.info('asof 合并单季口径 ...')
    # accruals 需要单季值，取 ann_date <= signal_date 的最近一期
    cf_single = cf_q.filter(pl.col('operating_cf_q').is_not_null()).select(
        ['ts_code', 'ann_date', 'operating_cf_q']).rename({'operating_cf_q': 'ocf_q'})
    inc_single = inc_q.filter(pl.col('net_profit_q').is_not_null()).select(
        ['ts_code', 'ann_date', 'net_profit_q', 'gross_profit_q', 'revenue_q'])
    panel = asof_merge(panel, cf_single, ['ocf_q'],
                       panel_date='signal_date', factor_date='ann_date')
    panel = asof_merge(panel, inc_single, ['net_profit_q', 'gross_profit_q', 'revenue_q'],
                       panel_date='signal_date', factor_date='ann_date')
    panel = panel.with_columns([
        # accruals = (Net Income − Operating CF) / Total Assets
        ((pl.col('net_profit_q') - pl.col('ocf_q')) / pl.col('total_assets')).alias('accruals'),
        # gross_margin = gross_profit / revenue * 100
        (pl.col('gross_profit_q') / pl.col('revenue_q') * 100.0).alias('gross_margin'),
    ])

    # ---- 6. 行业 PIT ----
    logger.info('asof 合并行业 PIT ...')
    ind = pl.read_parquet(paths['industry'], columns=[
        'ts_code', 'industry_l1', 'in_date', 'out_date'])
    # 把行业区间展开为每日映射（in_date ≤ signal_date < out_date）
    # 用 conditional asof_join：取 in_date <= signal_date 的最近一条，再校验 out_date
    ind_joinable = ind.with_columns(pl.col('in_date').alias('_id_anchor')).sort(['ts_code', 'in_date'])
    panel = panel.sort(['ts_code', 'signal_date'])
    panel = panel.join_asof(
        ind_joinable.select(['ts_code', 'in_date', 'out_date', 'industry_l1']),
        left_on='signal_date', right_on='in_date', by='ts_code',
    )
    # 校验 out_date（不是 null 且 < signal_date → 置空）
    panel = panel.with_columns(
        pl.when(pl.col('out_date').is_null()
                | (pl.col('out_date') >= pl.col('signal_date')))
        .then(pl.col('industry_l1'))
        .otherwise(None).alias('industry_l1')
    ).drop(['out_date'])
    panel = panel.sort(['signal_date', 'ts_code'])

    # ---- 7. 行业内分位示例（ep 行业内分位，用于 PIT 分层列示范）----
    logger.info('计算行业内 ep 分位 ...')
    panel = panel.with_columns([
        pl.col('ep').rank().over(['signal_date', 'industry_l1']).alias('_ep_rank'),
        pl.col('ep').count().over(['signal_date', 'industry_l1']).alias('_ep_n'),
    ]).with_columns(
        (pl.col('_ep_rank') / pl.col('_ep_n')).alias('ep_ind_pct')
    ).drop(['_ep_rank', '_ep_n'])

    # ---- 8. 只保留输出列 ----
    keep = ['ts_code', 'signal_date',
            'ep', 'bp', 'dy',
            'b_ocf_ttm', 'roe_ttm', 'accruals', 'gross_margin',
            'equity_basis', 'industry_l1', 'ep_ind_pct']
    out = panel.select([c for c in keep if c in panel.columns])
    return out


# ---------------------------------------------------------------------------
# 落盘（原子写：临时文件 → os.replace）
# ---------------------------------------------------------------------------

MANIFEST_SOURCES = [
    'meta/financials/valuation_daily.parquet',
    'meta/financials/valuation_pre2018_patch.parquet',
    'meta/financials/income.parquet',
    'meta/financials/balance.parquet',
    'meta/financials/cashflow.parquet',
    'meta/industry_pit/industry_pit_sw.parquet',
]


def _write_manifest(path: Path, rows: int, cols: list[str],
                    day: date | None = None,
                    day_rows: int | None = None) -> Path:
    """增量更新 manifest（保留既有字段），同样走临时文件 + 原子替换。"""
    mf = path.with_suffix('.manifest.json')
    try:
        manifest = json.loads(mf.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        manifest = {}
    now = datetime.now().isoformat()
    manifest.update({
        'table': 'factor_panel',
        'path': 'factors/factor_panel.parquet',
        'rows': rows,
        'bytes': path.stat().st_size,
        'sha256': sha256_file(path),
        'cols': cols,
        'updated_at': now,
        'sources': MANIFEST_SOURCES,
        'note': '日频因子面板；财报按 ann_date PIT，估值按 trade_date asof',
        # RD-9 强制标注：只记口径，不改任何因子数值
        'fin_snapshot': FIN_SNAPSHOT,
        'pit_lag_unknown': PIT_LAG_UNKNOWN,
        'neutralization': (
            'none：ep/bp/dy/b_ocf_ttm/roe_ttm/accruals/gross_margin 均为未中性化原始因子；'
            'ep_ind_pct 只是行业 L1 内分位示例列，不是行业/市值中性化后的因子。'
            '暴露方向：ep/bp/dy/b_ocf_ttm/roe_ttm/gross_margin 正向指向低估值与高质量，'
            'accruals 正向指向高应计（收益方向通常相反）。'),
        'pit_note': (
            '财务字段按 ann_date 对齐；三表无版本快照（G-072），'
            'ann_date−end_date 的真实延迟不可证，不得以「已按公告日对齐」代替。'),
    })
    manifest.setdefault('created_at', now)
    if day is not None:
        manifest['last_incremental_date'] = day.isoformat()
        manifest['last_incremental_rows'] = int(day_rows or 0)
    from src.data.manifest_semantics import apply_semantics  # noqa: PLC0415
    apply_semantics(manifest, 'factors/factor_panel.manifest.json')
    tmp = mf.with_name(mf.name + '.tmp')
    tmp.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + '\n',
                   encoding='utf-8')
    os.replace(tmp, mf)
    return mf


def _write_full(panel: pl.DataFrame, path: Path) -> None:
    """全量重建落盘：按 ``factor_panel`` 契约校验后原子写入并登记。"""
    from src.data.dataset_contracts import write_dataset  # noqa: PLC0415

    path.parent.mkdir(parents=True, exist_ok=True)
    root = path.parents[1]
    write_dataset('factor_panel', panel, rel_path='factors/factor_panel.parquet',
                  root=root, writer='tools/factor_panel.py')


def _upsert_day(panel: pl.DataFrame, day: date, path: Path) -> tuple[int, int]:
    """按 ``signal_date`` 分区 upsert：覆盖该日分区，其余行流式搬运。

    返回 (落盘后总行数, 被覆盖的旧分区行数)。不重算历史，也不把整表读进内存：
    旧表按 ``< day`` / ``> day`` 两段 lazy 扫描与新截面顺序拼接后 ``sink_parquet``，
    保持原有 (signal_date, ts_code) 升序。
    """
    tmp = path.with_name(path.name + '.tmp')
    replaced = 0
    from src.data.dataset_contracts import (  # noqa: PLC0415
        contract_for_key,
        register_dataset,
        validate_schema,
    )
    if path.is_file():
        stats = pl.scan_parquet(path).select(
            pl.len().alias('rows'),
            (pl.col('signal_date') == day).sum().alias('day_rows'),
        ).collect()
        before_rows = int(stats['rows'][0])
        replaced = int(stats['day_rows'][0] or 0)
        old = pl.scan_parquet(path)
        schema = old.collect_schema()
        new = panel.select([pl.col(name).cast(dtype) for name, dtype in schema.items()])
        key = pl.col('signal_date')
        combined = pl.concat([
            old.filter(key < day),
            new.lazy(),
            old.filter(key > day),
        ], how='vertical')
        total = before_rows - replaced + new.height
    else:
        new = panel
        combined = panel.lazy()
        total = panel.height
    validate_schema(contract_for_key('factor_panel'), new)
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        combined.sink_parquet(tmp, compression='zstd')
        os.replace(tmp, path)
    except BaseException:
        # 只清理本函数自建的临时件，原 parquet 未被触碰
        tmp.unlink(missing_ok=True)
        raise
    register_dataset('factor_panel', root=path.parents[1],
                     writer='tools/factor_panel.py', write_mode='incremental')
    return total, replaced


def _log_coverage(panel: pl.DataFrame) -> None:
    logger.info('行数={} 代码={} 日期={}',
                panel.height,
                panel['ts_code'].n_unique(),
                panel['signal_date'].n_unique())
    logger.info('列：{}', panel.columns)
    total = panel.height
    for col in panel.columns:
        if col in ('ts_code', 'signal_date', 'industry_l1'):
            continue
        n_null = panel[col].null_count()
        n_non = total - n_null
        pct = n_non / total * 100 if total else 0
        logger.info('  {}: {} / {} ({:.1f}%)', col, n_non, total, pct)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def _run_incremental(root: Path, day: date, apply: bool) -> int:
    """增量：只算目标交易日的当日截面，按 signal_date 分区 upsert 进正式表。"""
    out = _paths(root)['out']
    logger.info('增量模式：信号日 {}', day)
    t0 = datetime.now()
    panel = build_panel([day], root=root)
    elapsed = (datetime.now() - t0).total_seconds()
    logger.info('当日截面：{} 行 / {} 只（{:.1f}s）',
                panel.height, panel['ts_code'].n_unique(), elapsed)
    if panel.is_empty():
        logger.warning('该日无估值快照（非交易日或估值未更新），不写盘')
        return 0
    _log_coverage(panel)
    if not apply:
        logger.info('dry-run：未写盘（加 --apply 生效）')
        return 0
    total, replaced = _upsert_day(panel, day, out)
    mf = _write_manifest(out, total, panel.columns, day=day, day_rows=panel.height)
    check = pl.scan_parquet(out).select(
        pl.len().alias('rows'),
        (pl.col('signal_date') == day).sum().alias('day_rows'),
    ).collect()
    rows, day_rows = int(check['rows'][0]), int(check['day_rows'][0] or 0)
    if rows != total or day_rows != panel.height:
        raise RuntimeError(f'落盘校验不一致：期望 {total} 行 / 当日 {panel.height} 行，'
                           f'实测 {rows} 行 / 当日 {day_rows} 行')
    logger.info('已 upsert：总 {} 行（覆盖旧分区 {} 行 → 新 {} 行）；manifest {}',
                rows, replaced, day_rows, mf)
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description='正式因子面板构建')
    ap.add_argument('--apply', action='store_true', help='写入 parquet（默认 dry-run）')
    ap.add_argument('--dry-run', action='store_true', help='只打印 stats（不改盘）')
    ap.add_argument('--mode', choices=('full', 'incremental'), default='full',
                    help='full=全表重建（默认，历史回补）；incremental=按 signal_date 分区 upsert')
    ap.add_argument('--date', type=str, default=None, help='单日信号日 YYYY-MM-DD')
    ap.add_argument('--start', type=str, default=None, help='起始信号日 YYYY-MM-DD')
    ap.add_argument('--end', type=str, default=None, help='结束信号日 YYYY-MM-DD')
    ap.add_argument('--store-root', default=None,
                    help='local_store 根（默认 data/local_store）')
    args = ap.parse_args()

    root = Path(args.store_root) if args.store_root else DATA_ROOT
    if args.mode == 'incremental':
        if not args.date:
            raise SystemExit('incremental 模式必须给 --date（单日信号日 YYYY-MM-DD）')
        return _run_incremental(root, date.fromisoformat(args.date), apply=args.apply)

    signal_dates: list[date] | None = None
    if args.date:
        logger.warning('全量模式加 --date 会用单日截面覆盖整表；历史回补请用 --start/--end')
        signal_dates = [date.fromisoformat(args.date)]
    elif args.start and args.end:
        lo = date.fromisoformat(args.start)
        hi = date.fromisoformat(args.end)
        signal_dates = [lo + timedelta(days=i)
                        for i in range((hi - lo).days + 1)]

    logger.info('开始构建：dry_run={} apply={} dates={}',
                args.dry_run, args.apply,
                len(signal_dates) if signal_dates else '全量')

    t0 = datetime.now()
    panel = build_panel(signal_dates, root=root)
    dt = (datetime.now() - t0).total_seconds()

    logger.info('=== 构建完成（{:.1f}s）===', dt)
    _log_coverage(panel)

    if args.apply:
        out = _paths(root)['out']
        _write_full(panel, out)
        logger.info('已写入：{}', out)
        mf = _write_manifest(out, panel.height, panel.columns)
        logger.info('manifest：{}', mf)
    else:
        logger.info('dry-run：未写盘（加 --apply 生效）')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
