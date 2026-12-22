import polars as pl
from pathlib import Path

SRC = Path('work/数据时效与日更覆盖核查_2026-11-29_明细/contracts_末日与滞后.csv')
OUT = SRC.parent
d = pl.read_csv(SRC, infer_schema_length=0)

# 步骤覆盖：STEP_DATASETS 为准；以下为经 STEP_PLAN/STEP_SCRIPTS/manifest 核对的补充映射
OVERRIDE_STEP = {
    'quotes_stock': 'fill/build（行情采集→本地构建）',
    'quotes_fund': 'fund_quote',
    'quotes_index': 'build',
    'quotes_futures': 'futures',
    'fund_adj_factor': 'factor',
    'valuation_daily': 'valuation',
    'financials_income': 'valuation（collect_financials.py 增量）',
    'financials_balance': 'valuation（collect_financials.py 增量）',
    'financials_cashflow': 'valuation（collect_financials.py 增量）',
    'suspension_daily': 'suspension',
    'implied_suspension': 'implied_suspension',
    'index_valuation': 'index_valuation',
}
# 判定：latest / natural / report_period / design_low_freq / real_lag
VERDICT = {
    'financials_income': ('report_period', '报告期口径：最新 2026-09-30，三季报法定截止 2026-10-31，表内无更新缺口'),
    'financials_balance': ('report_period', '同上'),
    'financials_cashflow': ('report_period', '同上'),
    'margin_detail': ('natural', '交易所 T+1 披露，lag=1 正常'),
    'macro_market_margin': ('natural', '交易所汇总 T+1，lag=1 正常'),
    'fund_basic': ('natural', '名录 T+1 同步，lag=1 正常'),
    'st_daily_intervals': ('natural', '盘后由 ST 日截面回写，lag=1 正常'),
    'suspension_daily': ('natural', '盘后按日历−bar 生成，lag=1 正常'),
    'index_valuation': ('design_low_freq', '月末快照（max_lag_days=35），最新 2026-10-30 为 10 月末'),
    'index_weight_monthly': ('design_low_freq', '月末权重快照，2026-10-30 为 10 月末；11 月末未到'),
    'session_ledger': ('design_low_freq', 'max_lag_days=35，人工裁定台账按期更新'),
    'etf_pool': ('design_low_freq', '周更（step=pool，max_lag_days=35），lag=3 在设计内'),
    'st_coverage': ('design_low_freq', 'ST 覆盖台账按周批更新（standalone 2026-11-28），lag=8'),
    'st_supplement_coverage': ('design_low_freq', '补充区间覆盖台账按周批更新，lag=8'),
    'st_supplement_intervals': ('design_low_freq', '补充批次驱动：standalone 2026-11-28 已写，表内无新批次故末日停在 2025-04-30'),
    'st_namechange_intervals_tushare': ('design_low_freq', 'tushare 原始 feeder，派生 st_intervals 已到 11-26；原始表按需重采'),
    'stock_basic': ('natural', '名录日检，lag=4 在 max_lag=5 内（末日 11-23）'),
    'futures_contracts': ('natural', '合约元数据随期货步骤（lag=4 ≤5）'),
    'futures_roll_events': ('natural', '换月事件随期货步骤（lag=4 ≤5）'),
    'fund_corporate_actions': ('real_lag', '无日更步骤、无近期 standalone；2025-03-19 起未更新（412 个交易日）'),
    'etf_fee': ('real_lag', '按需表、无调度；2025-11-07 后新上市 ETF 无费率（256 个交易日）'),
    'cn_bond_index': ('real_lag', 'build_cn_bond_tables.py step=None，无调度；state_vector 的 y10 上游只到 11-12'),
    'cn_credit_yield_curve': ('real_lag', '同上，无调度'),
    'cn_treasury_yield_10y': ('real_lag', '同上；被 state_vector 引用，已滞后 11 个交易日'),
    'cn_treasury_yield_curve': ('real_lag', '同上，无调度'),
    'fund_share_change': ('real_lag', 'factors/fund_share_change 无步骤、无近期 standalone；止于 11-05'),
    'new_share': ('real_lag', '无步骤；limit_board.py:268 用它取发行价，11-11 后新上市缺发行价'),
    'universe_exclusions': ('real_lag', '无步骤；作为 layers 输入止于 11-11，晚于 11-27 的 layers 重建'),
    'name_history': ('real_lag', 'code_table 步骤在跑，但表止于 11-11（12 个交易日未更新）'),
    'trading_calendar': ('design_low_freq', '官方未来日历按需生成，末日 2026-12-31 覆盖到年末'),
    'stock_shares': ('design_low_freq', '股本事件表，周批手工（standalone 2026-11-28）；末日 11-27'),
}

rows = []
for r in d.iter_rows(named=True):
    key = r['key']
    step = r['steps'] or OVERRIDE_STEP.get(key, '')
    verdict, why = VERDICT.get(key, ('latest', '末日=最新交易日'))
    lag = int(r['trading_lag']) if r['trading_lag'] not in ('', None) else None
    if lag == 0:
        verdict, why = 'latest', '末日=最新交易日'
    rows.append({
        'key': key, 'label': r['label'], 'category': r['category'], 'rows': int(r['rows']),
        'max_date': r['max_date'], 'trading_lag': lag, 'max_lag_days': r['max_lag_days'],
        'step': step, 'coverage': '已接日更' if step else '未接调度',
        'verdict': verdict, 'evidence': why,
    })

out = pl.DataFrame(rows).sort(['trading_lag', 'key'], descending=[True, False], nulls_last=True)
out.write_csv(OUT / '各表时效判定_2026-11-29.csv')
out.filter(pl.col('verdict') == 'real_lag').sort('trading_lag', descending=True).write_csv(
    OUT / '该更没更_2026-11-29.csv')
out.filter(pl.col('coverage') == '未接调度').write_csv(OUT / '未接调度_2026-11-29.csv')

print('total', out.height)
for v in ('latest', 'natural', 'report_period', 'design_low_freq', 'real_lag'):
    s = out.filter(pl.col('verdict') == v)
    print(v, s.height, [x for x in s['key'].to_list()][:12])
print('no_step', out.filter(pl.col('coverage') == '未接调度').height,
      out.filter(pl.col('coverage') == '未接调度')['key'].to_list())
