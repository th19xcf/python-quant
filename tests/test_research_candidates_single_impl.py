"""研究候选「单一实现」回归：``tools/research/eval_factor_candidates.py`` 只剩薄封装。

背景：2026-12-19 盘点（`因子与策略实现度_2026-12-19.md` §7 第 1 条）发现
该脚本与 ``src/alpha/factors/research_candidates.py`` 各写一份价格/财务候选
实现。改造后脚本只做「后复权还原 → extended 因子注入 → 调唯一实现 → 并回原表」，
实算全部落在 L3 侧 ``research_candidates``。

本文件锁三件事：
1. 薄封装输出与改动前旧实现冻结的 golden（``GOLDEN_PRICE``）逐值一致；
2. 薄封装与唯一实现 ``research_candidates.compute_price_candidates`` 全序列一致；
3. 财务侧 ``build_financial_reports`` 与 ``build_pit_reports`` 同源同值。

预热区差异（已登记、不隐瞒）：旧脚本对 ``var(mkt_ret)`` 未满窗的窗口走裸除法，
得到 null 并向后传播；L3 口径按预注册
``docs/L3候选筛选预注册_2026-12-19.md`` §二 第 8 行「``var_m<=0`` 记 0」先给出
0 残差，因此每只股票前 330 根日线的 ``v_ivol_60`` / ``m_resid_mom_12_1`` 空值
起点不同。评估池剔除上市不足 250 日的新股，评估行不落在该预热区；330 根之后
两路逐值相同（本文件与 ``work/fix-factor-chain-20261219/`` 的全序列对拍均为 0 差异）。
"""

from __future__ import annotations

import importlib.util
import math
from datetime import date, timedelta
from pathlib import Path

import polars as pl
import pytest

from src.alpha.factors import research_candidates as candidates

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / 'tools' / 'research' / 'eval_factor_candidates.py'

#: 预热区长度（交易日）：旧实现 beta 未满窗给 null，L3 口径给 0。
WARMUP_BARS = 330
BARS = 520
CODES = (('000001.SZ', 10.0), ('600000.SH', 20.0), ('300001.SZ', 5.0))

#: 改动前旧实现在同一 fixture 上最后 6 行（600000.SH）的逐值输出。
GOLDEN_PRICE: list[dict] = [
    {'date': '2021-12-21', 'ts_code': '600000.SH',
     'l_amihud_20': 4.788843742959455e-11, 'm_dist_52w_high': -0.029036680709464635,
     'm_mom_12_1': 0.0009923836770300287, 'm_resid_mom_12_1': 0.06859673157717976,
     'm_reversal_5': -0.01567969917489198, 'v_downside_vol_60': 0.021894417452821058,
     'v_ivol_60': 0.023839444408608967, 'v_max_5d_21': 0.05212085288251078,
     'v_skew_60': -1.9586498739032865},
    {'date': '2021-12-22', 'ts_code': '600000.SH',
     'l_amihud_20': 4.8022475549541214e-11, 'm_dist_52w_high': -0.01919361818157206,
     'm_mom_12_1': 0.00016082957144480936, 'm_resid_mom_12_1': 0.06726228631263147,
     'm_reversal_5': -0.015788940741338076, 'v_downside_vol_60': 0.020642257785229153,
     'v_ivol_60': 0.022719496882524573, 'v_max_5d_21': 0.05212085288251078,
     'v_skew_60': -2.1552479157233275},
    {'date': '2021-12-23', 'ts_code': '600000.SH',
     'l_amihud_20': 4.815126734115805e-11, 'm_dist_52w_high': -0.009505941759491043,
     'm_mom_12_1': -0.0006799533354663323, 'm_resid_mom_12_1': 0.06590564909378754,
     'm_reversal_5': 0.05278086338999133, 'v_downside_vol_60': 0.020642257785229153,
     'v_ivol_60': 0.022709696197772678, 'v_max_5d_21': 0.05278086338999133,
     'v_skew_60': -2.1552704401611296},
    {'date': '2021-12-24', 'ts_code': '600000.SH',
     'l_amihud_20': 4.133018908901002e-11, 'm_dist_52w_high': 0.0,
     'm_mom_12_1': -0.001478102554128502, 'm_resid_mom_12_1': 0.06455235705937072,
     'm_reversal_5': 0.051598616925832674, 'v_downside_vol_60': 0.020642257785229153,
     'v_ivol_60': 0.022698171274626252, 'v_max_5d_21': 0.05278086338999133,
     'v_skew_60': -2.1552937297676515},
    {'date': '2021-12-27', 'ts_code': '600000.SH',
     'l_amihud_20': 4.806693427249539e-11, 'm_dist_52w_high': -0.05670538439267636,
     'm_mom_12_1': -0.002184449524789911, 'm_resid_mom_12_1': 0.0636656981075094,
     'm_reversal_5': -0.018413272736043984, 'v_downside_vol_60': 0.021901928761120713,
     'v_ivol_60': 0.02382046025895059, 'v_max_5d_21': 0.05278086338999133,
     'v_skew_60': -1.9587198091979694},
    {'date': '2021-12-28', 'ts_code': '600000.SH',
     'l_amihud_20': 4.8139104893327766e-11, 'm_dist_52w_high': -0.047545844758600575,
     'm_mom_12_1': -0.0027554656647714726, 'm_resid_mom_12_1': 0.061566857879690566,
     'm_reversal_5': -0.01905722826180334, 'v_downside_vol_60': 0.021901928761120713,
     'v_ivol_60': 0.023837968211273253, 'v_max_5d_21': 0.05278086338999133,
     'v_skew_60': -1.9587560539282387},
]


def _load_script():
    spec = importlib.util.spec_from_file_location(
        '_eval_factor_candidates_under_test', SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope='module')
def script():
    return _load_script()


def _days(count: int) -> list[date]:
    day = date(2020, 1, 1)
    out: list[date] = []
    while len(out) < count:
        if day.weekday() < 5:
            out.append(day)
        day += timedelta(days=1)
    return out


def _price_panel() -> tuple[pl.DataFrame, pl.DataFrame]:
    """与 ``work/fix-factor-chain-20261219/capture_golden.py`` 完全同一 fixture。"""
    days = _days(BARS)
    rows = []
    for index, day in enumerate(days):
        for code, base in CODES:
            drift = 1.0 + 0.003 * math.cos(index / 4.0 + len(code))
            close = base * drift * (1.0 + 0.01 * (index % 7))
            rows.append({
                'date': day, 'ts_code': code,
                'open': close * 0.995, 'high': close * 1.01,
                'low': close * 0.99, 'close': close,
                'pre_close': close * 0.997, 'volume': 1_000_000 + index * 1000,
                'amount': 3.0e8 + index * 1.0e5, 'hfq_factor': 1.0,
            })
    panel = pl.DataFrame(rows)
    mkt_rows = []
    for index, day in enumerate(days):
        ret = 0.004 * math.sin(index / 3.0) + 0.001 * (index % 5) - 0.001
        close = 3000.0 * (1.0 + ret)
        mkt_rows.append({'date': day, 'close': close,
                         'pre_close': close / (1.0 + ret)})
    mkt = pl.DataFrame(mkt_rows).with_columns(
        (pl.col('close') / pl.col('pre_close') - 1.0).alias('mkt_ret')
    ).select(['date', 'mkt_ret'])
    return panel, mkt


def _financial_frames() -> dict[str, pl.DataFrame]:
    inc, bal, cf = [], [], []
    ends = [(2019, 3), (2019, 6), (2019, 9), (2019, 12),
            (2020, 3), (2020, 6), (2020, 9), (2020, 12)]
    for step, (year, month) in enumerate(ends):
        end = date(year, month, 28 if month != 12 else 31)
        ann = end + timedelta(days=30)
        quarter = {3: 1, 6: 2, 9: 3, 12: 4}[month]
        cum_np = 100.0 + 20.0 * step + 5.0 * quarter
        cum_rev = 500.0 + 60.0 * step + 10.0 * quarter
        cum_cf = 80.0 + 15.0 * step
        inc.append({'ts_code': '000001.SZ', 'end_date': end, 'ann_date': ann,
                    'revenue': cum_rev, 'gross_profit': cum_rev * 0.3,
                    'parent_net_profit': cum_np})
        bal.append({'ts_code': '000001.SZ', 'end_date': end, 'ann_date': ann,
                    'total_assets': 2000.0 + 50.0 * step,
                    'total_equity': 900.0 + 30.0 * step})
        cf.append({'ts_code': '000001.SZ', 'end_date': end, 'ann_date': ann,
                   'operating_cf': cum_cf})
    return {'income': pl.DataFrame(inc), 'balance': pl.DataFrame(bal),
            'cashflow': pl.DataFrame(cf)}


def _patch_read_parquet(monkeypatch, frames: dict[str, pl.DataFrame]) -> None:
    original = pl.read_parquet

    def fake_read(path, *args, **kwargs):
        for key, frame in frames.items():
            if str(path).endswith(f'{key}.parquet'):
                return frame
        return original(path, *args, **kwargs)

    monkeypatch.setattr(pl, 'read_parquet', fake_read)


def test_price_wrapper_calls_single_implementation(script, monkeypatch):
    """薄封装必须调用唯一实现，而不是自带一份滚动计算。"""
    calls: list[tuple[int, int]] = []

    def stub(panel, market):
        calls.append((panel.height, market.height))
        out = panel.select(['date', 'ts_code']).unique()
        for name in candidates.PRICE_CANDIDATES:
            out = out.with_columns(pl.lit(0.125).cast(pl.Float64).alias(name))
        return out

    monkeypatch.setattr(candidates, 'compute_price_candidates', stub)
    panel, mkt = _price_panel()
    frame = panel.join(mkt, on='date', how='left').sort(['ts_code', 'date'])
    out = script.compute_price_candidates(frame)

    assert calls == [(panel.height, mkt.height)]
    for name in candidates.PRICE_CANDIDATES:
        assert set(out[name].unique().to_list()) == {0.125}


def test_price_wrapper_matches_single_implementation(script):
    panel, mkt = _price_panel()
    frame = panel.join(mkt, on='date', how='left').sort(['ts_code', 'date'])
    out = script.compute_price_candidates(frame).sort(['ts_code', 'date'])
    expected = candidates.compute_price_candidates(
        frame.select(['date', 'ts_code', 'open', 'high', 'low', 'close',
                      'pre_close', 'volume', 'amount']), mkt
    ).sort(['ts_code', 'date'])

    assert out.height == expected.height == panel.height
    for name in candidates.PRICE_CANDIDATES:
        left = out[name].to_list()
        right = expected[name].to_list()
        assert [value is None for value in left] == [
            value is None for value in right], f'{name} 空值位置改变'
        for ours, theirs in zip(left, right, strict=True):
            if ours is None:
                continue
            assert ours == pytest.approx(theirs, rel=1e-12, abs=1e-15), name


def test_price_wrapper_reproduces_frozen_legacy_values(script):
    panel, mkt = _price_panel()
    frame = panel.join(mkt, on='date', how='left').sort(['ts_code', 'date'])
    out = script.compute_price_candidates(frame).sort(['ts_code', 'date'])
    tail = out.tail(len(GOLDEN_PRICE))
    keys = ('date', 'ts_code', *candidates.PRICE_CANDIDATES)
    got = []
    for row in tail.iter_rows(named=True):
        got.append({key: (row[key].isoformat() if hasattr(row[key], 'isoformat')
                          else row[key]) for key in keys})

    codes = [item['ts_code'] for item in got]
    assert codes == [item['ts_code'] for item in GOLDEN_PRICE]
    for ours, frozen in zip(got, GOLDEN_PRICE, strict=True):
        assert ours['date'] == frozen['date']
        for name in candidates.PRICE_CANDIDATES:
            assert ours[name] == pytest.approx(frozen[name], rel=1e-12, abs=1e-15)


def test_price_wrapper_agrees_beyond_warmup(script):
    """预热区外两路逐值一致（本仓全序列对拍见 work/ 证据目录）。"""
    panel, mkt = _price_panel()
    frame = panel.join(mkt, on='date', how='left').sort(['ts_code', 'date'])
    ours = script.compute_price_candidates(frame).sort(['ts_code', 'date'])
    theirs = candidates.compute_price_candidates(
        frame.select(['date', 'ts_code', 'open', 'high', 'low', 'close',
                      'pre_close', 'volume', 'amount']), mkt
    ).sort(['ts_code', 'date'])
    assert ours.height == theirs.height
    bars = ours.with_columns(
        pl.int_range(0, pl.len()).over('ts_code').alias('bar'))['bar'].to_list()
    for name in candidates.PRICE_CANDIDATES:
        left = ours[name].to_list()
        right = theirs[name].to_list()
        for bar, a, b in zip(bars, left, right, strict=True):
            if bar < WARMUP_BARS:
                continue
            assert (a is None) == (b is None), f'{name} bar={bar} 空值不一致'
            if a is not None:
                assert a == pytest.approx(b, rel=1e-12, abs=1e-15), f'{name} bar={bar}'


def test_financial_reports_delegate_to_single_implementation(script, monkeypatch):
    frames = _financial_frames()
    _patch_read_parquet(monkeypatch, frames)
    got = script.build_financial_reports().sort(['ts_code', 'end_date'])
    expected = candidates.build_pit_reports(
        frames['income'], frames['balance'], frames['cashflow']
    ).sort(['ts_code', 'end_date'])

    assert got.height == expected.height == 8
    assert got.columns == expected.columns
    last = got.tail(1).to_dicts()[0]
    assert last['q_roe_ttm'] == pytest.approx(0.23423423423423423, rel=1e-12)
    assert last['q_ocf_to_profit'] == pytest.approx(0.7115384615384616, rel=1e-12)
    assert got.equals(expected)


def test_declared_duplicates_removed(script):
    """旧脚本不得再保留第二份滚动实现（函数体只剩封装动作）。"""
    source = SCRIPT.read_text(encoding='utf-8')
    assert source.count('def compute_price_candidates(') == 1
    assert source.count('rolling_mean(window_size=60, min_samples=40)') == 0
    assert script.compute_price_candidates.__doc__ is not None
    assert 'research_candidates' in script.compute_price_candidates.__doc__
