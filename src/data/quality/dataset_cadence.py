#!/usr/bin/env python3

r"""数据集更新频率与停更状态登记（唯一真源）。

来源：2026-11-29 实测盘点（`work/数据时效与日更覆盖核查_2026-11-29.md`）。
盘点出 14 张表未进 `tools/daily_update.py::STEP_PLAN`；本模块为每张表登记
「频率 + 唯一触发入口 + 负责方式」，并单独登记「源端停供/人工按需」的表，
使停更表有明确状态、不再被当作普通落后反复排查。

登记口径（机器可读）：

- ``cadence``：``daily`` / ``weekly`` / ``monthly`` / ``event``；
- ``gate``：若接入日更，使用的门控（``iso_week`` 每周首个交易日、
  ``iso_month`` 每月首个交易日、``manual`` 不进日更）；
- ``entrypoint``：唯一触发入口（命令 + 参数），必须可直接复制执行；
- 停更表另登记 ``since``（停更基准日）、``evidence``（实测依据）、
  ``resume``（恢复条件）。

本模块只描述，不执行任何命令、不写数据。
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date
from pathlib import Path

#: 数据根（与 dataset_contracts 一致）
DEFAULT_ROOT = 'data/local_store'
#: 源端恢复后自动撤销的停更标记（由 source_recovery 写入）
STALE_REVOKED_REL = 'meta/registry/stale_revoked.json'


@dataclass(frozen=True)
class CadenceEntry:
    key: str
    label: str
    cadence: str
    gate: str
    entrypoint: str
    owner: str
    note: str = ''


@dataclass(frozen=True)
class StaleEntry:
    key: str
    label: str
    status: str
    since: str
    evidence: str
    resume: str


CADENCE: dict[str, CadenceEntry] = {
    e.key: e for e in [
        CadenceEntry(
            'fund_corporate_actions', '场内基金除权事件清单', 'monthly', 'iso_month',
            'python tools/build_fund_corporate_actions.py --no-write && '
            'python tools/build_fund_corporate_actions.py --promote',
            '月更（每月首个交易日；先对拍再替换）',
            '本地派生表；范围沿用旧表 193 只非 ETF（对拍需要），全市场 755 只有 2,646 事件，扩围属另一次口径决策。'),
        CadenceEntry(
            'etf_fee', 'ETF 管理费/托管费/销售服务费', 'monthly', 'iso_month',
            'python tools/fetch_etf_fee.py --stage apply',
            '月更（每月首个交易日；东财抓取，需节流）',
            '东财 fundf10/jbgk + jjfl 页面抓取，518 只约 1000 次请求。'),
        CadenceEntry(
            'index_weight_monthly', '指数月末权重', 'monthly', 'iso_month',
            'python tools/pull_index_weight.py --phase fetch && '
            'python tools/pull_index_weight.py --phase build && '
            'python tools/pull_index_weight.py --phase validate',
            '月末日更（可接 STEP_PLAN）',
            '月末快照，11 月末未到，10-30 为最近一期。'),
        CadenceEntry(
            'session_ledger', '会话/裁定台账', 'monthly', 'iso_month',
            'python tools/build_session_ledger.py --apply',
            '月更（每月首个交易日重建；registry 已归位 meta/anomalies）',
            '重建结果与 2026-11-13 人工审计版逐行一致（0 字段差异）后已接管。'),
        CadenceEntry(
            'st_namechange_intervals_tushare', 'tushare 更名区间原始表', 'weekly', 'iso_week',
            'python tools/sync_st_name_history.py sync-em && '
            'python tools/sync_st_name_history.py sync-candidates && '
            'python tools/sync_st_name_history.py apply && '
            'python tools/sync_st_name_history.py verify',
            '周批（st 步骤前）',
            '备用原始源；派生 st_intervals 已到最新，原始表滞后不影响下游。'),
        CadenceEntry(
            'fund_share_change', '基金份额变动/拆分', 'daily', 'auto',
            'python tools/refresh_dividend_daily.py --skip-stock',
            '日更 dividend 步骤内产出',
            '已由 dividend 步骤每日产出；末日 2026-11-05 是因之后无新拆分事件，非漏跑。'),
        CadenceEntry(
            'new_share', '新股发行价', 'weekly', 'iso_week',
            'python tools/build_new_share.py --apply --refresh',
            '周更（每周首个交易日）',
            '2026-11-29 重抓后 ipo_date 仍止于 11-11，属源端无新增。'),
        CadenceEntry(
            'universe_exclusions', '可交易剔除清单', 'weekly', 'iso_week',
            'python tools/build_universe_exclusions.py --as-of <latest>',
            '周更（与 layers 同步）',
            '作为 L0–L5 输入，须与 layers 同批重建。'),
        CadenceEntry(
            'cn_bond_index', '中债债券指数', 'weekly', 'iso_week',
            'python tools/fetch_cn_bond_data.py --since <自动推导> && '
            'python tools/build_cn_bond_tables.py --apply',
            '周更（每周首个交易日；EMPTY 只记 info）',
            '与国债曲线共用 fetch+build；--since 由日更按 staging 末日自动推导。'),
        CadenceEntry(
            'cn_treasury_yield_curve', '中债国债收益率曲线', 'weekly', 'iso_week',
            'python tools/fetch_cn_bond_data.py --since <自动推导> && '
            'python tools/build_cn_bond_tables.py --apply',
            '周更（同 cn_bond_index，一次构建两张表）',
            ''),
        CadenceEntry(
            'cn_treasury_yield_10y', '10Y 国债收益率', 'weekly', 'iso_week',
            'python tools/treasury_yield.py collect --years <yyyy> --refresh-current && '
            'python tools/treasury_yield.py build && python tools/treasury_yield.py publish --yes',
            '周更（collect→build→publish 三段，缺一不可）',
            'publish 只追加 build 的候选，跳过 build 会出现 added=0。'),
        CadenceEntry(
            'cn_credit_yield_curve', '中债中短期票据收益率曲线(AAA)', 'weekly', 'iso_week',
            'python tools/build_credit_yield_curve.py --fetch',
            '周更（源端恢复后）',
            '2026-11-13 起接口返回空，暂按停更登记。'),
        CadenceEntry(
            'stock_shares', '股本变动', 'weekly', 'iso_week',
            'python tools/fill_free_float_shares.py --fetch',
            '周更（每周首个交易日，联网重抓）',
            '不定期事件表，周批足够；30 天兜底。'),
        CadenceEntry(
            'source_drift_probe', '源端字段级行为漂移探针', 'monthly', 'manual',
            'python tools/source_drift_probe.py --month <YYYY-MM>',
            '月更（每月首个交易日；单连接串行，限流即停）',
            '各接口取一日样本比上月基线：非空率降 >5pp、零值占比升 >10pp、量级 ×10/×0.1 才报警。'),
        CadenceEntry(
            'trading_calendar', '官方未来交易日历', 'monthly', 'iso_month',
            'python tools/build_trading_calendar.py --apply',
            '月更（每月首个交易日；超集守卫：仅追加，不改历史）',
            '末日 2026-12-31，覆盖到年末即可。'),
    ]
}

STALE: dict[str, StaleEntry] = {
    e.key: e for e in [
        StaleEntry(
            'fund_corporate_actions', '场内基金除权事件清单', 'source_stalled',
            '2025-03-19',
            '本地派生表（basis=local_adj_factor），`--no-write` 复算与正式表一致；'
            'scope 为旧表 193 只非 ETF 标的，2025-03 后该范围内无新跳变。'
            '不是抓取失败，是范围与口径停滞。',
            '扩围到当前在库 LOF/封闭式基金后重跑 `--promote`，并把 scope 写入 manifest。'),
        StaleEntry(
            'etf_fee', 'ETF 管理费/托管费/销售服务费', 'manual_not_wired',
            '2025-11-07',
            '构建于 2026-11-11（518 行、core 153/153 覆盖、双源对拍 consistent），'
            '之后未再运行；抓取入口正常，属未接线而非源端停供。',
            '接入月度抓取（约 1000 请求、需节流）后自动恢复；新上市 ETF 缺费率时应以「未知」处理。'),
        StaleEntry(
            'cn_credit_yield_curve', '中债中短期票据收益率曲线(AAA)', 'source_empty',
            '2026-11-12',
            '`build_credit_yield_curve.py --fetch` 对 2026-11-13 起区间返回空，'
            '脚本按 DG 规则报 EMPTY 并拒绝把空当“无数据”；同源国债曲线仍可取到 11-27。',
            '源端恢复返回非空后重跑 `--fetch`；恢复前回测不得引用 11-12 之后的信用利差。'),
        StaleEntry(
            'st_namechange_intervals_tushare', 'tushare 更名区间原始表', 'standby_source',
            '2026-11-04',
            '原始 feeder 未接调度；派生 `meta/st/intervals` 已到 2026-11-26，'
            '下游不受影响。',
            '若派生链改回直读原始表，先跑 `tools/sync_st_name_history.py --apply`。'),
    ]
}

#: 2026-11-29 实测：申万指数源端可返回 2026-11-27，本地止于 11-16，属采集缺口
SW_INDUSTRY_NOTE = ('申万指数（akshare index_hist_sw）实测可取到 2026-11-27；'
                    '本地 quotes/index/sw 止于 11-16，属增量采集未跑，不是上游停更。')


def cadence_of(key: str) -> CadenceEntry | None:
    return CADENCE.get(key)


def revoked_keys(store_root: Path | str | None = None) -> set[str]:
    """已由源端恢复探测撤销的停更键；未给 store_root 时视为空集。"""
    if store_root is None:
        return set()
    path = Path(store_root) / STALE_REVOKED_REL
    if not path.is_file():
        return set()
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return set()
    return set(payload) if isinstance(payload, dict) else set()


def stale_of(key: str, store_root: Path | str | None = None) -> StaleEntry | None:
    if store_root is not None and key in revoked_keys(store_root):
        return None
    return STALE.get(key)


def is_stale(key: str, store_root: Path | str | None = None) -> bool:
    if store_root is not None and key in revoked_keys(store_root):
        return False
    return key in STALE


def due(cadence: str, last_built: date | None, latest: date) -> bool:
    """按登记频率判断是否到期；无历史构建记录视为到期。"""
    if last_built is None:
        return True
    if cadence == 'daily':
        return last_built < latest
    if cadence == 'weekly':
        return last_built.isocalendar()[:2] != latest.isocalendar()[:2]
    if cadence == 'monthly':
        return (last_built.year, last_built.month) != (latest.year, latest.month)
    return False  # event：不进定时门控


__all__ = ['CADENCE', 'STALE', 'STALE_REVOKED_REL', 'SW_INDUSTRY_NOTE',
           'CadenceEntry', 'StaleEntry', 'cadence_of', 'revoked_keys', 'stale_of',
           'is_stale', 'due']
