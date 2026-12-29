#!/usr/bin/env python3
"""备份 tier 唯一清单：`原始件（不可再生）` 与 `可重建派生物` 的划分只在本模块声明。

背景（`work/records/备份降档方案量化_2026-12-29.md` D 方案）：`data/local_store` 下
每日镜像 18.6k 件、其中 9 成是可重建的行情分片；把派生物改为「7 天压实一次」能把
日均件数降到约 0.15 倍。降档的前提是**只有一份 tier 清单**：此前
``backup_critical_assets.CRITICAL_FILES``（不可重建资产备份）与
``backup_consistency_check.MIRROR_SUBDIRS``（全量磁盘镜像）各写一套，改一处必漏另一处，
于是「把派生物移出每日范围」和「manifest 逐件对拍」会互相打脸。

判定口径（唯一）::

    原始件   = 外部源落地或人工维护，本地即唯一副本，丢失只能靠外部重抓/人工重建
    派生物   = 可由原始件 + 仓库内代码重算（行情分片、因子面板、涨跌停、信号、回测产物）
    范围外   = 两个镜像根（``MIRROR_ROOTS``）之外的路径（git 范围由 git 对账负责）

划分按「可重建性」，不按体积或写入频率：``quotes/`` 虽然每日写入 1.8 万件，但可由
TDX 日结重算（约 137s），属派生物；``meta/financials/income.parquet`` 虽只有 1 件，
但无本地重建路径，属原始件。

红线：原始件**每日全镜像**，任何降档不得涉及；派生物只影响镜像频率与判定档位，
不改变「只增不删」与「压实后必须逐件一致」。

用法::

    python tools/backup_tiers.py            # 打印清单与当日实测计数
    python tools/backup_tiers.py --check    # 只读：核对两处消费方与本清单同源
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

RAW = 'raw'
DERIVED = 'derived'
OUT_OF_SCOPE = 'other'

#: 磁盘镜像根：备份仓里被 ``.gitignore`` 忽略、只按文件系统镜像的目录。
#: ``tools.mirror_backup``、``tools.backup_consistency_check`` 都从这里派生，不再各写一份。
MIRROR_ROOTS: tuple[str, ...] = ('data/local_store', 'reports', '_backup/snapshots')

#: 原始件（单文件）：外部源一次性落地或人工维护，本地即唯一副本。
#: 财务三表取最终表，刻意排除 ``meta/financials/batch_*.parquet``（采集中间分片，可重建）。
RAW_FILES: tuple[str, ...] = (
    # 权威因子与事件快照（读侧 overlay 的唯一依据）
    'data/local_store/factors/stock_adj_factor.parquet',
    'data/local_store/factors/stock_dividend.parquet',
    'data/local_store/factors/fund_adj_factor.parquet',
    'data/local_store/factors/fund_dividend.parquet',
    'data/local_store/factors/fund_share_change.parquet',
    'data/local_store/factors/meta.json',
    'data/local_store/factors/fund_meta.json',
    'data/local_store/factors/covered_codes.txt',
    'data/local_store/factors/fund_covered_codes.txt',
    # 分红历史备份（源端会变，历史版本不可重取）
    'data/local_store/factors/stock_dividend_backup_20261130.parquet',
    'data/local_store/factors/_backup/stock_dividend_20261211_pre_TD-B-23.parquet',
    # 元数据与码表
    'data/local_store/meta/names.json',
    # 名称历史（PIT 唯一权威表）+ 覆盖度声明
    'data/local_store/meta/name_history.parquet',
    'data/local_store/meta/name_history_coverage.json',
    'data/local_store/meta/daily_index.parquet',
    'data/local_store/meta/state.json',
    # 股票基础表：由本地行情重建，但重建需要完整行情与一次性脚本，本地留档
    'data/local_store/meta/stock_basic.parquet',
    # 基金/ETF 基础表：逐只取证值不可由 MySQL 反向重建
    'data/local_store/meta/fund_basic.parquet',
    'data/local_store/meta/fund_basic.manifest.json',
    # 指数基础表：base_point 全空、无重建脚本
    'data/local_store/meta/index_basic.parquet',
    'data/local_store/meta/factors/stock_shares.parquet',
    'data/local_store/meta/factors/stock_shares.meta.json',
    'data/local_store/meta/anomalies/quality_exemptions.csv',
    'data/local_store/meta/events/coverage.json',
    # 财务最终表（含公告日映射与 2018 前估值补丁）与日频估值
    'data/local_store/meta/financials/income.parquet',
    'data/local_store/meta/financials/balance.parquet',
    'data/local_store/meta/financials/cashflow.parquet',
    'data/local_store/meta/financials/valuation_daily.parquet',
    'data/local_store/meta/financials/ann_date_map.parquet',
    'data/local_store/meta/financials/valuation_pre2018_patch.parquet',
    'data/local_store/meta/financials/manifest.json',
    # 宏观/资金输入：仓库内无驻留采集脚本，只能由外部接口一次性抓取
    'data/local_store/meta/macro/cn_treasury_yield_10y.parquet',
    'data/local_store/meta/macro/cn_market_margin_daily.parquet',
    'data/local_store/meta/macro/manifest.json',
    # 推荐状态（人工/外部决策结果，重算只会得到当前状态）
    'reports/advice/state/long.json',
    'reports/advice/state/mid.json',
    'reports/advice/state/short.json',
    # 通达信码表缓存：`meta/names.json` 的唯一重建来源，`.tnf` 无法从网络重下
    'external/tdx_hq_cache/shs.tnf',
    'external/tdx_hq_cache/szs.tnf',
    'external/tdx_hq_cache/bjs.tnf',
    # 公告原始采集件：外部源一次性抓取，重抓字节不可复现
    'research/events/data/announcements_raw.parquet',
    'research/events/data/yjyg_raw.parquet',
)

#: 原始件（整目录，保留目录内相对结构）：外部落地 / 人工维护 / 逐只取证。
RAW_DIRS: tuple[str, ...] = (
    'data/local_store/meta/st_status',
    'data/local_store/meta/industry',
    'data/local_store/meta/clean',
    'data/local_store/meta/universe',
    'data/local_store/meta/anomalies',
    'data/local_store/meta/events',
    'data/local_store/meta/suspension',
    # 指数成分权威表（index_weight_monthly + 派生 membership_intervals）
    'data/local_store/meta/index_members',
    'data/local_store/meta/industry_pit',
    'data/local_store/meta/st',
    # 分红台账（no_dividend_ledger + 逐只取证 JSON）与日频增量状态台账
    'data/local_store/meta/dividend_status',
    # 融资融券明细 / 资金流 / 研究输入：外部接口落地，无本地重建路径
    'data/local_store/meta/margin_detail',
    'data/local_store/meta/moneyflow',
    'data/local_store/meta/research_inputs',
    # 交易日历：台账例外为人工维护
    'data/local_store/meta/trading_calendar',
    'data/local_store/factors/rebuild',
    # 历史数据审计资产：历史契约快照与对拍脚本，重跑只能得到当前状态
    'reports/data_audit_2026-11-07',
    'artifacts',
    # 公告原始采集分片：外部源不可重放，生成脚本已不在仓库
    'research/events/data/backfill',
    'research/events/data/backfill_supplement',
)

#: 派生物压实周期（天）：与镜像范围全量哈希周期（``FULL_INTERVAL_DAYS``）同值同源，
#: 一周一次「全量拷贝 + 全量哈希」，不平摊到每日。改这里等于同时改全量闸门。
COMPACTION_INTERVAL_DAYS = 7

#: 派生物（显式列出便于人读；未列出的镜像根路径一律按派生物处理）。
#: 这些是每日写入主体，降档后只在压实日同步，且允许由原始件重算。
DERIVED_DIRS: tuple[str, ...] = (
    'data/local_store/quotes',
    'data/local_store/meta/limit',
    'data/local_store/signals',
    'data/local_store/backtest_runs',
)


def _norm(rel: str) -> str:
    return str(rel).replace('\\', '/').strip('/')


def _under(rel: str, base: str) -> bool:
    return rel == base or rel.startswith(f'{base}/')


def tier_of(rel: str) -> str:
    """相对路径的 tier：``raw`` / ``derived`` / ``other``（镜像根之外，由 git 对账负责）。"""
    path = _norm(rel)
    if path in RAW_FILES:
        return RAW
    for base in RAW_DIRS:
        if _under(path, base):
            return RAW
    for base in MIRROR_ROOTS:
        if _under(path, base):
            return DERIVED
    return OUT_OF_SCOPE


def is_raw(rel: str) -> bool:
    return tier_of(rel) == RAW


def mirror_roots() -> tuple[str, ...]:
    """镜像扫描根（两处消费方的唯一来源）。"""
    return MIRROR_ROOTS


def summarize(root: Path = ROOT, roots: tuple[str, ...] = MIRROR_ROOTS) -> dict[str, int]:
    """按 tier 统计镜像根下现有文件的件数与字节（只读，供测算与自检）。"""
    stats = {RAW: [0, 0], DERIVED: [0, 0], OUT_OF_SCOPE: [0, 0]}
    for base in roots:
        base_dir = root / base
        if not base_dir.is_dir():
            continue
        for current, dirs, files in os.walk(base_dir):
            dirs[:] = [name for name in dirs if name != '__pycache__']
            for name in files:
                if name.lower().endswith(('.pyc', '.pyo')):
                    continue
                path = Path(current) / name
                rel = path.relative_to(root).as_posix()
                bucket = stats[tier_of(rel)]
                bucket[0] += 1
                try:
                    bucket[1] += path.stat().st_size
                except OSError:
                    pass
    return {key: tuple(value) for key, value in stats.items()}


def _check() -> int:
    """只读自检：两处消费方与本节清单同源、且不重叠。"""
    from tools import backup_consistency_check as bcc
    from tools import backup_critical_assets as bca
    from tools import mirror_backup

    problems: list[str] = []
    if tuple(bca.CRITICAL_FILES) != RAW_FILES:
        problems.append('backup_critical_assets.CRITICAL_FILES 未从本清单派生')
    if tuple(bca.CRITICAL_DIRS) != RAW_DIRS:
        problems.append('backup_critical_assets.CRITICAL_DIRS 未从本清单派生')
    if tuple(bcc.MIRROR_SUBDIRS) != MIRROR_ROOTS:
        problems.append('backup_consistency_check.MIRROR_SUBDIRS 未从本清单派生')
    data_roots = tuple(mirror_backup.DEFAULT_SUBDIRS[-len(MIRROR_ROOTS):])
    if data_roots != MIRROR_ROOTS:
        problems.append('mirror_backup.DEFAULT_SUBDIRS 未从本清单派生')
    derived_declared = set(DERIVED_DIRS)
    for base in RAW_DIRS:
        if base in derived_declared:
            problems.append(f'{base} 同时声明为原始件与派生物')
    for item in RAW_FILES:
        if tier_of(item) != RAW:
            problems.append(f'{item} 不在原始件清单')
    for item in problems:
        print(f'FAIL {item}')
    counts = summarize()
    print(f'镜像根 {len(MIRROR_ROOTS)} 个：原始件 {counts[RAW][0]} 件 / {counts[RAW][1]} B，'
          f'派生物 {counts[DERIVED][0]} 件 / {counts[DERIVED][1]} B，'
          f'范围外 {counts[OUT_OF_SCOPE][0]} 件')
    return 1 if problems else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='备份 tier 唯一清单（原始件 / 派生物）')
    parser.add_argument('--check', action='store_true', help='只读自检：两处消费方与本清单同源')
    args = parser.parse_args(argv)
    if args.check:
        return _check()
    print(f'MIRROR_ROOTS={MIRROR_ROOTS}')
    print(f'原始件 {len(RAW_FILES)} 个文件 + {len(RAW_DIRS)} 个目录')
    counts = summarize()
    print(f'原始件 {counts[RAW][0]} 件 / {counts[RAW][1]} B；'
          f'派生物 {counts[DERIVED][0]} 件 / {counts[DERIVED][1]} B')
    return 0


if __name__ == '__main__':
    sys.exit(main())
