#!/usr/bin/env python3

"""日更 / 补数单入口：一条命令跑完当日全部数据维护，一行汇总收尾。

步骤顺序（与 ``STEP_PLAN`` 一致，dry-run 会原样打印）::

     0. 盘后日线下载     tools/tdx_eod_download.py --expect-date <目标日>（下载 + 落盘校验）
                       默认跳过（该步骤驱动本机 TdxW 客户端，无人值守成功率低）；
                       `--tdx-download` 显式开启，开启后失败自动重试 1 次（共 2 次），
                       仍失败则进入降级路径：留告警记录后继续后续步骤，通达信依赖步
                       由落盘守卫判失败且不写数据（--only / --codes 定向运行时不跑）
                       默认跳过时自动做开跑前就绪预检：股票/指数/基金末根滞后时，对应写盘
                       步骤记 skipped（category=precheck_not_ready），不因跳过下载判整链失败
     1. 证券码表        tools/build_names_json.py → tools/build_name_history.py → tools/build_stock_basic.py
     2. 行业快照        python -m src.data.industry refresh
     3. 行情采集入库    src.data.tencent.daily_fill.fill_daily_gap(workers=N) + LocalQuoteStore.flush_meta()
     4. 本地行情构建    python -m src.data.local_store build（增量 + 换手派生 + 异常清单）
                       收尾断言：meta/daily_index 末日 == 交易日历最近已完成交易日，不等即判失败
                       （未带 --tdx-download 时采集已跳过，该失败降级为告警并给出补采命令）
                       本步带 --skip-factor-verify：因子副本一致性断言依赖第 7 步结果，见下
     5. 基金行情刷新    python -m src.data.local_store build --data-type fund（增量，末日已最新则跳过）
     6. 期货行情增量    tools/fetch_futures_daily.py（按交易日增量追加，已覆盖日跳过；
                       每日 1 次请求，不再整只跳过已存在合约）→
                       tools/build_futures_continuous.py --apply（重建连续/换月/合约三表）
                       实测（2026-11-22）无新交易日 ≈20 秒（采集 9 + 重建 11），每新增
                       交易日 +≈1.5 秒；某日失败即退出且不写该日进度，下次重跑从该日续；
                       非致命，失败只告警
     7. 复权因子刷新    factor_rebuild / fund_factors 仅重算「行情末日 > 因子末日」的标的（已最新则跳过）
                       刷新后复验行情内嵌因子副本与快照逐行一致（个股/指数/基金）
      7.1 质量闸门      L0 体检 A1–A14 + 行情 15 条契约规则（只读 data/；按规则既有
                       severity 分级：error 级违规默认拦截，该步失败、退出码非 0，
                       明细落 reports/quality_gate_<交易日>/；warning 级违规只告警。
                       放行用 --allow-quality-gate-violations，放行须留证；
                       --skip-quality-gate 可整步关闭）
     8. 月度分红全量    tools/refresh_dividend_monthly.py（季度/半年度除权除息 + 月度分红全量 +
                       因子重建，5 阶段串行；非致命，失败只告警）
     9. 分红日频增量    tools/refresh_dividend_daily.py（基金年度批量 + 个股近两报告期，
                       只追加/补缺并重建受影响标的因子；非致命，失败只告警）
      9.1 公告事件库     tools/update_events.py --date <目标日> --allow-empty（逐自然日抓取 +
                       稳定化收敛 → 追加入库；稀疏关键词结构正常的 0 条按「当日无公告」
                       接受，结构异常仍判失败；非致命，失败只告警）
    10. 申万行业指数    tools/build_sw_industry_index.py --re-pull（801xxx 段 31 只，幂等只追加；
                       源端 OHLC 落后时不追 T 日、不伪造，尾缺口记侧车 tail_gap 并登记
                       meta/registry/tail_gap_pending.json：次日日更自动重试一次，补齐
                       自动销号并记录；源端持续滞后时只保留登记、不判失败、不加压重试；
                       源端中段缺行登记 tail_gap.source_mid_gap；非致命，失败只告警）
    11. ST 快照与区间表  src.data.risk_flags refresh + src.data.st_history build
    12. 名录每日检查    src.main --update-fund / --update-index（有变更才落盘）
    13. 估值增量        tools/collect_financials.py --only valuation --since auto
                       --until <目标日>（终点显式取 plan.latest，不交给 auto 推算；
                       次日补跑时避免名录新鲜度守卫误拒）
     13.1 两融明细      tools/fetch_margin_detail.py --end <目标日>（T+1 发布：只补
                       已开的往日交易日，源端 0 行记 [SKIP] 跳过而不失败，下一轮重试；
                       非致命，失败只告警）
    14. 指数月末估值    tools/collect_index_valuation.py --apply（红利择时信号，月末执行）
    15. 因子面板增量    tools/factor_panel.py --apply --mode incremental --date <目标日>
                       （只算当日截面，按 signal_date 分区 upsert；非致命，失败只告警）
    16. B 候选名单      tools/b_topn_picks.py --date <目标日>（仅目标日为月末调仓日
                       时产出：申万一级行业内前 2 → 合并前 50 等权；只写 reports/）
    17. 市场宽度增量    src.data.services.breadth_service.refresh
    18. ST 逐日面板     tools/build_st_daily.py --since <窗口月首> --incremental
                       只重写最近 N（默认 5）个交易日所在月分区；月末当天即整月重建，
                       窗口跨月时上月一并重写；历史 ST 输入指纹变了或月分区有空洞
                       则转全量（见 ``_derived_window``）
    19. 涨跌停逐日      tools/build_limit_board.py --since <同上> --incremental
                       依赖第 18 步的当日 ST 结果：第 18 步失败或面板末日 < 行情末日
                       时本步直接阻断（不使用旧 ST 面板静默生成）
    20. 候选池周更      tools/build_multi_asset_etf_pool.py --apply（未到期不跑）
    21. 回写与校验      manifest 回写 → 逐件 rows/bytes/sha256 对账 → 预期差集为 0
    22. 洁净集快照      python -m src.data.quality.clean_set build
    23. 保鲜体检        src.data.quality.freshness --summary
    23.1 数据资产快照    tools/data_asset_snapshot.py（docs 机读快照；
                       每个交易日生成一次，已生成则跳过；非致命，失败只告警）
    24. 版本记录        python -m src.data.data_version（失败只告警，不改数据）
    25. 数据集体检      tools/dataset_health_check.py（只读闸门：异常数非 0 时日更
                       整体判失败并逐条打印 ERROR/WARNING，不回滚已入库步骤；
                       一页摘要写入 ``_staging/<批次>/dataset_health_summary.md``。
                       会重写 artifacts/dataset_health/**，必须先于备份）
    26. 备份            tools/backup_critical_assets.py（必须在所有写 data/ 与
                       artifacts/ 的步骤之后）
    26.1 数据镜像同步    tools/backup_consistency_check.py --json --sync（镜像目录
                       data/local_store、reports、_backup/snapshots 落后当场 copy2
                       补齐并复算；补齐后仍有 git 跟踪文件缺失/落后/只在备份侧才告警。
                       只写备份仓、不写 data/，故可排在备份之后、门禁之前；非致命）
    27. 门禁            tools/daily_data_gate.py（必须在备份之后）
    27.1 门禁产物补备    tools/backup_critical_assets.backup_gate_artifacts
                       （gate 在备份之后才写 artifacts/data_gate/gate_<日>.json，
                       故按同一资产口径补备一次并更新 manifest；失败只告警）
    27.2 L8 对账状态    tools/live_order_reconcile.py --status --date <目标日>
                       （非致命：0 一致/空订单、1 其它不符含未结算、2 持仓不符、
                       3 缺数据；非 0 只记 warning，汇总带状态与退出码）
    28. 账本缺口门禁    tools/ledger_daily_check.py --gate --json --days 1
                       （账本告警步骤：当日 git commit 数 − 台账 done 行数 ≠ 0 即
                       在本步报错，日志写清缺几笔、是哪些提交；非致命，只告警、
                       不改日更退出码——账本明细 logs/task_ledger.csv 不入库，
                       缺记不应阻断数据入库）
    29. 跨文档待办扫描  tools/todo_scan.py --json（与 docs/待办台账.md 比对，
                       只报新增/状态变化/已消失；非致命，命中疑似 A 只告警）

口径与边界::

    - 步骤顺序不是随意的：第 4 步 build 的收尾门禁「行情内嵌因子副本 == 因子
      快照」需要基金行情与基金因子都已刷新到目标日，而这两件事分别在第 5、6
      步。放在第 4 步等于让断言依赖后面步骤的结果——基金滞后时第 4 步必然失败，
      修复窗口（第 6 步）却排在其后，形成死锁（2026-11-17 两次补跑均卡在此处）。
      因此第 4 步只做「本地构建 + 末日断言」，因子副本一致性断言统一挪到第 6 步
      末尾：刷新完成后再校验，覆盖本次运行刷新的全部标的，也仍能拦住真正的滞后。
    - 每步独立记录成败，某步失败只记录并继续后续步骤；最后一行汇总给出
      「N 步 ok / 失败 M（致命 K）」与总耗时，失败步逐条列出明细。
    - 致命步（行情采集、本地构建、基金行情刷新、复权因子刷新、回写校验、
      备份、门禁、数据集体检）任一真故障，退出码为 1；其余步骤失败只记录，
      不影响退出码。例外：``build`` / ``fund_quote`` 失败若只是「末日落后目标」
      或「通达信日结未落地」（源端当日数据滞后），归 ``source_lag`` 记 amber 告警、
      不改退出码，并在汇总里提示「本次基于 T-1 行情计算 + 建议重跑」；
      子进程 rc≠0、异常、写盘失败、表缺失仍按真故障判 1。
      另一条同类因果：本轮未带 ``--tdx-download``（采集步按「未允许联网」跳过）
      时，``build`` 的末日断言失败降级为 warning，明细写明跳过原因与
      ``--tdx-download`` 处置命令；采集正常执行而末日仍不符时照旧判致命。
      备份/门禁的先后顺序是硬约束，新增步骤只能插在它们之前；
      唯一的例外是只读的数据集体检与账本缺口门禁，它们排在门禁之后做最后闸门：
      数据集体检只改退出码、不回滚也不阻断前面已完成的入库步骤；账本门禁为
      账本告警步骤，缺口只记 warning 与步骤失败，不改退出码。另有一处按同一理由
      放行的例外：``mirror_sync`` 夹在备份与门禁之间，但它只写备份仓（copy2 镜像），
      不写 ``data/``、不改 manifest，故不破坏「备份在全部数据写入之后」这条约束。
    - ST 逐日/涨跌停逐日固定排在「市场宽度」之后（第 16、17 步）：两者都只吃
      行情 + 名称/ST 区间，涨跌停还要读当天的 ST 面板，故必须先后相邻；第 16 步
      失败或面板末日 < 行情末日时，第 17 步直接判失败，不落旧 ST 结果。
      增量窗口 = 最近 5 个交易日所在月分区（月末当天即整月重写，跨月含上月），
      历史 ST 输入（名称段/官方区间/可信覆盖的起始月）逐月指纹变化、月分区出现
      中间空洞或 ``--full-derived`` 时转全量；``--skip-st-daily`` 连带跳过第 17 步。
      实测（2026-11-22，单月分区窗口）：ST 逐日 2.5s、涨跌停逐日 4.2s，日更总
      时长净增约 7s；涨跌停增量跳过需读全历史行情的 breadth 对拍（沿用上一份
      comparison.json / reconcile_daily.parquet）。保鲜体检已把两张表按「每交易日」
      登记（st_daily / limit_board_daily，lag≥1 告警、≥3 严重），增量只重写最新
      月分区，门禁据此判定「最近交易日是否更新」。
    - 采集并发 ``workers`` 可配（``--fill-workers`` 或 ``QUANT_DAILY_FILL_WORKERS``，
      默认 4，1=串行）；并发只消除 RTT 串行浪费，限流仍沿用 TencentClient 默认
      全局 ``min_interval=0.05`` / ``max_retries=3``，本入口不修改限速口径。
    - 补数先按代码清单把缺口落到 ``_staging/<批次>/``（``gaps.parquet`` +
      ``input_set.json``，后者带输入集合哈希），再一次 apply；同一批次名
      不允许换一份输入集合复用，防止「补一批 → 复跑 → 再补」。自动批次名
      在同名目录已存在时追加 ``_2``/``_3`` 后缀（重名预检），保证同日重跑
      不会被上一轮已 apply 的批次挡住。
    - 校验不抽样、不跑全库 ``manifest_tool --check``：只核本次改动件。
    - ``quotes/manifest.json`` 是人工维护的全市场总账（仓库内无产者，含
      futures 口径），本入口只做只读对账（universe 分市场求和 == universe
      合计），不代写数值；该件与磁盘的偏差按 WARN 打印实测差额。
    - 候选池是筛选结果（视图层），不承担数据完整性；被排除标的的行情/分红
      由保鲜体检的全集判据负责。
    - 申万 801xxx 是「源端只更新到此为止」的已知滞后家族：本步只追加、不追
      T 日；侧车 ``tail_gap`` 每次刷新（无新增也刷新），保鲜体检凭它判「已知
      源端滞后」而不计断裂，源端补齐后自动恢复为正常判据。
    - 因子面板增量排在估值增量之后：面板以 ``valuation_daily`` 为驱动表，估值
      当日未落盘时算不出当日截面；放前面会让面板长期落后一个交易日。该步只算
      目标日截面并按 ``signal_date`` 分区 upsert，失败只告警、不阻断后续步骤。
    - 默认不打印各步过程日志，失败时才回显该步末尾输出；``--verbose`` 打开
      INFO/DEBUG 与子进程原样输出。

用法::

    # dry-run（默认，不联网、不落盘；打印完整步骤清单与顺序）
    python tools/daily_update.py
    # 日更 apply（一条命令跑完全部步骤，目标交易日自动探测）
    python tools/daily_update.py --apply --allow-remote
    # 脱离父终端拉起 apply（拉起方退出/被硬杀不影响子进程；输出仍落 logs/ 控制台日志）
    python tools/daily_update.py --detach --apply --allow-remote
    # 日更 apply 后顺带出 v3 目标持仓清单（只出清单与台账，不下单）
    python tools/daily_update.py --apply --allow-remote --target-holdings --capital 1000000000
    # 补数（按代码清单；缺口先落 _staging/<批次>/ 再一次 apply）
    python tools/daily_update.py --codes 600000.SH,000001.SZ --end 2026-11-13 \
        --batch gap_20261113 --apply --allow-remote
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import io
import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, redirect_stdout
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from datetime import time as dtime
from functools import cache
from pathlib import Path
from typing import Any, Callable, Iterable, Sequence

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import polars as pl  # noqa: E402
from loguru import logger  # noqa: E402

from src.data.atomic_write import (  # noqa: E402
    interprocess_lock,
    suspend_changelog_recording,
    write_text_atomic,
)
from src.data.dataset_contracts import MONTH_END_PUBLISH_GRACE_DAYS  # noqa: E402
from src.data.hash_cache import (  # noqa: E402
    FactsCache,
    full_recompute_requested,
)
from src.data.local_store.paths import default_store_root  # noqa: E402
from src.data.local_store.store import (  # noqa: E402
    LocalFactorStore,
    LocalQuoteStore,
    verify_quote_factor_consistency,
)
from src.data.manifest_refresh import (  # noqa: E402
    file_facts,
    refresh_manifest_files,
    register_manifest_files,
)
from src.utils.dates import as_date  # noqa: E402
from src.utils.entry_lock import (  # noqa: E402
    assess_lock,
    holder_mismatch,
    pid_alive,
    read_lock_payload,
)
from src.utils.env_settings import (  # noqa: E402
    daily_fill_workers,
    daily_lock_max_hours,
    manifest_hash_cache_override,
    manifest_parallel_workers,
)

DATA_SUFFIXES = ('.parquet', '.csv', '.tsv', '.txt')
STAT_KEYS = ('rows', 'bytes', 'sha256')
STORE_PREFIX = 'data/local_store'
#: manifest 哈希事实缓存（``work/`` 已被 gitignore；可用 ``QUANT_MANIFEST_HASH_CACHE`` 覆盖）。
MANIFEST_FACTS_CACHE = Path('work') / 'cache' / 'manifest_facts.json'
#: 日更结构化产物唯一落点（``work/`` 已被 gitignore）：对账摘要
#: ``manifest_reconcile_summary_*.json`` 与状态卡 ``daily_step_card_*.json`` 共用本目录。
#: 摘要供后继会话直接读，不必回读 1.3MB 全量 console 日志；状态卡是一轮 run 的全部
#: 步骤状态 / 耗时 / 失败与告警 / daily_index 末日。绝对路径：相对路径会被 CWD 改写
#: 落点，曾经因 pytest 在仓库根跑而把摘要写进正式目录（见 :func:`_write_manifest_summary`）。
WORK_LOG_DIR = ROOT / 'work' / 'logs'
#: 日更质量闸门违规清单落点：``reports/`` 已被 ``.gitignore`` 忽略（不入库），
#: 只留当日一个目录 ``quality_gate_<交易日>/``（违规 CSV + 一页摘要）。
QUALITY_GATE_REPORTS = ROOT / 'reports'
#: 日线收盘判定口径（与 ``src.data.tencent.daily_fill`` 一致）：15:05 前当日 K
#: 线未完成，最近「已完成」交易日取前一交易日。
CLOSE_CUTOFF = dtime(15, 5)
#: 末根距目标交易日超过该天数视为长期停更/退市，不进待补清单（与 fill_daily_gap 默认同口径）。
DEFAULT_MAX_GAP_DAYS = 90
#: build 前的「通达信日结已落地」守卫：盘后数据实测 16:23:48 才落地（曾晚于日更启动），
#: 链路本身无停等，故 build 前按每 45 秒重试、最多等 40 分钟；超时判该步失败。
#: 轮询间隔取 45s（30~60s 区间）：比原先 300s 更快感知落地，又不构成对外部源的忙等。
TDX_LANDING_POLL_SECONDS = 45
TDX_LANDING_MAX_WAIT_SECONDS = 2400
#: 探测落地的优先样本（覆盖沪指/深成指/主板个股），命中即返回，避免每次全目录扫。
TDX_LANDING_PROBES = (('sh', '000001'), ('sz', '399001'), ('sh', '600000'), ('sz', '000001'))
#: 就绪预检的代表样本（按资产类别）：基金与个股/指数共用 lday 目录，但落地守卫
#: 历史上只探股票/指数，基金滞后会被股票/指数的末日掩盖；预检按类别各探代表
#: 文件，未命中再按类全扫。
TDX_PREFLIGHT_PROBES = {
    'stock': (('sh', '600000'), ('sz', '000001')),
    'index': (('sh', '000001'), ('sz', '399001')),
    'fund': (('sh', '510300'), ('sz', '159915'), ('sh', '510050')),
}
#: 资产类别中文名（预检告警与 dry-run 展示用）。
TDX_KIND_LABELS = {'stock': '股票', 'index': '指数', 'fund': '基金'}
#: 盘后日线下载与校验写出的状态文件目录（tools/tdx_eod_download.py）。
TDX_DOWNLOAD_STATUS_DIR = Path(__file__).resolve().parents[1] / 'work' / 'logs'
#: 日更第 0 步调用的通达信盘后下载工具（下载 + 落盘校验）。
TDX_EOD_TOOL = Path(__file__).resolve().parents[1] / 'tools' / 'tdx_eod_download.py'
#: 第 0 步子进程上限：工具自身等待 900s，留足启动/弹窗/转档余量。
TDX_EOD_TIMEOUT_SECONDS = 1800
#: 盘后下载失败后的重试策略：总尝试次数与两次之间的等待秒数。
TDX_DOWNLOAD_ATTEMPTS = 2
TDX_DOWNLOAD_RETRY_SLEEP_SECONDS = 5.0
#: 采集写盘后由两条既有链路产出的非行情件（构建收尾 / 派生 / 台账）。
SIDE_OUTPUTS = (
    'meta/daily_index.parquet',
    'meta/daily_index.manifest.json',
    'meta/state.json',
    'meta/anomalies/manifest.json',
    'factors/stock_turnover.parquet',
    'factors/manifest.json',
    'factors/meta.json',
    'factors/covered_codes.txt',
    # 目录级登记：本次写盘的 meta 件按磁盘实测回填（见 _refresh）
    'meta/manifest.json',
    # 行情总账：build 回写后 futures 仍会追加行，manifest 步再回写一次；
    # 该文件是合法写入方产出，不登记会被报成「预期外改动」（2026-11-27 实测）。
    'quotes/manifest.json',
    # 受控写入的自动登记 ledger：每次 write_dataset 都会追加，属恒变动件
    'meta/registry/auto_register.json',
    # 同目录第二个 ledger：受控写入以 --allow-standalone 放行时另记一份 JSONL。
    # 日更本身不写它，但同批次若跑过补采/单表工具就会追加；不登记会漏成预期外改动。
    'meta/registry/standalone_writes.jsonl',
    # ops 日链（tools/ops_daily_chain.py）的巡检产物，与日更共用同一窗口：
    # 外部规则指纹、源端漂移基线与告警。属运维状态文件，不是研究数据集，
    # 不计入 manifest 逐件对账（2026-11-30 实测 3 件被误判「预期外改动」致致命失败）。
    'meta/registry/external_rule_watch.json',
    'meta/registry/source_drift_baseline.json',
    'meta/registry/source_drift_alerts.jsonl',
    # 外部源探活状态文件（tools/external_source_probe.py，由 ops 日链在同窗调用）：
    # 与上面三件同属运维状态，不是研究数据集；不登记会被 manifest 步按 mtime 判
    # 「预期外改动」致致命失败（2026-12-21 实测：差异 1 件 → exit=1）。
    'meta/external_source_probe.json',
    # 尾缺口登记表：申万行业指数等源端发布晚于日更时登记 / 次日重试 / 补齐销号。
    # 属运维状态文件，不是研究数据集，不计入 manifest 逐件对账。
    'meta/registry/tail_gap_pending.json',
    # 版本台账两件：pool 步（build_multi_asset_etf_pool → stamp_derived →
    # ensure_current）会在 manifest 步之前改写它们，而 version 步（第 24 步）
    # 之后还会再写一次；两件都不进任何 manifest 的逐件登记（JSON 台账，非数据表），
    # 但必须算作本轮预期写件，否则 manifest 步按 mtime 判「预期外改动」致命失败
    # （2026-12-15 实测差异 2 件 → exit=1）。比对口径与派生写入时序一致：
    # 派生方在链路中随时可写这两件，故在本轮开工标记之后一律视为预期写件。
    'meta/data_version.json',
    'meta/derived_versions.json',
)
#: 构建收尾会整目录重写的台账（内容随行情变动，逐件白名单不现实）。
SIDE_PREFIXES = ('meta/anomalies/', 'factors/rebuild/',
                 'meta/financials/parts/valuation/', 'meta/industry/',
                 # 派生表（市场宽度 / 状态向量）按目录整体重写：表 + 目录 manifest
                 'meta/breadth/', 'meta/state/',
                 # ST 逐日面板与涨跌停逐日由整目录产出（月分区 + manifest +
                 # comparison + reconcile + 增量状态），逐个枚举不如按目录放行。
                 'meta/st/daily/', 'meta/limit/',
                 # 两融明细按月分区整体重写（月分片 + completeness + manifest）
                 'meta/margin_detail/',
                 # 停复牌日表全量重算（表 + coverage + 目录 manifest）
                 'meta/suspension/')
#: ST 区间表日更（risk_flags refresh + st_name_history build + st_history build）会写的件。
#: supplement 由 ``st_name_history build`` 重建，覆盖窗口随行情末日推进；不重建会
#: 让沪市/北交所 2,324 只的 ``coverage_end`` 停在最后一次手工构建日。
AUX_ST_OUTPUTS = (
    'meta/st/st_intervals.parquet',
    'meta/st/st_coverage.parquet',
    'meta/st/coverage.json',
    'meta/st/manifest.json',
    'meta/st/supplement/supplement_intervals.parquet',
    'meta/st/supplement/supplement_coverage.parquet',
    'meta/st/supplement/unresolved.csv',
    'meta/st/supplement/manifest.json',
    'meta/st_status/st_status_history.parquet',
    'meta/st_status/manifest.json',
)
#: 估值日更会写的件（最终表 + 断点；分片按 ``meta/financials/parts/valuation/`` 前缀计入）。
#: ``write_dataset`` 补丁数据文件时必定同写父目录 manifest，登记表文件就必须一并登记它，
#: 否则 11-25 那轮把 ``meta/financials/manifest.json`` 报成预期外改动。
AUX_VALUATION_OUTPUTS = (
    'meta/financials/valuation_daily.parquet',
    'meta/financials/manifest.json',
    'meta/financials/parts/progress.json',
)
#: 因子面板增量会写的件（当日截面按 signal_date 分区 upsert）。
AUX_FACTOR_PANEL_OUTPUTS = (
    'factors/factor_panel.parquet',
    'factors/factor_panel.manifest.json',
)
#: 复权因子刷新会写的件（个股 + 基金快照、sidecar 与目录级 manifest；
#: 分块按 ``factors/rebuild/`` 前缀计入）。行情副本由同一步一并重写。
AUX_FACTOR_OUTPUTS = (
    'factors/stock_adj_factor.parquet',
    'factors/fund_adj_factor.parquet',
    'factors/fund_covered_codes.txt',
    'factors/fund_meta.json',
    'factors/rebuild/manifest.json',
)
#: 分红日频增量会写的件（两张事件表 + 状态台账；受影响标的的复权因子与
#: 行情副本由同一步重建，按 ``AUX_FACTOR_OUTPUTS`` 与行情路径另行登记）。
AUX_DIVIDEND_OUTPUTS = (
    'factors/stock_dividend.parquet',
    'factors/fund_dividend.parquet',
    'meta/dividend_status/daily_refresh_state.json',
)
#: 公告事件库日更会写的件（正式表 + 覆盖声明；分片落 research/events 不在列存根下）。
AUX_EVENTS_OUTPUTS = (
    'meta/events/events.parquet',
    'meta/events/coverage.json',
    # 同上：事件表走 write_dataset，父目录 manifest 由同一次写入改写
    'meta/events/manifest.json',
)
#: 证券码表日更会写的件（通达信当日码表 → 名称历史 → 名录）。
AUX_CODE_TABLE_OUTPUTS = (
    'meta/names.json',
    'meta/name_history.parquet',
    'meta/name_history.manifest.json',
    'meta/name_history_coverage.json',
    'meta/stock_basic.parquet',
    'meta/stock_basic.manifest.json',
)
#: 名录周更会写的件（首件用于判断距上次刷新是否超过阈值）。
AUX_BASIC_OUTPUTS = {
    'fund': ('meta/fund_basic.parquet', 'meta/fund_basic.manifest.json'),
    'index': ('meta/index_basic.parquet', 'meta/index_basic.manifest.json'),
}
#: 名录默认检查周期（自然日）：每天检查一次，有变更才落盘；体检按最后检查日期判
DEFAULT_BASIC_REFRESH_DAYS = 1
#: 候选池周更会写的件（首件用于判断距上次重建是否超过阈值）。
AUX_POOL_OUTPUTS = (
    'meta/multi_asset/etf_pool.parquet',
    'meta/multi_asset/etf_pool.csv',
    'meta/multi_asset/etf_gap_detail.csv',
    'meta/multi_asset/etf_event_gaps.csv',
    'meta/multi_asset/etf_pool_excluded.json',
    'meta/multi_asset/manifest.json',
)
#: 候选池默认重建周期（自然日）
DEFAULT_POOL_REFRESH_DAYS = 7
#: ETF 份额日更会写的件：正式表 + 数据集侧车。侧车由写入方按磁盘实测回填
#: （rows / bytes / sha256 / date_range），manifest 步按侧车逐件对账。
AUX_ETF_SHARE_OUTPUTS = (
    'meta/multi_asset/etf_share_daily.parquet',
    'meta/multi_asset/etf_share_daily.manifest.json',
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
#: 月度分红全量的到期天数与硬超时（2026-11-24）：基金逐只取证 1,696 只 × 3~5 秒，
#: 实测 89~91 分钟（11-20 / 11-23），原 1800s 超时每天必然截断。改为距上次完成
#: ≥ 该天数才跑，超时放宽到 3 小时；未完成的断点（state.json status≠done）不受到期限制，下轮续跑。
DEFAULT_DIVIDEND_MONTHLY_DAYS = 28
DIVIDEND_MONTHLY_TIMEOUT_S = 3 * 3600
#: ST 逐日 / 涨跌停逐日增量窗口：最近 N 个交易日所在月分区（跨月自然含上月）
DERIVED_LOOKBACK_SESSIONS = 5
#: 期货日更会写的件（三张元数据表 + 侧车；单合约日线按 ``quotes/futures/`` 前缀另行登记）。
AUX_FUTURES_OUTPUTS = (
    'meta/multi_asset/futures_contracts.parquet',
    'meta/multi_asset/futures_continuous.parquet',
    'meta/multi_asset/futures_roll_events.parquet',
    'meta/multi_asset/futures_manifest.json',
)
#: 宏观两融日更（margin_daily publish）会写的件：正式表 + CSV 派生物 + 目录 manifest。
AUX_MACRO_OUTPUTS = (
    'meta/macro/cn_market_margin_daily.parquet',
    'meta/macro/cn_market_margin_daily.csv',
    'meta/macro/manifest.json',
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
#: 行业 PIT 月频重建会写的件（区间表 + 目录 manifest + 离线验证报告）。
#: ``validation.json`` 只在 validate 成功时写出；本组只作预期白名单，缺失不强制。
#: 覆盖声明 ``industry_pit_sw_coverage.json`` 由生成方 ``src/data/industry_pit.py``
#: 的 ``build`` 与 manifest 同源派生（``_write_json(coverage_path, _coverage_payload)``），
#: 重建一次就必写一次；不登记会被 manifest 步按 mtime 判「预期外改动」致致命失败
#: （2026-12-22 实测）。放行口径仍是「按生成方登记」，不是忽略差异。
AUX_INDUSTRY_PIT_OUTPUTS = (
    'meta/industry_pit/industry_pit_sw.parquet',
    'meta/industry_pit/manifest.json',
    'meta/industry_pit/industry_pit_sw_coverage.json',
    'meta/industry_pit/validation.json',
)
#: 周/月频独立步骤 → 本步实际会写的件（相对 store 根，``*`` 通配按磁盘展开）。
#: 周期步不走 ``_build_plan`` 的固定白名单，写出的件不登记就会被 manifest 步判
#: 「预期外改动」致整链致命失败（2026-12-08 实测）。登记用白名单语义：只在对应
#: 步骤执行后把**实际存在**的文件加入 ``plan.expected``，缺失不强制、不报缺口。
#: 通配只用于本步产出的文件名族（如 L0–L5 分层），不会吞掉同目录其他步骤的产物。
STEP_PERIODIC_OUTPUTS: dict[str, tuple[str, ...]] = {
    # tools/build_universe_layers.py --apply：六张分层表 + 同目录 manifest / 年度计数
    'universe_layers': (
        'meta/universe/layers/l[0-5]_*.parquet',
        'meta/universe/layers/manifest.json',
        'meta/universe/layers/counts_by_year.csv',
    ),
    # tools/build_new_share.py --apply：正式表 + 数据集 sidecar + meta 目录 manifest
    'new_share_weekly': (
        'meta/new_share.parquet',
        'meta/new_share.manifest.json',
        'meta/manifest.json',
    ),
    # tools/build_universe_exclusions.py：剔除清单 + 价格跳变明细 + 汇总 json + manifest
    'exclusions_weekly': (
        'meta/universe/universe_exclusions.parquet',
        'meta/universe/universe_price_jumps.parquet',
        'meta/universe/universe_exclusions.json',
        'meta/universe/manifest.json',
    ),
    # tools/build_fund_corporate_actions.py --promote：正式表 + 数据集 sidecar
    'fund_corporate_actions_monthly': (
        'meta/fund_corporate_actions_2019plus.parquet',
        'meta/fund_corporate_actions_2019plus.manifest.json',
    ),
    # tools/fetch_etf_fee.py --stage apply：五件（parquet/csv/缺口/summary/manifest）
    'etf_fee_monthly': (
        'meta/multi_asset/etf_fee.parquet',
        'meta/multi_asset/etf_fee.csv',
        'meta/multi_asset/etf_fee_gaps.csv',
        'meta/multi_asset/etf_fee_summary.json',
        'meta/multi_asset/etf_fee.manifest.json',
    ),
    # ``stock_shares_weekly`` 日更只跑 ``fill_free_float_shares.py --fetch``：分页缓存
    # 落仓库根 ``_staging/fill_free_float_shares_<日期>/``，不写 parquet；落库是手动
    # ``--apply``，不在日更链路内。但本步成功后写一份采集心跳 sidecar，供新鲜度
    # event_refresh 判活（内容末日稀疏、不能与行情末日比），必须登记避免误判预期外改动。
    'stock_shares_weekly': (
        'meta/factors/stock_shares.manifest.json',
    ),
    # pull_index_weight fetch/build/validate + extended_builders membership --commit：
    # 权重表 + 目录 manifest + 成分进出区间表 + 覆盖声明
    'index_weight_monthly': (
        'meta/index_members/index_weight_monthly.parquet',
        'meta/index_members/manifest.json',
        'meta/index_members/membership_intervals.parquet',
        'meta/index_members/coverage.json',
    ),
    # tools/build_trading_calendar.py --apply：未来交易日历 + 覆盖声明（幂等，未变不写）
    'calendar_monthly': (
        'meta/trading_calendar/official_future.parquet',
        'meta/trading_calendar/coverage.json',
    ),
    # sync_st_name_history apply = build_supplement + st_history.build_store：
    # supplement 与规范表已由 ``AUX_ST_OUTPUTS`` 覆盖，这里只补本步独有的原始登记册
    'st_raw_weekly': (*AUX_ST_OUTPUTS, 'meta/st/raw/em_org_basic.parquet'),
    # tools/build_credit_yield_curve.py --fetch：正式表 + 数据集 sidecar
    'credit_curve_weekly': (
        'meta/macro/cn_credit_yield_curve.parquet',
        'meta/macro/cn_credit_yield_curve.manifest.json',
    ),
    # tools/build_session_ledger.py --apply：台账表 + 目录 manifest
    'session_ledger_monthly': (
        'meta/trading_calendar/session_ledger.parquet',
        'meta/trading_calendar/manifest.json',
    ),
    # fetch_cn_bond_data.py + build_cn_bond_tables.py --apply：两张正式表 + 各自 sidecar
    'cn_bond_weekly': (
        'meta/macro/cn_bond_index.parquet',
        'meta/macro/cn_bond_index.manifest.json',
        'meta/macro/cn_treasury_yield_curve.parquet',
        'meta/macro/cn_treasury_yield_curve.manifest.json',
    ),
    # tools/treasury_yield.py collect/build/publish：正式表 + csv + macro 目录 manifest
    'treasury_10y_weekly': (
        'meta/macro/cn_treasury_yield_10y.parquet',
        'meta/macro/cn_treasury_yield_10y.csv',
        'meta/macro/manifest.json',
    ),
}
#: 周期步里「执行成功即必写全部登记件」的步骤（期望写入集合的缺失判据）。
#: ``STEP_PERIODIC_OUTPUTS`` 原先只有白名单语义：多写不判异常，**漏写也不判**，
#: 于是「该产出的表没产出」这一整类真实故障无人发现。这里按各步骤工具的实际
#: 产出逻辑（``--apply`` / ``--promote`` / ``--fetch`` 成功即整表重写或补写
#: 侧车，工具内无「内容未变则跳过写盘」分支）逐个核对后登记：
#: 本集合内的步骤若执行成功而登记件缺失，manifest 步判「期望写入缺失」失败；
#: 通配登记件按零命中判缺失。
#: 条件写步骤（``calendar_monthly`` 幂等未变不写、``stock_shares_weekly`` 只写
#: 心跳且落库在日链外、``*_weekly`` 的 rc=3 源端 EMPTY 分支）不列入，缺失放过。
PERIODIC_MUST_WRITE: frozenset[str] = frozenset({
    'universe_layers',
    'new_share_weekly',
    'exclusions_weekly',
    'fund_corporate_actions_monthly',
    'etf_fee_monthly',
    'index_weight_monthly',
    'st_raw_weekly',
    'credit_curve_weekly',
    'session_ledger_monthly',
    'cn_bond_weekly',
    'treasury_10y_weekly',
})
#: 周期步门控标记：``_weekly_mark`` 每次写盘都属本步合法写入。
WEEKLY_STEPS_REL = 'meta/registry/weekly_steps.json'
#: 增量清点跳过 ``backtest_runs``：回测运行记录是结果归档（json/csv/log 与索引），
#: 不是数据表，日更既不产出也不消费它，计入会让「本次新增文件」混入非数据资产。
SKIP_DIRS = {'_backup', '__pycache__', 'backtest_runs'}
#: 单入口统一日志（JSONL 追加：run_start / step_start / step_end / run_end）。
DAILY_LOG = ROOT / 'work' / 'logs' / 'daily_update.log'
#: 控制台落盘目录：daily_YYYYMMDD_console.log（父进程与各子进程的 stdout/stderr）。
CONSOLE_LOG_DIR = ROOT / 'logs'
#: 入口锁：同一时间只允许一个写数据进程；持有超过该小时数即判陈旧并归档告警。
LOCK_PATH = ROOT / '_locks' / 'daily_update.lock'
LOCK_MAX_AGE_HOURS = daily_lock_max_hours()
#: 脱离父终端拉起：``--detach`` 经一个「拉起即退出」的中继进程两跳启动，
#: 最终进程的父进程已消失，父终端的 taskkill /T 与作业对象关闭都追不到它。
#: 不需要管理员权限（不注册计划任务、不装服务）。
DETACH_RELAY_FLAG = '--_detach-relay'
DETACH_ENV = 'QUANT_DAILY_DETACHED'
#: ``--detach`` 启动自检窗口（秒）：拿到 pid 后须在此窗口内看到子进程的 run_start，
#: 且窗口结束时子进程仍存活；否则判启动失败并留 detach_failed 事件。
DETACH_START_CHECK_SECONDS = 10.0
_SELF = Path(__file__).resolve()
_CREATE_NEW_PROCESS_GROUP = 0x00000200
_DETACHED_PROCESS = 0x00000008
_CREATE_BREAKAWAY_FROM_JOB = 0x01000000

#: 单入口步骤顺序（dry-run 与 apply 共用）：(键, 名称, 是否致命)。
#: 硬约束：备份在所有写 ``data/`` 的步骤之后，门禁在备份之后。
#: 顺序理由：``build``（第 4 步）跑的是 ``--skip-factor-verify``，因为它自带的
#: 「行情内嵌因子副本 == 因子快照」断言依赖第 5 步（基金行情刷新）与第 7 步
#: （复权因子刷新）。断言若留在第 4 步，基金滞后时第 4 步必红、而能修复它的
#: 第 7 步排在后面，形成死锁；故断言收窄到第 7 步刷新完成后执行。
#: 期货（第 6 步）插在行情族（3~5 步）之后、派生层（7 步起）之前：只依赖自己的
#: 采集与构建，不被任何股票派生步骤消费。
STEP_PLAN: tuple[tuple[str, str, bool], ...] = (
    # 2026-12-19：token 流水写账本此前直连 g:/data/...（沙箱只读 → 写被拒、度量缺失）。
    # 账本统一为仓库 logs/token_log.csv，日更开头先把 token_pending.jsonl 排队行幂等
    # 补写（同 date+task_id 只算重复），不向仓库外镜像，失败不改退出码。
    ('token_flush', 'token 流水队列补写（pending → logs/token_log.csv，非致命）', False),
    ('code_table', '证券码表（names.json / name_history / stock_basic）', False),
    ('industry', '行业快照', False),
    # 2026-12-28：静默漏跑探针。maintenance_entry 按 trading_status 分流，判休市就只跑
    # 维护档、行情步根本不执行；日历一旦落后（实际开市却判休市），当日行情缺口要等
    # 事后 L0 体检 A2/A12 才暴露（那时要求 bar 已入库）。本步只拉 1 根指数日 bar 与当日
    # 日历交叉判定，只告警、不写任何数据文件、不改 trading_calendar；排在行情采集
    # （fill）之前，休市维护档同样执行（maintenance_entry.MAINTENANCE_ONLY）。
    ('market_probe', '当日行情探针（日历 vs 源端当日 bar，非致命）', False),
    ('fill', '行情采集入库', True),
    ('build', '本地行情构建 + 末日断言', True),
    ('fund_quote', '基金行情刷新（通达信本地增量）', True),
    ('futures', '期货行情增量（按交易日追加 + 连续合约重建）', False),
    ('factor', '复权因子刷新（个股 + 基金）', True),
    # 覆盖清单是只在重建收尾增量维护的派生 sidecar：退市码末日不再推进，
    # 不单独对齐就会永久缺登（2026-12-05 实测差 5 只退市码）。
    ('factor_cover', '因子覆盖清单对齐（快照代码集 ↔ covered_codes）', False),
    # 2026-12-18：L0 体检（A1–A14）与行情 15 条契约规则此前只在手工 CLI 可跑，
    # 日更不感知。插在行情与复权因子入库之后（factor_cover 之后）、下游派生计算
    # 之前：只读 data/。2026-12-19 按规则既有严重度分级：``error`` 级违规（有明确
    # 二元判据）默认拦截，本步升为致命、退出码非 0；``warning`` 级违规仍只告警。
    ('quality_gate', '质量闸门（L0 体检 + 行情 15 条规则，critical 级违规即拦截）', True),
    ('dividend_monthly', '月度分红全量（季度/半年度除权除息 + 月度分红 + 因子重建）', False),
    ('dividend', '分红日频增量（基金年度批量 + 个股近两报告期）', False),
    ('events', '公告事件库日更（逐自然日抓取 + 稳定化收敛）', False),
    ('sw_index', '申万行业指数增量（801xxx 只追加）', False),
    ('st', 'ST 快照与区间表', False),
    ('basic', '名录每日检查（fund / index）', False),
    ('valuation', '全市场估值增量', False),
    ('margin', '融资融券明细日更（T+1 发布，未发布按跳过）', False),
    ('index_valuation', '指数月末估值（红利择时信号，月末执行）', False),
    ('factor_panel', '因子面板增量（当日截面按 signal_date 分区 upsert）', False),
    ('b_topn_picks', 'B 股东盈余比候选名单（月末调仓日：行业内前 2 → 前 50 等权）', False),
    ('breadth', '市场宽度增量', False),
    ('breadth_ma', '均线占比宽度（breadth_ma_daily，依赖 build）', False),
    ('state_vector', '市场状态向量（state_vector_daily，依赖 breadth_ma）', False),
    ('macro', '宏观两融日更（源端缺口补齐，需 --allow-remote）', False),
    ('st_daily', 'ST 逐日面板增量（最近 N 个交易日所在月分区）', False),
    # TODO(2026-11-29): 周日运行时 ST 日更被交易日门控跳过，limit_daily 按设计阻断
    # （拒绝用旧 ST 面板）。下一交易日须复跑 `--only st,limit_daily`，确认
    # meta/limit/daily/limit_daily_*.parquet 的 trade_date 到 2026-11-27。
    # 2026-11-25：停复牌日表原只能手动跑 extended_builders，曾落后行情 8 个交易日。
    # 2026-12-22 前移到 limit_daily 之前：涨跌停的「复牌首日重估」判据直接读
    # ``meta/suspension/suspension_daily.parquet``（src/data/limit_board.py:_attach_resume），
    # 原先排在它后面会让当日涨跌停基于上一版停牌表算，双跑门禁逐行比对必然对不上。
    # 只读本地行情派生，仍排在所有行情/因子写入之后、manifest 之前，非致命。
    ('suspension', '停复牌日表（交易日历 − 实际 bar 日，全量重算）', False),
    ('limit_daily', '涨跌停逐日增量（依赖 ST 逐日 + 停复牌表）', False),
    ('pool', '候选池周更', False),
    # 2026-12-16：ETF 份额表（862,988 行 / 795 只 / 2010-08-05 起）此前只做过一次性
    # 回补、未接日更。按交易日增量：只补本地末日之后的新交易日，既有行不改不覆盖；
    # 需 --allow-remote（tushare fund_share），未放行时跳过并保留原表。
    ('etf_share', 'ETF 份额日更（tushare fund_share，需 --allow-remote）', False),
    # 2026-12-18：指数日估值 / 个股资金流 / 北向三表此前只有一次性补采、无日更步骤，
    # 契约 max_lag_days=5，补采后第 5 天起会被误判「陈旧」。三接口均支持按交易日出
    # 全量（2026-12-17 实测 38 / 5,582 / 4 行），故接日更：只追加本地末日之后的新交易日，
    # 既有行不改；需 --allow-remote，未放行时跳过并保留原表；单表失败只让本步报失败。
    ('fundflow_valuation',
     '指数估值/个股资金流/北向日更（tushare，需 --allow-remote）', False),
    # 2026-11-25：停复牌日表原只能手动跑 extended_builders，曾落后行情 8 个交易日；
    # 2026-12-22 已前移到 limit_daily 之前（涨跌停的复牌重估判据读该表）。
    # 2026-11-29：占位 bar 型停牌推断此前 step=None（只在 2026-11-09 手工跑过），
    # 且判据只认 volume/amount IS NULL；源端 2025-12-05 起改写零量平价 bar，需重扫。
    ('implied_suspension', '隐含停牌（占位/零量平价 bar 全量重扫）', False),
    # 2026-11-29：L0–L5 分层此前无调度（as_of 停在 11-11）。周频：每周首个交易日重建。
    ('universe_layers', '股票池分层 L0–L5（周频，每周首个交易日重建）', False),
    # 2026-11-29：新股发行价与剔除清单此前无调度（均停在 11-11）。周频接入，
    # 门控用 meta/registry/weekly_steps.json 记录本 ISO 周是否已执行。
    ('new_share_weekly', '新股发行价（周频，每周首个交易日重抓）', False),
    ('exclusions_weekly', '可交易剔除清单（周频，与 layers 同批重建）', False),
    # 2026-11-29：以下四张此前只在盘点里登记 cadence，未接任何自动流程。
    # 基金除权/ETF 费率月频，股本变动周频；基金份额变动由 dividend 步骤每日产出。
    ('fund_corporate_actions_monthly', '场内基金除权事件（月频，先对拍再替换）', False),
    ('etf_fee_monthly', 'ETF 费率（月频，东财抓取）', False),
    ('stock_shares_weekly', '股本变动（周频，联网重抓）', False),
    # 2026-11-29：以下四张此前登记为手工，入口更正后接入。
    # 2026-12-08：申万官方行业 PIT 区间表此前无调度（coverage 停在 2026-11-02，
    # complete=false）。按月门控重建（源端发布节奏不固定），联网；失败只告警。
    ('industry_pit_monthly', '行业 PIT 区间表（月频，申万官方源重建）', False),
    ('index_weight_monthly', '指数成分权重（月频，fetch→build→validate）', False),
    ('calendar_monthly', '官方未来交易日历（月频，超集守卫）', False),
    ('st_raw_weekly', 'ST 更名原始表（周频，EM 四段）', False),
    ('credit_curve_weekly', '中债信用收益率（周频探测，空只记 info）', False),
    ('session_ledger_monthly', '交易日 session 台账（月频，重建后原子替换）', False),
    # 2026-11-29：中债三张（指数 + 国债曲线 + 10Y）接周频，空响应记 info。
    ('cn_bond_weekly', '中债指数/国债曲线（周频，fetch→build）', False),
    ('treasury_10y_weekly', '10Y 国债收益率（周频，collect→build→publish）', False),
    ('manifest', 'manifest 回写与校验', True),
    ('clean_set', '洁净集快照', False),
    ('freshness', '保鲜体检', False),
    # 2026-12-17：D7 历史一致性判据此前只能人工跑 --strict，日更与 CI 都不感知。
    # 只读 data/，保持 --strict：覆盖自检或非 info 级违规即非零退出，按致命步阻断门禁。
    ('d7_history', 'D7 历史一致性检查（覆盖自检 + 数据判据，strict）', True),
    # 2026-11-30：入库准入检查（DP-04 / DP-38）。2026-12-14 观察期收口（TODO-0008）
    # 切 strict：缺项即非零退出，阻断当日门禁。
    ('dataset_admission', '数据入库准入检查（strict，缺项阻断门禁）', True),
    # 2026-12-08：外部依赖数据契约（停复牌 / 行业 PIT / 指数成分区间）此前只在
    # 手工 CLI 里可查，日更不感知；接成非致命步后缺失/partial 每日可见。
    ('extended_contracts', '外部依赖契约巡检（非致命，缺项只告警）', False),
    # 2026-11-30：数据资产报告的事实部分改为自动快照，按交易日刷新一次即可；
    # 只读 data/、只写 docs/，失败只记 warning、不改退出码。
    ('data_snapshot', '数据资产快照（docs 机读表，每交易日一次）', False),
    # 2026-12-17：数据地图 / 文件地图刷新（只写 docs/，内容未变不重写）。让新会话
    # 不必逐个打开 manifest 摸底；漂移由 `tools/build_data_map.py --check` 兜底。
    ('datamap', '数据地图 / 文件地图刷新（docs，非致命）', False),
    ('version', '数据版本记录', False),
    # 2026-12-22：UI「涨跌幅榜 / 成交额榜 / 自选」冷启动要扫 5,926 个个股分片（实测
    # 13.6~17.1 s，整页 23~30 s）。此处按当日最终数据生成「排行榜快照」（约 5.6k 行
    # 小 parquet，页面读它 ≈5 ms），落在 work/cache（不入库、不写 data/，故不受
    # 「备份在所有 data/ 写入之后」约束）。必须在 version 之后——快照失效判据含
    # meta/data_version.json 与 daily_index/stock_basic/valuation_daily 的 size+mtime，
    # 生成在 version 之前会让签名与落盘版本错位、页面首次加载又重建一次。
    ('ui_rank_snapshot', '排行榜快照（涨跌幅榜/成交额榜/自选，非致命）', False),
    # 两仓一致性对账：备份同步之后逐文件比 SHA256，落后/缺失只告警不改退出码；
    # 放在 dataset_health 之前，使告警并入同一份体检 warning 汇总。
    ('backup_consistency', '两仓一致性对账（落后/缺失告警，非致命）', False),
    # 数据集体检会重写 artifacts/dataset_health/**，而 artifacts 属于不可重建资产备份
    # 范围；必须先于备份，否则同日门禁必然报「源与备份不一致，需重跑备份」
    # （2026-12-10 02 gate rc=1 的根因）。
    ('dataset_health', '数据集体检（一页摘要入日更日志）', True),
    # 备份必须在所有写 data/ 与 artifacts/ 的步骤之后（含 dataset_health）。
    ('backup', '不可重建资产备份', True),
    # 2026-12-20：data/local_store、reports、_backup/snapshots 在备份仓是 .gitignore 的
    # 磁盘镜像，只靠人工 --sync 维持；12-19 重建大量分片后没跟着跑，备份侧落后 75 个
    # 文件、几十单只报一句就过去了。本步紧跟备份、用一次遍历补齐并复算：镜像范围
    # 缺失/落后当场 copy2，补齐后仍不一致或 git 跟踪文件有差异才告警；非致命，
    # 只写备份仓、不写 data/，故不破坏「备份在所有数据写入之后」的顺序约束。
    ('mirror_sync', '数据镜像同步与对账（镜像补齐，git 差异告警，非致命）', False),
    # 门禁校验备份 manifest，必须在备份之后。
    ('gate', '每日数据门禁', True),
    # 2026-12-24：gate 在整仓备份之后才写 artifacts/data_gate/gate_<日>.json，
    # 导致该产物永远比备份新（次日门禁/对账报「源与备份不一致」）。这里紧跟 gate
    # 按备份资产清单口径补备该目录并更新 manifest：只写备份目录、不写 data/，
    # 失败只告警，不改变 gate 自身的判定与退出码（故非致命）。
    ('backup_gate_artifacts', '门禁产物补备（artifacts/data_gate，非致命）', False),
    # 2026-12-18：L8 订单三方对账状态此前只在手工 CLI 可查，日更不感知。
    # ``--status`` 的 awaiting_settlement 已改为按未完成计非 0；本步非致命，
    # 状态与退出码写进收尾汇总（state['live_reconcile']），不阻断日更。
    ('live_reconcile', 'L8 订单三方对账状态（非致命）', False),
    # verdict 统一门禁：schema 与 RD-11 判据，只读 docs/evidence，非致命。
    ('verdict_gate', 'verdict 统一门禁（schema + RD-11，非致命）', False),
    # 2026-12-19：核心表级硬不变量（tools/table_invariants.py）。只读 data/，
    # 每条不变量一次扫描判定；分母为 0 记 unknown 不算 pass，任一 fail 即按
    # 致命步非零退出，让下一次数据错误在日更时就被拦下。放在只读收尾闸门段。
    ('table_invariants', '表级硬不变量守卫（核心表，fail 即非零退出）', True),
    # 2026-12-22：两道数值门禁（用户要求「对数值负责，而不是跑完不报错就绿」）。
    # 由来：st_intervals 25 条倒置区间、execution_ladder 失败率恒 0.0、rebalances
    # 口径放大 71 倍，日更全程绿灯。两道闸门都只读 data/：双跑在临时目录重算
    # 核心表并与正式产物做规范化行内容哈希比对，对账把表与写入期登记（manifest
    # rows）及上游覆盖索引（meta/daily_index.parquet）逐项核对；任一表不一致即非零
    # 退出，不设 warn-only 分支。放在只读收尾闸门段，紧跟表级不变量。
    # 覆盖范围（2026-12-22 扩到其余核心表，判据与 range 见 config/daily_audit_gates.json）：
    #   双跑 st_intervals / limit_daily（最近 20 个交易日）/ quotes_daily（个股日线行情，
    #        最近 20 个交易日、全标的、按 (ts_code, date) 聚合比对）/ stock_dividend
    #        （官方 derive_total_dividend 派生链）；
    #   对账 limit_daily / suspension_daily / st_intervals / stock_dividend /
    #        etf_share_daily（指数/ETF 份额无本地可重算源，用对账代替伪造双跑）。
    # 实测耗时（2026-12-22）：双跑 4 表合计 ≈ 60s（quotes_daily 29.6s 为大头），
    # 对账 5 表合计 ≈ 5.2s。
    ('double_run', '双跑门禁（核心表隔离重算逐行比对，不一致即非零退出）', True),
    ('reconcile', '数值对账（表 vs manifest/上游覆盖索引，差异即非零退出）', True),
    # 账本告警步骤：当日 git commit 数 − 台账 done 行数 ≠ 0 即报错，但只记告警、
    # 不改日更退出码（账本明细 logs/task_ledger.csv 不入库，缺记不应阻断数据入库）。
    ('ledger_gate', '账本缺口门禁（缺口告警，非致命）', False),
    # 跨文档待办扫描：只读 docs/ 与代码 TODO，与 docs/待办台账.md 比对，只报增量。
    ('todo_scan', '跨文档待办扫描（只报增量，非致命）', False),
    # 交易日历剩余覆盖告警：官方未来日历到期后日更会全年走维护档（不报错但静默降级），
    # 剩余不足阈值即按 A 类告警；与 ledger_gate 同走非致命 warning 通道。
    ('calendar_coverage', '交易日历剩余覆盖（不足告警，非致命）', False),
    # 交易所年度休市公告探测（TD-A-11）：官方公布下一年度安排后只做标记 + 告警 +
    # 提示人工确认替换 provisional 日历，不自动抓取公告内容；失败同走 warning 通道。
    ('exchange_holiday_probe', '交易所年度休市公告探测（周频，非致命）', False),
)


# ----------------------------------------------------------------------
# 小工具
# ----------------------------------------------------------------------
def _parse_date(text: str | None) -> date | None:
    if not text:
        return None
    raw = str(text).strip().replace('-', '')
    if len(raw) != 8 or not raw.isdigit():
        raise argparse.ArgumentTypeError(f'日期需为 YYYY-MM-DD 或 YYYYMMDD：{text}')
    return date(int(raw[:4]), int(raw[4:6]), int(raw[6:]))


def _sha256_text(items: Iterable[str]) -> str:
    digest = hashlib.sha256()
    for item in items:
        digest.update(item.encode('utf-8'))
        digest.update(b'\n')
    return digest.hexdigest()


#: ``_coverage`` 进程内缓存：键为 parquet 的绝对路径，值为 (mtime_ns, size, 解析结果)。
#: build / manifest 之后同进程重读会因 stat 变化自动失效，不会返回旧快照。
_COVERAGE_CACHE: dict[str, tuple[tuple[int, int], dict[tuple[str, str], dict[str, Any]]]] = {}


def _coverage(root: Path) -> dict[tuple[str, str], dict[str, Any]]:
    """读 ``meta/daily_index.parquet`` 作为覆盖度（口径以该表为准）。

    进程内按 (mtime_ns, size) 缓存的只读快照：同一进程多处调用只解析一次 parquet；
    文件被重写时 stat 变化即失效重读。返回值只读消费，调用方不得就地修改。
    """
    import polars as pl  # noqa: PLC0415

    path = root / 'meta' / 'daily_index.parquet'
    try:
        stat = path.stat()
    except OSError:
        return {}
    key = str(path)
    stamp = (stat.st_mtime_ns, stat.st_size)
    cached = _COVERAGE_CACHE.get(key)
    if cached is not None and cached[0] == stamp:
        return cached[1]
    frame = pl.read_parquet(path, columns=['ts_code', 'data_type', 'rows', 'start', 'end'])
    data = {(row['data_type'], row['ts_code']): row for row in frame.to_dicts()}
    _COVERAGE_CACHE[key] = (stamp, data)
    return data


def _to_date(value: Any) -> date | None:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return None


def _daily_index_end(root: Path, kinds: Sequence[str] | None = None) -> date | None:
    """``meta/daily_index.parquet`` 的末日（可按 data_type 过滤）；只读。"""
    path = root / 'meta' / 'daily_index.parquet'
    if not path.is_file():
        return None
    try:
        frame = pl.read_parquet(path, columns=['data_type', 'end'])
    except (OSError, pl.exceptions.PolarsError):
        return None
    if kinds is not None:
        frame = frame.filter(pl.col('data_type').is_in(list(kinds)))
    if frame.is_empty():
        return None
    return _to_date(frame['end'].max())


def _check_daily_index_end(root: Path, expected: date) -> tuple[bool, str]:
    """断言行情末日 == 最近交易日；返回 (是否通过, 说明)。

    只读 ``meta/daily_index.parquet``，不做任何写入，负向用例可直接构造
    一份末日不符的 daily_index 证明它会红。
    """
    actual = _daily_index_end(root)
    if actual is None:
        return False, 'meta/daily_index.parquet 缺失或无 end'
    if actual != expected:
        return False, f'daily_index 末日 {actual} != 最近交易日 {expected}'
    return True, f'daily_index 末日 {actual} = 最近交易日 {expected}'


def _recent_completed_trade_day(root: Path, now: datetime | None = None) -> date:
    """交易日历里最近一个「已完成」交易日（15:05 前当日 K 线未完成，取前一交易日）。"""
    from src.data.trading_calendar import get_calendar  # noqa: PLC0415

    moment = now or datetime.now()
    calendar = get_calendar(root, as_of=moment.date())
    day = moment.date()
    if calendar.is_trading_day(day) and moment.time() < CLOSE_CUTOFF:
        previous = calendar.previous(day, inclusive=False)
    else:
        previous = calendar.previous(day, inclusive=True)
    if previous is None:
        raise RuntimeError(f'交易日历在 {day} 之前没有可用交易日')
    return previous


def _tdx_lday_end(tdx_path: Path, target: date | None = None) -> date | None:
    """通达信 lday 的末根交易日（只读首尾各 32 字节，复用既有 .day 解析）。

    先探 ``TDX_LANDING_PROBES`` 里的代表性文件，命中 ``target`` 立即返回；
    未命中再全目录扫描取最大末日。全部缺失/解析失败时返回 None。
    """
    from src.data.tdx_day_parser import read_first_last_trade_date  # noqa: PLC0415

    latest: date | None = None
    probes = [tdx_path / market / 'lday' / f'{market}{code}.day'
              for market, code in TDX_LANDING_PROBES]
    for path in probes:
        _, last = read_first_last_trade_date(path)
        if last is not None and (latest is None or last > latest):
            latest = last
        if target is not None and latest is not None and latest >= target:
            return latest

    for market in ('sh', 'sz', 'bj'):
        lday = tdx_path / market / 'lday'
        if not lday.is_dir():
            continue
        for path in lday.glob(f'{market}*.day'):
            _, last = read_first_last_trade_date(path)
            if last is None:
                continue
            if latest is None or last > latest:
                latest = last
            if target is not None and latest >= target:
                return latest
    return latest


def _tdx_download_failure(status_dir: Path, target: date) -> str | None:
    """读 15:45 盘后下载状态：明确失败时返回原因，供落盘守卫提前失败。

    状态文件缺失或状态不是 failed 时返回 None，仍由 ``_await_tdx_landing`` 的
    lday 末根探测兜底，避免把「没跑下载」误判成「下载失败」。
    """
    path = status_dir / f'tdx_eod_download_{target:%Y%m%d}.json'
    if not path.is_file():
        return None
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return None
    if str(payload.get('status') or '').lower() != 'failed':
        return None
    phase = payload.get('failed_phase') or '未知阶段'
    reason = payload.get('error') or '未知原因'
    finished = payload.get('finished_at') or '-'
    return f'盘后通达信下载失败（{finished}，阶段 {phase}）：{reason}；不写任何数据'


def _tdx_download_counts(status_dir: Path, target: date) -> tuple[int | None, int | None]:
    """读盘后下载状态里的更新件数；状态缺失/非 ok 时返回 (None, None)。"""
    path = status_dir / f'tdx_eod_download_{target:%Y%m%d}.json'
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return None, None
    if str(payload.get('status') or '').lower() != 'ok':
        return None, None
    return payload.get('updated_files'), payload.get('total_files')


def _full_daily_run(args: argparse.Namespace, only: Sequence[str]) -> bool:
    """完整日更：不带 ``--only`` 定向步骤、也不带 ``--codes`` 补数。"""
    return not only and not str(getattr(args, 'codes', '') or '').strip()


def _tdx_download_enabled(args: argparse.Namespace, only: Sequence[str]) -> bool:
    """默认跳过盘后日线下载；仅完整日更显式 ``--tdx-download`` 时在开头拉取。

    下载依赖本机 TdxW 客户端，无人值守成功率低，故默认关闭、留作人工补数开关；
    ``--only`` 定向步骤与 ``--codes`` 补数同样不拉。
    """
    return bool(getattr(args, 'tdx_download', False)) and _full_daily_run(args, only)


def _tdx_download_skipped(args: argparse.Namespace) -> bool:
    """本轮盘后采集是否被跳过（未带 ``--tdx-download``，或 ``--only`` / ``--codes`` 非完整日更）。

    与 :func:`_tdx_download_enabled` 同一判定，只用于给「末日断言失败」归因：
    采集没跑时末日落后属已知因果，不得当成构建故障判致命。
    """
    only = tuple(item.strip() for item in str(getattr(args, 'only', '') or '').split(',')
                 if item.strip())
    return not _tdx_download_enabled(args, only)


def _tdx_preflight_enabled(args: argparse.Namespace, only: Sequence[str]) -> bool:
    """默认跳过下载的完整日更自动开启只读预检；显式 ``--tdx-preflight`` 也开启。

    预检把「股票/指数/基金末根滞后」的对应写盘步骤记 ``skipped``
    （``category=precheck_not_ready``），避免默认跳过下载后因数据未落地把整链判失败。
    显式开启下载时保持原有行为（失败走降级路径），不额外预检。
    """
    if getattr(args, 'tdx_preflight', False):
        return True
    return _full_daily_run(args, only) and not _tdx_download_enabled(args, only)


def _tdx_install_root(raw: str) -> str:
    """把配置里的 ``vipdoc`` 目录回退成安装根。

    ``data.tdx_data_path`` 指向 ``h:\\zxzq\\vipdoc``，而 ``tdx_eod_download.py``
    的 ``--home`` 按 ``<root>/vipdoc/<market>/lday`` 扫描，直接传 vipdoc 会扫空。
    """
    path = Path(raw)
    if path.name.lower() == 'vipdoc':
        return str(path.parent)
    if (path / 'vipdoc').is_dir():
        return str(path)
    return str(path)


def _tdx_download_once(plan: _Plan, args: argparse.Namespace) -> tuple[bool, str]:
    """执行一次盘后日线下载；失败返回原因（不重试、不写数据）。"""
    if not TDX_EOD_TOOL.is_file():
        return False, f'找不到通达信下载工具：{TDX_EOD_TOOL}'
    expect = plan.latest.strftime('%Y%m%d')
    cmd = [sys.executable, str(TDX_EOD_TOOL), '--expect-date', expect]
    config = getattr(plan, 'config', None)
    raw = str(getattr(getattr(config, 'data', None), 'tdx_data_path', '') or '').strip()
    if raw:
        cmd += ['--home', _tdx_install_root(raw)]
    started = time.perf_counter()
    try:
        proc = subprocess.run(cmd, cwd=str(ROOT), capture_output=True, text=True,
                              encoding='utf-8', errors='replace',
                              timeout=TDX_EOD_TIMEOUT_SECONDS)
    except subprocess.TimeoutExpired:
        return False, f'盘后日线下载超时（>{TDX_EOD_TIMEOUT_SECONDS}s）；不写任何数据'
    elapsed = time.perf_counter() - started
    _log_event({'event': 'step_end', 'pid': os.getpid(), 'step': 'tdx_download',
                'name': '盘后日线下载 + 校验', 'critical': True,
                'ok': proc.returncode == 0, 'seconds': round(elapsed, 2),
                'ts': datetime.now().isoformat(timespec='seconds')})
    if proc.returncode != 0:
        reason = _tdx_download_failure(TDX_DOWNLOAD_STATUS_DIR, plan.latest)
        if not reason:
            tail = [line for line in (proc.stderr or proc.stdout or '').splitlines()
                    if line.strip()]
            reason = f'退出码 {proc.returncode}：' + ' | '.join(tail[-3:] or ['无输出'])
        return False, reason
    updated, total = _tdx_download_counts(TDX_DOWNLOAD_STATUS_DIR, plan.latest)
    if updated is not None and total is not None:
        if updated == 0:
            return True, f'通达信日线已是最新（本次未改写文件），末根 {plan.latest}'
        return True, (f'通达信日线下载并校验通过：{updated}/{total} 件更新，'
                      f'末根 {plan.latest}')
    return True, f'通达信日线下载并校验通过（末根 {plan.latest}）'


def _run_tdx_download(plan: _Plan, args: argparse.Namespace) -> tuple[bool, str]:
    """日更第 0 步：盘后日线下载 + 落盘校验，失败自动重试 1 次。

    两次都失败时返回失败原因，由 :func:`_run_apply` 进入降级路径并留告警记录；
    本函数自身不写任何行情数据。
    """
    reasons: list[str] = []
    for attempt in range(1, TDX_DOWNLOAD_ATTEMPTS + 1):
        ok, detail = _tdx_download_once(plan, args)
        if ok:
            return True, detail
        reasons.append(f'第 {attempt} 次：{detail}')
        if attempt < TDX_DOWNLOAD_ATTEMPTS:
            _log_event({'event': 'tdx_download_retry', 'pid': os.getpid(),
                        'attempt': attempt, 'reason': detail,
                        'ts': datetime.now().isoformat(timespec='seconds')})
            logger.warning('[daily] 盘后日线下载失败（第 {}/{} 次）：{}；{}s 后重试',
                           attempt, TDX_DOWNLOAD_ATTEMPTS, detail,
                           TDX_DOWNLOAD_RETRY_SLEEP_SECONDS)
            time.sleep(TDX_DOWNLOAD_RETRY_SLEEP_SECONDS)
    return False, '；'.join(reasons)


def _await_tdx_landing(plan: _Plan, args: argparse.Namespace,
                       target: date) -> tuple[bool, str]:
    """build 前置守卫：等通达信日结落地到 ``target``。

    不适用场景（守卫关闭 / 通达信路径不存在 / 末根已到目标）只做一次只读探测即返回，
    不 sleep、不写盘。超时仍落后则判失败并给出「通达信数据未落地」原因；不放宽
    ``daily_index`` 末日断言，也不写任何数据。
    """
    if not getattr(args, 'tdx_landing_guard', True):
        return True, ''
    config = getattr(plan, 'config', None)
    raw = str(getattr(getattr(config, 'data', None), 'tdx_data_path', '') or '').strip()
    if not raw:
        return True, ''
    tdx_path = Path(raw)
    if not tdx_path.is_dir():
        logger.warning('[daily] 通达信路径不可用（{}），跳过落地守卫', raw or '-')
        return True, ''
    download_error = _tdx_download_failure(TDX_DOWNLOAD_STATUS_DIR, target)
    if download_error:
        return False, download_error
    max_wait = float(getattr(args, 'tdx_landing_max_wait', TDX_LANDING_MAX_WAIT_SECONDS)
                     or 0)
    poll = float(TDX_LANDING_POLL_SECONDS)
    started = time.monotonic()
    deadline = started + max_wait
    attempts = 0
    while True:
        attempts += 1
        last = _tdx_lday_end(tdx_path, target=target)
        if last is not None and last >= target:
            waited = time.monotonic() - started
            if attempts == 1:
                return True, ''
            return True, f'通达信末根 {last} 已落地（等待 {waited:.0f}s / {attempts} 次）'
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False, (f'通达信数据未落地：lday 末根 {last or "缺失"} < 目标交易日 {target}，'
                           f'已等 {max_wait:.0f}s（{attempts} 次）仍不到；不写任何数据')
        logger.info('[daily] 等待通达信日结落地：末根 {} < {}，{:.0f}s 后重试',
                    last or '缺失', target, min(poll, remaining))
        time.sleep(min(poll, remaining))


def _tdx_class_end(tdx_path: Path, kind: str, target: date | None = None) -> date | None:
    """按资产类别取通达信 lday 末根（只读首尾各 32 字节）。

    与 :func:`_tdx_lday_end` 的差别是**不取全局最大末日**：先探该类代表文件，
    未命中再按 ``discover_local_files`` 只扫该类文件。基金滞后不会被股票/指数
    的末日掩盖。全部缺失/解析失败时返回 None。
    """
    from src.data.tdx_day_parser import read_first_last_trade_date  # noqa: PLC0415

    latest: date | None = None
    for market, code in TDX_PREFLIGHT_PROBES.get(kind, ()):
        path = tdx_path / market / 'lday' / f'{market}{code}.day'
        _, last = read_first_last_trade_date(path)
        if last is not None and (latest is None or last > latest):
            latest = last
        if target is not None and latest is not None and latest >= target:
            return latest

    from src.data.local_store.build import discover_local_files  # noqa: PLC0415

    for _kind, _ts_code, path in discover_local_files(tdx_path, kind):
        _, last = read_first_last_trade_date(path)
        if last is None:
            continue
        if latest is None or last > latest:
            latest = last
        if target is not None and latest >= target:
            return latest
    return latest


def _tdx_preflight(plan: _Plan,
                   kinds: Sequence[str]) -> tuple[bool, str, dict[str, date | None]]:
    """开跑前只读预检：股票/指数/基金三类的通达信 lday 是否都已到目标交易日。

    只读文件首尾各 32 字节，不写盘、不 sleep、不重试。通达信路径缺失/不可用时
    返回「就绪」（与 :func:`_await_tdx_landing` 同口径：无法判定就不阻塞，交由
    ``build`` / ``fund_quote`` 按各自判据处理）。返回 (是否就绪, 说明, 各类末根)。
    """
    raw = str(getattr(getattr(getattr(plan, 'config', None), 'data', None),
                      'tdx_data_path', '') or '').strip()
    if not raw or not Path(raw).is_dir():
        return True, '', {}
    tdx_path = Path(raw)
    ends = {kind: _tdx_class_end(tdx_path, kind, target=plan.latest) for kind in kinds}
    lagging = [kind for kind, end in ends.items()
               if end is None or end < plan.latest]
    if not lagging:
        return True, '', ends
    detail = ' / '.join(f'{TDX_KIND_LABELS.get(kind, kind)}末根 {ends[kind] or "缺失"}'
                        for kind in lagging)
    note = f'通达信未就绪（目标 {plan.latest}）：{detail}，{SOURCE_LAG_RETRY_HINT}'
    return False, note, ends


def _preflight_kinds(step_keys: Iterable[str]) -> tuple[str, ...]:
    """按本次要跑的步骤决定预检资产类别：``build`` 管股票/指数，``fund_quote`` 管基金。"""
    keys = set(step_keys)
    kinds: list[str] = []
    if 'build' in keys:
        kinds += ['stock', 'index']
    if 'fund_quote' in keys:
        kinds.append('fund')
    return tuple(kinds)


def _resume_step_keys(resume_from: str, only: Sequence[str] = ()) -> tuple[str, ...]:
    """``--resume-from`` 的步骤集合：从该步起至 ``STEP_PLAN`` 末尾的顺序尾段。

    只按顺序截断、不做依赖裁剪：失败前已成功的上游步骤（排在目标步之前）全部
    跳过；排在目标步之后的步骤一律重跑——包括与目标步无数据依赖的分支，宁可
    多跑也不漏跑。``--only`` 同时给出时取交集。未知键由 ``main`` 先行拦截。
    """
    keys = [spec[0] for spec in STEP_PLAN]
    return tuple(key for key in keys[keys.index(resume_from):]
                 if not only or key in only)


def _quote_end_by_code(root: Path, kind: str) -> dict[str, date]:
    ends: dict[str, date] = {}
    for (data_type, code), row in _coverage(root).items():
        if data_type != kind:
            continue
        value = _to_date(row.get('end'))
        if value is not None:
            ends[code] = value
    return ends


def _factor_end_by_code(path: Path) -> dict[str, date]:
    if not path.is_file():
        return {}
    try:
        frame = (pl.scan_parquet(str(path)).select('ts_code', 'trade_date')
                 .group_by('ts_code').agg(pl.col('trade_date').max()).collect())
    except (OSError, pl.exceptions.PolarsError):
        return {}
    ends: dict[str, date] = {}
    for row in frame.iter_rows(named=True):
        value = _to_date(row['trade_date'])
        if value is not None:
            ends[str(row['ts_code'])] = value
    return ends


def _stale_factor_codes(root: Path, kind: str) -> list[str]:
    """因子末日落后于该标的行情末日的代码（= 本次需增量重算的集合）。"""
    quote_ends = _quote_end_by_code(root, kind)
    if not quote_ends:
        return []
    name = 'stock_adj_factor.parquet' if kind == 'stock' else 'fund_adj_factor.parquet'
    factor_ends = _factor_end_by_code(root / 'factors' / name)
    return sorted(code for code, quote_end in quote_ends.items()
                  if factor_ends.get(code) is None or factor_ends[code] < quote_end)


def _register_quote_paths(plan: _Plan, kind: str, codes: Iterable[str]) -> None:
    """把本步会重写的行情件登记进 manifest 校验白名单。"""
    for code in codes:
        rel = plan.store.quote_path(kind, code).relative_to(plan.root).as_posix()
        plan.expected.add(rel)
        if not _quote_sidecar_ledger_only():
            plan.expected.add(Path(rel).with_suffix('.manifest.json').as_posix())
        plan.plan_quote.add(rel)


def _load_codes(args: argparse.Namespace) -> set[str] | None:
    codes: set[str] = set()
    if args.codes:
        codes.update(part.strip().upper() for part in args.codes.split(',') if part.strip())
    if args.code_file:
        path = Path(args.code_file)
        if not path.is_file():
            raise SystemExit(f'代码清单不存在：{path}')
        codes.update(
            line.strip().upper() for line in path.read_text(encoding='utf-8').splitlines()
            if line.strip() and not line.strip().startswith('#'))
    return codes or None


def _manifest_facts_cache_path() -> Path:
    """manifest 事实缓存文件路径（与构建子进程共用同一解析口径）。"""
    raw = manifest_hash_cache_override()
    if raw:
        return Path(raw)
    return Path(__file__).resolve().parents[1] / MANIFEST_FACTS_CACHE


def _manifest_facts_cache(force_full: bool = False) -> FactsCache:
    """manifest 事实缓存：日更默认走增量复用，``QUANT_MANIFEST_FULL_HASH=1`` 强制全量重算。"""
    return FactsCache(
        _manifest_facts_cache_path(),
        read_cached=not (force_full or full_recompute_requested()))


def _walk(root: Path, marker_ts: float) -> dict[str, int]:
    """返回 mtime 晚于开工标记的文件 → 字节数（跳过 ``_backup``）。"""
    changed: dict[str, int] = {}
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [name for name in dirnames if name not in SKIP_DIRS]
        for name in filenames:
            if name.endswith(('.tmp', '.temp')):
                continue
            path = Path(dirpath) / name
            try:
                stat = path.stat()
            except OSError:
                continue
            if stat.st_mtime > marker_ts:
                changed[path.relative_to(root).as_posix()] = stat.st_size
    return changed


# ----------------------------------------------------------------------
# 计划：缺口定位 + 输入集合哈希（落 _staging/<批次>/）
# ----------------------------------------------------------------------
#: 源端未服务的已定性缺口（代码级）：`{ts_code: {local_end, reason, evidence}}`。
#: 只有 local_end 与登记值完全一致才豁免；标的再出现新的断裂会重新计入缺口。
UNSERVED_REL = 'meta/registry/unserved_sources.json'


def _split_known_unserved(root: Path, gaps: list[dict[str, Any]]
                          ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """把已登记「源端未服务/长期停牌」的缺口与真缺口分开。"""
    path = root / UNSERVED_REL
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return [], gaps
    known, rest = [], []
    for item in gaps:
        entry = payload.get(item['ts_code'])
        if entry and str(entry.get('local_end')) == str(item.get('local_end')):
            known.append({**item, 'reason': entry.get('reason', '')})
        else:
            rest.append(item)
    return known, rest


def _registered_source_lag_codes(root: Path) -> dict[tuple[str, str], str]:
    """``tail_gap_pending`` 里 status=source_lag 的待处理项覆盖的 (kind, code) 与缺口起点。

    ``dataset`` 是相对列存根的通配路径（如 ``quotes/index/sh/801*.parquet``），
    按通配命中真实分片，把该来源下所有标的映射到同一缺口起点；条目补齐销号后
    通配不再命中新分片，判定自动恢复。
    """
    payload = _load_tail_gap_registry(root)
    pending = payload.get('pending')
    covered: dict[tuple[str, str], str] = {}
    if not isinstance(pending, dict):
        return covered
    for entry in pending.values():
        if not isinstance(entry, dict) or entry.get('status') != 'source_lag':
            continue
        dataset = entry.get('dataset')
        if not isinstance(dataset, str) or not dataset:
            continue
        parts = Path(dataset).parts
        if len(parts) < 2:
            continue
        raw_gap = entry.get('gap')
        gap: dict[str, Any] = raw_gap if isinstance(raw_gap, dict) else {}
        start = str(gap.get('start') or '')[:10]
        kind = parts[1]
        for match in root.glob(dataset):
            if match.suffix == '.parquet':
                covered[(kind, match.stem)] = start
    return covered


def _split_source_lag(root: Path, gaps: list[dict[str, Any]]
                      ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """把 ``tail_gap_pending`` 已登记 source_lag 的缺口单列，与未登记真缺口分开。

    只放行「末根紧邻登记缺口起点」的标的（起点须为末根的下一交易日，周末与
    国庆/春节长假按交易日间隔判定）；同一标的若出现更早的断裂，说明除源端晚发布
    （T+1）外还有额外缺口，仍按真缺口留在 ``rest``，不被旧登记掩盖。
    """
    covered = _registered_source_lag_codes(root)
    if not covered:
        return [], gaps
    lag, rest = [], []
    for item in gaps:
        key = (str(item.get('data_type') or ''), str(item.get('ts_code') or ''))
        start = covered.get(key)
        local_end = str(item.get('local_end') or '')[:10]
        if start and local_end and _within_registered_tail_gap(
                local_end, start, root):
            lag.append({**item, 'reason': 'source_lag'})
        else:
            rest.append(item)
    return lag, rest


def _within_registered_tail_gap(local_end: str, start: str, root: Path) -> bool:
    """末根是否紧邻登记缺口起点（按交易日历算间隔），更早的断裂不算源端滞后。

    登记起点必须落在本地末根的**下一交易日**：周末、短假与国庆/春节长假
    （含调休，自然日间隔可达 7~10 天）在交易日口径下都只隔 1 个交易日，
    照常放行；起点跨过更多交易日说明分片内部还有缺日，仍按真缺口处理。
    """
    try:
        end = date.fromisoformat(local_end[:10])
        begin = date.fromisoformat(start[:10])
    except ValueError:
        return False
    if begin < end:
        return False
    from src.data.trading_calendar import next_trading_day  # noqa: PLC0415

    if begin == end:
        return True
    nxt = next_trading_day(end, root)
    return nxt is not None and begin == nxt


def _plan_gaps(coverage: dict[tuple[str, str], dict[str, Any]], latest: date,
               data_types: Sequence[str], codes: set[str] | None,
               max_gap_days: int | None = DEFAULT_MAX_GAP_DAYS
               ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """缺口清单：返回 (待补, 长期停更跳过)。闸门与 fill_daily_gap 的 max_gap_days 同口径。"""
    gaps: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    for (kind, code), row in coverage.items():
        if kind not in data_types:
            continue
        if codes is not None and code not in codes:
            continue
        local_end = row.get('end')
        if local_end is not None and local_end >= latest:
            continue
        item: dict[str, Any] = {
            'data_type': kind,
            'ts_code': code,
            'local_end': None if local_end is None else str(local_end),
            'target_date': str(latest),
            'gap_days': None if local_end is None else (latest - local_end).days,
        }
        if (max_gap_days is not None and item['gap_days'] is not None
                and item['gap_days'] > max_gap_days):
            skipped.append(item)
        else:
            gaps.append(item)
    covered = {key[1] for key in coverage}
    for code in sorted(codes or ()):
        if code in covered:
            continue
        gaps.append({
            'data_type': 'stock', 'ts_code': code, 'local_end': None,
            'target_date': str(latest), 'gap_days': None,
        })
    key = lambda item: (item['data_type'], item['ts_code'])  # noqa: E731
    return sorted(gaps, key=key), sorted(skipped, key=key)


def _input_set(coverage: dict[tuple[str, str], dict[str, Any]], *,
               codes: set[str] | None, data_types: Sequence[str],
               start: date | None, end: date) -> dict[str, Any]:
    coverage_digest = _sha256_text(
        f'{kind}|{code}|{row.get("rows")}|{row.get("end")}'
        for (kind, code), row in sorted(coverage.items()))
    payload = {
        'codes': None if codes is None else sorted(codes),
        'data_types': list(data_types),
        'since': None if start is None else start.isoformat(),
        'target_date': end.isoformat(),
        'coverage_digest': coverage_digest,
    }
    payload['input_hash'] = _sha256_text(
        [f'{key}={json.dumps(value, ensure_ascii=False)}'
         for key, value in sorted(payload.items())])
    return payload


def _unique_batch_dir(base: str) -> Path:
    """返回尚未占用的批次目录：同名已存在时依次尝试 ``_2``、``_3``…（重名预检）。

    自动批次名按交易日生成，同一天重跑（含只跑部分步骤）不能复用已 apply 的
    目录，否则 ``_write_staging`` 会按 DG-35 拒绝并在任何步骤前退出。这里先做
    重名预检再落盘，保证重跑幂等；显式 ``--batch`` 也走同一预检，用户仍可用
    日志里的实际目录名追溯本次批次。
    """
    staging = ROOT / '_staging'
    candidate = staging / base
    if not candidate.exists():
        return candidate
    for suffix in range(2, 1000):
        candidate = staging / f'{base}_{suffix}'
        if not candidate.exists():
            return candidate
    raise SystemExit(f'批次目录 {base} 的可用后缀已耗尽（已到 _999），请指定新批次名')


def _write_staging(batch_dir: Path, gaps: list[dict[str, Any]],
                   inputs: dict[str, Any]) -> None:
    """把缺口清单与输入集合哈希落到 ``_staging/<批次>/``（一次 apply 的输入）。"""
    import polars as pl  # noqa: PLC0415

    from src.data.atomic_write import write_text_atomic  # noqa: PLC0415

    plan_path = batch_dir / 'input_set.json'
    if plan_path.is_file():
        existing = json.loads(plan_path.read_text(encoding='utf-8'))
        if existing.get('status') == 'applied':
            message = (
                f'批次 {batch_dir.name} 已于 {existing.get("applied_at")} 执行过一次 apply。'
                f'禁止在同一批次上「补一批 → 复跑 → 再补」：请换一个新批次名重跑。')
            _log_event({'event': 'batch_rejected', 'batch': batch_dir.name,
                        'reason': 'already_applied',
                        'applied_at': existing.get('applied_at'),
                        'detail': message,
                        'ts': datetime.now().isoformat(timespec='seconds')})
            raise SystemExit(message)
        if existing.get('input_hash') != inputs['input_hash']:
            message = (
                f'批次 {batch_dir.name} 已存在且输入集合不同（{existing.get("input_hash")} '
                f'!= {inputs["input_hash"]}）。按 DG-35 不得在同一批次上「补一批 → 复跑 → '
                f'再补」：请换一个新批次名重跑。')
            _log_event({'event': 'batch_rejected', 'batch': batch_dir.name,
                        'reason': 'input_hash_mismatch',
                        'existing_input_hash': existing.get('input_hash'),
                        'input_hash': inputs['input_hash'],
                        'detail': message,
                        'ts': datetime.now().isoformat(timespec='seconds')})
            raise SystemExit(message)
        logger.info('[daily] 批次 {} 输入集合一致，按原清单执行', batch_dir.name)
    batch_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(gaps, schema={
        'data_type': pl.String, 'ts_code': pl.String, 'local_end': pl.String,
        'target_date': pl.String, 'gap_days': pl.Int64,
    }).write_parquet(batch_dir / 'gaps.parquet')
    payload = {**inputs, 'status': 'planned', 'gaps': len(gaps),
               'generated_at': datetime.now().isoformat(timespec='seconds')}
    write_text_atomic(json.dumps(payload, ensure_ascii=False, indent=2) + '\n', plan_path)


def _mark_applied(batch_dir: Path, summary: dict[str, Any]) -> None:
    from src.data.atomic_write import write_text_atomic  # noqa: PLC0415

    plan_path = batch_dir / 'input_set.json'
    if not plan_path.is_file():
        return
    payload = json.loads(plan_path.read_text(encoding='utf-8'))
    payload.update({'status': 'applied',
                    'applied_at': datetime.now().isoformat(timespec='seconds'),
                    **summary})
    write_text_atomic(json.dumps(payload, ensure_ascii=False, indent=2) + '\n', plan_path)


# ----------------------------------------------------------------------
# 执行：采集 → 回填 → 本地构建
# ----------------------------------------------------------------------
def _latest_local(coverage: dict[tuple[str, str], dict[str, Any]]) -> date | None:
    ends = [row['end'] for row in coverage.values() if row.get('end') is not None]
    return max(ends) if ends else None


def _run_fill(config: Any, store: LocalQuoteStore, latest: date, *,
              codes: set[str] | None, data_types: Sequence[str],
              start: date | None, max_gap_days: int | None,
              workers: int = 4, skip_tdx_covered: bool = False) -> dict[str, Any]:
    from src.data.tencent.client import TencentClient  # noqa: PLC0415
    from src.data.tencent.daily_fill import fill_daily_gap  # noqa: PLC0415

    # 并发只消除 RTT 串行浪费；min_interval 仍取客户端默认（全局限速），不在此改写。
    return fill_daily_gap(
        config, store, TencentClient(), codes=codes, data_types=data_types,
        since=start, latest_trade_date=latest, workers=max(1, int(workers)),
        max_gap_days=max_gap_days, skip_tdx_covered=skip_tdx_covered)


def _kill_process_tree(proc: subprocess.Popen[str]) -> None:
    """终止子进程及其全部后代（含孙进程）。

    只 kill 直接子进程不够：脚本内部常再起 ``probe_*`` 之类的取证进程，它们
    继承 stdout/stderr 管道，直接子进程死了管道仍不关闭，``communicate()`` 会
    永远阻塞——2026-11-24 的 dividend_monthly 就卡在这里。
    """
    try:
        import psutil  # noqa: PLC0415 - 仅在超时路径需要

        parent = psutil.Process(proc.pid)
        victims = parent.children(recursive=True) + [parent]
        for item in victims:
            try:
                item.kill()
            except psutil.Error:
                continue
        psutil.wait_procs(victims, timeout=10)
        return
    except Exception as exc:  # noqa: BLE001 - 兜底走 taskkill
        logger.debug('[daily] psutil 终止进程失败，退回 taskkill/兜底：{}', exc)
    if os.name == 'nt':
        subprocess.run(['taskkill', '/F', '/T', '/PID', str(proc.pid)],
                       capture_output=True, text=True)
    else:
        proc.kill()


def _console_log_path(day: date | None = None) -> Path:
    """当日控制台日志：父/子进程 stdout+stderr 追加落盘，硬杀后仍可回溯。"""
    return CONSOLE_LOG_DIR / f'daily_{(day or date.today()):%Y%m%d}_console.log'


def _append_console(label: str, stream: str, text: str) -> None:
    """把子进程输出追加到当日控制台日志（逐段 flush；写失败不影响主流程）。"""
    if not (text or '').strip():
        return
    try:
        path = _console_log_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open('a', encoding='utf-8', errors='replace') as handle:
            handle.write(f'[{datetime.now():%Y-%m-%d %H:%M:%S}] [{label}] {stream}\n')
            handle.write(text if text.endswith('\n') else text + '\n')
    except OSError as exc:
        logger.warning('[daily] 控制台日志写入失败（不影响执行）：{}', exc)


class _ConsoleTee:
    """stdout/stderr 双写：原样转发终端，同时追加到控制台日志。"""

    def __init__(self, stream: Any, handle: Any) -> None:
        self._stream = stream
        self._handle = handle

    def write(self, text: str) -> int:
        try:
            self._handle.write(text)
            self._handle.flush()
        except (OSError, ValueError):
            pass
        return self._stream.write(text)

    def flush(self) -> None:
        try:
            self._handle.flush()
        except (OSError, ValueError):
            pass
        self._stream.flush()

    def isatty(self) -> bool:
        return False

    def fileno(self) -> int:
        return self._stream.fileno()


#: 持有控制台日志句柄，避免被 GC 提前关闭（进程存续期间常开）。
_CONSOLE_HANDLES: list[Any] = []


def _install_console_tee() -> None:
    """启动时把本进程 stdout/stderr 落盘到 logs/daily_YYYYMMDD_console.log。"""
    try:
        path = _console_log_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        handle = path.open('a', encoding='utf-8', errors='replace')
    except OSError as exc:
        logger.warning('[daily] 无法打开控制台日志（{}），仅保留终端输出', exc)
        return
    _CONSOLE_HANDLES.append(handle)
    sys.stdout = _ConsoleTee(sys.stdout, handle)  # type: ignore[assignment]
    sys.stderr = _ConsoleTee(sys.stderr, handle)  # type: ignore[assignment]


def _child_env() -> dict[str, str]:
    """子进程环境：注入仓库根、标记脱离模式、关掉 Python 输出缓冲。"""
    env = dict(os.environ)
    existing = env.get('PYTHONPATH')
    env['PYTHONPATH'] = str(ROOT) if not existing else str(ROOT) + os.pathsep + existing
    env[DETACH_ENV] = '1'
    env['PYTHONUNBUFFERED'] = '1'
    return env


def _popen_detached(cmd: list[str], *, stdout: Any,
                    env: dict[str, str]) -> subprocess.Popen[Any]:
    """起一个不共享父控制台的进程（Windows 用 DETACHED_PROCESS + 新进程组）。

    ``CREATE_BREAKAWAY_FROM_JOB`` 在禁止 breakaway 的作业对象里会被拒（Access
    denied），此时退回不带 breakaway 的拉起；这两条都不需要管理员权限。
    """
    kwargs: dict[str, Any] = {'stdin': subprocess.DEVNULL, 'stdout': stdout,
                              'stderr': subprocess.STDOUT, 'cwd': str(ROOT),
                              'env': env, 'close_fds': True}
    if os.name == 'nt':
        flags = _DETACHED_PROCESS | _CREATE_NEW_PROCESS_GROUP
        try:
            return subprocess.Popen(cmd, creationflags=flags | _CREATE_BREAKAWAY_FROM_JOB,
                                    **kwargs)
        except OSError:
            return subprocess.Popen(cmd, creationflags=flags, **kwargs)
    return subprocess.Popen(cmd, start_new_session=True, **kwargs)


def _relay(argv: list[str]) -> int:
    """中继：拉起真正的日更进程后立刻退出，让目标进程成为孤儿。

    目标进程的父进程（本中继）消失后，父终端按进程树硬杀时枚举不到它；
    本中继自己只打印一行 ``pid=<n>`` 到拉起方的管道，不等待目标进程。
    """
    payload = json.loads(argv[argv.index(DETACH_RELAY_FLAG) + 1])
    log_path = Path(payload['log'])
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open('a', encoding='utf-8', errors='replace') as handle:
        proc = _popen_detached(list(payload['cmd']), stdout=handle, env=_child_env())
    print(f'pid={proc.pid}', flush=True)
    return 0


def _spawn_detached(cmd: list[str], log_path: Path) -> int:
    """把 ``cmd`` 以脱离当前终端的方式拉起，返回最终进程 pid（0=没取到）。

    Windows 走两跳：本进程 → 中继（拉起目标后立即退出）→ 目标。非 Windows 直接
    用 ``start_new_session``。``cmd`` 的 stdout/stderr 在 OS 层追加到 ``log_path``。
    2026-11-25 16:11 那轮日更就是被拉起它的终端连带硬杀（pid 31604 无 run_end）。
    """
    log_path.parent.mkdir(parents=True, exist_ok=True)
    env = _child_env()
    if os.name != 'nt':
        with log_path.open('a', encoding='utf-8', errors='replace') as handle:
            return _popen_detached(cmd, stdout=handle, env=env).pid
    payload = json.dumps({'cmd': cmd, 'log': str(log_path)}, ensure_ascii=False)
    relay = [sys.executable, str(_SELF), DETACH_RELAY_FLAG, payload]
    proc = _popen_detached(relay, stdout=subprocess.PIPE, env=env)
    try:
        out, _ = proc.communicate(timeout=20)
    except subprocess.TimeoutExpired:
        proc.kill()
        return 0
    if isinstance(out, bytes):
        out = out.decode('utf-8', 'replace')
    match = re.search(r'pid=(\d+)', out or '')
    return int(match.group(1)) if match else 0


def _detach_started(pid: int) -> bool:
    """统一日志里是否已有该 pid 的 run_start（子进程已进入主流程）。"""
    return any(item.get('event') == 'run_start' and item.get('pid') == pid
               for item in _read_log_tail())


def _verify_detach(pid: int, wait: float | None = None) -> str | None:
    """脱离启动自检：``wait`` 秒内须「子进程存活 + 日志已出现 run_start」。

    通过返回 None，否则返回失败原因。子进程若在这段窗口内正常跑完（``--only``
    单步等小任务），run_start 已经出现，按成功处理，不误判为启动失败。
    """
    limit = DETACH_START_CHECK_SECONDS if wait is None else wait
    deadline = time.monotonic() + limit
    while True:
        if _detach_started(pid):
            return None
        if not _pid_alive(pid):
            return '子进程已退出且日志无 run_start'
        if time.monotonic() >= deadline:
            return f'{limit:.0f}s 内日志未出现 run_start'
        time.sleep(0.5)


def _run_module(cmd: list[str], label: str, *, verbose: bool = False,
                env_extra: dict[str, str] | None = None,
                timeout: float | None = None) -> int:
    """跑一个独立子进程，返回退出码。

    默认吞掉过程输出（单入口只留一行汇总），仅在该步失败时回显末尾几行；
    ``verbose`` 打开后原样透传到 stderr；``timeout`` 为硬超时（秒），超时即
    终止整棵进程树并返回 124，由调用方按失败记录，不拖住整轮。

    ``PYTHONPATH`` 注入仓库根：``tools/*.py`` 以脚本方式启动时 ``sys.path[0]``
    是 ``tools/``，不注入会让脚本里的 ``from src...`` 报 ModuleNotFoundError。
    """
    logger.info('[daily] {}：{}', label, ' '.join(cmd[1:]))
    env = dict(os.environ)
    existing = env.get('PYTHONPATH')
    env['PYTHONPATH'] = (str(ROOT) if not existing
                         else str(ROOT) + os.pathsep + existing)
    if env_extra:
        env.update(env_extra)
    started_call = time.perf_counter()
    proc = subprocess.Popen(cmd, cwd=str(ROOT), stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, text=True,
                            encoding='utf-8', errors='replace', env=env)
    try:
        stdout, stderr = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        _kill_process_tree(proc)
        try:
            stdout, stderr = proc.communicate(timeout=30)
        except subprocess.TimeoutExpired:
            stdout, stderr = '', ''
        _step_metrics().note_call(label, time.perf_counter() - started_call)
        _append_console(label, 'stdout', stdout)
        _append_console(label, 'stderr', stderr)
        logger.warning('[daily] {} 超时（>{:.0f}s），已终止整棵进程树并记失败',
                       label, timeout)
        sys.stderr.write(f'[daily] {label} 超时（>{timeout:.0f}s），已终止\n')
        return 124
    _append_console(label, 'stdout', stdout)
    _append_console(label, 'stderr', stderr)
    if verbose:
        for stream in (stdout, stderr):
            if stream:
                sys.stderr.write(stream if stream.endswith('\n') else stream + '\n')
    elif proc.returncode != 0:
        tail = '\n'.join((stderr or stdout or '').strip().splitlines()[-5:])
        if tail:
            sys.stderr.write(f'[daily] {label} 失败输出（末尾 5 行）：\n{tail}\n')
    _step_metrics().note_call(label, time.perf_counter() - started_call)
    return proc.returncode


def _age_days(path: Path) -> int | None:
    """文件距今天数（按本地日期）；文件不存在返回 None。"""
    if not path.is_file():
        return None
    return (date.today() - date.fromtimestamp(path.stat().st_mtime)).days


def _basic_checked_age(root: Path, rels: tuple[str, str]) -> int | None:
    """距上次「检查」的天数：优先 manifest 的 ``last_checked_at``。

    名录每日检查、有变更才落盘，无变更时 parquet 的 mtime 不动；若按 mtime 判
    到期，会把「今天已检查过」误当成「没检查过」而重复跑。
    """
    manifest = root / rels[1]
    if manifest.is_file():
        try:
            payload = json.loads(manifest.read_text(encoding='utf-8'))
            value = payload.get('last_checked_at')
            if isinstance(value, str):
                return (date.today() - date.fromisoformat(value[:10])).days
        except (OSError, ValueError):
            pass
    return _age_days(root / rels[0])


def _basic_check_record(root: Path, rels: tuple[str, str]) -> dict[str, Any]:
    """读名录 manifest 的最近一次检查记录（检查日期与是否有变更）。"""
    manifest = root / rels[1]
    if not manifest.is_file():
        return {}
    try:
        payload = json.loads(manifest.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return {}
    record = dict(payload.get('last_check') or {})
    record['last_checked_at'] = payload.get('last_checked_at')
    return record


def _basic_due(root: Path, refresh_days: int) -> dict[str, tuple[str, str]]:
    """距上次检查超过 ``refresh_days`` 天的名录（文件缺失也算到期）。"""
    due: dict[str, tuple[str, str]] = {}
    for key, rels in AUX_BASIC_OUTPUTS.items():
        age = _basic_checked_age(root, rels)
        if age is None or age >= refresh_days:
            due[key] = rels
    return due


def _aux_expected(root: Path, refresh_days: int,
                  pool_refresh_days: int = DEFAULT_POOL_REFRESH_DAYS) -> set[str]:
    """新增旁路会写的件，并入日更预期清单（只作白名单，不强制必须出现）。"""
    expected = set(AUX_ST_OUTPUTS)
    expected.update(AUX_BREADTH_OUTPUTS)
    expected.update(AUX_INDEX_VALUATION_OUTPUTS)
    for key, rels in _basic_due(root, refresh_days).items():
        expected.update(rels)
    if _pool_due(root, pool_refresh_days):
        expected.update(AUX_POOL_OUTPUTS)
    return expected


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


def _step_factor_panel(plan: _Plan, args: argparse.Namespace) -> tuple[bool, str]:
    """因子面板增量（非致命）：只算目标交易日截面，按 signal_date 分区 upsert。

    面板以 ``valuation_daily`` 为驱动表，故排在本步之前的估值增量之后；该日
    无估值快照（非交易日/估值未更新）时脚本自己跳过并返回 0，不写空分区。
    """
    if args.skip_factor_panel:
        return _skip('已跳过（--skip-factor-panel）')
    plan.expected.update(AUX_FACTOR_PANEL_OUTPUTS)
    code = _run_module(
        [sys.executable, str(ROOT / 'tools' / 'factor_panel.py'),
         '--apply', '--mode', 'incremental', '--date', plan.latest.isoformat(),
         '--store-root', str(plan.root)], '因子面板增量')
    return code == 0, f'{plan.latest} 当日截面 | rc={code}'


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


def _check_fund_limit_universe(root: Path) -> tuple[bool, str]:
    """基金 20% 幅度派生索引与 fund_basic 一致性（非致命，漂移只告警）。

    源端每日新增非 20% 基金时，代码集不变但 ``source_sha256`` / ``SOURCE_ROWS``
    必然变化：这类「登记过期」自动 ``--apply`` 收敛并记 warning，避免每天留
    一条待处置；代码集或名称规则真变了仍按漂移报错（该报错还报错）。
    """
    try:
        from src.core.fund_limit_universe import apply as apply_universe
        from src.core.fund_limit_universe import check_fund_universe
        result = check_fund_universe(root)
    except Exception as exc:  # noqa: BLE001 - 索引校验异常不能反噬日更
        return False, f'fund_limit 校验异常（{type(exc).__name__}）'
    if not result['drift']:
        return True, 'fund_limit=一致'
    drift: dict[str, object] = {key: len(result.get(key) or []) for key in (
        'missing_chinext', 'stale_chinext', 'missing_kechuang',
        'stale_kechuang', 'missing_excluded', 'stale_excluded')
        if result.get(key)}
    source_stale = not result.get('source_sha256_match', True)
    rule_stale = not result.get('rule_signature_match', True)
    if not drift and not rule_stale and source_stale:
        try:
            path = apply_universe(root)
        except Exception as exc:  # noqa: BLE001 - 自动收敛失败退回告警文本
            return False, (f'fund_limit 登记过期且自动收敛失败'
                           f'（{type(exc).__name__}: {exc}）')
        logger.warning('[daily] fund_limit 登记随源端新增自动收敛（代码集未变），'
                       '已重写 {}，请随下次提交入库', path.name)
        return True, f'fund_limit 登记已自动收敛（代码集未变，{path.name} 待提交）'
    if source_stale:
        drift['source_sha256'] = 'mismatch'
    if rule_stale:
        drift['rule_signature'] = 'mismatch'
    return False, (f'fund_limit 漂移 {drift}（重跑 '
                   'python -m src.core.fund_limit_universe --apply）')


def _step_basic(plan: _Plan, args: argparse.Namespace) -> tuple[bool, str]:
    """fund_basic / index_basic 名录每日检查（有变更才落盘）+ 基金幅度索引校验。

    顺序固定为先刷新名录、再做派生索引漂移校验：否则当日新增或改名 ETF 造成
    的漂移要等下一轮才报，期间仍按旧 10%/20% 口径运行。
    """
    if args.skip_basic_refresh:
        return _skip('已跳过（--skip-basic-refresh）')
    problems: list[str] = []
    done: list[str] = []
    due = _basic_due(plan.root, args.basic_refresh_days)
    for key, rels in due.items():
        flag = '--update-fund' if key == 'fund' else '--update-index'
        cmd = [sys.executable, '-m', 'src.main', flag]
        if key != 'fund':
            # 日更全程不连 MySQL：index_basic 走本地 TDX 码表 + 本地快照
            cmd.append('--skip-mysql')
        code = _run_module(cmd, f'{key}_basic 名录检查', timeout=900)
        record = _basic_check_record(plan.root, rels)
        checked_today = (str(record.get('last_checked_at') or '')[:10]
                         == date.today().isoformat())
        changed = bool(record.get('changed'))
        state = '有变更' if changed else '无变更'
        if not checked_today:
            # 检查记录没推进才算本步失败
            problems.append(f'{key} rc={code}（检查日期未推进）')
        elif code != 0:
            # 名录检查已写检查记录（manifest last_checked_at=今日），rc 非零来自同进程
            # 随后的 --update-* 新鲜度收口守卫（_enforce_freshness，源端 T+1 滞后），
            # 不是名录检查失败：只记录 rc，缺口由保鲜体检 / 门禁统一判
            done.append(f'{key}={state}（收口守卫 rc={code}，见保鲜体检）')
        else:
            done.append(f'{key}={state}')
    index_ok, index_detail = _check_fund_limit_universe(plan.root)
    (done if index_ok else problems).append(index_detail)
    if not due:
        done.append('未到检查周期')
    return not problems, ' | '.join(done + problems) or '无到期名录'


def _run_source_recovery(root: Path) -> str:
    """源端恢复探测（非致命）：周内已探过的登记项自动跳过，连续两周命中才撤销。"""
    cmd = [sys.executable, '-m', 'src.data.quality.source_recovery',
           '--probe', '--apply', '--store-root', str(root)]
    try:
        proc = subprocess.run(cmd, cwd=str(ROOT), capture_output=True, text=True,
                              encoding='utf-8', errors='replace', timeout=1800)
    except Exception as exc:  # noqa: BLE001 - 探测失败不能反噬日更
        return f'源端恢复探测跳过（{type(exc).__name__}）'
    lines = (proc.stdout or '').strip().splitlines()
    return lines[-1] if lines else f'源端恢复探测无输出（rc={proc.returncode}）'


def _limit_fallback_warning(root: Path) -> str | None:
    """涨跌停表回退量体检（只读，非致命）：超阈值返回告警文本，否则 ``None``。"""
    from src.data.quality.limit_table_fallback import (  # noqa: PLC0415
        audit_limit_table_fallback,
    )

    try:
        result = audit_limit_table_fallback(root)
    except Exception as exc:  # noqa: BLE001 - 体检自身失败不得反噬日更
        return f'涨跌停表回退体检跳过（{type(exc).__name__}: {exc}）'
    return result['message']


def _run_freshness(root: Path) -> tuple[bool, str]:
    """日更收尾跑一次保鲜体检，返回（是否无 error/warning，单行状态）。

    同进程调用 ``_freshness_tables.main``（``--summary`` 口径逐字保留），使
    ``quotes_end`` 能复用 ``quality_gate`` 已加载的行情整帧，不再重读 9,967 个
    parquet；输出行与退出码仍取 CLI 原样，判据与报告字段不变。

    同时回放近 30 个交易日的涨跌停表回退量（``_limit_fallback_warning``）：
    表大面积缺行时执行层会静默回退按板块/ST 估算，这里并入同一告警通道，
    只记 warning、不改退出码。
    """
    import contextlib  # noqa: PLC0415 - 仅本步需要重定向输出
    import io  # noqa: PLC0415

    from src.data.quality import _freshness_tables as tables  # noqa: PLC0415

    buffer = io.StringIO()
    try:
        with contextlib.redirect_stdout(buffer):
            code = tables.main(['--summary', '--store-root', str(root)])
    except FileNotFoundError as exc:
        return False, f'体检异常（{exc}）'
    if code not in (0, 1):
        return False, f'体检异常（rc={code}）'
    line = buffer.getvalue().strip().splitlines()
    summary = line[-1] if line else '无输出'
    detail = f'{summary} | {_run_source_recovery(root)}'
    warn = _limit_fallback_warning(root)
    if warn:
        detail += f' | {warn}'
        if code == 0:
            return True, f'{WARNING_TAG}{detail}'
    return code == 0, detail


def _run_dataset_admission(root: Path) -> tuple[bool, str]:
    """数据入库准入检查（致命）：strict 模式，缺项即非零退出、阻断日更门禁。"""
    cmd = [sys.executable, _tool('check_dataset_admission.py'), '--root', str(root),
           '--strict']
    try:
        proc = subprocess.run(cmd, cwd=str(ROOT), capture_output=True, text=True,
                              encoding='utf-8', errors='replace', timeout=600)
    except Exception as exc:  # noqa: BLE001 - 检查异常同样阻断，由门禁暴露
        return False, f'准入检查异常（{type(exc).__name__}）'
    lines = [line for line in (proc.stdout or '').strip().splitlines() if line]
    summary = lines[0] if lines else '无输出'
    return proc.returncode == 0, f'{summary}（rc={proc.returncode}）'


def _step_d7_history(plan: _Plan) -> tuple[bool, str]:
    """D7 历史一致性检查（只读，致命）：覆盖矩阵自检 + 数据判据，``--strict`` 保留。

    子进程非零退出（覆盖自检失败或非 info 级违规）即判本步失败，不降级为告警；
    合规与分级仍由 ``config/d7_coverage.json`` 的 ``severity`` 决定（info 不计数）。
    """
    cmd = [sys.executable, _tool('d7_history_check.py'),
           '--check', '--run', '--strict', '--root', str(plan.root)]
    try:
        proc = subprocess.run(cmd, cwd=str(ROOT), capture_output=True, text=True,
                              encoding='utf-8', errors='replace', timeout=1800)
    except (OSError, subprocess.SubprocessError) as exc:
        return False, f'D7 检查未跑通（{type(exc).__name__}）'
    lines = [line.strip() for line in (proc.stdout or '').splitlines() if line.strip()]
    detail = lines[0] if lines else '无输出'
    bad = [line for line in lines if ': violations' in line or ': degraded' in line]
    if bad:
        detail += ' | 未通过 ' + '；'.join(bad[:5])
        if len(bad) > 5:
            detail += f'；另 {len(bad) - 5} 项'
    return proc.returncode == 0, f'{detail}（rc={proc.returncode}）'


def _run_table_invariants(root: Path) -> tuple[bool, str]:
    """核心表级硬不变量守卫（只读，致命）：任一 fail 即非零退出、阻断门禁。

    分母为 0 的判据在脚本内记 ``unknown``（不是 pass），只有结构性不该为 0 的
    违规才回落为失败；违规数与阈值由 ``tools/table_invariants.py`` 的 ``CHECKS``
    单一维护，本入口只负责转发与汇总，不在此处放宽或改写阈值。
    """
    cmd = [sys.executable, _tool('table_invariants.py'), '--root', str(root), '--json']
    try:
        proc = subprocess.run(cmd, cwd=str(ROOT), capture_output=True, text=True,
                              encoding='utf-8', errors='replace', timeout=1800)
    except (OSError, subprocess.SubprocessError) as exc:
        return False, f'不变量守卫未跑通（{type(exc).__name__}）'
    summary: dict[str, Any] = {}
    try:
        summary = json.loads((proc.stdout or '').strip() or '{}').get('summary') or {}
    except (ValueError, AttributeError):
        summary = {}
    detail = (f'{summary.get("tables", 0)} 表 / {summary.get("total", 0)} 条：'
              f'pass {summary.get("pass", 0)} / unknown {summary.get("unknown", 0)}'
              f' / fail {summary.get("fail", 0)}')
    if proc.returncode == 0:
        return True, detail
    bad = list(summary.get('failed') or [])[:5]
    lines = [f'{item.get("table")}:{item.get("assertion")}={item.get("observed")}'
             for item in bad]
    if lines:
        detail += ' | 违规 ' + '；'.join(lines)
    return False, f'{detail}（rc={proc.returncode}）'


def _run_audit_gate(root: Path, mode: str, target: date | None, *,
                    timeout: int) -> tuple[bool, str]:
    """数值门禁（双跑 / 对账）子进程入口：只读 ``data/``，重算产物只落系统临时目录。

    判定与阈值全部在 ``tools/daily_audit_gate.py`` 与 ``config/daily_audit_gates.json``
    单一维护，本入口只转发与汇总：rc≠0 即失败，不在日更侧放宽、也没有 warn-only 分支。
    超时按失败处理（重算失控不得静默通过）。
    """
    cmd = [sys.executable, _tool('daily_audit_gate.py'), '--mode', mode,
           '--root', str(root), '--json']
    if target is not None:
        cmd += ['--target', target.isoformat()]
    label = '双跑门禁' if mode == 'double-run' else '数值对账'
    try:
        proc = subprocess.run(cmd, cwd=str(ROOT), capture_output=True, text=True,
                              encoding='utf-8', errors='replace', timeout=timeout)
    except subprocess.TimeoutExpired:
        return False, f'{label}超时（>{timeout}s）'
    except (OSError, subprocess.SubprocessError) as exc:
        return False, f'{label}未跑通（{type(exc).__name__}）'
    payload: dict[str, Any] = {}
    try:
        payload = json.loads((proc.stdout or '').strip() or '{}')
    except ValueError:
        payload = {}
    summary = payload.get('summary') or {}
    detail = (f"{summary.get('tables', 0)} 表：pass {summary.get('pass', 0)}"
              f" / fail {summary.get('fail', 0)}"
              f" | 重算耗时 {payload.get('seconds', 0)}s")
    if proc.returncode == 0:
        return True, detail
    bad = [item for item in (payload.get('results') or [])
           if item.get('status') != 'pass'][:3]
    if bad:
        detail += ' | ' + '；'.join(
            f"{item.get('table')}: {str(item.get('detail'))[:180]}" for item in bad)
    elif payload.get('error'):
        detail += f" | {payload['error']}"
    return False, f'{detail}（rc={proc.returncode}）'


def _run_extended_contracts(root: Path) -> tuple[bool, str]:
    """外部依赖数据契约只读巡检（非致命）：partial 只告警，missing 才判失败。

    只读 ``data/``：检查停复牌 / 行业 PIT / 指数成分进出区间三份契约产物与
    覆盖声明，缺项、必需列不全或覆盖声明过期都列出阻塞原因。
    该巡检不进 ``iter_contracts`` 的批量体检，故单列一步让它每天可见。

    判定口径（2026-12-22 定）：``partial`` 表示「权威产物在、但仍有未豁免阻塞项」，
    其中已登记豁免的阻塞码按设计只告警、未登记项同样只记 warning 不改退出码；
    只有 ``missing``（权威产物根本不存在，相关业务约束必然不生效）才判本步失败。
    不按子进程 rc 判：``--fail-on-gap`` 对 partial 也会返回 1，直接采信会把
    常态 pending 项误报成日更失败。
    """
    cmd = [sys.executable, '-m', 'src.data.quality.extended_contracts',
           '--root', str(root), '--json', '--fail-on-gap',
           '--exemptions', str(ROOT / 'config' / 'extended_contract_exemptions.json')]
    try:
        proc = subprocess.run(cmd, cwd=str(ROOT), capture_output=True, text=True,
                              encoding='utf-8', errors='replace', timeout=600)
    except (OSError, subprocess.SubprocessError) as exc:  # 契约巡检失败不能反噬日更
        return False, f'契约巡检跳过（{type(exc).__name__}）'
    summary: dict[str, Any] = {}
    try:
        summary = (json.loads((proc.stdout or '').strip() or '{}')
                   .get('summary') or {})
    except (ValueError, AttributeError):
        summary = {}
    detail = (f'就绪 {summary.get("ready", 0)}/{summary.get("total", 0)}'
              f'（missing {summary.get("missing", 0)}'
              f' / partial {summary.get("partial", 0)}'
              f' / 已登记豁免 {summary.get("exempted", 0)}）')
    if not summary:
        return proc.returncode == 0, f'{detail} | rc={proc.returncode}'
    if int(summary.get('missing', 0) or 0) > 0:
        return False, f'{detail} | rc={proc.returncode}'
    if int(summary.get('partial', 0) or 0) > 0:
        return True, f'{WARNING_TAG}{detail} | partial 只告警（缺项按契约定性，不判致命）'
    return True, detail


def _mirror_snapshot_to_backup(path: Path, dst_root: Path | None = None) -> str:
    """把刚生成的快照增量镜像到备份仓，避免两仓对账误报「备份落后」。

    对账按两仓工作区逐文件比 SHA256，而快照每个交易日都会被重写；若不在生成后
    立即镜像，紧随其后的 ``backup_consistency`` 必然报落后。这里只 ``copy2`` 单个
    文件（只增不删），并持有 ``backup_lock`` 与 ``mirror_backup`` / ``finalize_commit``
    互斥，防止并发写同一备份仓。返回可读状态；失败只记提示，不影响快照步骤。
    """
    if not path.is_file():
        return '；快照文件不存在，未镜像'
    try:
        from tools.backup_lock import BackupBusy, acquire, release
        from tools.backup_root import BackupRootError, resolve_backup_root
        if dst_root is None:
            try:
                dst_root = resolve_backup_root()
            except BackupRootError as exc:
                return f'；备份仓不可用，未镜像（{exc}）'
        relative = path.relative_to(ROOT)
        target = dst_root / relative
        if (target.is_file()
                and target.stat().st_size == path.stat().st_size
                and target.stat().st_mtime == path.stat().st_mtime):
            return '；备份仓已是当日版本'
        try:
            lock = acquire('data_snapshot')
        except BackupBusy as exc:
            return f'；备份仓加锁失败，未镜像（{exc}）'
        if lock is None:
            return '；备份仓正被占用，未镜像'
        try:
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(path, target)
        finally:
            release(lock)
        return '；已镜像到备份仓'
    except (OSError, ValueError) as exc:
        return f'；镜像失败（{type(exc).__name__}: {exc}）'


def _step_data_snapshot(plan: _Plan) -> tuple[bool, str]:
    """数据资产快照（非致命）：每个交易日生成一次，失败只告警。

    只读 ``data/``、只写 ``docs/数据快照_auto.md``，并即时镜像到备份仓；
    已生成过同一交易日的快照则跳过重写，但仍做一次幂等镜像（上次可能因备份仓
    被占用而没同步）。
    """
    try:
        from src.data.trading_calendar import is_trading_day
        if not is_trading_day(plan.latest, plan.root):
            return _skip(f'{plan.latest} 非交易日，跳过')
        from tools.data_asset_snapshot import generate_snapshot
        path, rows, skipped = generate_snapshot(
            plan.root, as_of=plan.latest, skip_if_generated_on=plan.latest)
        note = (f'{plan.latest} 快照已生成，跳过' if skipped
                else f'{len(rows)} 张契约表 → {path.name}')
        return True, note + _mirror_snapshot_to_backup(path)
    except Exception as exc:  # noqa: BLE001 - 快照失败不能反噬日更
        return False, f'{type(exc).__name__}: {exc}'


def _step_datamap(plan: _Plan) -> tuple[bool, str]:
    """数据地图 / 文件地图刷新（非致命）：只写 ``docs/``，内容未变不落盘。

    ``plan.root`` 是列存根 ``data/local_store``，必须显式当 ``store_root`` 传；
    扫描结果为 0 或大幅缩水时 :func:`refresh` 抛错，该步报 fail 而不是静默写空图。
    """
    try:
        from tools.build_data_map import refresh
        changed, covered, total = refresh(store_root=plan.root)
        return True, f'覆盖 {covered}/{total}，写入 {changed} 个文件'
    except (OSError, ValueError, RuntimeError) as exc:  # 其余异常交 _run_steps 单步边界
        return False, f'{type(exc).__name__}: {exc}'


def _step_ui_rank_snapshot(plan: _Plan) -> tuple[bool, str]:
    """排行榜快照（非致命）：涨跌幅榜 / 成交额榜 / 自选的冷启动截面。

    只读 ``data/``、只写 ``work/cache/ui_rank_snapshot``（运行侧车数据，不入库、
    不进两仓对账）；失败只告警，页面下次首次加载会自行重建。
    """
    try:
        from src.ui.market_lists import rank_snapshot

        started = time.perf_counter()
        snap = rank_snapshot.build(plan.root, source='daily_update')
        seconds = time.perf_counter() - started
        if snap.state != rank_snapshot.STATE_REBUILT:
            return False, '扫描期间数据有写入，未发布快照（页面下次加载会重建）'
        return True, (f'{snap.rows.height} 行 / 交易日 {snap.trade_date} / '
                      f'耗时 {seconds:.1f}s → {rank_snapshot.cache_dir(plan.root)}')
    except Exception as exc:  # noqa: BLE001 - 快照失败不能反噬日更
        return False, f'{type(exc).__name__}: {exc}'


def _run_version(root: Path, changed) -> tuple[bool, str]:
    """记录数据版本，并给本次重建的派生表打「基于哪版数据」标记。

    只写 ``meta/data_version.json`` 与 ``meta/derived_versions.json``，不改数据、
    不触发任何重建或重跑；失败只告警，不影响日更结果。
    """
    try:
        from src.data.data_version import (
            audit_derived,
            format_audit_line,
            record_version,
            stamp_rebuilt,
        )
        record_version(root)
        stamped = stamp_rebuilt(root, changed)
        return True, f'{format_audit_line(audit_derived(root))} | 本次标记派生 {len(stamped)} 张'
    except Exception as exc:  # noqa: BLE001 - 标记失败不能反噬日更
        return False, f'{type(exc).__name__}: {exc}'


def _run_build(*, since: date | None, end: date | None,
               codes: set[str] | None, skip_factor_verify: bool = False,
               stale_plan: Path | None = None) -> int:
    cmd = [sys.executable, '-m', 'src.data.local_store', 'build']
    if codes:
        cmd += ['--codes', ','.join(sorted(codes))]
    elif since is not None:
        cmd += ['--since', since.isoformat()]
    else:
        cmd += ['--incremental']
    if end is not None:
        cmd += ['--max-date', end.isoformat()]
    if skip_factor_verify:
        cmd.append('--skip-factor-verify')
    env = {'QUANT_MANIFEST_HASH_CACHE': str(_manifest_facts_cache_path())}
    if stale_plan is not None:
        env['QUANT_STALE_PLAN'] = str(stale_plan)
    return _run_module(cmd, '本地构建', env_extra=env)


#: 构建前预扫的并发度：逐件只读源尾部 + 本地末行比对，判据不变，仅并发读。
BUILD_PRESCAN_WORKERS = 8


def _scan_build_targets(plan: _Plan) -> dict[str, Any]:
    """父进程一次性预扫全部源 ``.day``：判定 + 源文件指纹。

    结果既用于登记本轮预期写集合，也写成临时 JSON 传给构建子进程复用，
    省掉子进程重复扫 9,802 个源文件的 10-15s。
    """
    tdx_root = getattr(getattr(getattr(plan, 'config', None), 'data', None),
                       'tdx_data_path', None)
    if not tdx_root or not Path(tdx_root).is_dir():
        return {}
    from src.data.local_store.build import scan_targets  # noqa: PLC0415

    return scan_targets(
        Path(tdx_root), plan.store, data_type='all',
        codes=plan.codes, max_date=plan.latest,
        max_workers=BUILD_PRESCAN_WORKERS)


def _registered_rels(plan: _Plan, scans: dict[str, Any]) -> set[str]:
    """把预扫结果里判 stale 的标的映射成本轮预期写入的相对路径集合。"""
    rels: set[str] = set()
    for scan in scans.values():
        if not scan.stale:
            continue
        rel = plan.store.quote_path(scan.kind, scan.ts_code).relative_to(
            plan.root).as_posix()
        rels.add(rel)
        if not _quote_sidecar_ledger_only():
            rels.add(Path(rel).with_suffix('.manifest.json').as_posix())
    return rels


def _build_targets(plan: _Plan) -> set[str]:
    """本轮 build 会重写的行情件（与 ``build._target_is_stale`` 同一判定）。

    预期集合必须与构建写盘口径一致：源 ``.day`` 被重新同步后，即使末根日期
    没前进，只要末行内容变了，构建也会重写该件；只按日期推导会把这些正常
    刷新误报成「预期外改动」。在构建前一刻取当前覆盖度，避免计划时点与构建
    时点之间的采集写入造成口径差。
    """
    return _registered_rels(plan, _scan_build_targets(plan))


def _write_stale_plan(scans: dict[str, Any], max_date: date | None) -> Path | None:
    """把父进程预扫结果写成临时 JSON，返回路径（空结果返回 None）。"""
    if not scans:
        return None
    import tempfile  # noqa: PLC0415

    from src.data.local_store.build import dump_stale_plan  # noqa: PLC0415

    fd, name = tempfile.mkstemp(prefix='quant_stale_plan_', suffix='.json')
    os.close(fd)
    path = Path(name)
    try:
        dump_stale_plan(scans, path, max_date=max_date)
    except OSError:
        path.unlink(missing_ok=True)
        return None
    return path


# ----------------------------------------------------------------------
# 校验：逐件对 manifest + 汇总对账 + 预期差集
# ----------------------------------------------------------------------
def _path_key(path: Path | str) -> str | None:
    """把路径归一成纯字符串比较键（绝对化 + 大小写归一），不触盘。

    ``Path.resolve()`` 会逐段访问文件系统（实测单次约 4.5ms，杀软/冷缓存下更高），
    是 2026-12-09 manifest 对账 449s 的主要开销。这里用 ``os.path.abspath`` +
    ``os.path.normcase`` 复刻其在 Windows 上的相等判定（大小写不敏感、``..`` 归一），
    软链等需要触盘的差异由未命中时的旧 resolve 逻辑兜底。
    归一失败返回 ``None``，调用方据此回退旧逻辑。
    """
    try:
        return os.path.normcase(os.path.abspath(os.fspath(path)))
    except (OSError, ValueError):
        return None


def _declared_nodes(payload: Any, rel: str, root: Path,
                    base: Path | None = None,
                    target: Path | None = None) -> list[dict[str, Any]]:
    """递归找出所有声明了 ``rel`` 且带统计字段的节点。

    ``target`` 为 ``(root / rel).resolve()``，由调用方只算一次并逐层下传；
    旧写法在每个候选节点上重复 resolve 同一目标路径。
    """
    hits: list[dict[str, Any]] = []
    resolved_target = target if target is not None else (root / rel).resolve()
    if isinstance(payload, dict):
        node = payload
        local_base = base
        declared_dir = node.get('dir')
        if isinstance(declared_dir, str):
            local_base = root.joinpath(*[p for p in declared_dir.replace('\\', '/').split('/')
                                         if p and p not in ('data', 'local_store')])
        if any(key in node for key in STAT_KEYS):
            declared = node.get('path') or node.get('source_parquet')
            if isinstance(declared, str):
                text = declared.replace('\\', '/')
                if text.startswith(STORE_PREFIX + '/'):
                    text = text[len(STORE_PREFIX) + 1:]
                if not os.path.isabs(text):
                    for prefix in (root, local_base, root.parent):
                        if prefix is None:
                            continue
                        candidate = (prefix / text).resolve()
                        if candidate == resolved_target:
                            hits.append(node)
                            break
        for value in node.values():
            if isinstance(value, (dict, list)):
                hits.extend(_declared_nodes(value, rel, root, local_base, resolved_target))
    elif isinstance(payload, list):
        for item in payload:
            hits.extend(_declared_nodes(item, rel, root, base, resolved_target))
    return hits


def _manifest_candidates(path: Path) -> list[Path]:
    """列出可能登记 ``path`` 的 manifest，按查找优先级返回。

    层级：① 同级 sidecar ``<file>.manifest.json``；② 父目录 ``manifest.json``；
    ③ 祖父目录 ``manifest.json``；④ 同目录其它 ``*manifest*.json``（如
    ``meta/multi_asset/futures_manifest.json``）。逐层未命中才进入下一层。
    """
    candidates = [path.with_suffix('.manifest.json'),
                  path.parent / 'manifest.json',
                  path.parent.parent / 'manifest.json']
    try:
        candidates.extend(sorted(
            item for item in path.parent.iterdir()
            if item.is_file() and item not in candidates
            and 'manifest' in item.name.lower()))
    except OSError:
        pass
    return candidates


class _ManifestIndex:
    """一次解析的 manifest 声明路径索引，回写与对账共用同一份解析结果。

    键为 :func:`_path_key` 的纯字符串归一结果，替代逐件 ``Path.resolve()``。只收录
    词法归一后能与目标相等的声明；未命中（软链、绝对路径声明、归一失败等）一律回退
    :func:`_find_entry` 的 resolve 旧逻辑，因此判定语义与产物格式保持不变。
    索引缓存的是解析对象本身：回写在原对象上就地改统计字段后，对账读到的是同一份
    已更新内容，不必再次读盘解析。
    """

    def __init__(self, root: Path) -> None:
        self.root = root
        self._lock = threading.Lock()
        self._payloads: dict[str, tuple[str, Any]] = {}
        self._missing: set[str] = set()
        self._declared: dict[str, dict[str, dict[str, Any]]] = {}
        self._filename: dict[str, dict[str, dict[str, Any]]] = {}
        self._ready: set[str] = set()
        #: 同目录其它 manifest 清单，按 ``_path_key(parent)`` 缓存（单次运行内复用）
        self._siblings: dict[str, tuple[Path, ...]] = {}

    def _read(self, manifest: Path) -> tuple[str, Any] | None:
        key = _path_key(manifest)
        if key is None:
            return None
        with self._lock:
            if key in self._payloads:
                return self._payloads[key]
            if key in self._missing:
                return None
        if not manifest.is_file():
            with self._lock:
                self._missing.add(key)
            return None
        try:
            text = manifest.read_text(encoding='utf-8')
            payload = json.loads(text)
        except (OSError, ValueError):
            with self._lock:
                self._missing.add(key)
            return None
        with self._lock:
            self._payloads[key] = (text, payload)
        return text, payload

    def _build(self, manifest: Path, payload: Any) -> None:
        key = _path_key(manifest)
        if key is None:
            return
        declared: dict[str, dict[str, Any]] = {}
        filename: dict[str, dict[str, Any]] = {}
        self._walk_declared(payload, None, declared)
        if isinstance(payload, dict) and manifest.name == 'manifest.json':
            files = payload.get('files')
            if isinstance(files, dict):
                for name, node in files.items():
                    if isinstance(node, dict) and any(
                            field in node for field in STAT_KEYS):
                        candidate = _path_key(manifest.parent / name)
                        if candidate is not None:
                            filename.setdefault(candidate, node)
        with self._lock:
            self._declared[key] = declared
            self._filename[key] = filename
            self._ready.add(key)

    def _declared_keys(self, node: dict[str, Any],
                       base: Path | None) -> list[str]:
        """一个节点可被哪几个词法归一路径命中（与 _declared_nodes 口诀一致）。"""
        if not any(name in node for name in STAT_KEYS):
            return []
        declared_path = node.get('path') or node.get('source_parquet')
        if not isinstance(declared_path, str):
            return []
        text = declared_path.replace('\\', '/')
        if text.startswith(STORE_PREFIX + '/'):
            text = text[len(STORE_PREFIX) + 1:]
        if os.path.isabs(text):
            return []
        keys: list[str] = []
        for prefix in (self.root, base, self.root.parent):
            if prefix is None:
                continue
            candidate = _path_key(prefix / text)
            if candidate is not None:
                keys.append(candidate)
        return keys

    def _walk_declared(self, value: Any, base: Path | None,
                       declared: dict[str, dict[str, Any]]) -> None:
        """递归登记声明路径，顺序与 _declared_nodes 一致（setdefault 保留首个）。"""
        if isinstance(value, dict):
            local_base = base
            declared_dir = value.get('dir')
            if isinstance(declared_dir, str):
                local_base = self.root.joinpath(*[
                    part for part in declared_dir.replace('\\', '/').split('/')
                    if part and part not in ('data', 'local_store')])
            for declared_key in self._declared_keys(value, local_base):
                declared.setdefault(declared_key, value)
            for child in value.values():
                if isinstance(child, (dict, list)):
                    self._walk_declared(child, local_base, declared)
        elif isinstance(value, list):
            for item in value:
                self._walk_declared(item, base, declared)

    def get(self, manifest: Path) -> tuple[str, Any] | None:
        """返回 ``(原文, 解析对象)``并确保索引已建；不存在/不可解析返回 ``None``。"""
        loaded = self._read(manifest)
        if loaded is None:
            return None
        key = _path_key(manifest)
        if key is not None:
            with self._lock:
                ready = key in self._ready
            if not ready:
                self._build(manifest, loaded[1])
        return loaded

    def preload(self, manifests: Iterable[Path], workers: int = 1) -> None:
        """并行预读并建索引；重复路径只处理一次。"""
        _parallel_map(self.get, list(dict.fromkeys(manifests)), workers)

    def invalidate(self, manifest: Path) -> None:
        """manifest 被外部整份重写后丢弃缓存，下次访问重新读盘。"""
        key = _path_key(manifest)
        if key is None:
            return
        parent_key = _path_key(manifest.parent)
        with self._lock:
            self._payloads.pop(key, None)
            self._missing.discard(key)
            self._declared.pop(key, None)
            self._filename.pop(key, None)
            self._ready.discard(key)
            if parent_key is not None:
                self._siblings.pop(parent_key, None)

    def _node(self, manifest: Path, target_key: str) -> dict[str, Any] | None:
        """在单个 manifest 的索引里查目标路径；未命中返回 ``None``。"""
        key = _path_key(manifest)
        if key is None or self.get(manifest) is None:
            return None
        node = (self._declared.get(key) or {}).get(target_key)
        if node is not None:
            return node
        if manifest.name == 'manifest.json':
            return (self._filename.get(key) or {}).get(target_key)
        return None

    def _sibling_manifests(self, path: Path) -> list[Path]:
        """同目录其它 ``*manifest*.json``（排序），按目录缓存。

        缓存只存目录级清单（排除 ``manifest.json``），当前文件的 sidecar 在返回时
        剔除，保证与 :func:`_manifest_candidates` 的候选集合一致。只对文件名含
        ``manifest`` 的目录项建候选并用 ``os.scandir`` 的目录项元数据判文件，避免
        对目录内全部产物逐条 ``is_file()``（行情目录可达数千条）。
        缓存只在本次索引对象内复用，不跨运行；目录内 manifest 新增或重写后由
        :meth:`invalidate` 清掉对应目录的缓存。
        """
        parent = path.parent
        parent_key = _path_key(parent)
        siblings: tuple[Path, ...] | None = None
        if parent_key is not None:
            with self._lock:
                siblings = self._siblings.get(parent_key)
        if siblings is None:
            names: list[str] = []
            try:
                with os.scandir(parent) as entries:
                    for entry in entries:
                        lowered = entry.name.lower()
                        if 'manifest' not in lowered or lowered == 'manifest.json':
                            continue
                        if not entry.is_file():
                            continue
                        names.append(entry.name)
            except OSError:
                names = []
            siblings = tuple(sorted(parent / name for name in names))
            if parent_key is not None:
                with self._lock:
                    self._siblings[parent_key] = siblings
        sidecar = path.with_suffix('.manifest.json').name.lower()
        return [item for item in siblings if item.name.lower() != sidecar]

    def find(self, rel: str) -> dict[str, Any] | None:
        """找声明 ``rel`` 的登记节点。

        先只查两个固定候选（sidecar → 父目录 ``manifest.json``），全走 O(1) 字典命中；
        两级都未命中才展开祖父目录与同目录其它 manifest。候选语义与
        :func:`_manifest_candidates` 的完整列表一致，只是把逐目录扫描推迟到必要场景。
        """
        path = self.root / rel
        target_key = _path_key(path)
        if target_key is not None:
            node = self._node(path.with_suffix('.manifest.json'), target_key)
            if node is not None:
                return node
            node = self._node(path.parent / 'manifest.json', target_key)
            if node is not None:
                return node
            node = self._node(path.parent.parent / 'manifest.json', target_key)
            if node is not None:
                return node
            for manifest in self._sibling_manifests(path):
                node = self._node(manifest, target_key)
                if node is not None:
                    return node
        # 词法归一未命中：回退 resolve 旧逻辑（软链等触盘差异仍保持旧语义）。
        return _find_entry(self.root, rel)


def _find_entry(root: Path, rel: str,
                index: _ManifestIndex | None = None) -> dict[str, Any] | None:
    """找声明该文件的登记节点：sidecar → 父目录 → 祖父目录 → 同目录其它 manifest。

    给出 ``index`` 时走词法归一索引；索引未命中自动回退本函数的 resolve 旧逻辑，
    保证带索引与不带索引的结果逐项一致。
    """
    if index is not None:
        return index.find(rel)
    path = root / rel
    resolved_target = path.resolve()
    for manifest in _manifest_candidates(path):
        if not manifest.is_file():
            continue
        try:
            payload = json.loads(manifest.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            continue
        nodes = _declared_nodes(payload, rel, root, target=resolved_target)
        if not nodes and manifest.name == 'manifest.json':
            # 同目录以文件名为键的写法：{"files": {"a.parquet": {...}}}
            files = payload.get('files') if isinstance(payload, dict) else None
            if isinstance(files, dict):
                node = files.get(path.name)
                if isinstance(node, dict) and any(key in node for key in STAT_KEYS):
                    nodes = [node]
        if nodes:
            return nodes[0]
    return None


def _changed_data_facts(root: Path, changed: dict[str, int],
                        cache: FactsCache | None = None) -> dict[str, dict[str, Any]]:
    """对本次变更的数据件只算一次事实，供回写 / 对账 / 摘要复用（每件省 2 次 stat）。"""
    facts: dict[str, dict[str, Any]] = {}
    for rel in sorted(changed):
        if not rel.endswith(DATA_SUFFIXES) or rel.endswith('.manifest.json'):
            continue
        path = root / rel
        if path.is_file():
            facts[rel] = file_facts(path, cache)
    return facts


def _parallel_map(func: Callable[[Any], Any], items: Sequence[Any],
                  workers: int) -> list[Any]:
    """按 ``workers`` 受控并行执行 ``func``，结果顺序与 ``items`` 一致。

    ``workers <= 1`` 直接串行（保留旧行为与可复现性）；否则用线程池 ``map``，
    结果按输入顺序取回、首个异常按输入顺序抛出，不会因并行吞掉失败件。瓶颈是
    9k+ 件小 JSON 的独立读写，各件互不依赖，属 I/O 限制，线程即可迭加等待时间。
    """
    if workers <= 1 or len(items) <= 1:
        return [func(item) for item in items]
    with ThreadPoolExecutor(max_workers=workers,
                            thread_name_prefix='manifest') as pool:
        return list(pool.map(func, items))


def _refresh(root: Path, changed: dict[str, int],
             cache: FactsCache | None = None,
             facts: dict[str, dict[str, Any]] | None = None,
             workers: int = 1,
             index: _ManifestIndex | None = None) -> int:
    """把本次改动件按磁盘实测回写进各自的 manifest（sidecar 优先，其次目录级）。

    回写按目标 manifest 分组，组间写的是不同文件，可安全并行；同组的多件仍由
    单个 ``refresh_manifest_files`` 串行处理，不会并发写同一个 manifest。
    给出 ``index`` 时复用其已解析的对象（不再逐件读盘解析），回写就地更新同一份
    对象，后继对账直接读到更新后的内容。
    """
    grouped: dict[str, list[str]] = {}
    ledger_only = _quote_sidecar_ledger_only()
    for rel in sorted(changed):
        if not rel.startswith('quotes/') or not rel.endswith('.parquet'):
            continue
        # ``ledger`` 模式下行情逐件侧车整体停写（记账改由 kind 台账承接）。
        if ledger_only and _is_quote_side_rel(rel):
            continue
        # 侧车存在性不在这里逐件 stat：10k+ 件串行 is_file 实测约 5s（2026-12-11），
        # 改由 ``_refresh_one`` 在并行池里判，缺失的侧车照旧返回 0，语义不变。
        side_rel = Path(rel).with_suffix('.manifest.json').as_posix()
        grouped.setdefault(side_rel, []).append(rel)
    for rel in sorted(changed):
        # factors/ 与 meta/ 同为目录级 manifest：因子面板增量（factor_panel）写在 factors/，
        # 2026-11-20 起因未回写目录 manifest，回写校验报 rows/bytes/sha256 不符、门禁致命失败。
        # 后缀按 DATA_SUFFIXES 全收（不只 parquet）：对账核的就是这些后缀，
        # 只回写 parquet 会让 CSV 条目停在旧值（2026-12-28 treasury 10Y CSV
        # rows 5491/磁盘 5496 判致命失败）。未登记的 CSV 由回写函数静默跳过。
        if not rel.startswith(('meta/', 'factors/')) or not rel.endswith(DATA_SUFFIXES):
            continue
        parent_rel = (Path(rel).parent / 'manifest.json').as_posix()
        if (root / parent_rel).is_file():
            grouped.setdefault(parent_rel, []).append(rel)
    if 'meta/daily_index.parquet' in changed:
        grouped['meta/daily_index.manifest.json'] = ['meta/daily_index.parquet']

    def _refresh_one(item: tuple[str, list[str]]) -> int:
        manifest_rel, files = item
        manifest = root / manifest_rel
        # 存在性交给索引/``refresh_manifest_files`` 各判一次即可：缺失的侧车两边
        # 都按「无登记可回写」返回 0，这里再 stat 一遍纯属重复（10k+ 件时约 3s）。
        loaded = index.get(manifest) if index is not None else None
        if loaded is not None:
            return len(refresh_manifest_files(
                manifest, root, [root / name for name in files],
                facts_cache=cache, facts=facts, preloaded=loaded))
        return len(refresh_manifest_files(
            manifest, root, [root / name for name in files],
            facts_cache=cache, facts=facts))

    # 固定按 manifest 路径排序后再分发：结果值与串行逐组累加完全一致。
    counts = _parallel_map(_refresh_one, sorted(grouped.items()), workers)
    refreshed = sum(counts)
    if 'factors/manifest.json' in grouped:
        # 因子面板在目录 manifest 生成之后追加当日截面（同时改写自己的 manifest），
        # 只回写单件条目会让 totals 与 sidecar 的 sha256 双双落后（2026-12-01/12-02
        # 实测致命失败）。交给 factors 目录 manifest 的唯一产者整份重算。
        from src.data.factors_manifest import write_factors_manifest  # noqa: PLC0415
        write_factors_manifest(root)
        if index is not None:
            # 整份重写绕过了索引里的对象，丢弃缓存让对账重新读盘。
            index.invalidate(root / 'factors' / 'manifest.json')
    return refreshed


def _register_missing_entries(root: Path, facts: dict[str, dict[str, Any]],
                              index: _ManifestIndex) -> int:
    """把本次写盘新增、目录 manifest 尚无条目的实体表按实测补登（只追加）。

    处理范围限 ``meta/`` / ``factors/`` 的 parquet：行情件按侧车逐件登记，往
    ``quotes/`` 总账补散条目会破坏其目录级汇总口径；CSV / JSON 是审计与台账件，
    不是数据集。目标取同目录 ``manifest.json`` → 上级目录 ``manifest.json``，
    两处都没有时保持原有的「未登记」告警，不凭空造 manifest。
    """
    grouped: dict[Path, list[Path]] = {}
    for rel in sorted(facts):
        if not rel.endswith('.parquet') or not rel.startswith(('meta/', 'factors/')):
            continue
        path = root / rel
        for directory in (path.parent, path.parent.parent):
            candidate = directory / 'manifest.json'
            if candidate.is_file():
                grouped.setdefault(candidate, []).append(path)
                break
    added = 0
    for manifest, paths in sorted(grouped.items()):
        loaded = index.get(manifest)
        new = register_manifest_files(manifest, root, paths,
                                      facts=facts, preloaded=loaded)
        if not new:
            continue
        # 补登改写了 manifest，丢弃索引缓存，让对账读到更新后的内容。
        index.invalidate(manifest)
        for rel in new:
            logger.info('[daily] manifest 补登缺失条目：{}', rel)
        added += len(new)
    return added


def _summary_problems(root: Path) -> list[str]:
    """同级 manifest 汇总字段对账（只核自洽：分块求和 == 合计）。"""
    problems: list[str] = []
    quotes = root / 'quotes' / 'manifest.json'
    if quotes.is_file():
        try:
            payload = json.loads(quotes.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            payload = {}
        for kind, block in (payload.get('universe') or {}).items():
            detail = block.get('markets_detail') or {}
            if not isinstance(detail, dict) or not detail:
                continue
            for field in ('files', 'rows', 'bytes'):
                if field not in block:
                    continue
                total = sum(int(item.get(field) or 0) for item in detail.values())
                if total != int(block.get(field) or 0):
                    problems.append(
                        f'quotes/manifest.json universe.{kind}.{field} 分块和 {total} '
                        f'!= 合计 {block.get(field)}')
    factors = root / 'factors' / 'manifest.json'
    if factors.is_file():
        try:
            payload = json.loads(factors.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            payload = {}
        totals = payload.get('totals') if isinstance(payload, dict) else None
        if isinstance(totals, dict):
            entries = {name: item for name, item in (payload.get('files') or {}).items()
                       if isinstance(item, dict)}
            tables = {name: item for name, item in entries.items()
                      if item.get('kind') == 'parquet'
                      or str(name).lower().endswith('.parquet')}
            for field in ('rows', 'bytes'):
                if field in totals and sum(int(item.get(field) or 0) for item in tables.values()) != int(totals[field]):
                    problems.append(
                        f'factors/manifest.json totals.{field} 与 parquet 条目求和不符')
            for field, expected in (('parquet_files', len(tables)),
                                    ('other_files', len(entries) - len(tables))):
                if field in totals and int(totals[field] or 0) != expected:
                    problems.append(
                        f'factors/manifest.json totals.{field} 与条目数不符')
    return problems


def _verify(root: Path, changed: dict[str, int], expected: set[str],
            before: dict[tuple[str, str], dict[str, Any]],
            after: dict[tuple[str, str], dict[str, Any]],
            cache: FactsCache | None = None,
            facts: dict[str, dict[str, Any]] | None = None,
            workers: int = 1,
            index: _ManifestIndex | None = None,
            missing: Sequence[str] = ()) -> dict[str, Any]:
    """逐件核对 manifest 登记值与磁盘实测；``workers`` > 1 时受控并行。

    每件只读自己的 sidecar / 目录 manifest 与磁盘事实，件间互不依赖，可并行；
    ``_find_entry`` 与比较都是只读，共享的 ``FactsCache`` 已加锁。结果按 ``rel``
    排序聚合（``_parallel_map`` 保序），失败件逐件进 ``mismatches`` / ``unregistered``，
    与串行逐项一致。给出 ``index`` 时复用回写阶段的解析结果（含就地更新后的统计值），
    未命中仍回退旧 resolve 逻辑。
    """
    known = facts or {}
    ledger_only = _quote_sidecar_ledger_only()
    data_rels = [rel for rel in sorted(changed)
                 if rel.endswith(DATA_SUFFIXES) and not rel.endswith('.manifest.json')]

    def _verify_one(rel: str) -> tuple[str, bool, list[str], str, str]:
        """返回 ``(rel, 已登记, 不符项, 事实来源, 台账与侧车冲突)``。

        行情件优先读 kind 台账（切换 ``ledger`` 后新日期没有逐件侧车）；
        台账未登记才回退逐件侧车/目录 manifest，来源一并返回供汇总。
        """
        source = 'sidecar'
        node = None
        conflict = ''
        if _is_quote_side_rel(rel):
            node = _quote_ledger_node(root, rel)
            if node is not None:
                source = 'ledger'
                side = _find_entry(root, rel, index)
                if side is not None and _quote_sidecar_fresh(root, rel):
                    stale = [key for key in STAT_KEYS
                             if key in side and key in node and side[key] != node[key]]
                    if stale:
                        conflict = (f'{rel}:'
                                    + ','.join(f'{key}(ledger={node[key]} sidecar={side[key]})'
                                               for key in stale))
        if node is None:
            node = _find_entry(root, rel, index)
            if node is not None and not _is_quote_side_rel(rel):
                source = 'manifest'
        if node is None:
            return rel, False, [], source, conflict
        if rel in known:
            data_facts = known[rel]
        else:
            data_facts = file_facts(root / rel, cache)
        found = [f'{rel}:{key}(manifest={node[key]} disk={data_facts[key]})'
                 for key in STAT_KEYS
                 if key in node and node[key] != data_facts[key]]
        return rel, True, found, source, conflict

    mismatches: list[str] = []
    unregistered: list[str] = []
    conflicts: list[str] = []
    sources: dict[str, int] = {}
    checked = 0
    for rel, registered, found, source, conflict in _parallel_map(
            _verify_one, data_rels, workers):
        if conflict:
            conflicts.append(conflict)
        if not registered:
            unregistered.append(rel)
            continue
        checked += 1
        sources[source] = sources.get(source, 0) + 1
        mismatches.extend(found)
    if conflicts:
        logger.warning(
            '[daily] kind 台账与逐件侧车不一致 {} 件，以台账为准：{}',
            len(conflicts), conflicts[0])
    # ledger 模式下行情件既无台账又无侧车＝读侧无事实来源，属真故障，必须显式报错；
    # sidecar 模式保持既有「未登记」告警语义，不加严门禁。
    orphans = [rel for rel in unregistered
               if ledger_only and _is_quote_side_rel(rel)]
    unexpected = sorted(
        rel for rel in changed
        if rel not in expected and not rel.startswith(SIDE_PREFIXES)
        # kind 台账是派生记账（每 kind 一份 JSON），由 build / manifest 步写，
        # 不进逐件对账；不排除会被判「预期外改动」。
        and not _is_quote_kind_ledger(rel))
    added = deleted = 0
    for pair in set(before) | set(after):
        old = int((before.get(pair) or {}).get('rows') or 0)
        new = int((after.get(pair) or {}).get('rows') or 0)
        added += max(0, new - old)
        deleted += max(0, old - new)
    summary_problems = _summary_problems(root)
    missing_expected = sorted(set(missing))
    problems = (mismatches + [f'预期外改动 {rel}' for rel in unexpected]
                + [f'期望写入缺失 {rel}' for rel in missing_expected]
                + [f'台账与逐件侧车双双缺失 {rel}' for rel in orphans]
                + summary_problems)
    return {
        'added': added, 'deleted': deleted, 'problems': problems,
        'unregistered': unregistered, 'unexpected': unexpected,
        'expected_missing': missing_expected,
        'checked': checked,
        'failed': len({item.split(':')[0] for item in mismatches}),
        'mismatches': mismatches,
        'summary_problems': summary_problems,
        # 事实来源分布（ledger / sidecar / manifest）与台账-侧车冲突计数，
        # 供切换 ledger 前后核对「读侧已不再依赖逐件侧车」。
        'fact_sources': sources,
        'ledger_sidecar_conflicts': len(conflicts),
        'orphan_quotes': orphans,
    }


# ----------------------------------------------------------------------
# 主流程
# ----------------------------------------------------------------------
#: 非致命步骤里「命中即待人工查看」的告警步：状态记 warning 而非 failed。
#: ``todo_scan`` 命中疑似 A 类是可读的待办增量，不是流程故障（2026-12-13 归位）。
#: ``mirror_sync`` 的去噪由工具侧分档完成：非压实日的派生物跳过记 ``deferred`` 并返回
#: ok，只有原始件/git 差异与压实日失败才进 warning 通道（2026-12-29 D 方案）。
WARNING_STEP_KEYS = frozenset({'ledger_gate', 'backup_consistency', 'mirror_sync',
                               'exchange_holiday_probe', 'todo_scan',
                               'live_reconcile', 'backup_gate_artifacts',
                               'market_probe'})
#: 行情族两步：仅「末日落后目标（源端晚发布）」记 ``source_lag``，其余失败仍是真故障。
SOURCE_LAG_STEP_KEYS = frozenset({'build', 'fund_quote'})
#: 读行情末日的下游步骤：``source_lag`` 时它们的失败只算 amber，并注明基于 T-1 行情。
STALE_DOWNSTREAM_KEYS = frozenset({'breadth', 'breadth_ma', 'state_vector',
                                   'valuation', 'factor_panel'})
#: 就绪预检未通过时额外按「基于 T-1 行情」记 amber 的读行情下游（补上涨跌停与停复牌）；
#: 只在预检开关开启且确实跳过 TDX 步骤时生效，不改变默认 source_lag 分类。
PREFLIGHT_STALE_DOWNSTREAM_KEYS = frozenset({'limit_daily', 'suspension'})
#: ``source_lag`` 的重试提示：表达「源端晚发布」而非「不覆盖」。critical 步命中时
#: 仍按 failed 计、退出码非 0；只有非 critical 下游才降级为 warning。
SOURCE_LAG_RETRY_HINT = '源端当日数据滞后（多为 T+1 发布），建议稍后重跑'
#: 步骤「本轮未执行」标记：``_skip()`` 把前缀贴在 detail 上，``_run_steps`` 据此记
#: ``skipped``；未运行/跳过不得混进 ``ok``，也不得与 ``source_lag``（源端滞后）或
#: 真失败混为一谈。前缀在记 outcome 前剥掉，控制台与状态卡看到的仍是原明细。
SKIP_TAG = '[unrun] '
#: 预检未就绪而本轮不执行的步骤 category：与 ``_skip()`` 同归 ``skipped``（不冒充成功，
#: 也不算 source_lag / 真故障），仅用 category 区分「为什么没跑」。
PRECHECK_SKIP_CATEGORY = 'precheck_not_ready'
#: 步骤「执行通过但有告警」标记：``_step_quality_gate`` 只有 ``warning`` 级违规时用，
#: ``_run_steps`` 据此记 ``warning`` 终态（不进 failed、不改退出码）。
WARNING_TAG = '[warn] '
WARNING_CATEGORY = 'quality_warning'
#: 步骤「外部依赖缺失」：与 ``_skip()`` 的正常跳过、``precheck_not_ready`` 的通达信
#: 未落地、``source_lag`` 的源端滞后都不同——它表达「运行环境缺件，该步根本没跑」，
#: 必须计入失败（critical 步）或告警（非 critical 步），不得静默当跳过。
#: 也不同于研究入口的 ``requires_data``（数据不足属正常业务终态、退出码 3、不编数）。
DEPENDENCY_MISSING_PREFIX = '依赖缺失·该步未执行'
DEPENDENCY_MISSING_CATEGORY = 'dependency_missing'

#: 可并行的「中段只读池」：manifest 回写完成之后、backup 之前的一段。
#: 收录判据：只读 data/ 或只写各自独占的侧车（``meta/clean``、``docs/``），两两不共享
#: 写目标，故可并发。刻意排除五类：
#: 1. ``version`` / ``ui_rank_snapshot``——后者判据读 ``meta/data_version.json``，必须排在
#:    version 之后（串行绑定），并行会读到旧签名、页面首次加载再重建一次；
#: 2. ``backup_consistency``——它比对 data/ 与备份仓，必须看到池内 ``clean_set`` 落盘后
#:    的最终状态，否则同一份数据会随机报「备份侧缺失」；
#: 3. ``dataset_health``——它在 ``backup_consistency`` 之后单步成段（同类只读闸门但位置
#:    不连续），本就不进池；写 artifacts/ 的判据也不该与数据写入步重叠；
#: 4. ``backup`` 及其后的汇合点——备份/镜像/门禁的先后是硬约束，永不入池；
#: 5. 全部联网步——单连接串行，只与本地段整体错峰，绝不并发。
MID_READONLY_POOL = frozenset({
    'clean_set', 'freshness', 'd7_history', 'dataset_admission',
    'extended_contracts', 'data_snapshot', 'datamap',
})

#: 可并行的「尾段只读池」：gate 与门禁产物补备之后的只读收尾闸门，全部只读 data/
#: （``double_run`` 只写隔离临时目录），零写冲突。
TAIL_READONLY_POOL = frozenset({
    'live_reconcile', 'verdict_gate', 'table_invariants', 'double_run',
    'reconcile', 'ledger_gate', 'todo_scan', 'calendar_coverage',
    'exchange_holiday_probe',
})

#: 步骤 → 是否属并行池（其余一律串行，与历史逐字一致）。
STEP_PARALLEL_POOLS = MID_READONLY_POOL | TAIL_READONLY_POOL

#: 池内「IO 重」步骤：彼此互斥（同一时刻只跑一个），但仍与轻 IO 步并发。
#: 依据 2026-12-28 实测（同一 13 步集、jobs=4，池内耗时 / 独占耗时）：
#: ``clean_set`` 112.4 / 62.0 s、``datamap`` 68.8 / 21.3 s、``double_run`` 71.8 / 50.5 s——
#: 同段多个全盘扫描并发时互把对方拖慢 1.4~3.2 倍，而段耗时由最长的那个决定，并发
#: 收益被互相拖慢吃掉。故只把这三个重步串起来，轻 IO 步照旧并行、与它们错峰重叠。
#: 2026-12-28 补入同日实测的同类 IO 争抢步：``freshness``（47 表新鲜度扫描，复跑放大
#: 2.5×）与 ``manifest``（全量 walk + 10k+ 侧车回写，与 clean_set/datamap 读写同一批
#: 文件，重叠会把 268 s 拖到 400 s 级）。``manifest`` 当前是串行步（不在任何并行池
#: 内），登记在此是防日后入池时与重步重叠；轻 IO 步仍可与它们错峰并发。
HEAVY_IO_STEPS = frozenset({'clean_set', 'datamap', 'double_run', 'freshness', 'manifest'})

#: 组目录 manifest 的写者步骤 → 加进程间互斥的共享文件（相对 store 根）。
#: 这些写者是「读-改-写」同一份目录 manifest，并行段一旦纳入其中任一步骤，
#: 无锁就会互相整段覆盖；锁在步骤外圈整段持有，与写者在子进程内何时落盘无关。
STEP_SHARED_MANIFEST_LOCKS: dict[str, tuple[str, ...]] = {
    'breadth': ('meta/breadth/manifest.json',),
    'breadth_ma': ('meta/breadth/manifest.json',),
    'state_vector': ('meta/breadth/manifest.json',),
    'pool': ('meta/multi_asset/manifest.json',),
    'etf_share': ('meta/multi_asset/manifest.json',),
    'futures': ('meta/multi_asset/manifest.json',),
    'etf_fee_monthly': ('meta/multi_asset/manifest.json',),
    'macro': ('meta/macro/manifest.json',),
    'treasury_10y_weekly': ('meta/macro/manifest.json',),
    'credit_curve_weekly': ('meta/macro/manifest.json',),
    'cn_bond_weekly': ('meta/macro/manifest.json',),
    'index_valuation': ('meta/index_valuation/manifest.json',),
    'fundflow_valuation': ('meta/index_valuation/manifest.json',),
    'calendar_monthly': ('meta/trading_calendar/manifest.json',),
    'session_ledger_monthly': ('meta/trading_calendar/manifest.json',),
    'code_table': ('meta/manifest.json',),
    'new_share_weekly': ('meta/manifest.json',),
}

#: 步骤 → 缺件即不执行的可选 SDK（模块名）。只登记真正必需且当前会被吞掉的依赖：
#: 这些步把子进程/子模块的 ImportError 收敛成空数据或跳过，等于静默少跑。
#: 依据：``tools/fetch_futures_daily.py``（模块级 import tushare）、
#: ``tools/fetch_margin_detail.py``、``tools/refresh_etf_share_daily.py``、
#: ``tools/build_new_share.py``（tushare）、``tools/build_credit_yield_curve.py``（akshare）。
STEP_REQUIRED_MODULES: dict[str, tuple[str, ...]] = {
    'futures': ('tushare',),
    'margin': ('tushare',),
    'etf_share': ('tushare',),
    'new_share_weekly': ('tushare',),
    'credit_curve_weekly': ('akshare',),
}

#: 步骤 → 该步读取的关键数据表/目录（相对 ``data/local_store``）。缺失时该步只能
#: 空跑（如质量闸门扫 0 只），按「依赖缺失」显式报出，不再只留一句笼统失败。
STEP_REQUIRED_TABLES: dict[str, tuple[str, ...]] = {
    'quality_gate': ('quotes/stock',),
}


@cache
def _module_available(module: str) -> bool:
    """可选 SDK 是否可导入（只查 spec，不执行模块级代码、不拉起网络栈）。"""
    try:
        return importlib.util.find_spec(module) is not None
    except (ImportError, ValueError):
        return False


def _dependency_gaps(key: str, root: Path | None) -> list[str]:
    """该步的外部依赖缺口（SDK 未安装 / 关键表缺失）；无缺口返回空列表。

    模块检查不看 ``root``；表检查只在给了 ``root`` 时做（测试与无 store 的调用
    不因目录不存在误判）。两类都只做一次性存在性判断，不读表内容。
    """
    gaps = [f'未安装 {module}' for module in STEP_REQUIRED_MODULES.get(key, ())
            if not _module_available(module)]
    if root is not None:
        gaps.extend(f'关键数据表缺失 {rel}' for rel in STEP_REQUIRED_TABLES.get(key, ())
                    if not (Path(root) / rel).exists())
    return gaps


def _skip(detail: str) -> tuple[bool, str]:
    """步骤本轮未执行（跳过/未允许联网/未到期/已对齐）但仍不算故障。"""
    return True, f'{SKIP_TAG}{detail}'


def _source_lag_reason(key: str, detail: str) -> str | None:
    """失败是否属「外部源未发布（末日 < 目标交易日）」。

    只认两类可直接归因的外部源滞后：通达信日结未落地、``daily_index`` / 基金行情
    末日落后目标。子进程 rc≠0、异常、写盘失败、表缺失一律不命中，仍按真故障处理。
    """
    text = detail or ''
    if key == 'build':
        if '通达信数据未落地' in text:
            return '通达信日结未落地'
        match = re.search(
            r'daily_index 末日 (\d{4}-\d{2}-\d{2}) != 最近交易日 (\d{4}-\d{2}-\d{2})',
            text)
        if match and match.group(1) < match.group(2):
            return f'行情末日 {match.group(1)} 落后目标 {match.group(2)}'
        return None
    if key == 'fund_quote':
        match = re.search(
            r'末日 \S+→(\d{4}-\d{2}-\d{2}) \| 目标 (\d{4}-\d{2}-\d{2}) \|.*\brc=0\b',
            text)
        if match and match.group(1) < match.group(2):
            return f'基金行情末日 {match.group(1)} 落后目标 {match.group(2)}'
        return None
    return None


@dataclass(frozen=True)
class _StepOutcome:
    key: str
    name: str
    critical: bool
    ok: bool
    detail: str
    seconds: float
    category: str = ''
    skipped: bool = False
    traceback: str = ''
    # 分段观测：起止时刻、子进程退出码、本步派生的子进程次数与耗时（外部请求代理指标）、
    # 从 detail 抽出的量化产出。默认值让既有构造方式（位置参数 9 个）保持可用。
    started_at: str = ''
    ended_at: str = ''
    rc: int | None = None
    calls: int = 0
    call_seconds: float = 0.0
    counts: dict[str, int] = field(default_factory=dict)

    @property
    def status(self) -> str:
        """步骤状态：ok / skipped / warning / failed。

        ``skipped`` 是「本轮没跑」的独立终态（参数跳过、未允许联网、未到期、已对齐、
        预检未就绪），不得冒充成功；``source_lag``（源端晚发布）只有**非** critical
        步才降级为 warning，critical 步仍记 failed 并以非 0 退出（「今天没跑完」不能
        伪装成成功）。跳过原因看 ``category``（如 ``precheck_not_ready``）。

        ``dependency_missing``（外部依赖缺失、该步未执行）按 critical 归 failed 或
        warning，绝不归 skipped；``quality_warning``（执行通过但只有 warning 级违规）
        记 warning，不进 failed、不改退出码。
        """
        if self.ok and self.skipped:
            return 'skipped'
        if self.ok and self.category == WARNING_CATEGORY:
            return 'warning'
        if self.ok:
            return 'ok'
        if self.category == DEPENDENCY_MISSING_CATEGORY:
            return 'failed' if self.critical else 'warning'
        if self.category == 'source_lag':
            # critical 步命中源端滞后 = 该致命步骤本轮未达成目标，必须非 0 退出；
            # 只有非 critical 的读行情下游才允许记 amber。
            return 'failed' if self.critical else 'warning'
        if not self.critical and self.key in WARNING_STEP_KEYS:
            return 'warning'
        return 'failed'


def _step_exit_code(detail: str) -> int | None:
    """从步骤明细里取子进程退出码（``rc=N``）；无子进程的判据失败返回 None。"""
    match = re.search(r'\brc=(-?\d+)\b', detail or '')
    return int(match.group(1)) if match else None


#: 分段历史里明细只留首行、且不超过该长度（够看「失败摘要」，不撑爆一行 JSONL）。
DETAIL_LINE_MAX_CHARS = 200

#: 从明细里抽量化产出的白名单：键 → 正则（第一条命中为准）。只抽能跨轮比较的数字，
#: 用于区分「慢是因为数据多」与「卡在外部请求」；抽不到就不记，不写占位值。
_DETAIL_COUNT_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ('files', re.compile(r'变更 (\d[\d,]*) 件')),
    ('diffs', re.compile(r'差异 (\d[\d,]*) 件')),
    ('rows', re.compile(r'(\d[\d,]*) 行')),
    ('written', re.compile(r'写入 (\d[\d,]*) 个文件')),
    ('covered', re.compile(r'覆盖 (\d[\d,]*)/\d[\d,]*')),
    ('total', re.compile(r'覆盖 \d[\d,]*/(\d[\d,]*)')),
    ('rows_written', re.compile(r'回写 (\d[\d,]*) 条')),
    ('missing', re.compile(r'缺失 (\d[\d,]*)')),
    ('codes', re.compile(r'(\d[\d,]*) 只')),
)


def _detail_line(detail: str, limit: int = DETAIL_LINE_MAX_CHARS) -> str:
    """明细压成一行（只取首行并截断），供事件与分段历史保留「失败摘要一行」。"""
    lines = (detail or '').strip().splitlines()
    return lines[0][:limit] if lines else ''


def _detail_counts(detail: str) -> dict[str, int]:
    """从步骤明细里抽量化产出（件数 / 行数 / 覆盖数等）；抽不到返回空 dict。"""
    counts: dict[str, int] = {}
    for name, pattern in _DETAIL_COUNT_PATTERNS:
        match = pattern.search(detail or '')
        if not match:
            continue
        try:
            counts[name] = int(match.group(1).replace(',', ''))
        except ValueError:
            continue
    return counts


class _StepMetrics:
    """单个步骤的量化观测：本步派生的子进程次数、累计耗时与调用标签。

    子进程是外部请求（采集脚本）与重任务（构建 / 重建）的唯一入口，因此
    ``calls`` / ``call_seconds`` 能把「卡在外部请求」与「本地算得久」区分开。
    """

    def __init__(self) -> None:
        self.calls = 0
        self.call_seconds = 0.0
        self.labels: list[str] = []

    def reset(self) -> None:
        self.calls = 0
        self.call_seconds = 0.0
        self.labels = []

    def note_call(self, label: str, seconds: float) -> None:
        self.calls += 1
        self.call_seconds += max(seconds, 0.0)
        if label and len(self.labels) < 8:
            self.labels.append(label)

    def snapshot(self) -> dict[str, Any]:
        return {'calls': self.calls, 'call_seconds': round(self.call_seconds, 2),
                'labels': list(self.labels)}


#: 线程局部：``_run_steps`` 单线程串行跑步骤，``_parallel_map`` 的线程另有自己的实例，
#: 不会把并行子任务的调用记到当前步骤上。
_STEP_METRICS = threading.local()
#: JSONL 事件日志的写入锁：并行段多线程同时写同一份日志时保证整行不交错。
_LOG_LOCK = threading.Lock()


def _step_metrics() -> _StepMetrics:
    metrics = getattr(_STEP_METRICS, 'value', None)
    if metrics is None:
        metrics = _StepMetrics()
        _STEP_METRICS.value = metrics
    return metrics


def _execute_step(key: str, name: str, critical: bool,
                  func: Callable[[], tuple[bool, str]], *,
                  skips: dict[str, str], stale: frozenset[str], verbose: bool,
                  root: Path | None, state: dict[str, Any] | None,
                  source_lag: bool,
                  precheck_stale: bool) -> tuple[_StepOutcome, bool, bool]:
    """执行单个步骤，返回 ``(outcome, source_lag, precheck_stale)``。

    这是串行 :func:`_run_steps` 与并行段 :func:`_run_pool_steps` 的唯一执行体：
    单步状态判定、``skipped`` / ``warning`` / ``dependency_missing`` / ``source_lag``
    分类、分段观测（起止/rc/子进程次数）与 ``state`` 记账全部只此一份，避免两条
    路径的口径分叉。跨步状态（``source_lag`` / ``precheck_stale``）以入参进出，
    串行与并行都由调用方维护。
    """
    started = time.perf_counter()
    started_at = datetime.now().isoformat(timespec='seconds')
    metrics = _step_metrics()
    metrics.reset()
    _log_event({'event': 'step_start', 'pid': os.getpid(), 'step': key,
                'name': name, 'critical': critical, 'ts': started_at})
    category = ''
    skipped_step = False
    warned_step = False
    tb_text = ''
    if key in skips:
        ok, detail = True, skips[key]
        category = PRECHECK_SKIP_CATEGORY
        skipped_step = True
        precheck_stale = True
    else:
        gaps = _dependency_gaps(key, root)
        if gaps:
            # 缺件直接判「该步未执行」：不计 skipped（那等于冒充正常跳过）。
            ok, detail = False, f'{DEPENDENCY_MISSING_PREFIX}（{"；".join(gaps)}）'
            category = DEPENDENCY_MISSING_CATEGORY
        else:
            try:
                ok, detail = func()
            except Exception as exc:  # noqa: BLE001 - 单步异常不得中断后续步骤
                ok, detail = False, f'{type(exc).__name__}: {exc}'
                if verbose:
                    tb_text = traceback.format_exc()
            # ``_skip()`` 标记的「本轮未执行」：ok=True 但终态是 skipped，不计成功。
            if detail.startswith(SKIP_TAG):
                detail = detail[len(SKIP_TAG):]
                skipped_step = True
            # ``WARNING_TAG`` 标记的「执行通过但只有告警」：终态记 warning。
            elif detail.startswith(WARNING_TAG):
                detail = detail[len(WARNING_TAG):]
                warned_step = True
    elapsed = time.perf_counter() - started
    if not ok and not category:
        reason = _source_lag_reason(key, detail) if key in SOURCE_LAG_STEP_KEYS else None
        if reason is not None:
            category = 'source_lag'
            detail = f'{detail} | 源端当日数据滞后：{reason}，{SOURCE_LAG_RETRY_HINT}'
        elif (source_lag or precheck_stale) and key in stale:
            # 上游行情停在 T-1 时，下游读旧行情的失败不跟着报红，只记 amber。
            category = 'source_lag'
            detail = f'{detail} | 源端当日数据滞后：本次基于 T-1 行情计算'
    if category == 'source_lag':
        source_lag = True
    if warned_step and not category:
        category = WARNING_CATEGORY
    ended_at = datetime.now().isoformat(timespec='seconds')
    rc = _step_exit_code(detail)
    calls = metrics.snapshot()
    metrics.reset()
    counts = _detail_counts(detail)
    outcome = _StepOutcome(
        key, name, critical, ok, detail, elapsed, category, skipped_step, tb_text,
        started_at=started_at, ended_at=ended_at, rc=rc,
        calls=calls['calls'], call_seconds=calls['call_seconds'], counts=counts)
    # 分步耗时观测：与 run_start / run_end 同一份 JSONL，省去事后拼 console log。
    # 起止时刻 / rc / 跳过 / 子进程次数 / 量化产出同条留给分段历史与 Top N 归因。
    _log_event({'event': 'step_end', 'pid': os.getpid(), 'step': key, 'name': name,
                'critical': critical, 'ok': ok, 'status': outcome.status,
                'category': category or None,
                'skipped': outcome.status == 'skipped',
                'rc': rc,
                'started_at': started_at,
                'ended_at': ended_at,
                'seconds': round(elapsed, 2),
                'calls': calls['calls'],
                'call_seconds': calls['call_seconds'],
                'labels': calls['labels'],
                'counts': counts or None,
                'detail': _detail_line(detail),
                'ts': ended_at})
    if state is not None and not ok and not critical and category != 'source_lag':
        state.setdefault('failed_noncritical', []).append({
            'step': key, 'name': name, 'exit': _step_exit_code(detail),
            'detail': detail})
    if state is not None and category == 'source_lag':
        state.setdefault('source_lag', []).append({
            'step': key, 'name': name, 'exit': _step_exit_code(detail),
            'detail': detail})
    logger.info('[daily] 步骤 {} {}：{}', key, outcome.status, detail)
    return outcome, source_lag, precheck_stale


def _run_steps(steps: Sequence[tuple[str, str, bool, Callable[[], tuple[bool, str]]]],
               state: dict[str, Any] | None = None, *,
               skipped: dict[str, str] | None = None,
               stale_keys: Iterable[str] | None = None,
               verbose: bool = False,
               root: Path | None = None,
               jobs: int = 1) -> list[_StepOutcome]:
    """按顺序执行步骤：单步失败或异常只记录，继续跑后续步骤。

    传入 ``state`` 时把非致命失败（步名 + 退出码）写进 ``state['failed_noncritical']``，
    供收尾体检走既有 warning 通道汇总；退出码口径不变。

    ``skipped`` 给出预检未就绪、本轮不执行的步骤（键 → 原因）：记 ``skipped`` 终态并标
    ``category=PRECHECK_SKIP_CATEGORY``；其下游读旧行情的失败仍按 ``source_lag`` amber，
    ``stale_keys`` 覆盖「基于 T-1 行情」的下游白名单（缺省沿用 ``STALE_DOWNSTREAM_KEYS``）。

    ``verbose`` 打开时把异常步的完整 traceback 挂到 outcome 上，供状态卡 ``detail``
    留证（默认关闭，控制台明细与判定口径不变）。

    ``root`` 给出 store 根时，执行前先按 :data:`STEP_REQUIRED_MODULES` /
    :data:`STEP_REQUIRED_TABLES` 判依赖：缺件即记 ``dependency_missing``，该步根本
    不执行（不再把 ImportError / 空表当正常结果），并按 critical 计失败或告警。

    ``jobs > 1`` 时改走 :func:`_run_steps_parallel`：只把两段零写冲突的只读池放
    线程池并发，其余步骤（含联网车道）顺序不变；``jobs = 1`` 与历史行为完全一致。
    """
    if jobs and jobs > 1 and len(steps) > 1:
        return _run_steps_parallel(steps, state, skipped=skipped, stale_keys=stale_keys,
                                   verbose=verbose, root=root, jobs=jobs)
    outcomes: list[_StepOutcome] = []
    source_lag = False
    precheck_stale = False
    skips = skipped or {}
    stale = STALE_DOWNSTREAM_KEYS if stale_keys is None else frozenset(stale_keys)
    for key, name, critical, func in steps:
        outcome, source_lag, precheck_stale = _execute_step(
            key, name, critical, func, skips=skips, stale=stale, verbose=verbose,
            root=root, state=state, source_lag=source_lag,
            precheck_stale=precheck_stale)
        outcomes.append(outcome)
    return outcomes


def _parallel_segments(
        steps: Sequence[tuple[str, str, bool, Callable[[], tuple[bool, str]]]],
        jobs: int) -> list[tuple[bool, list[tuple[str, str, bool,
                                                  Callable[[], tuple[bool, str]]]]]]:
    """把步骤序列切成「串行段 / 并行池段」，保持原顺序。

    只有 :data:`STEP_PARALLEL_POOLS` 里登记、且连续出现 ≥2 步的段才并行；其余
    （数据脊椎、联网车道、manifest / backup / gate 汇合点、以及被依赖顺序绑住的
    ``version`` → ``ui_rank_snapshot``）一律保持串行，与现状逐字一致。
    """
    segments: list[tuple[bool, list]] = []
    for item in steps:
        is_pool = item[0] in STEP_PARALLEL_POOLS
        if segments and segments[-1][0] == is_pool:
            segments[-1][1].append(item)
        else:
            segments.append((is_pool, [item]))
    return [(flag and len(group) > 1 and jobs > 1, group)
            for flag, group in segments]


def _run_pool_steps(group: Sequence[tuple[str, str, bool, Callable[[], tuple[bool, str]]]],
                    state: dict[str, Any] | None, *, skips: dict[str, str],
                    stale: frozenset[str], verbose: bool, root: Path | None,
                    source_lag: bool, precheck_stale: bool,
                    jobs: int) -> tuple[list[_StepOutcome], bool, bool]:
    """并行跑一个只读池段，outcome 仍按计划顺序返回。

    :data:`HEAVY_IO_STEPS` 里的重 IO 步额外套一层互斥：池内同一时刻只跑一个重步，
    轻 IO 步不受限制、与重步错峰重叠（实测见该常量的注释）。

    线程池本身出错（线程创建失败等）即整体退回串行：已完成步骤保留结果不重跑，
    未完成的按原顺序串行补跑，行为与 ``jobs=1`` 一致（步骤函数自身的异常在
    :func:`_execute_step` 内已收敛为 outcome，不会走到这里）。
    """
    results: dict[int, _StepOutcome] = {}
    futures: list[Any] = []
    heavy_lock = threading.Lock()

    def _throttled(item: tuple[str, str, bool, Callable[[], tuple[bool, str]]]
                   ) -> Callable[[], tuple[bool, str]]:
        key, _name, _critical, func = item
        if key not in HEAVY_IO_STEPS:
            return func

        def _serialized() -> tuple[bool, str]:
            with heavy_lock:
                return func()
        return _serialized

    try:
        with ThreadPoolExecutor(max_workers=max(1, min(jobs, len(group))),
                                thread_name_prefix='daily-step') as pool:
            futures = [
                pool.submit(_execute_step, item[0], item[1], item[2], _throttled(item),
                            skips=skips, stale=stale, verbose=verbose, root=root,
                            state=state, source_lag=source_lag,
                            precheck_stale=precheck_stale)
                for item in group]
            for index, future in enumerate(futures):
                results[index] = future.result()[0]
    except Exception as exc:  # noqa: BLE001 - 线程池自身故障：整体退回串行
        logger.warning('[daily] 并行段退回串行：{}: {}', type(exc).__name__, exc)
        _log_event({'event': 'pool_fallback', 'pid': os.getpid(),
                    'steps': [item[0] for item in group],
                    'reason': f'{type(exc).__name__}: {exc}',
                    'ts': datetime.now().isoformat(timespec='seconds')})
        for index, future in enumerate(futures):
            if index in results or future.cancelled():
                continue
            if future.done() and future.exception() is None:
                results[index] = future.result()[0]
    outcomes: list[_StepOutcome] = []
    for index, (key, name, critical, func) in enumerate(group):
        outcome = results.get(index)
        if outcome is None:
            outcome, source_lag, precheck_stale = _execute_step(
                key, name, critical, func, skips=skips, stale=stale, verbose=verbose,
                root=root, state=state, source_lag=source_lag,
                precheck_stale=precheck_stale)
        outcomes.append(outcome)
    return outcomes, source_lag, precheck_stale


def _run_steps_parallel(
        steps: Sequence[tuple[str, str, bool, Callable[[], tuple[bool, str]]]],
        state: dict[str, Any] | None = None, *,
        skipped: dict[str, str] | None = None,
        stale_keys: Iterable[str] | None = None,
        verbose: bool = False,
        root: Path | None = None,
        jobs: int = 4) -> list[_StepOutcome]:
    """分段执行：串行段原样交给 :func:`_run_steps`，只读池段走线程池。

    并行段内的步骤都不是 ``source_lag`` 来源步、也不在「读旧行情下游」白名单里，
    故段内不改变跨步状态；分段只影响同一段内步骤的起跑时刻，判定口径与串行一致。
    """
    skips = skipped or {}
    stale = STALE_DOWNSTREAM_KEYS if stale_keys is None else frozenset(stale_keys)
    outcomes: list[_StepOutcome] = []
    source_lag = False
    precheck_stale = False
    for parallel, group in _parallel_segments(steps, jobs):
        if not parallel:
            outcomes.extend(_run_steps(group, state, skipped=skips, stale_keys=stale,
                                       verbose=verbose, root=root))
            continue
        group_outcomes, source_lag, precheck_stale = _run_pool_steps(
            group, state, skips=skips, stale=stale, verbose=verbose, root=root,
            source_lag=source_lag, precheck_stale=precheck_stale, jobs=jobs)
        outcomes.extend(group_outcomes)
    return outcomes


@dataclass(frozen=True)
class _Plan:
    root: Path
    config: Any
    store: LocalQuoteStore
    factor_store: LocalFactorStore
    data_types: list[str]
    codes: set[str] | None
    latest: date
    coverage: dict[tuple[str, str], dict[str, Any]]
    gaps: list[dict[str, Any]]
    skipped: list[dict[str, Any]]
    inputs: dict[str, Any]
    expected: set[str]
    plan_quote: set[str]
    range_label: str
    marker_ts: float
    #: 期望写入集合里「该有却没有」的登记件（由周期步登记时记入，manifest 步判失败）。
    missing_expected: list[str] = field(default_factory=list)


def _build_plan(args: argparse.Namespace) -> _Plan:
    root = Path(args.store_root) if args.store_root else Path(default_store_root())
    if not root.is_dir():
        raise SystemExit(f'local_store 根不存在：{root}')
    data_types = [item.strip() for item in args.data_types.split(',') if item.strip()]
    codes = _load_codes(args)

    from src.utils.config import Config  # noqa: PLC0415

    config = Config()
    store = LocalQuoteStore(root)
    factor_store = LocalFactorStore(root, enabled=True)
    marker_ts = datetime.now().timestamp()

    coverage = _coverage(root)
    latest = args.end
    if latest is None:
        if args.allow_remote and args.apply:
            from src.data.tencent.client import TencentClient  # noqa: PLC0415
            from src.data.tencent.daily_fill import resolve_latest_trade_date  # noqa: PLC0415

            latest = resolve_latest_trade_date(TencentClient())
        else:
            latest = _latest_local(coverage)
    if latest is None:
        raise SystemExit('无法确定目标交易日：请显式给 --end，或加 --allow-remote 在 apply 时自动探测')

    gaps, skipped = _plan_gaps(coverage, latest, data_types, codes, args.max_gap_days)
    inputs = _input_set(coverage, codes=codes, data_types=data_types,
                        start=args.start, end=latest)
    expected = {store.quote_path(item['data_type'], item['ts_code']).relative_to(root).as_posix()
                for item in gaps}
    plan_quote = set(expected)
    for rel in list(expected):
        if not _quote_sidecar_ledger_only():
            expected.add(Path(rel).with_suffix('.manifest.json').as_posix())
    expected.update(SIDE_OUTPUTS)
    expected.update(AUX_VALUATION_OUTPUTS)
    expected.update(AUX_DIVIDEND_OUTPUTS)
    expected.update(AUX_CODE_TABLE_OUTPUTS)
    expected.update(AUX_ETF_SHARE_OUTPUTS)
    expected |= _aux_expected(root, args.basic_refresh_days, args.pool_refresh_days)
    if codes:
        # --codes 模式下 build 会无条件重写这些标的，属显式声明的写目标。
        known: dict[str, set[str]] = {}
        for (kind, code) in coverage:
            known.setdefault(code, set()).add(kind)
        for code in sorted(codes):
            for kind in sorted(known.get(code) or {'stock'}):
                rel = store.quote_path(kind, code).relative_to(root).as_posix()
                expected.add(rel)
                if not _quote_sidecar_ledger_only():
                    expected.add(Path(rel).with_suffix('.manifest.json').as_posix())
                plan_quote.add(rel)

    return _Plan(root=root, config=config, store=store, factor_store=factor_store,
                 data_types=data_types, codes=codes, latest=latest,
                 coverage=coverage, gaps=gaps,
                 skipped=skipped, inputs=inputs, expected=expected,
                 plan_quote=plan_quote,
                 range_label=f'{(args.start or "全部")}~{latest}', marker_ts=marker_ts)


def _run_target_holdings(trade_day: date, capital: float) -> int:
    """日更收尾后顺带生成 v3 目标持仓清单（独立子进程，只读消费、不改日更结果）。"""
    script = ROOT / 'tools' / 'target_holdings.py'
    try:
        proc = subprocess.run(
            [sys.executable, str(script), '--date', trade_day.isoformat(),
             '--capital', str(capital)],
            cwd=str(ROOT), check=False)
    # 兜底理由：清单生成是可选旁路，任何异常都只告警，不影响日更原有退出码
    except Exception as exc:  # noqa: BLE001
        logger.warning('[daily] 目标持仓清单生成异常（日更结果不受影响）：{}', exc)
        return 1
    if proc.returncode != 0:
        logger.warning('[daily] 目标持仓清单生成返回非零 {}（日更结果不受影响）',
                       proc.returncode)
    return proc.returncode


def _step_code_table(plan: _Plan, args: argparse.Namespace) -> tuple[bool, str]:
    """证券码表：通达信当日码表 → PIT 名称历史 → 股票名录。"""
    root = plan.root
    notes: list[str] = []
    names = _run_module([sys.executable, str(ROOT / 'tools' / 'build_names_json.py'),
                         '--store-root', str(root)], '证券码表 names.json')
    notes.append(f'names.json rc={names}')
    history = 0
    if args.allow_remote:
        history = _run_module([sys.executable, str(ROOT / 'tools' / 'build_name_history.py'),
                               '--apply'], '名称历史 name_history', timeout=1200)
        notes.append(f'name_history rc={history}')
    else:
        notes.append('name_history 跳过（未允许联网）')
    basic = _run_module([sys.executable, str(ROOT / 'tools' / 'build_stock_basic.py'),
                         '--store-root', str(root), '--promote'], '股票名录 stock_basic')
    notes.append(f'stock_basic rc={basic}')
    return names == 0 and history == 0 and basic == 0, ' | '.join(notes)


def _step_industry(plan: _Plan) -> tuple[bool, str]:
    code = _run_module(
        [sys.executable, '-m', 'src.data.industry', 'refresh',
         '--as-of', plan.latest.isoformat(), '--store-root', str(plan.root)], '行业快照',
        timeout=600)
    return code == 0, f'as_of {plan.latest} | rc={code}'


def _industry_pit_contract_max_lag() -> int | None:
    """``extended_contracts`` 里 ``industry_pit`` 契约的 ``max_lag_days``。

    阈值只有契约一处（G-070：不为消警放宽），本步只读它来决定补建节奏。
    """
    from src.data.quality.extended_contracts import CONTRACTS  # noqa: PLC0415

    for spec in CONTRACTS:
        if spec.key == 'industry_pit':
            return int(spec.max_lag_days)
    return None


def _industry_pit_coverage_lag(plan: _Plan) -> int | None:
    """覆盖声明 ``end`` 距 ``plan.latest`` 的自然日数；读不到时返回 None。"""
    path = (plan.root / 'meta' / 'industry_pit'
            / 'industry_pit_sw_coverage.json')
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
        end = date.fromisoformat(str(payload.get('end'))[:10])
    except (OSError, ValueError, TypeError):
        return None
    return (plan.latest - end).days


def _step_industry_pit(plan: _Plan, args: argparse.Namespace) -> tuple[bool, str]:
    """申万官方行业 PIT 区间表重建（联网，非致命）。

    源端为申万分类变动表（按生效日），发布节奏不固定，故按月门控、单步串行；
    未开 ``--allow-remote-industry-pit`` 时跳过（与全局 ``--allow-remote`` 解耦，
    避免为了本步放行其它所有联网采集）。构建后跑离线 validate（不联网）确认区间
    完整性与抽样对拍。失败只告警，不改日更退出码；覆盖率由 extended_contracts
    契约巡检每轮持续报出（complete=false 与 end 滞后均可见）。

    月频门控会把覆盖声明的 ``end`` 顶到契约 ``max_lag_days`` 之上（2026-12-16
    实测滞后 12 天 > 10，源端 12-11 已有新变更事件而本地仍是 12-08 的旧表）：
    滞后已超阈值时改按周频补建，阈值本身不动（G-070 不放宽，只加密度）。
    """
    if not args.allow_remote_industry_pit:
        return _skip('未允许联网（--allow-remote-industry-pit），跳过')
    max_lag = _industry_pit_contract_max_lag()
    lag = _industry_pit_coverage_lag(plan)
    catch_up = lag is not None and max_lag is not None and lag > max_lag
    key = 'industry_pit_lag_catchup' if catch_up else 'industry_pit_monthly'
    skip, period = _period_gate(plan, key, 'weekly' if catch_up else 'monthly')
    if skip:
        return _skip(period)
    # 本步重建的 4 件（表 / manifest / 覆盖声明 / 校验报告）必须登记为预期写件：
    # 不登记会被 manifest 步判「预期外改动」致整链致命失败（2026-12-08 实测；
    # 2026-12-22 补登 build 同源派生的覆盖声明）。validation.json 仅在 validate
    # 成功时写，白名单不要求必须存在，缺失不会被判差异。
    plan.expected.update(AUX_INDUSTRY_PIT_OUTPUTS)
    cmds = [
        [sys.executable, '-m', 'src.data.industry_pit', 'build',
         '--store-root', str(plan.root)],
        [sys.executable, '-m', 'src.data.industry_pit', 'validate',
         '--store-root', str(plan.root), '--sample', '20'],
    ]
    for cmd in cmds:
        code = _run_module(cmd, '行业 PIT 区间表（月更）', timeout=1800)
        if code != 0:
            return False, f'rc={code}'
    _weekly_mark(plan, key, period)
    if catch_up:
        return True, f'契约滞后 {lag} 天 > {max_lag}，已按周频补建（{period}）'
    return True, f'本周期已重建（{period}）'


def _fill_skip_tdx_covered(plan: _Plan, args: argparse.Namespace) -> bool:
    """腾讯补数是否允许跳过 TDX 已覆盖标的前置绑定条件。

    只有「本轮计划包含 ``build``」且「开跑前只读预检确认通达信就绪」时才允许
    跳过：build 负责把 TDX 覆盖的标的写进本地列存，缺任一条件就退回全量抓取，
    避免 build 失败时这些标的当日无行情。另受 ``data.fill_skip_tdx_covered``
    总开关约束（默认开启，置 False 可回滚为全量抓取）。
    """
    data_cfg = getattr(getattr(plan, 'config', None), 'data', None)
    if not bool(getattr(data_cfg, 'fill_skip_tdx_covered', True)):
        return False
    planned = set(getattr(args, 'planned_steps', ()) or ())
    return 'build' in planned and getattr(args, 'tdx_preflight_ready', None) is True


def _step_fill(plan: _Plan, args: argparse.Namespace) -> tuple[bool, str]:
    if not args.allow_remote:
        return _skip('未允许联网，跳过采集')
    workers = getattr(args, 'fill_workers', None)
    if workers is None:
        workers = daily_fill_workers()
    stats = _run_fill(plan.config, plan.store, plan.latest, codes=plan.codes,
                      data_types=plan.data_types, start=args.start,
                      max_gap_days=args.max_gap_days, workers=workers,
                      skip_tdx_covered=_fill_skip_tdx_covered(plan, args))
    if stats.get('rows_added'):
        plan.store.flush_meta()  # 采集写盘后立即回填 daily_index 与其 manifest
    failed = int(stats.get('failed_symbols') or 0)
    aborted = stats.get('aborted')
    detail = f"新增 {int(stats.get('rows_added') or 0):,} 行 | 失败 {failed} 个"
    failed_codes = stats.get('failed_codes') or []
    if failed_codes:
        detail += f"（{', '.join(str(code) for code in failed_codes[:5])}）"
    if aborted:
        return False, f'{detail} | 闸门拦下：{aborted}'
    return failed == 0, detail


def _quote_codes_missing_from_basic(root: Path) -> list[str] | None:
    """``quotes/stock`` 行情代码集 − ``stock_basic.ts_code`` 集合。

    行情是名录的唯一来源：有行情但名录没有的代码，说明它在名录上次构建之后才
    落盘（新股当日 19:36 入库、名录 19:24 已按补偿建过是典型）。T 码是 tushare
    给被复用代码单列的历史实体，``build_candidate`` 会按 ``_dedupe_t_codes``
    主动剔除，故不参与判定（否则每轮都会误触发重建）。缺行情目录或名录返回
    ``None``（无法判定）。
    """
    quote_root = root / 'quotes' / 'stock'
    basic_path = root / 'meta' / 'stock_basic.parquet'
    if not quote_root.is_dir() or not basic_path.is_file():
        return None
    quotes = {path.stem for path in quote_root.rglob('*.parquet')}
    basic = set(pl.read_parquet(basic_path, columns=['ts_code'])['ts_code'].to_list())
    return sorted(
        code for code in quotes - basic
        if not (code.startswith('T') and code[1:7].isdigit() and code[7:8] == '.'))


def _refresh_stock_basic_after_build(plan: _Plan) -> str:
    """build 之后补建一次 stock_basic，把名录覆盖末日与新入库代码一起推进到当日。

    ``code_table``（第 1 步）排在 ``fill``/``build`` 之前，建表时当日行情还没入库，
    而 manifest 的 ``latest_trade_date`` 取自基准指数权威日历，与代码集无关。
    只按「日期落后」触发会漏掉这种情况：基准指数当日行情已落盘（``lag=0``）而
    新股行情晚几分钟才写入 ``quotes/stock``，名录就永久慢一拍（2026-12-08
    ``301661.SZ`` 实测）。因此门控改为「行情代码集 − 名录代码集非空 **或**
    日期落后」，任一成立即补建。

    补建复用 ``build_stock_basic.py`` 的 ``scan_quotes`` + ``build_candidate``：
    新股 ``list_date`` 取首根 bar、``status='L'``、``delist_date`` 留空；整体走
    ``_promote`` 的备份与原子替换，与现有表合并只追加、不删行。名录无变化时重建
    只刷新 manifest 覆盖末日（``--promote`` 幂等分支），不产生新的数据版本。
    """
    from src.data.universe_source import freshness_lag_days  # noqa: PLC0415

    if not _in_formal_store(plan.root):
        # 测试 / --store-root 指向临时库时不得拉起真实重建（临时库无基准指数日历，
        # 且测试不该产生外部子进程）。
        return '非正式库，跳过名录补建'
    missing = _quote_codes_missing_from_basic(plan.root)
    lag = freshness_lag_days(plan.root, as_of=plan.latest)
    if not missing and lag is None:
        return '名录新鲜度未知（缺 manifest），不补建'
    if not missing and lag is not None and lag <= 0:
        return '名录已对齐'
    reason = (f'新增行情代码 {len(missing)} 只（{", ".join(missing[:5])}）'
              if missing else f'名录落后 {lag} 天')
    code = _run_module([sys.executable, str(ROOT / 'tools' / 'build_stock_basic.py'),
                        '--store-root', str(plan.root), '--promote'],
                       '名录补建 stock_basic')
    return f'名录补建（{reason}）rc={code}'


def _step_build(plan: _Plan, args: argparse.Namespace) -> tuple[bool, str]:
    # 降级模式（盘后下载重试后仍失败）直接判失败：不进入落地守卫的长时间轮询，
    # 也不构建任何行情数据。
    if getattr(args, 'tdx_degraded', False):
        return False, '通达信盘后日线下载失败（降级模式）：跳过本地行情构建，不写任何数据'
    # 前置守卫：通达信盘后日结未落地时 build 只会读到旧的 .day，先等它落地（可关）。
    # 超时即判本步失败，不改后面的 daily_index 末日断言、也不写任何数据。
    guard_ok, guard_note = _await_tdx_landing(plan, args, plan.latest)
    if not guard_ok:
        return False, guard_note
    # 只做构建 + 末日断言，不带 build 自带的因子副本一致性门禁：那条断言要求
    # 基金行情（第 5 步）与基金因子（第 6 步）都已是目标日，放在这里会先于
    # 修复步骤失败并形成死锁。一致性断言统一在第 6 步刷新完成后执行。
    # 预期写目标与构建同判定、取构建前一刻的覆盖度，源文件同日刷新才不会误报。
    # 同一次预扫结果也写成临时 JSON 传给子进程复用，避免它再扫一遍 9,802 个源文件；
    # 子进程只在源文件指纹未变时采信，变了就回退自查。
    scans = _scan_build_targets(plan)
    rewritten = _registered_rels(plan, scans)
    plan.expected.update(rewritten)
    plan.plan_quote.update(rewritten)
    stale_plan = _write_stale_plan(scans, plan.latest)
    try:
        code = _run_build(since=args.start, end=plan.latest, codes=plan.codes,
                          skip_factor_verify=True, stale_plan=stale_plan)
    finally:
        if stale_plan is not None:
            stale_plan.unlink(missing_ok=True)
    if code != 0:
        return False, f'rc={code}'
    expected = _recent_completed_trade_day(plan.root)
    if args.end is not None and args.end < expected:
        detail = (f'rc=0 | 回补模式（--end {args.end} 早于最近交易日 {expected}），'
                  '跳过末日断言')
        return True, f'{guard_note} | {detail}' if guard_note else detail
    ok, note = _check_daily_index_end(plan.root, expected)
    if ok:
        # 构建会把「通达信里仍有历史、但早已退市」的旧码也落成分片；停更状态表
        # 若不同步重建，保鲜体检会把它们全判成「未登记断裂」直接报 error
        #（2026-11-24 实测 81 只：000508.SZ 等末根停在 1997~2002 年）。
        from src.data.quality.stale_status import build_stale_status  # noqa: PLC0415

        build_stale_status(plan.root)
        plan.expected.update(('meta/universe/stale_status.parquet',
                              'meta/universe/manifest.json'))
    basic_note = _refresh_stock_basic_after_build(plan)
    detail = f'rc=0 | {note} | {basic_note}'
    prefix = f'{guard_note} | ' if guard_note else ''
    if not ok and _tdx_download_skipped(args):
        # 采集步本轮按「未允许联网」跳过时本地 ``.day`` 停在旧交易日，末日断言必然
        # 落后；因果明确，降级为告警并给出处置命令，不判致命（2026-12-22 定）。
        # 采集正常执行而末日仍不符时仍走下面的失败分支。
        detail += (' | 因未允许联网跳过采集（argv 无 --tdx-download），'
                   '末日落后不代表构建故障；补采后重跑：'
                   'python tools/daily_update.py --apply --tdx-download')
        return True, f'{WARNING_TAG}{prefix}{detail}'
    return ok, f'{prefix}{detail}'


def _step_fund_quotes(plan: _Plan, args: argparse.Namespace) -> tuple[bool, str]:
    """基金行情刷新：通达信本地 lday 增量；末日已到目标则跳过不重算（致命步）。"""
    if args.skip_fund_refresh:
        return _skip('已跳过（--skip-fund-refresh）')
    if getattr(args, 'tdx_degraded', False):
        return False, '通达信盘后日线下载失败（降级模式）：跳过基金行情刷新，不写任何数据'
    target = plan.latest
    before = _daily_index_end(plan.root, kinds=('fund',))
    if before is not None and before >= target:
        return _skip(f'末日 {before} 已到 {target}，跳过不重算')
    if before is None:
        return False, '基金行情在 meta/daily_index 中缺失（无 fund 覆盖）'
    behind = sorted(code for code, end in _quote_end_by_code(plan.root, 'fund').items()
                    if end < target)
    _register_quote_paths(plan, 'fund', behind)
    code = _run_module([
        sys.executable, '-m', 'src.data.local_store', 'build',
        '--data-type', 'fund', '--incremental', '--max-date', target.isoformat(),
        '--skip-derive-turnover', '--skip-anomaly-lists', '--skip-factor-verify',
    ], '基金行情刷新',
        env_extra={'QUANT_MANIFEST_HASH_CACHE': str(_manifest_facts_cache_path())})
    after = _daily_index_end(plan.root, kinds=('fund',))
    ok = code == 0 and after is not None and after >= target
    return ok, (f'末日 {before}→{after or "-"} | 目标 {target} | '
                f'落后 {len(behind)} 只 | rc={code}')


def _step_futures(plan: _Plan, args: argparse.Namespace) -> tuple[bool, str]:
    """期货日线按交易日增量追加 → 重建连续/换月/合约三表（非致命）。

    采集失败即不重建：避免在旧数据上刷出新的 ``built_at`` 掩盖停更。
    无新交易日时采集与构建均不落盘（见 ``fetch/build`` 的幂等分支）。
    """
    code = _run_module([sys.executable, str(ROOT / 'tools' / 'fetch_futures_daily.py')],
                       '期货日线采集', timeout=600)
    if code != 0:
        return False, f'采集返回 {code}，该日未记进度、未重建'
    build = _run_module([sys.executable, str(ROOT / 'tools' / 'build_futures_continuous.py'),
                         '--apply'], '期货连续合约重建')
    plan.expected.update(AUX_FUTURES_OUTPUTS)
    futures_dir = plan.root / 'quotes' / 'futures'
    if futures_dir.is_dir():
        for path in futures_dir.rglob('*.parquet'):
            rel = path.relative_to(plan.root).as_posix()
            plan.expected.add(rel)
            plan.expected.add(Path(rel).with_suffix('.manifest.json').as_posix())
    if build != 0:
        return False, f'重建返回 {build}'
    return True, '增量追加 + 三表重建完成'


def _read_optional_frame(path: Path) -> pl.DataFrame:
    if not path.is_file():
        return pl.DataFrame()
    try:
        return pl.read_parquet(path)
    except (OSError, pl.exceptions.PolarsError):
        return pl.DataFrame()


def _factor_copy_detail(plan: _Plan,
                        kinds: tuple[str, ...] | None = None) -> dict[str, Any]:
    """刷新后复验行情内嵌因子副本 vs 因子快照；返回各类型明细（含不一致代码）。"""
    quote_store = plan.store or LocalQuoteStore(plan.root, enabled=True)
    factor_store = plan.factor_store or LocalFactorStore(plan.root, enabled=True)
    verify_kwargs: dict[str, Any] = {'kinds': kinds} if kinds else {}
    result = verify_quote_factor_consistency(
        quote_store, factor_store, **verify_kwargs)
    if 'error' in result:
        raise RuntimeError(str(result['error']))
    return result


def _repair_quote_factor_copies(plan: _Plan, detail: dict[str, Any]) -> list[str]:
    """副本与快照不一致时，按快照定向重写这些标的的行情副本。

    快照是基准：不一致说明行情副本停在旧口径（典型场景是 dividend_monthly
    重建了因子快照、但被超时截断没来得及回写行情副本，而因子末日已对齐，
    下一步就直接跳过重算——2026-11-24 的 38 只分级基金即此）。
    """
    fixed: list[str] = []
    stock_codes = list(detail.get('stock', {}).get('mismatch_code_list') or [])
    fund_codes = list(detail.get('fund', {}).get('mismatch_code_list') or [])
    if stock_codes:
        from src.data.local_store.factor_rebuild import (  # noqa: PLC0415
            rebuild_factors_from_local,
        )

        rebuild_factors_from_local(plan.store, plan.factor_store,
                                   codes=stock_codes, include_existing=True)
        _register_quote_paths(plan, 'stock', stock_codes)
        fixed.append(f'个股 {len(stock_codes)} 只')
    if fund_codes:
        from src.data.local_store.fund_factors import (  # noqa: PLC0415
            rebuild_fund_factors,
        )

        dividends = _read_optional_frame(plan.root / 'factors' / 'fund_dividend.parquet')
        splits = _read_optional_frame(plan.root / 'factors' / 'fund_share_change.parquet')
        rebuild_fund_factors(plan.root, dividends, splits, codes=fund_codes)
        _register_quote_paths(plan, 'fund', fund_codes)
        fixed.append(f'基金 {len(fund_codes)} 只')
    if fixed:
        plan.expected.update(AUX_FACTOR_OUTPUTS)
    return fixed


def _step_factor_cover(plan: _Plan) -> tuple[bool, str]:
    """把 ``covered_codes.txt`` 对齐到因子快照实际代码集（派生 sidecar 自愈）。

    sidecar 只在因子重建收尾按「旧 sidecar ∪ 本批重算」维护；退市码行情末日
    等于因子末日，日更不会把它们列为待重算，少登一次就永久缺登。本步以快照
    为唯一权威重写 sidecar，只改这一个派生清单，不动行情/因子内容。
    """
    from src.data.local_store.factor_rebuild import reconcile_covered_sidecar  # noqa: PLC0415

    try:
        info = reconcile_covered_sidecar(plan.factor_store)
    except Exception as exc:  # noqa: BLE001 - 对齐失败只告警，不阻断后续步骤
        return False, f'覆盖清单对齐失败：{type(exc).__name__}: {exc}'
    if info['added'] or info['removed']:
        return True, (f'已对齐：补登 {info["added"]} 只 / 剔除 {info["removed"]} 只'
                      f'（快照共 {info["snapshot_codes"]} 只）')
    return True, f'覆盖清单与快照一致（{info["snapshot_codes"]} 只）'


def _step_factors(plan: _Plan, args: argparse.Namespace) -> tuple[bool, str]:
    """复权因子刷新 → 收尾复验行情内嵌副本（致命步）。

    第 4 步 build 已改带 ``--skip-factor-verify``：它自带的副本一致性断言依赖
    本步结果。断言在这里执行——个股/指数/基金刷新完之后再校验，覆盖本次运行
    刷新的范围；真正的滞后（重算没推进末日或副本仍不一致）照样判红。
    """
    notes: list[str] = []
    remaining_stock: list[str] = []
    remaining_fund: list[str] = []
    refreshed = False
    #: 本轮是否要跑「行情内嵌副本 vs 因子快照」全量比对。末日均已对齐时本步只是空跑，
    #: 全量比对（10k+ 件行情读盘）不再执行，一致性由后续 ``gate`` 步全量复核（同一判据，
    #: 每轮必跑、致命）。刷新过或被显式跳过刷新时仍按原口径比对。
    verify_copies = True
    if args.skip_factor_refresh:
        notes.append('已跳过刷新（--skip-factor-refresh）')
    else:
        stock_codes = _stale_factor_codes(plan.root, 'stock')
        fund_codes = _stale_factor_codes(plan.root, 'fund')
        if not stock_codes and not fund_codes:
            notes.append(
                f'个股/基金因子末日均对齐行情（{_daily_index_end(plan.root)}），跳过不重算')
            verify_copies = False
        else:
            _register_quote_paths(plan, 'stock', stock_codes)
            _register_quote_paths(plan, 'fund', fund_codes)
            plan.expected.update(AUX_FACTOR_OUTPUTS)
            refreshed = True
            if stock_codes:
                from src.data.local_store.factor_rebuild import (  # noqa: PLC0415
                    rebuild_factors_from_local,
                )

                stats = rebuild_factors_from_local(
                    plan.store, plan.factor_store, codes=stock_codes,
                    include_existing=True, incremental=True)
                notes.append(f'个股 {len(stock_codes)} 只 → 新 {int(stats.get("codes_added") or 0)} 只'
                             f' / {int(stats.get("rows_added") or 0):,} 行')
            if fund_codes:
                from src.data.local_store.fund_factors import (  # noqa: PLC0415
                    rebuild_fund_factors,
                )

                dividends = _read_optional_frame(plan.root / 'factors' / 'fund_dividend.parquet')
                splits = _read_optional_frame(plan.root / 'factors' / 'fund_share_change.parquet')
                stats = rebuild_fund_factors(plan.root, dividends, splits,
                                             codes=fund_codes, incremental=True)
                notes.append(f'基金 {len(fund_codes)} 只 / {int(stats.get("rows_added") or 0):,} 行')
            remaining_stock = _stale_factor_codes(plan.root, 'stock')
            remaining_fund = _stale_factor_codes(plan.root, 'fund')
            if remaining_stock or remaining_fund:
                notes.append(f'仍落后 个股 {len(remaining_stock)} 只 / 基金 {len(remaining_fund)} 只')
    if not verify_copies:
        notes.append('副本比对跳过（对齐口径已由 gate 步全量复核）')
        return _skip(' | '.join(notes))
    detail = _factor_copy_detail(plan)
    mismatch = {kind: int(info.get('mismatch_codes') or 0)
                for kind, info in detail.items()}
    if any(mismatch.values()):
        fixed = _repair_quote_factor_copies(plan, detail)
        recheck = tuple(kind for kind, count in mismatch.items() if count)
        detail = _factor_copy_detail(plan, recheck)
        mismatch.update({kind: int(info.get('mismatch_codes') or 0)
                         for kind, info in detail.items()})
        notes.append(f'副本不一致已按快照定向重写：{" / ".join(fixed) or "无可修复类型"}')
    if any(mismatch.values()):
        notes.append('行情内嵌因子副本与快照不一致：个股 {} 只 / 指数 {} 只 / 基金 {} 只'.format(
            mismatch.get('stock', 0), mismatch.get('index', 0), mismatch.get('fund', 0)))
        return False, ' | '.join(notes)
    notes.append('副本一致（个股/指数/基金 0/0/0）')
    if not refreshed and not (remaining_stock or remaining_fund):
        return _skip(' | '.join(notes))
    return not (remaining_stock or remaining_fund), ' | '.join(notes)


def _step_dividend_monthly(plan: _Plan, args: argparse.Namespace) -> tuple[bool, str]:
    """月度分红全量（非致命）：季度/半年度除权除息 + 月度分红全量 + 因子重建。

    调用 ``tools/refresh_dividend_monthly.py``（5 阶段串行 + 断点续跑），
    失败只告警、不阻断后续步骤。脚本内部自行重建受影响标的的复权因子。
    """
    if args.skip_dividend_monthly:
        return _skip('已跳过（--skip-dividend-monthly）')
    if not args.allow_remote:
        return _skip('未允许联网，跳过（只告警）')
    due, why = _dividend_monthly_due(args.dividend_monthly_days)
    if not due:
        _note_dividend_monthly_skip('not_due', why, args.dividend_monthly_days, plan.latest)
        return _skip(f'未到期，跳过（{why}）')
    plan.expected.update(AUX_DIVIDEND_OUTPUTS)
    plan.expected.update(AUX_FACTOR_OUTPUTS)
    cmd = [sys.executable, str(ROOT / 'tools' / 'refresh_dividend_monthly.py'), '--apply']
    resume = _dividend_monthly_resume_dir()
    # 有未完成断点时续跑原工作目录（目录名带日期，换目标日会从头再取证 1,696 只）
    cmd += ['--work-dir', str(resume)] if resume else ['--date', plan.latest.isoformat()]
    code = _run_module(cmd, '月度分红全量', timeout=DIVIDEND_MONTHLY_TIMEOUT_S)
    if code == 124:
        _note_dividend_monthly_skip(
            'timeout', f'超时 {DIVIDEND_MONTHLY_TIMEOUT_S // 3600}h 被终止',
            args.dividend_monthly_days, plan.latest)
    work = resume or (ROOT / 'work' / f'分红月度全量_{plan.latest:%Y-%m-%d}')
    fund_codes, stock_codes = _dividend_monthly_affected(work)
    # 2026-11-24：入库与个股因子重建会重写受影响标的的行情副本，与 dividend 步一样
    # 登记进 manifest 白名单，否则校验把它们判为「预期外改动」（div_a 批次 diffs=15）
    if fund_codes:
        _register_quote_paths(plan, 'fund', fund_codes)
    if stock_codes:
        _register_quote_paths(plan, 'stock', stock_codes)
    if fund_codes or stock_codes:
        plan.expected.update(('meta/daily_index.parquet', 'meta/daily_index.manifest.json'))
    return code == 0, (f'{why} | 登记行情 基金 {len(fund_codes)} / 个股 {len(stock_codes)} 只'
                       f' | rc={code}')


def _dividend_monthly_affected(work: Path) -> tuple[list[str], list[str]]:
    """从月度分红断点读取本轮受影响标的：基金取入库 rows csv 的代码，个股取因子重建清单。"""
    try:
        state = json.loads((work / 'state.json').read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return [], []
    phases = state.get('phases') or {}
    fund: set[str] = set()
    rows_csv = (phases.get('fund_ingest') or {}).get('rows_csv')
    if rows_csv and Path(rows_csv).is_file():
        import csv  # noqa: PLC0415
        with open(rows_csv, encoding='utf-8', newline='') as handle:
            fund = {row['ts_code'] for row in csv.DictReader(handle) if row.get('ts_code')}
    stock = [str(c) for c in ((phases.get('stock_factors') or {}).get('affected_codes') or [])]
    return sorted(fund), sorted(set(stock))


def _dividend_monthly_states() -> list[tuple[Path, dict[str, Any]]]:
    out: list[tuple[Path, dict[str, Any]]] = []
    for path in sorted((ROOT / 'work').glob('分红月度全量_*/state.json')):
        try:
            out.append((path.parent, json.loads(path.read_text(encoding='utf-8'))))
        except (OSError, ValueError):
            continue
    return out


def _dividend_monthly_resume_dir() -> Path | None:
    """最近一个未完成（running/aborted/failed）的工作目录，用于断点续跑。"""
    for work, state in reversed(_dividend_monthly_states()):
        if state.get('status') == 'done':
            return None
        return work
    return None


def _dividend_monthly_lag() -> tuple[str | None, int | None]:
    """最近一次 status=done 的完成日与其距今天数；无记录返回 (None, None)。"""
    finished = [str(s.get('updated_at') or '')[:10] for _, s in _dividend_monthly_states()
                if s.get('status') == 'done']
    if not finished:
        return None, None
    try:
        last = date.fromisoformat(max(finished))
    except ValueError:
        return None, None
    return last.isoformat(), (date.today() - last).days


def _dividend_monthly_due(days: int) -> tuple[bool, str]:
    """距最近一次 status=done 的完成日 ≥ days，或存在未完成断点，即到期。"""
    if _dividend_monthly_resume_dir() is not None:
        return True, '存在未完成断点，续跑'
    last, age = _dividend_monthly_lag()
    if age is None:
        return True, '无完成记录'
    return age >= days, f'上次完成 {last}，距今 {age} 天 / 阈值 {days} 天'


def _note_dividend_monthly_skip(reason: str, why: str, days: int,
                                target: date | None) -> None:
    """月度分红跳过留痕：统一日志事件 + 告警行（不改变失败判据，只求可检索）。

    ``reason``：``not_due``（未到期）/ ``timeout``（超时被杀）。事件里带上次成功
    日期与距今天数，避免「分红几轮没更新而没人知道」。
    """
    last, age = _dividend_monthly_lag()
    _log_event({'event': 'dividend_monthly_skip', 'reason': reason, 'why': why,
                'last_success': last, 'days_since_success': age,
                'threshold_days': days,
                'target_date': target.isoformat() if target else None,
                'ts': datetime.now().isoformat(timespec='seconds')})
    logger.warning('[daily] 月度分红全量跳过（{}）：{}；上次成功 {}，距今 {} 天，阈值 {} 天',
                   reason, why, last or '无记录', '?' if age is None else age, days)


def _dividend_monthly_lag_warning(threshold: int) -> str | None:
    """月度分红滞后告警行（走已有 warning 通道，不计 error、不改退出码）。"""
    last, age = _dividend_monthly_lag()
    if age is None or threshold <= 0 or age <= threshold:
        return None
    return (f'[WARNING] dividend_monthly（月度分红全量）· stale_state：'
            f'上次成功 {last}，距今 {age} 天（阈值 {threshold} 天）')


def _step_dividend(plan: _Plan, args: argparse.Namespace) -> tuple[bool, str]:
    """分红日频增量（非致命）：基金年度批量 + 个股近两报告期，只追加/补缺。

    脚本内按源隔离失败：失败源不写盘、不删行，另一源照常；受影响标的的复权
    因子与行情内嵌副本在同一步重建。这里只把会写的件登记进 manifest 白名单，
    并从状态台账取受影响标的登记行情路径。
    """
    if args.skip_dividend_refresh:
        return _skip('已跳过（--skip-dividend-refresh）')
    if not args.allow_remote:
        return _skip('未允许联网，跳过（只告警）')
    plan.expected.update(AUX_DIVIDEND_OUTPUTS)
    code = _run_module(
        [sys.executable, str(ROOT / 'tools' / 'refresh_dividend_daily.py'),
         '--store-root', str(plan.root), '--date', plan.latest.isoformat(),
         '--bootstrap-days', str(args.dividend_bootstrap_days)], '分红日频增量',
        timeout=900)
    state_path = plan.root / 'meta' / 'dividend_status' / 'daily_refresh_state.json'
    try:
        state = json.loads(state_path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        state = {}
    last = state.get('last_result') or {}
    sources = (last.get('sources') if last.get('target') == plan.latest.isoformat() else None) or {
        kind: state.get(kind) or {} for kind in ('fund', 'stock')}
    notes: list[str] = []
    for kind in ('fund', 'stock'):
        item = sources.get(kind) or {}
        codes = [str(value) for value in (item.get('affected_codes') or [])]
        if codes:
            _register_quote_paths(plan, kind, codes)
            plan.expected.update(AUX_FACTOR_OUTPUTS)
        if item.get('ok') and not item.get('skipped'):
            rows = item.get('added_rows', item.get('appended_rows', 0))
            notes.append(f'{kind} 新增 {int(rows or 0)} 行 / 影响 {len(codes)} 只')
        elif not item.get('ok'):
            notes.append(f'{kind} 失败：{str(item.get("error") or "-")[:60]}')
    detail = ' | '.join(notes) or '无增量'
    return code == 0, f'{detail} | rc={code}'


def _step_events(plan: _Plan, args: argparse.Namespace) -> tuple[bool, str]:
    """公告事件库日更（非致命）：逐自然日抓取 → 稳定化收敛 → 追加入库。

    ``--allow-empty`` 是硬要求：单日窗口下稀疏关键词（如「重大合同」）常态返回
    结构正常的 ``totalRecordNum=0``，不加该开关会在第一个空关键词处判失败并停止，
    整轮补采无法推进（2026-11-24 实测）；结构异常（非 dict / 缺键 / 类型错）仍按
    失败处理。覆盖声明 ``coverage.end`` 由 ``update_events`` 在逐日分片齐全且
    无失败日时随数据自动前移，不再依赖人工隔日推进。
    """
    if not args.allow_remote:
        return _skip('未允许联网，跳过（只告警）')
    plan.expected.update(AUX_EVENTS_OUTPUTS)
    code = _run_module(
        [sys.executable, str(ROOT / 'tools' / 'update_events.py'),
         '--store-root', str(plan.root), '--date', plan.latest.isoformat(),
         '--allow-empty'], '公告事件库日更', timeout=900)
    return code == 0, f'rc={code}'


def _step_margin(plan: _Plan, args: argparse.Namespace) -> tuple[bool, str]:
    """融资融券明细日更（非致命）。

    两融按 T+1 发布：工具内部只补 ``day < today`` 且未完成的交易日，源端当天
    尚无数据时以 ``[SKIP]`` 跳过（不记失败、不推进进度），下一轮自动重试；
    真正的行数异常/接口失败仍返回 1。--end 传目标交易日，--start 用工具默认
    （状态文件已完成的日期零请求）。
    """
    if not args.allow_remote:
        return _skip('未允许联网，跳过（只告警）')
    code = _run_module(
        [sys.executable, str(ROOT / 'tools' / 'fetch_margin_detail.py'),
         '--end', plan.latest.isoformat()], '融资融券明细日更', timeout=900)
    return code == 0, f'rc={code}'


def _sw_index_paths(root: Path) -> set[str]:
    """801xxx 分片的正式件与侧车（白名单用；只登记已存在的文件）。"""
    out: set[str] = set()
    for path in (root / 'quotes' / 'index' / 'sh').glob('801*.parquet'):
        rel = path.relative_to(root).as_posix()
        out.add(rel)
        out.add(Path(rel).with_suffix('.manifest.json').as_posix())
    return out


#: 尾缺口登记表：源端发布晚于日更时登记，次日日更自动重试一次，补齐后销号。
TAIL_GAP_REGISTRY_REL = 'meta/registry/tail_gap_pending.json'
#: 已销号条目保留条数（只用于追溯，不影响业务）。
TAIL_GAP_CLOSED_KEEP = 20


def _load_tail_gap_registry(root: Path) -> dict[str, Any]:
    path = root / TAIL_GAP_REGISTRY_REL
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        payload = {}
    if not isinstance(payload, dict):
        payload = {}
    if not isinstance(payload.get('pending'), dict):
        payload['pending'] = {}
    if not isinstance(payload.get('closed'), list):
        payload['closed'] = []
    return payload


def _save_tail_gap_registry(root: Path, payload: dict[str, Any]) -> None:
    path = root / TAIL_GAP_REGISTRY_REL
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix('.json.tmp')
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=1), encoding='utf-8')
    os.replace(tmp, path)


def _track_tail_gap(root: Path, source: str, *, target: date, dataset: str,
                    gap: dict[str, Any]) -> str:
    """登记 / 重试 / 销号一条尾缺口；只写登记表，不改数据、不判失败。

    * 首次观测到 ``tail_gap`` → 登记（第 1 次观测，等次日日更自动重试）；
    * 次日仍缺 → 置 ``source_lag``（源端按 T+1 发布，属正常晚发布，不是不覆盖）；
    * 此后每次实际抓取仍缺 → 如实累加 ``attempts`` 并刷新登记，但不再加压重试；
    * 缺口消失 → 销号，追加一条 closed 记录并写 ``tail_gap_closed`` 事件。

    ``attempts`` 语义：日更每次实际抓取后观测到的次数（每次 +1），不是「连续
    失败重试」计数，也不是固定封顶的 2；窗口内补齐时即为「第 N 次观测补到」。

    返回一行中文结论；无缺口且无历史登记时返回空串（不落盘）。
    """
    payload = _load_tail_gap_registry(root)
    pending: dict[str, Any] = payload['pending']
    closed: list[dict[str, Any]] = payload['closed']
    now = datetime.now().isoformat(timespec='seconds')
    rows = int(gap.get('rows') or 0)
    gap_block = {key: gap.get(key) for key in ('start', 'end', 'rows', 'dates')}
    entry = pending.get(source)

    if rows <= 0:
        if not entry:
            return ''
        filled = list((entry.get('gap') or {}).get('dates') or [])
        entry.update(status='closed', closed_at=now, filled_dates=filled)
        pending.pop(source, None)
        closed.append(entry)
        del closed[:-TAIL_GAP_CLOSED_KEEP]
        _save_tail_gap_registry(root, payload)
        _log_event({'event': 'tail_gap_closed', 'source': source,
                    'filled_dates': filled, 'attempts': entry.get('attempts'),
                    'first_seen': entry.get('first_seen'), 'ts': now})
        return (f'尾缺口已补齐并销号（{len(filled)} 个交易日，'
                f'第 {int(entry.get("attempts") or 0)} 次观测补到）')

    if entry is None:
        pending[source] = {
            'source': source, 'dataset': dataset, 'target': target.isoformat(),
            'first_seen': now, 'last_attempt': now, 'attempts': 1,
            'status': 'pending', 'gap': gap_block,
        }
        detail = (f'尾缺口 {gap_block["start"]}~{gap_block["end"]} 已登记'
                  f'（{rows} 个交易日，次日日更自动重试一次）')
        _log_event({'event': 'tail_gap_registered', 'source': source,
                    'gap': gap_block, 'target': target.isoformat(), 'ts': now})
    elif entry.get('status') == 'source_lag':
        entry['attempts'] = int(entry.get('attempts') or 0) + 1
        entry.update(last_attempt=now, target=target.isoformat(), gap=gap_block)
        detail = (f'尾缺口仍在 {gap_block["start"]}~{gap_block["end"]}'
                  f'（源端按 T+1 发布、待下一轮补，第 {entry["attempts"]} 次观测；'
                  f'保留登记，不加压重试）')
        _log_event({'event': 'tail_gap_open', 'source': source,
                    'gap': gap_block, 'status': 'source_lag',
                    'attempts': entry['attempts'], 'ts': now})
    else:
        entry['attempts'] = int(entry.get('attempts') or 0) + 1
        entry.update(status='source_lag', last_attempt=now,
                     target=target.isoformat(), gap=gap_block)
        detail = (f'尾缺口仍在 {gap_block["start"]}~{gap_block["end"]}'
                  f'（首次自动重试仍缺，源端按 T+1 发布、待下一轮补，'
                  f'第 {entry["attempts"]} 次观测；保留登记，不加压重试）')
        _log_event({'event': 'tail_gap_retried', 'source': source,
                    'gap': gap_block, 'attempts': entry['attempts'], 'ts': now})
    _save_tail_gap_registry(root, payload)
    return detail



def _step_sw_index(plan: _Plan, args: argparse.Namespace) -> tuple[bool, str]:
    """申万一级行业指数增量（非致命）：只追加源端已有的新日期。

    源端 trend 接口返回全历史，无区间参数；本步仍按「本地末根之后」筛选，
    重复执行不产生重复行。口径不追 T 日：源端 OHLC 落后时记侧车 ``tail_gap``，
    由保鲜体检按「已知源端滞后」放行，不判数据断裂。尾缺口同时登记到
    ``meta/registry/tail_gap_pending.json``：次日日更自动重试一次，补齐后销号。
    """
    if args.skip_sw_index:
        return _skip('已跳过（--skip-sw-index）')
    if not args.allow_remote:
        return _skip('未允许联网，跳过（只告警）')
    plan.expected.update(_sw_index_paths(plan.root))
    stage = ROOT / '_staging' / f'sw_index_{plan.latest:%Y%m%d}'
    summary_path = stage / 'summary.json'
    try:
        summary_path.unlink()
    except OSError:
        pass
    code = _run_module(
        [sys.executable, str(ROOT / 'tools' / 'build_sw_industry_index.py'),
         '--re-pull', '--defer-quotes-manifest',
         '--store-root', str(plan.root), '--stage-dir', str(stage),
         '--summary-json', str(summary_path)], '申万行业指数增量', timeout=600)
    if code != 0:
        return False, f'rc={code}（非致命：只记录，不阻断后续步骤）'
    try:
        summary = json.loads(summary_path.read_text(encoding='utf-8'))
    except (OSError, ValueError) as exc:
        return False, f'rc=0 但汇总不可读：{type(exc).__name__}'
    gap = summary.get('tail_gap') or {}
    added = int(summary.get('added_rows') or 0)
    try:
        gap_note = _track_tail_gap(
            plan.root, 'sw_industry_index', target=plan.latest,
            dataset='quotes/index/sh/801*.parquet', gap=gap)
    except (OSError, ValueError, TypeError) as exc:
        # 登记表写不进去不得反噬已完成的增量；只在本步明细里标出。
        gap_note = f'尾缺口登记失败（{type(exc).__name__}: {exc}）'
    detail = (f'新增 {added:,} 行 / {int(summary.get("codes_added") or 0)} 只'
              f' | 本地末日 {summary.get("local_last")}'
              f' | tail_gap {gap.get("start") or "-"}~{gap.get("end") or "-"}'
              f'（{int(gap.get("rows") or 0)} 个交易日）')
    if added == 0:
        detail = f'无新增（源端停在 {summary.get("source_last")}）| ' + detail
    if gap_note:
        detail += ' | ' + gap_note
    print(f'[日更] 申万行业指数增量 | {detail}')
    return True, detail


def _step_pool(plan: _Plan, args: argparse.Namespace) -> tuple[bool, str]:
    line = _run_pool_refresh(plan, args)
    return '未完成' not in line, (line or '未到期/已跳过')


#: 行情目录级总账：build 收尾回写一次；manifest 步对账前若行情又有变动则再回写。
QUOTES_MANIFEST_REL = 'quotes/manifest.json'


def _refresh_quotes_manifest(root: Path) -> bool:
    """按磁盘实测回写 ``quotes/manifest.json``（原子、幂等），返回是否真的写盘。

    build 收尾（第 4 步）已回写过一次，但其后的期货（第 6 步）等仍会追加行情行，
    总账会再落后（2026-11-27 实测 futures 登记 153,896 行 / 磁盘 153,956 行，差 +60）。
    失败只告警：交回既有汇总对账判据报差异，不把本步判死。
    """
    try:
        from src.data.local_store.build import refresh_quotes_manifest  # noqa: PLC0415

        return bool(refresh_quotes_manifest(root).get('changed'))
    except (OSError, ValueError, RuntimeError, TypeError) as exc:
        logger.error('[daily] quotes/manifest.json 回写失败（{}: {}），总账可能仍滞后',
                     type(exc).__name__, exc)
        return False


def _sync_disk_scan_ledger(root: Path) -> str:
    """把「按磁盘实测补登」的数据集按当天实测再补登一次（幂等）。

    quotes_* / stock_basic / fund_basic 等直写盘、不经 ``write_dataset`` 的数据集，
    ledger 只在人工回填时更新，日更后必然落后磁盘，体检每天报 ``ledger_lag``
    （2026-11-26 / 11-27 连续两天 8 条）。只刷新 ``evidence=disk_scan`` 的登记：
    走受控写入的数据集 writer 记录不被覆盖。
    """
    ledger = root / 'meta' / 'registry' / 'auto_register.json'
    try:
        payload = json.loads(ledger.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return 'ledger 不可读，跳过'
    datasets = payload.get('datasets') if isinstance(payload, dict) else None
    keys = sorted(key for key, entry in (datasets or {}).items()
                  if ((entry or {}).get('last_write') or {}).get('evidence') == 'disk_scan')
    if not keys:
        return '无 disk_scan 登记'
    code = _run_module([sys.executable, str(ROOT / 'tools' / 'backfill_ledger.py'),
                        '--root', str(root), '--only', ','.join(keys), '--force'],
                       'ledger 补登')
    return f'{len(keys)} 个 rc={code}'


def _in_formal_store(root: Path) -> bool:
    """``root`` 是否就是正式库 ``data/local_store``（只有它下面的侧车会被自动埋点）。"""
    try:
        from src.data.changelog import repo_root  # noqa: PLC0415

        formal = Path(repo_root()) / 'data' / 'local_store'
        return os.path.normcase(os.path.abspath(root)) == os.path.normcase(
            os.path.abspath(formal))
    except (OSError, ValueError):
        return False


def _record_sidecar_refresh(refreshed: int, started: datetime, ended: datetime,
                            root: Path) -> None:
    """侧车 ``*.manifest.json`` 批量回写只记 1 条汇总（B）。

    逐件埋点会把 9,176 行/日写进台账，而侧车是派生记账，可由 manifest 步幂等重算；
    数据文件本身的 create/update 记账不受影响。汇总行带件数与起止时分，便于追溯。
    仅当 store 根就是正式库时记录：临时 store / ``--store-root`` 指向别处时，
    侧车本就不在正式层、不会被埋点，也就不该出现汇总行。
    """
    if refreshed <= 0 or not _in_formal_store(root):
        return
    try:
        from src.data import changelog  # noqa: PLC0415

        changelog.append_event(
            action='update',
            path='data/local_store',
            task='daily_update.sidecar_refresh',
            reason=(f'侧车 manifest 批量回写 {refreshed} 件'
                    f'（{started:%H:%M:%S}~{ended:%H:%M:%S}）；'
                    '逐件埋点按 manifest 步汇总，数据文件记账不变'),
            sha256='',
            size_bytes=None,
            dedupe_window_seconds=0,
        )
    except Exception as exc:  # noqa: BLE001 - 汇总记不上不得反噬已完成的回写
        logger.warning('[daily] 侧车回写汇总台账写入失败（{}: {}）',
                       type(exc).__name__, exc)


def _write_manifest_summary(summary: dict[str, Any]) -> Path | None:
    """把对账摘要落到 ``work/logs/manifest_reconcile_summary_<日期>.json``。

    供后继会话直接读结构化摘要（件数 / 通过失败 / 耗时 / gap / cache），不必回读
    1MB+ 全量 console 日志。落盘失败只告警，不影响已完成的回写与对账。
    """
    day = str(summary.get('date') or date.today().isoformat()).replace('-', '')
    path = WORK_LOG_DIR / f'manifest_reconcile_summary_{day}.json'
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(summary, ensure_ascii=False, indent=2),
                        encoding='utf-8')
    except OSError as exc:
        logger.warning('[daily] 对账摘要落盘失败（不影响判定）：{}', exc)
        return None
    _log_event({'event': 'manifest_reconcile_summary', 'pid': os.getpid(),
                'path': str(path), 'ok': summary.get('ok'),
                'changed_files': summary.get('changed_files'),
                'failed': (summary.get('verify') or {}).get('failed'),
                'total_s': (summary.get('timings_s') or {}).get('total')})
    return path


def _quote_sidecar_ledger_only() -> bool:
    """行情逐件侧车是否停写。

    开关 ``QUANT_QUOTES_SIDECAR_MODE`` 缺省 ``sidecar``＝照旧写逐件侧车（读侧
    仍读它，今天不写会让新日期缺侧车）；``ledger``＝停写逐件侧车、只写 kind
    级台账，须读侧接线完成后另行开启。
    """
    from src.utils.env_settings import quotes_sidecar_mode  # noqa: PLC0415

    return quotes_sidecar_mode() == 'ledger'


def _is_quote_side_rel(rel: str) -> bool:
    """是否为行情逐件文件（``quotes/<kind>/<market>/<code>.parquet``）。"""
    return rel.startswith('quotes/') and rel.endswith('.parquet')


def _quote_sidecar_fresh(root: Path, rel: str) -> bool:
    """逐件侧车是否写在该行情件之后（``ledger`` 模式下侧车只在新建时写一次）。

    侧车早于行情件＝建件时快照、不参与日更记账，不能拿来跟 kind 台账逐字段比：
    行情每天全库追加一行，按旧快照比会把 9k+ 件都算成「台账与侧车冲突」。
    """
    try:
        sidecar = (root / rel).with_suffix('.manifest.json')
        return sidecar.stat().st_mtime_ns >= (root / rel).stat().st_mtime_ns
    except OSError:
        return False


def _is_quote_kind_ledger(rel: str) -> bool:
    """是否为 kind 级台账（``quotes/<kind>/ledger.json``，派生记账，非数据表）。"""
    parts = rel.split('/')
    return (len(parts) == 3 and parts[0] == 'quotes'
            and parts[2] == 'ledger.json')


def _quote_ledger_node(root: Path, rel: str) -> dict[str, Any] | None:
    """行情件的 kind 台账条目（``rows/bytes/sha256/last_date``）；未登记返回 None。"""
    from src.data.local_store.store import quote_ledger_facts  # noqa: PLC0415

    return quote_ledger_facts(root, rel)


def _write_quote_ledgers(root: Path, facts: dict[str, dict[str, Any]]) -> dict[str, Any]:
    """ledger 模式：把本轮改动的行情逐件件写进 kind 级台账（停写侧车的承接方）。

    事实复用 manifest 步已算好的 ``rows`` / ``bytes`` / ``sha256``，不再逐件
    重哈希；台账条目 ``(bytes, mtime_ns)`` 命中上一版时整条复用。
    """
    from src.data.local_store.store import LocalQuoteStore  # noqa: PLC0415

    store = LocalQuoteStore(root)
    by_kind: dict[str, dict[str, dict[str, Any]]] = {}
    for rel, fact in facts.items():
        if not _is_quote_side_rel(rel):
            continue
        parts = rel.split('/')
        if len(parts) < 3:
            continue
        by_kind.setdefault(parts[1], {})[Path(rel).stem] = {
            'rows': fact.get('rows'), 'bytes': fact.get('bytes'),
            'sha256': fact.get('sha256'),
        }
    out: dict[str, Any] = {}
    for kind, updates in sorted(by_kind.items()):
        out[kind] = store.write_kind_ledger(kind, updates=updates)
    return out

def _quote_date_span(path: Path, column: str) -> tuple[str, str] | None:
    """行情件日期列的首末交易日；读不出返回 None（不猜）。"""
    try:
        series = pl.read_parquet(path, columns=[column])[column]
        low, high = series.min(), series.max()
    except (OSError, pl.exceptions.PolarsError):
        return None
    if low is None or high is None:
        return None
    return str(low)[:10], str(high)[:10]


def _new_quote_sidecar(root: Path, rel: str, fact: dict[str, Any]) -> dict[str, Any]:
    """为新增行情件按磁盘实测生成逐件侧车载荷（只写事实字段，语义留给产者）。"""
    path = root / rel
    columns = list(fact.get('columns') or [])
    payload: dict[str, Any] = {
        'path': rel,
        'ts_code': path.stem,
        'rows': fact.get('rows'),
        'bytes': fact.get('bytes'),
        'sha256': fact.get('sha256'),
    }
    if columns:
        payload['columns'] = columns
    date_column = next((name for name in ('date', 'trade_date') if name in columns), None)
    span = _quote_date_span(path, date_column) if date_column else None
    if span is not None:
        payload['stats'] = {
            'rows': fact.get('rows'), 'start': span[0], 'end': span[1]}
    payload['generated_at'] = datetime.now().isoformat(timespec='seconds')
    payload['note'] = ('自动补建：manifest 步按磁盘实测为新增行情件写逐件侧车；'
                       '只记 rows/bytes/sha256/columns 与 stats 的 rows/start/end，'
                       'dataset/authority/semantics 等语义字段留给产者补')
    return payload


def _create_missing_quote_sidecars(root: Path, facts: dict[str, dict[str, Any]]) -> int:
    """给本轮新增的行情件补建逐件侧车（已存在的一律不动），返回补建件数。

    ``ledger`` 模式下逐件侧车已整体停写（记账由 ``quotes/<kind>/ledger.json``
    承接），本函数同样停写：否则下一轮会把已停写/已删的侧车按本轮 changed 集
    全部补建回来，与「停写侧车」的开关语义自相矛盾。故该模式下直接跳过、零写盘。
    ``sidecar`` 模式下只补「缺失」、不改既有件；幂等，二次调用不再写盘。
    """
    if _quote_sidecar_ledger_only():
        logger.info('[daily] 行情逐件侧车停写（QUANT_QUOTES_SIDECAR_MODE=ledger）：'
                    '跳过新增件补建，记账以 kind 台账为准')
        return 0
    created = 0
    for rel in sorted(facts):
        if not _is_quote_side_rel(rel):
            continue
        sidecar = (root / rel).with_suffix('.manifest.json')
        if sidecar.exists():
            continue
        payload = _new_quote_sidecar(root, rel, facts[rel])
        text = json.dumps(payload, ensure_ascii=False, indent=2) + '\n'
        write_text_atomic(text, sidecar)
        created += 1
    return created


def _resweep_quote_sidecars(root: Path, cache: FactsCache | None, workers: int) -> int:
    """修正 quotes 侧车 ``stats`` 块里与磁盘不符的 ``rows`` / ``start`` / ``end``。

    侧车 ``stats`` 是人工登记块，行数是追加进去的、块本身没人回写：2026-12-26 实测
    10,961 件带 ``stats`` 的行情侧车里 9,165 件 ``rows`` 停在旧值、``end`` 停在
    2026-11-13（顶层 ``rows`` 已 6457 / ``stats.rows`` 6422），面板据此判断的末日
    比实际最新交易日落后 6 周。本函数按盘面实测收口：``rows`` 与事实一致即跳过
    （不读日期列、不写盘），不一致才交给 :func:`refresh_manifest_files` 重算。
    幂等，一致时零写盘。

    ``ledger`` 模式下逐件侧车已由 kind 台账（``quotes/<kind>/ledger.json``）承接，
    侧车只在新建时按实测写一次、此后不再按日同步：行情每天全库追加一行，同步
    ``stats`` 会把 9k+ 件侧车的 mtime 逐日刷新，镜像每次都要重拷整批
    （2026-12-30 实测 9,145 件修正 → 9,236 件 mtime 刷新 → 镜像 18,608 件未降）。
    故该模式下本函数直接跳过，统计口径以台账为准。
    """
    if _quote_sidecar_ledger_only():
        return 0
    sides = sorted((root / 'quotes').rglob('*.manifest.json'))

    def _one(manifest: Path) -> int:
        try:
            payload = json.loads(manifest.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            return 0
        stats = payload.get('stats')
        if not isinstance(stats, dict):
            return 0
        parquet = manifest.with_name(manifest.name.replace('.manifest.json', '.parquet'))
        if not parquet.is_file():
            return 0
        try:
            facts = file_facts(parquet, cache)
        except OSError:
            return 0
        if facts.get('rows') is not None and int(stats.get('rows') or -1) == int(facts['rows']):
            return 0
        return len(refresh_manifest_files(
            manifest, root, [parquet], facts_cache=cache,
            facts={parquet.relative_to(root).as_posix(): facts}))

    return sum(_parallel_map(_one, sides, workers))


def _step_manifest(plan: _Plan, args: argparse.Namespace,
                   state: dict[str, Any]) -> tuple[bool, str]:
    """回写本次改动件的 manifest，并做逐件对账与预期差集检查（致命步）。

    哈希/行数走 ``work/cache/manifest_facts.json`` 增量复用：``(path, size, mtime)``
    全一致才复用，任一项变化即重算；``QUANT_MANIFEST_FULL_HASH=1`` 可强制全量重算。
    复用的只是「同一文件的事实怎么取」，变更集判定与逐件对账判据均不改变。
    每件数据文件只取一次事实，回写 / 对账 / 摘要共用；侧车回写期间关闭逐件埋点，
    改为 1 条汇总（见 :func:`_record_sidecar_refresh`）。
    """
    root = plan.root
    workers = manifest_parallel_workers()
    t0 = time.perf_counter()
    # 直写盘数据集的 ledger 补登与行情总账回写都放在取变更集之前：两者都是本步
    # 的合法写盘，先做完再对账，才不会把自家写入判成「预期外改动」。
    _sync_disk_scan_ledger(root)
    t_ledger = time.perf_counter()
    cache = _manifest_facts_cache(bool(getattr(args, 'manifest_full_hash', False)))
    changed = _walk(root, plan.marker_ts)
    t_walk = time.perf_counter()
    if any(rel.startswith('quotes/') and rel.endswith('.parquet') for rel in changed):
        _refresh_quotes_manifest(root)
    # 行情总账由 build/本步回写，无逐件产者；不登记就会被判「预期外改动」
    # （2026-11-27 实测：差异 1 件 → 致命失败 exit=1）。
    plan.expected.add(QUOTES_MANIFEST_REL)
    data_facts = _changed_data_facts(root, changed, cache)
    # 新增行情件在本步内补建逐件侧车（只补缺失，不动既有件）：ledger 模式下该
    # 补建整体跳过（见 :func:`_create_missing_quote_sidecars`），记账改由 kind 台账承接。
    with suspend_changelog_recording():
        created_sidecars = _create_missing_quote_sidecars(root, data_facts)
    if created_sidecars:
        logger.info('[daily] 新增行情件补建逐件侧车 {} 件', created_sidecars)
    if _quote_sidecar_ledger_only():
        # ledger 模式：停写逐件侧车，本轮改动件的记账改由 kind 级台账承接。
        ledger = _write_quote_ledgers(root, data_facts)
        if ledger:
            logger.info('[daily] 行情 kind 台账已写：{}', ledger)
    t_facts = time.perf_counter()
    # 一次性解析本批改动件的 sidecar / 目录 manifest，回写与对账共用同一份结果：
    # 每件只解析一次、路径只做纯字符串归一，不再逐件 Path.resolve()（见 _ManifestIndex）。
    index = _ManifestIndex(root)
    manifests: list[Path] = []
    for rel in data_facts:
        path = root / rel
        manifests.append(path.with_suffix('.manifest.json'))
        manifests.append(path.parent / 'manifest.json')
    index.preload(manifests, workers)
    started = datetime.now()
    with suspend_changelog_recording():
        refreshed = _refresh(root, changed, cache, data_facts, workers=workers,
                             index=index)
    t_refresh = time.perf_counter()
    _record_sidecar_refresh(refreshed, started, datetime.now(), root)
    # 历史遗留：侧车 ``stats`` 块不随追加回写，休市档长期没有 manifest 步更没人收口。
    # 放在对账之前，同一轮就能把 rows/start/end 与盘面实测拉平；与上面的批量回写
    # 同口径挂起 changelog 逐件记录（9k+ 件逐条写盘会淹没变更流水）。
    with suspend_changelog_recording():
        stats_fixed = _resweep_quote_sidecars(root, cache, workers)
    # 新表（如地域成分 / 地域映射）此前只告警「未登记」而不入账：补登放在对账之前，
    # 本轮就能核到，且只追加缺失条目，已有条目与统计值一律不动。
    registered = _register_missing_entries(root, data_facts, index)
    report = _verify(root, changed, plan.expected, plan.coverage, _coverage(root),
                     cache, data_facts, workers=workers, index=index,
                     missing=getattr(plan, 'missing_expected', ()))
    t_verify = time.perf_counter()
    digest = _sha256_text(
        f'{rel}:'
        + (data_facts[rel]['sha256'] if rel in data_facts
           else file_facts(root / rel, cache)['sha256'])
        for rel in sorted(changed)
        if (root / rel).is_file())
    for rel in report['unregistered']:
        logger.warning('[daily] 未登记（manifest 无该件条目）：{}', rel)
    remaining, _ = _plan_gaps(_coverage(root), plan.latest, plan.data_types,
                              plan.codes, args.max_gap_days)
    known_unserved, remaining = _split_known_unserved(root, remaining)
    known_source_lag, remaining = _split_source_lag(root, remaining)
    if known_unserved:
        logger.info('[daily] 已知源端未服务缺口 {} 个（不计缺口，登记见 {}）',
                    len(known_unserved), UNSERVED_REL)
    if known_source_lag:
        logger.info('[daily] 已登记源端滞后缺口 {} 个（tail_gap_pending source_lag，'
                    '标注为「已登记待源端」不计未登记真缺口，登记见 {}）',
                    len(known_source_lag), TAIL_GAP_REGISTRY_REL)
    if remaining:
        logger.warning('[daily] 仍有缺口 {} 个（采集侧无新增/未服务，按 DG-35 不再复跑，'
                       '需补请另开批次）', len(remaining))
    state.update(changed=changed, report=report, digest=digest)
    cache.save()
    t_end = time.perf_counter()
    detail = (f'变更 {len(changed)} 件 | manifest 回写 {refreshed} 条 | '
              f'新建侧车 {created_sidecars} 件 | '
              f'侧车 stats 修正 {stats_fixed} 件 | '
              f'补登 {registered} 条 | '
              f"+{report['added']:,}/-{report['deleted']:,} 行 | 差异 {len(report['problems'])} | "
              f'哈希 重算 {cache.recomputed}/复用 {cache.hits} | 并发 {workers}')
    if report['problems']:
        detail += ' | ' + '；'.join(report['problems'][:3])
    try:
        cache_bytes = cache.path.stat().st_size
    except OSError:
        cache_bytes = None
    summary = {
        'schema': 1,
        'generated_at': datetime.now().isoformat(timespec='seconds'),
        'date': plan.latest.isoformat(),
        'workers': workers,
        'changed_files': len(changed),
        'data_files': len(data_facts),
        'refresh': {'manifests': refreshed, 'registered': registered},
        'verify': {
            'checked': report['checked'],
            'passed': report['checked'] - report['failed'],
            'failed': report['failed'],
            'mismatch_count': len(report['mismatches']),
            'unregistered_count': len(report['unregistered']),
            'unexpected_count': len(report['unexpected']),
            'expected_missing_count': len(report['expected_missing']),
            'summary_problem_count': len(report['summary_problems']),
            'problems': report['problems'][:200],
            'problems_truncated': max(0, len(report['problems']) - 200),
            'unregistered': report['unregistered'][:200],
            'unexpected': report['unexpected'][:200],
            'mismatches': report['mismatches'][:200],
        },
        'rows': {'added': report['added'], 'deleted': report['deleted']},
        'gap': {
            'remaining': len(remaining),
            'known_unserved': len(known_unserved),
            'known_source_lag': len(known_source_lag),
            'remaining_sample': [
                {k: item.get(k) for k in ('data_type', 'ts_code', 'local_end')}
                for item in remaining[:10]],
        },
        'timings_s': {
            'ledger_sync': round(t_ledger - t0, 2),
            'walk': round(t_walk - t_ledger, 2),
            'facts_hash': round(t_facts - t_walk, 2),
            'refresh': round(t_refresh - t_facts, 2),
            'verify': round(t_verify - t_refresh, 2),
            'digest_and_gap': round(t_end - t_verify, 2),
            'total': round(t_end - t0, 2),
        },
        'cache': {
            'path': cache.path.as_posix(),
            'bytes': cache_bytes,
            'hits': cache.hits,
            'misses': cache.misses,
            'recomputed': cache.recomputed,
        },
        'digest': digest,
        'ok': not report['problems'],
    }
    _write_manifest_summary(summary)
    return not report['problems'], detail


def _step_clean_set(plan: _Plan) -> tuple[bool, str]:
    code = _run_module(
        [sys.executable, '-m', 'src.data.quality.clean_set', 'build',
         '--as-of', plan.latest.isoformat(), '--root', str(plan.root)], '洁净集快照')
    return code == 0, f'as_of {plan.latest} | rc={code}'


def _step_backup() -> tuple[bool, str]:
    code = _run_module([sys.executable, str(ROOT / 'tools' / 'backup_critical_assets.py')],
                       '不可重建资产备份')
    return code == 0, f'rc={code}'


def _step_mirror_sync(plan: _Plan) -> tuple[bool, str]:
    """数据镜像同步 + 两仓对账（非致命）：镜像落后当场补齐，补齐后仍不一致才告警。

    ``data/local_store``、``reports``、``_backup/snapshots`` 在备份仓是 ``.gitignore``
    的磁盘镜像，git 范围的对账看不到；只靠人工 ``--sync`` 时，重建大量分片后很容易
    整批漏同步（2026-12-19 实测备份侧落后 75 个文件）。本步带 ``--sync`` 跑一次对账：
    镜像范围内缺失/落后当场 ``copy2`` 并复算，git 跟踪文件的缺失/落后/只在备份侧
    与补齐后仍不一致的镜像文件才判失败，清单由对账工具写 ``work/logs/``。

    非致命（在 ``WARNING_STEP_KEYS`` 内）：命中差异记 warning 并进入收尾摘要的
    失败列表，不改日更退出码。2026-12-29 起镜像分两档：原始件每日判定，可重建派生物
    只在压实日同步（非压实日派生物记 ``deferred`` 并返回 ok），压实失败与原始件差异
    仍走 warning 通道。
    """
    proc = subprocess.run(
        [sys.executable, str(ROOT / 'tools' / 'backup_consistency_check.py'),
         '--json', '--sync'],
        cwd=str(ROOT), capture_output=True, text=True,
        encoding='utf-8', errors='replace')
    if proc.returncode == 3:
        return False, '已有备份在进行（backup.lock），本步未执行'
    if proc.returncode == 2:
        tail = (proc.stderr or proc.stdout or '').strip().splitlines()
        return False, f'镜像同步未跑通 rc={proc.returncode}：{tail[-1][:200] if tail else "无输出"}'
    try:
        payload = json.loads(proc.stdout)
    except ValueError:
        tail = (proc.stderr or proc.stdout or '').strip().splitlines()
        return False, f'对账输出不可解析：{tail[-1][:200] if tail else "无输出"}'
    copied = payload.get('copied', 0)
    if proc.returncode == 0:
        if payload.get('compaction_due'):
            return True, (f'镜像补齐 {copied} 个文件；派生物压实完成'
                          f'（{payload.get("compaction_reason", "?")}，水位戳已回写）')
        deferred = payload.get('deferred', 0)
        if deferred:
            stale = payload.get('compaction_stale_days', -1)
            age = (f'，距上次压实 {stale} 天'
                   if isinstance(stale, int) and stale >= 0 else '')
            failure = payload.get('compaction_last_failure') or {}
            if failure.get('failed_at'):
                # 压实失败次日 compaction_due 回到 not_due，输出若不做区分，
                # 「失败后的等待」与健康降档长得一样（红线②）。持续显式告警，
                # 直到压实真正成功清掉 last_failure。
                detail = (f'镜像补齐 {copied} 个文件；上次压实失败于 '
                          f'{failure.get("failed_at", "?")}'
                          f'（{failure.get("reason", "?")}），'
                          f'派生物 {deferred} 件仍未压实{age}；'
                          '压实日（间隔或本周最后交易日）将重试')
                logger.warning('[daily] 数据镜像同步告警：{}', detail)
                return False, detail
            return True, (f'镜像补齐 {copied} 个文件；派生物 {deferred} 件未到压实期'
                          f'（周期 {payload.get("compaction_interval_days", 0)} 天{age}，'
                          '跳过、不判落后）')
        return True, f'镜像补齐 {copied} 个文件，两仓一致'
    residual = list(payload.get('mirror_residual') or [])[:5]
    git_extra = list(payload.get('git_extra') or [])[:5]
    detail = (f"原始件缺失 {payload.get('raw_missing_count', 0)} / "
              f"落后 {payload.get('raw_behind_count', 0)}；"
              f"派生物缺失 {payload.get('derived_missing_count', 0)} / "
              f"落后 {payload.get('derived_behind_count', 0)}；"
              f"git 缺失 {payload.get('git_missing_count', 0)} / "
              f"落后 {payload.get('git_behind_count', 0)} / "
              f"只在备份侧 {payload.get('git_extra_count', 0)}；"
              f"镜像补齐 {copied} / 补后仍不一致 {payload.get('mirror_residual_count', 0)}")
    if payload.get('compaction_due'):
        # 压实失败必须显式点名，不得与「未到压实日」混为一谈（红线②）。
        detail = f"派生物压实失败（{payload.get('compaction_reason', '?')}）：" + detail
    samples = f"；样例 {', '.join([*git_extra, *residual])}" if (git_extra or residual) else ''
    detail += f"{samples}；清单 {payload.get('report_path', '?')}"
    logger.warning('[daily] 数据镜像同步告警：{}', detail)
    return False, detail


#: gate_<日>.json ``version_audit.stale`` 的派生表 → 日更链内可重建它的步骤键。
#: 依据 ``src.data.data_version.DERIVED_TABLES`` 注册表逐表核对各 producer 在
#: ``STEP_PLAN`` 命令字典里的实际落点（2027-01-02）：换手率派生随本地行情构建、
#: ETF 候选池随 pool 周更、分层表随 universe_layers 周更。不在映射内的表
#: （如 research_inputs/analysis_monthly）不在日更链内，只能研究工具手工重建。
GATE_STALE_TABLE_TO_STEP: dict[str, str] = {
    'meta/multi_asset/etf_pool.parquet': 'pool',
    'meta/breadth/breadth_daily.parquet': 'breadth',
    'meta/breadth/breadth_ma_daily.parquet': 'breadth_ma',
    'factors/stock_turnover.parquet': 'build',
    'meta/st/st_intervals.parquet': 'st',
    'meta/universe/layers/l5_pool.parquet': 'universe_layers',
    'meta/state/state_vector_daily.parquet': 'state_vector',
}


def _gate_resume_hint_from_report(payload: dict) -> str:
    """从已解析的 ``gate_<日>.json`` 生成精确续跑建议（纯函数，便于测试）。

    12-29 实测教训：gate 判 ``stale_two_days`` 失败后人工尾段整体重跑多花 369s，
    root cause 是「落后表未重建 → 人工整段重跑」。这里把 ``version_audit.stale``
    映射到日更链内的重建步骤，按 ``STEP_PLAN`` 顺序取最早步骤给出
    ``--resume-from`` 命令——resume-from 语义是从该步跑至尾段，天然覆盖
    「重建落后表 + 复验 gate」，并自动跳过 backup/consistency 等与重建无关的前序。
    """
    audit = (payload.get('checks') or {}).get('version_audit') or {}
    stale = [str(name) for name in (audit.get('stale') or [])]
    if not stale:
        return ''
    order = [spec[0] for spec in STEP_PLAN]
    mapped: dict[str, str] = {}
    outside: list[str] = []
    for table in stale:
        step = GATE_STALE_TABLE_TO_STEP.get(table)
        if step is None or step not in order:
            outside.append(table)
        else:
            mapped.setdefault(step, table)
    two_days = (audit.get('stale_two_days') or {}).get('tables') or []
    suffix = '；其中连续两日落后：' + '，'.join(
        sorted({str(name) for name in two_days})) if two_days else ''
    if not mapped:
        return (f'；stale 表均不在日更链内（{", ".join(outside)}），'
                f'无自动续跑建议，请人工处理{suffix}')
    steps = sorted(mapped, key=order.index)
    pair = '，'.join(f'{table}→{step}' for step, table in
                     sorted(mapped.items(), key=lambda kv: order.index(kv[0])))
    outside_note = f'；链外表（人工处理）：{", ".join(outside)}' if outside else ''
    return (f'；精确续跑：python tools/daily_update.py '
            f'--resume-from {steps[0]}（重建 {pair}）{outside_note}{suffix}')


def _gate_resume_hint(plan: _Plan) -> str:
    """读取当日 ``gate_<日>.json`` 生成续跑建议；报告缺失或不可解析返回空串。"""
    gate_path = ROOT / 'artifacts' / 'data_gate' / f'gate_{plan.latest:%Y%m%d}.json'
    try:
        payload = json.loads(gate_path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return ''
    try:
        return _gate_resume_hint_from_report(payload)
    except Exception:  # noqa: BLE001 - 建议生成失败不得影响 gate 判定本身
        return ''


def _step_gate(plan: _Plan) -> tuple[bool, str]:
    """每日数据门禁：同进程调用 ``tools/daily_data_gate.py``。

    判据、落盘与退出码口径完全不变（仍写 ``artifacts/data_gate/gate_<日>.json``、
    仍以 0/1 决定成败）；只把子进程改成同进程调用，使本轮 ``quality_gate``
    已加载的行情整帧能经共享扫描缓存直接复用，不再重读同一批 parquet。
    """
    from tools import daily_data_gate as module

    label = '每日数据门禁'
    buffer = io.StringIO()
    started = time.perf_counter()
    try:
        with redirect_stdout(buffer):
            code = module.main(['--store-root', str(plan.root)])
    except SystemExit as exc:  # argparse 不会触发，保底与子进程退出码同口径
        code = int(exc.code or 1)
    except Exception as exc:  # noqa: BLE001 - 与子进程崩溃同口径：记失败
        _step_metrics().note_call(label, time.perf_counter() - started)
        return False, f'门禁未跑通：{type(exc).__name__}: {exc}'
    _step_metrics().note_call(label, time.perf_counter() - started)
    _append_console(label, 'stdout', buffer.getvalue())
    detail = f'rc={code}'
    if code != 0:
        # 失败时给出精确续跑建议（stale 表 → 重建步骤 → --resume-from），
        # 替代 12-29 那种人工尾段整体重跑（实测多花 369s）。
        detail += _gate_resume_hint(plan)
    return code == 0, detail


def _step_backup_gate_artifacts() -> tuple[bool, str]:
    """门禁产物补备（非致命）：把 ``artifacts/data_gate/**`` 按备份资产口径补备。

    ``gate`` 步在 ``backup`` 之后才写 ``gate_<日>.json``，备份里永远缺当日版本，
    次日校验必然报「源与备份不一致」。这里复用 ``backup_critical_assets`` 的清单
    口径与复制实现补备该目录并就地更新 manifest；只写备份目录、不写 data/。
    失败（目录为空、manifest 缺失、复制异常）只返回 False 记 warning，
    不改变 ``gate`` 自身的判定与日更退出码。
    """
    try:
        from tools import backup_critical_assets as module
        payload = module.backup_gate_artifacts(ROOT, module.DEFAULT_DEST)
    except Exception as exc:  # noqa: BLE001 - 非致命步，任何异常只记 warning
        return False, f'门禁产物补备失败：{type(exc).__name__}: {exc}'
    return True, (f"补备 {payload['file_count']} 个门禁产物 / "
                  f"{payload['total_bytes']} B → {module.DEFAULT_DEST}")


def _rel_path(path: Path) -> str:
    """仓库内路径转相对 posix；仓库外原样返回（诊断件不参与判定）。"""
    try:
        return path.resolve().relative_to(ROOT).as_posix()
    except ValueError:
        return path.as_posix()


def _l0_gate_items(plan: _Plan, out_dir: Path) -> tuple[list[dict[str, Any]], str]:
    """跑一次 L0 体检（A1–A14），返回 (违规项清单, 错误说明)。

    同进程调用使 L0 与 ``run_daily_quote_gate`` 共用同一份已加载行情整帧（共享
    扫描缓存按「相对路径 + 大小 + mtime」签名失效），A1–A14 的扫描范围、判据与
    容差一律不变；产物仍落 ``out_dir``（``reports/`` 不入库）。
    """
    from src.data.quality import l0_health as module  # noqa: PLC0415

    try:
        module.run_l0_health(plan.root, output_dir=out_dir, docs_dir=out_dir)
    except Exception as exc:  # noqa: BLE001 - 体检失败按非致命告警
        return [], f'L0 体检未跑通：{type(exc).__name__}: {exc}'
    summary_path = out_dir / 'summary.json'
    try:
        summary = json.loads(summary_path.read_text(encoding='utf-8'))
    except (OSError, ValueError) as exc:
        return [], f'L0 体检未跑通：{exc}'
    items: list[dict[str, Any]] = []
    for key, item in sorted((summary.get('items') or {}).items()):
        if str(item.get('status')) != 'violations':
            continue
        items.append({
            'key': key,
            'title': item.get('title') or '',
            'violations': int(item.get('violations') or 0),
            'detail': item.get('detail') or '',
        })
    return items, ''


def _step_quality_gate(plan: _Plan, args: argparse.Namespace,
                       state: dict[str, Any]) -> tuple[bool, str]:
    """质量闸门：L0 体检 A1–A14 + 行情 15 条契约规则，按规则严重度分级。

    位置在行情与复权因子入库之后、下游派生计算之前：只读 ``data/``。
    分级口径沿用 ``rules.RULES`` 既有 ``severity``，不新增判据、不改阈值：
    - ``error`` 级规则（关键列缺失、OHLC/volume 非法、未来交易日、重复键、
      复权因子非法、高低价关系）违规 → 返回 False；本步为致命步 → 退出码非 0。
      可用 ``--allow-quality-gate-violations`` 显式放行，放行时把被放行的规则与
      条数写进 ``reports/`` 清单与 ``quality_gate_release`` 事件留证；
    - ``warning`` 级规则违规、L0 体检未跑通、扫描 0 只标的 → 只告警
      （``WARNING_TAG`` → 终态 warning），不改退出码。

    违规清单落 ``reports/quality_gate_<交易日>/``（不入库），关键数字写进
    ``state['quality_gate']`` 供步骤卡片与收尾汇总显式列出。
    ``--skip-quality-gate`` 可整步关闭（默认开）。
    """
    if getattr(args, 'skip_quality_gate', False):
        return _skip('已跳过（--skip-quality-gate）')
    from src.data.quality.daily_quality_gate import (  # noqa: PLC0415
        blocking_violations,
        run_daily_quote_gate,
        stock_rules,
    )

    trade = plan.latest
    out_dir = QUALITY_GATE_REPORTS / f'quality_gate_{trade.isoformat()}'
    out_dir.mkdir(parents=True, exist_ok=True)
    quote = run_daily_quote_gate(plan.root, trade, output_dir=out_dir)
    l0_items, l0_error = _l0_gate_items(plan, out_dir / 'l0')
    l0_count = sum(int(item['violations']) for item in l0_items)
    total = quote.total + l0_count
    blocking = blocking_violations(quote)
    blocking_count = sum(blocking.values())
    warning_count = quote.total - blocking_count
    released = bool(getattr(args, 'allow_quality_gate_violations', False))

    summary_path = out_dir / 'summary.md'
    lines = [
        f'# 质量闸门 {trade.isoformat()}',
        f'- 行情规则：扫描 {quote.codes_scanned} 只 / {quote.rows_scanned} 行，'
        f'违规 {quote.total} 条；规则 {len(stock_rules())} 条',
        f'- 分级：critical（error 级规则）{blocking_count} 条 / warning 级 '
        f'{warning_count} 条'
        + ('；本轮已由 --allow-quality-gate-violations 放行'
           if released and blocking_count else '；critical 级违规默认拦截'),
        f'- L0 体检：违规 {l0_count} 条（{len(l0_items)} 项）',
    ]
    if blocking:
        lines.append('- critical 规则：' + '，'.join(
            f'{rule_id} {count}' for rule_id, count in sorted(blocking.items())))
    if quote.by_rule:
        lines.append('- 按规则：' + '，'.join(
            f'{rule_id} {count}' for rule_id, count in sorted(quote.by_rule.items())))
    for item in l0_items:
        lines.append(f"- {item['key']} {item['title']}：违规 {item['violations']}；"
                     f"{item['detail']}")
    if l0_error:
        lines.append(f'- L0 体检未跑通：{l0_error}')
    if quote.report_files.get('violations'):
        lines.append(f"- 行情违规明细：{_rel_path(Path(quote.report_files['violations']))}")
    summary_path.write_text('\n'.join(lines) + '\n', encoding='utf-8')

    release_record = None
    if blocking_count and released:
        # 放行必须留证：规则 + 条数同时进 summary.md 与结构化事件，不只在控制台留话。
        release_record = {
            'rules': dict(sorted(blocking.items())),
            'violations': blocking_count,
            'report': _rel_path(summary_path),
        }
        _log_event({'event': 'quality_gate_release', 'pid': os.getpid(),
                    'date': trade.isoformat(), 'rules': release_record['rules'],
                    'violations': blocking_count,
                    'report': release_record['report'],
                    'ts': datetime.now().isoformat(timespec='seconds')})
    state['quality_gate'] = {
        'violations': total,
        'rule_violations': quote.total,
        'l0_violations': l0_count,
        'critical_violations': blocking_count,
        'warning_violations': warning_count,
        'released': release_record,
        'codes_scanned': quote.codes_scanned,
        'report': _rel_path(summary_path),
        'l0_error': l0_error,
    }
    detail = (f'违规 {total} 条（critical {blocking_count} / warning 级 {warning_count}；'
              f'行情规则 {quote.total} / L0 体检 {l0_count}）'
              f' | 扫描 {quote.codes_scanned} 只 | 清单 {_rel_path(summary_path)}')
    if quote.codes_scanned == 0:
        detail = f'扫描 0 只标的（行情列存为空或路径不符）| {detail}'
    if l0_error:
        detail += f' | {l0_error}'
    if blocking_count and not released:
        return False, (f'critical 级违规 {blocking_count} 条拦截（'
                       + '，'.join(f'{rule_id} {count}'
                                  for rule_id, count in sorted(blocking.items()))
                       + f'；放行用 --allow-quality-gate-violations）| {detail}')
    if blocking_count and released:
        detail = (f'critical 级违规 {blocking_count} 条已放行（'
                  + '，'.join(f'{rule_id} {count}'
                             for rule_id, count in sorted(blocking.items()))
                  + f'；证据 {_rel_path(summary_path)}）| {detail}')
    if total or l0_error or quote.codes_scanned == 0:
        # 只有 warning 级违规 / 闸门自身无法自证：记告警，不改退出码。
        return True, f'{WARNING_TAG}{detail}'
    return True, detail


def _step_live_reconcile(plan: _Plan, args: argparse.Namespace,
                         state: dict[str, Any]) -> tuple[bool, str]:
    """L8 订单三方对账状态（非致命）：状态与退出码进收尾汇总。

    ``--status`` 退出码：0 = 一致 / 空订单；1 = 其它不符（含 ``awaiting_settlement``
    未结算）；2 = 持仓不符；3 = 缺数据。非 0 即返回 False（``WARNING_STEP_KEYS``
    → ``warning``），只告警、不改日更退出码，也不阻断后续步骤。
    """
    if getattr(args, 'skip_live_reconcile', False):
        return _skip('已跳过（--skip-live-reconcile）')
    proc = subprocess.run(
        [sys.executable, str(ROOT / 'tools' / 'live_order_reconcile.py'),
         '--status', '--date', plan.latest.isoformat()],
        cwd=str(ROOT), capture_output=True, text=True,
        encoding='utf-8', errors='replace')
    try:
        payload = json.loads(proc.stdout)
    except ValueError:
        payload = {}
        tail = (proc.stderr or proc.stdout or '').strip().splitlines()
        detail = (f'状态 unknown | exit={proc.returncode} | 输出不可解析：'
                  f'{tail[-1][:200] if tail else "无输出"}')
    else:
        detail = (f"状态 {payload.get('reconcile_state') or 'unknown'}"
                  f' | exit={proc.returncode}')
    state['live_reconcile'] = {
        'state': payload.get('reconcile_state'),
        'exit_code': proc.returncode,
        'reconciled_rows': payload.get('reconciled_rows'),
        'filled_actual_rows': payload.get('filled_actual_rows'),
    }
    if proc.returncode != 0:
        logger.warning('[daily] L8 对账未完成/不符：{}', detail)
    return proc.returncode == 0, detail


def _step_verdict_gate(plan: _Plan) -> tuple[bool, str]:
    """verdict 统一门禁：L3 lineage schema（历史白名单除外）+ RD-11 pass 判据。

    只读 ``docs/evidence/**/verdict.md``，不写数据；研究侧产物异常不阻断数据
    入库，故设为非致命，失败走 warning 通道，由 CI 与 finalize 强制。
    """
    code = _run_module([sys.executable, str(ROOT / 'tools' / 'verdict_gate.py'),
                        '--check-repo'], 'verdict 统一门禁')
    return code == 0, f'rc={code}'


def _step_token_flush() -> tuple[bool, str]:
    """token 流水队列补写（非致命）：``token_pending.jsonl`` → 仓库账本，并镜像副本。

    幂等：同一 ``date + task_id`` 重复执行只判 ``duplicate``，不新增行；队列清空后
    再跑仍为 0 行。账本不可写时只告警不改日更退出码（与 ``ledger_gate`` 同一通道）。
    """
    from tools import token_log_append as token_log

    try:
        result = token_log.flush_pending(token_log.DEFAULT_LOG)
    except (OSError, ValueError) as exc:
        return False, f'token 流水补写失败：{exc}'
    detail = (f"排队 {result['pending']} 行 → 补写 {result['flushed']} 行，"
              f"剩余 {result['remaining']} 行")
    return result['remaining'] == 0, detail


def _step_ledger_gate(plan: _Plan) -> tuple[bool, str]:
    """账本缺口门禁（非致命告警步）：当日 commit 数 − 台账 done 行数 ≠ 0 即报错。

    只告警、不改日更退出码：命中缺口返回 False，由 ``_run_steps`` 记入
    ``failed_noncritical``，再沿收尾体检的 warning 通道汇总。账本明细
    ``logs/task_ledger.csv`` 不入库，缺记不应阻断数据入库，因此本步不设为致命。
    日志里写明缺几笔、是哪些提交（台账无对应 ``commit <短哈希>`` 标记者）。
    """
    proc = subprocess.run(
        [sys.executable, str(ROOT / 'tools' / 'ledger_daily_check.py'),
         '--gate', '--json', '--days', '1', '--root', str(ROOT)],
        cwd=str(ROOT), capture_output=True, text=True,
        encoding='utf-8', errors='replace')
    if proc.returncode == 0:
        return True, '当日账本无缺口'
    try:
        payload = json.loads(proc.stdout)
    except ValueError:
        tail = (proc.stderr or proc.stdout or '').strip().splitlines()
        return False, f'账本门禁 rc={proc.returncode}，输出不可解析：{tail[-1][:200] if tail else "无输出"}'
    rows = payload.get('rows') or []
    if proc.returncode == 2 or any(r.get('git_commits') is None for r in rows):
        return False, '账本门禁无法验证：git log 不可用'
    bad = [r for r in rows if r.get('commit_gap') not in (None, 0)]
    total = sum(int(r['commit_gap']) for r in bad)
    missing = payload.get('missing_commits') or []
    detail = f'缺口 {total} 笔（{len(bad)} 天）'
    if missing:
        detail += '：' + '；'.join(
            f"{item.get('date')} {item.get('hash')} {item.get('subject')}"
            for item in missing[:10])
        if len(missing) > 10:
            detail += f'；另有 {len(missing) - 10} 笔'
    logger.warning('[daily] 账本门禁告警：{}', detail)
    return False, detail


def _step_backup_consistency(plan: _Plan) -> tuple[bool, str]:
    """两仓一致性对账（非致命告警步）：增量比对 SHA256，落后或缺失即告警。

    清单由 ``tools/backup_consistency_check.py`` 写入 ``work/logs/``；本步只读，
    不改日更退出码，命中差异时由 ``_run_steps`` 记入 ``failed_noncritical``，
    再沿收尾体检的 warning 通道汇总（与 ``ledger_gate`` 同一通道）。对账默认走
    ``work/cache/.backup_verify_manifest.json`` 基线（size+mtime 未变即复用，
    只重算变化文件），要全量复核时手工加 ``--full``。
    """
    # 日更这步只查 git 跟踪范围（--no-mirror）：镜像目录 data/local_store 每天写近万
    # 文件，而真正的镜像同步在 ops_chain 07 backup 之后，跑在同步前只会看到「落后」
    # 假告警且耗时 200s+。带镜像的全量对账挪到镜像同步后执行（见 ops_daily_chain）。
    proc = subprocess.run(
        [sys.executable, str(ROOT / 'tools' / 'backup_consistency_check.py'),
         '--json', '--no-mirror'],
        cwd=str(ROOT), capture_output=True, text=True,
        encoding='utf-8', errors='replace')
    if proc.returncode == 0:
        return True, '两仓逐文件 SHA256 一致'
    if proc.returncode == 2:
        tail = (proc.stderr or proc.stdout or '').strip().splitlines()
        return False, f'对账未跑通 rc={proc.returncode}：{tail[-1][:200] if tail else "无输出"}'
    try:
        payload = json.loads(proc.stdout)
    except ValueError:
        tail = (proc.stderr or proc.stdout or '').strip().splitlines()
        return False, f'对账输出不可解析：{tail[-1][:200] if tail else "无输出"}'
    detail = (f"落后 {payload.get('behind_count', 0)} / 缺失 {payload.get('missing_count', 0)}"
              f" / 只在备份侧 {payload.get('extra_count', 0)}"
              f"；清单 {payload.get('report_path', '?')}")
    logger.warning('[daily] 两仓一致性告警：{}', detail)
    return False, detail


#: 交易日历已登记已知缺口表：官方年度安排未发布、用 provisional 过渡时登记。
CALENDAR_COVERAGE_GAPS_REL = ROOT / 'config' / 'calendar_coverage_gaps.json'


def _registered_calendar_gap(status: dict[str, Any],
                             today: date) -> dict[str, Any] | None:
    """匹配一条仍生效的日历已知缺口；未登记、字段不符或已过期返回 ``None``。

    只对 provisional 生效，且 ``official_coverage_end`` / ``provisional_source``
    必须与登记值一致——官方覆盖推进或 provisional 换源即视为前提变化，恢复告警。
    """
    if not status.get('provisional'):
        return None
    path = CALENDAR_COVERAGE_GAPS_REL
    if not path.is_file():
        return None
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return None
    gaps = payload.get('gaps') if isinstance(payload, dict) else None
    if not isinstance(gaps, list):
        return None
    for gap in gaps:
        if not isinstance(gap, dict):
            continue
        if gap.get('dataset') != 'official_future_trading_calendar':
            continue
        if gap.get('provisional_source') not in (None, status.get('provisional_source')):
            continue
        if gap.get('official_coverage_end') not in (
                None, status.get('official_coverage_end')):
            continue
        if not str(gap.get('gap_id') or '').strip() or not str(gap.get('reason') or '').strip():
            continue
        review_by = str(gap.get('review_by') or '')[:10]
        if review_by:
            try:
                if today > date.fromisoformat(review_by):
                    continue
            except ValueError:
                continue
        return gap
    return None


def _step_calendar_coverage(plan: _Plan,
                            today: date | None = None) -> tuple[bool, str]:
    """官方未来交易日历剩余覆盖告警（非致命）。

    超出 ``coverage_end`` 后交易日判定返回「未覆盖」、两档编排静默落到维护档；
    剩余不足 ``COVERAGE_WARN_DAYS`` 天（交易日/自然日取小）即返回 False，由
    ``_run_steps`` 记入 ``failed_noncritical``，再沿收尾体检的 warning 通道汇总。
    """
    from src.data.trading_calendar import (  # noqa: PLC0415
        COVERAGE_WARN_DAYS,
        coverage_status,
    )

    try:
        status = coverage_status(plan.root, as_of=today)
    except (RuntimeError, OSError, ValueError, TypeError) as exc:
        return False, f'交易日历覆盖检查失败：{exc}'
    detail = str(status.get('detail') or '')
    if status.get('warning'):
        gap = _registered_calendar_gap(status, today or date.today())
        if gap is not None:
            known = (
                f'已登记已知缺口 {gap["gap_id"]}：{gap["reason"]}；'
                f'provisional 覆盖至 {status.get("coverage_end")}，'
                f'官方覆盖止于 {status.get("official_coverage_end")}；'
                f'到期提醒 {gap.get("review_by") or "未设"}，'
                f'{gap.get("reminder") or "条件变化即恢复告警"}')
            logger.info('[daily] 交易日历覆盖：{}', known)
            return True, known
        logger.warning('[daily] 交易日历覆盖告警（阈值 {} 天）：{}',
                       COVERAGE_WARN_DAYS, detail)
        return False, detail
    return True, detail


def _probe_step_result(payload: dict[str, Any]) -> tuple[bool, str]:
    """当日行情探针 JSON → 日更步结论。

    只有「日历判休市但已有当日 bar」（日历落后）与「日历判开市、已过收盘仍无当日
    bar」（源端滞后）返回 False 走告警通道；不可用与正常一律 True（只记 info），
    两条路径都不改变日更退出码。
    """
    verdict = str(payload.get('verdict') or '')
    detail = str(payload.get('detail') or verdict or '无输出')
    if verdict in ('stale_calendar', 'missing_bar'):
        return False, detail
    return True, detail


def _step_market_probe(plan: _Plan) -> tuple[bool, str]:
    """当日行情探针（非致命）：日历判休市但市场其实开市这类静默漏跑的唯一可见口。

    只读源端 1 根指数日 bar（单连接、串行、30s 上限）与当日交易日历交叉判定；
    不写任何数据文件、不改 ``trading_calendar``、不改任何历史口径。命中告警的两类
    结论走 ``WARNING_STEP_KEYS`` 的非致命 warning 通道；探针自身不可用（网络 /
    解析 / 超时）只记一条 info，不判失败、不改退出码。排在行情采集之前，休市维护档
    同样执行（``maintenance_entry.MAINTENANCE_ONLY``）。
    """
    del plan  # 探针只看当天日历与源端，与 --end / 本地末日无关
    try:
        proc = subprocess.run(
            [sys.executable, str(ROOT / 'tools' / 'market_session_probe.py'),
             '--run', '--json', '--timeout', '30'],
            cwd=str(ROOT), capture_output=True, text=True,
            encoding='utf-8', errors='replace', timeout=120)
    except (OSError, subprocess.TimeoutExpired) as exc:
        logger.info('[daily] 当日行情探针不可用（未跑通）：{}', exc)
        return True, f'[info] 探针不可用（未跑通）：{type(exc).__name__}: {exc}'
    try:
        payload = json.loads(proc.stdout)
    except ValueError:
        tail = (proc.stderr or proc.stdout or '').strip().splitlines()
        logger.info('[daily] 当日行情探针输出不可解析')
        return True, (f'[info] 探针不可用（输出不可解析）：'
                      f'{tail[-1][:200] if tail else "无输出"}')
    ok, detail = _probe_step_result(payload)
    if ok:
        logger.info('[daily] 当日行情探针：{}', detail)
    else:
        logger.warning('[daily] 当日行情探针告警：{}', detail)
    return ok, detail


def _step_exchange_holiday_probe(plan: _Plan) -> tuple[bool, str]:
    """交易所年度休市公告探测（周频，非致命）。

    只判断下一年度休市安排是否已发布：已发布时只返回告警并提示人工确认替换
    provisional 日历，不抓取公告内容、不改任何交易日历数据；探测失败同走
    ``WARNING_STEP_KEYS`` 的非致命 warning 通道，不影响日更退出码。
    """
    skip, period = _period_gate(plan, 'exchange_holiday_probe', 'weekly')
    if skip:
        return _skip(period)
    target = plan.latest.year + 1
    proc = subprocess.run(
        [sys.executable, str(ROOT / 'tools' / 'exchange_holiday_probe.py'),
         '--run', '--json', '--store-root', str(plan.root),
         '--year', str(target),
         '--cache-dir', str(ROOT / 'work' / 'exchange_holiday_probe')],
        cwd=str(ROOT), capture_output=True, text=True,
        encoding='utf-8', errors='replace', timeout=900)
    if proc.returncode not in (0, 1):
        tail = (proc.stderr or proc.stdout or '').strip().splitlines()
        return False, (f'探测未跑通 rc={proc.returncode}：'
                       f'{tail[-1][:200] if tail else "无输出"}')
    try:
        payload = json.loads(proc.stdout)
    except ValueError:
        tail = (proc.stderr or proc.stdout or '').strip().splitlines()
        return False, (f'探测输出不可解析：'
                       f'{tail[-1][:200] if tail else "无输出"}')
    if payload.get('published'):
        _weekly_mark(plan, 'exchange_holiday_probe', period)
        names = '、'.join(payload.get('published_sources') or [])
        item = payload.get('announcement') or {}
        detail = (f'{target} 年休市安排已发布（{names or "源未解析"}；'
                  f'{item.get("title") or "标题未解析"}；'
                  f'{item.get("date") or "日期未发布"}；'
                  f'{item.get("url") or "链接未解析"}）'
                  ' → 需人工确认后按 staging→校验→原子替换 更新 official_future')
        logger.warning('[daily] 交易所年度休市公告已发布：{}', detail)
        return False, detail
    failures = int(payload.get('failures') or 0)
    if failures:
        prefix = '[升级] ' if payload.get('escalated') else ''
        detail = (f'{prefix}{failures} 个源探测失败（连续 '
                  f'{payload.get("max_consecutive_failures")} 次，'
                  f'目标 {target} 年）')
        logger.warning('[daily] 交易所休市公告探测告警：{}', detail)
        return False, detail
    _weekly_mark(plan, 'exchange_holiday_probe', period)
    return True, f'{target} 年休市安排未发布（正常）'


def _step_todo_scan(plan: _Plan) -> tuple[bool, str]:
    """跨文档待办增量扫描（非致命）：只报新增/状态变化/已消失。

    扫描器自身在 ``logs/todo_scan_state.json`` 维护快照，同一增量只报一次。
    命中疑似 A 类时返回 False 走非致命告警通道，不改日更退出码；扫描失败同理。
    """
    proc = subprocess.run(
        [sys.executable, str(ROOT / 'tools' / 'todo_scan.py'), '--json'],
        cwd=str(ROOT), capture_output=True, text=True,
        encoding='utf-8', errors='replace')
    if proc.returncode not in (0, 1):
        tail = (proc.stderr or proc.stdout or '').strip().splitlines()
        return False, f'待办扫描未跑通（rc={proc.returncode}）：{tail[-1][:200] if tail else "无输出"}'
    try:
        payload = json.loads(proc.stdout)
    except ValueError:
        tail = (proc.stderr or proc.stdout or '').strip().splitlines()
        return False, f'待办扫描输出不可解析：{tail[-1][:200] if tail else "无输出"}'
    counts = payload.get('counts') or {}
    detail = (f'新增 {counts.get("new", 0)} 根因'
              f'（原始 {counts.get("new_raw_lines", 0)} 行；'
              f'疑似A {counts.get("new_suspected_a", 0)}）'
              f' / 证据类 {counts.get("evidence_lines", 0)} 行不计入'
              f' / 已销账剔除 {counts.get("closed_lines", 0)} 行'
              f' / 状态变化 {counts.get("status_changed", 0)}'
              f' / 已消失 {counts.get("disappeared", 0)}')
    if counts.get('new_suspected_a'):
        logger.warning('[daily] 待办扫描：{}', detail)
        return False, detail
    return True, detail


def _noncritical_warning_lines(state: dict[str, Any]) -> list[str]:
    """把本轮非致命步骤失败渲染成体检 warning 行（只告警，不改退出码）。

    带上步骤 ``detail``：只写退出码等于把「新增 16（疑似A 10）」这类唯一有效
    信息丢掉，收尾告警就退化成 ``exit=?``——看的人只能去翻状态卡。
    """
    lines: list[str] = []
    for item in state.get('failed_noncritical') or []:
        code = item.get('exit')
        detail = str(item.get('detail') or '').strip()
        if len(detail) > 200:
            detail = detail[:197] + '...'
        head = (f'[WARNING] {item.get("step")}（{item.get("name", "")}）'
                f'· 非致命步骤未通过')
        if code is not None:
            head += f'（exit={code}）'
        lines.append(f'{head}：{detail}' if detail else head)
    return lines


def _step_dataset_health(plan: _Plan, args: argparse.Namespace,
                         state: dict[str, Any]) -> tuple[bool, str]:
    """日更最后一道闸门：按契约只读体检，异常只判失败、不回滚已入库步骤。

    分级沿用 ``tools/dataset_health_check.py``：契约违规 / schema 不符 / 空表 /
    关键列空值 / ``max_date`` 滞后超阈值算异常；ledger 未登记、目录级 manifest
    缺失或滞后算告警。滞后阈值取契约里的 ``max_lag_days``（与
    ``freshness`` 表体检 ``LAG_WARN_MAX`` 同为 5 自然日），不另造一套；
    按月生成的表（``freshness_rule='month_end'``）比较「应到月末」，不看日历日差。
    """
    out_dir = ROOT / 'artifacts' / 'dataset_health'
    from tools import dataset_health_check as module

    label = '数据集体检'
    buffer = io.StringIO()
    started = time.perf_counter()
    try:
        with redirect_stdout(buffer):
            code = module.main(['--root', str(plan.root), '--json'])
    except SystemExit as exc:  # argparse 不会触发，保底与子进程退出码同口径
        code = int(exc.code or 1)
    except Exception as exc:  # noqa: BLE001 - 与子进程崩溃同口径：记失败
        return False, f'体检未跑通：{type(exc).__name__}: {exc}'
    _append_console(label, 'stdout', buffer.getvalue())
    if code not in (0, 1):
        tail = buffer.getvalue().strip().splitlines()
        return False, f'体检未跑通（rc={code}）：{tail[-1][:200] if tail else "无输出"}'
    logger.info('[daily] {} 耗时 {:.1f}s', label, time.perf_counter() - started)

    as_of = date.today().isoformat()
    report_path = out_dir / f'{as_of}.json'
    try:
        report = json.loads(report_path.read_text(encoding='utf-8'))
    except (OSError, ValueError) as exc:
        return False, f'体检报告读取失败（{report_path.name}）：{exc}'

    summary = report.get('summary') or {}
    errors = int(summary.get('error') or 0)
    warns = int(summary.get('warn') or 0)
    lines = [
        f'# 数据体检摘要 {report.get("as_of")}',
        f'- 覆盖数据集：{summary.get("datasets", 0)}；异常 {errors}；仅告警 {warns}；'
        f'健康 {summary.get("ok", 0)}',
        '- 异常：契约违规 / schema 不符 / 空表 / 关键列空值 / max_date 滞后超阈值',
        '- 告警：ledger 未登记 / 目录级 manifest 缺失或滞后',
        f'- 报告：{(out_dir / ("数据集体检报告_" + as_of + ".md")).relative_to(ROOT).as_posix()}',
        '',
    ]
    bad: list[str] = []
    for item in report.get('results') or []:
        kinds = [f.get('kind') for f in (item.get('findings') or [])
                 if f.get('level') == 'error']
        if kinds:
            bad.append(f'{item.get("key")}({",".join(sorted({str(k) for k in kinds}))})')
        for finding in item.get('findings') or []:
            level = 'ERROR' if finding.get('level') == 'error' else 'WARNING'
            line = (f'[{level}] {item.get("key")}（{item.get("label", "")}）'
                    f'· {finding.get("kind")}：{finding.get("detail")}')
            lines.append(line)
            print(line)
            if level == 'ERROR':
                logger.error('[daily] {}', line)
            else:
                logger.warning('[daily] {}', line)

    pending = report.get('pending_items') or {}
    for change in pending.get('changes') or []:
        line = (f'[WARNING] pending_items · {change.get("item")}：'
                f'{change.get("before")} -> {change.get("after")}'
                f'（{change.get("cause")}）')
        lines.append(line)
        print(line)
        logger.warning('[daily] {}', line)

    batch_dir = state.get('batch_dir')
    lag_line = _dividend_monthly_lag_warning(
        args.dividend_monthly_days or DEFAULT_DIVIDEND_MONTHLY_DAYS)
    if lag_line:
        # 月度分红滞后走已有 warning 通道：只告警、不计 error、不改退出码。
        lines.append(lag_line)
        print(lag_line)
        logger.warning('[daily] {}', lag_line)
    for line in _noncritical_warning_lines(state):
        # 非致命步骤失败同样只走既有 warning 通道：不计 error、不改退出码。
        lines.append(line)
        print(line)
        logger.warning('[daily] {}', line)
    if batch_dir:
        batch_dir.mkdir(parents=True, exist_ok=True)
        (batch_dir / 'dataset_health_summary.md').write_text(
            '\n'.join(lines) + '\n', encoding='utf-8')
    state['health'] = {'error': errors, 'warn': warns}
    detail = f'异常 {errors} / 告警 {warns}'
    if lag_line:
        detail += ' | 月度分红滞后'
    if bad:
        detail += ' | ' + ', '.join(bad)
    return errors == 0, detail


def _step_derived_builder(plan: _Plan, dataset: str, script: str,
                          label: str) -> tuple[bool, str]:
    """本地派生表日更：跑 ``tools/<script> --apply``，末根未前进不算失败。

    幂等键：按交易日重写整表，断点分块续算；落盘后由构建脚本自行补登 ledger。
    """
    import polars as pl  # noqa: PLC0415

    from src.data.dataset_contracts import contract_for_key  # noqa: PLC0415

    contract = contract_for_key(dataset)
    target = plan.root / contract.pattern
    try:
        before = target.stat().st_mtime_ns
    except OSError:
        before = 0
    code = _run_module([sys.executable, str(ROOT / 'tools' / script),
                        '--store-root', str(plan.root), '--apply'], label)
    if code != 0:
        return False, f'{script} rc={code}'
    try:
        after = target.stat().st_mtime_ns
    except OSError:
        return False, '未落盘'
    if after == before:
        return True, '无新增未落盘'
    frame = pl.read_parquet(target, columns=[contract.date_column])
    last = str(frame[contract.date_column].max())[:10]
    return True, f'末日 {last} | {frame.height:,} 行 | 已补齐'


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
    root = Path(__file__).resolve().parents[1]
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


def _weekly_gate(plan: _Plan, key: str) -> tuple[bool, str]:
    """通用周频门控：非交易日，或本 ISO 周已执行，则跳过。"""
    if plan.latest.weekday() >= 5:
        return True, f'非交易日（{plan.latest}）'
    iso = plan.latest.isocalendar()
    week = f'{iso[0]}-W{iso[1]:02d}'
    path = plan.root / 'meta' / 'registry' / 'weekly_steps.json'
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        payload = {}
    if payload.get(key) == week:
        return True, f'本周已执行（{week}）'
    return False, week


def _weekly_mark(plan: _Plan, key: str, week: str) -> None:
    path = plan.root / 'meta' / 'registry' / 'weekly_steps.json'
    # 本函数自己写这个门控标记，必须登记，否则每周首次执行都会被判预期外改动。
    plan.expected.add(WEEKLY_STEPS_REL)
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        payload = {}
    payload[key] = week
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=1), encoding='utf-8')


def _register_periodic_outputs(plan: _Plan, key: str, complete: bool = False) -> None:
    """把周期步写出的件登记进 ``plan.expected``。

    登记是白名单语义（多写不算异常）；``complete=True``（本步执行成功）且该步在
    ``PERIODIC_MUST_WRITE`` 里时，额外核对登记件是否真的落盘：缺失的登记件记进
    ``plan.missing_expected``，由 manifest 步判「期望写入缺失」失败。通配只在
    **步骤执行后**按磁盘展开，零命中即判该通配缺失；literal 路径直接登记。
    """
    require = complete and key in PERIODIC_MUST_WRITE
    missing = getattr(plan, 'missing_expected', None)
    for pattern in STEP_PERIODIC_OUTPUTS.get(key, ()):
        if not any(ch in pattern for ch in '*?['):
            plan.expected.add(pattern)
            if require and not (plan.root / pattern).is_file():
                if missing is not None:
                    missing.append(pattern)
            continue
        hits = [path for path in plan.root.glob(pattern) if path.is_file()]
        for path in hits:
            plan.expected.add(path.relative_to(plan.root).as_posix())
        if require and not hits and missing is not None:
            missing.append(pattern)


def _step_weekly_run(plan: _Plan, key: str, label: str,
                     commands: list[list[str]], timeout: float = 7200) -> tuple[bool, str]:
    """按周门控串行执行若干命令（非致命）。"""
    skip, info = _weekly_gate(plan, key)
    if skip:
        return _skip(info)
    ok = False
    try:
        for cmd in commands:
            code = _run_module(cmd, label, timeout=timeout)
            if code != 0:
                return False, f'rc={code}'
        ok = True
    finally:
        # 失败也要登记：子进程可能已写出部分文件，不登记会二次误判预期外改动；
        # 只有成功时才判「期望写入缺失」，避免失败步再叠一层误判。
        _register_periodic_outputs(plan, key, complete=ok)
    _weekly_mark(plan, key, info)
    return True, f'本周已重建（{info}）'


def _period_gate(plan: _Plan, key: str, cadence: str) -> tuple[bool, str]:
    """周/月频门控：非交易日，或本周期已执行，则跳过。"""
    if plan.latest.weekday() >= 5:
        return True, f'非交易日（{plan.latest}）'
    iso = plan.latest.isocalendar()
    period = (f'{iso[0]}-W{iso[1]:02d}' if cadence == 'weekly'
              else f'{plan.latest.year}-{plan.latest.month:02d}')
    path = plan.root / 'meta' / 'registry' / 'weekly_steps.json'
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        payload = {}
    if payload.get(key) == period:
        return True, f'本周期已执行（{period}）'
    return False, period


#: 股本采集心跳 sidecar：稀疏事件表的 effective_date 末日不随行情前进，新鲜度改按
#: 「采集流程有没有跑过」判活；路径与 config/dataset_freshness_contract.json 的
#: stock_shares.freshness_manifest 一致，写 built_at 取 max(parquet mtime, built_at)。
SHARES_HEARTBEAT_REL = 'meta/factors/stock_shares.manifest.json'


def _write_shares_heartbeat(plan: _Plan, detail: str) -> None:
    """股本周更步成功后刷新采集心跳（非致命；失败只记日志不阻断日更）。

    skip（本 ISO 周已跑过 / 非交易日）时**不刷新**：心跳应停在上次真实采集日，
    否则「每天都跳过的假心跳」会掩盖采集流程停摆。唯一例外是心跳文件尚不存在
    （首次落地 / 新环境引导）：此时补写一次，避免体检报 freshness_manifest_missing；
    文件一旦存在，后续 skip 一律不再写入。
    """
    path = plan.root / SHARES_HEARTBEAT_REL
    skipped = detail.startswith(SKIP_TAG)
    if skipped and path.is_file():
        return
    payload = {
        'dataset': 'stock_shares',
        'built_at': datetime.now().astimezone().isoformat(timespec='seconds'),
        'producer': 'tools/daily_update.py::_step_stock_shares_weekly',
        'kind': 'freshness_heartbeat',
        'bootstrap': skipped,
        'note': '采集流程心跳；新鲜度按 max(parquet mtime, built_at) 判活，'
                '表达「股本采集流程有没有跑过」而非「稀疏事件的 effective_date 有没有前进」'
                + ('；本条为首次落地引导（周步本轮 skip），下次真实采集会覆盖'
                   if skipped else ''),
    }
    try:
        write_text_atomic(json.dumps(payload, ensure_ascii=False, indent=2), path)
    except OSError as exc:  # pragma: no cover - 权限/磁盘满等，非致命
        logger.warning('[daily] 股本采集心跳写入失败（不影响日更）：{}', exc)
    else:
        # 写入成功即登记为预期改动：skip 分支不走 _register_periodic_outputs，
        # 不在这里补登记，bootstrap 写出的心跳会被收尾判成「预期外改动」致命失败。
        expected = getattr(plan, 'expected', None)
        if expected is not None:
            expected.add(SHARES_HEARTBEAT_REL)


def _step_stock_shares_weekly(plan: _Plan) -> tuple[bool, str]:
    """股本周更：跑 --fetch（抓分页缓存，不落 parquet）后刷新采集心跳。

    落库（--apply 写 meta/factors/stock_shares.parquet）仍是手动操作、不在日更链路；
    本步只负责证明采集流程本周跑过，供 dataset_health 的 event_refresh 判活。
    """
    ok, detail = _step_periodic_run(
        plan, 'stock_shares_weekly', '股本变动（周更）',
        [[sys.executable, str(Path(__file__).resolve().parents[1] / 'tools'
                           / 'fill_free_float_shares.py'), '--fetch']],
        'weekly')
    if ok:
        _write_shares_heartbeat(plan, detail)
    return ok, detail


def _step_periodic_run(plan: _Plan, key: str, label: str, commands: list[list[str]],
                       cadence: str, timeout: float = 7200) -> tuple[bool, str]:
    """按周/月门控串行执行若干命令（非致命）。"""
    skip, period = _period_gate(plan, key, cadence)
    if skip:
        return _skip(period)
    ok = False
    try:
        for cmd in commands:
            code = _run_module(cmd, label, timeout=timeout)
            if code != 0:
                return False, f'rc={code}'
        ok = True
    finally:
        _register_periodic_outputs(plan, key, complete=ok)
    _weekly_mark(plan, key, period)
    return True, f'本周期已重建（{period}）'


def _tool(name: str) -> str:
    return str(Path(__file__).resolve().parents[1] / 'tools' / name)


def _step_credit_probe(plan: _Plan) -> tuple[bool, str]:
    """信用债曲线周频探测：EMPTY（rc=3）视为正常，只记录不失败。"""
    skip, period = _period_gate(plan, 'credit_curve_weekly', 'weekly')
    if skip:
        return _skip(period)
    code = None
    try:
        code = _run_module([sys.executable, _tool('build_credit_yield_curve.py'), '--fetch'],
                           '信用债曲线（周更探测）', timeout=1800)
    finally:
        _register_periodic_outputs(plan, 'credit_curve_weekly',
                                   complete=(code == 0))
    if code == 3:
        _weekly_mark(plan, 'credit_curve_weekly', period)
        return _skip('源端返回 EMPTY，本周期跳过')
    if code != 0:
        return False, f'rc={code}'
    _weekly_mark(plan, 'credit_curve_weekly', period)
    return True, f'本周期已更新（{period}）'


def _entrypoint_scripts(entrypoint: str) -> list[str]:
    """从入口命令串里取出全部 `.py` 脚本 token（保持出现顺序）。"""
    return [tok for segment in entrypoint.split('&&') for tok in segment.split()
            if tok.endswith('.py')]


def _help_probe(path: Path, token: str, timeout: float = 30) -> str | None:
    """对单个脚本跑 `--help`，返回问题描述；None 表示可执行（不求值副作用）。"""
    try:
        proc = subprocess.run([sys.executable, str(path), '--help'],
                              capture_output=True, timeout=timeout)
    except (OSError, subprocess.TimeoutExpired) as exc:
        return f'--help 执行失败 {token}: {exc}'
    if proc.returncode != 0:
        return f'--help 退出码 {proc.returncode}（{token}）'
    return None


def _check_entrypoint(entrypoint: str) -> list[str]:
    """校验单个入口串里每个 .py 脚本存在且 `--help` 可跑。"""
    root = Path(__file__).resolve().parents[1]
    issues: list[str] = []
    for token in _entrypoint_scripts(entrypoint):
        path = (root / token).resolve()
        if not path.is_file():
            issues.append(f'脚本不存在 {token}')
            continue
        issue = _help_probe(path, token)
        if issue:
            issues.append(issue)
    return issues


#: `--help` 探测并发数：单次探测要付解释器启动 + pandas/polars 全量导入
#: （实测 2~10s），串行 25 次是历史耗时主因；去重后 15 个脚本按 4 路并发收敛轮次。
#: 不再往上加：8/12 路并发时单次探测在慢机（30s 超时）下会误报退出失败。
_HELP_PROBE_WORKERS = 4


def _entrypoint_issues() -> list[str]:
    """全部登记入口的可执行性自检：先去重脚本，再并发跑 `--help`。

    同一脚本被多个数据集登记时只探测一次，但问题仍按各自 key 逐条报出。
    """
    from src.data.quality.dataset_cadence import CADENCE  # noqa: PLC0415

    root = Path(__file__).resolve().parents[1]
    tokens: dict[str, Path] = {}
    for entry in CADENCE.values():
        for token in _entrypoint_scripts(entry.entrypoint):
            tokens.setdefault(token, (root / token).resolve())
    missing = {tok for tok, path in tokens.items() if not path.is_file()}
    runnable = {tok: path for tok, path in tokens.items() if path.is_file()}
    probes: dict[str, str | None] = {}
    if runnable:
        with ThreadPoolExecutor(max_workers=min(_HELP_PROBE_WORKERS, len(runnable))) as pool:
            futures = {tok: pool.submit(_help_probe, path, tok)
                       for tok, path in runnable.items()}
            probes = {tok: fut.result() for tok, fut in futures.items()}
    lines: list[str] = []
    for key, entry in CADENCE.items():
        for token in _entrypoint_scripts(entry.entrypoint):
            if token in missing:
                lines.append(f'{key}: 脚本不存在 {token}')
            elif probes.get(token):
                lines.append(f'{key}: {probes[token]}')
    return lines


def _step_periodic_probe(plan: _Plan, key: str, label: str, commands: list[list[str]],
                         cadence: str, timeout: float = 3600) -> tuple[bool, str]:
    """按周/月门控执行；rc=3（源端 EMPTY）视为正常并标记本周期。"""
    skip, period = _period_gate(plan, key, cadence)
    if skip:
        return _skip(period)
    ok = False
    try:
        for cmd in commands:
            code = _run_module(cmd, label, timeout=timeout)
            if code == 3:
                _weekly_mark(plan, key, period)
                return _skip('源端返回 EMPTY，本周期跳过')
            if code != 0:
                return False, f'rc={code}'
        ok = True
    finally:
        _register_periodic_outputs(plan, key, complete=ok)
    _weekly_mark(plan, key, period)
    return True, f'本周期已重建（{period}）'


def _cn_bond_since(root: Path) -> str:
    """中债 staging 现有末日的次日；用于增量抓取，缺省则全量。

    ``root`` 必须是仓库根（staging 在仓库根下的 ``_staging/``），不是 store 根；
    指数文件的日期列是 ``date``、曲线年文件是 ``日期``，两种都要能读，否则
    since 取空会让 fetch 退回全量模式，对已存在文件整体跳过（静默不抓）。
    """
    from datetime import timedelta  # noqa: PLC0415

    import polars as pl  # noqa: PLC0415

    staging = root / '_staging' / 'multi_asset_tier2_20261110' / 'cbond'
    ends: list[date] = []
    for pattern in ('index_*.parquet', 'yield_curve_*.parquet'):
        for path in staging.glob(pattern):
            try:
                schema = pl.read_parquet_schema(path)
                column = 'date' if 'date' in schema else '日期' if '日期' in schema else None
                if column is None:
                    continue
                value = as_date(pl.read_parquet(path, columns=[column])[column].max())
                if value is not None:
                    ends.append(value)
            except Exception as exc:  # noqa: BLE001 - 跳过损坏/旧 schema 文件
                logger.debug('[daily] 跳无法读取的中债 staging 文件 {}：{}', path, exc)
                continue
    if not ends:
        return ''
    return (max(ends) + timedelta(days=1)).isoformat()


def _cn_bond_commands(plan: _Plan) -> list[list[str]]:
    fetch = [sys.executable, _tool('fetch_cn_bond_data.py')]
    # staging 在仓库根，不在 store 根（plan.root）；传错根会让 since 恒为空。
    since = _cn_bond_since(ROOT)
    if since:
        fetch += ['--since', since]
    return [fetch, [sys.executable, _tool('build_cn_bond_tables.py'), '--apply']]


def _due_not_automated(plan: _Plan) -> list[str]:
    """日更收尾：列出本期到期但未接入自动流程的表（每个频率周期提示一次）。"""
    from src.data.quality.dataset_cadence import CADENCE, STALE  # noqa: PLC0415
    path = plan.root / 'meta' / 'registry' / 'cadence_reminded.json'
    try:
        reminded = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        reminded = {}
    iso = plan.latest.isocalendar()
    lines: list[str] = []
    for key, entry in CADENCE.items():
        if entry.gate != 'manual':
            continue
        if entry.cadence == 'weekly':
            period = f'{iso[0]}-W{iso[1]:02d}'
        elif entry.cadence == 'monthly':
            period = f'{plan.latest.year}-{plan.latest.month:02d}'
        elif key in STALE:
            period = f'{plan.latest.year}-{plan.latest.month:02d}'
        else:
            continue
        if reminded.get(key) == period:
            continue
        reminded[key] = period
        lines.append(f'[到期未自动] {key}（{entry.cadence}）→ {entry.entrypoint}')
    if lines:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(reminded, ensure_ascii=False, indent=1), encoding='utf-8')
    return lines


def _step_universe_layers(plan: _Plan) -> tuple[bool, str]:
    """股票池分层 L0–L5（非致命，周频）：每周首个交易日重建一次。"""
    root = Path(__file__).resolve().parents[1]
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


def _step_macro(plan: _Plan, args: argparse.Namespace) -> tuple[bool, str]:
    """宏观两融日更：源端补缺 → 合并校验 → 追加发布（需 --allow-remote）。

    幂等键：只补源端缺失日，按 (date, market) 追加；发布前断言既有行不变。
    """
    if not args.allow_remote:
        return _skip('本轮跳过（本轮 argv 无 --allow-remote）')
    plan.expected.update(AUX_MACRO_OUTPUTS)
    tool = ROOT / 'tools' / 'margin_daily.py'
    for sub in ('collect', 'build'):
        code = _run_module([sys.executable, str(tool), sub], f'宏观两融 {sub}', timeout=600)
        if code != 0:
            return False, f'{sub} rc={code}'
    code = _run_module([sys.executable, str(tool), 'publish', '--yes'], '宏观两融发布',
                       timeout=600)
    if code != 0:
        return False, f'publish rc={code}'
    import polars as pl  # noqa: PLC0415

    from src.data.dataset_contracts import contract_for_key  # noqa: PLC0415

    contract = contract_for_key('macro_market_margin')
    frame = pl.read_parquet(plan.root / contract.pattern, columns=['date'])
    return True, f'末日 {str(frame["date"].max())[:10]} | {frame.height:,} 行 | 已发布'


def _step_etf_share(plan: _Plan, args: argparse.Namespace) -> tuple[bool, str]:
    """ETF 份额日更：按交易日补本地末日之后的新行（需 --allow-remote）。

    只追加、不改既有行；写盘走 ``write_dataset``（契约 + ledger + 目录 manifest 补丁），
    同一次写入回填数据集侧车 ``etf_share_daily.manifest.json``，供 manifest 步逐件对账。
    未放行联网时跳过（保留原表），源端当日未发布时按 0 新增正常返回。
    """
    if not args.allow_remote:
        return _skip('本轮跳过（本轮 argv 无 --allow-remote）')
    plan.expected.update(AUX_ETF_SHARE_OUTPUTS)
    tool = _tool('refresh_etf_share_daily.py')
    code = _run_module([sys.executable, tool, '--store-root', str(plan.root),
                        '--end', plan.latest.isoformat()], 'ETF 份额日更', timeout=900)
    if code != 0:
        return False, f'rc={code}'
    import polars as pl  # noqa: PLC0415

    from src.data.dataset_contracts import contract_for_key  # noqa: PLC0415

    contract = contract_for_key('etf_share_daily')
    frame = pl.read_parquet(plan.root / contract.pattern,
                            columns=[contract.date_column])
    return True, (f'末日 {str(frame[contract.date_column].max())[:10]} | '
                  f'{frame.height:,} 行 | rc={code}')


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


def _step_list(plan: _Plan, args: argparse.Namespace,
               state: dict[str, Any]) -> list[tuple[str, str, bool,
                                                    Callable[[], tuple[bool, str]]]]:
    """按 STEP_PLAN 组装可执行步骤（顺序与 dry-run 展示一致）。"""
    runners: dict[str, Callable[[], tuple[bool, str]]] = {
        'code_table': lambda: _step_code_table(plan, args),
        'industry': lambda: _step_industry(plan),
        'fill': lambda: _step_fill(plan, args),
        'build': lambda: _step_build(plan, args),
        'fund_quote': lambda: _step_fund_quotes(plan, args),
        'futures': lambda: _step_futures(plan, args),
        'factor': lambda: _step_factors(plan, args),
        'factor_cover': lambda: _step_factor_cover(plan),
        'dividend_monthly': lambda: _step_dividend_monthly(plan, args),
        'dividend': lambda: _step_dividend(plan, args),
        'events': lambda: _step_events(plan, args),
        'sw_index': lambda: _step_sw_index(plan, args),
        'st': lambda: _step_st(plan, args),
        'basic': lambda: _step_basic(plan, args),
        'valuation': lambda: _run_valuation(plan, args),
        'margin': lambda: _step_margin(plan, args),
        'index_valuation': lambda: _run_index_valuation(plan, args),
        'factor_panel': lambda: _step_factor_panel(plan, args),
        'b_topn_picks': lambda: _step_b_topn_picks(plan, args),
        'breadth': lambda: _run_breadth(plan),
        'breadth_ma': lambda: _step_derived_builder(
            plan, 'breadth_ma_daily', 'build_breadth_ma.py', '均线占比宽度'),
        'state_vector': lambda: _step_derived_builder(
            plan, 'state_vector_daily', 'build_state_vector.py', '市场状态向量'),
        'macro': lambda: _step_macro(plan, args),
        'st_daily': lambda: _step_st_daily(plan, args, state),
        'limit_daily': lambda: _step_limit_daily(plan, args, state),
        'pool': lambda: _step_pool(plan, args),
        'etf_share': lambda: _step_etf_share(plan, args),
        'fundflow_valuation': lambda: _step_fundflow_valuation(plan, args),
        'suspension': lambda: _step_suspension(plan),
        'implied_suspension': lambda: _step_implied_suspension(plan),
        'universe_layers': lambda: _step_universe_layers(plan),
        'new_share_weekly': lambda: _step_weekly_run(
            plan, 'new_share_weekly', '新股发行价（周更）',
            [[sys.executable, str(Path(__file__).resolve().parents[1] / 'tools'
                               / 'build_new_share.py'), '--apply', '--refresh']]),
        'exclusions_weekly': lambda: _step_weekly_run(
            plan, 'exclusions_weekly', '可交易剔除清单（周更）',
            [[sys.executable, str(Path(__file__).resolve().parents[1] / 'tools'
                               / 'build_universe_exclusions.py'),
              '--as-of', plan.latest.isoformat(), '--skip-mysql']]),
        'fund_corporate_actions_monthly': lambda: _step_periodic_run(
            plan, 'fund_corporate_actions_monthly', '场内基金除权事件（月更）',
            [[sys.executable, str(Path(__file__).resolve().parents[1] / 'tools'
                               / 'build_fund_corporate_actions.py'), '--no-write'],
             [sys.executable, str(Path(__file__).resolve().parents[1] / 'tools'
                               / 'build_fund_corporate_actions.py'), '--promote']],
            'monthly'),
        'etf_fee_monthly': lambda: _step_periodic_run(
            plan, 'etf_fee_monthly', 'ETF 费率（月更）',
            [[sys.executable, str(Path(__file__).resolve().parents[1] / 'tools'
                               / 'fetch_etf_fee.py'), '--stage', 'apply']],
            'monthly', timeout=3 * 3600),
        'stock_shares_weekly': lambda: _step_stock_shares_weekly(plan),
        'industry_pit_monthly': lambda: _step_industry_pit(plan, args),
        'index_weight_monthly': lambda: _step_periodic_run(
            plan, 'index_weight_monthly', '指数成分权重（月更）',
            [[sys.executable, _tool('pull_index_weight.py'), '--phase', phase]
             for phase in ('fetch', 'build', 'validate')]
            # 2026-12-08：权重快照刷新后必须重派生权威成分进出区间表
            # （extended_builders.membership：由 index_weight_monthly 差分得到
            # membership_intervals.parquet + coverage.json）；否则权重更新了、
            # 成分区间表仍停在旧月末（coverage end 落后）。本步离线、只读权重表。
            + [[sys.executable, '-m', 'src.data.quality.extended_builders',
                'membership', '--root', str(plan.root), '--commit']],
            'monthly', timeout=4 * 3600),
        'calendar_monthly': lambda: _step_periodic_run(
            plan, 'calendar_monthly', '官方未来交易日历（月更）',
            [[sys.executable, _tool('build_trading_calendar.py'), '--apply']],
            'monthly', timeout=1800),
        'st_raw_weekly': lambda: _step_periodic_run(
            plan, 'st_raw_weekly', 'ST 更名原始表（周更）',
            [[sys.executable, _tool('sync_st_name_history.py'), sub]
             for sub in ('sync-em', 'sync-candidates', 'apply', 'verify')],
            'weekly', timeout=5400),
        'credit_curve_weekly': lambda: _step_credit_probe(plan),
        'session_ledger_monthly': lambda: _step_periodic_run(
            plan, 'session_ledger_monthly', '交易日 session 台账（月更）',
            [[sys.executable, _tool('build_session_ledger.py'), '--apply']],
            'monthly', timeout=1800),
        'cn_bond_weekly': lambda: _step_periodic_probe(
            plan, 'cn_bond_weekly', '中债指数/国债曲线（周更）',
            _cn_bond_commands(plan), 'weekly', timeout=3600),
        'treasury_10y_weekly': lambda: _step_periodic_probe(
            plan, 'treasury_10y_weekly', '10Y 国债收益率（周更）',
            [[sys.executable, _tool('treasury_yield.py'), 'collect',
              '--years', str(plan.latest.year), '--refresh-current'],
             [sys.executable, _tool('treasury_yield.py'), 'build'],
             [sys.executable, _tool('treasury_yield.py'), 'publish', '--yes']],
            'weekly', timeout=3600),
        'manifest': lambda: _step_manifest(plan, args, state),
        'clean_set': lambda: _step_clean_set(plan),
        'freshness': lambda: _run_freshness(plan.root),
        'd7_history': lambda: _step_d7_history(plan),
        'dataset_admission': lambda: _run_dataset_admission(plan.root),
        'quality_gate': lambda: _step_quality_gate(plan, args, state),
        'extended_contracts': lambda: _run_extended_contracts(plan.root),
        'data_snapshot': lambda: _step_data_snapshot(plan),
        'datamap': lambda: _step_datamap(plan),
        'version': lambda: _run_version(plan.root, state.get('changed') or {}),
        'ui_rank_snapshot': lambda: _step_ui_rank_snapshot(plan),
        'backup': _step_backup,
        'mirror_sync': lambda: _step_mirror_sync(plan),
        'gate': lambda: _step_gate(plan),
        'backup_gate_artifacts': _step_backup_gate_artifacts,
        'live_reconcile': lambda: _step_live_reconcile(plan, args, state),
        'verdict_gate': lambda: _step_verdict_gate(plan),
        'table_invariants': lambda: _run_table_invariants(plan.root),
        'double_run': lambda: _run_audit_gate(plan.root, 'double-run', plan.latest,
                                              timeout=1800),
        'reconcile': lambda: _run_audit_gate(plan.root, 'reconcile', plan.latest,
                                             timeout=900),
        'dataset_health': lambda: _step_dataset_health(plan, args, state),
        'ledger_gate': lambda: _step_ledger_gate(plan),
        'token_flush': lambda: _step_token_flush(),
        'backup_consistency': lambda: _step_backup_consistency(plan),
        'todo_scan': lambda: _step_todo_scan(plan),
        'calendar_coverage': lambda: _step_calendar_coverage(plan),
        'exchange_holiday_probe': lambda: _step_exchange_holiday_probe(plan),
        'market_probe': lambda: _step_market_probe(plan),
    }
    return [(key, name, critical,
             _with_shared_manifest_locks(runners[key], plan.root,
                                         STEP_SHARED_MANIFEST_LOCKS[key])
             if key in STEP_SHARED_MANIFEST_LOCKS else runners[key])
            for key, name, critical in STEP_PLAN]


def _with_shared_manifest_locks(
        func: Callable[[], tuple[bool, str]], root: Path | str,
        rels: Sequence[str] | None = None) -> Callable[[], tuple[bool, str]]:
    """把步骤整段包在组目录 manifest 的进程间互斥里（防止并行写互相覆盖）。

    锁按共享文件（``meta/breadth/manifest.json`` 等）取，在步骤外圈整段持有：
    写者可能是本步拉起的子进程，锁必须覆盖到子进程落盘完成的时刻。步骤键不在
    :data:`STEP_SHARED_MANIFEST_LOCKS` 时直接返回原函数（不加锁、不加开销）。
    """
    files = tuple(rels or ())
    if not files:
        return func

    def runner() -> tuple[bool, str]:
        with ExitStack() as stack:
            for rel in files:
                stack.enter_context(interprocess_lock(Path(root) / rel))
            return func()

    return runner


def _slowest_steps(outcomes: Sequence[_StepOutcome], seconds: float,
                   limit: int = 5) -> list[dict[str, Any]]:
    """按耗时降序取前 ``limit`` 步（步骤名 / 秒数 / 占整链百分比）。

    百分比基数为整链实际耗时 ``seconds``；总耗时为 0（测试或异常）时记 0.0。
    结果同时供收尾打印与 ``run_end`` 结构化字段使用，保证统计脚本可读。
    """
    ranked = sorted(outcomes, key=lambda item: item.seconds, reverse=True)[:limit]
    total = seconds if seconds > 0 else 0.0
    return [{
        'step': item.key,
        'name': item.name,
        'seconds': round(item.seconds, 2),
        'pct': round(100.0 * item.seconds / total, 1) if total else 0.0,
        # 子进程次数/耗时：把「本地算得久」与「卡在外部请求」分开，归因不必再翻日志。
        'calls': item.calls,
        'call_seconds': round(item.call_seconds, 2),
        'rc': item.rc,
    } for item in ranked]


def _slow_line(item: dict[str, Any]) -> str:
    """Top N 一行：``名称 12.3s（45.0%，子进程 3 次 10.1s）``。"""
    text = f'{item["name"]} {item["seconds"]:.1f}s（{item["pct"]:.1f}%'
    if item.get('calls'):
        text += f'，子进程 {item["calls"]} 次 {item["call_seconds"]:.1f}s'
    return text + '）'


def _summary_line(plan: _Plan, outcomes: Sequence[_StepOutcome],
                  state: dict[str, Any], seconds: float) -> str:
    failed = [item for item in outcomes if item.status == 'failed']
    warnings = [item for item in outcomes if item.status == 'warning']
    skipped = [item for item in outcomes if item.status == 'skipped']
    lagged = [item for item in outcomes if item.category == 'source_lag']
    missing_deps = [item for item in outcomes
                    if item.category == DEPENDENCY_MISSING_CATEGORY]
    fatal = [item for item in failed if item.critical]
    report = state.get('report') or {}
    changed = len(state.get('changed') or ())
    line = (f'[日更] {plan.range_label} | {len(outcomes)} 步 '
            f'ok {len(outcomes) - len(failed) - len(warnings) - len(skipped)} / '
            f'失败 {len(failed)}（致命 {len(fatal)}）')
    if warnings:
        line += f' / 告警 {len(warnings)}'
    if skipped:
        line += f' / 跳过 {len(skipped)}'
    if missing_deps:
        line += f' / 依赖缺失·未执行 {len(missing_deps)}'
    if lagged:
        line += (f' | 源端 T+1 滞后 {len(lagged)} 步（本次基于 T-1 行情计算，'
                 f'{SOURCE_LAG_RETRY_HINT}）')
    return (line + f' | 变更 {changed} 件 +{report.get("added", 0):,}/-{report.get("deleted", 0):,} 行'
            f' | 总耗时 {seconds:.1f}s')


def _print_run_summary(plan: _Plan, outcomes: Sequence[_StepOutcome],
                       state: dict[str, Any], seconds: float,
                       slowest: Sequence[dict[str, Any]] | None = None) -> int:
    print(_summary_line(plan, outcomes, state, seconds))
    top = _slowest_steps(outcomes, seconds) if slowest is None else list(slowest)
    if top:
        print('[日更] 耗时 Top 5 | ' + ' | '.join(_slow_line(item) for item in top))
    for item in outcomes:
        if item.category == 'source_lag' and item.status != 'failed':
            print(f'[告警] {item.name}（源端当日数据滞后，本次基于 T-1 行情计算）| {item.detail}')
        elif item.category == 'source_lag' and item.status == 'failed':
            # critical 步源端滞后按真故障处理：打印致命失败并反映到退出码。
            print(f'[失败] {item.name}（致命，源端当日数据滞后）| {item.detail}')
        elif item.status == 'warning':
            print(f'[告警] {item.name}（非致命）| {item.detail}')
        elif item.status == 'failed':
            mark = '致命' if item.critical else '只记录'
            print(f'[失败] {item.name}（{mark}）| {item.detail}')
        elif item.status == 'skipped':
            why = f'，原因 {item.category}' if item.category else ''
            print(f'[跳过] {item.name}（本轮未执行{why}，不计成功）| {item.detail}')
    missing_deps = [item for item in outcomes
                    if item.category == DEPENDENCY_MISSING_CATEGORY]
    if missing_deps:
        # 依赖缺失单独成行：与「跳过」区分，避免被看成「本轮按计划没排上」。
        print(f'[日更] 依赖缺失·该步未执行 {len(missing_deps)} 步 | ' + ' | '.join(
            f'{item.name}：{item.detail}' for item in missing_deps))
    gate = state.get('quality_gate')
    if gate:
        print(f"[日更] 质量闸门 | 违规 {gate.get('violations', 0)} 条"
              f"（critical {gate.get('critical_violations', 0)} / warning 级 "
              f"{gate.get('warning_violations', 0)}"
              f"；行情规则 {gate.get('rule_violations', 0)}"
              f" / L0 体检 {gate.get('l0_violations', 0)}）"
              f" | 清单 {gate.get('report') or '—'}")
        released = gate.get('released') or {}
        if released:
            print(f"[日更] 质量闸门放行 | critical 违规 {released.get('violations', 0)} 条"
                  '已放行（--allow-quality-gate-violations：'
                  + '、'.join(f'{rule_id}={count}'
                             for rule_id, count in (released.get('rules') or {}).items())
                  + f"）| 清单 {released.get('report') or gate.get('report') or '—'}")
    l8 = state.get('live_reconcile')
    if l8:
        print(f"[日更] L8 对账 | 状态 {l8.get('state') or 'unknown'}"
              f" | exit={l8.get('exit_code')}")
    for line in _due_not_automated(plan):
        print(line)
    for line in _entrypoint_issues():
        print(f'[入口不可执行] {line}')
    # 退出码只按真故障（failed）决定：critical 步的 source_lag 已记为 failed（非 0），
    # 非 critical 的 source_lag 与既有告警步仍是 warning，不改变 rc。
    return 1 if any(item.critical and item.status == 'failed' for item in outcomes) else 0


def _run_id() -> str:
    """本进程的 run_id：优先取调度令牌里的值（``main`` 注入的环境变量）。"""
    from src.data.dataset_contracts import RUN_TOKEN_ENV  # noqa: PLC0415

    raw = os.environ.get(RUN_TOKEN_ENV, '')
    if raw:
        try:
            token = json.loads(raw)
        except ValueError:
            token = {}
        if isinstance(token, dict):
            value = str(token.get('run_id') or '').strip()
            if value:
                return value
    return f'pid-{os.getpid()}'


def _daily_index_facts(root: Path | None) -> dict[str, Any]:
    """``meta/daily_index.parquet`` 的末日与行数（取不到记 ``None``，不阻断收尾）。"""
    facts: dict[str, Any] = {'path': 'meta/daily_index.parquet', 'end': None, 'rows': None}
    if root is None or not (root / 'meta' / 'daily_index.parquet').is_file():
        return facts
    path = root / 'meta' / 'daily_index.parquet'
    try:
        facts['rows'] = int(pl.scan_parquet(str(path)).select(pl.len()).collect().item())
    except (OSError, pl.exceptions.PolarsError):
        facts['rows'] = None
    end = _daily_index_end(root)
    facts['end'] = end.isoformat() if end is not None else None
    return facts


#: verbose 下写进状态卡 ``detail`` 的 traceback 上限：末 20 帧（每帧约 2 行）、总长 ≤4KB，
#: 避免单步异常把状态卡撑爆；非 verbose 不落 traceback，输出逐字不变。
TRACEBACK_MAX_FRAMES = 20
TRACEBACK_MAX_CHARS = 4096


def _trim_traceback(text: str) -> str:
    """traceback 只留末 ``TRACEBACK_MAX_FRAMES`` 帧且总长不超 ``TRACEBACK_MAX_CHARS``。"""
    lines = (text or '').strip().splitlines()
    head = lines[:1] if lines and lines[0].startswith('Traceback') else []
    body = lines[len(head):]
    out = '\n'.join(head + body[-(TRACEBACK_MAX_FRAMES * 2):])
    return out[-TRACEBACK_MAX_CHARS:]


def _step_entry(item: _StepOutcome, *, verbose: bool = False) -> dict[str, Any]:
    """状态卡里单步的一条记录：状态口径与 :class:`_StepOutcome` 完全同源。

    ``detail`` 默认只留首行（≤300 字）；``verbose`` 且该步由异常终结时，在首行后追加
    截断后的 traceback，排障不必重跑。字段本身不新增，仍写 ``detail``。
    """
    detail = (item.detail or '').strip().splitlines()
    text = detail[0][:300] if detail else ''
    if verbose and item.traceback:
        text = f'{text}\n{_trim_traceback(item.traceback)}'
    return {
        'step': item.key,
        'name': item.name,
        'status': item.status,
        'ok': item.ok,
        'skipped': item.skipped,
        'critical': item.critical,
        'category': item.category or None,
        'seconds': round(item.seconds, 2),
        'detail': text,
    }


def _write_step_card(plan: _Plan, outcomes: Sequence[_StepOutcome],
                     state: dict[str, Any], seconds: float,
                     slowest: Sequence[dict[str, Any]], code: int,
                     not_run: Sequence[str] = (), *,
                     verbose: bool = False) -> Path | None:
    """落一份「日更状态卡」：排查日更先读它，不必再翻 1MB+ console 日志。

    每步只留 ``name`` / ``seconds`` / ``ok`` 与 detail 首行，另给 Top5 慢步、总计、
    失败与告警清单、``daily_index`` 末日与行数、``run_id``；状态字段直接取
    :attr:`_StepOutcome.status`（ok / skipped / warning / failed），不新造口径，
    另单列 ``skipped``（本轮未执行）与 ``not_run``（本轮没排上的步骤）。
    按**运行日**命名（不是目标交易日）：同一天多轮时顶层是最后一轮，前几轮压进
    ``previous_runs``（最多 5 条）。落盘失败只告警，不影响退出码。
    """
    now = datetime.now()
    path = WORK_LOG_DIR / f'daily_step_card_{now:%Y%m%d}.json'
    failed = [item for item in outcomes if item.status == 'failed']
    warnings = [item for item in outcomes if item.status == 'warning']
    skipped = [item for item in outcomes if item.status == 'skipped']
    report = state.get('report') or {}
    # 测试里的 plan 是 duck-typed 替身，可能没有 root / range_label：取不到就留空，
    # 诊断件不参与判定，不能反过来把收尾打断。
    root = getattr(plan, 'root', None)
    latest = getattr(plan, 'latest', None)
    history: list[dict[str, Any]] = []
    if path.is_file():
        try:
            previous = json.loads(path.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            previous = {}
        if isinstance(previous, dict):
            history = [item for item in (previous.get('previous_runs') or [])
                       if isinstance(item, dict)]
            if previous.get('run_id'):
                history.append({key: previous.get(key) for key in (
                    'run_id', 'generated_at', 'target_date', 'range', 'exit',
                    'seconds', 'counts')})
    counts = {
        'steps': len(outcomes),
        'ok': sum(1 for item in outcomes if item.status == 'ok'),
        'skipped': len(skipped),
        'warning': len(warnings),
        'failed': len(failed),
        'failed_critical': sum(1 for item in failed if item.critical),
        'dependency_missing': sum(1 for item in outcomes
                                  if item.category == DEPENDENCY_MISSING_CATEGORY),
        'not_run': len(not_run),
    }
    card = {
        'schema': 1,
        'run_id': _run_id(),
        'generated_at': now.isoformat(timespec='seconds'),
        'date': now.date().isoformat(),
        'target_date': latest.isoformat() if latest is not None else None,
        'range': getattr(plan, 'range_label', ''),
        'argv': sys.argv[1:],
        'exit': code,
        'seconds': round(seconds, 2),
        'counts': counts,
        'steps': [_step_entry(item, verbose=verbose) for item in outcomes],
        'slowest': [dict(item) for item in slowest],
        'failed': [_step_entry(item, verbose=verbose) for item in failed],
        'warnings': [_step_entry(item, verbose=verbose) for item in warnings],
        'skipped': [_step_entry(item, verbose=verbose) for item in skipped],
        'dependency_missing': [
            _step_entry(item, verbose=verbose) for item in outcomes
            if item.category == DEPENDENCY_MISSING_CATEGORY],
        'not_run': list(not_run),
        'changed_files': len(state.get('changed') or ()),
        'rows': {'added': report.get('added', 0), 'deleted': report.get('deleted', 0)},
        # 质量闸门与 L8 对账的关键数字显式入卡（缺省写 null，不参与判定）。
        'quality_gate': state.get('quality_gate'),
        'live_reconcile': state.get('live_reconcile'),
        'daily_index': _daily_index_facts(root),
        'previous_runs': history[-5:],
    }
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        # 同目录临时文件 + os.replace 原子落盘：并发/中断不会留下半截状态卡，
        # 读改写流程与字段语义不变（写入模块见 src.data.atomic_write）。
        write_text_atomic(
            json.dumps(card, ensure_ascii=False, indent=2), path, encoding='utf-8')
    except OSError as exc:
        logger.warning('[daily] 状态卡落盘失败（不影响判定）：{}', exc)
        return None
    _log_event({'event': 'step_card', 'pid': os.getpid(), 'path': str(path),
                'run_id': card['run_id'], 'exit': code,
                'seconds': card['seconds'], 'target': card['target_date'],
                'failed': counts['failed'], 'warning': counts['warning']})
    print(f'[日更] 状态卡 {path.as_posix()}（{counts["steps"]} 步 / '
          f'失败 {counts["failed"]} / 告警 {counts["warning"]} / '
          f'跳过 {counts["skipped"]} / 未运行 {counts["not_run"]}）')
    return path


def _step_history_path(day: date | None = None) -> Path:
    """分步历史文件：按运行日一切、逐轮追加（``work/logs``，不进 ``data/``）。"""
    return WORK_LOG_DIR / f'daily_steps_{(day or date.today()):%Y%m%d}.jsonl'


def _write_step_history(plan: _Plan, outcomes: Sequence[_StepOutcome],
                        seconds: float, code: int) -> Path | None:
    """本轮分步历史：一步一行 JSONL，逐轮追加（不覆盖），供耗时长尾分析。

    每行字段：``run_id`` / ``target_date`` / ``step`` / ``name`` / ``status`` /
    ``skipped`` / ``critical`` / ``category`` / ``rc`` / ``started_at`` / ``ended_at`` /
    ``seconds`` / ``calls`` / ``call_seconds`` / ``counts`` / ``detail``。
    ``calls`` 与 ``call_seconds`` 是本步派生子进程的次数与耗时（外部请求与重任务
    的代理指标），``counts`` 是从明细抽出的量化产出（件数 / 行数 / 覆盖数），
    两者合起来即可判「慢是因为数据多」还是「卡在外部请求」。
    与状态卡互不替代：状态卡是「一天一份、可读摘要」，本文件是「一轮一段、
    逐轮追加的时间序列」。落盘失败只告警，不影响退出码。
    """
    now = datetime.now()
    path = _step_history_path(now.date())
    target = getattr(plan, 'latest', None)
    run_id = _run_id()
    common = {'schema': 1, 'run_id': run_id, 'pid': os.getpid(),
              'date': now.date().isoformat(),
              'target_date': target.isoformat() if target is not None else None,
              'range': getattr(plan, 'range_label', ''),
              'run_seconds': round(seconds, 2), 'run_exit': code}
    lines = []
    for item in outcomes:
        record = dict(common)
        record.update({
            'step': item.key, 'name': item.name, 'critical': item.critical,
            'status': item.status, 'category': item.category or None,
            'skipped': item.status == 'skipped', 'rc': item.rc,
            'started_at': item.started_at, 'ended_at': item.ended_at,
            'seconds': round(item.seconds, 2),
            'calls': item.calls, 'call_seconds': round(item.call_seconds, 2),
            'counts': item.counts or None, 'detail': _detail_line(item.detail),
        })
        lines.append(json.dumps(record, ensure_ascii=False))
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open('a', encoding='utf-8') as handle:
            handle.write('\n'.join(lines) + '\n')
    except OSError as exc:
        logger.warning('[daily] 分步历史落盘失败（不影响判定）：{}', exc)
        return None
    _log_event({'event': 'step_history', 'pid': os.getpid(), 'path': str(path),
                'run_id': run_id, 'steps': len(lines),
                'seconds': round(seconds, 2)})
    return path


def _dividend_skip_note(args: argparse.Namespace) -> str:
    if args.skip_dividend_refresh:
        return '  ← 本轮跳过（--skip-dividend-refresh）'
    if not args.allow_remote:
        return '  ← 本轮跳过（本轮 argv 无 --allow-remote）'
    return f'  ← 基金年度批量 + 个股近两报告期，增量窗口 {args.dividend_bootstrap_days} 天兜底'


def _sw_index_skip_note(args: argparse.Namespace) -> str:
    if args.skip_sw_index:
        return '  ← 本轮跳过（--skip-sw-index）'
    if not args.allow_remote:
        return '  ← 本轮跳过（本轮 argv 无 --allow-remote）'
    return '  ← 801xxx 只追加本地末根之后的日期，不追 T 日'


def _dividend_monthly_skip_note(args: argparse.Namespace) -> str:
    if args.skip_dividend_monthly:
        return '  ← 本轮跳过（--skip-dividend-monthly）'
    if not args.allow_remote:
        return '  ← 本轮跳过（本轮 argv 无 --allow-remote）'
    due, why = _dividend_monthly_due(args.dividend_monthly_days)
    if not due:
        return f'  ← 本轮跳过（{why}）'
    return f'  ← 5 阶段串行（{why}；超时 {DIVIDEND_MONTHLY_TIMEOUT_S // 3600}h）'


def _factor_panel_skip_note(args: argparse.Namespace) -> str:
    if args.skip_factor_panel:
        return '  ← 本轮跳过（--skip-factor-panel）'
    return '  ← 只算目标日截面，按 signal_date 分区 upsert'


def _b_topn_skip_note(plan: _Plan, args: argparse.Namespace) -> str:
    if args.skip_b_topn_picks:
        return '  ← 本轮跳过（--skip-b-topn-picks）'
    if not _is_month_end_signal(plan.root, plan.latest):
        return f'  ← {plan.latest} 非月末调仓日，跳过'
    return '  ← 月末调仓日，产出行业内前 2 → 合并前 50 等权'


def _factor_skip_note(plan: _Plan, args: argparse.Namespace) -> str:
    if args.skip_factor_refresh:
        return '  ← 本轮跳过（--skip-factor-refresh）'
    stock_stale = len(_stale_factor_codes(plan.root, 'stock'))
    fund_stale = len(_stale_factor_codes(plan.root, 'fund'))
    if stock_stale + fund_stale == 0:
        return '  ← 因子末日均已对齐行情，跳过'
    return f'  ← 个股 {stock_stale} 只 / 基金 {fund_stale} 只待增量重算'


def _skip_note(key: str, plan: _Plan, args: argparse.Namespace) -> str:  # noqa: C901
    """dry-run 每步的跳过/口径提示（按步骤键逐条分支，拆函数反而更难对读）。"""
    if key == 'fill' and not args.allow_remote:
        return '  ← 本轮跳过（本轮 argv 无 --allow-remote）'
    if key == 'fund_quote':
        if args.skip_fund_refresh:
            return '  ← 本轮跳过（--skip-fund-refresh）'
        end = _daily_index_end(plan.root, kinds=('fund',))
        if end is None:
            return '  ← 无 fund 覆盖，执行时会判失败'
        if end >= plan.latest:
            return f'  ← 末日 {end} 已最新，跳过'
        behind = sum(1 for value in _quote_end_by_code(plan.root, 'fund').values()
                     if value < plan.latest)
        return f'  ← 末日 {end} → {plan.latest}，落后 {behind} 只'
    if key == 'factor':
        return _factor_skip_note(plan, args)
    if key == 'quality_gate' and getattr(args, 'skip_quality_gate', False):
        return '  ← 本轮跳过（--skip-quality-gate）'
    if key == 'live_reconcile' and getattr(args, 'skip_live_reconcile', False):
        return '  ← 本轮跳过（--skip-live-reconcile）'
    if key in ('dividend_monthly', 'dividend'):
        if key == 'dividend_monthly':
            return _dividend_monthly_skip_note(args)
        return _dividend_skip_note(args)
    if key == 'sw_index':
        return _sw_index_skip_note(args)
    if key == 'industry_pit_monthly':
        if not getattr(args, 'allow_remote_industry_pit', False):
            return '  ← 本轮跳过（本轮 argv 无 --allow-remote-industry-pit）'
        skip, period = _period_gate(plan, key, 'monthly')
        if skip:
            return f'  ← 本轮跳过（{period}）'
        return f'  ← 联网重建（{period}），失败只告警'
    if key == 'valuation' and (args.skip_valuation or not args.allow_remote):
        return '  ← 本轮跳过'
    if key == 'index_valuation' and (args.skip_index_valuation or not args.allow_remote
                                     or not _is_month_end_signal(plan.root, plan.latest)):
        return '  ← 本轮跳过'
    if key == 'factor_panel':
        return _factor_panel_skip_note(args)
    if key == 'b_topn_picks':
        return _b_topn_skip_note(plan, args)
    if key == 'st' and args.skip_st_refresh:
        return '  ← 本轮跳过'
    if key in ('st_daily', 'limit_daily'):
        if args.codes:
            return '  ← 代码清单补数模式跳过'
        if key == 'st_daily' and args.skip_st_daily:
            return '  ← 本轮跳过（--skip-st-daily）'
        if key == 'limit_daily' and (args.skip_limit_daily or args.skip_st_daily):
            return '  ← 本轮跳过'
        window = _derived_window(plan, args)
        lead = '依赖 ST 逐日 | ' if key == 'limit_daily' else ''
        return f"  ← {lead}{window['mode']} since {window['since']}（{window['note']}）"
    if key == 'basic' and (args.skip_basic_refresh
                           or not _basic_due(plan.root, args.basic_refresh_days)):
        return '  ← 本轮跳过（未到期/已关闭）'
    if key == 'pool' and (args.skip_pool_refresh
                          or not _pool_due(plan.root, args.pool_refresh_days)):
        return '  ← 本轮跳过（未到期/已关闭）'
    return ''


def _print_dry_plan(plan: _Plan, args: argparse.Namespace) -> None:
    print(f'[日更 dry-run] {plan.range_label} | 覆盖 {len(plan.coverage)} 个标的 | '
          f'待补 {len(plan.gaps)} 个 | 计划写 {len(plan.plan_quote)} 件 | '
          f'输入集合哈希 {plan.inputs["input_hash"][:12]} | '
          f'--allow-remote={"on" if args.allow_remote else "off"} '
          f'--allow-remote-industry-pit='
          f'{"on" if getattr(args, "allow_remote_industry_pit", False) else "off"}')
    only_keys = tuple(item.strip() for item in
                      str(getattr(args, 'only', '') or '').split(',') if item.strip())
    if _full_daily_run(args, only_keys):
        if _tdx_download_enabled(args, only_keys):
            mode = '开启（--tdx-download；失败重试 1 次后降级继续）'
        else:
            mode = '默认跳过（--tdx-download 可开启）；跳过时按就绪预检把滞后记 source_lag'
        print(f'   0. 盘后日线下载 + 校验：{mode}')
    for index, (key, name, critical) in enumerate(STEP_PLAN, 1):
        mark = '（致命）' if critical else ''
        print(f'  {index:>2}. {name}{mark}{_skip_note(key, plan, args)}')
    step_index = {key: no for no, (key, _, _) in enumerate(STEP_PLAN, 1)}
    print(f'  顺序约束：备份（第 {step_index["backup"]} 步）在所有写 data/ 的步骤之后，'
          f'门禁（第 {step_index["gate"]} 步）在备份之后，数据集体检（第 '
          f'{step_index["dataset_health"]} 步）是只读收尾闸门：异常只改退出码、'
          '不回滚已完成的入库步骤；任一步失败只记录并继续，致命步失败返回 1。')


def _log_event(payload: dict[str, Any]) -> None:
    """统一日志：锁与 run 事件追加到同一份 JSONL（失败不影响执行）。

    并行段的多个线程会同时写这份 JSONL，故整行写入持线程锁，避免两行交错。
    """
    try:
        DAILY_LOG.parent.mkdir(parents=True, exist_ok=True)
        line = json.dumps(payload, ensure_ascii=False) + '\n'
        with _LOG_LOCK:
            with DAILY_LOG.open('a', encoding='utf-8') as handle:
                handle.write(line)
    except OSError as exc:
        logger.warning('[daily] 日志写入失败（不影响执行）：{}', exc)


def _pid_alive(pid: int) -> bool:
    """进程存活判定（不发信号，避免误杀）；判定口径统一在 ``src.utils.entry_lock``。"""
    return pid_alive(pid)


def _read_log_tail(limit: int = 400) -> list[dict[str, Any]]:
    """读统一日志末尾若干条事件（解析失败的行跳过）。"""
    try:
        lines = DAILY_LOG.read_text(encoding='utf-8', errors='replace').splitlines()
    except OSError:
        return []
    events: list[dict[str, Any]] = []
    for line in lines[-limit:]:
        try:
            item = json.loads(line)
        except ValueError:
            continue
        if isinstance(item, dict):
            events.append(item)
    return events


def _unfinished_run(pid: int) -> tuple[bool, dict[str, Any] | None]:
    """该 pid 的 run_start 之后是否缺 run_end（硬杀/异常退出），并给出最后一条事件。"""
    events = _read_log_tail()
    if not events:
        return False, None
    last_end = max((i for i, item in enumerate(events)
                    if item.get('event') == 'run_end'), default=-1)
    for index in range(len(events) - 1, -1, -1):
        item = events[index]
        if item.get('event') != 'run_start':
            continue
        if int(item.get('pid') or 0) != pid:
            continue
        return index > last_end, events[-1]
    return False, events[-1]


def _lock_mtime() -> str:
    """锁文件 mtime（ISO 秒级）；取不到返回 '?'。"""
    try:
        return datetime.fromtimestamp(LOCK_PATH.stat().st_mtime).isoformat(timespec='seconds')
    except OSError:
        return '?'


def _acquire_lock(token: dict[str, Any], target: str | None = None, *,
                  force_takeover: bool = False) -> Path:
    """入口锁 + run 令牌：同一时间只允许一个写数据进程。

    持锁进程仍存活（``true``）时**一律不自动接管**，即使已超过
    :data:`LOCK_MAX_AGE_HOURS`——超龄不等于卡死，自动接管会让两次日更同时
    写 ``data/local_store/**``，故超龄只写进 ``lock_blocked`` 事件的
    ``over_age`` 作告警。确需强夺时由调用方显式传 ``force_takeover``
    （CLI ``--force-takeover``），并把原持有者 pid、持锁时长与原因写进
    ``lock_force_takeover`` 事件。只有 pid 已不存在才按陈旧锁归档接管。

    判定统一走 :func:`src.utils.entry_lock.assess_lock`（与
    ``tools/maintenance_entry.py`` 同一口径）。

    ``target`` 是本次想跑的目标交易日（拿不到时给 'auto（未探测）'）。被活跃锁挡下
    时也要落一条 ``lock_blocked`` 事件——外界据此区分「没跑」与「被挡」。
    """
    LOCK_PATH.parent.mkdir(parents=True, exist_ok=True)
    for _ in range(2):
        try:
            fd = os.open(str(LOCK_PATH), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except FileExistsError:
            state = assess_lock(LOCK_PATH, LOCK_MAX_AGE_HOURS,
                                alive_check=_pid_alive)
            pid = state.pid
            age = state.age_hours
            age_text = '未记录' if age is None else f'{age:.1f}'
            if state.active:
                if not force_takeover:
                    lock_mtime = _lock_mtime()
                    _log_event({'event': 'lock_blocked', 'pid': os.getpid(),
                                'holder_pid': pid, 'lock_mtime': lock_mtime,
                                'holder_started_at': state.started_at,
                                'holder_age_hours': None if age is None else round(age, 2),
                                'over_age': state.over_age,
                                'target_date': target or 'auto（未探测）',
                                'lock_path': str(LOCK_PATH),
                                'ts': datetime.now().isoformat(timespec='seconds')})
                    message = (f'[daily] 已有数据更新进程在运行（pid {pid}，起始 '
                               f'{state.started_at or "?"}，已 {age_text}h，锁 '
                               f'{LOCK_PATH}）；超龄也不自动接管，确需强夺请加 '
                               f'--force-takeover；本次退出（见 lock_blocked）')
                    logger.error(message)
                    raise SystemExit(message) from None
                # 显式强夺：原持有者仍存活，必须留全「谁、多久、为什么」再归档。
                reason = '--force-takeover（调用方确认原持有者已卡死）'
                logger.error('[daily] 强制接管入口锁：原持有者 pid {} 仍存活（起始 {}，'
                             '已 {}h，锁 mtime {}），原因 {}；见 lock_force_takeover',
                             pid, state.started_at or '?', age_text, _lock_mtime(), reason)
                _log_event({'event': 'lock_force_takeover', 'pid': os.getpid(),
                            'holder_pid': pid,
                            'holder_started_at': state.started_at,
                            'holder_age_hours': None if age is None else round(age, 2),
                            'over_age': state.over_age,
                            'lock_mtime': _lock_mtime(), 'reason': reason,
                            'target_date': target or 'auto（未探测）',
                            'lock_path': str(LOCK_PATH),
                            'ts': datetime.now().isoformat(timespec='seconds')})
            if not state.alive:
                # 「锁在、pid 已不存在、日志无对应 run_end」= 上一轮被硬杀且没收尾：
                # 不能静默接管，先落一条可检索的告警事件（含 pid、锁 mtime、最后事件）。
                unfinished, last_event = _unfinished_run(pid)
                if unfinished:
                    lock_mtime = _lock_mtime()
                    logger.error('[daily] 上一轮未收尾（pid {} 已不存在，锁 mtime {}，'
                                 '最后事件 {}），按陈旧锁归档后继续；见 stale_lock_unfinished_run',
                                 pid, lock_mtime, last_event)
                    _log_event({'event': 'stale_lock_unfinished_run', 'pid': pid,
                                'lock_mtime': lock_mtime, 'last_event': last_event,
                                'started_at': state.started_at,
                                'ts': datetime.now().isoformat(timespec='seconds')})
            archived = LOCK_PATH.with_name(
                f'{LOCK_PATH.name}.stale.{datetime.now():%Y%m%d%H%M%S}')
            os.replace(LOCK_PATH, archived)
            logger.warning('[daily] 陈旧锁（pid {}，存活 {}，{}h）已归档到 {}，继续执行',
                           pid, state.alive, age_text, archived)
            _log_event({'event': 'stale_lock', 'pid': pid, 'alive': state.alive,
                        'hours': None if age is None else round(age, 2),
                        'archived': archived.name})
            continue
        with os.fdopen(fd, 'w', encoding='utf-8') as handle:
            json.dump(token, handle, ensure_ascii=False)
        _log_event({'event': 'lock_acquired', **token})
        return LOCK_PATH
    raise SystemExit(f'[daily] 两次尝试仍未取得入口锁：{LOCK_PATH}')


def _release_lock(path: Path, token: dict[str, Any] | None = None) -> None:
    """释放入口锁：只删**自己持有**的锁，别人的锁只记录不删除。

    ``--force-takeover`` 之后原持有者仍会在 ``finally`` 里释放锁，若不校验持有者
    就会把新持锁者的锁删掉（锁消失后第三路进程可直接进来，两路并发写
    ``data/local_store/**``）。校验项见 :func:`src.utils.entry_lock.holder_mismatch`：
    ``pid`` + 传入 ``token`` 时的 ``run_id`` / ``started_at``。不符时落一条
    ``lock_release_skipped`` 事件并保留文件，由真实持有者自行释放。
    """
    payload = read_lock_payload(path)
    reason = holder_mismatch(payload, token=token)
    if reason:
        logger.warning('[daily] 跳过释放入口锁（{}）：{}；保留文件，等持有者自行释放',
                       path, reason)
        _log_event({'event': 'lock_release_skipped', 'pid': os.getpid(),
                    'holder_pid': payload.get('pid'),
                    'reason': reason, 'lock_path': str(path),
                    'ts': datetime.now().isoformat(timespec='seconds')})
        return
    try:
        path.unlink()
    except FileNotFoundError:
        return
    except OSError as exc:
        logger.warning('[daily] 锁释放失败（需人工清理 {}）：{}', path, exc)
        return
    _log_event({'event': 'lock_released', 'pid': os.getpid()})


def _run_apply(plan: _Plan, args: argparse.Namespace,
               only: tuple[str, ...] = ()) -> int:
    resume_from = str(getattr(args, 'resume_from', '') or '').strip()
    degraded: str | None = None
    if _tdx_download_enabled(args, only) and (
            not resume_from or {'build', 'fund_quote'} & set(
                _resume_step_keys(resume_from, only))):
        ok, detail = _run_tdx_download(plan, args)
        if not ok:
            # 重试后仍失败：不整条退出。留告警记录，进入降级模式继续后续步骤；
            # build 由既有「通达信未落地」守卫判失败且不写数据，基金行情刷新在
            # _step_fund_quotes 里直接跳过，其它步骤按各自判据执行。
            degraded = detail
            args.tdx_degraded = True
            _log_event({'event': 'tdx_download_degraded', 'pid': os.getpid(),
                        'reason': detail,
                        'action': 'continue_without_fresh_tdx',
                        'ts': datetime.now().isoformat(timespec='seconds')})
            print(f'[daily][WARNING] 盘后日线下载/校验失败（已重试）：{detail}')
            print('[daily][WARNING] 降级执行：跳过通达信依赖的写盘步骤，其余步骤继续；'
                  '本次退出码按失败处理')
        else:
            logger.info('[daily] 第 0 步 {}', detail)
    batch = args.batch or f'daily_{plan.latest.strftime("%Y%m%d")}'
    batch_dir = _unique_batch_dir(batch)
    _write_staging(batch_dir, plan.gaps, plan.inputs)

    state: dict[str, Any] = {'batch_dir': batch_dir}
    if degraded:
        state['degraded'] = {'step': 'tdx_download', 'reason': degraded}
    if resume_from:
        resume_keys = set(_resume_step_keys(resume_from, only))
        steps = [item for item in _step_list(plan, args, state)
                 if item[0] in resume_keys]
    else:
        steps = [item for item in _step_list(plan, args, state)
                 if not only or item[0] in only]
    skipped: dict[str, str] = {}
    stale_keys: frozenset[str] | None = None
    # 供 fill 步判定「跳过 TDX 已覆盖标的」的绑定条件：本轮计划步骤 + 预检结果。
    args.planned_steps = tuple(item[0] for item in steps)
    args.tdx_preflight_ready = None
    if not degraded and _tdx_preflight_enabled(args, only):
        kinds = _preflight_kinds(item[0] for item in steps)
        if kinds:
            ready, note, ends = _tdx_preflight(plan, kinds)
            args.tdx_preflight_ready = ready
            _log_event({'event': 'tdx_preflight', 'pid': os.getpid(), 'ready': ready,
                        'target': plan.latest.isoformat(),
                        'end': {kind: value.isoformat() if value else None
                                for kind, value in ends.items()},
                        'note': note,
                        'ts': datetime.now().isoformat(timespec='seconds')})
            if not ready:
                lagging = {kind for kind, end in ends.items()
                           if end is None or end < plan.latest}
                present = {item[0] for item in steps}
                if lagging & {'stock', 'index'} and 'build' in present:
                    skipped['build'] = note
                if 'fund' in lagging and 'fund_quote' in present:
                    skipped['fund_quote'] = note
                stale_keys = STALE_DOWNSTREAM_KEYS | PREFLIGHT_STALE_DOWNSTREAM_KEYS
                print(f'[daily][WARNING] 通达信就绪预检未通过：{note}；'
                      f'跳过 {",".join(skipped) or "无"}，其余步骤照常执行')
    run_start = {'event': 'run_start', 'pid': os.getpid(), 'argv': sys.argv[1:],
                 'range': plan.range_label, 'steps': [item[0] for item in steps],
                 'degraded': bool(degraded),
                 'ts': datetime.now().isoformat(timespec='seconds')}
    if resume_from:
        run_start['resume_from'] = resume_from
    if skipped:
        run_start['skipped'] = sorted(skipped)
    _log_event(run_start)
    started = time.perf_counter()
    jobs = max(1, int(getattr(args, 'jobs', 1) or 1))
    if skipped or stale_keys is not None:
        outcomes = _run_steps(steps, state, skipped=skipped, stale_keys=stale_keys,
                              verbose=bool(getattr(args, 'verbose', False)),
                              root=getattr(plan, 'root', None), jobs=jobs)
    else:
        outcomes = _run_steps(steps, state, verbose=bool(getattr(args, 'verbose', False)),
                              root=getattr(plan, 'root', None), jobs=jobs)
    seconds = time.perf_counter() - started

    report = state.get('report') or {}
    _mark_applied(batch_dir, {
        'changed_files': len(state.get('changed') or ()),
        'rows_added': report.get('added', 0),
        'rows_deleted': report.get('deleted', 0),
        'diffs': len(report.get('problems') or ()),
        'agg_sha256': state.get('digest'),
        'health_errors': (state.get('health') or {}).get('error', 0),
        'health_warns': (state.get('health') or {}).get('warn', 0),
        'degraded': degraded,
    })
    slowest = _slowest_steps(outcomes, seconds)
    code = _print_run_summary(plan, outcomes, state, seconds, slowest=slowest)
    if degraded:
        code = 1
    done = {item.key for item in outcomes}
    not_run = [item[0] for item in _step_list(plan, args, state)
               if item[0] not in done]
    _write_step_card(plan, outcomes, state, seconds, slowest, code, not_run,
                     verbose=bool(getattr(args, 'verbose', False)))
    history_path = _write_step_history(plan, outcomes, seconds, code)
    _log_event({'event': 'run_end', 'exit': code, 'seconds': round(seconds, 2),
                'step_history': str(history_path) if history_path else None,
                'slowest': slowest,
                'failed': [item.key for item in outcomes if item.status == 'failed'],
                'skipped': [item.key for item in outcomes if item.status == 'skipped'],
                'source_lag': [item.key for item in outcomes
                               if item.category == 'source_lag'],
                'degraded': degraded,
                'failed_noncritical': [
                    {'step': item['step'], 'name': item['name'],
                     'exit': item['exit']}
                    for item in (state.get('failed_noncritical') or [])],
                'not_run': not_run,
                'ts': datetime.now().isoformat(timespec='seconds')})
    if args.target_holdings:
        _run_target_holdings(plan.latest, args.capital)
    return code


def _target_hint(args: argparse.Namespace) -> str:
    """被锁挡下时报告的「本次目标交易日」：显式 --end 优先，否则回退本地最新末根。"""
    if args.end:
        return args.end.isoformat()
    try:
        root = Path(args.store_root) if args.store_root else Path(default_store_root())
        latest = _latest_local(_coverage(root))
        return latest.isoformat() if latest else 'auto（未探测）'
    except Exception:  # noqa: BLE001 - 仅用于留痕，取不到不阻断
        return 'auto（未探测）'


def main(argv: list[str] | None = None) -> int:
    raw = list(sys.argv[1:] if argv is None else argv)
    if DETACH_RELAY_FLAG in raw:
        return _relay(raw)

    parser = argparse.ArgumentParser(description='日更/补数单入口（一条命令 + 一行状态）')
    parser.add_argument('--start', '--since', dest='start', type=_parse_date, default=None,
                        help='起始日期（YYYY-MM-DD；--since 同义，作为采集/构建下界）')
    parser.add_argument('--end', '--until', dest='end', type=_parse_date, default=None,
                        help='目标交易日（--until 同义；缺省：允许联网时自动探测，否则取本地最新末根）')
    parser.add_argument('--codes', default='', help='逗号分隔的 ts_code 清单（补数用）')
    parser.add_argument('--code-file', default='', help='代码清单文件（一行一个，补数用）')
    parser.add_argument('--batch', default='', help='补数批次名，缺口落到 _staging/<批次>/')
    parser.add_argument('--data-types', default='stock,index',
                        help='参与采集的资产类型（默认 stock,index）')
    parser.add_argument('--max-gap-days', type=int, default=DEFAULT_MAX_GAP_DAYS,
                        help='末根距目标交易日超过该天数视为长期停更，不进待补清单（默认 90）')
    parser.add_argument('--store-root', default=None, help='local_store 根（默认取项目配置）')
    parser.add_argument('--apply', action='store_true', help='真正写盘（缺省 dry-run）')
    parser.add_argument('--dry-run', action='store_true',
                        help='显式 dry-run（默认行为；与 --apply 同给时以 dry-run 为准，不取锁不写盘）')
    parser.add_argument('--only', default='',
                        help='只执行指定步骤（逗号分隔步骤键，键见 dry-run 清单）')
    parser.add_argument('--jobs', type=int, default=4,
                        help='步骤级并发度（默认 4=1 条串行主链 + 3 个线程池 worker；'
                             '只把中段只读池与尾段只读池并行，联网步与 data/ 写入步'
                             '保持串行；1=整条串行，与未加并行前完全一致）')
    parser.add_argument('--full', action='store_true',
                        help='全量模式（等同 --full-derived：ST/涨跌停全量重建）')
    parser.add_argument('--allow-remote', action='store_true',
                        help='显式允许联网采集（缺省只跑本地构建与校验）')
    parser.add_argument('--allow-remote-industry-pit', action='store_true',
                        help='单独允许行业 PIT 月频重建联网（不依赖 --allow-remote）')
    parser.add_argument('--verbose', action='store_true',
                        help='打开 INFO/DEBUG 过程日志（缺省静默，只留一行状态与告警）')
    parser.add_argument('--target-holdings', action='store_true',
                        help='apply 成功后顺带生成 v3 每日目标持仓清单（只读消费，'
                             '失败不改日更原有退出码）')
    parser.add_argument('--capital', type=float, default=1e9,
                        help='目标持仓清单的资金规模（元，仅 --target-holdings 生效）')
    parser.add_argument('--skip-st-refresh', action='store_true',
                        help='跳过 ST 区间表日更（risk_flags refresh + st_history build）')
    parser.add_argument('--skip-st-daily', action='store_true',
                        help='跳过 ST 逐日面板增量（tools/build_st_daily.py，meta/st/daily）')
    parser.add_argument('--skip-limit-daily', action='store_true',
                        help='跳过涨跌停逐日增量（tools/build_limit_board.py，meta/limit/daily）')
    parser.add_argument('--skip-quality-gate', action='store_true',
                        help='跳过质量闸门（L0 体检 A1–A14 + 行情 15 条契约规则；'
                             '默认开，error 级违规拦截、该步失败并退出码非 0，'
                             '放行用 --allow-quality-gate-violations）')
    parser.add_argument('--allow-quality-gate-violations',
                        dest='allow_quality_gate_violations', action='store_true',
                        help='放行质量闸门的 critical（error 级规则）违规：默认拦截，'
                             '放行时把被放行的规则与条数写进 reports 清单与 '
                             'quality_gate_release 事件留证，退出码不受影响')
    parser.add_argument('--skip-live-reconcile', action='store_true',
                        help='跳过 L8 订单三方对账状态步（默认开，非致命；'
                             '未结算/不符只记 warning，汇总带状态与退出码）')
    parser.add_argument('--tdx-download', dest='tdx_download', action='store_true',
                        help='显式开启第 0 步通达信盘后日线自动下载（默认跳过：该步骤依赖本机 '
                             'TdxW 客户端，无人值守成功率低；默认跳过时自动做开跑前就绪预检，'
                             '股票/指数末根滞后按 source_lag 降级处理）')
    parser.add_argument('--derived-lookback-days', type=int,
                        default=DERIVED_LOOKBACK_SESSIONS,
                        help='ST/涨跌停增量窗口：最近 N 个交易日所在月分区（默认 5）')
    parser.add_argument('--full-derived', action='store_true',
                        help='强制 ST/涨跌停全量重建（历史源被修订后使用）')
    parser.add_argument('--skip-fund-refresh', action='store_true',
                        help='跳过基金行情刷新（通达信本地增量）')
    parser.add_argument('--skip-factor-refresh', action='store_true',
                        help='跳过复权因子刷新（个股 + 基金增量重算）')
    parser.add_argument('--no-tdx-landing-guard', dest='tdx_landing_guard',
                        action='store_false',
                        help='关闭 build 前的通达信日结落地守卫（默认开启：每 45 秒重试）')
    parser.add_argument('--tdx-preflight', dest='tdx_preflight', action='store_true',
                        help='强制开启开跑前只读预检通达信日结（股票/指数/基金三类）；未就绪时跳过 '
                             'build/fund_quote 并记 source_lag amber，其余步骤照常跑'
                             '（默认跳过下载的完整日更已自动开启；显式 --tdx-download 时需本参数）')
    parser.add_argument('--resume-from', dest='resume_from', default='',
                        help='从指定步骤起重跑（只跑该步及其后步骤，已成功的上游跳过；'
                             '键见 dry-run 清单；默认关闭=全量）')
    parser.add_argument('--tdx-landing-max-wait', type=int,
                        default=TDX_LANDING_MAX_WAIT_SECONDS,
                        help='通达信落地守卫最长等待秒数（默认 2400=40 分钟，超时 build 判失败）')
    parser.add_argument('--skip-dividend-refresh', action='store_true',
                        help='跳过分红日频增量（基金年度批量 + 个股近两报告期）')
    parser.add_argument('--skip-dividend-monthly', action='store_true',
                        help='跳过月度分红全量（季度/半年度除权除息 + 月度分红 + 因子重建）')
    parser.add_argument('--dividend-monthly-days', type=int,
                        default=DEFAULT_DIVIDEND_MONTHLY_DAYS,
                        help='月度分红全量距上次完成超过该天数才跑（默认 28；0=强制跑）')
    parser.add_argument('--dividend-bootstrap-days', type=int, default=30,
                        help='分红增量首次运行或断档时的回溯天数（默认 30，仅作窗口兜底）')
    parser.add_argument('--skip-sw-index', action='store_true',
                        help='跳过申万行业指数增量（801xxx 段，只追加不追 T 日）')
    parser.add_argument('--skip-valuation', action='store_true',
                        help='跳过全市场日频估值增量（collect_financials.py --only valuation）')
    parser.add_argument('--skip-index-valuation', action='store_true',
                        help='跳过指数月末估值增量（tools/collect_index_valuation.py --apply）')
    parser.add_argument('--skip-factor-panel', action='store_true',
                        help='跳过因子面板增量（tools/factor_panel.py --mode incremental）')
    parser.add_argument('--skip-b-topn-picks', action='store_true',
                        help='跳过 B 股东盈余比候选名单（仅月末调仓日产出，只写 reports/）')
    parser.add_argument('--skip-basic-refresh', action='store_true',
                        help='跳过 fund_basic / index_basic 名录每日检查')
    parser.add_argument('--basic-refresh-days', type=int, default=DEFAULT_BASIC_REFRESH_DAYS,
                        help='名录距上次检查超过该自然日数才检查（默认 1，即每天检查）')
    parser.add_argument('--skip-pool-refresh', action='store_true',
                        help='跳过多资产 ETF 候选池周更')
    parser.add_argument('--pool-refresh-days', type=int, default=DEFAULT_POOL_REFRESH_DAYS,
                        help='候选池距上次重建超过该天数才重建（默认 7）')
    parser.add_argument('--manifest-full-hash', action='store_true',
                        help='manifest 步强制全量重算 sha256/行数，忽略 (path,size,mtime) 缓存')
    parser.add_argument('--fill-workers', dest='fill_workers', type=int, default=None,
                        help='行情采集并发线程数（缺省读 QUANT_DAILY_FILL_WORKERS，'
                             '默认 4；1=串行。全局限速间隔不变）')
    parser.add_argument('--detach', action='store_true',
                        help='脱离父终端拉起本轮日更后立即返回（Windows 经中继两跳，'
                             '父终端退出/被硬杀不影响子进程；输出仍追加到 logs/ 控制台日志）')
    parser.add_argument('--force-takeover', action='store_true',
                        help='持锁进程仍存活时也强制归档其入口锁并接管（仅在确认对方已卡死时使用；'
                             '写 lock_force_takeover 事件，含原持有者 pid 与原因）')
    args = parser.parse_args(raw)
    if args.full:
        args.full_derived = True

    if args.detach:
        child_args = [item for item in raw if item != '--detach']
        log_path = _console_log_path()
        pid = _spawn_detached([sys.executable, str(_SELF), *child_args], log_path)
        if not pid:
            _log_event({'event': 'detach_failed', 'pid': 0, 'reason': 'no_pid',
                        'log': str(log_path),
                        'ts': datetime.now().isoformat(timespec='seconds')})
            sys.stderr.write(f'[daily] 脱离启动失败：中继未回报 pid，详见 {log_path}\n')
            return 3
        reason = _verify_detach(pid)
        if reason:
            _log_event({'event': 'detach_failed', 'pid': pid, 'reason': reason,
                        'log': str(log_path),
                        'ts': datetime.now().isoformat(timespec='seconds')})
            sys.stderr.write(f'[daily] 脱离启动失败（pid {pid}）：{reason}；'
                             f'详见 {log_path}\n')
            return 3
        print(f'[daily] 已脱离终端拉起（pid {pid}），stdout/stderr 追加到 {log_path}')
        return 0

    if not os.environ.get(DETACH_ENV):
        _install_console_tee()
    logger.remove()
    logger.add(sys.stderr, level='DEBUG' if args.verbose else 'WARNING')

    only = tuple(item.strip() for item in args.only.split(',') if item.strip())
    valid = {spec[0] for spec in STEP_PLAN}
    unknown = [item for item in only if item not in valid]
    if unknown:
        print(f'[daily] 未知步骤键：{",".join(unknown)}；可用键：{",".join(sorted(valid))}')
        return 2
    resume_from = str(getattr(args, 'resume_from', '') or '').strip()
    if resume_from and resume_from not in valid:
        print(f'[daily] --resume-from 未知步骤键：{resume_from}；'
              f'可用键：{",".join(sorted(valid))}')
        return 2

    args.apply = bool(args.apply and not args.dry_run)
    if not args.apply:
        # dry-run：只盘点，不联网、不落盘（含 _staging）、不取锁
        plan = _build_plan(args)
        logger.info('[daily] 覆盖 {} 个标的，目标交易日 {}，待补 {} 个（长期停更跳过 {} 个），'
                    '输入集合哈希 {}', len(plan.coverage), plan.latest, len(plan.gaps),
                    len(plan.skipped), plan.inputs['input_hash'])
        _print_dry_plan(plan, args)
        if only:
            print(f'  本次只执行：{",".join(only)}（其余步骤不纳入）')
        if resume_from:
            resume_keys = set(_resume_step_keys(resume_from, only))
            skipped_keys = [spec[0] for spec in STEP_PLAN
                            if spec[0] not in resume_keys]
            print(f'  断点续跑：从 {resume_from} 起，跳过前序 {len(skipped_keys)} 步'
                  f'（{",".join(skipped_keys)}）')
        if _tdx_preflight_enabled(args, only):
            if resume_from:
                planned_keys = _resume_step_keys(resume_from, only)
            else:
                planned_keys = tuple(spec[0] for spec in STEP_PLAN
                                     if not only or spec[0] in only)
            kinds = _preflight_kinds(planned_keys)
            if kinds:
                ready, note, ends = _tdx_preflight(plan, kinds)
                detail = ' / '.join(
                    f'{TDX_KIND_LABELS.get(kind, kind)} {ends[kind] or "缺失"}'
                    for kind in kinds)
                print(f'  通达信就绪预检：{"就绪" if ready else "未就绪"}'
                      f'（目标 {plan.latest}；{detail}）' + (f'；{note}' if note else ''))
        return 0

    from src.data.dataset_contracts import (  # noqa: PLC0415
        RUN_TOKEN_ENV,
        RUN_TOKEN_FILE_ENV,
        build_run_token,
    )

    step_keys = [spec[0] for spec in STEP_PLAN if not only or spec[0] in only]
    token = build_run_token(steps=step_keys)
    lock = _acquire_lock(token, target=_target_hint(args),
                         force_takeover=bool(getattr(args, 'force_takeover', False)))
    os.environ[RUN_TOKEN_ENV] = json.dumps(token, ensure_ascii=False)
    os.environ[RUN_TOKEN_FILE_ENV] = str(lock)
    try:
        plan = _build_plan(args)
        logger.info('[daily] 覆盖 {} 个标的，目标交易日 {}，待补 {} 个（长期停更跳过 {} 个），'
                    '输入集合哈希 {}，run_id {}', len(plan.coverage), plan.latest,
                    len(plan.gaps), len(plan.skipped), plan.inputs['input_hash'],
                    token['run_id'])
        return _run_apply(plan, args, only)
    finally:
        os.environ.pop(RUN_TOKEN_ENV, None)
        os.environ.pop(RUN_TOKEN_FILE_ENV, None)
        _release_lock(lock, token)


if __name__ == '__main__':
    raise SystemExit(main())
