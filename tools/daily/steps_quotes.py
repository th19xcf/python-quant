"""日更行情族步骤（M6 搬迁）。

M6 纯搬迁自 ``tools/daily_update.py``（2027-01-02）：行情族 64 个函数与
21 个常量逐字搬来（1444 行）——判据、阈值、文案、退出码与
子进程参数一字未改。``STEP_PLAN`` 顺序、``runners`` 派发表与 CLI 未动。

边界：判据仍在主文件单点定义、按名转发不复制第二份——
``ROOT`` / ``TAIL_GAP_REGISTRY_REL`` / ``MANIFEST_FACTS_CACHE`` 等路径与常量用
:class:`_PathRef` 延迟解析（取值时才向主文件要）；跨段函数与**测试打桩目标**
（``du._run_build`` / ``du._write_staging`` / ``du.TDX_DOWNLOAD_STATUS_DIR`` 等）
一律经 ``_main_module()`` 按调用时转发，保证 ``monkeypatch`` 替换后行为与搬迁前一致
（``dispatch-template.md`` §J4.2）。
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import time
from datetime import date, datetime
from datetime import time as dtime
from pathlib import Path
from typing import Any, Iterable, Sequence

import polars as pl

from src.data.atomic_write import write_text_atomic
from src.data.local_store.store import LocalFactorStore, verify_quote_factor_consistency
from src.utils.dates import as_date
from tools.daily.plan import _Plan
from tools.daily.runtime import SKIP_TAG, SOURCE_LAG_RETRY_HINT, WARNING_TAG
from tools.daily.steps_gates import _dividend_monthly_lag, _PathRef


def _main_module() -> Any:
    """主文件模块（按调用时取）：路径常量与跨段函数仍是它的单点定义。"""
    import tools.daily_update as main  # noqa: PLC0415 - 反向引用，避免循环导入

    return main


class _SymbolRef(_PathRef):
    """主文件符号的延迟引用：属性访问与调用都按调用时转发（``logger`` / 类 / 函数替身）。"""

    __slots__ = ()

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        return self._target()(*args, **kwargs)


#: 数据仓根（``tools/daily_update.ROOT`` 的延迟引用）。
ROOT = _PathRef("ROOT")
#: 尾缺口登记表相对路径（主文件单点定义，字符串常量按名转发）。
TAIL_GAP_REGISTRY_REL = _PathRef("TAIL_GAP_REGISTRY_REL")
ROOT = _PathRef("ROOT")
TDX_DOWNLOAD_STATUS_DIR = _PathRef("TDX_DOWNLOAD_STATUS_DIR")
#: 主文件 import 的 ``LocalQuoteStore``（亦是测试打桩目标），按调用时转发。
LocalQuoteStore = _SymbolRef("LocalQuoteStore")
#: 主文件 import 的 ``daily_fill_workers``（亦是测试打桩目标），按调用时转发。
daily_fill_workers = _SymbolRef("daily_fill_workers")
#: 主文件 import 的 ``logger``（亦是测试打桩目标），按调用时转发。
logger = _SymbolRef("logger")


def _age_days(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_age_days``（单点定义 / 打桩目标之一）。"""
    return _main_module()._age_days(*args, **kwargs)


def _basic_check_record(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_basic_check_record``（单点定义 / 打桩目标之一）。"""
    return _main_module()._basic_check_record(*args, **kwargs)


def _basic_due(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_basic_due``（单点定义 / 打桩目标之一）。"""
    return _main_module()._basic_due(*args, **kwargs)


def _check_fund_limit_universe(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_check_fund_limit_universe``（单点定义 / 打桩目标之一）。"""
    return _main_module()._check_fund_limit_universe(*args, **kwargs)


def _coverage(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_coverage``（单点定义 / 打桩目标之一）。"""
    return _main_module()._coverage(*args, **kwargs)


def _daily_index_end(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_daily_index_end``（单点定义 / 打桩目标之一）。"""
    return _main_module()._daily_index_end(*args, **kwargs)


def _dividend_monthly_states(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_dividend_monthly_states``（单点定义 / 打桩目标之一）。"""
    return _main_module()._dividend_monthly_states(*args, **kwargs)


def _in_formal_store(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_in_formal_store``（单点定义 / 打桩目标之一）。"""
    return _main_module()._in_formal_store(*args, **kwargs)


def _load_tail_gap_registry(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_load_tail_gap_registry``（单点定义 / 打桩目标之一）。"""
    return _main_module()._load_tail_gap_registry(*args, **kwargs)


def _log_event(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_log_event``（单点定义 / 打桩目标之一）。"""
    return _main_module()._log_event(*args, **kwargs)


def _manifest_facts_cache_path(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_manifest_facts_cache_path``（单点定义 / 打桩目标之一）。"""
    return _main_module()._manifest_facts_cache_path(*args, **kwargs)


def _period_gate(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_period_gate``（单点定义 / 打桩目标之一）。"""
    return _main_module()._period_gate(*args, **kwargs)


def _quote_sidecar_ledger_only(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_quote_sidecar_ledger_only``（单点定义 / 打桩目标之一）。"""
    return _main_module()._quote_sidecar_ledger_only(*args, **kwargs)


def _recent_completed_trade_day(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_recent_completed_trade_day``（单点定义 / 打桩目标之一）。"""
    return _main_module()._recent_completed_trade_day(*args, **kwargs)


def _register_periodic_outputs(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_register_periodic_outputs``（单点定义 / 打桩目标之一）。"""
    return _main_module()._register_periodic_outputs(*args, **kwargs)


def _run_build(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_run_build``（单点定义 / 打桩目标之一）。"""
    return _main_module()._run_build(*args, **kwargs)


def _run_fill(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_run_fill``（单点定义 / 打桩目标之一）。"""
    return _main_module()._run_fill(*args, **kwargs)


def _run_module(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_run_module``（单点定义 / 打桩目标之一）。"""
    return _main_module()._run_module(*args, **kwargs)


def _skip(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_skip``（单点定义 / 打桩目标之一）。"""
    return _main_module()._skip(*args, **kwargs)


def _tool(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_tool``（单点定义 / 打桩目标之一）。"""
    return _main_module()._tool(*args, **kwargs)


def _weekly_mark(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_weekly_mark``（单点定义 / 打桩目标之一）。"""
    return _main_module()._weekly_mark(*args, **kwargs)

#: 日线收盘判定口径（与 ``src.data.tencent.daily_fill`` 一致）：15:05 前当日 K
#: 线未完成，最近「已完成」交易日取前一交易日。
CLOSE_CUTOFF = dtime(15, 5)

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

#: 第 0 步子进程上限：工具自身等待 900s，留足启动/弹窗/转档余量。
TDX_EOD_TIMEOUT_SECONDS = 1800

#: 盘后下载失败后的重试策略：总尝试次数与两次之间的等待秒数。
TDX_DOWNLOAD_ATTEMPTS = 2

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

#: 名录周更会写的件（首件用于判断距上次刷新是否超过阈值）。
AUX_BASIC_OUTPUTS = {
    'fund': ('meta/fund_basic.parquet', 'meta/fund_basic.manifest.json'),
    'index': ('meta/index_basic.parquet', 'meta/index_basic.manifest.json'),
}

#: ETF 份额日更会写的件：正式表 + 数据集侧车。侧车由写入方按磁盘实测回填
#: （rows / bytes / sha256 / date_range），manifest 步按侧车逐件对账。
AUX_ETF_SHARE_OUTPUTS = (
    'meta/multi_asset/etf_share_daily.parquet',
    'meta/multi_asset/etf_share_daily.manifest.json',
)

#: 月度分红全量的到期天数与硬超时（2026-11-24）：基金逐只取证 1,696 只 × 3~5 秒，
#: 实测 89~91 分钟（11-20 / 11-23），原 1800s 超时每天必然截断。改为距上次完成
#: ≥ 该天数才跑，超时放宽到 3 小时；未完成的断点（state.json status≠done）不受到期限制，下轮续跑。
DIVIDEND_MONTHLY_TIMEOUT_S = 3 * 3600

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

def _to_date(value: Any) -> date | None:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return None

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

def _preflight_kinds(step_keys: Iterable[str]) -> tuple[str, ...]:
    """按本次要跑的步骤决定预检资产类别：``build`` 管股票/指数，``fund_quote`` 管基金。"""
    keys = set(step_keys)
    kinds: list[str] = []
    if 'build' in keys:
        kinds += ['stock', 'index']
    if 'fund_quote' in keys:
        kinds.append('fund')
    return tuple(kinds)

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

def _tdx_download_once(plan: _Plan, args: argparse.Namespace) -> tuple[bool, str]:
    """执行一次盘后日线下载；失败返回原因（不重试、不写数据）。

    M12 搬迁：``TDX_EOD_TOOL`` / ``TDX_EOD_TIMEOUT_SECONDS`` 等常量仍是主文件单点
    定义，按调用时向主文件取；本函数本身不是打桩目标（替身的目标是
    :func:`_run_tdx_download` 与 ``du._tdx_download_once``）。
    """
    main = _main_module()
    if not main.TDX_EOD_TOOL.is_file():
        return False, f'找不到通达信下载工具：{main.TDX_EOD_TOOL}'
    expect = plan.latest.strftime('%Y%m%d')
    cmd = [sys.executable, str(main.TDX_EOD_TOOL), '--expect-date', expect]
    config = getattr(plan, 'config', None)
    raw = str(getattr(getattr(config, 'data', None), 'tdx_data_path', '') or '').strip()
    if raw:
        cmd += ['--home', _tdx_install_root(raw)]
    started = time.perf_counter()
    try:
        proc = subprocess.run(cmd, cwd=str(ROOT), capture_output=True, text=True,
                              encoding='utf-8', errors='replace',
                              timeout=main.TDX_EOD_TIMEOUT_SECONDS)
    except subprocess.TimeoutExpired:
        return False, f'盘后日线下载超时（>{main.TDX_EOD_TIMEOUT_SECONDS}s）；不写任何数据'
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
    本函数自身不写任何行情数据。``_tdx_download_once`` 经主文件按名转发：测试用
    ``monkeypatch.setattr(du, '_tdx_download_once', ...)`` 打桩后仍生效。
    """
    main = _main_module()
    reasons: list[str] = []
    for attempt in range(1, main.TDX_DOWNLOAD_ATTEMPTS + 1):
        ok, detail = main._tdx_download_once(plan, args)
        if ok:
            return True, detail
        reasons.append(f'第 {attempt} 次：{detail}')
        if attempt < main.TDX_DOWNLOAD_ATTEMPTS:
            _log_event({'event': 'tdx_download_retry', 'pid': os.getpid(),
                        'attempt': attempt, 'reason': detail,
                        'ts': datetime.now().isoformat(timespec='seconds')})
            logger.warning('[daily] 盘后日线下载失败（第 {}/{} 次）：{}；{}s 后重试',
                           attempt, main.TDX_DOWNLOAD_ATTEMPTS, detail,
                           main.TDX_DOWNLOAD_RETRY_SLEEP_SECONDS)
            time.sleep(main.TDX_DOWNLOAD_RETRY_SLEEP_SECONDS)
    return False, '；'.join(reasons)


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

def _dividend_monthly_resume_dir() -> Path | None:
    """最近一个未完成（running/aborted/failed）的工作目录，用于断点续跑。"""
    for work, state in reversed(_dividend_monthly_states()):
        if state.get('status') == 'done':
            return None
        return work
    return None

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

#: 已销号条目保留条数（只用于追溯，不影响业务）。
TAIL_GAP_CLOSED_KEEP = 20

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
