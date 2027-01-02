"""日更入口薄壳（M13）：``main`` / ``_step_list`` / ``_run_apply`` 逐字搬迁。

搬进来的三个函数只保留调用序列事实：主文件定义或测试打桩目标（``du.<符号>``）
一律经 ``_main_module()`` 按调用时转发，其余符号从各自的单点定义模块直接 import
（不在子包复制第二份实现）。CLI 参数语义、``STEP_PLAN`` 顺序、``runners`` 键集合
与顺序、JSONL 事件字段一律与搬迁前逐字一致。
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Callable

from loguru import logger

from tools.daily.common import (  # noqa: F401 - 单点定义直接引用
    _tool,
)
from tools.daily.detach import (  # noqa: F401 - 单点定义直接引用
    _install_console_tee,
    _relay,
    _verify_detach,
)
from tools.daily.plan import (  # noqa: F401 - 单点定义直接引用
    _Plan,
    _resume_step_keys,
)
from tools.daily.report import (  # noqa: F401 - 单点定义直接引用
    _slowest_steps,
    _write_step_card,
    _write_step_history,
)
from tools.daily.steps_derived import (  # noqa: F401 - 单点定义直接引用
    _run_breadth,
    _run_index_valuation,
    _run_valuation,
    _step_b_topn_picks,
    _step_fundflow_valuation,
    _step_implied_suspension,
    _step_limit_daily,
    _step_pool,
    _step_st,
    _step_st_daily,
    _step_suspension,
    _step_universe_layers,
)
from tools.daily.steps_gates import (  # noqa: F401 - 单点定义直接引用
    DEFAULT_DIVIDEND_MONTHLY_DAYS,
    _run_dataset_admission,
    _run_extended_contracts,
    _run_freshness,
    _run_table_invariants,
    _step_calendar_coverage,
    _step_clean_set,
    _step_d7_history,
    _step_data_snapshot,
    _step_datamap,
    _step_dataset_health,
    _step_ledger_gate,
    _step_live_reconcile,
    _step_quality_gate,
    _step_todo_scan,
    _step_verdict_gate,
)
from tools.daily.steps_ops import (  # noqa: F401 - 单点定义直接引用
    DEFAULT_MAX_GAP_DAYS,
    _run_audit_gate,
    _run_version,
    _step_backup,
    _step_backup_consistency,
    _step_backup_gate_artifacts,
    _step_gate,
    _step_manifest,
    _step_mirror_sync,
    _step_token_flush,
    _step_ui_rank_snapshot,
)
from tools.daily.steps_periodic import (  # noqa: F401 - 单点定义直接引用
    _step_derived_builder,
    _step_periodic_probe,
    _step_weekly_run,
)
from tools.daily.steps_quotes import (  # noqa: F401 - 单点定义直接引用
    TDX_KIND_LABELS,
    TDX_LANDING_MAX_WAIT_SECONDS,
    _cn_bond_commands,
    _preflight_kinds,
    _run_target_holdings,
    _step_basic,
    _step_build,
    _step_code_table,
    _step_credit_probe,
    _step_dividend,
    _step_dividend_monthly,
    _step_etf_share,
    _step_events,
    _step_exchange_holiday_probe,
    _step_factor_cover,
    _step_factor_panel,
    _step_factors,
    _step_fill,
    _step_fund_quotes,
    _step_futures,
    _step_industry,
    _step_industry_pit,
    _step_macro,
    _step_margin,
    _step_market_probe,
    _step_sw_index,
    _tdx_download_enabled,
    _tdx_preflight_enabled,
)
from tools.daily.stepspec import (  # noqa: F401 - 单点定义直接引用
    PREFLIGHT_STALE_DOWNSTREAM_KEYS,
    STALE_DOWNSTREAM_KEYS,
    STEP_PLAN,
    STEP_SHARED_MANIFEST_LOCKS,
)


def _main_module() -> Any:
    """主文件模块（按调用时取）：跨段壳与打桩目标仍是它的单点定义。"""
    import tools.daily_update as main  # noqa: PLC0415 - 反向引用，避免循环导入

    return main


def _step_list(plan: _Plan, args: argparse.Namespace,
               state: dict[str, Any]) -> list[tuple[str, str, bool,
                                                    Callable[[], tuple[bool, str]]]]:
    """按 STEP_PLAN 组装可执行步骤（顺序与 dry-run 展示一致）。"""
    m = _main_module()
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
            [[sys.executable, str(Path(__file__).resolve().parents[2] / 'tools'
                               / 'build_new_share.py'), '--apply', '--refresh']]),
        'exclusions_weekly': lambda: _step_weekly_run(
            plan, 'exclusions_weekly', '可交易剔除清单（周更）',
            [[sys.executable, str(Path(__file__).resolve().parents[2] / 'tools'
                               / 'build_universe_exclusions.py'),
              '--as-of', plan.latest.isoformat(), '--skip-mysql']]),
        'fund_corporate_actions_monthly': lambda: m._step_periodic_run(
            plan, 'fund_corporate_actions_monthly', '场内基金除权事件（月更）',
            [[sys.executable, str(Path(__file__).resolve().parents[2] / 'tools'
                               / 'build_fund_corporate_actions.py'), '--no-write'],
             [sys.executable, str(Path(__file__).resolve().parents[2] / 'tools'
                               / 'build_fund_corporate_actions.py'), '--promote']],
            'monthly'),
        'etf_fee_monthly': lambda: m._step_periodic_run(
            plan, 'etf_fee_monthly', 'ETF 费率（月更）',
            [[sys.executable, str(Path(__file__).resolve().parents[2] / 'tools'
                               / 'fetch_etf_fee.py'), '--stage', 'apply']],
            'monthly', timeout=3 * 3600),
        'stock_shares_weekly': lambda: m._step_stock_shares_weekly(plan),
        'industry_pit_monthly': lambda: _step_industry_pit(plan, args),
        'index_weight_monthly': lambda: m._step_periodic_run(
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
        'calendar_monthly': lambda: m._step_periodic_run(
            plan, 'calendar_monthly', '官方未来交易日历（月更）',
            [[sys.executable, _tool('build_trading_calendar.py'), '--apply']],
            'monthly', timeout=1800),
        'st_raw_weekly': lambda: m._step_periodic_run(
            plan, 'st_raw_weekly', 'ST 更名原始表（周更）',
            [[sys.executable, _tool('sync_st_name_history.py'), sub]
             for sub in ('sync-em', 'sync-candidates', 'apply', 'verify')],
            'weekly', timeout=5400),
        'credit_curve_weekly': lambda: _step_credit_probe(plan),
        'session_ledger_monthly': lambda: m._step_periodic_run(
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
             m._with_shared_manifest_locks(runners[key], plan.root,
                                         STEP_SHARED_MANIFEST_LOCKS[key])
             if key in STEP_SHARED_MANIFEST_LOCKS else runners[key])
            for key, name, critical in STEP_PLAN]

def _run_apply(plan: _Plan, args: argparse.Namespace,
               only: tuple[str, ...] = ()) -> int:
    m = _main_module()
    resume_from = str(getattr(args, 'resume_from', '') or '').strip()
    degraded: str | None = None
    if _tdx_download_enabled(args, only) and (
            not resume_from or {'build', 'fund_quote'} & set(
                _resume_step_keys(resume_from, only))):
        ok, detail = m._run_tdx_download(plan, args)
        if not ok:
            # 重试后仍失败：不整条退出。留告警记录，进入降级模式继续后续步骤；
            # build 由既有「通达信未落地」守卫判失败且不写数据，基金行情刷新在
            # _step_fund_quotes 里直接跳过，其它步骤按各自判据执行。
            degraded = detail
            args.tdx_degraded = True
            m._log_event({'event': 'tdx_download_degraded', 'pid': os.getpid(),
                        'reason': detail,
                        'action': 'continue_without_fresh_tdx',
                        'ts': datetime.now().isoformat(timespec='seconds')})
            print(f'[daily][WARNING] 盘后日线下载/校验失败（已重试）：{detail}')
            print('[daily][WARNING] 降级执行：跳过通达信依赖的写盘步骤，其余步骤继续；'
                  '本次退出码按失败处理')
        else:
            logger.info('[daily] 第 0 步 {}', detail)
    batch = args.batch or f'daily_{plan.latest.strftime("%Y%m%d")}'
    batch_dir = m._unique_batch_dir(batch)
    m._write_staging(batch_dir, plan.gaps, plan.inputs)

    state: dict[str, Any] = {'batch_dir': batch_dir}
    if degraded:
        state['degraded'] = {'step': 'tdx_download', 'reason': degraded}
    if resume_from:
        resume_keys = set(_resume_step_keys(resume_from, only))
        steps = [item for item in m._step_list(plan, args, state)
                 if item[0] in resume_keys]
    else:
        steps = [item for item in m._step_list(plan, args, state)
                 if not only or item[0] in only]
    skipped: dict[str, str] = {}
    stale_keys: frozenset[str] | None = None
    # 供 fill 步判定「跳过 TDX 已覆盖标的」的绑定条件：本轮计划步骤 + 预检结果。
    args.planned_steps = tuple(item[0] for item in steps)
    args.tdx_preflight_ready = None
    if not degraded and _tdx_preflight_enabled(args, only):
        kinds = _preflight_kinds(item[0] for item in steps)
        if kinds:
            ready, note, ends = m._tdx_preflight(plan, kinds)
            args.tdx_preflight_ready = ready
            m._log_event({'event': 'tdx_preflight', 'pid': os.getpid(), 'ready': ready,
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
    m._log_event(run_start)
    started = time.perf_counter()
    jobs = max(1, int(getattr(args, 'jobs', 1) or 1))
    if skipped or stale_keys is not None:
        outcomes = m._run_steps(steps, state, skipped=skipped, stale_keys=stale_keys,
                              verbose=bool(getattr(args, 'verbose', False)),
                              root=getattr(plan, 'root', None), jobs=jobs)
    else:
        outcomes = m._run_steps(steps, state, verbose=bool(getattr(args, 'verbose', False)),
                              root=getattr(plan, 'root', None), jobs=jobs)
    seconds = time.perf_counter() - started

    report = state.get('report') or {}
    m._mark_applied(batch_dir, {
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
    code = m._print_run_summary(plan, outcomes, state, seconds, slowest=slowest)
    if degraded:
        code = 1
    done = {item.key for item in outcomes}
    not_run = [item[0] for item in m._step_list(plan, args, state)
               if item[0] not in done]
    _write_step_card(plan, outcomes, state, seconds, slowest, code, not_run,
                     verbose=bool(getattr(args, 'verbose', False)))
    history_path = _write_step_history(plan, outcomes, seconds, code)
    m._log_event({'event': 'run_end', 'exit': code, 'seconds': round(seconds, 2),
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

def main(argv: list[str] | None = None) -> int:
    m = _main_module()
    raw = list(sys.argv[1:] if argv is None else argv)
    if m.DETACH_RELAY_FLAG in raw:
        return _relay(raw)

    parser = argparse.ArgumentParser(description='日更/补数单入口（一条命令 + 一行状态）')
    parser.add_argument('--start', '--since', dest='start', type=m._parse_date, default=None,
                        help='起始日期（YYYY-MM-DD；--since 同义，作为采集/构建下界）')
    parser.add_argument('--end', '--until', dest='end', type=m._parse_date, default=None,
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
                        default=m.DERIVED_LOOKBACK_SESSIONS,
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
    parser.add_argument('--basic-refresh-days', type=int, default=m.DEFAULT_BASIC_REFRESH_DAYS,
                        help='名录距上次检查超过该自然日数才检查（默认 1，即每天检查）')
    parser.add_argument('--skip-pool-refresh', action='store_true',
                        help='跳过多资产 ETF 候选池周更')
    parser.add_argument('--pool-refresh-days', type=int, default=m.DEFAULT_POOL_REFRESH_DAYS,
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
        log_path = m._console_log_path()
        pid = m._spawn_detached([sys.executable, str(m._SELF), *child_args], log_path)
        if not pid:
            m._log_event({'event': 'detach_failed', 'pid': 0, 'reason': 'no_pid',
                        'log': str(log_path),
                        'ts': datetime.now().isoformat(timespec='seconds')})
            sys.stderr.write(f'[daily] 脱离启动失败：中继未回报 pid，详见 {log_path}\n')
            return 3
        reason = _verify_detach(pid)
        if reason:
            m._log_event({'event': 'detach_failed', 'pid': pid, 'reason': reason,
                        'log': str(log_path),
                        'ts': datetime.now().isoformat(timespec='seconds')})
            sys.stderr.write(f'[daily] 脱离启动失败（pid {pid}）：{reason}；'
                             f'详见 {log_path}\n')
            return 3
        print(f'[daily] 已脱离终端拉起（pid {pid}），stdout/stderr 追加到 {log_path}')
        return 0

    if not os.environ.get(m.DETACH_ENV):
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
        plan = m._build_plan(args)
        logger.info('[daily] 覆盖 {} 个标的，目标交易日 {}，待补 {} 个（长期停更跳过 {} 个），'
                    '输入集合哈希 {}', len(plan.coverage), plan.latest, len(plan.gaps),
                    len(plan.skipped), plan.inputs['input_hash'])
        m._print_dry_plan(plan, args)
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
                ready, note, ends = m._tdx_preflight(plan, kinds)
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
    lock = m._acquire_lock(token, target=m._target_hint(args),
                         force_takeover=bool(getattr(args, 'force_takeover', False)))
    os.environ[RUN_TOKEN_ENV] = json.dumps(token, ensure_ascii=False)
    os.environ[RUN_TOKEN_FILE_ENV] = str(lock)
    try:
        plan = m._build_plan(args)
        logger.info('[daily] 覆盖 {} 个标的，目标交易日 {}，待补 {} 个（长期停更跳过 {} 个），'
                    '输入集合哈希 {}，run_id {}', len(plan.coverage), plan.latest,
                    len(plan.gaps), len(plan.skipped), plan.inputs['input_hash'],
                    token['run_id'])
        return m._run_apply(plan, args, only)
    finally:
        os.environ.pop(RUN_TOKEN_ENV, None)
        os.environ.pop(RUN_TOKEN_FILE_ENV, None)
        m._release_lock(lock, token)
