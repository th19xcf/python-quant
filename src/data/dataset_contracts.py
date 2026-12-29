#!/usr/bin/env python3

r"""数据集契约注册表 + 受控写入入口（最小可用版）。

对应 D 系列口径不一致的前三类成因：

1. **写入入口分散**：统一走 :func:`write_dataset`，写前按契约校验 schema 与
   日期列，不匹配直接抛 :class:`ContractViolation`，不再静默写坏；
2. **manifest / freshness 靠人工**：写入成功后同一入口自动登记
   ``rows / sha256 / max_date / bytes`` 到 ``meta/registry/auto_register.json``，
   单文件表还会顺带补丁本目录 ``manifest.json`` 的对应条目；
3. **命名与语义脱节**：契约里显式绑定 ``key`` 与产物路径，命名规则见
   ``docs/数据命名规范_2026-11-22.md``。

设计约束（有意保持最小）：

- 不重算历史数据、不改研究口径，只做「写前闸门 + 写后登记」；
- 分片表（``quotes/**``，一标的一文件）不逐片登记进总账：5,800+ 条每次全量
  重写既慢又易冲突，分片真值统一由 ``meta/daily_index.parquet`` 承担，
  ledger 只记该数据集的最近一次写入；
- 契约是**唯一事实来源**，写入侧与体检脚本共用同一份定义（
  ``tools/dataset_health_check.py``）。

扩展位：新增数据集只需在 :data:`CONTRACTS` 追加一条 :class:`DatasetContract`，
无需改体检脚本。

数据集张数口径：数据集按本注册表 :data:`CONTRACTS` 计（当前 53 张）；
``code_suffix``（号段-后缀一致性）是体检中的只读检查项，不是数据集契约，不计入。
"""

from __future__ import annotations

import ast
import fnmatch
import json
import os
import sys
from dataclasses import dataclass, replace
from datetime import date, datetime
from pathlib import Path, PurePosixPath
from typing import Any, Iterable, Sequence

import polars as pl
from loguru import logger

from src.data.atomic_write import (
    interprocess_lock,
    write_parquet_atomic,
    write_text_atomic,
)
from src.data.local_store.paths import (
    default_store_root,
    quotes_glob,
    require_quote_count,
)
from src.data.quote_schema import QUOTE_COLUMNS, QUOTE_DTYPES
from src.utils.env_settings import (
    run_token_file_override,
    run_token_raw,
    standalone_allowed,
    standalone_reason,
)
from src.utils.hashing import sha256_file

#: 自动登记 ledger（相对列存根）。
LEDGER_REL_PATH = 'meta/registry/auto_register.json'

#: 调度令牌 / 独立写入（放行阀）约定。
RUN_TOKEN_ENV = 'QUANT_RUN_TOKEN'  # noqa: S105 - 环境变量名，不是凭据
RUN_TOKEN_FILE_ENV = 'QUANT_RUN_TOKEN_FILE'  # noqa: S105 - 环境变量名
STANDALONE_ENV = 'QUANT_ALLOW_STANDALONE'
STANDALONE_REASON_ENV = 'QUANT_STANDALONE_REASON'
PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_TOKEN_REL = '_locks/daily_update.lock'  # noqa: S105 - 锁文件相对路径
STANDALONE_LEDGER_REL = 'meta/registry/standalone_writes.jsonl'

#: 步骤 → 该步允许写入的数据集键（步骤键与 tools/daily_update.py 的 STEP_PLAN 一致）。
#: 未登记的步骤不限制数据集，但体检会点名（见 :func:`unregistered_writers`）。
STEP_DATASETS: dict[str, tuple[str, ...]] = {
    # 三表日更同一脚本，按 --dataset 逐表写入；run token 白名单必须含全部三键。
    'fundflow_valuation': ('index_valuation_daily', 'stock_moneyflow_daily',
                           'northbound_daily'),
    # 码表步：build_name_history 走 write_dataset('name_history')；stock_basic 当前
    # 仍是裸写，但一并声明，避免后续改受控写入时再次触发越界。
    'code_table': ('name_history', 'stock_basic'),
    # 名录步经 src.main 合并式导出 fund_basic / index_basic（后者尚无契约键）。
    'basic': ('fund_basic',),
    'futures': ('futures_continuous', 'futures_contracts', 'futures_roll_events'),
    # 逐日面板写 st_daily_YYYYMM 分片；证据表写 st_daily_intervals。
    'st_daily': ('st_daily', 'st_daily_intervals'),
    # 逐日重建同时写分片 limit_daily 与逐日对拍 limit_reconcile_daily（同一脚本两处
    # write_dataset），两者都必须声明，否则对拍表会被判越界写入。
    'limit_daily': ('limit_daily', 'limit_reconcile_daily'),
    # 公告事件库：正式表 + 覆盖声明；分片写 research/events（不在列存根下，不走令牌）
    'events': ('events',),
    'st': ('st_intervals', 'st_coverage', 'st_supplement_intervals',
           'st_supplement_coverage'),
    'valuation': ('valuation_daily',),
    'dividend': ('stock_dividend', 'fund_dividend'),
    'dividend_monthly': ('stock_dividend', 'fund_dividend'),
    'margin': ('margin_detail',),
    'macro': ('macro_market_margin',),
    'breadth_ma': ('breadth_ma_daily',),
    'state_vector': ('state_vector_daily',),
    'pool': ('etf_pool',),
    # ETF 份额日更：refresh_etf_share_daily.py 走 write_dataset('etf_share_daily')。
    'etf_share': ('etf_share_daily',),
    # 2026-11-29 新接线的周/月频步骤：注册进白名单，否则 run token 缺项会判越界写入。
    'index_valuation': ('index_valuation',),
    # 重扫同时产出停牌推断表与停牌日表（build_implied_suspension.py 两处 write_dataset）。
    'implied_suspension': ('implied_suspension', 'suspension_daily'),
    'new_share_weekly': ('new_share',),
    'fund_corporate_actions_monthly': ('fund_corporate_actions',),
    'etf_fee_monthly': ('etf_fee',),
    # 月频重建工具走 write_dataset：未登记会导致 run token 缺项判「越界写入」
    # （2026-12-01/12-02 实测 index_weight_monthly / trading_calendar / session_ledger 三次）。
    'index_weight_monthly': ('index_weight_monthly',),
    'calendar_monthly': ('trading_calendar',),
    'session_ledger_monthly': ('session_ledger',),
    # fetch 只写 staging，build 落两张正式表，同一步骤内共用令牌。
    'cn_bond_weekly': ('cn_bond_index', 'cn_treasury_yield_curve'),
    'treasury_10y_weekly': ('cn_treasury_yield_10y',),
    # 信用债曲线周更：build_credit_yield_curve.py 走 write_dataset 落正式表；未登记时
    # 全量日更的 run token 不含该表，scope 非空即判「越界写入」，周更永远无法落盘。
    'credit_curve_weekly': ('cn_credit_yield_curve',),
}

#: 步骤 → 该步实际调用的 tools 脚本（体检据此判断「写数据但未登记」）。
STEP_SCRIPTS: dict[str, tuple[str, ...]] = {
    'fundflow_valuation': ('refresh_fundflow_valuation_daily.py',),
    'code_table': ('build_names_json.py', 'build_name_history.py', 'build_stock_basic.py'),
    'futures': ('fetch_futures_daily.py', 'build_futures_continuous.py'),
    'dividend_monthly': ('refresh_dividend_monthly.py',),
    'dividend': ('refresh_dividend_daily.py',),
    'events': ('update_events.py',),
    'sw_index': ('build_sw_industry_index.py',),
    'valuation': ('collect_financials.py',),
    'margin': ('fetch_margin_detail.py',),
    'index_valuation': ('collect_index_valuation.py',),
    'factor_panel': ('factor_panel.py',),
    'b_topn_picks': ('b_topn_picks.py',),
    'st_daily': ('build_st_daily.py',),
    'limit_daily': ('build_limit_board.py',),
    'pool': ('build_multi_asset_etf_pool.py',),
    'etf_share': ('refresh_etf_share_daily.py',),
    'backup': ('backup_critical_assets.py',),
    'gate': ('daily_data_gate.py',),
    'breadth_ma': ('build_breadth_ma.py',),
    'state_vector': ('build_state_vector.py',),
    'macro': ('margin_daily.py',),
    # 只读历史一致性判据（D7）：不写数据集，登记脚本便于「写数据未登记」体检对账。
    'd7_history': ('d7_history_check.py',),
}

#: 判断 tools 脚本是否写数据的文本标记（只认 parquet 数据集落盘；报告/文本类不算）。
WRITE_MARKERS = ('write_dataset(', 'write_parquet_atomic(')

#: 已登记但不在 STEP_PLAN 日更链路上的写数据脚本。
#: step：归属步骤（无则 None）；depends：前置数据；idem：幂等键；trigger：触发方式。
WRITER_REGISTRY: dict[str, dict[str, Any]] = {
    'backfill_delisted_quotes.py': {'step': 'fill', 'depends': 'fill', 'idem': '市场末根之后按 (ts_code, date) 补齐退市尾部', 'trigger': '按需'},
    'backfill_delisted_shards.py': {'step': None, 'depends': 'build', 'idem': '按 (ts_code, date) 走 write_dataset 补退市尾部，已存在行跳过（逐分片重入）', 'trigger': '按需'},
    'backfill_events.py': {'step': None, 'depends': 'update_events', 'idem': '按 (ts_code, event_date) 追加入库', 'trigger': '按需'},
    'backfill_share_div.py': {'step': None, 'depends': 'collect_stock_dividend', 'idem': '按 (ts_code, 除权日) 回填补列', 'trigger': '按需'},
    'build_breadth_ma.py': {'step': 'breadth_ma', 'depends': 'build', 'idem': '按交易日重写 breadth_ma_daily，断点分块续算', 'trigger': '日更'},
    'build_etf_equity_pool.py': {'step': 'pool', 'depends': 'pool', 'idem': '整表覆盖 meta/pools/etf_equity_pool.csv', 'trigger': '按需'},
    'build_cn_bond_tables.py': {'step': None, 'depends': 'macro', 'idem': '整表覆盖 cn_bond_index / cn_treasury_yield_curve', 'trigger': '按需'},
    'build_credit_yield_curve.py': {'step': None, 'depends': 'macro', 'idem': '整表覆盖信用收益率曲线', 'trigger': '按需'},
    'build_fund_corporate_actions.py': {'step': None, 'depends': 'factor', 'idem': '整表重建基金公司行为表', 'trigger': '按需'},
    'build_implied_suspension.py': {'step': 'implied_suspension', 'depends': 'build', 'idem': '整表重建停牌推断表', 'trigger': '日更'},
    'build_new_share.py': {'step': None, 'depends': 'basic', 'idem': '按 (ts_code, 发行日) upsert 新股发行价', 'trigger': '按需'},
    'build_no_dividend_ledger.py': {'step': None, 'depends': 'dividend', 'idem': '整表重建无分红判定清单', 'trigger': '按需'},
    'build_session_ledger.py': {'step': None, 'depends': 'build', 'idem': '整表重建交易日 session 台账', 'trigger': '按需'},
    'build_st_history_from_tushare.py': {'step': 'st', 'depends': 'st', 'idem': '按代码重建 ST 名称变更区间', 'trigger': '按需'},
    'build_state_vector.py': {'step': 'state_vector', 'depends': 'breadth_ma', 'idem': '按交易日重写 state_vector_daily，断点分块续算', 'trigger': '日更'},
    'build_trading_calendar.py': {'step': None, 'depends': 'build', 'idem': '整表重建官方未来交易日历', 'trigger': '按需'},
    'build_universe_layers.py': {'step': 'universe_layers', 'depends': 'build', 'idem': '按交易日重写 L0-L5 分层矩阵', 'trigger': '周更（每周首个交易日）'},
    'collect_stock_dividend.py': {'step': 'dividend', 'depends': 'dividend', 'idem': '按 (ts_code, 除权日) upsert 分红事件', 'trigger': '按需'},
    'derive_free_float_fill.py': {'step': None, 'depends': 'basic', 'idem': '整列重写自由流通派生列', 'trigger': '按需'},
    'derive_total_dividend.py': {'step': None, 'depends': 'dividend', 'idem': '整列重写分红派现总额派生列', 'trigger': '按需'},
    'fetch_etf_fee.py': {'step': None, 'depends': 'pool', 'idem': '整表覆盖 ETF 费率分段', 'trigger': '按需'},
    'refresh_etf_share_daily.py': {'step': 'etf_share', 'depends': 'pool', 'idem': '按 (ts_code, trade_date) 只追加本地末日之后的新交易日，既有行不覆盖', 'trigger': '日更（--allow-remote）'},
    'fetch_margin_detail.py': {'step': 'margin', 'depends': 'build', 'idem': '按 (ts_code, date) upsert margin_detail', 'trigger': '日更（--allow-remote）'},
    'fill_free_float_shares.py': {'step': None, 'depends': 'basic', 'idem': '按 ts_code 覆盖自由流通股本', 'trigger': '按需'},
    'fill_internal_gaps.py': {'step': 'fill', 'depends': 'fill', 'idem': '按本地为空的交易日补 TDX 历史缺口', 'trigger': '按需'},
    'fund_split_repair.py': {'step': None, 'depends': 'factor', 'idem': '按 (ts_code, 折算日) 重算基金因子', 'trigger': '按需'},
    'margin_daily.py': {'step': 'macro', 'depends': 'build', 'idem': '仅补源端缺失日并按 (date, market) 追加，既有行断言不变', 'trigger': '日更（--allow-remote）'},
    'mark_fund_tradability.py': {'step': None, 'depends': 'basic', 'idem': '整列重写基金可交易标记', 'trigger': '按需'},
    'repair_quote_anomalies.py': {'step': 'build', 'depends': 'build', 'idem': '按契约唯一正确值就地修复（默认 dry-run）', 'trigger': '按需'},
    'reconcile_p2_metadata.py': {'step': None, 'depends': None, 'idem': '按代码对齐 fund_meta 元数据（JSON 覆盖）', 'trigger': '按需'},
    'treasury_yield.py': {'step': None, 'depends': 'macro', 'idem': '按交易日重写 10Y 国债收益率', 'trigger': '按需'},
    'update_events.py': {'step': 'events', 'depends': None, 'idem': '按自然日抓取追加入库', 'trigger': '日更（--allow-remote）'},
}

#: 一次性迁移/历史回补脚本：已归档到 tools/_oneshot/，保留可执行，不再纳入日常运行。
ARCHIVED_WRITERS: dict[str, str] = {
    'backfill_financials_history_sina.py': '2010 年前财务报表历史一次性补全',
    'backfill_fund_dividend.py': 'DG-35 基金分红逐只取证一次改完',
    'backfill_reference_history.py': 'P1 参考数据历史补采（可续跑）',
    'backfill_stock_dividend.py': 'DG-35 个股分红逐只取证一次改完',
    'fix_name_history_end_dates.py': 'name_history 缺收尾段一次性修补',
    'infer_post_g_segments.py': 'G 股改残留名称段一次性推断',
    'migrate_snapshot_history.py': 'G-098 快照序列合并迁移',
    'st_gapfill.py': '2026-11-21 ST 区间表缺口一次性补齐',
}


def build_run_token(*, steps: Iterable[str], run_id: str | None = None,
                    pid: int | None = None) -> dict[str, Any]:
    """调度器启动时生成一次 run 令牌（写锁文件 + 注入子进程环境变量）。"""
    scope = sorted({key for step in steps for key in STEP_DATASETS.get(step, ())})
    return {
        'run_id': run_id or f'{datetime.now():%Y%m%d%H%M%S}-{os.getpid()}',
        'pid': int(pid or os.getpid()),
        'started_at': datetime.now().isoformat(timespec='seconds'),
        'steps': list(steps),
        'datasets': scope,
    }


def _pid_alive(pid: int) -> bool:
    """进程存活判定（不发信号，避免误杀）。"""
    if pid <= 0:
        return False
    if os.name == 'nt':
        try:
            import ctypes  # noqa: PLC0415 - 仅 Windows

            handle = ctypes.windll.kernel32.OpenProcess(0x00100000, False, pid)
        except Exception:  # noqa: BLE001 - 判定失败按存活处理，宁可拒绝也不放行
            return True
        if not handle:
            return False
        ctypes.windll.kernel32.CloseHandle(handle)
        return True
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    return True


def _standalone_request(argv: Sequence[str] | None = None) -> tuple[bool, str]:
    """显式独立写入放行：``--allow-standalone`` 或环境变量，理由取同批参数。"""
    args = list(sys.argv[1:] if argv is None else argv)
    enabled = '--allow-standalone' in args or standalone_allowed()
    if not enabled:
        return False, ''
    reason = standalone_reason()
    for index, item in enumerate(args):
        if item.startswith('--standalone-reason='):
            reason = item.split('=', 1)[1]
        elif item == '--standalone-reason' and index + 1 < len(args):
            reason = args[index + 1]
    return True, reason or '未填写理由'


def _append_standalone_ledger(base: Path, record: dict[str, Any]) -> None:
    path = base / STANDALONE_LEDGER_REL
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open('a', encoding='utf-8') as handle:
            handle.write(json.dumps(record, ensure_ascii=False) + '\n')
    except OSError as exc:
        logger.warning(f'[contracts] 独立写 ledger 记录失败：{exc}')


def check_write_context(dataset: str, base: Path | str | None = None) -> dict[str, Any]:
    """写入层闸门：只放行携带有效调度令牌的进程；独立写入须显式放行并留痕。"""
    raw = run_token_raw()
    if raw:
        try:
            token = json.loads(raw)
        except ValueError as exc:
            raise ContractViolation(f'写入被拒：调度令牌不可解析（{exc}）') from exc
        token_path = Path(run_token_file_override()
                          or PROJECT_ROOT / DEFAULT_TOKEN_REL)
        disk = _read_json(token_path)
        if not disk or disk.get('run_id') != token.get('run_id'):
            raise ContractViolation(
                f'写入被拒：令牌 {token.get("run_id")} 与调度锁文件 {token_path} 不一致或已过期')
        run_pid = int(disk.get('pid') or 0)
        if run_pid != os.getpid() and not _pid_alive(run_pid):
            raise ContractViolation(f'写入被拒：调度进程 pid {run_pid} 已退出，令牌失效')
        scope = [str(item) for item in (token.get('datasets') or disk.get('datasets') or [])]
        steps = [str(item) for item in (token.get('steps') or disk.get('steps') or [])]
        if scope and not any(fnmatch.fnmatch(dataset, pattern) for pattern in scope):
            raise ContractViolation(
                f'越界写入：步骤 {steps} 试图写入 {dataset}，但本次 run 声明数据集 '
                f'{scope} 不含它；请把 {dataset} 补进 STEP_DATASETS 对应步骤')
        return {'mode': 'scheduled', 'run_id': token.get('run_id'),
                'run_pid': run_pid, 'steps': list(token.get('steps') or [])}
    allowed, reason = _standalone_request()
    if allowed:
        target = Path(base) if base is not None else Path(default_store_root())
        record = {'mode': 'standalone', 'dataset': dataset, 'pid': os.getpid(),
                  'reason': reason, 'argv': list(sys.argv),
                  'ts': datetime.now().isoformat(timespec='seconds')}
        _append_standalone_ledger(target, record)
        return {'mode': 'standalone', 'run_id': None, 'standalone_reason': reason}
    raise ContractViolation(
        f'写入被拒：{dataset} 未携带调度令牌。请经 tools/daily_update.py 执行，'
        '或显式加 --allow-standalone --standalone-reason <理由> 放行（会记入 ledger）')


#: tools/ 下的只读工具/库：源码里出现写函数名但不落盘数据（AST 分析、报表渲染等）。
READ_ONLY_TOOLS: dict[str, str] = {
    'lineage_writers.py': 'AST 血缘分析库：写函数名只出现在常量与判定表，自身不落盘',
}


def unregistered_writers() -> list[str]:
    """tools/ 下写数据但未登记进步骤清单的脚本（体检异常项）。"""
    registered = {name for names in STEP_SCRIPTS.values() for name in names}
    registered |= set(WRITER_REGISTRY)
    registered |= set(READ_ONLY_TOOLS)
    registered |= {'daily_update.py', 'dataset_health_check.py'}
    found: list[str] = []
    for path in sorted((PROJECT_ROOT / 'tools').glob('*.py')):
        if path.name in registered or path.name.startswith('_'):
            continue
        try:
            text = path.read_text(encoding='utf-8')
        except OSError:
            continue
        writes = any(marker in text for marker in WRITE_MARKERS)
        # LocalQuoteStore 多数场景是只读消费，仅当同时出现写入方法才算写数据。
        if not writes and 'LocalQuoteStore(' in text:
            writes = any(call in text for call in
                         ('write_quotes(', '.write_shard(', 'store.flush(', 'write_many('))
        if writes:
            found.append(path.name)
    return found


def _write_dataset_literals(path: Path) -> set[str]:
    """AST 提取源码里 ``write_dataset('key', ...)`` 的字面量数据集键。"""
    try:
        tree = ast.parse(path.read_text(encoding='utf-8'))
    except (OSError, SyntaxError):
        return set()
    keys: set[str] = set()
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call) or not node.args:
            continue
        func = node.func
        name = getattr(func, 'id', None) or getattr(func, 'attr', None)
        first = node.args[0]
        if name == 'write_dataset' and isinstance(first, ast.Constant) \
                and isinstance(first.value, str):
            keys.add(first.value)
    return keys


def _src_imports(path: Path) -> list[str]:
    """源码里 ``from src.x import y`` / ``import src.x`` 的模块名。"""
    try:
        tree = ast.parse(path.read_text(encoding='utf-8'))
    except (OSError, SyntaxError):
        return []
    modules: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module \
                and node.module.startswith('src.'):
            modules.append(node.module)
        elif isinstance(node, ast.Import):
            modules.extend(alias.name for alias in node.names
                           if alias.name.startswith('src.'))
    return modules


def _module_write_literals(path: Path, seen: set[Path], depth: int = 0) -> set[str]:
    """递归收集一个 .py 及其 src 依赖里的字面量写数据集键（防环，限深 4 层）。"""
    if path in seen or depth > 4:
        return set()
    seen.add(path)
    keys = _write_dataset_literals(path)
    for module in _src_imports(path):
        target = PROJECT_ROOT / (module.replace('.', '/') + '.py')
        if target.is_file():
            keys |= _module_write_literals(target, seen, depth + 1)
    return keys


def step_declaration_gaps() -> list[str]:
    """步骤声明数据集与脚本字面量写入的差集（提前发现「越界写入」）。

    只比对已在 :data:`STEP_DATASETS` 登记的步骤：这些步骤的 run token 白名单来自
    声明，脚本里写了未声明的键会在运行时被 :func:`check_write_context` 拒绝。静态
    扫描工具脚本及其 ``src.*`` 依赖即可把这类漏登记在跑失败前查出来。
    """
    gaps: list[str] = []
    for step, scripts in STEP_SCRIPTS.items():
        declared = set(STEP_DATASETS.get(step, ()))
        if not declared:
            continue
        written: set[str] = set()
        seen: set[Path] = set()
        for script in scripts:
            path = PROJECT_ROOT / 'tools' / script
            if path.is_file():
                written |= _module_write_literals(path, seen)
        for key in sorted(written - declared):
            gaps.append(f'{step}: 写入未声明数据集 {key}')
    return gaps


#: 更新频率 → 允许的日历日滞后上限（``max_lag_days`` 分档取值）。
#: daily 沿用既有口径 5 天；weekly 10 天；monthly 35 天（覆盖月末发布 + 节假）；
#: quarterly 200 天（报告期数据，年报最晚次年 4 月底）。
LAG_TIERS: dict[str, int] = {
    'daily': 5,
    'weekly': 10,
    'monthly': 35,
    'quarterly': 200,
}

#: 月末快照的发布宽限（自然日）：源端月末当日可能尚未发布，过宽限仍未补齐
#: 才判「缺一个月末快照」。生成侧（daily_update）与体检侧共用同一口径。
MONTH_END_PUBLISH_GRACE_DAYS = 3

#: 有意不纳入契约/体检的目录（有 parquet 但非研究数据表）：路径 -> 理由
NON_CONTRACT_DIRS: dict[str, str] = {
    'meta/dividend_status': '无分红台账（tools/build_no_dividend_ledger.py 逐只取证产物，'
                            '供人工复核；无下游消费者、非研究数据表，不补契约与 manifest）',
}


class ContractViolation(ValueError):
    """写入或体检发现数据不符合契约。"""


@dataclass(frozen=True)
class DatasetContract:
    """一份数据集契约。"""

    key: str
    label: str
    #: 展示用分类（行情 / ST / 涨跌停 / 两融 / 估值 / 财务）
    category: str
    #: 相对列存根的 glob（分片表用通配，单文件表用精确路径）
    pattern: str
    #: 权威日期列名（体检与新鲜度都用它，不再在各处硬编码 date/trade_date）
    date_column: str
    #: 必需列；``strict=True`` 时即完整列序
    columns: tuple[str, ...]
    #: 列名 -> polars dtype 字符串（只校验声明了的列）
    dtypes: dict[str, str]
    #: ``shard``（一标的一文件）/ ``monthly``（按月分区）/ ``single``（单文件）
    partition: str
    #: 必须非空的列（空值率门禁，>0 即异常）
    non_nullable: tuple[str, ...]
    #: 允许的日历日滞后上限；按 :data:`LAG_TIERS` 分档取值
    #: （daily 5 / weekly 10 / monthly 35 / quarterly 200），None 表示不做新鲜度判定
    max_lag_days: int | None
    #: True 表示列集合/列序/dtype 全等（行情分片），False 表示只校验必需列
    strict: bool = False
    #: 目录级 manifest（相对根）；用于体检时对账「登记值 vs 磁盘实测」
    manifest: str | None = None
    #: manifest 内条目前缀（``files[].path`` 以它开头的条目计入本数据集）
    manifest_prefix: str | None = None
    #: 备注（写清口径，避免同名不同义）
    note: str = ''
    #: 允许的额外列（写入时显式放行）
    allow_extra_columns: bool = False
    #: 数据更新频率（daily / weekly / monthly / quarterly），决定 ``max_lag_days``
    #: 取哪一档：daily=5、weekly=10、monthly=35、quarterly=200；未知频率按 daily
    update_frequency: str = 'daily'
    #: 列 -> 单位（元/千元/万元/亿元/手/股/倍/%）；None 表示**未声明**，不得当作已声明
    units: dict[str, str] | None = None
    #: 列 -> 允许空值比例上限；None 表示未声明
    max_null_ratio: dict[str, float] | None = None
    #: 列 -> 年份分段空值上限（优先于 max_null_ratio）；None 表示未声明
    null_ratio_segments: dict[str, dict[str, float]] | None = None
    #: 无法从数据判定单位的列（unit=unknown），不得猜；需人工确认
    unit_unknown: tuple[str, ...] = ()
    #: 列 -> 分段语义注记（同一列跨披露断点含义/单位变化时使用）；None 表示未声明
    column_notes: dict[str, str] | None = None
    #: 未结束区间使用的哨兵值；None 表示未声明（NULL 不自动等同哨兵）
    open_ended_sentinel: str | None = None
    #: 是否可用作回测输入（PIT 语义）；None 表示未声明
    pit_usable: bool | None = None
    #: 新鲜度判定基准：``max_date``（默认，取日期列最大值）或
    #: ``manifest_generated_at``（取目录级 manifest 的生成时间）。后者用于只登记
    #: 例外、日期最大值不随普通交易日前进的表（如 session_ledger）。
    freshness_source: str = 'max_date'
    #: 新鲜度判定规则：``lag_days``（默认，按 ``max_date`` 距观察日的自然日差）
    #: 或 ``month_end``（按月生成，比较是否覆盖「应到月末」而非日历日差；
    #: 月末未到不报，缺一整月才报）。
    freshness_rule: str = 'lag_days'


#: 行情契约键 -> 行情 kind（只有这几张的 pattern 深度随布局开关变化）。
QUOTE_CONTRACT_KINDS: dict[str, str] = {
    f'quotes_{kind}': kind for kind in ('stock', 'index', 'fund', 'futures')}


def quote_contract_pattern(kind: str, root: Path | str | None = None) -> str:
    """行情分片的路径模式（相对列存根的 POSIX glob，深度随 ``root`` 的布局开关）。

    旧布局 ``quotes/<kind>/<market>/<ts_code>.parquet``（3 段），新布局
    ``quotes/<kind>/<market>/<ts_code>/<shard>.parquet``（4 段）。这里不写死深度：
    切换布局后写死 3 段的 glob 会静默返回空集，下游把「目录读不到」当成
    「今天没有数据」（见 ``src/data/local_store/paths.py`` 的 ``quotes_glob``）。
    ``root`` 缺省取默认列存根，仅用于组装展示值；读取侧总按传入的 ``root`` 重算。
    """
    base = Path(root) if root is not None else default_store_root()
    return Path(quotes_glob(base, kind)).relative_to(base).as_posix()


def _quote_contract(kind: str, label: str) -> DatasetContract:
    columns = QUOTE_COLUMNS[kind]
    date_column = 'trade_date' if kind == 'futures' else 'date'
    return DatasetContract(
        key=f'quotes_{kind}',
        label=label,
        category='行情',
        pattern=quote_contract_pattern(kind),
        date_column=date_column,
        columns=columns,
        dtypes=dict(QUOTE_DTYPES[kind]),
        partition='shard',
        non_nullable=(date_column, 'ts_code'),
        max_lag_days=5,
        strict=True,
        manifest='quotes/manifest.json',
        note='一标的一文件；列集合/列序/dtype 全等，分片真值以磁盘为准',
    )


_LIMIT_COLUMNS = (
    'trade_date', 'ts_code', 'board', 'st_status', 'listing_days', 'listing_phase',
    'prev_close', 'prev_close_source', 'limit_pct', 'limit_basis', 'limit_up_price',
    'limit_down_price', 'touch_up', 'touch_down', 'close_at_up', 'close_at_down',
    'one_word_up', 'one_word_down', 'suspended', 'can_buy', 'can_sell',
)
_LIMIT_DTYPES = {
    'trade_date': 'Date', 'ts_code': 'String', 'board': 'String',
    'st_status': 'String', 'listing_days': 'Int32', 'listing_phase': 'String',
    'prev_close': 'Float64', 'prev_close_source': 'String', 'limit_pct': 'Float64',
    'limit_basis': 'String', 'limit_up_price': 'Float64',
    'limit_down_price': 'Float64', 'touch_up': 'Boolean', 'touch_down': 'Boolean',
    'close_at_up': 'Boolean', 'close_at_down': 'Boolean', 'one_word_up': 'Boolean',
    'one_word_down': 'Boolean', 'suspended': 'Boolean', 'can_buy': 'Boolean',
    'can_sell': 'Boolean',
}

_MARGIN_COLUMNS = (
    'trade_date', 'ts_code', 'rzye', 'rzmre', 'rzche', 'rqye', 'rqmcl', 'rqchl',
    'rzrqye', 'rqyl',
)
_MARGIN_DTYPES = {c: ('Date' if c == 'trade_date' else 'String' if c == 'ts_code'
                      else 'Float64') for c in _MARGIN_COLUMNS}

CONTRACTS: tuple[DatasetContract, ...] = (
    # ---- 行情 ----
    _quote_contract('stock', 'A股日线行情'),
    _quote_contract('fund', '基金日线行情'),
    _quote_contract('index', '指数日线行情'),
    _quote_contract('futures', '期货日线行情'),
    # ---- ST ----
    DatasetContract(
        key='st_daily',
        label='ST 日状态',
        category='ST',
        pattern='meta/st/daily/st_daily_[0-9]*.parquet',
        date_column='trade_date',
        columns=('trade_date', 'ts_code', 'status', 'source'),
        dtypes={'trade_date': 'Date', 'ts_code': 'String',
                'status': 'String', 'source': 'String'},
        partition='monthly',
        non_nullable=('trade_date', 'ts_code', 'status'),
        max_lag_days=5,
        manifest='meta/st/daily/manifest.json',
        manifest_prefix='meta/st/daily/',
        note='按月分区；status 只表达当日是否 ST，不带区间语义',
    ),
    # ---- 涨跌停 ----
    DatasetContract(
        key='limit_daily',
        label='涨跌停日表',
        category='涨跌停',
        pattern='meta/limit/daily/limit_daily_[0-9]*.parquet',
        date_column='trade_date',
        columns=_LIMIT_COLUMNS,
        dtypes=_LIMIT_DTYPES,
        partition='monthly',
        non_nullable=('trade_date', 'ts_code'),
        max_lag_days=5,
        manifest='meta/limit/daily/manifest.json',
        manifest_prefix='meta/limit/daily/',
        note='含 touch/close/one_word 三类口径；limit_pct 是当日涨跌幅限制值',
    ),
    DatasetContract(
        key='limit_reconcile_daily',
        label='涨跌停逐日对拍',
        category='涨跌停',
        pattern='meta/limit/reconcile_daily.parquet',
        date_column='trade_date',
        columns=('trade_date', 'limit_up_count', 'new_up_count', 'b_up_count',
                 'diff_up', 'b_diff_up', 'limit_down_count', 'new_down_count',
                 'b_down_count', 'diff_down', 'b_diff_down'),
        dtypes={'trade_date': 'Date',
                **dict.fromkeys((
                    'limit_up_count', 'new_up_count', 'b_up_count',
                    'diff_up', 'b_diff_up', 'limit_down_count', 'new_down_count',
                    'b_down_count', 'diff_down', 'b_diff_down'), 'Int64')},
        partition='single',
        non_nullable=('trade_date',),
        max_lag_days=5,
        strict=True,
        note='逐日对拍诊断表，不是研究数据：limit_*_count 取 breadth_daily 存量口径，'
             'new_*_count 取新表 close_at_up/down 计数，b_*_count 为 A 侧自算计数，'
             'diff_*=new−breadth、b_diff_*=b−breadth（单位：家）；breadth 缺日时计数与差值为空',
    ),
    # ---- 两融 ----
    DatasetContract(
        key='margin_detail',
        label='两融明细',
        category='两融',
        pattern='meta/margin_detail/margin_detail_[0-9]*.parquet',
        date_column='trade_date',
        columns=_MARGIN_COLUMNS,
        dtypes=_MARGIN_DTYPES,
        partition='monthly',
        non_nullable=('trade_date', 'ts_code'),
        max_lag_days=5,
        manifest='meta/margin_detail/manifest.json',
        manifest_prefix='meta/margin_detail/',
        note='按月分区；空表月份表示源端无数据，不等价于全市场零余额',
    ),
    # ---- 估值 ----
    DatasetContract(
        key='valuation_daily',
        label='个股估值日表',
        category='估值',
        pattern='meta/financials/valuation_daily.parquet',
        date_column='trade_date',
        columns=('ts_code', 'trade_date', 'close', 'pe', 'pb', 'total_mv', 'circ_mv'),
        dtypes={'ts_code': 'String', 'trade_date': 'Date', 'close': 'Float64',
                'pe': 'Float64', 'pb': 'Float64', 'total_mv': 'Float64',
                'circ_mv': 'Float64'},
        partition='single',
        non_nullable=('ts_code', 'trade_date'),
        max_lag_days=5,
        manifest='meta/financials/manifest.json',
        manifest_prefix='meta/financials/valuation_daily.parquet',
        note='单文件全市场横截面；pe/pb 允许空值（亏损或净资产为负）',
    ),
    # ---- 财务 ----
    *(
        DatasetContract(
            key=f'financials_{table}',
            label=f'财务{table}',
            category='财务',
            pattern=f'meta/financials/{table}.parquet',
            date_column='end_date',
            columns=('ts_code', 'end_date', 'ann_date', 'source'),
            dtypes={'ts_code': 'String', 'end_date': 'Date',
                    'ann_date': 'Date', 'source': 'String'},
            partition='single',
            non_nullable=('ts_code', 'end_date'),
            # 报告期数据天然滞后：年报最晚次年 4 月底，给 200 天容差
            max_lag_days=LAG_TIERS['quarterly'],
            update_frequency='quarterly',
            manifest='meta/financials/manifest.json',
            manifest_prefix=f'meta/financials/{table}.parquet',
            note='按报告期（end_date）粒度，非交易日序列；ann_date 为公告日',
        )
        for table in ('income', 'balance', 'cashflow')
    ),
    # ---- 宏观 ----
    DatasetContract(
        key='macro_market_margin',
        label='市场宏观两融',
        category='宏观',
        pattern='meta/macro/cn_market_margin_daily.parquet',
        date_column='date',
        columns=('date', 'market', 'source', 'fin_buy', 'fin_balance',
                 'sec_sell_qty', 'sec_qty', 'sec_balance', 'total_balance'),
        dtypes={'date': 'Date', 'market': 'String', 'source': 'String',
                'fin_buy': 'Float64', 'fin_balance': 'Float64',
                'sec_sell_qty': 'Float64', 'sec_qty': 'Float64',
                'sec_balance': 'Float64', 'total_balance': 'Float64'},
        partition='single',
        non_nullable=('date', 'market'),
        max_lag_days=5,
        note='沪深两市宏观两融合计（date+market 唯一），非个股 margin_detail',
    ),
    # ---- ST 区间 / 覆盖 ----
    DatasetContract(
        key='st_intervals',
        label='ST 区间表',
        category='ST',
        pattern='meta/st/st_intervals.parquet',
        date_column='start_date',
        columns=('ts_code', 'start_date', 'end_date', 'flag', 'source',
                 'precision', 'fetched_at', 'evidence', 'raw_fetched_at',
                 'is_open_ended'),
        dtypes={'ts_code': 'String', 'start_date': 'Date', 'end_date': 'Date',
                'flag': 'String', 'source': 'String', 'precision': 'String',
                'fetched_at': "Datetime(time_unit='us', time_zone=None)", 'evidence': 'String',
                'raw_fetched_at': "Datetime(time_unit='us', time_zone=None)",
                'is_open_ended': 'Boolean'},
        partition='single',
        non_nullable=('ts_code', 'start_date', 'end_date', 'is_open_ended'),
        max_lag_days=None,
        note=('区间事件表；is_open_ended=True 表示仍未结束，end_date 固定写'
              '哨兵 9999-12-31（不得为 NULL）'),
    ),
    DatasetContract(
        key='st_coverage',
        label='ST 覆盖窗口',
        category='ST',
        pattern='meta/st/st_coverage.parquet',
        date_column='coverage_start',
        columns=('ts_code', 'coverage_start', 'coverage_end', 'source', 'fetched_at'),
        dtypes={'ts_code': 'String', 'coverage_start': 'Date',
                'coverage_end': 'Date', 'source': 'String', 'fetched_at': "Datetime(time_unit='us', time_zone=None)"},
        partition='single',
        non_nullable=('ts_code', 'coverage_start'),
        max_lag_days=None,
        note='逐标的状态可信窗口，不是日频面板',
    ),
    DatasetContract(
        key='st_supplement_intervals',
        label='ST 补充区间',
        category='ST',
        pattern='meta/st/supplement/supplement_intervals.parquet',
        date_column='start_date',
        columns=('ts_code', 'start_date', 'end_date', 'flag', 'source',
                 'precision', 'fetched_at', 'is_open_ended'),
        dtypes={'ts_code': 'String', 'start_date': 'Date', 'end_date': 'Date',
                'flag': 'String', 'source': 'String', 'precision': 'String',
                'fetched_at': "Datetime(time_unit='us', time_zone=None)",
                'is_open_ended': 'Boolean'},
        partition='single',
        non_nullable=('ts_code', 'start_date', 'end_date', 'is_open_ended'),
        max_lag_days=None,
        note=('补充覆盖层区间；由 st_name_history 重建，未结束行 end_date 写'
              '哨兵 9999-12-31'),
    ),
    DatasetContract(
        key='st_supplement_coverage',
        label='ST 补充覆盖窗口',
        category='ST',
        pattern='meta/st/supplement/supplement_coverage.parquet',
        date_column='coverage_start',
        columns=('ts_code', 'coverage_start', 'coverage_end', 'source', 'fetched_at'),
        dtypes={'ts_code': 'String', 'coverage_start': 'Date',
                'coverage_end': 'Date', 'source': 'String', 'fetched_at': "Datetime(time_unit='us', time_zone=None)"},
        partition='single',
        non_nullable=('ts_code', 'coverage_start'),
        max_lag_days=None,
        note='补充覆盖层逐标的窗口',
    ),
    # ---- 分红 ----
    DatasetContract(
        key='fund_dividend',
        label='基金分红',
        category='分红',
        pattern='factors/fund_dividend.parquet',
        date_column='ex_date',
        columns=('ts_code', 'ex_date', 'record_date', 'cash_amount', 'source',
                 'fetched_at'),
        dtypes={'ts_code': 'String', 'ex_date': 'Date', 'record_date': 'Date',
                'cash_amount': 'Float64', 'source': 'String', 'fetched_at': "Datetime(time_unit='us', time_zone=None)"},
        partition='single',
        non_nullable=('ts_code', 'ex_date'),
        max_lag_days=None,
        note='基金除权除息；key=(ts_code, ex_date)',
    ),
    DatasetContract(
        key='stock_dividend',
        label='个股分红',
        category='分红',
        pattern='factors/stock_dividend.parquet',
        date_column='ex_date',
        columns=('ts_code', 'symbol', 'name', 'dividend_year', 'report_date',
                 'record_date', 'ex_date', 'pay_date', 'cash_div', 'share_div',
                 'total_div', 'rights_issue_price', 'rights_issue_ratio',
                 'source', 'report_period', 'plan_notice_date', 'notice_date',
                 'progress', 'total_shares', 'share_div_source',
                 'total_div_est_all', 'total_div_est_float', 'est_total_share',
                 'est_float_share', 'est_effective_date', 'total_div_est_rec_all',
                 'total_div_est_rec_float', 'est_rec_total_share',
                 'est_rec_float_share', 'est_rec_effective_date', 'no_ex_rights',
                 'share_div_fix', 'cash_div_fix', 'cash_div_diluted',
                 'share_div_scope', 'share_div_basis', 'share_div_effective'),
        dtypes={'ts_code': 'String', 'symbol': 'String', 'name': 'String',
                'dividend_year': 'String', 'report_date': 'String',
                'record_date': 'Date', 'ex_date': 'Date', 'pay_date': 'String',
                'cash_div': 'Float64', 'share_div': 'Float64',
                'total_div': 'Float64', 'rights_issue_price': 'Float64',
                'rights_issue_ratio': 'Float64', 'source': 'String',
                'report_period': 'Date', 'plan_notice_date': 'Date',
                'notice_date': 'Date', 'progress': 'String',
                'total_shares': 'Float64', 'share_div_source': 'String',
                'total_div_est_all': 'Float64', 'total_div_est_float': 'Float64',
                'est_total_share': 'Int64', 'est_float_share': 'Int64',
                'est_effective_date': 'Date', 'total_div_est_rec_all': 'Float64',
                'total_div_est_rec_float': 'Float64',
                'est_rec_total_share': 'Int64', 'est_rec_float_share': 'Int64',
                'est_rec_effective_date': 'Date', 'no_ex_rights': 'Boolean',
                'share_div_fix': 'Float64', 'cash_div_fix': 'Float64',
                'cash_div_diluted': 'Float64',
                'share_div_scope': 'String', 'share_div_basis': 'String',
                'share_div_effective': 'Float64'},
        partition='single',
        non_nullable=('ts_code',),
        max_lag_days=None,
        note='个股分红全表；ex_date 允许为空（预案未定除权日）',
    ),

    # ---- 第四批 ----
    DatasetContract(
        key='events',
        label='事件库',
        category='事件',
        pattern='meta/events/events.parquet',
        date_column='ann_date',
        columns=('event_id', 'ts_code', 'event_type', 'publish_time', 'ann_date', 'report_period', 'title', 'source'),
        dtypes={'event_id': 'String', 'ts_code': 'String', 'event_type': 'String', 'publish_time': "Datetime(time_unit='us', time_zone=None)", 'ann_date': 'Date', 'report_period': 'Date', 'title': 'String', 'source': 'String'},
        partition='single',
        non_nullable=('event_id', 'ts_code'),
        max_lag_days=LAG_TIERS['weekly'],
        update_frequency='weekly',
        note='公告事件库按周采集，ann_date 粒度、非每日必有新事件，故按 10 天档',
    ),
    DatasetContract(
        key='stock_shares',
        label='股本表',
        category='股本',
        pattern='meta/factors/stock_shares.parquet',
        date_column='effective_date',
        columns=('ts_code', 'effective_date', 'total_share', 'float_share', 'free_float_share', 'change_reason', 'source', 'fetched_at', 'free_float_share_filled', 'free_float_source'),
        dtypes={'ts_code': 'String', 'effective_date': 'Date', 'total_share': 'Int64', 'float_share': 'Int64', 'free_float_share': 'Int64', 'change_reason': 'String', 'source': 'String', 'fetched_at': "Datetime(time_unit='us', time_zone=None)", 'free_float_share_filled': 'Int64', 'free_float_source': 'String'},
        partition='single',
        non_nullable=('ts_code', 'effective_date'),
        max_lag_days=None,
    ),
    DatasetContract(
        key='implied_suspension',
        label='隐含停牌',
        category='停牌',
        pattern='meta/suspension/implied_suspension.parquet',
        date_column='trade_date',
        columns=('ts_code', 'trade_date', 'asset_class', 'reason', 'ohlc_flat', 'in_existing_suspension', 'conflicts_with_existing_suspension', 'source', 'detected_at'),
        dtypes={'ts_code': 'String', 'trade_date': 'Date', 'asset_class': 'String', 'reason': 'String', 'ohlc_flat': 'Boolean', 'in_existing_suspension': 'Boolean', 'conflicts_with_existing_suspension': 'Boolean', 'source': 'String', 'detected_at': "Datetime(time_unit='us', time_zone=None)"},
        partition='single',
        non_nullable=('ts_code', 'trade_date'),
        max_lag_days=None,
    ),
    DatasetContract(
        key='suspension_daily',
        label='停牌日表',
        category='停牌',
        pattern='meta/suspension/suspension_daily.parquet',
        date_column='trade_date',
        columns=('ts_code', 'trade_date', 'asset_class', 'market', 'is_suspended', 'run_id', 'run_len', 'run_pos', 'confidence', 'source', 'detected_at'),
        dtypes={'ts_code': 'String', 'trade_date': 'Date', 'asset_class': 'String', 'market': 'String', 'is_suspended': 'Boolean', 'run_id': 'String', 'run_len': 'Int32', 'run_pos': 'Int32', 'confidence': 'String', 'source': 'String', 'detected_at': 'Date'},
        partition='single',
        non_nullable=('ts_code', 'trade_date'),
        max_lag_days=None,
    ),
    DatasetContract(
        key='new_share',
        label='新股表',
        category='新股',
        pattern='meta/new_share.parquet',
        date_column='ipo_date',
        columns=('ts_code', 'ipo_date', 'issue_date', 'price', 'price_is_zero'),
        dtypes={'ts_code': 'String', 'ipo_date': 'Date', 'issue_date': 'Date', 'price': 'Float64', 'price_is_zero': 'Boolean'},
        partition='single',
        non_nullable=('ts_code',),
        max_lag_days=None,
    ),
    DatasetContract(
        key='name_history',
        label='名称历史',
        category='基础信息',
        pattern='meta/name_history.parquet',
        date_column='start_date',
        columns=('ts_code', 'name', 'start_date', 'end_date', 'ann_date', 'change_reason', 'source', 'fetched_at'),
        dtypes={'ts_code': 'String', 'name': 'String', 'start_date': 'Date', 'end_date': 'Date', 'ann_date': 'Date', 'change_reason': 'String', 'source': 'String', 'fetched_at': "Datetime(time_unit='us', time_zone=None)"},
        partition='single',
        non_nullable=('ts_code', 'start_date'),
        max_lag_days=None,
    ),
    DatasetContract(
        key='fund_corporate_actions',
        label='基金公司行为',
        category='分红',
        pattern='meta/fund_corporate_actions_2019plus.parquet',
        date_column='date',
        columns=('ts_code', 'date', 'prev_close', 'close', 'gap', 'adj_prev', 'adj_now', 'basis'),
        dtypes={'ts_code': 'String', 'date': 'Date', 'prev_close': 'Float64', 'close': 'Float64', 'gap': 'Float64', 'adj_prev': 'Float64', 'adj_now': 'Float64', 'basis': 'String'},
        partition='single',
        non_nullable=('ts_code', 'date'),
        max_lag_days=None,
    ),
    DatasetContract(
        key='universe_exclusions',
        label='样本剔除清单',
        category='运维',
        pattern='meta/universe/universe_exclusions.parquet',
        date_column='detected_at',
        columns=('ts_code', 'asset_class', 'reason_code', 'reason_text', 'last_trade_date', 'expected_rows', 'actual_rows', 'missing_rows', 'severity', 'detected_at'),
        dtypes={'ts_code': 'String', 'asset_class': 'String', 'reason_code': 'String', 'reason_text': 'String', 'last_trade_date': 'Date', 'expected_rows': 'Int64', 'actual_rows': 'Int64', 'missing_rows': 'Int64', 'severity': 'String', 'detected_at': 'Date'},
        partition='single',
        non_nullable=('ts_code',),
        max_lag_days=None,
    ),
    DatasetContract(
        key='etf_pool',
        label='ETF 候选池',
        category='多资产',
        pattern='meta/multi_asset/etf_pool.parquet',
        date_column='list_date',
        columns=('asset_class', 'sub_class', 'tier', 'in_scope', 'instrument_type', 'ts_code', 'name', 'fund_type', 'market', 'status', 'list_date', 'delist_date', 'first_date', 'last_date', 'rows', 'coverage_start', 'coverage_end', 'missing_days', 'missing_runs_ge3', 'max_gap_days', 'gap_segments', 'zero_volume_days', 'adv_20d', 'adv_60d', 'adv_120d', 'adv_all', 'amount_unit_ratio', 'factor_rows', 'factor_last_date', 'factor_missing_days', 'factor_missing_internal', 'factor_tail_lag_days', 'factor_change_count', 'ca_event_count', 'implied_event_count', 'event_not_in_ca', 'event_after_ca_end', 'event_covered_divsplit', 'event_unregistered_anywhere', 'div_event_count', 'split_event_count', 'event_in_divsplit_not_ca', 'unregistered_dates', 'gap_kind', 'fake_bar_hits', 'note'),
        dtypes={'asset_class': 'String', 'sub_class': 'String', 'tier': 'String', 'in_scope': 'Boolean', 'instrument_type': 'String', 'ts_code': 'String', 'name': 'String', 'fund_type': 'String', 'market': 'String', 'status': 'String', 'list_date': 'Date', 'delist_date': 'Date', 'first_date': 'Date', 'last_date': 'Date', 'rows': 'Int64', 'coverage_start': 'Date', 'coverage_end': 'Date', 'missing_days': 'Int64', 'missing_runs_ge3': 'Int64', 'max_gap_days': 'Int64', 'gap_segments': 'String', 'zero_volume_days': 'Int64', 'adv_20d': 'Float64', 'adv_60d': 'Float64', 'adv_120d': 'Float64', 'adv_all': 'Float64', 'amount_unit_ratio': 'Float64', 'factor_rows': 'Int64', 'factor_last_date': 'Date', 'factor_missing_days': 'Int64', 'factor_missing_internal': 'Int64', 'factor_tail_lag_days': 'Int64', 'factor_change_count': 'Int64', 'ca_event_count': 'Int64', 'implied_event_count': 'Int64', 'event_not_in_ca': 'Int64', 'event_after_ca_end': 'Int64', 'event_covered_divsplit': 'Int64', 'event_unregistered_anywhere': 'Int64', 'div_event_count': 'Int64', 'split_event_count': 'Int64', 'event_in_divsplit_not_ca': 'Int64', 'unregistered_dates': 'String', 'gap_kind': 'String', 'fake_bar_hits': 'Int64', 'note': 'String'},
        partition='single',
        non_nullable=('ts_code',),
        max_lag_days=LAG_TIERS['monthly'],
        update_frequency='monthly',
        note='ETF 池快照；date_column=list_date 为池内最新上市日而非更新日，按 35 天档判定',
    ),
    DatasetContract(
        key='stock_basic',
        label='证券基础信息',
        category='基础信息',
        pattern='meta/stock_basic.parquet',
        date_column='list_date',
        columns=('ts_code', 'name', 'name_basis', 'list_date', 'delist_date', 'status', 'exchange', 'market', 'board', 'delist_reason', 'list_date_basis', 'delist_date_basis', 'date_precision'),
        dtypes={'ts_code': 'String', 'name': 'String', 'name_basis': 'String', 'list_date': 'Date', 'delist_date': 'Date', 'status': 'String', 'exchange': 'String', 'market': 'String', 'board': 'String', 'delist_reason': 'String', 'list_date_basis': 'String', 'delist_date_basis': 'String', 'date_precision': 'String'},
        partition='single',
        non_nullable=('ts_code',),
        max_lag_days=None,
    ),

    # ---- 第五批 ----
    DatasetContract(
        key='cn_bond_index',
        label='中债债券总指数',
        category='宏观',
        pattern='meta/macro/cn_bond_index.parquet',
        date_column='date',
        columns=('date', 'index_name', 'value', 'source'),
        dtypes={'date': 'Date', 'index_name': 'String', 'value': 'Float64', 'source': 'String'},
        partition='single',
        non_nullable=('date',),
        max_lag_days=None,
    ),
    DatasetContract(
        key='cn_credit_yield_curve',
        label='中债 AAA 信用曲线',
        category='宏观',
        pattern='meta/macro/cn_credit_yield_curve.parquet',
        date_column='date',
        columns=('date', 'tenor_years', 'tenor', 'ytm_pct', 'curve', 'source'),
        dtypes={'date': 'Date', 'tenor_years': 'Float64', 'tenor': 'String', 'ytm_pct': 'Float64', 'curve': 'String', 'source': 'String'},
        partition='single',
        non_nullable=('date',),
        max_lag_days=None,
    ),
    DatasetContract(
        key='cn_treasury_yield_curve',
        label='国债收益率曲线',
        category='宏观',
        pattern='meta/macro/cn_treasury_yield_curve.parquet',
        date_column='date',
        columns=('date', 'tenor_years', 'tenor', 'ytm_pct', 'curve', 'source'),
        dtypes={'date': 'Date', 'tenor_years': 'Float64', 'tenor': 'String', 'ytm_pct': 'Float64', 'curve': 'String', 'source': 'String'},
        partition='single',
        non_nullable=('date',),
        max_lag_days=None,
    ),
    DatasetContract(
        key='cn_treasury_yield_10y',
        label='十年国债收益率',
        category='宏观',
        pattern='meta/macro/cn_treasury_yield_10y.parquet',
        date_column='date',
        columns=('date', 'y10', 'source'),
        dtypes={'date': 'Date', 'y10': 'Float64', 'source': 'String'},
        partition='single',
        non_nullable=('date',),
        max_lag_days=None,
    ),
    DatasetContract(
        key='futures_continuous',
        label='期货连续合约',
        category='多资产',
        pattern='meta/multi_asset/futures_continuous.parquet',
        date_column='trade_date',
        columns=('variety', 'asset_class', 'exchange', 'trade_date', 'contract', 'close_raw', 'settle_raw', 'close_adj', 'volume', 'oi', 'is_roll', 'ret', 'contract_delist_date'),
        dtypes={'variety': 'String', 'asset_class': 'String', 'exchange': 'String', 'trade_date': 'Date', 'contract': 'String', 'close_raw': 'Float64', 'settle_raw': 'Float64', 'close_adj': 'Float64', 'volume': 'Float64', 'oi': 'Float64', 'is_roll': 'Boolean', 'ret': 'Float64', 'contract_delist_date': 'Date'},
        partition='single',
        non_nullable=('variety', 'trade_date'),
        max_lag_days=None,
    ),
    DatasetContract(
        key='futures_contracts',
        label='期货合约表',
        category='多资产',
        pattern='meta/multi_asset/futures_contracts.parquet',
        date_column='list_date',
        columns=('ts_code', 'symbol', 'exchange', 'name', 'fut_code', 'multiplier', 'trade_unit', 'per_unit', 'quote_unit', 'quote_unit_desc', 'd_mode_desc', 'list_date', 'delist_date', 'd_month', 'last_ddate'),
        dtypes={'ts_code': 'String', 'symbol': 'String', 'exchange': 'String', 'name': 'String', 'fut_code': 'String', 'multiplier': 'Float64', 'trade_unit': 'String', 'per_unit': 'String', 'quote_unit': 'String', 'quote_unit_desc': 'String', 'd_mode_desc': 'String', 'list_date': 'Date', 'delist_date': 'Date', 'd_month': 'String', 'last_ddate': 'String'},
        partition='single',
        non_nullable=('ts_code',),
        max_lag_days=None,
    ),
    DatasetContract(
        key='futures_roll_events',
        label='期货换月事件',
        category='多资产',
        pattern='meta/multi_asset/futures_roll_events.parquet',
        date_column='trade_date',
        columns=('variety', 'trade_date', 'from_contract', 'to_contract', 'from_close_prev_day', 'to_close', 'from_oi', 'to_oi', 'return_pct', 'from_close_same_day', 'roll_gap_pct'),
        dtypes={'variety': 'String', 'trade_date': 'Date', 'from_contract': 'String', 'to_contract': 'String', 'from_close_prev_day': 'Float64', 'to_close': 'Float64', 'from_oi': 'Float64', 'to_oi': 'Float64', 'return_pct': 'Float64', 'from_close_same_day': 'Float64', 'roll_gap_pct': 'Float64'},
        partition='single',
        non_nullable=('variety', 'trade_date'),
        max_lag_days=None,
    ),
    DatasetContract(
        key='breadth_ma_daily',
        label='均线占比宽度日表',
        category='宽度',
        pattern='meta/breadth/breadth_ma_daily.parquet',
        date_column='date',
        columns=('date', 'sample_size', 'above_ma20', 'above_ma60', 'above_ma120', 'pct_above_ma20', 'pct_above_ma60', 'pct_above_ma120', 'new_high_250', 'new_low_250', 'sample_size_ma60', 'sample_size_ma120', 'sample_size_250',),
        dtypes={'date': 'Date', 'sample_size': 'Int64', 'above_ma20': 'Int64', 'above_ma60': 'Int64', 'above_ma120': 'Int64', 'pct_above_ma20': 'Float64', 'pct_above_ma60': 'Float64', 'pct_above_ma120': 'Float64', 'new_high_250': 'Int64', 'new_low_250': 'Int64', 'sample_size_ma60': 'Int64', 'sample_size_ma120': 'Int64', 'sample_size_250': 'Int64'},
        partition='single',
        non_nullable=('date',),
        max_lag_days=5,
        strict=True,
        note='与 breadth_daily 语义不同，互不覆盖',
    ),
    DatasetContract(
        key='state_vector_daily',
        label='市场状态向量日表',
        category='状态',
        pattern='meta/state/state_vector_daily.parquet',
        date_column='date',
        columns=('date', 'val_earn_yield', 'val_earn_yield_q', 'valuation_erp', 'valuation_erp_q', 'sent_ff_turnover', 'sent_ff_turnover_q', 'breadth_ma20', 'breadth_ma20_q', 'lev_margin_buy_ratio', 'lev_margin_buy_ratio_q', 'trend_er20', 'trend_er20_q', 'style_large_small_20d', 'style_large_small_20d_q', 'sent_ff_coverage', 'sent_ff_ffill_share', 'val_n_codes', 'val_pe_coverage', 'sent_n_codes', 'dims_available', 'dims_q_available', 'val_earn_yield_unwinsor', 'valuation_erp_unwinsor', 'quality_flags',),
        dtypes={'date': 'Date', 'val_earn_yield': 'Float64', 'val_earn_yield_q': 'Float64', 'valuation_erp': 'Float64', 'valuation_erp_q': 'Float64', 'sent_ff_turnover': 'Float64', 'sent_ff_turnover_q': 'Float64', 'breadth_ma20': 'Float64', 'breadth_ma20_q': 'Float64', 'lev_margin_buy_ratio': 'Float64', 'lev_margin_buy_ratio_q': 'Float64', 'trend_er20': 'Float64', 'trend_er20_q': 'Float64', 'style_large_small_20d': 'Float64', 'style_large_small_20d_q': 'Float64', 'sent_ff_coverage': 'Float64', 'sent_ff_ffill_share': 'Float64', 'val_pe_coverage': 'Float64', 'val_earn_yield_unwinsor': 'Float64', 'valuation_erp_unwinsor': 'Float64', 'val_n_codes': 'UInt32', 'sent_n_codes': 'UInt32', 'dims_available': 'Int32', 'dims_q_available': 'Int32', 'quality_flags': 'String'},
        partition='single',
        non_nullable=('date',),
        max_lag_days=5,
        strict=True,
        note='状态向量按日一行；quality_flags 说明缺失维度',
    ),
    DatasetContract(
        key='session_ledger',
        label='交易日台账',
        category='日历',
        pattern='meta/trading_calendar/session_ledger.parquet',
        date_column='date',
        columns=('date', 'status', 'kind', 'evidence', 'source', 'evidence_path', 'effective_from', 'effective_to', 'unresolved', 'decided_at', 'note',),
        dtypes={'date': 'Date', 'status': 'String', 'kind': 'String', 'evidence': 'String', 'source': 'String', 'evidence_path': 'String', 'effective_from': 'Date', 'effective_to': 'Date', 'unresolved': 'Boolean', 'decided_at': 'Date', 'note': 'String'},
        partition='single',
        non_nullable=('date', 'status',),
        max_lag_days=LAG_TIERS['monthly'],
        update_frequency='monthly',
        strict=True,
        manifest='meta/trading_calendar/manifest.json',
        # 普通交易日不入表，max_date 只在出现新例外时前进；以月频重写 manifest
        # 的生成时间为新鲜度基准，避免「无新例外」被误判为停更。
        freshness_source='manifest_generated_at',
        note='特殊交易日裁定台账（74 行例外，非全量日历），仅有新例外时追加；'
             '新鲜度按 manifest.generated_at 判月度重建',
    ),
    DatasetContract(
        key='trading_calendar',
        label='官方未来交易日历',
        category='日历',
        pattern='meta/trading_calendar/official_future.parquet',
        date_column='trade_date',
        columns=('trade_date',),
        dtypes={'trade_date': 'Date'},
        partition='single',
        non_nullable=('trade_date',),
        max_lag_days=None,
        strict=True,
        note='官方接口覆盖段 + 工作日近似，唯一列 trade_date',
    ),
    DatasetContract(
        key='index_valuation',
        label='指数估值日表',
        category='估值',
        pattern='meta/index_valuation/index_valuation.parquet',
        date_column='trade_date',
        columns=('index_code', 'trade_date', 'pe', 'pe_ttm', 'pb', 'dividend_yield', 'pe_cov', 'n', 'source',),
        dtypes={'index_code': 'String', 'trade_date': 'Date', 'pe': 'Float64', 'pe_ttm': 'Float64', 'pb': 'Float64', 'dividend_yield': 'Float64', 'pe_cov': 'Float64', 'n': 'Int64', 'source': 'String'},
        partition='single',
        non_nullable=('index_code', 'trade_date',),
        max_lag_days=LAG_TIERS['monthly'],
        update_frequency='monthly',
        freshness_rule='month_end',
        strict=True,
        note='一行 = 指数 × 月末 PIT 快照；新鲜度按「应到月末」判定，月末未到不报、'
             '缺一整月才报（发布宽限 3 天）；pe_cov 为覆盖度',
    ),
    DatasetContract(
        key='etf_fee',
        label='ETF 费率表',
        category='多资产',
        pattern='meta/multi_asset/etf_fee.parquet',
        date_column='list_date',
        columns=('ts_code', 'name', 'asset_class', 'tier', 'status', 'list_date', 'delist_date', 'mgmt_fee_pct', 'custody_fee_pct', 'sales_service_fee_pct', 'mgmt_source', 'custody_source', 'sales_source', 'cross_check_status', 'mgmt_diff_pct', 'custody_diff_pct', 'has_fee_history', 'fee_history_segments', 'history_basis', 'history_precision', 'history_window_covered', 'missing_reason', 'burden_current_pct', 'burden_segmented_pct', 'burden_basis',),
        dtypes={'ts_code': 'String', 'name': 'String', 'asset_class': 'String', 'tier': 'String', 'status': 'String', 'list_date': 'String', 'delist_date': 'String', 'mgmt_fee_pct': 'Float64', 'custody_fee_pct': 'Float64', 'sales_service_fee_pct': 'Float64', 'mgmt_source': 'String', 'custody_source': 'String', 'sales_source': 'String', 'cross_check_status': 'String', 'mgmt_diff_pct': 'Float64', 'custody_diff_pct': 'Float64', 'has_fee_history': 'Boolean', 'fee_history_segments': 'String', 'history_basis': 'String', 'history_precision': 'String', 'history_window_covered': 'Boolean', 'missing_reason': 'String', 'burden_current_pct': 'Float64', 'burden_segmented_pct': 'Float64', 'burden_basis': 'String'},
        partition='single',
        non_nullable=('ts_code',),
        max_lag_days=None,
        strict=True,
        note='日期列为 String（源端原样），费率口径见 history_basis',
    ),
    DatasetContract(
        key='index_weight_monthly',
        label='指数权重月表',
        category='指数',
        pattern='meta/index_members/index_weight_monthly.parquet',
        date_column='trade_date',
        columns=('index_code', 'ts_code', 'trade_date', 'weight', 'source', 'fetched_at',),
        dtypes={'index_code': 'String', 'ts_code': 'String', 'trade_date': 'String', 'weight': 'Float64', 'source': 'String', 'fetched_at': 'String'},
        partition='single',
        non_nullable=('index_code', 'ts_code', 'trade_date',),
        max_lag_days=None,
        strict=True,
        note='按月快照；trade_date 为 String（源端月度标识）',
    ),
    DatasetContract(
        key='fund_share_change',
        label='基金份额变动',
        category='基金',
        pattern='factors/fund_share_change.parquet',
        date_column='ex_date',
        columns=('ts_code', 'ex_date', 'split_type', 'share_ratio', 'source', 'fetched_at',),
        dtypes={'ts_code': 'String', 'ex_date': 'Date', 'split_type': 'String', 'share_ratio': 'Float64', 'source': 'String', 'fetched_at': "Datetime(time_unit='us', time_zone=None)"},
        partition='single',
        non_nullable=('ts_code', 'ex_date',),
        max_lag_days=None,
        strict=True,
        note='份额拆分/折算事件表，非逐日序列',
    ),
    DatasetContract(
        key='fund_adj_factor',
        label='基金复权因子',
        category='基金',
        pattern='factors/fund_adj_factor.parquet',
        date_column='trade_date',
        columns=('ts_code', 'trade_date', 'qfq_factor', 'hfq_factor',),
        dtypes={'ts_code': 'String', 'trade_date': 'Date', 'qfq_factor': 'Float64', 'hfq_factor': 'Float64'},
        partition='single',
        non_nullable=('ts_code', 'trade_date',),
        max_lag_days=5,
        strict=True,
        note='逐基金逐日复权因子',
    ),
    DatasetContract(
        key='factor_panel',
        label='因子面板',
        category='因子',
        pattern='factors/factor_panel.parquet',
        date_column='signal_date',
        columns=('ts_code', 'signal_date', 'ep', 'bp', 'dy', 'b_ocf_ttm',
                 'roe_ttm', 'accruals', 'gross_margin', 'equity_basis',
                 'industry_l1', 'ep_ind_pct'),
        dtypes={'ts_code': 'String', 'signal_date': 'Date',
                'ep': 'Float64', 'bp': 'Float64', 'dy': 'Float64',
                'b_ocf_ttm': 'Float64', 'roe_ttm': 'Float64',
                'accruals': 'Float64', 'gross_margin': 'Float64',
                'equity_basis': 'String', 'industry_l1': 'String',
                'ep_ind_pct': 'Float64'},
        partition='single',
        non_nullable=('ts_code', 'signal_date'),
        max_lag_days=5,
        strict=True,
        note='一行 = (ts_code, signal_date)；ep/bp/dy/b_ocf_ttm/roe_ttm/accruals 为无量纲比值，'
             'gross_margin 为百分数（×100），ep_ind_pct 为行业 L1 内分位（0–100）；'
             '空值语义：估值类因子在 pe/pb≤0 或缺失时为空，财务类因子在缺报告期时为空；'
             'equity_basis 枚举 parent_equity（原生）与 total_equity_incl_minority（2015–2017 补丁），'
             '禁止跨段混用；财务字段按 ann_date PIT，不做中性化',
    ),
    DatasetContract(
        key='fund_basic',
        label='基金基础信息',
        category='基金',
        pattern='meta/fund_basic.parquet',
        date_column='list_date',
        columns=('id', 'ts_code', 'symbol', 'name', 'fund_type', 'market', 'list_date', 'delist_date', 'status', 'created_at', 'updated_at', 'is_tradable', 'tradable_reason', 'source',),
        dtypes={'id': 'Int64', 'ts_code': 'String', 'symbol': 'String', 'name': 'String', 'fund_type': 'String', 'market': 'String', 'list_date': 'Date', 'delist_date': 'Date', 'status': 'String', 'created_at': "Datetime(time_unit='us', time_zone=None)", 'updated_at': "Datetime(time_unit='us', time_zone=None)", 'is_tradable': 'Boolean', 'tradable_reason': 'String', 'source': 'String'},
        partition='single',
        non_nullable=('ts_code',),
        max_lag_days=None,
        strict=True,
        note='基金静态表；is_tradable 由 mark_fund_tradability 回写',
    ),
    DatasetContract(
        key='st_namechange_intervals_tushare',
        label='ST 名称变更区间（tushare 原始）',
        category='ST',
        pattern='meta/st/raw/tushare_namechange_intervals.parquet',
        date_column='start_date',
        columns=('ts_code', 'st_flag', 'start_date', 'end_date', 'st_type', 'source',),
        dtypes={'ts_code': 'String', 'st_flag': 'Boolean', 'start_date': 'Date', 'end_date': 'Date', 'st_type': 'String', 'source': 'String'},
        partition='single',
        non_nullable=('ts_code', 'start_date',),
        max_lag_days=None,
        strict=True,
        note='风险警示区间原始证据，供 st_history 派生',
    ),
    DatasetContract(
        key='st_daily_intervals',
        label='ST 日频区间证据',
        category='ST',
        pattern='meta/st/daily/st_daily_intervals.parquet',
        date_column='start_date',
        columns=('ts_code', 'name', 'start_date', 'end_date', 'ann_date', 'flag', 'source',),
        dtypes={'ts_code': 'String', 'name': 'String', 'start_date': 'Date', 'end_date': 'Date', 'ann_date': 'Date', 'flag': 'String', 'source': 'String'},
        partition='single',
        non_nullable=('ts_code', 'start_date',),
        max_lag_days=None,
        strict=True,
        note='由名称历史与公告还原的 ST 区间证据',
    ),

    # ---- 第六批：外部可补数据（Tushare 实测，2026-12-15）----
    DatasetContract(
        key='etf_share_daily',
        label='ETF 份额日表',
        category='多资产',
        pattern='meta/multi_asset/etf_share_daily.parquet',
        date_column='trade_date',
        columns=('ts_code', 'trade_date', 'fd_share', 'fund_type', 'market', 'source',),
        dtypes={'ts_code': 'String', 'trade_date': 'Date', 'fd_share': 'Float64',
                'fund_type': 'String', 'market': 'String', 'source': 'String'},
        partition='single',
        non_nullable=('ts_code', 'trade_date', 'fd_share',),
        max_lag_days=LAG_TIERS['daily'],
        strict=True,
        note=('一行 = ETF × 交易日；fd_share 为 tushare fund_share 当日份额（份），'
              'fund_type/market 为源端枚举；按 trade_date 判日更新鲜度。'),
    ),
    DatasetContract(
        key='index_valuation_daily',
        label='指数官方日估值',
        category='估值',
        pattern='meta/index_valuation/index_valuation_daily.parquet',
        date_column='trade_date',
        columns=('index_code', 'trade_date', 'pe', 'pe_ttm', 'pb', 'source',),
        dtypes={'index_code': 'String', 'trade_date': 'Date', 'pe': 'Float64',
                'pe_ttm': 'Float64', 'pb': 'Float64', 'source': 'String'},
        partition='single',
        non_nullable=('index_code', 'trade_date',),
        max_lag_days=LAG_TIERS['daily'],
        strict=True,
        note=('一行 = 宽基指数 × 交易日；tushare index_dailybasic 官方口径，'
              '与 index_valuation（红利调和重建、月频）不是同一口径，严禁混用；'
              '只收官方有值的宽基，000015.SH 等源端 0 行的指数不落表。'),
    ),
    DatasetContract(
        key='stock_moneyflow_daily',
        label='个股资金流日表',
        category='资金流',
        pattern='meta/moneyflow/stock_moneyflow_daily.parquet',
        date_column='trade_date',
        columns=('ts_code', 'trade_date', 'net_mf_amount', 'net_mf_vol',
                 'buy_sm_amount', 'sell_sm_amount', 'buy_md_amount', 'sell_md_amount',
                 'buy_lg_amount', 'sell_lg_amount', 'buy_elg_amount', 'sell_elg_amount',
                 'source',),
        dtypes={'ts_code': 'String', 'trade_date': 'Date', 'net_mf_amount': 'Float64',
                'net_mf_vol': 'Float64', 'buy_sm_amount': 'Float64', 'sell_sm_amount': 'Float64',
                'buy_md_amount': 'Float64', 'sell_md_amount': 'Float64', 'buy_lg_amount': 'Float64',
                'sell_lg_amount': 'Float64', 'buy_elg_amount': 'Float64', 'sell_elg_amount': 'Float64',
                'source': 'String'},
        partition='single',
        non_nullable=('ts_code', 'trade_date',),
        max_lag_days=LAG_TIERS['daily'],
        strict=True,
        note=('一行 = 个股 × 交易日；tushare 经典 moneyflow 口径（大/中/小/超大单净额，'
              '2010 起），与 moneyflow_dc（东财口径，无权限）不可混算，'
              'source 固定标注 classic 以区分口径。'),
    ),
    DatasetContract(
        key='northbound_daily',
        label='北向资金日表',
        category='资金流',
        pattern='meta/northbound/northbound_daily.parquet',
        date_column='trade_date',
        columns=('trade_date', 'ggt_ss', 'ggt_sz', 'hgt', 'sgt',
                 'north_money', 'south_money', 'source',),
        dtypes={'trade_date': 'Date', 'ggt_ss': 'Float64', 'ggt_sz': 'Float64',
                'hgt': 'Float64', 'sgt': 'Float64', 'north_money': 'Float64',
                'south_money': 'Float64', 'source': 'String'},
        partition='single',
        non_nullable=('trade_date',),
        max_lag_days=LAG_TIERS['daily'],
        strict=True,
        note=('一行 = 交易日；tushare moneyflow_hsgt 沪股通/深股通/南北向资金，'
              '单位百万元（实测 2024-07-31 north_money=19579.96 对应公开净买入 195.80 亿元）；'
              '2024-08-19 起交易所停止披露北向净买入，此前 hgt/sgt/north_money 为当日净买入'
              '（source=tushare.moneyflow_hsgt.net_buy），此后为当日成交额'
              '（source=tushare.moneyflow_hsgt.turnover），跨该日禁止直接相减或比较，'
              '不与本地派生口径混用。南向三列 ggt_ss/ggt_sz/south_money 另有一个独立断点'
              '2023-11-24（见 column_notes）：此前为当日净买入（百万元，可正可负），'
              '此后为累计净买入（亿元，港元计价，恒有 ggt_ss+ggt_sz=south_money），'
              '跨该日禁止直接相减或比较，后段相邻两行差值才是当日净买入。'),
    ),
)

_BY_KEY: dict[str, DatasetContract] = {c.key: c for c in CONTRACTS}

# ---------------------------------------------------------------------------
# 表级语义契约
# ---------------------------------------------------------------------------
# 列类型只说明「能存什么」，不说明「数值是什么口径」。以下规则补充单位、
# 空值上限、未结束区间哨兵、更新频率、PIT 可用性与主键组合。未登记的列
# 一律视为**未声明**（None/缺省），不得当作已声明。
#
# 覆盖范围：高风险 12 组表（quotes_*、valuation_daily、财务三表、st_daily/
# st_intervals、margin_detail、implied_suspension、stock_dividend、
# index_weight_monthly、universe layers、factor_panel、state_vector_daily、
# trading_calendar）。其余契约表保留扩展位，由 :func:`semantic_inventory`
# 显式列出「未声明」，不静默补空。


@dataclass(frozen=True)
class SemanticRule:
    """一张表的语义契约（与 :class:`DatasetContract` 按 ``table_key`` 关联）。"""

    key: str
    label: str
    pattern: str
    date_column: str
    units: dict[str, str]
    max_null_ratio: dict[str, float]
    update_frequency: str
    pit_usable: bool
    primary_key: tuple[str, ...]
    #: 未结束区间的哨兵值；None 表示本表无区间语义或未声明
    open_ended_sentinel: str | None = None
    #: 关联的 DatasetContract.key；None 表示仅登记语义、表契约待补
    table_key: str | None = None
    declared: bool = True
    #: 列 -> 年份分段空值上限（如 pb：<=2017 / 2018-2025 / >=2026），优先于 max_null_ratio
    null_ratio_segments: dict[str, dict[str, float]] | None = None
    #: 无法从数据判定单位的列（unit=unknown），需人工确认
    unit_unknown: tuple[str, ...] = ()
    #: 列 -> 分段语义注记（跨披露断点口径变化时使用，与 units 互补）；None 表示未声明
    column_notes: dict[str, str] | None = None


_SEGMENT_KEYS = ('<=2017', '2018-2025', '>=2026')


def year_segment(year: int) -> str:
    if year <= 2017:
        return '<=2017'
    if year <= 2025:
        return '2018-2025'
    return '>=2026'


def null_ratio_limit(rule: SemanticRule, column: str, year: int) -> float | None:
    """取某列在某年份的空值上限：分段优先，否则用统一上限。"""
    segments = (rule.null_ratio_segments or {}).get(column)
    if segments:
        return segments.get(year_segment(year))
    return rule.max_null_ratio.get(column)


def _semantic_rules() -> tuple[SemanticRule, ...]:
    equity_units = {'open': '元', 'high': '元', 'low': '元', 'close': '元',
                    'volume': '手', 'amount': '元'}
    equity_null = {'ts_code': 0.0, 'open': 0.01, 'high': 0.01, 'low': 0.01,
                   'close': 0.01, 'volume': 0.02, 'amount': 0.02, 'date': 0.0}
    futures_units = {'open': '元', 'high': '元', 'low': '元', 'close': '元',
                     'settle': '元', 'vol': '手'}
    futures_null = {'ts_code': 0.0, 'trade_date': 0.0, 'open': 0.6,
                    'high': 0.6, 'low': 0.6, 'close': 0.6, 'vol': 0.05}
    quote_rules = tuple(
        SemanticRule(
            key=f'quotes_{kind}', label=f'{label}（语义）',
            pattern=quote_contract_pattern(kind),
            date_column=('trade_date' if kind == 'futures' else 'date'),
            units=(futures_units if kind == 'futures' else equity_units),
            max_null_ratio=(futures_null if kind == 'futures' else equity_null),
            update_frequency='daily', pit_usable=True,
            primary_key=(('ts_code', 'trade_date') if kind == 'futures'
                         else ('ts_code', 'date')),
            table_key=f'quotes_{kind}',
        )
        for kind, label in (('stock', 'A股日线'), ('fund', '基金日线'),
                            ('index', '指数日线'), ('futures', '期货日线')))
    financial_rules = tuple(
        SemanticRule(
            key=f'financials_{table}', label=f'财务{table}（语义）',
            pattern=f'meta/financials/{table}.parquet',
            date_column='end_date',
            units=dict.fromkeys(('revenue', 'operating_cost', 'gross_profit', 'selling_expense', 'admin_expense', 'finance_expense', 'operate_profit', 'net_profit', 'parent_net_profit', 'monetary_funds', 'accounts_receivable', 'inventory', 'total_assets', 'accounts_payable', 'advance_receipts', 'total_liab', 'net_cash_flow', 'operating_cf', 'investing_cf', 'financing_cf'), '元'),
            max_null_ratio={'ts_code': 0.0, 'end_date': 0.0, 'ann_date': 0.05},
            update_frequency='quarterly', pit_usable=True,
            primary_key=('ts_code', 'end_date', 'ann_date'),
            table_key=f'financials_{table}',
        )
        for table in ('income', 'balance', 'cashflow'))
    return quote_rules + financial_rules + (
        SemanticRule(
            key='valuation_daily', label='个股估值（语义）',
            pattern='meta/financials/valuation_daily.parquet',
            date_column='trade_date',
            units={'close': '元', 'pe': '倍', 'pe_static': '倍', 'pb': '倍',
                   'ps': '倍', 'dv_ratio': '%', 'total_mv': '元',
                   'circ_mv': '元'},
            max_null_ratio={'ts_code': 0.0, 'trade_date': 0.0, 'close': 0.02,
                            'pe': 0.35, 'total_mv': 0.02, 'circ_mv': 0.02},
            null_ratio_segments={'pb': {'<=2017': 1.0, '2018-2025': 0.02,
                                        '>=2026': 0.005}},
            update_frequency='daily', pit_usable=True,
            primary_key=('ts_code', 'trade_date'), table_key='valuation_daily',
        ),
        SemanticRule(
            key='st_daily', label='ST 日状态（语义）',
            pattern='meta/st/daily/st_daily_[0-9]*.parquet',
            date_column='trade_date',
            units={'trade_date': '日期', 'status': '枚举', 'source': '枚举'},
            max_null_ratio={'trade_date': 0.0, 'ts_code': 0.0, 'status': 0.0},
            update_frequency='daily', pit_usable=True,
            primary_key=('trade_date', 'ts_code'), table_key='st_daily',
        ),
        SemanticRule(
            key='st_intervals', label='ST 区间（语义）',
            pattern='meta/st/st_intervals.parquet', date_column='start_date',
            units={'start_date': '日期', 'end_date': '日期', 'flag': '枚举',
                   'precision': '枚举', 'is_open_ended': '布尔',
                   'fetched_at': '时间戳', 'raw_fetched_at': '时间戳'},
            max_null_ratio={'ts_code': 0.0, 'start_date': 0.0},
            update_frequency='daily', pit_usable=True,
            primary_key=('ts_code', 'start_date'),
            open_ended_sentinel='NULL', table_key='st_intervals',
        ),
        SemanticRule(
            key='margin_detail', label='两融明细（语义）',
            pattern='meta/margin_detail/margin_detail_[0-9]*.parquet',
            date_column='trade_date',
            units=dict.fromkeys(('rzye', 'rzmre', 'rzche', 'rqye', 'rqmcl', 'rqchl', 'rzrqye', 'rqyl'), '元'),
            max_null_ratio={'trade_date': 0.0, 'ts_code': 0.0},
            update_frequency='daily', pit_usable=True,
            primary_key=('trade_date', 'ts_code'), table_key='margin_detail',
        ),
        SemanticRule(
            key='implied_suspension', label='隐含停牌（语义）',
            pattern='meta/suspension/implied_suspension.parquet',
            date_column='trade_date',
            units={'trade_date': '日期', 'asset_class': '枚举',
                   'reason': '枚举', 'ohlc_flat': '布尔',
                   'in_existing_suspension': '布尔',
                   'conflicts_with_existing_suspension': '布尔',
                   'source': '枚举', 'detected_at': '时间戳'},
            max_null_ratio={'ts_code': 0.0, 'trade_date': 0.0},
            update_frequency='daily', pit_usable=True,
            primary_key=('ts_code', 'trade_date'),
            table_key='implied_suspension',
        ),
        SemanticRule(
            key='stock_dividend', label='个股分红（语义）',
            pattern='factors/stock_dividend.parquet', date_column='ex_date',
            units={'cash_div': '元/股', 'share_div': '股/股'},
            max_null_ratio={'ts_code': 0.0, 'ex_date': 0.35},
            update_frequency='daily', pit_usable=True,
            primary_key=('ts_code', 'ex_date', 'dividend_year', 'report_date',
                         'source'),
            table_key='stock_dividend',
        ),
        SemanticRule(
            key='index_weight_monthly', label='指数成分权重（语义）',
            pattern='meta/index_members/index_weight_monthly.parquet',
            date_column='trade_date', units={'weight': '%'},
            max_null_ratio={'index_code': 0.0, 'ts_code': 0.0,
                            'trade_date': 0.0, 'weight': 0.0},
            update_frequency='monthly', pit_usable=True,
            primary_key=('index_code', 'ts_code', 'trade_date'),
            table_key='index_weight_monthly',
        ),
        SemanticRule(
            key='state_vector_daily', label='状态向量（语义）',
            pattern='meta/state/state_vector_daily.parquet', date_column='date',
            units={
                # 口径以 tools/build_state_vector.py manifest.units 为准
                'val_earn_yield': '%', 'val_earn_yield_q': '%',
                'valuation_erp': 'pp', 'valuation_erp_q': '%',
                'sent_ff_turnover': '%', 'sent_ff_turnover_q': '%',
                'breadth_ma20': '%', 'breadth_ma20_q': '%',
                'lev_margin_buy_ratio': '%', 'lev_margin_buy_ratio_q': '%',
                'trend_er20': '小数', 'trend_er20_q': '%',
                'style_large_small_20d': 'pp', 'style_large_small_20d_q': '%',
                'sent_ff_coverage': '%', 'sent_ff_ffill_share': '%',
                'val_n_codes': '只', 'val_pe_coverage': '%', 'sent_n_codes': '只',
                'dims_available': '个', 'dims_q_available': '个',
                'val_earn_yield_unwinsor': '%',
                'valuation_erp_unwinsor': 'pp', 'quality_flags': '枚举'},
            max_null_ratio={'date': 0.0},
            update_frequency='daily', pit_usable=True,
            primary_key=('date',), table_key='state_vector_daily',
        ),
        SemanticRule(
            key='trading_calendar', label='交易日历（语义）',
            pattern='meta/trading_calendar/official_future.parquet',
            date_column='trade_date', units={'trade_date': '日期'},
            max_null_ratio={'trade_date': 0.0},
            update_frequency='daily', pit_usable=True,
            primary_key=('trade_date',), table_key='trading_calendar',
        ),
        # universe_layers 尚无 DatasetContract，只登记语义，标记为待补表契约。
        SemanticRule(
            key='universe_layers', label='L0-L5 分层（语义）',
            pattern='meta/universe/layers/l0_all_history.parquet',
            date_column='date', units={},
            max_null_ratio={'date': 0.0, 'ts_code': 0.0, 'in_layer': 0.0},
            update_frequency='weekly', pit_usable=True,
            primary_key=('date', 'ts_code'), table_key=None,
        ),
        SemanticRule(
            key='factor_panel', label='因子面板（语义）',
            pattern='factors/factor_panel.parquet', date_column='signal_date',
            units={'ts_code': '代码', 'signal_date': '日期',
                   'ep': '小数', 'bp': '小数', 'dy': '小数',
                   'b_ocf_ttm': '小数', 'roe_ttm': '小数', 'accruals': '小数',
                   'gross_margin': '%', 'ep_ind_pct': '分位（0–100）',
                   'equity_basis': '枚举', 'industry_l1': '枚举'},
            max_null_ratio={'signal_date': 0.0, 'ts_code': 0.0},
            update_frequency='daily', pit_usable=True,
            primary_key=('ts_code', 'signal_date'), table_key='factor_panel',
        ),
    )


#: 期货价格随品种采用不同报价单位（指数点/元每吨/元每克/…），单列无法填单一单位；
#: 逐品种映射见 config/futures_quote_units.json，此处只声明「随品种」并指向该文件。
_FUTURES_PRICE_UNIT = '随品种（见 config/futures_quote_units.json）'

#: 列级分段注记：同一列跨披露断点含义/单位变化时按列登记，机器可读（dict）。
#: northbound_daily 南向三列断点 2023-11-24，独立于北向 2024-08-19。
_COLUMN_NOTES: dict[str, dict[str, str]] = {
    'northbound_daily': {
        'ggt_ss': ('分段：<=2023-11-23 沪市港股通当日净买入（百万元，可正可负）；'
                   '>=2023-11-24 沪市港股通累计净买入（亿元，港元计价）。'
                   '跨断点禁止直接相减或比较。'),
        'ggt_sz': ('分段：<=2023-11-23 深市港股通当日净买入（百万元，可正可负）；'
                   '>=2023-11-24 深市港股通累计净买入（亿元，港元计价）。'
                   '跨断点禁止直接相减或比较。'),
        'south_money': ('分段：<=2023-11-23 南向当日净买入合计（百万元，=ggt_ss+ggt_sz）；'
                        '>=2023-11-24 南向累计净买入（亿元，港元计价，=ggt_ss+ggt_sz）。'
                        '跨断点禁止直接相减或比较；后段相邻两行差值才是当日净买入。'),
    },
}


def _round4_rules() -> tuple[SemanticRule, ...]:
    """剩余表语义声明：仅写入实测可确定的单位/空值/主键；推不出的列进 unit_unknown。"""
    contracts = {c.key: c for c in CONTRACTS}
    specs = (
        # key, units, null_limits, primary_key, pit, sentinel, unit_unknown
        ('limit_daily', {'prev_close': '元', 'limit_up_price': '元',
                         'limit_down_price': '元', 'limit_pct': '小数'},
         {'trade_date': 0.0, 'ts_code': 0.0, 'prev_close': 0.001,
          'limit_pct': 0.001, 'limit_up_price': 0.002,
          'limit_down_price': 0.002, 'touch_up': 0.002, 'touch_down': 0.002,
          'close_at_up': 0.002, 'close_at_down': 0.002, 'one_word_up': 0.002,
          'one_word_down': 0.002},
         ('trade_date', 'ts_code'), True, None, ()),
        ('limit_reconcile_daily',
         {'trade_date': '日期', 'limit_up_count': '家', 'new_up_count': '家',
          'b_up_count': '家', 'diff_up': '家', 'b_diff_up': '家',
          'limit_down_count': '家', 'new_down_count': '家',
          'b_down_count': '家', 'diff_down': '家', 'b_diff_down': '家'},
         {'trade_date': 0.0}, ('trade_date',), False, None, ()),
        ('macro_market_margin', {'fin_buy': '元', 'fin_balance': '元',
                                 'sec_sell_qty': '股', 'sec_qty': '股',
                                 'sec_balance': '元', 'total_balance': '元'},
         {'date': 0.0, 'market': 0.0}, ('date', 'market'), True, None, ()),
        ('st_coverage',
         {'coverage_start': '日期', 'coverage_end': '日期',
          'source': '枚举', 'fetched_at': '时间戳'},
         {'ts_code': 0.0, 'coverage_start': 0.0,
                             'coverage_end': 0.0}, ('ts_code',), True, None, ()),
        ('st_supplement_intervals',
         {'start_date': '日期', 'end_date': '日期', 'flag': '枚举',
          'precision': '枚举', 'is_open_ended': '布尔',
          'fetched_at': '时间戳'},
         {'ts_code': 0.0, 'start_date': 0.0,
                                         'end_date': 0.0},
         ('ts_code', 'start_date'), True, None, ()),
        ('st_supplement_coverage',
         {'coverage_start': '日期', 'coverage_end': '日期',
          'source': '枚举', 'fetched_at': '时间戳'},
         {'ts_code': 0.0, 'coverage_start': 0.0,
                                        'coverage_end': 0.0},
         ('ts_code',), True, None, ()),
        ('fund_dividend', {'cash_amount': '元/份'},
         {'ts_code': 0.0, 'ex_date': 0.0},
         ('ts_code', 'ex_date'), True, None, ()),
        ('events', {'report_period': '日期'},
         {'event_id': 0.0, 'ts_code': 0.0, 'ann_date': 0.0,
          'report_period': 1.0}, ('event_id',), True, None, ()),
        ('stock_shares', {'total_share': '股', 'float_share': '股',
                          'free_float_share': '股',
                          'free_float_share_filled': '股'},
         {'ts_code': 0.0, 'effective_date': 0.0, 'float_share': 0.057,
          'free_float_share': 0.164, 'free_float_share_filled': 0.15},
         ('ts_code', 'effective_date'), True, None, ()),
        ('suspension_daily',
         {'trade_date': '日期', 'asset_class': '枚举', 'market': '枚举',
          'is_suspended': '布尔', 'run_len': '交易日', 'run_pos': '交易日',
          'confidence': '枚举', 'source': '枚举', 'detected_at': '日期'},
         {'ts_code': 0.0, 'trade_date': 0.0},
         ('ts_code', 'trade_date'), True, None, ()),
        ('new_share', {'price': '元'}, {'ts_code': 0.0, 'ipo_date': 0.0,
                                        'issue_date': 0.002},
         ('ts_code',), True, None, ()),
        ('name_history',
         {'start_date': '日期', 'end_date': '日期', 'ann_date': '日期',
          'change_reason': '枚举', 'source': '枚举', 'fetched_at': '时间戳'},
         {'ts_code': 0.0, 'start_date': 0.0,
                              'end_date': 0.65, 'ann_date': 0.001},
         ('ts_code', 'start_date'), True, 'NULL', ()),
        ('fund_corporate_actions', {'prev_close': '元', 'close': '元',
                                    'gap': '小数', 'adj_prev': '倍',
                                    'adj_now': '倍'},
         {'ts_code': 0.0, 'date': 0.0}, ('ts_code', 'date'), True, None, ()),
        ('universe_exclusions', {'expected_rows': '股', 'actual_rows': '股',
                                 'missing_rows': '股'},
         {'ts_code': 0.0, 'asset_class': 0.0, 'reason_code': 0.0,
          'detected_at': 0.0, 'last_trade_date': 0.184},
         ('ts_code', 'asset_class', 'reason_code', 'last_trade_date'),
         False, None, ()),
        ('etf_pool', {'adv_20d': '元', 'adv_60d': '元', 'adv_120d': '元',
                      'adv_all': '元', 'amount_unit_ratio': '倍'},
         {'ts_code': 0.0, 'list_date': 0.0, 'delist_date': 1.0,
          'ca_last_date': 1.0}, ('ts_code',), False, None, ()),
        ('stock_basic',
         {'list_date': '日期', 'delist_date': '日期', 'status': '枚举',
          'exchange': '枚举', 'market': '枚举', 'board': '枚举',
          'delist_reason': '枚举', 'name_basis': '枚举',
          'list_date_basis': '枚举', 'delist_date_basis': '枚举',
          'date_precision': '枚举'},
         {'ts_code': 0.0, 'list_date': 0.0,
                             'delist_date': 1.0}, ('ts_code',), False, None, ()),
        ('cn_bond_index', {'value': '指数点'},
         {'date': 0.0, 'index_name': 0.0},
         ('date', 'index_name'), True, None, ()),
        ('cn_credit_yield_curve', {'tenor_years': '年', 'ytm_pct': '%'},
         {'date': 0.0, 'tenor': 0.0, 'curve': 0.0},
         ('date', 'tenor', 'curve'), True, None, ()),
        ('cn_treasury_yield_curve', {'tenor_years': '年', 'ytm_pct': '%'},
         {'date': 0.0, 'tenor': 0.0, 'curve': 0.0},
         ('date', 'tenor', 'curve'), True, None, ()),
        ('cn_treasury_yield_10y', {'y10': '%'}, {'date': 0.0},
         ('date',), True, None, ()),
        ('futures_continuous',
         {'volume': '手', 'oi': '手', 'ret': '小数',
          'close_raw': _FUTURES_PRICE_UNIT, 'settle_raw': _FUTURES_PRICE_UNIT,
          'close_adj': _FUTURES_PRICE_UNIT},
         {'variety': 0.0, 'trade_date': 0.0, 'ret': 0.001},
         ('variety', 'trade_date'), True, None, ()),
        ('futures_contracts', {'multiplier': '合约乘数'},
         {'ts_code': 0.0, 'list_date': 0.0, 'multiplier': 0.46},
         ('ts_code',), True, None, ()),
        ('futures_roll_events',
         {'from_oi': '手', 'to_oi': '手',
          'return_pct': '%', 'roll_gap_pct': '%',
          'from_close_prev_day': _FUTURES_PRICE_UNIT,
          'to_close': _FUTURES_PRICE_UNIT,
          'from_close_same_day': _FUTURES_PRICE_UNIT},
         {'variety': 0.0, 'trade_date': 0.0}, ('variety', 'trade_date'),
         True, None, ()),
        ('breadth_ma_daily', {'sample_size': '股', 'above_ma20': '股',
                              'above_ma60': '股', 'above_ma120': '股',
                              'pct_above_ma20': '%', 'pct_above_ma60': '%',
                              'pct_above_ma120': '%'},
         {'date': 0.0}, ('date',), True, None, ()),
        ('session_ledger',
         {'date': '日期', 'status': '枚举', 'kind': '枚举', 'source': '枚举',
          'effective_from': '日期', 'effective_to': '日期',
          'unresolved': '布尔', 'decided_at': '日期'},
         {'date': 0.0, 'status': 0.0, 'note': 1.0},
         ('date',), True, None, ()),
        ('index_valuation', {'pe': '倍', 'pe_ttm': '倍', 'pb': '倍',
                             'dividend_yield': '%', 'pe_cov': '小数'},
         {'index_code': 0.0, 'trade_date': 0.0},
         ('index_code', 'trade_date'), True, None, ()),
        ('etf_fee', {'mgmt_fee_pct': '%', 'custody_fee_pct': '%',
                     'sales_service_fee_pct': '%', 'burden_current_pct': '%',
                     'burden_segmented_pct': '%'},
         {'ts_code': 0.0, 'delist_date': 1.0, 'sales_service_fee_pct': 1.0,
          'sales_source': 1.0, 'missing_reason': 1.0,
          'fee_history_segments': 0.084, 'history_precision': 0.084,
          'mgmt_diff_pct': 0.047, 'custody_diff_pct': 0.047},
         ('ts_code',), False, None, ()),
        ('fund_share_change', {'share_ratio': '倍'},
         {'ts_code': 0.0, 'ex_date': 0.0}, ('ts_code', 'ex_date'),
         True, None, ()),
        ('fund_adj_factor', {'qfq_factor': '倍', 'hfq_factor': '倍'},
         {'ts_code': 0.0, 'trade_date': 0.0}, ('ts_code', 'trade_date'),
         True, None, ()),
        ('fund_basic',
         {'id': '序号', 'list_date': '日期', 'delist_date': '日期',
          'status': '枚举', 'fund_type': '枚举', 'market': '枚举',
          'is_tradable': '布尔', 'tradable_reason': '枚举', 'source': '枚举',
          'created_at': '时间戳', 'updated_at': '时间戳'},
         {'ts_code': 0.0, 'delist_date': 1.0,
                            'tradable_reason': 1.0},
         ('ts_code',), False, None, ()),
        ('st_namechange_intervals_tushare',
         {'st_flag': '布尔', 'start_date': '日期', 'end_date': '日期',
          'st_type': '枚举', 'source': '枚举'},
         {'ts_code': 0.0, 'start_date': 0.0, 'end_date': 0.2},
         ('ts_code', 'start_date'), True, 'NULL', ()),
        ('st_daily_intervals',
         {'start_date': '日期', 'end_date': '日期', 'ann_date': '日期',
          'flag': '枚举', 'source': '枚举'},
         {'ts_code': 0.0, 'start_date': 0.0, 'name': 0.22, 'end_date': 0.57,
          'ann_date': 0.22, 'flag': 1.0},
         ('ts_code', 'start_date', 'name', 'end_date', 'source'),
         True, 'NULL', ()),
        # 第六批：外部可补数据（Tushare 实测，2026-12-15）
        ('etf_share_daily',
         {'trade_date': '日期', 'fd_share': '份', 'fund_type': '枚举',
          'market': '枚举', 'source': '枚举'},
         {'ts_code': 0.0, 'trade_date': 0.0, 'fd_share': 0.02},
         ('ts_code', 'trade_date'), True, None, ()),
        ('index_valuation_daily',
         {'trade_date': '日期', 'pe': '倍', 'pe_ttm': '倍', 'pb': '倍',
          'source': '枚举'},
         {'index_code': 0.0, 'trade_date': 0.0, 'pe': 0.15, 'pe_ttm': 0.15,
          'pb': 0.05},
         ('index_code', 'trade_date'), True, None, ()),
        ('stock_moneyflow_daily',
         {'trade_date': '日期', 'net_mf_amount': '万元', 'net_mf_vol': '手',
          **dict.fromkeys(('buy_sm_amount', 'sell_sm_amount', 'buy_md_amount',
                           'sell_md_amount', 'buy_lg_amount', 'sell_lg_amount',
                           'buy_elg_amount', 'sell_elg_amount'), '万元'),
          'source': '枚举'},
         {'ts_code': 0.0, 'trade_date': 0.0},
         ('ts_code', 'trade_date'), True, None, ()),
        ('northbound_daily',
         {'trade_date': '日期', 'hgt': '百万元', 'sgt': '百万元',
          'north_money': '百万元',
          # 南向三列 2023-11-24 分段：前段当日净买入（百万元），后段累计净买入（亿元）
          'ggt_ss': '百万元(<=2023-11-23) / 亿元(>=2023-11-24)',
          'ggt_sz': '百万元(<=2023-11-23) / 亿元(>=2023-11-24)',
          'south_money': '百万元(<=2023-11-23) / 亿元(>=2023-11-24)',
          'source': '枚举'},
         {'trade_date': 0.0},
         ('trade_date',), True, None, ()),
    )
    out = []
    for key, units, nulls, pk, pit, sentinel, unknown in specs:
        c = contracts[key]
        out.append(SemanticRule(
            key=key, label=f'{c.label}（语义）', pattern=c.pattern,
            date_column=c.date_column, units=dict(units),
            max_null_ratio=dict(nulls), update_frequency=c.update_frequency,
            pit_usable=pit, primary_key=pk, open_ended_sentinel=sentinel,
            table_key=key, declared=True, unit_unknown=tuple(unknown),
            column_notes=dict(_COLUMN_NOTES[key]) if key in _COLUMN_NOTES else None))
    return tuple(out)


SEMANTIC_RULES: dict[str, SemanticRule] = {
    r.key: r for r in (*_semantic_rules(), *_round4_rules())}


def _apply_semantic_rules(contracts: tuple[DatasetContract, ...]
                          ) -> tuple[DatasetContract, ...]:
    """把语义规则合并进表级契约（未登记的列保持 None = 未声明）。"""
    patched: list[DatasetContract] = []
    for contract in contracts:
        rule = SEMANTIC_RULES.get(contract.key)
        if rule is None or not rule.declared:
            patched.append(contract)
            continue
        patched.append(replace(
            contract,
            units=dict(rule.units),
            max_null_ratio=dict(rule.max_null_ratio),
            null_ratio_segments=(dict(rule.null_ratio_segments)
                                 if rule.null_ratio_segments else None),
            unit_unknown=tuple(rule.unit_unknown),
            column_notes=(dict(rule.column_notes) if rule.column_notes else None),
            open_ended_sentinel=rule.open_ended_sentinel,
            pit_usable=rule.pit_usable,
        ))
    return tuple(patched)


CONTRACTS = _apply_semantic_rules(CONTRACTS)
_BY_KEY = {c.key: c for c in CONTRACTS}


def semantic_inventory() -> dict[str, Any]:
    """语义契约覆盖清单：已声明 / 未声明 / 仅有语义无表契约。"""
    declared = sorted(r.key for r in SEMANTIC_RULES.values() if r.declared)
    undeclared = sorted(c.key for c in CONTRACTS
                        if c.key not in SEMANTIC_RULES)
    without_contract = sorted(r.key for r in SEMANTIC_RULES.values()
                              if r.table_key is None)
    unknown = {k: list(r.unit_unknown) for k, r in SEMANTIC_RULES.items()
               if r.unit_unknown}
    return {'declared': declared, 'undeclared': undeclared,
            'semantic_only': without_contract, 'unit_unknown': unknown,
            'total': len(CONTRACTS)}


def _incremental_files(rule: SemanticRule, root: Path) -> list[Path]:
    """只取增量分区：分片表取最新 mtime 的一份，分区/单文件表取最新一期。"""
    kind = QUOTE_CONTRACT_KINDS.get(rule.key)
    pattern = rule.pattern if kind is None else quote_contract_pattern(kind, root)
    files = sorted(root.glob(pattern))
    if kind is not None:
        # 行情分片的 glob 落空 / 数量塌陷即硬失败（不返回空清单）：增量校验是
        # 入库准入的读点，深度写错时上层原本会拿到「无文件」把「读不到」当
        # 「没有数据」。下限取 kind 级文件数（QUOTE_MIN_SYMBOLS：stock 3500 /
        # index 800 / fund 1500 / futures 600）——单件分片是一只标的的完整日线
        # （日均 2000+ 行），文件数下限同时就是行数下限的代理。
        files = require_quote_count(files, kind, f'{rule.key} 增量分区 {pattern}')
    if not files:
        return []
    if '*/*.parquet' in pattern:
        return [max(files, key=lambda p: p.stat().st_mtime)]
    return [max(files, key=lambda p: p.name)]


_UNIT_COLUMNS = ('元', '千元', '万元', '亿元', '手', '股', '倍', '%')


def validate_semantics_incremental(  # noqa: C901 - 历史契约校验分支，拆分需单独成单
    key: str, root: Path | str | None = None,
) -> dict[str, Any]:
    """对单表最新增量分区校验空值比例与单位量级（不重扫历史）。"""
    rule = SEMANTIC_RULES.get(key)
    if rule is None:
        raise KeyError(f'未登记语义契约: {key!r}')
    base = Path(root) if root is not None else default_store_root()
    files = _incremental_files(rule, base)
    findings: list[dict[str, Any]] = []
    if not files:
        return {'key': key, 'files': [], 'rows': 0, 'errors': 0,
                'warnings': 0,
                'findings': [{'kind': 'missing', 'severity': 'warning',
                              'message': f'未找到增量分区：{rule.pattern}'}]}
    path = files[0]
    schema = pl.read_parquet_schema(path)
    rows = int(pl.scan_parquet(path).select(pl.len()).collect().item())
    if rows == 0:
        # 增量分区存在但 0 行：结构性上不该为 0，判 error 而不是空值率 0（准入不得放行）
        findings.append({'kind': 'empty', 'severity': 'error',
                         'message': f'增量分区 {path.name} 存在但 0 行（预期非零），'
                                    '不判空值率与量级'})
        return {'key': key, 'files': [p.as_posix() for p in files], 'rows': 0,
                'errors': sum(f['severity'] == 'error' for f in findings),
                'warnings': 0, 'findings': findings}

    checked = [c for c in rule.max_null_ratio if c in schema]
    if checked:
        frame = pl.read_parquet(path, columns=checked)
        total = frame.height
        for column, limit in rule.max_null_ratio.items():
            if column not in frame.columns:
                findings.append({'kind': 'missing_column', 'column': column,
                                 'severity': 'error',
                                 'message': f'契约声明的列 {column} 不存在'})
                continue
            ratio = frame[column].null_count() / total
            if ratio > limit:
                severity = 'error' if ratio > max(limit * 3, limit + 0.2) else 'warning'
                findings.append({
                    'kind': 'null_ratio', 'column': column,
                    'ratio': round(ratio, 6), 'limit': limit,
                    'severity': severity,
                    'message': f'{column} 空值率 {ratio:.4f} > {limit:.4f}'})

    for column, unit in rule.units.items():
        if unit not in _UNIT_COLUMNS or column not in schema:
            continue
        dtype = str(schema[column])
        if dtype not in ('Float32', 'Float64', 'Int32', 'Int64'):
            continue
        series = pl.read_parquet(path, columns=[column])[column].drop_nulls()
        if series.is_empty():
            findings.append({'kind': 'unit_magnitude', 'column': column,
                             'severity': 'warning',
                             'message': f'{column}（{unit}）全为空，无法校验量级'})
            continue
        median_raw = series.abs().median()
        median = float(median_raw) if isinstance(median_raw, (int, float)) else 0.0
        if median == 0.0:
            findings.append({'kind': 'unit_magnitude', 'column': column,
                             'severity': 'warning',
                             'message': f'{column}（{unit}）中位数恒为 0'})
        elif median < 1e-6:
            findings.append({'kind': 'unit_magnitude', 'column': column,
                             'severity': 'warning',
                             'message': f'{column}（{unit}）中位数量级异常小：{median:.3e}'})

    seg_cols = {c: s for c, s in (rule.null_ratio_segments or {}).items()
                if c in schema}
    if seg_cols and rule.date_column in schema:
        seg_frame = pl.read_parquet(
            path, columns=[rule.date_column, *seg_cols])
        years = seg_frame[rule.date_column].cast(pl.Date).dt.year()
        masks = {'<=2017': years <= 2017,
                 '2018-2025': (years >= 2018) & (years <= 2025),
                 '>=2026': years >= 2026}
        for column, segments in seg_cols.items():
            for segment, limit in segments.items():
                sub = seg_frame.filter(masks[segment])
                if sub.is_empty():
                    continue
                ratio = sub[column].null_count() / sub.height
                if ratio > limit:
                    severity = ('error' if ratio > max(limit * 3, limit + 0.2)
                                else 'warning')
                    findings.append({
                        'kind': 'null_ratio_segment', 'column': column,
                        'segment': segment, 'ratio': round(ratio, 6),
                        'limit': limit, 'severity': severity,
                        'message': (f'{column}[{segment}] 空值率 {ratio:.4f} '
                                    f'> {limit:.4f}')})

    return {'key': key, 'files': [p.as_posix() for p in files], 'rows': rows,
            'errors': sum(f['severity'] == 'error' for f in findings),
            'warnings': sum(f['severity'] == 'warning' for f in findings),
            'findings': findings}

#: 扩展位：后续要纳管的数据集（按同样字段补一条即可），当前不参与校验。
EXTENSION_SLOTS: tuple[str, ...] = (
    'industry_pit_sw（行业 PIT 区间表，已有 extended_contracts 覆盖）',
    'index_membership（指数成分进出区间）',
    'suspension（停复牌日表）',
    'stock_adj_factor（因子快照）',
)


def contract_for_key(key: str) -> DatasetContract:
    contract = _BY_KEY.get(key)
    if contract is None:
        raise KeyError(f'未注册的数据集契约: {key!r}；可用: {sorted(_BY_KEY)}')
    return contract


def contract_keys() -> list[str]:
    return list(_BY_KEY)


def contract_for_path(path: Path | str, root: Path | str | None = None) -> DatasetContract | None:
    """按产物路径反查契约（写入侧闸门用）；不在注册表内返回 None。"""
    base = Path(root) if root is not None else default_store_root()
    try:
        rel = Path(path).resolve().relative_to(base.resolve())
    except (ValueError, OSError):
        rel = Path(path)
    text = PurePosixPath(str(rel).replace('\\', '/')).as_posix()
    for contract in CONTRACTS:
        if fnmatch.fnmatch(text, contract.pattern):
            return contract
    return None


def write_dataset_at(
    frame: pl.DataFrame,
    path: Path | str,
    *,
    root: Path | str | None = None,
    writer: str | None = None,
    sort_by: str | None = None,
    allow_extra_columns: bool | None = None,
) -> dict[str, Any]:
    """按目标路径反查契约并受控写入；路径不在注册表内即拒绝（防新增裸写）。"""
    base = Path(root) if root is not None else default_store_root()
    target = Path(path)
    contract = contract_for_path(target, base)
    if contract is None:
        raise ContractViolation(f'{target} 未匹配任何数据集契约，拒绝写入')
    try:
        rel = target.resolve().relative_to(base.resolve()).as_posix()
    except (ValueError, OSError) as exc:
        raise ContractViolation(f'{target} 不在列存根 {base} 之下，拒绝写入') from exc
    return write_dataset(contract.key, frame, rel_path=rel, root=base,
                         writer=writer, sort_by=sort_by,
                         allow_extra_columns=allow_extra_columns)


def resolve_files(contract: DatasetContract, root: Path | str | None = None) -> list[Path]:
    """按契约枚举磁盘文件；行情分片的 glob 深度按 ``root`` 的布局开关重算。"""
    base = Path(root) if root is not None else default_store_root()
    kind = QUOTE_CONTRACT_KINDS.get(contract.key)
    pattern = contract.pattern if kind is None else quote_contract_pattern(kind, base)
    return sorted(base.glob(pattern))


def _schema_map(frame_or_schema: Any) -> dict[str, str]:
    if isinstance(frame_or_schema, dict):
        return {str(k): str(v) for k, v in frame_or_schema.items()}
    if isinstance(frame_or_schema, (pl.DataFrame, pl.LazyFrame)):
        schema = (frame_or_schema.collect_schema()
                  if isinstance(frame_or_schema, pl.LazyFrame) else frame_or_schema.schema)
        return {str(k): str(v) for k, v in schema.items()}
    return {str(k): str(v) for k, v in frame_or_schema.items()}


def validate_schema(contract: DatasetContract, schema: Any, *,
                    allow_extra_columns: bool | None = None) -> None:
    """校验列集合 / 列序 / dtype；不读数据。"""
    actual = _schema_map(schema)
    allow_extra = (contract.allow_extra_columns if allow_extra_columns is None
                   else allow_extra_columns)
    expected = contract.columns
    missing = [c for c in expected if c not in actual]
    extra = [c for c in actual if c not in expected]
    problems: list[str] = []
    if missing:
        problems.append(f'缺列 {missing}')
    if extra and contract.strict and not allow_extra:
        problems.append(f'多列 {extra}（确需额外列的场合显式 allow_extra_columns=True）')
    if contract.strict:
        ordered = tuple(c for c in actual if c in expected)
        if ordered != expected:
            problems.append(f'列顺序不符：期望 {list(expected)}，实际 {list(ordered)}')
    for column, want in contract.dtypes.items():
        got = actual.get(column)
        if got is not None and got != want:
            problems.append(f'{column} dtype 期望 {want}，实际 {got}')
    if problems:
        raise ContractViolation(
            f'{contract.key}（{contract.label}）schema 不符合契约：' + '；'.join(problems))


def validate_frame(contract: DatasetContract, frame: pl.DataFrame, *,
                   allow_extra_columns: bool | None = None) -> None:
    """写入前完整校验：schema + 日期列类型 + 关键列空值。"""
    if frame.is_empty():
        raise ContractViolation(f'{contract.key} 拒绝写入空表（空表不产生登记项）')
    validate_schema(contract, frame, allow_extra_columns=allow_extra_columns)
    if contract.date_column not in frame.columns:
        raise ContractViolation(f'{contract.key} 缺日期列 {contract.date_column!r}')
    actual_dtype = str(frame.schema[contract.date_column])
    # 期货沿用交易所原生列名，日期列声明为 String（见 quote_schema），此处放行
    if actual_dtype != 'Date' and contract.dtypes.get(contract.date_column) != 'String':
        raise ContractViolation(
            f'{contract.key} 日期列 {contract.date_column!r} 必须为 Date，'
            f'实际 {actual_dtype}')
    nulls = frame.select(
        [pl.col(c).null_count().alias(c) for c in contract.non_nullable]).row(0, named=True)
    bad = {c: n for c, n in nulls.items() if n}
    if bad:
        raise ContractViolation(f'{contract.key} 关键列存在空值：{bad}')


def _iso(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return str(value)[:10]


def _read_json(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {}
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return {}
    return payload if isinstance(payload, dict) else {}


def _update_ledger(root: Path, registration: dict[str, Any]) -> Path:
    """把登记项写入 ``meta/registry/auto_register.json``（原子替换）。

    读改写全程持进程间互斥（``interprocess_lock``）：日更并行段里两个步骤同时
    写这张全局台账时，无锁的读改后会互相整段覆盖（丢更新）。
    """
    path = root / LEDGER_REL_PATH
    path.parent.mkdir(parents=True, exist_ok=True)
    with interprocess_lock(path):
        payload = _read_json(path) or {'version': 1, 'datasets': {}}
        datasets = payload.setdefault('datasets', {})
        key = registration['dataset']
        entry = datasets.setdefault(key, {})
        if registration['partition'] == 'shard':
            # 分片逐文件明细交给 meta/daily_index.parquet，ledger 只留最近一次写入
            entry['last_write'] = registration
            entry['shards_touched'] = int(entry.get('shards_touched', 0)) + 1
        else:
            entry.setdefault('entries', {})[registration['path']] = registration
            entry['last_write'] = registration
        entry['updated_at'] = registration['registered_at']
        payload['updated_at'] = registration['registered_at']
        write_text_atomic(json.dumps(payload, ensure_ascii=False, indent=2), path)
    return path


def _patch_dataset_manifest(root: Path, contract: DatasetContract,
                            rel_path: str, registration: dict[str, Any]) -> bool:
    """补丁本目录 ``manifest.json`` 中对应条目的 rows/bytes/sha256/date_range。"""
    if contract.partition == 'shard' or not contract.manifest:
        return False
    manifest_path = root / contract.manifest
    with interprocess_lock(manifest_path):
        payload = _read_json(manifest_path)
        entries = payload.get('files')
        if not isinstance(entries, list):
            return False
        changed = False
        for item in entries:
            if not isinstance(item, dict):
                continue
            item_path = str(item.get('path') or '').replace('\\', '/')
            if item_path != rel_path and not item_path.endswith(rel_path):
                continue
            item['rows'] = registration['rows']
            item['bytes'] = registration['bytes']
            item['sha256'] = registration['sha256']
            if registration.get('max_date'):
                item['date_range'] = [registration.get('min_date'), registration['max_date']]
            changed = True
        if changed:
            payload['generated_at'] = registration['registered_at']
            write_text_atomic(
                json.dumps(payload, ensure_ascii=False, indent=2), manifest_path)
    return changed


def write_dataset(
    key: str,
    frame: pl.DataFrame,
    *,
    rel_path: str | None = None,
    root: Path | str | None = None,
    allow_extra_columns: bool | None = None,
    writer: str | None = None,
    sort_by: str | None = None,
) -> dict[str, Any]:
    """受控写入：契约校验 → 原子落盘 → 自动登记。

    ``rel_path`` 缺省时仅对 ``single`` 分区可用（直接取契约路径）；分片/月度
    分区必须显式给出相对列存根的目标路径，且必须匹配契约 glob。
    """
    contract = contract_for_key(key)
    base = Path(root) if root is not None else default_store_root()
    context = check_write_context(contract.key, base)
    if rel_path is None:
        if contract.partition != 'single':
            raise ContractViolation(
                f'{contract.key} 是 {contract.partition} 分区，必须显式给 rel_path')
        rel_path = contract.pattern
    rel_posix = PurePosixPath(str(rel_path).replace('\\', '/')).as_posix()
    if not fnmatch.fnmatch(rel_posix, contract.pattern):
        raise ContractViolation(
            f'{rel_path} 不属于 {contract.key} 的路径约定 {contract.pattern}')

    validate_frame(contract, frame, allow_extra_columns=allow_extra_columns)
    target = base / rel_posix
    if sort_by and sort_by in frame.columns:
        frame = frame.sort(sort_by)
    write_parquet_atomic(
        frame, target, compression='zstd', compression_level=3, statistics=True,
        allow_extra_columns=bool(
            contract.allow_extra_columns if allow_extra_columns is None
            else allow_extra_columns))

    registration = {
        'dataset': contract.key,
        'label': contract.label,
        'partition': contract.partition,
        'path': rel_posix,
        'rows': frame.height,
        'bytes': target.stat().st_size,
        'sha256': sha256_file(target),
        'min_date': _iso(frame[contract.date_column].min()),
        'max_date': _iso(frame[contract.date_column].max()),
        'columns': list(frame.columns),
        'writer': writer or 'unknown',
        'write_mode': context['mode'],
        'run_id': context.get('run_id'),
        'run_steps': context.get('steps'),
        'writer_pid': os.getpid(),
        'standalone_reason': context.get('standalone_reason'),
        'registered_at': datetime.now().isoformat(timespec='seconds'),
    }
    ledger = _update_ledger(base, registration)
    patched = _patch_dataset_manifest(base, contract, rel_posix, registration)
    registration['ledger'] = str(ledger.relative_to(base)).replace('\\', '/')
    registration['manifest_patched'] = patched
    logger.info(
        f'[contracts] {contract.key} 写入 {rel_posix}：{registration["rows"]:,} 行，'
        f'max_date={registration["max_date"]}，已登记 ledger'
        f'{" + manifest" if patched else ""}')
    return registration


def register_dataset(
    key: str,
    *,
    rel_path: str | None = None,
    root: Path | str | None = None,
    writer: str = 'unknown',
    write_mode: str = 'backfill',
    evidence: str = 'disk_scan',
) -> dict[str, Any]:
    """只登记不写数据：按磁盘实测补登 ledger（历史回填 / 自建原子写入后补登）。

    与 :func:`write_dataset` 的区别是不落盘 parquet；``rows / min_date / max_date``
    一律来自 parquet 实测，``sha256 / bytes`` 仅单文件表给出（分片真值由
    ``meta/daily_index.parquet`` 承担）。
    """
    contract = contract_for_key(key)
    base = Path(root) if root is not None else default_store_root()
    if rel_path is None:
        if contract.partition == 'single':
            rel_path = contract.pattern
        else:
            # 分片/月度表补登：取首个实存文件代表该数据集，聚合行数仍按全量实测
            existing = resolve_files(contract, base)
            if not existing:
                raise ContractViolation(f'{contract.key} 磁盘上无文件：{contract.pattern}')
            rel_path = existing[0].relative_to(base).as_posix()
    rel_posix = PurePosixPath(str(rel_path).replace('\\', '/')).as_posix()
    if not fnmatch.fnmatch(rel_posix, contract.pattern):
        raise ContractViolation(
            f'{rel_path} 不属于 {contract.key} 的路径约定 {contract.pattern}')
    files = resolve_files(contract, base)
    if not files:
        raise ContractViolation(f'{contract.key} 磁盘上无文件：{contract.pattern}')

    stats = pl.scan_parquet([str(p) for p in files]).select(
        pl.len().alias('rows'),
        pl.col(contract.date_column).min().alias('min_date'),
        pl.col(contract.date_column).max().alias('max_date'),
    ).collect().row(0, named=True)
    single = base / rel_posix
    single_cols = list(pl.read_parquet_schema(single).keys()) if single.is_file() else None
    registration = {
        'dataset': contract.key,
        'label': contract.label,
        'partition': contract.partition,
        'path': rel_posix,
        'rows': int(stats['rows']),
        'bytes': single.stat().st_size if single.is_file() else None,
        'sha256': sha256_file(single) if single.is_file() else None,
        'min_date': _iso(stats['min_date']),
        'max_date': _iso(stats['max_date']),
        'columns': single_cols,
        'writer': writer,
        'write_mode': write_mode,
        'evidence': evidence,
        'registered_at': datetime.now().isoformat(timespec='seconds'),
    }
    ledger = _update_ledger(base, registration)
    registration['ledger'] = str(ledger.relative_to(base)).replace('\\', '/')
    logger.info(
        f'[contracts] {contract.key} 补登 ledger：{registration["rows"]:,} 行，'
        f'max_date={registration["max_date"]}')
    return registration


def registration_summary(root: Path | str | None = None) -> dict[str, Any]:
    """ledger 现状（体检与排障用）。"""
    base = Path(root) if root is not None else default_store_root()
    payload = _read_json(base / LEDGER_REL_PATH)
    return payload or {'version': 1, 'datasets': {}}


def datasets_by_category() -> dict[str, list[str]]:
    out: dict[str, list[str]] = {}
    for contract in CONTRACTS:
        out.setdefault(contract.category, []).append(contract.key)
    return out


def iter_contracts(keys: Iterable[str] | None = None) -> list[DatasetContract]:
    if keys is None:
        return list(CONTRACTS)
    return [contract_for_key(key) for key in keys]
