"""日更门禁与体检步骤（M5 搬迁）。

M5 纯搬迁自 ``tools/daily_update.py``（2027-01-02）：gates 段 24 个函数与
``DEFAULT_DIVIDEND_MONTHLY_DAYS`` 常量逐字搬来——判据、阈值、文案、退出码与
子进程参数一字未改。``STEP_PLAN`` 顺序、``runners`` 派发表与 CLI 未动。

边界：本模块只持有 gates 步骤实现，判据仍在主文件单点定义、按名转发不复制第二份——
``ROOT`` / ``QUALITY_GATE_REPORTS`` / ``CALENDAR_COVERAGE_GAPS_REL`` 是主文件里
``__file__`` / ``ROOT`` 派生的路径常量，直接搬会让落点错位，故用 :class:`_PathRef`
延迟解析（取值时才向主文件要，``du.`` 替身因此依旧生效）；``_skip`` / ``_tool`` /
``_run_module`` / ``_append_console`` / ``_log_event`` / ``_dividend_monthly_states``
同理按调用时转发。
"""

from __future__ import annotations

import argparse
import io
import json
import os
import shutil
import subprocess
import sys
import time
from contextlib import redirect_stdout
from datetime import date, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from loguru import logger

from tools.daily.runtime import WARNING_TAG

if TYPE_CHECKING:  # pragma: no cover - 只供类型标注（避免与主文件循环导入）
    from tools.daily_update import _Plan


def _main_module() -> Any:
    """主文件模块（按调用时取）：路径常量与跨段函数仍是它的单点定义。"""
    import tools.daily_update as main  # noqa: PLC0415 - 反向引用，避免循环导入

    return main


class _PathRef:
    """主文件路径常量的延迟引用：函数体保留原名写法，取值时才解析。

    直接搬一份 ``ROOT`` 会让 ``__file__`` 深度变化（落点跑到 ``tools/``），
    也会让测试替身 ``du.ROOT`` 失效，故按名转发；``/``、``str()``、``format()``
    与属性调用（``.exists()`` 等）均转发到主文件的实际对象。
    """

    def __init__(self, name: str) -> None:
        self._name = name

    def _target(self) -> Path:
        return getattr(_main_module(), self._name)

    def __truediv__(self, other: object) -> Path:
        return self._target() / other  # type: ignore[operator]

    def __rtruediv__(self, other: object) -> Path:
        return other / self._target()  # type: ignore[operator]

    def __getattr__(self, item: str) -> Any:
        return getattr(self._target(), item)

    def __fspath__(self) -> str:
        return str(self._target())

    def __str__(self) -> str:
        return str(self._target())

    def __repr__(self) -> str:
        return f"_PathRef({self._name!r})"

    def __eq__(self, other: object) -> bool:
        return self._target() == other

    def __hash__(self) -> int:
        return hash(self._target())


#: 数据仓根（``tools/daily_update.ROOT`` 的延迟引用）。
ROOT = _PathRef("ROOT")
#: 质量门禁报告落点（主文件单点定义）。
QUALITY_GATE_REPORTS = _PathRef("QUALITY_GATE_REPORTS")
#: 官方交易日历缺口登记表（主文件单点定义）。
CALENDAR_COVERAGE_GAPS_REL = _PathRef("CALENDAR_COVERAGE_GAPS_REL")


def _skip(*args: Any, **kwargs: Any) -> Any:
    """未执行步骤标记（``SKIP_TAG`` 与记账口径留主文件）。"""
    return _main_module()._skip(*args, **kwargs)


def _tool(*args: Any, **kwargs: Any) -> Any:
    """工具脚本路径解析（``tools/`` 根留主文件）。"""
    return _main_module()._tool(*args, **kwargs)


def _run_module(*args: Any, **kwargs: Any) -> Any:
    """模块式入口执行（超时与日志口径留主文件）。"""
    return _main_module()._run_module(*args, **kwargs)


def _append_console(*args: Any, **kwargs: Any) -> Any:
    """控制台日志追加（落点 ``CONSOLE_LOG_DIR`` 留主文件）。"""
    return _main_module()._append_console(*args, **kwargs)


def _log_event(*args: Any, **kwargs: Any) -> Any:
    """事件写进主文件统一 JSONL（``DAILY_LOG`` 单点定义）。"""
    return _main_module()._log_event(*args, **kwargs)


def _dividend_monthly_states(*args: Any, **kwargs: Any) -> Any:
    """分红月更断点状态（读写口径留主文件）。"""
    return _main_module()._dividend_monthly_states(*args, **kwargs)


DEFAULT_DIVIDEND_MONTHLY_DAYS = 28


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


def _dividend_monthly_lag_warning(threshold: int) -> str | None:
    """月度分红滞后告警行（走已有 warning 通道，不计 error、不改退出码）。"""
    last, age = _dividend_monthly_lag()
    if age is None or threshold <= 0 or age <= threshold:
        return None
    return (f'[WARNING] dividend_monthly（月度分红全量）· stale_state：'
            f'上次成功 {last}，距今 {age} 天（阈值 {threshold} 天）')


def _step_clean_set(plan: _Plan) -> tuple[bool, str]:
    code = _run_module(
        [sys.executable, '-m', 'src.data.quality.clean_set', 'build',
         '--as-of', plan.latest.isoformat(), '--root', str(plan.root)], '洁净集快照')
    return code == 0, f'as_of {plan.latest} | rc={code}'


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
    l0_items, l0_error = _main_module()._l0_gate_items(plan, out_dir / 'l0')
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
