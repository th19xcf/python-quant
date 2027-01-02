"""日更跨段共用壳（M11 搬迁）。

M11 纯搬迁自 ``tools/daily_update.py``（2027-01-02）：M10 归属表判为「跨段
共用」且未被测试打桩的 7 个壳逐字搬来——``_daily_index_end`` /
``_append_console`` / ``_skip`` / ``_quote_sidecar_ledger_only`` /
``_register_periodic_outputs`` / ``_tool`` / ``_read_log_tail``。主文件保留再
导出，``du.<符号>`` 可见性与搬迁前一致；``STEP_PLAN``、``runners`` 键集合与
顺序未动。

边界：主文件仍是 ``DAILY_LOG`` / 周期输出登记表 / ``_console_log_path`` 与
``logger`` 的单点定义，本模块用 :class:`_PathRef` / :class:`_SymbolRef` 按调用
时转发（取值时才向主文件要，``du.`` 替身因此照旧生效）。被测试打桩的跨段壳
（``_log_event`` / ``_weekly_mark`` / ``_period_gate`` / ``_dividend_monthly_states``
/ ``_run_module`` / ``_pid_alive``）与 dry-run 打印链（``_print_dry_plan`` /
``_skip_note``）仍留主文件：前者是 ``monkeypatch.setattr(du, ...)`` 的目标，后者
串起十几个步骤级跳过文案与 3 个打桩门控，搬走只会多出十几层转发。
"""

from __future__ import annotations

import json
from datetime import date, datetime
from pathlib import Path
from typing import Any, Sequence

import polars as pl

from tools.daily.plan import _Plan
from tools.daily.runtime import SKIP_TAG
from tools.daily.steps_gates import _PathRef
from tools.daily.steps_quotes import _to_date


def _main_module() -> Any:
    """主文件模块（按调用时取）：路径常量与跨段函数仍是它的单点定义。"""
    import tools.daily_update as main  # noqa: PLC0415 - 反向引用，避免循环导入

    return main


class _SymbolRef(_PathRef):
    """主文件符号的延迟引用：属性访问、调用与 ``in`` 都按调用时转发。"""

    __slots__ = ()

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        return self._target()(*args, **kwargs)

    def __contains__(self, item: object) -> bool:
        return item in self._target()

    def __iter__(self) -> Any:
        return iter(self._target())

    def __len__(self) -> int:
        return len(self._target())


#: 主文件 ``logger``（测试打桩目标），按调用时转发。
logger = _SymbolRef("logger")
#: 主文件路径常量 ``du.DAILY_LOG``，只读转发。
DAILY_LOG = _PathRef("DAILY_LOG")
#: 主文件周期输出登记表（``du.STEP_PERIODIC_OUTPUTS``），只读转发。
STEP_PERIODIC_OUTPUTS = _SymbolRef("STEP_PERIODIC_OUTPUTS")
#: 主文件周期必写清单（``du.PERIODIC_MUST_WRITE``），只读转发。
PERIODIC_MUST_WRITE = _SymbolRef("PERIODIC_MUST_WRITE")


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


def _console_log_path(*args: Any, **kwargs: Any) -> Any:
    """按调用时转发主文件的 ``_console_log_path``（``du.`` 打桩目标，仍留主文件）。"""
    return _main_module()._console_log_path(*args, **kwargs)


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


def _skip(detail: str) -> tuple[bool, str]:
    """步骤本轮未执行（跳过/未允许联网/未到期/已对齐）但仍不算故障。"""
    return True, f'{SKIP_TAG}{detail}'


def _quote_sidecar_ledger_only() -> bool:
    """行情逐件侧车是否停写。

    开关 ``QUANT_QUOTES_SIDECAR_MODE`` 缺省 ``sidecar``＝照旧写逐件侧车（读侧
    仍读它，今天不写会让新日期缺侧车）；``ledger``＝停写逐件侧车、只写 kind
    级台账，须读侧接线完成后另行开启。
    """
    from src.utils.env_settings import quotes_sidecar_mode  # noqa: PLC0415

    return quotes_sidecar_mode() == 'ledger'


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


def _tool(name: str) -> str:
    return str(Path(__file__).resolve().parents[2] / 'tools' / name)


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
