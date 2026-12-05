#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/dataset_health_check.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""`logs/data_changelog.csv` 收口校验：只增不减、末行完整、与备份镜像三项比对。

三条硬校验（任一不满足即退出码 1）：

1. **末行完整**：文件必须以 ``\\n`` 结尾，且末行的列数与表头一致（可解析）。
2. **只增不减**：与基线（缺省为 ``<备份仓根>/logs/data_changelog.csv``，备份仓根经
   ``tools.backup_root.resolve_backup_root()`` 解析，不写死盘符）
   比对，当前行数不得少于基线，且基线内容必须是当前文件的**字节前缀**。
3. **三项比对**：输出当前与基线的 SHA256、字节数、行数；行数相同而 SHA256/字节
   不同，说明历史行被重写（同样判失败）。

值域缺陷（``action`` 越界、``bytes=-1``、空 sha256、反斜杠路径等）只统计并打印，
不作为失败条件——2026-11-05 那批历史行本就有这些形态，且按约定不回写、不重排。

用法::

    python tools/check_changelog.py
    python tools/check_changelog.py --file tmp.csv --baseline tmp_base.csv
    python tools/check_changelog.py --no-baseline
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import sys
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools.backup_root import BackupRootError, resolve_backup_root  # noqa: E402

DEFAULT_LEDGER = ROOT / 'logs' / 'data_changelog.csv'
DEFAULT_FAILURES = ROOT / 'logs' / 'data_changelog_failures.csv'
_AUTO_BASELINE = object()
EXPECTED_FIELDS = [
    'run_id', 'timestamp', 'task', 'action', 'path',
    'bytes', 'sha256', 'prev_sha256', 'operator', 'reason',
]
ACTIONS = {'create', 'update', 'delete'}
BOM = b'\xef\xbb\xbf'


@dataclass(frozen=True)
class EncodingIssue:
    """一处非法 UTF-8 字节：文件字节偏移 + 行号 + 原始字节。"""

    byte_offset: int
    line_no: int
    raw: bytes

    def describe(self) -> str:
        return (f'第 {self.line_no} 行 / 字节偏移 {self.byte_offset} '
                f'/ 非法字节 {self.raw.hex(" ")}')


@dataclass
class LedgerReport:
    """单个台账文件的体检结果。"""

    path: Path
    size_bytes: int = 0
    sha256: str = ''
    row_count: int = 0
    ends_with_newline: bool = False
    has_bom: bool = False
    crlf_rows: int = 0
    header_ok: bool = False
    bad_column_rows: list[int] = field(default_factory=list)
    value_violations: dict[str, int] = field(default_factory=dict)
    encoding_issues: list[EncodingIssue] = field(default_factory=list)

    @property
    def last_row_complete(self) -> bool:
        return self.ends_with_newline and not self.bad_column_rows


@dataclass
class BaselineReport:
    """与基线（G: 镜像）的比对结果。"""

    path: Path
    available: bool
    row_count: int = 0
    size_bytes: int = 0
    sha256: str = ''
    rows_regressed: bool = False
    is_prefix: bool = False
    same_row_count_bytes_differ: bool = False
    encoding_issues: list[EncodingIssue] = field(default_factory=list)


@dataclass
class CheckResult:
    ledger: LedgerReport
    baseline: BaselineReport | None
    failures: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.failures


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _parse_rows(lines: list[str]) -> list[list[str]]:
    return [next(csv.reader([line])) if line else [] for line in lines]


def _decode_tolerant(
    raw: bytes, *, offset: int = 0,
) -> tuple[str, list[EncodingIssue]]:
    """按 UTF-8 解码；遇非法字节登记位置后继续，不再整体抛错。

    ``offset`` 为 ``raw`` 在文件中的起始偏移（带 BOM 时为 3），用于把报告里
    的偏移换算回文件绝对位置。非法字节用 ``U+FFFD`` 占位，既不丢行结构，
    也让该行仍会被「列数不符」规则二次点名。
    """
    issues: list[EncodingIssue] = []
    chunks: list[str] = []
    pos = 0
    line_no = 1
    while pos < len(raw):
        try:
            chunks.append(raw[pos:].decode('utf-8'))
            break
        except UnicodeDecodeError as exc:
            start = pos + exc.start
            end = pos + exc.end
            chunks.append(raw[pos:start].decode('utf-8'))
            line_no += raw[pos:start].count(b'\n')
            issues.append(EncodingIssue(offset + start, line_no, raw[start:end]))
            chunks.append('\ufffd')
            pos = end
    return ''.join(chunks), issues


def inspect_ledger(path: Path) -> LedgerReport:
    """读取并体检台账：编码、行尾、末行完整、列数、值域。"""
    raw = path.read_bytes()
    report = LedgerReport(path=path, size_bytes=len(raw), sha256=_sha256(raw))
    report.has_bom = raw.startswith(BOM)
    base = len(BOM) if report.has_bom else 0
    text, report.encoding_issues = _decode_tolerant(raw[base:], offset=base)

    report.ends_with_newline = text.endswith('\n')
    lines = text.split('\n')
    if lines and lines[-1] == '':
        lines = lines[:-1]
    report.crlf_rows = sum(1 for line in lines if line.endswith('\r'))
    lines = [line[:-1] if line.endswith('\r') else line for line in lines]
    if not lines:
        return report

    header = next(csv.reader([lines[0]]))
    report.header_ok = header == EXPECTED_FIELDS
    width = len(header)
    rows = _parse_rows(lines[1:])
    report.row_count = len(rows)

    violations = {'action': 0, 'bytes': 0, 'sha256': 0, 'path': 0}
    for offset, cells in enumerate(rows, start=2):
        if len(cells) != width:
            report.bad_column_rows.append(offset)
            continue
        record = dict(zip(header, cells, strict=True))
        if record.get('action', '') not in ACTIONS:
            violations['action'] += 1
        size = record.get('bytes', '').strip()
        if size and not size.isdigit():
            violations['bytes'] += 1
        digest = record.get('sha256', '').strip()
        if not digest or not (
            len(digest) == 64 and all(c in '0123456789abcdefABCDEF' for c in digest)
        ):
            violations['sha256'] += 1
        rel = record.get('path', '')
        if not rel or '\\' in rel or Path(rel).is_absolute() or rel.startswith('../'):
            violations['path'] += 1
    report.value_violations = {k: v for k, v in violations.items() if v}
    return report


def compare_baseline(current: LedgerReport, baseline_path: Path) -> BaselineReport:
    """与基线比对行数、SHA256、字节数，并判定「基线是否为当前文件前缀」。"""
    if not baseline_path.exists():
        return BaselineReport(path=baseline_path, available=False)
    base_raw = baseline_path.read_bytes()
    current_raw = current.path.read_bytes()
    base_text, base_issues = _decode_tolerant(base_raw)
    base_lines = base_text.split('\n')
    # 无论基线是否以换行结尾，都只统计「完整行」；末段（空串或残行）不计入
    base_lines = base_lines[:-1]
    base_rows = max(len(base_lines) - 1, 0)
    return BaselineReport(
        path=baseline_path,
        available=True,
        row_count=base_rows,
        size_bytes=len(base_raw),
        sha256=_sha256(base_raw),
        rows_regressed=current.row_count < base_rows,
        is_prefix=current_raw.startswith(base_raw),
        same_row_count_bytes_differ=(
            current.row_count == base_rows and current_raw != base_raw
        ),
        encoding_issues=base_issues,
    )


def inspect_failures(path: Path) -> list[str]:
    """读取记账失败清单，返回失败记录（不含表头）。"""
    if not path.exists():
        return []
    rows = list(csv.reader(io.StringIO(path.read_text(encoding='utf-8'))))
    return [','.join(row) for row in rows[1:] if any(cell.strip() for cell in row)]


def default_baseline() -> Path:
    """缺省基线：解析出的备份仓根下 ``logs/data_changelog.csv``；解析失败即抛错。"""
    return resolve_backup_root() / 'logs' / 'data_changelog.csv'


def check_ledger(
    ledger_path: Path = DEFAULT_LEDGER,
    baseline_path: Path | None | object = _AUTO_BASELINE,
    failures_path: Path | None = None,
) -> CheckResult:
    """执行三条硬校验 + 记账失败清单校验，返回结构化结果（不打印、不退出）。

    ``baseline_path`` 省略时取 :func:`default_baseline`；显式传 ``None`` 表示跳过基线校验。
    """
    if baseline_path is _AUTO_BASELINE:
        baseline_path = default_baseline()
    ledger = inspect_ledger(ledger_path)
    baseline = (
        compare_baseline(ledger, baseline_path)
        if isinstance(baseline_path, Path) else None
    )
    failures: list[str] = []

    if ledger.has_bom:
        failures.append(f'文件带 UTF-8 BOM：{ledger.path}')
    if ledger.encoding_issues:
        preview = '；'.join(issue.describe() for issue in ledger.encoding_issues[:5])
        failures.append(
            f'非法 UTF-8 字节 {len(ledger.encoding_issues)} 处（{ledger.path}）：{preview}')
    if not ledger.ends_with_newline:
        failures.append('末行未以换行结尾（疑似被截断）')
    if not ledger.header_ok:
        failures.append(f'表头与 10 列约定不符：{ledger.path}')
    if ledger.bad_column_rows:
        preview = ', '.join(str(n) for n in ledger.bad_column_rows[:5])
        failures.append(
            f'{len(ledger.bad_column_rows)} 行列数不符（行号 {preview} …）')

    if failures_path is not None:
        recorded = inspect_failures(failures_path)
        if recorded:
            preview = ' | '.join(recorded[:3])
            failures.append(
                f'记账失败 {len(recorded)} 条（数据已落盘但未入台账）：'
                f'{failures_path}：{preview}')

    if baseline is not None:
        if not baseline.available:
            failures.append(f'基线文件不存在，无法校验只增不减：{baseline.path}')
        else:
            if baseline.encoding_issues:
                preview = '；'.join(
                    issue.describe() for issue in baseline.encoding_issues[:5])
                failures.append(
                    f'基线含 {len(baseline.encoding_issues)} 处非法 UTF-8：'
                    f'{baseline.path}：{preview}')
            if baseline.rows_regressed:
                failures.append(
                    f'行数倒退：当前 {ledger.row_count} 行 < 基线 {baseline.row_count} 行')
            if not baseline.is_prefix:
                failures.append(
                    '基线不是当前文件的字节前缀：历史内容被改写/重排，违反只增不减')
            if baseline.same_row_count_bytes_differ:
                failures.append(
                    f'行数同为 {baseline.row_count} 但字节/SHA256 不同：内容被原地改写')

    return CheckResult(ledger=ledger, baseline=baseline, failures=failures)


def render(result: CheckResult) -> str:
    ledger = result.ledger
    lines = [
        f'台账：{ledger.path}',
        f'  SHA256={ledger.sha256}',
        f'  字节={ledger.size_bytes}  行数={ledger.row_count}',
        f'  末行完整={ledger.last_row_complete}  BOM={ledger.has_bom}  '
        f'CRLF行={ledger.crlf_rows}  表头10列={ledger.header_ok}',
    ]
    if ledger.bad_column_rows:
        lines.append(f'  列数不符行号：{ledger.bad_column_rows[:20]}')
    if ledger.encoding_issues:
        lines.append(f'  非法 UTF-8 字节 {len(ledger.encoding_issues)} 处：')
        for issue in ledger.encoding_issues[:10]:
            lines.append(f'    - {issue.describe()}')
    if ledger.value_violations:
        lines.append(
            '  历史值域缺陷（仅统计，不回写）：'
            + '，'.join(f'{k}={v}' for k, v in ledger.value_violations.items()))
    base = result.baseline
    if base is not None:
        if not base.available:
            lines.append(f'基线：{base.path}（不存在）')
        else:
            lines.append(
                f'基线：{base.path}\n'
                f'  SHA256={base.sha256}\n'
                f'  字节={base.size_bytes}  行数={base.row_count}\n'
                f'  前缀关系={base.is_prefix}  行数倒退={base.rows_regressed}')
    if result.failures:
        lines.append('结论：FAIL')
        for item in result.failures:
            lines.append(f'  - {item}')
    else:
        lines.append('结论：PASS')
    return '\n'.join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='台账收口校验（只增不减/末行完整/备份镜像比对）')
    parser.add_argument('--file', type=Path, default=DEFAULT_LEDGER, help='待校验台账')
    parser.add_argument('--baseline', type=Path, default=None,
                        help='基线文件（缺省取解析出的备份仓根 logs/data_changelog.csv）')
    parser.add_argument('--no-baseline', action='store_true', help='跳过基线与只增不减校验')
    parser.add_argument('--failures', type=Path, default=DEFAULT_FAILURES,
                        help='记账失败清单；非空即判失败')
    parser.add_argument('--no-failures', action='store_true', help='跳过记账失败清单校验')
    args = parser.parse_args(argv)

    try:
        baseline = None if args.no_baseline else (args.baseline or default_baseline())
    except BackupRootError as exc:
        print(f'备份仓解析失败：{exc}', file=sys.stderr)
        return 1
    failures_path = None if args.no_failures else args.failures
    result = check_ledger(args.file, baseline, failures_path)
    print(render(result))
    return 0 if result.ok else 1


if __name__ == '__main__':
    sys.exit(main())
