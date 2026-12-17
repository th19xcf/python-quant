"""系统自查：只读扫描四类可自动化信号，产出中文候选清单报告。

四类信号：超支成簇、红灯未销账、返工关键词、口径矛盾。
全程只读账本、日志与文档，不改 parquet / manifest / 账本历史行；
报告默认落到 ``docs/evidence/<YYYYMMDD>/系统自查_<日期>.md``。
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import subprocess
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
try:  # 模块导入（tests）与脚本直跑（python tools/xxx.py）共用同一实现
    from tools import token_budget, token_cost_report
except ImportError:  # pragma: no cover - 脚本直跑时 sys.path[0] 是 tools/
    import token_budget  # type: ignore[no-redef]
    import token_cost_report  # type: ignore[no-redef]

LEDGER = Path('g:/data/资产中心/work/token_log.csv')
GATE_SKIP_LOG = ROOT / 'work' / 'logs' / 'token_gate_skip.log'
REMINDER_STATE = ROOT / 'logs' / 'token_cost_reminder_state.json'
TASK_LEDGER = ROOT / 'logs' / 'task_ledger.csv'
REGISTRY = ROOT / 'config' / 'tools_entrypoints.json'
ENTRY_TEST = ROOT / 'tests' / 'test_tools_entrypoints.py'
EVIDENCE = ROOT / 'docs' / 'evidence'
REWORK_DIRS = (ROOT / 'work' / 'logs', EVIDENCE)
REWORK_WORDS = ('回滚', '重跑', '返工', '参数试错', '等待锁', 'backup.lock', '回退')
#: 返工语境词：同行须出现其一才计入返工信号。只出现在「复跑命令 / 回滚预案 / 用法
#: 说明」里的关键词属正常记录，不算返工（2026-12-17 自查 #1/#2/#4 的误报来源）。
REWORK_CONTEXT = ('返工', '重来', '失败', '被拒', '中止', '事故', '不一致',
                  '差异', '错误', '报错', '回归', '阻断', '撤销')
TEXT_SUFFIXES = {'.md', '.log', '.json', '.txt', '.csv'}
MAX_SCAN_BYTES = 1024 * 1024
CLAIM_WORDS = ('已收口', '已标识', '已实现', '已落地')
MISMATCH_DIRS = (ROOT / '.trae' / 'rules', ROOT / 'docs', ROOT / 'docs' / 'ops')
HEADER_HINTS = ('token_log', 'token 流水', 'token流水', '流水行')
COLUMN_CLAIM = re.compile(r'(\d+)\s*列')
DATE_PATTERNS = (re.compile(r'(\d{4})-(\d{2})-(\d{2})'), re.compile(r'(\d{4})(\d{2})(\d{2})'))
BACKTICK = re.compile(r'`([^`\n]{2,90})`')
SNAKE = re.compile(r'[a-z][a-z0-9_]{2,}')
TEST_COUNT = re.compile(r'len\((official|legacy)\)\s*==\s*(\d+)')


def _read_ledger(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    """读唯一账本表头与全部行（只读）。"""
    with path.open(encoding='utf-8-sig', newline='') as handle:
        reader = csv.DictReader(handle)
        names = list(reader.fieldnames or [])
        return names, [dict(row) for row in reader]


def _parse_day(text: str) -> date | None:
    """解析 ``YYYY-MM-DD`` 或 ``YYYYMMDD`` 片段。"""
    match = DATE_PATTERNS[0].search(text) or DATE_PATTERNS[1].search(text)
    if not match:
        return None
    try:
        return date(int(match.group(1)), int(match.group(2)), int(match.group(3)))
    except ValueError:
        return None


def _file_day(path: Path) -> date | None:
    """文件首现日期：优先文件名，其次 mtime。"""
    found = _parse_day(path.name)
    if found:
        return found
    return datetime.fromtimestamp(path.stat().st_mtime).date()


def _scan_files(days: int, today: date, exclude: Path | None) -> list[Path]:
    """列出窗口内可读文本文件（限大小，跳过本次报告自身）。"""
    since = today - timedelta(days=days)
    out: list[Path] = []
    for base in REWORK_DIRS:
        if not base.is_dir():
            continue
        for path in base.rglob('*'):
            if not path.is_file() or path.suffix.lower() not in TEXT_SUFFIXES:
                continue
            if exclude is not None and path.resolve() == exclude.resolve():
                continue
            try:
                if path.stat().st_size > MAX_SCAN_BYTES:
                    continue
                found = _file_day(path)
            except OSError:
                continue
            if found is not None and found >= since:
                out.append(path)
    return out


def scan_overrun_clusters(rows: list[dict[str, str]], days: int,
                          today: date) -> dict[str, Any]:
    """超支成簇：同一 ``attribution`` / ``missing_reason`` 近 N 天 ≥2 次即候选。"""
    since = (today - timedelta(days=days)).isoformat()
    window = [row for row in rows if since <= (row.get('date') or '')[:10] <= today.isoformat()]
    # legacy 历史行（迁移前口径）只计数不聚类，避免「历史行未记录」淹没当期根因。
    scoped = [row for row in window if (row.get('source') or '') != 'legacy']
    attributions = set(token_budget.WASTE_ATTRIBUTIONS)
    by_attr: dict[str, list[dict[str, str]]] = {}
    by_reason: dict[str, list[dict[str, str]]] = {}
    for row in scoped:
        attr = (row.get('attribution') or '').strip()
        if attr in attributions:
            by_attr.setdefault(attr, []).append(row)
        seen: set[str] = set()
        for part in (row.get('missing_reason') or '').split(';'):
            key = part.strip()
            if not key:
                continue
            key = key.split(':', 1)[1].strip() if ':' in key else key
            key = key.split('（')[0].strip()
            if key and key not in seen:
                seen.add(key)
                by_reason.setdefault(key, []).append(row)
    clusters: list[dict[str, Any]] = []
    for kind, grouped in (('归因', by_attr), ('缺失原因', by_reason)):
        for key, items in grouped.items():
            if len(items) < 2:
                continue
            calls = sum(_num(row.get('tool_calls')) for row in items)
            clusters.append({
                'kind': kind,
                'key': key,
                'count': len(items),
                'calls': calls,
                'task_ids': [row.get('task_id') or '?' for row in items],
                'dates': sorted({(row.get('date') or '')[:10] for row in items}),
            })
    clusters.sort(key=lambda item: (-item['count'], -item['calls']))
    return {'window_rows': len(window), 'legacy_skipped': len(window) - len(scoped),
            'clusters': clusters}


def _num(text: Any) -> float:
    """转数值，不可解析按 0（仅用于粗估，不参与正式统计）。"""
    try:
        return float(text)
    except (TypeError, ValueError):
        return 0.0


def scan_red_flags(today: date) -> dict[str, Any]:
    """红灯与未销账：复用 ``token_cost_report`` 判定，只读状态文件区分新增。"""
    payload: dict[str, Any] = {'red_flags': [], 'new_red': [], 'open_skips': [],
                               'error': ''}
    try:
        tasks, _ = token_cost_report.read_rows(LEDGER)
        report = token_cost_report.build_report(
            tasks, LEDGER, 5, ledger_path=TASK_LEDGER)
    except (OSError, ValueError, csv.Error) as exc:
        payload['error'] = f'账本读取或判定失败：{exc}'
        return payload
    payload['red_flags'] = list(report.get('red_flags') or [])
    seen: set[str] = set()
    if REMINDER_STATE.is_file():
        try:
            state = json.loads(REMINDER_STATE.read_text(encoding='utf-8'))
            seen = {str(text) for text in (state.get('seen_red_flags') or [])}
        except (OSError, ValueError):
            seen = set()
    payload['new_red'] = [text for text in payload['red_flags'] if text not in seen]
    skips = token_cost_report.read_gate_skips(GATE_SKIP_LOG)
    open_keys: set[str] = set()
    if REMINDER_STATE.is_file():
        try:
            state = json.loads(REMINDER_STATE.read_text(encoding='utf-8'))
            open_keys = {str(key) for key in (state.get('gate_skip_open') or {})}
        except (OSError, ValueError):
            open_keys = set()
    for item in skips:
        still_open = not open_keys or item['key'] in open_keys
        if still_open:
            payload['open_skips'].append({
                'date': item['date'],
                'topic': item['topic'],
                'reason': item['reason'],
                'owner': item['owner'],
                'owner_empty': not item['owner'],
            })
    return payload


def scan_rework(files: list[Path]) -> dict[str, Any]:
    """返工信号：按「返工语境」统计命中文档数与首现日期。

    关键词与 ``REWORK_CONTEXT`` 之一同行才计数；仅作为复跑命令 / 回滚预案 / 用法
    说明出现的词不计，避免把正常操作记录算成返工（每份误报按 15 次调用计收益）。
    """
    hits: dict[str, list[tuple[str, date]]] = {}
    for path in files:
        try:
            text = path.read_text(encoding='utf-8', errors='ignore')
        except OSError:
            continue
        day = _file_day(path) or date.today()
        rel = path.relative_to(ROOT).as_posix()
        for word in REWORK_WORDS:
            for line in text.splitlines():
                if word in line and any(ctx in line for ctx in REWORK_CONTEXT):
                    hits.setdefault(word, []).append((rel, day))
                    break
    clusters: list[dict[str, Any]] = []
    for word, items in hits.items():
        first = min(day for _, day in items)
        clusters.append({
            'word': word,
            'count': len(items),
            'first': first.isoformat(),
            'files': sorted(name for name, _ in items)[:6],
        })
    clusters.sort(key=lambda item: (-item['count'], item['word']))
    return {'scanned': len(files), 'keywords': clusters}


def _git_tracked_tools() -> list[str]:
    """git 已跟踪的 ``tools/*.py`` 平铺脚本清单。"""
    try:
        result = subprocess.run(
            ['git', '-C', str(ROOT), 'ls-files', '--', 'tools'],
            capture_output=True, text=True, encoding='utf-8', errors='replace',
            timeout=120, check=False)
    except (OSError, subprocess.SubprocessError):
        return []
    if result.returncode != 0:
        return []
    return [
        line for line in result.stdout.splitlines()
        if line.startswith('tools/')
        and '/' not in line[len('tools/'):]
        and line.endswith('.py')
    ]


def check_column_claim(names: list[str]) -> dict[str, Any]:
    """检查点①：文档/留痕声明的账本列数是否等于实际表头列数。"""
    actual = len(names)
    mismatches = []
    for base in MISMATCH_DIRS:
        if not base.is_dir():
            continue
        for path in base.glob('*.md'):
            try:
                lines = path.read_text(encoding='utf-8', errors='ignore').splitlines()
            except OSError:
                continue
            for lineno, line in enumerate(lines, 1):
                if not any(hint in line for hint in HEADER_HINTS):
                    continue
                for match in COLUMN_CLAIM.finditer(line):
                    claimed = int(match.group(1))
                    if claimed != actual:
                        mismatches.append({
                            'file': path.relative_to(ROOT).as_posix(),
                            'line': lineno,
                            'claimed': claimed,
                            'text': line.strip()[:120],
                        })
    if GATE_SKIP_LOG.is_file():
        for lineno, line in enumerate(
                GATE_SKIP_LOG.read_text(encoding='utf-8', errors='ignore').splitlines(), 1):
            if not any(hint in line for hint in HEADER_HINTS):
                continue
            for match in COLUMN_CLAIM.finditer(line):
                claimed = int(match.group(1))
                if claimed != actual:
                    mismatches.append({
                        'file': 'work/logs/token_gate_skip.log',
                        'line': lineno,
                        'claimed': claimed,
                        'text': line.strip()[:120],
                    })
    return {'name': '账本列数声明 vs 实际表头', 'actual': actual, 'mismatches': mismatches}


def check_registry_counts() -> dict[str, Any]:
    """检查点②：入口注册表、测试断言、实际脚本三处计数是否一致。"""
    issues = []
    try:
        data = json.loads(REGISTRY.read_text(encoding='utf-8'))
    except (OSError, ValueError) as exc:
        return {'name': '入口注册表三处计数', 'issues': [f'注册表读取失败：{exc}']}
    official = len(data.get('official_entrypoints') or [])
    legacy = sum(len(group.get('scripts') or []) for group in data.get('legacy_groups') or [])
    tracked = len(_git_tracked_tools())
    if official + legacy != tracked:
        issues.append(f'注册表 {official}+{legacy} != 已跟踪脚本 {tracked}')
    if ENTRY_TEST.is_file():
        text = ENTRY_TEST.read_text(encoding='utf-8', errors='ignore')
        for match in TEST_COUNT.finditer(text):
            kind, expected = match.group(1), int(match.group(2))
            real = official if kind == 'official' else legacy
            if expected != real:
                issues.append(f'测试断言 {kind}={expected} != 注册表 {real}')
    return {'name': '入口注册表三处计数', 'official': official,
            'legacy': legacy, 'tracked': tracked, 'issues': issues}


def _source_corpus() -> str:
    """读代码与配置正文，用于判定「已标识」在实现层是否存在。"""
    chunks: list[str] = []
    for pattern in ('src/**/*.py', 'tools/*.py', 'config/*.json', 'config/*.yaml'):
        for path in ROOT.glob(pattern):
            if not path.is_file():
                continue
            try:
                if path.stat().st_size > MAX_SCAN_BYTES:
                    continue
                chunks.append(path.read_text(encoding='utf-8', errors='ignore'))
            except OSError:
                continue
    return '\n'.join(chunks)


def check_claim_implementation(files: list[Path], corpus: str) -> dict[str, Any]:
    """检查点③：文档声称「已收口/已标识」但代码与文件层找不到对应实现。"""
    findings = []
    for path in files:
        if path.suffix.lower() != '.md':
            continue
        try:
            lines = path.read_text(encoding='utf-8', errors='ignore').splitlines()
        except OSError:
            continue
        for lineno, line in enumerate(lines, 1):
            if not any(word in line for word in CLAIM_WORDS):
                continue
            for token in BACKTICK.findall(line):
                token = token.strip()
                if '/' in token:
                    target = token.rstrip('.,;:)）')
                    if not (ROOT / target).exists():
                        findings.append({
                            'file': path.relative_to(ROOT).as_posix(),
                            'line': lineno, 'token': token,
                            'why': '声称的依据文件不存在',
                        })
                elif SNAKE.fullmatch(token) and '_' in token and token not in corpus:
                    findings.append({
                        'file': path.relative_to(ROOT).as_posix(),
                        'line': lineno, 'token': token,
                        'why': '代码与配置中无读取点',
                    })
    return {'name': '「已收口/已标识」声明 vs 实现', 'findings': findings}


def scan_mismatch(names: list[str], files: list[Path]) -> dict[str, Any]:
    """口径矛盾：三类可自动检查点 + 可扩展清单。"""
    checks = [
        check_column_claim(names),
        check_registry_counts(),
        check_claim_implementation(files, _source_corpus()),
    ]
    return {'checks': checks}


def build_candidates(overrun: dict[str, Any], red: dict[str, Any],
                     rework: dict[str, Any], mismatch: dict[str, Any]) -> list[dict[str, Any]]:
    """把四类信号合并成按收益/成本排序的改进候选。"""
    items: list[dict[str, Any]] = []
    for cluster in overrun['clusters']:
        benefit = max(cluster['calls'] * 0.2, cluster['count'] * 10)
        items.append({
            'signal': f"超支成簇·{cluster['kind']}",
            'title': f"同一{cluster['kind']}「{cluster['key']}」{cluster['count']} 次",
            'benefit': round(benefit, 1),
            'basis': f"{cluster['count']} 次 × 每次 20% 可压缩调用（{cluster['calls']:g} 次）",
            'cost': 30,
            'kind': '本地可做',
            'detail': '、'.join(cluster['task_ids'][:5]),
        })
    for text in red['new_red'] or red['red_flags']:
        items.append({
            'signal': '红灯未销账',
            'title': f'新增红灯：{text}',
            'benefit': 40.0,
            'basis': '按 1 单返工 + 2 次复核约 30 次调用，风险高记 40',
            'cost': 20,
            'kind': '本地可做',
            'detail': '复用 token_cost_report 判定',
        })
    for item in red['open_skips']:
        if not item['owner_empty']:
            continue
        items.append({
            'signal': '红灯未销账',
            'title': f"逃生口 {len(red['open_skips'])} 条未销账"
                     f"（责任人空 {sum(1 for s in red['open_skips'] if s['owner_empty'])} 条）",
            'benefit': round(sum(1 for s in red['open_skips'] if s['owner_empty']) * 10.0, 1),
            'basis': '每条补责任人与流水约 10 次调用',
            'cost': 30,
            'kind': '需人裁定',
            'detail': f"最早 {red['open_skips'][0]['date']}",
        })
        break
    for cluster in rework['keywords']:
        if cluster['count'] < 2:
            continue
        items.append({
            'signal': '返工信号',
            'title': f"关键词「{cluster['word']}」命中 {cluster['count']} 份文档",
            'benefit': round(cluster['count'] * 15.0, 1),
            'basis': f"{cluster['count']} 份 × 每次返工约 15 次调用",
            'cost': 25,
            'kind': '本地可做',
            'detail': '、'.join(cluster['files'][:3]),
        })
    for check in mismatch['checks']:
        found = check.get('mismatches') or check.get('findings') or check.get('issues') or []
        if not found:
            continue
        items.append({
            'signal': '口径矛盾',
            'title': f"{check['name']}（{len(found)} 处）",
            'benefit': 30.0,
            'basis': '按错口径返工 1 单约 30 次调用，且属文档层风险',
            'cost': 10,
            'kind': '需人裁定' if '「已收口' in check['name'] else '本地可做',
            'detail': str(found[0])[:100],
        })
    for item in items:
        item['score'] = round(item['benefit'] / item['cost'], 2)
    items.sort(key=lambda item: (-item['score'], item['signal']))
    return items


def _render(overrun: dict[str, Any], red: dict[str, Any], rework: dict[str, Any],
            mismatch: dict[str, Any], candidates: list[dict[str, Any]],
            today: date, days: int) -> str:
    """渲染中文报告。"""
    local = sum(1 for item in candidates if item['kind'] == '本地可做')
    lines = [
        f'# 系统自查 {today.isoformat()}',
        '',
        f'- 回看窗口：近 {days} 天（{today - timedelta(days=days)} ~ {today}）',
        f'- 数据源：`{LEDGER.as_posix()}`、`work/logs/`、`docs/evidence/`、'
        '`config/tools_entrypoints.json`',
        '- 只读声明：未写账本、未改 parquet / manifest，本文件为唯一产出',
        f'- 四类命中：超支成簇 {len(overrun["clusters"])}、'
        f'红灯 {len(red["red_flags"])}（新增 {len(red["new_red"])}）、'
        f'返工候选 {sum(1 for k in rework["keywords"] if k["count"] >= 2)}、'
        f'口径矛盾 {sum(1 for c in mismatch["checks"] if (c.get("mismatches") or c.get("findings") or c.get("issues")))}',
        f'- 候选清单 {len(candidates)} 条，其中本地可做 {local} 条',
        '',
        '## 一、超支成簇',
        '',
    ]
    if red.get('error'):
        lines += [f'> 红灯判定跳过：{red["error"]}', '']
    lines += [
        f'窗口内账本行 {overrun["window_rows"]} 条'
        f'（legacy 历史行 {overrun["legacy_skipped"]} 条不参与聚类）；'
        '同一归因/缺失原因 ≥2 次列候选。',
        '',
    ]
    if overrun['clusters']:
        lines += ['| 类型 | 键 | 次数 | 调用合计 | 单号 |', '|---|---|---|---|---|']
        for item in overrun['clusters']:
            ids = '、'.join(item['task_ids'][:4])
            lines.append(f"| {item['kind']} | {item['key']} | {item['count']} | "
                         f"{item['calls']:g} | {ids} |")
    else:
        lines.append('本期 0 命中。已覆盖检查面：全部窗口内行的 `attribution` 四类归因'
                     '与 `missing_reason` 分项。')
    lines += ['', '## 二、红灯与未销账', '']
    if red.get('error'):
        lines.append(f'- 未完成：{red["error"]}')
    else:
        lines.append(f"- 当前红灯 {len(red['red_flags'])} 项，其中新增 {len(red['new_red'])} 项：")
        lines += [f'  - {text}' for text in red['red_flags']] or ['  - 无']
        lines.append(f"- 逃生口留痕 {len(red['open_skips'])} 条未销账：")
        if red['open_skips']:
            for item in red['open_skips'][:10]:
                owner = item['owner'] or '（责任人空）'
                lines.append(f"  - {item['date']} {item['topic'][:50]}｜{owner}")
        else:
            lines.append('  - 无')
    lines += ['', '## 三、返工信号', '',
              f"扫描窗口内文本文件 {rework['scanned']} 份，关键词见下（≥2 份即候选）：", '']
    if rework['keywords']:
        lines += ['| 关键词 | 命中文档数 | 首现日期 | 示例 |', '|---|---|---|---|']
        for item in rework['keywords']:
            lines.append(f"| {item['word']} | {item['count']} | {item['first']} | "
                         f"{item['files'][0]} |")
    else:
        lines.append('本期 0 命中。已覆盖检查面：`work/logs/`、`docs/evidence/` 近 N 天文本中'
                     '回滚 / 重跑 / 返工 / 参数试错 / 等待锁 / backup.lock / 回退。')
    lines += ['', '## 四、口径矛盾', '']
    for check in mismatch['checks']:
        found = check.get('mismatches') or check.get('findings') or check.get('issues') or []
        lines.append(f"### {check['name']}：{'一致' if not found else f'{len(found)} 处不一致'}")
        if check.get('actual') is not None:
            lines.append(f"- 实际：{check['actual']} 列")
        if check.get('official') is not None:
            lines.append(f"- 注册表 official={check['official']}、legacy={check['legacy']}、"
                         f"已跟踪脚本={check['tracked']}")
        for item in found[:10]:
            if isinstance(item, dict):
                lines.append(f"- `{item['file']}:{item['line']}` 声明 {item['claimed']} 列："
                             f"{item['text']}" if 'claimed' in item
                             else f"- `{item['file']}:{item['line']}` `{item['token']}`："
                                  f"{item['why']}")
            else:
                lines.append(f'- {item}')
        lines.append('')
    lines += [
        '可扩展检查点清单（同一判定框架，新增即加一个函数）：',
        '',
        '- 表头/列数与文档声明（已实现，见检查点①）',
        '- 注册表、测试断言、实际文件三处计数（已实现，见检查点②）',
        '- 「已收口/已标识」声明 vs 代码或文件实现（已实现，见检查点③）',
        '- 待扩展：`config/dataset_freshness_contract.json` 表清单 vs `docs/表级更新频率契约` 列举',
        '- 待扩展：规则文档引用的 `tools/*.py` 是否存在且未被标 legacy',
    ]
    lines += _render_candidates(candidates)
    return '\n'.join(lines)


def _render_candidates(candidates: list[dict[str, Any]]) -> list[str]:
    """渲染候选排序表与定期执行建议。"""
    lines = ['', '## 五、改进候选（按收益/成本排序）', '']
    if candidates:
        lines += ['| # | 信号 | 改进项 | 收益估算（依据） | 成本 | 收益/成本 | 处置 |',
                  '|---|---|---|---|---|---|---|']
        for index, item in enumerate(candidates, 1):
            lines.append(
                f"| {index} | {item['signal']} | {item['title']} | "
                f"{item['benefit']:g}（{item['basis']}） | {item['cost']} | "
                f"{item['score']} | {item['kind']} |")
    else:
        lines.append('本期无候选。')
    lines += [
        '',
        '## 六、定期执行建议',
        '',
        '- 建议 cron：`0 9 * * 1`（每周一 09:00），先跑一周看命中率',
        '- 理由：周周期覆盖上一周产出的证据与账本，且避开日更时段；'
        '命中率稳定后再决定是否加密到每日',
        '- 本地直跑：`python tools/system_selfcheck.py --days 7`；只打印不落盘加 `--dry-run`',
        '- 规则落地：`.trae/rules/dispatch-template.md` §A⑳（同一根因一周两次即立项）',
        '',
    ]
    return lines


def main(argv: list[str] | None = None) -> int:
    """命令行入口：扫描四类信号并产出报告。"""
    parser = argparse.ArgumentParser(description='系统自查：四类信号只读扫描')
    parser.add_argument('--days', type=int, default=7, help='回看天数，缺省 7')
    parser.add_argument('--today', default='', help='基准日期 YYYY-MM-DD，缺省今天')
    parser.add_argument('--out', default='', help='报告路径；缺省 docs/evidence/<日期>/')
    parser.add_argument('--dry-run', action='store_true', help='只打印，不写文件')
    args = parser.parse_args(argv)

    today = date.fromisoformat(args.today) if args.today else date.today()
    stamp = today.strftime('%Y%m%d')
    out = Path(args.out) if args.out else EVIDENCE / stamp / f'系统自查_{today.isoformat()}.md'

    try:
        names, rows = _read_ledger(LEDGER)
    except (OSError, csv.Error) as exc:
        print(f'[system-selfcheck] 账本不可读：{exc}', flush=True)
        return 2

    files = _scan_files(args.days, today, out)
    overrun = scan_overrun_clusters(rows, args.days, today)
    red = scan_red_flags(today)
    rework = scan_rework(files)
    mismatch = scan_mismatch(names, files)
    candidates = build_candidates(overrun, red, rework, mismatch)
    text = _render(overrun, red, rework, mismatch, candidates, today, args.days)

    if args.dry_run:
        print(text, flush=True)
        return 0
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(text + '\n', encoding='utf-8')
    print(f'[system-selfcheck] 报告已写入 {out.relative_to(ROOT).as_posix()} '
          f'（候选 {len(candidates)} 条）', flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
