# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 无稳定 CLI 契约（内部计算 / 研究模块），只读运行；不纳入 mypy 与冒烟门禁
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""校验回测 run 目录的 `run_manifest.json` 与实际产物是否一致。

用法::

    python tools/backtest_manifest_check.py                # 全量扫 backtest_runs/
    python tools/backtest_manifest_check.py <run 目录> ...  # 只查指定 run

三类不一致分别计数并打印具体文件名：

- 多出（extra）：目录里有、清单未登记（`run.log` / `progress.json` 等运行期附带文件除外）；
- 缺失（missing）：清单登记了、目录里没有；
- 哈希不符（mismatch）：文件 sha256 或 `spec_sha256` 与清单不一致。

没有 `run_manifest.json` 的历史 run 只计入「历史缺件」，不算失败、不补写产物。

退出码：0 = 无失败（允许有历史缺件）；1 = 存在多出/缺失/哈希不符；2 = 清单不可读。
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path
from typing import Any, Dict, List, Sequence

ROOT = Path(__file__).resolve().parents[1]
MANIFEST_NAME = 'run_manifest.json'
DEFAULT_RUNS_DIR = ROOT / 'data/local_store/backtest_runs'
#: 运行期附带、不进清单的文件：日志、进度、分批净值、人工绑定侧车、清单自身
VOLATILE = frozenset({'run.log', 'progress.json', 'daily_nav.partial.csv',
                      'data_basis.json', MANIFEST_NAME})
SHA_CHUNK = 1 << 20


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open('rb') as handle:
        for chunk in iter(lambda: handle.read(SHA_CHUNK), b''):
            digest.update(chunk)
    return digest.hexdigest()


#: 认定为 run 目录的标志文件：正式 run 有 spec/metrics，中断的 run 只有 progress
RUN_MARKERS = ('run_manifest.json', 'spec.json', 'metrics.json', 'progress.json',
               'daily_nav.partial.csv')


def _is_run_dir(path: Path) -> bool:
    return any((path / name).is_file() for name in RUN_MARKERS)


def check_run(run_dir: Path) -> Dict[str, Any]:
    """单个 run 目录的判定结果；无清单即 `status=historical`（不算失败）。"""
    run_dir = Path(run_dir)
    result: Dict[str, Any] = {
        'run_id': run_dir.name,
        'status': 'ok',
        'extra': [],
        'missing': [],
        'mismatch': [],
        'note': '',
    }
    manifest_path = run_dir / MANIFEST_NAME
    if not manifest_path.is_file():
        result['status'] = 'historical'
        result['note'] = '历史 run 无 run_manifest.json（不补写、不计失败）'
        return result
    try:
        doc = json.loads(manifest_path.read_text(encoding='utf-8'))
    except (OSError, ValueError) as exc:
        result['status'] = 'invalid'
        result['note'] = f'清单不可读：{type(exc).__name__}'
        return result
    if not isinstance(doc, dict):
        result['status'] = 'invalid'
        result['note'] = '清单不是 JSON 对象'
        return result
    declared: Dict[str, Any] = {}
    for entry in doc.get('files') or []:
        if isinstance(entry, dict) and entry.get('name'):
            declared[str(entry['name'])] = entry
    actual = {p.name for p in run_dir.iterdir() if p.is_file()}
    result['extra'] = sorted(actual - set(declared) - VOLATILE)
    for name, entry in declared.items():
        path = run_dir / name
        if not path.is_file():
            result['missing'].append(name)
        elif _sha256(path) != str(entry.get('sha256') or ''):
            result['mismatch'].append(name)
    # spec 哈希单列登记，除文件哈希外再自证一次内容未被改
    spec_sha = doc.get('spec_sha256')
    spec_path = run_dir / 'spec.json'
    if spec_sha and spec_path.is_file() and 'spec.json' not in result['mismatch']:
        if _sha256(spec_path) != str(spec_sha):
            result['mismatch'].append('spec.json')
    if result['missing'] or result['mismatch'] or result['extra']:
        result['status'] = 'fail'
    return result


def _targets(paths: Sequence[str]) -> List[Path]:
    dirs: List[Path] = []
    for raw in paths or [str(DEFAULT_RUNS_DIR)]:
        base = Path(raw)
        if not base.is_dir():
            continue
        if _is_run_dir(base):
            dirs.append(base)
        else:
            # `_fixtures` 等测试夹具目录不参与；其余子目录按 run 判定
            dirs.extend(sorted(p for p in base.iterdir()
                               if p.is_dir() and not p.name.startswith('_')
                               and _is_run_dir(p)))
    return dirs


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='校验回测 run 的 run_manifest.json')
    parser.add_argument('paths', nargs='*', help='run 目录或其上级 runs 目录（缺省为正式层）')
    args = parser.parse_args(list(argv) if argv is not None else None)

    results = [check_run(path) for path in _targets(args.paths)]
    tally = {'ok': 0, 'historical': 0, 'invalid': 0, 'fail': 0}
    extra = missing = mismatch = 0
    for item in results:
        tally[item['status']] = tally.get(item['status'], 0) + 1
        extra += len(item['extra'])
        missing += len(item['missing'])
        mismatch += len(item['mismatch'])
        if item['status'] in ('fail', 'invalid'):
            detail = []
            for label, names in (('多出', item['extra']), ('缺失', item['missing']),
                                 ('哈希不符', item['mismatch'])):
                if names:
                    detail.append(f'{label}: {", ".join(names)}')
            if item['note']:
                detail.append(item['note'])
            print(f'[不一致] {item["run_id"]} → {"；".join(detail)}')
    print(f'汇总：run {len(results)}；校验通过 {tally["ok"]}；历史缺件 {tally["historical"]}；'
          f'清单不可读 {tally["invalid"]}；多出 {extra}；缺失 {missing}；哈希不符 {mismatch}')
    if tally['invalid']:
        return 2
    return 1 if (extra or missing or mismatch) else 0


if __name__ == '__main__':
    sys.exit(main())
