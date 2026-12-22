#!/usr/bin/env python3
"""L3 契约产物写入器：preregistration.json 与 verdict.md 的唯一落盘入口。

用法::

    python tools/l3_verdict_writer.py --check docs/evidence/x/verdict.md
    python tools/l3_verdict_writer.py --verdict-json run.json --out out/verdict.md
    python tools/l3_verdict_writer.py --preregister-json spec.json --out out/preregistration.json

``run.json`` 结构：``{"fields": {...18 字段...}, "evidence": {...}}``，
也接受 18 字段平铺、``evidence`` 单独一键的写法。
字段缺失、类型错、首行与 evidence 不一致一律退出码 2；内容相同重复写入幂等
跳过，内容不同拒绝覆盖。
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools import l3_contract as contract  # noqa: E402
from tools.l3_shadow_guard import ShadowIsolationError  # noqa: E402


def _load_json(path: Path) -> dict:
    try:
        payload = json.loads(Path(path).read_text(encoding='utf-8-sig'))
    except (OSError, json.JSONDecodeError) as exc:
        raise contract.ContractError(f'{path}: 读取失败：{exc}') from exc
    if not isinstance(payload, dict):
        raise contract.ContractError(f'{path}: 顶层必须是 JSON 对象')
    return payload


def _split_verdict_payload(payload: dict) -> tuple[dict, dict]:
    evidence = payload.get('evidence')
    if 'fields' in payload:
        fields = payload['fields']
    else:
        fields = {name: value for name, value in payload.items()
                  if name in contract.VERDICT_FIELD_NAMES}
    if not isinstance(fields, dict) or not isinstance(evidence, dict):
        raise contract.ContractError(
            'verdict 输入必须含 fields 对象与 evidence 对象')
    return fields, evidence


def _run_check(path: Path) -> int:
    fields, _ = contract.load_verdict_document(path)
    print(f'[l3-writer] OK {path} lineage={fields["lineage_id"]} '
          f'state={fields["state"]} DSR={fields["DSR"]}')
    return 0


def _run_verdict(args) -> int:
    payload = _load_json(args.verdict_json)
    fields, evidence = _split_verdict_payload(payload)
    if args.dry_run:
        sys.stdout.write(contract.build_verdict_document(
            fields, evidence, base_dir=args.out.parent if args.out else None))
        return 0
    created = contract.write_verdict_document(
        args.out, fields, evidence, shadow=args.shadow)
    print(f'[l3-writer] {"已写入" if created else "内容一致，幂等跳过"} {args.out}')
    return 0


def _run_preregister(args) -> int:
    payload = _load_json(args.preregister_json)
    if not {'family_id', 'spec', 'batch_key'}.issubset(payload):
        raise contract.ContractError(
            'preregistration 输入必须含 family_id / spec / batch_key')
    try:
        document = contract.validate_preregistration(payload)
    except contract.ContractError:
        document = contract.build_preregistration(
            payload['spec'], payload['family_id'], payload['batch_key'])
    if args.dry_run:
        print(json.dumps(document, ensure_ascii=False, sort_keys=True, indent=2))
        return 0
    created = contract.write_preregistration(
        args.out, document, shadow=args.shadow)
    print(f'[l3-writer] {"已写入" if created else "内容一致，幂等跳过"} {args.out}')
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog='python tools/l3_verdict_writer.py',
        description='L3 契约产物写入器')
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--check', type=Path, help='校验既有 verdict.md')
    group.add_argument('--verdict-json', type=Path, help='判决输入 JSON')
    group.add_argument('--preregister-json', type=Path,
                       help='预注册输入 JSON')
    parser.add_argument('--out', type=Path, help='输出路径')
    parser.add_argument('--shadow', action='store_true',
                        help='影子模式：只准写 work/shadow 并加 shadow: 前缀')
    parser.add_argument('--dry-run', action='store_true', help='只打印不落盘')
    args = parser.parse_args(argv)

    if args.check is not None:
        try:
            return _run_check(args.check)
        except contract.ContractError as exc:
            print(f'[l3-writer] ERROR {exc}')
            return 2
        except ShadowIsolationError as exc:
            print(f'[l3-writer] ERROR {exc}')
            return 2

    if args.out is None:
        print('[l3-writer] 写入模式必须给 --out')
        return 1
    try:
        if args.verdict_json is not None:
            return _run_verdict(args)
        return _run_preregister(args)
    except (contract.ContractError, ShadowIsolationError) as exc:
        print(f'[l3-writer] ERROR {exc}')
        return 2
    except OSError as exc:
        print(f'[l3-writer] IO ERROR {exc}')
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
