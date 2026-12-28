#!/usr/bin/env python3
# ruff: noqa: T201 - 维护 CLI 面向终端输出

"""场内基金 20% 涨跌幅代码派生索引（自动生成，勿手改数据块）。

为什么要有本文件
----------------
``src.core.market_rules`` 只接收 ``ts_code``，而深市 ETF 共用 159/158 号段，
仅凭代码无法区分跟踪创业板/双创指数的 ETF 与其它 ETF。跟踪指数是交易所
判定 20% 幅度的真实依据（深交所《创业板交易特别规定》2.9、上交所《交易
规则》3.3.14：成份股仅为创业板、科创板等 20% 股票的指数型基金为 20%），
本地唯一可用的代理字段是 ``fund_basic.name``。本文件把它固化为代码索引，
使 ``market_rules`` 保持「不读文件」，同时不再手写白名单。

规则来源
--------
``ExecutionRules.classify_fund_limit``（唯一名称规则）：证券类型为 ETF，
名称含「创业板 / 双创 / 科创创业」→ 20%；其余 10%。588/589 号段由
``market_rules`` 直接按号段判定，不进入本索引。

维护责任
--------
数据域（fund_basic 日更负责人）：名录新增或改名同类 ETF 后，日更
``basic`` 步骤会报「基金幅度索引漂移」，按提示重跑

    python -m src.core.fund_limit_universe --apply

并提交本文件。无法由名称判定的一类（深市跟踪科创板指数但名称不含
「双创 / 科创创业」、指数型 LOF / 分级 B 类）不进入本索引，统一按 10%
显式兜底；确需覆盖须人工核实标的指数成分后补规则，不得凭名称猜测。

用法
----
``python -m src.core.fund_limit_universe --check`` 只比对，漂移时退出码 1；
``--apply`` 重写下方数据块；``--diagnose`` 只读输出差异诊断 JSON，把
``source_sha256`` 不一致进一步区分成「源端内容变更」与「登记过期」。
"""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any

from src.utils.hashing import sha256_file

# === BEGIN GENERATED DATA ===
SOURCE_PATH = 'meta/fund_basic.parquet'
SOURCE_SHA256 = '074bacda8a314fbe3316484ebae6333fc90546c87a4cb4ca2c2342ef85807d67'
SOURCE_ROWS = 2671
RULE_SIGNATURE = 'fund-limit-name-rule-v1'
GENERATED_AT = '2026-12-28T18:47:03'

#: 创业板指数型 ETF：2020-08-24 起 20%，此前 10%
CHINEXT_CODES: frozenset[str] = frozenset({
    '158011.SZ',
    '158022.SZ',
    '158025.SZ',
    '158031.SZ',
    '158041.SZ',
    '158049.SZ',
    '158050.SZ',
    '158052.SZ',
    '158053.SZ',
    '158055.SZ',
    '158056.SZ',
    '158057.SZ',
    '158058.SZ',
    '158059.SZ',
    '158060.SZ',
    '158061.SZ',
    '158062.SZ',
    '158063.SZ',
    '158067.SZ',
    '158072.SZ',
    '158078.SZ',
    '158079.SZ',
    '158081.SZ',
    '158082.SZ',
    '158088.SZ',
    '158091.SZ',
    '158109.SZ',
    '159009.SZ',
    '159069.SZ',
    '159076.SZ',
    '159107.SZ',
    '159122.SZ',
    '159149.SZ',
    '159187.SZ',
    '159190.SZ',
    '159205.SZ',
    '159242.SZ',
    '159243.SZ',
    '159246.SZ',
    '159247.SZ',
    '159256.SZ',
    '159261.SZ',
    '159270.SZ',
    '159279.SZ',
    '159287.SZ',
    '159288.SZ',
    '159289.SZ',
    '159290.SZ',
    '159291.SZ',
    '159292.SZ',
    '159293.SZ',
    '159298.SZ',
    '159363.SZ',
    '159367.SZ',
    '159368.SZ',
    '159369.SZ',
    '159371.SZ',
    '159372.SZ',
    '159373.SZ',
    '159375.SZ',
    '159377.SZ',
    '159381.SZ',
    '159382.SZ',
    '159383.SZ',
    '159387.SZ',
    '159388.SZ',
    '159541.SZ',
    '159563.SZ',
    '159571.SZ',
    '159572.SZ',
    '159573.SZ',
    '159575.SZ',
    '159597.SZ',
    '159675.SZ',
    '159676.SZ',
    '159681.SZ',
    '159682.SZ',
    '159773.SZ',
    '159810.SZ',
    '159821.SZ',
    '159836.SZ',
    '159908.SZ',
    '159915.SZ',
    '159948.SZ',
    '159949.SZ',
    '159952.SZ',
    '159955.SZ',
    '159956.SZ',
    '159957.SZ',
    '159958.SZ',
    '159964.SZ',
    '159966.SZ',
    '159967.SZ',
    '159971.SZ',
    '159977.SZ',
    '159991.SZ',
})
#: 双创 / 科创创业指数 ETF：上市即 20%
KECHUANG_CODES: frozenset[str] = frozenset({
    '158040.SZ',
    '159012.SZ',
    '159022.SZ',
    '159139.SZ',
    '159140.SZ',
    '159141.SZ',
    '159142.SZ',
    '159603.SZ',
    '159780.SZ',
    '159781.SZ',
    '159782.SZ',
    '159783.SZ',
})
#: 名称含「科创」但按 10% 的显式记录（代码 → 原因），仅留证不参与判定
EXCLUDED_CODES: dict[str, str] = {
    '159110.SZ': '债券 ETF（跟踪科创债指数），常规 10%',
    '159111.SZ': '债券 ETF（跟踪科创债指数），常规 10%',
    '159112.SZ': '债券 ETF（跟踪科创债指数），常规 10%',
    '159113.SZ': '债券 ETF（跟踪科创债指数），常规 10%',
    '159115.SZ': '债券 ETF（跟踪科创债指数），常规 10%',
    '159116.SZ': '债券 ETF（跟踪科创债指数），常规 10%',
    '159200.SZ': '债券 ETF（跟踪科创债指数），常规 10%',
    '159335.SZ': '名称含科创但不属创业板/双创指数，按常规 10% 兜底',
    '159400.SZ': '债券 ETF（跟踪科创债指数），常规 10%',
    '159600.SZ': '债券 ETF（跟踪科创债指数），常规 10%',
    '159700.SZ': '债券 ETF（跟踪科创债指数），常规 10%',
    '511120.SH': '债券 ETF（跟踪科创债指数），常规 10%',
    '511150.SH': '债券 ETF（跟踪科创债指数），常规 10%',
}
# === END GENERATED DATA ===

_BEGIN = '# === ' + 'BEGIN GENERATED DATA ==='
_END = '# === ' + 'END GENERATED DATA ==='


def _default_root() -> Path:
    """默认列存根目录：仓库根 + 配置层 ``local_store_path`` 的默认值。

    ``src/core`` 是分层最底层，导入 ``src.data`` 下的路径模块会与数据层反向
    导入 ``src.core.market_rules`` 构成包级循环依赖，且本文件不得重复写死列存
    相对路径（``tests/test_local_store_paths_guard.py`` 的硬编码基线只减不增）。
    因此相对路径取配置层默认值这一唯一来源（不读环境变量，保持「默认根」语义），
    再以仓库根为基准解析；取值与数据层 ``default_store_root()`` 一致，由
    ``tests/test_price_limit_rules.py`` 的一致性断言锁定。
    """
    from src.utils.config import DataSettings  # noqa: PLC0415 - 仅默认值路径需要

    relative = DataSettings.model_fields['local_store_path'].default
    return Path(__file__).resolve().parents[2] / str(relative)


def scan(root: Path | str | None = None) -> dict[str, Any]:
    """按名称规则扫描 ``fund_basic``，返回派生索引与来源元信息。

    只读 ``meta/fund_basic.parquet``；588/589 号段由 ``market_rules`` 按号段
    判定，不进入索引。未在 ``data/`` 中的数据不会在这里被创建或修改。
    """
    import pandas as pd  # noqa: PLC0415 - 仅本工具路径需要读 parquet

    from src.core.market_rules import (  # noqa: PLC0415 - 打破循环导入
        FUND_LIMIT_NAME_RULE_SIGNATURE,
        ExecutionRules,
    )

    base = _default_root() if root is None else Path(root)
    path = base / SOURCE_PATH
    frame = pd.read_parquet(path, columns=['ts_code', 'name', 'fund_type'])
    etf = frame[frame['fund_type'].astype(str).str.upper() == 'ETF']

    chinext: set[str] = set()
    kechuang: set[str] = set()
    excluded: dict[str, str] = {}
    for code, name in zip(etf['ts_code'], etf['name'], strict=True):
        ts_code = str(code).strip().upper()
        if ts_code.split('.')[0].startswith(('588', '589')):
            continue
        text = str(name)
        _pct, profile = ExecutionRules.classify_fund_limit(text, 'ETF')
        if profile == 'chinext':
            chinext.add(ts_code)
        elif profile == 'kechuang':
            kechuang.add(ts_code)
        elif '科创' in text:
            reason = ('债券 ETF（跟踪科创债指数），常规 10%'
                      if '科创债' in text
                      else '名称含科创但不属创业板/双创指数，按常规 10% 兜底')
            excluded[ts_code] = reason
    return {
        'chinext': frozenset(chinext),
        'kechuang': frozenset(kechuang),
        'excluded': dict(sorted(excluded.items())),
        'source_path': SOURCE_PATH,
        'source_sha256': sha256_file(path),
        'source_rows': int(len(frame)),
        'rule_signature': FUND_LIMIT_NAME_RULE_SIGNATURE,
    }


def check_fund_universe(root: Path | str | None = None) -> dict[str, Any]:
    """比对派生索引与 ``fund_basic`` 的当前名称规则结果，返回漂移清单。

    ``drift=False`` 表示索引与数据一致；漂移只报告，不自动改文件。除代码集
    差异外，还比较来源文件 SHA256 与名称规则签名：``fund_basic`` 内容变化但
    20% 代码集不变（如同类 ETF 改名）时，来源元数据同样判为过期，避免静默
    沿用旧口径。
    """
    current = scan(root)
    missing_chinext = sorted(current['chinext'] - CHINEXT_CODES)
    stale_chinext = sorted(CHINEXT_CODES - current['chinext'])
    missing_kechuang = sorted(current['kechuang'] - KECHUANG_CODES)
    stale_kechuang = sorted(KECHUANG_CODES - current['kechuang'])
    missing_excluded = sorted(set(current['excluded']) - set(EXCLUDED_CODES))
    stale_excluded = sorted(set(EXCLUDED_CODES) - set(current['excluded']))
    source_sha256_match = current['source_sha256'] == SOURCE_SHA256
    rule_signature_match = current['rule_signature'] == RULE_SIGNATURE
    drift = any((missing_chinext, stale_chinext, missing_kechuang,
                 stale_kechuang, missing_excluded, stale_excluded,
                 not source_sha256_match, not rule_signature_match))
    return {
        'drift': drift,
        'missing_chinext': missing_chinext,
        'stale_chinext': stale_chinext,
        'missing_kechuang': missing_kechuang,
        'stale_kechuang': stale_kechuang,
        'missing_excluded': missing_excluded,
        'stale_excluded': stale_excluded,
        'source_sha256_match': source_sha256_match,
        'rule_signature_match': rule_signature_match,
        'source_sha256': current['source_sha256'],
        'rule_signature': current['rule_signature'],
        'expected_source_sha256': SOURCE_SHA256,
        'expected_rule_signature': RULE_SIGNATURE,
    }


def diagnose(root: Path | str | None = None) -> dict[str, Any]:
    """只读差异诊断：把漂移拆成「源端内容变更」与「登记过期」两类。

    与 :func:`check_fund_universe` 同源（都调 :func:`scan`），不改 ``--check`` /
    ``--apply`` 的判定口径。判定顺序：

    * 行数 / 20% 代码集 / 排除集任一变化 → ``content_changed``（源端内容真的变了，
      须 ``--apply`` 后复核并提交）；
    * 以上都不变但规则签名变化 → ``rule_changed``（规则文本变了，须重新派生）；
    * 以上都不变、仅 ``source_sha256`` 不一致 → ``registration_stale``（登记过期，
      ``--apply`` 只刷新元数据，派生结果不变）；
    * 全部一致 → ``consistent``。
    """
    current = scan(root)
    rows_now = int(current['source_rows'])
    rows_expected = int(SOURCE_ROWS)

    sections: dict[str, Any] = {}
    for key, now, expected in (
            ('chinext', current['chinext'], CHINEXT_CODES),
            ('kechuang', current['kechuang'], KECHUANG_CODES),
            ('excluded', set(current['excluded']), set(EXCLUDED_CODES))):
        missing = sorted(now - expected)
        stale = sorted(expected - now)
        sections[key] = {
            'changed': bool(missing or stale),
            'missing': missing,
            'stale': stale,
            'missing_count': len(missing),
            'stale_count': len(stale),
        }

    rows_changed = rows_now != rows_expected
    sets_changed = rows_changed or any(s['changed'] for s in sections.values())
    sha_match = current['source_sha256'] == SOURCE_SHA256
    rule_match = current['rule_signature'] == RULE_SIGNATURE

    if sets_changed:
        verdict, action = 'content_changed', '源端内容变更：运行 --apply 重派生，复核代码集差异后提交'
    elif not rule_match:
        verdict, action = 'rule_changed', '名称规则签名变化：运行 --apply 重派生，确认口径变更后提交'
    elif not sha_match:
        verdict, action = 'registration_stale', '登记过期：运行 --apply 仅刷新来源元数据，派生结果不变'
    else:
        verdict, action = 'consistent', '无需动作'

    return {
        'verdict': verdict,
        'action': action,
        'source_rows': {'current': rows_now, 'expected': rows_expected,
                        'delta': rows_now - rows_expected, 'changed': rows_changed},
        'codes': sections,
        'source_sha256': {'match': sha_match, 'current': current['source_sha256'],
                          'expected': SOURCE_SHA256},
        'rule_signature': {'match': rule_match,
                           'current': current['rule_signature'],
                           'expected': RULE_SIGNATURE},
        'drift': bool(sets_changed or not sha_match or not rule_match),
    }


def _render_codes(name: str, codes: frozenset[str]) -> list[str]:
    lines = [f'{name}: frozenset[str] = frozenset({{']
    for code in sorted(codes):
        lines.append(f"    '{code}',")
    lines.append('})')
    return lines


def _render_block(payload: dict[str, Any]) -> str:
    """把扫描结果渲染成数据块文本（保持 ruff line-length=88）。"""
    lines = [
        _BEGIN,
        f"SOURCE_PATH = '{payload['source_path']}'",
        f"SOURCE_SHA256 = '{payload['source_sha256']}'",
        f"SOURCE_ROWS = {payload['source_rows']}",
        f"RULE_SIGNATURE = '{payload['rule_signature']}'",
        f"GENERATED_AT = '{payload['generated_at']}'",
        '',
        '#: 创业板指数型 ETF：2020-08-24 起 20%，此前 10%',
        *_render_codes('CHINEXT_CODES', payload['chinext']),
        '#: 双创 / 科创创业指数 ETF：上市即 20%',
        *_render_codes('KECHUANG_CODES', payload['kechuang']),
        '#: 名称含「科创」但按 10% 的显式记录（代码 → 原因），仅留证不参与判定',
    ]
    if payload['excluded']:
        lines.append('EXCLUDED_CODES: dict[str, str] = {')
        for code, reason in payload['excluded'].items():
            lines.append(f"    '{code}': '{reason}',")
        lines.append('}')
    else:
        lines.append('EXCLUDED_CODES: dict[str, str] = {}')
    lines.append(_END)
    return '\n'.join(lines)


def apply(root: Path | str | None = None) -> Path:
    """重写本文件的数据块（只改标记区间，其余代码原样保留）。"""
    from datetime import datetime  # noqa: PLC0415

    payload = scan(root)
    payload['generated_at'] = datetime.now().strftime('%Y-%m-%dT%H:%M:%S')
    path = Path(__file__).resolve()
    text = path.read_text(encoding='utf-8')
    start = text.find(_BEGIN)
    end = text.find(_END, start + len(_BEGIN))
    if start < 0 or end < 0:
        raise RuntimeError('数据块标记缺失，拒绝改写')
    new_text = text[:start] + _render_block(payload) + text[end + len(_END):]
    path.write_text(new_text, encoding='utf-8', newline='\n')
    return path


def main(argv: list[str] | None = None) -> int:
    import json  # noqa: PLC0415 - 仅 --diagnose 需要

    parser = argparse.ArgumentParser(description='场内基金 20% 幅度派生索引维护')
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--check', action='store_true', help='只比对漂移，退出码 1')
    group.add_argument('--apply', action='store_true', help='按 fund_basic 重写数据块')
    group.add_argument('--diagnose', action='store_true',
                       help='只读差异诊断，输出 JSON（区分内容变更 / 登记过期）')
    parser.add_argument('--root', default=None, help='local_store 根目录')
    args = parser.parse_args(argv)
    if args.diagnose:
        print(json.dumps(diagnose(args.root), ensure_ascii=False, indent=2))
        return 0
    if args.apply:
        path = apply(args.root)
        print(f'已重写 {path}')
        return 0
    result = check_fund_universe(args.root)
    if result['drift']:
        for key in ('missing_chinext', 'stale_chinext', 'missing_kechuang',
                    'stale_kechuang', 'missing_excluded', 'stale_excluded'):
            if result[key]:
                print(f'{key}: {",".join(result[key])}')
        if not result['source_sha256_match']:
            print(f"source_sha256: 期望 {result['expected_source_sha256']}，"
                  f"实际 {result['source_sha256']}")
        if not result['rule_signature_match']:
            print(f"rule_signature: 期望 {result['expected_rule_signature']}，"
                  f"实际 {result['rule_signature']}")
        print('基金幅度索引漂移，请运行 --apply 并提交')
        return 1
    print('基金幅度索引与 fund_basic 一致')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
