#!/usr/bin/env python3
"""研究入口取数守卫：禁读清单、safe_read() 与 read_parquet 静态扫描。"""

import pytest

from tools.research.safe_read import (
    FORBIDDEN_PATTERNS,
    ForbiddenReadError,
    forbidden_hits,
    safe_read,
    scan_repository,
    scan_source,
)


def test_forbidden_list_loaded():
    """清单必须包含施工图定义的核心片段，且不允许为空。"""
    assert FORBIDDEN_PATTERNS
    assert {'_backup', '_staging', 'fwd_ret', 'label'} <= set(FORBIDDEN_PATTERNS)


def test_scanner_flags_literals_fstrings_and_constants():
    """扫描器要能识别字面量、f-string 片段与模块级常量三种写法，且不误报写调用。"""
    source = (
        "from pathlib import Path\n"
        "STAGE = Path('work/_staging')\n"
        "def f(root):\n"
        "    a = pl.read_parquet(STAGE / 'labels_oo_h20.parquet')\n"
        "    b = pl.read_parquet(f'{root}/analysis_monthly/fwd_ret_d20.parquet')\n"
        "    c = pl.read_parquet('data/local_store/quotes.parquet')\n"
        "    d = pl.DataFrame().write_parquet('_backup/x.parquet')\n"
        "    return a, b, c, d\n"
    )
    hits = scan_source(source, 'demo.py')
    assert {line for _, line, _ in hits} == {4, 5}
    assert {token for _, _, tokens in hits for token in tokens} == {'_staging', 'label', 'fwd_ret'}


def test_safe_read_blocks_forbidden_paths():
    """命中清单直接抛异常；显式 allow 后才放行。"""
    with pytest.raises(ForbiddenReadError):
        safe_read('work/_staging/panel.parquet')
    assert forbidden_hits('work/_staging/panel.parquet', allow=('_staging',)) == []
    assert forbidden_hits('data/local_store/quotes.parquet') == []


# 冻结白名单：(相对仓库根的路径, 命中片段)，只减不增。
# 2026-11-30 首扫 15 条并逐条定性：
# - 研究脚本读取自身产出的 _staging 面板（pre_h20、因子面板等）属中间产物读取，
#   不是未来信息，归为结构性误伤；
# - label 读取（labels_oo_h20 等）只用于事后评估，未作为因子构造输入，属合规用途；
# - st_gapfill：2026-11-30 已改为以当前正式表为基座、只追加缺失行，不再读 *_backup*，
#   该条从白名单移除；
# - _oneshot 历史回填与 anomalies 事件构建读 _staging 抓取件后落正式表，属合规 ETL。
FROZEN_WHITELIST = frozenset({
    ('tools/_oneshot/backfill_financials_history_sina.py', '_staging'),
    ('tools/anomalies/build_no_ex_rights_events.py', '_staging'),
    ('tools/research/domain_composite/run_domain.py', '_staging'),
    ('tools/research/domain_composite/run_domain.py', 'label'),
    ('tools/research/eval_factor_candidates.py', '_staging'),
    ('tools/research/event_overlay/run_overlay_portfolio.py', '_staging'),
    ('tools/research/l1_baseline/old_vs_new_49.py', '_staging'),
    ('tools/research/l1_baseline/old_vs_new_49.py', 'label'),
    ('tools/research/l1_baseline/orient_scan.py', '_staging'),
    ('tools/research/l1_baseline/orient_scan.py', 'label'),
    ('tools/research/l1_baseline/run_l1.py', '_staging'),
    ('tools/research/l1_baseline/run_l1.py', 'label'),
    ('tools/research/l1_baseline/turnover_curve.py', '_staging'),
    ('tools/research/l1_baseline/turnover_curve.py', 'label'),
})


def _forbidden_pairs() -> set:
    """全仓扫描结果压成 (文件, 命中片段) 集合，行号漂移不影响比对。"""
    return {
        (path, token)
        for path, _, tokens in scan_repository()
        for token in tokens
    }


def test_no_new_direct_forbidden_reads():
    """全仓扫一遍：不得新增直接读取禁读路径的 read_parquet 调用。"""
    current = _forbidden_pairs()
    new_violations = current - FROZEN_WHITELIST
    assert not new_violations, (
        '检测到新增直接读取禁读路径（研究脚本请改走 tools/research/safe_read.py，'
        '确需读取时用 allow= 显式声明）：\n'
        + '\n'.join(f'  {path} -> {token}' for path, token in sorted(new_violations))
    )
    stale = FROZEN_WHITELIST - current
    assert not stale, (
        '以下白名单命中已被消除，请同步从 FROZEN_WHITELIST 移除（只减不增）：\n'
        + '\n'.join(f'  {path} -> {token}' for path, token in sorted(stale))
    )


def test_backtest_entrypoints_have_no_forbidden_reads():
    """P1 验收机检：回测入口直接读禁读路径必须为 0 命中。

    口径依据：评估文档 §二否决「全仓禁直接 read_parquet」，替代方案为
    静态 lint + 白名单只减不增 + 研究入口 safe_read() 封装；故只扫回测入口。
    """
    from tools.research.safe_read import BACKTEST_ENTRYPOINTS, scan_entrypoints

    assert 'tools/run_backtest_spec.py' in BACKTEST_ENTRYPOINTS
    assert 'src/quant/strategy_lab/backtest.py' in BACKTEST_ENTRYPOINTS
    assert scan_entrypoints() == []
