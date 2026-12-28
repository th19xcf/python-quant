"""涨跌停比例规则表回归：板块取值、制度生效日、基金与未知标的兜底。

规则唯一真源在 ``src.core.market_rules`` 的 ``BOARD_LIMIT_RULES`` /
``FUND_LIMIT_RULES``；本文件锁定表内容与推导结果，防止再次把比例写回业务逻辑。
"""
from __future__ import annotations

import ast
from datetime import date
from pathlib import Path

import pytest

from src.core.market_rules import ExecutionRules
from src.risk import PriceLimitTradable

CHINEXT_BEFORE = date(2020, 8, 21)
CHINEXT_ON = date(2020, 8, 24)
CHINEXT_AFTER = date(2020, 8, 25)


def test_board_regular_limits():
    cases = [
        ('600000.SH', 0.10),   # 沪市主板
        ('000001.SZ', 0.10),   # 深市主板
        ('688001.SH', 0.20),   # 科创板
        ('689001.SH', 0.20),   # 科创板 CDR
        ('920001.BJ', 0.30),   # 北交所
        ('900901.SH', 0.10),   # 沪市 B 股
        ('200002.SZ', 0.10),   # 深市 B 股
    ]
    for code, expected in cases:
        assert ExecutionRules.resolve_limit_pct(code, is_st=False) == expected


def test_chinext_limit_follows_registration_reform_date():
    for code in ('300001.SZ', '301001.SZ', '302132.SZ'):
        assert ExecutionRules.resolve_limit_pct(
            code, is_st=False, trade_date=CHINEXT_BEFORE) == 0.10
        assert ExecutionRules.resolve_limit_pct(
            code, is_st=False, trade_date=CHINEXT_ON) == 0.20
        assert ExecutionRules.resolve_limit_pct(
            code, is_st=False, trade_date=CHINEXT_AFTER) == 0.20
    # 无交易日上下文时取当前制度（20%）
    assert ExecutionRules.resolve_limit_pct('300001.SZ', is_st=False) == 0.20


def test_board_limit_table_expresses_effective_dates():
    rules = ExecutionRules.BOARD_LIMIT_RULES
    assert rules['创业板'][0].effective_from is None
    assert rules['创业板'][-1].limit_pct == ExecutionRules.CHINEXT_LIMIT_PCT
    assert rules['创业板'][-1].effective_from == ExecutionRules.CHINEXT_REG_DATE
    assert ExecutionRules.board_limit_pct(
        '创业板', CHINEXT_BEFORE) == 0.10
    assert ExecutionRules.board_limit_pct('创业板', CHINEXT_ON) == 0.20
    assert ExecutionRules.board_limit_pct('创业板') == 0.20


def test_fund_20_pct_rules_are_table_driven():
    cases = [
        ('588000.SH', 0.20, '科创板'),   # 科创板 ETF
        ('589850.SH', 0.20, '科创板'),
        ('159915.SZ', 0.20, '创业板'),   # 显式登记的创业板 ETF
        ('510300.SH', 0.10, '主板'),     # 常规 ETF
        ('161725.SZ', 0.10, '主板'),     # LOF
        ('150018.SZ', 0.10, '主板'),     # 分级
    ]
    for code, pct, sector in cases:
        assert ExecutionRules.resolve_limit_pct(code, is_st=True) == pct
        assert ExecutionRules.resolve_sector(code, is_st=True) == sector
        assert ExecutionRules.is_20_pct_fund(code) is (pct == 0.20)
    # 基金规则表最后一条必须是无条件兜底，避免新基金落到空匹配
    fallback = ExecutionRules.FUND_LIMIT_RULES[-1]
    assert not fallback.prefixes and not fallback.codes
    assert fallback.limit_pct == ExecutionRules.DEFAULT_LIMIT_PCT


def test_unknown_security_falls_back_explicitly():
    # 未登记个股按既有默认主板 10%，不是静默取 20% 或 30%
    assert ExecutionRules.resolve_limit_pct(
        '777001.SZ', is_st=False) == ExecutionRules.DEFAULT_LIMIT_PCT
    assert ExecutionRules.resolve_limit_pct('') == ExecutionRules.DEFAULT_LIMIT_PCT
    # 未列名基金显式按常规 10% 兜底
    assert ExecutionRules.resolve_limit_pct(
        '159999.SZ', is_st=None) == ExecutionRules.DEFAULT_LIMIT_PCT
    # 未知板块返回 None，由调用方显式回退，不得静默套用 10%
    assert ExecutionRules.board_limit_pct('未知板块') is None
    assert ExecutionRules.resolve_limit_pct_by_board('未知板块') is None


def test_fund_20_pct_derived_from_name_rule():
    """派生索引覆盖原白名单外的创业板/双创 ETF（名称含关键词即 20%）。"""
    newly_covered = (
        '159964.SZ',   # 创业板ETF平安（旧白名单外）
        '158011.SZ',   # 创业板软件ETF国泰（158 新号段）
        '159541.SZ',   # 创业板综ETF万家
        '159603.SZ',   # 科创创业ETF天弘（深市双创）
        '159781.SZ',   # 科创创业ETF易方达
    )
    for code in newly_covered:
        assert ExecutionRules.resolve_limit_pct(code, is_st=True) == 0.20
        assert ExecutionRules.resolve_sector(code, is_st=True) == '创业板'
        assert ExecutionRules.is_20_pct_fund(code) is True


def test_fund_non_20_pct_keeps_default():
    """名称含科创但非创业板/双创指数、科创债与 LOF 仍取常规 10%。"""
    cases = (
        '159335.SZ',   # 央企科创ETF融通（中证诚通央企科技创新，含主板成分）
        '159110.SZ',   # 科创债ETF万家（债券 ETF）
        '511120.SH',   # 科创债ETF广发（债券 ETF）
        '510300.SH',   # 沪深300ETF
        '160223.SZ',   # 创业板LOF（LOF 需标的指数字段，不按名称外推）
    )
    for code in cases:
        assert ExecutionRules.resolve_limit_pct(code, is_st=True) == 0.10
        assert ExecutionRules.resolve_sector(code, is_st=True) == '主板'
        assert ExecutionRules.is_20_pct_fund(code) is False


def test_fund_chinext_boundary_follows_reform_date():
    """创业板 ETF 与股票同口径：2020-08-24 前 10%，当日起 20%。"""
    assert ExecutionRules.resolve_limit_pct(
        '159915.SZ', is_st=False, trade_date=CHINEXT_BEFORE) == 0.10
    assert ExecutionRules.resolve_sector(
        '159915.SZ', is_st=False, trade_date=CHINEXT_BEFORE) == '主板'
    assert ExecutionRules.resolve_limit_pct(
        '159915.SZ', is_st=False, trade_date=CHINEXT_ON) == 0.20
    assert ExecutionRules.resolve_sector(
        '159915.SZ', is_st=False, trade_date=CHINEXT_ON) == '创业板'
    # 双创 ETF 上市即 20%，不受改革日影响
    assert ExecutionRules.resolve_limit_pct(
        '159781.SZ', is_st=False, trade_date=CHINEXT_BEFORE) == 0.20


def test_fund_name_rule_is_single_source():
    """名称关键词只在此处定义：ETF + 关键词 → 20%，其余 → 10%。"""
    assert ExecutionRules.classify_fund_limit('创业板ETF易方达', 'ETF') == (
        0.20, 'chinext')
    assert ExecutionRules.classify_fund_limit('科创创业50ETF华夏', 'ETF') == (
        0.20, 'kechuang')
    assert ExecutionRules.classify_fund_limit('双创50ETF银华', 'ETF') == (
        0.20, 'kechuang')
    assert ExecutionRules.classify_fund_limit('科创债ETF万家', 'ETF') == (
        0.10, 'default')
    # LOF 不参与名称判定（「创业板定开」为主动管理，需标的指数信息）
    assert ExecutionRules.classify_fund_limit('创业板定开南方', 'LOF') == (
        0.10, 'default')


def test_fund_unmatched_uses_last_rule_as_explicit_fallback():
    """无法判定的基金必须命中表尾兜底规则，并带可读理由（不是静默 10%）。"""
    fallback = ExecutionRules.FUND_LIMIT_RULES[-1]
    for code in ('159335.SZ', '510300.SH', '160223.SZ', '159999.SZ'):
        rule = ExecutionRules.resolve_fund_rule(code)
        assert rule is fallback
        assert rule.limit_pct == ExecutionRules.DEFAULT_LIMIT_PCT
        assert '兜底' in rule.basis


def test_fund_limit_universe_matches_fund_basic():
    """派生索引必须与 fund_basic 的当前名称规则结果一致（数据存在时）。"""
    root = Path(__file__).resolve().parents[1] / 'data' / 'local_store'
    if not (root / 'meta' / 'fund_basic.parquet').is_file():
        pytest.skip('无本地 fund_basic')
    from src.core.fund_limit_universe import check_fund_universe

    result = check_fund_universe()
    assert not result['drift'], {
        key: result[key] for key in result if key.startswith(('missing', 'stale'))
        and result[key]
    }


def test_fund_limit_universe_has_no_data_layer_dependency():
    """派生索引模块不得依赖 ``src.data``，否则 core↔data 包级循环依赖回潮。

    ``src.data`` 有 5 处反向导入 ``src.core.market_rules``；本模块若再导入
    ``src.data.local_store.paths``（含函数内延迟导入，分层守卫同样会命中），
    包级 SCC 会把 ``src/core`` 与 ``src/data`` 绑成环，core 无法独立导入。
    """
    src_root = Path(__file__).resolve().parents[1]
    path = src_root / 'src' / 'core' / 'fund_limit_universe.py'
    tree = ast.parse(path.read_text(encoding='utf-8'))
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported |= {alias.name for alias in node.names}
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.add(node.module)
    leaking = sorted(
        mod for mod in imported
        if mod == 'src.data' or mod.startswith('src.data.'))
    assert not leaking, f'fund_limit_universe 不得导入 src.data（循环依赖）：{leaking}'

    # 自行解析的默认列存根必须与 data 层唯一来源同值，防止布局漂移成双轨。
    from src.core import fund_limit_universe as universe
    from src.data.local_store.paths import default_store_root

    assert universe._default_root() == default_store_root()


def _stable_universe_payload(**overrides):
    """以生成文件的常量构造「代码集完全一致」的 scan 结果。"""
    import src.core.fund_limit_universe as universe

    payload = {
        'chinext': universe.CHINEXT_CODES,
        'kechuang': universe.KECHUANG_CODES,
        'excluded': dict(universe.EXCLUDED_CODES),
        'source_path': universe.SOURCE_PATH,
        'source_sha256': universe.SOURCE_SHA256,
        'source_rows': universe.SOURCE_ROWS,
        'rule_signature': universe.RULE_SIGNATURE,
    }
    payload.update(overrides)
    return payload


def test_fund_limit_universe_detects_source_sha_drift(monkeypatch):
    """代码集不变但来源 SHA 变化，也必须判漂移（来源元数据不能静默过期）。"""
    import src.core.fund_limit_universe as universe

    monkeypatch.setattr(universe, 'scan', lambda root=None: _stable_universe_payload(
        source_sha256='0' * 64))
    result = universe.check_fund_universe()
    assert result['drift'] is True
    assert result['source_sha256_match'] is False
    assert result['rule_signature_match'] is True
    assert not any(result[key] for key in (
        'missing_chinext', 'stale_chinext', 'missing_kechuang',
        'stale_kechuang', 'missing_excluded', 'stale_excluded'))


def test_fund_limit_universe_detects_rule_signature_drift(monkeypatch):
    """名称规则签名变化时，即使代码集与来源都不变也必须判漂移。"""
    import src.core.fund_limit_universe as universe

    monkeypatch.setattr(universe, 'scan', lambda root=None: _stable_universe_payload(
        rule_signature='fund-limit-name-rule-v2'))
    result = universe.check_fund_universe()
    assert result['drift'] is True
    assert result['rule_signature_match'] is False
    assert result['source_sha256_match'] is True


def test_fund_limit_universe_reports_source_change_with_stable_codes(monkeypatch):
    """名单不变、仅来源变化时也能报出漂移（不被代码集比较掩盖）。"""
    import src.core.fund_limit_universe as universe

    changed = _stable_universe_payload(
        source_sha256='1' * 64,
        rule_signature='fund-limit-name-rule-v2')
    monkeypatch.setattr(universe, 'scan', lambda root=None: changed)
    result = universe.check_fund_universe()
    assert result['drift'] is True
    assert 'source_sha256' in result
    assert result['expected_source_sha256'] == universe.SOURCE_SHA256
    assert result['expected_rule_signature'] == universe.RULE_SIGNATURE


def test_fund_limit_universe_diagnose_registration_stale(monkeypatch):
    """仅来源 SHA 变化：判「登记过期」，代码集与行数都不动。"""
    import src.core.fund_limit_universe as universe

    monkeypatch.setattr(universe, 'scan', lambda root=None: _stable_universe_payload(
        source_sha256='0' * 64))
    result = universe.diagnose()
    assert result['verdict'] == 'registration_stale'
    assert result['drift'] is True
    assert result['codes']['chinext']['changed'] is False
    assert result['source_rows']['changed'] is False


def test_fund_limit_universe_diagnose_content_change(monkeypatch):
    """行数或代码集变化：判「源端内容变更」，并给出差值明细。"""
    import src.core.fund_limit_universe as universe

    changed = _stable_universe_payload(source_rows=universe.SOURCE_ROWS + 1)
    changed['chinext'] = universe.CHINEXT_CODES - {'159009.SZ'}
    monkeypatch.setattr(universe, 'scan', lambda root=None: changed)
    result = universe.diagnose()
    assert result['verdict'] == 'content_changed'
    assert result['source_rows']['delta'] == 1
    assert result['codes']['chinext']['missing'] == []
    assert result['codes']['chinext']['stale'] == ['159009.SZ']


def test_fund_limit_universe_diagnose_rule_change(monkeypatch):
    """派生集合一致但规则签名变了：判「规则变化」，不混同为内容变更。"""
    import src.core.fund_limit_universe as universe

    monkeypatch.setattr(universe, 'scan', lambda root=None: _stable_universe_payload(
        rule_signature='fund-limit-name-rule-v2'))
    result = universe.diagnose()
    assert result['verdict'] == 'rule_changed'
    assert result['rule_signature']['match'] is False


def test_fund_limit_universe_diagnose_consistent(monkeypatch):
    import src.core.fund_limit_universe as universe

    monkeypatch.setattr(universe, 'scan', lambda root=None: _stable_universe_payload())
    result = universe.diagnose()
    assert result['verdict'] == 'consistent'
    assert result['drift'] is False


def test_fund_limit_universe_diagnose_cli_emits_json(monkeypatch, capsys):
    """--diagnose 只读输出结构化 JSON，退出码 0。"""
    import json

    import src.core.fund_limit_universe as universe

    monkeypatch.setattr(universe, 'scan', lambda root=None: _stable_universe_payload(
        source_sha256='0' * 64))
    assert universe.main(['--diagnose']) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload['verdict'] == 'registration_stale'


def test_risk_table_is_derived_from_same_source():
    limits = PriceLimitTradable.DEFAULT_LIMITS
    probes = {
        '主板': '600000.SH',
        '创业板': '300001.SZ',
        '科创板': '688001.SH',
        '北交所': '920001.BJ',
        'ST': '600000.SH',
    }
    for sector, probe in probes.items():
        is_st = sector == 'ST'
        assert limits[sector] == ExecutionRules.resolve_limit_pct(
            probe, is_st=is_st, trade_date=CHINEXT_AFTER if sector == '创业板' else None)
        assert ExecutionRules.resolve_sector(
            probe, is_st=is_st,
            trade_date=CHINEXT_AFTER if sector == '创业板' else None) == sector
