"""执行规则关键日期从 ``config/execution_rules.json`` 复核（TD-B-13）。"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pytest

from src.core import market_rules
from src.core.market_rules import DEFAULT_RULE_DATES, ExecutionRules, load_rule_dates

CONFIG = Path(__file__).resolve().parents[1] / 'config' / 'execution_rules.json'


def test_repo_config_matches_class_constants():
    payload = json.loads(CONFIG.read_text(encoding='utf-8'))
    assert payload['st_main_relax_date'] == ExecutionRules.ST_MAIN_RELAX_DATE.isoformat()
    assert payload['chinext_reg_date'] == ExecutionRules.CHINEXT_REG_DATE.isoformat()


def test_class_constants_loaded_through_loader():
    assert market_rules._RULE_DATES == load_rule_dates()
    assert ExecutionRules.ST_MAIN_RELAX_DATE == load_rule_dates()['st_main_relax_date']
    assert ExecutionRules.CHINEXT_REG_DATE == load_rule_dates()['chinext_reg_date']


def test_custom_path_overrides(tmp_path):
    path = tmp_path / 'execution_rules.json'
    path.write_text(json.dumps({
        'st_main_relax_date': '2030-01-02',
        'chinext_reg_date': '2021-03-04',
    }, ensure_ascii=False), encoding='utf-8')
    assert load_rule_dates(path) == {
        'st_main_relax_date': date(2030, 1, 2),
        'chinext_reg_date': date(2021, 3, 4),
    }


def test_missing_file_falls_back_to_defaults(tmp_path):
    assert load_rule_dates(tmp_path / 'missing.json') == DEFAULT_RULE_DATES


def test_invalid_date_rejected(tmp_path):
    path = tmp_path / 'execution_rules.json'
    path.write_text('{"st_main_relax_date": "2026/07/06"}', encoding='utf-8')
    with pytest.raises(ValueError, match='st_main_relax_date'):
        load_rule_dates(path)


def test_default_behaviour_unchanged_at_st_boundary():
    # 2026-07-05 主板 ST 仍收窄到 5%，2026-07-06 起放宽到 10%。
    assert ExecutionRules.resolve_limit_pct(
        '600000.SH', is_st=True, trade_date=date(2026, 7, 5)) == 0.05
    assert ExecutionRules.resolve_limit_pct(
        '600000.SH', is_st=True, trade_date=date(2026, 7, 6)) == 0.10
