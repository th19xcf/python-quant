"""指数估值 / 个股资金流 / 北向日更接线测试（2026-12-18）。"""

from src.data.dataset_contracts import (
    STEP_DATASETS,
    contract_for_key,
    step_declaration_gaps,
)

import tools.daily_update as du


def test_step_registered_and_non_fatal():
    critical = {key: flag for key, _, flag in du.STEP_PLAN}
    assert critical['fundflow_valuation'] is False


def test_step_declares_three_datasets():
    assert set(STEP_DATASETS['fundflow_valuation']) == {
        'index_valuation_daily', 'stock_moneyflow_daily', 'northbound_daily'}


def test_step_declarations_cover_literal_writes():
    assert step_declaration_gaps() == []


def test_aux_outputs_include_tables_and_sidecars():
    for key in ('index_valuation_daily', 'stock_moneyflow_daily', 'northbound_daily'):
        pattern = contract_for_key(key).pattern
        assert pattern in du.AUX_FUNDFLOW_OUTPUTS
        assert pattern.replace('.parquet', '.manifest.json') in du.AUX_FUNDFLOW_OUTPUTS
