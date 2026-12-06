"""pooled_cash 单一默认、外规配方口径与旧调用不漂移。"""

import inspect
import json
from pathlib import Path

from src.backtest.engine.execution_constants import DEFAULT_POOLED_CASH
from src.backtest.engine.execution_core import EventBacktestRunner
from src.backtest.engine.execution_types import AccountBook
from src.backtest.engine.portfolio_backtest_engine import PortfolioBacktestEngine
from src.backtest.runner.recipe import _parse_portfolio
from src.quant.strategy_lab.cli import SAMPLE_RULE
from src.quant.strategy_lab.rules import DEFAULT_PORTFOLIO, validate_rule
from tools import recipe_builder_page

RULES_DIR = Path(__file__).resolve().parents[1] / 'config' / 'strategy_lab' / 'rules'


def test_runtime_defaults_share_one_source():
    """引擎、spec、recipe、strategy_lab 的兜底必须同源且为 False。"""
    assert DEFAULT_POOLED_CASH is False
    assert DEFAULT_PORTFOLIO['pooled_cash'] is DEFAULT_POOLED_CASH
    assert _parse_portfolio(
        '10 亿,价格取整按手', 1)['pooled_cash'] is DEFAULT_POOLED_CASH
    for func in (AccountBook.__init__, EventBacktestRunner.run,
                 PortfolioBacktestEngine.run_backtest):
        assert (inspect.signature(func).parameters['pooled_cash'].default
                is DEFAULT_POOLED_CASH)


def test_recipe_builder_default_uses_same_source():
    """外规配方生成页的「重置」口径不得另立 True 默认。"""
    assert recipe_builder_page.build_default()['pooled'] is DEFAULT_POOLED_CASH


def test_sample_rule_keeps_old_pooled_semantics_explicitly():
    """``--sample`` 旧默认是共用现金池，统一默认后必须显式写死防漂移。"""
    assert validate_rule(SAMPLE_RULE)['portfolio']['pooled_cash'] is True


def test_external_rules_declare_pooled_cash_explicitly():
    """config 下外部规则必须显式声明，不能依赖兜底值。"""
    files = sorted(RULES_DIR.glob('*.json'))
    assert files, '策略规则目录为空'
    for path in files:
        raw = json.loads(path.read_text(encoding='utf-8'))
        assert 'pooled_cash' in raw.get('portfolio', {}), path.name
