"""`technical_v2` 幽灵登记下线与 `CATEGORY_LABELS` 补齐的回归。

背景：2026-12-19 盘点（`因子与策略实现度_2026-12-19.md` §6 第 1 条）确认
`technical_v2` 是 7 条幽灵登记——文件头自述「未被任何生产入口引用」，却仍由
`factors/__init__.py` 导入即注册，`evaluate_all()` 会把它和 `technical` 的
BOLL/ATR/MA_GAP/MACD/VOL 各算一遍（同指标不同口径，不能合并数值）。

处置：`factors/__init__.py` 不再导入该模块（默认登记簿 183 → 176，可计算
177 → 170），`CATEGORY_LABELS` 补上 `technical_v2` 中文标签以便显式登记或
历史产物渲染；模块文件保留作口径对照。
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

#: 下线的 7 条幽灵登记（`technical.py` 同名 v1 因子仍在册）。
GHOSTS = (
    'tech_boll_pos_20_v2', 'tech_atr_14_pct_v2', 'tech_ma_gap_5_20_v2',
    'tech_ema_bias_20_v2', 'tech_macd_hist_v2', 'tech_vol_20_v2',
    'tech_ma_cross_5_20_v2',
)


def _loaded():
    sys.path.insert(0, str(ROOT))
    from src.quant.factor_lib.factors import load_all
    from src.quant.factor_lib.registry import all_specs

    load_all()
    return all_specs()


def test_ghost_registrations_are_gone():
    specs = _loaded()
    names = {spec.name for spec in specs}
    assert not (set(GHOSTS) & names), '幽灵登记仍在册'
    assert not [spec for spec in specs if spec.category == 'technical_v2']


def test_registry_counts_after_cleanup():
    specs = _loaded()
    # 183 = 183（含 v2 的 7 条）− 7 + 2（2026-12-29 新增 a101_052/a101_088）
    #       + 5（2026-12-29 第二批：a101_029/a101_056/a101_092、ff_profitability_roe、
    #       ff_value_dy）；
    # 可计算 180 = 183 − 3 条 unavailable
    # （2026-12-23 清账：ff_size/ff_value_bp/ff_value_ep 补 builder 改判可算；
    #  剩余 unavailable 为 gtja_005（a101_026 别名）、gtja_030、ff_investment）
    assert len(specs) == 183
    assert len([spec for spec in specs if spec.computable]) == 180
    unavailable = sorted(spec.name for spec in specs if not spec.computable)
    assert unavailable == ['ff_investment', 'gtja_005', 'gtja_030']
    by_category = {}
    for spec in specs:
        by_category[spec.category] = by_category.get(spec.category, 0) + 1
    assert by_category == {'alpha101': 72, 'alpha158': 52, 'gtja191': 36,
                           'technical': 11, 'famafrench': 12}


def test_category_label_covers_technical_v2():
    from src.quant.factor_lib.registry import CATEGORY_LABELS

    assert CATEGORY_LABELS['technical_v2'] == '技术指标 v2'
    for category in ('alpha101', 'gtja191', 'alpha158', 'technical',
                     'famafrench', 'strategy'):
        assert category in CATEGORY_LABELS


def test_package_no_longer_exports_technical_v2():
    sys.path.insert(0, str(ROOT))
    from src.quant.factor_lib import factors as factors_pkg

    assert 'technical_v2' not in factors_pkg.__all__
    assert not hasattr(factors_pkg, 'technical_v2')


def test_importing_default_registry_does_not_load_ghost_module():
    code = (
        f'import sys; sys.path.insert(0, {str(ROOT)!r})\n'
        'import src.quant.factor_lib.factors as f\n'
        'f.load_all()\n'
        'print("src.quant.factor_lib.factors.technical_v2" in sys.modules)\n'
    )
    out = subprocess.run([sys.executable, '-c', code], capture_output=True, text=True,
                         cwd=str(ROOT), check=True).stdout.strip().splitlines()[-1]
    assert out == 'False', '默认登记链路仍在导入 technical_v2'
