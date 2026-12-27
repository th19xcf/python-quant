"""守护用例：因子方向的「定义一致性」，IC 符号只作观察项。

口径（2026-12-27 修正）：**因子方向由因子定义决定，不得由样本内 IC 符号反推**。
旧版把「registry 标记 / 活配置 direction / 固定 IC 快照符号三者同号」当硬断言，
实际等于逼着用同一段样本的 IC 反推方向（= 事后调参，样本内自我确认）。
现把 IC 符号与方向的一致性降级为观察项，只写日志与 warning，不让测试红。

硬校验只有两件事：

1. **覆盖**：IC 快照的因子字段集合 ⊇ 配置里全部打分因子键（没有实测值不许进配置）；
2. **新鲜度**：配置 mtime 晚于快照时告警（提示重导出快照，不阻断）。

附带保留的定义一致性校验（与 IC 无关）：registry 标记与配置 direction 同号、
同一因子跨档位 direction 一致。

观察项：IC 符号与配置方向不一致时，命中项写进 ``work/因子方向IC观察_<日期>.log``
并 ``warnings.warn``，测试照常通过。

只读：不修改配置、不写 data/（仅追加 work/ 观察日志）。
"""

from __future__ import annotations

import json
import warnings
from datetime import date
from pathlib import Path

from src.advice.config import default_config
from src.quant.factor_lib import registry
from src.quant.factor_lib.factors import load_all

ROOT = Path(__file__).resolve().parents[1]
SNAPSHOT_GLOB = '因子IC快照_*.json'
CONFIG_PATH = ROOT / 'config' / 'advice_score_weights.json'
OBSERVATION_LOG = ROOT / 'work' / f'因子方向IC观察_{date.today().isoformat()}.log'
#: 观察项的参考持有期（long 档 60 日）
REFERENCE_HORIZON = 60
REG_SIGN = {'+': 1, '-': -1}

#: registry 登记为 '?'（未定）的生产因子：无法参与方向比对。集合型断言保证
#: 任何一方补标记后本用例立即失败，逼迫同步另外两方，而不是悄悄多出一条新口径。
KNOWN_UNMARKED: frozenset[str] = frozenset({
    'qlib_rsqr20', 'qlib_rsqr10', 'gtja_003', 'gtja_024', 'a101_024',
    'gtja_010', 'a101_012', 'a101_042', 'gtja_012', 'gtja_041',
})

#: 未进 factor_lib 登记簿的生产因子（legacy 12 因子在 ``src/alpha/factors/``，
#: 本就没有 registry 标记）。
KNOWN_UNREGISTERED: frozenset[str] = frozenset({
    'momentum_1m', 'momentum_3m', 'momentum_6m', 'momentum_12m',
    'trend_slope_60', 'ma20_gap', 'rsi_14', 'sharpe_ratio_20',
    'volatility_20', 'max_drawdown_20', 'atr_pct', 'volume_momentum_20',
})


def _snapshot_path() -> Path:
    """取 docs/ 下最新的 IC 快照（重导出为 v2 后自动切换，避免读旧值）。"""
    files = sorted(ROOT.joinpath('docs').glob(SNAPSHOT_GLOB))
    assert files, f'docs/ 下找不到 {SNAPSHOT_GLOB}，方向判定缺少固定参照'
    return files[-1]


def _config_directions() -> dict[str, set[float]]:
    """列名 -> 各档位 direction 集合（同一因子跨档必须一致）。"""
    out: dict[str, set[float]] = {}
    for tier in default_config().tiers.values():
        for spec in tier.factors:
            out.setdefault(spec.column, set()).add(float(spec.direction))
    return out


def test_ic_snapshot_covers_every_scored_factor() -> None:
    """凡参与打分的因子都必须在固定 IC 快照里，否则方向判定没有依据。"""
    snap = json.loads(_snapshot_path().read_text(encoding='utf-8'))
    factors = snap['factors']
    missing = sorted(set(_config_directions()) - set(factors))
    assert not missing, (
        f'IC 快照缺这些打分因子的实测值：{missing}\n'
        f'新增因子必须先补 OOS IC 实测并写进 {_snapshot_path().name}，'
        '不允许在没有实测符号的情况下进配置。')


def snapshot_freshness_warning(snapshot_mtime: float,
                              config_mtime: float) -> str | None:
    """打分权重配置晚于 IC 快照时返回告警文案（只告警、不失败）。"""
    if config_mtime > snapshot_mtime:
        return (f'{CONFIG_PATH.name} 的 mtime 晚于 IC 快照，'
                '快照可能没覆盖最新因子集或最新方向，请重新导出 OOS IC 快照')
    return None


def test_snapshot_freshness_against_config_mtime() -> None:
    """快照与配置的先后关系：配置更新在后即告警（不阻断，提示重导出）。"""
    snapshot = _snapshot_path()
    message = snapshot_freshness_warning(
        snapshot.stat().st_mtime, CONFIG_PATH.stat().st_mtime)
    if message:
        warnings.warn(message, UserWarning, stacklevel=2)


def test_freshness_warning_covers_both_branches() -> None:
    assert snapshot_freshness_warning(100.0, 200.0) is not None
    assert snapshot_freshness_warning(200.0, 100.0) is None


def test_registry_and_config_directions_agree() -> None:
    """registry 标记与活配置 direction 必须同号（定义一致性，与 IC 无关）。"""
    load_all()
    config = _config_directions()

    problems: list[str] = []
    unmarked: set[str] = set()
    unregistered: set[str] = set()

    for column, dirs in sorted(config.items()):
        if len(dirs) != 1:
            problems.append(f'{column}: 跨档位 direction 不一致 {sorted(dirs)}')
            continue
        cfg_direction = dirs.pop()
        cfg_sign = 1 if cfg_direction > 0 else -1
        try:
            spec = registry.get_spec(column)
        except KeyError:
            spec = None

        if spec is None:
            unregistered.add(column)
            continue
        reg_sign = REG_SIGN.get(spec.direction)
        if reg_sign is None:
            unmarked.add(column)
        elif cfg_sign != reg_sign:
            problems.append(
                f'{column}: registry={spec.direction!r}（{reg_sign:+d}）与 '
                f'配置 direction={cfg_direction:+.0f} 不同号')

    assert not problems, (
        '因子方向定义不一致（registry / 配置）：\n  ' + '\n  '.join(problems)
        + '\n处置：方向由因子定义决定，改定义须同时改 registry 与权重配置；'
          '不得用样本内 IC 符号反推方向。')

    assert unmarked == set(KNOWN_UNMARKED), (
        f'registry 未定方向（?）的生产因子集合发生变化：\n'
        f'  实际 {sorted(unmarked)}\n'
        f'  预期 {sorted(KNOWN_UNMARKED)}\n'
        '补标记时须同步更新 KNOWN_UNMARKED（方向按定义给，不按 IC 符号给）。')

    assert unregistered == set(KNOWN_UNREGISTERED), (
        f'未进 factor_lib 登记簿的生产因子集合发生变化：\n'
        f'  实际 {sorted(unregistered)}\n'
        f'  预期 {sorted(KNOWN_UNREGISTERED)}\n'
        '新增生产因子应先进 registry 登记（含 direction），再更新本清单。')


def ic_direction_observations() -> list[str]:
    """IC 符号与配置方向不一致的因子清单（观察项，不是失败条件）。"""
    snap = json.loads(_snapshot_path().read_text(encoding='utf-8'))
    factors = snap['factors']
    lines: list[str] = []
    for column, dirs in sorted(_config_directions().items()):
        if len(dirs) != 1:
            continue
        cfg_direction = next(iter(dirs))
        ic = factors[column][f'h{REFERENCE_HORIZON}']['oos_ic']
        cfg_sign = 1 if cfg_direction > 0 else -1
        ic_sign = 1 if ic > 0 else (-1 if ic < 0 else 0)
        if cfg_sign == ic_sign:
            continue
        lines.append(
            f'{column}: 配置 direction={cfg_direction:+.0f} / '
            f'h{REFERENCE_HORIZON} OOS IC {ic:+.5f}（反号，观察事实，不作方向依据）')
    return lines


def test_ic_sign_vs_direction_is_observation_only() -> None:
    """IC 符号与方向反号只记观察日志 + warning，不阻断测试。"""
    lines = ic_direction_observations()
    header = [
        f'# 因子方向 × h{REFERENCE_HORIZON} OOS IC 观察项（{date.today().isoformat()}）',
        f'# 快照：{_snapshot_path().name}',
        '# 口径：因子方向由定义决定，不得由样本内 IC 符号反推；以下反号项仅为观察事实。',
    ]
    OBSERVATION_LOG.parent.mkdir(parents=True, exist_ok=True)
    OBSERVATION_LOG.write_text(
        '\n'.join(header + (lines or ['（无命中）'])) + '\n', encoding='utf-8')
    if lines:
        warnings.warn(
            f'{len(lines)} 个因子 direction 与 h{REFERENCE_HORIZON} OOS IC 反号，'
            f'已写入 {OBSERVATION_LOG}（观察项，不判失败）',
            UserWarning, stacklevel=2)
    assert OBSERVATION_LOG.exists()
