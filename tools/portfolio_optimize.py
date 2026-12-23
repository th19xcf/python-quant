#!/usr/bin/env python3
"""组合优化命令行（研究 / 组合构建工具，只读，不接入主回测）。

输入（CSV / JSON）：
    --returns            收益矩阵 CSV（行=日期，列=资产；首行可为表头）
    --covariance         协方差矩阵 CSV（方阵；首行/首列可为标签）
    --expected-returns   预期收益 CSV（``asset,value`` 两列，或与资产同序的单列）
    --industry-map       行业映射 JSON，如 ``{"AAA": "银行"}``
    --industry-caps      行业上限 JSON，如 ``{"银行": 0.3}``

输出：JSON（默认 stdout，可用 ``--output`` 落盘），含权重、组合收益 /
波动 / Sharpe、风险贡献、收敛判定（``converged`` / ``convergence``）、
结构化求解状态 ``solver_state``（``solver`` / ``success`` / ``status_code`` /
``nit`` / ``message`` / ``objective`` / ``n_nonzero`` / ``allow_nonconverged``）
与求解诊断。求解状态旁车可用 ``--json-out`` 指定路径，缺省随 ``--output``
写同名 ``<输出名>.solver.json``。
缺少输入或样本不足时输出 ``status=error`` 与 ``code=requires_data``，不伪造权重。

退出码：0 收敛成功（或 ``--allow-nonconverged`` 显式放行）、2 缺数据 / 输入
非法、3 可选后端不可用、4 求解失败 / 约束不可行 / 求解状态字段缺失、5 未收敛
（默认拦截）。
未收敛时默认不给权重；``--allow-nonconverged`` 放行后 stdout（``--output``
时）与 JSON 的 ``warnings`` / ``convergence`` 里同时留证。

用法::

    python tools/portfolio_optimize.py \\
        --returns work/returns.csv \\
        --expected-returns work/mu.csv \\
        --method max_sharpe --max-weight 0.2
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.portfolio import (  # noqa: E402
    BACKENDS,
    METHODS,
    OptimizationFailedError,
    PortfolioError,
    PortfolioInputError,
    RequiresDataError,
    optimize_portfolio,
)

_EXIT_CODES = {
    'requires_data': 2,
    'invalid_input': 2,
    'backend_unavailable': 3,
    'backend_method_unsupported': 3,
    'optimization_failed': 4,
    'not_converged': 5,
}

#: 质量闸门要求的求解状态字段；缺任一即判失败。
SOLVER_STATE_FIELDS = (
    'solver', 'success', 'status_code', 'nit', 'message',
    'objective', 'n_nonzero', 'allow_nonconverged',
)


def check_solver_state(payload: dict[str, Any]) -> None:
    """质量闸门：求解状态字段缺失判失败；未收敛且未显式放行判失败。

    未收敛判定沿用退出码 5 的既有语义（``code='not_converged'``），不另造口径。
    """
    state = payload.get('solver_state')
    if not isinstance(state, dict):
        raise OptimizationFailedError('优化器输出缺少求解状态块 solver_state')
    missing = [field for field in SOLVER_STATE_FIELDS if field not in state]
    if missing:
        raise OptimizationFailedError(f'优化器输出缺求解状态字段：{missing}')
    if not bool(state.get('success')) and not bool(
            state.get('allow_nonconverged')):
        raise OptimizationFailedError(
            '求解器未收敛（success=False，'
            f'status={state.get("status_code")}）且未显式放行 '
            '--allow-nonconverged',
            code='not_converged',
        )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description='组合优化（最大 Sharpe / 最小波动 / 风险平价），只读研究工具')
    parser.add_argument('--returns', type=Path, help='收益矩阵 CSV（行=日期，列=资产）')
    parser.add_argument('--covariance', type=Path, help='协方差矩阵 CSV（方阵）')
    parser.add_argument('--expected-returns', type=Path, required=True,
                        help='预期收益 CSV（asset,value 或单列）')
    parser.add_argument('--assets', help='逗号分隔的资产名；矩阵无表头时使用')
    parser.add_argument('--method', choices=METHODS, default='max_sharpe')
    parser.add_argument('--covariance-method', choices=('sample', 'ledoit_wolf'),
                        default='sample')
    parser.add_argument('--max-weight', type=float, help='单票上限（0, 1]')
    parser.add_argument('--lower', type=float, default=0.0, help='权重下界，默认 0')
    parser.add_argument('--upper', type=float, default=1.0, help='权重上界，默认 1')
    parser.add_argument('--risk-free-rate', type=float, default=0.0)
    parser.add_argument('--industry-map', type=Path, help='行业映射 JSON')
    parser.add_argument('--industry-caps', type=Path, help='行业上限 JSON')
    parser.add_argument('--backend', choices=BACKENDS, default='native')
    parser.add_argument(
        '--analytic-gradient', action='store_true',
        help='原生后端启用目标函数解析梯度（默认有限差分，与基线一致）')
    parser.add_argument(
        '--allow-nonconverged', action='store_true',
        help='显式放行未收敛解（默认拦截并退出码 5）；放行时在输出中留证')
    parser.add_argument('--output', type=Path, help='结果 JSON 输出路径；缺省 stdout')
    parser.add_argument(
        '--json-out', type=Path, dest='json_out',
        help='求解状态旁车 JSON 路径；缺省时随 --output 写 <输出名>.solver.json')
    return parser


def _is_number(value: str) -> bool:
    try:
        float(value)
    except (TypeError, ValueError):
        return False
    return True


def _read_csv_rows(path: Path) -> list[list[str]]:
    with path.open('r', encoding='utf-8-sig', newline='') as handle:
        return [
            row for row in csv.reader(handle)
            if any(cell.strip() for cell in row)
        ]


def _read_matrix(path: Path) -> tuple[np.ndarray, tuple[str, ...] | None]:
    """读取数值矩阵：首列可为标签列，首行可为表头。"""
    rows = _read_csv_rows(path)
    if not rows:
        raise RequiresDataError(f'输入文件为空：{path}（requires_data）')
    # 任一行首列非数值即视为标签列（日期 / 资产名），整列丢弃。
    label_column = any(row and not _is_number(row[0]) for row in rows)
    first_data_cells = rows[0][1:] if label_column else rows[0]
    header: tuple[str, ...] | None = None
    start = 0
    if not (first_data_cells and all(_is_number(cell) for cell in first_data_cells)):
        header = tuple(cell.strip() for cell in rows[0])
        if label_column:
            header = header[1:]
        start = 1
    body = [row[1:] if label_column else row for row in rows[start:]]
    if not body:
        raise RequiresDataError(f'输入文件只有表头：{path}（requires_data）')
    try:
        matrix = np.asarray(
            [[float(cell) for cell in row] for row in body], dtype=float)
    except ValueError as exc:
        raise PortfolioInputError(f'输入文件含非数值单元：{path}：{exc}') from exc
    if matrix.ndim != 2 or matrix.size == 0:
        raise PortfolioInputError(f'输入文件不是二维数值矩阵：{path}')
    if header is not None and len(header) != matrix.shape[1]:
        raise PortfolioInputError(
            f'表头长度 {len(header)} 与数据列数 {matrix.shape[1]} 不一致：{path}')
    return matrix, header


def _read_expected_returns(path: Path, asset_names: Sequence[str]) -> np.ndarray:
    rows = _read_csv_rows(path)
    if not rows:
        raise RequiresDataError(f'预期收益文件为空：{path}（requires_data）')
    # 末列为数值即数据行；末列非数值（asset,expected_return 等）即表头。
    body = rows[1:] if not _is_number(rows[0][-1]) else rows
    if not body:
        raise RequiresDataError(f'预期收益文件只有表头：{path}（requires_data）')
    first_column_numeric = all(_is_number(row[0]) for row in body)
    if len(body[0]) >= 2 and not first_column_numeric:
        mapping = {row[0].strip(): float(row[1]) for row in body}
        missing = [name for name in asset_names if name not in mapping]
        if missing:
            raise PortfolioInputError(f'预期收益缺少资产：{missing}')
        return np.asarray([mapping[name] for name in asset_names], dtype=float)
    values = np.asarray([float(row[-1]) for row in body], dtype=float)
    if values.size != len(asset_names):
        raise PortfolioInputError(
            f'预期收益数量 {values.size} 与资产数 {len(asset_names)} 不一致')
    return values


def _read_json_mapping(path: Path, label: str) -> dict[str, Any]:
    payload = json.loads(path.read_text(encoding='utf-8'))
    if not isinstance(payload, dict):
        raise PortfolioInputError(f'{label} JSON 须为对象：{path}')
    return payload


def _resolve_asset_names(
    args: argparse.Namespace,
    returns: np.ndarray | None,
    returns_header: tuple[str, ...] | None,
    covariance: np.ndarray | None,
    covariance_header: tuple[str, ...] | None,
) -> tuple[str, ...]:
    if returns_header is not None:
        return returns_header
    if covariance_header is not None:
        return covariance_header
    if args.assets:
        return tuple(name.strip() for name in args.assets.split(',') if name.strip())
    if covariance is not None:
        return tuple(f'asset_{index}' for index in range(covariance.shape[0]))
    if returns is not None:
        return tuple(f'asset_{index}' for index in range(returns.shape[1]))
    raise RequiresDataError('需要 --returns 或 --covariance 之一（requires_data）')


def _run(args: argparse.Namespace) -> dict[str, Any]:
    returns: np.ndarray | None = None
    returns_header: tuple[str, ...] | None = None
    if args.returns is not None:
        returns, returns_header = _read_matrix(args.returns)
    covariance: np.ndarray | None = None
    covariance_header: tuple[str, ...] | None = None
    if args.covariance is not None:
        covariance, covariance_header = _read_matrix(args.covariance)
        if covariance.shape[0] != covariance.shape[1]:
            raise PortfolioInputError(
                f'协方差矩阵须为方阵，实际 {covariance.shape}：{args.covariance}')
    if returns is None and covariance is None:
        raise RequiresDataError(
            '需要 --returns 或 --covariance 之一（requires_data）')
    if (returns_header is not None and covariance_header is not None
            and returns_header != covariance_header):
        raise PortfolioInputError('收益矩阵与协方差矩阵的资产名不一致')

    asset_names = _resolve_asset_names(
        args, returns, returns_header, covariance, covariance_header)
    expected = _read_expected_returns(args.expected_returns, asset_names)
    industry_map = (
        _read_json_mapping(args.industry_map, '行业映射')
        if args.industry_map is not None else None)
    industry_caps = (
        _read_json_mapping(args.industry_caps, '行业上限')
        if args.industry_caps is not None else None)

    result = optimize_portfolio(
        expected,
        covariance,
        returns=returns,
        method=args.method,
        asset_names=asset_names,
        weight_bounds=(args.lower, args.upper),
        max_weight=args.max_weight,
        industry_map=industry_map,
        industry_caps=industry_caps,
        risk_free_rate=args.risk_free_rate,
        covariance_method=args.covariance_method,
        backend=args.backend,
        analytic_gradient=args.analytic_gradient,
        require_convergence=not args.allow_nonconverged,
    )
    payload = {'status': 'ok', **result.as_dict()}
    payload['inputs'] = {
        'n_assets': len(asset_names),
        'returns_shape': list(returns.shape) if returns is not None else None,
        'covariance_input': covariance is not None,
        'covariance_method': args.covariance_method,
    }
    if not result.converged:
        convergence = result.convergence
        payload['warnings'] = [
            '求解器未收敛（success=False，'
            f'status={convergence["solver_status"]}，'
            f'nit={convergence["iterations"]}，'
            f'nfev={convergence["evaluations"]}）：已按 --allow-nonconverged '
            '显式放行，输出权重可能不是最优解，不得当作收敛结果使用'
        ]
    check_solver_state(payload)
    return payload


def _emit(payload: dict[str, Any], output: Path | None) -> None:
    text = json.dumps(payload, ensure_ascii=False, indent=2)
    if output is None:
        print(text)
        return
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(text + '\n', encoding='utf-8')


def _emit_warnings(payload: dict[str, Any], output: Path | None) -> None:
    """把放行留证同时写到 stderr 与 stdout。

    ``--output`` 缺省时 JSON 本身就在 stdout（留证随 JSON 一起输出），此时
    stdout 只保留 JSON 不被污染；结果落盘时 stdout 补一行 WARNING 供人看。
    """
    for warning in payload.get('warnings') or []:
        line = f'WARNING: {warning}'
        print(line, file=sys.stderr)
        if output is not None:
            print(line)


def _emit_solver_state(
    payload: dict[str, Any], output: Path | None, json_out: Path | None,
) -> Path | None:
    """写求解状态旁车：显式 ``--json-out`` 优先，否则随 ``--output`` 落同名旁车。"""
    state = payload.get('solver_state')
    if not isinstance(state, dict):
        return None
    target = json_out
    if target is None and output is not None:
        target = output.with_name(f'{output.stem}.solver.json')
    if target is None:
        return None
    block = {
        'status': payload.get('status'),
        'converged': payload.get('converged'),
        'solver_state': state,
    }
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(
        json.dumps(block, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    return target


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        payload = _run(args)
    except PortfolioError as exc:
        code = getattr(exc, 'code', 'portfolio_error')
        error_payload: dict[str, Any] = {
            'status': 'error', 'code': code, 'message': str(exc)}
        if code == 'not_converged':
            error_payload['converged'] = False
        _emit(error_payload, args.output)
        return _EXIT_CODES.get(code, 1)
    except (OSError, json.JSONDecodeError) as exc:
        _emit(
            {'status': 'error', 'code': 'invalid_input',
             'message': f'读取输入失败：{exc}'},
            args.output,
        )
        return 2
    _emit(payload, args.output)
    _emit_solver_state(payload, args.output, args.json_out)
    _emit_warnings(payload, args.output)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
