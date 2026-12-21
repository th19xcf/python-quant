"""参数网格热图：``grid_scan`` 逐点结果 → 「行=参数A × 列=参数B × 值=指标」。

边界
----
- 只读 ``tools/repro/grid_scan.py --json`` 产物或 ``--csv`` 汇总，不跑回测、
  不改网格展开、不改任何指标口径。
- 缺格按三类记账：``missing_point``（该行列组合没跑）、``point_failed``（该点
  失败）、``metric_unavailable``（该点没有该指标）；矩阵对应格留空，不补 0、
  不插值、不拿邻值顶替。
- 指标列整体缺失时整张热图标 ``requires_data``，只输出空矩阵与原因。
- ``sharpe`` 不在 grid 汇总 CSV 的固定列里：JSON 点带 ``nav``
  （``grid_scan --apply --with-nav``）时按日频净值现算，``metric_source``
  记 ``derived_from_nav``，其余情况记 ``unavailable``，不伪造数值。
- 绘图复用主依赖 plotly；未安装时 ``plot_optional=True``，仍输出 CSV 矩阵与
  文本热力，不判失败。
"""

from __future__ import annotations

import csv
import json
import math
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Sequence

import numpy as np
import pandas as pd

from .inputs import equity_curve_to_series

SCHEMA = 'backtest_grid_heatmap/v1'
STATUS_OK = 'ok'
STATUS_REQUIRES_DATA = 'requires_data'

#: 热图可直接取值的指标列（来自 grid 汇总行）
HEATMAP_METRICS = ('annual', 'sharpe', 'max_drawdown', 'final_equity',
                   'trades', 'turnover_two_way', 'cost_bps')
#: grid 汇总 CSV 的固定列（``src/backtest/repro/grid.py::write_summary_csv``）；
#: 其余列才是网格参数，用于从 CSV 反推参数键
FIXED_COLUMNS = frozenset({
    'point', 'status', 'annual', 'max_drawdown', 'final_equity', 'trades',
    'turnover_two_way', 'cost_bps', 'trades_sha256', 'metrics_sha256', 'error',
})
#: 缺格原因
MISSING_POINT = 'missing_point'
POINT_FAILED = 'point_failed'
METRIC_UNAVAILABLE = 'metric_unavailable'
#: 文本热力用的灰度字符（低 → 高）
HEAT_CHARS = ' .:-=+*#%@'
#: 指标来源
SOURCE_PROVIDED = 'provided'
SOURCE_DERIVED = 'derived_from_nav'
SOURCE_UNAVAILABLE = 'unavailable'


def _cell_key(value: Any) -> str:
    """参数值的比对键：``5``、``5.0``、``"5"`` 视为同一格。"""
    if isinstance(value, bool):
        return 'true' if value else 'false'
    if isinstance(value, (int, np.integer)):
        return str(int(value))
    if isinstance(value, (float, np.floating)):
        number = float(value)
        if math.isnan(number):
            return 'nan'
        return str(int(number)) if number.is_integer() else f'{number:g}'
    if value is None:
        return ''
    return str(value).strip()


def _coerce(text: Any) -> Any:
    """CSV 单元格字面量还原：整数 / 小数 / 布尔 / null，其余保留原字符串。"""
    if not isinstance(text, str):
        return text
    raw = text.strip()
    lowered = raw.lower()
    if lowered in {'true', 'false'}:
        return lowered == 'true'
    if lowered in {'', 'null', 'none', '~', 'nan'}:
        return None
    try:
        return int(raw)
    except ValueError:
        pass
    try:
        return float(raw)
    except ValueError:
        return raw


def _order_key(value: Any) -> tuple[int, Any]:
    """参数取值排序：数字按大小、其余按字符串（类型混排时数字在前）。"""
    if isinstance(value, bool):
        return (0, int(value))
    if isinstance(value, (int, float, np.integer, np.floating)):
        return (1, float(value))
    return (2, str(value))


def _numeric(value: Any) -> float | None:
    """转 float；``None`` / 非数值 / 非有限值一律返回 ``None``（不填 0）。"""
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


@dataclass(frozen=True)
class GridScan:
    """一份网格扫描结果：参数取值域 + 逐点行。"""

    params: dict[str, list[Any]]
    points: list[dict[str, Any]]
    source: str
    name: str | None = None
    derived_sharpe: int = 0

    @property
    def param_keys(self) -> list[str]:
        """参数键（按字典序稳定输出）。"""
        return sorted(self.params)


@dataclass(frozen=True)
class GridHeatmap:
    """热图矩阵：``values[i][j]`` 对应 ``(rows[i], cols[j])``；空为 ``None``。"""

    row_key: str
    col_key: str
    metric: str
    rows: list[Any]
    cols: list[Any]
    values: list[list[float | None]]
    missing: list[dict[str, Any]] = field(default_factory=list)
    point_count: int = 0
    ok_points: int = 0
    metric_source: str = SOURCE_PROVIDED
    source: str = ''

    @property
    def status(self) -> str:
        """``ok`` 表示至少一格有真实指标值；否则 ``requires_data``。"""
        has_value = any(value is not None for row in self.values for value in row)
        if self.metric_source == SOURCE_UNAVAILABLE or not has_value:
            return STATUS_REQUIRES_DATA
        return STATUS_OK

    @property
    def plot_optional(self) -> bool:
        """是否缺少绘图库（True 时只给 CSV 矩阵与文本热力）。"""
        return not plotly_available()

    def to_payload(self) -> dict[str, Any]:
        """机器可读输出（写进 ``grid_scan --json``）。"""
        return {
            'schema': SCHEMA,
            'status': self.status,
            'metric': self.metric,
            'metric_source': self.metric_source,
            'row_key': self.row_key,
            'col_key': self.col_key,
            'rows': self.rows,
            'cols': self.cols,
            'values': self.values,
            'missing': self.missing,
            'point_count': self.point_count,
            'ok_points': self.ok_points,
            'plot_optional': self.plot_optional,
            'source': self.source,
        }


def plotly_available() -> bool:
    """主依赖 plotly 是否可用（不可用时热图降级为 CSV + 文本）。"""
    try:
        import plotly.graph_objects  # noqa: F401  仅探测可导入性
    except ImportError:
        return False
    return True


def _sharpe_from_nav(nav: Any, factor: int) -> float | None:
    """按净值序列现算年化 Sharpe（无风险 0）；点数不足或零波动返回 ``None``。"""
    if not nav:
        return None
    try:
        series = equity_curve_to_series(nav).series
    except (TypeError, ValueError):
        return None
    if len(series) < 3:
        return None
    returns = series.pct_change(fill_method=None).dropna()
    std = float(returns.std(ddof=1)) if len(returns) >= 2 else float('nan')
    if not math.isfinite(std) or std <= 0:
        return None
    return float(returns.mean() / std * math.sqrt(factor))


def _attach_sharpe(points: list[dict[str, Any]], factor: int) -> int:
    """缺 ``sharpe`` 但带 ``nav`` 的点按净值补算，返回补算条数。"""
    filled = 0
    for point in points:
        if _numeric(point.get('sharpe')) is not None:
            continue
        value = _sharpe_from_nav(point.get('nav'), factor)
        if value is not None:
            point['sharpe'] = value
            filled += 1
    return filled


def scan_from_payload(payload: dict[str, Any], *, source: str = '<memory>',
                      sharpe_factor: int = 252) -> GridScan:
    """``grid_scan --apply --json`` 的 payload → :class:`GridScan`。"""
    points = [dict(row) for row in payload.get('points') or []]
    grid = payload.get('grid') or {}
    params: dict[str, list[Any]] = {}
    if isinstance(grid, dict) and grid:
        params = {str(key): list(values) for key, values in grid.items()}
    elif points:
        params = {key: [] for key in FIXED_COLUMNS ^ set(points[0])}
    for key in params:
        seen: dict[str, Any] = {}
        for row in points:
            if key in row:
                seen.setdefault(_cell_key(row[key]), row[key])
        if not params[key]:
            params[key] = list(seen.values())
    derived = _attach_sharpe(points, sharpe_factor)
    return GridScan(params=params, points=points, source=source,
                    name=payload.get('name'), derived_sharpe=derived)


def scan_from_csv(path: Path | str, *, param_keys: Sequence[str] | None = None,
                  name: str | None = None) -> GridScan:
    """grid 汇总 CSV → :class:`GridScan`；参数键缺省从非固定列反推。"""
    target = Path(path)
    with target.open(encoding='utf-8', newline='') as handle:
        reader = csv.DictReader(handle)
        fieldnames = list(reader.fieldnames or [])
        rows = [dict(row) for row in reader]
    if not fieldnames:
        raise ValueError(f'{target} 为空文件，没有表头，无法还原网格参数')
    if param_keys:
        missing = [key for key in param_keys if key not in fieldnames]
        if missing:
            raise ValueError(
                f'{target} 缺少参数列 {missing}；实际列 {fieldnames}')
        keys = list(param_keys)
    else:
        keys = [name_ for name_ in fieldnames if name_ not in FIXED_COLUMNS]
        if not keys:
            raise ValueError(
                f'{target} 除了固定指标列外没有参数列，无法判定行列参数；'
                f'实际列 {fieldnames}')
    points: list[dict[str, Any]] = []
    for row in rows:
        point: dict[str, Any] = {}
        for key in fieldnames:
            value = row.get(key)
            point[key] = _coerce(value) if key in keys else value
        points.append(point)
    params: dict[str, list[Any]] = {key: [] for key in keys}
    for key in keys:
        seen: dict[str, Any] = {}
        for point in points:
            seen.setdefault(_cell_key(point[key]), point[key])
        params[key] = sorted(seen.values(), key=_order_key)
    return GridScan(params=params, points=points, source=str(target), name=name)


def load_grid_scan(path: Path | str, *, param_keys: Sequence[str] | None = None,
                   sharpe_factor: int = 252) -> GridScan:
    """按扩展名读 JSON / CSV 两种 grid 汇总产物。"""
    target = Path(path)
    if not target.is_file():
        raise ValueError(f'网格结果文件不存在：{target}')
    if target.suffix.lower() == '.json':
        payload = json.loads(target.read_text(encoding='utf-8'))
        if not isinstance(payload, dict):
            raise TypeError(
                f'{target} 顶层必须是 JSON 对象，实际 {type(payload).__name__}')
        return scan_from_payload(payload, source=str(target),
                                 sharpe_factor=sharpe_factor)
    if target.suffix.lower() in {'.csv', '.txt'}:
        return scan_from_csv(target, param_keys=param_keys)
    raise ValueError(f'不支持的网格结果格式 {target.suffix!r}：只认 .json / .csv')


def _metric_value(point: dict[str, Any], metric: str) -> float | None:
    return _numeric(point.get(metric))


def build_heatmap(scan: GridScan, *, row_key: str, col_key: str,
                  metric: str = 'annual') -> GridHeatmap:
    """把逐点结果摆成矩阵；缺格逐格记账，不补值。

    Raises:
        ValueError: 行列参数名缺失/相同，或指标名不属于受支持集合。
    """
    if row_key == col_key:
        raise ValueError(f'行列参数不能相同：{row_key}')
    unknown = [key for key in (row_key, col_key) if key not in scan.params]
    if unknown:
        raise ValueError(
            f'参数 {unknown} 不在本次网格里；可选 {scan.param_keys}')
    if metric not in HEATMAP_METRICS:
        raise ValueError(
            f'指标 {metric!r} 不受支持；可选 {list(HEATMAP_METRICS)}')

    rows = list(scan.params[row_key]) or sorted(
        {point.get(row_key) for point in scan.points}, key=_order_key)
    cols = list(scan.params[col_key]) or sorted(
        {point.get(col_key) for point in scan.points}, key=_order_key)
    row_index = {_cell_key(value): index for index, value in enumerate(rows)}
    col_index = {_cell_key(value): index for index, value in enumerate(cols)}

    values: list[list[float | None]] = [[None] * len(cols) for _ in rows]
    missing: list[dict[str, Any]] = []
    covered: set[tuple[int, int]] = set()
    metric_hits = 0
    ok_points = 0
    for point in scan.points:
        i = row_index.get(_cell_key(point.get(row_key)))
        j = col_index.get(_cell_key(point.get(col_key)))
        if i is None or j is None:
            continue
        covered.add((i, j))
        if str(point.get('status')) != STATUS_OK:
            missing.append({'row': rows[i], 'col': cols[j],
                            'reason': POINT_FAILED,
                            'detail': point.get('error') or ''})
            continue
        ok_points += 1
        value = _metric_value(point, metric)
        if value is None:
            missing.append({'row': rows[i], 'col': cols[j],
                            'reason': METRIC_UNAVAILABLE,
                            'detail': f"该点没有 {metric} 指标"})
            continue
        values[i][j] = value
        metric_hits += 1

    for i, row_value in enumerate(rows):
        for j, col_value in enumerate(cols):
            if (i, j) not in covered:
                missing.append({'row': row_value, 'col': col_value,
                                'reason': MISSING_POINT,
                                'detail': '该行列组合没有对应扫描点'})

    if not metric_hits:
        source = SOURCE_UNAVAILABLE
    elif metric == 'sharpe' and scan.derived_sharpe:
        # 至少一部分 Sharpe 由 ``nav`` 现算，报告口径需标明来源
        source = SOURCE_DERIVED
    else:
        source = SOURCE_PROVIDED
    return GridHeatmap(
        row_key=row_key, col_key=col_key, metric=metric,
        rows=rows, cols=cols, values=values, missing=missing,
        point_count=len(scan.points), ok_points=ok_points,
        metric_source=source, source=scan.source)


def _fmt_cell(value: float | None, digits: int) -> str:
    return '--' if value is None else f'{value:.{digits}f}'


def _heat_char(value: float, low: float, high: float) -> str:
    if high <= low:
        return HEAT_CHARS[-1]
    ratio = (value - low) / (high - low)
    index = min(len(HEAT_CHARS) - 1, max(0, int(ratio * (len(HEAT_CHARS) - 1))))
    return HEAT_CHARS[index]


def render_text_heatmap(heat: GridHeatmap, *, digits: int = 4) -> str:
    """文本热力：数值矩阵 + 灰度字符块；空格子用 ``--`` 标出。"""
    header = f'网格热图 {heat.metric}：行={heat.row_key} 列={heat.col_key}'
    col_labels = [_fmt_label(value) for value in heat.cols]
    row_labels = [_fmt_label(value) for value in heat.rows]
    width = max([len(_fmt_cell(None, digits)),
                 *(len(_fmt_cell(value, digits))
                   for row in heat.values for value in row)] + [len(key) for key in col_labels])
    lines = [header, f"状态 {heat.status} / 指标来源 {heat.metric_source} / "
                     f"点 {heat.point_count}（成功 {heat.ok_points}）"]
    lines.append(' ' * (width) + ' | ' + ' '.join(
        label.rjust(width) for label in col_labels))
    for label, row in zip(row_labels, heat.values, strict=True):
        cells = ' '.join(_fmt_cell(value, digits).rjust(width) for value in row)
        lines.append(f'{label.rjust(width)} | {cells}')
    numeric = [value for row in heat.values for value in row if value is not None]
    if numeric:
        low, high = min(numeric), max(numeric)
        lines.append('')
        lines.append(f'灰度热力（低 {low:.{digits}f} → 高 {high:.{digits}f}）：')
        for label, row in zip(row_labels, heat.values, strict=True):
            chars = ''.join(' ' if value is None else _heat_char(value, low, high)
                            for value in row)
            lines.append(f'{label.rjust(width)} | {chars}')
        lines.append(f'图例：{HEAT_CHARS!r}（左低右高，空格=缺格）')
    if heat.missing:
        lines.append('')
        lines.append(f'缺格 {len(heat.missing)} 个：'
                     + '、'.join(f"{_fmt_label(item['row'])}×{_fmt_label(item['col'])}"
                                 f"={item['reason']}" for item in heat.missing[:8])
                     + ('…' if len(heat.missing) > 8 else ''))
    return '\n'.join(lines)


def _fmt_label(value: Any) -> str:
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return '' if value is None else str(value)


def render_heatmap_markdown(heat: GridHeatmap, *, digits: int = 4,
                            title: str | None = None) -> str:
    """Markdown 版热图：标题 + 文本矩阵 + 缺格说明 + 绘图可选提示。"""
    head = title or f'参数网格热图（{heat.metric}）'
    status = 'ok' if heat.status == STATUS_OK else 'requires_data'
    lines = [f'# {head}', '',
             f'- 行参数：`{heat.row_key}`；列参数：`{heat.col_key}`；'
             f'指标：`{heat.metric}`',
             f'- 状态：{status}；'
             f'指标来源：`{heat.metric_source}`；来源文件：`{heat.source}`',
             f'- 扫描点：{heat.point_count}（成功 {heat.ok_points}）；'
             f'缺格：{len(heat.missing)}',
             '', '```text', render_text_heatmap(heat, digits=digits), '```']
    if heat.plot_optional:
        lines.extend(['', '`plot_optional`：未检测到 plotly，未生成 HTML 热图；'
                          'CSV 矩阵与文本热力已足够查看。'])
    if heat.metric_source == SOURCE_UNAVAILABLE:
        lines.extend(['', f"`requires_data`：结果里没有 `{heat.metric}` 指标。"
                          '补充口径：`sharpe` 需 `grid_scan --apply --with-nav` 的 '
                          'JSON 结果（按净值现算），其余指标见 `--csv` 汇总列。'])
    return '\n'.join(lines) + '\n'


def write_matrix_csv(path: Path | str, heat: GridHeatmap, *,
                     digits: int = 6) -> Path:
    """矩阵 CSV：首列是行参数，其余列是列参数，空格子写空串（不是 0）。"""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open('w', encoding='utf-8', newline='') as handle:
        writer = csv.writer(handle)
        writer.writerow([f'{heat.row_key}\\{heat.col_key}']
                        + [_fmt_label(value) for value in heat.cols])
        for label, row in zip(heat.rows, heat.values, strict=True):
            writer.writerow([_fmt_label(label)] + [
                '' if value is None else f'{value:.{digits}f}' for value in row])
    return target


def render_heatmap_html(heat: GridHeatmap, *, plotly_mode: str = 'inline',
                        title: str | None = None) -> str | None:
    """plotly 热图 HTML；绘图库不可用时返回 ``None``（调用方标 plot_optional）。"""
    if plotly_mode not in ('inline', 'cdn'):
        raise ValueError(f"plotly_mode 必须是 'inline' 或 'cdn'，实际 {plotly_mode!r}")
    try:
        import plotly.graph_objects as go
    except ImportError:
        return None
    z = [[None if value is None else value for value in row]
         for row in heat.values]
    colourscale = 'RdYlGn' if heat.metric != 'max_drawdown' else 'RdYlGn_r'
    figure = go.Figure(data=go.Heatmap(
        z=z,
        x=[_fmt_label(value) for value in heat.cols],
        y=[_fmt_label(value) for value in heat.rows],
        colorscale=colourscale,
        hovertemplate=(f'{heat.row_key}=%{{y}}<br>{heat.col_key}=%{{x}}'
                       f'<br>{heat.metric}=%{{z}}<extra></extra>'),
        colorbar={'title': heat.metric},
    ))
    figure.update_layout(
        title=title or f'参数网格热图（{heat.metric}）',
        xaxis_title=heat.col_key, yaxis_title=heat.row_key,
        template='plotly_white', height=max(360, 120 + 40 * len(heat.rows)))
    return figure.to_html(full_html=True, include_plotlyjs=plotly_mode)


def missing_summary(heat: GridHeatmap) -> dict[str, int]:
    """缺格按原因计数（供 CLI 一行摘要）。"""
    counts: dict[str, int] = {}
    for item in heat.missing:
        counts[item['reason']] = counts.get(item['reason'], 0) + 1
    return counts
