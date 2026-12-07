#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：无（只读研究/展示/一次性工具，冻结保留）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""回测运行清单页生成器：读运行记录根（``data/local_store/backtest_runs/``）→ 单文件 HTML。

只读消费侧工具：不跑回测、不改任何 run 目录与 data/，只把既有记录渲染成清单页。

数据来源
--------
- ``index.json``：run_id / 名称 / created_at / status / 指标 / 各哈希
- 各 run 目录：``spec.json``、``recipe.txt``、``metrics.json``、
  ``daily_nav.csv``、``run.log``、``progress.json``（可能不存在）

缺失字段统一显示「未记录」，不猜、不补算；某 run 缺 daily_nav 则不画曲线。

页面结构
--------
窄标题栏 → 筛选输入 + 计数 → 运行列表（首屏即表格，默认时间倒序）
→ 点行展开：净值曲线 + 四要素（规格快照 / 代码 HEAD / 脚本 sha256 / 数据版本哈希）
→ 「查看原配方」折叠区 → 进行中进度条 / 失败日志尾部折叠。

视觉变量与色板直接复用 ``tools/backtest_result_dashboard.py``，两页互链。

用法
----
    .venv\\Scripts\\python.exe tools\\backtest_run_index_page.py \\
        --runs data\\local_store\\backtest_runs\\index.json \\
        --dashboard 回测结果看板_价量估值等权_2026-11-14.html \\
        --out docs\\回测运行清单_2026-11-14.html
"""
from __future__ import annotations

import argparse
import hashlib
import html
import json
import sys
from datetime import date, datetime
from pathlib import Path
from typing import Any, Dict, List, Optional

ROOT = Path(__file__).resolve().parents[1]
for _p in (ROOT, ROOT / 'tools'):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

from backtest_result_dashboard import CSS_TEXT, PALETTE  # 共用同一套视觉变量与色板

from src.backtest.runner.records import read_run_data_basis  # 版本标记读取口径唯一来源
from src.data.data_version import load_current  # 当前基础表版本（只读）
from src.data.local_store.paths import (  # 运行记录根与列存根的唯一来源
    backtest_runs_dir,
    default_store_root,
)

PAGE_SIZE = 50
LOG_TAIL_LINES = 12
LOG_LINE_MAX = 260

STATUS_MAP = {
    'ok': ('完成', 'ok'),
    'finished': ('完成', 'ok'),
    'success': ('完成', 'ok'),
    'running': ('进行中', 'run'),
    'started': ('进行中', 'run'),
    'failed': ('失败', 'fail'),
    'error': ('失败', 'fail'),
    'aborted': ('失败', 'fail'),
    'stopped': ('已停止', 'stop'),
    'cancelled': ('已停止', 'stop'),
    'incomplete': ('未完成', 'fail'),
}

LIST_CSS = r"""
  /* ---- 清单页专用 ---- */
  [hidden]{display:none !important}
  .filter-bar{display:flex;align-items:center;gap:10px;flex-wrap:wrap;margin:0 0 10px}
  .filter-bar input{
    font:inherit;font-size:13px;padding:6px 10px;border:1px solid var(--line);
    border-radius:8px;background:var(--panel);color:var(--ink);min-width:240px;outline:none;
  }
  .filter-bar input:focus{border-color:var(--v1)}
  .filter-bar .count{font-size:12px;color:var(--muted);font-family:var(--mono)}
  .filter-bar .spacer{flex:1}
  a.ghost{
    font-size:12.5px;color:var(--muted);text-decoration:none;border:1px solid var(--line);
    border-radius:8px;padding:4px 10px;background:var(--panel);
  }
  a.ghost:hover{color:var(--ink)}

  table.runs{width:100%;border-collapse:collapse;font-size:12.8px}
  table.runs th,table.runs td{padding:7px 9px;border-bottom:1px solid var(--line2);text-align:right}
  table.runs th:first-child,table.runs td:first-child{text-align:left}
  table.runs thead th{
    color:var(--muted);font-weight:600;font-size:11.5px;border-bottom:1px solid var(--line);
    background:var(--panel);position:sticky;top:38px;z-index:5;
  }
  table.runs tbody tr.run{cursor:pointer}
  table.runs tbody tr.run:hover td{background:var(--line2)}
  table.runs tr.run.open td{background:var(--line2)}
  .rname{font-weight:650;font-size:13px;display:flex;align-items:center;gap:7px}
  .rname .caret{
    width:14px;height:14px;border-radius:4px;border:1px solid var(--line);background:var(--panel);
    display:inline-flex;align-items:center;justify-content:center;font-size:9px;color:var(--muted);
    flex:0 0 auto;
  }
  tr.run.open .rname .caret{color:var(--ink);border-color:var(--axis)}
  .rid{display:block;font-family:var(--mono);font-size:10px;color:var(--faint);margin-top:1px}
  .recipe{
    text-align:left !important;font-size:11.5px;color:var(--muted);max-width:330px;
    white-space:nowrap;overflow:hidden;text-overflow:ellipsis;
  }
  .status{
    display:inline-flex;align-items:center;gap:5px;font-size:11.5px;font-weight:600;
    border-radius:999px;padding:1px 9px;border:1px solid var(--line);
  }
  .status::before{content:"";width:6px;height:6px;border-radius:50%;background:var(--faint)}
  .status.ok{color:var(--pos)} .status.ok::before{background:var(--pos)}
  .status.run{color:var(--v2)} .status.run::before{background:var(--v2)}
  .status.fail{color:var(--neg)} .status.fail::before{background:var(--neg)}
  .status.stop{color:var(--muted)} .status.stop::before{background:var(--faint)}
  a.rlink{color:var(--ink);text-decoration:none;border-bottom:1px dashed var(--axis)}
  a.rlink:hover{color:var(--v1);border-bottom-color:var(--v1)}
  .hash8{font-family:var(--mono);font-size:11px;color:var(--muted)}
  td.num{font-family:var(--mono);font-variant-numeric:tabular-nums}

  tr.detail > td{padding:0 !important;background:var(--bg);border-bottom:1px solid var(--line)}
  .detail-box{padding:14px 16px 16px;display:grid;grid-template-columns:1.15fr 1fr;gap:14px;align-items:start}
  .detail-box .full{grid-column:1 / -1}
  .detail-panel{background:var(--panel);border:1px solid var(--line);border-radius:11px;padding:12px 14px}
  .detail-panel h4{margin:0 0 8px;font-size:12.5px;font-weight:650}
  .kv{display:grid;grid-template-columns:auto 1fr;gap:3px 12px;font-size:11.8px}
  .kv dt{color:var(--muted);white-space:nowrap}
  .kv dd{margin:0;color:var(--ink);font-family:var(--mono);word-break:break-all}
  .nav-chart{width:100%}
  .nav-chart svg{display:block;width:100%}
  .chart-empty{font-size:12px;color:var(--faint);padding:22px 0;text-align:center}
  details.recipe-box{margin-top:10px}
  details.recipe-box summary{
    cursor:pointer;list-style:none;font-size:12px;color:var(--muted);
    border:1px solid var(--line);border-radius:8px;padding:3px 10px;display:inline-block;background:var(--panel);
  }
  details.recipe-box summary::-webkit-details-marker{display:none}
  details.recipe-box pre{
    margin:8px 0 0;padding:10px 12px;background:var(--panel);border:1px solid var(--line);
    border-radius:9px;font-family:var(--mono);font-size:11.5px;line-height:1.7;color:var(--ink);
    white-space:pre-wrap;word-break:break-word;max-height:280px;overflow:auto;
  }
  .bar{height:6px;border-radius:999px;background:var(--line);overflow:hidden;margin:6px 0 4px}
  .bar i{display:block;height:100%;background:var(--v2);border-radius:999px}
  .tag-prov{
    font-family:var(--mono);font-size:10px;border:1px solid var(--v2);color:var(--v2);
    border-radius:4px;padding:0 4px;margin-left:4px;
  }
  .vtag{
    font-size:10px;border:1px solid var(--line);color:var(--faint);
    border-radius:4px;padding:0 4px;margin-left:4px;white-space:nowrap;
  }
  .vtag.ok{color:var(--pos);border-color:var(--pos)}
  .vtag.stale{color:var(--v2);border-color:var(--v2)}
  .vtag.muted{color:var(--faint)}
  pre.logtail{
    margin:8px 0 0;padding:9px 11px;background:var(--panel);border:1px solid var(--line);
    border-radius:9px;font-family:var(--mono);font-size:11px;line-height:1.6;color:var(--muted);
    white-space:pre-wrap;word-break:break-all;max-height:200px;overflow:auto;
  }
  .muted{color:var(--faint)}
  .more-wrap{margin-top:12px;text-align:center}

  @media (max-width:820px){
    table.runs thead{display:none}
    table.runs,table.runs tbody,table.runs tr,table.runs td{display:block;width:100%}
    table.runs tr.run{
      border:1px solid var(--line);border-radius:12px;background:var(--panel);
      box-shadow:var(--shadow);margin-bottom:10px;padding:10px 12px;
    }
    table.runs tr.run td{border:0;padding:2px 0;text-align:left;display:flex;justify-content:space-between;gap:10px}
    table.runs tr.run td::before{
      content:attr(data-label);color:var(--muted);font-size:11.5px;flex:0 0 auto;
    }
    table.runs tr.run td:first-child::before{display:none}
    table.runs tr.run td:first-child{display:block}
    .recipe{max-width:none;white-space:normal;text-align:left !important}
    tr.detail > td{border:0;background:transparent;margin-top:-6px;margin-bottom:10px}
    .detail-box{grid-template-columns:1fr;padding:10px 12px 14px;background:var(--panel);
      border:1px solid var(--line);border-radius:12px}
  }
"""

LIST_TEMPLATE = r"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{{TITLE}}</title>
<style>{{STYLE}}</style>
</head>
<body>

<header class="topbar">
  <div class="topbar-in">
    <h1>{{H1}}</h1>
    <div class="meta">{{META}}</div>
  </div>
</header>

<nav class="navbar"><div class="navbar-in">{{ANCHORS}}</div></nav>

<main>
  <section id="runs">
    <div class="filter-bar">
      <input id="q" type="search" placeholder="按名称或日期筛选，如 v3 或 2026-11-14" aria-label="按名称或日期筛选">
      <span class="count" id="count"></span>
      <span class="spacer"></span>
      <a class="ghost" href="{{DASHBOARD}}">← 回结果看板</a>
    </div>
    <div class="tbl-wrap">
      <table class="runs">
        <thead><tr>
          <th>运行</th><th>日期时间</th><th>配方摘要</th><th>年化</th><th>最大回撤</th>
          <th>年换手</th><th>成本占比</th><th>状态</th><th>数据版本（台账）</th>
        </tr></thead>
        <tbody id="rows">{{ROWS}}</tbody>
      </table>
    </div>
    <div class="more-wrap"><button class="more" id="more" type="button" hidden>显示更多</button></div>
    <details class="src"><summary>来源</summary><div class="src-body">{{SOURCE_NOTE}}</div></details>
  </section>
</main>

<footer class="page-foot">{{FOOT}}</footer>

<script id="runs-data" type="application/json">{{RUNS_JSON}}</script>
<script>{{JS}}</script>
</body>
</html>
"""

LIST_JS = r"""
(function () {
  'use strict';
  var RUNS = JSON.parse(document.getElementById('runs-data').textContent);
  var PAGE = {{PAGE_SIZE}};
  var NS = 'http://www.w3.org/2000/svg';
  var shown = PAGE;

  function el(tag, attrs, style) {
    var e = document.createElementNS(NS, tag);
    if (attrs) { for (var k in attrs) { if (attrs.hasOwnProperty(k)) { e.setAttribute(k, attrs[k]); } } }
    if (style) { for (var s in style) { if (style.hasOwnProperty(s)) { e.style[s] = style[s]; } } }
    return e;
  }
  function money(v) {
    var a = Math.abs(v);
    if (a >= 1e8) { return (v / 1e8).toFixed(2) + ' 亿'; }
    if (a >= 1e4) { return (v / 1e4).toFixed(2) + ' 万'; }
    return v.toFixed(0);
  }
  function tick(v) {
    var a = Math.abs(v);
    if (a >= 1e8) { return (v / 1e8).toFixed(0) + '亿'; }
    if (a >= 1e4) { return (v / 1e4).toFixed(0) + '万'; }
    return v.toFixed(0);
  }
  function niceTicks(a, b, n) {
    var span = b - a;
    if (!(span > 0)) { return [a]; }
    var step0 = span / n, mag = Math.pow(10, Math.floor(Math.log10(step0))), norm = step0 / mag, step;
    if (norm <= 1) { step = 1; } else if (norm <= 2) { step = 2; }
    else if (norm <= 2.5) { step = 2.5; } else if (norm <= 5) { step = 5; } else { step = 10; }
    step *= mag;
    var out = [];
    for (var v = Math.ceil(a / step) * step; v <= b + step * 1e-6; v += step) { out.push(v); }
    return out;
  }

  function drawNav(host, run) {
    if (!run.nav || !run.nav.length) {
      host.innerHTML = '<div class="chart-empty">该运行未保存日净值（daily_nav.csv），不绘制曲线。</div>';
      return;
    }
    var W = host.clientWidth || 560, H = 210, M = { l: 58, r: 14, t: 10, b: 24 };
    var iw = W - M.l - M.r, ih = H - M.t - M.b;
    var dates = run.nav.map(function (p) { return Date.parse(p[0] + 'T00:00:00Z'); });
    var eq = run.nav.map(function (p) { return p[1]; });
    var t0 = dates[0], t1 = dates[dates.length - 1];
    var lo = Math.min.apply(null, eq), hi = Math.max.apply(null, eq);
    var pad = (hi - lo) * 0.08 || 1;
    lo -= pad; hi += pad;
    var X = function (t) { return M.l + (t - t0) / (t1 - t0) * iw; };
    var Y = function (v) { return M.t + (1 - (v - lo) / (hi - lo)) * ih; };
    host.innerHTML = '';
    var svg = el('svg', { viewBox: '0 0 ' + W + ' ' + H, width: W, height: H, role: 'img', 'aria-label': run.name + ' 净值曲线' });

    niceTicks(lo, hi, 4).forEach(function (v) {
      var y = Y(v);
      svg.appendChild(el('line', { x1: M.l, x2: W - M.r, y1: y, y2: y, 'stroke-width': 1 }, { stroke: 'var(--grid)' }));
      var tx = el('text', { x: M.l - 8, y: y + 3.5, 'text-anchor': 'end', 'font-size': '10.5' },
        { fill: 'var(--faint)', fontFamily: 'var(--mono)' });
      tx.textContent = tick(v);
      svg.appendChild(tx);
    });
    var y0 = new Date(t0).getUTCFullYear(), y1 = new Date(t1).getUTCFullYear();
    for (var y = y0; y <= y1; y += 2) {
      var t = Date.parse(y + '-01-01T00:00:00Z');
      if (t < t0 || t > t1) { continue; }
      var x = X(t);
      svg.appendChild(el('line', { x1: x, x2: x, y1: M.t, y2: M.t + ih, 'stroke-width': 1 }, { stroke: 'var(--grid)' }));
      var lx = el('text', { x: x, y: H - 7, 'text-anchor': 'middle', 'font-size': '10.5' },
        { fill: 'var(--faint)', fontFamily: 'var(--mono)' });
      lx.textContent = y;
      svg.appendChild(lx);
    }
    var dArea = 'M' + X(t0).toFixed(2) + ' ' + (M.t + ih).toFixed(2);
    var dLine = '';
    for (var i = 0; i < dates.length; i++) {
      dLine += (i ? 'L' : 'M') + X(dates[i]).toFixed(2) + ' ' + Y(eq[i]).toFixed(2);
    }
    dArea += dLine.replace('M', 'L') + 'L' + X(t1).toFixed(2) + ' ' + (M.t + ih).toFixed(2) + 'Z';
    var gid = 'g' + run.id.replace(/[^a-zA-Z0-9]/g, '');
    var defs = el('defs');
    var grad = el('linearGradient', { id: gid, x1: '0', y1: '0', x2: '0', y2: '1' });
    grad.appendChild(el('stop', { offset: '0%', 'stop-opacity': '.18' }, { stopColor: run.color }));
    grad.appendChild(el('stop', { offset: '100%', 'stop-opacity': '.01' }, { stopColor: run.color }));
    defs.appendChild(grad); svg.appendChild(defs);
    svg.appendChild(el('path', { d: dArea, fill: 'url(#' + gid + ')' }));
    svg.appendChild(el('path', { d: dLine, fill: 'none', 'stroke-width': '1.7' }, { stroke: run.color, strokeLinejoin: 'round' }));
    var lastX = X(t1), lastY = Y(eq[eq.length - 1]);
    svg.appendChild(el('circle', { cx: lastX, cy: lastY, r: 3, 'stroke-width': 1.4 }, { fill: run.color, stroke: 'var(--panel)' }));
    var lt = el('text', { x: lastX - 6, y: lastY - 7, 'text-anchor': 'end', 'font-size': '10.5' },
      { fill: 'var(--ink)', fontFamily: 'var(--mono)' });
    lt.textContent = money(eq[eq.length - 1]);
    svg.appendChild(lt);
    host.appendChild(svg);
  }

  function renderDetail(idx) {
    var run = RUNS[idx];
    var row = document.querySelector('tr.run[data-i="' + idx + '"]');
    var det = document.querySelector('tr.detail[data-i="' + idx + '"]');
    if (!row || !det) { return; }
    var open = !det.hidden;
    if (open) {
      det.hidden = true; row.classList.remove('open');
      row.querySelector('.caret').textContent = '▸';
      row.setAttribute('aria-expanded', 'false');
      return;
    }
    det.hidden = false; row.classList.add('open');
    row.querySelector('.caret').textContent = '▾';
    row.setAttribute('aria-expanded', 'true');
    var host = det.querySelector('.nav-chart');
    if (host && !host.getAttribute('data-done')) {
      drawNav(host, run);
      host.setAttribute('data-done', '1');
    }
  }

  Array.prototype.forEach.call(document.querySelectorAll('tr.run'), function (row) {
    row.addEventListener('click', function (evt) {
      if (evt.target.closest && evt.target.closest('a')) { return; }
      renderDetail(parseInt(row.getAttribute('data-i'), 10));
    });
    row.addEventListener('keydown', function (e) {
      if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); renderDetail(parseInt(row.getAttribute('data-i'), 10)); }
    });
  });

  var q = document.getElementById('q');
  var counter = document.getElementById('count');
  var more = document.getElementById('more');
  function apply() {
    var term = (q.value || '').trim().toLowerCase();
    var matched = 0;
    RUNS.forEach(function (run, i) {
      var row = document.querySelector('tr.run[data-i="' + i + '"]');
      var det = document.querySelector('tr.detail[data-i="' + i + '"]');
      var hit = !term || run.search.toLowerCase().indexOf(term) >= 0;
      var visible = hit && matched < shown;
      if (hit) { matched += 1; }
      row.hidden = !visible;
      if (!visible) { det.hidden = true; row.classList.remove('open'); }
      det.hidden = true;
    });
    var total = RUNS.filter(function (r) { return !term || r.search.toLowerCase().indexOf(term) >= 0; }).length;
    counter.textContent = '共 ' + total + ' 条' + (term ? '（筛选自 ' + RUNS.length + ' 条）' : '');
    more.hidden = total <= shown;
    more.textContent = '显示更多（还有 ' + Math.max(0, total - shown) + ' 条）';
  }
  q.addEventListener('input', apply);
  more.addEventListener('click', function () { shown += PAGE; apply(); });
  var pending = null;
  window.addEventListener('resize', function () {
    if (pending) { return; }
    pending = requestAnimationFrame(function () {
      pending = null;
      document.querySelectorAll('.nav-chart[data-done]').forEach(function (host) {
        var idx = parseInt(host.closest('tr.detail').getAttribute('data-i'), 10);
        drawNav(host, RUNS[idx]);
      });
    });
  });
  apply();
})();
"""


# ---------------------------------------------------------------- 读取运行记录

def read_json(path: Path) -> Dict[str, Any] | None:
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text(encoding='utf-8'))
    except (json.JSONDecodeError, OSError):
        return None


def load_nav(path: Path, start: str | None, end: str | None) -> List[List[Any]]:
    if not path.exists():
        return []
    rows: List[List[Any]] = []
    with path.open('r', encoding='utf-8-sig', newline='') as fh:
        header = fh.readline().strip().split(',')
        if len(header) < 2:
            return []
        for line in fh:
            parts = line.strip().split(',')
            if len(parts) < 2:
                continue
            day, eq = parts[0], parts[1]
            if start and day < start:
                continue
            if end and day > end:
                continue
            try:
                rows.append([day, int(round(float(eq)))])
            except ValueError:
                continue
    return rows


def tail_log(path: Path, lines: int = LOG_TAIL_LINES) -> List[str]:
    if not path.exists():
        return []
    try:
        text = path.read_text(encoding='utf-8', errors='replace')
    except OSError:
        return []
    out = []
    for line in text.splitlines()[-lines:]:
        line = line.rstrip()
        out.append(line[:LOG_LINE_MAX] + ('…' if len(line) > LOG_LINE_MAX else ''))
    return out


def recipe_summary(spec: Dict[str, Any] | None) -> str:
    if not spec:
        return '未记录'
    parts = []
    universe = spec.get('universe') or {}
    if universe.get('mode') == 'all_market':
        parts.append('全市场')
    elif universe.get('codes'):
        parts.append(f'指定 {len(universe["codes"])} 只')
    elif universe.get('mode'):
        parts.append(str(universe['mode']))
    for ex in spec.get('exclusions') or []:
        name = ex.get('name')
        params = ex.get('params') or {}
        if name == 'exclude_vol_high_pct':
            pct = params.get('pct')
            parts.append(f'剔高波 {int(float(pct) * 100)}%（{params.get("window")} 日）' if pct is not None else '剔高波')
        elif name == 'exclude_new_listing':
            parts.append(f'剔次新（<{params.get("min_trading_days")} 日）')
        else:
            parts.append(str(name))
    factor = spec.get('factor')
    if isinstance(factor, dict) and factor.get('name'):
        parts.append(f'因子 {factor["name"]}')
    else:
        parts.append('无因子')
    freq = (spec.get('rebalance') or {}).get('frequency')
    parts.append({'monthly': '月频', 'weekly': '周频', 'daily': '日频'}.get(freq, str(freq) if freq else '频率未记录'))
    return ' · '.join(parts)


def status_of(meta: Dict[str, Any], progress: Dict[str, Any] | None) -> str:
    raw = str(meta.get('status') or (progress or {}).get('status') or '').lower()
    return STATUS_MAP.get(raw, (raw or '未记录', ''))[0]


def status_class(meta: Dict[str, Any], progress: Dict[str, Any] | None) -> str:
    raw = str(meta.get('status') or (progress or {}).get('status') or '').lower()
    return STATUS_MAP.get(raw, (raw, ''))[1]


#: 旧口径 run 目录内的作废标记文件（任一存在即视为已作废，不再列入当前清单）。
SUPERSEDED_MARKERS = ('SUPERSEDED.json', 'superseded.json')


def is_superseded(meta: Dict[str, Any], run_dir: Path) -> bool:
    """index 里声明了 ``superseded_by``，或目录内落有作废标记文件。"""
    if str((meta or {}).get('superseded_by') or '').strip():
        return True
    return any((run_dir / name).exists() for name in SUPERSEDED_MARKERS)


def is_legacy_caliber(spec: Dict[str, Any] | None) -> bool:
    """spec 未声明当前主口径（分红税持股期限分档）即视为旧口径。

    旧 ``flat/0`` 口径同样会被判为旧口径：它们只用于显式复现历史结果，
    不得与当前结论并列展示。
    """
    dt = (spec or {}).get('dividend_tax')
    return not (isinstance(dt, dict) and dt.get('mode') == 'holding_period')


def pct(v: Any) -> str:
    if v is None:
        return '<span class="muted">未记录</span>'
    return f'{float(v) * 100:.2f}%'


def num(v: Any, unit: str = '') -> str:
    if v is None:
        return '<span class="muted">未记录</span>'
    return f'{float(v):.2f}{unit}'


def short(h: str | None, n: int = 8) -> str:
    return str(h)[:n] if h else '未记录'


def esc(v: Any) -> str:
    return html.escape(str(v), quote=True)


def short_version(v: Any) -> str:
    """``dv-20261113-ba1e90f429d5`` → ``dv-20261113-ba1e90``（完整值放 title）。"""
    text = str(v or '')
    parts = text.split('-')
    if len(parts) >= 3:
        return '-'.join(parts[:-1]) + '-' + parts[-1][:6]
    return text


def basis_state(basis: Dict[str, Any], current: Dict[str, Any] | None) -> str:
    """版本标记与当前台账的关系：current / stale / unverifiable / unknown。"""
    version = (basis or {}).get('version')
    if not version:
        return 'unknown'
    if not current:
        return 'unverifiable'
    return 'current' if current.get('version') == version else 'stale'


BASIS_LABEL = {
    'current': ('ok', '最新'),
    'stale': ('stale', '基于旧版数据'),
    'unverifiable': ('muted', '无法比对'),
    'unknown': ('muted', '未标记'),
}


def version_cell(basis: Dict[str, Any], current: Dict[str, Any] | None) -> str:
    state = basis_state(basis, current)
    css, label = BASIS_LABEL[state]
    version = (basis or {}).get('version')
    body = (f'<span class="hash8" title="{esc(version)}">{esc(short_version(version))}</span>'
            if version else '<span class="muted">—</span>')
    return (f'<td class="num" data-label="数据版本（台账）">{body}'
            f'<span class="vtag {css}">{label}</span></td>')


def fmt_dt(s: str | None) -> str:
    if not s:
        return '未记录'
    return str(s).replace('T', ' ')[:16]


def kv_rows(items: List[tuple]) -> str:
    out = []
    for k, v in items:
        out.append(f'<dt>{esc(k)}</dt><dd>{v if str(v).startswith("<span") else esc(v)}</dd>')
    return ''.join(out)


def render_detail(run: Dict[str, Any], idx: int) -> str:
    spec = run['spec'] or {}
    metrics = (run['metrics'] or {}).get('metrics') or {}
    repro = (run['metrics'] or {}).get('repro') or {}
    progress = run['progress'] or {}
    status = status_of(run['index'], progress)
    cls = status_class(run['index'], progress)

    universe = spec.get('universe') or {}
    exclusions = '；'.join(
        f'{e.get("name")} {json.dumps(e.get("params") or {}, ensure_ascii=False)}'
        for e in (spec.get('exclusions') or [])) or '未记录'
    rebal = spec.get('rebalance') or {}
    cost = spec.get('cost') or {}
    portfolio = spec.get('portfolio') or {}
    spec_rows = kv_rows([
        ('股票池', '全市场' if universe.get('mode') == 'all_market'
         else (f'指定 {len(universe.get("codes") or [])} 只' if universe.get('codes') else '未记录')),
        ('剔除链', exclusions),
        ('因子', (spec.get('factor') or {}).get('name') if isinstance(spec.get('factor'), dict) else '无因子'),
        ('调仓', f'{rebal.get("frequency", "未记录")}，首次 {rebal.get("first_date", "未记录")}'),
        ('成本', f'滑点 {cost.get("slippage_bps", "未记录")}bp · 印花税 {cost.get("stamp_tax_basis", "未记录")} · '
                 f'佣金 {cost.get("commission_rate", "未记录")} · 冲击 {cost.get("impact_coef", "未记录")}'),
        ('资金', f'{float(portfolio.get("initial_capital", 0)) / 1e8:g} 亿 · 每手 {portfolio.get("lot_size", "未记录")} · '
                 f'现金缓冲 {portfolio.get("cash_buffer", "未记录")}'),
        ('指标补充', f'期末权益 {money_text(metrics.get("final_equity"))} · 交易 {metrics.get("trades", "未记录")} 笔 · '
                     f'调仓 {metrics.get("rebalances", "未记录")} 次'),
        ('耗时', f'{((run["metrics"] or {}).get("timing") or {}).get("elapsed_seconds", "未记录")} 秒'
                 f'（引擎 {((run["metrics"] or {}).get("timing") or {}).get("engine_seconds", "未记录")} 秒）'),
    ])
    code = ((repro.get('code_head') or {}).get('full') or run['index'].get('code_head') or '')
    script = repro.get('script') or {}
    data = repro.get('data_version') or {}
    basis = run.get('basis') or {}
    state = basis_state(basis, run.get('current'))
    css, label = BASIS_LABEL[state]
    if basis.get('version'):
        basis_html = (f'<span class="hash8">{esc(basis["version"])}</span>'
                      f'<span class="vtag {css}">{label}</span>')
    else:
        basis_html = f'<span class="vtag {css}">{label}</span>'
    repro_items = [
        ('代码 HEAD', f'<span class="hash8">{esc(short(code, 12))}</span>' +
                      (f' <span class="muted">{esc(str(code)[12:])}</span>' if code and len(str(code)) > 12 else '')),
        ('脚本 sha256', (f'{esc(script.get("path", ""))} · <span class="hash8">{esc(short(script.get("sha256"), 16))}</span>'
                        if script.get('sha256') else f'<span class="hash8">{esc(short(run["index"].get("script_sha256"), 16))}</span>')),
        ('数据版本（台账）', basis_html),
        ('数据基准日', basis.get('data_as_of') or '未记录'),
        ('版本标记来源', basis.get('source') or '未记录'),
        ('行情摘要 sha256', f'<span class="hash8">{esc(short(data.get("parquet_sha256") or run["index"].get("data_version_sha256"), 16))}</span>'),
        ('数据清单', f'{esc(data.get("manifest", "未记录"))} · <span class="hash8">{esc(short(data.get("manifest_sha256"), 12))}</span>'),
        ('配方 sha256', f'<span class="hash8">{esc(short(repro.get("recipe_sha256") or run["index"].get("recipe_sha256"), 16))}</span>'),
        ('规格 sha256', f'<span class="hash8">{esc(short(repro.get("spec_sha256") or run["index"].get("spec_sha256"), 16))}</span>'),
    ]
    if basis.get('evidence'):
        repro_items.append(('绑定证据', basis['evidence']))
    repro_rows = kv_rows(repro_items)

    extras = []
    if run['metrics'] is None:
        extras.append(
            '<div class="detail-panel full"><h4>未完成说明</h4>'
            f'<div class="kv" style="grid-template-columns:auto 1fr"><dt>状态</dt><dd>{esc(status)} · '
            '该 run 无 metrics.json，行内指标不作结论；净值取增量文件（partial），仅用于核对进度。</dd>'
            '</div></div>')
    if progress:
        pctv = progress.get('percent')
        mw = progress.get('metrics_window') or {}
        prov = ' <span class="tag-prov">provisional</span>' if mw.get('provisional') else ''
        extras.append(
            '<div class="detail-panel full"><h4>进度</h4>'
            f'<div class="bar"><i style="width:{float(pctv or 0):.1f}%"></i></div>'
            f'<div class="kv" style="grid-template-columns:auto 1fr">'
            f'<dt>进度</dt><dd>{float(pctv or 0):.1f}% · {progress.get("processed_days", "未记录")}/'
            f'{progress.get("total_days", "未记录")} 个交易日 · 当前 {progress.get("current_date", "未记录")}</dd>'
            f'<dt>已算区间年化</dt><dd>{pct(mw.get("annual"))}{prov} · 回撤 {pct(mw.get("max_drawdown"))}</dd>'
            '</div></div>')
    if cls == 'fail' and run['log_tail']:
        extras.append(
            '<div class="detail-panel full"><h4>失败日志（末 ' + str(len(run['log_tail'])) + ' 行）</h4>'
            '<details class="recipe-box"><summary>展开 / 收起 run.log 末尾</summary>'
            f'<pre class="logtail">{esc(chr(10).join(run["log_tail"]))}</pre></details></div>')
    recipe_pre = esc(run['recipe']) if run['recipe'] else '该运行未记录 recipe.txt。'
    return (
        f'<tr class="detail" data-i="{idx}" hidden><td colspan="9"><div class="detail-box">'
        '<div class="detail-panel"><h4>净值曲线</h4><div class="nav-chart"></div></div>'
        f'<div class="detail-panel"><h4>规格快照（spec.json）</h4><dl class="kv">{spec_rows}</dl></div>'
        f'<div class="detail-panel full"><h4>复现指纹</h4><dl class="kv">{repro_rows}</dl></div>'
        + ''.join(extras) +
        '<div class="detail-panel full">'
        '<details class="recipe-box"><summary>查看原配方（recipe.txt 原文）</summary>'
        f'<pre>{recipe_pre}</pre></details></div>'
        '</div></td></tr>'
    )


def money_text(v: Any) -> str:
    if v is None:
        return '未记录'
    return f'{float(v) / 1e8:.2f} 亿'


def render_row(run: Dict[str, Any], idx: int) -> str:
    meta = run['index']
    metrics = meta.get('metrics') or (run['metrics'] or {}).get('metrics') or {}
    status = status_of(meta, run['progress'])
    cls = status_class(meta, run['progress'])
    search = ' '.join([str(meta.get('name') or ''), str(meta.get('created_at') or ''),
                       str(meta.get('run_id') or ''), status,
                       str((run.get('basis') or {}).get('version') or '')])
    name_html = esc(meta.get("name") or "未记录")
    if run.get('dashboard_url'):
        name_html = f'<a class="rlink" href="{esc(run["dashboard_url"])}">{name_html}</a>'
    return (
        f'<tr class="run" data-i="{idx}" data-search="{esc(search)}" tabindex="0" aria-expanded="false">'
        f'<td><span class="rname"><span class="caret">▸</span>{name_html}</span>'
        f'<span class="rid">{esc(meta.get("run_id") or "未记录")}</span></td>'
        f'<td class="num" data-label="日期时间">{esc(fmt_dt(meta.get("created_at")))}</td>'
        f'<td class="recipe" data-label="配方摘要" title="{esc(run["summary"])}">{esc(run["summary"])}</td>'
        f'<td class="num" data-label="年化">{pct(metrics.get("annual"))}</td>'
        f'<td class="num" data-label="最大回撤">{pct(metrics.get("max_drawdown"))}</td>'
        f'<td class="num" data-label="年换手">{num(metrics.get("turnover_two_way"), "x")}</td>'
        f'<td class="num" data-label="成本占比">{pct(metrics.get("cost_share_of_gross"))}</td>'
        f'<td data-label="状态"><span class="status {cls}">{esc(status)}</span></td>'
        f'{version_cell(run.get("basis") or {}, run.get("current"))}'
        '</tr>'
    ) + render_detail(run, idx)


def scan_unindexed_runs(base_dir: Path, indexed: set,
                        current: Dict[str, Any] | None = None,
                        skip_legacy: bool = False,
                        skipped: List[str] | None = None) -> List[Dict[str, Any]]:
    """补出「目录在、index.json 没有」的 run，避免残缺 run 在清单里隐形。

    判定依据：下划线开头目录（如 ``_fixtures``）是夹具，不显示；其余目录按
    ``progress.json`` 的 ``status`` 归类（stopped → 已停止、failed → 失败、
    running → 进行中），两者皆无则记为 incomplete（未完成）。这类 run 没有
    ``metrics.json``，行内指标显示「未记录」，净值取 ``daily_nav.partial.csv``。

    ``skip_legacy=True`` 时跳过已作废与旧口径 run；没有 metrics 的进行中/
    未完成目录仍保留，避免正在跑的 run 因尚无 spec 快照而隐形。
    """
    out: List[Dict[str, Any]] = []
    for run_dir in sorted(base_dir.iterdir()):
        if not run_dir.is_dir() or run_dir.name.startswith('_') or run_dir.name in indexed:
            continue
        spec = read_json(run_dir / 'spec.json')
        progress = read_json(run_dir / 'progress.json')
        metrics = read_json(run_dir / 'metrics.json')
        if skip_legacy and (is_superseded({}, run_dir)
                            or (metrics is not None and is_legacy_caliber(spec))):
            if skipped is not None:
                skipped.append(run_dir.name)
            continue
        raw = str((progress or {}).get('status') or '').lower()
        status = raw or ('ok' if metrics else 'incomplete')
        window = (progress or {}).get('metrics_window') or {}
        period = (spec or {}).get('period') or {'start': window.get('start'),
                                               'end': window.get('end')}
        started_at = (progress or {}).get('started_at') or datetime.fromtimestamp(
            run_dir.stat().st_mtime).isoformat(timespec='seconds')
        meta = {
            'run_id': run_dir.name,
            'name': (spec or {}).get('name') or run_dir.name,
            'created_at': started_at,
            'status': status,
            'relative_dir': run_dir.name,
            'dir': run_dir.as_posix(),
            'period': period,
            'metrics': {},
        }
        nav_name = 'daily_nav.csv' if (run_dir / 'daily_nav.csv').exists() else 'daily_nav.partial.csv'
        out.append({
            'index': meta,
            'spec': spec,
            'metrics': metrics,
            'progress': progress,
            'recipe': (run_dir / 'recipe.txt').read_text(encoding='utf-8', errors='replace')
            if (run_dir / 'recipe.txt').exists() else '',
            'log_tail': tail_log(run_dir / 'run.log'),
            'summary': recipe_summary(spec) if spec else '未完成（无 spec 快照）',
            'nav': load_nav(run_dir / nav_name, period.get('start'), period.get('end')),
            'basis': read_run_data_basis(run_dir, metrics, progress),
            'current': current,
        })
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description='回测运行清单页生成器（单文件 HTML）')
    ap.add_argument('--runs', default=str(backtest_runs_dir() / 'index.json'),
                    help='index.json 路径（默认取 data/local_store/backtest_runs）')
    ap.add_argument('--out', help='输出 HTML 路径')
    ap.add_argument('--title', default='回测运行清单')
    ap.add_argument('--dashboard', default='回测结果看板_价量估值等权_2026-11-14.html',
                    help='看板页文件名或相对链接，用于互链')
    ap.add_argument('--dashboard-pattern', default='',
                    help='每行看板链接模板，用 {run_id} 占位；留空则不渲染行内链接')
    ap.add_argument('--include-legacy', action='store_true',
                    help='同时显示已作废与旧口径 run（默认只列当前分红税分档口径）')
    args = ap.parse_args()

    index_path = Path(args.runs)
    if not index_path.is_absolute():
        index_path = ROOT / index_path
    index = json.loads(index_path.read_text(encoding='utf-8'))
    runs_meta = index.get('runs') or []
    if not runs_meta:
        raise SystemExit(f'index.json 中没有 runs：{index_path}')
    base_dir = index_path.parent
    # 当前基础表版本：只读台账；缺失时各 run 标「无法比对」，不假装最新。
    current = load_current(default_store_root())

    runs: List[Dict[str, Any]] = []
    skipped_legacy: List[str] = []
    for meta in runs_meta:
        rel_dir = meta.get('relative_dir') or Path(str(meta.get('dir') or '')).name
        run_dir = base_dir / rel_dir
        spec = read_json(run_dir / 'spec.json')
        if not args.include_legacy and (is_superseded(meta, run_dir)
                                        or is_legacy_caliber(spec)):
            skipped_legacy.append(str(meta.get('run_id') or rel_dir))
            continue
        metrics = read_json(run_dir / 'metrics.json')
        progress = read_json(run_dir / 'progress.json')
        period = (spec or {}).get('period') or meta.get('period') or {}
        package = {
            'index': meta,
            'spec': spec,
            'metrics': metrics,
            'progress': progress,
            'recipe': (run_dir / 'recipe.txt').read_text(encoding='utf-8', errors='replace')
            if (run_dir / 'recipe.txt').exists() else '',
            'log_tail': tail_log(run_dir / 'run.log'),
            'summary': recipe_summary(spec),
            'nav': load_nav(run_dir / 'daily_nav.csv', period.get('start'), period.get('end')),
            'basis': read_run_data_basis(run_dir, metrics, progress),
            'current': current,
        }
        runs.append(package)

    runs.sort(key=lambda r: str(r['index'].get('created_at') or ''), reverse=True)
    indexed_ids = {str(r['index'].get('run_id') or '') for r in runs}
    # 已跳过（旧口径/作废）的 run 也要占住 run_id，避免被当成「未入索引」再次扫出来。
    indexed_ids.update(str(m.get('run_id') or '') for m in runs_meta)
    runs.extend(scan_unindexed_runs(base_dir, indexed_ids, current,
                                    skip_legacy=not args.include_legacy,
                                    skipped=skipped_legacy))
    runs.sort(key=lambda r: str(r['index'].get('created_at') or ''), reverse=True)
    if args.dashboard_pattern:
        for run in runs:
            rid = str(run['index'].get('run_id') or '')
            if rid and run['metrics']:
                run['dashboard_url'] = args.dashboard_pattern.replace('{run_id}', rid)

    rows = []
    payload = []
    for idx, run in enumerate(runs):
        rows.append(render_row(run, idx))
        payload.append({
            'id': str(run['index'].get('run_id') or idx),
            'name': str(run['index'].get('name') or ''),
            'color': PALETTE[idx % len(PALETTE)],
            'nav': run['nav'],
            'search': ' '.join([str(run['index'].get('name') or ''),
                                str(run['index'].get('created_at') or ''),
                                str(run['index'].get('run_id') or ''),
                                str((run.get('basis') or {}).get('version') or '')]),
        })

    counts: Dict[str, int] = {}
    for run in runs:
        label = status_of(run['index'], run['progress'])
        counts[label] = counts.get(label, 0) + 1
    dist = ' / '.join(f'{k} {v}' for k, v in sorted(counts.items()))
    index_sha = hashlib.sha256(index_path.read_bytes()).hexdigest()[:8]
    first_nav = next((r for r in runs if r['nav']), None)
    states = [basis_state(r.get('basis') or {}, current) for r in runs]
    meta_bits = [
        f'当前数据版本 <b>{esc(current["version"]) if current else "未记录"}</b>',
        f'运行 <b>{len(runs)}</b> 条',
        f'状态 <b>{esc(dist)}</b>',
        f'旧版数据 <b>{states.count("stale")}</b> 条 · 未标记 <b>{states.count("unknown")}</b> 条',
        f'索引更新 <b>{esc(fmt_dt(index.get("updated_at")))}</b>',
        f'索引 sha256 <b>{index_sha}</b>',
    ]
    if skipped_legacy:
        meta_bits.append(f'已作废/旧口径不显示 <b>{len(skipped_legacy)}</b> 条')
    if first_nav:
        nav_rows = sum(len(r['nav']) for r in runs)
        meta_bits.append(f'净值序列 <b>{nav_rows:,}</b> 点')

    anchors = ['<a href="' + esc(args.dashboard) + '">回结果看板</a>',
               '<a href="#runs">运行列表</a>']
    source_note = (f'索引：{index_path.relative_to(ROOT).as_posix() if index_path.is_relative_to(ROOT) else index_path} · '
                   f'sha256 <span class="hash">{index_sha}</span> · 更新 {fmt_dt(index.get("updated_at"))}<br>'
                   f'各 run 目录只读读取 spec.json / recipe.txt / metrics.json / daily_nav.csv / run.log / progress.json / '
                   f'data_basis.json；数据版本与 meta/data_version.json 当前版本比对，'
                   '不一致标「基于旧版数据」，缺失标「未标记」；缺失字段显示「未记录」，未做任何补算。<br>'
                   '默认只列当前分红税分档口径（spec.dividend_tax.mode=holding_period）；'
                   '已作废（index.superseded_by 或 SUPERSEDED.json）与旧口径 run 不显示，'
                   '如需全量查看加 --include-legacy。')

    html_text = LIST_TEMPLATE
    html_text = html_text.replace('{{TITLE}}', args.title)
    html_text = html_text.replace('{{H1}}', args.title)
    html_text = html_text.replace('{{META}}', ''.join(f'<span>{b}</span>' for b in meta_bits))
    html_text = html_text.replace('{{ANCHORS}}', ''.join(anchors))
    html_text = html_text.replace('{{DASHBOARD}}', esc(args.dashboard))
    html_text = html_text.replace('{{ROWS}}', ''.join(rows))
    html_text = html_text.replace('{{SOURCE_NOTE}}', source_note)
    html_text = html_text.replace('{{FOOT}}', f'{args.title} · 生成于 {date.today().isoformat()} · 只读展示')
    html_text = html_text.replace('{{RUNS_JSON}}',
                                  json.dumps(payload, ensure_ascii=False, separators=(',', ':')))
    html_text = html_text.replace('{{JS}}', LIST_JS.replace('{{PAGE_SIZE}}', str(PAGE_SIZE)))
    html_text = html_text.replace('{{STYLE}}', CSS_TEXT + LIST_CSS)

    out = Path(args.out) if args.out else ROOT / 'docs' / f'回测运行清单_{date.today().isoformat()}.html'
    if not out.is_absolute():
        out = ROOT / out
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(html_text, encoding='utf-8', newline='\n')
    total_nav = sum(len(r['nav']) for r in runs)
    print(f'已生成 {out}（{len(html_text.encode("utf-8")):,} 字节，{len(runs)} 个 run，'
          f'状态 {dist}，净值 {total_nav:,} 点）')


if __name__ == '__main__':
    sys.exit(main())
