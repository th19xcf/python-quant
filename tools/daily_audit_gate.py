"""日更两道数值门禁：双跑（隔离重算逐行比对）与对账（表 ↔ 登记/上游索引）。

由来（2026-12-22）：近期静默错误都是「跑完不报错」——``st_intervals`` 25 条倒置区间、
``execution_ladder`` 失败率恒 0.0、``rebalances`` 口径按标的放大 71 倍，日更全程绿灯。
现有步骤只断言「执行成功」，没有任何一步对「结果是否正确」负责。本模块补两道闸门，
接入 ``tools/daily_update.py`` 的只读收尾段，critical、失败即非零退出。

两种模式（配置 ``config/daily_audit_gates.json``）::

    --mode double-run   对配置里的核心派生表在**隔离临时目录**重算一次，与正式产物做
                        规范化行内容哈希比对。只读 ``data/``，重算产物只落系统临时目录
                        （结束后删除），不改写任何已入库数据。
    --mode reconcile    对核心表与「写入期登记（manifest rows）」+「上游覆盖索引
                        （meta/daily_index.parquet）」+「结构不变量」核对行数、标的数、
                        日期覆盖首尾；差异按「表 + 行样本」落到具体位置。

阈值口径（不允许拍脑袋定数，见配置文件 ``basis``）::

    ① 结构恒等：派生表一行 = 上游一条 bar；区间起点不得晚于终点——容差恒为 0；
    ② 写入期登记：manifest 里 rows / date_range 是落盘那一刻登记的同一个值；
    ③ 末日落后只能区分两种原因：落后于上游覆盖末日 = 我方少算（红）；等于上游
       末日但落后目标交易日 = 源端未发布（记录，不红）。

判定口径::

    - 表缺失 / 空表 / 配置为空一律 ``fail``（分母为 0 不算 pass）；
    - 双跑与对账任一表 fail 即整体 rc=1；``unknown`` 不参与放行；
    - 汇总 JSON 的 ``results[]`` 逐表带 ``status`` / ``detail`` / ``samples`` / ``seconds``。

用法::

    .venv\\Scripts\\python.exe tools/daily_audit_gate.py --mode double-run --json
    .venv\\Scripts\\python.exe tools/daily_audit_gate.py --mode reconcile --target 2026-12-22
"""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import sys
import tempfile
import time
from collections import Counter
from datetime import date, datetime
from pathlib import Path
from typing import Any, Callable

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_STORE = ROOT / 'data' / 'local_store'
DEFAULT_CONFIG = ROOT / 'config' / 'daily_audit_gates.json'


# ----------------------------------------------------------------------
# 规范化行内容哈希
# ----------------------------------------------------------------------
def _cell(value: Any) -> str:
    """单元格规范化为稳定字符串（None / 布尔 / 日期 / 浮点各自固定写法）。"""
    if value is None:
        return r'\N'
    if isinstance(value, bool):
        return '1' if value else '0'
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, float):
        return 'NaN' if value != value else repr(value)
    return str(value)


def _row_strings(frame: pl.DataFrame, columns: list[str]) -> list[str]:
    """按列集合逐行规范化；行序不参与比较（比对前排序）。"""
    return ['|'.join(_cell(value) for value in row)
            for row in frame.select(columns).iter_rows()]


def frame_digest(frame: pl.DataFrame, columns: list[str]) -> str:
    """规范化行内容哈希：列集合固定 + 行内容排序后取 SHA256（行序无关）。"""
    digest = hashlib.sha256()
    for line in sorted(_row_strings(frame, columns)):
        digest.update(line.encode('utf-8'))
        digest.update(b'\n')
    return digest.hexdigest()


def compare_frames(stored: pl.DataFrame, recomputed: pl.DataFrame,
                   columns: list[str], keys: list[str] | None = None) -> dict[str, Any]:
    """逐行多重集比对：返回两侧行数、差异行数与可读样本（按 keys 排序）。"""
    left = Counter(_row_strings(stored, columns))
    right = Counter(_row_strings(recomputed, columns))
    only_stored = left - right
    only_recomputed = right - left
    order = [columns.index(key) for key in (keys or []) if key in columns]

    def _sample(counter: Counter[str], column_names: list[str]) -> list[str]:
        rows = sorted(counter.elements(),
                      key=lambda line: [line.split('|')[index] for index in order]
                      if order else line)
        return rows[:3]

    names = list(columns)
    return {
        'stored_rows': sum(left.values()),
        'recomputed_rows': sum(right.values()),
        'diff_rows': sum(only_stored.values()) + sum(only_recomputed.values()),
        'only_stored': sum(only_stored.values()),
        'only_recomputed': sum(only_recomputed.values()),
        'samples_only_stored': [dict(zip(names, line.split('|'), strict=False))
                                for line in _sample(only_stored, names)],
        'samples_only_recomputed': [dict(zip(names, line.split('|'), strict=False))
                                    for line in _sample(only_recomputed, names)],
    }


# ----------------------------------------------------------------------
# 读表
# ----------------------------------------------------------------------
def _store_paths(root: Path, rel: str) -> list[Path]:
    path = root / rel
    if path.is_dir():
        return sorted(path.glob('*.parquet'))
    return [path] if path.is_file() else []


def load_stored_frame(root: Path, rel: str, *,
                      date_column: str | None = None,
                      date_min: date | None = None,
                      date_max: date | None = None) -> pl.DataFrame:
    """按相对路径读正式产物（单文件或目录下全部分区），可按日期窗口裁剪。"""
    files = _store_paths(root, rel)
    if not files:
        raise FileNotFoundError(f'正式产物不存在：{rel}')
    frame = pl.concat([pl.read_parquet(item) for item in files],
                      how='diagonal_relaxed')
    if date_column and (date_min or date_max):
        column = pl.col(date_column)
        if date_min is not None:
            frame = frame.filter(column >= pl.lit(date_min))
        if date_max is not None:
            frame = frame.filter(column <= pl.lit(date_max))
    return frame


def _as_date(value: Any) -> date | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


def _date_bounds(frame: pl.DataFrame, column: str) -> tuple[date | None, date | None]:
    if frame.height == 0 or column not in frame.columns:
        return None, None
    series = frame.select(pl.col(column).min().alias('low'),
                          pl.col(column).max().alias('high')).row(0)
    return _as_date(series[0]), _as_date(series[1])


# ----------------------------------------------------------------------
# 双跑：重算适配器（只读 data/，只写临时目录）
# ----------------------------------------------------------------------
def _st_as_of(root: Path) -> date | None:
    """ST 区间重建的确定性 as_of：正式表覆盖窗口的最大 coverage_end。

    生产侧 ``src.data.st_history build`` 用 ``date.today()``；同一交易日重算时
    两者相等；用覆盖末日而不是运行时刻，避免跨零点重跑把开区间终点推成新的一天。
    """
    path = root / 'meta' / 'st' / 'st_coverage.parquet'
    if not path.is_file():
        return None
    frame = pl.read_parquet(path, columns=['coverage_end'])
    if frame.height == 0:
        return None
    return _as_date(frame.select(pl.col('coverage_end').max()).item())


def _recompute_st_intervals(root: Path, tmp: Path, spec: dict[str, Any]
                           ) -> dict[str, pl.DataFrame]:
    """``build_store(output_dir=tmp)`` 重算；写入闸门按「独立写入」显式放行到临时目录。

    ``write_dataset`` 的写入闸门要求调度令牌；本重算的落点是系统临时目录（不是
    ``data/``），故用 ``QUANT_ALLOW_STANDALONE`` 显式放行并留下理由，重算结束即还原。
    """
    import os  # noqa: PLC0415 - 仅重算期间改环境

    from src.data.st_history import build_store  # noqa: PLC0415 - 重算时才导入

    as_of = _st_as_of(root)
    previous = {name: os.environ.get(name)
                for name in ('QUANT_ALLOW_STANDALONE', 'QUANT_STANDALONE_REASON')}
    os.environ['QUANT_ALLOW_STANDALONE'] = '1'
    os.environ['QUANT_STANDALONE_REASON'] = '双跑门禁隔离重算（只写系统临时目录，不碰 data/）'
    try:
        build_store(root, output_dir=tmp, as_of=as_of)
    finally:
        for name, value in previous.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value
    return {rel: pl.read_parquet(tmp / rel) for rel in spec['outputs']}


def _recompute_limit_daily(root: Path, tmp: Path, spec: dict[str, Any]
                          ) -> dict[str, pl.DataFrame]:
    """用 ``limit_board.build()`` 落盘前的同一口径重算最近 N 个交易日。

    ``build()`` = ``_prepare`` → （可选按代码过滤）→ ``_apply_marks`` → 按 trade_date
    过滤排序 → 写月分区；重算复刻这条链但不写 store，产物落临时目录后再比对。
    """
    from src.data import limit_board as lb  # noqa: PLC0415 - 重算时才导入

    sessions = lb._sessions(root)
    if not sessions:
        raise RuntimeError('交易日历为空，无法确定重算窗口')
    window = int(spec.get('window_trading_days') or 20)
    start = sessions[-window] if len(sessions) >= window else sessions[0]
    frame, counters = lb._prepare(root, start, sessions[-1])
    marks = lb._apply_marks(frame, counters)
    marks = marks.filter(pl.col('trade_date') >= start) \
        .sort(['trade_date', 'ts_code'])
    out = tmp / 'limit_daily.parquet'
    out.parent.mkdir(parents=True, exist_ok=True)
    marks.write_parquet(out)
    return {spec['outputs'][0]: pl.read_parquet(out)}


ADAPTERS: dict[str, Callable[[Path, Path, dict[str, Any]], dict[str, pl.DataFrame]]] = {
    'st_intervals': _recompute_st_intervals,
    'limit_daily': _recompute_limit_daily,
}


def _scratch_root(table: str) -> Path:
    """隔离临时目录：``work/_scratch/``（``/work/*`` 已被 .gitignore 忽略）。

    不放系统 ``%TEMP%``：那条路径在受限执行环境里常被拒写（实测
    ``PermissionError: os error 5``），而重算失败会把门禁判红。只写本目录、
    结束即整目录删除，不碰 ``data/``。
    """
    base = ROOT / 'work' / '_scratch'
    base.mkdir(parents=True, exist_ok=True)
    return Path(tempfile.mkdtemp(prefix=f'double_run_{table}_', dir=str(base)))


def run_double_run(root: Path, config: dict[str, Any], *,
                   target: date | None = None,
                   only: set[str] | None = None) -> dict[str, Any]:
    """逐表重算并与正式产物比对；任一表不一致即整体失败。"""
    specs = [item for item in (config.get('double_run') or {}).get('tables', [])
             if not only or item.get('table') in only]
    results: list[dict[str, Any]] = []
    if not specs:
        return {'mode': 'double-run', 'summary': {'tables': 0, 'pass': 0, 'fail': 0},
                'results': [], 'error': '配置里没有可双跑的表'}
    for spec in specs:
        table = str(spec.get('table') or '?')
        started = time.perf_counter()
        item: dict[str, Any] = {'table': table, 'outputs': [], 'basis': spec.get('basis')}
        tmp = _scratch_root(table)
        try:
            adapter = ADAPTERS.get(str(spec.get('adapter') or ''))
            if adapter is None:
                raise KeyError(f'未注册的重算适配器 {spec.get("adapter")!r}')
            recomputed = adapter(root, tmp, spec)
            failures: list[str] = []
            for rel, frame in recomputed.items():
                date_column = spec.get('date_column')
                low, high = _date_bounds(frame, date_column) if date_column else (None, None)
                stored = load_stored_frame(root, rel, date_column=date_column,
                                           date_min=low, date_max=high)
                columns = list(frame.columns)
                ignored = [name for name in (spec.get('ignore_columns') or [])
                           if name in columns]
                columns = [name for name in columns if name not in ignored]
                missing = [name for name in columns if name not in stored.columns]
                if missing:
                    failures.append(f'{rel} 正式产物缺列 {missing}')
                    continue
                detail = compare_frames(stored, frame, columns, spec.get('keys'))
                digest_stored = frame_digest(stored, columns)
                digest_new = frame_digest(frame, columns)
                entry = {
                    'path': rel,
                    'stored_digest': digest_stored[:12],
                    'recomputed_digest': digest_new[:12],
                    **detail,
                }
                item['outputs'].append(entry)
                if digest_stored != digest_new:
                    where = ''
                    samples = (detail['samples_only_stored']
                               or detail['samples_only_recomputed'])
                    if samples:
                        where = '；样本 ' + json.dumps(samples[0], ensure_ascii=False)[:200]
                    failures.append(
                        f'{rel} 哈希 {digest_stored[:12]}≠{digest_new[:12]}'
                        f'（差异 {detail["diff_rows"]} 行：多余 {detail["only_stored"]}'
                        f'/ 缺失 {detail["only_recomputed"]}）{where}')
            item['status'] = 'fail' if failures else 'pass'
            item['detail'] = '；'.join(failures) if failures else (
                '一致 | ' + ' | '.join(
                    f'{entry["path"]} {entry["stored_rows"]} 行 {entry["stored_digest"]}'
                    for entry in item['outputs']))
        except Exception as exc:  # noqa: BLE001 - 单表异常按下红处理，不中断其它表
            item['status'] = 'fail'
            item['detail'] = f'{type(exc).__name__}: {exc}'
        finally:
            shutil.rmtree(tmp, ignore_errors=True)
        item['seconds'] = round(time.perf_counter() - started, 2)
        results.append(item)
    return _finish('double-run', results, target)


# ----------------------------------------------------------------------
# 对账：登记值 / 上游覆盖索引 / 结构不变量
# ----------------------------------------------------------------------
def _manifest_rows(manifest: dict[str, Any], rel: str) -> int | None:
    """manifest 里该产物的登记行数（单文件精确匹配；目录按分区求和）。"""
    files = manifest.get('files') or []
    if rel.endswith('.parquet'):
        name = Path(rel).name
        hits = [item for item in files
                if str(item.get('path')) == rel or str(item.get('path')).endswith(f'/{name}')]
        if hits:
            return sum(int(item.get('rows') or 0) for item in hits)
        return int(manifest['rows']) if manifest.get('rows') is not None else None
    directory = Path(rel).as_posix()
    hits = [item for item in files
            if not str(item.get('path')).startswith('meta/')
            or str(item.get('path')).startswith(directory)]
    if manifest.get('dir') == directory and files:
        return sum(int(item.get('rows') or 0) for item in files)
    if hits:
        return sum(int(item.get('rows') or 0) for item in hits)
    return int(manifest['rows']) if manifest.get('rows') is not None else None


def _upstream_index(root: Path, data_types: list[str]) -> tuple[set[str], date | None]:
    """上游覆盖索引（meta/daily_index.parquet）的代码集与覆盖末日。"""
    path = root / 'meta' / 'daily_index.parquet'
    if not path.is_file():
        raise FileNotFoundError('缺少上游覆盖索引 meta/daily_index.parquet')
    frame = pl.read_parquet(path).filter(pl.col('data_type').is_in(data_types))
    if frame.height == 0:
        raise RuntimeError(f'上游覆盖索引无 data_type={data_types} 的行')
    codes = set(frame['ts_code'].to_list())
    high = frame.select(pl.col('end').max()).item()
    return codes, _as_date(high)


def _invariant_interval_order(frame: pl.DataFrame, columns: list[str]
                              ) -> tuple[int, list[dict[str, Any]]]:
    """区间起点不得晚于终点（start_date <= end_date），违规数必须为 0。"""
    start_column, end_column = columns
    bad = frame.filter(pl.col(start_column).is_not_null()
                       & pl.col(end_column).is_not_null()
                       & (pl.col(start_column) > pl.col(end_column)))
    return bad.height, bad.head(3).to_dicts()


INVARIANTS: dict[str, Callable[[pl.DataFrame, list[str]], tuple[int, list[dict[str, Any]]]]] = {
    'interval_order': _invariant_interval_order,
}


def run_reconcile(root: Path, config: dict[str, Any], *,  # noqa: C901 - 逐项判据线性展开更好对读
                  target: date | None = None,
                  only: set[str] | None = None) -> dict[str, Any]:
    """逐表核对行数 / 标的数 / 日期覆盖首尾 / 结构不变量。"""
    specs = [item for item in (config.get('reconcile') or {}).get('tables', [])
             if not only or item.get('table') in only]
    results: list[dict[str, Any]] = []
    if not specs:
        return {'mode': 'reconcile', 'summary': {'tables': 0, 'pass': 0, 'fail': 0},
                'results': [], 'error': '配置里没有可对账的表'}
    for spec in specs:
        table = str(spec.get('table') or '?')
        rel = str(spec.get('path') or '')
        started = time.perf_counter()
        item: dict[str, Any] = {'table': table, 'path': rel, 'checks': [],
                                'basis': spec.get('basis')}
        failures: list[str] = []
        notes: list[str] = []
        try:
            frame = load_stored_frame(root, rel)
            rows = frame.height
            if rows == 0:
                failures.append('表为空（分母为 0 不算 pass）')
            item['rows'] = rows
            # ① 行数 vs 写入期登记
            manifest_path = spec.get('manifest')
            if manifest_path:
                manifest = json.loads((root / manifest_path).read_text(encoding='utf-8'))
                expected = _manifest_rows(manifest, rel)
                item['rows_manifest'] = expected
                if expected is None:
                    failures.append(f'{manifest_path} 未登记该产物行数')
                elif expected != rows:
                    failures.append(f'行数 {rows} ≠ manifest 登记 {expected}'
                                    f'（差 {rows - expected:+d}）')
                else:
                    notes.append(f'行数 {rows}=manifest')
            # ② 标的数 vs 上游覆盖索引
            code_column = spec.get('code_column') or 'ts_code'
            data_types = spec.get('upstream_data_type') or []
            if data_types and code_column in frame.columns:
                upstream_codes, upstream_end = _upstream_index(root, list(data_types))
                actual_codes = set(frame[code_column].drop_nulls().to_list())
                extra = sorted(actual_codes - upstream_codes)
                missing = len(upstream_codes - actual_codes)
                item['codes'] = len(actual_codes)
                item['codes_extra'] = len(extra)
                item['codes_missing'] = missing
                if extra:
                    failures.append(f'标的数 {len(actual_codes)}，其中 {len(extra)} 个'
                                    f'不在上游覆盖索引内：{",".join(extra[:5])}')
                else:
                    notes.append(f'标的 {len(actual_codes)} ⊆ 上游 {len(upstream_codes)}'
                                 f'（未覆盖 {missing}）')
                # ③ 日期覆盖首尾 vs 上游末日（区分「我方少算」与「源端未发布」）
                date_column = spec.get('date_column')
                if date_column and date_column in frame.columns:
                    _, local_end = _date_bounds(frame, date_column)
                    item['date_end'] = local_end.isoformat() if local_end else None
                    item['upstream_end'] = upstream_end.isoformat() if upstream_end else None
                    if local_end is None:
                        failures.append(f'{date_column} 全空')
                    elif upstream_end is not None and local_end < upstream_end:
                        failures.append(
                            f'末日 {local_end} 落后上游覆盖末日 {upstream_end}'
                            f'（我方少算/漏算）')
                    elif target is not None and local_end < target:
                        notes.append(f'末日 {local_end} 落后目标 {target}，'
                                     f'与上游末日一致 → 源端未发布（非我方错误）')
                    else:
                        notes.append(f'末日 {local_end} 已对齐上游 {upstream_end}')
                # ③' 只覆盖部分日期的表（如停牌表只登记停牌行）：行级 max 不是覆盖上界，
                # 用构建期声明的 coverage.json 的 end 与上游末日比对。
                coverage_json = spec.get('coverage_json')
                if coverage_json and upstream_end is not None:
                    declared = json.loads(
                        (root / coverage_json).read_text(encoding='utf-8'))
                    local_end = _as_date(declared.get('end'))
                    item['declared_end'] = local_end.isoformat() if local_end else None
                    item['upstream_end'] = upstream_end.isoformat()
                    if local_end is None:
                        failures.append(f'{coverage_json} 未登记 end')
                    elif local_end < upstream_end:
                        failures.append(f'声明覆盖末日 {local_end} 落后上游覆盖末日'
                                        f' {upstream_end}（我方少算/漏算）')
                    elif target is not None and local_end < target:
                        notes.append(f'声明末日 {local_end} 落后目标 {target}，'
                                     f'与上游末日一致 → 源端未发布（非我方错误）')
                    else:
                        notes.append(f'声明末日 {local_end} 已对齐上游 {upstream_end}')
            # ④ 结构不变量
            for name in spec.get('invariants') or []:
                check = INVARIANTS.get(str(name))
                if check is None:
                    failures.append(f'未注册的不变量 {name!r}')
                    continue
                columns = spec.get('interval_columns') or []
                violations, samples = check(frame, list(columns))
                item['checks'].append({'name': name, 'violations': violations,
                                       'samples': samples})
                if violations:
                    failures.append(f'{name} 违规 {violations} 条；样本 '
                                    + json.dumps(samples[:2], ensure_ascii=False,
                                                 default=str)[:200])
                else:
                    notes.append(f'{name} 违规 0')
            item['status'] = 'fail' if failures else 'pass'
            item['detail'] = '；'.join(failures) if failures else '；'.join(notes)
        except Exception as exc:  # noqa: BLE001 - 单表异常按下红处理，不中断其它表
            item['status'] = 'fail'
            item['detail'] = f'{type(exc).__name__}: {exc}'
        item['seconds'] = round(time.perf_counter() - started, 2)
        results.append(item)
    return _finish('reconcile', results, target)


def _finish(mode: str, results: list[dict[str, Any]],
            target: date | None) -> dict[str, Any]:
    passed = sum(1 for item in results if item['status'] == 'pass')
    return {
        'mode': mode,
        'target': target.isoformat() if target else None,
        'summary': {'tables': len(results), 'pass': passed,
                    'fail': len(results) - passed},
        'results': results,
    }


# ----------------------------------------------------------------------
# 入口
# ----------------------------------------------------------------------
def _render(payload: dict[str, Any]) -> str:
    summary = payload.get('summary') or {}
    head = (f'[{payload["mode"]}] {summary.get("tables", 0)} 表 / '
            f'pass {summary.get("pass", 0)} / fail {summary.get("fail", 0)}')
    if payload.get('error'):
        return f'{head} | {payload["error"]}'
    lines = [head]
    for item in payload['results']:
        mark = 'PASS' if item['status'] == 'pass' else 'FAIL'
        lines.append(f'  {mark} {item["table"]} {item["seconds"]}s | {item["detail"]}')
    return '\n'.join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='日更数值门禁（双跑 / 对账）')
    parser.add_argument('--mode', required=True, choices=('double-run', 'reconcile'))
    parser.add_argument('--root', default=str(DEFAULT_STORE))
    parser.add_argument('--config', default=str(DEFAULT_CONFIG))
    parser.add_argument('--target', default=None, help='目标交易日 YYYY-MM-DD')
    parser.add_argument('--only', default='', help='逗号分隔表名')
    parser.add_argument('--json', action='store_true')
    args = parser.parse_args(argv)

    config = json.loads(Path(args.config).read_text(encoding='utf-8'))
    target = date.fromisoformat(args.target) if args.target else None
    only = {item.strip() for item in args.only.split(',') if item.strip()}
    runner = run_double_run if args.mode == 'double-run' else run_reconcile
    payload = runner(Path(args.root), config, target=target, only=only or None)
    payload['seconds'] = round(sum(item['seconds'] for item in payload['results']), 2)
    if args.json:
        print(json.dumps(payload, ensure_ascii=False, indent=2, default=str))
    else:
        print(_render(payload))
    failed = (payload.get('summary') or {}).get('fail', 0)
    return 1 if failed or payload.get('error') else 0


if __name__ == '__main__':
    sys.exit(main())
