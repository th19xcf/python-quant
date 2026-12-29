#!/usr/bin/env python3

r"""``data/local_store/factors/`` 目录级 manifest 生成。

背景：``factors/`` 是复权因子与分红、换手的正式目录，但长期没有目录级
manifest，覆盖信息只散落在 ``meta.json`` / ``fund_meta.json`` 与各文件
自身里。按 DG-3 / DG-4，正式目录需要一份可机读的记账：逐文件 SHA256、
字节数、行数、列数、标的数、日期区间，以及上游（行情分片、股本表）的
最新 mtime，全部如实取自磁盘，不做任何推算。

口径边界：

- 只统计 ``factors/`` **顶层**文件；``rebuild/`` 是任务进度目录（DG-5 的
  staging 语义），其 ``manifest.json`` 单列在 ``sub_manifests``，不当作数据文件。
  ``turnover_parts/`` 已于 2026-11-12 按 DG-32 迁到仓库根 ``_staging/turnover_parts/``，
  不再属于本目录，故不再登记。
- 写盘一律走 :func:`src.data.atomic_write.write_text_atomic`（DG-9）。
- 本模块只读数据文件，不修改任何 parquet / csv 内容。
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime
from pathlib import Path
from typing import Any

import polars as pl

from src.data.atomic_write import write_text_atomic
from src.data.local_store.paths import (
    default_store_root,
    quote_kind_files,
    quote_symbols,
)
from src.data.manifest_refresh import recompute_totals

MANIFEST_NAME = 'manifest.json'
#: 逐文件记账时用来取日期区间的候选列（按顺序取第一个命中的）。
_DATE_COLUMNS = ('trade_date', 'date', 'end_date', 'in_date', 'ex_date')
#: 已知文件的语义与产出方；未列出的文件按 ``data`` 记账。
_ROLES: dict[str, tuple[str, str]] = {
    'stock_adj_factor.parquet': (
        '个股复权因子快照（唯一来源；消费方按 LocalQuoteStore 读取）',
        'python -m src.data.local_store rebuild-factors'),
    'stock_dividend.parquet': (
        '个股分红事件表（因子重建的上游事件源）',
        'python tools/collect_stock_dividend.py'),
    'stock_turnover.parquet': (
        '个股换手率派生表',
        'python -m src.data.local_store sync-turnover（baostock 回补）'
        ' + derive-turnover（本地派生，98.95% 行）'),
    'factor_panel.parquet': (
        '日频因子面板（估值 + 财务 + 行业 PIT 合成的长表）',
        'python tools/factor_panel.py --apply（日更为 --mode incremental）'),
    'fund_adj_factor.parquet': (
        '基金复权因子快照',
        'src/data/local_store/fund_factors.py::rebuild_fund_factors'),
    'fund_dividend.parquet': (
        '场内基金分红事件表',
        'src/data/local_store/fund_factors.py::build_fund_store'),
    'fund_share_change.parquet': (
        '场内基金份额折算 / 分拆事件表',
        'src/data/local_store/fund_factors.py::build_fund_store'
        ' + tools/fund_split_repair.py（追加缺失事件）'),
    'covered_codes.txt': ('个股因子快照已覆盖标的清单（sidecar）', 'rebuild-factors 收尾'),
    'fund_covered_codes.txt': (
        '基金因子快照已覆盖标的清单（sidecar）',
        'src/data/local_store/fund_factors.py::rebuild_fund_factors'),
    'meta.json': ('个股因子构建状态（最近一次 rebuild 的统计与哈希）', 'rebuild-factors 收尾'),
    'fund_meta.json': (
        '基金因子构建状态',
        'src/data/local_store/fund_factors.py::rebuild_fund_factors'
        ' + tools/reconcile_p2_metadata.py（修正计数）'),
}
_SUB_MANIFESTS = (Path('rebuild') / MANIFEST_NAME,)
#: 逐文件附加语义键（写入 files 段对应条目）；未列出的文件不加。
#: ``fin_snapshot`` / ``pit_lag_unknown`` / ``neutralization`` 为 RD-9 强制标注，
#: 键名与 ``src/data/financials/store.py``、``src/advice/fundamental_factors.py``、
#: ``src/alpha/factors/research_candidates.py`` 保持一致（不新造命名）。
_FILE_EXTRA: dict[str, dict[str, Any]] = {
    'factor_panel.parquet': {
        'fin_snapshot': '2026-11',
        'pit_lag_unknown': True,
        'neutralization': (
            'none：ep/bp/dy/b_ocf_ttm/roe_ttm/accruals/gross_margin 均为未中性化原始因子；'
            'ep_ind_pct 只是行业 L1 内分位示例列，不是行业/市值中性化后的因子。'
            '暴露方向：ep/bp/dy/b_ocf_ttm/roe_ttm/gross_margin 正向指向低估值与高质量，'
            'accruals 正向指向高应计（收益方向通常相反）。'),
        'pit_note': (
            '财务字段按 ann_date PIT 对齐；三表无版本快照（G-072），'
            'ann_date−end_date 的真实延迟不可证，不得以「已按公告日对齐」代替。'),
    },
    'stock_turnover.parquet': {
        'source_semantics': (
            'turn 为百分数（0.1979 表示 0.1979%）。同一列含两套来源语义，按 source 列区分，'
            '禁止直接混用比对：source=baostock 256,639 行（1.42%，含 2026-11-13 回补的 '
            '18 只退市标的）是上游 baostock 日线原始 turn；'
            'source=derived:quotes_volume+float_share 17,866,334 行（98.58%）'
            '由本地派生 volume(手)×100×100÷float_share 算出。两者在可比样本上相对差 '
            'p99=8.2%、max=106%，属上游口径差异而非错值，不得用本地口径重算覆盖 baostock 行；'
            '跨来源比较须按 source 分层，混比会把口径差异误判为坏值。'
            'turn_source 是读取侧档位（attach_turn 的派生标签，不是本表列）：'
            'float_share=该票在股本表里有 ≥2 条带流通股本的有效记录，按 K 线日期 asof 逐日取值；'
            'float_share_static=只有 1 条有效记录（上市前行 float_share 为空，被 '
            'read_float_share_series 过滤掉），直接用该单一值覆盖全部 K 线、不区分生效日——'
            '因此仅在「全部 K 线都不早于该生效日」时与 asof 口径逐值等价，存在更早 K 线时会用'
            '未来股本回算，属该档的已知边界（本例 688827.SH 唯一有效记录为 2026-10-29 '
            'float=12,877,616，首根 K 线 2026-11-10，两行均为 float_share_static 且与 asof 同值；'
            '表内 44 只单记录标的同档）；无股本序列时 turn_source 回落 stored 的 source（如 baostock）。'),
        'fin_snapshot': 'n/a（换手率派生，不使用财务数据）',
        'pit_lag_unknown': False,
        'neutralization': 'none：原始换手率（百分数），未做行业/市值中性化',
    },
    'stock_adj_factor.parquet': {
        'fin_snapshot': 'n/a（复权因子，不使用财务数据）',
        'pit_lag_unknown': False,
        'neutralization': 'n/a：复权因子是价格归一化输入，不做中性化',
    },
}


from src.utils.hashing import sha256_file as _sha256


def _mtime(path: Path) -> str:
    return datetime.fromtimestamp(path.stat().st_mtime).isoformat(timespec='seconds')


def _table_entry(path: Path, relative: str) -> dict[str, Any]:
    frame = pl.scan_parquet(str(path))
    schema = frame.collect_schema()
    names = list(schema.names())
    entry: dict[str, Any] = {
        'path': relative,
        'kind': 'parquet',
        'bytes': path.stat().st_size,
        'sha256': _sha256(path),
        'mtime': _mtime(path),
        'rows': int(frame.select(pl.len()).collect().item()),
        'cols': len(names),
        'columns': names,
    }
    if 'ts_code' in names:
        entry['codes'] = int(frame.select(pl.col('ts_code').n_unique()).collect().item())
    for column in _DATE_COLUMNS:
        if column not in names:
            continue
        low, high = frame.select(
            pl.col(column).min().alias('low'), pl.col(column).max().alias('high')
        ).collect().row(0)
        entry['date_column'] = column
        entry['date_range'] = [
            None if low is None else str(low), None if high is None else str(high)]
        break
    return entry


def _text_entry(path: Path, relative: str, kind: str) -> dict[str, Any]:
    return {
        'path': relative,
        'kind': kind,
        'bytes': path.stat().st_size,
        'sha256': _sha256(path),
        'mtime': _mtime(path),
    }


def _upstream(store_root: Path) -> dict[str, Any]:
    """上游输入的最新 mtime（只 stat，不读内容）。"""
    stock_dir = store_root / 'quotes' / 'stock'
    # 标的维与文件维分列：旧布局两者相等，新布局一件标的含 history + current 多件，
    # 用标的维计件才不会把同一标的算两遍；深度由布局开关决定。
    # 下限取 1（只拦空 glob / 布局深度写错）：临时根与单测夹具只有个位数标的，
    # kind 级全表下限由 paths 的缺省在整表口径调用处负责；目录不存在按 0 计。
    symbols = (quote_symbols(store_root, 'stock', min_symbols=1,
                             context='factors manifest 上游 quotes/stock')
               if stock_dir.is_dir() else [])
    shards = (quote_kind_files(store_root, 'stock', min_files=1,
                               context='factors manifest 上游 quotes/stock')
              if stock_dir.is_dir() else [])
    latest = max((p.stat().st_mtime for p in shards), default=None)
    payload: dict[str, Any] = {
        'quotes_stock': {
            'path': 'quotes/stock',
            'files': len(shards),
            'symbols': len(symbols),
            'latest_mtime': None if latest is None else
            datetime.fromtimestamp(latest).isoformat(timespec='seconds'),
        },
    }
    shares = store_root / 'meta' / 'factors' / 'stock_shares.parquet'
    if shares.is_file():
        payload['stock_shares'] = {
            'path': 'meta/factors/stock_shares.parquet',
            'bytes': shares.stat().st_size,
            'sha256': _sha256(shares),
            'mtime': _mtime(shares),
            'rows': int(pl.scan_parquet(str(shares)).select(pl.len()).collect().item()),
        }
    return payload


def _existing_corrections(root: Path) -> list[dict[str, Any]]:
    """沿用现有 manifest 的 ``corrections`` 台账（重建不丢历史修正记录）。"""
    path = root / 'factors' / MANIFEST_NAME
    if not path.is_file():
        return []
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return []
    corrections = payload.get('corrections')
    return corrections if isinstance(corrections, list) else []


def collect_factors_manifest(
    store_root: str | Path | None = None,
) -> dict[str, Any]:
    """按磁盘现状生成 manifest 载荷（不写盘）。

    Args:
        store_root: 列存根目录；``None`` 时取项目默认 ``data/local_store``。
    """
    root = Path(store_root) if store_root is not None else default_store_root()
    factors_dir = root / 'factors'
    files: dict[str, Any] = {}
    if factors_dir.is_dir():
        for path in sorted(factors_dir.iterdir()):
            if not path.is_file() or path.name == MANIFEST_NAME:
                continue
            relative = str(path.relative_to(root)).replace('\\', '/')
            if path.suffix == '.parquet':
                files[path.name] = _table_entry(path, relative)
            else:
                kind = 'state' if path.name.endswith('.json') else 'sidecar'
                files[path.name] = _text_entry(path, relative, kind)
            role, producer = _ROLES.get(path.name, ('未登记语义', '未登记产出方'))
            files[path.name]['semantics'] = role
            files[path.name]['produced_by'] = producer
            files[path.name].update(_FILE_EXTRA.get(path.name, {}))

    sub_manifests = []
    for sub_relative in _SUB_MANIFESTS:
        path = factors_dir / sub_relative
        if path.is_file():
            sub_manifests.append({
                'path': str(Path('factors') / sub_relative).replace('\\', '/'),
                'bytes': path.stat().st_size,
                'sha256': _sha256(path),
                'mtime': _mtime(path),
            })

    payload: dict[str, Any] = {
        'dataset': 'factors',
        'version': 1,
        'status': 'completed',
        'path': 'data/local_store/factors',
        'semantics': (
            '个股/基金复权因子快照与分红、换手事件表的正式目录；'
            '一行 = 一个 (标的, 交易日) 或一个 (标的, 除权事件)，口径见各文件 semantics'
        ),
        'generated_at': datetime.now().isoformat(timespec='seconds'),
        'produced_by': 'src/data/factors_manifest.py（rebuild-factors 收尾自动刷新）',
        'files': files,
        'totals': {
            'parquet_files': 0, 'other_files': 0, 'rows': 0, 'bytes': 0,
        },
        'upstream': _upstream(root),
        'sub_manifests': sub_manifests,
        'counting': {
            'sha256': '逐文件流式计算（1 MiB 分块），不含本 manifest 自身',
            'rows': '全部顶层 *.parquet 的 num_rows 之和，跨表相加仅表示规模',
            'bytes': '全部顶层 *.parquet 的实际字节数之和（os.stat）',
            'codes': '各表 ts_code 的唯一值个数，逐表独立统计，不可跨表相加',
        },
        'method': {
            'write': 'write_text_atomic（临时文件 → fsync → os.replace），单文件原子',
            'scope': '仅 factors/ 顶层；rebuild/ 为任务进度目录，见 sub_manifests',
        },
    }
    corrections = _existing_corrections(root)
    if corrections:
        payload['corrections'] = corrections
    # totals 唯一算法：按 files 条目现算（占位零值只为了让汇总块形状固定）。
    recompute_totals(payload)
    return payload


def write_factors_manifest(store_root: str | Path | None = None) -> Path:
    """生成并原子写入 ``factors/manifest.json``，返回落盘路径。"""
    root = Path(store_root) if store_root is not None else default_store_root()
    target = root / 'factors' / MANIFEST_NAME
    payload = collect_factors_manifest(root)
    from src.data.manifest_semantics import apply_semantics  # noqa: PLC0415
    apply_semantics(payload, 'factors/manifest.json')
    write_text_atomic(
        json.dumps(payload, ensure_ascii=False, indent=2) + '\n', target)
    return target
