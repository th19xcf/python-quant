#!/usr/bin/env python3

r"""外部依赖数据契约占位（停复牌 / 行业 PIT / 指数成分历史）。

问题
====
回测与选股里有几条约束被**隐式假设**成立，但项目并没有对应的权威本地数据：

- 「停牌不可买」——没有停复牌日表，撮合引擎只能按有行情即认为可交易；
- 「行业中性化 / 分组回测」——`meta/industry/` 只有近期日快照；按生效日的
  PIT 区间表另有申万官方来源 `meta/industry_pit/industry_pit_sw.parquet`
  （`in_date`/`out_date`），契约已改挂该表；同目录的 `industry_snapshot_recent.parquet`
  是通达信近期快照视图，不得用于历史回溯；
- 「指数成分内选股」——没有成分进出区间，用当前成分回测历史会有成分股
  幸存者偏差。

此前这些缺口既不报错也不告警，等价于「没数据 ⇒ 约束不生效」，结论看起来
正常但存在系统性偏差。本模块把缺口登记成**显式契约**：声明权威路径、必需
列、粒度、候选来源与缺失影响，并提供只读巡检，使「未就绪」成为可观测状态。

只读：不写 ``data/**``，不采集、不修复；``ready`` 只在文件存在、必需列齐全
且 ``coverage.json`` 声明 ``complete=true`` 时才成立。占位期一律报
``missing`` / ``partial``，业务代码不得据此放行相关约束。

用法::

    python -m src.data.quality.extended_contracts --json
    python -m src.data.quality.extended_contracts --fail-on-gap   # 可挂 CI
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import asdict, dataclass
from datetime import date
from pathlib import Path
from typing import Any

import polars as pl
from loguru import logger
from polars.exceptions import PolarsError

from src.data.local_store.paths import default_store_root


@dataclass(frozen=True)
class ContractSpec:
    """一份尚未落地的数据契约声明。"""

    key: str
    label: str
    #: 相对列存根目录的权威产物路径
    path: str
    #: 必需列（缺一即为 partial）
    required_columns: tuple[str, ...]
    grain: str
    #: 可选覆盖声明文件（相对列存根目录），需含 complete=true
    coverage_path: str
    source_candidates: tuple[str, ...]
    impact_if_missing: str
    #: 覆盖声明 ``end`` 允许滞后的自然日上限；超期即视为不新鲜
    max_lag_days: int = 10


CONTRACTS: tuple[ContractSpec, ...] = (
    ContractSpec(
        key='suspension',
        label='停复牌日表',
        path='meta/suspension/suspension_daily.parquet',
        required_columns=('ts_code', 'trade_date', 'is_suspended'),
        grain='(ts_code, trade_date)',
        coverage_path='meta/suspension/coverage.json',
        source_candidates=('沪深交易所停复牌公告', '东方财富', 'BaoStock'),
        impact_if_missing='停牌日仍可能被撮合成交，回测虚增可交易性与成交达成率',
    ),
    ContractSpec(
        key='industry_pit',
        label='行业分类 PIT 区间表',
        # 唯一可回溯的行业来源：申万官方分类变动表（`in_date`/`out_date` 区间）。
        # 同目录的 `industry_snapshot_recent.parquet` 是通达信 T 代码树，由本地 6 份日快照
        # 做变更点抽取而来（2026-11-03 起、`end_date` 全空），实质是近期快照
        # 视图，已降级为非正式 PIT，不得作为本契约的产物。
        # 独立目录：`meta/industry/` 下的 `industry_*.parquet` 是日快照，
        # 被 freshness 的 latest_glob 直接读取（依赖 as_of 列）。
        path='meta/industry_pit/industry_pit_sw.parquet',
        required_columns=('ts_code', 'industry_l1', 'in_date', 'out_date'),
        grain='(ts_code, in_date)',
        coverage_path='meta/industry_pit/industry_pit_sw_coverage.json',
        source_candidates=('申万宏源研究个股行业分类变动历史', '巨潮资讯'),
        impact_if_missing=(
            '行业中性化与分组回测将失去唯一可回溯的行业归属，'
            '只能用当前行业回填历史，引入前视偏差'),
        # max_lag_days 不显式放宽：`industry_pit_sw` 由手工 CLI
        # `python -m src.data.industry_pit build` 更新，仓库内没有日更调度，
        # 上游发布节奏未确认（登记见 docs/数据缺口登记.md）。宁可让滞后告警
        # 继续响，也不为消警把阈值调宽。
    ),
    ContractSpec(
        key='index_membership',
        label='指数成分进出区间表',
        # 唯一权威表示：由 ``meta/index_members/index_weight_monthly.parquet``
        # （tushare 月末成分快照，6 指数，2009 起）按月差分派生，带真实 out_date。
        # 开闭语义复用 ``out_date_known``（false=未出册/开放），未结束行的
        # out_date 写哨兵 9999-12-31，不再用 NULL。
        # 旧 ``meta/index_membership/membership_intervals.parquet`` 是「仅 2 天
        # 官方快照差分」的残件（out_date 全空），不再被本契约读取。
        path='meta/index_members/membership_intervals.parquet',
        required_columns=('index_code', 'ts_code', 'in_date', 'out_date',
                          'out_date_known'),
        grain='(index_code, ts_code, in_date)',
        coverage_path='meta/index_members/coverage.json',
        source_candidates=('中证指数官网', '沪深交易所指数成分公告'),
        impact_if_missing='指数成分内选股用当前成分回测历史，引入成分股幸存者偏差',
        # 源是月度快照，月末最后交易日到观察日天然可滞后近一个月
        max_lag_days=40,
    ),
)


def _read_columns(path: Path) -> list[str] | None:
    try:
        return list(pl.read_parquet_schema(path).keys())
    except (OSError, ValueError, TypeError, PolarsError):
        return None


def _coverage_complete(path: Path) -> bool | None:
    if not path.is_file():
        return None
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return False
    return bool(payload.get('complete')) if isinstance(payload, dict) else False


def _read_coverage(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {}
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return {}
    return payload if isinstance(payload, dict) else {}


def _coverage_lag_days(payload: dict[str, Any], as_of: date) -> int | None:
    """覆盖声明 ``end`` 距观察日的自然日差；缺失或不可解析返回 None。"""
    raw = str(payload.get('end') or '')[:10]
    if not raw:
        return None
    try:
        declared = date.fromisoformat(raw)
    except ValueError:
        return None
    return max(0, (as_of - declared).days)


#: 阻塞码 → 人类可读标签（豁免登记按码精确匹配，不允许按整项放行）。
_BLOCKER_LABELS = {
    'missing': '权威产物缺失',
    'schema': 'Parquet schema 不可读',
    'columns': '缺少必需列',
    'empty': '产物为空表',
    'rows': '行数统计失败',
    'coverage_missing': '缺少覆盖声明',
    'coverage_complete': '覆盖声明 complete=false（区间不完整）',
    'max_lag': '覆盖声明过期',
}

#: 默认豁免登记表（相对仓库根）；不存在时不启用任何豁免。
DEFAULT_EXEMPTION_REGISTRY = (
    Path(__file__).resolve().parents[3] / 'config' / 'extended_contract_exemptions.json')


def load_exemptions(path: Path | str | None = None) -> dict[str, dict[str, Any]]:
    """读取契约豁免登记表，返回 ``{契约 key: 登记条目}``；缺失/损坏返回空表。"""
    target = Path(path) if path is not None else DEFAULT_EXEMPTION_REGISTRY
    if not target.is_file():
        return {}
    try:
        payload = json.loads(target.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return {}
    items = payload.get('exemptions') if isinstance(payload, dict) else None
    if not isinstance(items, list):
        return {}
    out: dict[str, dict[str, Any]] = {}
    for item in items:
        if isinstance(item, dict) and isinstance(item.get('key'), str):
            out[item['key']] = item
    return out


def _exemption_for(
    key: str, exemptions: dict[str, dict[str, Any]], today: date,
) -> dict[str, Any] | None:
    """返回对当前契约仍生效的豁免登记；未登记、缺码或已过期均返回 ``None``。"""
    item = exemptions.get(key)
    if not isinstance(item, dict):
        return None
    blockers = item.get('blockers')
    if not isinstance(blockers, list) or not blockers:
        return None
    if not str(item.get('gap_id') or '').strip() or not str(item.get('reason') or '').strip():
        return None
    raw_review = str(item.get('review_by') or '')[:10]
    if raw_review:
        try:
            if today > date.fromisoformat(raw_review):
                return None
        except ValueError:
            return None
    return item


def active_exemption(
    key: str, exemptions: dict[str, dict[str, Any]], today: date,
) -> dict[str, Any] | None:
    """公开入口：复用 ``_exemption_for`` 的既有语义（key + 阻塞码 + 到期日）。

    供保鲜等其它只读消费者按契约 key 读取同一份豁免登记，不另建一套机制。
    """
    return _exemption_for(key, exemptions, today)


def check_contracts(store_root: Path | str | None = None, *,
                    as_of: date | None = None,
                    exemptions: dict[str, dict[str, Any]] | None = None,
                    ) -> list[dict[str, Any]]:
    """只读巡检所有契约，返回逐项状态与阻塞原因。

    ``exemptions`` 给出 ``config/extended_contract_exemptions.json`` 的解析结果时，
    已登记且未过期的阻塞码转为 ``exemptions``（仍随结果输出），状态记为 ``ready``；
    未登记 / 已过期 / 新增的阻塞码继续留在 ``blockers`` 并判 ``partial``。纯函数默认
    不启用豁免，调用方（日更 CLI）显式传入登记表，避免测试被全局配置带偏。
    """
    root = Path(store_root) if store_root is not None else default_store_root()
    today = as_of or date.today()
    registry = exemptions or {}
    results: list[dict[str, Any]] = []
    for spec in CONTRACTS:
        data_path = root / spec.path
        coverage_path = root / spec.coverage_path
        blockers: list[tuple[str, str]] = []

        if not data_path.is_file():
            blockers.append(('missing', f'权威产物缺失：{spec.path}'))
            columns: list[str] = []
            rows: int | None = None
        else:
            columns = _read_columns(data_path) or []
            if not columns:
                blockers.append(('schema', _BLOCKER_LABELS['schema']))
            missing_cols = [c for c in spec.required_columns if c not in columns]
            if missing_cols:
                blockers.append(('columns', f'缺少必需列：{missing_cols}'))
            try:
                rows = int(pl.scan_parquet(data_path).select(pl.len()).collect().item())
                if rows == 0:
                    blockers.append(('empty', _BLOCKER_LABELS['empty']))
            except (OSError, ValueError, TypeError, PolarsError):
                rows = None
                blockers.append(('rows', _BLOCKER_LABELS['rows']))

        payload = _read_coverage(coverage_path)
        complete = bool(payload.get('complete')) if payload else (
            None if not coverage_path.is_file() else False)
        if complete is None:
            blockers.append(
                ('coverage_missing', f'缺少覆盖声明：{spec.coverage_path}'))
        elif not complete:
            blockers.append(('coverage_complete',
                             '覆盖声明 complete=false（区间不完整）'))
        lag_days = _coverage_lag_days(payload, today)
        if lag_days is not None and lag_days > spec.max_lag_days:
            # 只建过一次就永远「ready」是最危险的：把过期也当成阻塞项
            blockers.append((
                'max_lag',
                f'覆盖声明 end={payload.get("end")} 滞后 {lag_days} 天'
                f'（>{spec.max_lag_days}），需重新生成'))

        exemption = _exemption_for(spec.key, registry, today)
        exempted_codes = set(exemption.get('blockers') or []) if exemption else set()
        active: list[str] = []
        exemptions_note: list[str] = []
        for code, message in blockers:
            if exemption and code in exempted_codes:
                exemptions_note.append(
                    f'已登记豁免 {exemption["gap_id"]}（{code}）：{exemption["reason"]}')
            else:
                active.append(message)

        if not data_path.is_file():
            status = 'missing'
        elif active:
            status = 'partial'
        else:
            status = 'ready'

        results.append({
            **asdict(spec),
            'status': status,
            'exists': data_path.is_file(),
            'bytes': data_path.stat().st_size if data_path.is_file() else 0,
            'rows': rows,
            'columns': columns,
            'coverage_complete': complete,
            'coverage_end': payload.get('end'),
            'lag_days': lag_days,
            'blockers': active,
            'exemptions': exemptions_note,
        })
    return results


def summarize(results: list[dict[str, Any]]) -> dict[str, int]:
    return {
        'total': len(results),
        'ready': sum(r['status'] == 'ready' for r in results),
        'partial': sum(r['status'] == 'partial' for r in results),
        'missing': sum(r['status'] == 'missing' for r in results),
        'exempted': sum(bool(r.get('exemptions')) for r in results),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='外部依赖数据契约只读巡检')
    parser.add_argument('--root', default=None, help='列存根目录（缺省用配置默认值）')
    parser.add_argument('--json', action='store_true', help='以 JSON 输出')
    parser.add_argument('--fail-on-gap', action='store_true',
                        help='存在 missing/partial 时返回非零退出码')
    parser.add_argument('--as-of', default=None,
                        help='观察日 YYYY-MM-DD（缺省今天，用于判定覆盖是否过期）')
    parser.add_argument('--exemptions', default=None,
                        help='豁免登记表路径（缺省 config/extended_contract_exemptions.json，'
                             '传空串表示不启用）')
    args = parser.parse_args(argv)

    as_of = None
    if args.as_of:
        try:
            as_of = date.fromisoformat(args.as_of[:10])
        except ValueError:
            logger.error(f'--as-of 无法解析: {args.as_of}')
            return 2

    if args.exemptions == '':
        exemptions: dict[str, dict[str, Any]] = {}
    else:
        exemptions = load_exemptions(args.exemptions)
    results = check_contracts(args.root, as_of=as_of, exemptions=exemptions)
    summary = summarize(results)
    if args.json:
        sys.stdout.write(json.dumps({'summary': summary, 'contracts': results},
                                    ensure_ascii=False, indent=2) + '\n')
    else:
        logger.info(f'[contracts] 汇总：{summary}')
        for item in results:
            level = logger.warning if item['status'] != 'ready' else logger.info
            message = item['blockers'] or ['就绪']
            if item['exemptions']:
                message = [*message, *item['exemptions']]
            level(f'[contracts] {item["key"]} {item["status"]}: '
                  f'{message}；缺失影响：{item["impact_if_missing"]}')
    gaps = summary['missing'] + summary['partial']
    if args.fail_on_gap and gaps:
        logger.error(f'[contracts] {gaps} 项扩展数据契约未就绪；'
                     '相关业务约束不得据此放行')
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
