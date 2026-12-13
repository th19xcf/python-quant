#!/usr/bin/env python3
"""L3 取数与样本冻结（S2）：把一次评测的输入固化为可复现的冻结描述。

职责边界：

- 只做「冻结 → 取数」这一层。不接涨跌停/停牌/ST/新股/退市（S4），
  不做窗口切分（S3）、统计（S5）、诊断（S6）、判决与编排（S7/S8）。
- 取数统一走回测取数单入口 ``DataFetcher.get_stock_batch``
  （``src/usecases/run_backtest.py`` 同一出口），本模块**不直接**读取
  parquet 行情文件，避免绕过复权、退市剔除与覆盖度校验。
- 复权口径为点时前复权：``adjustment_type='qfq'`` 且 ``as_of=data_end``。
  qfq 因子按 ``qfq[t] / qfq[as_of]`` 回滚，观察日之后新发生的除权事件
  不影响 ``[start, data_end]`` 段价格，因此同一冻结描述在后续新增分红后
  仍能重放出同样的输入；hfq 会随未来事件整体缩放，不适合做冻结。

冻结描述（``build_frozen_sample`` 返回值）就是 S1 契约
``evidence.adjustment_audit`` 的内容，不另建第二套描述：

- ``data_end`` / ``price_source`` 分别写入 evidence 同名键；
- 完整冻结描述写入 ``evidence.adjustment_audit``；
- ``frozen_evidence`` 直接产出这三个键，交给 S7 汇总。

指纹分三层，全部用 ``tools.l3_contract.canonical_json`` 同一套规范 JSON：

- ``universe_hash``：冻结标的清单的 sha256；
- ``series_hash``：逐标的 ``rows/start/end/sha256`` 记录的 sha256；
- ``fingerprint``：除自身外整份冻结描述的 sha256。

重放一致性保证：``load_frozen_sample`` 只认冻结描述里的标的、区间、字段与
频率，不读调用时的标的清单或元数据；取回后逐标的复算行数、首尾日期与
调整后字段序列 sha256，任一不符即抛 ``FreezeMismatchError``（明确报
「不可复现」），绝不补空值或用最新数据顶替。

用法::

    python tools/l3_frozen_sample.py build --spec spec.json \
        --data-end 2026-12-04 --start 2010-01-01 --out frozen.json
    python tools/l3_frozen_sample.py verify --frozen frozen.json
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from datetime import date, datetime
from pathlib import Path
from typing import Any, Callable

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools.l3_contract import canonical_json  # noqa: E402

FREEZE_VERSION = 'L3-FREEZE-v1'
ADJUSTMENT = 'qfq'
PRICE_SOURCE = 'local_store_qfq_asof'
DEFAULT_FREQUENCY = '1d'

HEX64 = re.compile(r'[0-9a-f]{64}')
TOKEN = re.compile(r'[0-9A-Za-z_.-]+')
FIELD_CODE = re.compile(r'[0-9A-Za-z_]+')
SECURITY_CODE = re.compile(r'[0-9]{6}(?:\.[A-Za-z]{2})?')

SOURCE_KEYS = ('codes', 'ts_codes', 'symbols', 'universe')
START_KEYS = ('start', 'start_date', 'analysis_start')
#: 复权降级审计（可选键）：{count: 降级次数, codes: 受影响标的升序清单}
QFQ_DEGRADATION_KEY = 'qfq_degradation'
#: 候选池内未进入评分池的标的（可选键）：升序代码清单
#: 情形：分析区间无行情行，或因子输入（``float_share``）整只缺记录。
UNIVERSE_SKIPPED_KEY = 'universe_skipped'
FREEZE_KEYS = frozenset({
    'freeze_version', 'price_source', 'adjustment', 'as_of', 'frequency',
    'sample_start', 'data_end', 'input_fields', 'universe', 'universe_hash',
    'symbols', 'series_hash', 'fingerprint', QFQ_DEGRADATION_KEY,
    UNIVERSE_SKIPPED_KEY, 'allow_null_fields',
})
#: 旧冻结描述没有降级审计、无行标的审计与空值容忍标记，读取时保持向后兼容
FREEZE_OPTIONAL_KEYS = frozenset({
    QFQ_DEGRADATION_KEY, UNIVERSE_SKIPPED_KEY, 'allow_null_fields'})
SYMBOL_KEYS = frozenset({
    'ts_code', 'rows', 'start', 'end', 'input_fields', 'sha256',
})

Provider = Callable[[list[str], str, str, str, str, str],
                    dict[str, Any] | tuple[dict[str, Any], list[dict[str, Any]]]]


class FreezeError(ValueError):
    """冻结描述非法、spec 缺必要输入，或取数遇到缺字段/越界。"""


class FreezeDataError(FreezeError):
    """数据缺失、字段缺失或请求区间越界；必须显式失败，不得静默补空。"""


class FreezeMismatchError(FreezeError):
    """按冻结描述重放得到的数据与冻结值不一致，即明确报不可复现。"""


def _sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode('utf-8')).hexdigest()


def _parse_date(value: Any, where: str) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        try:
            return date.fromisoformat(value.strip()[:10])
        except ValueError as exc:
            raise FreezeError(f'{where}: 不是合法日期：{value!r}') from exc
    raise FreezeError(f'{where}: 不是合法日期：{value!r}')


def _iso(value: Any, where: str) -> str:
    return _parse_date(value, where).isoformat()


def _extract_fields(spec: dict) -> list[str]:
    signal = spec.get('signal_definition')
    if not isinstance(signal, dict):
        raise FreezeError('spec.signal_definition 必须是对象')
    raw = signal.get('input_fields')
    if not isinstance(raw, list) or not raw:
        raise FreezeError('spec.signal_definition.input_fields 必须是非空数组')
    fields: set[str] = set()
    for item in raw:
        if not isinstance(item, str) or not FIELD_CODE.fullmatch(item.strip()):
            raise FreezeError(f'spec.signal_definition.input_fields 含非法字段：{item!r}')
        fields.add(item.strip())
    return sorted(fields)


def _parse_universe(universe: Any) -> tuple[list[str], str | None]:
    """解析 spec.stock_universe，返回（标的清单, 可选起始日）。"""
    if isinstance(universe, str):
        code = universe.strip()
        if not SECURITY_CODE.fullmatch(code):
            raise FreezeError(
                'spec.stock_universe 为字符串时必须是证券代码；'
                '多标的使用 {"codes": [...], "start": "YYYY-MM-DD"}')
        return [code], None
    embedded_start: str | None = None
    if isinstance(universe, dict):
        for key in START_KEYS:
            if universe.get(key) is not None:
                embedded_start = str(universe[key])
                break
        for key in SOURCE_KEYS:
            if universe.get(key) is not None:
                universe = universe[key]
                break
        else:
            raise FreezeError(f'spec.stock_universe 对象缺标的清单，可用键 {SOURCE_KEYS}')
    if not isinstance(universe, (list, tuple)) or not universe:
        raise FreezeError('spec.stock_universe 必须是非空标的数组')
    codes: list[str] = []
    for item in universe:
        if not isinstance(item, str) or not TOKEN.fullmatch(item.strip()):
            raise FreezeError(f'spec.stock_universe 含非法标的：{item!r}')
        codes.append(item.strip())
    unique = sorted(set(codes))
    if len(unique) != len(codes):
        raise FreezeError('spec.stock_universe 存在重复标的')
    return unique, embedded_start


def _resolve_start(spec: dict, start: Any, embedded: str | None) -> date:
    if start is not None:
        return _parse_date(start, 'start')
    if embedded is not None:
        return _parse_date(embedded, 'spec.stock_universe.start')
    raise FreezeError(
        '缺少样本起始日：请显式传 start，或在 spec.stock_universe 写 start')


def _to_date_expr(frame: pl.DataFrame) -> pl.Expr:
    dtype = frame.schema['date']
    if dtype == pl.Utf8:
        return pl.col('date').str.slice(0, 10).str.to_date('%Y-%m-%d')
    if isinstance(dtype, pl.Datetime):
        return pl.col('date').dt.date()
    return pl.col('date').cast(pl.Date)


def _canonical_cell(value: Any, where: str, *, allow_null: bool = False) -> str:
    if value is None:
        if allow_null:
            return 'null'
        raise FreezeDataError(f'{where}: 输入字段含空值，禁止静默补空')
    if isinstance(value, bool):
        return '1' if value else '0'
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if value != value or value in (float('inf'), float('-inf')):
            raise FreezeDataError(f'{where}: 输入字段含非有限数值')
        return format(value, '.12g')
    return str(value)


def _series_sha256(frame: pl.DataFrame, fields: list[str],
                   *, allow_null: bool = False) -> str:
    lines = []
    for row in frame.iter_rows(named=True):
        parts = [_iso(row['date'], 'series.date')]
        parts.extend(_canonical_cell(row[field], f'series.{field}',
                                     allow_null=allow_null) for field in fields)
        lines.append('\t'.join(parts))
    return _sha256_text('\n'.join(lines))


def _prepare_frame(
    code: str,
    frame: Any,
    start: date,
    end: date,
    fields: list[str],
    *,
    require_full_coverage: bool,
    allow_empty: bool = False,
    allow_null_fields: bool = False,
) -> tuple[pl.DataFrame | None, dict[str, Any] | None]:
    if not isinstance(frame, pl.DataFrame) or frame.height == 0:
        if allow_empty:
            return None, None
        raise FreezeDataError(f'{code}: 请求区间内无行情行')
    if 'date' not in frame.columns:
        raise FreezeDataError(f'{code}: 行情缺 date 列')
    missing = [field for field in fields if field not in frame.columns]
    if missing:
        raise FreezeDataError(f'{code}: 行情缺输入字段 {missing}')
    frame = frame.with_columns(_to_date_expr(frame))
    frame = frame.filter((pl.col('date') >= start) & (pl.col('date') <= end))
    if frame.is_empty():
        if allow_empty:
            return None, None
        raise FreezeDataError(
            f'{code}: {start.isoformat()}~{end.isoformat()} 区间内无行情行')
    frame = frame.sort('date')
    if not allow_null_fields:
        empty_fields = [field for field in fields if frame[field].null_count() > 0]
        if empty_fields:
            raise FreezeDataError(f'{code}: 输入字段含空值 {empty_fields}')
    first = _parse_date(frame['date'].min(), f'{code}.start')
    last = _parse_date(frame['date'].max(), f'{code}.end')
    if require_full_coverage:
        if first > start:
            raise FreezeDataError(
                f'{code}: 行情起点 {first.isoformat()} 晚于请求起点 {start.isoformat()}，'
                '区间越界，禁止用较短样本顶替')
        if last < end:
            raise FreezeDataError(
                f'{code}: 行情终点 {last.isoformat()} 早于请求终点 {end.isoformat()}，'
                '区间越界，禁止用最新数据顶替')
    record = {
        'ts_code': code,
        'rows': frame.height,
        'start': first.isoformat(),
        'end': last.isoformat(),
        'input_fields': list(fields),
        'sha256': _series_sha256(frame, fields, allow_null=allow_null_fields),
    }
    return frame, record


def make_provider(*, include_delisted: bool = False) -> Provider:
    """构造生产取数 provider；``include_delisted`` 时不过滤退市标的。

    横截面口径要求「含已退市标的，避免幸存者偏差」（契约第六节），因此 L3
    需要绕过回测批量入口的退市剔除；退市标的仍只读本地列存并走同一出口
    复权（``_batch_from_local_store``），不改变复权与时点口径。取数结果以
    ``(frames, degradation)`` 返回，降级记录供冻结审计使用。
    """
    from src.usecases.run_backtest import _get_shared_data_fetcher

    def provider(codes: list[str], start: str, end: str, frequency: str,
                 adjustment: str, as_of: str) -> tuple[dict[str, Any], list]:
        fetcher, _db = _get_shared_data_fetcher()
        anchor = date.fromisoformat(as_of) if as_of else None
        if not include_delisted:
            degradation: list[dict[str, Any]] = []
            frames = fetcher.get_stock_batch(
                list(codes), start, end, frequency=frequency,
                adjustment_type=adjustment, as_of=anchor,
                degradation_sink=degradation)
            return frames, degradation
        from src.data.managers.data_fetcher import _qfq_degrade_collection

        with _qfq_degrade_collection() as collector:
            cache_params = {
                'frequency': frequency,
                'adjustment_type': adjustment,
                'as_of': str(anchor) if anchor else None,
            }
            frames, pending = fetcher._batch_from_local_store(  # noqa: SLF001
                list(codes), start, end, frequency, adjustment, anchor,
                cache_params)
            for code in pending:
                try:
                    frame = fetcher.get_stock_data(
                        code, start, end, frequency, adjustment, anchor)
                except Exception:  # noqa: BLE001 - 先判定本地是否真的无行
                    probe = fetcher._get_data_from_local_store(  # noqa: SLF001
                        'stock', code, start, end, frequency)
                    if probe is None or probe.is_empty():
                        # 区间内本地确无行情行（如早年退市标的），不伪造行，
                        # 由冻结的 universe_skipped 审计登记。
                        continue
                    raise
                if not frame.is_empty():
                    frames[code] = frame
            degradation = list(collector.records)
        return frames, degradation

    return provider


def _default_provider(
    codes: list[str], start: str, end: str, frequency: str,
    adjustment: str, as_of: str,
    degradation_sink: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """生产取数：复用回测取数单入口，不在此处直接读 parquet。"""
    frames, degradation = _split_provider_result(make_provider()(
        list(codes), start, end, frequency, adjustment, as_of))
    if not isinstance(frames, dict):
        raise FreezeDataError('取数结果必须是 {ts_code: DataFrame} 映射')
    if degradation_sink is not None:
        degradation_sink.extend(degradation)
    return frames


def _split_provider_result(result: Any) -> tuple[Any, list[dict[str, Any]]]:
    """取数结果可带复权降级记录：(frames, degradation)；默认只有 frames。"""
    if isinstance(result, tuple):
        if len(result) != 2:
            raise FreezeDataError('取数结果 tuple 必须是 (frames, degradation)')
        frames, degradation = result
        if not isinstance(degradation, list):
            raise FreezeDataError('取数返回的降级记录必须是数组')
        return frames, degradation
    return result, []


def _summarize_qfq_degradation(records: list[dict[str, Any]]) -> dict[str, Any]:
    """降级记录 → evidence.adjustment_audit 内的降级次数与受影响标的清单。"""
    codes = sorted({
        str(item['ts_code']) for item in records
        if isinstance(item, dict) and item.get('ts_code')})
    return {'count': len(records), 'codes': codes}


def build_frozen_sample(
    spec: dict,
    data_end: Any,
    *,
    start: Any = None,
    provider: Provider | None = None,
    frequency: str = DEFAULT_FREQUENCY,
    require_full_coverage: bool = True,
    allow_empty_codes: bool = False,
    allow_null_fields: bool = False,
) -> dict[str, Any]:
    """按 spec 的标的池与 data_end 生成冻结描述（可复现的输入指纹）。

    ``start`` 优先级：显式参数 > ``spec.stock_universe.start``。二者都缺即报错，
    因为「从最早可用数据开始」会随实时表状态漂移，不可复现。

    ``allow_empty_codes`` 为横截面留活口：候选池内某标的在分析区间完全没有
    行情行、或因子输入整只缺失时，不伪造行、不补空，而是登记到
    ``universe_skipped`` 并排除出评分池（用于「候选池 − 不可评估标的 =
    实际评估池」的可回溯口径）。
    """
    if not isinstance(spec, dict):
        raise FreezeError('spec 必须是对象')
    universe, embedded_start = _parse_universe(spec.get('stock_universe'))
    start_date = _resolve_start(spec, start, embedded_start)
    end_date = _parse_date(data_end, 'data_end')
    if start_date > end_date:
        raise FreezeError(
            f'样本起点 {start_date.isoformat()} 不得晚于终点 {end_date.isoformat()}')
    fields = _extract_fields(spec)

    args = (universe, start_date.isoformat(), end_date.isoformat(),
            frequency, ADJUSTMENT, end_date.isoformat())
    if provider is None:
        degradation: list[dict[str, Any]] = []
        frames = _default_provider(*args, degradation_sink=degradation)
    else:
        frames, degradation = _split_provider_result(provider(*args))

    symbols: list[dict[str, Any]] = []
    no_rows: list[str] = []
    for code in universe:
        frame = frames.get(code) if isinstance(frames, dict) else None
        _prepared, record = _prepare_frame(
            code, frame, start_date, end_date, fields,
            require_full_coverage=require_full_coverage,
            allow_empty=allow_empty_codes,
            allow_null_fields=allow_null_fields)
        if record is None:
            no_rows.append(code)
            continue
        symbols.append(record)
    symbols.sort(key=lambda item: item['ts_code'])
    evaluated = [code for code in universe if code not in set(no_rows)]
    if not evaluated:
        raise FreezeDataError('候选池内没有任何标的在分析区间有行情行')

    base: dict[str, Any] = {
        'freeze_version': FREEZE_VERSION,
        'price_source': PRICE_SOURCE,
        'adjustment': ADJUSTMENT,
        'as_of': end_date.isoformat(),
        'frequency': frequency,
        'sample_start': start_date.isoformat(),
        'data_end': end_date.isoformat(),
        'input_fields': list(fields),
        'universe': evaluated,
        'universe_hash': _sha256_text(canonical_json(evaluated)),
        'symbols': symbols,
        'series_hash': _sha256_text(canonical_json(symbols)),
        QFQ_DEGRADATION_KEY: _summarize_qfq_degradation(degradation),
        UNIVERSE_SKIPPED_KEY: sorted(no_rows),
    }
    if allow_null_fields:
        # 财务 PIT 面板的输入列在「首份可见公告前 / 当日无估值记录」段为空，
        # 这是区间事实而非补值；显式登记后按 ``null`` 参与序列指纹。
        base['allow_null_fields'] = True
    return {**base, 'fingerprint': _sha256_text(canonical_json(base))}


def _validate_dates(record: dict, where: str) -> None:
    first = _parse_date(record['start'], f'{where}.start')
    last = _parse_date(record['end'], f'{where}.end')
    if first > last:
        raise FreezeError(f'{where}: start 不得晚于 end')


def _validate_symbol(record: Any, fields: list[str]) -> None:
    if not isinstance(record, dict):
        raise FreezeError('frozen.symbols 的每条记录必须是对象')
    unknown = sorted(set(record) - SYMBOL_KEYS)
    missing = sorted(SYMBOL_KEYS - set(record))
    if unknown or missing:
        raise FreezeError(f'frozen.symbols 记录键不合法：多 {unknown} 缺 {missing}')
    if not isinstance(record['ts_code'], str) or not TOKEN.fullmatch(record['ts_code']):
        raise FreezeError(f'frozen.symbols.ts_code 非法：{record["ts_code"]!r}')
    if isinstance(record['rows'], bool) or not isinstance(record['rows'], int) \
            or record['rows'] < 1:
        raise FreezeError(f'frozen.symbols[{record["ts_code"]}].rows 必须是正整数')
    _validate_dates(record, f'frozen.symbols[{record["ts_code"]}]')
    if list(record['input_fields']) != fields:
        raise FreezeError(
            f'frozen.symbols[{record["ts_code"]}].input_fields 与顶层不一致')
    if not isinstance(record['sha256'], str) or not HEX64.fullmatch(record['sha256']):
        raise FreezeError(f'frozen.symbols[{record["ts_code"]}].sha256 非法')


def _validate_header(frozen: dict) -> None:
    if frozen['freeze_version'] != FREEZE_VERSION:
        raise FreezeError(
            f'freeze_version 必须是 {FREEZE_VERSION}，实际 {frozen["freeze_version"]!r}')
    if frozen['adjustment'] != ADJUSTMENT:
        raise FreezeError(f'adjustment 必须是 {ADJUSTMENT}')
    start_date = _parse_date(frozen['sample_start'], 'frozen.sample_start')
    end_date = _parse_date(frozen['data_end'], 'frozen.data_end')
    if start_date > end_date:
        raise FreezeError('frozen.sample_start 不得晚于 data_end')
    if _iso(frozen['as_of'], 'frozen.as_of') != end_date.isoformat():
        raise FreezeError('frozen.as_of 必须等于 data_end（点时复权锚点）')
    if not isinstance(frozen['frequency'], str) or not frozen['frequency'].strip():
        raise FreezeError('frozen.frequency 必须非空')
    if not isinstance(frozen['price_source'], str) or not frozen['price_source'].strip():
        raise FreezeError('frozen.price_source 必须非空')


def _validate_fields_universe(frozen: dict) -> tuple[list[str], list[str]]:
    fields = frozen['input_fields']
    if (not isinstance(fields, list) or not fields
            or any(not isinstance(f, str) or not FIELD_CODE.fullmatch(f) for f in fields)):
        raise FreezeError('frozen.input_fields 必须是非空字段代码数组')
    if fields != sorted(set(fields)):
        raise FreezeError('frozen.input_fields 必须去重升序')
    universe = frozen['universe']
    if (not isinstance(universe, list) or not universe
            or any(not isinstance(c, str) or not TOKEN.fullmatch(c) for c in universe)):
        raise FreezeError('frozen.universe 必须是非空标的数组')
    if universe != sorted(set(universe)):
        raise FreezeError('frozen.universe 必须去重升序')
    return fields, universe


def _validate_hashes(frozen: dict, universe: list[str]) -> None:
    symbols = frozen['symbols']
    if frozen['universe_hash'] != _sha256_text(canonical_json(universe)):
        raise FreezeMismatchError('frozen.universe_hash 与清单重算不一致')
    if frozen['series_hash'] != _sha256_text(canonical_json(symbols)):
        raise FreezeMismatchError('frozen.series_hash 与逐标的记录重算不一致')
    base = {key: value for key, value in frozen.items() if key != 'fingerprint'}
    if frozen['fingerprint'] != _sha256_text(canonical_json(base)):
        raise FreezeMismatchError('frozen.fingerprint 与冻结描述重算不一致')


def _validate_qfq_degradation(frozen: dict) -> None:
    """校验可选的复权降级审计；旧冻结描述缺失该键时保持向后兼容。"""
    audit = frozen.get(QFQ_DEGRADATION_KEY)
    if audit is None:
        return
    if not isinstance(audit, dict):
        raise FreezeError(f'frozen.{QFQ_DEGRADATION_KEY} 必须是对象')
    unknown = sorted(set(audit) - {'count', 'codes'})
    missing = sorted({'count', 'codes'} - set(audit))
    if unknown or missing:
        raise FreezeError(
            f'frozen.{QFQ_DEGRADATION_KEY} 键不合法：多 {unknown} 缺 {missing}')
    count = audit['count']
    if isinstance(count, bool) or not isinstance(count, int) or count < 0:
        raise FreezeError(
            f'frozen.{QFQ_DEGRADATION_KEY}.count 必须是非负整数')
    codes = audit['codes']
    if (not isinstance(codes, list)
            or any(not isinstance(code, str) or not TOKEN.fullmatch(code)
                   for code in codes)
            or codes != sorted(set(codes))):
        raise FreezeError(
            f'frozen.{QFQ_DEGRADATION_KEY}.codes 必须是去重升序的标的数组')


def _validate_no_rows(frozen: dict) -> None:
    """校验可选的「候选池无行情行」审计；旧冻结描述缺失该键时保持兼容。"""
    codes = frozen.get(UNIVERSE_SKIPPED_KEY)
    if codes is None:
        return
    if (not isinstance(codes, list)
            or any(not isinstance(code, str) or not TOKEN.fullmatch(code)
                   for code in codes)
            or codes != sorted(set(codes))):
        raise FreezeError(
            f'frozen.{UNIVERSE_SKIPPED_KEY} 必须是去重升序的标的数组')


def _validate_allow_null(frozen: dict) -> None:
    """校验可选的「输入字段空值容忍」标记；旧冻结描述缺失该键时保持兼容。"""
    flag = frozen.get('allow_null_fields')
    if flag is None:
        return
    if not isinstance(flag, bool):
        raise FreezeError('frozen.allow_null_fields 必须是布尔值')


def _validate_frozen(frozen: Any) -> dict[str, Any]:
    if not isinstance(frozen, dict):
        raise FreezeError('冻结描述必须是对象')
    unknown = sorted(set(frozen) - FREEZE_KEYS)
    missing = sorted((FREEZE_KEYS - FREEZE_OPTIONAL_KEYS) - set(frozen))
    if unknown or missing:
        raise FreezeError(f'冻结描述键不合法：多 {unknown} 缺 {missing}')
    _validate_header(frozen)
    _validate_qfq_degradation(frozen)
    _validate_no_rows(frozen)
    _validate_allow_null(frozen)
    fields, universe = _validate_fields_universe(frozen)
    symbols = frozen['symbols']
    if not isinstance(symbols, list):
        raise FreezeError('frozen.symbols 必须是数组')
    for record in symbols:
        _validate_symbol(record, fields)
    if [record['ts_code'] for record in symbols] != universe:
        raise FreezeError('frozen.symbols 必须与 universe 一一对应且同序')
    _validate_hashes(frozen, universe)
    return frozen


def load_frozen_sample(
    frozen: dict,
    *,
    provider: Provider | None = None,
) -> dict[str, pl.DataFrame]:
    """按冻结描述取数并逐标的核对；任何不一致都抛 ``FreezeMismatchError``。

    只使用冻结描述里的 universe / sample_start / data_end / frequency /
    input_fields，不读取调用时的标的名录或覆盖度元数据，因此底层表追加新
    标的或新日期不会改变结果；区间内数值变化则明确报不可复现。
    """
    doc = _validate_frozen(frozen)
    fetch = provider or _default_provider
    frames, _degradation = _split_provider_result(
        fetch(list(doc['universe']), doc['sample_start'], doc['data_end'],
              doc['frequency'], doc['adjustment'], doc['as_of']))
    if not isinstance(frames, dict):
        raise FreezeDataError('取数结果必须是 {ts_code: DataFrame} 映射')

    start = _parse_date(doc['sample_start'], 'frozen.sample_start')
    end = _parse_date(doc['data_end'], 'frozen.data_end')
    out: dict[str, pl.DataFrame] = {}
    problems: list[str] = []
    for expected in doc['symbols']:
        code = expected['ts_code']
        frame = frames.get(code)
        if frame is None:
            problems.append(f'{code}: 冻结存在但当前取不到')
            continue
        try:
            prepared, actual = _prepare_frame(
                code, frame, start, end, list(expected['input_fields']),
                require_full_coverage=False,
                allow_null_fields=bool(doc.get('allow_null_fields', False)))
        except FreezeDataError as exc:
            problems.append(str(exc))
            continue
        if prepared is None or actual is None:
            problems.append(f'{code}: 请求区间内无行情行')
            continue
        diffs = [f'{key}: 冻结 {expected[key]} ≠ 实得 {actual[key]}'
                 for key in ('rows', 'start', 'end', 'sha256')
                 if expected[key] != actual[key]]
        if diffs:
            problems.append(f'{code}: ' + '; '.join(diffs))
            continue
        out[code] = prepared
    if problems:
        raise FreezeMismatchError(
            '按冻结描述取数不可复现：' + ' | '.join(problems))
    return out


def frozen_evidence(frozen: dict) -> dict[str, Any]:
    """把冻结描述映射到 S1 契约 evidence 的三个键，不另建第二套描述。"""
    doc = _validate_frozen(frozen)
    return {
        'data_end': doc['data_end'],
        'price_source': doc['price_source'],
        'adjustment_audit': doc,
    }


def _load_spec(path: Path) -> dict:
    try:
        payload = json.loads(Path(path).read_text(encoding='utf-8-sig'))
    except (OSError, json.JSONDecodeError) as exc:
        raise FreezeError(f'{path}: 读取失败：{exc}') from exc
    if not isinstance(payload, dict):
        raise FreezeError(f'{path}: 顶层必须是 JSON 对象')
    return payload


def _dump(frozen: dict) -> str:
    return json.dumps(frozen, ensure_ascii=False, sort_keys=True, indent=2) + '\n'


def _run_build(args: argparse.Namespace) -> int:
    spec = _load_spec(Path(args.spec))
    frozen = build_frozen_sample(
        spec, args.data_end, start=args.start,
        require_full_coverage=not args.allow_partial)
    text = _dump(frozen)
    target = Path(args.out)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(text, encoding='utf-8', newline='\n')
    print(f'[l3-freeze] OK {target} fingerprint={frozen["fingerprint"]} '
          f'universe={len(frozen["universe"])} symbols={len(frozen["symbols"])}')
    return 0


def _run_verify(args: argparse.Namespace) -> int:
    frozen = _load_spec(Path(args.frozen))
    frames = load_frozen_sample(frozen)
    print(f'[l3-freeze] OK {args.frozen} replayed={len(frames)} '
          f'data_end={frozen["data_end"]}')
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='L3 取数与样本冻结')
    sub = parser.add_subparsers(dest='cmd', required=True)
    build = sub.add_parser('build', help='按 spec 与 data_end 生成冻结描述')
    build.add_argument('--spec', required=True)
    build.add_argument('--data-end', required=True)
    build.add_argument('--start')
    build.add_argument('--out', required=True)
    build.add_argument('--allow-partial', action='store_true',
                       help='允许个别标的首尾不覆盖请求区间（默认禁止）')
    build.set_defaults(func=_run_build)
    verify = sub.add_parser('verify', help='按冻结描述重放并核对')
    verify.add_argument('--frozen', required=True)
    verify.set_defaults(func=_run_verify)
    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except FreezeError as exc:
        print(f'[l3-freeze] 失败：{exc}', file=sys.stderr)
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
