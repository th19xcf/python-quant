"""2026-12-12 一次性：为 manifest 未定位、且能指出写入点与口径的分片补侧车登记。

只处理证据链完整的组（changelog 末次写入 sha 与现值一致 + 生成工具/口径可复现）：
  A. quotes/stock/{sh,sz} 81 只退市/停更个股分片 —— tools/backfill_delisted_shards.py
  B. quotes/stock/bj/920113.BJ.parquet —— 通达信 lday 逐字段可复现
  C. meta/st/daily/st_daily_intervals.parquet —— 按 tools/build_st_daily.py 自身的
     intervals 节点定义补写（该 manifest 为旧布局，缺此节点）
  D. meta/trading_calendar/official_future.parquet —— tools/build_trading_calendar.py
不做：meta/st 下 5 个手工快照（无 changelog、非数据集，见 work 报告「仍缺证据」节）。
"""
from __future__ import annotations

import json
import sys
from datetime import datetime
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.data.atomic_write import write_text_atomic  # noqa: E402
from src.utils.hashing import sha256_file  # noqa: E402

STORE = ROOT / 'data' / 'local_store'
LEDGER = json.loads((ROOT / 'work' / 'mf_unlocated_lastwrite.json').read_text(
    encoding='utf-8'))
NOW = datetime.now().isoformat(timespec='seconds')

AUTHORITY_QUOTE = (
    'docs/数据权威路径清单.md「日线行情（个股）」行：quotes/stock/{sh,sz,bj}/'
    '<ts_code>.parquet 是个股日线唯一正式层；meta/daily_index.parquet 登记同一分片的 '
    'rows/start/end/file_size，本侧车统计与其一致。本侧车只做该正式层的分片记账，不自立权威。')
SEMANTICS_QUOTE = (
    '一行 = 一个交易日；pre_close 为 qfq 口径昨收（close.shift(1)*qfq.shift(1)/qfq），'
    '复权完全由 qfq_factor/hfq_factor 承担。2026-12-12 逐只复算该恒等式，81 只全部闭合。')


def facts(rel: str) -> dict:
    path = STORE / rel
    frame = pl.read_parquet(path)
    dates = frame['date'].cast(pl.Utf8) if frame['date'].dtype != pl.Utf8 else frame['date']
    return {
        'path': rel,
        'rows': frame.height,
        'bytes': path.stat().st_size,
        'sha256': sha256_file(path),
        'columns': list(frame.columns),
        'start': str(dates.min()),
        'end': str(dates.max()),
        'dup_dates': int(frame.height - dates.n_unique()),
        'date_sorted': bool(dates.to_list() == sorted(dates.to_list())),
        'null_cells': int(frame.null_count().sum_horizontal()[0]),
    }


def sidecar_for_shard(rel: str, extra_source: str) -> tuple[Path, dict]:
    code = Path(rel).stem
    f = facts(rel)
    led = LEDGER[rel]
    payload = {
        'path': rel,
        'ts_code': code,
        'dataset': (f'{code} 个股日线（{f["rows"]:,} 行 / {f["start"]}~{f["end"]}）：'
                    '一行 = 一个交易日的 OHLC、成交量、成交额与复权因子。'),
        'source': extra_source,
        'authority': AUTHORITY_QUOTE,
        'semantics': SEMANTICS_QUOTE,
        'rows': f['rows'],
        'bytes': f['bytes'],
        'sha256': f['sha256'],
        'columns': f['columns'],
        'stats': {
            'rows': f['rows'], 'start': f['start'], 'end': f['end'],
            'dup_dates': f['dup_dates'], 'date_sorted': f['date_sorted'],
            'null_cells': f['null_cells'],
        },
        'provenance_ledger': {
            'ledger': 'logs/data_changelog.csv',
            'last_task': led['task'], 'last_action': led['action'],
            'last_at': led['ts'], 'last_run': led['run'],
            'last_write_sha256': led['sha256'],
            'sha256_matches_disk': led['sha256'] == f['sha256'],
        },
        'generated_at': NOW,
        'registered_reason': ('manifest_tool --check 2026-12-12 报「有 manifest 但未定位」；'
                              '本件写入点与口径均有 ledger/工具证据，故补分片侧车，'
                              '不重建逐行来源。'),
    }
    return (STORE / rel).with_suffix('.manifest.json'), payload


def source_delisted(code: str, led: dict) -> str:
    return (
        '由 tools/backfill_delisted_shards.py 从 tushare daily + adj_factor 回补（口径见该文件 '
        '1-17 行：hfq_factor=close_hfq/close、qfq_factor=hfq_factor/hfq_factor[-1]、'
        'pre_close=close.shift(1)*qfq.shift(1)/qfq）；写入走 write_dataset（契约校验 + 原子落盘 + '
        f'ledger 登记）。logs/data_changelog.csv 记末次写入 task={led["task"]}、'
        f'时间 {led["ts"]}、run_id={led["run"]}，其 sha256 与当前文件逐字节一致。'
        '该批 81 只的任务账见 logs/task_ledger.csv 2026-11-22T17:31「补齐81只退市股行情分片」。'
        '抽查 600001.SH / 000003.SZ / 600087.SH：TDX lday 已无对应 .day（源端不留退市代码），'
        '数值不可从 TDX 复现，只能做内部口径复算。')


def source_new_bj(code: str, led: dict) -> str:
    return (
        '新股首日分片：由日更行情构建从通达信 lday 落盘（h:\\zxzq\\vipdoc\\bj\\lday\\'
        'bj920113.day，1 根）。实测与 .day 逐字段一致：open 47.44 / high 50.12 / low 44.02 / '
        'close 44.07 / amount 387,186,976；volume 81213.88 手 = .day 8,121,388 股 / 100。'
        f'logs/data_changelog.csv 记 create task={led["task"]}、{led["ts"]}、run_id={led["run"]}，'
        'sha256 与当前文件一致；meta/stock_basic.parquet 记 list_date=2026-12-11、status=L，'
        '首日无昨收，pre_close/pct_chg/change 按首日规则置 0，qfq/hfq 置 1.0。')


def main() -> int:
    written: list[str] = []
    skipped: list[str] = []

    # A. 81 只退市/停更分片
    shards = [rel for rel in LEDGER
              if rel.startswith(('quotes/stock/sh/', 'quotes/stock/sz/'))]
    for rel in sorted(shards):
        path, payload = sidecar_for_shard(
            rel, source_delisted(Path(rel).stem, LEDGER[rel]))
        if path.exists():
            skipped.append(rel)
            continue
        write_text_atomic(json.dumps(payload, ensure_ascii=False, indent=2) + '\n', path)
        written.append(rel)

    # B. 920113.BJ 新股首日
    rel = 'quotes/stock/bj/920113.BJ.parquet'
    path, payload = sidecar_for_shard(rel, source_new_bj('920113.BJ', LEDGER[rel]))
    if path.exists():
        skipped.append(rel)
    else:
        write_text_atomic(json.dumps(payload, ensure_ascii=False, indent=2) + '\n', path)
        written.append(rel)

    # C. meta/st/daily/st_daily_intervals.parquet：补生产者本应写的 intervals 节点
    rel = 'meta/st/daily/st_daily_intervals.parquet'
    path = STORE / rel
    frame = pl.read_parquet(path)
    f = {
        'rows': frame.height,
        'bytes': path.stat().st_size,
        'sha256': sha256_file(path),
        'start': str(frame['start_date'].min()),
        'end': str(frame['end_date'].max()),
    }
    mp = STORE / 'meta/st/daily/manifest.json'
    man = json.loads(mp.read_text(encoding='utf-8'))
    if 'intervals' not in man:
        man['intervals'] = {
            'path': rel,
            'rows': f['rows'],
            'start': f['start'],
            'end': f['end'],
            'bytes': f['bytes'],
            'sha256': f['sha256'],
            'semantics': ('ST 状态区间证据（名称段 + 交易所简称/公告定日/人工裁定）；'
                          '逐日面板由本表展开。单独登记，不并入 files 月分区'),
            'produced_by': 'tools/build_st_daily.py（386-391 行同一节点定义）',
            'registered_reason': ('manifest 为旧布局、缺生产者自带的 intervals 节点；'
                                  '2026-12-12 按 tools/build_st_daily.py:376-391 的定义补登，'
                                  '统计取磁盘实测。'),
        }
        write_text_atomic(json.dumps(man, ensure_ascii=False, indent=2) + '\n', mp)
        written.append(rel)
    else:
        skipped.append(rel)

    # D. meta/trading_calendar/official_future.parquet
    rel = 'meta/trading_calendar/official_future.parquet'
    frame = pl.read_parquet(STORE / rel)
    led = LEDGER[rel]
    payload = {
        'path': rel,
        'dataset': (f'官方未来交易日历（{frame.height} 行）：严格晚于行情末日、且不晚于官方日历'
                    '末日的交易日清单。'),
        'source': ('由 tools/build_trading_calendar.py 生成（第 228 行落盘 official_future.parquet，'
                   'write_dataset_at writer=tools/build_trading_calendar.py；第 6 行起为其口径说明）。'
                   f'logs/data_changelog.csv 记末次写入 task={led["task"]}、{led["ts"]}、'
                   f'run_id={led["run"]}，sha256 与当前文件一致。'),
        'authority': ('docs/数据权威路径清单.md L211 曾把本文件记为「未登记残留」并迁往 '
                      '_backup/trading_calendar_official_future_20261112/；2026-11-20 起 '
                      'tools/build_trading_calendar.py 重新提供生成入口并落回正式目录。'
                      '**L211 条目已与现状冲突，待权威清单单独更新（本轮不改口径）。**'),
        'semantics': ('一行 = 一个未来交易日（date 列）；只含官方日历已公布区间，'
                      '不推断、不插值。与 session_ledger.parquet（同目录，已登记）'
                      '分工不同：本表只回答「未来还有哪些交易日」。'),
        'rows': frame.height,
        'bytes': (STORE / rel).stat().st_size,
        'sha256': sha256_file(STORE / rel),
        'columns': list(frame.columns),
        'provenance_ledger': {
            'ledger': 'logs/data_changelog.csv',
            'last_task': led['task'], 'last_action': led['action'], 'last_at': led['ts'],
            'last_run': led['run'], 'last_write_sha256': led['sha256'],
            'sha256_matches_disk': led['sha256'] == sha256_file(STORE / rel),
        },
        'generated_at': NOW,
        'registered_reason': ('manifest_tool --check 2026-12-12 报「有 manifest 但未定位」；'
                              '同目录 manifest.json 只登记 session_ledger.parquet（由 '
                              'tools/build_session_ledger.py 整份重写），故本件单独成侧车，'
                              '避免被该写入方覆盖。'),
    }
    side = (STORE / rel).with_suffix('.manifest.json')
    if side.exists():
        skipped.append(rel)
    else:
        write_text_atomic(json.dumps(payload, ensure_ascii=False, indent=2) + '\n', side)
        written.append(rel)

    print(json.dumps({'written': len(written), 'skipped': len(skipped),
                      'kinds': {
                          'stock_shards': len([w for w in written if w.startswith('quotes/')]),
                          'manifest_node': len([w for w in written if w.startswith('meta/st/')]),
                          'official_future': len([w for w in written if 'official_future' in w]),
                      }}, ensure_ascii=False))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
