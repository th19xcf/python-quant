"""600691.SH 2015-07-09 定案补丁：按交易所除权参考价 4.08 重建 201507 月分区。

dry-run（默认）只核对「重建结果 vs 现行分区」的差异应是唯一 1 行；
--apply 才 staging → 校验 → 原子替换 → 回写两份 manifest → 出前后对照证据。
复跑：
    .venv\\Scripts\\python.exe work\\limit_600691_fix_20261212\\rebuild_201507.py
    .venv\\Scripts\\python.exe work\\limit_600691_fix_20261212\\rebuild_201507.py `
        --apply --allow-standalone --standalone-reason "600691 2015-07-09 档位定案重建"
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date, datetime
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from src.data.atomic_write import write_text_atomic  # noqa: E402
from src.data.dataset_contracts import write_dataset  # noqa: E402
from src.data.limit_board import (  # noqa: E402
    DEFAULT_START,
    EX_RIGHTS_REFERENCE,
    _apply_marks,
    _prepare,
    manifest_path,
    output_dir,
)
from src.data.local_store import resolve_store_root  # noqa: E402
from src.utils.config import Config  # noqa: E402
from src.utils.hashing import sha256_file  # noqa: E402

OUT = Path(__file__).resolve().parent
TARGET = (date(2015, 7, 9), '600691.SH')
MONTH = '201507'
EXPECTED = {
    'prev_close': 4.08,
    'prev_close_source': 'ex_rights_reference',
    'limit_pct': 0.05,
    'limit_basis': 'share_change_derived',
    'limit_up_price': 4.28,
    'limit_down_price': 3.88,
    'touch_up': False,
    'touch_down': True,
    'close_at_up': False,
    'close_at_down': False,
    'one_word_up': False,
    'one_word_down': False,
    'suspended': False,
    'can_buy': True,
    'can_sell': False,
}


def _sha_map(ddir: Path) -> dict[str, str]:
    return {p.name: sha256_file(p)
            for p in sorted(ddir.glob('limit_daily_[0-9]*.parquet'))}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument('--apply', action='store_true')
    args, _unknown = parser.parse_known_args(sys.argv[1:])

    store = Path(resolve_store_root(Config()))
    ddir = output_dir(store)
    path = ddir / f'limit_daily_{MONTH}.parquet'
    spec = EX_RIGHTS_REFERENCE[('2015-07-09', '600691.SH')]
    print(f'[spec] ref_price={spec["ref_price"]} formula={spec["formula"]}')

    before_sha = _sha_map(ddir)
    before = pl.read_parquet(path)

    # 复牌首日判定要看每只标的上一根行情，窗口必须从全历史起，不能只取当月。
    frame, counters = _prepare(store, DEFAULT_START, date(2015, 7, 31))
    marks = _apply_marks(frame, counters)
    part = marks.filter((pl.col('trade_date') >= date(2015, 7, 1))
                        & (pl.col('trade_date') <= date(2015, 7, 31))
                        ).sort(['trade_date', 'ts_code'])
    assert part.height == before.height, (part.height, before.height)
    assert part.columns == before.columns

    key = pl.concat_str([pl.col('trade_date').cast(pl.Utf8), pl.col('ts_code')],
                        separator='|')
    diff_mask = None
    changed: list[dict[str, object]] = []
    for column in part.columns:
        neq = (part[column] != before[column]) | (part[column].is_null()
                                                 != before[column].is_null())
        diff_mask = neq if diff_mask is None else (diff_mask | neq)
    diff_idx = [i for i, flag in enumerate(diff_mask.to_list()) if flag]
    print(f'[diff] rows={len(diff_idx)}')
    for i in diff_idx:
        row_before = before.row(i, named=True)
        row_after = part.row(i, named=True)
        keys = (row_after['trade_date'], row_after['ts_code'])
        assert keys == TARGET, f'非目标行被改动：{keys}'
        changed.append({
            'trade_date': str(keys[0]), 'ts_code': keys[1],
            'field': '', 'before': '', 'after': ''})
        for column in part.columns:
            b, a = row_before[column], row_after[column]
            if b != a:
                changed.append({'trade_date': str(keys[0]), 'ts_code': keys[1],
                                'field': column,
                                'before': '' if b is None else str(b),
                                'after': '' if a is None else str(a)})
    target = part.filter((pl.col('trade_date') == TARGET[0])
                         & (pl.col('ts_code') == TARGET[1])).row(0, named=True)
    for field, value in EXPECTED.items():
        got = target[field]
        ok = (abs(float(got) - float(value)) < 1e-9
              if isinstance(value, float) else got == value)
        assert ok, (field, got, value)
    print(f'[target] {TARGET[0]} {TARGET[1]} 值符合预期：{EXPECTED}')

    if not args.apply:
        print('[dry-run] 未写入；加 --apply --allow-standalone '
              '--standalone-reason "<理由>" 执行')
        return 0

    write_dataset('limit_daily', part.rename({'trade_date': 'trade_date'}),
                  rel_path=f'meta/limit/daily/{path.name}', root=store,
                  writer='docs/evidence/limit_600691_fix_20261212/rebuild_201507.py')
    after_sha = _sha_map(ddir)
    others_before = {k: v for k, v in before_sha.items() if k != path.name}
    others_after = {k: v for k, v in after_sha.items() if k != path.name}
    assert others_before == others_after, '未受影响分区 sha256 发生变化'
    print(f'[write] {path.name} sha256 {before_sha[path.name]} -> '
          f'{after_sha[path.name]}；其余 {len(others_before)} 个分区不变')

    # 父 manifest：只回写本分区条目 + 规则说明
    mp = manifest_path(store)
    manifest = json.loads(mp.read_text(encoding='utf-8'))
    for item in manifest['files']:
        if item['path'] != path.name:
            continue
        item['rows'] = part.height
        item['start'] = str(part['trade_date'].min())
        item['end'] = str(part['trade_date'].max())
        item['bytes'] = path.stat().st_size
        item['sha256'] = after_sha[path.name]
    assert sum(int(i['rows']) for i in manifest['files']) == manifest['rows']
    manifest['built_at'] = datetime.now().isoformat(timespec='seconds')
    manifest['rebuilt'] = [path.name]
    manifest['rules']['ex_rights_reference'] = (
        '缺 stock_dividend 对价/定向转增比例或行情前收非交易所参考价的行，'
        '按交易所公告的除权参考价复算：000536.SZ 2014-09-25、000776.SZ '
        '2010-05-07、600691.SH 2015-07-09（定向转增，参考价=4.88/1.1968=4.08）、'
        '000972.SZ 2026-12-14；明细见 src/data/limit_board.py::EX_RIGHTS_REFERENCE')
    write_text_atomic(json.dumps(manifest, ensure_ascii=False, indent=2), mp)
    print(f'[manifest] {mp.as_posix()} rebuilt={path.name}')

    report = pl.DataFrame(changed, schema={
        'trade_date': pl.Utf8, 'ts_code': pl.Utf8, 'field': pl.Utf8,
        'before': pl.Utf8, 'after': pl.Utf8})
    dest = ROOT / 'docs' / 'evidence' / 'limit_rebuild_20261212' / \
        'fix_600691_20261212.csv'
    report.write_csv(dest)
    print(f'[evidence] {dest.as_posix()} rows={report.height}')
    OUT.joinpath('before_sha_201507.json').write_text(
        json.dumps({'before': before_sha[path.name],
                    'after': after_sha[path.name]}, ensure_ascii=False),
        encoding='utf-8')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
