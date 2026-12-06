"""证券代码迁移映射的离线单测（不连数据库、不写业务数据）。"""

import json
import sys
from datetime import date, datetime
from pathlib import Path

import polars as pl
import pytest

from src.data.quality import code_migration
from src.data.quality.code_migration import (
    EntityIndex,
    Sources,
    build_mapping,
    detect_cycles,
    entity_key,
    is_a_share,
    load_entity_index,
    load_mapping,
    mapping_path,
    resolve_ts_code,
    validate_mapping,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
REAL_STORE = PROJECT_ROOT / 'data' / 'local_store'
HAS_REAL_STORE = (REAL_STORE / 'meta' / 'code_migration.parquet').is_file()


def _write_pairs(tmp_path, pairs: list[tuple[str, str]]) -> None:
    path = mapping_path(tmp_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        'old_ts_code': [old for old, _ in pairs],
        'new_ts_code': [new for _, new in pairs],
    }).write_parquet(path)


def _mapping(rows: list[tuple[str, str, str]]) -> pl.DataFrame:
    """构造最小映射帧（old, new, confidence）。"""
    return pl.DataFrame({
        'old_ts_code': [row[0] for row in rows],
        'new_ts_code': [row[1] for row in rows],
        'confidence': [row[2] for row in rows],
        'verified_at': [datetime(2026, 11, 5) for _ in rows],
    })


def test_a_share_filter_excludes_b_share_and_ipo_codes():
    assert is_a_share('830001.BJ')
    assert is_a_share('430001.BJ')
    assert is_a_share('920001.BJ')
    assert is_a_share('600000.SH')
    assert not is_a_share('201872.SZ')  # 深 B
    assert not is_a_share('900945.SH')  # 沪 B
    assert not is_a_share('A23143.SZ')  # IPO 受理伪码
    assert not is_a_share('830001.NQ')  # 新三板


def test_resolve_follows_chain_and_returns_latest(tmp_path):
    _write_pairs(tmp_path, [('832023.BJ', '920023.BJ'),
                            ('920023.BJ', '920023.SZ')])
    assert resolve_ts_code('832023.BJ', tmp_path) == '920023.SZ'
    assert resolve_ts_code('920023.BJ', tmp_path) == '920023.SZ'
    # 已是新代码或大小写/空白差异都归一化后原样返回
    assert resolve_ts_code('920023.SZ', tmp_path) == '920023.SZ'
    assert resolve_ts_code(' 832023.bj ', tmp_path) == '920023.SZ'


def test_resolve_returns_input_when_unmapped_or_missing(tmp_path):
    assert resolve_ts_code('600000.SH', tmp_path) == '600000.SH'
    _write_pairs(tmp_path, [('839680.BJ', '920680.BJ')])
    assert resolve_ts_code('600000.SH', tmp_path) == '600000.SH'
    assert load_mapping(tmp_path).height == 1


def test_resolve_is_cycle_safe(tmp_path):
    _write_pairs(tmp_path, [('A00001.SZ', 'A00002.SZ'),
                            ('A00002.SZ', 'A00001.SZ')])
    result = resolve_ts_code('A00001.SZ', tmp_path)
    assert result in {'A00001.SZ', 'A00002.SZ'}


def test_detect_cycles_and_validate_mapping():
    assert detect_cycles([('A', 'B'), ('B', 'C')]) == []
    cycles = detect_cycles([('A', 'B'), ('B', 'C'), ('C', 'A')])
    assert cycles == [['A', 'B', 'C', 'A']]

    ok = validate_mapping(_mapping([('600001.SH', '601001.SH', 'high')]))
    assert ok['ok'] is True and ok['two_targets'] == []

    bad = _mapping([
        ('600001.SH', '601001.SH', 'high'),
        ('600001.SH', '601002.SH', 'low'),
        ('600002.SH', '600002.SH', 'low'),
    ])
    report = validate_mapping(bad)
    assert report['two_targets'] == ['600001.SH']
    assert report['self_loops'] == ['600002.SH']
    assert report['ok'] is False


def _sources(*, em: list[dict], notices: list[dict] | None = None,
             stock_basic: list[dict] | None = None) -> Sources:
    return Sources(
        stock_basic=pl.DataFrame(stock_basic or [], schema={
            'ts_code': pl.Utf8, 'name': pl.Utf8, 'list_date': pl.Date,
            'delist_date': pl.Date, 'status': pl.Utf8}, strict=False),
        daily_index=pl.DataFrame(schema={
            'ts_code': pl.Utf8, 'start': pl.Date, 'end': pl.Date}),
        names={},
        em=pl.DataFrame(em, schema={
            'secucode': pl.Utf8, 'name': pl.Utf8, 'former_names': pl.Utf8,
            'org_name': pl.Utf8, 'listing_date': pl.Date}, strict=False),
        notices=pl.DataFrame(notices or [], schema={
            'sec_code': pl.Utf8, 'sec_name': pl.Utf8,
            'publish_date': pl.Date}, strict=False),
    )


def test_build_mapping_same_org_pair_needs_two_criteria():
    sources = _sources(
        em=[
            {'secucode': '600001.SH', 'name': '旧甲', 'former_names': '',
             'org_name': '甲公司', 'listing_date': date(1998, 1, 1)},
            {'secucode': '601001.SH', 'name': '新甲', 'former_names': '旧甲',
             'org_name': '甲公司', 'listing_date': date(2010, 1, 1)},
        ],
        stock_basic=[
            {'ts_code': '600001.SH', 'name': '旧甲', 'list_date': date(1998, 1, 1),
             'delist_date': date(2009, 12, 31), 'status': 'D'},
            {'ts_code': '601001.SH', 'name': '新甲', 'list_date': date(2010, 1, 1),
             'delist_date': None, 'status': 'L'},
        ],
    )
    mapping, unresolved = build_mapping(sources)
    assert mapping.height == 1 and unresolved.height == 0
    row = mapping.to_dicts()[0]
    assert row['old_ts_code'] == '600001.SH'
    assert row['new_ts_code'] == '601001.SH'
    assert row['confidence'] == 'high'
    assert '满足依据' in row['evidence']


def test_build_mapping_old_bse_code_matches_former_name():
    sources = _sources(
        em=[{'secucode': '920001.BJ', 'name': '乙股份', 'former_names': '乙股份',
             'org_name': '乙公司', 'listing_date': date(2021, 8, 26)}],
        notices=[{'sec_code': '830001', 'sec_name': '乙股份',
                  'publish_date': date(2025, 6, 13)}],
    )
    mapping, unresolved = build_mapping(sources)
    assert mapping.height == 1 and unresolved.height == 0
    row = mapping.to_dicts()[0]
    assert (row['old_ts_code'], row['new_ts_code']) == ('830001.BJ', '920001.BJ')
    assert row['source'] == 'cninfo_old_bse_code'
    # 旧代码无本地行情、无上市日期 → 仅名称一条硬证据，按规则保留为 low
    assert row['confidence'] == 'low'


def test_build_mapping_reports_ambiguous_and_missing_names():
    sources = _sources(
        em=[
            {'secucode': '920001.BJ', 'name': '乙股份', 'former_names': '乙股份',
             'org_name': '乙公司', 'listing_date': date(2021, 1, 1)},
            {'secucode': '920002.BJ', 'name': '丙股份', 'former_names': '乙股份',
             'org_name': '丙公司', 'listing_date': date(2022, 1, 1)},
        ],
        notices=[
            {'sec_code': '830001', 'sec_name': '乙股份',
             'publish_date': date(2025, 1, 1)},
            {'sec_code': '839999', 'sec_name': '无名股份',
             'publish_date': date(2025, 1, 1)},
        ],
    )
    _, unresolved = build_mapping(sources)
    reasons = sorted(unresolved['reason'].to_list())
    assert reasons == ['ambiguous_name_match', 'no_name_match']


def test_build_mapping_is_idempotent_on_verified_at():
    sources = _sources(
        em=[
            {'secucode': '600001.SH', 'name': '旧甲', 'former_names': '',
             'org_name': '甲公司', 'listing_date': date(1998, 1, 1)},
            {'secucode': '601001.SH', 'name': '新甲', 'former_names': '旧甲',
             'org_name': '甲公司', 'listing_date': date(2010, 1, 1)},
        ],
        stock_basic=[
            {'ts_code': '600001.SH', 'name': '旧甲', 'list_date': date(1998, 1, 1),
             'delist_date': date(2009, 12, 31), 'status': 'D'},
            {'ts_code': '601001.SH', 'name': '新甲', 'list_date': date(2010, 1, 1),
             'delist_date': None, 'status': 'L'},
        ],
    )
    first, _ = build_mapping(sources)
    second, _ = build_mapping(sources, previous=first)
    assert first.equals(second)
    assert first['verified_at'].to_list() == second['verified_at'].to_list()


# ----------------------------------------------------------------------
# 读侧实体索引（旧码 → 新码收敛）
# ----------------------------------------------------------------------
def _write_store(root: Path, pairs: list[tuple[str, str]], spans: dict,
                 quotes: dict[str, list[tuple[date, float]]] | None = None) -> None:
    """构造最小本地列存：映射表 + 日线索引 + 新旧码行情文件。"""
    _write_pairs(root, pairs)
    (root / 'meta').mkdir(parents=True, exist_ok=True)
    rows = [{'ts_code': code, 'data_type': 'stock', 'start': span[0], 'end': span[1]}
            for code, span in spans.items()]
    pl.DataFrame(rows, schema={'ts_code': pl.Utf8, 'data_type': pl.Utf8,
                               'start': pl.Date, 'end': pl.Date},
                 strict=False).write_parquet(root / 'meta' / 'daily_index.parquet')
    for code, series in (quotes or {}).items():
        market = code.rsplit('.', 1)[-1].lower()
        path = root / 'quotes' / 'stock' / market / f'{code}.parquet'
        path.parent.mkdir(parents=True, exist_ok=True)
        pl.DataFrame(series, schema={'date': pl.Date, 'close': pl.Float64},
                     orient='row').write_parquet(path)


def test_entity_index_cached_and_idempotent(tmp_path):
    _write_store(
        tmp_path,
        [('600001.SH', '601001.SH')],
        {'600001.SH': (date(2010, 1, 4), date(2015, 12, 31)),
         '601001.SH': (date(2010, 1, 4), date(2026, 11, 3))},
        {'600001.SH': [(date(2010, 1, 4), 10.0), (date(2010, 1, 5), 10.5)],
         '601001.SH': [(date(2010, 1, 4), 10.0), (date(2010, 1, 5), 10.5),
                       (date(2020, 1, 2), 30.0)]},
    )
    first = load_entity_index(tmp_path)
    second = load_entity_index(tmp_path)
    # 同一 store 且文件未变 → 命中缓存，返回同一对象
    assert first is second
    assert first.superseded == frozenset({'600001.SH'})
    assert first.entity_key('600001.SH') == '601001.SH'
    assert first.dedupe(['600001.SH', '601001.SH']) == ['601001.SH']


def test_entity_index_keeps_old_code_when_new_has_no_quotes(tmp_path):
    _write_store(
        tmp_path,
        [('300114.SZ', '302132.SZ')],
        {'300114.SZ': (date(2010, 8, 27), date(2019, 9, 17))},
        {'300114.SZ': [(date(2010, 8, 27), 20.0)]},
    )
    index = load_entity_index(tmp_path)
    assert '300114.SZ' not in index.superseded
    assert index.entity_key('300114.SZ') == '302132.SZ'
    assert index.dedupe(['300114.SZ']) == ['300114.SZ']


def test_entity_key_is_idempotent_on_new_and_unmapped_codes(tmp_path):
    _write_store(
        tmp_path,
        [('600001.SH', '601001.SH')],
        {'600001.SH': (date(2010, 1, 4), date(2015, 12, 31)),
         '601001.SH': (date(2010, 1, 4), date(2026, 11, 3))},
        {'600001.SH': [(date(2010, 1, 4), 10.0)],
         '601001.SH': [(date(2010, 1, 4), 10.0)]},
    )
    assert entity_key('601001.SH', tmp_path) == '601001.SH'
    assert entity_key('600000.SH', tmp_path) == '600000.SH'
    assert entity_key('601001.sh', tmp_path) == '601001.SH'


def test_entity_index_rejects_merge_when_prices_differ(tmp_path, monkeypatch):
    warnings: list[str] = []

    class _FakeLogger:
        @staticmethod
        def warning(message: str) -> None:
            warnings.append(message)

    monkeypatch.setattr(code_migration, 'logger', _FakeLogger)
    _write_store(
        tmp_path,
        [('600001.SH', '601001.SH')],
        {'600001.SH': (date(2010, 1, 4), date(2015, 12, 31)),
         '601001.SH': (date(2010, 1, 4), date(2026, 11, 3))},
        {'600001.SH': [(date(2010, 1, 4), 10.0), (date(2010, 1, 5), 10.5)],
         '601001.SH': [(date(2010, 1, 4), 11.0), (date(2010, 1, 5), 12.0)]},
    )
    index = load_entity_index(tmp_path)
    assert index.superseded == frozenset()
    assert index.dedupe(['600001.SH', '601001.SH']) == ['600001.SH', '601001.SH']
    assert any('安全闸' in message for message in warnings)


def test_entity_index_degrades_without_mapping(tmp_path):
    (tmp_path / 'meta').mkdir(parents=True, exist_ok=True)
    index = load_entity_index(tmp_path)
    assert index == EntityIndex(canonical={}, superseded=frozenset())
    assert index.dedupe(['600000.SH']) == ['600000.SH']


@pytest.mark.skipif(not HAS_REAL_STORE, reason='本地列存未就绪')
def test_real_store_supersedes_fully_covered_old_codes():
    index = load_entity_index(REAL_STORE)
    assert '000043.SZ' in index.superseded
    assert index.entity_key('000043.SZ') == '001914.SZ'
    # 2026-11-05 回补后 302132.SZ 已覆盖 300114.SZ 全历史（2010-08-27 起），
    # 旧码同样应被收敛；「新码无行情时保留旧码」由
    # test_entity_index_keeps_old_code_when_new_has_no_quotes 单独覆盖。
    assert '300114.SZ' in index.superseded
    assert index.dedupe(['000043.SZ', '001914.SZ', '300114.SZ']) == ['001914.SZ']


# ----------------------------------------------------------------------
# 来源加载、证据判定与产物写入（覆盖口径边界）
# ----------------------------------------------------------------------
_STOCK_BASIC_SCHEMA = {
    'ts_code': pl.Utf8, 'name': pl.Utf8, 'list_date': pl.Date,
    'delist_date': pl.Date, 'status': pl.Utf8,
}
_DAILY_INDEX_SCHEMA = {
    'ts_code': pl.Utf8, 'data_type': pl.Utf8, 'start': pl.Date, 'end': pl.Date,
}
_EM_SCHEMA = {
    'secucode': pl.Utf8, 'name': pl.Utf8, 'former_names': pl.Utf8,
    'org_name': pl.Utf8, 'listing_date': pl.Date,
}
_NOTICE_SCHEMA = {
    'sec_code': pl.Utf8, 'sec_name': pl.Utf8, 'publish_date': pl.Date,
}


def _write_full_store(root: Path, *, stock_basic=None, daily_index=None,
                      names=None, em=None, notices=None) -> None:
    """构造带四类来源的最小本地列存。"""
    meta = root / 'meta'
    meta.mkdir(parents=True, exist_ok=True)
    if stock_basic is not None:
        pl.DataFrame(stock_basic, schema=_STOCK_BASIC_SCHEMA, strict=False).write_parquet(
            meta / 'stock_basic.parquet')
    if daily_index is not None:
        pl.DataFrame(daily_index, schema=_DAILY_INDEX_SCHEMA, strict=False).write_parquet(
            meta / 'daily_index.parquet')
    if names is not None:
        (meta / 'names.json').write_text(
            json.dumps(names, ensure_ascii=False), encoding='utf-8')
    raw = meta / 'st' / 'raw'
    if em is not None:
        raw.mkdir(parents=True, exist_ok=True)
        pl.DataFrame(em, schema=_EM_SCHEMA, strict=False).write_parquet(
            raw / 'em_org_basic.parquet')
    if notices is not None:
        raw.mkdir(parents=True, exist_ok=True)
        pl.DataFrame(notices, schema=_NOTICE_SCHEMA, strict=False).write_parquet(
            raw / 'cninfo_notices.parquet')


def _pair_store_sources() -> dict:
    return {
        'stock_basic': [
            {'ts_code': '600001.SH', 'name': '旧甲', 'list_date': date(1998, 1, 1),
             'delist_date': date(2009, 12, 31), 'status': 'D'},
            {'ts_code': '601001.SH', 'name': '新甲', 'list_date': date(2010, 1, 1),
             'delist_date': None, 'status': 'L'},
        ],
        'daily_index': [
            {'ts_code': '600001.SH', 'data_type': 'stock',
             'start': date(1998, 1, 1), 'end': date(2009, 12, 31)},
            {'ts_code': '601001.SH', 'data_type': 'stock',
             'start': date(2010, 1, 1), 'end': date(2026, 1, 1)},
        ],
        'names': {},
        'em': [
            {'secucode': '600001.SH', 'name': '旧甲', 'former_names': '',
             'org_name': '甲公司', 'listing_date': date(1998, 1, 1)},
            {'secucode': '601001.SH', 'name': '新甲', 'former_names': '旧甲',
             'org_name': '甲公司', 'listing_date': date(2010, 1, 1)},
        ],
        'notices': [],
    }


def test_mapping_path_helpers_and_load_mapping_cache(tmp_path):
    assert mapping_path(tmp_path) == tmp_path / 'meta' / 'code_migration.parquet'
    assert code_migration.unresolved_path(tmp_path) == (
        tmp_path / 'meta' / 'code_migration_unresolved.csv')
    assert code_migration.manifest_path(tmp_path) == (
        tmp_path / 'meta' / 'code_migration_manifest.json')

    empty = load_mapping(tmp_path)
    assert empty.height == 0
    assert empty.columns == list(code_migration._MAPPING_SCHEMA)

    _write_pairs(tmp_path, [('830001.BJ', '920001.BJ')])
    assert load_mapping(tmp_path) is load_mapping(tmp_path)


def test_dedupe_skips_blank_superseded_and_duplicate_codes():
    index = EntityIndex(canonical={'OLD': 'NEW'}, superseded=frozenset({'OLD'}))
    assert index.entity_key(' old ') == 'NEW'
    assert index.is_superseded(' old ')
    assert index.dedupe(['', ' old ', 'OLD', 'NEW', 'new']) == ['NEW']


def test_date_normalization_variants():
    parse = code_migration._date
    assert parse(None) is None and parse('') is None
    assert parse(datetime(2024, 5, 6, 7, 8)) == date(2024, 5, 6)
    assert parse(date(2024, 5, 6)) == date(2024, 5, 6)
    assert parse('2024-05-06T09:30:00') == date(2024, 5, 6)
    assert parse('2024/05/06') is None
    assert parse('not-a-date') is None


def test_norm_chain_and_notice_rollup():
    assert code_migration._norm(None) == ''
    assert code_migration._norm(' *st　甲（乙） ') == '*ST甲(乙)'
    assert code_migration._chain({'former_names': '甲→乙', 'name': '丙'}) == {
        '甲', '乙', '丙'}
    assert code_migration._chain({}) == set()

    assert code_migration._notice_rollup(pl.DataFrame(schema=_NOTICE_SCHEMA)) == {}
    roll = code_migration._notice_rollup(pl.DataFrame([
        {'sec_code': '830001', 'sec_name': '甲', 'publish_date': date(2025, 1, 2)},
        {'sec_code': '830001', 'sec_name': None, 'publish_date': None},
        {'sec_code': '830001', 'sec_name': '乙', 'publish_date': date(2025, 3, 1)},
    ], schema=_NOTICE_SCHEMA, strict=False))
    assert roll['830001']['count'] == 3
    assert roll['830001']['names'] == {'甲', '乙'}
    assert roll['830001']['first'] == date(2025, 1, 2)
    assert roll['830001']['last'] == date(2025, 3, 1)


def test_facts_separates_nq_and_excludes_non_a_share():
    sources = _sources(
        em=[
            {'secucode': '830001.NQ', 'name': '甲', 'former_names': '',
             'org_name': '甲司', 'listing_date': None},
            {'secucode': '900945.SH', 'name': 'B股', 'former_names': '',
             'org_name': '乙司', 'listing_date': None},
            {'secucode': '920001.BJ', 'name': '甲新', 'former_names': '',
             'org_name': '甲司', 'listing_date': None},
        ],
        stock_basic=[{'ts_code': '920001.BJ', 'name': '甲新',
                      'list_date': date(2021, 1, 1), 'delist_date': None,
                      'status': 'L'}],
        notices=[{'sec_code': '830001', 'sec_name': '甲',
                  'publish_date': date(2025, 1, 1)}],
    )
    facts = code_migration._facts(sources)
    assert '830001.NQ' in facts.em_nq and '830001.NQ' not in facts.em
    assert '900945.SH' not in facts.em
    assert '830001.BJ' in facts.notice
    assert facts.active == {'920001.BJ'}
    assert code_migration._local_universe(sources) == {'920001.BJ'}


def test_facts_and_build_mapping_empty_sources():
    sources = _sources(em=[])
    facts = code_migration._facts(sources)
    assert facts.em == {} and facts.em_nq == {} and facts.active == set()
    assert code_migration._local_universe(sources) == set()
    mapping, unresolved = build_mapping(sources)
    assert mapping.height == 0 and unresolved.height == 0
    assert mapping.columns == list(code_migration._MAPPING_SCHEMA)


def test_code_span_combines_db_quote_and_notice():
    facts = code_migration._Facts(
        em={},
        db={'830001.BJ': {'list_date': date(2020, 5, 1),
                          'delist_date': date(2020, 6, 1)}},
        quote={'830001.BJ': (date(2020, 4, 1), date(2020, 5, 15))},
        notice={'830001.BJ': {'last': date(2020, 7, 1)}},
        active=set(),
    )
    assert code_migration._code_span('830001.BJ', facts) == (
        date(2020, 4, 1), date(2020, 7, 1))
    assert code_migration._code_span('999999.SZ', facts) == (None, None)


def test_order_pair_direction_branches():
    order = code_migration._order_pair

    def facts(**kwargs):
        base = {'em': {}, 'db': {}, 'quote': {}, 'notice': {}, 'active': set()}
        base.update(kwargs)
        return code_migration._Facts(**base)

    empty = facts()
    assert order('830001.BJ', '920001.BJ', empty) == ('830001.BJ', '920001.BJ')
    assert order('920001.BJ', '830001.BJ', empty) == ('830001.BJ', '920001.BJ')
    assert order('600001.SH', '600002.SH', empty) is None

    assert order('920001.BJ', '600002.SH',
                 facts(active={'920001.BJ'})) == ('600002.SH', '920001.BJ')
    assert order('920001.BJ', '600002.SH',
                 facts(active={'600002.SH'})) == ('920001.BJ', '600002.SH')

    starts = facts(db={'600001.SH': {'list_date': date(2010, 1, 1),
                                     'delist_date': None},
                       '600002.SH': {'list_date': date(2000, 1, 1),
                                     'delist_date': None}})
    assert order('600001.SH', '600002.SH', starts) == ('600002.SH', '600001.SH')

    ends = facts(db={'600001.SH': {'list_date': None,
                                   'delist_date': date(2011, 1, 1)},
                     '600002.SH': {'list_date': None,
                                   'delist_date': None}})
    assert order('600001.SH', '600002.SH', ends) == ('600001.SH', '600002.SH')
    assert order('600002.SH', '600001.SH', ends) == ('600001.SH', '600002.SH')

    both_ends = facts(db={'600001.SH': {'list_date': None,
                                        'delist_date': date(2011, 1, 1)},
                          '600002.SH': {'list_date': None,
                                        'delist_date': date(2012, 1, 1)}})
    assert order('600001.SH', '600002.SH', both_ends) == ('600001.SH', '600002.SH')


def test_pair_record_confidence_and_evidence_variants():
    facts = code_migration._Facts(
        em={
            '600001.SH': {'name': '旧甲', 'former_names': '', 'org_name': '甲司',
                          'listing_date': date(1998, 1, 1)},
            '601001.SH': {'name': '新甲', 'former_names': '旧甲', 'org_name': '甲司',
                          'listing_date': date(2010, 1, 1)},
        },
        db={'600001.SH': {'list_date': date(1998, 1, 1),
                          'delist_date': date(2009, 12, 31)},
            '601001.SH': {'list_date': date(2010, 1, 1), 'delist_date': None}},
        quote={'600001.SH': (date(1998, 1, 1), date(2009, 12, 31)),
               '601001.SH': (date(2010, 1, 1), date(2026, 1, 1))},
        notice={}, active={'601001.SH'},
    )
    row = code_migration._pair_record(
        '600001.SH', '601001.SH', facts, source='test')
    assert row['confidence'] == 'high'
    assert row['org_name_exact'] is True
    assert row['name_exact'] is False  # 当前简称不同，靠曾用名交集通过
    assert row['name_in_history'] is True
    assert row['dates_ordered'] is True
    assert row['quote_non_overlap'] is True and row['quote_overlap_days'] == 0
    assert '行情不重叠' in row['evidence']

    # 旧北交所码只有 .NQ 登记：名称证据只能取曾用名交集，且缺日期/行情 → low
    low_facts = code_migration._Facts(
        em={
            '830001.BJ': {},
            '830001.NQ': {'name': '乙', 'former_names': '', 'org_name': '乙司',
                          'listing_date': None},
            '920001.BJ': {'name': '丙', 'former_names': '乙', 'org_name': '丙司',
                          'listing_date': None},
        },
        db={}, quote={}, notice={}, active=set(),
    )
    low = code_migration._pair_record(
        '830001.BJ', '920001.BJ', low_facts, source='test',
        extra_names={'乙'})
    assert low['confidence'] == 'low'
    assert low['name_in_history'] is True and low['name_exact'] is False
    assert '旧代码无本地行情' in low['evidence']

    overlap_facts = code_migration._Facts(
        em={
            '600001.SH': {'name': '同甲', 'former_names': '', 'org_name': '',
                          'listing_date': None},
            '601001.SH': {'name': '同甲', 'former_names': '', 'org_name': '',
                          'listing_date': None},
        },
        db={},
        quote={'600001.SH': (date(2010, 1, 1), date(2015, 12, 31)),
               '601001.SH': (date(2013, 1, 1), date(2020, 12, 31))},
        notice={}, active=set(),
    )
    overlap = code_migration._pair_record(
        '600001.SH', '601001.SH', overlap_facts, source='test')
    assert overlap['quote_non_overlap'] is False
    assert overlap['quote_overlap_days'] == (
        date(2015, 12, 31) - date(2013, 1, 1)).days + 1
    assert '行情重叠' in overlap['evidence']


def test_scan_org_groups_reports_multiple_and_undecidable():
    multi = _sources(
        em=[{'secucode': code, 'name': f'股{index}', 'former_names': '',
             'org_name': '同一法人', 'listing_date': None}
            for index, code in enumerate(('600010.SH', '600011.SH', '600012.SH'))],
        stock_basic=[{'ts_code': '600010.SH', 'name': '股0',
                      'list_date': date(2020, 1, 1), 'delist_date': None,
                      'status': 'L'}],
    )
    facts = code_migration._facts(multi)
    records, unresolved, used = code_migration._scan_org_groups(
        multi, facts, code_migration._local_universe(multi))
    assert records == [] and used == set()
    assert [row['reason'] for row in unresolved] == ['multiple_codes_same_org']

    two = _sources(em=[
        {'secucode': '600010.SH', 'name': '甲', 'former_names': '',
         'org_name': '同一法人', 'listing_date': date(2020, 1, 1)},
        {'secucode': '600011.SH', 'name': '乙', 'former_names': '',
         'org_name': '同一法人', 'listing_date': date(2020, 1, 1)},
    ])
    records, unresolved, _ = code_migration._scan_org_groups(
        two, code_migration._facts(two), {'600010.SH'})
    assert records == []
    assert [row['reason'] for row in unresolved] == ['direction_undecidable']


def test_scan_old_bse_skips_used_and_non_old_prefix():
    facts = code_migration._Facts(
        em={'920003.BJ': {'name': '丁丁', 'former_names': '',
                          'org_name': '丁司', 'listing_date': None}},
        db={}, quote={}, active=set(),
        notice={
            '830001.BJ': {'names': {'甲甲'}, 'last': None},
            '920002.BJ': {'names': {'乙乙'}, 'last': None},
            '832222.BJ': {'names': {'丙丙'}, 'last': None},
        },
    )
    records, unresolved = code_migration._scan_old_bse(facts, {'830001.BJ'})
    assert records == []
    assert [row['old_ts_code'] for row in unresolved] == ['832222.BJ']
    assert unresolved[0]['reason'] == 'no_name_match'


def test_load_sources_reads_all_local_sides(tmp_path):
    _write_full_store(
        tmp_path,
        stock_basic=[
            {'ts_code': '600001.SH', 'name': None, 'list_date': date(1998, 1, 1),
             'delist_date': date(2009, 12, 31), 'status': None},
            {'ts_code': '601001.SH', 'name': '新甲', 'list_date': date(2010, 1, 1),
             'delist_date': None, 'status': 'L'},
        ],
        daily_index=[
            {'ts_code': '600001.SH', 'data_type': 'stock',
             'start': date(1998, 1, 1), 'end': date(2009, 12, 31)},
            {'ts_code': '000001.SH', 'data_type': 'index',
             'start': date(1998, 1, 1), 'end': date(2026, 1, 1)},
        ],
        names={'600001.SH': '旧甲'},
        em=[{'secucode': '600001.SH', 'name': '旧甲', 'former_names': '',
             'org_name': '甲司', 'listing_date': date(1998, 1, 1)}],
        notices=[{'sec_code': '830001', 'sec_name': '乙乙',
                  'publish_date': date(2025, 1, 1)}],
    )
    sources = code_migration.load_sources(tmp_path)
    assert sources.stock_basic.height == 2
    assert sources.stock_basic['name'][0] == ''
    assert sources.stock_basic['status'][0] == ''
    assert sources.stock_basic['list_date'].dtype == pl.Date
    assert sources.daily_index.height == 1  # 指数行被过滤
    assert sources.names == {'600001.SH': '旧甲'}
    assert sources.em.height == 1 and sources.notices.height == 1


def test_load_sources_optional_files_absent(tmp_path):
    _write_full_store(
        tmp_path,
        stock_basic=[{'ts_code': '600000.SH', 'name': '浦发',
                      'list_date': date(1999, 11, 10), 'delist_date': None,
                      'status': 'L'}],
        daily_index=[{'ts_code': '600000.SH', 'data_type': 'stock',
                      'start': date(1999, 11, 10), 'end': date(2026, 1, 1)}],
    )
    sources = code_migration.load_sources(tmp_path)
    assert sources.names == {}
    assert sources.em.height == 0 and sources.notices.height == 0
    assert sources.em.columns == list(code_migration._EM_SCHEMA)


def test_build_and_write_refresh_manifest_and_verify(tmp_path):
    root = tmp_path / 'store'
    _write_full_store(root, **_pair_store_sources())

    summary = code_migration.build_and_write(root)
    assert summary['mappings'] == 1 and summary['unresolved'] == 0
    assert summary['integrity']['ok'] is True
    assert mapping_path(root).is_file()
    assert code_migration.unresolved_path(root).is_file()
    manifest = json.loads(
        code_migration.manifest_path(root).read_text(encoding='utf-8'))
    assert manifest['mappings'] == 1

    # 幂等重建：同一对 + 同证据，不改变 verified_at
    stamp = pl.read_parquet(mapping_path(root))['verified_at'].to_list()
    code_migration.build_and_write(root)
    assert pl.read_parquet(mapping_path(root))['verified_at'].to_list() == stamp

    # manifest 损坏时按空字典重算，不影响映射表
    code_migration.manifest_path(root).write_text('{bad json', encoding='utf-8')
    refreshed = code_migration.refresh_manifest(root)
    assert refreshed['mappings'] == 1 and refreshed['integrity']['ok'] is True

    result = code_migration.verify(root, sample=5)
    assert result['mappings'] == 1 and result['sample_size'] == 1
    assert result['sampled'][0]['old_ts_code'] == '600001.SH'
    out = (root.parents[1] / 'docs' / 'evidence' / 'code_migration_verify'
           / 'code_migration_verify.json')
    assert out.is_file()


def test_refresh_manifest_without_mapping_or_manifest(tmp_path):
    root = tmp_path / 'store'
    (root / 'meta').mkdir(parents=True)
    summary = code_migration.refresh_manifest(root)
    assert summary['mappings'] == 0
    assert summary['integrity']['ok'] is True
    assert code_migration.manifest_path(root).is_file()


def test_main_cli_build_refresh_and_verify(tmp_path, monkeypatch):
    root = tmp_path / 'store'
    _write_full_store(root, **_pair_store_sources())
    evidence = (root.parents[1] / 'docs' / 'evidence' / 'code_migration_verify'
                / 'code_migration_verify.json')

    monkeypatch.setattr(
        sys, 'argv', ['code_migration', '--store-root', str(root), 'build'])
    assert code_migration.main() == 0
    rows = pl.read_parquet(mapping_path(root)).to_dicts()
    assert [(row['old_ts_code'], row['new_ts_code']) for row in rows] == [
        ('600001.SH', '601001.SH')]
    assert rows[0]['confidence'] == 'high'

    monkeypatch.setattr(
        sys, 'argv',
        ['code_migration', '--store-root', str(root), 'refresh-manifest'])
    assert code_migration.main() == 0
    manifest = json.loads(
        code_migration.manifest_path(root).read_text(encoding='utf-8'))
    assert manifest['mappings'] == 1
    assert manifest['integrity']['ok'] is True

    monkeypatch.setattr(
        sys, 'argv',
        ['code_migration', '--store-root', str(root), 'verify', '--sample', '5'])
    assert code_migration.main() == 0
    verified = json.loads(evidence.read_text(encoding='utf-8'))
    assert verified['mappings'] == 1 and verified['sample_size'] == 1
    assert verified['sampled'][0]['old_ts_code'] == '600001.SH'


def test_entity_index_treats_incomplete_window_as_unresolved(tmp_path):
    _write_store(
        tmp_path, [('600001.SH', '601001.SH')],
        {'600001.SH': (None, None),
         '601001.SH': (date(2010, 1, 1), date(2026, 1, 1))})
    index = load_entity_index(tmp_path)
    assert '600001.SH' not in index.superseded
    assert any('覆盖窗口不完整' in note for note in index.notes)


def test_entity_index_keeps_old_when_new_window_not_covering(tmp_path):
    _write_store(
        tmp_path, [('600001.SH', '601001.SH')],
        {'600001.SH': (date(2010, 1, 1), date(2020, 1, 1)),
         '601001.SH': (date(2011, 1, 1), date(2026, 1, 1))})
    index = load_entity_index(tmp_path)
    assert '600001.SH' not in index.superseded
    assert any('未包住旧码' in note for note in index.notes)


def test_entity_index_old_without_span_is_alias_only(tmp_path):
    _write_store(
        tmp_path, [('600005.SH', '601005.SH')],
        {'601005.SH': (date(2010, 1, 1), date(2026, 1, 1))})
    index = load_entity_index(tmp_path)
    assert index.entity_key('600005.SH') == '601005.SH'
    assert '600005.SH' not in index.superseded
    assert index.notes == ()


def test_entity_index_rejects_insufficient_overlap(tmp_path):
    old_quotes = [(date(2010, 1, 4 + offset), 10.0) for offset in range(10)]
    _write_store(
        tmp_path, [('600001.SH', '601001.SH')],
        {'600001.SH': (date(2010, 1, 1), date(2019, 1, 1)),
         '601001.SH': (date(2010, 1, 1), date(2026, 1, 1))},
        {'600001.SH': old_quotes,
         '601001.SH': [(date(2010, 1, 4), 10.0), (date(2010, 1, 5), 10.0)]})
    index = load_entity_index(tmp_path)
    assert '600001.SH' not in index.superseded
    assert any('重叠不足' in note for note in index.notes)


def test_entity_index_rejects_missing_quote_file(tmp_path):
    _write_store(
        tmp_path, [('600001.SH', '601001.SH')],
        {'600001.SH': (date(2010, 1, 1), date(2019, 1, 1)),
         '601001.SH': (date(2010, 1, 1), date(2026, 1, 1))},
        {'601001.SH': [(date(2010, 1, 4), 10.0)]})
    index = load_entity_index(tmp_path)
    assert '600001.SH' not in index.superseded
    assert any('缺少新旧行情文件' in note for note in index.notes)


def test_entity_index_degrades_when_build_raises(tmp_path, monkeypatch):
    warnings: list[str] = []

    class _FakeLogger:
        @staticmethod
        def warning(message: str) -> None:
            warnings.append(message)

    monkeypatch.setattr(code_migration, 'logger', _FakeLogger)

    def _boom(_root: Path) -> EntityIndex:
        raise RuntimeError('索引损坏')

    monkeypatch.setattr(code_migration, '_build_entity_index', _boom)
    index = load_entity_index(tmp_path)
    assert index == EntityIndex(canonical={}, superseded=frozenset())
    assert any('降级为不收敛' in message for message in warnings)


def test_entity_index_refresh_bypasses_cache(tmp_path):
    _write_store(
        tmp_path, [('600001.SH', '601001.SH')],
        {'600001.SH': (date(2010, 1, 1), date(2019, 1, 1)),
         '601001.SH': (date(2010, 1, 1), date(2026, 1, 1))},
        {'600001.SH': [(date(2010, 1, 4), 10.0)],
         '601001.SH': [(date(2010, 1, 4), 10.0)]})
    first = load_entity_index(tmp_path)
    second = load_entity_index(tmp_path, refresh=True)
    assert first is not second
    assert first == second
