"""D8 外部规则变更监控（DP-35）的离线回归测试。"""

import json
from datetime import datetime

from tools.external_rule_monitor import (
    LocalNetworkError,
    RateLimitError,
    dismiss_candidate,
    extract_csi_items,
    extract_items,
    load_watch,
    run_probe,
    validate_registry,
    watch_path,
)

NOW = datetime(2026, 11, 30, 12, 0, 0)
TABLE_KEYS = {'st_daily', 'limit_daily', 'index_weight_monthly'}
DP_IDS = {'DP-12', 'DP-35'}
PAGE_ONE = (
    '<html><body><a href="/rules/a.html">'
    '关于发布《测试交易规则》的通知 2026-04-24</a>'
    '<a href="/nav">导航</a></body></html>'
)
PAGE_TWO = (
    PAGE_ONE.replace('</body></html>', '')
    + '<a href="/rules/b.html">关于发布《测试交易规则二》的通知 2026-11-30</a>'
    '</body></html>'
)


def _source(sid, category):
    return {'id': sid, 'name': sid, 'category': category, 'scope': '测试',
            'list_urls': [f'https://example.com/{sid.lower()}']}


def _change(**overrides):
    data = {
        'change_id': 'EXT-2026-07-06-TEST-RULE',
        'source': 'SSE',
        'rule_title': '测试交易规则（2026年修订）',
        'source_url': 'https://example.com/sse',
        'published_at': '2026-04-24',
        'effective_date': '2026-07-06',
        'change_type': '交易规则修订',
        'summary': '测试用外部规则变更',
        'affected_tables': ['st_daily'],
        'affected_criteria': ['DP-12'],
        'affected_code': [],
        'evidence_urls': ['https://example.com/sse'],
        'evidence_refs': [],
        'registered_at': '2026-11-30',
        'status': 'applied',
    }
    data.update(overrides)
    return data


def _registry(changes=None, sources=None):
    return {
        'schema_version': 1,
        'updated_at': '2026-11-30',
        'sources': sources if sources is not None else [
            _source('SSE', 'trading_rule'),
            _source('SZSE', 'trading_rule'),
            _source('BSE', 'trading_rule'),
            _source('CSI', 'index_methodology'),
        ],
        'changes': changes if changes is not None else [_change()],
    }


def _errors(registry, tmp_path):
    issues = validate_registry(
        registry, table_keys=TABLE_KEYS, dp_ids=DP_IDS, root=tmp_path)
    return [item for item in issues if item['level'] == 'error']


def _run(tmp_path, registry, page, **kwargs):
    return run_probe(
        tmp_path, registry, fetch=lambda _url: page, throttle=0,
        sleep=lambda _seconds: None, now=NOW, **kwargs)


def test_valid_registry_passes(tmp_path):
    assert _errors(_registry(), tmp_path) == []


def test_missing_required_source_fails(tmp_path):
    sources = [_source('SSE', 'trading_rule'), _source('SZSE', 'trading_rule'),
               _source('BSE', 'trading_rule')]
    codes = {item['code'] for item in _errors(_registry(sources=sources), tmp_path)}
    assert 'source_missing' in codes


def test_unknown_table_and_criteria_fail(tmp_path):
    registry = _registry(changes=[_change(
        affected_tables=['no_such_table'], affected_criteria=['DP-99'])])
    codes = {item['code'] for item in _errors(registry, tmp_path)}
    assert {'unknown_table', 'unknown_criteria'} <= codes


def test_duplicate_change_id_and_bad_date_order_fail(tmp_path):
    change = _change(effective_date='2026-01-01')
    codes = {item['code'] for item in _errors(
        _registry(changes=[change, dict(change)]), tmp_path)}
    assert {'change_duplicate', 'date_order'} <= codes


def test_missing_evidence_and_bad_status_fail(tmp_path):
    registry = _registry(changes=[_change(
        evidence_urls=[], evidence_refs=[], status='unknown')])
    codes = {item['code'] for item in _errors(registry, tmp_path)}
    assert {'evidence_missing', 'status'} <= codes


def test_extract_items_filters_nav_and_parses_date():
    items = extract_items(PAGE_ONE, 'https://example.com/list')
    assert len(items) == 1
    assert items[0]['date'] == '2026-04-24'
    assert items[0]['url'] == 'https://example.com/rules/a.html'


def test_extract_csi_items_keeps_rule_changes_only():
    payload = json.dumps({'data': [
        {'id': 3006250, 'title': '关于修订中证全指指数等2条指数编制方案的公告',
         'theme': '规则变更', 'publishDate': '2026-09-24'},
        {'id': 3006333, 'title': '中证指数公司公布沪深300等指数样本定期调整方案',
         'theme': '指数调样', 'publishDate': '2026-11-27'},
    ]}, ensure_ascii=False)
    items = extract_csi_items(payload)
    assert len(items) == 1
    assert items[0]['date'] == '2026-09-24'
    assert items[0]['url'] == (
        'https://www.csindex.com.cn/#/about/newsDetail?id=3006250')


def test_csi_adapter_builds_baseline(tmp_path):
    sources = [
        _source('SSE', 'trading_rule'),
        _source('SZSE', 'trading_rule'),
        _source('BSE', 'trading_rule'),
        {'id': 'CSI', 'name': 'CSI', 'category': 'index_methodology',
         'scope': '测试', 'adapter': 'csi_announcement',
         'list_urls': ['https://example.com/csi-api']},
    ]
    payload = json.dumps({'data': [
        {'id': 3006250, 'title': '关于修订中证全指指数等2条指数编制方案的公告',
         'theme': '规则变更', 'publishDate': '2026-09-24'},
    ]}, ensure_ascii=False)
    result = run_probe(
        tmp_path, _registry(sources=sources), fetch=lambda _url: payload,
        throttle=0, sleep=lambda _seconds: None, now=NOW,
        only_sources={'CSI'})
    assert result['baselined'] == ['CSI']
    assert result['candidates_open'] == 0
    assert 'CSI' in load_watch(tmp_path)['sources']


def test_first_probe_builds_baseline_without_candidate(tmp_path):
    result = _run(tmp_path, _registry(), PAGE_ONE, only_sources={'SSE'})
    assert result['baselined'] == ['SSE']
    assert result['candidates_open'] == 0
    assert watch_path(tmp_path).is_file()


def test_new_item_becomes_open_candidate(tmp_path):
    _run(tmp_path, _registry(), PAGE_ONE, only_sources={'SSE'})
    result = _run(tmp_path, _registry(), PAGE_TWO, only_sources={'SSE'})
    assert result['candidates_new'] == 1
    assert result['candidates_open'] == 1
    candidate = load_watch(tmp_path)['candidates'][0]
    assert candidate['status'] == 'open'
    assert candidate['source'] == 'SSE'


def test_registered_candidate_is_resolved(tmp_path):
    _run(tmp_path, _registry(), PAGE_ONE, only_sources={'SSE'})
    registry = _registry(changes=[_change(
        source_url='https://example.com/rules/b.html',
        rule_title='关于发布《测试交易规则二》的通知')])
    result = _run(tmp_path, registry, PAGE_TWO, only_sources={'SSE'})
    assert result['candidates_open'] == 0
    assert load_watch(tmp_path)['candidates'][0]['status'] == 'registered'


def test_fetch_failure_preserves_existing_baseline(tmp_path):
    _run(tmp_path, _registry(), PAGE_ONE, only_sources={'SSE'})
    before = load_watch(tmp_path)['sources']['SSE']['pages']

    def fail(_url):
        raise LocalNetworkError('getaddrinfo failed: Name or service not known')

    result = run_probe(tmp_path, _registry(), fetch=fail, throttle=0,
                       sleep=lambda _seconds: None, now=NOW,
                       only_sources={'SSE'})
    assert result['failures'][0]['cause'] == 'local_network'
    assert load_watch(tmp_path)['sources']['SSE']['pages'] == before


def test_rate_limit_stops_remaining_sources(tmp_path):
    calls = []

    def limited(url):
        calls.append(url)
        raise RateLimitError('HTTP 429 rate limit')

    result = run_probe(tmp_path, _registry(), fetch=limited, throttle=0,
                       sleep=lambda _seconds: None, now=NOW,
                       only_sources={'SSE', 'SZSE'})
    assert calls == ['https://example.com/sse']
    assert result['rate_limited'] is True
    assert result['stopped'] is True


def test_parse_empty_is_failure_not_no_change(tmp_path):
    result = _run(tmp_path, _registry(), '<html><body>无链接</body></html>',
                  only_sources={'SSE'})
    assert result['failures'][0]['cause'] == 'parse_empty'
    assert result['candidates_open'] == 0


def test_dismissed_candidate_no_longer_blocks(tmp_path):
    _run(tmp_path, _registry(), PAGE_ONE, only_sources={'SSE'})
    _run(tmp_path, _registry(), PAGE_TWO, only_sources={'SSE'})
    candidate_id = load_watch(tmp_path)['candidates'][0]['candidate_id']
    dismissed = dismiss_candidate(tmp_path, candidate_id, '导航链接，非规则')
    assert dismissed['status'] == 'dismissed'
    result = _run(tmp_path, _registry(), PAGE_TWO, only_sources={'SSE'})
    assert result['candidates_open'] == 0
