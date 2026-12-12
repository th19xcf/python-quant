"""外部数据源探活工具与登记表的离线回归测试（注入假抓取器，不联网）。"""

from __future__ import annotations

import hashlib
import json
from datetime import date, datetime
from pathlib import Path

import pytest

from tools.source_probe import (
    FetchResult,
    classify_result,
    evidence_path,
    load_config,
    main,
    resolve_request,
    run_probe,
    validate_config,
)

ROOT = Path(__file__).resolve().parents[1]
CONFIG_PATH = ROOT / 'config' / 'external_sources.json'
NOW = datetime(2026, 12, 12, 10, 0, 0)
TODAY = date(2026, 12, 12)

BODIES = {
    'BonusFinancing': (
        '{"data": [{"IMPL_PLAN_PROFILE": "不分配不转增", '
        '"EX_DIVIDEND_DATE": null, "PRETAX_BONUS_RMB": "0"}]}'),
    'hisAnnouncement': (
        '{"announcements": [{"announcementTitle": "2023年年度权益分派实施公告", '
        '"announcementTime": 1700000000000, '
        '"adjunctUrl": "finalpage/2023-12-01/x.pdf"}], "totalAnnouncement": 1}'),
    'SHAREBONUS_DET': (
        '{"result": null, "EX_DIVIDEND_DATE": null, "PRETAX_BONUS_RMB": null}'),
    'sse.com.cn': (
        '<html><head><title>休市安排</title></head>'
        '<body>2026年休市安排：元旦 1 月 1 日休市</body></html>'),
    'szse.cn': (
        '<html><head><title>Trading Calendar</title></head>'
        '<body>HolidaySchedule(2026)</body></html>'),
    'gov.cn': '<html><head><title>最新政策</title></head><body>节假日安排</body></html>',
}


def _config() -> dict:
    return load_config(CONFIG_PATH)


def _source(config: dict, source_id: str) -> tuple[str, dict]:
    for domain in config['domains']:
        for source in domain['sources']:
            if source['id'] == source_id:
                return str(domain['id']), source
    raise AssertionError(f'登记表缺少源：{source_id}')


def _fake_fetch(request):
    for key, body in BODIES.items():
        if key in request.url:
            return FetchResult(status_code=200, body=body, url=request.url,
                               headers={'Content-Type': 'application/json'})
    raise AssertionError(f'未预置响应：{request.url}')


def _run(config=None, **kwargs):
    kwargs.setdefault('fetcher', _fake_fetch)
    kwargs.setdefault('throttle', 0)
    kwargs.setdefault('sleep', lambda _seconds: None)
    kwargs.setdefault('now', NOW)
    return run_probe(config or _config(), **kwargs)


# ----------------------------------------------------------------------
# 登记表
# ----------------------------------------------------------------------
def test_registry_covers_two_domains_with_reserved_slots():
    config = _config()
    validate_config(config)
    domains = {domain['id']: domain for domain in config['domains']}
    assert set(domains) == {
        'dividend_rights', 'trading_calendar', 'suspension',
        'index_constituents', 'limit_reference',
    }
    for domain_id in ('dividend_rights', 'trading_calendar'):
        domain = domains[domain_id]
        assert domain['status'] == 'covered'
        assert len(domain['sources']) == 3
        assert len({source['id'] for source in domain['sources']}) == 3
    for domain_id in ('suspension', 'index_constituents', 'limit_reference'):
        assert domains[domain_id]['status'] == 'reserved'
        assert domains[domain_id]['sources'] == []


def test_registry_records_verified_experience():
    config = _config()
    _, em_f10 = _source(config, 'em_f10_bonus')
    assert em_f10['status'] == 'verified'
    assert 'BonusFinancing/PageAjax' in em_f10['access']['endpoint']
    assert em_f10['access']['params']['em_code'] == 'SH600083'

    _, cninfo = _source(config, 'cninfo_announcement')
    assert cninfo['status'] == 'verified'
    assert cninfo['access']['method'] == 'POST'

    _, sharebonus = _source(config, 'em_datacenter_sharebonus')
    assert sharebonus['status'] == 'known_broken'
    assert '端点选错' in sharebonus['notes']

    _, sse = _source(config, 'sse_closed_page')
    assert sse['status'] == 'verified'
    assert sse['coverage_target_offset'] == 1
    assert '2026' in sse['notes']


def test_validate_config_rejects_bad_status_and_reserved_sources():
    config = json.loads(json.dumps(_config()))
    config['domains'][0]['sources'][0]['status'] = 'ok'
    with pytest.raises(ValueError):
        validate_config(config)

    config = json.loads(json.dumps(_config()))
    reserved = next(d for d in config['domains'] if d['status'] == 'reserved')
    reserved['sources'] = [json.loads(json.dumps(
        next(d for d in config['domains']
             if d['id'] == 'dividend_rights')['sources'][0]))]
    with pytest.raises(ValueError):
        validate_config(config)

    config = json.loads(json.dumps(_config()))
    del config['domains'][0]['sources'][0]['field_map']
    with pytest.raises(ValueError):
        validate_config(config)


def test_resolve_request_templates_and_form():
    config = _config()
    _, em_f10 = _source(config, 'em_f10_bonus')
    request = resolve_request(em_f10)
    assert request.method == 'GET'
    assert request.url.endswith('code=SH600083')

    _, cninfo = _source(config, 'cninfo_announcement')
    request = resolve_request(cninfo)
    assert request.method == 'POST'
    assert request.data is not None
    assert request.data['stock'] == '600083,gssh0600083'


# ----------------------------------------------------------------------
# 空返回归因
# ----------------------------------------------------------------------
@pytest.mark.parametrize(('result', 'expected'), [
    (FetchResult(status_code=0, error='ConnectTimeout'), 'network_error'),
    (FetchResult(status_code=503), 'network_error'),
    (FetchResult(status_code=429), 'rate_limited'),
    (FetchResult(status_code=403, body='forbidden'), 'auth_required'),
    (FetchResult(status_code=401), 'auth_required'),
    (FetchResult(status_code=404), 'endpoint_error'),
    (FetchResult(status_code=200, body=''), 'endpoint_error'),
    (FetchResult(status_code=200,
                 body='<form action="/login"><input type="password"></form>'),
     'auth_required'),
])
def test_classify_failures(result, expected):
    _, source = _source(_config(), 'em_f10_bonus')
    assert classify_result(result, source, TODAY)[0] == expected


def test_classify_checks_markers_fields_and_absent():
    _, source = _source(_config(), 'em_f10_bonus')
    empty = FetchResult(status_code=200, body='{"data": []}')
    classification, detail = classify_result(empty, source, TODAY)
    assert classification == 'endpoint_error'
    assert '成功判据' in detail or '字段' in detail

    ok = FetchResult(
        status_code=200,
        body='{"data": [{"IMPL_PLAN_PROFILE": "不分配", "EX_DIVIDEND_DATE": null}]}')
    assert classify_result(ok, source, TODAY)[0] == 'ok'


def test_coverage_year_separates_not_published_from_absent():
    _, sse = _source(_config(), 'sse_closed_page')
    not_yet = FetchResult(status_code=200,
                          body='<html>2026年休市安排</html>')
    classification, detail = classify_result(not_yet, sse, TODAY)
    assert classification == 'source_absent'
    assert 'not_published_yet' in detail

    published = FetchResult(status_code=200,
                            body='<html>2027年休市安排</html>')
    assert classify_result(published, sse, TODAY)[0] == 'ok'


# ----------------------------------------------------------------------
# 探测与证据
# ----------------------------------------------------------------------
def test_probe_records_evidence_with_required_fields(tmp_path):
    payload = _run(domains=['dividend_rights'], store_root=tmp_path, record=True)
    assert payload['summary']['probed'] == 3
    assert payload['summary']['ok'] == 3
    assert len(payload['recorded']) == 3

    em_file = evidence_path(tmp_path, 'dividend_rights', 'em_f10_bonus', TODAY)
    record = json.loads(em_file.read_text(encoding='utf-8'))
    for key in ('url', 'title', 'published_date', 'key_fields', 'sha256',
                'status_code', 'classification', 'probed_at', 'evidence_kind'):
        assert key in record
    assert record['classification'] == 'ok'
    assert record['key_fields']['IMPL_PLAN_PROFILE'] == '不分配不转增'
    assert record['sha256'] == hashlib.sha256(
        BODIES['BonusFinancing'].encode('utf-8')).hexdigest()

    cninfo_file = evidence_path(tmp_path, 'dividend_rights',
                                'cninfo_announcement', TODAY)
    cninfo = json.loads(cninfo_file.read_text(encoding='utf-8'))
    assert cninfo['key_fields']['announcementTitle'] == '2023年年度权益分派实施公告'
    assert cninfo['title'] == '2023年年度权益分派实施公告'
    assert cninfo['published_date'].startswith('2023-')


def test_probe_no_record_writes_nothing(tmp_path):
    payload = _run(domains=['dividend_rights'], store_root=tmp_path, record=False)
    assert payload['summary']['ok'] == 3
    assert payload['recorded'] == []
    assert not (tmp_path / 'meta').exists()


def test_domain_and_source_filters():
    calendar = _run(domains=['trading_calendar'], record=False)
    assert calendar['domains'] == ['trading_calendar']
    assert {item['domain'] for item in calendar['results']} == {'trading_calendar'}
    assert calendar['summary']['probed'] == 3
    assert calendar['summary']['source_absent'] == 2
    assert calendar['summary']['failures'] == 0

    single = _run(sources=['em_f10_bonus'], record=False)
    assert [item['source'] for item in single['results']] == ['em_f10_bonus']

    with pytest.raises(ValueError):
        _run(domains=['not_a_domain'], record=False)


def test_network_error_is_not_recorded(tmp_path):
    def broken(_request):
        raise RuntimeError('connection reset')

    payload = _run(fetcher=broken, domains=['dividend_rights'],
                   store_root=tmp_path, record=True)
    assert payload['summary']['failures'] == 3
    assert payload['recorded'] == []
    assert not (tmp_path / 'meta').exists()


# ----------------------------------------------------------------------
# CLI
# ----------------------------------------------------------------------
def test_cli_check_does_not_need_network(capsys):
    code = main(['--check', '--config', str(CONFIG_PATH)])
    assert code == 0
    out = capsys.readouterr().out
    assert '登记表自检通过' in out
    assert '2 个域 / 6 个源' in out


def test_cli_json_with_domain_filter(capsys, tmp_path):
    code = main([
        '--config', str(CONFIG_PATH), '--domain', 'dividend_rights',
        '--json', '--no-record', '--throttle', '0',
    ], fetcher=_fake_fetch)
    assert code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload['summary']['probed'] == 3
    assert payload['domains'] == ['dividend_rights']


def test_cli_config_error_returns_2(tmp_path, capsys):
    bad = tmp_path / 'bad.json'
    bad.write_text('{"schema_version": 1}', encoding='utf-8')
    assert main(['--check', '--config', str(bad)]) == 2
    assert '登记表错误' in capsys.readouterr().err
