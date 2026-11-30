"""ST 状态优先级：逐日名称证据必须压过「公告摘帽缺失」的开区间。"""

from datetime import date

import polars as pl

from tools.build_st_daily import EVIDENCE_SCHEMA, _status_frame


def test_non_st_name_overrides_open_interval():
    pairs = pl.DataFrame({'ts_code': ['600745.SH'],
                          'trade_date': [date(2011, 1, 4)]})
    name_ev = pl.DataFrame([{
        'ts_code': '600745.SH', 'name': '中茵股份',
        'start_date': date(2009, 4, 22), 'end_date': date(2017, 8, 8),
        'ann_date': date(2009, 4, 21), 'flag': None,
        'source': 'tushare_namechange',
    }], schema=EVIDENCE_SCHEMA, strict=False)
    off_ev = pl.DataFrame([{
        'ts_code': '600745.SH', 'name': None,
        'start_date': date(2006, 4, 28), 'end_date': None,
        'ann_date': None, 'flag': 'st', 'source': 'cninfo_notice',
    }], schema=EVIDENCE_SCHEMA, strict=False)

    result = _status_frame(pairs, name_ev, off_ev)
    assert result['status'][0] == 'non_st'
    assert result['source'][0] == 'tushare_namechange'
