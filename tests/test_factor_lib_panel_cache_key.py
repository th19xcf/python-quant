"""面板缓存键回归：同尺寸不同 universe 不得命中同一份缓存。"""

from src.quant.factor_lib.data import PanelRequest, panel_cache_name


def _request() -> PanelRequest:
    return PanelRequest(start='2024-01-01', end='2024-12-31')


def test_same_size_different_universe_get_distinct_cache_names():
    universe_a = ['000001.SZ', '000002.SZ']
    universe_b = ['600000.SH', '600519.SH']
    assert len(universe_a) == len(universe_b)

    name_a = panel_cache_name(universe_a, _request(), '123', '')
    name_b = panel_cache_name(universe_b, _request(), '123', '')

    assert name_a != name_b
    # 保留尺寸便于人工排查，但尺寸不再是唯一区分项
    assert name_a.startswith('panel_2_')
    assert name_b.startswith('panel_2_')


def test_same_universe_is_stable_across_calls():
    universe = ['000001.SZ', '000002.SZ']
    assert panel_cache_name(universe, _request(), '123', '') == panel_cache_name(
        list(universe), _request(), '123', ''
    )


def test_universe_order_changes_cache_name():
    """顺序不同视为不同输入：宁可多算一次，也不复用到排序不同的面板。"""
    forward = ['000001.SZ', '000002.SZ']
    backward = list(reversed(forward))
    assert panel_cache_name(forward, _request(), '123', '') != panel_cache_name(
        backward, _request(), '123', ''
    )


def test_cache_name_still_varies_with_range_and_calendar():
    universe = ['000001.SZ']
    base = panel_cache_name(universe, _request(), '123', '')
    other_range = panel_cache_name(
        universe, PanelRequest(start='2024-01-01', end='2024-06-30'), '123', ''
    )
    other_calendar = panel_cache_name(universe, _request(), '123', '_cal_all')

    assert base != other_range
    assert base != other_calendar
    assert other_range.endswith('.parquet')
