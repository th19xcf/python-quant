"""数据地图覆盖度自检：磁盘 0 张 parquet 时必须判未达标，不能按 100% 判达标。"""

from __future__ import annotations

from tools import build_data_map as bdm


def test_zero_parquet_is_not_fully_covered() -> None:
    md = bdm._render_md([], {}, 0, 0, 'fingerprint')
    assert '0.0%' in md
    assert '未达标' in md
    assert '100.0%' not in md
