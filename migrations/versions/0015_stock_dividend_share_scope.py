"""stock_dividend 增加结构化送转口径列 share_div_scope / share_div_basis / share_div_effective

Revision ID: 0015_stock_dividend_share_scope
Revises: 0014_stock_dividend_fix_columns
Create Date: 2026-12-11

背景（TD-B-23）：裸 ``share_div`` 只是名义比例，表达不了「按谁的股本算、谁真正
受让」。000536.SZ 2014-09-25「除控股股东外每 10 股转增 4.5 股」在原始层是
``share_div=0.45``，总股本口径只有 0.11222；000972.SZ 2026-12-14 重整转增原股东
不获分配。下游直接读裸 ``share_div`` 会把复权与股本推算放大数倍。

本迁移只做 ALTER TABLE ADD COLUMN（可空、无默认值），不改写、不删除任何既有行；
既有行的新列由本地快照回填（collect / 迁移脚本统一走
``src.data.dividend_effective.normalize_share_div_fields``）。
幂等：列已存在则跳过；lock_wait_timeout 超时报错退出。

downgrade 仅删除本迁移新增的三列。
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = '0015_stock_dividend_share_scope'
down_revision: str | None = '0014_stock_dividend_fix_columns'
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE = 'stock_dividend'
_COLUMNS = (
    ('share_div_scope', 'VARCHAR(20)', '送转受让范围：all_holders/partial_holders/none'),
    ('share_div_basis', 'VARCHAR(20)', '名义送转比例的股本基准：total_shares/holder_holdings'),
    ('share_div_effective', 'DOUBLE', '总股本口径有效每股送转(股)，派生因子唯一输入'),
)


def _set_lock_timeouts() -> None:
    op.execute('SET SESSION lock_wait_timeout = 60')
    op.execute('SET SESSION innodb_lock_wait_timeout = 60')


def _existing_columns(table: str) -> set[str]:
    bind = op.get_bind()
    rows = bind.execute(sa.text(
        'SELECT COLUMN_NAME FROM information_schema.COLUMNS '
        'WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = :table'
    ), {'table': table}).all()
    return {str(r[0]) for r in rows}


def upgrade() -> None:
    existing = _existing_columns(_TABLE)
    for name, dtype, comment in _COLUMNS:
        if name in existing:
            continue
        _set_lock_timeouts()
        op.execute(
            f'ALTER TABLE `{_TABLE}` ADD COLUMN `{name}` {dtype} NULL '
            f"COMMENT '{comment}'"
        )


def downgrade() -> None:
    existing = _existing_columns(_TABLE)
    for name, _, _ in _COLUMNS:
        if name not in existing:
            continue
        _set_lock_timeouts()
        op.execute(f'ALTER TABLE `{_TABLE}` DROP COLUMN `{name}`')
