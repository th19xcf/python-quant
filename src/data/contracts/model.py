"""数据集契约的数据模型：契约违规异常、表级契约与语义规则（纯数据，无 IO）。

门面：``src.data.dataset_contracts`` 按名再导出本模块全部符号，旧 import 路径不变。
"""

from __future__ import annotations

from dataclasses import dataclass

__all__ = ["ContractViolation", "DatasetContract", "SemanticRule"]

class ContractViolation(ValueError):
    """写入或体检发现数据不符合契约。"""


@dataclass(frozen=True)
class DatasetContract:
    """一份数据集契约。"""

    key: str
    label: str
    #: 展示用分类（行情 / ST / 涨跌停 / 两融 / 估值 / 财务）
    category: str
    #: 相对列存根的 glob（分片表用通配，单文件表用精确路径）
    pattern: str
    #: 权威日期列名（体检与新鲜度都用它，不再在各处硬编码 date/trade_date）
    date_column: str
    #: 必需列；``strict=True`` 时即完整列序
    columns: tuple[str, ...]
    #: 列名 -> polars dtype 字符串（只校验声明了的列）
    dtypes: dict[str, str]
    #: ``shard``（一标的一文件）/ ``monthly``（按月分区）/ ``single``（单文件）
    partition: str
    #: 必须非空的列（空值率门禁，>0 即异常）
    non_nullable: tuple[str, ...]
    #: 允许的日历日滞后上限；按 :data:`LAG_TIERS` 分档取值
    #: （daily 5 / weekly 10 / monthly 35 / quarterly 200），None 表示不做新鲜度判定
    max_lag_days: int | None
    #: True 表示列集合/列序/dtype 全等（行情分片），False 表示只校验必需列
    strict: bool = False
    #: 目录级 manifest（相对根）；用于体检时对账「登记值 vs 磁盘实测」
    manifest: str | None = None
    #: manifest 内条目前缀（``files[].path`` 以它开头的条目计入本数据集）
    manifest_prefix: str | None = None
    #: 备注（写清口径，避免同名不同义）
    note: str = ''
    #: 允许的额外列（写入时显式放行）
    allow_extra_columns: bool = False
    #: 数据更新频率（daily / weekly / monthly / quarterly），决定 ``max_lag_days``
    #: 取哪一档：daily=5、weekly=10、monthly=35、quarterly=200；未知频率按 daily
    update_frequency: str = 'daily'
    #: 列 -> 单位（元/千元/万元/亿元/手/股/倍/%）；None 表示**未声明**，不得当作已声明
    units: dict[str, str] | None = None
    #: 列 -> 允许空值比例上限；None 表示未声明
    max_null_ratio: dict[str, float] | None = None
    #: 列 -> 年份分段空值上限（优先于 max_null_ratio）；None 表示未声明
    null_ratio_segments: dict[str, dict[str, float]] | None = None
    #: 无法从数据判定单位的列（unit=unknown），不得猜；需人工确认
    unit_unknown: tuple[str, ...] = ()
    #: 列 -> 分段语义注记（同一列跨披露断点含义/单位变化时使用）；None 表示未声明
    column_notes: dict[str, str] | None = None
    #: 未结束区间使用的哨兵值；None 表示未声明（NULL 不自动等同哨兵）
    open_ended_sentinel: str | None = None
    #: 是否可用作回测输入（PIT 语义）；None 表示未声明
    pit_usable: bool | None = None
    #: 新鲜度判定基准：``max_date``（默认，取日期列最大值）或
    #: ``manifest_generated_at``（取目录级 manifest 的生成时间）。后者用于只登记
    #: 例外、日期最大值不随普通交易日前进的表（如 session_ledger）。
    freshness_source: str = 'max_date'
    #: 新鲜度判定规则：``lag_days``（默认，按 ``max_date`` 距观察日的自然日差）
    #: 或 ``month_end``（按月生成，比较是否覆盖「应到月末」而非日历日差；
    #: 月末未到不报，缺一整月才报）。
    freshness_rule: str = 'lag_days'


@dataclass(frozen=True)
class SemanticRule:
    """一张表的语义契约（与 :class:`DatasetContract` 按 ``table_key`` 关联）。"""

    key: str
    label: str
    pattern: str
    date_column: str
    units: dict[str, str]
    max_null_ratio: dict[str, float]
    update_frequency: str
    pit_usable: bool
    primary_key: tuple[str, ...]
    #: 未结束区间的哨兵值；None 表示本表无区间语义或未声明
    open_ended_sentinel: str | None = None
    #: 关联的 DatasetContract.key；None 表示仅登记语义、表契约待补
    table_key: str | None = None
    declared: bool = True
    #: 列 -> 年份分段空值上限（如 pb：<=2017 / 2018-2025 / >=2026），优先于 max_null_ratio
    null_ratio_segments: dict[str, dict[str, float]] | None = None
    #: 无法从数据判定单位的列（unit=unknown），需人工确认
    unit_unknown: tuple[str, ...] = ()
    #: 列 -> 分段语义注记（跨披露断点口径变化时使用，与 units 互补）；None 表示未声明
    column_notes: dict[str, str] | None = None
