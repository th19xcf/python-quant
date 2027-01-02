"""多源取数尝试记录（纯数据类）。

从 ``src/data/managers/data_fetcher.py`` 原样搬出：无 IO、无网络、无缓存、
无全局可变状态；``data_fetcher.py`` 保留门面再导出，旧 import 路径不变。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import List


@dataclass
class _SourceAttempts:
    """单次取数的源尝试记录。

    用于把「全部数据源都故障」与「数据源正常但没有该标的数据」分开：
    后者返回空 DataFrame（业务流程据此提示"无数据"），前者抛结构化异常，
    避免数据源整体不可用时被静默当成"没有数据"。
    """

    attempted: int = 0
    failed: List[str] = field(default_factory=list)
    # 尝试过的源序列（含成功源），用于事后追溯本次命中的是哪个源
    tried: List[str] = field(default_factory=list)
    # 各源失败原因（源名 -> 原因）；空结果不算故障，不登记原因
    reasons: dict[str, str] = field(default_factory=dict)

    def record(self, source_name: str, failed: bool,
               reason: str | None = None) -> None:
        self.attempted += 1
        self.tried.append(source_name)
        if failed:
            self.failed.append(source_name)
            if reason:
                self.reasons[source_name] = reason

    @property
    def all_failed(self) -> bool:
        """全部尝试过的源都报错（而非返回空结果）"""
        return self.attempted > 0 and len(self.failed) == self.attempted
