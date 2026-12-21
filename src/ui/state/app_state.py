"""跨页选中状态的唯一来源（纯 Python，不依赖 Qt）。

窗口层与技术分析页、收益归因页、后续回测页之间只通过本模块读写
「当前标的 / 基准 / 数据基准日 / 回测草稿」，避免每个页面各存一份、
切换页签就丢。订阅方按事件名只刷新自己关心的区域。

禁止在此模块引入 Qt：单测需要在没有 Qt 运行库的离线环境验证状态流转。
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import Any, Callable

#: ``set_stock(nav_context=UNSET)`` 的默认值：保持现有板块导航上下文不变。
UNSET: Any = object()

EVENT_ALL = 'all'
EVENT_STOCK = 'stock'
EVENT_BENCHMARK = 'benchmark'
EVENT_DATA_BASIS = 'data_basis'
EVENT_DRAFT = 'draft'

#: 默认基准（与收益归因页下拉首项一致）
DEFAULT_BENCHMARK = 'equal_all'


@dataclass(frozen=True)
class StockRef:
    """当前标的：代码 + 名称 + 来源入口（source 只用于诊断，不参与判定）。"""

    code: str
    name: str = ''
    source: str = ''

    def label(self) -> str:
        return f'{self.name}({self.code})' if self.name else self.code


@dataclass(frozen=True)
class DataBasis:
    """本地数据基准：最新可用日期 + 版本标识（缺版本时写 unknown，不估算）。"""

    as_of: str
    version: str = 'unknown'


class AppState:
    """进程内单例状态；写入一律走 ``set_*``，读只走只读属性。"""

    def __init__(self) -> None:
        self._stock: StockRef | None = None
        self._nav_context: Any = None
        self._benchmark: str = DEFAULT_BENCHMARK
        self._data_basis: DataBasis | None = None
        self._draft: dict[str, Any] | None = None
        self._listeners: list[Callable[[str], None]] = []

    # ------------------------------------------------------------ 订阅
    def subscribe(self, listener: Callable[[str], None]) -> Callable[[], None]:
        """注册事件回调，返回取消订阅函数（幂等）。"""
        if listener not in self._listeners:
            self._listeners.append(listener)

        def _unsubscribe() -> None:
            self.unsubscribe(listener)

        return _unsubscribe

    def unsubscribe(self, listener: Callable[[str], None]) -> None:
        try:
            self._listeners.remove(listener)
        except ValueError:
            pass

    def _emit(self, event: str) -> None:
        for listener in tuple(self._listeners):
            try:
                listener(event)
            except RuntimeError:
                # 宿主控件已销毁（Qt 包装对象失效）：摘掉该订阅，不影响其它订阅方
                self.unsubscribe(listener)

    # ------------------------------------------------------------ 读
    @property
    def stock(self) -> StockRef | None:
        return self._stock

    @property
    def nav_context(self) -> Any:
        """板块成分导航上下文（不透明对象，由主窗口解释），None 表示默认列表。"""
        return self._nav_context

    @property
    def benchmark(self) -> str:
        return self._benchmark

    @property
    def data_basis(self) -> DataBasis | None:
        return self._data_basis

    @property
    def backtest_draft(self) -> dict[str, Any] | None:
        return None if self._draft is None else dict(self._draft)

    # ------------------------------------------------------------ 写
    def set_stock(self, code: str, name: str = '', *,
                  nav_context: Any = UNSET, source: str = '') -> None:
        """设置当前标的；``nav_context`` 不传表示保持原上下文，传 None 表示清空。"""
        code = str(code or '').strip()
        if not code:
            self.clear_stock()
            return
        self._stock = StockRef(code, str(name or '').strip(), str(source or ''))
        if nav_context is not UNSET:
            self._nav_context = nav_context
        self._emit(EVENT_STOCK)

    def clear_stock(self) -> None:
        if self._stock is None and self._nav_context is None:
            return
        self._stock = None
        self._nav_context = None
        self._emit(EVENT_STOCK)

    def set_benchmark(self, code: str) -> None:
        code = str(code or '').strip() or DEFAULT_BENCHMARK
        if code == self._benchmark:
            return
        self._benchmark = code
        self._emit(EVENT_BENCHMARK)

    def set_data_basis(self, as_of: date | str | None, version: str = 'unknown') -> None:
        """记录本地数据基准日；空值直接忽略（不把「读不到」写成旧值）。"""
        if isinstance(as_of, date):
            text = as_of.isoformat()
        else:
            text = str(as_of or '').strip()
        if not text:
            return
        basis = DataBasis(text, str(version or 'unknown'))
        if basis == self._data_basis:
            return
        self._data_basis = basis
        self._emit(EVENT_DATA_BASIS)

    def set_backtest_draft(self, draft: dict[str, Any] | None) -> None:
        """写回测草稿（P0 只记录，不建页、不触发运行）。"""
        self._draft = None if draft is None else dict(draft)
        self._emit(EVENT_DRAFT)

    def reset(self) -> None:
        """清空全部状态（测试与重开窗口用），订阅关系保留。"""
        self._stock = None
        self._nav_context = None
        self._benchmark = DEFAULT_BENCHMARK
        self._data_basis = None
        self._draft = None
        self._emit(EVENT_ALL)


#: 进程内唯一实例；窗口与页面只引用它，不各自 new
app_state = AppState()
