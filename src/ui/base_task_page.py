"""后台任务页生命周期基类：把各页面重复的信号连接与任务状态收敛到一处。

页面只需要提供「任务入口」与「结果渲染」两类差异，模板方法统一处理
`busy` 切换、`token` 递增、全局任务信号过滤、完成/错误回调与按钮复原，
避免每个页面各写一遍并在后续改动中产生行为分叉。
"""

from __future__ import annotations

from typing import Any

from PySide6.QtWidgets import QLabel, QPushButton, QWidget


class BaseTaskPage(QWidget):
    """任务页模板基类。

    子类必须提供:

    - ``refresh_button`` / ``status_label``：由 ``_build_ui`` 创建；
    - :meth:`_task_title` / :meth:`_fetch_callable` / :meth:`_task_kwargs`：
      描述一次后台任务；
    - :meth:`render_state`：把后台返回的状态灌入页面。

    其余生命周期方法（``_connect_task_signals`` / ``load_async`` /
    ``_on_task_completed`` / ``_on_task_error`` / ``_finish_busy``）由本类统一
    实现，页面不得再各自重写。
    """

    refresh_button: QPushButton
    status_label: QLabel

    def __init__(self, parent: QWidget | None = None) -> None:
        super().__init__(parent)
        self._token = 0
        self._busy = False
        self._task_id: str | None = None
        self._task_manager: Any = None

    # ------------------------------------------------------------ 子类钩子
    def _task_title(self, token: int) -> str:
        raise NotImplementedError

    def _fetch_callable(self) -> Any:
        raise NotImplementedError

    def _task_kwargs(self, token: int, refresh: bool) -> dict[str, Any]:
        raise NotImplementedError

    def _task_timeout_seconds(self) -> float | None:
        return None

    def _loading_text(self) -> str:
        return '正在计算…'

    def _busy_button_text(self) -> str:
        return '计算中…'

    def _idle_button_text(self) -> str:
        return '重新计算'

    def _empty_result_text(self) -> str:
        return '未返回结果'

    def _error_text(self, error_message: str) -> str:
        return f'计算失败：{error_message}'

    def _render_result(self, state: Any, result: Any) -> None:
        """完成回调里渲染结果；需要附带缓存说明等页面差异可重写。"""
        self.render_state(state)

    def render_state(self, state: Any) -> None:
        raise NotImplementedError

    # -------------------------------------------------------------- loading
    def _connect_task_signals(self) -> None:
        from src.ui.task_manager import global_task_manager

        self._task_manager = global_task_manager
        global_task_manager.task_completed.connect(self._on_task_completed)
        global_task_manager.task_error.connect(self._on_task_error)

    def load_async(self, refresh: bool = False) -> None:
        """首次打开或点击重新计算时触发后台任务；``refresh`` 强制绕过缓存。"""
        if self._busy:
            return
        self._busy = True
        self._token += 1
        self.refresh_button.setEnabled(False)
        self.refresh_button.setText(self._busy_button_text())
        self.status_label.setText(self._loading_text())
        self._task_id = self._task_manager.create_task(
            self._task_title(self._token),
            self._fetch_callable(),
            kwargs=self._task_kwargs(self._token, refresh),
            timeout_seconds=self._task_timeout_seconds(),
        )

    def _on_task_completed(self, task_id: str, result: Any) -> None:
        if task_id != self._task_id:
            return
        self._finish_busy()
        state = result.get('state') if isinstance(result, dict) else None
        if state is None:
            self.status_label.setText(self._empty_result_text())
            return
        self._render_result(state, result)

    def _on_task_error(self, task_id: str, error_message: str) -> None:
        if task_id != self._task_id:
            return
        self._finish_busy()
        self.status_label.setText(self._error_text(error_message))

    def _finish_busy(self) -> None:
        self._busy = False
        self.refresh_button.setEnabled(True)
        self.refresh_button.setText(self._idle_button_text())
