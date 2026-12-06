#!/usr/bin/env python3

"""
策略回测对话框（UI 层只调 usecases，不直接碰 DatabaseManager）
"""

import contextlib

from PySide6.QtCore import QDate
from PySide6.QtGui import QFont
from PySide6.QtWidgets import (
    QComboBox,
    QDateEdit,
    QDialog,
    QGridLayout,
    QGroupBox,
    QHBoxLayout,
    QLabel,
    QLineEdit,
    QProgressBar,
    QPushButton,
    QTextEdit,
    QVBoxLayout,
)

from src.backtest.strategies.mean_reversion_strategy import MeanReversionStrategy
from src.backtest.strategies.multi_factor_strategy import MultiFactorStrategy
from src.backtest.strategies.trend_following_strategy import TrendFollowingStrategy
from src.ui.task_manager import global_task_manager
from src.usecases import run_backtest
from src.utils.logger import logger


def _run_backtest_task(ts_code, start_date, end_date, strategy, initial_capital,
                       task_id=None, signals=None):
    """后台回测任务：在工作线程中执行，不阻塞 UI 事件循环。

    TaskRunner 会以关键字参数注入 ``task_id`` / ``signals``，用于回传进度。
    """
    def _progress(value: int) -> None:
        if signals is not None and task_id is not None:
            signals.progress.emit(task_id, value, 100)

    _progress(5)

    result = run_backtest(
        ts_code=ts_code,
        start_date=start_date,
        end_date=end_date,
        strategy=strategy,
        initial_capital=initial_capital,
    )

    _progress(100)
    return result


class StrategyBacktestDialog(QDialog):
    """策略回测对话框"""

    def __init__(self, parent=None):
        super().__init__(parent)
        self.setWindowTitle("策略回测")
        self.setGeometry(100, 100, 800, 600)
        self.setModal(True)

        # 后台任务 ID 与信号连接：任务执行期间窗口仍可拖动、可重绘
        self._task_id = None
        self._task_handlers = []
        # 最近一次回测结果：导出报告必须使用真实结果，禁止传空 dict
        self._last_result = None

        self.init_ui()

    def init_ui(self) -> None:
        main_layout = QVBoxLayout(self)
        self._build_basic_section(main_layout)
        self._build_param_section(main_layout)
        self._build_result_section(main_layout)
        self._build_button_section(main_layout)

    def _build_basic_section(self, main_layout):
        """构建基本设置分组"""
        basic_group = QGroupBox("基本设置")
        basic_layout = QGridLayout()

        basic_layout.addWidget(QLabel("策略类型:"), 0, 0)
        self.strategy_combo = QComboBox()
        self.strategy_combo.addItems(["趋势跟踪策略", "均值回归策略", "多因子策略"])
        basic_layout.addWidget(self.strategy_combo, 0, 1)

        basic_layout.addWidget(QLabel("股票代码:"), 1, 0)
        self.stock_code_edit = QLineEdit("600519.SH")
        basic_layout.addWidget(self.stock_code_edit, 1, 1)

        basic_layout.addWidget(QLabel("开始日期:"), 2, 0)
        self.start_date_edit = QDateEdit(QDate.currentDate().addYears(-3))
        self.start_date_edit.setCalendarPopup(True)
        basic_layout.addWidget(self.start_date_edit, 2, 1)

        basic_layout.addWidget(QLabel("结束日期:"), 3, 0)
        self.end_date_edit = QDateEdit(QDate.currentDate())
        self.end_date_edit.setCalendarPopup(True)
        basic_layout.addWidget(self.end_date_edit, 3, 1)

        basic_layout.addWidget(QLabel("初始资金:"), 4, 0)
        self.initial_capital_edit = QLineEdit("1000000")
        basic_layout.addWidget(self.initial_capital_edit, 4, 1)

        basic_group.setLayout(basic_layout)
        main_layout.addWidget(basic_group)

    def _build_param_section(self, main_layout):
        """构建策略参数分组"""
        param_group = QGroupBox("策略参数")
        param_layout = QGridLayout()

        param_layout.addWidget(QLabel("短期均线:"), 0, 0)
        self.short_ma_edit = QLineEdit("5")
        param_layout.addWidget(self.short_ma_edit, 0, 1)

        param_layout.addWidget(QLabel("长期均线:"), 1, 0)
        self.long_ma_edit = QLineEdit("20")
        param_layout.addWidget(self.long_ma_edit, 1, 1)

        param_layout.addWidget(QLabel("RSI周期:"), 2, 0)
        self.rsi_period_edit = QLineEdit("14")
        param_layout.addWidget(self.rsi_period_edit, 2, 1)

        param_layout.addWidget(QLabel("RSI超买阈值:"), 3, 0)
        self.rsi_overbought_edit = QLineEdit("70")
        param_layout.addWidget(self.rsi_overbought_edit, 3, 1)

        param_layout.addWidget(QLabel("RSI超卖阈值:"), 4, 0)
        self.rsi_oversold_edit = QLineEdit("30")
        param_layout.addWidget(self.rsi_oversold_edit, 4, 1)

        param_group.setLayout(param_layout)
        main_layout.addWidget(param_group)

    def _build_result_section(self, main_layout):
        """构建回测结果分组"""
        result_group = QGroupBox("回测结果")
        result_layout = QVBoxLayout()

        self.result_text = QTextEdit()
        self.result_text.setReadOnly(True)
        self.result_text.setFont(QFont("Courier New", 10))
        result_layout.addWidget(self.result_text)

        self.progress_bar = QProgressBar()
        self.progress_bar.setVisible(False)
        result_layout.addWidget(self.progress_bar)

        result_group.setLayout(result_layout)
        main_layout.addWidget(result_group, 1)

    def _build_button_section(self, main_layout):
        """构建底部按钮布局"""
        button_layout = QHBoxLayout()

        self.run_button = QPushButton("开始回测")
        self.run_button.clicked.connect(self.run_backtest)
        button_layout.addWidget(self.run_button)

        self.export_button = QPushButton("导出报告")
        self.export_button.clicked.connect(self.export_report)
        self.export_button.setEnabled(False)
        button_layout.addWidget(self.export_button)

        self.close_button = QPushButton("关闭")
        self.close_button.clicked.connect(self.close)
        button_layout.addWidget(self.close_button)

        main_layout.addLayout(button_layout)

    def run_backtest(self) -> None:
        """启动策略回测：参数校验后下沉到 global_task_manager 后台执行。

        UI 线程只做参数组装与信号连接，长区间回测期间事件循环不被阻塞，
        窗口可拖动、进度条随任务信号更新。
        """
        if self._task_id is not None:
            logger.info("回测任务仍在执行，忽略重复触发")
            return

        try:
            spec = self._collect_backtest_spec()
        except ValueError as e:
            logger.error(f"回测参数无效: {e}")
            self.result_text.setText(f"回测参数无效: {e}")
            return

        self.run_button.setEnabled(False)
        self.export_button.setEnabled(False)
        self.progress_bar.setVisible(True)
        self.progress_bar.setRange(0, 100)
        self.progress_bar.setValue(0)
        self.result_text.setText("回测执行中...")

        self._task_id = global_task_manager.create_task(
            f"策略回测: {spec['stock_code']}",
            _run_backtest_task,
            (spec['stock_code'], spec['start_date'], spec['end_date'],
             spec['strategy'], spec['initial_capital']),
            timeout_seconds=None,   # 长区间回测不受 60s 默认超时限制
        )
        self._connect_task_signals(spec)

    def _collect_backtest_spec(self) -> dict:
        """从界面读取并校验参数，构造后台任务所需的最小配置。"""
        strategy_type = self.strategy_combo.currentText()
        stock_code = self.stock_code_edit.text().strip()
        if not stock_code:
            raise ValueError("股票代码不能为空")

        start_date = self.start_date_edit.date().toString("yyyy-MM-dd")
        end_date = self.end_date_edit.date().toString("yyyy-MM-dd")
        if start_date > end_date:
            raise ValueError("开始日期不能晚于结束日期")

        initial_capital = float(self.initial_capital_edit.text())
        if initial_capital <= 0:
            raise ValueError("初始资金必须大于 0")

        short_ma = int(self.short_ma_edit.text())
        long_ma = int(self.long_ma_edit.text())
        rsi_period = int(self.rsi_period_edit.text())
        rsi_overbought = float(self.rsi_overbought_edit.text())
        rsi_oversold = float(self.rsi_oversold_edit.text())

        strategy_map = {
            "趋势跟踪策略": TrendFollowingStrategy,
            "均值回归策略": MeanReversionStrategy,
            "多因子策略": MultiFactorStrategy,
        }
        strategy_cls = strategy_map.get(strategy_type, TrendFollowingStrategy)
        strategy = strategy_cls()
        if strategy_type == "趋势跟踪策略":
            strategy.params['short_window'] = short_ma
            strategy.params['long_window'] = long_ma
        elif strategy_type == "均值回归策略":
            strategy.params['rsi_period'] = rsi_period
            strategy.params['overbought'] = rsi_overbought
            strategy.params['oversold'] = rsi_oversold

        return {
            'strategy_type': strategy_type,
            'stock_code': stock_code,
            'start_date': start_date,
            'end_date': end_date,
            'initial_capital': initial_capital,
            'strategy': strategy,
        }

    def _connect_task_signals(self, spec: dict):
        """连接全局任务信号，按 task_id 过滤，避免串扰其他后台任务。"""
        def on_progress(task_id, current, total):
            if task_id != self._task_id:
                return
            self.progress_bar.setRange(0, max(total, 1))
            self.progress_bar.setValue(current)

        def on_completed(task_id, result):
            if task_id != self._task_id:
                return
            self.display_result(self._show_result(result, spec))
            self.export_button.setEnabled(True)

        def on_error(task_id, error_message):
            if task_id != self._task_id:
                return
            self.result_text.setText(f"回测失败: {error_message}")

        def on_finished(task_id):
            if task_id != self._task_id:
                return
            self._disconnect_task_signals()
            self._task_id = None
            self.run_button.setEnabled(True)
            self.progress_bar.setVisible(False)
            self.progress_bar.setValue(0)

        self._task_handlers = [
            (global_task_manager.task_progress, on_progress),
            (global_task_manager.task_completed, on_completed),
            (global_task_manager.task_error, on_error),
            (global_task_manager.task_finished, on_finished),
        ]
        for signal, handler in self._task_handlers:
            signal.connect(handler)

    def _disconnect_task_signals(self) -> None:
        """断开本次任务的信号连接，避免回调累积。"""
        for signal, handler in self._task_handlers:
            with contextlib.suppress(RuntimeError, TypeError):
                signal.disconnect(handler)
        self._task_handlers = []

    @staticmethod
    def _show_result(result, spec: dict):
        """把用例返回值补齐 UI 展示字段后交给结果面板。"""
        if result:
            result['strategy_type'] = spec['strategy_type']
            result['stock_code'] = spec['stock_code']
            result['start_date'] = spec['start_date']
            result['end_date'] = spec['end_date']
            performance = result.get('performance', {})
            result.setdefault('annual_return', performance.get('annual_return', 0))
            result.setdefault('sharpe_ratio', performance.get('sharpe_ratio', 0))
            result.setdefault('max_drawdown', performance.get('max_drawdown', 0))
            result.setdefault('trade_count', len(result.get('trades', [])) // 2)
            result.setdefault('win_rate', performance.get('winning_rate', 0))
            result.setdefault('final_capital', result.get('final_equity', 0))
        return result

    def display_result(self, result):
        if not result:
            self.result_text.setText("回测结果为空")
            return

        self._last_result = result

        text = "回测结果:\n"
        text += "-" * 50 + "\n"
        text += f"策略类型: {result.get('strategy_type', '未知')}\n"
        text += f"股票代码: {result.get('stock_code', '未知')}\n"
        text += f"回测周期: {result.get('start_date', '未知')} 至 {result.get('end_date', '未知')}\n"
        text += f"初始资金: {result.get('initial_capital', 0):,.2f} 元\n"
        text += f"最终资金: {result.get('final_capital', 0):,.2f} 元\n"
        text += f"总收益率: {result.get('total_return', 0):.2f}%\n"
        text += f"年化收益率: {result.get('annual_return', 0):.2f}%\n"
        text += f"夏普比率: {result.get('sharpe_ratio', 0):.2f}\n"
        text += f"最大回撤: {result.get('max_drawdown', 0):.2f}%\n"
        text += f"交易次数: {result.get('trade_count', 0)}\n"
        text += f"胜率: {result.get('win_rate', 0):.2f}%\n"
        text += "-" * 50 + "\n"

        # 风控摘要
        risk_summary = result.get('risk_summary')
        if risk_summary:
            text += f"\n【风控层】规则: {', '.join(risk_summary['rules'])}\n"
            text += f"       拒单 {risk_summary['total_rejected']} 笔\n"
            for line in risk_summary['reject_detail'][:5]:
                text += f"       {line}\n"
            if risk_summary['total_rejected'] > 5:
                text += f"       ... 还有 {risk_summary['total_rejected'] - 5} 笔\n"

        # 数据滞后告警：列存落后源端时仍出结果，但必须让用户看到
        stale_data = (result.get('data_quality') or {}).get('stale_data') or []
        if stale_data:
            text += "\n【数据滞后】以下标的的本地列存落后于源端，结果基于滞后数据:\n"
            for item in stale_data[:5]:
                text += (f"       {item.get('ts_code', '')} 列存至 "
                         f"{item.get('local_last_trade_date', '')}，源端至 "
                         f"{item.get('source_last_trade_date', '')}，"
                         f"落后 {item.get('lag_days', 0)} 天\n")
            if len(stale_data) > 5:
                text += f"       ... 还有 {len(stale_data) - 5} 只\n"

        self.result_text.setText(text)

    def export_report(self) -> None:
        if not self._last_result:
            self.result_text.append("\n暂无回测结果，请先执行回测再导出报告")
            return
        try:
            from src.quant.reports.report_generator import ReportGenerator
            report_generator = ReportGenerator()
            report_generator.generate_backtest_report(self._last_result)
            self.result_text.append("\n报告导出成功！")
        except Exception as e:  # noqa: BLE001
            logger.error(f"导出报告失败: {e}")
            self.result_text.append(f"\n导出报告失败: {str(e)}")
