#!/usr/bin/env python3

"""指数数据控制器：指数行情表格加载与单只指数K线展示。"""

from PySide6.QtWidgets import QAbstractItemView

from src.ui.task_manager import global_task_manager
from src.utils.logger import logger


class IndexDataController:
    """指数列表加载与指数K线异步加载。"""

    def __init__(self, window):
        self.window = window

    def _get_index_data_from_tdx(self, market_filter=None, category_filter=None):
        """
        从通达信数据文件获取指数数据

        Args:
            market_filter: 市场过滤，'sh'表示沪市，'sz'表示深市，None表示全部

        Returns:
            list: 指数数据列表
        """
        index_data = []
        for quote in self.window.index_service.list_index_quotes(market_filter, category_filter):
            index_data.append([
                quote['date'], quote['ts_code'], quote['name'],
                f"{quote['pct_chg']:.2f}", f"{quote['close']:.2f}", f"{quote['change']:.2f}",
                f"{quote['volume']:,}", f"{quote['amount']:,}", f"{quote['open']:.2f}",
                f"{quote['high']:.2f}", f"{quote['low']:.2f}", f"{quote['preclose']:.2f}",
                f"{quote['amplitude']:.2f}%"
            ])
        return index_data

    def _on_index_impl(self) -> None:
        """
        Click on HS/Joint index, load from TDX and update table
        获取沪深京指数数据（包括沪市和深市指数）
        """
        self.window._load_index_data(market='all', title='沪深京指数')

    def _on_sh_index_impl(self) -> None:
        """
        显示沪市指数
        """
        self.window._load_index_data(market='sh', title='沪市指数')

    def _on_sz_index_impl(self) -> None:
        """
        显示深市指数
        """
        self.window._load_index_data(market='sz', title='深市指数')

    def _on_bj_index_impl(self) -> None:
        """
        显示京市指数（北交所）
        """
        self.window._load_index_data(market='bj', title='京市指数')

    def _load_index_task(self, market, title, category_filter, task_id=None, signals=None):
        """后台任务函数"""
        try:
            index_data = self.window._get_index_data_from_tdx(
                market_filter=market if market != 'all' else None,
                category_filter=category_filter,
            )
            return {"success": True, "index_data": index_data, "title": title}
        except (OSError, RuntimeError, ValueError) as e:
            logger.exception(f"Failed to fetch index data: {e}")
            return {"success": False, "message": f"获取指数数据失败: {str(e)}"}

    def _load_index_data(self, market='all', title='指数', category_filter=None):
        """
        加载指数数据并显示在表格中

        Args:
            market: 'all'表示全部，'sh'表示沪市，'sz'表示深市
            title: 显示标题
        """
        # 启动后台任务
        logger.info(f"启动获取{title}数据任务")
        self.window.statusBar().showMessage(f"加载{title}数据...", 0)

        # 显示进度条
        if hasattr(self.window, 'progress_bar'):
            self.window.market_progress_bar.setVisible(True)
            self.window.market_progress_bar.setValue(0)

        # 创建任务
        task_id = global_task_manager.create_task(
            f"获取{title}数据",
            self._load_index_task,
            (market, title, category_filter)
        )

        # 连接任务信号
        def on_task_progress(progress_task_id, current, total):
            if progress_task_id != task_id:
                return
            if hasattr(self.window, 'progress_bar'):
                self.window.market_progress_bar.setValue(current)

        def on_task_completed(completed_task_id, result):
            # task_completed 是全局信号，其他任务完成时也会触发，必须先按 task_id 过滤
            if completed_task_id != task_id:
                return

            # 断开信号连接，避免影响其他任务
            try:
                global_task_manager.task_progress.disconnect(on_task_progress)
                global_task_manager.task_completed.disconnect(on_task_completed)
                global_task_manager.task_error.disconnect(on_task_error)
            except RuntimeError as exc:
                logger.debug(f"大盘板块任务成功回调断开信号失败（未连接或已销毁）: {type(exc).__name__}: {exc}")

            if not isinstance(result, dict) or "success" not in result:
                logger.error(
                    f"获取{title}数据任务返回结果缺少 success 字段: "
                    f"task_id={completed_task_id}, result_type={type(result).__name__}, result={result!r}"
                )
                self.window._clear_market_table_display()
                self.window.statusBar().showMessage("获取指数数据失败: 任务返回结果格式异常（缺少 success 字段）", 5000)
            elif result["success"]:
                # 更新表格
                self._render_index_result(result)
            else:
                message = result.get("message") or "获取指数数据失败（任务未返回原因）"
                logger.error(message)
                self.window._clear_market_table_display()
                self.window.statusBar().showMessage(message, 5000)

            # 隐藏进度条
            if hasattr(self.window, 'progress_bar'):
                self.window.market_progress_bar.setVisible(False)

        def on_task_error(error_task_id, error_message):
            if error_task_id != task_id:
                return

            # 断开信号连接，避免影响其他任务
            try:
                global_task_manager.task_progress.disconnect(on_task_progress)
                global_task_manager.task_completed.disconnect(on_task_completed)
                global_task_manager.task_error.disconnect(on_task_error)
            except RuntimeError as exc:
                logger.debug(f"大盘任务失败收尾断开信号失败（未连接或已销毁）: {type(exc).__name__}: {exc}")

            self.window._clear_market_table_display()
            self.window.statusBar().showMessage(f"Error: {error_message}", 5000)
            if hasattr(self.window, 'progress_bar'):
                self.window.market_progress_bar.setVisible(False)

        # 连接信号
        global_task_manager.task_progress.connect(on_task_progress)
        global_task_manager.task_completed.connect(on_task_completed)
        global_task_manager.task_error.connect(on_task_error)

    def _render_index_result(self, result):
        """把指数行情结果渲染到行情表格。"""
        index_data = result.get("index_data") if isinstance(result, dict) else None
        title = result.get("title") if isinstance(result, dict) else None
        if not isinstance(index_data, (list, tuple)) or title is None:
            logger.error(
                f"指数行情结果缺少必要字段或类型非法: index_data_type={type(index_data).__name__}, "
                f"title={title!r}, result_type={type(result).__name__}, result={result!r}"
            )
            self.window.statusBar().showMessage("显示指数数据失败: 任务返回结果缺少必要字段", 5000)
            return

        window = self.window
        window.stock_table.setSortingEnabled(False)
        window.stock_table.setRowCount(0)

        headers = ["日期", "代码", "名称", "涨跌幅", "现价", "涨跌额", "总量", "成交额", "开盘价", "最高价", "最低价", "昨收价", "振幅%"]
        window.stock_table.setColumnCount(len(headers))
        window.stock_table.setHorizontalHeaderLabels(headers)

        for row_index, data_row in enumerate(index_data):
            if not isinstance(data_row, (list, tuple)) or len(data_row) < 11:
                code = data_row[1] if isinstance(data_row, (list, tuple)) and len(data_row) > 1 else "<未知>"
                name = data_row[2] if isinstance(data_row, (list, tuple)) and len(data_row) > 2 else "<未知>"
                field_count = len(data_row) if isinstance(data_row, (list, tuple)) else "非序列"
                logger.warning(
                    f"跳过字段不足的指数行情行: 行号={row_index}, 标的={name}({code}), 字段数={field_count}"
                )
                continue
            window._add_table_row(data_row)

        if hasattr(window, 'table_interaction_manager'):
            window.table_interaction_manager.restore_sort_state()
        window.stock_table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
        window.statusBar().showMessage(f"已加载 {window.stock_table.rowCount()} 个{title}", 3000)

    def _show_index_data_by_category_impl(self, category_name):
        """按 index_basic.category 展示指数行情，样式与其他指数页保持一致。"""
        self.window._load_index_data(market='all', title=f"{category_name}指数", category_filter=category_name)

    def _show_index_data_task(self, index_name, days=None, task_id=None, signals=None):
        """后台任务函数；``days`` 非空时只保留最近 N 个交易日。"""
        try:
            index_code = self.window.index_service.resolve_ts_code(index_name)
            if index_code == index_name:
                logger.warning(f"未能从数据表解析指数代码，将使用原始值: {index_name}")

            # 从数据管理器获取指数历史数据
            from datetime import datetime, timedelta
            end_date = datetime.now().strftime("%Y-%m-%d")
            start_date = (datetime.now() - timedelta(days=90)).strftime("%Y-%m-%d")

            df = self.window.data_manager.get_index_data(index_code, start_date, end_date, frequency='1d')

            if df is None or df.is_empty():
                return {"success": False, "message": f"未获取到 {index_name} 的数据"}

            if days is not None:
                df = df.tail(days)

            logger.info(f"成功获取 {len(df)} 条 {index_name}({index_code}) 的数据")

            return {"success": True, "data": df, "index_name": index_name, "index_code": index_code}
        except (OSError, RuntimeError, ValueError) as e:
            logger.exception(f"显示指数数据失败: {e}")
            return {"success": False, "message": f"加载失败: {str(e)}"}

    def _show_index_data_impl(self, index_name):
        # 启动后台任务
        logger.info(f"启动获取{index_name}数据任务")
        self.window.statusBar().showMessage(f"Loading {index_name} data...", 0)

        # 创建任务
        task_id = global_task_manager.create_task(
            f"获取{index_name}数据",
            self._show_index_data_task,
            (index_name,)
        )

        # 连接任务信号
        def on_task_completed(completed_task_id, result):
            if completed_task_id != task_id:
                return

            # 断开信号连接，避免影响其他任务
            try:
                global_task_manager.task_completed.disconnect(on_task_completed)
                global_task_manager.task_error.disconnect(on_task_error)
            except RuntimeError as exc:
                logger.debug(f"指数任务成功回调断开信号失败（未连接或已销毁）: {type(exc).__name__}: {exc}")

            if not isinstance(result, dict) or "success" not in result:
                logger.error(
                    f"获取{index_name}数据任务返回结果缺少 success 字段: "
                    f"task_id={completed_task_id}, result_type={type(result).__name__}, result={result!r}"
                )
                self.window.statusBar().showMessage("加载失败: 任务返回结果格式异常（缺少 success 字段）", 5000)
                return

            if result["success"]:
                # 检查是否有data键（指数数据）
                if "data" in result and "index_name" in result and "index_code" in result:
                    # 切换到图表标签页（按页身份定位，不写死索引）
                    opener = getattr(self.window, '_open_tech_tab', None)
                    if opener is not None:
                        opener()

                    # 绘制K线图
                    if hasattr(self.window, 'plot_k_line'):
                        self.window.plot_k_line(result["data"], result["index_name"], result["index_code"])

                    self.window.statusBar().showMessage(f"已加载 {result['index_name']} 的K线图", 3000)
                else:
                    # 不是指数数据，不处理
                    pass
            else:
                self.window._clear_kline_display()
                message = result.get("message") or f"加载{index_name}数据失败（任务未返回原因）"
                logger.error(message)
                self.window.statusBar().showMessage(message, 5000)

        def on_task_error(error_task_id, error_message):
            if error_task_id != task_id:
                return

            # 断开信号连接，避免影响其他任务
            try:
                global_task_manager.task_completed.disconnect(on_task_completed)
                global_task_manager.task_error.disconnect(on_task_error)
            except RuntimeError as exc:
                logger.debug(f"K 线任务失败收尾断开信号失败（未连接或已销毁）: {type(exc).__name__}: {exc}")

            self.window._clear_kline_display()
            self.window.statusBar().showMessage(f"加载失败: {error_message}", 5000)

        # 连接信号
        global_task_manager.task_completed.connect(on_task_completed)
        global_task_manager.task_error.connect(on_task_error)

    def show_latest_5days_data(self, index_name: str = '上证指数') -> None:
        """异步加载指定指数最近 5 个交易日并在行情表格展示。"""
        logger.info(f"Showing latest 5 days index data: {index_name}")
        self.window.statusBar().showMessage(f"加载 {index_name} 近5日数据...", 0)

        task_id = global_task_manager.create_task(
            f"获取{index_name}近5日数据",
            self._show_index_data_task,
            (index_name, 5),
        )

        def on_task_completed(completed_task_id, result) -> None:
            if completed_task_id != task_id:
                return
            try:
                global_task_manager.task_completed.disconnect(on_task_completed)
                global_task_manager.task_error.disconnect(on_task_error)
            except RuntimeError as exc:
                logger.debug(f"近5日任务收尾断开信号失败（未连接或已销毁）: {type(exc).__name__}: {exc}")

            if not isinstance(result, dict) or "success" not in result:
                logger.error(
                    f"获取{index_name}近5日数据任务返回结果缺少 success 字段: "
                    f"task_id={completed_task_id}, result_type={type(result).__name__}, result={result!r}"
                )
                self.window.statusBar().showMessage("加载失败: 任务返回结果格式异常（缺少 success 字段）", 5000)
                return
            if result["success"]:
                self._render_latest_5days(result)
            else:
                message = result.get("message") or f"加载{index_name}近5日数据失败（任务未返回原因）"
                logger.error(message)
                self.window.stock_table.setRowCount(0)
                self.window.statusBar().showMessage(message, 5000)

        def on_task_error(error_task_id, error_message) -> None:
            if error_task_id != task_id:
                return
            try:
                global_task_manager.task_completed.disconnect(on_task_completed)
                global_task_manager.task_error.disconnect(on_task_error)
            except RuntimeError as exc:
                logger.debug(f"近5日任务失败收尾断开信号失败（未连接或已销毁）: {type(exc).__name__}: {exc}")
            self.window.stock_table.setRowCount(0)
            self.window.statusBar().showMessage(f"加载失败: {error_message}", 5000)

        global_task_manager.task_completed.connect(on_task_completed)
        global_task_manager.task_error.connect(on_task_error)

    @staticmethod
    def _format_cell(value, digits: int = 2) -> str:
        """把行情数值格式化为表格文本；缺失值统一显示 ``-``。"""
        if value is None:
            return '-'
        try:
            number = float(value)
        except (TypeError, ValueError):
            return '-'
        if number != number:  # NaN
            return '-'
        return f"{number:.{digits}f}"

    def _render_latest_5days(self, result) -> None:
        """把近 5 日指数结果渲染到行情表格。"""
        df = result.get("data") if isinstance(result, dict) else None
        index_name = result.get("index_name") if isinstance(result, dict) else None
        index_code = result.get("index_code") if isinstance(result, dict) else None
        if df is None or index_name is None or index_code is None:
            logger.error(
                f"近5日指数结果缺少必要字段: data_type={type(df).__name__}, "
                f"index_name={index_name!r}, index_code={index_code!r}"
            )
            self.window.statusBar().showMessage("显示近5日数据失败: 任务返回结果缺少必要字段", 5000)
            return

        records = list(df.iter_rows(named=True)) if hasattr(df, "iter_rows") else list(df.to_dict("records"))
        window = self.window
        window.stock_table.setSortingEnabled(False)
        window.stock_table.setRowCount(0)

        headers = ["日期", "代码", "名称", "涨跌幅", "涨跌额", "最高价", "最低价", "收盘价", "开盘价", "成交量"]
        window.stock_table.setColumnCount(len(headers))
        window.stock_table.setHorizontalHeaderLabels(headers)

        for record in records:
            window._add_table_row([
                str(record.get("date", ""))[:10],
                index_code,
                index_name,
                self._format_cell(record.get("pct_chg")),
                self._format_cell(record.get("change")),
                self._format_cell(record.get("high")),
                self._format_cell(record.get("low")),
                self._format_cell(record.get("close")),
                self._format_cell(record.get("open")),
                self._format_cell(record.get("volume"), 0),
            ])

        if hasattr(window, 'table_interaction_manager'):
            window.table_interaction_manager.restore_sort_state()
        window.stock_table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
        window.statusBar().showMessage(f"已加载 {index_name} 近5日数据（{len(records)} 条）", 3000)
