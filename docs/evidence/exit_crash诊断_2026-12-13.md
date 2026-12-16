# offline-full 退出码 0xC0000409 诊断（只读，2026-12-13）

**结论先行**：本次复跑**未复现**（也未证伪）。有效样本 0/2，前序记录 2/2 崩溃。崩溃形态为
**pytest 会话收尾阶段的原生崩溃（`__fastfail` / GS 栈校验，0xC0000409 = STATUS_STACK_BUFFER_OVERRUN）**，
无任何 Python traceback，且仓库内不存在自定义 `pytest_sessionfinish` / `pytest_unconfigure` 钩子。

---

## 1) 崩溃发生在哪个阶段

证据（`work/pytest_offline_full_after.log`（本地 work/ 下，未入库），193 行 / 15.8 KB）：

- 全文 grep `Windows fatal exception|Fatal Python error|0xC0000409|stack buffer` → **0 命中**，说明
  faulthandler 在退出阶段已被关闭（pytest 的 faulthandler 插件在 unconfigure 时 disable），进程被原生
  快速失败终止，来不及输出 traceback。
- 日志末尾：warnings summary → `-- Docs:` → `short test summary info` → 3 条 `FAILED ...` → **文件以 CRLF
  直接结束**，没有 `=== N failed, M passed in Xs ===` 统计行。
- **重要限定**：本次实测的成功运行（`work/_diag_ui_only.log`（本地 work/ 下，未入库），exit=0）同样以 `-- Docs:` + 空行结束，
  末端也没有统计行（PowerShell 5 `*>` 重定向下该行未被捕获）。因此「缺统计行」只能定位到
  **`short_test_summary()` 之后到解释器退出之间的收尾窗口**，不能再细分为 `summary_stats()`。
- 源码定位（`.venv/Lib/site-packages/_pytest/terminal.py:1030-1048`）：`pytest_terminal_summary` 的
  finally 里执行 `short_test_summary()` → `summary_warnings()`；随后 `pytest_sessionfinish` 走到
  `summary_stats()`（:1027）→ `pytest_unconfigure` → 解释器 finalize（atexit / C++ 析构 / 线程池回收）。
- 仓库自带钩子排查：`rg "pytest_sessionfinish|pytest_unconfigure|pytest_terminal_summary|pytest_sessionstart"`
  在 `src/ tests/ tools/ conftest` 范围 **0 命中** → 不是项目自定义钩子。
- 判定：**不是收集中、不是用例执行中、不是断言/报告格式化**，而是 **`TerminalReporter` 收尾之后到进程真正退出
  之间**的原生崩溃，最可能落在 atexit 回调、Qt/PySide6 对象 C++ 析构、线程池/子进程池回收三者之一。

### 可复现的最小命令与频次

```
.venv\Scripts\python.exe -X faulthandler -m pytest -m "not requires_data and not perf and not slow" -q -p no:faulthandler
（QT_QPA_PLATFORM=offscreen, PYTHONFAULTHANDLER=1）
```

| 样本 | 时间 | 结果 |
|---|---|---|
| 用户前序全量 #1（`pytest_offline_full_before.log`） | 12:22 | 崩（0xC0000409） |
| 用户前序全量 #2（`pytest_offline_full_after.log`） | 13:15 | 崩（0xC0000409） |
| 本次复跑 #1（`_diag_full_fh.log`） | 13:35–13:52 | **无效样本**：被外部会话以 `*pytest*` 通配误杀（exit=-1，日志停在 27%） |
| 本次复跑 #2（`_diag_full_fh2.log`） | 13:58–14:18 | **无效样本**：机器上另有 ~10 个 python 进程并发，跑 20 分钟仍停在 27%（`s` 之后同一位置），由我主动终止（PID 27424 / 26924） |

- 历史复现率：**2/2**（全量、本机、单跑）；本轮复现率：**0/2 有效样本（未取得结论）**。
- 快样本旁证（均 exit=0，未崩）：
  - 裸 `QApplication([])` 创建后退出：**10/10 exit=0**；仅 `import PySide6`：5/5 exit=0。
  - 31 个 Qt/pyqtgraph/matplotlib 测试文件合跑（含 `test_ui_*`、`test_strategy_lab_*`、`test_quantstats_report`）：exit=0。
  - `tests/test_ui_chart_manager.py` 单跑：exit=0；`tests/test_git_hook_ledger.py` 单跑：exit=0。
  → 崩溃不归属任何单个测试文件，需要**整会话累积状态**才出现。
- 另注：两次复跑都稳定停在 27%（第 27% 行的 `s` 之后），属并发负载下的停滞现象（另有多条 pytest 在跑），
  与本次崩溃未建立因果，登记为已知现象，不在本单处理。

---

## 2) 是否 Windows-only

**结论：证据不足，不能下"平台相关"的定性；但崩溃窗口内唯一的差异代码是 Windows 专用分支，故列为高优先级假设。**

已枚举的平台分支/平台相关点（可复核命令：`rg -n "sys\.platform|platform\.system|msvcrt|win32" src tools tests`）：

| 位置 | 内容 | 平台 |
|---|---|---|
| `tools/task_ledger.py:235` / `:248` | `msvcrt.locking(LK_NBLCK / LK_UNLCK)`，非 win32 走 `fcntl.flock` | **Windows 专用** |
| `src/usecases/run_backtest.py:144` | `atexit.register(close_shared_data_fetcher)`，在解释器退出时关闭 DataFetcher 线程池/子进程池与 DB 会话 | 全平台（但 Windows 上线程/句柄回收路径不同） |
| `tests/conftest.py:22-23, 178-184` | `QT_QPA_PLATFORM=offscreen`、会话级 `QApplication` 夹具 | 全平台（Qt 退出析构顺序平台相关） |
| `tests/conftest.py` 其余夹具 | `tmp_path_factory` 重定向产物目录 | 全平台，无 spawn/句柄传递 |

支撑"Windows 相关"的**直接日志证据**：崩溃那次全量日志里，`tests/test_git_hook_ledger.py::test_concurrent_append_keeps_every_row`
抛出了 `PytestUnhandledThreadExceptionWarning` —— 工作线程在 `task_ledger._file_lock` 的
`handle.flush()` 处抛 `PermissionError: [Errno 13]`（Windows 字节锁会拒绝其它句柄写被锁区间；Linux
`flock` 语义下不出现）。该缺陷已由提交 `051ae24`（12-13 13:53，晚于 13:15 那次崩溃日志）修复，
当前 `task_ledger.py:218-254` 已不再在加锁前改写锁文件。

需要说明：`PermissionError` 本身是 Python 异常，**不会**产生 0xC0000409；它只能说明"退出窗口内存在
Windows 专有的文件锁/线程竞态"，是相关性证据，不是因果证据。

---

## 3) CI（Linux）是否会复现 —— 可验证的判断方式，不猜

1. **静态判据（先做，成本最低）**：
   `rg -n "sys\.platform|platform\.system|msvcrt|win32" src tools tests conftest.py`
   命中里只有 `tools/task_ledger.py` 的 msvcrt/fcntl 二分支属实质平台分支；其余为无分支调用。
   若最终肇事点在 `task_ledger._file_lock` 或 Qt 退出析构，则 Linux 上的**表现形式会不同**（可能不崩），
   但同一段收尾逻辑仍会被执行，属"需实测"而非"可推断"。
2. **实测判据（决定性）**：在 CI 里对同一条命令加
   `PYTHONFAULTHANDLER=1 PYTHONDEVMODE=1`，直接看进程退出状态：
   - Linux 复现的形态是 **SIGABRT(134) / SIGSEGV(139)** 且 stderr 出现 `Fatal Python error: ...` 与线程栈；
   - 不复现则退出码为 0（全绿）或 1（有失败用例，本次有 3 条既有失败）。
   - 断言脚本：`pytest ...; ec=$?; [ $ec -ge 128 ] && echo CRASH; echo exit=$ec`。
3. **不要用"Qt 是跨平台的所以 Linux 也会崩"这类推断**：Qt/PySide6 的析构顺序、`offscreen` 平台插件、
   Python 3.14 finalize 与 C++ 静态析构的交互都属实现细节，必须以上面的实测退出码为准。

当前 CI 只在 Linux 上跑 `pytest`（`.github/workflows/ci.yml`），若要在 CI 复现需显式加
`PYTHONFAULTHANDLER=1`，否则同样只能看到"退出码非 0 且无 traceback"的表象。

---

## 4) 最可能的 1–2 个肇事点 + 修法 + 验收

### 候选 A（首选）：解释器退出时回收长驻线程/子进程池 —— `src/usecases/run_backtest.py:127-144`

`atexit.register(close_shared_data_fetcher)` 在 finalize 阶段才关闭 `DataFetcher` 的线程池/子进程池与
DB 会话。Python 3.14 + Windows 下，"finalize 期间回收仍存活的线程/子进程"是 0xC0000409 的典型触发面
（与崩溃点"统计行之后、进程退出之前"完全吻合）。

- 修法：在 `tests/conftest.py` 增加 session 级 autouse fixture（或 `pytest_unconfigure`）显式调用
  `src.usecases.run_backtest.close_shared_data_fetcher()`，让回收发生在 pytest 仍在跑 Python 的
  阶段，而不是解释器 finalize；生产路径的 `atexit` 注册保持不变（该函数可重复调用，已注明幂等）。
- 风险：低。只影响测试收尾时序；须确认 `close_shared_data_fetcher()` 在任何用例之后调用都安全
  （已是幂等实现，`_shared_lock` 保护）。
- 可验证：修复后同一命令连跑 5 次，exit 只允许 0/1，且 stderr 无 `Windows fatal exception`。

### 候选 B：Qt/PySide6 退出期 C++ 析构 —— `tests/conftest.py:178-184` + `src/ui/chart_components/chart_event_binder.py:127-133`

会话级 `QApplication` 被保留到进程结束；用例里创建的大量 pyqtgraph 图元/disconnect 失败的信号
（崩溃日志中有 `libpyside: Failed to disconnect (None)` 警告）在解释器 finalize 时由 C++ 侧析构，
顺序不确定。此类崩溃在 Windows + offscreen 下同样表现为 `__fastfail`。

- 修法（低侵入）：在 `qapp` 夹具 teardown 里显式
  `app.closeAllWindows(); app.processEvents(); del app`（或 `app.deleteLater()` 后 `processEvents()`），
  让 QApplication 在 pytest 阶段销毁而不是 finalize 阶段。
- 风险：中。若个别测试依赖 QApplication 跨用例常驻，提前销毁会导致后续用例失败；需跑全量确认。
- 反证：裸 `QApplication` 10/10 正常、31 个 Qt 测试文件合跑正常 → 单靠 Qt 不成立，**必须与候选 A
  的线程/子进程存活组合**才可能触发，故 A 优先。

### 修完如何验证"真的不崩"

```powershell
$env:QT_QPA_PLATFORM='offscreen'; $env:PYTHONFAULTHANDLER='1'
for($i=0;$i -lt 5;$i++){
  & .venv\Scripts\python.exe -X faulthandler -m pytest -m "not requires_data and not perf and not slow" -q -p no:faulthandler
  "run$i exit=$LASTEXITCODE"
}
```

验收标准：5/5 满足 `exit ∈ {0,1}`（有既有失败用例时为 1，属正常），且**不得出现
`-1073740791`（0xC0000409）**，stderr 不得出现 `Windows fatal exception` / `Fatal Python error`。
仅"跑通一次不崩"不算验收通过（历史 2 次全量都崩，且日志显示崩溃与机器负载相关，单次样本无效）。

---

## 下一步建议（按性价比排序）

1. 先在**无并发 pytest 的安静机器**上跑上面的验收脚本（本轮两次复跑都因 ~10 个并发 python 进程
   在 27% 停滞，未取得有效样本；这不是崩溃原因，但让复现实验失效）。
2. 复现成功时 faulthandler 会直接给出崩溃线程栈 —— 届时用栈定案，不必再按候选 A/B 猜测。
3. 若安静机器上 5/5 仍不崩，则说明崩溃已随 `051ae24`（12-13 13:53，修复 `_file_lock` 加锁前写锁文件）
   一并消失或需特定负载才触发；此时应把"全量 exit=0xC0000409"按环境相关偶发登记，而不是继续改代码。
4. 崩溃日志给出的那次 `PytestUnhandledThreadExceptionWarning` 只出现在 `051ae24` 之前的代码上；
   下次复现时先确认被测代码版本（`git rev-parse --short HEAD`），避免拿旧日志当新证据。

---

## 附：本次诊断用过的证据文件

- `work/pytest_offline_full_after.log`（本地 work/ 下，未入库）（13:15 崩溃样本，193 行）
- `work/pytest_offline_full_before.log`（本地 work/ 下，未入库）（12:22 崩溃样本，3 条失败用例清单）
- `work/_diag_ui_only.log`（本地 work/ 下，未入库）（Qt 单文件成功样本，证明成功日志也缺统计行）
- `work/_diag_full_fh.log`（本地 work/ 下，未入库）、`work/_diag_full_fh2.log`（本地 work/ 下，未入库）（两次无效复跑，停在 27%）
- `work/_diag_qt_subset.log`（本地 work/ 下，未入库）（31 个 Qt 相关文件合跑，exit=0）
- 代码：`tools/task_ledger.py:218-254`、`src/usecases/run_backtest.py:127-144`、`tests/conftest.py:22-23,178-184`
