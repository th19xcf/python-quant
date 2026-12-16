# 调度切换：分散定时入口收敛为 ops_daily_chain（TODO-0005，2026-11-30）

> 状态：方案与代码已就绪，**实际 pause / 改入口由用户执行**（本会话无 Schedule 工具）。
> 切换时点：今晚 16:50 老任务跑完、日更锁释放后，或明早开工前；盘中不动调度。

## 0 结论

- 实际年表 **18 条 = 10 Active + 8 Paused**（非 12 条），以用户提供的 ID 为准。
- 处置：**1 条改造为链入口**（`741fc494`）、**8 条并入链后停用**、**1 条保留**（`efdc66c1`）、**8 条 Paused 维持不动**。
- 仓库内**不存在 quant 相关 Windows 计划任务**：`schtasks` 全量枚举无非 Microsoft 项，见 `docs/evidence/数据时效与日更覆盖核查_2026-11-29.md:48`。本次切换对象是 Trae 定时任务，不是 Windows 任务。

## 1 Active 10 条逐条对照

| # | ID | 名称 | 原触发 | 处置 | 并入链步骤 | 理由 / 时间变化 |
|---|---|---|---|---|---|---|
| 1 | `741fc494` | 每日数据维护单入口 | 工作日 16:50 | **改造为唯一入口** | 全部步骤 | 命令换成 `ops_daily_chain.py`；**频率必须改「每日 16:50」**（不改会丢周六周批次与周日备份） |
| 2 | `d30ac8d5` | 每周数据补充批次 | 周六 09:00 | 停用 | `weekly`（周六） | 链按星期门控；触发由周六 09:00 → 周六 16:50 |
| 3 | `3c4fc679` | 源端漂移基线补采 | 工作日 20:00 | 停用 | `drift` | 工作日链内执行；20:00 → 日更后（约 16:50 起串行） |
| 4 | `8c6b2d2f` | 当日门禁结果复查 | 工作日 19:30 | 停用 | `gate` | 工作日链内执行；19:30 → 日更后 |
| 5 | `0ea0fb05` | 拐点纸面记录 | 工作日 18:00 | 停用 | `paper` | 工作日链内执行；18:00 → 日更后 |
| 6 | `6665ce2d` | 备份仓每日对账兜底 | 每日 23:30 | 停用 | `backup` | 链已改为**每日**追加（含周六、周日）；23:30 → 日更后（同链内） |
| 7 | `34c6d4a6` | 前向记录月度回填 | 每月 1 日 20:00 | 停用 | `oos`（月 1 日） | 月 1 日链内执行；20:00 → 16:50 随链 |
| 8 | `376f0054` | 分红数据月度全量刷新 | 每月 1 日 09:00 | 停用 | `dividend`（月 1 日） | 月 1 日链内执行；09:00 → 16:50 随链 |
| 9 | `f088fabe` | 每周 token 效率复核 | 周一 09:00 | 停用 | `token`（周一） | 周一链内执行；09:00 → 16:50 随链 |
| 10 | `efdc66c1` | 510880 红利估值复核 | 每年 11-30 09:00 | **保留** | 无 | 链中无对应步骤，年度专属；保留独立触发 |

## 2 Paused 8 条（维持现状，不 resume）

`1cd379aa`、`cfadc6fb`、`2ad8b39f`、`66d98af0`、`785eae3d`、`b3c0bbc7`、`437687a8`、`aed78b77`。

## 3 `741fc494` 替换后的调用命令

- 工作目录：`E:\code\python\quant`
- 命令（正式运行，**不要带 `--dry-run`**）：
  `.venv\Scripts\python.exe tools\ops_daily_chain.py`
- 完整命令行：
  `"E:\code\python\quant\.venv\Scripts\python.exe" "E:\code\python\quant\tools\ops_daily_chain.py"`
- 触发频率：**工作日 16:50 → 每日 16:50**（`741fc494` 原为工作日，链需要周六/周日也被唤起）。
- 任务内容（message）建议：
  > 在 `E:\code\python\quant` 下执行 `.venv\Scripts\python.exe tools\ops_daily_chain.py`，由脚本按日期/星期门控串行日更、门禁复查、待办门禁、源端漂移、拐点纸面、每日备份；周六只跑周批次与备份，周日只跑备份，月 1 日追加分红全量与前向回填，周一追加 token 复核与 D8 外部规则探测。critical（日更）失败即标红并跳过依赖步骤，其余失败记录后继续。日志写入 `work/logs/ops_chain_YYYYMMDD.log`。

### 3.1 失败处理（含 2026-12-02 通达信下载降级）

- 分级：日更（`daily`）为 critical，失败标红并跳过依赖步骤；门禁、待办、漂移、纸面、备份等非 critical 失败记录后继续。
- 日更第 0 步「盘后日线下载 + 校验」：**2026-12-09 起代码默认跳过**——该步骤驱动本机 TdxW 客户端，实测两次 `failed_phase=launch`，无人值守成功率低；`tools/maintenance_entry.py` 的 `DAILY_STEPS` 无需任何额外参数即是新行为，人工补数时加 `--tdx-download` 显式开启（代码与重试/降级逻辑保留）。`--only` / `--codes` 本来就不跑第 0 步。默认跳过时自动做开跑前就绪预检：股票/指数末根滞后按 `source_lag` amber 跳过 `build`，不因跳过下载判整链失败。显式开启自动下载时的行为：失败自动重试 1 次（共 2 次，间隔 5s）；仍失败时写 `tdx_download_degraded` 事件（`action=continue_without_fresh_tdx`）并打印 WARNING，不静默退出。降级后 `build` 与基金行情刷新直接判失败且不写任何数据，其余步骤继续；`run_end` 记 `degraded`，本次退出码固定为 1。
- 读取告警：`work/logs/ops_chain_YYYYMMDD.log` 与 `work/logs/daily_update.log`（本地 work/ 下，未入库） 中的 `tdx_download_retry` / `tdx_download_degraded` / `run_end.degraded`。

## 4 切换顺序（先建后停，无窗口期空转）

0. **前置检查**：今晚日更结束，确认 `_locks/daily_update.lock` 与 `_locks/maintenance_entry.lock` 均不存在；不要在 16:50 前操作。
1. **建（改造 `741fc494`）**：先改频率为「每日 16:50」，再把命令换成上面的 `ops_daily_chain.py`。改完立即具备覆盖全部日期能力。
2. **验**：手动跑一次 `--dry-run`（本文件第 6 节已有切换后证据；用户改完后可再跑一次留档）。
3. **停（pause 8 条）**：`d30ac8d5`、`3c4fc679`、`8c6b2d2f`、`0ea0fb05`、`6665ce2d`、`34c6d4a6`、`376f0054`、`f088fabe`。
4. **留**：`efdc66c1` 不动；8 条 Paused 不动。
5. **观察次日**：`work/logs/ops_chain_YYYYMMDD.log`、`logs/maintenance_entry.log`、`logs/patrol_status.json`。

**为什么不会空转**：第 1 步先把入口指向链，链从下一次 16:50 起覆盖全部日期；第 3 步才停旧条目。两步今晚连续完成，下一次触发在明天 16:50，不存在「两边都没有」的窗口。若两步之间跨过了 16:50，最多出现一次重叠；日更临界步骤由 `_locks/daily_update.lock` + `_locks/maintenance_entry.lock` 双重保护（后到者退出码 3），门禁/漂移/备份为幂等，不会双写。

## 5 回滚

- `741fc494` 改回 `.venv\Scripts\python.exe tools\maintenance_entry.py`，频率改回工作日 16:50。
- resume 第 3 步停用的 8 条。
- 代码回滚：`git revert` 本提交（链的「每日备份」改动）。

## 6 证据

- 切换前（改代码前，2026-11-30 周一）：`work/ops_switch_20261130/dryrun_before_20261130.txt`（本地 work/ 下，未入库）
- 切换后（改代码后）：
  - 周一：`work/ops_switch_20261130/dryrun_after_20261130_mon.txt`（本地 work/ 下，未入库）（8 步）
  - 月 1 日：`work/ops_switch_20261130/dryrun_after_20261201_monthstart.txt`（本地 work/ 下，未入库）（含 dividend、oos）
  - 周六：`work/ops_switch_20261130/dryrun_after_20261205_sat.txt`（本地 work/ 下，未入库）（weekly + backup）
  - 周日：`work/ops_switch_20261130/dryrun_after_20261206_sun.txt`（本地 work/ 下，未入库）（仅 backup）
- Windows 计划任务核查：`schtasks` 无非 Microsoft 项；另见 `docs/evidence/数据时效与日更覆盖核查_2026-11-29.md:48`。

## 7 本轮代码变更

- `tools/ops_daily_chain.py`：把 `backup` 从工作日步骤移出，改为**每日追加**（周六、周日也跑），承接原「每日 23:30 备份」。
- `tests/test_ops_daily_chain.py`：补 `todo` / `backup` / 周日 用例；修复此前 `todo` 步骤加入后未同步更新的失败断言。

## 8 2026-12-02 日更链健壮性修复记录

| 修复 | 落点 | 提交 |
|---|---|---|
| 因子面板晚写后整份重算 `factors/manifest.json`，新增「条目与汇总自洽」断言与晚写顺序用例 | `tools/daily_update.py`、`src/data/factors_manifest.py`、`tests/test_daily_update_guards.py` | `f8990c6` |
| 月频步骤批次重名预检，自动追加 `_2` / `_3`…，保证同日重跑幂等 | `tools/daily_update.py::_unique_batch_dir`、`tests/test_daily_update_guards.py` | `78f11d8` |
| 盘后通达信下载失败重试 1 次，仍失败留 `tdx_download_degraded` 告警并降级继续，依赖步不写数据 | `tools/daily_update.py::_run_tdx_download` / `_run_apply`、`tests/test_daily_update_guards.py` | `78f11d8` |
