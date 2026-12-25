# handoff：l3_cross_section 三处口径修正（未提交）

日期 2026-12-24。代码改动与测试已完成并通过，但对拍偏差超出派单估算，按派单第 4 条停手，未提交、未推送备份。

## 已改（工作区未提交）
- `tools/l3_cross_section.py`
  - forward 改为 `open[t+1]→open[t+h+1]`（`open_map` + 日历偏移 entry=pos+1、exit=pos+1+h），`ic_definition.forward_price` 只接受 `open`；缺 `open` 列直接抛错。
  - ST 按日区间接线：`load_st_intervals()` 读 `data/local_store/meta/st/raw/namechange_tushare_20261121.parquet`（与 `tools/st_filter_ab.py` 同源：name 含 ST、end 缺省记 2099-12-31），`st_intervals` 参数可覆盖；ST 票不进基准池、不进分组、不进 `ic_by_lag`；`metadata.st_filter='wired:tushare_namechange'`。
  - 0.5 折价回收保留为主列，新增并列列 `long_excess_zero_recovery` / `benchmark_zero_recovery`（折价票直接剔除），`metadata.zero_recovery_basis='drop_delisted'`。
- `tests/test_l3_cross_section.py`：新增 open 位移用例（手工 5 行数据，t+1→t+3）、ST 剔除用例、零回收敏感性列用例；原 close 口径断言改为 open 口径；新增 autouse fixture 隔离本地 ST 表。
- 测试：`pytest tests/test_l3_cross_section.py tests/test_l3_candidate_contract_completion.py` 17 passed；`test_l3_overlay/lineage_check/execution/windows` 84 passed；`ruff check` 通过。

## 对拍（495d58a5c8ab，h=21，unit=pp/年）
`work/_scratch/l3_open_forward_diff.py` → `work/_scratch/diff_out.txt`，K=192：
- 2010-2015：基准 11.134→11.183，超额 -12.378→-11.126，Δ +1.252
- 2016-2020：基准 0.807→0.507，超额 -20.645→-19.795，Δ +0.850
- 2021-2026：基准 7.544→7.296，超额 -21.995→-20.757，Δ +1.238
- 全样本：基准 6.678→6.513，超额 -18.343→-17.220，Δ +1.123

## 待用户裁定
派单估算 ±0.5pp/年，实测 +0.85~+1.25pp/年，且方向与「ST 压低基准→超额偏高、修完应下降」相反，疑似由 open 位移（窗口整体后移一天）主导、ST 部分被掩盖。
选项 A（推荐）：照常逐文件提交 + 备份推送，把 +1.1pp 记为口径修正既定影响；
选项 B：先拆 ST-only / forward-only 两次单因子对拍再决定。
不做 B 的代价：归因不清；不做 A 的代价：改动长期滞留工作区。
