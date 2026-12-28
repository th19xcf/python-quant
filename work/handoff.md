# 交接：manifest 期望写入清单（2026-12-28 收口）

- 已完成并入库：`aa6eee76`（源仓），改动 `tools/daily_update.py`、`tests/test_daily_update_guards.py`。
- 机制：`STEP_PERIODIC_OUTPUTS`（13 步）+ 新增 `PERIODIC_MUST_WRITE`（11 步，执行成功即核对登记件落盘），`_verify` 新增 `missing` → 判「期望写入缺失」；`SIDE_OUTPUTS` 补 `meta/external_source_probe.json`。
- 剩余未收口（非本单代码问题）：备份仓同步 2 件因并行会话在途修改被跳过——`tests/test_daily_update_guards.py`（备份侧有未提交修改）、`src/data/quality/_freshness_tables.py`（属另一会话，勿动）；对账 缺失0/落后2/多余0，备份仓因那 4 个脏文件未提交、未推送。
- 下一步：待并行会话收口后重跑
  `.venv\Scripts\python.exe tools\finalize_commit.py --paths tools/daily_update.py --paths tests/test_daily_update_guards.py --message "<同 aa6eee76 信息>" --apply --oneline`
  （幂等：HEAD 已是该提交时脚本会跳过提交，只补备份同步与推送）。
- 未纳入本单的三类（已报，不属路径登记）：12-01 / 12-02 `factors/manifest.json` totals 与 parquet 条目求和不符（真对账缺陷）；12-06 / 12-12 / 12-13 `dataset_health` 三表 stale（频率契约 `config/dataset_freshness_contract.json`）。
- 只读验证脚本（不入库）：`work/_scratch_expected_writes_verify.py`。
