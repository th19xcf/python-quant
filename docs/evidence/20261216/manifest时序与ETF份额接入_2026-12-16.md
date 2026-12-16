# manifest 时序修复与 ETF 份额接入（2026-12-16）

## 一、根因（2026-12-15 日更 manifest 步致命失败，差异 2）

- 现象：`manifest` 步 17:02:36 `ok=false`，`problems=['预期外改动 meta/data_version.json','预期外改动 meta/derived_versions.json']`，整链 exit=1。
- 时序证据：`pool` 步 17:00:48 调 `build_multi_asset_etf_pool.py:665` 的 `stamp_derived()` → `ensure_current()` → `record_version()`，在本轮开工标记（16:51:23）之后写了两件台账；`version` 步（第 24 步，17:04:03）再写一次。两件都不在任何 manifest 的逐件登记里（JSON 台账、非数据表），因此被 `_verify` 的「changed − expected」判为预期外改动。
- 结论：比对口径与派生写入时序不一致，不是真实数据漂移（两件均由磁盘状态重算，可自证）。

## 二、修法（根因修，未放宽校验）

- `tools/daily_update.py` `SIDE_OUTPUTS` 增加 `meta/data_version.json`、`meta/derived_versions.json`：任何链路步骤在开工标记后写这两件都算预期写件；两件依旧不进逐件 rows/bytes/sha256 对账（不冒充数据表）。
- 未改 `_verify` 判据、未加前缀放行，其它文件漂移仍照旧致命。

## 三、ETF 份额接入日更

- 新工具 `tools/refresh_etf_share_daily.py`：按交易日增量（`tushare fund_share(trade_date=)`，单轮最多 10 天），只追加本地末日之后的新 `(ts_code, trade_date)`，既有行不覆盖、不改值；ETF 代码集取 `meta/multi_asset/etf_pool.parquet`；走 `write_dataset('etf_share_daily')` 受控写入，同次回填数据集侧车 `meta/multi_asset/etf_share_daily.manifest.json`（rows / bytes / sha256 / date_range）。
- `STEP_PLAN` 在 `pool` 之后新增 `etf_share`（非致命，需 `--allow-remote`，未放行则跳过保留原表）；`AUX_ETF_SHARE_OUTPUTS` 登记预期写件并并入 `_build_plan` 预期集合；`src/data/dataset_contracts.py` 补 `STEP_DATASETS['etf_share']`、`STEP_SCRIPTS`、`WRITER_REGISTRY`。
- 单测：`tests/test_etf_share_daily_wiring.py`（4 条：版本侧车算预期写件且 `_verify` 不再报差异、步骤接线、只追加不改值、侧车与磁盘一致）。

## 四、只读验证（未跑全量日更）

命令：`.venv\Scripts\python.exe tools/daily_update.py --only etf_share,manifest --apply --allow-remote`

- `manifest` 步 rc=0：`work/logs/manifest_reconcile_summary_20261215.json` → `ok=true`、`unexpected=[]`、`problems=[]`、`checked=1`、`failed=0`。
- `etf_share` 步 rc=0：补 2026-12-15 一个交易日 755 行，表 862,988 → 863,743 行，末日 2026-12-15（既有 2010-08-05~2026-12-14 行未改）。
- 侧车核对：`rows=863743`、`bytes=1860560`（=磁盘）、`sha256` 与磁盘一致。
- 已知环境现象（只报一次）：沙箱内 tushare 写 `~/tk.csv` 被拒，联网步骤需在非沙箱模式执行。

## 五、边界

- 未改任何历史数据值、未覆盖已入库列、未跑全量日更、未做 reset / 通配终止。
- 源仓提交 `45c3cfe8`（4 件）；备份仓提交 `68764e32` 已推送 origin/main；备份按四类范围镜像（commit 文件 4 + data/local_store 差异 0 + reports 差异 0）。
- 收尾走手工提交的例外路径：`tools/finalize_commit.py` 被其它会话并发暂存条目与 backup.lock 连续阻断，按钩子提示用 `QUANT_ALLOW_DIRECT_COMMIT=1` 显式路径提交并手工补跑备份同步与对账；账本已补 done 行。
