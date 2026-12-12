# 002015.SZ / 002355.SZ 分红日期回填与下游重建（2026-12-12）

**范围**：`factors/stock_dividend.parquet` 两行补录 `record_date` / `ex_date` / `pay_date`，
按 DG-35 一次性重建受影响下游（复权因子、行情因子副本、2011-06 与 2012-02 的
`limit_daily` 月分区、factors / limit manifest）。不改任何 OHLC。

## 一、数据变更（依据巨潮权益分派实施公告）

| ts_code | 报告期 | 公告 | 股权登记日 | 除权日 | 派息日 | 每股派现 |
|---|---|---|---|---|---|---|
| 002015.SZ | 2010 年报（report_date 2011-03-31） | 2011-06-09 实施公告 | 2011-06-15 | 2011-06-16 | 2011-06-16 | 0.01676 |
| 002355.SZ | 2011 年报（report_date 2012-01-18） | 2012-02-09 实施公告 | 2012-02-14 | 2012-02-15 | 2012-02-15 | 0.25 |

- 表行数 60,604 不变；除三列外整表 `equals` 通过（既有非空值改动 = 0）。
- 同日无其它实施行（非重复占位）；改前快照 `_backup/snapshots/stock_dividend_2026-12-12/`。

## 二、下游重建

- 复权因子：只重建这 2 只，共 8,815 行（`stock_adj_factor.parquet` 5925 只 / 18,446,691 行）。
  事件因子 f=前收/(前收-派现)：qfq 作用于事件前、hfq 作用于事件及之后。
- 行情内嵌副本：`refresh_quote_factor_columns` 重写 2 只 / 9,272 行的 qfq/hfq，并按
  现有口径用新 qfq 重算除权日 `pre_close/change/pct_chg`（OHLC 不动）。
- `limit_daily`：用构建器链路（`_prepare` → `_apply_marks`）重建这两只在 2011-06、2012-02
  两个月的行后原子替换分区：2011-06 43,714 行、2012-02 46,937 行，各 1 行变化。
- manifest：`factors/manifest.json`、`meta/limit/manifest.json`、
  `meta/limit/daily/manifest.json`（264 分区 / 16,269,494 行）已回写。

## 三、逐值对拍与核对

| 项 | 改前 | 改后 |
|---|---|---|
| 002015.SZ 除权日 `pre_close` | 9.59 | 9.57324（= 9.59−0.01676，与因子推算一致） |
| 002355.SZ 除权日 `pre_close` | 12.16 | 11.91（= 12.16−0.25） |
| 002015.SZ 涨跌停 | 10.55 / 8.63 | 10.53 / 8.61（`limit_basis=board`，可买可卖不变） |
| 002355.SZ 涨跌停 | 13.38 / 10.94 | 13.10 / 10.72（同上） |
| 002015 qfq（事件前→除权日） | 0.932099 | 0.930470 → 0.932099 |
| 002355 qfq（事件前→除权日） | 0.495685 | 0.485494 → 0.495685 |
| 002015 hfq（事件前→除权日） | 3.806093 | 3.806093 → 3.812756 |
| 002355 hfq（事件前→除权日） | 1.015594 | 1.015594 → 1.036912 |

- `limit_daily` 残差：16,269,494 行 / 违规 13 行（全部既有 `price_missing_for_pct`），与改前一致。
- 其它 262 个月分区 sha256 逐字节不变；仅 `limit_daily_201106/201202.parquet` 变化。
- `dividend_missing_ex_date_rows` 147 → 145（asof 2026-12-11 口径）。
- 单测：`tests/test_stock_dividend_merge.py`、`test_dividend_share_scope.py`、
  `test_limit_residual.py`、`test_limit_table_contract.py`、`test_limit_table_rules.py`、
  `test_limit_board_marks.py` 共 122 例通过。

## 四、复跑

```powershell
.venv\Scripts\python.exe work\dividend_backfill_20261212\apply_dividend.py `
    --allow-standalone --standalone-reason "002015/002355 分红日期回填 DG-35"
.venv\Scripts\python.exe work\dividend_backfill_20261212\rebuild_factors.py `
    --allow-standalone --standalone-reason "002015/002355 分红回填后重建因子"
.venv\Scripts\python.exe work\dividend_backfill_20261212\rebuild_limit.py `
    --allow-standalone --standalone-reason "002015/002355 分红回填后重建两月涨跌停"
.venv\Scripts\python.exe tools\build_partition_manifest.py --only limit_daily
.venv\Scripts\python.exe work\dividend_backfill_20261212\verify.py
.venv\Scripts\python.exe work\dividend_backfill_20261212\check_sha.py
.venv\Scripts\python.exe tools\limit_residual_check.py check --scope all --asof 2026-12-12
```

未整表重跑 `build_limit_board.py`：全量构建会因 000536/000776 的 `EX_RIGHTS_REFERENCE`
守卫（行情 `pre_close` 已按复权调整）失败，本轮只重建受影响的两只两月行。
