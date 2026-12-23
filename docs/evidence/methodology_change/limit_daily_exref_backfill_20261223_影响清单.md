# limit_daily 4 条除权日涨跌停回填 影响清单（limit_daily_exref_backfill_20261223）

- `change_id`：`limit_daily_exref_backfill_20261223`
- 登记生效日：2026-12-23；数据生效日为各自除权日
- 范围：只改 4 个 code-day 的 `prev_close` / `prev_close_source` / `limit_pct` / `limit_basis` / `limit_up_price` / `limit_down_price`
- **未改**：`close` / `high` / `low` / `volume`、`close_at_up` / `touch_up`、`can_buy`（仍由 `src/data/limit_board.py::SUSPECTED_LIMIT_UP_UNRESOLVED` 强制 False）、`can_sell`、`MISSING_REFERENCE_LIMIT_UNSELLABLE`

## 一、A/B 两组取值与选择

四行证据 `src/…` 均 `close == day_high`，`result_status=open_high_still_exceeds_adj_limit`。
- A 组：公告分量复算参考价（`ref_comp`）+ 10% 档，取 `limit_up_comp` / `limit_down_comp`；
- B 组：`ref = close / 1.1` 四舍五入到分，再按 10% 档 `ROUND_HALF_UP` 复算上下限。

**选择规则与结果**：四行 A 组涨停价均低于当日最高价（低 0.03~0.24 元），B 组四行涨停价恰等于当日最高价。
按任务口径「取使 `limit_up ≥ 当日最高价` 的那组」→ **四行全部取 B 组**。

| 代码 | 除权日 | A 参考价 | B 参考价 | A 涨停 | B 涨停 | A 跌停 | B 跌停 | 当日最高 | 采用 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---|
| 002592.SZ | 2015-06-02 | 51.62 | 51.66 | 56.78 | 56.83 | 46.46 | 46.49 | 56.83 | 取 B |
| 603661.SH | 2022-07-14 | 28.1429 | 28.35 | 30.95 | 31.19 | 25.33 | 25.52 | 31.19 | 取 B |
| 002919.SZ | 2023-05-31 | 35.6385 | 35.66 | 39.2 | 39.23 | 32.08 | 32.09 | 39.23 | 取 B |
| 002908.SZ | 2023-06-07 | 15.1286 | 15.15 | 16.64 | 16.67 | 13.62 | 13.64 | 16.67 | 取 B |

残差登记：B 组参考价与公告分量复算参考价的差为 002592 +0.04、603661 +0.21、002919 +0.02、002908 +0.02 元；B 组由收盘价反推，与交易所公布限价不可区分，属「按任务口径接受的取值」，非交易所原始值。

## 二、回填后逐行取值

| 代码 | 除权日 | `prev_close` | `prev_close_source` | `limit_pct` | `limit_basis` | `limit_up_price` | `limit_down_price` | `can_buy` |
|---|---|---:|---|---:|---|---:|---:|---|
| 002592.SZ | 2015-06-02 | 51.66 | `ex_rights_reference` | 0.10 | `ex_rights_reference` | 56.83 | 46.49 | false |
| 603661.SH | 2022-07-14 | 28.35 | `ex_rights_reference` | 0.10 | `ex_rights_reference` | 31.19 | 25.52 | false |
| 002919.SZ | 2023-05-31 | 35.66 | `ex_rights_reference` | 0.10 | `ex_rights_reference` | 39.23 | 32.09 | false |
| 002908.SZ | 2023-06-07 | 15.15 | `ex_rights_reference` | 0.10 | `ex_rights_reference` | 16.67 | 13.64 | false |

## 三、分区与 manifest

- 重建分区：`limit_daily_201506.parquet`、`limit_daily_202207.parquet`、`limit_daily_202305.parquet`、`limit_daily_202306.parquet`
- 日 manifest `rows=16314106`、`files=264`；上层 `meta/limit/manifest.json` 行数 16314106、同步 4 个分片 bytes/sha256、`counters.ex_rights_reference_rows` 6→10、`g_share_unresolved_rows` 59→55
- 只这 6 列变化已逐列自证（非目标列 `Table.equals` 为真、行数不变）

## 四、校验

```
 "limit_violations": [],
  "exdate_violations": [
    {
      "ts_code": "600036.SH",
      "report_date": "2026-06-30",
      "progress": "董事会决议通过",
      "cash_div": 1.043,
      "share_div": 0.0
    },
    {
      "ts_code": "601077.SH",
      "report_date": "2026-06-30",
      "progress": "董事会决议通过",
      "cash_div": 0.21575000000000003,
      "share_div": 0.0
    }
  ]
}
[32m2026-12-23 21:04:22.991[0m | [33m[1mWARNING [0m | [36msrc.utils.config[0m:[36mwarn_plaintext_remote[0m:[36m107[0m - [33m[1m数据库连接未启用 TLS（DATABASE__SSL_CA 为空），到 114.113.154.36:45608 的凭据将明文传输；接非本机库请配置 CA[0m
```
```
[UNKNOWN] quotes_stock | 前复权偏离>0.5% 的行必须能被该行之后的除权记录解释（整只零分红覆盖记 unknown） | 实测=-1 阈值=0 分母=0 | 有分红覆盖但无后续除权记录 0 行 / 0 只；整只零分红覆盖 2181 行 / 5 只（300799.SZ,688086.SH,688555.SH,833874.BJ,833994.BJ）
[不变量] 2 表 / 11 条：pass 10 / unknown 1 / fail 0
```
```
........................................................................ [ 91%]
.......                                                                  [100%]
```

## 五、受影响历史结论

| 结论文件 | 判定 | 理由 |
|---|---|---|
| `docs/数据收口定版_2026-11-22.md` | 仍适用 | 47 数据集口径不变，属缺口补齐 |
| `docs/数据缺口登记.md` TD-A-12 段 | 就地更新 | 4 行已回填，`can_buy` 仍 False |
| `docs/涨跌停股改复牌放行规则核查_2026-12-06.md` | 仍适用 | 只改数据取值，不改放行规则 |
| L3 判决与停止清单 | 仍适用 | 无一条以这 4 行为样本 |

## 六、未同步项（已知限制）

`src/data/limit_board.py::EX_RIGHTS_REFERENCE` **未**新增这 4 行：本次为分区级定向回填，未经 `build_limit_board` 全量重建。
下一次全量重建会把 4 行回退为 `g_share_unresolved`、涨跌停价置空、`can_buy=False`（不产生错误可买，方向保守）。
重建前须先在 `EX_RIGHTS_REFERENCE` 落地同 4 行（basis 取 `ex_rights_reference`，附 `prev_close_raw`、`ref_price`、`formula`、`source`）。

## 七、回滚

1. 分区：从 `work/_scratch/limit_daily_backfill_20261223/` 的 4 个 parquet 覆盖回 `data/local_store/meta/limit/daily/`（增量覆盖单文件，不删目录）。
2. manifest：同目录备份的 `daily_manifest.json` / `upper_manifest.json` 覆盖回 `meta/limit/daily/manifest.json` 与 `meta/limit/manifest.json`。
3. 复跑 `tools/limit_residual_check.py check --scope all --asof 2026-12-23` 确认 `violations=0`。
4. 配置：删除 `config/methodology_change_registry.json` 中 `limit_daily_exref_backfill_20261223` 一条。
