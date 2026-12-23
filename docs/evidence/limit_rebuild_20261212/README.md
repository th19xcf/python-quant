# 涨跌停 73 行重建 / 3 只缺除权日 / 30 条中 9 条公司行为 复核（2026-12-12）

只读复核 + 有证据才写。本轮**未写入任何 `limit_daily` / `stock_dividend` / 因子数据**：
73 行中原可本地重建的 24 行已于 2026-12-11 重建并落在现行表内，其余 49 行与 2 只缺
除权日、9 条公司行为均**核不到交易所原始依据**，按硬约束标 known-gap，不臆造、不占位。

## 一、73 行重建后状态（`docs/evidence/limit_fix_20261202/residual_73.csv`）

逐行对照现行 `meta/limit/daily` 后状态（明细 `limit_73_status_20261212.csv`）：

| 状态 | 行数 | basis | 说明 |
|---|---:|---|---|
| 已重建、收盘在带内 | 22 | `board` | 行情 `pre_close` 为交易所除权调整后前收，按板块幅度复算，收盘落带内 |
| 已重建、收盘在带内 | 1 | `cash_div_ex_reference` | 000776.SZ 2010-05-07，交易所除息参考价 41.58（TD-A-17） |
| 已重建、收盘在带内 | 1 | `share_change_derived` | 000536.SZ 2014-09-25，交易所除权参考价 30.16（TD-A-17） |
| known-gap：缺参考价 | 32 | `g_share_unresolved` | 股改/重整/未登记除权，本地与行情均无对价或参考价；定性后 25 未触界、2 临界、5 触界 |
| known-gap：缺参考价 | 17 | `resume_reference_reset` | 长停/重整复牌首日，交易所重设参考价，行情 `pre_close` 仍为停牌前收盘；定性后 2 行公告不设限、1 未触界、14 触界 |
| **合计** | **73** | | **24 已重建、全部在带内（0 越界）；49 已定性 = 2 制度不设限 + 26 未触界 + 2 临界 + 19 触界，known-gap 21** |

- 24 行已重建且 `close` 全部落在 `[limit_down-0.005, limit_up+0.005]`，无一条
  `rebuilt_out_band`；本轮不改这 24 行，也无其它历史行被触碰。
- 49 行**不可用本地数据重建**：逐行核对行情 `pre_close` 与 `limit_daily.prev_close`
  完全相等（`pre_vs_prev=0`），即行情也未对这些事件做除权调整；用该前收推出的
  涨跌停带不含当日收盘（股改/复牌参考价被交易所一次性重估）。缺证据逐行列于
  `known_gap_49_limit_rows.csv`（需交易所当日除权参考价 / 股改重整对价公告）。
- 2026-12-12 同日已按制度口径逐行定性（`docs/evidence/涨跌停49行制度口径定性_2026-12-12.md`）：
  2 行有公告原文证明属「新增股份上市日不设涨跌幅」（000738.SZ 2010-10-15、
  600225.SH 2010-07-16），已改标 `no_limit_new_share_listing` 并退出 known-gap；
  26 行收盘严格位于当日最低与最高之间，收盘不可能等于涨跌停价，标注「不影响当日
  判定」；19 行触界 + 2 行临界仍缺交易所当日除权参考价，known-gap 收窄为 21 行。

## 二、3 只缺 `ex_date`

| 代码 | 结论 | 依据 |
|---|---|---|
| 920138.BJ | **已完成** | `stock_dividend` 带 `ex_date=2026-12-10 / record_date=2026-12-09`；行情 2026-12-09 收 25.85 → 2026-12-10 `pre_close=25.50`（差 0.35=每股分红），`stock_adj_factor` 2026-12-10 起 qfq 0.98646→1.0、hfq 1.0→1.013725，事件已计入 |
| 603435.SH | known-gap | 2026-12-02~2026-12-11 行情 `pre_close` 逐日等于上一交易日收盘（0 处跳空），分红尚未实施；进度仅到「股东大会决议通过」，无实施公告 |
| 688835.SH | known-gap | 同上，行情无除权跳空，未实施 |

- 603435 / 688835 缺的证据：巨潮/交易所**权益分派实施公告**（含除权除息日）。
  未发布前不写 `ex_date`、不重算因子。
- 920138 的因子已在 2026-12-10 除权日重建完成，无需再改。

## 三、30 条中待核的 9 条公司行为

9 条（`a5_residual_30.csv` 的 ① 类）逐条复算（明细 `corporate_action_9_20261212.csv`）：

- 9/9 的 `stock_dividend` 记录（`ex_date` + 现金/送转分量）与行情 `pre_close` 完全自洽：
  `(前一日收盘 - 现金)/(1+送转)` **精确复现行情 `pre_close`**，说明公司行为记录本身无误。
- 但按该参考价 `× (1±幅度)` 四舍五入得到的涨停价仍比当日收盘低 **0.02~0.31 元**
  （9/9 `diff>0.01`），即交易所当日实际限价高于按记录复算值——**属交易所参考价/限价
  口径差，非记录错误**，本地无法复现。
- 定性：9 条统一判「①参考价口径差（记录正确、需交易所原始涨停价）」，均**不可用
  本地数据回填**；缺的同一项证据=**交易所当日除权参考价/涨停价**（9 个日期）。
- 600691.SH 已于 2026-12-12 定案并重建（见 §六）：*ST 5% 档成立，错因是行情
  `pre_close=3.69697` 为复权口径、非交易所参考价；公告参考价 4.08 下收盘 4.09 在带内。

## 四、复跑

```powershell
.venv\Scripts\python.exe tools\limit_residual_check.py check --scope all --asof 2026-12-12
.venv\Scripts\python.exe work\limit_73_status_20261212.py
.venv\Scripts\python.exe work\emit_evidence_20261212.py
.venv\Scripts\python.exe -m pytest tests/test_limit_residual.py tests/test_limit_board_marks.py -q
```

2026-12-12 基线：`limit_daily` 16,269,493 行，`price_missing_for_pct` **13 行**（均为
上市/重新上市首日无前收、`can_buy=can_sell=false`，与本 73 行无交集）；`stock_dividend`
未登记缺除权日 **2 行** = `600036.SH` 2026-06-30、`920433.BJ` 2021-03-31（2026-12-12
复核更正：603435/688835 本就在 unresolved 清单内，不属「未登记」）。73 行定性轮未改
数据；can_sell 修复见第五节，残差仍与 2026-12-11 持平未变差。

## 五、2026-12-12 can_sell 只禁卖修复（21 行）

**改了什么**：`src/data/limit_board.py` 新增名单 `MISSING_REFERENCE_LIMIT_UNSELLABLE`
（21 项 = 19 行触界 + 2 行临界，其中 13 行一字），在 `can_sell` 之后只把名单命中的
`_unresolved` / `_is_resume` 行置 `False`；`can_buy`、`limit_basis`、置空的涨跌停价
全部不动。名单依据 `docs/evidence/涨跌停21行可卖判定核查_2026-12-12.md`：修复前这 21 行
`can_sell` 全为 `True`，撮合按次日开盘成交，13 行一字若方向为跌停即在跌停板上虚假成交。

**为什么用名单而不是按 basis 一刀切**：同为 `resume_reference_reset` /
`g_share_unresolved` 的其余行当日收盘严格在本地幅度带内（未触界），一刀切会误禁
合法卖出；只有这 21 行当日价格触界/临界、无法排除封跌停。

**数据**（staging → 逐件校验 → `write_dataset` 原子替换 12 个月分区）：

- 21 行 `can_sell` 由 `True` 全部改为 `False`；`can_buy` 21/21 仍为 `True`，
  涨跌停价 42 格仍为空。
- 全表 16,269,493 行不变；其余 252 个月分区 sha256 逐字节不变（`work/` 快照对比）。
- `meta/limit/manifest.json` 12 件 `rows/bytes/sha256` 回写、`rules` 补
  `missing_reference_sell`；`meta/limit/daily/manifest.json` 与 `auto_register.json` 同步。
- 逐行清单（日期 / 代码 / 分类 / basis / 前后值）：`can_sell_fix_21_20261212.csv`。

**校验**：`pytest tests/test_limit_board_marks.py tests/test_limit_table_rules.py
tests/test_limit_table_contract.py tests/test_limit_board_prefix.py
tests/test_limit_residual.py` 104 例通过；`limit_residual_check check --scope all
--asof 2026-12-12` → 16,269,493 行、违规 13 行（全部既有 `price_missing_for_pct`）、
缺除权日 2 行，与修复前一致。

**已知阻塞**：`tools/build_limit_board.py` 全量重建当前会在 `EX_RIGHTS_REFERENCE`
守卫处失败——上游行情已把 000536.SZ 2014-09-25、000776.SZ 2010-05-07 的 `pre_close`
改成除权调整后前收（30.1649 / 41.58），与注册表登记的原始前收（33.55 / 43.58）
不一致，守卫按设计拒绝复算。本轮未动该守卫，只对受影响分区做定点补丁。

**复跑**：

```powershell
.venv\Scripts\python.exe work\limit_can_sell_fix_20261212\snapshot_before.py
.venv\Scripts\python.exe work\limit_can_sell_fix_20261212\apply_patch.py --allow-standalone --standalone-reason "limit can_sell 21 行修复"
.venv\Scripts\python.exe tools\build_partition_manifest.py --only limit_daily
.venv\Scripts\python.exe work\limit_can_sell_fix_20261212\verify_patch.py
```

## 六、2026-12-12 600691.SH 2015-07-09 定案重建（1 行）

**证据**：上海证券报 2015-07-03《阳煤化工股份有限公司资本公积金转增股本实施公告》
（临2015-052，证券简称与落款均为 `*ST阳化`，5% 档成立）——转增仅向除阳煤集团外
其他股东每 10 股转增 3.2 股，总股本 1,467,856,020→1,756,786,906 股（实际增加
288,930,886 股 = 19.68%），原文「**除权参考价格=前收盘价格/(1+19.68%)**」。

**错因**：本地用行情 `pre_close=3.69697` 当参考价，该值是复权因子 1/1.32
（定向转增对个人股东 1.32 倍）重算的持有者口径。交易所参考价 = 4.88/1.1968 =
4.0775→4.08；`*ST` 5% 带 = [3.88, 4.28]，与当日 open=low=3.88、high=4.26、
close=4.09 完全吻合。真实涨幅 +0.25%（4.09/4.08），**+10.63% 是复权前收口径的
持有者收益，不是当日交易所带宽**——档位判定本身没有错。

**改动**（`src/data/limit_board.py::EX_RIGHTS_REFERENCE` 新增该行，附
`prev_close_quote=3.69697` 守卫上游漂移；重建结果与现行分区差异恰 1 行）：

| 字段 | 改前 | 改后 |
|---|---|---|
| `prev_close` / `prev_close_source` | 3.69697 / `quote` | 4.08 / `ex_rights_reference` |
| `limit_pct` / `limit_basis` | 空 / `g_share_unresolved` | 0.05 / `share_change_derived` |
| `limit_up_price` / `limit_down_price` | 空 / 空 | 4.28 / 3.88 |
| `touch_down` | 空 | true（最低 3.88 = 跌停） |
| `can_buy` / `can_sell` | true / true | true / false（开盘即跌停，既有「开盘价触板」规则） |

**范围与校验**：`limit_daily_201507.parquet` sha256 `4ea8ad81…`→`91150b74…`，
其余 263 个分区 sha256 逐字节不变；全表 16,269,494 行不变；父/目录 manifest 回写。
`limit_residual_check check --scope all --asof 2026-12-12` → `violations=0`；
`pytest tests/test_limit_board_marks.py tests/test_limit_residual.py
tests/test_limit_table_rules.py tests/test_limit_table_contract.py
tests/test_limit_board_prefix.py tests/test_pending_items.py` 127 例通过。
逐字段对照 `fix_600691_20261212.csv`；复现
`work/_scratch/limit_600691_fix_20261212/rebuild_201507.py --apply --allow-standalone
--standalone-reason "600691 2015-07-09 档位定案重建"`。

