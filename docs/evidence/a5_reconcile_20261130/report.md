# A5 与 limit-check 定期比对 + A5 越界归因（2026-11-30）

对应台账 TODO-0004（DP-37 定期比对）与 TODO-0006（735 行 unexplained 归因）。

## 一、两套口径的分工（先把差异说清）

| 检查 | 回答的问题 | 白名单 |
|---|---|---|
| `limit-check` 契约 | 涨跌停价自身是否 `prev_close×(1±pct)` 四舍五入到分，且 `down≤prev≤up` | 无（仅跳过 prev_close/pct/价格为空） |
| `limit-check` 收盘 | 收盘是否落在当日涨跌停带内 | 停牌/除权/新股/退市/ST 切换/长停复牌/股改/板块边界 |
| `l0-health` A5 | 收盘是否落在当日涨跌停带内（独立对拍，不复用契约检查） | 仅 limit_pct 空 / 停牌 / 涨跌停价空 |

两者底层不等式与 0.005 半分容差**完全一致**，因此 limit-check 的收盘越界集合必然是 A5 越界集合的子集，差额 100% 来自白名单广度，不存在两套判据互相矛盾。

## 二、比对结论（当前数据，2026-11-30）

| 项 | 数值 |
|---|---:|
| limit-check 涨跌停价契约违规 | **0** |
| A5 收盘越界 | **1,646**（对拍 16,198,261 行） |
| limit-check 收盘越界（非豁免） | **204**（对拍 16,208,311 行，豁免 1,465 行） |
| 差额（= limit-check 多出的白名单） | **1,442** |
| A5 独有 / limit-check 独有 | 1,442 / **0**（子集性质成立） |

limit-check 豁免构成：长停复牌 607、股改复牌 570、除权 141、退市整理 104、前收来源不一致 23、ST 切换 20。

> 基线 CSV `docs/evidence/a5_reconcile/a5_reconcile_rows.csv` 生成于 14:08，A5=1,676；限价表于 14:23 重建后，302132.SZ 的 30 行已按创业板 20% 计算，当前 A5=1,646（1,676−30）。

## 三、1,676 行最终构成

保留历史基线已定性的 1,241 行，仅重分 735 行 unexplained，并纠正两类误判。

| 类目 | 行数 | 处置 |
|---|---:|---|
| 长停复牌（≥30 日） | 607 | whitelist |
| 股改复牌（G 股） | 579 | whitelist |
| 除权除息（收益分配表有记录） | 150 | whitelist |
| 退市整理期 | 104 | whitelist |
| 短停复牌（3~29 日，有停牌逐日证据） | 72 | whitelist |
| 退市整理期（名称不含 ST，原 `st_label_mismatch` 改判） | 45 | whitelist |
| 除权未入收益分配表 | 40 | backfill |
| 限价口径错（302132，限价表已重建修复） | 30 | fixed |
| ST 5% 档不符（重整/风险警示切换等） | 21 | backfill |
| ST 实施/撤销首日 | 16 | whitelist |
| 前收舍入差一分 | 7 | whitelist |
| 北交所前身新三板（2021-11-15 前） | 5 | whitelist |
| **合计** | **1,676** | |

两处改判/修复：
- `st_label_mismatch` 43 行实为 `*欣泰`/`*金亚` 退市整理/退市程序（`delist_consolidation`），名称不含 "ST" 被误判，并入退市整理期；再加 2 行退市整理期，共 45。
  - 口径对齐：这 43 行是 A5 全量违法集口径；limit-check 204 行口径下对应的只有 39 行（另 4 行已被 limit-check 的退市整理/ST 切换/长停白名单豁免）。`delist_consolidation` 含强制退市复牌期与退市整理期，交易所均按 10% 限幅。详见 `docs/evidence/st_pending_20261130/report.md` §2.1。
- `limit_pct_wrong` 30 行均为 302132.SZ，限价表重建后按 20% 计算，当前不再越界。

## 四、735 行 unexplained 构成

| 类目 | 行数 | 处置 | 依据 |
|---|---:|---|---|
| 股改复牌（G 股） | 579 | whitelist | 2005-2007 股改复牌日不设涨跌幅（564 行当日名含 G，15 行名称史含 G） |
| 短停复牌（3~29 日） | 72 | whitelist | 停牌逐日台账证明确有停牌，复牌日价格基准重估 |
| 除权未入收益分配表 | 40 | backfill | 单日幅度超涨跌幅上限（非交易可得），收益分配表无该次 ex_date |
| ST 5% 档不符 | 21 | backfill | ST 标的实际幅度超 5% 档，多为重整/风险警示切换，待逐案补事件 |
| 除权除息（有记录） | 9 | whitelist | ex_date 命中（含除权日前一日） |
| 前收舍入差一分 | 7 | whitelist | 前收带分位小数，按全精度重算差一分（既定口径，不改） |
| 北交所前身新三板 | 5 | whitelist | 2021-11-15 北交所开市前为新三板，无涨跌幅限制 |
| 退市整理期 | 2 | whitelist | 退市整理期不适用 ST 5% 收窄 |
| **合计** | **735** | | |

735 归零为 0 行的「仍未归因」：所有行均落到可复核的类目。仍有 61 行属 `backfill`（40 除权缺记录 + 21 ST 档），需补收益分配记录/重整事件后才能真正闭合，已单列不混入白名单。

## 五、当前全量重新归因（1,646 行，供季度比对）

不复用历史定性、对当前数据全量归因：股改复牌 889、长停复牌 241、除权（有记录）154、退市整理 151、短停复牌 72、前收舍入 53、除权未入表 40、ST 档 21、ST 切换 16、北交所前身 9。差异来自新归因对全部行生效并优先识别舍入/股改，非口径冲突。

## 六、复跑

```bash
# 比对 + 当前全量归因
.venv/Scripts/python.exe tools/a5_limit_reconcile.py --mode all \
  --root data/local_store --output-dir work/a5_reconcile/current_20261130

# 历史基线 1,676 行归因（保留原定性，只细分 unexplained）
.venv/Scripts/python.exe tools/a5_limit_reconcile.py --mode attribute \
  --root data/local_store --baseline-csv docs/evidence/a5_reconcile/a5_reconcile_rows.csv \
  --output-dir work/a5_reconcile/baseline_20261130
```

产物：`work/a5_reconcile/current_20261130/`（`compare.json/.md`、`attribute.json/.md`、`a5_attribution_rows.csv`）与 `work/a5_reconcile/baseline_20261130/`。

定期化：已挂入 `tools/ops_daily_chain.py` 的季度步骤（1/4/7/10 月 1 日），DP-37 要求的「每季度一次」由此自动执行。
