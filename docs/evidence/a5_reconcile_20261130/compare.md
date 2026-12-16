# A5 与 limit-check 定期比对记录

生成时间：2026-11-30T16:52:33

## 结论

- limit-check 涨跌停价契约违规：0 行
- A5 收盘越界：1646 行（对拍 16,198,261 行）
- limit-check 收盘越界（非豁免）：204 行（对拍 16,208,311 行，豁免 1,465 行）
- 差额 1442 行 = limit-check 多出的白名单；A5 独有 1442 行 / limit-check 独有 0 行

## 口径差异

| 检查 | 回答的问题 | 白名单 |
|---|---|---|
| limit-check 契约 | 涨跌停价自身是否 prev_close×pct 四舍五入到分 | 无 |
| limit-check 收盘 | 收盘是否落在涨跌停带内 | 停牌/除权/新股/退市/ST切换/长停复牌/股改/板块边界 |
| A5 | 收盘是否落在涨跌停带内（独立对拍） | limit_pct 空/停牌/价格空 |

判定：两套检查底层不等式与 0.005 容差一致；limit-check 收盘越界集合应完全包含于 A5 越界集合，差额即 limit-check 多出的白名单行。

## limit-check 豁免构成

- resume_after_long_suspension: 607
- g_share_reform: 570
- ex_rights: 141
- delist_period: 104
- prev_close_source_mismatch: 23
- st_switch: 20
