# double_run 自相矛盾核查（600547.SH 2026-12-08 volume 差 0.02）

只读排查，未改代码、未动 `data/`、未跑日更。结论：**不是浮点噪声，也不是我方算错，是通达信源端 `.day` 在今日 16:32（build 写盘）与 17:20（日更双跑 pass）之后、夜间单跑之前被重新同步，该条成交量的原始 uint32 由 90,866,726 改成 90,866,728。**

## 1. 比对口径与容差（文件 + 行号）

- 配置：[daily_audit_gates.json](file:///e:/code/python/quant/config/daily_audit_gates.json#L29-L40) `double_run.tables[quotes_daily]`：`aggregate=true`、比对键 `(ts_code, date)`、**`round_decimals: 6`**、窗口最近 20 个交易日。
- 比对实现：[daily_audit_gate.py](file:///e:/code/python/quant/tools/daily_audit_gate.py#L74-L99) `_cell` / `_row_strings`；[compare_frames](file:///e:/code/python/quant/tools/daily_audit_gate.py#L112-L139) 用 `Counter` 做行多重集差分；[（aggregate 分支）](file:///e:/code/python/quant/tools/daily_audit_gate.py#L476-L473) 与 [_compare_one](file:///e:/code/python/quant/tools/daily_audit_gate.py#L439-L473) 落 `stored_digest` / `recomputed_digest`，不等即追加 failure。
- **口径是「字符串精确等值」**，不是数值容差：`_cell` 对浮点做 `repr(round(value, 6))`，两侧字符串逐字符相同才算同值。所以容差 = `round(x, 6)` 的舍入分辨率（volume 单位是手，1e-6 手 = 1e-4 股），远细于字段精度，属"归一 IEEE754 尾差"而非业务容差（见 [daily_audit_gate.py:L76-L79](file:///e:/code/python/quant/tools/daily_audit_gate.py#L76-L79) 注释与配置 basis）。

## 2. 两个值各自来自哪条路径（定位到换算步骤）

两条路径共用同一份换算代码，差异只在**读取时刻的源端整数**：

| 侧 | 值（手） | 来源 | 换算步骤 |
|---|---|---|---|
| 本地正式产物 | 908667.26 | `data/local_store/quotes/stock/sh/600547.SH.parquet`（mtime 2026-12-29 16:32:55） | raw=90,866,726 股 ÷100 |
| 通达信重算 | 908667.28 | `h:\zxzq\vipdoc\sh\lday\sh600547.day` 记录 `20261208`（mtime 2026-12-29 20:33:29），volume 字段 uint32 = 90,866,728 | raw=90,866,728 股 ÷100 |

换算链（两条路径同一份）：
1. `.day` 记录解析：`date,u4 / open,high,low,close(f4) / amount(f4) / volume(u4)`，见 [tdx_day_parser.py](file:///e:/code/python/quant/src/data/tdx_day_parser.py#L236-L274) `_decode_records`；
2. 成交量还原为「手」：[`_resolve_volume`](file:///e:/code/python/quant/src/data/tdx_day_parser.py#L131-L154)，个股 `volume_in_hand=False` → `np.where(is_hand, raw_vol, raw_vol/100.0)`，即 `90,866,728/100 = 908667.28`；
3. `build_frame` → [`_normalize_kline(volume_unit='hand')`](file:///e:/code/python/quant/src/data/sources/base.py#L186-L190)：入参已是手，`_convert_kline_volume` 不再除 100；`volume` 不参与 `qfq_factor/hfq_factor` 复权缩放（只价格列受因子影响）。
4. 同一记录的 `amount`（float32）= 2,272,901,376，与正式产物一致；**只有 volume 差 2 股**，说明源端只修了这一列。

## 3. 为什么同一天一个 pass 一个 fail

时间线（本机实测 mtime）：

- 16:32:55 日更 build 写盘 `600547.SH.parquet`，当次 `.day` 该条 raw=90,866,726 → 存量 908667.26；
- 17:20 日更第 67 步双跑：读到的仍是 raw=726，与存量逐值相同 → **pass**；
- 20:33:29 通达信客户端重新同步，`sh600547.day` 被重写，该条 raw 变为 90,866,728（其余窗口内记录逐值未变，故只红这一行）；
- 夜间单跑（≥23:16 的 `logs/daily_20261229_console.log`）用新 `.day` 重算 → 908667.28 ≠ 908667.26 → **fail**。

排除项：
- **不是浮点表示**：raw 是 uint32 整数，`/100` 在 float64 下两侧都是两位小数的精确十进制写法，`round(...,6)` 也归一不了 0.02；0.02 手 = 2 股，相对差 2.2e-8，恰是「同一量级、不同整数」的指纹；
- **不是单位换算分叉**：两条路径同一 `_resolve_volume` 分支（都没有触发"以手存储"的启发式，否则值会是整数）；
- **不是并发写未完成**：parquet 与 `.day` 相差约 4 小时，且 17:20 已 pass。

最小复现（只读，两个命令）：
```
.venv\Scripts\python.exe tools\daily_audit_gate.py --mode double-run --root data\local_store --only quotes_daily --json
.venv\Scripts\python.exe -c "import numpy as np;from pathlib import Path;p=Path(r'h:\zxzq\vipdoc\sh\lday\sh600547.day');d=np.frombuffer(p.read_bytes()[-32*5429:],dtype=np.dtype([('date','<u4'),('o','<f4'),('h','<f4'),('l','<f4'),('c','<f4'),('amt','<f4'),('volume','<u4'),('r','<u4')]));r=d[d['date']==20261208][0];print(int(r['volume']),int(r['volume'])/100)"
```

## 4. 影响判定

- **不会掩盖真错误，也不会把真数据判据弄红到失真级别**：它是门禁把「源端盘后修订」当成不一致暴露出来，灵敏度高于业务意义；差异 0.02 手（2 股），对成交额/换手/流动性类下游不改任何判定，也不触及任何「整手」级错误（真错误量级 ≥100 股 = 1 手）。
- **不建议为了消红而放宽容差**：把 `round_decimals` 或加绝对容差到能吞 0.02，会同时吞掉 0.01~0.02 手级的整手级真错，属于「下调阈值」禁区。若源端盘后修订常态化，正确处理是「源 `.day` mtime 变了就先重建该票再比」，把这类差异归为 `source_revised` 记录项而不是 fail；**不要**改成"整数量纲比较"——两侧整数股本身也不同（726 vs 728），改成整数比对照样红，且会丢掉对 `amount` 等浮点列的等价性检查。

## 5. 最小修法（一句话）与级别

**修法**：不放松门禁，重跑一次 `600547.SH` 的增量构建让存量按内容判定取源端（`_merge_incremental` 现已按 `volume` 内容差异 `take_source`，本单只读未执行），下一轮日更也会自动修。

**级别**：不属于「会算错数值」——差 2 股 / 0.02 手（相对 2.2e-8），低于成交量字段任何可见精度；属门禁与源端同步时序造成的噪声红。
