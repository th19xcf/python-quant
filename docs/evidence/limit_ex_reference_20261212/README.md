# 600317.SH / 601258.SH 除权日交易所参考价核定（2026-12-12）

**范围**：两行「本地两套记录互相矛盾」的除权日——`600317.SH 2014-06-16`、
`601258.SH 2019-12-30`。先列本地各记录数值，再查公告原件，能定即写入
`EX_RIGHTS_REFERENCE` 并按 DG-35 重建受影响月分区；本轮两行均**证据确凿、已定**。

## 一、矛盾在哪（本地记录，逐项数值）

| 项 | 600317.SH 2014-06-16 | 601258.SH 2019-12-30 |
|---|---|---|
| `stock_dividend` | 两行同 `ex_date`：`sina_verified` 现金 0.2 + 送转 2.0；`audit_fix_20261110` 现金 0.329、送转 0。合计现金 **0.529**、送转 **2.0** | 原始层 现金 0.0 / 送转 **0.56416**；有效层 `cash_div_fix=0.04`、`share_div_fix=0.0` |
| 复权因子推导 | qfq 0.2934120→0.9430677、hfq 2.505425→8.052789，比例 **3.21413**=7.94/2.470333 | hfq 5.022455→5.163933，比例 **1.028169**=1.46/1.42 |
| `EX_RIGHTS_REFERENCE` | **未登记** | **未登记** |
| 行情 `pre_close` | **2.470333** | **1.42** |
| 矛盾点 | 单用 sina 行算 (7.94−0.2)/3=**2.58**，与行情差 −0.110；两行合计 0.529+2.0 才等于行情/因子 | 原始层算 1.46/1.56416=**0.9335**，有效层算 (1.46−0.04)=**1.42**，两套差 0.4865；行情支持有效层，但 0.04 派现是凑参考价的近似 |

## 二、取证（公告原件）

- **600317**：巨潮 2014-06-10《营口港务股份有限公司2013年度利润分配实施公告》
  （临2014-023）——**每 10 股转增 20 股、每 10 股派发现金红利 5.29 元（含税，每股
  0.529 = 年度 2.00 + 重组过渡期 3.29）**，除权（除息）日 2014-06-16。
  除权参考价=(7.94−0.529)/(1+2.0)=**2.470333→2.47**。
  PDF：`http://static.cninfo.com.cn/finalpage/2014-06-10/64119683.PDF`
- **601258**：巨潮 2019-12-24《*ST庞大关于重整计划资本公积金转增股本事项实施的公告》
  与 2019-12-27《关于资本公积金转增股本除权事项的提示性公告》——每 10 股转增
  5.641598 股，转增股**不向原股东分配**（70,000 万股由重整投资人 1 元/股受让，
  298,874.67 万股按 5.98 元/股抵债），按《上交所交易规则》4.3.2 调整公式：
  前收 1.46>1 且≤5.98，参考价=[(1.46−0)+1×70000/653847.84]÷(1+70000/653847.84)
  =1.4155→**公告明示「调整后的除权（息）参考价格为 1.42 元/股」**。
  PDF：`https://pdf.dfcfw.com/pdf/H2_AN201912231372466758_1.pdf`
- **辅助源**：东财 F10 `BonusFinancing/PageAjax` 两码均 200，601258 `fhyx` 明列
  2019-12-24 实施方案 `10转5.641598`、除权 2019-12-30；巨潮 `p_sysapi1139` 两码
  `resultcode=200 success` 但 `records=[]`（该接口无返回，**非限流**）。
- 东财 F10 原始响落在 `sources/`（`em_f10_*.json`）；公告 PDF 体积大且非仓库惯例，
  只在 `work/exref_evidence_20261212/pdfs/` 本地留存、不入库，按上方 `source_url` 可复取；
  结构化结论见 `ex_reference_evidence_20261212.json`。

## 三、判定与改动

两行参考价均可由交易所公告直接确定，且与行情 `pre_close`、复权因子三者一致：

| 代码 / 日期 | 参考价 | 依据 | 现阶段值 |
|---|---|---|---|
| 600317.SH 2014-06-16 | **2.47** | 10 转 20 派 5.29 元，参考价=(7.94−0.529)/3 | 涨停 2.72 / 跌停 2.22 / close_at_up=true |
| 601258.SH 2019-12-30 | **1.42** | 重整转增公式，公告明示 1.42 | 涨停 1.49 / 跌停 1.35 / 触板未封 |

处理：只写入 `src/data/limit_board.py::EX_RIGHTS_REFERENCE`（两行），**不动
`stock_dividend`**（600317 两行合计已与公告一致；601258 名义比例/0.04 近似非交易所
口径，改它会牵连复权因子与 qfq 下游，属另一条基础表变更）。按 DG-35 一次性重建
`limit_daily_201406`、`limit_daily_201912` 两个月分区。

## 四、前后对照与校验

- 逐字段对照：`fix_600317_601258_20261212.csv`（5 行）。
  - 600317：`prev_close` 2.4703333→2.47、`prev_close_source` quote→ex_rights_reference、
    `limit_basis` board→share_change_derived；涨跌停价 2.72/2.22 不变。
  - 601258：`prev_close` 1.42 不变、`prev_close_source` quote→ex_rights_reference、
    `limit_basis` st→share_change_derived；涨跌停价 1.49/1.35 不变。
- 分区 sha256：
  - `limit_daily_201406.parquet` `833ba517…`→`3ed0da44…`
  - `limit_daily_201912.parquet` `59f11c3c…`→`d995bbad…`
  - 其余 **262 个分区 sha256 逐字节不变**（脚本断言）
- 父 `meta/limit/manifest.json` 回写两分区 `rows/bytes/sha256` 与 `rules.ex_rights_reference`。
- 复核：`limit_residual_check check --scope all --asof 2026-12-12` → 16,269,494 行、
  `violations=0`；缺除权日未登记 2 行（600036.SH/920433.BJ，既有，与本单无关）。
- 单测：`pytest tests/test_limit_board_marks.py tests/test_limit_residual.py
  tests/test_limit_table_rules.py tests/test_limit_table_contract.py
  tests/test_limit_board_prefix.py tests/test_pending_items.py` → **127 例通过**。

## 五、复跑

```powershell
.venv\Scripts\python.exe work\exref_evidence_20261212\fetch_evidence.py      # EM F10 + 巨潮分红
.venv\Scripts\python.exe work\exref_evidence_20261212\dl_pdfs.py             # 下载公告 PDF
.venv\Scripts\python.exe work\exref_evidence_20261212\rebuild_two.py         # dry-run（差异应各 1 行）
.venv\Scripts\python.exe work\exref_evidence_20261212\rebuild_two.py --apply `
    --allow-standalone --standalone-reason "600317/601258 除权参考价定案重建"
```
