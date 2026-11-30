# 语义契约第 7 轮：期货价格列 variety→quote_unit 映射（2026-11-30）

收掉第 5/6 轮遗留的 2 项：`futures_continuous` 与 `futures_roll_events` 的 6 个价格列
（`close_raw/settle_raw/close_adj`、`from_close_prev_day/to_close/from_close_same_day`）。
准入 **通过 47 / 缺项 0**。未改任何数据行。

## 一、落点

- 映射文件：`config/futures_quote_units.json`（按交易所分组，含品种代码→中文名、交易所级
  `default_quote_unit` 与 `quote_unit_overrides`，解析顺序写在 `resolve_rule`）。
- 契约：`src/data/dataset_contracts.py` 中 6 列 `units` 写
  `随品种（见 config/futures_quote_units.json）`，`unit_unknown` 清空。
- 单列无法承载逐行单位，故列级只声明「随品种」并指向映射；读数时按 `variety` 查该文件。

## 二、证据来源（均为交易所官方口径）

| 交易所 | 覆盖品种数 | 报价单位结论 | 来源 |
|---|---|---|---|
| CFFEX 中金所 | 8 | IF/IH/IC/IM=指数点；T/TF/TS/TL=元（每百元面值净价） | 中金所合约文本（cffex.com.cn/cn/hs300.html、/cn/10t.html） |
| SHFE 上期所 | 20 | 默认元/吨；AU 元/克、AG 元/千克 | 上期所日周数据说明（黄金元/克、白银元/千克，其余列名品种元/吨） |
| INE 能源中心 | 5 | 默认元/吨；SC 元/桶、EC 指数点 | INE 日周数据说明 + EC 合约文本 |
| DCE 大商所 | 23 | 默认元/吨；JD 元/500千克、FB 元/立方米、BB 元/张、LG 元/立方米 | 大商所延时行情说明（dce.com.cn/dce/channel/108） |
| CZCE 郑商所 | 28 | 全部元/吨 | 郑商所合约文本（含 PL 丙烯、SO 葵花籽油） |
| GFEX 广期所 | 6 | SI/LC/PS/LI 元/吨；PT/PD 元/克 | 广期所延时行情说明 + 铂/钯合约文本 |

品种代码清单另与 `akshare 1.19.1` 的 `futures_rule(date='20261127')`（交易所合约规则汇总）
逐一核对；当前落盘的 10 个品种（IF/IH/IC/IM/T/TF/TS/TL/AG/SC）同时与本地
`futures_contracts.quote_unit` 交叉验证一致（指数点/人民币元/人民币元每千克/人民币元每桶）。

## 三、准入前后

```
改前：47 数据集 | 通过 45 / 缺项 2  | ① 单位未决 2 表
改后：47 数据集 | 通过 47 / 缺项 0  | ① 单位未决 0 表
```

## 四、验证与回滚

- `tests/test_semantic_contracts.py`、`tests/test_dataset_admission.py` 共 14 项通过；
  新增映射结构校验（六交易所齐全、每个品种可解析出单位、当前落盘品种全覆盖）。
- 数据未读写；回滚回退 `dataset_contracts.py` 与删除 `config/futures_quote_units.json` 即可。
