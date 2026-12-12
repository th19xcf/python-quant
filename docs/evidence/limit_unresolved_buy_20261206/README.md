# 除权类 unresolved 疑涨停行 can_buy 修正（2026-12-06）

## 一、改了什么

`meta/limit/daily` 全表 `limit_basis='g_share_unresolved'` 共 86 行。本单只改其中 8 行：
当日 `close == high`、收盘比按本地除权参考价推出的涨停价高 0.02–0.31 元（形态即涨停/触板），
把 `can_buy` 由 `True` 置 `False`；`can_sell`、`limit_basis`、`limit_pct`、涨跌停价、收盘原值**全部不动**，
保留 `g_share_unresolved` 以便追溯与日后重算。理由：疑涨停、基准待外部证实。

| 代码 | 除权日 | 收盘 | 本地涨停 | 差（元） | close==high | 处置 |
|---|---|---:|---:|---:|---|---|
| 002592.SZ | 2015-06-02 | 56.83 | 56.78 | 0.05 | 是 | can_buy=False |
| 603661.SH | 2022-07-14 | 31.19 | 30.95 | 0.24 | 是 | can_buy=False |
| 002919.SZ | 2023-05-31 | 39.23 | 39.20 | 0.03 | 是 | can_buy=False |
| 002908.SZ | 2023-06-07 | 16.67 | 16.64 | 0.03 | 是 | can_buy=False |
| 002975.SZ | 2026-05-11 | 105.44 | 105.30 | 0.14 | 是 | can_buy=False |
| 002560.SZ | 2026-05-13 | 12.90 | 12.88 | 0.02 | 是 | can_buy=False |
| 688368.SH | 2026-06-09 | 172.43 | 172.12 | 0.31 | 是 | can_buy=False |
| 300873.SZ | 2026-07-01 | 28.72 | 28.67 | 0.05 | 是 | can_buy=False |
| 600691.SH | 2015-07-09 | 4.09 | 3.89 | 0.20 | 否 | **已于 2026-12-12 定案重建**：*ST 5% 档成立，交易所参考价 4.08、带 [3.88,4.28]、收盘在带内（详见 `docs/evidence/limit_rebuild_20261212/README.md` §六） |

- 另外 77 行 unresolved 属股改 / 复牌类，本单**未动**，仍保持 `can_buy=True`。
  后续核查（`docs/涨跌停股改复牌放行规则核查_2026-12-06.md`）已把其中 5 行
  「已登记除权、当日封涨停」的放行错误置 `can_buy=False`（名单
  `RELEASE_ERROR_LIMIT_UP_UNRESOLVED`），其余保持原样。
- 名单唯一真源：`src/data/limit_board.py::SUSPECTED_LIMIT_UP_UNRESOLVED`（8 项），
  重建时按 `trade_date + ts_code` 命中且 `limit_basis='g_share_unresolved'` 才置 `can_buy=False`，可复现。

## 二、数据流程与校验

- 流程：staging 写候选 → 逐件校验 → `src.data.dataset_contracts.write_dataset` 原子替换正式月分区。
- 涉及 7 个月分区：201506 / 202207 / 202305 / 202306 / 202605 / 202606 / 202607。
- 校验结果：8 行 `can_buy` 变化，`can_buy` 以外的列逐值不变（`drop('can_buy').equals` 全等）；
  行数、键唯一、`limit_pct/limit_up_price/limit_down_price` 空值数与改动前一致；变更集合恰为这 8 个键。
- 全局复核：`g_share_unresolved` 86 行 = `can_buy=True` 78 + `can_buy=False` 8。
- manifest 回写：`meta/limit/manifest.json` 与 `meta/limit/daily/manifest.json` 的 7 件
  `rows/bytes/sha256` 均与磁盘一致。
- 只读检测：`tools/limit_residual_check.py check --scope all` → 16,241,598 行、
  违规 13（全部既有 `price_missing_for_pct`，无新增）、缺除权日 0。
- 单测：`tests/test_limit_board_marks.py` 新增疑涨停禁买、非名单不受影响、名单范围 3 条；
  `test_limit_table_rules / test_limit_table_contract / test_limit_board_prefix / test_limit_residual`
  与 ruff 全绿。

## 三、对 evidence 的影响

- 横截面线 `docs/evidence/be41b07b35a5_2026-12-04`：universe 为 200 只 `000xxx.SZ`（preregistration 固定），
  与本单 8 个代码（002592/603661/002919/002908/002975/002560/688368/300873）交集为空，
  且只改这 8 个 `(code,date)` 的 `can_buy`，故该 evidence 的净收益 / DSR / p **不受影响，无需重跑**。
- 择时线 510050.SH 不在改动集合内，同样不受影响。

## 四、复跑

```powershell
.venv\Scripts\python.exe -m pytest tests/test_limit_board_marks.py tests/test_limit_table_rules.py `
  tests/test_limit_table_contract.py tests/test_limit_board_prefix.py tests/test_limit_residual.py -q
.venv\Scripts\python.exe -m ruff check src/data/limit_board.py tests/test_limit_board_marks.py
.venv\Scripts\python.exe -c "from tools.limit_residual_check import run_check; from pathlib import Path; from datetime import date; print(run_check(Path('data/local_store'),'all',date(2026,12,6))['limit_daily'])"
```
