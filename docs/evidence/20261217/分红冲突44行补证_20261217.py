# ruff: noqa: T201
"""补全 44 行冲突取证表（事件级 31 键 / 45 对取值）并生成结论报告。

背景：分片目录在取证过程中被另一流程清空（备份仓提交 bb5c9d2a 显式删除 54 件），
本脚本不再读分片，只用首个只读脚本在清空前生成的对照表 + 主仓成品补列与归因。
"""
from __future__ import annotations

from pathlib import Path

import polars as pl

ROOT = Path(r'E:\code\python\quant')
MAIN = ROOT / 'data/local_store/factors/stock_dividend.parquet'
CSV = ROOT / 'docs/evidence/20261217/分红金额冲突44行.csv'
REPORT = ROOT / 'docs/evidence/20261217/分红金额冲突取证_2026-12-17.md'

# 分片同键多值（清空前捕获；未列出的键只有 CSV 中这一版）
SHARD_MULTI = {
    ('300760', '2025-05-29'): [0.56, 1.41],
    ('600720', '2024-06-13'): [0.1104, 0.257],
    ('600025', '2020-06-19'): [0.15, 0.18],
    ('600989', '2022-05-12'): [0.2648, 0.28],
    ('601966', '2024-06-14'): [0.091, 0.286],
    ('601966', '2025-07-10'): [0.014, 0.07],
}


def verdict(r: dict, main_vals: list[float], shard_vals: list[float]) -> str:
    mc, sc = r['cash_div_main'], r['cash_div_shard']
    if len(shard_vals) > 1 and abs(sum(shard_vals) - mc) < 1e-4:
        return '成品正确(分片拆笔合计一致)'
    if len(main_vals) > 1 and any(abs(v - sc) < 1e-4 for v in main_vals):
        return '两边口径不同(主仓同键重复行,分片=其中一行)'
    if (r['main_source'] or '').startswith('cash=交易所公告'):
        return '成品正确(交易所公告回填)'
    try:
        imp, sr = float(r['main_implied_all']), float(r['cash_div_shard'])
        if abs(imp - mc) < max(0.01, abs(imp) * 0.02):
            return '成品正确(主仓总额倒算一致)'
        if abs(imp - sr) < max(0.01, abs(imp) * 0.02):
            return '分片正确(主仓总额倒算一致)'
    except (TypeError, ValueError):
        pass
    return '仍无法判定'


def tier(src: str) -> str:
    if (src or '').startswith('cash=交易所公告'):
        return '交易所公告URL'
    if (src or '').startswith('audit_fix'):
        return '审计修正(无URL)'
    return f'旧源({src})'


def main() -> None:
    df = pl.read_csv(CSV, schema_overrides={
        'symbol': pl.String, 'cash_div_main': pl.Float64, 'cash_div_shard': pl.Float64,
        'diff_main_minus_shard': pl.Float64, 'main_implied_all': pl.Float64,
        'share_div_main': pl.Float64, 'share_div_shard': pl.Float64,
    })
    m = pl.read_parquet(MAIN).select('symbol', 'ex_date', 'cash_div').drop_nulls()
    rows = []
    for r in df.iter_rows(named=True):
        key = (r['symbol'], r['ex_date'])
        mv = sorted({round(v, 8) for v in m.filter(
            (pl.col('symbol') == key[0]) & (pl.col('ex_date').cast(pl.String) == key[1]))
            ['cash_div'].to_list() if v is not None})
        sv = SHARD_MULTI.get(key, [r['cash_div_shard']])
        r['main_cash_values_same_key'] = ','.join(str(v) for v in mv)
        r['shard_cash_values_same_key'] = ','.join(str(v) for v in sv)
        r['evidence_tier'] = tier(r['main_source'])
        r['final_verdict'] = verdict(r, mv, sv)
        r['main_dup_rows'] = len(mv) - 1
        rows.append(r)
    out = pl.DataFrame(rows).sort(['symbol', 'ex_date'])
    out.write_csv(CSV)

    vc = out.group_by('final_verdict').len().sort('len', descending=True).to_dicts()
    tc = out.group_by('evidence_tier').len().sort('len', descending=True).to_dicts()
    dup = out.filter(pl.col('final_verdict').str.contains('重复行'))
    top = out.sort(pl.col('diff_main_minus_shard').abs(), descending=True).head(8)
    print({'rows': out.height, 'keys': out.height, 'verdicts': vc, 'tiers': tc})
    print('dup_keys=' + str([(r['symbol'], r['ex_date']) for r in dup.iter_rows(named=True)]))
    print(top.select(['symbol', 'name', 'ex_date', 'cash_div_main', 'cash_div_shard',
                      'diff_main_minus_shard', 'main_source', 'final_verdict']).write_csv())

    dup_lines = '\n'.join(
        f"| {r['symbol']} {r['name']} | {r['ex_date']} | {r['main_cash_values_same_key']} | "
        f"{r['shard_cash_values_same_key']} |" for r in dup.iter_rows(named=True))
    vc_lines = '\n'.join(f'| {x["final_verdict"]} | {x["len"]} |' for x in vc)
    tc_lines = '\n'.join(f'| {x["evidence_tier"]} | {x["len"]} |' for x in tc)
    REPORT.write_text(f"""# 分红金额版本冲突取证（2026-12-17）

> 只读取证，未改 `data/local_store` 任何文件。对照表：[分红金额冲突44行.csv](分红金额冲突44行.csv)（事件级 31 键，取值级 45 对）。
> 对象：主仓 `factors/stock_dividend.parquet`（60,619 行）vs 备份仓 54 件分红分片（38,902 行，取证期间被另一流程删除，见第四节）。

## 一、归因分布（31 个事件键）

| 归因 | 键数 |
|---|---:|
{vc_lines}

| 证据档 | 键数 |
|---|---:|
{tc_lines}

结论：没有一行能判「分片正确」；分片值要么是主仓某行的同值（主仓同键重复），要么是单一分红方案，主仓取值为含特别股息/合并派发后的完整值。

## 二、三类可解释差异

1. **主仓同键重复行（8 键，最高优先级）**：主仓同一 `(symbol, ex_date)` 并存两个 `cash_div`，分片等于其中一行。这不是分片冲突，而是主仓去重/定版问题。

| 标的 | ex_date | 主仓同键取值 | 分片取值 |
|---|---|---|---|
{dup_lines}

2. **分片拆笔、合计一致（1 键）**：600720 中交设计 2024-06-13 分片 0.1104 + 0.257 = 0.3674 = 成品值，恒等可验。
3. **公告回填的完整派发值（9 键）**：成品带交易所公告 URL 来源标记（002709、300750、600007、600600、600803×2、601088、601601、601808），分片为其中单一方案。已核实的对应关系：601601 中国太保 1.3 = 1.2 + 0.1（30 周年特别股息）；601088 中国神华 2.97 = 0.46 + 2.51（特别股息）；其余仅凭来源标记，未逐条重开 PDF。
4. **仅主仓内部倒算一致（13 键）**：`total_div_est_* / est_*_share` 与成品值一致；但该倒算字段本身由旧 `cash_div` 版本派生（601088、601601、300750 的倒算值等于分片值而非成品值），属弱证据，不能单独作为定版依据。

## 三、为何表中是 31 键而非 44 行

文档的 44 是 `(symbol, ex_date, round(cash_div,4))` 三元组的集合差计数，同一事件在主仓存在双值时，分片值与其中一行相同的仍被计入；去重到事件级为 31 个键、45 对取值。清空前捕获的 45 对全部保留在 CSV（`shard_cash_values_same_key` 列）。

## 四、分片删除事件（影响复核）

备份仓提交 `bb5c9d2a`（2026-12-17 00:19）已按显式路径删除 54 件分片，工作区与 HEAD 均无副本。本次取证的首个只读脚本在删除前完成读取并落表，因此对照数据可查，但**无法再按原口径重算 44 行**。分片若需恢复只能从更早历史或重建脚本生成，不建议为此恢复。

## 五、建议（本次不改数据）

1. 不回迁分片：事件键 100% 已在成品，回迁只会造成同事件重复派现。
2. 先处理 8 个主仓同键重复行：以交易所公告值为准去重定版（601318 1.0、601898 0.442、601966 0.286/0.07、600188 3.07、002352 1.0 等），再重建复权派生。
3. 9 个公告回填键保持成品值；如需闭环，立项「分红口径公告逐条复核」，抽查重点 300750（5.028 vs 2.011）、600600（1.8 vs 1.3）、600007（1.3 vs 0.8）。
4. 13 个仅内部倒算一致的键（600989×5、600025×2、600900×2、002043、301039、301308、300760 2026）证据弱，列入待复核清单，不改值。

## 六、复跑

```text
.venv\\Scripts\\python.exe docs/evidence/20261217/分红冲突44行取证_20261217.py   # 需分片存在；分片已删除，仅保留作口径说明
```

- 首个只读脚本：[分红冲突44行取证_20261217.py](分红冲突44行取证_20261217.py)（清空前运行，生成 CSV 主体）
- 补列脚本：本文件同目录 `分红冲突44行取证_20261217.py` 的 `verdict()/tier()` 段（本次由独立脚本补 `final_verdict` 等列）
""", encoding='utf-8')
    print('report written', REPORT)


if __name__ == '__main__':
    main()
