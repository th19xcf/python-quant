# token 消耗闭环（四步）与周复核

**适用**：每周 token 消耗复核、判断「机制是否定稿 / 是否回滚」，以及写周报前。

## 一、四步闭环（唯一口径）

| 步 | 动作 | 落点 |
|---|---|---|
| 1 度量 | 按日期 / 周聚合单均调用数与耗时、超支单数及占比、调用数 Top 10 | 报告「一、度量」 |
| 2 归因 | 每张超支单必须落到四类之一；归不进去的单单独列出，并提示「基线可能有问题，应先修基线」 | 报告「二、归因」 |
| 3 对比 | 与上一轮报告逐轮比较单均调用数，按下方判定条件给唯一结论 | 报告「三、与上一轮对比」 |
| 4 归档 | 中文名 Markdown 报告 + 同名机器可读 JSON，供下一轮对比 | `work/token闭环周报_<日期>.md` / `.json` |

**归因四类（固定，不得增删）**：重复摸底、上下文重建、回报灌水、无效重试。
一张单可同时命中多类（如 `无效重试+上下文重建`），按命中类别分别计数；一个都命中不了的才算无法归因。

**判定条件（只看单均调用数）**：

| 条件 | 结论 | 动作 |
|---|---|---|
| 本轮均调用 < 上一轮，且上一轮已是连降 | **定稿** | 保持现行改动，不再调整 |
| 本轮均调用 < 上一轮，但连降仅 1 轮 | 下降（未定稿） | 再观察一轮 |
| 本轮均调用 > 上一轮 | **回滚** | 回滚上一处改动；能从流水 CSV 的规则类记录定位时点名目标，定位不到写「需人工确认回滚目标」 |
| 无上一轮报告 | 首轮 | 只建基线，不判定 |
| 均值缺失或持平 | 无法判定 / 持平 | 不判定，不得估算补齐 |

- 反弹时只输出「判定结论 + 建议回滚目标」，不改代码、不改数据。
- **窗口口径（强制）**：周报必须双窗口输出——「本轮（最近 N 单，`--window-orders`，默认 10；或最近 N 个日历日，`--window-days`）」与「全历史（累计）」；报告标题与每节标题都写明窗口。连降两轮 / 反弹判定**只用本轮窗口**，历史超支不得进入本轮判定。
- **主流水唯一性**：同一日期同一主题只允许一行；发现重复按「实测调用数优先（多条取大）、耗时取实测大值、归因取一致值、超支任一是即『是』」合并，原文件归档到 `work/logs/token_log_archive_<日期>.csv` 留痕，工具 `tools/token_log_append.py --dedup-duplicates`。
- 报告一律中文命名；机器可读 JSON 与报告同名同目录。

## 二、执行入口

```powershell
.venv\Scripts\python.exe tools\token_weekly_review.py --date <YYYY-MM-DD>
```

- 数据源默认 `g:/data/资产中心/work/token_log.csv`（唯一账本）；表头以账本实际为准，现行 **16 列英文** `date,task_id,topic,task_class,source,model,tool_calls,duration_min,input_tokens,output_tokens,total_tokens,overrun,attribution,missing_reason,project,legacy_kind`，写入口 `tools/token_log_append.py` 的 `COLUMNS`（定义于 `tools/token_cost_report.py:77`）为唯一真源；可用 `--log` 显式覆盖；
- 本仓 `logs/token_log.csv` 为历史草稿（英文表头），只保留文件不删、不再作为账本引用；
- 上一轮报告自动取 `work/` 下日期更早的最近一份 JSON，可用 `--previous` 指定；
- 单测：`tests/test_token_weekly_review.py`（四类归因齐全 / 有无法归因单 / 连降两轮 / 反弹 / 缺表头或缺必需字段报错 / 窗口判定不串）、`tests/test_token_log_dedup.py`（重复行合并规则 / 归档备份生成）。

## 三、边界

- **唯一账本**：新增流水只写 `g:/data/资产中心/work/token_log.csv`；本仓 `logs/token_log.csv` 只保留文件、不再写入。
- 本闭环只读流水，不回写 CSV、不改规则、不改数据；回写归因属 `token_cost_report.py --writeback` 的口径。
- 度量与记账的通用规则（调用数 / 耗时记账、预算超支判定、周复核表）仍以 `token-efficiency.md` R22 为准，本文件只补四步闭环与判定条件。
