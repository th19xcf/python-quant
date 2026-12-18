# 已知坑位清单（派单引用编号）

**用法**：派单正文附「相关坑位：KP-xx」，命中即引用编号，不重述内容；踩到未登记的新坑，同轮补登本文件（追加一行，不改旧条目）。判定与归因见 `.trae/rules/token-efficiency.md` R22 与 `tools/token_budget.py::classify_overrun`——踩坑导致的返工计入 `waste`。

| 编号 | 触发场景 | 正确做法 | 首次登记 |
|---|---|---|---|
| KP-01 | 读 `manifest.json` 后直接按假设结构取 `files` 列表 | 先打印/断言 manifest 实际键，再按存在的键取路径；缺 `files` 字段时按单文件或目录枚举重建，不得假设 | 2026-12-17 |
| KP-02 | Polars 判等含 NaN 列，`==` / `join` / `unique` 结果与预期差行 | NaN 不服从 total order，先用 `pl.col(c).is_nan()` 掩码或 `fill_null` 哨兵值归一，再做判等；对拍前先验 NaN 计数 | 2026-12-17 |
| KP-03 | 用「年度报告」子串匹配报告类型，把半年报也命中 | 按报告类型字段（`report_type` 等）精确匹配枚举值，禁止用标题子串判定 | 2026-12-17 |
| KP-04 | `finalize_commit.py --paths` 只传单个路径，想提交多个文件时漏文件或反复试错 | `--paths` 可重复传多次（或按目录传）；提交后用 `git diff-tree --no-commit-id --name-only -r HEAD` 自证清单 | 2026-12-17 |
| KP-05 | 往 token 账本追加列或改表头，`verify_header` fail-closed 直接拒绝 | 账本固定 16 列英文表头；新增字段只能落旁路文件（如 `work/logs/token_submit_overhead.csv`），不改既有 16 列语义 | 2026-12-17 |
| KP-06 | 备份仓 `backup.lock` 被占时反复重试或删锁 | 冲突只报不动、不删锁；等待或换个时间再跑，回报写明「锁被占、未动」 | 2026-12-17 |
| KP-07 | commit message 出现 BOM 或空行，`git log -1 --format=%B` 校验失败 | 用 `.venv\Scripts\python.exe` 以 `encoding='utf-8', newline='\n'` 写消息文件；标题与正文条目间不留空行 | 2026-12-17 |
| KP-08 | 同一天同一标题重复追加 token 流水，账本出现重复行 | 先 `token_log_append.py --dedup-duplicates` 查看，再写入；以 `date + task_id` 为主键 | 2026-12-17 |
| KP-09 | **组合限额的 `include_industry` / `include_liquidity` 开关未开时，调阈值不生效**：`enabled=true` 但这两个开关为 `false` 时（2026-12-18 第二轮已翻为 `true`；此前为复现 A/B 的 B 臂曾置 `false`），只改 `max_industry_weight` / `max_industry_hhi` / `max_order_volume_ratio` / `max_adv_participation`，规则根本不装配，等于白调 | 识别：阈值改过之后 `shadow_by_rule` / 拒单统计里该类规则计数仍为 0（行业集中度 3 条、流动性 2 条一条都不出现）；正确做法：先把 `include_industry` / `include_liquidity` 翻为 `true`，跑影子确认该类规则确有触发计数，再做 A/B 对比；不要用「调阈值」代替「开开关」。依据：`src/risk/portfolio_limits.py::PortfolioRiskLimits.build_rules`（只有 `include_*` 为真才装配）、配置字段说明 `config/README.md`、状态记录 `docs/evidence/20261218/组合限额启用记录_2026-12-18.md` §7、接入结论 `work/影子启用_20261218/影子接入结论_2026-12-18.md` | 2026-12-18 |
