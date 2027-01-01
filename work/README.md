# work/ 目录分区规则

`work/` 是运行期工作区，**默认不入库**（Git 只跟踪代码、脚本、文档与小体积元数据），留存靠本地磁盘 + 备份仓镜像。本文件只定义分区与落位规则，不改动、不迁移任何既有文件。

## 一、四类分区与落位规则

| 分区 | 放什么 | 入库 |
|---|---|---|
| `work/records/` | **会话产出的一次性记录**（某次判决、盘点、体检的结论文档，只入库 `*.md`；csv/parquet 等明细可落盘但不入库）。**全项目共用的治理数据留在 `docs/`**，不搬进 `work/` | 是（白名单放行，仅 md） |
| `work/logs/` | 运行日志、分步记录、断点 `progress.csv` / `state.json`、`*.jsonl`、stdout/stderr 抓取 | 否 |
| `work/_scratch/` | 一次性脚本、调试中间件、临时导出与草稿 | 否 |
| `D:\quant-cache\` | 大文件（原始包、`parquet`、>50MB 的中间产物），**不放 `work/`，也不放 `data/`**（`data/` 只放正式数据） | 否（仓外） |

**判据一句话**：被 `tools/` 或测试按固定路径读取的，一律不进 `work/`。全项目共用的治理数据（如 `docs/ops/todo_ledger.csv`、`.trae/rules/`、`config/` 下的契约与豁免表）留在 `docs/` / 原有位置。

既有强制入库例外沿用不变：`work/*handoff*.md`（交接）、`work/*预注册*.md`（预注册）、`work/oos_forward/`（RD-10 前向记录）。

## 二、历史文件保持原位

`work/` 下已有大量历史文件（一次性脚本、日志、日期目录、临时索引等），其路径被文档与在途会话大量引用，**搬迁会断链**。因此：

- 历史文件**保持原位**，不移动、不改名、不删除；
- 本规则只约束**新产物**：新写的一次性结论记录落 `work/records/`，新日志落 `work/logs/`，新一次性脚本落 `work/_scratch/`，大文件落 `D:\quant-cache\`；
- 旧文件若日后被长期引用，按「就地在文中标注」处理，不做批量搬家。

## 三、`.gitignore` 对齐说明（最小改动）

- 原规则（第 236 行起）已是 `/work/*` 整体忽略 + 三条白名单；本次**只新增三行白名单**：`!/work/README.md`（本文件）、`!/work/records/`、`!/work/records/**`；无删改、无重排。
- **2026-12-31 收窄**（ce1c0c88）：`records` 放行范围从 `**` 收窄为仅 `*.md`——现行 `.gitignore` 实际为 `!/work/records/` + `/work/records/*` + `!/work/records/*.md`，csv/parquet 明细不再入库；本节最初的 `**` 描述仅保留作历史记录，以现行 `.gitignore` 为准。
- **2026-12-31 收窄（提交 `ce1c0c88`）**：`records/` 的放行范围由整目录 `!/work/records/**` 收窄为**仅 `*.md`**——现行写法为 `!/work/records/` + `/work/records/*` + `!/work/records/*.md`，即 `records/` 下只有 Markdown 记录入库，`csv` / `parquet` 等明细仍被忽略。
- 与既有 handoff / 预注册 / `oos_forward/` 白名单**并存不冲突**（同属 `!` 放行，互不覆盖）。
- `work/logs/`、`work/_scratch/` **无需新增条目**：`/work/*` 已覆盖；第 119 行 `logs/*` 对任意层级 `logs/` 目录同样生效，属重复冗余，为「最小改动」保留原样不动。
- **规则以本文件 + `.gitignore` 当下内容为准**：两者表述不一致时，以 `.gitignore` 的实际匹配行为为准（`git check-ignore -v <路径>` 可验），并回头修本文件。

## 四、验证（2026-12-29）

`git check-ignore -v` 抽三个典型路径：

| 路径 | 命中规则 | 结论 |
|---|---|---|
| `work/logs/x.jsonl` | `.gitignore:236:/work/*` | 已忽略 ✔ |
| `work/_scratch/a.py` | `.gitignore:236:/work/*` | 已忽略 ✔ |
| `work/records/test.md` | `.gitignore:243:!/work/records/**` | 放行（不忽略）✔ |

`git status --short` 在改规则前后：`work/` 下新增入库/出库条目 **0 条**，仅 `.gitignore` 自身为 `M`；`work/records/` 目录当时尚不存在，故放行规则不引入任何未跟踪文件（该目录已于 2027-01-01 归位首次落件，放行范围按 §三 收窄为 `*.md`）。

另：`docs/ops/todo_ledger.csv` 路径被 `tools/todo_ledger.py` 与 `tests/test_todo_ledger.py` 直接引用，**不得移动**（符合本节判据：固定路径被代码读取即不进 `work/`）。
