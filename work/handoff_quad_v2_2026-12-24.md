# handoff：v2 标签连带重算三张四象限表（2026-12-24）

## 已完成
- 提交修正：`5ac8ad6e` → `ed6280be` → **`6b9fcba0`**（两次 amend，均为未推送本地提交；`git log -1 --format=%B` 为 6 行多行信息）。主仓**无 remote**（`git remote -v` 为空、`git status -sb` 仅 `## main`），故 `git push` 不可执行（rc=128）。
- 三张表已用 v2 `regime_attrib` 重算并另存，旧文件首行标注「已被取代」指向新文件：
  - `work/判决象限表现总表v2_2026-12-24.csv/.md`（新增 `标签版本=v2(前置底池)/2026-12-24` 列）
  - `work/四象限超额表v2_2026-12-24.md`
  - `work/四象限轮动规律v2_2026-12-24.md`
  - 每份新表首行注明「标签版本 v2（regime_attrib，前置底池 2008-12-01）、生成日期 2026-12-24」
- 象限期数：35/58/44/46/12 → **32/55/39/69/0**；一期转移 χ² p = 0.000973 → **0.0111**（仍 <0.05，黏性结论不变），三期 p = 0.556 → **0.107**（仍不显著）。
- 备份对账（`tools/backup_consistency_check.py`）：29,763 文件 **缺失 0 / 落后 0 / 只在备份侧 0**；`_archive` 预期独有 13 件不计 extra。

## 未完成 / 需复核（重要）
1. **备份仓同步未成功**：`tools/mirror_backup.py` 三次均报「已有备份在进行（backup.lock）」rc=3；对账是对旧快照做的，本轮 work 新文件可能尚未进备份仓。等锁释放后重跑 `python tools/mirror_backup.py` 再 `backup_consistency_check.py`。
2. **判决超额方向反转统计自相矛盾未查清**：`_flip_patch2.py` 输出 `flips=0` 但同时「超额为负的判决数」up_low 5/8→6/8、down_high 4/8→5/8（至少一条应翻转）。怀疑旧 CSV 与新 CSV 的 `verdict编号` 键并非全部对齐（键缺失的判决被跳过比较但统计仍计入）。三张 v2 md 里已写入的该行结论**未经证实**，引用前须重算：
   - 复核要点：按行序对齐（不要按 verdict id 建字典），逐 (verdict, 象限) 比较 `逐期超额复利年化` 符号。
3. `config/methodology_change_registry.json` 未写入（顶层为 schema_version/scope/updated_at/owner/cadence/checker，非 id→entry 映射）。

## 复现
```
.venv\Scripts\python.exe work/_scratch/quad_tables_v2_2026-12-24.py
.venv\Scripts\python.exe work/_scratch/_flip_patch2.py
```
