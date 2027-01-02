#!/usr/bin/env python3
"""两仓一致性对账：主仓与备份仓逐文件 SHA256 比对（只读，只告警不删除）。

对账范围 = 两仓 ``git ls-files`` 的并集 + 主仓未被跟踪但应入库的文件，再按规则排除项
过滤（``data/``、``work/``、``_locks/``、``_backup/``、``_staging/``、``.env``、
``.trae/attachments/``、``docs/evidence/summary/`` 等磁盘副本与运行产物）。

**外加磁盘镜像范围**（``MIRROR_SUBDIRS``）：``data/local_store/``、``reports/``、
``_backup/snapshots/`` 在备份仓是 ``.gitignore`` 掉的磁盘副本，不经过 git，
``git ls-files`` 看不到；规则要求它们按「只增不删」全量镜像，所以必须单独按文件系统
枚举比对，否则「镜像没跑完 / 落后」在这道闸门上完全不可见（2026-12-13 实测：对账报
两仓一致，同一时刻 ``data/local_store/meta`` 有 6 个文件落后、``reports`` 缺 2 个）。
``--no-mirror`` 可跳过这部分（口径之外的快速自查）。

``--sync``（链尾备份步用）把「镜像补齐」与「逐文件校验」合成**一次遍历**：源侧与备份侧
每个文件至多读一次算 SHA256，镜像范围内（``tools.mirror_backup.DEFAULT_SUBDIRS``）遇到
缺失或落后当场 ``copy2`` 并复算补齐后的备份侧哈希；范围外（如 ``config/``）只读比对，
仍按 ``missing`` / ``behind`` 报错、不做任何写入。这样替代「先 ``mirror_backup`` 全量哈希
一遍、再由本工具全量哈希一遍」的两轮扫描，判定口径与覆盖面不变。

**增量对账**（2026-12-22，取代 2026-12-16 的「增量 + 滚动分片」）：全量对账每次两侧
各哈希 29k+ 文件（实测 267s），而单次提交往往只改几个文件。现以「上次对账结果」为
基线：``work/cache/.backup_verify_manifest.json`` 记录每个相对路径的 ``size`` /
``src_mtime_ns`` / ``dst_mtime_ns`` / ``sha256`` / ``verified_at``；本轮只有 ``size`` 或
``mtime_ns`` 变化的文件才重算哈希，其余直接复用基线里「两侧哈希已确认相等」的结论。

1. 命中条件（同时成立）：基线里有该路径的 sha256；源、备两侧 ``st_size`` 与
   ``st_mtime_ns`` 都与记录一致（``copy2`` 保留 mtime，正常镜像后两侧一致）；
   记录里的 ``mtime_ns`` 含亚秒部分（``% 1e9 != 0``）。
2. 可信边界（命中即跳过哈希的全部前提，任一不满足即退化为重算，输出里以
   ``cache_state`` 写明原因）：
   - 基线缺失 / 不可解析 / 版本不符 → ``missing`` / ``unreadable`` / ``version_mismatch``；
   - 基线记录的源、备两仓根与本次不一致（换机器、换挂载点、换备份盘、跨机器拷贝后
     mtime 可能被截断）→ ``root_mismatch``，整份条目作废、全量重算；
   - ``mtime`` 只有整秒精度（``% 1e9 == 0``，多见于 zip / 网络盘 / FAT 拷贝）→ 该文件
     不命中、单条重算（计入 ``coarse_count``），避免「同尺寸同秒改写」被误判相等；
   - 基线是本地可改写的侧车数据：**换机、恢复备份仓、怀疑基线被改后，必须跑一次
     ``--full`` 复核**（命令见下）。
3. ``--full``（旧名 ``--full-hash`` 保留为同义别名）：强制两侧全量哈希、不读基线结论，
   行为与引入增量前一致；任何缓存命中都能用它逐文件复核。
4. 取舍（本次唯一削弱点）：只在「内容变了但 size 与 mtime 都被保留」的静默改写上
   失效，需靠 ``--full`` 复核发现；尺寸变化、mtime 变化、新增、缺失、只在备份侧
   这几类仍在当日发现。

**周期全量闸门**（2026-12-29）：上一版的 ``--full`` 只能人工触发，等于「没人跑就永不
复核」，静默改写会一直累积。现由基线记录 ``last_full_at``，镜像范围内的运行距上次全量
满 ``FULL_INTERVAL_DAYS``（缺省 7 天，``--full-interval-days`` 可调、``0`` 关闭）即自动
提升为全量，``cache_state`` 标 ``periodic_full``；``--full`` 与周期提升都会回写
``last_full_at``。``--no-mirror``（日更 ``backup_consistency`` 步只查 git 范围）不参与
周期闸门，也不回写戳记，避免用一次小范围全量把镜像范围的全量挡掉一年。

**全量档在以下情形仍会被触发**（判据固定，不会退化成永不触发）：显式 ``--full``；
镜像范围运行距上次全量满 ``FULL_INTERVAL_DAYS``；基线缺失 / 不可解析 / 版本不符；
两仓根与基线记录不一致（换机、换备份盘，整份作废）。

**派生物降档（2026-12-29，D 方案）**：镜像范围按 :mod:`tools.backup_tiers` 的唯一清单
分两档——原始件（不可再生）每日判定、缺一件即红；可重建派生物（行情分片、因子面板等）
只在「压实日」判定并同步。压实日由 ``work/cache/.mirror_derived_watermark`` 的水位戳
决定：距上次压实满 ``FULL_INTERVAL_DAYS`` 天，或「本周最后一个交易日」强制压实，
``--force-compaction`` 可人工触发。非压实日派生物整档跳过并记 ``deferred=N``（不判落后、
不哈希、不 ``copy2``），因此基线不再依赖「源侧 mtime 每日变」的命中条件。压实周期与
``FULL_INTERVAL_DAYS`` 同值（``backup_tiers.COMPACTION_INTERVAL_DAYS``），两者同一天到期；
压实日仍走基线增量（未变件复用、只哈希变化件），需要逐件复核时加 ``--full``。水位戳只在
``--sync`` 真写过盘、派生物零残留时推进——压实失败仍以退出码 1 报错，不会被「未到压实日」
掩盖。

**差异件并行**（2026-12-29）：基线命中的文件仍逐条跳过；未命中的「差异件」（尺寸或
mtime 变化、新增、缺失）按 ``--jobs``（缺省 4）并发做「源侧哈希 → 与备份侧比对 →
``copy2`` → 复算目标侧」，结果按输入顺序回填，报告与退出码不受线程数影响。2026-12-29
日更镜像步 232.3s 的实测构成是 18,591 件真实内容差异（当日 16–17 点有 18,462 个 quotes
分片被整体重写），不是「落后 3 件」触发的全量重扫——同一轮基线复用 10,730 件。

判定口径：

- 主仓有、备份仓无 → ``missing``（备份缺失）；
- 两侧都有但 SHA256 不同 → ``behind``（备份落后）；
- 备份仓有、主仓无 → ``extra``（只在备份侧，**只登记不删除**，需人工裁定）。

**预期独有区**（``EXPECTED_ONLY_SUBDIRS``，现为 ``_archive/``）：公告 PDF、外部探查
HTML 等原件按设计只落备份仓磁盘、不入任何一仓 git（两仓 ``.gitignore`` 都含
``/_archive/``）。这些路径只枚举备份侧，命中即计入 ``expected_extra`` 并在报告里单列
「``_archive`` 预期独有 N 件」，既不进 ``extra`` 也不判红灯；主仓若真有 ``_archive``
文件不参与比对（该目录只在备份仓存在，主仓同名盘上目录不在对账口径内）。

**规则化豁免**（``EXPECTED_EXTRA_RULES``，2027-01-01 裁定）：``_archive/`` 之外的目录两仓
都会枚举，主仓删掉某些一次性产物目录后，备份侧副本必然落进 ``extra``。人工裁定「保留备份
侧副本、不删」的，按路径前缀登记为规则；命中三条件必须同时成立——① 主仓侧不存在；② 路径
落在规则前缀下；③ 不属于 git 跟踪范围（git 范围的 extra 表示「提交没镜像」，是真差异，
不豁免）。条目数按规则码汇总进 ``expected_extra_rules``，报告里逐规则列出，不落逐文件清单。

返回码按「git 跟踪文件」与「磁盘镜像文件」两类分开判定（2026-12-20）：

- git 跟踪文件（``collect_scope``：两仓 ``git ls-files`` 并集 + 主仓未跟踪应入库文件）
  的 ``missing`` / ``behind`` / ``extra`` 任一非零 → 退出码 1（红灯）。这类差异
  ``--sync`` 也不修（``_under_sync_scope`` 只覆盖镜像子目录），必须走提交/备份仓提交；
- 磁盘镜像文件（``data/local_store/``、``reports/``、``_backup/snapshots/`` 及
  ``mirror_backup.DEFAULT_SUBDIRS`` 内其它子目录）的 ``missing`` / ``behind`` 带
  ``--sync`` 时当场 ``copy2`` 补齐（计入 ``copied``），补齐后仍不一致（拷贝失败或
  复算不等）才算失败，并按文件清单逐条打印；不带 ``--sync`` 时只读报错，不做任何写入；
- ``extra`` 一律不删除（只增不删红线），只在 git 范围时判红灯，镜像范围只登记。

**git 侧三项闸门**（``--require-clean-git``，2026-12-26 起，默认关闭）：本工具原先只比
文件内容，而镜像（``mirror_backup``）只写盘、提交责任在收尾
（``finalize_commit.commit_backup``）。某单跑完镜像却没走收尾时，备份仓留下 ``M``，
内容却与主仓一致——逐文件哈希看不出任何差异，于是「文件到位、提交没落、远端缺版本」
完全静默（2026-12-25 夜间连续漏掉两批）。开关打开后额外判三项：

1. 备份仓工作区无「已提交但未入库」的脏项（``M`` / ``??`` 等；``_locks/``、
   ``_archive/`` 等规则排除项与预期独有区除外）。主仓同样未提交的**在途**改动单列
   ``inflight`` 并只告警——那是别的会话的在途成果，收尾不得替它提交（2026-12-29）。
2. 备份仓 ``HEAD`` 与上游（缺省 ``origin/main``）一致，无未推送 / 未拉取提交。
3. 主仓 ``HEAD`` 有、备份仓 ``HEAD`` 缺或 blob 不同的路径（``head_gap``）：内容三数
   可以全绿（并发同步已把字节写进备份工作区）而提交没落，这一类必须由 git 层证伪
   （2026-12-29 事故：主仓 ``2ddd6c4c`` 三文件落盘未入库，后补 ``ef388947``）。

不满足即判 blocking。日更两步**不传**该开关（日更可能与别的会话并发提交，会误红）；
收尾链（``finalize_commit.run_consistency_check``）传 ``require_clean_git=True``
并给出本次提交路径，且 blocking 时收尾以退出码 4 失败。

不一致清单写 ``work/logs/backup_consistency_<时间戳>.json``，由日更与收尾的非致命
巡检步骤按 ``ledger_gate`` 同一 warning 通道告警。

用法::

    python tools/backup_consistency_check.py
    python tools/backup_consistency_check.py --json
    python tools/backup_consistency_check.py --no-mirror
    python tools/backup_consistency_check.py --json --sync
    python tools/backup_consistency_check.py --json --sync --full   # 强制全量复核
    python tools/backup_consistency_check.py --json --sync --jobs 8 --full-interval-days 14
    python tools/backup_consistency_check.py --json --require-clean-git  # 收尾链：加判 git
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import stat
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools import backup_tiers  # noqa: E402
from tools.backup_lock import EXIT_LOCK_BUSY, acquire, release  # noqa: E402
from tools.backup_root import BackupRootError, resolve_backup_root  # noqa: E402
from tools.mirror_backup import DEFAULT_SUBDIRS as SYNC_SUBDIRS  # noqa: E402

#: 规则排除项：磁盘副本、本地配置、上传附件与运行产物，不参与对账。
EXCLUDED_PREFIXES = (
    'data/', 'work/', '_locks/', '_backup/', '_staging/', '.venv/',
    'tmp/', 'artifacts/', 'logs/', '.trae/attachments/',
    'docs/evidence/summary/',
)
EXCLUDED_NAMES = ('.env',)
EXCLUDED_PARTS = ('__pycache__',)
EXCLUDED_SUFFIXES = ('.pyc', '.pyo')

#: 磁盘镜像范围：备份仓里被 .gitignore 忽略、只按 copy2 镜像的数据资产与报告。
#: 与 :data:`tools.mirror_backup.DEFAULT_SUBDIRS` 中的非 git 部分保持一致
#: （``src``/``tests``/``tools``/``docs`` 已由 git 范围覆盖，不重复枚举）。
MIRROR_SUBDIRS = backup_tiers.MIRROR_ROOTS

#: 预期独有区：按设计只落备份仓磁盘、不入库的原件目录（两仓 ``.gitignore`` 均含
#: ``/_archive/``）。只枚举备份侧并计入 ``expected_extra``，不进 ``extra``、不判红灯，
#: 报告里单列「_archive 预期独有 N 件」供审计。
EXPECTED_ONLY_SUBDIRS = ('_archive',)

#: 规则化豁免（2027-01-01 裁定，见 ``docs/三仓整理裁定_2027-01-01.md``）：备份侧独有、
#: 经人工裁定「保留副本不删」的路径前缀 → ``(前缀, 规则码, 理由)``。
#: 与 :data:`EXPECTED_ONLY_SUBDIRS` 的区别：``_archive/`` 主仓根本没有该目录；这里列的是
#: 两仓都会枚举的镜像目录，主仓删除后备份侧副本必然落进 ``extra``，按裁定登记为预期项。
#: 命中还必须满足「不在 git 跟踪范围」，否则仍按真差异报 ``extra``（不误吞）。
EXPECTED_EXTRA_RULES = (
    ('reports/', 'reports_deleted_in_main',
     '主仓已删除的 reports 一次性目录（11 月批次）：保留备份侧副本，不删'),
)

#: ``--require-clean-git`` 的例外：只落备份仓磁盘、不进任何一仓 git 的原件目录。
#: 规则排除项（``data/``、``work/``、``_locks/`` 等）由 :func:`is_excluded` 另行过滤。
GIT_CLEAN_EXEMPT_PREFIXES = EXPECTED_ONLY_SUBDIRS

REPORT_DIR = ROOT / 'work' / 'logs'

#: 增量对账基线：落 ``work/cache/``（运行侧车数据，不是交付物，也不进两仓对账范围）。
DEFAULT_MANIFEST = ROOT / 'work' / 'cache' / '.backup_verify_manifest.json'
MANIFEST_VERSION = 2
#: 派生物压实水位戳（2026-12-29 D 方案前置②）：记录上次「派生物全量镜像成功」的时刻。
#: 镜像基线对派生物的判定绑定这个戳——未到压实期不判落后、不哈希、不 ``copy2``，
#: 因此不再依赖「源侧 mtime 每日变」的命中条件（那种条件下非压实日恒判落后）。
DEFAULT_WATERMARK = ROOT / 'work' / 'cache' / '.mirror_derived_watermark'
WATERMARK_VERSION = 1
#: ``mtime`` 整秒精度（``% 1e9 == 0``）的文件不参与缓存命中：粗粒度时间戳无法区分
#: 「同一秒内同尺寸改写」，只有这一类会退化为单文件重算。
COARSE_MTIME_NS = 1_000_000_000
#: 周期全量闸门：镜像范围运行距上次全量满该天数即自动提升为全量（``0`` 关闭）。
#: 与派生物压实周期同源（``backup_tiers.COMPACTION_INTERVAL_DAYS``）：一周一次
#: 「全量拷贝 + 全量哈希」，避免两个周期错开导致哈希成本被摊到每天。
FULL_INTERVAL_DAYS = backup_tiers.COMPACTION_INTERVAL_DAYS
#: 差异件并发数缺省值（纯 I/O + 哈希，线程足够，不起进程）。压实日实测 18k+ 件
#: 逐个 ``copy2`` 属「多小文件、单件毫秒级」的延迟型负载，4 路时约 20MB/s，
#: 2026-12-30 提到 8 路（``--jobs`` 仍可覆盖，只影响耗时不影响结论）。
DEFAULT_JOBS = 8
#: ``cache_state`` → 人读说明；未登记的状态按原样输出。
CACHE_STATE_NOTES = {
    'off': '未传基线，不做复用',
    'missing': '基线缺失，全量重算',
    'unreadable': '基线不可解析，全量重算',
    'version_mismatch': '基线版本不符，全量重算',
    'root_mismatch': '两仓根与基线记录不一致，整份作废并全量重算',
    'loaded': '基线命中生效',
    'full': '--full 强制全量哈希',
    'periodic_full': '距上次镜像范围全量已满周期，本轮自动全量哈希',
    'periodic_compaction': '派生物压实日：全量哈希 + 全量镜像（与全量闸门同周期）',
}


def is_excluded(rel: str) -> bool:
    """相对路径（posix）是否属于规则排除项（不参与两仓对账）。"""
    if rel in EXCLUDED_NAMES:
        return True
    if any(part in EXCLUDED_PARTS for part in rel.split('/')):
        return True
    if rel.lower().endswith(EXCLUDED_SUFFIXES):
        return True
    return any(rel.startswith(prefix) for prefix in EXCLUDED_PREFIXES)


def expected_extra_rule(rel: str, git_scope: set[str] | None = None) -> str:
    """规则化豁免：命中返回规则码，未命中返回空串（调用方保证主仓侧确无该文件）。

    ``git_scope`` 为空或路径属于 git 跟踪范围时一律不豁免——那类「只在备份侧」意味着
    提交没镜像到备份仓，属真差异，必须继续进 ``extra``。
    """
    if not git_scope or rel in git_scope:
        return ''
    for prefix, code, _reason in EXPECTED_EXTRA_RULES:
        if rel.startswith(prefix):
            return code
    return ''


def sha256(path: Path) -> str:
    """分块计算文件 SHA256（大文件不整体读入内存）。"""
    digest = hashlib.sha256()
    with path.open('rb') as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b''):
            digest.update(chunk)
    return digest.hexdigest()


class VerifyManifest:
    """``rel → size / src_mtime_ns / dst_mtime_ns / sha256`` 的增量对账基线。

    只登记「两侧哈希已确认相等」的路径。命中要求源、备两侧的 ``size`` 各自与记录一致、
    两侧 ``mtime_ns`` 也各自与记录一致、且 mtime 不是整秒精度；条目缺失、字段损坏、
    任一侧 stat 不同、两仓根与记录不一致，一律重算——绝不拿旧值顶替。

    两侧 mtime 分开记（``copy2`` 正常会让两侧相同，但历史遗留或手工拷贝可能不同），
    这样「内容早已一致、只有 mtime 不同」的文件不会被每轮重复哈希。
    ``mtime`` 取 ``st_mtime_ns`` 纳秒精度；整秒精度的条目（``% 1e9 == 0``）一律不命中，
    见 :data:`COARSE_MTIME_NS`。
    """

    def __init__(self, path: Path | str | None = None):
        self.path = Path(path) if path is not None else None
        self.entries: dict[str, dict] = {}
        self.roots: dict[str, str] = {}
        #: 上次「镜像范围全量哈希」的时刻（ISO 秒）；周期闸门据此判断是否提升全量。
        self.last_full_at: str | None = None
        self.state = 'off' if self.path is None else 'missing'
        self.load()

    def load(self) -> None:
        if self.path is None:
            self.state = 'off'
            return
        if not self.path.is_file():
            self.state = 'missing'
            return
        try:
            payload = json.loads(self.path.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            self.state = 'unreadable'
            return
        if not isinstance(payload, dict) or payload.get('version') != MANIFEST_VERSION:
            self.state = 'version_mismatch'
            return
        roots = payload.get('roots')
        self.roots = ({str(key): str(value) for key, value in roots.items()}
                      if isinstance(roots, dict) else {})
        entries = payload.get('entries')
        self.entries = ({key: value for key, value in entries.items()
                         if isinstance(value, dict)} if isinstance(entries, dict) else {})
        last_full = payload.get('last_full_at')
        self.last_full_at = last_full if isinstance(last_full, str) and last_full else None
        self.state = 'loaded' if self.entries else 'missing'

    def bind(self, src_root: Path, dst_root: Path) -> bool:
        """把基线绑定到本次两仓根；根变了整份作废并返回 ``False``（调用方须全量重算）。

        这是「跨机器 / 换挂载点 / 换备份盘」的护栏：路径换了以后 mtime 语义不再可比，
        旧条目的「两侧相等」结论不能跨环境复用。
        """
        current = {'src': str(Path(src_root).resolve()),
                   'dst': str(Path(dst_root).resolve())}
        if self.path is None:
            self.state = 'off'
            return False
        if self.state == 'missing':
            self.roots = current
            return False
        if self.roots != current:
            self.entries = {}
            self.roots = current
            # 换根后旧的全量结论也不可复用：让周期闸门重新要求一次全量。
            self.last_full_at = None
            self.state = 'root_mismatch'
            return False
        return True

    def full_due(self, *, interval_days: int = FULL_INTERVAL_DAYS,
                 now: datetime | None = None) -> bool:
        """距上次镜像范围全量是否已满 ``interval_days``（``<=0`` 表示关闭周期闸门）。"""
        if interval_days <= 0 or self.path is None:
            return False
        if not self.last_full_at:
            return True
        try:
            last = datetime.fromisoformat(self.last_full_at)
        except ValueError:
            return True
        return (now or datetime.now()) - last >= timedelta(days=interval_days)

    def mark_full(self, now: datetime | None = None) -> None:
        """记下本次全量哈希的时刻（``--full`` 与周期提升都要回写）。"""
        self.last_full_at = (now or datetime.now()).isoformat(timespec='seconds')

    def identical_stats(self, rel: str, src_stat: os.stat_result,
                        dst_stat: os.stat_result) -> bool:
        """两侧 ``size`` / ``mtime_ns`` 都与记录一致（不看 mtime 精度）。"""
        entry = self.entries.get(rel)
        if entry is None or not entry.get('sha256'):
            return False
        try:
            size = int(entry['size'])
            src_mtime_ns = int(entry['src_mtime_ns'])
            dst_mtime_ns = int(entry['dst_mtime_ns'])
        except (KeyError, TypeError, ValueError):
            return False
        return (size == src_stat.st_size == dst_stat.st_size
                and src_mtime_ns == src_stat.st_mtime_ns
                and dst_mtime_ns == dst_stat.st_mtime_ns)

    def match(self, rel: str, src_stat: os.stat_result, dst_stat: os.stat_result) -> bool:
        """两侧 stat 与记录一致且 mtime 有亚秒精度，才算命中（可跳过哈希）。"""
        if not self.identical_stats(rel, src_stat, dst_stat):
            return False
        entry = self.entries[rel]
        return (int(entry['src_mtime_ns']) % COARSE_MTIME_NS != 0
                and int(entry['dst_mtime_ns']) % COARSE_MTIME_NS != 0)

    def record(self, rel: str, src_stat: os.stat_result, dst_stat: os.stat_result,
               digest: str) -> None:
        self.entries[rel] = {
            'size': int(src_stat.st_size),
            'src_mtime_ns': int(src_stat.st_mtime_ns),
            'dst_mtime_ns': int(dst_stat.st_mtime_ns),
            'sha256': digest,
            'verified_at': datetime.now().isoformat(timespec='seconds'),
        }

    def drop(self, rel: str) -> None:
        self.entries.pop(rel, None)

    def prune(self, src_root: Path, keep: set[str] | None = None) -> int:
        """清掉源侧已不存在的条目；``keep`` 里的路径本轮已判定过，不再重复 stat。

        ``keep`` 缺省为 ``None``（全量逐条 stat）；``--no-mirror`` 只查 git 范围时，
        镜像范围的条目不在 ``keep`` 里，仍按「源侧还在就保留」判定，不被误删。
        """
        keep = keep or set()
        gone = [rel for rel in self.entries
                if rel not in keep and not (src_root / rel).is_file()]
        for rel in gone:
            self.entries.pop(rel, None)
        return len(gone)

    def save(self) -> None:
        if self.path is None:
            return
        text = json.dumps({'version': MANIFEST_VERSION, 'roots': self.roots,
                           'last_full_at': self.last_full_at,
                           'entries': self.entries},
                          ensure_ascii=False, sort_keys=True)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_name(self.path.name + '.tmp')
        tmp.write_text(text, encoding='utf-8')
        os.replace(tmp, self.path)


@dataclass
class ConsistencyReport:
    """一次两仓对账的结果；``extra`` 不删除，只有 git 范围的 extra 判红灯。"""

    checked: int = 0
    missing: list[str] = field(default_factory=list)
    behind: list[str] = field(default_factory=list)
    extra: list[str] = field(default_factory=list)
    #: 预期独有区（``_archive/``）与规则化豁免里只在备份侧存在的文件：只登记、不判红灯。
    expected_extra: list[str] = field(default_factory=list)
    #: 预期独有件数按来源汇总：``_archive`` 与 :data:`EXPECTED_EXTRA_RULES` 的规则码。
    expected_extra_rules: dict[str, int] = field(default_factory=dict)
    #: ``--sync`` 本次实际补齐（``copy2`` 且复算一致）的文件数。
    copied: int = 0
    #: 本次对账范围里属于 git 跟踪的路径集合；为空时按「全部视为 git 范围」判定，
    #: 使直接调用 :func:`compare` / :func:`verify` 的调用方仍拿到旧的红灯语义。
    git_scope: set[str] = field(default_factory=set)
    #: 本次实际哈希文件数（= 重算条数）。
    hashed: int = 0
    #: 基线命中（两侧 size 与 mtime 一致）而跳过哈希的文件数（= 复用条数）。
    skipped: int = 0
    #: 本该命中但因 mtime 只有整秒精度而单条重算的文件数（可复用的可信边界之一）。
    coarse: int = 0
    #: 源侧总字节数与本轮实际哈希字节数，用于说明「省在哪」。
    bytes_total: int = 0
    bytes_hashed: int = 0
    bytes_reused: int = 0
    #: 本次基线状态（``loaded`` / ``missing`` / ``root_mismatch`` / ``full`` ...）。
    cache_state: str = ''
    cache_note: str = ''
    elapsed_sec: float = 0.0
    #: ``--require-clean-git`` 才填的 git 侧状态（未传开关时为 ``None``，输出保持原样）。
    git: BackupGitState | None = None
    #: 是否把 git 侧差异计入 :attr:`blocking`（只有 ``--require-clean-git`` 置真）。
    git_strict: bool = False
    #: 按 tier 统计的本轮判定范围（``raw`` 原始件 / ``derived`` 派生物 / ``other`` 范围外）。
    tier_counts: dict[str, int] = field(default_factory=dict)
    #: 按 tier 统计的源侧字节数（水位戳记录压实体积用）。
    tier_bytes: dict[str, int] = field(default_factory=dict)
    #: 本轮因「未到压实期」跳过的派生物件数与字节（不判落后、不哈希、不拷贝）。
    deferred: int = 0
    deferred_bytes: int = 0
    #: 本轮是否压实日；``compaction_reason`` 写明依据（``interval`` / ``week_last_trading_day``
    #: / ``no_watermark`` / ``manual`` / ``not_due``）。
    compaction_due: bool = False
    compaction_reason: str = ''
    compaction_interval_days: int = FULL_INTERVAL_DAYS
    #: 水位戳里上一次压实时刻（ISO 秒）；无戳为空串。
    derived_compacted_at: str = ''
    #: 本轮是否回写了水位戳（只有压实日 + ``--sync`` 且派生物零残留才写）。
    watermark_written: bool = False
    #: 距上次成功压实的整天数（无戳为 -1）；非压实日的可观测性字段。
    compaction_stale_days: int = -1
    #: 水位戳里最近一次压实失败记录（``failed_at`` / ``reason``），压实成功后清除。
    compaction_last_failure: dict = field(default_factory=dict)

    @property
    def reused(self) -> int:
        return self.skipped

    @property
    def recomputed(self) -> int:
        return self.hashed

    @property
    def ok(self) -> bool:
        return not self.missing and not self.behind

    def _in_git(self, rel: str) -> bool:
        return not self.git_scope or rel in self.git_scope

    @property
    def missing_git(self) -> list[str]:
        return [rel for rel in self.missing if self._in_git(rel)]

    @property
    def behind_git(self) -> list[str]:
        return [rel for rel in self.behind if self._in_git(rel)]

    @property
    def extra_git(self) -> list[str]:
        return [rel for rel in self.extra if self._in_git(rel)]

    @property
    def mirror_residual(self) -> list[str]:
        """镜像范围（非 git 跟踪）里补齐后仍不一致的路径。"""
        return [rel for rel in (*self.missing, *self.behind) if not self._in_git(rel)]

    @property
    def raw_missing(self) -> list[str]:
        """原始件缺失：硬口径，任何一天都必须为 0（红线①，降档不得涉及）。"""
        return [rel for rel in self.missing if backup_tiers.tier_of(rel) == backup_tiers.RAW]

    @property
    def raw_behind(self) -> list[str]:
        """原始件落后：每日判定，非 0 即告警/失败（未被「未到压实日」豁免）。"""
        return [rel for rel in self.behind if backup_tiers.tier_of(rel) == backup_tiers.RAW]

    @property
    def derived_missing(self) -> list[str]:
        """派生物缺失：只在压实日判定为红灯，非压实日整档跳过（计入 ``deferred``）。"""
        return [rel for rel in self.missing
                if backup_tiers.tier_of(rel) == backup_tiers.DERIVED]

    @property
    def derived_behind(self) -> list[str]:
        """派生物落后：只在压实日判定为红灯，非压实日整档跳过（计入 ``deferred``）。"""
        return [rel for rel in self.behind
                if backup_tiers.tier_of(rel) == backup_tiers.DERIVED]

    @property
    def git_blocking(self) -> bool:
        """git 侧判据：开关打开且备份仓未收口（工作区脏 / 提交不同步）才算红。"""
        return bool(self.git_strict and self.git is not None and not self.git.clean)

    @property
    def blocking(self) -> bool:
        """红灯判定：任何 ``missing`` / ``behind``，或 git 跟踪范围的 ``extra``。"""
        return bool(self.missing or self.behind or self.extra_git) or self.git_blocking

    def as_dict(self) -> dict:
        payload = {
            'checked': self.checked,
            'ok': self.ok,
            'blocking': self.blocking,
            'copied': self.copied,
            'missing_count': len(self.missing),
            'behind_count': len(self.behind),
            'extra_count': len(self.extra),
            'missing': self.missing,
            'behind': self.behind,
            'extra': self.extra,
            'expected_extra_count': len(self.expected_extra),
            'expected_extra': self.expected_extra,
            'expected_extra_rules': dict(self.expected_extra_rules),
            'git_missing_count': len(self.missing_git),
            'git_behind_count': len(self.behind_git),
            'git_extra_count': len(self.extra_git),
            'git_extra': self.extra_git,
            'mirror_residual_count': len(self.mirror_residual),
            'mirror_residual': self.mirror_residual,
            'raw_missing_count': len(self.raw_missing),
            'raw_behind_count': len(self.raw_behind),
            'derived_missing_count': len(self.derived_missing),
            'derived_behind_count': len(self.derived_behind),
            'tier_counts': dict(self.tier_counts),
            'tier_bytes': dict(self.tier_bytes),
            'deferred': self.deferred,
            'deferred_bytes': self.deferred_bytes,
            'compaction_due': self.compaction_due,
            'compaction_reason': self.compaction_reason,
            'compaction_interval_days': self.compaction_interval_days,
            'derived_compacted_at': self.derived_compacted_at,
            'watermark_written': self.watermark_written,
            'compaction_stale_days': self.compaction_stale_days,
            'compaction_last_failure': dict(self.compaction_last_failure),
            'hashed': self.hashed,
            'skipped': self.skipped,
            'reused': self.reused,
            'recomputed': self.recomputed,
            'coarse_count': self.coarse,
            'bytes_total': self.bytes_total,
            'bytes_hashed': self.bytes_hashed,
            'bytes_reused': self.bytes_reused,
            'cache_state': self.cache_state,
            'cache_note': self.cache_note,
            'elapsed_sec': self.elapsed_sec,
        }
        if self.git_strict and self.git is not None:
            payload.update(self.git.as_dict())
        return payload


def _under_sync_scope(rel: str) -> bool:
    """相对路径是否落在镜像补齐范围（与 ``mirror_backup.DEFAULT_SUBDIRS`` 一致）。"""
    return any(rel == sub or rel.startswith(f'{sub}/') for sub in SYNC_SUBDIRS)


def _drop_manifest(manifest: VerifyManifest | None, rel: str) -> None:
    """把路径从增量基线里删掉（下次必重算）；无基线时为空操作。"""
    if manifest is not None:
        manifest.drop(rel)


def _record_manifest(manifest: VerifyManifest | None, rel: str,
                     src_stat: os.stat_result, dst_stat: os.stat_result,
                     src_hash: str) -> None:
    """两侧哈希已确认相等，登记进增量基线；无基线时为空操作。"""
    if manifest is not None:
        manifest.record(rel, src_stat, dst_stat, src_hash)


def _file_stat(path: Path) -> os.stat_result | None:
    """普通文件的 stat；不存在或不是普通文件返回 ``None``（只 stat 一次）。"""
    try:
        info = path.stat()
    except OSError:
        return None
    return info if stat.S_ISREG(info.st_mode) else None


def _manifest_hit(manifest: VerifyManifest | None, rel: str,
                  src_stat: os.stat_result, dst_stat: os.stat_result | None) -> bool:
    """基线命中（两侧 size/mtime 与记录一致且 mtime 有亚秒精度）即可跳过哈希。"""
    return (manifest is not None and dst_stat is not None
            and manifest.match(rel, src_stat, dst_stat))


def _coarse_blocked(manifest: VerifyManifest | None, rel: str,
                    src_stat: os.stat_result, dst_stat: os.stat_result | None) -> bool:
    """两侧 stat 与记录一致、只因 mtime 整秒精度而不能复用（单条重算）。"""
    return (manifest is not None and dst_stat is not None
            and manifest.identical_stats(rel, src_stat, dst_stat))


@dataclass
class _DiffResult:
    """单个差异件的处理结果；worker 只碰自己的目标文件，统计与基线由主线程按序回填。"""

    kind: str  # equal / copied / missing / behind
    rel: str
    src_stat: os.stat_result
    dst_stat: os.stat_result | None
    src_hash: str


def _write_and_verify(source: Path, target: Path, rel: str, src_stat: os.stat_result,
                      src_hash: str) -> _DiffResult:
    """``copy2`` 后复算目标侧哈希：一致记 ``copied``，仍不一致按 ``behind`` 上报。"""
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(source, target)
    dst_stat = _file_stat(target)
    if dst_stat is None or sha256(target) != src_hash:
        return _DiffResult('behind', rel, src_stat, None, src_hash)
    return _DiffResult('copied', rel, src_stat, dst_stat, src_hash)


def _process_diff(source: Path, target: Path, rel: str, src_stat: os.stat_result,
                  target_stat: os.stat_result | None, writable: bool) -> _DiffResult:
    """处理一个差异件：源侧哈希 → 与备份侧比对 → 需要时 ``copy2`` 并复算。"""
    src_hash = sha256(source)
    if target_stat is None:
        if not writable:
            return _DiffResult('missing', rel, src_stat, None, src_hash)
        return _write_and_verify(source, target, rel, src_stat, src_hash)
    if target_stat.st_size == src_stat.st_size and sha256(target) == src_hash:
        return _DiffResult('equal', rel, src_stat, target_stat, src_hash)
    if not writable:
        return _DiffResult('behind', rel, src_stat, target_stat, src_hash)
    return _write_and_verify(source, target, rel, src_stat, src_hash)


def _run_diffs(todo: list[tuple], jobs: int) -> list[_DiffResult]:
    """按 ``jobs`` 并发处理差异件；结果顺序与输入一致，报告与退出码不因线程数变化。"""
    if jobs <= 1 or len(todo) <= 1:
        return [_process_diff(*item) for item in todo]
    with ThreadPoolExecutor(max_workers=min(jobs, len(todo))) as pool:
        futures = [pool.submit(_process_diff, *item) for item in todo]
        return [future.result() for future in futures]


def _verify_pass(src_root: Path, dst_root: Path, rels: list[str], *,
                 manifest: VerifyManifest | None, force_hash: bool,
                 write: bool, dry_run: bool = False,
                 stat_cache: dict | None = None,
                 expected_only: set[str] | None = None,
                 git_scope: set[str] | None = None,
                 workers: int = DEFAULT_JOBS,
                 defer_derived: bool = False) -> ConsistencyReport:
    """一趟遍历：基线命中跳过哈希，差异件（尺寸/mtime 变化、新增、缺失）按 ``workers`` 并发处理。

    ``write=False`` 为只读对账（缺失与落后只报错），``write=True`` 为 ``--sync``
    （镜像范围内缺失或落后当场 ``copy2`` 并复算，范围外仍只读报错）。凡是两侧哈希
    确认相等的路径都登记进基线；报缺失/落后的路径从基线里删除，下次必重算。
    ``stat_cache``（``collect_mirror_scope`` 回填）命中时直接用枚举期的 stat，
    不再逐文件二次 stat。``expected_only`` / ``git_scope`` 共同决定「只在备份侧」的分类：
    ``_archive`` 与规则化豁免（且不在 git 范围）计入 ``expected_extra``，其余进 ``extra``。
    """
    report = ConsistencyReport()
    cache = stat_cache or {}
    if manifest is not None:
        manifest.bind(src_root, dst_root)
        report.cache_state = 'full' if force_hash else manifest.state
        report.cache_note = CACHE_STATE_NOTES.get(report.cache_state, report.cache_state)
    todo: list[tuple] = []
    for rel in rels:
        source = src_root / rel
        target = dst_root / rel
        cached = cache.get(rel) or {}
        src_stat = cached['src'] if 'src' in cached else _file_stat(source)
        target_stat = cached['dst'] if 'dst' in cached else _file_stat(target)
        if src_stat is None:
            if target_stat is not None:
                code = ''
                if expected_only and rel in expected_only:
                    code = '_archive'
                else:
                    code = expected_extra_rule(rel, git_scope)
                if code:
                    report.expected_extra.append(rel)
                    report.expected_extra_rules[code] = (
                        report.expected_extra_rules.get(code, 0) + 1)
                else:
                    report.extra.append(rel)
            _drop_manifest(manifest, rel)
            continue
        report.checked += 1
        report.bytes_total += src_stat.st_size
        tier = backup_tiers.tier_of(rel)
        report.tier_counts[tier] = report.tier_counts.get(tier, 0) + 1
        report.tier_bytes[tier] = report.tier_bytes.get(tier, 0) + src_stat.st_size
        if defer_derived and tier == backup_tiers.DERIVED:
            # 未到压实期：派生物整档跳过——不判落后、不哈希、不 copy2，只记 deferred。
            # 原始件与 git 范围不受影响（红线①）。
            report.deferred += 1
            report.deferred_bytes += src_stat.st_size
            continue
        if not force_hash and _manifest_hit(manifest, rel, src_stat, target_stat):
            report.skipped += 1
            report.bytes_reused += src_stat.st_size
            continue
        if not force_hash and _coarse_blocked(manifest, rel, src_stat, target_stat):
            report.coarse += 1
        writable = write and not dry_run and _under_sync_scope(rel)
        todo.append((source, target, rel, src_stat, target_stat, writable))
    # 每个差异件都要算一次源侧哈希，字节数按源侧尺寸累计（与逐条串行时口径一致）。
    report.hashed = len(todo)
    report.bytes_hashed = sum(item[3].st_size for item in todo)
    for diff in _run_diffs(todo, workers):
        if diff.kind == 'missing':
            report.missing.append(diff.rel)
            _drop_manifest(manifest, diff.rel)
        elif diff.kind == 'behind':
            report.behind.append(diff.rel)
            _drop_manifest(manifest, diff.rel)
        elif diff.kind == 'copied':
            report.copied += 1
            assert diff.dst_stat is not None, 'copied 分支目标侧必有 stat'
            _record_manifest(manifest, diff.rel, diff.src_stat, diff.dst_stat, diff.src_hash)
        else:  # equal：两侧哈希已相等，只登记基线、不拷贝
            assert diff.dst_stat is not None, 'equal 分支目标侧必有 stat'
            _record_manifest(manifest, diff.rel, diff.src_stat, diff.dst_stat, diff.src_hash)
    return report


def verify(src_root: Path, dst_root: Path, rels: list[str], *, write: bool = False,
           manifest: VerifyManifest | None = None, full: bool = False,
           dry_run: bool = False,
           git_scope: set[str] | None = None,
           stat_cache: dict | None = None,
           expected_only: set[str] | None = None,
           workers: int = DEFAULT_JOBS,
           defer_derived: bool = False) -> ConsistencyReport:
    """增量比对（默认）+ ``full`` 全量复核，返回带复用 / 重算统计的对账结果。

    - 增量：基线命中（两侧 size/mtime 与记录一致、mtime 有亚秒精度）跳过哈希；
    - 不可信：基线缺失 / 不可解析 / 版本不符 / 两仓根不一致 → 自动退化为全量重算，
      原因写进 ``report.cache_state`` 与 ``cache_note``；
    - ``full=True``：不读基线结论，两侧全量哈希（等价旧版逐件 SHA256）；
    - ``git_scope``：本次范围里属于 git 跟踪的路径集合，供 :attr:`ConsistencyReport.blocking`
      与 git / 镜像两类清单分流；缺省为空集，此时按旧口径（全部视为 git 范围）；
    - ``stat_cache``：``collect_mirror_scope`` 回填的枚举期 stat，省掉二次 stat；
    - ``workers``：差异件并发数（``1`` 为串行），只影响耗时，不影响结论。

    基线只在跑完后落盘一次（含 ``prune``：源侧已不存在的条目删除）。
    """
    started = time.perf_counter()
    report = _verify_pass(src_root, dst_root, rels, manifest=manifest,
                          force_hash=full, write=write, dry_run=dry_run,
                          stat_cache=stat_cache, expected_only=expected_only,
                          git_scope=git_scope,
                          workers=workers, defer_derived=defer_derived)
    report.git_scope = set(git_scope or ())
    report.elapsed_sec = round(time.perf_counter() - started, 1)
    if manifest is not None:
        manifest.prune(src_root, keep=set(rels))
        manifest.save()
    return report


def compare(src_root: Path, dst_root: Path, rels: list[str], *,
            manifest: VerifyManifest | None = None,
            force_hash: bool = False,
            workers: int = DEFAULT_JOBS) -> ConsistencyReport:
    """按给定相对路径清单逐文件比对 SHA256，返回对账结果（只读）。"""
    return _verify_pass(src_root, dst_root, rels, manifest=manifest,
                        force_hash=force_hash, write=False, workers=workers)


def sync_and_verify(src_root: Path, dst_root: Path, rels: list[str], *,
                    dry_run: bool = False, manifest: VerifyManifest | None = None,
                    force_hash: bool = False,
                    workers: int = DEFAULT_JOBS,
                    defer_derived: bool = False) -> ConsistencyReport:
    """一次遍历完成「补齐 + 校验」：镜像范围内缺失/落后即 ``copy2`` 并复算。

    判定口径与 :func:`compare` 完全一致（``missing`` / ``behind`` / ``extra`` 同类，
    同退出语义），差别只在镜像范围（``SYNC_SUBDIRS``）内遇到缺失或落后时先 ``copy2``
    补齐、再复算补齐后的备份侧哈希：补齐成功不计差异，复算不一致仍记 ``behind``。
    范围外的 git 文件（如 ``config/``）只读比对、绝不写入，缺失/落后照样报错。
    """
    return _verify_pass(src_root, dst_root, rels, manifest=manifest,
                        force_hash=force_hash, write=True, dry_run=dry_run,
                        workers=workers, defer_derived=defer_derived)


def _git(root: Path, args: list[str]) -> subprocess.CompletedProcess:
    return subprocess.run(
        ['git', '-C', str(root), *args],
        capture_output=True, text=True, encoding='utf-8', errors='replace', check=False,
    )


def _tracked(root: Path) -> list[str]:
    proc = _git(root, ['ls-files', '-z'])
    if proc.returncode != 0:
        raise RuntimeError(f'git ls-files 失败：{root}（{proc.stderr.strip()[:200]}）')
    return [item for item in proc.stdout.split('\0') if item]


def _untracked(root: Path) -> list[str]:
    proc = _git(root, ['status', '--porcelain', '-z', '--untracked-files=all'])
    if proc.returncode != 0:
        raise RuntimeError(f'git status 失败：{root}（{proc.stderr.strip()[:200]}）')
    out: list[str] = []
    for entry in proc.stdout.split('\0'):
        if len(entry) > 3 and entry[:2] == '??':
            out.append(entry[3:])
    return out


@dataclass
class BackupGitState:
    """备份仓 git 侧状态：工作区是否干净、``HEAD`` 是否与上游及主仓一致（只读）。

    ``--require-clean-git`` 专用判据。镜像只写盘、提交责任在收尾
    （``finalize_commit.commit_backup``），所以「文件到位、提交没落」在逐文件哈希
    上完全不可见；这三项把「备份仓已收口」单独证一遍。

    - ``dirty``：已提交但未入库的脏项（主仓该路径已提交、备份仓 HEAD 仍是旧版），
      属漏项，必须拦；
    - ``inflight``：主仓同样未提交的在途改动（别的会话正在写），只告警不拦——
      替它提交等于替别人收口，按「不得处置他单在途成果」只登记；
    - ``head_gap``：主仓 ``HEAD`` 有、备份仓 ``HEAD`` 缺或 blob 不同的路径，用来抓
      「并发同步已写盘但提交没落」；
    - ``ahead`` 是本地未推送的提交数，``behind`` 是上游有、本地没有的提交数，
      两者任一非零都算未收口。
    """

    dirty: list[str] = field(default_factory=list)
    inflight: list[str] = field(default_factory=list)
    head_gap: list[str] = field(default_factory=list)
    ahead: int = 0
    behind: int = 0
    upstream: str = ''
    note: str = ''
    #: git 命令失败的原因（非空即「无法判定」，按未收口处理，不静默放行）。
    error: str = ''

    @property
    def clean(self) -> bool:
        """无未提交漏项、无未镜像提交，且与上游比对成功且一致。"""
        return (not self.error and not self.dirty and not self.head_gap
                and not self.ahead and not self.behind)

    def summary(self) -> str:
        """人读一行：不干净时点名是哪一类（工作区 / 未镜像 / 未推送），干净时写明基准。"""
        parts: list[str] = []
        if self.error:
            parts.append(f'无法判定（{self.error}）')
        if self.dirty:
            sample = '、'.join(self.dirty[:5])
            more = f' 等 {len(self.dirty)} 项' if len(self.dirty) > 5 else ''
            parts.append(f'工作区不干净（{sample}{more}）')
        if self.head_gap:
            sample = '、'.join(self.head_gap[:5])
            more = f' 等 {len(self.head_gap)} 项' if len(self.head_gap) > 5 else ''
            parts.append(f'未镜像进备份仓提交（{sample}{more}）')
        if self.ahead or self.behind:
            parts.append(
                f'未推送/未同步（{self.upstream or "上游"}：领先 {self.ahead}、落后 {self.behind}）'
            )
        if self.inflight:
            parts.append(f'另有 {len(self.inflight)} 项主仓在途未提交（不拦收口）')
        if self.note:
            parts.append(self.note)
        if not parts:
            return f'工作区干净，HEAD 与 {self.upstream or "上游"} 一致'
        return '；'.join(parts)

    def as_dict(self) -> dict:
        return {
            'git_clean': self.clean,
            'git_summary': self.summary(),
            'git_upstream': self.upstream,
            'git_dirty_count': len(self.dirty),
            'git_dirty': self.dirty,
            'git_head_gap_count': len(self.head_gap),
            'git_head_gap': self.head_gap,
            'git_inflight_count': len(self.inflight),
            'git_inflight': self.inflight,
            'git_ahead': self.ahead,
            'git_behind': self.behind,
            'git_note': self.note,
            'git_error': self.error,
        }


def _is_git_clean_exempt(rel: str) -> bool:
    """git 侧判据的例外：规则排除项与预期独有区（只落备份仓盘的原件）。"""
    if is_excluded(rel):
        return True
    return any(rel == sub or rel.startswith(f'{sub}/') for sub in GIT_CLEAN_EXEMPT_PREFIXES)


def collect_git_dirty(root: Path) -> list[str]:
    """备份仓工作区里未提交的 ``M`` / ``??`` 等条目（``<状态> <路径>``，已过滤例外）。"""
    proc = _git(root, ['status', '--porcelain', '-z', '--untracked-files=all', '--no-renames'])
    if proc.returncode != 0:
        raise RuntimeError(f'git status 失败：{root}（{proc.stderr.strip()[:200]}）')
    out: list[str] = []
    for entry in proc.stdout.split('\0'):
        if len(entry) < 4:
            continue
        rel = entry[3:]
        if _is_git_clean_exempt(rel):
            continue
        out.append(f'{entry[:2]} {rel}')
    return out


def _upstream_ref(root: Path) -> str:
    """备份仓当前分支的上游引用；无上游时回落 ``origin/main`` / ``origin/master``。"""
    proc = _git(root, ['rev-parse', '--abbrev-ref', '--symbolic-full-name', '@{upstream}'])
    if proc.returncode == 0 and proc.stdout.strip():
        return proc.stdout.strip()
    for candidate in ('origin/main', 'origin/master'):
        verify = _git(root, ['rev-parse', '--verify', '--quiet', f'{candidate}^{{commit}}'])
        if verify.returncode == 0:
            return candidate
    return ''


def _head_blob(root: Path, rel: str) -> str | None:
    """``HEAD:<rel>`` 的 blob 哈希；该路径不在 HEAD 中（或非仓库）返回 ``None``。"""
    proc = _git(root, ['rev-parse', '--verify', f'HEAD:{rel}'])
    out = proc.stdout.strip()
    return out if proc.returncode == 0 and out else None


def _worktree_blob(root: Path, rel: str) -> str | None:
    """工作区文件的 blob 哈希；文件不存在返回 ``None``（用来判「主仓是否在途」）。"""
    if not (root / rel).is_file():
        return None
    proc = _git(root, ['hash-object', '--', rel])
    out = proc.stdout.strip()
    return out if proc.returncode == 0 and out else None


def split_inflight(entries: list[str], source_root: Path | None) -> tuple[list[str], list[str]]:
    """把备份仓脏项分成「已提交未入库」与「主仓在途」两类。

    判定只看主仓：该路径主仓工作区 blob 与 ``主仓 HEAD`` 不同（或主仓根本没有该文件
    的提交）即视为在途，别的会话还没提交完，收尾不得替它提交；其余一律算漏项。
    ``source_root`` 缺失（非仓库 / 未给）时无法区分，全部按漏项处理，宁可拦下。
    """
    if source_root is None:
        return list(entries), []
    uncommitted: list[str] = []
    inflight: list[str] = []
    for item in entries:
        rel = item[3:]
        src_head = _head_blob(source_root, rel)
        src_blob = _worktree_blob(source_root, rel)
        if src_blob is not None and src_blob != src_head:
            inflight.append(item)
        else:
            uncommitted.append(item)
    return uncommitted, inflight


def source_head_paths(source_root: Path) -> list[str]:
    """主仓 ``HEAD`` 最近一次提交里的路径（手工跑本工具时用来判「未镜像」）。"""
    proc = _git(source_root, ['diff-tree', '--root', '--no-commit-id', '--name-only',
                             '-r', '-z', 'HEAD'])
    if proc.returncode != 0:
        return []
    return sorted(rel for rel in proc.stdout.split('\0') if rel and not is_excluded(rel))


def head_gap_paths(root: Path, source_root: Path, paths: list[str]) -> list[str]:
    """主仓 ``HEAD`` 有、备份仓 ``HEAD`` 缺或 blob 不同的路径（未镜像进备份提交）。"""
    gap: list[str] = []
    for rel in paths:
        if _head_blob(source_root, rel) != _head_blob(root, rel):
            gap.append(rel)
    return sorted(gap)


def git_state(root: Path, *, source_root: Path | None = None,
              paths: list[str] | None = None) -> BackupGitState:
    """备份仓 git 侧状态：未提交漏项 / 未镜像提交 / 与上游的领先落后（只读）。

    ``source_root`` + ``paths`` 给出时加判「主仓已提交、备份仓未提交」的路径
    （``head_gap``）；工作区脏项按 :func:`split_inflight` 分出在途项，只告警不拦。
    """
    state = BackupGitState()
    try:
        entries = collect_git_dirty(root)
        state.dirty, state.inflight = split_inflight(entries, source_root)
        if source_root is not None and paths:
            state.head_gap = head_gap_paths(root, source_root, paths)
        state.upstream = _upstream_ref(root)
        if not state.upstream:
            state.note = '无上游分支引用，仅判工作区是否干净'
            return state
        proc = _git(root, ['rev-list', '--left-right', '--count', f'{state.upstream}...HEAD'])
        if proc.returncode != 0:
            state.error = f'比对 {state.upstream} 失败：{proc.stderr.strip()[:120]}'
            return state
        counts = proc.stdout.split()
        state.behind, state.ahead = int(counts[0]), int(counts[1])
    except (RuntimeError, OSError, ValueError, IndexError) as exc:
        state.error = str(exc)
    return state


def collect_scope(src_root: Path, dst_root: Path) -> list[str]:
    """对账范围：两仓已跟踪文件并集 + 主仓应入库的未跟踪文件，过滤规则排除项。"""
    rels = set(_tracked(src_root)) | set(_tracked(dst_root)) | set(_untracked(src_root))
    return sorted(rel for rel in rels if not is_excluded(rel))


def _scan_files(root: str, base: str):
    """递归产出 ``(相对路径, stat)``；``scandir`` 在 Windows 上自带属性，stat 不再发系统调用。"""
    with os.scandir(root) as entries:
        for entry in entries:
            try:
                if entry.is_dir(follow_symlinks=False):
                    if entry.name in EXCLUDED_PARTS:
                        continue
                    yield from _scan_files(entry.path, base)
                    continue
                if not entry.is_file(follow_symlinks=False):
                    continue
                if entry.name.lower().endswith(EXCLUDED_SUFFIXES):
                    continue
                rel = os.path.relpath(entry.path, base).replace(os.sep, '/')
                yield rel, entry.stat()
            except OSError:
                continue


def _walk_files(base: Path, subdir: str, cache: dict | None = None,
                side: str = 'src') -> set[str]:
    """枚举 ``base/subdir`` 下的普通文件（相对路径，posix），跳过字节码产物。

    用 ``os.scandir`` 递归（目录项自带类型与 stat）而非 ``Path.rglob`` +
    ``is_file()``：实测 29.5k 文件枚举由 41.9s 降到 2.3s，且把 stat 结果填进
    ``cache`` 后逐文件对账不必再 stat 一次（另省 19s）——这是增量对账到秒级的前提。
    """
    root = base / subdir
    if not root.is_dir():
        return set()
    out: set[str] = set()
    base_str = str(base)
    for rel, info in _scan_files(str(root), base_str):
        out.add(rel)
        if cache is not None:
            cache.setdefault(rel, {})[side] = info
    return out


def collect_mirror_scope(src_root: Path, dst_root: Path,
                         subdirs: tuple[str, ...] = MIRROR_SUBDIRS,
                         stat_cache: dict | None = None) -> list[str]:
    """镜像范围：``MIRROR_SUBDIRS`` 在两仓的文件并集（不走 git，直接枚举文件系统）。

    这些路径在备份仓被 ``.gitignore`` 忽略，``git ls-files`` 与 ``git status``
    都看不到，只能按目录枚举；枚举两侧并集，才能同时暴露「备份缺失」「备份落后」
    与「只在备份侧」三类差异。``stat_cache`` 非空时按 ``rel → {'src'|'dst': stat}``
    回填枚举期的 stat，供对账遍历直接复用（免二次 stat）。
    """
    rels: set[str] = set()
    for subdir in subdirs:
        rels |= _walk_files(src_root, subdir, stat_cache, 'src')
        rels |= _walk_files(dst_root, subdir, stat_cache, 'dst')
    return sorted(rels)


def collect_expected_only_scope(dst_root: Path,
                                subdirs: tuple[str, ...] = EXPECTED_ONLY_SUBDIRS) -> set[str]:
    """预期独有区（``_archive/``）：只枚举备份侧，返回应归入 ``expected_extra`` 的路径。

    这些原件按设计只落备份仓磁盘、不入任一仓 git，主仓侧没有同名目录可比，
    因此只枚举 ``dst_root``，命中即视为预期项（既不进 ``extra`` 也不判红灯）。
    """
    rels: set[str] = set()
    for subdir in subdirs:
        rels |= _walk_files(dst_root, subdir)
    return rels


def _size_text(size: int) -> str:
    """字节数的人读形式；只用于输出「省在哪」。"""
    if size >= 1 << 30:
        return f'{size / (1 << 30):.1f}GB'
    if size >= 1 << 20:
        return f'{size / (1 << 20):.1f}MB'
    if size >= 1 << 10:
        return f'{size / (1 << 10):.1f}KB'
    return f'{size}B'


def _full_mode(args: argparse.Namespace,
               manifest: VerifyManifest) -> tuple[bool, bool]:
    """判定本轮是否全量：返回 ``(是否周期全量, 是否全量哈希)``。

    ``--full`` 显式全量；``--no-mirror``（日更只查 git 范围）不参与周期闸门，也不回写
    戳记，避免一次小范围全量把镜像范围的全量挡掉；其余情形按基线戳记判周期。
    """
    if args.full:
        return False, True
    if args.no_mirror:
        return False, False
    due = manifest.full_due(interval_days=args.full_interval_days)
    return due, due


def last_trading_day_of_week(day: datetime | None = None) -> datetime:
    """``day`` 所在 ISO 周的最后交易日（用于「本周最后交易日强制压实」兜底）。

    优先读交易日历（含法定节假日与台账例外）；日历不可用时退回「本周周五」，
    并允许提前到 ``day`` 当天（越界时不把压实推到下周）。
    """
    today = (day or datetime.now()).date()
    week_end = today + timedelta(days=6 - today.weekday())
    try:
        from src.data.trading_calendar import trading_dates  # noqa: PLC0415

        days = trading_dates(today, week_end)
    except (RuntimeError, OSError, ValueError, TypeError, ImportError):
        days = ()
    if days:
        return datetime.combine(days[-1], datetime.min.time())
    friday = today + timedelta(days=4 - today.weekday())
    return datetime.combine(max(friday, today), datetime.min.time())


def load_watermark(path: Path | str | None = DEFAULT_WATERMARK) -> dict:
    """读派生物压实水位戳；缺失 / 不可解析一律返回空表（按「从未压实」处理）。"""
    if path is None:
        return {}
    file = Path(path)
    if not file.is_file():
        return {}
    try:
        payload = json.loads(file.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return {}
    if not isinstance(payload, dict) or payload.get('version') != WATERMARK_VERSION:
        return {}
    return payload


def save_watermark(path: Path | str | None, *, reason: str, derived_files: int,
                   derived_bytes: int, now: datetime | None = None) -> None:
    """压实成功后回写水位戳（原子替换）；失败路径调用方不得调用本函数。"""
    if path is None:
        return
    file = Path(path)
    stamp = (now or datetime.now()).isoformat(timespec='seconds')
    payload = {
        'version': WATERMARK_VERSION,
        'compacted_at': stamp,
        'reason': reason,
        'derived_files': derived_files,
        'derived_bytes': derived_bytes,
    }
    file.parent.mkdir(parents=True, exist_ok=True)
    tmp = file.with_name(file.name + '.tmp')
    tmp.write_text(json.dumps(payload, ensure_ascii=False, sort_keys=True), encoding='utf-8')
    os.replace(tmp, file)


def mark_compaction_failure(path: Path | str | None, *, reason: str,
                            now: datetime | None = None) -> None:
    """压实尝试失败后在水位戳记 ``last_failure``（保留 ``compacted_at`` 不动）。

    失败次日 ``compaction_due`` 回到 ``not_due``，镜像输出回到普通 ``deferred``——
    若不在戳里留痕，「压实失败」与「健康降档」在输出里无法区分（红线②）。压实
    成功走 :func:`save_watermark` 整体重写，本标记自然清除。
    """
    if path is None:
        return
    file = Path(path)
    payload = load_watermark(file)
    if not payload:
        payload = {'version': WATERMARK_VERSION, 'reason': reason,
                   'derived_files': 0, 'derived_bytes': 0}
    payload['last_failure'] = {
        'failed_at': (now or datetime.now()).isoformat(timespec='seconds'),
        'reason': reason,
    }
    file.parent.mkdir(parents=True, exist_ok=True)
    tmp = file.with_name(file.name + '.tmp')
    tmp.write_text(json.dumps(payload, ensure_ascii=False, sort_keys=True), encoding='utf-8')
    os.replace(tmp, file)


def compaction_due(watermark: dict, *, now: datetime | None = None,
                   interval_days: int = FULL_INTERVAL_DAYS,
                   force: bool = False) -> tuple[bool, str]:
    """派生物是否到压实期，返回 ``(是否压实, 依据)``。

    依据优先级：``manual``（``--force-compaction``）→ ``no_watermark``（从未压实）→
    ``week_last_trading_day``（本周最后一个交易日强制压实）→ ``interval``（距上次
    压实满 ``interval_days`` 天）→ ``not_due``。

    ``interval_days <= 0`` 表示关闭周期判定（只剩人工与周末兜底），不用于生产。
    """
    if force:
        return True, 'manual'
    stamp = watermark.get('compacted_at') if watermark else None
    if not stamp:
        return True, 'no_watermark'
    moment = now or datetime.now()
    try:
        last = datetime.fromisoformat(str(stamp))
    except ValueError:
        return True, 'no_watermark'
    if (moment.date() >= last_trading_day_of_week(moment).date()
            and last.isocalendar()[:2] != moment.isocalendar()[:2]):
        # 本周最后一个交易日强制压实（保证周一前备份可用）；同一周已压实过则不再重复。
        return True, 'week_last_trading_day'
    if interval_days <= 0:
        return False, 'not_due'
    if moment - last >= timedelta(days=interval_days):
        return True, 'interval'
    return False, 'not_due'


def _compaction_state(args: argparse.Namespace) -> tuple[bool, str, dict]:
    """本轮压实判定：``--no-mirror`` 一律不压实（也不回写戳记）。"""
    if args.no_mirror:
        return False, 'no_mirror', {}
    watermark = load_watermark(args.watermark)
    due, reason = compaction_due(watermark, interval_days=args.full_interval_days,
                                force=args.force_compaction)
    return due, reason, watermark


def _apply_full_flags(report: ConsistencyReport, manifest: VerifyManifest, *,
                      periodic_full: bool, full: bool, include_mirror: bool) -> None:
    """把「周期提升」写进报告状态，并在镜像范围真的全量过一次后回写戳记。"""
    if periodic_full:
        report.cache_state = 'periodic_full'
        report.cache_note = CACHE_STATE_NOTES['periodic_full']
    if full and include_mirror:
        manifest.mark_full()
        manifest.save()


def _apply_compaction(report: ConsistencyReport, manifest: VerifyManifest,
                      args: argparse.Namespace, *, compact_due: bool,
                      compact_reason: str, watermark: dict,
                      periodic_full: bool, full: bool) -> None:
    """压实结账：报告状态、全量戳记、水位戳推进（失败不推进，红线②）。"""
    report.compaction_due = compact_due
    report.compaction_reason = compact_reason
    report.compaction_interval_days = args.full_interval_days
    report.derived_compacted_at = str(watermark.get('compacted_at') or '')
    last_failure = watermark.get('last_failure') or {}
    report.compaction_last_failure = (dict(last_failure)
                                      if isinstance(last_failure, dict) else {})
    if report.derived_compacted_at:
        try:
            last = datetime.fromisoformat(report.derived_compacted_at)
            report.compaction_stale_days = max(
                0, (datetime.now() - last).days)
        except ValueError:
            report.compaction_stale_days = -1
    _apply_full_flags(report, manifest, periodic_full=periodic_full, full=full,
                      include_mirror=not args.no_mirror)
    if compact_due and not periodic_full:
        report.cache_state = 'periodic_compaction'
        report.cache_note = CACHE_STATE_NOTES['periodic_compaction']
    # 只有「压实日 + 真写过盘 + 派生物零残留」才推进：否则失败会被「未到压实日」
    # 掩盖到下一个周期（红线②）。
    if (compact_due and args.sync and not report.derived_missing
            and not report.derived_behind):
        save_watermark(args.watermark, reason=compact_reason,
                       derived_files=report.tier_counts.get(backup_tiers.DERIVED, 0),
                       derived_bytes=report.tier_bytes.get(backup_tiers.DERIVED, 0))
        report.watermark_written = True
        report.compaction_last_failure = {}   # 本轮压实成功，历史失败标记就地终结
    elif compact_due and args.sync and (report.derived_missing
                                        or report.derived_behind):
        # 压实日同步后仍有派生物差异＝压实失败：水位戳留痕。次日回到 not_due 后，
        # 报告与日更摘要凭这个标记持续显式告警，直到压实真正成功。
        mark_compaction_failure(args.watermark, reason=compact_reason)
        report.watermark_written = False
        stamp = load_watermark(args.watermark)
        report.compaction_last_failure = dict(stamp.get('last_failure') or {})


def write_report(report: ConsistencyReport, out_dir: Path = REPORT_DIR) -> Path:
    """把不一致清单写 ``out_dir/backup_consistency_<时间戳>.json``，返回路径。"""
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f'backup_consistency_{datetime.now():%Y%m%d_%H%M%S}.json'
    payload = {'generated_at': datetime.now().isoformat(timespec='seconds'), **report.as_dict()}
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=1), encoding='utf-8')
    return path


def _print_human(report: ConsistencyReport, args: argparse.Namespace, path: Path) -> None:
    """人读输出：总量、tier 分档、增量对账与逐条清单（只读展示）。"""
    print(f'对账 {report.checked} 个文件：缺失 {len(report.missing)} / '
          f'落后 {len(report.behind)} / 只在备份侧 {len(report.extra)}')
    raw_n = report.tier_counts.get(backup_tiers.RAW, 0)
    derived_n = report.tier_counts.get(backup_tiers.DERIVED, 0)
    stale = (f'，距上次压实 {report.compaction_stale_days} 天'
             if report.compaction_stale_days >= 0 else '')
    failure = ''
    if report.compaction_last_failure:
        failure = (f'；上次压实失败于 '
                   f'{report.compaction_last_failure.get("failed_at", "?")}'
                   f'（{report.compaction_last_failure.get("reason", "?")}）')
    deferred = '' if report.compaction_due else (
        f'，未到压实期跳过 {report.deferred} 件{stale}{failure}')
    stamp = f'，已回写水位戳 {report.derived_compacted_at or "—"}' if report.watermark_written else ''
    print(f'分档：原始件 {raw_n} 件（缺失 {len(report.raw_missing)} / '
          f'落后 {len(report.raw_behind)}）；派生物 {derived_n} 件'
          f'（压实 {report.compaction_reason}{stamp}{deferred}）')
    print(f'分类：git 跟踪 缺失 {len(report.missing_git)} / 落后 {len(report.behind_git)} / '
          f'只在备份侧 {len(report.extra_git)}；镜像补齐 {report.copied} 个 / '
          f'补齐后仍不一致 {len(report.mirror_residual)} 个')
    if report.expected_extra:
        detail = ' / '.join(f'{code} {count} 件'
                            for code, count in sorted(report.expected_extra_rules.items()))
        print(f'预期独有 {len(report.expected_extra)} 件（{detail}；只落备份侧或已裁定保留，'
              f'不计入 extra）')
        reasons = {code: reason for _prefix, code, reason in EXPECTED_EXTRA_RULES}
        for code, count in sorted(report.expected_extra_rules.items()):
            if code in reasons:
                print(f'  EXPECTED {code} {count} 件（{reasons[code]}）')
    coarse = f' / 整秒 mtime 单条重算 {report.coarse}' if report.coarse else ''
    print(f'增量对账：复用 {report.skipped} 个（{_size_text(report.bytes_reused)}，'
          f'未算哈希）/ 重算 {report.hashed} 个（{_size_text(report.bytes_hashed)}）'
          f'{coarse} / 基线 {report.cache_state}（{report.cache_note}）/ '
          f'耗时 {report.elapsed_sec:.1f}s')
    if report.git is not None:
        print(f'备份仓 git：{report.git.summary()}')
        for item in report.git.dirty[:20]:
            print(f'  DIRTY   {item}（备份仓未提交，属漏项）')
        for rel in report.git.head_gap[:20]:
            print(f'  GAP     {rel}（主仓已提交，备份仓 HEAD 未镜像）')
        for item in report.git.inflight[:20]:
            print(f'  INFLIGHT {item}（主仓同样未提交，不拦收口）')
    for rel in report.missing:
        print(f'  MISSING {rel}')
    for rel in report.behind:
        print(f'  BEHIND  {rel}')
    for rel in report.extra[:20]:
        print(f'  EXTRA   {rel}（未删除，需人工裁定）')
    print(f'清单：{path}（增量基线：{args.manifest}）')


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='两仓一致性对账（逐文件 SHA256，只读）')
    parser.add_argument('--src', type=Path, default=ROOT, help='主仓根')
    parser.add_argument('--dst', type=Path, default=None, help='备份仓根（缺省经 backup_root 解析）')
    parser.add_argument('--out-dir', type=Path, default=REPORT_DIR, help='不一致清单输出目录')
    parser.add_argument('--json', action='store_true', help='stdout 输出机读 JSON')
    parser.add_argument('--no-mirror', action='store_true',
                        help='跳过磁盘镜像范围（data/local_store、reports、_backup/snapshots）')
    parser.add_argument('--sync', action='store_true',
                        help='镜像补齐与逐文件校验合并为一次遍历（链尾备份步用，持备份锁）')
    parser.add_argument('--manifest', type=Path, default=DEFAULT_MANIFEST,
                        help='增量对账基线路径（缺省 work/cache/.backup_verify_manifest.json）')
    parser.add_argument('--full', '--full-hash', dest='full', action='store_true',
                        help='强制全量哈希（不读基线结论；换机 / 恢复备份仓 / 怀疑基线后'
                             '必须跑一次复核。--full-hash 为旧名同义别名）')
    parser.add_argument('--full-interval-days', type=int, default=FULL_INTERVAL_DAYS,
                        help=f'周期全量闸门与派生物压实周期（同源，缺省 {FULL_INTERVAL_DAYS} 天，'
                             '0 关闭周期判定）。--no-mirror 不参与')
    parser.add_argument('--watermark', type=Path, default=DEFAULT_WATERMARK,
                        help='派生物压实水位戳（缺省 work/cache/.mirror_derived_watermark）')
    parser.add_argument('--force-compaction', '--full-derived', dest='force_compaction',
                        action='store_true',
                        help='强制本轮压实派生物（人工触发，等价「本周最后交易日」兜底）')
    parser.add_argument('--jobs', type=int, default=DEFAULT_JOBS,
                        help=f'差异件并发数（缺省 {DEFAULT_JOBS}，1 为串行；只影响耗时，'
                             '不影响判断与退出码）')
    parser.add_argument('--require-clean-git', action='store_true',
                        help='加判备份仓 git 侧两项：工作区无未提交文件、HEAD 与上游'
                             '（缺省 origin/main）一致；不满足即 blocking（退出码 1）。'
                             '缺省关闭；收尾链打开，日更不传（并发提交时会误红）')
    args = parser.parse_args(argv)

    try:
        dst_root = args.dst or resolve_backup_root()
    except BackupRootError as exc:
        print(f'备份仓解析失败：{exc}', file=sys.stderr)
        return 2

    try:
        rels = collect_scope(args.src, dst_root)
    except RuntimeError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    git_rels = set(rels)
    stat_cache: dict[str, dict] = {}
    expected_only: set[str] = set()
    if not args.no_mirror:
        # ``--sync`` 的枚举范围取 mirror_backup 的完整镜像范围（含 src/tests/tools/docs），
        # 这样被 .gitignore 忽略、git 范围看不到的文件也不会从校验面里消失。
        subdirs = SYNC_SUBDIRS if args.sync else MIRROR_SUBDIRS
        expected_only = collect_expected_only_scope(dst_root)
        rels = sorted(set(rels) | set(collect_mirror_scope(args.src, dst_root, subdirs,
                                                          stat_cache))
                      | expected_only)
    manifest = VerifyManifest(args.manifest)
    periodic_full, full = _full_mode(args, manifest)
    compact_due, compact_reason, watermark = _compaction_state(args)
    defer_derived = not compact_due
    if args.sync:
        lock = acquire('backup_consistency_sync')
        if lock is None:
            print('已有备份在进行（backup.lock），本次不执行，避免并发写同一备份仓',
                  file=sys.stderr)
            return EXIT_LOCK_BUSY
        try:
            report = verify(args.src, dst_root, rels, write=True, manifest=manifest,
                            full=full, git_scope=git_rels, stat_cache=stat_cache,
                            expected_only=expected_only, workers=args.jobs,
                            defer_derived=defer_derived)
        finally:
            release(lock)
    else:
        report = verify(args.src, dst_root, rels, manifest=manifest,
                        full=full, git_scope=git_rels, stat_cache=stat_cache,
                        expected_only=expected_only, workers=args.jobs,
                        defer_derived=defer_derived)
    _apply_compaction(report, manifest, args, compact_due=compact_due,
                      compact_reason=compact_reason, watermark=watermark,
                      periodic_full=periodic_full, full=full)
    if args.require_clean_git:
        # 只读 git 状态：加判「备份仓已收口」（工作区干净、提交已镜像、HEAD 与上游一致）。
        report.git_strict = True
        report.git = git_state(dst_root, source_root=args.src,
                               paths=source_head_paths(args.src))
    path = write_report(report, args.out_dir)

    if args.json:
        payload = report.as_dict()
        payload['report_path'] = str(path)
        payload['manifest_path'] = str(args.manifest)
        payload['watermark_path'] = str(args.watermark)
        print(json.dumps(payload, ensure_ascii=False))
    else:
        _print_human(report, args, path)
    return 1 if report.blocking else 0


if __name__ == '__main__':
    sys.exit(main())
