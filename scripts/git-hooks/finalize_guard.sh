#!/bin/sh
# ===========================================================================
# QUANT_FINALIZE_GUARD v1 —— 提交收尾守卫（入库，供 pre-commit 调用）
#
# 目的：拦住「没走 tools/finalize_commit.py 的直接 git commit」。直接提交不会
# 写 token 流水，是历史漏行的唯一来源；本守卫默认阻断并给出可操作提示。
#
# 放行方式（按优先级）：
#   1. tools/finalize_commit.py 发起：它会在 git commit 进程里设
#      QUANT_FINALIZE_COMMIT=1，本守卫直接放行；
#   2. 确需直接提交：QUANT_ALLOW_DIRECT_COMMIT=1，放行并写
#      logs/git_hook_ledger.log 留痕；建议同时给 QUANT_DIRECT_COMMIT_REASON；
#   3. git commit --no-verify：绕过本守卫（同时绕过其它 pre-commit 检查）。
#      注意 post-commit 不受 --no-verify 影响，仍会补任务账本与 token 兜底行。
#
# 退出码：0 放行；1 阻断。纯 shell 判定，不启动 Python，不给正常提交增加时延。
# ===========================================================================
set -u

if [ "${QUANT_FINALIZE_COMMIT:-0}" = "1" ]; then
    exit 0
fi

ROOT=$(git rev-parse --show-toplevel 2>/dev/null) || exit 0

if [ "${QUANT_ALLOW_DIRECT_COMMIT:-0}" = "1" ]; then
    mkdir -p "$ROOT/logs" 2>/dev/null
    ts=$(date '+%Y-%m-%dT%H:%M:%S')
    reason=$(printf '%s' "${QUANT_DIRECT_COMMIT_REASON:-未注明原因}" | tr '\n' ' ')
    printf '%s direct_commit_allowed_by_env reason=%s\n' "$ts" "$reason" \
        >>"$ROOT/logs/git_hook_ledger.log" 2>/dev/null
    echo "[finalize-guard] QUANT_ALLOW_DIRECT_COMMIT=1：本次直接提交已放行并留痕；" >&2
    echo "[finalize-guard] post-commit 会补 token 流水（calls/耗时 unmeasured），收尾请手工复核。" >&2
    exit 0
fi

cat >&2 <<'EOF'
[finalize-guard] 本次提交未经过 tools/finalize_commit.py，已阻断。
原因：直接 git commit 不会写 token 流水与任务账本，历史上的漏行就是这样产生的。
正确做法（收尾一条命令）：
  git add -p <本单文件>
  python tools/finalize_commit.py --paths <显式路径> --message "<中文无空行信息>" --apply --oneline
确需直接提交（例如修复收尾脚本本身、或 finalize 暂时不可用）：
  QUANT_ALLOW_DIRECT_COMMIT=1 QUANT_DIRECT_COMMIT_REASON="<原因>" git commit ...
  该放行会写入 logs/git_hook_ledger.log 留痕；post-commit 仍会补一行 token 流水（unmeasured）。
最后手段：git commit --no-verify（同时绕过本守卫与 ruff；post-commit 仍会补流水）。
EOF
exit 1
