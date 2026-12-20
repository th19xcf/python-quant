"""回测复现相关 CLI 的统一退出码（各入口共用一张表，禁止各写一套）。"""
from __future__ import annotations

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_USAGE = 2
EXIT_NEEDS_DATA = 3
EXIT_PARTIAL = 4
EXIT_ALL_FAILED = 5
EXIT_INCONSISTENT = 6
EXIT_MANIFEST_MISMATCH = 7

BATCH_EXIT = {'ok': EXIT_OK, 'partial': EXIT_PARTIAL,
              'all_failed': EXIT_ALL_FAILED, 'empty': EXIT_ALL_FAILED}

EXIT_TABLE = (
    (EXIT_OK, '成功：全部折/点执行成功，或校验一致'),
    (EXIT_ERROR, '运行期异常（未预期错误，见 stderr）'),
    (EXIT_USAGE, '参数 / 规格非法（含网格路径不存在、窗口为空）'),
    (EXIT_NEEDS_DATA, '逐日 PIT 行业覆盖缺失，需要补数据（runner 的 requires_data）'),
    (EXIT_PARTIAL, '部分失败：部分折/点失败，其余结果可用'),
    (EXIT_ALL_FAILED, '全部失败：没有任何可用结果'),
    (EXIT_INCONSISTENT, '并行与串行结果不一致（给出首个差异字段与行号）'),
    (EXIT_MANIFEST_MISMATCH, 'manifest 校验失败（产物指纹或 spec 哈希不一致）'),
)
