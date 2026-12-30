"""运行时环境变量统一设置（P2-2）。

集中声明业务代码用到的环境变量：名称、类型、默认值与是否必填；所有读取
都必须经本模块的访问器，禁止在业务代码里散落 ``os.environ.get``。

设计约束
--------
- **变量名不变**：registry 中的 ``name`` 与历史环境变量逐字一致，用户无需改
  ``.env``。
- **唯一解析入口**：所有读取都走 :func:`get_env` / :func:`_raw_value`，业务代码
  与 ``tools/`` 入口一律调用本模块的访问器（如 :func:`skip_mysql_enabled`），
  不得再写 ``os.environ.get('QUANT_...')`` 第二份实现。
- **解析优先级固定**：进程环境变量 > 项目根 ``.env``（配置文件）> ``EnvSpec.default``；
  空字符串按「未设置」处理（个别需要区分「显式置空」的旧开关用
  ``empty_as_unset=False``），即落到 ``.env`` 或默认值。
- **布尔取值统一**：``1/true/yes/on``（大小写不敏感、去首尾空白）为真，
  ``0/false/no/off`` 为假；其余取值抛 :class:`EnvConfigError` 而**不**回落默认。
  选择报错而非告警回落：这些开关控制脱库、跳过 TLS 校验等安全边界，静默按默认
  值运行会把「配置写错」变成「行为看似正常但语义相反」，宁可启动即失败。
- **默认值不变**：每个 ``EnvSpec.default`` 都取自迁移前代码的默认值。
- **启动即校验**：``validate_env_settings()`` 一次性检查所有已声明变量，
  必填缺失或类型非法时汇总抛出 :class:`EnvConfigError`，不带着错值继续跑。
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable

ROOT = Path(__file__).resolve().parents[2]
ENV_FILE = ROOT / '.env'

_MISSING = object()
TRUTHY = frozenset({'1', 'true', 'yes', 'on'})
FALSY = frozenset({'0', 'false', 'no', 'off', ''})

#: ``.env`` 兜底缓存：mtime 变化时重读，避免每次访问都读盘。
_env_file_cache: dict[str, Any] = {'mtime': None, 'values': {}}

#: manifest 侧车回写 / 逐件对账并行线程数的上限（超出按上限截断）。
MANIFEST_PARALLEL_WORKERS_MAX = 16


class EnvConfigError(ValueError):
    """环境变量缺失或类型非法。"""


@dataclass(frozen=True)
class EnvSpec:
    """单个环境变量的声明。"""

    name: str
    kind: str
    default: Any = _MISSING
    required: bool = False
    description: str = ''
    choices: tuple[str, ...] = ()
    truthy: frozenset[str] = TRUTHY
    falsy: frozenset[str] = FALSY
    empty_as_unset: bool = True


#: 所有已收口的运行时环境变量。新增变量必须先在此登记，再经访问器读取。
ENV_SPECS: dict[str, EnvSpec] = {
    'QUANT_LIMIT_INPUT': EnvSpec(
        name='QUANT_LIMIT_INPUT', kind='choice', default='table',
        choices=('table', 'self'),
        description='涨跌停/可成交性输入：table=新表（默认），self=旧 A 侧自算',
    ),
    'QUANT_CHANGELOG_TASK': EnvSpec(
        name='QUANT_CHANGELOG_TASK', kind='str', default='',
        description='原子写变更台账的任务名；空表示按调用栈推断',
    ),
    'QUANT_CHANGELOG_OPERATOR': EnvSpec(
        name='QUANT_CHANGELOG_OPERATOR', kind='str', default='system',
        description='原子写变更台账的操作者',
    ),
    'QUANT_INDICATOR_PARAMS_PATH': EnvSpec(
        name='QUANT_INDICATOR_PARAMS_PATH', kind='str', default='',
        description='副图指标参数 JSON 覆盖路径；空用 config/indicator_params.json',
    ),
    'QUANT_MA_PERIODS_PATH': EnvSpec(
        name='QUANT_MA_PERIODS_PATH', kind='str', default='',
        description='主图均线周期 JSON 覆盖路径；空用 config/ma_periods.json',
    ),
    'SW_CA_BUNDLE': EnvSpec(
        name='SW_CA_BUNDLE', kind='str', default='',
        description='申万行业下载 CA 证书 PEM；空用系统 CA 正常校验',
    ),
    'SW_ALLOW_INSECURE': EnvSpec(
        name='SW_ALLOW_INSECURE', kind='bool', default=False,
        description='申万下载跳过 TLS 校验（应急，默认关闭）',
    ),
    'TDX_ONLINE_SERVERS': EnvSpec(
        name='TDX_ONLINE_SERVERS', kind='str', default='',
        description='通达信在线行情服务器覆盖，格式 ip:port,ip:port',
    ),
    'QUANT_MANIFEST_FULL_HASH': EnvSpec(
        name='QUANT_MANIFEST_FULL_HASH', kind='bool', default=False,
        description='manifest 事实缓存强制全量重算',
    ),
    'QUANT_MANIFEST_HASH_CACHE': EnvSpec(
        name='QUANT_MANIFEST_HASH_CACHE', kind='str', default='',
        description='manifest 事实缓存文件覆盖路径；空用 work/cache/manifest_facts.json',
    ),
    'QUANT_MANIFEST_PARALLEL_WORKERS': EnvSpec(
        name='QUANT_MANIFEST_PARALLEL_WORKERS', kind='int', default=1,
        description=('日更 manifest 侧车回写与逐件对账的并行线程数；1=串行，'
                     f'上限 {MANIFEST_PARALLEL_WORKERS_MAX}（超出按上限截断）。'
                     '默认 1：2026-12-29 冷缓存（清 work/cache/manifest_facts.json）'
                     '各跑 2 次取较小值，串行 199.9s / 并发 8 174.0s，只省 25.9s，'
                     '且并发两次 234.9s~174.0s 波动大于收益，未达「稳定省 30s」门槛，'
                     '故维持串行、只保留人工调高的口子'),
    ),
    'QUANT_QUOTES_SIDECAR_MODE': EnvSpec(
        name='QUANT_QUOTES_SIDECAR_MODE', kind='choice', default='sidecar',
        choices=('sidecar', 'ledger'),
        description=('行情逐件侧车写入模式：sidecar=继续写逐件 '
                     '<code>.manifest.json（缺省，读侧仍读侧车）；ledger=停写逐件'
                     '侧车、只写 kind 级台账（须读侧接线完成后才可切换）'),
    ),
    'QUANT_DAILY_FILL_WORKERS': EnvSpec(
        name='QUANT_DAILY_FILL_WORKERS', kind='int', default=4,
        description=('日更行情采集的并发线程数；1=串行。默认 4：并发只消除 RTT '
                     '串行浪费，请求间隔仍由 TencentClient 的全局 RateLimiter '
                     '（min_interval=0.05s）控制，不放大对端 QPS'),
    ),
    'QUANT_BUILD_WORKERS': EnvSpec(
        name='QUANT_BUILD_WORKERS', kind='int', default=4,
        description=('本地行情构建主循环的并发线程数；1=串行。默认 4：单件主要成本'
                     '是 H 盘机械盘随机读，线程数继续加大不会线性加速，且要给'
                     '同一条日更链路的其它步骤留 IO'),
    ),
    'QUANT_SOURCE_MIN_INTERVAL': EnvSpec(
        name='QUANT_SOURCE_MIN_INTERVAL', kind='float', default=0.05,
        description=('取数层相邻两次请求的最小间隔（秒），AkShare / BaoStock 取数'
                     '共用同一口径；0=显式关闭节流（不建议）。默认 0.05 沿用仓库'
                     '既有全局限速约定（TencentClient 默认 min_interval=0.05、'
                     'docs/数据分层与维护说明「全局限速 min_interval=0.05s 不变」），'
                     '两源均未公开 QPS 上限，故取既有约定值而非另猜；'
                     '0.05s 即单源 ≤20 QPS，且单连接串行语义不变'),
    ),
    'QUANT_MEM_TRACE': EnvSpec(
        name='QUANT_MEM_TRACE', kind='bool', default=False,
        description='显式开启 tracemalloc 内存跟踪（默认关闭，开启拖慢热路径）',
    ),
    'QUANT_SKIP_MYSQL': EnvSpec(
        name='QUANT_SKIP_MYSQL', kind='bool', default=False,
        description=('全局脱库开关：置位后所有兜底分支一律不连 MySQL'
                     '（真值 1/true/yes/on，假值 0/false/no/off）'),
    ),
    'QUANT_CLOSE_FUND_DIVIDEND_PENDING_SCOPE': EnvSpec(
        name='QUANT_CLOSE_FUND_DIVIDEND_PENDING_SCOPE', kind='str', default='',
        empty_as_unset=False,
        description='非 ETF 基金分红待定项的 strict 口径：all/etf/none',
    ),
    'QUANT_CLOSE_FUND_DIVIDEND_PENDING': EnvSpec(
        name='QUANT_CLOSE_FUND_DIVIDEND_PENDING', kind='str', default='',
        empty_as_unset=False,
        description='旧布尔开关，兼容保留：真值→all，假值→none',
    ),
    'QUANT_ALLOW_STANDALONE': EnvSpec(
        name='QUANT_ALLOW_STANDALONE', kind='str', default='',
        description='显式允许独立写入（值必须为 1）',
    ),
    'QUANT_STANDALONE_REASON': EnvSpec(
        name='QUANT_STANDALONE_REASON', kind='str', default='',
        description='独立写入理由，写入 standalone ledger',
    ),
    'QUANT_RUN_TOKEN': EnvSpec(
        name='QUANT_RUN_TOKEN', kind='str', default='',
        description='调度令牌（进程内部使用，由 daily_update 注入）',
    ),
    'QUANT_RUN_TOKEN_FILE': EnvSpec(
        name='QUANT_RUN_TOKEN_FILE', kind='str', default='',
        description='调度锁文件路径（进程内部使用）',
    ),
    'QUANT_DAILY_LOCK_MAX_HOURS': EnvSpec(
        name='QUANT_DAILY_LOCK_MAX_HOURS', kind='float', default=12.0,
        description='日更入口锁持有时长上限（小时），超过判陈旧',
    ),
    'QUANT_MAINT_LOCK_MAX_HOURS': EnvSpec(
        name='QUANT_MAINT_LOCK_MAX_HOURS', kind='float', default=12.0,
        description='维护入口锁持有时长上限（小时）',
    ),
    'QUANT_TOOL_CALLS': EnvSpec(
        name='QUANT_TOOL_CALLS', kind='str', default='',
        description='收口时记录的本会话工具调用数（非数字按未提供处理）',
    ),
    'QUANT_SESSION_USAGE_ROOT': EnvSpec(
        name='QUANT_SESSION_USAGE_ROOT', kind='str', default='',
        description=('会话用量事件缓存根（含 *.jsonl）；空=先试 TRAE_HUB_EVENT_CACHE '
                     '或原位置，再试 work/cache/session_usage'),
    ),
}


def _parse_env_file(text: str) -> dict[str, str]:
    """最简 .env 解析：``KEY=VALUE``，忽略注释与空行，去掉成对引号。"""
    values: dict[str, str] = {}
    for line in text.splitlines():
        item = line.strip()
        if not item or item.startswith('#') or '=' not in item:
            continue
        key, _, value = item.partition('=')
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {'"', "'"}:
            value = value[1:-1]
        if key:
            values[key] = value
    return values


def _env_file_values() -> dict[str, str]:
    """读取项目根 `.env`（兜底用），按 mtime 缓存。"""
    try:
        mtime = ENV_FILE.stat().st_mtime
    except OSError:
        return {}
    if _env_file_cache['mtime'] == mtime:
        return _env_file_cache['values']
    try:
        text = ENV_FILE.read_text(encoding='utf-8-sig')
    except OSError:
        return {}
    values = _parse_env_file(text)
    _env_file_cache['mtime'] = mtime
    _env_file_cache['values'] = values
    return values


def _raw_value(name: str) -> str | None:
    """进程环境变量优先，`.env` 兜底；未设置返回 None。"""
    if name in os.environ:
        return os.environ[name]
    return _env_file_values().get(name)


def _coerce(spec: EnvSpec, raw: str) -> Any:
    """按声明类型转换，非法值抛出带变量名与取值的清晰错误。"""
    if spec.kind == 'str':
        return raw
    if spec.kind == 'int':
        try:
            return int(raw.strip())
        except ValueError as exc:
            raise EnvConfigError(
                f'环境变量 {spec.name}={raw!r} 不是合法整数（{spec.description}）') from exc
    if spec.kind == 'float':
        try:
            return float(raw.strip())
        except ValueError as exc:
            raise EnvConfigError(
                f'环境变量 {spec.name}={raw!r} 不是合法数字（{spec.description}）') from exc
    if spec.kind == 'bool':
        lowered = raw.strip().lower()
        if lowered in spec.truthy:
            return True
        if lowered in spec.falsy:
            return False
        raise EnvConfigError(
            f'环境变量 {spec.name}={raw!r} 不是合法布尔值'
            f'（可用：{sorted(spec.truthy | spec.falsy)}；{spec.description}）')
    if spec.kind == 'choice':
        lowered = raw.strip().lower()
        if lowered in spec.choices:
            return lowered
        raise EnvConfigError(
            f'环境变量 {spec.name}={raw!r} 不在允许取值 {list(spec.choices)} 内'
            f'（{spec.description}）')
    raise EnvConfigError(f'环境变量 {spec.name} 声明了未知类型 {spec.kind!r}')


def _resolve_spec(spec: EnvSpec) -> Any:
    """按给定声明解析单个变量（get_env 与启动校验共用）。"""
    raw = _raw_value(spec.name)
    if raw is None or (spec.empty_as_unset and raw.strip() == ''):
        if spec.required:
            raise EnvConfigError(
                f'缺少必填环境变量 {spec.name}（{spec.description}）')
        if spec.default is _MISSING:
            raise EnvConfigError(
                f'环境变量 {spec.name} 既未设置也没有默认值（{spec.description}）')
        return spec.default
    return _coerce(spec, raw)


def get_env(name: str) -> Any:
    """按 registry 声明读取并校验单个环境变量；未登记即报错。"""
    spec = ENV_SPECS.get(name)
    if spec is None:
        raise KeyError(f'环境变量 {name} 未在 ENV_SPECS 登记，请先声明再读取')
    return _resolve_spec(spec)


def validate_env_settings(
    specs: Iterable[EnvSpec] | None = None,
) -> dict[str, Any]:
    """启动时一次性校验环境变量；错误汇总后抛出，不带着错值往下跑。"""
    selected = list(ENV_SPECS.values() if specs is None else specs)
    resolved: dict[str, Any] = {}
    errors: list[str] = []
    for spec in selected:
        try:
            resolved[spec.name] = _resolve_spec(spec)
        except EnvConfigError as exc:
            errors.append(str(exc))
    if errors:
        raise EnvConfigError('环境变量配置校验失败：\n- ' + '\n- '.join(errors))
    return resolved


# ---------------------------------------------------------------------------
# 业务访问器：模块只准调用这里，不再直接读 os.environ
# ---------------------------------------------------------------------------

def limit_input_mode() -> str:
    """涨跌停输入模式：``table``（默认）或 ``self``。"""
    return get_env('QUANT_LIMIT_INPUT')


def changelog_task() -> str:
    """原子写台账任务名；空字符串表示按调用栈推断。"""
    return str(get_env('QUANT_CHANGELOG_TASK')).strip()


def changelog_operator() -> str:
    """原子写台账操作者，空值回落到 ``system``。"""
    return str(get_env('QUANT_CHANGELOG_OPERATOR')).strip() or 'system'


def indicator_params_override() -> Path | None:
    """指标参数文件覆盖路径；未设置返回 None。"""
    raw = str(get_env('QUANT_INDICATOR_PARAMS_PATH')).strip()
    return Path(raw) if raw else None


def ma_periods_override() -> Path | None:
    """均线周期文件覆盖路径；未设置返回 None。"""
    raw = str(get_env('QUANT_MA_PERIODS_PATH')).strip()
    return Path(raw) if raw else None


def sw_ca_bundle() -> str:
    """申万下载 CA 证书路径；空表示用系统 CA。"""
    return str(get_env('SW_CA_BUNDLE')).strip()


def sw_allow_insecure() -> bool:
    """申万下载是否跳过 TLS 校验。"""
    return bool(get_env('SW_ALLOW_INSECURE'))


def tdx_online_servers_raw() -> str:
    """通达信在线服务器覆盖串；空表示用内置候选。"""
    return str(get_env('TDX_ONLINE_SERVERS')).strip()


def manifest_full_hash() -> bool:
    """manifest 事实缓存是否强制全量重算。"""
    return bool(get_env('QUANT_MANIFEST_FULL_HASH'))


def manifest_hash_cache_override() -> str:
    """manifest 事实缓存文件覆盖路径；空表示用默认位置。"""
    return str(get_env('QUANT_MANIFEST_HASH_CACHE')).strip()


def quotes_sidecar_mode() -> str:
    """行情逐件侧车写入模式：``sidecar``（缺省）或 ``ledger``。

    ``ledger`` 停写逐件 ``<code>.manifest.json``、由 kind 级台账承接记账；读侧
    尚未接线，故缺省必须是 ``sidecar``，切到 ``ledger`` 须在读侧完成后另行开启。
    """
    return str(get_env('QUANT_QUOTES_SIDECAR_MODE'))


def manifest_parallel_workers() -> int:
    """日更 manifest 侧车回写 / 逐件对账的并行线程数（1~上限；1 表示串行）。

    上限 :data:`MANIFEST_PARALLEL_WORKERS_MAX` 防手滑写成几百路把句柄打满；
    默认 1（2026-12-29 冷缓存实测并发 8 只省 25.9s 且抖动大，未达门槛；
    需要并行时显式设 >1）。
    """
    return max(1, min(MANIFEST_PARALLEL_WORKERS_MAX,
                      int(get_env('QUANT_MANIFEST_PARALLEL_WORKERS'))))


def daily_fill_workers() -> int:
    """日更行情采集的并发线程数（≥1；1 表示串行）。"""
    return max(1, int(get_env('QUANT_DAILY_FILL_WORKERS')))


def build_workers() -> int:
    """本地行情构建主循环的并发线程数（≥1；1 表示串行）。"""
    return max(1, int(get_env('QUANT_BUILD_WORKERS')))


def source_min_interval() -> float:
    """取数层单源相邻请求最小间隔（秒）；0 表示显式关闭节流，负值报错。"""
    value = float(get_env('QUANT_SOURCE_MIN_INTERVAL'))
    if value < 0:
        raise EnvConfigError(
            f'环境变量 QUANT_SOURCE_MIN_INTERVAL={value!r} 不能为负'
            '（取数层节流间隔，秒；0=关闭节流）')
    return value


def mem_trace_enabled() -> bool:
    """是否显式开启 tracemalloc。"""
    return bool(get_env('QUANT_MEM_TRACE'))


def skip_mysql_enabled() -> bool:
    """全局脱库开关：为真时任何兜底分支都不得建立 MySQL 连接。"""
    return bool(get_env('QUANT_SKIP_MYSQL'))


def fund_dividend_pending_scope_raw() -> str | None:
    """新口径开关原值（None=未设置，空串=显式置空）。"""
    raw = _raw_value('QUANT_CLOSE_FUND_DIVIDEND_PENDING_SCOPE')
    return _coerce(ENV_SPECS['QUANT_CLOSE_FUND_DIVIDEND_PENDING_SCOPE'], raw) if raw is not None else None


def fund_dividend_pending_legacy_raw() -> str | None:
    """旧布尔开关原值（None=未设置，空串=显式置空）。"""
    raw = _raw_value('QUANT_CLOSE_FUND_DIVIDEND_PENDING')
    return _coerce(ENV_SPECS['QUANT_CLOSE_FUND_DIVIDEND_PENDING'], raw) if raw is not None else None


def standalone_allowed() -> bool:
    """是否通过环境变量显式放行独立写入（仅值为 ``1`` 生效）。"""
    return str(get_env('QUANT_ALLOW_STANDALONE')) == '1'


def standalone_reason() -> str:
    """独立写入理由。"""
    return str(get_env('QUANT_STANDALONE_REASON'))


def run_token_raw() -> str | None:
    """调度令牌 JSON 原值；未设置返回 None。"""
    raw = str(get_env('QUANT_RUN_TOKEN'))
    return raw or None


def run_token_file_override() -> str | None:
    """调度锁文件覆盖路径；未设置返回 None。"""
    raw = str(get_env('QUANT_RUN_TOKEN_FILE'))
    return raw or None


def daily_lock_max_hours() -> float:
    """日更入口锁最大持有时长（小时）。"""
    return float(get_env('QUANT_DAILY_LOCK_MAX_HOURS'))


def maintenance_lock_max_hours() -> float:
    """维护入口锁最大持有时长（小时）。"""
    return float(get_env('QUANT_MAINT_LOCK_MAX_HOURS'))


def tool_calls_override() -> int | None:
    """本会话工具调用数覆盖；非数字按未提供处理（保持历史行为）。"""
    raw = str(get_env('QUANT_TOOL_CALLS')).strip()
    return int(raw) if raw.isdigit() else None


def session_usage_root_override() -> str:
    """会话用量事件缓存根覆盖；空表示按默认顺序探测。"""
    return str(get_env('QUANT_SESSION_USAGE_ROOT')).strip()


def env_spec_table() -> list[dict[str, Any]]:
    """registry 的可打印快照，供文档与测试核对。"""
    return [
        {
            'name': spec.name,
            'kind': spec.kind,
            'default': None if spec.default is _MISSING else spec.default,
            'required': spec.required,
            'description': spec.description,
        }
        for spec in ENV_SPECS.values()
    ]
