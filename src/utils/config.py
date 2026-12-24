#!/usr/bin/env python3

r"""
配置管理模块

该模块负责管理系统的所有配置项，包括：
- 数据库配置
- 数据配置
- 日志配置
- 插件配置

特性：
1. 基于Pydantic V2的类型验证
2. 支持环境变量配置
3. 支持配置热加载（仅对 get_config() 调用方生效；模块级 config 是导入期快照，不随热加载刷新）
4. 详细的配置文档
"""

import os
import threading
import time
from pathlib import Path
from typing import Any, Dict, List, Set

from loguru import logger
from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

# 运行时环境变量统一设置的再导出：业务代码既可 `from src.utils.env_settings import ...`
# 也可 `from src.utils.config import ...` 取同一套访问器（P2-2）。
from .env_settings import (  # noqa: F401
    ENV_SPECS,
    EnvConfigError,
    EnvSpec,
    get_env,
    validate_env_settings,
)


def _validate_port_value(value: int) -> int:
    """端口号合法范围校验（DatabaseSettings 使用）"""
    if value < 1 or value > 65535:
        raise ValueError('端口号必须在1-65535之间')
    return value


#: 已告警过的明文远程连接（host, port），避免同一进程内重复刷日志。
_PLAINTEXT_WARNED: set[tuple[str, int]] = set()


class DatabaseSettings(BaseSettings):
    """数据库配置"""
    host: str = Field(default="localhost", description="数据库主机")
    port: int = Field(default=3306, description="数据库端口")
    username: str = Field(default="root", description="数据库用户名")
    password: str = Field(default="", description="数据库密码")
    database: str = Field(default="stock_quant", description="数据库名称")
    charset: str = Field(default="utf8mb4", description="数据库字符集")
    # 传输层加密开关：给出 CA 证书路径即启用 TLS，留空则维持明文内网连接
    # （默认留空，不改变既有部署行为；接实盘资金接口前必须配置）
    ssl_ca: str = Field(default="", description="MySQL TLS CA 证书路径，空表示不启用 TLS")
    pool_size: int = Field(default=10, description="连接池大小")
    max_overflow: int = Field(default=10, description="连接池溢出上限（池满后最多再开临时连接数）")
    pool_timeout: int = Field(default=30, description="池满后获取连接的最大等待秒数，超时抛 QueuePool 上限错误")
    pool_recycle: int = Field(default=3600, description="连接池回收时间")

    @field_validator('port')
    @classmethod
    def validate_port(cls, v: int) -> int:
        """验证端口号"""
        return _validate_port_value(v)

    @field_validator('pool_size')
    @classmethod
    def validate_pool_size(cls, v: int) -> int:
        """验证连接池大小"""
        if v < 1:
            raise ValueError('连接池大小必须大于0')
        return v

    @field_validator('max_overflow')
    @classmethod
    def validate_max_overflow(cls, v: int) -> int:
        """验证连接池溢出上限。

        显式设置为 0 时池满即等待；负数在 SQLAlchemy 中表示不限量，因此只允许 >= 0。
        """
        if v < 0:
            raise ValueError('连接池溢出上限不能为负数')
        return v

    @field_validator('pool_timeout')
    @classmethod
    def validate_pool_timeout(cls, v: int) -> int:
        """验证获取连接等待时长：必须为正，避免池满后无限阻塞"""
        if v < 1:
            raise ValueError('获取连接等待时长必须大于0秒')
        return v

    @model_validator(mode='after')
    def warn_plaintext_remote(self) -> 'DatabaseSettings':
        """非本机地址带密码但未配置 CA 时告警：凭据将以明文传输。"""
        local_hosts = {'localhost', '127.0.0.1', '::1'}
        if self.password and not self.ssl_ca and self.host not in local_hosts:
            key = (self.host, self.port)
            if key not in _PLAINTEXT_WARNED:
                _PLAINTEXT_WARNED.add(key)
                logger.warning(
                    '数据库连接未启用 TLS（DATABASE__SSL_CA 为空），'
                    f'到 {self.host}:{self.port} 的凭据将明文传输；接非本机库请配置 CA'
                )
        return self


class DataSettings(BaseSettings):
    """数据配置"""
    # 容忍旧 .env 中的已下线变量（DATA__UPDATE_INTERVAL / DATA__REDIS__* 等），
    # 避免历史环境升级后启动失败；已废弃字段见下方 DEPRECATED 段。
    model_config = SettingsConfigDict(extra='ignore')

    tdx_data_path: str = Field(default="", description="通达信数据路径")
    # 腾讯日线补数：逐标的比对 TDX .day 末根，已到目标日的标的跳过腾讯抓取，
    # 交由同轮 build 从 TDX 写入本地列存（仅当本轮计划含 build 且开跑预检确认
    # 通达信就绪时生效，见 tools/daily_update.py::_fill_skip_tdx_covered）。
    # 置 False 可回滚为全量抓取。
    fill_skip_tdx_covered: bool = Field(
        default=True,
        description="腾讯补数跳过 TDX .day 已有目标日末根的标的（需 build 在计划内且预检就绪）",
    )
    max_workers: int = Field(default=4, description="数据获取最大工作线程数")

    # ---- 已废弃（DEPRECATED）：仅为兼容旧 .env 保留，生产代码无任何读取方 ----
    # 原 UI 定时刷新 / 启动时自动更新 stock_basic 的入口已下线；设置这些变量
    # 不会触发任何行为。新代码请勿读取，也勿依赖其默认值。
    update_interval: int = Field(default=3600, description="[已废弃] 数据更新间隔(秒)")
    auto_update_stock_basic: bool = Field(default=False, description="[已废弃] 启动时自动更新股票基本信息")
    stock_basic_update_interval: int = Field(default=7, description="[已废弃] 股票基本信息更新间隔（天）")

    # 远程数据源开关（默认关闭）：关闭时运行时取数只读本地通达信文件，
    # 不发起任何网络请求；命令行批量同步需要显式开启后才允许调用 Baostock/AkShare。
    allow_remote_sources: bool = Field(
        default=False,
        description="是否允许运行时/批量同步使用 Baostock/AkShare 等远程数据源",
    )

    # 远程数据源子进程隔离（灰度开关，默认关闭）
    # 开启后 AkShare/BaoStock 等纯网络源在独立进程内执行，超时可直接终止进程，
    # 避免第三方库挂死拖住整个主进程。
    use_subprocess_sources: bool = Field(default=False, description="远程数据源是否启用子进程隔离")

    # 本地列存（Parquet）：行情/因子/分红的主读取源。
    # 实际取数顺序（见 DataFetcher.get_stock_data）：
    #   缓存 → 本地列存 → 数据源（TDX .day 同步；远程源并行竞速、首个成功即返回）
    #   → 远程 MySQL 兜底（仅 remote_database_fallback=True 时）。
    # 注意远程库是「最后兜底」而不是第二跳；默认配置下读侧完全离线。
    local_store_enabled: bool = Field(
        default=True,
        description="是否启用本地 Parquet 列存作为行情/因子/分红主读取源",
    )
    local_store_path: str = Field(
        default="data/local_store",
        description="本地列存根目录（相对项目根目录或绝对路径）",
    )
    # 当日日线「定版」时刻（HH:MM）。15:00 收盘后科创板/创业板盘后固定价格
    # 交易到 15:30 才结束，实时源（腾讯）在定版前返回的当日 bar 是仍在变化
    # 的快照（成交量/成交额未冻结）。该时刻之前采集入库路径不写当日 bar。
    daily_bar_settle_time: str = Field(
        default="15:45",
        description="当日日线视为已定版的时刻（HH:MM），此前不写入当日 bar",
    )
    # 远程数据库兜底（默认关闭）：关闭时读侧不发起任何 MySQL 查询；
    # 仅当本地列存与通达信都没有数据时才允许显式打开。
    remote_database_fallback: bool = Field(
        default=False,
        description="本地与通达信均无数据时，是否允许回退到远程 MySQL 读行情",
    )

    # 数据源重试配置
    retry_max_retries: int = Field(default=3, description="数据源请求最大重试次数")
    retry_delay: float = Field(default=1.0, description="首次重试间隔(秒)")
    retry_backoff_factor: float = Field(default=2.0, description="重试退避倍数，1.0 表示固定间隔")
    retry_max_delay: float = Field(default=30.0, description="单次重试最大间隔(秒)")

    # Baostock配置
    default_stock_codes: List[str] = Field(default=["sh.600000", "sz.000001", "sz.300001"], description="默认股票代码列表")
    default_index_codes: List[str] = Field(default=["000001.SH", "399001.SZ", "399006.SZ"], description="默认指数代码列表（标准 ts_code 口径）")
    supported_frequencies: List[str] = Field(default=["1", "5", "15", "30", "60"], description="支持的分钟线频率")
    default_days: int = Field(default=30, description="默认数据更新天数")
    default_minute_days: int = Field(default=3, description="默认分钟线数据下载天数")
    default_realtime_days: int = Field(default=5, description="默认实时数据替代天数")

    @field_validator('max_workers')
    @classmethod
    def validate_max_workers(cls, v: int) -> int:
        """验证最大工作线程数"""
        if v < 1:
            raise ValueError('最大工作线程数必须大于0')
        return v

    @field_validator('default_days', 'default_minute_days', 'default_realtime_days')
    @classmethod
    def validate_days(cls, v: int) -> int:
        """验证天数"""
        if v < 1:
            raise ValueError('天数必须大于0')
        return v


class LogSettings(BaseSettings):
    """日志配置"""
    level: str = Field(default="INFO", description="日志级别")
    file_path: str = Field(default="logs/app.log", description="日志文件路径")
    rotation: str = Field(default="10 MB", description="日志文件轮换大小")
    retention: str = Field(default="30 days", description="日志文件保留时间")
    compression: str = Field(default="zip", description="日志文件压缩格式")

    @field_validator('level')
    @classmethod
    def validate_level(cls, v: str) -> str:
        """验证日志级别"""
        valid_levels: Set[str] = {'DEBUG', 'INFO', 'WARNING', 'ERROR', 'CRITICAL'}
        if v.upper() not in valid_levels:
            raise ValueError(f'日志级别必须是以下之一: {valid_levels}')
        return v.upper()

    @field_validator('file_path')
    @classmethod
    def validate_file_path(cls, v: str) -> str:
        """验证日志文件路径。

        只做格式校验，不在构造期创建目录：Config 在模块导入期构造，
        构造期写盘会让任意 import 都带副作用。目录由 setup_logger()
        真正初始化日志时创建。
        """
        return v


class PluginSettings(BaseSettings):
    """单个插件配置"""
    enabled: bool = Field(default=True, description="插件是否启用")
    version: str | None = Field(default=None, description="插件版本")
    config: Dict[str, Any] = Field(default_factory=dict, description="插件特定配置")

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        env_nested_delimiter="__",
        case_sensitive=False
    )


class PluginsSettings(BaseSettings):
    """所有插件配置"""
    # 使用字典存储各个插件的配置
    plugins: Dict[str, PluginSettings] = Field(default_factory=dict, description="插件配置字典")

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        env_nested_delimiter="__",
        case_sensitive=False,
        extra='ignore'  # 允许忽略额外的输入
    )


class Config(BaseSettings):
    """主配置类"""
    database: DatabaseSettings = Field(default_factory=DatabaseSettings)
    data: DataSettings = Field(default_factory=DataSettings)
    log: LogSettings = Field(default_factory=LogSettings)
    plugins: PluginsSettings = Field(default_factory=PluginsSettings)

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        env_nested_delimiter="__",
        case_sensitive=False,
        # 容忍 .env 中的历史/未知变量（如已下线的 REDIS__*），避免旧环境升级后启动失败
        extra='ignore',
    )


class ConfigManager:
    """配置管理器，支持配置热加载"""

    def __init__(self) -> None:
        """初始化配置管理器"""
        self._config: Config = Config()
        self._last_modified: float = self._get_env_file_mtime()
        self._lock = threading.RLock()
        self._watch_thread: threading.Thread | None = None
        self._running = False
        # 停止信号：用 Event 等待代替 sleep，退出时立即唤醒热加载线程，
        # 避免关窗被 join(timeout) 里的轮询间隔拖住
        self._stop_event = threading.Event()

    def _get_env_file_mtime(self) -> float:
        """获取.env文件的修改时间"""
        env_file = Path(".env")
        if env_file.exists():
            return env_file.stat().st_mtime
        return 0

    def get_config(self) -> Config:
        """获取配置实例，支持热加载"""
        with self._lock:
            # 检查配置文件是否被修改
            current_mtime = self._get_env_file_mtime()
            if current_mtime > self._last_modified:
                # 配置文件已修改，重新加载
                self._config = Config()
                self._last_modified = current_mtime
            return self._config

    def start_watching(self, interval: int = 5) -> None:
        """开始监控配置文件变化

        注意：热加载只替换本管理器内部的 Config 实例，模块级 ``config``
        是导入期快照、不会刷新；只有调用 ``get_config()`` 的地方能看到新值。
        直接 ``from src.utils.config import config`` 的模块需重启进程生效。

        Args:
            interval: 监控间隔（秒）
        """
        self._running = True
        self._stop_event.clear()
        self._watch_thread = threading.Thread(target=self._watch_config, args=(interval,), daemon=True)
        self._watch_thread.start()

    def stop_watching(self) -> None:
        """停止监控配置文件变化"""
        self._running = False
        # 立即唤醒轮询线程，join 只作兜底
        self._stop_event.set()
        if self._watch_thread:
            self._watch_thread.join(timeout=1)

    def _watch_config(self, interval: int) -> None:
        """监控配置文件变化的线程函数

        Args:
            interval: 监控间隔（秒）
        """
        while self._running:
            # 可被 stop_watching 立即唤醒，退出时不必等满一个轮询间隔
            if self._stop_event.wait(interval):
                break
            current_mtime = self._get_env_file_mtime()
            if current_mtime > self._last_modified:
                with self._lock:
                    try:
                        # 重新加载配置
                        new_config = Config()
                        self._config = new_config
                        self._last_modified = current_mtime
                        logger.info("配置文件已更新，热加载成功")
                        logger.warning(
                            "配置热加载仅替换 ConfigManager 内部实例：模块级 `config` 是导入期快照，不会刷新；"
                            "只有调用 `get_config()` 的代码能看到新值，直接 import `config` 的模块需重启进程"
                        )
                    # 兜底理由：配置热加载失败保留旧配置
                    except Exception as e:  # noqa: BLE001
                        logger.warning(f"配置文件更新失败: {e}")

    def reload(self) -> Config:
        """手动重新加载配置

        Returns:
            重新加载后的配置实例
        """
        with self._lock:
            self._config = Config()
            self._last_modified = self._get_env_file_mtime()
            return self._config


# 调用 model_rebuild() 来确保所有类型都已完全定义
PluginsSettings.model_rebuild()
Config.model_rebuild()


# 创建配置管理器实例
config_manager = ConfigManager()

# 全局配置实例，通过配置管理器获取
def get_config() -> Config:
    """获取全局配置实例"""
    return config_manager.get_config()


def resolve_tdx_install_dir() -> Path:
    """解析通达信安装目录（环境变量 ``QUANT_TDX_ROOT`` → 配置 ``tdx_data_path`` 的父目录）。

    两者都没有时抛错，不再静默回退某个默认盘符。
    """
    override = os.environ.get('QUANT_TDX_ROOT')
    if override:
        return Path(override)
    raw = str(getattr(get_config().data, 'tdx_data_path', '') or '')
    if not raw:
        raise RuntimeError(
            '未解析到通达信安装目录：请设置环境变量 QUANT_TDX_ROOT '
            '或配置项 DATA__TDX_DATA_PATH')
    path = Path(raw)
    return path.parent if path.name.lower() == 'vipdoc' else path


def resolve_tdx_data_dir() -> Path:
    """解析通达信 vipdoc 数据目录，不存在时抛错。

    配置值本身即 ``vipdoc`` 目录时直接使用，否则按 ``<安装目录>/vipdoc`` 推断。
    """
    install = resolve_tdx_install_dir()
    vipdoc = install / 'vipdoc'
    path = vipdoc if vipdoc.is_dir() else install
    if not path.is_dir():
        raise FileNotFoundError(f'通达信数据目录不存在: {path}')
    return path


def remote_sources_enabled(config_obj: Any) -> bool:
    """判断给定配置是否允许使用远程数据源。

    统一收口运行时取数与命令行同步的开关判定：
    - 真实 Config 默认 `data.allow_remote_sources=False`（离线优先）；
    - 未声明该字段的轻量配置对象（测试替身/历史调用）缺省视为允许，
      避免为兼容测试替身而改写全部调用点。
    """
    data_cfg = getattr(config_obj, 'data', None)
    return bool(getattr(data_cfg, 'allow_remote_sources', True))

# 导出配置实例
config = get_config()


# 配置文档
CONFIG_DOCUMENTATION = r"""
# 配置文档

## 配置文件格式

系统使用 `.env` 文件进行配置，支持环境变量和配置文件两种方式。

## 配置项说明

### 1. 数据库配置

| 配置项 | 默认值 | 说明 | 验证规则 |
|--------|--------|------|----------|
| DATABASE__HOST | localhost | 数据库主机 | 字符串 |
| DATABASE__PORT | 3306 | 数据库端口 | 1-65535 |
| DATABASE__USERNAME | root | 数据库用户名 | 字符串 |
| DATABASE__PASSWORD | "" | 数据库密码 | 字符串 |
| DATABASE__DATABASE | stock_quant | 数据库名称 | 字符串 |
| DATABASE__CHARSET | utf8mb4 | 数据库字符集 | 字符串 |
| DATABASE__SSL_CA | "" | MySQL TLS CA 证书路径；留空不启用 TLS（内网明文），接实盘前必须配置 | 字符串 |
| DATABASE__POOL_SIZE | 10 | 连接池大小 | 大于0 |
| DATABASE__MAX_OVERFLOW | 10 | 连接池溢出上限（池满后可再开的临时连接数） | 大于等于0 |
| DATABASE__POOL_TIMEOUT | 30 | 池满后获取连接的最大等待秒数 | 大于0 |
| DATABASE__POOL_RECYCLE | 3600 | 连接池回收时间 | 整数 |

### 2. 数据配置

| 配置项 | 默认值 | 说明 | 验证规则 |
|--------|--------|------|----------|
| DATA__TDX_DATA_PATH | "" | 通达信 VIPDOC 根目录 | 字符串 |
| DATA__MAX_WORKERS | 4 | 数据获取最大工作线程数 | 大于0 |
| DATA__LOCAL_STORE_ENABLED | True | 本地 Parquet 列存作为行情/因子/分红主读取源 | 布尔值 |
| DATA__LOCAL_STORE_PATH | data/local_store | 列存根目录（相对项目根或绝对路径） | 字符串 |
| DATA__ALLOW_REMOTE_SOURCES | False | 允许注册远程数据源（Baostock/AkShare）；关闭时读侧零网络请求 | 布尔值 |
| DATA__USE_SUBPROCESS_SOURCES | False | 远程源启用子进程隔离（超时可强杀） | 布尔值 |
| DATA__REMOTE_DATABASE_FALLBACK | False | 本地列存与通达信都无数据时回退远程 MySQL 读行情 | 布尔值 |
| DATA__RETRY_MAX_RETRIES | 3 | 数据源最大重试次数 | 整数 |
| DATA__RETRY_DELAY | 1.0 | 首次重试间隔(秒) | 浮点数 |
| DATA__RETRY_BACKOFF_FACTOR | 2.0 | 重试退避倍数 | 浮点数 |
| DATA__RETRY_MAX_DELAY | 30.0 | 单次重试最大间隔(秒) | 浮点数 |
| DATA__DEFAULT_STOCK_CODES | ["sh.600000", "sz.000001", "sz.300001"] | 默认股票代码列表 | 字符串列表 |
| DATA__DEFAULT_INDEX_CODES | ["000001.SH", "399001.SZ", "399006.SZ"] | 默认指数代码列表（标准 ts_code 口径） | 字符串列表 |
| DATA__SUPPORTED_FREQUENCIES | ["1", "5", "15", "30", "60"] | 支持的分钟线频率 | 字符串列表 |
| DATA__DEFAULT_DAYS | 30 | 默认数据更新天数 | 大于0 |
| DATA__DEFAULT_MINUTE_DAYS | 3 | 默认分钟线数据下载天数 | 大于0 |
| DATA__DEFAULT_REALTIME_DAYS | 5 | 默认实时数据替代天数 | 大于0 |

已废弃（仅为兼容旧 .env 保留，设置后无任何效果，生产代码不读取）：
`DATA__UPDATE_INTERVAL`、`DATA__AUTO_UPDATE_STOCK_BASIC`、
`DATA__STOCK_BASIC_UPDATE_INTERVAL`、以及历史 `REDIS__*` 系列。

### 3. 日志配置

| 配置项 | 默认值 | 说明 | 验证规则 |
|--------|--------|------|----------|
| LOG__LEVEL | INFO | 日志级别 | DEBUG/INFO/WARNING/ERROR/CRITICAL |
| LOG__FILE_PATH | logs/app.log | 日志文件路径 | 字符串 |
| LOG__ROTATION | 10 MB | 日志文件轮换大小 | 字符串 |
| LOG__RETENTION | 30 days | 日志文件保留时间 | 字符串 |
| LOG__COMPRESSION | zip | 日志文件压缩格式 | 字符串 |

### 4. 插件配置

| 配置项 | 默认值 | 说明 | 验证规则 |
|--------|--------|------|----------|
| PLUGINS__PLUGINS__{plugin_name}__ENABLED | True | 插件是否启用 | 布尔值 |
| PLUGINS__PLUGINS__{plugin_name}__VERSION | None | 插件版本 | 字符串或None |
| PLUGINS__PLUGINS__{plugin_name}__CONFIG__{config_key} | {} | 插件特定配置 | 任意类型 |

### 5. 运行时开关（P2-2，env_settings.py）

以下变量由 `src/utils/env_settings.py` 集中声明与校验，业务代码只经访问器读取；
变量名与历史一致，优先级固定为「进程环境变量 > 项目根 `.env` > 代码默认值」，留空即用默认值。
布尔值统一：`1/true/yes/on` 为真，`0/false/no/off` 为假，其余取值启动即报错。

| 配置项 | 默认值 | 说明 | 验证规则 |
|--------|--------|------|----------|
| QUANT_LIMIT_INPUT | table | 涨跌停输入：table=新表，self=旧 A 侧自算 | table/self |
| QUANT_CHANGELOG_TASK | "" | 原子写台账任务名 | 字符串 |
| QUANT_CHANGELOG_OPERATOR | system | 原子写台账操作者 | 字符串 |
| QUANT_INDICATOR_PARAMS_PATH | "" | 指标参数 JSON 覆盖路径 | 字符串 |
| QUANT_MA_PERIODS_PATH | "" | 均线周期 JSON 覆盖路径 | 字符串 |
| SW_CA_BUNDLE | "" | 申万下载 CA 证书 PEM | 字符串（文件须存在） |
| SW_ALLOW_INSECURE | False | 申万下载跳过 TLS 校验（应急） | 1/true/yes/on；0/false/no/off 为假，其余报错 |
| TDX_ONLINE_SERVERS | "" | 通达信在线服务器覆盖 | ip:port,ip:port |
| QUANT_SKIP_MYSQL | False | 全局脱库开关：置位后所有兜底分支不连 MySQL | 1/true/yes/on；0/false/no/off 为假，其余报错 |
| QUANT_MANIFEST_FULL_HASH | False | manifest 缓存强制全量重算 | 真值 |
| QUANT_MANIFEST_HASH_CACHE | "" | manifest 缓存文件覆盖路径 | 字符串 |
| QUANT_MEM_TRACE | False | 开启 tracemalloc（默认关闭） | 真值 |
| QUANT_CLOSE_FUND_DIVIDEND_PENDING_SCOPE | "" | 分红待定 strict 口径 | all/etf/none |
| QUANT_CLOSE_FUND_DIVIDEND_PENDING | "" | 旧布尔开关（兼容） | 真值 |
| QUANT_ALLOW_STANDALONE | "" | 显式独立写入放行 | 值为 1 生效 |
| QUANT_STANDALONE_REASON | "" | 独立写入理由 | 字符串 |
| QUANT_RUN_TOKEN | "" | 调度令牌（进程内部） | 字符串 |
| QUANT_RUN_TOKEN_FILE | "" | 调度锁文件路径（进程内部） | 字符串 |
| QUANT_DAILY_LOCK_MAX_HOURS | 12 | 日更入口锁最大持有时长（小时） | 浮点数 |
| QUANT_MAINT_LOCK_MAX_HOURS | 12 | 维护入口锁最大持有时长（小时） | 浮点数 |
| QUANT_TOOL_CALLS | "" | 收口记录的本会话工具调用数 | 字符串（非数字按未提供） |

## 配置热加载

调用 `config_manager.start_watching()` 后，修改 `.env` 会触发重新加载。

**限制**：热加载只替换 `ConfigManager` 内部的配置实例，仅对通过
`get_config()` 取配置的代码生效。模块级 `config`（`from src.utils.config import config`）
是导入期快照，**不会**随热加载刷新，这些模块需要重启进程才能看到新配置。

## 配置验证

系统会对配置项进行验证，确保配置值符合预期格式和范围。如果配置无效，系统会在启动时抛出异常并提示具体错误信息。

## 示例配置文件

```
# 数据库配置
DATABASE__HOST=localhost
DATABASE__PORT=3306
DATABASE__USERNAME=root
DATABASE__PASSWORD=
DATABASE__DATABASE=stock_quant

# 数据配置（默认本地离线优先）
DATA__TDX_DATA_PATH=D:\TDX\vipdoc
DATA__MAX_WORKERS=4
DATA__LOCAL_STORE_ENABLED=true
DATA__LOCAL_STORE_PATH=data/local_store
DATA__ALLOW_REMOTE_SOURCES=false
DATA__USE_SUBPROCESS_SOURCES=false
DATA__REMOTE_DATABASE_FALLBACK=false

# 日志配置
LOG__LEVEL=INFO
LOG__FILE_PATH=logs/app.log
```
"""

