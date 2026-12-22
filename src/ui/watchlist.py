"""我的自选：本地 JSON 持久化（只存用户选择，不引入外部依赖）。

- 落点是仓库 ``work/watchlist.json``（``/work/*`` 已在 .gitignore，属本地运行状态，
  不进 ``data/``、不入库）；可用环境变量 ``QUANT_WATCHLIST_PATH`` 指到别处（测试用）。
- 文件结构：``{"items": [{"ts_code": "600519.SH", "name": "贵州茅台", "added": "2026-12-22"}]}``，
  同代码只保留一条（再次加入按最新名称更新时间戳，不重复追加）。
- 读写全部容错：文件不存在 / 内容损坏 / 无写权限时返回空名单或静默失败，
  绝不因此让行情页与导航崩掉。
"""

from __future__ import annotations

import json
import os
from datetime import date
from pathlib import Path

#: 环境变量：覆盖自选文件路径（测试与多配置并存用）
ENV_PATH = 'QUANT_WATCHLIST_PATH'
#: 默认落点（相对仓库根）
DEFAULT_REL = Path('work') / 'watchlist.json'
#: 环境变量名与默认值的数量上限（防止异常文件撑爆页面）
MAX_ITEMS = 500


def repo_root() -> Path:
    """仓库根：``src/ui/watchlist.py`` 的上两级父目录。"""
    return Path(__file__).resolve().parents[2]


def watchlist_path() -> Path:
    """自选文件路径：优先环境变量，否则 ``<仓库根>/work/watchlist.json``。"""
    override = os.environ.get(ENV_PATH)
    if override:
        return Path(override)
    return repo_root() / DEFAULT_REL


def _read(path: Path) -> list[dict[str, str]]:
    try:
        with path.open('r', encoding='utf-8') as handle:
            payload = json.load(handle)
    except (OSError, ValueError):
        return []
    items = payload.get('items') if isinstance(payload, dict) else payload
    if not isinstance(items, list):
        return []
    result: list[dict[str, str]] = []
    for item in items:
        if not isinstance(item, dict):
            continue
        code = str(item.get('ts_code') or '').strip()
        if not code:
            continue
        result.append({
            'ts_code': code,
            'name': str(item.get('name') or '').strip(),
            'added': str(item.get('added') or '').strip(),
        })
    return result[:MAX_ITEMS]


def _write(path: Path, items: list[dict[str, str]]) -> bool:
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
    except OSError:
        return False
    temp = path.with_suffix('.tmp')
    try:
        with temp.open('w', encoding='utf-8', newline='\n') as handle:
            json.dump({'items': items}, handle, ensure_ascii=False, indent=2)
        temp.replace(path)
    except OSError:
        return False
    return True


def watchlist_entries(path: str | Path | None = None) -> list[dict[str, str]]:
    """当前自选名单（含名称与加入日期），顺序即用户加入顺序。"""
    return _read(Path(path) if path is not None else watchlist_path())


def watchlist_codes(path: str | Path | None = None) -> list[str]:
    """当前自选的代码列表（按加入顺序去重）。"""
    return list(dict.fromkeys(item['ts_code'] for item in watchlist_entries(path)))


def add_to_watchlist(ts_code: str, name: str = '',
                     path: str | Path | None = None) -> bool:
    """加入自选；已存在则更新名称，返回是否写盘成功。"""
    code = str(ts_code or '').strip()
    if not code:
        return False
    target = Path(path) if path is not None else watchlist_path()
    items = _read(target)
    today = date.today().isoformat()
    for item in items:
        if item['ts_code'] == code:
            if name:
                item['name'] = str(name).strip()
            return _write(target, items)
    items.append({'ts_code': code, 'name': str(name or '').strip(), 'added': today})
    return _write(target, items[:MAX_ITEMS])


def remove_from_watchlist(ts_code: str, path: str | Path | None = None) -> bool:
    """移出自选；代码不在名单里也返回 True（幂等）。"""
    code = str(ts_code or '').strip()
    target = Path(path) if path is not None else watchlist_path()
    items = _read(target)
    remaining = [item for item in items if item['ts_code'] != code]
    if len(remaining) == len(items):
        return True
    return _write(target, remaining)


__all__ = [
    'ENV_PATH',
    'add_to_watchlist',
    'remove_from_watchlist',
    'watchlist_codes',
    'watchlist_entries',
    'watchlist_path',
]
