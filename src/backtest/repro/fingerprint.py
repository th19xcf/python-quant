"""回测关键产物的规范化指纹与 manifest（缺口 #20）。

指纹口径固定为「先规范化再 SHA256」：

* 键名排序、紧凑分隔符、UTF-8；同一语义的产物在任何机器上逐字节相同；
* 递归剔除时间戳与路径类字段（键名含 ``time`` / ``path`` / ``dir`` /
  ``file`` / ``mtime`` / ``created``），因此 ``created_at``、``run_dir``、
  ``source_path`` 这类每次运行都变的字段不影响哈希；
* 浮点按 Python 最短往返表示原样写入，不做四舍五入，避免「为了稳定而
  抹掉真实差异」。

manifest 记录 spec 规范化内容与哈希、数据版本、代码提交、生效参数与
环境版本；``verify_manifest`` 只比对指纹，不重跑回测（重跑由 CLI 负责）。
"""
from __future__ import annotations

import hashlib
import json
import platform
import sys
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Iterable, List, Sequence

MANIFEST_SCHEMA = 'backtest_manifest/v1'
NORMALIZATION_SCHEMA = 'artifact_canonical/v1'

#: 键名命中任一子串即视为「时间戳 / 路径」类字段，不参与哈希。
EXCLUDED_KEY_TOKENS: Sequence[str] = (
    'time', 'path', 'dir', 'file', 'mtime', 'created')

ARTIFACT_NAMES: Sequence[str] = ('trades', 'equity', 'metrics')


def sha256_bytes(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def _key_excluded(key: str) -> bool:
    lowered = key.lower()
    return any(token in lowered for token in EXCLUDED_KEY_TOKENS)


def normalize(obj: Any) -> Any:
    """递归规范化：字典排序、剔除时间戳/路径键、其余原样保留。"""
    if isinstance(obj, dict):
        return {str(k): normalize(v) for k, v in sorted(obj.items())
                if not _key_excluded(str(k))}
    if isinstance(obj, (list, tuple)):
        return [normalize(item) for item in obj]
    return obj


def canonical_bytes(obj: Any) -> bytes:
    """规范化 JSON 字节：键排序 / 紧凑分隔符 / 末尾不带换行。"""
    return json.dumps(normalize(obj), ensure_ascii=False, sort_keys=True,
                      separators=(',', ':')).encode('utf-8')


def _rows(obj: Any) -> int:
    if isinstance(obj, (list, tuple)):
        return len(obj)
    if isinstance(obj, dict):
        return len(obj)
    return 0


def artifact_digest(payload: Any) -> Dict[str, Any]:
    normalized = normalize(payload)
    raw = json.dumps(normalized, ensure_ascii=False, sort_keys=True,
                     separators=(',', ':')).encode('utf-8')
    return {'rows': _rows(normalized), 'bytes': len(raw),
            'sha256': sha256_bytes(raw)}


def artifact_digests(result: Dict[str, Any]) -> Dict[str, Any]:
    """trades / equity / metrics 三项摘要 + 联合摘要（键排序保证可复算）。"""
    sources = {
        'trades': result.get('trades') or [],
        'equity': result.get('nav') or [],
        'metrics': result.get('metrics') or {},
    }
    out: Dict[str, Any] = {name: artifact_digest(sources[name])
                           for name in ARTIFACT_NAMES}
    digest = hashlib.sha256()
    for name in ARTIFACT_NAMES:
        digest.update(name.encode('utf-8'))
        digest.update(b'\0')
        digest.update(str(out[name]['sha256']).encode('ascii'))
        digest.update(b'\0')
    out['combined'] = {'sha256': digest.hexdigest(),
                       'rows': sum(int(out[name]['rows']) for name in ARTIFACT_NAMES)}
    return out


def env_versions() -> Dict[str, Any]:
    """环境版本：解释器与关键计算库；缺包写 ``unavailable``，不猜。"""
    from importlib import metadata

    versions: Dict[str, Any] = {
        'python': platform.python_version(),
        'implementation': platform.python_implementation(),
        'platform': sys.platform,
        'machine': platform.machine(),
    }
    for package in ('numpy', 'polars', 'pandas'):
        try:
            versions[package] = metadata.version(package)
        except metadata.PackageNotFoundError:  # pragma: no cover - 依赖缺失环境
            versions[package] = 'unavailable'
    return versions


def effective_params(spec: Dict[str, Any]) -> Dict[str, Any]:
    """manifest 里的「生效参数」：取 ``_resolved``，不复制校验逻辑。"""
    resolved = spec.get('_resolved') or {}
    keys = ('period', 'universe', 'factor', 'exclusions', 'rebalance',
            'portfolio', 'cost', 'dividend_tax', 'industry_mapping_mode',
            'extensions', 'random_seed')
    return {key: resolved.get(key) for key in keys}


def public_spec(spec: Dict[str, Any]) -> Dict[str, Any]:
    """公开 spec（去掉下划线开头的运行期解析结果）。"""
    return {k: v for k, v in spec.items() if not str(k).startswith('_')}


def build_manifest(spec: Dict[str, Any], result: Dict[str, Any], *,
                   spec_bytes: bytes | None = None,
                   repro: Dict[str, Any] | None = None,
                   data_basis: Dict[str, Any] | None = None,
                   run_id: str | None = None,
                   extra: Dict[str, Any] | None = None) -> Dict[str, Any]:
    """组装 manifest：spec + 数据 + 代码 + 参数 + 环境 + 产物指纹。"""
    if spec_bytes is None:
        # 与 run 记录同口径：spec 规范化字节统一取 runner 的 dump_spec。
        from src.backtest.runner import spec as spec_mod

        spec_bytes = spec_mod.dump_spec(spec)
    repro = repro or {}
    code = {
        'head': (repro.get('code_head') or {}).get('full'),
        'short': (repro.get('code_head') or {}).get('short'),
        'script': repro.get('script'),
        'runner_sources': repro.get('runner_sources'),
    }
    manifest: Dict[str, Any] = {
        'schema': MANIFEST_SCHEMA,
        'created_at': datetime.now().isoformat(timespec='seconds'),
        'run_id': run_id,
        'name': spec.get('name'),
        'spec': {
            'dataset': 'backtest_spec/v1',
            'sha256': sha256_bytes(spec_bytes),
            'content': public_spec(spec),
        },
        'data': {
            'version': (repro.get('data_version') or {}),
            'basis': data_basis or {},
        },
        'code': code,
        'params': effective_params(spec),
        'env': env_versions(),
        'normalization': {
            'schema': NORMALIZATION_SCHEMA,
            'excluded_key_tokens': list(EXCLUDED_KEY_TOKENS),
            'float_format': 'repr',
        },
        'artifacts': artifact_digests(result),
        'metrics': {k: (result.get('metrics') or {}).get(k) for k in
                    ('annual', 'max_drawdown', 'final_equity', 'trades',
                     'turnover_two_way', 'cost_bps')},
    }
    if extra:
        manifest['extra'] = extra
    return manifest


def verify_manifest(manifest: Dict[str, Any], result: Dict[str, Any],
                    *, spec_bytes: bytes | None = None) -> Dict[str, Any]:
    """比对 manifest 与一次新运行的结果；返回首个差异清单（不抛异常）。"""
    problems: List[Dict[str, Any]] = []
    expected = manifest.get('artifacts') or {}
    actual = artifact_digests(result)
    checked: List[str] = []
    for name in ARTIFACT_NAMES:
        want = (expected.get(name) or {}).get('sha256')
        got = actual[name]['sha256']
        checked.append(name)
        if want is None:
            problems.append({'field': f'artifacts.{name}.sha256',
                             'expected': None, 'actual': got,
                             'reason': 'manifest 缺少该产物指纹'})
        elif want != got:
            problems.append({
                'field': f'artifacts.{name}.sha256',
                'expected': want, 'actual': got,
                'reason': '产物指纹不一致',
                'rows_expected': (expected.get(name) or {}).get('rows'),
                'rows_actual': actual[name]['rows'],
            })
    want_spec = (manifest.get('spec') or {}).get('sha256')
    if spec_bytes is not None:
        got_spec = sha256_bytes(spec_bytes)
        checked.append('spec')
        if want_spec != got_spec:
            problems.append({'field': 'spec.sha256', 'expected': want_spec,
                             'actual': got_spec, 'reason': 'spec 规范化哈希不一致'})
    return {
        'ok': not problems,
        'schema': manifest.get('schema'),
        'checked': checked,
        'problems': problems,
        'artifacts': actual,
    }


def iter_problem_fields(problems: Iterable[Dict[str, Any]]) -> List[str]:
    return [str(item.get('field')) for item in problems]


def write_manifest(path: Path, manifest: Dict[str, Any]) -> Path:
    """原子落盘 manifest：先写临时文件再替换，避免半截 JSON。"""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + '.tmp')
    tmp.write_text(json.dumps(manifest, ensure_ascii=False, indent=2,
                              sort_keys=True) + '\n',
                   encoding='utf-8', newline='\n')
    tmp.replace(path)
    return path


def load_manifest(path: Path) -> Dict[str, Any]:
    try:
        data = json.loads(Path(path).read_text(encoding='utf-8'))
    except FileNotFoundError as exc:
        raise ValueError(f'manifest 不存在：{path}') from exc
    except json.JSONDecodeError as exc:
        raise ValueError(f'manifest 不是合法 JSON：{path}（{exc}）') from exc
    if not isinstance(data, dict) or data.get('schema') != MANIFEST_SCHEMA:
        raise ValueError(
            f'manifest schema 必须是 {MANIFEST_SCHEMA}，收到 {data.get("schema")!r}')
    return data
