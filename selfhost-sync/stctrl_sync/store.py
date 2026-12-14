"""扫描与清单生成。

遍历三个根，产出逻辑键 → SyncEntry。排除规则在 paths.is_excluded 里。

同步范围与 App 侧一致，四类：data、ext、root（config.yaml）。
library（角色卡仓库）只在 App 侧存在，VPS 上不扫。
"""

from __future__ import annotations

import os
import threading
from typing import Iterator

from . import paths
from .manifest import SyncEntry, entry_for, file_sha256

# 清单里的内容哈希缓存：key -> (size, mtime_ns, sha256)。
#
# 2026-12-14 加。清单从此默认带 sha256——两端文件的 mtime 天然不同，
# 只靠 size+mtime 判断会把「刚同步完的文件」永远判成远端有更新，
# 于是每轮都重传一遍。内容哈希才是真相。
#
# 代价是 1337 个文件 / 439 MB 要算一遍哈希，所以加这层缓存：
# size 与 mtime_ns 都没变就直接复用，之后每轮接近零成本。
_sha_cache: dict[str, tuple[int, int, str]] = {}
_sha_cache_lock = threading.Lock()


def _sha_for(path: str, key: str, st: os.stat_result) -> str:
    with _sha_cache_lock:
        hit = _sha_cache.get(key)
        if hit is not None and hit[0] == st.st_size and hit[1] == st.st_mtime_ns:
            return hit[2]
    digest = file_sha256(path)
    with _sha_cache_lock:
        _sha_cache[key] = (st.st_size, st.st_mtime_ns, digest)
    return digest


def clear_sha_cache() -> None:
    """测试与排查用：丢掉缓存，强制下次重算。"""
    with _sha_cache_lock:
        _sha_cache.clear()


def _roots() -> tuple[str, ...]:
    """每次调用时读取 paths 的当前值。

    2026-12-14 修：原来模块级常量 ROOTS 在导入时就把 paths.DATA_DIR 固化了，
    改 paths 后扫描仍指向旧目录，清单为空。测试与将来的可配置根都会踩这个坑，
    所以改成函数，不缓存。
    """
    return (paths.DATA_DIR, paths.EXT_DIR)


def iter_files() -> Iterator[tuple[str, str]]:
    """产出 (绝对路径, 逻辑键)。只产出范围内的普通文件。"""
    for root in _roots():
        if not os.path.isdir(root):
            continue
        for dirpath, dirnames, filenames in os.walk(root):
            # 目录层面就剪枝，省掉整棵子树
            dirnames[:] = sorted(d for d in dirnames if not paths.is_excluded(d + "/"))
            for name in sorted(filenames):
                full = os.path.join(dirpath, name)
                key = paths.key_from_path(full)
                if key is None or paths.is_excluded(key):
                    continue
                if not os.path.isfile(full):
                    continue
                yield full, key
    # config.yaml 单独生成键（它在 data/ext 之外的另一个根）。
    # 2026-12-14 修：这一支原来直接 yield，没过排除检查，所以 config.yaml
    # 明明已判定不同步，清单里却还留着它。排除判据只能有一处，统一走 is_excluded。
    if os.path.isfile(paths.CONFIG):
        cfg_key = paths.PREFIX_ROOT + "config.yaml"
        if not paths.is_excluded(cfg_key):
            yield paths.CONFIG, cfg_key


def scan(with_sha: bool = False) -> list[SyncEntry]:
    """扫全量，返回清单。

    @param with_sha 是否带内容哈希。2026-12-14 起 /manifest 默认打开：
                    两端 mtime 天然不同，只比 size+mtime 会让刚同步完的文件
                    仍被判成有变化，每轮重传。哈希走 [_sha_for] 的缓存。
    """
    out: list[SyncEntry] = []
    for full, key in iter_files():
        try:
            st = os.stat(full)
            sha = _sha_for(full, key, st) if with_sha else None
            out.append(
                SyncEntry(
                    key=key,
                    size=st.st_size,
                    mtimeUtc=int(st.st_mtime * 1000),
                    sha256=sha,
                )
            )
        except OSError:
            # 扫描期间文件被删或被锁：跳过，下一次同步会重新发现。
            # 不在这里抛错，否则一个临时文件能让整轮同步失败。
            continue
    return out


def scan_keys(keys: list[str], with_sha: bool = False) -> list[SyncEntry]:
    """只扫指定的键，用于按需算哈希。"""
    out: list[SyncEntry] = []
    for key in keys:
        full = paths.path_from_key(key)
        if not full or not os.path.isfile(full):
            continue
        try:
            out.append(entry_for(full, key, with_sha=with_sha))
        except OSError:
            continue
    return out
