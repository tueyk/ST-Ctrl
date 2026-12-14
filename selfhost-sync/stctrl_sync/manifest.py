"""结构化数据：清单条目与基线。

只用标准库。字段与 App 端 SyncEntry 一一对应，键名刻意保持一致：
    key / size / mtimeUtc / sha256

mtime 一律用 UTC 毫秒。宿主机与容器时区不同，比本地时间会误判。
"""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import asdict, dataclass
from typing import Iterable

# 与 App 端 SyncEntry.MTIME_TOLERANCE_MS 保持一致。
MTIME_TOLERANCE_MS = 1000


@dataclass(frozen=True)
class SyncEntry:
    key: str
    size: int
    mtimeUtc: int
    sha256: str | None = None

    def to_dict(self) -> dict:
        return {"key": self.key, "size": self.size, "mtimeUtc": self.mtimeUtc, "sha256": self.sha256}

    @classmethod
    def from_dict(cls, d: dict) -> "SyncEntry":
        return cls(
            key=str(d["key"]),
            size=int(d["size"]),
            mtimeUtc=int(d["mtimeUtc"]),
            sha256=(d.get("sha256") or None),
        )


def file_sha256(path: str, chunk: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            block = f.read(chunk)
            if not block:
                break
            h.update(block)
    return h.hexdigest()


def entry_for(path: str, key: str, with_sha: bool = False) -> SyncEntry:
    """按磁盘现状造一条清单记录。

    mtime 取 st_mtime_ns 再换算成毫秒并向下取整：文件系统若只存秒级精度，
    直接乘 1000 会得到整秒值，与 App 侧算出来的可能差不到 1 秒，落在容差内。
    """
    st = os.stat(path)
    return SyncEntry(
        key=key,
        size=st.st_size,
        mtimeUtc=int(st.st_mtime * 1000),
        sha256=file_sha256(path) if with_sha else None,
    )


def write_json_atomic(path: str, data) -> None:
    """先写临时文件再替换，避免中途崩溃留下半截基线。"""
    tmp = path + ".tmp"
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2, sort_keys=True)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def read_json(path: str, default):
    if not os.path.exists(path):
        return default
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        # 基线损坏时不能静默当成空——那会让下一次同步把一切都当首次同步。
        # 调用方拿到异常应当停手，这里抛出去。
        raise


def normalize_baseline(raw: dict | None) -> dict[str, SyncEntry]:
    if not raw:
        return {}
    entries = raw.get("entries", raw) if isinstance(raw, dict) else {}
    out: dict[str, SyncEntry] = {}
    for k, v in entries.items():
        out[str(k)] = SyncEntry.from_dict(v)
    return out


def dump_entries(entries: Iterable[SyncEntry]) -> list[dict]:
    return [e.to_dict() for e in sorted(entries, key=lambda x: x.key)]
