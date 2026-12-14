"""分片与断点续传。

一批不超过 50 MB、不超过 200 个文件，取先到者（危晓 2026-12-12 裁定，C 方案）。
传完一批就落盘并记进度，断线后从进度接着传。

这一层只管「哪些文件组成下一批」和「进度怎么记」，实际的字节搬运在 server。
"""

from __future__ import annotations

from dataclasses import dataclass, field

from .manifest import SyncEntry

MAX_BATCH_BYTES = 50 * 1024 * 1024
MAX_BATCH_FILES = 200


@dataclass
class Batch:
    entries: list[SyncEntry] = field(default_factory=list)
    total_bytes: int = 0

    @property
    def is_full(self) -> bool:
        return self.total_bytes >= MAX_BATCH_BYTES or len(self.entries) >= MAX_BATCH_FILES

    def add(self, entry: SyncEntry) -> None:
        self.entries.append(entry)
        self.total_bytes += entry.size


def plan_batches(entries: list[SyncEntry]) -> list[Batch]:
    """把一批待传文件切成若干批。

    单个文件就超 50 MB 的照样单独成批：切不开传输流，只能整传。
    这一点是刻意的——若为了守上限把小文件先塞满、大文件永远轮不到，比超批更糟。
    """
    batches: list[Batch] = []
    cur = Batch()
    for e in entries:
        # 单个超大文件：自己一批，不与别人拼
        if e.size > MAX_BATCH_BYTES:
            if cur.entries:
                batches.append(cur)
                cur = Batch()
            single = Batch()
            single.add(e)
            batches.append(single)
            continue
        if cur.is_full or cur.total_bytes + e.size > MAX_BATCH_BYTES:
            if cur.entries:
                batches.append(cur)
            cur = Batch()
        cur.add(e)
    if cur.entries:
        batches.append(cur)
    return batches


@dataclass
class Progress:
    """一次同步的进度。completed 是已落盘成功的键集合。

    failed 记录重试仍失败的文件，供最后汇报；它不影响断点续传的语义：
    失败的键不会进 completed，下次重跑会再试。
    """

    direction: str = ""          # pull / push
    batches_total: int = 0
    batch_index: int = 0
    completed: set[str] = field(default_factory=set)
    failed: dict[str, str] = field(default_factory=dict)

    def mark_done(self, key: str) -> None:
        self.completed.add(key)

    def mark_failed(self, key: str, reason: str) -> None:
        self.failed[key] = reason

    def to_dict(self) -> dict:
        return {
            "direction": self.direction,
            "batchesTotal": self.batches_total,
            "batchIndex": self.batch_index,
            "completed": sorted(self.completed),
            "failed": dict(self.failed),
        }

    @classmethod
    def from_dict(cls, d: dict) -> "Progress":
        return cls(
            direction=d.get("direction", ""),
            batches_total=int(d.get("batchesTotal", 0)),
            batch_index=int(d.get("batchIndex", 0)),
            completed=set(d.get("completed", [])),
            failed=dict(d.get("failed", {})),
        )
