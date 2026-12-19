"""云端同步会话、快照世代与回滚状态机。

设计口径见 10_设计/20261215-1057-大肥鱼-同步快照与回滚设计.md 第六、六.1、七节。

状态全部落在 ``<STCTRL_STATE_DIR>/sync-rollback/``：

    journal.json                 当前会话/回滚状态（空闲时不存在）
    snapshots/<snapshotId>/      完整快照世代（files/<key>、manifest.json、meta.json）
    snapshots/tmp-<snapshotId>/  生成中的临时世代（同级，完成后原子改名）
    current.json                 {"snapshotId": <id>|null} 正式云端回滚点
    completed.json               有界完成记录（sessions / requests）

并发：单进程 ThreadingHTTPServer。``_lock`` 保护状态切换、指针切换、完成记录
与单文件最终落位；HTTP 请求体在锁外读入并校验。``_op_lock`` 串行化 commit /
abort / rollback.apply / recover 这些可能较慢的状态操作，但不阻塞 status 读取。
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import shutil
import stat
import sys
import threading
import time
from typing import Any, Callable

from . import config, paths, store
from .manifest import file_sha256

SCHEMA_VERSION = 1
COMPLETED_MAX = 32
COMPLETED_TTL_MS = 7 * 24 * 60 * 60 * 1000
SNAPSHOT_ATTEMPTS = 3
DISK_MARGIN = 16 * 1024 * 1024
_CHUNK = 1 << 20
_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")

# 状态锁：只在内存里存在，不对应持久化文件。
_lock = threading.RLock()
_op_lock = threading.RLock()

_cancel_events: dict[str, threading.Event] = {}
_build_threads: dict[str, threading.Thread] = {}
_fault_hook: Callable[..., None] | None = None


class StateError(RuntimeError):
    """状态文件损坏或不一致。"""


class PreflightError(ValueError):
    """恢复前的全量预检失败；此时不得有任何写入/删除。"""


class RestoreError(RuntimeError):
    """恢复执行/校验失败。"""


class _Cancelled(Exception):
    pass


class _Unstable(Exception):
    pass


class ApiError(Exception):
    """HTTP 层可直接映射的错误。"""

    def __init__(self, status: int, message: str, **extra: Any):
        super().__init__(message)
        self.status = status
        self.message = message
        self.extra = extra


# ---------------------------------------------------------------------------
# 时间 / 故障注入 / 状态路径


def now_ms() -> int:
    return int(time.time() * 1000)


def set_fault_hook(hook: Callable[..., None] | None) -> None:
    """测试用故障注入点；hook(name, **ctx) 抛异常即模拟该步骤崩溃。"""
    global _fault_hook
    _fault_hook = hook


def _fault(name: str, **ctx: Any) -> None:
    hook = _fault_hook
    if hook is not None:
        hook(name, **ctx)


def is_valid_id(value: Any) -> bool:
    return (
        isinstance(value, str)
        and bool(_ID_RE.match(value))
        and ".." not in value
        and not value.startswith("tmp-")
        and not value.endswith(".tmp")
    )


def state_root() -> str:
    # 每次动态读取 config.STATE_DIR：测试与将来可配置状态目录都不固化。
    return os.path.join(config.STATE_DIR, "sync-rollback")


def snapshots_root() -> str:
    return os.path.join(state_root(), "snapshots")


def snapshot_gen_dir(snapshot_id: str) -> str:
    if not is_valid_id(snapshot_id):
        raise StateError("invalid snapshot id")
    return os.path.join(snapshots_root(), snapshot_id)


def snapshot_tmp_dir(snapshot_id: str) -> str:
    if not is_valid_id(snapshot_id):
        raise StateError("invalid snapshot id")
    return os.path.join(snapshots_root(), "tmp-" + snapshot_id)


def _journal_path() -> str:
    return os.path.join(state_root(), "journal.json")


def _current_path() -> str:
    return os.path.join(state_root(), "current.json")


def _completed_path() -> str:
    return os.path.join(state_root(), "completed.json")


def _makedirs_private(path: str) -> None:
    """建目录；POSIX 上权限 700。

    Windows 的 Python 3.14 会把 mode=0o700 落成受限 ACL，某些受限令牌
    随后无法在目录下再建子目录（本机 DSH 沙箱实测）；Windows 不传 mode，
    部署目标 Linux 仍是 700。
    """
    if os.name == "nt":
        os.makedirs(path, exist_ok=True)
    else:
        os.makedirs(path, mode=0o700, exist_ok=True)
        try:
            os.chmod(path, 0o700)
        except OSError:
            pass


def _ensure_root() -> None:
    for d in (state_root(), snapshots_root()):
        _makedirs_private(d)


def _reset_runtime_for_tests() -> None:
    """只清进程内线程登记表，不碰磁盘状态。"""
    with _lock:
        _cancel_events.clear()
        _build_threads.clear()
    set_fault_hook(None)


# ---------------------------------------------------------------------------
# 基础 JSON / 原子写


def _json_bytes(data: Any) -> bytes:
    return json.dumps(data, ensure_ascii=False, indent=2, sort_keys=True).encode("utf-8")


def _write_bytes_atomic(path: str, data: bytes) -> None:
    directory = os.path.dirname(path) or "."
    _makedirs_private(directory)
    tmp = path + ".tmp-" + secrets.token_hex(4)
    try:
        with open(tmp, "xb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except BaseException:
        try:
            os.remove(tmp)
        except OSError:
            pass
        raise


def _read_json_file(path: str, default: Any = None) -> Any:
    if not os.path.exists(path):
        return default
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def _write_json_atomic(path: str, data: Any) -> None:
    _write_bytes_atomic(path, _json_bytes(data))


# ---------------------------------------------------------------------------
# journal / current / completed（调用方持有 _lock）


def _read_journal_locked() -> dict | None:
    data = _read_json_file(_journal_path())
    if data is None:
        return None
    if not isinstance(data, dict) or not isinstance(data.get("phase"), str):
        raise StateError("journal.json corrupted")
    return data


def _write_journal_locked(data: dict) -> None:
    out = dict(data)
    out["updatedAt"] = now_ms()
    _ensure_root()
    _write_json_atomic(_journal_path(), out)


def _clear_journal_locked() -> None:
    try:
        os.remove(_journal_path())
    except FileNotFoundError:
        pass


def _read_current_locked() -> str | None:
    data = _read_json_file(_current_path())
    if data is None:
        return None
    if isinstance(data, str):
        sid = data
    elif isinstance(data, dict):
        sid = data.get("snapshotId")
    else:
        raise StateError("current.json corrupted")
    if sid in (None, ""):
        return None
    if not is_valid_id(sid):
        raise StateError("current.json contains invalid snapshotId")
    return str(sid)


def _write_current_locked(snapshot_id: str | None) -> None:
    _ensure_root()
    _write_json_atomic(_current_path(), {"snapshotId": snapshot_id})


def _empty_completed() -> dict:
    return {"schemaVersion": SCHEMA_VERSION, "sessions": {}, "requests": {}}


def _load_completed_locked() -> dict:
    data = _read_json_file(_completed_path())
    if data is None:
        return _empty_completed()
    if not isinstance(data, dict):
        raise StateError("completed.json corrupted")
    sessions = data.get("sessions") or {}
    requests = data.get("requests") or {}
    if not isinstance(sessions, dict) or not isinstance(requests, dict):
        raise StateError("completed.json corrupted")
    return {"schemaVersion": SCHEMA_VERSION, "sessions": dict(sessions), "requests": dict(requests)}


def _prune_records(records: dict, now: int) -> dict:
    cutoff = now - COMPLETED_TTL_MS
    kept: list[tuple[int, str, dict]] = []
    for key, rec in records.items():
        if not isinstance(rec, dict):
            continue
        try:
            ts = int(rec.get("completedAt", 0))
        except (TypeError, ValueError):
            continue
        if ts < cutoff:
            continue
        kept.append((ts, str(key), rec))
    kept.sort(key=lambda x: (x[0], x[1]), reverse=True)
    kept = kept[:COMPLETED_MAX]
    return {k: rec for _, k, rec in kept}


def _save_completed_locked(data: dict) -> dict:
    now = now_ms()
    out = {
        "schemaVersion": SCHEMA_VERSION,
        "sessions": _prune_records(data.get("sessions", {}), now),
        "requests": _prune_records(data.get("requests", {}), now),
    }
    _ensure_root()
    _write_json_atomic(_completed_path(), out)
    return out


def _get_session_record_locked(session_id: str) -> dict | None:
    data = _load_completed_locked()
    rec = data["sessions"].get(session_id)
    if not isinstance(rec, dict):
        return None
    try:
        ts = int(rec.get("completedAt", 0))
    except (TypeError, ValueError):
        return None
    if ts < now_ms() - COMPLETED_TTL_MS:
        return None
    return rec


def _get_request_record_locked(request_id: str) -> dict | None:
    data = _load_completed_locked()
    rec = data["requests"].get(request_id)
    if not isinstance(rec, dict):
        return None
    try:
        ts = int(rec.get("completedAt", 0))
    except (TypeError, ValueError):
        return None
    if ts < now_ms() - COMPLETED_TTL_MS:
        return None
    return rec


def _put_session_record_locked(rec: dict) -> dict:
    data = _load_completed_locked()
    data["sessions"][rec["sessionId"]] = rec
    saved = _save_completed_locked(data)
    return saved["sessions"].get(rec["sessionId"], rec)


def _put_request_record_locked(rec: dict) -> dict:
    data = _load_completed_locked()
    data["requests"][rec["requestId"]] = rec
    saved = _save_completed_locked(data)
    return saved["requests"].get(rec["requestId"], rec)


def _recent_records_locked(data: dict) -> dict:
    now = now_ms()

    def pick(records: dict) -> list[dict]:
        items = [r for r in records.values() if isinstance(r, dict)]
        items = [r for r in items if int(r.get("completedAt", 0)) >= now - COMPLETED_TTL_MS]
        items.sort(key=lambda r: (int(r.get("completedAt", 0)), str(r.get("sessionId") or r.get("requestId") or "")), reverse=True)
        return items[:COMPLETED_MAX]

    return {"sessions": pick(data["sessions"]), "requests": pick(data["requests"])}


# ---------------------------------------------------------------------------
# 快照元数据与校验


def _meta_summary(meta: dict, sid: str) -> dict:
    return {
        "snapshotId": sid,
        "createdAt": int(meta.get("createdAt", 0)),
        "files": int(meta.get("files", 0)),
        "bytes": int(meta.get("bytes", 0)),
    }


def _snapshot_meta(snapshot_id: str) -> dict | None:
    if not is_valid_id(snapshot_id):
        return None
    path = os.path.join(snapshot_gen_dir(snapshot_id), "meta.json")
    try:
        meta = _read_json_file(path)
    except (OSError, ValueError):
        return None
    if not isinstance(meta, dict) or meta.get("snapshotId") != snapshot_id:
        return None
    return meta


def _retained_locked() -> dict | None:
    sid = _read_current_locked()
    if not sid:
        return None
    meta = _snapshot_meta(sid)
    if not meta:
        return None
    return _meta_summary(meta, sid)


def _snapshot_copy_path(base_dir: str, key: str) -> str:
    """files/<key>；逐段确认不是符号链接/目录联接。"""
    cur = base_dir
    for part in key.split("/"):
        cur = os.path.join(cur, part)
        if os.path.lexists(cur) and _is_link_like(cur):
            raise PreflightError(f"symlink inside snapshot: {key}")
    return cur


def _is_link_like(path: str) -> bool:
    if os.path.islink(path):
        return True
    isjunction = getattr(os.path, "isjunction", None)
    if isjunction is not None:
        try:
            if isjunction(path):
                return True
        except OSError:
            pass
    return False


def _within(child: str, root: str) -> bool:
    """child 的 realpath 是否位于 root 的 realpath 之内（含 root 本身）。"""
    try:
        c = os.path.normcase(os.path.realpath(child))
        r = os.path.normcase(os.path.realpath(root))
        return os.path.commonpath([c, r]) == r
    except ValueError:
        return False


def _verify_generation(snapshot_id: str, deep: bool = False) -> tuple[dict, list[dict]]:
    """校验完整世代：meta、manifest 绑定、条目安全判据、副本存在/大小/（深）哈希。

    不修改任何文件。任何不合格都抛 PreflightError（恢复路径）或 StateError。
    """
    if not is_valid_id(snapshot_id):
        raise PreflightError("invalid snapshotId")
    gen_dir = snapshot_gen_dir(snapshot_id)
    if _is_link_like(gen_dir) or not os.path.isdir(gen_dir):
        raise PreflightError("snapshot generation missing")
    names = set(os.listdir(gen_dir))
    allowed = {"manifest.json", "meta.json", "files"}
    if names - allowed:
        raise PreflightError("unexpected entries in snapshot generation")
    for name in ("manifest.json", "meta.json", "files"):
        if name not in names:
            raise PreflightError(f"snapshot generation missing {name}")
        full = os.path.join(gen_dir, name)
        if _is_link_like(full):
            raise PreflightError(f"snapshot generation {name} is a link")
    manifest_path = os.path.join(gen_dir, "manifest.json")
    meta_path = os.path.join(gen_dir, "meta.json")
    if not os.path.isfile(manifest_path) or not os.path.isfile(meta_path):
        raise PreflightError("snapshot manifest/meta missing")
    try:
        with open(manifest_path, "rb") as f:
            manifest_bytes = f.read()
        with open(meta_path, "r", encoding="utf-8") as f:
            meta = json.loads(f.read())
    except (OSError, ValueError) as e:
        raise PreflightError(f"snapshot metadata unreadable: {e}") from e
    if not isinstance(meta, dict):
        raise PreflightError("meta.json corrupted")
    if meta.get("schemaVersion") != SCHEMA_VERSION:
        raise PreflightError("meta.json schemaVersion mismatch")
    if meta.get("snapshotId") != snapshot_id:
        raise PreflightError("meta.json snapshotId mismatch")
    if meta.get("action") != "upload":
        raise PreflightError("meta.json action mismatch")
    if meta.get("ready") is not True:
        raise PreflightError("snapshot is not ready")
    try:
        meta_files = int(meta["files"])
        meta_bytes = int(meta["bytes"])
        int(meta["createdAt"])
    except (KeyError, TypeError, ValueError) as e:
        raise PreflightError("meta.json incomplete") from e
    expected_manifest_sha = meta.get("manifestSha256")
    if not isinstance(expected_manifest_sha, str) or not _HEX64_RE.match(expected_manifest_sha):
        raise PreflightError("meta.json manifestSha256 missing")
    if hashlib.sha256(manifest_bytes).hexdigest() != expected_manifest_sha:
        raise PreflightError("manifest.json hash mismatch")
    try:
        manifest = json.loads(manifest_bytes.decode("utf-8"))
    except (ValueError, UnicodeDecodeError) as e:
        raise PreflightError(f"manifest.json corrupted: {e}") from e
    if not isinstance(manifest, dict) or manifest.get("snapshotId") != snapshot_id:
        raise PreflightError("manifest.json snapshotId mismatch")
    entries = manifest.get("entries")
    if not isinstance(entries, list):
        raise PreflightError("manifest entries missing")

    files_root = os.path.join(gen_dir, "files")
    if _is_link_like(files_root) or not os.path.isdir(files_root):
        raise PreflightError("snapshot files directory missing")
    seen: set[str] = set()
    total = 0
    checked: list[dict] = []
    for raw in entries:
        if not isinstance(raw, dict):
            raise PreflightError("manifest entry is not an object")
        key = raw.get("key")
        size = raw.get("size")
        sha = raw.get("sha256")
        mtime = raw.get("mtimeUtc")
        if not isinstance(key, str) or not paths.is_sync_key(key):
            raise PreflightError(f"unsafe or excluded manifest key: {key!r}")
        if key in seen:
            raise PreflightError(f"duplicate manifest key: {key}")
        seen.add(key)
        if isinstance(size, bool) or not isinstance(size, int) or size < 0:
            raise PreflightError(f"bad size for {key}")
        if not isinstance(sha, str) or not _HEX64_RE.match(sha):
            raise PreflightError(f"bad sha256 for {key}")
        if isinstance(mtime, bool) or not isinstance(mtime, int):
            raise PreflightError(f"bad mtimeUtc for {key}")
        # 快照副本必须在 files/ 内，且路径上没有符号链接
        copy_path = _snapshot_copy_path(files_root, key)
        if not _within(copy_path, files_root):
            raise PreflightError(f"snapshot copy escapes snapshot dir: {key}")
        try:
            st = os.lstat(copy_path)
        except OSError as e:
            raise PreflightError(f"snapshot copy missing: {key}") from e
        if not stat.S_ISREG(st.st_mode):
            raise PreflightError(f"snapshot copy is not a regular file: {key}")
        if st.st_size != size:
            raise PreflightError(f"snapshot copy size mismatch: {key}")
        if deep:
            if file_sha256(copy_path) != sha:
                raise PreflightError(f"snapshot copy sha256 mismatch: {key}")
        total += size
        checked.append({"key": key, "size": size, "sha256": sha, "mtimeUtc": mtime})

    if len(checked) != meta_files or total != meta_bytes:
        raise PreflightError("meta.json counts do not match manifest")

    # 快照 files/ 下不允许清单外的文件、符号链接或特殊文件
    walked: set[str] = set()
    for dirpath, dirnames, filenames in os.walk(files_root, topdown=True, followlinks=False):
        keep_dirs = []
        for d in dirnames:
            full = os.path.join(dirpath, d)
            if _is_link_like(full):
                raise PreflightError("symlink directory inside snapshot")
            keep_dirs.append(d)
        dirnames[:] = keep_dirs
        for name in filenames:
            full = os.path.join(dirpath, name)
            if _is_link_like(full):
                raise PreflightError("symlink inside snapshot files")
            st = os.lstat(full)
            if not stat.S_ISREG(st.st_mode):
                raise PreflightError("non-regular file inside snapshot files")
            rel = os.path.relpath(full, files_root).replace(os.sep, "/")
            if rel not in seen:
                raise PreflightError(f"manifest-absent file inside snapshot: {rel}")
            walked.add(rel)
    if walked != seen:
        raise PreflightError("snapshot files do not match manifest")
    return meta, checked


# ---------------------------------------------------------------------------
# 目标路径安全（唯一入口）


def _root_for_key(key: str) -> str:
    if key.startswith(paths.PREFIX_DATA):
        return paths.DATA_DIR
    if key.startswith(paths.PREFIX_EXT):
        return paths.EXT_DIR
    raise PreflightError(f"key out of sync range: {key}")


def _assert_target_safe(key: str) -> str:
    """逻辑键 → 目标绝对路径；确认 realpath 根约束、路径分量无链接。

    只读检查，不创建目录。键先过 is_sync_key（is_safe_key + 范围 + 排除）。
    """
    if not paths.is_sync_key(key):
        raise PreflightError(f"key not allowed: {key!r}")
    root = _root_for_key(key)
    if _is_link_like(root):
        raise PreflightError("sync root must not be a link")
    if not os.path.isdir(root):
        raise PreflightError("sync root missing")
    real_root = os.path.realpath(root)
    rel = key.split("/", 1)[1]
    cur = real_root
    parts = rel.split("/")
    for i, part in enumerate(parts):
        cur = os.path.join(cur, part)
        if os.path.lexists(cur):
            if _is_link_like(cur):
                raise PreflightError(f"link in target path: {key}")
            st = os.lstat(cur)
            if i < len(parts) - 1:
                if not stat.S_ISDIR(st.st_mode):
                    raise PreflightError(f"target parent is not a directory: {key}")
            else:
                if not stat.S_ISREG(st.st_mode):
                    raise PreflightError(f"target exists but is not a regular file: {key}")
        # 不存在的部分：realpath 会把已存在的父级解析出来
    real_target = os.path.realpath(cur)
    if not _within(real_target, real_root):
        raise PreflightError(f"target escapes sync root: {key}")
    return cur


def _scan_current_sync_files() -> dict[str, str]:
    """扫描当前 data/ext 同步范围里的普通文件（不跟随/不返回符号链接）。"""
    out: dict[str, str] = {}
    for root in (paths.DATA_DIR, paths.EXT_DIR):
        if _is_link_like(root):
            raise PreflightError("sync root must not be a link")
        if not os.path.isdir(root):
            raise PreflightError("sync root missing")
        for dirpath, dirnames, filenames in os.walk(root, topdown=True, followlinks=False):
            kept = []
            for d in sorted(dirnames):
                full = os.path.join(dirpath, d)
                if _is_link_like(full):
                    continue  # 不跟随、不删除符号链接/目录链接
                key = paths.key_from_path(full)
                if key is None:
                    continue
                if paths.is_excluded(key + "/"):
                    continue
                kept.append(d)
            dirnames[:] = kept
            for name in sorted(filenames):
                full = os.path.join(dirpath, name)
                key = paths.key_from_path(full)
                if key is None or not paths.is_sync_key(key):
                    continue
                try:
                    st = os.lstat(full)
                except OSError as e:
                    raise PreflightError(f"cannot stat sync file: {e}") from e
                if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
                    continue  # 普通文件才参与删除/恢复校验
                out[key] = full
    return out


# ---------------------------------------------------------------------------
# 快照构建（后台线程，慢速复制绝不持有 _lock）


def _collect_snapshot_sources(cancel: threading.Event) -> list[tuple[str, str, os.stat_result]]:
    sources: list[tuple[str, str, os.stat_result]] = []
    for full, key in store.iter_files():
        if cancel.is_set():
            raise _Cancelled()
        # 唯一的 A+B 判据 + 范围判断在读取/哈希之前执行
        if not paths.is_sync_key(key):
            continue
        if not key.startswith(paths.PREFIX_DATA) and not key.startswith(paths.PREFIX_EXT):
            continue
        try:
            if _is_link_like(full):
                raise StateError(f"symlinked file in sync range: {key}")
            root = _root_for_key(key)
            if not _within(full, root):
                raise StateError(f"source escapes sync root: {key}")
            st = os.lstat(full)
        except OSError as e:
            raise StateError(f"cannot stat source {key}: {e}") from e
        if not stat.S_ISREG(st.st_mode):
            continue
        expected = paths.path_from_key(key)
        if expected is None:
            continue
        sources.append((full, key, st))
    return sources


def _copy_one_stable(
    full: str,
    key: str,
    dest: str,
    cancel: threading.Event,
) -> dict:
    last_error: Exception | None = None
    for attempt in range(1, SNAPSHOT_ATTEMPTS + 1):
        if cancel.is_set():
            raise _Cancelled()
        try:
            if _is_link_like(full):
                raise StateError(f"symlinked file in sync range: {key}")
            st1 = os.stat(full)
            if not stat.S_ISREG(st1.st_mode):
                raise StateError(f"source is not a regular file: {key}")
            _fault("snapshot.before_copy", key=key, attempt=attempt)
            _makedirs_private(os.path.dirname(dest))
            h = hashlib.sha256()
            size = 0
            with open(full, "rb") as src, open(dest, "wb") as dst:
                while True:
                    if cancel.is_set():
                        raise _Cancelled()
                    block = src.read(_CHUNK)
                    if not block:
                        break
                    h.update(block)
                    size += len(block)
                    dst.write(block)
                dst.flush()
                os.fsync(dst.fileno())
            _fault("snapshot.after_read", key=key, attempt=attempt)
            st2 = os.stat(full)
            if (
                st2.st_size != st1.st_size
                or st2.st_mtime_ns != st1.st_mtime_ns
                or st2.st_ino != st1.st_ino
                or st2.st_dev != st1.st_dev
                or size != st1.st_size
            ):
                raise _Unstable("source changed while copying")
            copy_sha = file_sha256(dest)
            if copy_sha != h.hexdigest():
                raise _Unstable("copy sha256 differs from read stream")
            return {
                "key": key,
                "size": size,
                "mtimeUtc": int(st1.st_mtime * 1000),
                "sha256": copy_sha,
            }
        except _Unstable as e:
            last_error = e
            _remove_file_quiet(dest)
            continue
        except OSError as e:
            # 源文件在复制中被替换/删除等瞬时 IO 错误也有限重试
            last_error = e
            _remove_file_quiet(dest)
            continue
        except _Cancelled:
            _remove_file_quiet(dest)
            raise
        except Exception:
            _remove_file_quiet(dest)
            raise
    raise StateError(f"source file unstable during snapshot ({SNAPSHOT_ATTEMPTS} attempts): {key}: {last_error}")


def _remove_file_quiet(path: str) -> None:
    try:
        os.remove(path)
    except OSError:
        pass


def _selfcheck_tmp_snapshot(tmp_dir: str, snapshot_id: str, entries: list[dict], manifest_sha: str) -> None:
    gen = {"manifest.json", "meta.json", "files"}
    names = set(os.listdir(tmp_dir))
    if names != gen:
        raise StateError("tmp snapshot has unexpected entries")
    with open(os.path.join(tmp_dir, "manifest.json"), "rb") as f:
        raw = f.read()
    if hashlib.sha256(raw).hexdigest() != manifest_sha:
        raise StateError("manifest hash changed during snapshot")
    manifest = json.loads(raw.decode("utf-8"))
    if manifest.get("snapshotId") != snapshot_id:
        raise StateError("manifest snapshotId mismatch")
    keys = set()
    for e in manifest.get("entries", []):
        key = e.get("key")
        if not isinstance(key, str) or not paths.is_sync_key(key) or key in keys:
            raise StateError(f"bad key in snapshot manifest: {key!r}")
        keys.add(key)
        copy_path = _snapshot_copy_path(os.path.join(tmp_dir, "files"), key)
        st = os.lstat(copy_path)
        if not stat.S_ISREG(st.st_mode) or st.st_size != e.get("size"):
            raise StateError(f"snapshot copy missing/size mismatch after copy: {key}")
    if len(keys) != len(entries):
        raise StateError("manifest entry count mismatch")
    files_root = os.path.join(tmp_dir, "files")
    walked: set[str] = set()
    for dirpath, dirnames, filenames in os.walk(files_root, topdown=True, followlinks=False):
        for d in list(dirnames):
            if _is_link_like(os.path.join(dirpath, d)):
                raise StateError("symlink directory in tmp snapshot")
        for name in filenames:
            full = os.path.join(dirpath, name)
            if _is_link_like(full) or not os.path.isfile(full):
                raise StateError("non-regular file in tmp snapshot")
            walked.add(os.path.relpath(full, files_root).replace(os.sep, "/"))
    if walked != keys:
        raise StateError("tmp snapshot files differ from manifest")


def _build_snapshot_worker(session_id: str, cancel: threading.Event) -> None:
    tmp_dir = snapshot_tmp_dir(session_id)
    published = False
    try:
        sources = _collect_snapshot_sources(cancel)
        total_bytes = sum(st.st_size for _, _, st in sources)
        free = shutil.disk_usage(state_root()).free
        if free < total_bytes + DISK_MARGIN:
            raise StateError(f"insufficient disk space: free={free}, need>={total_bytes + DISK_MARGIN}")
        if cancel.is_set():
            raise _Cancelled()
        _remove_path(tmp_dir)
        _makedirs_private(os.path.join(tmp_dir, "files"))
        entries: list[dict] = []
        copied_bytes = 0
        for full, key, _st in sources:
            if cancel.is_set():
                raise _Cancelled()
            dest = _snapshot_copy_path(os.path.join(tmp_dir, "files"), key)
            entry = _copy_one_stable(full, key, dest, cancel)
            entries.append(entry)
            copied_bytes += entry["size"]
        entries.sort(key=lambda e: e["key"])
        with _lock:
            j0 = _read_journal_locked()
            if not (j0 and j0.get("sessionId") == session_id and j0.get("phase") == "SNAPSHOTTING"):
                raise _Cancelled()
            created_at = int(j0.get("startedAt") or now_ms())
        manifest = {
            "schemaVersion": SCHEMA_VERSION,
            "snapshotId": session_id,
            "createdAt": created_at,
            "entries": entries,
        }
        manifest_bytes = _json_bytes(manifest)
        manifest_sha = hashlib.sha256(manifest_bytes).hexdigest()
        _write_bytes_atomic(os.path.join(tmp_dir, "manifest.json"), manifest_bytes)
        meta = {
            "schemaVersion": SCHEMA_VERSION,
            "snapshotId": session_id,
            "createdAt": created_at,
            "action": "upload",
            "files": len(entries),
            "bytes": copied_bytes,
            "manifestSha256": manifest_sha,
            "ready": True,
        }
        _write_bytes_atomic(os.path.join(tmp_dir, "meta.json"), _json_bytes(meta))
        _selfcheck_tmp_snapshot(tmp_dir, session_id, entries, manifest_sha)
        if cancel.is_set():
            raise _Cancelled()
        with _lock:
            j = _read_journal_locked()
            if not (j and j.get("sessionId") == session_id and j.get("phase") == "SNAPSHOTTING"):
                # abort 已接管，不能发布
                raise _Cancelled()
            gen_dir = snapshot_gen_dir(session_id)
            if os.path.lexists(gen_dir):
                raise StateError("snapshot generation already exists")
            os.rename(tmp_dir, gen_dir)
            published = True
            j = dict(j)
            j.update({"phase": "TRANSFERRING", "step": "active"})
            _write_journal_locked(j)
        _fault("snapshot.after_publish", sessionId=session_id)
    except _Cancelled:
        if not published:
            _remove_path(tmp_dir)
        return
    except Exception as e:  # 快照失败：未写任何同步范围数据，清理临时并记 failed
        if not published:
            _remove_path(tmp_dir)
        _fail_snapshot_session(session_id, str(e))
        return
    except BaseException:
        # 模拟进程崩溃：保留现场（journal + tmp），由启动恢复清理并记 failed
        return


def _fail_snapshot_session(session_id: str, error: str) -> None:
    tmp_dir = snapshot_tmp_dir(session_id)
    _remove_path(tmp_dir)
    with _lock:
        j = _read_journal_locked()
        if not (j and j.get("sessionId") == session_id and j.get("phase") == "SNAPSHOTTING"):
            return  # abort 接管，不写 failed
        # 快照失败即不再有会话引用该暂存世代。若 tmp→gen rename 已发布但随后写
        # journal 失败，这里先清掉已发布的孤儿世代（current 指向的正式回滚点
        # 绝不删），再写 failed 记录，保证外部看到 FAILED 时 gen 已不存在。
        _delete_generation_if_not_current(session_id)
        if not _get_session_record_locked(session_id):
            started = j.get("startedAt") or now_ms()
            rec = {
                "sessionId": session_id,
                "status": "failed",
                "snapshotId": session_id,
                "completedAt": now_ms(),
                "createdAt": int(started),
                "files": 0,
                "bytes": 0,
                "error": (error or "snapshot failed")[:500],
            }
            _put_session_record_locked(rec)
        _clear_journal_locked()


# ---------------------------------------------------------------------------
# 孤儿清理 / 世代删除


def _remove_path(path: str) -> None:
    try:
        if os.path.islink(path) or (getattr(os.path, "isjunction", None) and os.path.isjunction(path)):
            os.unlink(path)
        elif os.path.isdir(path):
            shutil.rmtree(path, ignore_errors=False)
        elif os.path.lexists(path):
            os.remove(path)
    except FileNotFoundError:
        pass
    except OSError:
        # 旧世代清理失败不破坏主线；不升级为状态错误，交给下次启动或清理再试
        pass


def _cleanup_orphans() -> None:
    """保守清理不被引用的世代与 tmp；current.json 指向的正式回滚点永不删除。"""
    with _lock:
        if not os.path.isdir(snapshots_root()):
            return
        keep: set[str] = set()
        keep_tmp: set[str] = set()
        cur = _read_current_locked()
        if cur:
            keep.add(cur)
        j = _read_journal_locked()
        if j:
            for field in ("sessionId", "snapshotId", "targetSnapshotId"):
                val = j.get(field)
                if isinstance(val, str) and is_valid_id(val):
                    keep.add(val)
            if j.get("phase") == "SNAPSHOTTING" and isinstance(j.get("sessionId"), str):
                keep_tmp.add(j["sessionId"])
        names = os.listdir(snapshots_root())
    for name in names:
        path = os.path.join(snapshots_root(), name)
        if name.startswith("tmp-"):
            if name[4:] in keep_tmp:
                continue
            _remove_path(path)
            continue
        if name in keep:
            continue
        _remove_path(path)
    # 兼容可能存在的状态根下 tmp-* 目录
    with _lock:
        try:
            root_names = os.listdir(state_root())
        except OSError:
            root_names = []
    for name in root_names:
        if name.startswith("tmp-"):
            sid = name[4:]
            with _lock:
                j = _read_journal_locked()
                if j and j.get("phase") == "SNAPSHOTTING" and j.get("sessionId") == sid:
                    continue
            _remove_path(os.path.join(state_root(), name))


def _delete_generation_if_not_current(snapshot_id: str) -> bool:
    if not is_valid_id(snapshot_id):
        return False
    with _lock:
        if _read_current_locked() == snapshot_id:
            return False  # 正式回滚点绝不删除
    gen_dir = snapshot_gen_dir(snapshot_id)
    if not os.path.lexists(gen_dir):
        return False
    _remove_path(gen_dir)
    tmp_dir = snapshot_tmp_dir(snapshot_id)
    if os.path.lexists(tmp_dir):
        _remove_path(tmp_dir)
    return True


# ---------------------------------------------------------------------------
# 恢复例程（全量预检通过后才写/删）


def _preflight_snapshot(snapshot_dir: str) -> tuple[str, dict, list[dict]]:
    root_real = os.path.realpath(snapshots_root())
    abs_dir = os.path.abspath(snapshot_dir)
    if _is_link_like(abs_dir) or not os.path.isdir(abs_dir):
        raise PreflightError("snapshot directory missing")
    real_dir = os.path.realpath(abs_dir)
    if os.path.dirname(real_dir) != root_real:
        raise PreflightError("snapshot directory is outside snapshots root")
    sid = os.path.basename(real_dir)
    if not is_valid_id(sid) or sid.startswith("tmp-"):
        raise PreflightError("invalid snapshot directory name")
    if os.path.normcase(real_dir) != os.path.normcase(os.path.join(root_real, sid)):
        raise PreflightError("snapshot directory name mismatch")
    meta, entries = _verify_generation(sid, deep=True)
    manifest_keys = {e["key"] for e in entries}
    # 目标端全量预检：每个键的 realpath 根约束与符号链接检查，不能等到写的时候才查
    for e in entries:
        _assert_target_safe(e["key"])
    # 当前同步范围扫描（确认可读、记录可删除候选；此阶段不做任何修改）
    current = _scan_current_sync_files()
    for key in current:
        if key in manifest_keys:
            continue
        # 额外文件也做安全校验：属于范围、未被排除、普通文件、realpath 在根内
        if not paths.is_sync_key(key):
            raise PreflightError(f"current extra file not in sync range: {key}")
        _assert_target_safe(key)
        root = _root_for_key(key)
        if not _within(current[key], root):
            raise PreflightError(f"current extra file escapes root: {key}")
    return sid, meta, entries


def restore_snapshot(snapshot_dir: str) -> dict:
    """用完整快照世代恢复云端同步范围。

    步骤 1：全量预检（meta/manifest/条目哈希/键判据/目标路径/符号链接）——任一失败抛
    PreflightError，不进行任何写入或删除。
    步骤 2：逐文件临时文件 + fsync + 原子替换；步骤 3：删除当前同步范围里清单外的
    普通文件（不跟随/不删除符号链接或目录链接）；步骤 4：清点哈希并清 sha 缓存。
    """
    sid, meta, entries = _preflight_snapshot(snapshot_dir)
    gen_dir = snapshot_gen_dir(sid)
    files_root = os.path.join(gen_dir, "files")
    manifest_keys = {e["key"] for e in entries}

    # ---- 写回清单内文件 ----
    for e in sorted(entries, key=lambda x: x["key"]):
        key = e["key"]
        _fault("restore.before_write", key=key)
        target = _assert_target_safe(key)
        parent = os.path.dirname(target)
        _makedirs_private(parent)
        target = _assert_target_safe(key)  # 建目录后再确认一遍（防期间被换成链接）
        src = _snapshot_copy_path(files_root, key)
        if not os.path.isfile(src) or _is_link_like(src):
            raise RestoreError(f"snapshot copy vanished: {key}")
        tmp = os.path.join(parent, "." + os.path.basename(target) + "." + secrets.token_hex(6) + ".tmp")
        tmp_live = True
        try:
            h = hashlib.sha256()
            size = 0
            with open(src, "rb") as fsrc, open(tmp, "xb") as fdst:
                while True:
                    block = fsrc.read(_CHUNK)
                    if not block:
                        break
                    h.update(block)
                    size += len(block)
                    fdst.write(block)
                fdst.flush()
                os.fsync(fdst.fileno())
            if size != e["size"] or h.hexdigest() != e["sha256"]:
                raise RestoreError(f"snapshot copy changed during restore: {key}")
            with _lock:
                target = _assert_target_safe(key)
                _fault("restore.before_replace", key=key)
                os.replace(tmp, target)
                tmp_live = False
                store.clear_sha_cache()
            tmp_live = False
            _fault("restore.after_replace", key=key)
        except BaseException:
            if tmp_live:
                _remove_file_quiet(tmp)
            raise

    # ---- 删除当前同步范围中清单外的普通文件 ----
    _fault("restore.before_delete")
    current = _scan_current_sync_files()
    deleted = 0
    for key in sorted(current):
        if key in manifest_keys:
            continue
        if not paths.is_sync_key(key):
            continue
        full = current[key]
        root = _root_for_key(key)
        try:
            target = _assert_target_safe(key)
        except PreflightError:
            continue
        with _lock:
            try:
                st = os.lstat(full)
            except FileNotFoundError:
                continue
            if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
                continue  # 不跟随、不删除符号链接
            if not _within(full, root):
                continue
            if os.path.normcase(os.path.abspath(full)) != os.path.normcase(os.path.abspath(target)):
                continue
            _fault("restore.before_unlink", key=key)
            os.unlink(full)
            deleted += 1
            store.clear_sha_cache()
        _fault("restore.after_delete", key=key)

    store.clear_sha_cache()
    # ---- 恢复后清点：键集合与逐文件哈希 ----
    final = _scan_current_sync_files()
    if set(final.keys()) != manifest_keys:
        missing = sorted(manifest_keys - set(final.keys()))
        extra = sorted(set(final.keys()) - manifest_keys)
        raise RestoreError(f"restore verification failed: missing={missing[:5]} extra={extra[:5]}")
    for e in entries:
        if file_sha256(final[e["key"]]) != e["sha256"]:
            raise RestoreError(f"restore verification failed: hash mismatch {e['key']}")
    store.clear_sha_cache()
    _fault("restore.after_verify")
    return {
        "snapshotId": sid,
        "files": len(entries),
        "bytes": int(meta.get("bytes", 0)),
        "deleted": deleted,
    }


# ---------------------------------------------------------------------------
# 状态查询


def _public_phase(j: dict) -> str:
    p = j.get("phase")
    if p in ("TRANSFERRING", "ACTIVE"):
        return "ACTIVE"
    return str(p)


def _public_session(j: dict | None) -> dict | None:
    if not j:
        return None
    out = dict(j)
    out["phase"] = _public_phase(j)
    return out


def status(session_id: str | None = None) -> dict:
    with _lock:
        j = _read_journal_locked()
        retained = _retained_locked()
        comp = _load_completed_locked()
        if session_id is None:
            phase = _public_phase(j) if j else "IDLE"
            return {
                "ok": True,
                "phase": phase,
                "session": _public_session(j),
                "retained": retained,
                "completed": _recent_records_locked(comp),
            }
        if not isinstance(session_id, str) or not session_id:
            raise ApiError(400, "invalid sessionId")
        session_obj = None
        phase = "UNKNOWN"
        rec = None
        if j and j.get("sessionId") == session_id:
            live = _public_phase(j)
            if live in ("SNAPSHOTTING", "ACTIVE", "ROLLING_BACK", "COMMITTING"):
                phase = live
                session_obj = _public_session(j)
        if session_obj is None:
            rec = _get_session_record_locked(session_id)
            if rec is not None:
                phase = str(rec.get("status", "")).upper() or "UNKNOWN"
        return {
            "ok": True,
            "phase": phase,
            "session": session_obj,
            "retained": retained,
            "completed": rec,
        }


def is_busy() -> bool:
    with _lock:
        return _read_journal_locked() is not None


def is_session_active(session_id: str) -> bool:
    with _lock:
        j = _read_journal_locked()
        return bool(
            j
            and j.get("phase") in ("TRANSFERRING", "ACTIVE")
            and j.get("sessionId") == session_id
            and j.get("action") == "upload"
        )


# ---------------------------------------------------------------------------
# begin


def begin(attempt_id: Any) -> dict:
    if not is_valid_id(attempt_id):
        raise ApiError(400, "invalid attemptId")
    assert isinstance(attempt_id, str)
    with _lock:
        # 先做无阻塞的状态判断（回滚进行中不排队等 _op_lock）
        rec = _get_session_record_locked(attempt_id)
        if rec is not None:
            return _begin_existing_payload(attempt_id, terminal_record=rec)
        j = _read_journal_locked()
        if j and j.get("sessionId") == attempt_id and j.get("action") in ("upload", "rollback"):
            return _begin_existing_payload(attempt_id, journal=j)
        if j:
            raise ApiError(
                409,
                "another session or rollback is in progress",
                phase=_public_phase(j),
                session=_public_session(j),
                retained=_retained_locked(),
            )
    thread: threading.Thread | None = None
    with _op_lock:
        with _lock:
            rec = _get_session_record_locked(attempt_id)
            if rec is not None:
                return _begin_existing_payload(attempt_id, terminal_record=rec)
            j = _read_journal_locked()
            if j:
                if j.get("sessionId") == attempt_id and j.get("action") in ("upload", "rollback"):
                    return _begin_existing_payload(attempt_id, journal=j)
                raise ApiError(
                    409,
                    "another session or rollback is in progress",
                    phase=_public_phase(j),
                    session=_public_session(j),
                    retained=_retained_locked(),
                )
            if _read_current_locked() == attempt_id:
                raise ApiError(409, "attemptId is already the retained snapshot")
            if os.path.lexists(snapshot_gen_dir(attempt_id)):
                raise ApiError(409, "snapshot id already exists")
            _ensure_root()
            started = now_ms()
            j = {
                "phase": "SNAPSHOTTING",
                "action": "upload",
                "sessionId": attempt_id,
                "attemptId": attempt_id,
                "step": "snapshotting",
                "startedAt": started,
            }
            _write_journal_locked(j)
            cancel = threading.Event()
            _cancel_events[attempt_id] = cancel
            thread = threading.Thread(
                target=_build_snapshot_worker,
                args=(attempt_id, cancel),
                name=f"stctrl-snapshot-{attempt_id[:8]}",
                daemon=True,
            )
            _build_threads[attempt_id] = thread
            snapshot_journal = dict(j)
        try:
            if thread is not None:
                thread.start()
        except Exception as e:  # 线程起不来：记 failed，不能留下永久 SNAPSHOTTING
            _fail_snapshot_session(attempt_id, f"cannot start snapshot thread: {e}")
            raise ApiError(500, f"cannot start snapshot: {e}") from e
        with _lock:
            return {
                "ok": True,
                "sessionId": attempt_id,
                "attemptId": attempt_id,
                "phase": "SNAPSHOTTING",
                "session": _public_session(_read_journal_locked() or snapshot_journal),
                "retained": _retained_locked(),
                "completed": None,
            }


def _begin_existing_payload(
    attempt_id: str,
    journal: dict | None = None,
    terminal_record: dict | None = None,
) -> dict:
    if terminal_record is not None:
        return {
            "ok": True,
            "sessionId": attempt_id,
            "attemptId": attempt_id,
            "phase": str(terminal_record.get("status", "")).upper(),
            "session": None,
            "retained": _retained_locked(),
            "completed": terminal_record,
        }
    return {
        "ok": True,
        "sessionId": attempt_id,
        "attemptId": attempt_id,
        "phase": _public_phase(journal or {}),
        "session": _public_session(journal),
        "retained": _retained_locked(),
        "completed": None,
    }


# ---------------------------------------------------------------------------
# commit


def _make_commit_record(session_id: str, meta: dict, completed_at: int) -> dict:
    return {
        "sessionId": session_id,
        "status": "committed",
        "snapshotId": session_id,
        "completedAt": completed_at,
        "createdAt": int(meta.get("createdAt", completed_at)),
        "files": int(meta.get("files", 0)),
        "bytes": int(meta.get("bytes", 0)),
    }


def _commit_payload(rec: dict) -> dict:
    snap = {
        "snapshotId": rec.get("snapshotId"),
        "createdAt": int(rec.get("createdAt", rec.get("completedAt", 0))),
        "files": int(rec.get("files", 0)),
        "bytes": int(rec.get("bytes", 0)),
    }
    return {
        "ok": True,
        "status": "committed",
        "sessionId": rec.get("sessionId"),
        "snapshotId": rec.get("snapshotId"),
        "snapshot": snap,
        "retained": snap,
        "completed": rec,
    }


def commit(session_id: Any) -> dict:
    if not is_valid_id(session_id):
        raise ApiError(400, "invalid sessionId")
    assert isinstance(session_id, str)
    with _op_lock:
        with _lock:
            rec = _get_session_record_locked(session_id)
            if rec is not None:
                if rec.get("status") == "committed":
                    # 迟到重试：若仍有同会话 COMMITTING 残留则顺手收尾
                    j = _read_journal_locked()
                    if j and j.get("sessionId") == session_id:
                        _clear_journal_locked()
                    return _commit_payload(rec)
                raise ApiError(
                    409,
                    f"session already {rec.get('status')}",
                    phase=str(rec.get("status", "")).upper(),
                    completed=rec,
                    retained=_retained_locked(),
                )
            j = _read_journal_locked()
            if not j or j.get("sessionId") != session_id or j.get("action") != "upload":
                if j:
                    raise ApiError(
                        409,
                        "another session or rollback is in progress",
                        phase=_public_phase(j),
                        session=_public_session(j),
                        retained=_retained_locked(),
                    )
                raise ApiError(404, "unknown or expired session")
            if j.get("phase") == "SNAPSHOTTING":
                raise ApiError(
                    409,
                    "session is not active yet",
                    phase="SNAPSHOTTING",
                    session=_public_session(j),
                    retained=_retained_locked(),
                )
            if j.get("phase") == "ROLLING_BACK":
                raise ApiError(
                    409,
                    "rollback in progress",
                    phase="ROLLING_BACK",
                    session=_public_session(j),
                    retained=_retained_locked(),
                )
            if j.get("phase") not in ("TRANSFERRING", "ACTIVE", "COMMITTING"):
                raise ApiError(409, "session cannot be committed", phase=_public_phase(j), session=_public_session(j))
        return _finish_commit_locked(session_id)


def _finish_commit_locked(session_id: str) -> dict:
    """世代提交协议；调用方持有 _op_lock，不持有 _lock。"""
    rec_out: dict
    with _lock:
        rec = _get_session_record_locked(session_id)
        j = _read_journal_locked()
        if rec is not None:
            if rec.get("status") != "committed":
                raise ApiError(
                    409,
                    f"session already {rec.get('status')}",
                    phase=str(rec.get("status", "")).upper(),
                    completed=rec,
                )
            # 完成记录已写入；若还有 journal（提交中途崩溃/重试），补清残留
            if j and j.get("sessionId") == session_id:
                if _read_current_locked() != session_id:
                    # 完成记录在指针之后写入，正常不会走到；若指针被破坏则按记录恢复
                    _write_current_locked(session_id)
                j = dict(j)
                j["step"] = "cleaning"
                _write_journal_locked(j)
                _clear_journal_locked()
            rec_out = rec
        else:
            if not j or j.get("sessionId") != session_id or j.get("action") != "upload":
                raise ApiError(404, "unknown or expired session")
            if j.get("phase") == "ROLLING_BACK":
                raise ApiError(409, "rollback in progress", phase="ROLLING_BACK", session=_public_session(j))
            if j.get("phase") == "SNAPSHOTTING":
                raise ApiError(409, "session is not active yet", phase="SNAPSHOTTING", session=_public_session(j))
            if j.get("phase") not in ("TRANSFERRING", "ACTIVE", "COMMITTING"):
                raise ApiError(409, "session cannot be committed", phase=_public_phase(j), session=_public_session(j))
            try:
                meta, _entries = _verify_generation(session_id, deep=False)
            except PreflightError as e:
                raise ApiError(500, f"staging snapshot incomplete: {e}") from e
            # 1) 先记 journal.step，再切指针
            j = dict(j)
            j.update({"phase": "COMMITTING", "action": "upload", "sessionId": session_id, "attemptId": session_id, "step": "pointer"})
            _write_journal_locked(j)
            _fault("commit.after_step_pointer")
            if _read_current_locked() != session_id:
                _write_current_locked(session_id)
            _fault("commit.after_pointer")
            # 2) 先记 step=recording，再写完成记录
            j["step"] = "recording"
            _write_journal_locked(j)
            _fault("commit.after_step_recording")
            rec_out = _make_commit_record(session_id, meta, now_ms())
            _put_session_record_locked(rec_out)
            _fault("commit.after_completed")
            # 3) 记 step=cleaning，清 journal，最后才删旧世代
            j["step"] = "cleaning"
            _write_journal_locked(j)
            _fault("commit.before_clear_journal")
            _clear_journal_locked()
            _fault("commit.after_clear_journal")
    _fault("commit.before_cleanup")
    _cleanup_orphans()
    _fault("commit.after_cleanup")
    return _commit_payload(rec_out)


# ---------------------------------------------------------------------------
# abort


def _make_abort_record(session_id: str, journal: dict, completed_at: int) -> dict:
    return {
        "sessionId": session_id,
        "status": "aborted",
        "snapshotId": session_id,
        "completedAt": completed_at,
        "createdAt": int(journal.get("startedAt") or completed_at),
    }


def _abort_payload(rec: dict) -> dict:
    with _lock:
        retained = _retained_locked()
    return {
        "ok": True,
        "status": "aborted",
        "sessionId": rec.get("sessionId"),
        "snapshotId": rec.get("snapshotId"),
        "completed": rec,
        "retained": retained,
    }


def abort(session_id: Any) -> dict:
    if not is_valid_id(session_id):
        raise ApiError(400, "invalid sessionId")
    assert isinstance(session_id, str)
    with _op_lock:
        wait_thread: threading.Thread | None = None
        with _lock:
            rec = _get_session_record_locked(session_id)
            j = _read_journal_locked()
            j_is_abort = bool(
                j
                and j.get("phase") == "ROLLING_BACK"
                and j.get("rollbackKind") == "abort"
                and j.get("sessionId") == session_id
            )
            if rec is not None:
                if rec.get("status") == "aborted":
                    if not j_is_abort:
                        return _abort_payload(rec)
                    # 完成记录已写但清理未完成：继续收尾
                else:
                    raise ApiError(
                        409,
                        f"session already {rec.get('status')}",
                        phase=str(rec.get("status", "")).upper(),
                        completed=rec,
                        retained=_retained_locked(),
                    )
            elif not j:
                raise ApiError(404, "unknown or expired session")
            elif not (j.get("sessionId") == session_id and j.get("action") == "upload") and not j_is_abort:
                raise ApiError(
                    409,
                    "another session or rollback is in progress",
                    phase=_public_phase(j),
                    session=_public_session(j),
                    retained=_retained_locked(),
                )

            if j is not None and j.get("phase") == "SNAPSHOTTING" and j.get("sessionId") == session_id:
                ev = _cancel_events.get(session_id)
                if ev is not None:
                    ev.set()
                j = dict(j)
                j.update(
                    {
                        "phase": "ROLLING_BACK",
                        "action": "rollback",
                        "rollbackKind": "abort",
                        "sessionId": session_id,
                        "targetSnapshotId": session_id,
                        "step": "recording",
                    }
                )
                _write_journal_locked(j)
                wait_thread = _build_threads.get(session_id)
            elif j is not None and j.get("phase") in ("TRANSFERRING", "ACTIVE") and j.get("sessionId") == session_id:
                j = dict(j)
                j.update(
                    {
                        "phase": "ROLLING_BACK",
                        "action": "rollback",
                        "rollbackKind": "abort",
                        "sessionId": session_id,
                        "targetSnapshotId": session_id,
                        "step": "restoring",
                    }
                )
                _write_journal_locked(j)
            elif j_is_abort:
                pass  # 重试继续
            elif j is not None and j.get("phase") == "COMMITTING" and j.get("sessionId") == session_id:
                raise ApiError(409, "commit in progress", phase="COMMITTING", session=_public_session(j))
            elif j is not None and j.get("action") == "rollback":
                raise ApiError(
                    409,
                    "another rollback is in progress",
                    phase=_public_phase(j),
                    session=_public_session(j),
                    retained=_retained_locked(),
                )
            elif rec is not None and not j_is_abort:
                return _abort_payload(rec)
            elif not j_is_abort:
                raise ApiError(409, "session cannot be aborted", phase=_public_phase(j or {}), session=_public_session(j))
        if wait_thread is not None and wait_thread.is_alive():
            wait_thread.join(timeout=60)
            if wait_thread.is_alive():
                raise ApiError(500, "snapshot build did not stop; retry abort")
        return _continue_abort_locked(session_id)


def _continue_abort_locked(session_id: str) -> dict:
    """继续/执行一次 abort（_op_lock 已持有）。可重入。"""
    restore_needed = False
    with _lock:
        j = _read_journal_locked()
        rec = _get_session_record_locked(session_id)
        if j is None:
            if rec is not None and rec.get("status") == "aborted":
                return _abort_payload(rec)
            raise ApiError(404, "unknown or expired session")
        if not (
            j.get("phase") == "ROLLING_BACK"
            and j.get("rollbackKind") == "abort"
            and j.get("sessionId") == session_id
        ):
            if rec is not None and rec.get("status") == "aborted":
                return _abort_payload(rec)
            raise ApiError(
                409,
                "another session or rollback is in progress",
                phase=_public_phase(j),
                session=_public_session(j),
                retained=_retained_locked(),
            )
        if rec is not None and rec.get("status") != "aborted":
            raise ApiError(409, f"session already {rec.get('status')}", completed=rec)
        if rec is None:
            step = j.get("step")
            if step == "restoring":
                restore_needed = True
            elif step not in ("recording", "cleaning"):
                raise ApiError(409, "abort state cannot be resumed", step=step, session=_public_session(j))
    if restore_needed:
        gen_dir = snapshot_gen_dir(session_id)
        if not os.path.isdir(gen_dir):
            raise ApiError(409, "staging snapshot missing; cannot restore", session=_public_session(j))
        restore_snapshot(gen_dir)  # 幂等；全量预检
        _fault("abort.after_restore")
        with _lock:
            j2 = _read_journal_locked()
            if not (
                j2
                and j2.get("phase") == "ROLLING_BACK"
                and j2.get("rollbackKind") == "abort"
                and j2.get("sessionId") == session_id
            ):
                raise ApiError(409, "abort state changed during restore")
            j2 = dict(j2)
            j2["step"] = "recording"
            _write_journal_locked(j2)
            _fault("abort.after_step_recording")

    with _lock:
        j = _read_journal_locked()
        if not (
            j
            and j.get("phase") == "ROLLING_BACK"
            and j.get("rollbackKind") == "abort"
            and j.get("sessionId") == session_id
        ):
            rec = _get_session_record_locked(session_id)
            if rec is not None and rec.get("status") == "aborted":
                return _abort_payload(rec)
            raise ApiError(409, "abort state changed")
        rec = _get_session_record_locked(session_id)
        if rec is None:
            rec = _make_abort_record(session_id, j, now_ms())
            _put_session_record_locked(rec)
            _fault("abort.after_completed")
        j = dict(j)
        if j.get("step") != "cleaning":
            j["step"] = "cleaning"
            _write_journal_locked(j)
    # 删除该会话暂存世代（旧 current.json 不动；若指向正式回滚点绝不删）
    _delete_generation_if_not_current(session_id)
    _fault("abort.after_cleanup_gen")
    with _lock:
        j = _read_journal_locked()
        if (
            j
            and j.get("phase") == "ROLLING_BACK"
            and j.get("rollbackKind") == "abort"
            and j.get("sessionId") == session_id
        ):
            _clear_journal_locked()
            _fault("abort.after_clear_journal")
    _cleanup_orphans()
    with _lock:
        rec = _get_session_record_locked(session_id) or rec
        return _abort_payload(rec)


# ---------------------------------------------------------------------------
# manual rollback.apply


def _make_apply_record(request_id: str, snapshot_id: str, journal: dict, meta: dict | None, completed_at: int) -> dict:
    return {
        "requestId": request_id,
        "status": "applied",
        "snapshotId": snapshot_id,
        "completedAt": completed_at,
        "createdAt": int(journal.get("startedAt") or completed_at),
        "files": int((meta or {}).get("files", 0)),
        "bytes": int((meta or {}).get("bytes", 0)),
        "action": "manualCloud",
    }


def _apply_payload(rec: dict) -> dict:
    with _lock:
        retained = _retained_locked()
    return {
        "ok": True,
        "status": "applied",
        "requestId": rec.get("requestId"),
        "snapshotId": rec.get("snapshotId"),
        "completed": rec,
        "retained": retained,
    }


def apply_rollback(request_id: Any, snapshot_id: Any) -> dict:
    if not is_valid_id(request_id):
        raise ApiError(400, "invalid requestId")
    if not is_valid_id(snapshot_id):
        raise ApiError(400, "invalid snapshotId")
    assert isinstance(request_id, str) and isinstance(snapshot_id, str)
    with _op_lock:
        with _lock:
            rec = _get_request_record_locked(request_id)
            j = _read_journal_locked()
            if rec is not None:
                if rec.get("snapshotId") != snapshot_id:
                    raise ApiError(
                        409,
                        "requestId already applied to another snapshot",
                        completed=rec,
                        retained=_retained_locked(),
                    )
                j_match = bool(
                    j
                    and j.get("phase") == "ROLLING_BACK"
                    and j.get("rollbackKind") == "manualCloud"
                    and j.get("requestId") == request_id
                )
                if not j_match:
                    return _apply_payload(rec)
                # 已 applied 但清理没收尾：继续收尾
            else:
                resuming = bool(
                    j
                    and j.get("phase") == "ROLLING_BACK"
                    and j.get("rollbackKind") == "manualCloud"
                    and j.get("requestId") == request_id
                )
                if j is not None and not resuming:
                    raise ApiError(
                        409,
                        "another session or rollback is in progress",
                        phase=_public_phase(j),
                        session=_public_session(j),
                        retained=_retained_locked(),
                    )
                if resuming:
                    if j.get("snapshotId") != snapshot_id:
                        raise ApiError(409, "requestId is resuming a different snapshot", session=_public_session(j))
                else:
                    cur = _read_current_locked()
                    if not cur:
                        raise ApiError(409, "no retained snapshot", retained=None)
                    if cur != snapshot_id:
                        raise ApiError(
                            409,
                            "retained snapshot has been replaced",
                            currentSnapshotId=cur,
                            retained=_retained_locked(),
                        )
                    if not os.path.isdir(snapshot_gen_dir(snapshot_id)):
                        raise ApiError(500, "retained snapshot generation missing")
                    started = now_ms()
                    j = {
                        "phase": "ROLLING_BACK",
                        "action": "rollback",
                        "rollbackKind": "manualCloud",
                        "sessionId": None,
                        "requestId": request_id,
                        "snapshotId": snapshot_id,
                        "targetSnapshotId": snapshot_id,
                        "step": "restoring",
                        "startedAt": started,
                    }
                    _write_journal_locked(j)
                    _fault("apply.after_journal")
        return _continue_apply_locked(request_id, snapshot_id)


def _continue_apply_locked(request_id: str, snapshot_id: str) -> dict:
    restore_needed = False
    with _lock:
        j = _read_journal_locked()
        rec = _get_request_record_locked(request_id)
        if j is None:
            if rec is not None and rec.get("status") == "applied":
                return _apply_payload(rec)
            raise ApiError(404, "unknown rollback")
        match = (
            j.get("phase") == "ROLLING_BACK"
            and j.get("rollbackKind") == "manualCloud"
            and j.get("requestId") == request_id
            and j.get("snapshotId") == snapshot_id
        )
        if not match:
            if rec is not None and rec.get("status") == "applied":
                return _apply_payload(rec)
            raise ApiError(
                409,
                "another session or rollback is in progress",
                phase=_public_phase(j),
                session=_public_session(j),
                retained=_retained_locked(),
            )
        if rec is not None and rec.get("status") != "applied":
            raise ApiError(409, f"request already {rec.get('status')}", completed=rec)
        if rec is None:
            step = j.get("step")
            if step == "restoring":
                restore_needed = True
            elif step not in ("consuming", "recording", "cleaning"):
                raise ApiError(409, "rollback state cannot be resumed", step=step, session=_public_session(j))

    if restore_needed:
        gen_dir = snapshot_gen_dir(snapshot_id)
        if not os.path.isdir(gen_dir):
            raise ApiError(409, "retained snapshot generation missing")
        restore_snapshot(gen_dir)
        _fault("apply.after_restore")
        with _lock:
            j2 = _read_journal_locked()
            if not (
                j2
                and j2.get("phase") == "ROLLING_BACK"
                and j2.get("rollbackKind") == "manualCloud"
                and j2.get("requestId") == request_id
                and j2.get("snapshotId") == snapshot_id
            ):
                raise ApiError(409, "rollback state changed during restore")
            j2 = dict(j2)
            j2["step"] = "consuming"
            _write_journal_locked(j2)
            _fault("apply.after_step_consuming")

    with _lock:
        j = _read_journal_locked()
        if not (
            j
            and j.get("phase") == "ROLLING_BACK"
            and j.get("rollbackKind") == "manualCloud"
            and j.get("requestId") == request_id
            and j.get("snapshotId") == snapshot_id
        ):
            rec = _get_request_record_locked(request_id)
            if rec is not None and rec.get("status") == "applied":
                return _apply_payload(rec)
            raise ApiError(409, "rollback state changed")
        rec = _get_request_record_locked(request_id)
        if rec is None and j.get("step") == "consuming":
            cur = _read_current_locked()
            if cur == snapshot_id:
                _write_current_locked(None)
                _fault("apply.after_consume")
            elif cur is None:
                pass  # 崩溃窗口：指针已清但 journal 仍是 consuming
            else:
                raise ApiError(
                    409,
                    "retained pointer changed; refusing to clear",
                    currentSnapshotId=cur,
                    retained=_retained_locked(),
                )
            j = dict(j)
            j["step"] = "recording"
            _write_journal_locked(j)
            _fault("apply.after_step_recording")

    with _lock:
        j = _read_journal_locked()
        if not (
            j
            and j.get("phase") == "ROLLING_BACK"
            and j.get("rollbackKind") == "manualCloud"
            and j.get("requestId") == request_id
            and j.get("snapshotId") == snapshot_id
        ):
            rec = _get_request_record_locked(request_id)
            if rec is not None and rec.get("status") == "applied":
                return _apply_payload(rec)
            raise ApiError(409, "rollback state changed")
        rec = _get_request_record_locked(request_id)
        if rec is None:
            if _read_current_locked() == snapshot_id:
                raise ApiError(500, "retained pointer not consumed before recording")
            meta = _snapshot_meta(snapshot_id)
            rec = _make_apply_record(request_id, snapshot_id, j, meta, now_ms())
            _put_request_record_locked(rec)
            _fault("apply.after_completed")
        j = dict(j)
        if j.get("step") != "cleaning":
            j["step"] = "cleaning"
            _write_journal_locked(j)
            _fault("apply.before_cleanup_gen")
    # 此时 current 指针已清空（正式回滚点已消费），完成记录已写，才删除旧世代
    _delete_generation_if_not_current(snapshot_id)
    _fault("apply.after_cleanup_gen")
    with _lock:
        j = _read_journal_locked()
        if (
            j
            and j.get("phase") == "ROLLING_BACK"
            and j.get("rollbackKind") == "manualCloud"
            and j.get("requestId") == request_id
        ):
            _clear_journal_locked()
            _fault("apply.after_clear_journal")
    _cleanup_orphans()
    with _lock:
        rec = _get_request_record_locked(request_id) or rec
        return _apply_payload(rec)


# ---------------------------------------------------------------------------
# 启动恢复


def recover() -> dict:
    """启动恢复：按设计第六节处理 journal 各阶段与孤儿状态。返回摘要（测试/日志用）。"""
    summary: dict[str, Any] = {"actions": []}
    with _op_lock:
        _ensure_root()
        with _lock:
            j = _read_journal_locked()
            # 过期完成记录顺手裁剪落盘
            try:
                comp = _load_completed_locked()
                pruned = _save_completed_locked(comp)
                summary["completedSessions"] = len(pruned["sessions"])
                summary["completedRequests"] = len(pruned["requests"])
            except Exception as e:
                summary["completedError"] = str(e)
        try:
            if j is None:
                summary["actions"].append("idle")
            else:
                phase = j.get("phase")
                sid = j.get("sessionId")
                if phase == "SNAPSHOTTING":
                    # 快照未完成：未写同步范围数据；清理临时并记 failed
                    if isinstance(sid, str) and is_valid_id(sid):
                        _remove_path(snapshot_tmp_dir(sid))
                        _delete_generation_if_not_current(sid)
                    with _lock:
                        jj = _read_journal_locked()
                        if jj and jj.get("phase") == "SNAPSHOTTING" and jj.get("sessionId") == sid:
                            if not _get_session_record_locked(sid):
                                started = jj.get("startedAt") or now_ms()
                                rec = {
                                    "sessionId": sid,
                                    "status": "failed",
                                    "snapshotId": sid,
                                    "completedAt": now_ms(),
                                    "createdAt": int(started),
                                    "files": 0,
                                    "bytes": 0,
                                    "error": "interrupted during snapshot (service restart)",
                                }
                                _put_session_record_locked(rec)
                            _clear_journal_locked()
                    summary["actions"].append("snapshotting->failed")
                elif phase in ("TRANSFERRING", "ACTIVE"):
                    # 未完成上传：保留会话、暂存快照与云端中间状态；不自动恢复
                    summary["actions"].append("active-kept")
                elif phase == "COMMITTING":
                    if isinstance(sid, str) and is_valid_id(sid):
                        _finish_commit_locked(sid)
                        summary["actions"].append("commit-finished")
                elif phase == "ROLLING_BACK":
                    kind = j.get("rollbackKind")
                    if kind == "abort" and isinstance(sid, str) and is_valid_id(sid):
                        _continue_abort_locked(sid)
                        summary["actions"].append("abort-finished")
                    elif kind == "manualCloud":
                        _continue_apply_locked(j.get("requestId"), j.get("snapshotId"))
                        summary["actions"].append("rollback-finished")
                    else:
                        summary["actions"].append("rolling-back-unknown-kind")
                else:
                    summary["actions"].append(f"unknown-phase:{phase}")
        except Exception as e:
            # 恢复失败不能毁掉回滚点：保留 journal / 快照 / 指针，让客户端重试
            print(f"[stctrl-sync] recovery incomplete: {e}", file=sys.stderr)
            summary["error"] = str(e)
        try:
            _cleanup_orphans()
        except Exception as e:
            summary["cleanupError"] = str(e)
        summary["journal"] = None
        with _lock:
            summary["journal"] = _read_journal_locked()
            summary["retained"] = _retained_locked()
    return summary
