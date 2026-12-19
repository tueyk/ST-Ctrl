"""同步服务的 HTTP 层。

端点（全部要求 Bearer 令牌，除 /health）：
  GET  /health                 存活探测，无需令牌
  GET  /manifest               全量清单
  GET  /file?key=<key>         取单个文件内容（流式）
  PUT  /file?key=<key>         写单个文件（必须带 X-Sync-Session 且会话 ACTIVE，
                               并带与请求体一致的 64 位 hex X-Content-SHA256）
  GET  /session/status         当前阶段/会话/retained/完成记录（可带 ?sessionId=）
  POST /session/begin          {attemptId} 建会话并在后台拍云端快照
  POST /session/commit         {sessionId} 提交并提升正式云端回滚点
  POST /session/abort          {sessionId} 用户明确放弃：恢复暂存快照并清理
  POST /rollback/apply         {requestId, snapshotId} 手动回滚正式云端回滚点
  GET  /baseline               读基线（旧接口，会话/回滚期间 409）
  POST /baseline               写基线（同上）
  GET  /progress               读进度（同上）
  POST /progress               写进度（同上）

设计约束（见 10_设计/20261215-1057-大肥鱼-同步快照与回滚设计.md）：
  · 只监听回环，启动前自检
  · 路径校验：解析后必须落在允许的根之下，防 ../ 逃逸
  · 不含任何密钥处理逻辑——密钥本来就不同步
  · 慢速请求体在锁外读入临时文件并校验，落位与状态切换在进程级 RLock 下完成
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import socket
import socketserver
import sys
import urllib.parse
from http.server import BaseHTTPRequestHandler, HTTPServer

from . import config, paths, rollback, store
from .manifest import SyncEntry, dump_entries, entry_for, read_json, write_json_atomic

MAX_BODY = 512 * 1024 * 1024  # 单文件上限，留足余量
MAX_SMALL_BODY = 64 * 1024   # 会话控制请求体上限
_SHA256_HEX_RE = re.compile(r"^[0-9a-fA-F]{64}$")


class Handler(BaseHTTPRequestHandler):
    server_version = "stctrl-sync/0.2"

    # 由 serve() 注入
    token: str = ""

    # ---------- 基础 ----------

    def log_message(self, fmt, *args):
        sys.stderr.write("%s - %s\n" % (self.address_string(), fmt % args))

    def _send_json(self, code: int, payload) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        try:
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True

    def _fail(self, code: int, message: str, **extra) -> None:
        payload = {"ok": False, "error": message}
        payload.update(extra)
        self._send_json(code, payload)

    def _fail_api(self, e: rollback.ApiError) -> None:
        payload = {"ok": False, "error": e.message}
        payload.update(e.extra)
        self._send_json(e.status, payload)

    def _auth_ok(self) -> bool:
        header = self.headers.get("Authorization", "")
        if not header.startswith("Bearer "):
            return False
        given = header[len("Bearer "):].strip()
        # 定长比较，避免时序侧信道
        return hashlib.sha256(given.encode()).digest() == hashlib.sha256(self.token.encode()).digest()

    def _require_auth(self) -> bool:
        if self.path.startswith("/health"):
            return True
        if self._auth_ok():
            return True
        self._fail(401, "unauthorized")
        return False

    def _query_key(self) -> str | None:
        q = urllib.parse.urlparse(self.path).query
        params = urllib.parse.parse_qs(q)
        vals = params.get("key")
        return vals[0] if vals else None

    def _query_param(self, name: str) -> str | None:
        q = urllib.parse.urlparse(self.path).query
        params = urllib.parse.parse_qs(q, keep_blank_values=True)
        vals = params.get(name)
        return vals[0] if vals else None

    def _resolve(self, key: str) -> str | None:
        """逻辑键 → 绝对路径，并确认解析后仍在允许范围内。

        两道校验：
          1. 键本身（is_safe_key）：拒空、绝对路径、`..` 段、反斜杠
          2. 解析后（realpath）：必须落在允许的根之下，防符号链接外指

        第 1 道是 2026-12-14 补的。原来只有第 2 道，`ext/../data/...` 解析后
        恰好落在 data 根之内，于是被放行——那是客户端指定的路径，不该接受。
        """
        if not paths.is_safe_key(key) or paths.is_excluded(key):
            return None
        target = paths.path_from_key(key)
        if not target:
            return None
        real = os.path.realpath(target)
        allowed_roots = (os.path.realpath(paths.DATA_DIR),
                         os.path.realpath(paths.EXT_DIR),
                         os.path.realpath(paths.CONFIG))
        for root in allowed_roots:
            if root.endswith(".yaml"):
                if real == root:
                    return real
            elif real == root or real.startswith(root + os.sep):
                return real
        return None

    # ---------- 路由 ----------

    def do_GET(self):
        if not self._require_auth():
            return
        path = urllib.parse.urlparse(self.path).path

        if path == "/health":
            self._send_json(200, {"ok": True, "version": "0.2"})
            return

        if path == "/manifest":
            # 2026-12-14 改：默认带 sha256。
            # 两端文件的 mtime 天然不同（各自落盘时间），只靠 size+mtime 比对
            # 会把刚同步完的文件永远判成「远端有更新」，每轮重传一遍。
            # 手机端拿到哈希后按内容判等，mtime 差异不再造成重传。
            entries = store.scan(with_sha=True)
            self._send_json(200, {"ok": True, "entries": dump_entries(entries)})
            return

        if path == "/file":
            key = self._query_key()
            if not key:
                self._fail(400, "missing key")
                return
            target = self._resolve(key)
            if not target or not os.path.isfile(target):
                self._fail(404, "not found")
                return
            size = os.path.getsize(target)
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Length", str(size))
            self.end_headers()
            try:
                with open(target, "rb") as f:
                    while True:
                        block = f.read(1 << 20)
                        if not block:
                            break
                        self.wfile.write(block)
            except (BrokenPipeError, ConnectionResetError):
                self.close_connection = True
            return

        if path == "/session/status":
            session_id = self._query_param("sessionId")
            try:
                payload = rollback.status(session_id)
            except rollback.ApiError as e:
                self._fail_api(e)
                return
            except Exception as e:  # 状态文件损坏等
                self._fail(500, f"status failed: {e}")
                return
            self._send_json(200, payload)
            return

        if path in ("/baseline", "/progress"):
            if self._is_busy():
                return
            try:
                target = config.BASELINE_FILE if path == "/baseline" else config.PROGRESS_FILE
                data = read_json(target, {"entries": {}} if path == "/baseline" else {})
            except ValueError as e:
                self._fail(500, f"{path[1:]} corrupted: {e}")
                return
            self._send_json(200, {"ok": True, path[1:]: data})
            return

        self._fail(404, "unknown endpoint")

    def _is_busy(self) -> bool:
        try:
            if rollback.is_busy():
                self._fail(409, "session or rollback in progress")
                return True
        except Exception as e:
            self._fail(500, f"state unavailable: {e}")
            return True
        return False

    def do_POST(self):
        if not self._require_auth():
            return
        path = urllib.parse.urlparse(self.path).path
        if path == "/session/begin":
            self._session_call(lambda body: rollback.begin(body.get("attemptId")))
            return
        if path == "/session/commit":
            self._session_call(lambda body: rollback.commit(body.get("sessionId")))
            return
        if path == "/session/abort":
            self._session_call(lambda body: rollback.abort(body.get("sessionId")))
            return
        if path == "/session/delete":
            self._delete_file()
            return
        if path == "/rollback/apply":
            self._session_call(
                lambda body: rollback.apply_rollback(body.get("requestId"), body.get("snapshotId"))
            )
            return
        if path == "/baseline":
            if self._is_busy():
                return
            self._write_state(config.BASELINE_FILE, "baseline")
            return
        if path == "/progress":
            if self._is_busy():
                return
            self._write_state(config.PROGRESS_FILE, "progress")
            return
        if path == "/file":
            self._receive_file()
            return
        self._fail(404, "unknown endpoint")

    def do_PUT(self):
        if not self._require_auth():
            return
        path = urllib.parse.urlparse(self.path).path
        if path == "/file":
            self._receive_file()
            return
        self._fail(404, "unknown endpoint")

    # ---------- 会话控制 ----------

    def _session_call(self, fn) -> None:
        try:
            body = self._read_json_body()
            payload = fn(body)
        except rollback.ApiError as e:
            self._fail_api(e)
            return
        except (rollback.StateError, OSError, ValueError) as e:
            self._fail(500, f"state operation failed: {e}")
            return
        except Exception as e:
            self._fail(500, f"state operation failed: {e}")
            return
        self._send_json(200, payload)

    def _read_json_body(self, limit: int = MAX_SMALL_BODY) -> dict:
        try:
            body = self._read_body(limit=limit)
        except ValueError as e:
            self.close_connection = True
            raise rollback.ApiError(413, str(e)) from e
        if not body:
            raise rollback.ApiError(400, "missing request body")
        try:
            data = json.loads(body.decode("utf-8"))
        except (ValueError, UnicodeDecodeError) as e:
            raise rollback.ApiError(400, f"bad json: {e}") from e
        if not isinstance(data, dict):
            raise rollback.ApiError(400, "json object required")
        return data

    # ---------- 写 ----------

    def _read_body(self, limit: int = MAX_BODY) -> bytes:
        length = int(self.headers.get("Content-Length", "0") or 0)
        if length <= 0:
            return b""
        if length > limit:
            raise ValueError("body too large")
        return self.rfile.read(length)

    def _write_state(self, target: str, kind: str) -> None:
        try:
            body = self._read_body(limit=64 * 1024 * 1024)
            data = json.loads(body.decode("utf-8")) if body else {}
        except (ValueError, UnicodeDecodeError) as e:
            self._fail(400, f"bad {kind}: {e}")
            return
        try:
            write_json_atomic(target, data)
        except OSError as e:
            self._fail(500, f"write {kind} failed: {e}")
            return
        self._send_json(200, {"ok": True})

    def _receive_file(self) -> None:
        key = self._query_key()
        if not key:
            self._fail(400, "missing key")
            return
        # 键本身必须属于可写同步范围且未命中排除判据（root/config.yaml 永不可写）
        if not paths.is_sync_key(key):
            self._fail(400, "invalid key")
            return
        target = self._resolve(key)
        if not target:
            self._fail(400, "invalid key")
            return
        session_id = (self.headers.get("X-Sync-Session") or "").strip()
        if not session_id:
            self.close_connection = True
            self._fail(409, "missing or invalid session")
            return
        # 先做一次无锁的快速预检：明显不是 ACTIVE 会话时不读请求体、不建临时文件
        try:
            if not rollback.is_session_active(session_id):
                self.close_connection = True
                self._fail(409, "session is not active")
                return
        except Exception as e:
            self._fail(500, f"state unavailable: {e}")
            return
        # X-Content-SHA256 是写文件的强制契约：缺失、空值或非 64 位 hex 一律 400，
        # 在读取请求体和创建任何 .partial 临时文件之前拒绝（fail-closed）。
        raw_sha = self.headers.get("X-Content-SHA256")
        if raw_sha is None or not raw_sha.strip():
            self.close_connection = True
            self._fail(400, "missing X-Content-SHA256")
            return
        expected_sha = raw_sha.strip().lower()
        if not _SHA256_HEX_RE.fullmatch(expected_sha):
            self.close_connection = True
            self._fail(400, "invalid X-Content-SHA256")
            return
        try:
            length = int(self.headers.get("Content-Length", "0") or 0)
        except ValueError:
            self.close_connection = True
            self._fail(400, "bad Content-Length")
            return
        if length < 0:
            self.close_connection = True
            self._fail(400, "bad Content-Length")
            return
        if length > MAX_BODY:
            self.close_connection = True
            self._fail(413, "body too large")
            return

        # 慢速请求体：在全局锁之外流式写入目标同目录的临时文件并 fsync、校验哈希
        parent = os.path.dirname(target)
        try:
            os.makedirs(parent, exist_ok=True)
        except OSError as e:
            self._fail(500, f"write failed: {e}")
            return
        tmp = os.path.join(
            parent,
            "." + os.path.basename(target) + "." + secrets.token_hex(6) + ".partial",
        )
        h = hashlib.sha256()
        written = 0
        try:
            with open(tmp, "xb") as f:
                remaining = length
                while remaining > 0:
                    block = self.rfile.read(min(1 << 20, remaining))
                    if not block:
                        raise IOError("incomplete request body")
                    remaining -= len(block)
                    written += len(block)
                    h.update(block)
                    f.write(block)
                f.flush()
                os.fsync(f.fileno())
        except (OSError, IOError) as e:
            self.close_connection = True
            _remove_quiet(tmp)
            self._fail(400, f"upload failed: {e}")
            return
        actual = h.hexdigest()
        if actual != expected_sha:
            _remove_quiet(tmp)
            self.close_connection = True
            self._fail(422, "sha256 mismatch")
            return

        # 校验通过，短暂加锁：重查会话 ACTIVE 后原子替换落位
        outcome = "ok"
        with rollback._lock:
            try:
                active = rollback.is_session_active(session_id)
            except Exception as e:
                active = False
                outcome = f"state unavailable: {e}"
            if active:
                try:
                    rollback._fault("put.before_replace", key=key, sessionId=session_id)
                    os.replace(tmp, target)
                    store.clear_sha_cache()
                except Exception as e:
                    outcome = f"write failed: {e}"
            else:
                outcome = "session is not active"
        if outcome != "ok":
            _remove_quiet(tmp)
            if outcome.startswith("write failed") or outcome.startswith("state unavailable"):
                self._fail(500, outcome)
            else:
                self._fail(409, outcome)
            return
        self._send_json(200, {"ok": True, "sha256": actual, "size": written})

    def _delete_file(self) -> None:
        """首次同步整端对齐：ACTIVE 上传会话内删除云端独有的同步范围普通文件。

        删除前已存在上传前快照，abort（明确放弃）会恢复；文件不存在按已删除幂等返回。
        只允许同步键、只删普通文件；符号链接、目录、排除项与范围外路径一律拒绝。
        """
        try:
            body = self._read_json_body()
        except rollback.ApiError as e:
            self._fail_api(e)
            return
        session_id = str(body.get("sessionId") or "").strip()
        key = str(body.get("key") or "")
        if not key or not paths.is_sync_key(key):
            self._fail(400, "invalid key")
            return
        raw_target = paths.path_from_key(key)
        target = self._resolve(key)
        if not target or not raw_target:
            self._fail(400, "invalid key")
            return
        if not session_id:
            self.close_connection = True
            self._fail(409, "missing or invalid session")
            return
        try:
            if not rollback.is_session_active(session_id):
                self.close_connection = True
                self._fail(409, "session is not active")
                return
        except Exception as e:
            self._fail(500, f"state unavailable: {e}")
            return
        deleted = False
        outcome = "ok"
        with rollback._lock:
            try:
                active = rollback.is_session_active(session_id)
            except Exception as e:
                active = False
                outcome = f"state unavailable: {e}"
            if active:
                try:
                    rollback._fault("delete.before_remove", key=key, sessionId=session_id)
                    if os.path.islink(raw_target):
                        outcome = "refuse to delete symlink"
                    elif os.path.isfile(target):
                        os.remove(target)
                        store.clear_sha_cache()
                        deleted = True
                    elif os.path.exists(target):
                        outcome = "refuse to delete non-file"
                except Exception as e:
                    outcome = f"delete failed: {e}"
            else:
                outcome = "session is not active"
        if outcome != "ok":
            if outcome.startswith("delete failed") or outcome.startswith("state unavailable"):
                self._fail(500, outcome)
            elif outcome.startswith("refuse"):
                self._fail(400, outcome)
            else:
                self.close_connection = True
                self._fail(409, outcome)
            return
        self._send_json(200, {"ok": True, "deleted": deleted, "key": key})


def _remove_quiet(path: str) -> None:
    try:
        os.remove(path)
    except OSError:
        pass


class ThreadingHTTPServer(socketserver.ThreadingMixIn, HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def serve(host: str = config.DEFAULT_HOST, port: int = config.DEFAULT_PORT) -> None:
    # 硬性自检：非回环直接退出，不进入绑定流程。
    config.assert_loopback(host)
    token = config.load_or_create_token()
    Handler.token = token

    # 启动恢复：处理 journal 各阶段与孤儿状态；失败保留 journal 与回滚点
    summary = rollback.recover()
    print(f"[ok] 启动恢复: {', '.join(summary.get('actions', []))}", flush=True)
    if summary.get("error"):
        print(f"[warn] 恢复未完成: {summary['error']}", file=sys.stderr, flush=True)

    server = ThreadingHTTPServer((host, port), Handler)
    bound = server.socket.getsockname()
    print(f"[ok] stctrl-sync 监听 {bound[0]}:{bound[1]}", flush=True)
    print(f"[..] 令牌文件 {config.TOKEN_FILE}", flush=True)
    print("[..] 只服务回环，经 SSH 隧道访问", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n[..] 收到 Ctrl-C，退出", flush=True)
    finally:
        server.server_close()


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    host = config.DEFAULT_HOST
    port = config.DEFAULT_PORT
    i = 0
    while i < len(argv):
        a = argv[i]
        if a in ("--host", "-H") and i + 1 < len(argv):
            host = argv[i + 1]
            i += 2
            continue
        if a in ("--port", "-p") and i + 1 < len(argv):
            port = int(argv[i + 1])
            i += 2
            continue
        if a == "--print-token":
            print(config.load_or_create_token())
            return 0
        if a == "--reset-token":
            print(config.reset_token())
            return 0
        if a in ("--help", "-h"):
            print(__doc__)
            return 0
        print(f"unknown argument: {a}", file=sys.stderr)
        return 2
    serve(host, port)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
