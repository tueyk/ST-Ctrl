"""同步服务的 HTTP 层。

端点（全部要求 Bearer 令牌，除 /health）：
  GET  /health                 存活探测，无需令牌
  GET  /manifest               全量清单
  GET  /file?key=<key>         取单个文件内容（流式）
  PUT  /file?key=<key>         写单个文件（先写临时文件、校验后落位）
  GET  /baseline               读基线
  POST /baseline               写基线
  GET  /progress               读进度
  POST /progress               写进度

设计约束（见 10_设计/双向同步设计.md）：
  · 只监听回环，启动前自检
  · 路径校验：解析后必须落在允许的根之下，防 ../ 逃逸
  · 不含任何密钥处理逻辑——密钥本来就不同步
"""

from __future__ import annotations

import hashlib
import json
import os
import socket
import socketserver
import sys
import urllib.parse
from http.server import BaseHTTPRequestHandler, HTTPServer

from . import config, paths, store
from .manifest import SyncEntry, dump_entries, entry_for, read_json, write_json_atomic

MAX_BODY = 512 * 1024 * 1024  # 单文件上限，留足余量


class Handler(BaseHTTPRequestHandler):
    server_version = "stctrl-sync/0.1"

    # 由 serve() 注入
    token: str = ""

    # ---------- 基础 ----------

    def log_message(self, fmt, *args):
        sys.stderr.write("%s - %s\n" % (self.address_string(), fmt % args))

    def _send_json(self, code: int, payload) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _fail(self, code: int, message: str) -> None:
        self._send_json(code, {"ok": False, "error": message})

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
            self._send_json(200, {"ok": True, "version": "0.1"})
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
            with open(target, "rb") as f:
                while True:
                    block = f.read(1 << 20)
                    if not block:
                        break
                    self.wfile.write(block)
            return

        if path == "/baseline":
            try:
                data = read_json(config.BASELINE_FILE, {"entries": {}})
            except ValueError as e:
                self._fail(500, f"baseline corrupted: {e}")
                return
            self._send_json(200, {"ok": True, "baseline": data})
            return

        if path == "/progress":
            try:
                data = read_json(config.PROGRESS_FILE, {})
            except ValueError as e:
                self._fail(500, f"progress corrupted: {e}")
                return
            self._send_json(200, {"ok": True, "progress": data})
            return

        self._fail(404, "unknown endpoint")

    def do_POST(self):
        if not self._require_auth():
            return
        path = urllib.parse.urlparse(self.path).path
        if path == "/baseline":
            self._write_state(config.BASELINE_FILE, "baseline")
            return
        if path == "/progress":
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
        target = self._resolve(key)
        if not target:
            self._fail(400, "invalid key")
            return
        expected_sha = self.headers.get("X-Content-SHA256", "").strip()
        try:
            body = self._read_body()
        except ValueError as e:
            self._fail(413, str(e))
            return

        actual = hashlib.sha256(body).hexdigest()
        if expected_sha and actual != expected_sha:
            self._fail(422, "sha256 mismatch")
            return

        os.makedirs(os.path.dirname(target), exist_ok=True)
        tmp = target + ".partial"
        try:
            with open(tmp, "wb") as f:
                f.write(body)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, target)
        except OSError as e:
            try:
                os.remove(tmp)
            except OSError:
                pass
            self._fail(500, f"write failed: {e}")
            return
        self._send_json(200, {"ok": True, "sha256": actual, "size": len(body)})


class ThreadingHTTPServer(socketserver.ThreadingMixIn, HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def serve(host: str = config.DEFAULT_HOST, port: int = config.DEFAULT_PORT) -> None:
    # 硬性自检：非回环直接退出，不进入绑定流程。
    config.assert_loopback(host)
    token = config.load_or_create_token()
    Handler.token = token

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
