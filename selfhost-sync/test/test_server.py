"""HTTP 层的端到端测试。

在本机起一个真实的 HTTP 服务（回环、随机端口），用 urllib 打过去。
覆盖：鉴权、清单、文件读写、路径逃逸拦截、哈希校验、基线读写。
"""

import hashlib
import http.client
import json
import os
import shutil
import sys
import threading
import time
import unittest
import urllib.parse

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from stctrl_sync import config, paths, rollback, store  # noqa: E402
from stctrl_sync.server import Handler, ThreadingHTTPServer  # noqa: E402
from support import cleanup_temp_dir, make_temp_dir  # noqa: E402


class HttpBase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = make_temp_dir(prefix="stctrl-sync-test-")
        # 把被测的根指向临时目录：不能碰真实的 /opt/tavern
        cls.orig_data, cls.orig_ext, cls.orig_config = paths.DATA_DIR, paths.EXT_DIR, paths.CONFIG
        paths.DATA_DIR = os.path.join(cls.tmp, "data", "default-user")
        paths.EXT_DIR = os.path.join(cls.tmp, "extensions")
        paths.CONFIG = os.path.join(cls.tmp, "config.yaml")
        os.makedirs(os.path.join(paths.DATA_DIR, "chats", "a"), exist_ok=True)
        os.makedirs(os.path.join(paths.EXT_DIR, "shujuku"), exist_ok=True)

        with open(os.path.join(paths.DATA_DIR, "chats", "a", "msg.jsonl"), "wb") as f:
            f.write(b'{"hello":1}\n')
        with open(os.path.join(paths.EXT_DIR, "shujuku", "index.js"), "wb") as f:
            f.write(b"console.log(1)\n")
        with open(os.path.join(paths.DATA_DIR, "chats", "a", "x.jsonl.bak-before-fix"), "wb") as f:
            f.write(b"backup\n")

        # 基线/进度指到临时目录
        cls.orig_baseline = config.BASELINE_FILE
        cls.orig_progress = config.PROGRESS_FILE
        cls.orig_state = config.STATE_DIR
        config.BASELINE_FILE = os.path.join(cls.tmp, "baseline.json")
        config.PROGRESS_FILE = os.path.join(cls.tmp, "progress.json")
        config.STATE_DIR = os.path.join(cls.tmp, "state")
        rollback._reset_runtime_for_tests()
        store.clear_sha_cache()
        rollback.recover()

        Handler.token = "test-token"
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        cls.port = cls.server.socket.getsockname()[1]
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        paths.DATA_DIR, paths.EXT_DIR, paths.CONFIG = cls.orig_data, cls.orig_ext, cls.orig_config
        config.BASELINE_FILE = cls.orig_baseline
        config.PROGRESS_FILE = cls.orig_progress
        config.STATE_DIR = cls.orig_state
        rollback._reset_runtime_for_tests()
        cleanup_temp_dir(cls.tmp)

    def req(self, method, path, body=None, auth=True, extra_headers=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=30)
        headers = {}
        if auth:
            headers["Authorization"] = "Bearer test-token"
        if extra_headers:
            headers.update(extra_headers)
        conn.request(method, path, body=body, headers=headers)
        resp = conn.getresponse()
        data = resp.read()
        conn.close()
        return resp.status, data

    def json_req(self, method, path, payload=None, auth=True, extra_headers=None):
        body = None
        headers = dict(extra_headers or {})
        if payload is not None:
            body = json.dumps(payload).encode("utf-8")
            headers.setdefault("Content-Type", "application/json")
        status, data = self.req(method, path, body=body, auth=auth, extra_headers=headers)
        try:
            parsed = json.loads(data) if data else None
        except ValueError:
            parsed = None
        return status, parsed

    def begin_active(self, attempt_id=None):
        attempt_id = attempt_id or ("sess-" + os.urandom(8).hex())
        status, payload = self.json_req("POST", "/session/begin", {"attemptId": attempt_id})
        self.assertEqual(200, status, payload)
        self.assertEqual("SNAPSHOTTING", payload["phase"])
        deadline = time.time() + 15
        while time.time() < deadline:
            status, st = self.json_req("GET", "/session/status?sessionId=" + urllib.parse.quote(attempt_id))
            self.assertEqual(200, status, st)
            if st["phase"] == "ACTIVE":
                return attempt_id
            self.assertNotEqual("FAILED", st["phase"], st)
            time.sleep(0.02)
        self.fail("会话快照未在限定时间内进入 ACTIVE")

    def put_file(self, key, payload, session_id=None, sha=None):
        headers = {}
        if session_id is not None:
            headers["X-Sync-Session"] = session_id
        if sha is not None:
            headers["X-Content-SHA256"] = sha
        return self.req("PUT", "/file?key=" + urllib.parse.quote(key), body=payload, extra_headers=headers)

    def abort_active(self, session_id):
        status, payload = self.json_req("POST", "/session/abort", {"sessionId": session_id})
        self.assertEqual(200, status, payload)
        return payload


class AuthTest(HttpBase):
    def test_health_requires_no_token(self):
        status, body = self.req("GET", "/health", auth=False)
        self.assertEqual(200, status)
        self.assertTrue(json.loads(body)["ok"])

    def test_manifest_rejects_missing_token(self):
        status, _ = self.req("GET", "/manifest", auth=False)
        self.assertEqual(401, status)

    def test_manifest_rejects_wrong_token(self):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        conn.request("GET", "/manifest", headers={"Authorization": "Bearer nope"})
        self.assertEqual(401, conn.getresponse().status)
        conn.close()


class ManifestTest(HttpBase):
    def test_manifest_lists_files_and_skips_excluded(self):
        status, body = self.req("GET", "/manifest")
        self.assertEqual(200, status)
        keys = [e["key"] for e in json.loads(body)["entries"]]
        self.assertIn("data/chats/a/msg.jsonl", keys)
        self.assertIn("ext/shujuku/index.js", keys)
        self.assertNotIn("data/chats/a/x.jsonl.bak-before-fix", keys, "备份残留不该进清单")

    def test_manifest_entries_have_required_fields(self):
        _, body = self.req("GET", "/manifest")
        entry = json.loads(body)["entries"][0]
        for f in ("key", "size", "mtimeUtc"):
            self.assertIn(f, entry)

    def test_manifest_carries_content_hash(self):
        # 2026-12-14：清单必须带 sha256。两端文件 mtime 天然不同，
        # 只靠 size+mtime 会把刚同步完的文件永远判成有更新，每轮重传 439 MB。
        _, body = self.req("GET", "/manifest")
        entries = json.loads(body)["entries"]
        self.assertTrue(entries, "清单不该为空")
        for e in entries:
            self.assertTrue(e.get("sha256"), f"{e['key']} 缺少内容哈希")

    def test_manifest_hash_matches_file_bytes(self):
        import hashlib
        _, body = self.req("GET", "/manifest")
        for e in json.loads(body)["entries"]:
            if not e["key"].startswith("data/chats/a/msg.jsonl"):
                continue
            expected = hashlib.sha256(b'{"hello":1}\n').hexdigest()
            self.assertEqual(expected, e["sha256"])
            return
        self.fail("样例文件不在清单里")


class FileReadWriteTest(HttpBase):
    def test_get_file_returns_content(self):
        key = urllib.parse.quote("data/chats/a/msg.jsonl")
        status, body = self.req("GET", f"/file?key={key}")
        self.assertEqual(200, status)
        self.assertEqual(b'{"hello":1}\n', body)

    def test_missing_file_404(self):
        key = urllib.parse.quote("data/chats/a/none.jsonl")
        status, _ = self.req("GET", f"/file?key={key}")
        self.assertEqual(404, status)

    def test_put_file_writes_content(self):
        key = urllib.parse.quote("data/chats/a/new.jsonl")
        payload = b"new content\n"
        digest = hashlib.sha256(payload).hexdigest()
        sid = self.begin_active()
        try:
            status, body = self.put_file("data/chats/a/new.jsonl", payload, sid, digest)
            self.assertEqual(200, status, body)
            target = os.path.join(paths.DATA_DIR, "chats", "a", "new.jsonl")
            with open(target, "rb") as f:
                self.assertEqual(payload, f.read())
            # 无会话与错误会话必须被拒
            x_sha = hashlib.sha256(b"x").hexdigest()
            status, _ = self.put_file("data/chats/a/no-session.jsonl", b"x", None, x_sha)
            self.assertEqual(409, status)
            self.assertFalse(os.path.exists(os.path.join(paths.DATA_DIR, "chats", "a", "no-session.jsonl")))
            status, _ = self.put_file("data/chats/a/wrong-session.jsonl", b"x", "wrong-session-id", x_sha)
            self.assertEqual(409, status)
            self.assertFalse(os.path.exists(os.path.join(paths.DATA_DIR, "chats", "a", "wrong-session.jsonl")))
        finally:
            self.abort_active(sid)

    def test_put_file_rejects_sha_mismatch(self):
        sid = self.begin_active()
        try:
            status, _ = self.put_file("data/chats/a/bad.jsonl", b"x", sid, "0" * 64)
        finally:
            self.abort_active(sid)
        self.assertEqual(422, status)
        target = os.path.join(paths.DATA_DIR, "chats", "a", "bad.jsonl")
        self.assertFalse(os.path.exists(target), "校验失败不能落位")

    def test_put_leaves_no_partial_on_failure(self):
        sid = self.begin_active()
        try:
            self.put_file("data/chats/a/bad2.jsonl", b"x", sid, "0" * 64)
        finally:
            self.abort_active(sid)
        partial = os.path.join(paths.DATA_DIR, "chats", "a", "bad2.jsonl.partial")
        self.assertFalse(os.path.exists(partial), "临时文件必须清掉")

    def test_post_file_with_hash_succeeds(self):
        payload = b"posted with hash\n"
        digest = hashlib.sha256(payload).hexdigest()
        target = os.path.join(paths.DATA_DIR, "chats", "a", "posted.jsonl")
        sid = self.begin_active()
        try:
            for method in ("POST", "PUT"):
                body_bytes = payload if method == "POST" else b"put with hash\n"
                header_sha = digest if method == "POST" else hashlib.sha256(body_bytes).hexdigest().upper()
                status, body = self.req(
                    method,
                    "/file?key=" + urllib.parse.quote("data/chats/a/posted.jsonl"),
                    body=body_bytes,
                    extra_headers={"X-Sync-Session": sid, "X-Content-SHA256": header_sha},
                )
                self.assertEqual(200, status, body)
                with open(target, "rb") as f:
                    self.assertEqual(body_bytes, f.read(), method)
        finally:
            self.abort_active(sid)

    def test_put_and_post_reject_missing_or_invalid_sha_header(self):
        key = "data/chats/a/existing.jsonl"
        target = os.path.join(paths.DATA_DIR, "chats", "a", "existing.jsonl")
        old_content = b'{"old":true}\n'
        new_content = b"new content must not land\n"
        with open(target, "wb") as f:
            f.write(old_content)
        sid = self.begin_active()
        try:
            bad_headers = [
                {},
                {"X-Content-SHA256": ""},
                {"X-Content-SHA256": "   "},
                {"X-Content-SHA256": "abc123"},
                {"X-Content-SHA256": "g" * 64},
                {"X-Content-SHA256": "0" * 63},
                {"X-Content-SHA256": "0" * 65},
                {"X-Content-SHA256": " " + "0" * 64 + " x"},
            ]
            for method in ("PUT", "POST"):
                for bad in bad_headers:
                    headers = {"X-Sync-Session": sid}
                    headers.update(bad)
                    status, body = self.req(
                        method,
                        "/file?key=" + urllib.parse.quote(key),
                        body=new_content,
                        extra_headers=headers,
                    )
                    self.assertEqual(400, status, (method, bad, body))
                    with open(target, "rb") as f:
                        self.assertEqual(old_content, f.read(), (method, bad))
                    partials = [
                        n
                        for n in os.listdir(os.path.dirname(target))
                        if n.startswith("." + os.path.basename(target) + ".") and n.endswith(".partial")
                    ]
                    self.assertEqual([], partials, (method, bad))
        finally:
            self.abort_active(sid)
            if os.path.exists(target):
                os.remove(target)

    def test_sha_mismatch_keeps_old_file_and_leaves_no_partial(self):
        key = "data/chats/a/keep-on-mismatch.jsonl"
        target = os.path.join(paths.DATA_DIR, "chats", "a", "keep-on-mismatch.jsonl")
        old_content = b"old content stays\n"
        with open(target, "wb") as f:
            f.write(old_content)
        sid = self.begin_active()
        try:
            for method in ("PUT", "POST"):
                status, _ = self.req(
                    method,
                    "/file?key=" + urllib.parse.quote(key),
                    body=b"tampered\n",
                    extra_headers={"X-Sync-Session": sid, "X-Content-SHA256": "0" * 64},
                )
                self.assertEqual(422, status, method)
                with open(target, "rb") as f:
                    self.assertEqual(old_content, f.read(), method)
                partials = [
                    n
                    for n in os.listdir(os.path.dirname(target))
                    if n.startswith("." + os.path.basename(target) + ".") and n.endswith(".partial")
                ]
                self.assertEqual([], partials, method)
        finally:
            self.abort_active(sid)
            if os.path.exists(target):
                os.remove(target)

    def test_excluded_key_rejected_on_write(self):
        key = urllib.parse.quote("data/chats/a/y.jsonl.bak")
        status, _ = self.req("PUT", f"/file?key={key}", body=b"x")
        self.assertEqual(400, status)


class PathEscapeTest(HttpBase):
    def test_traversal_rejected(self):
        for bad in (
            "data/../../etc/passwd",
            "data/chats/../../../../etc/passwd",
            "ext/../data/default-user/chats/a/msg.jsonl",
        ):
            key = urllib.parse.quote(bad)
            status, _ = self.req("GET", f"/file?key={key}")
            self.assertEqual(404 if status != 400 else 400, status,
                             f"{bad} 必须被拒")

    def test_out_of_scope_key_rejected(self):
        for bad in ("/etc/passwd", "other/x", "data", ""):
            key = urllib.parse.quote(bad)
            status, _ = self.req("GET", f"/file?key={key}")
            self.assertIn(status, (400, 404), bad)


class StateTest(HttpBase):
    def test_baseline_round_trip(self):
        payload = json.dumps({"entries": {"data/a": {"key": "data/a", "size": 1, "mtimeUtc": 2}}}).encode()
        status, _ = self.req("POST", "/baseline", body=payload)
        self.assertEqual(200, status)
        status, body = self.req("GET", "/baseline")
        self.assertEqual(200, status)
        self.assertEqual("data/a", json.loads(body)["baseline"]["entries"]["data/a"]["key"])

    def test_progress_round_trip(self):
        payload = json.dumps({"history": [], "custom": 1}).encode()
        status, _ = self.req("POST", "/progress", body=payload)
        self.assertEqual(200, status)
        _, body = self.req("GET", "/progress")
        self.assertEqual(1, json.loads(body)["progress"]["custom"])


if __name__ == "__main__":
    unittest.main()
