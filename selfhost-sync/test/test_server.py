"""HTTP 层的端到端测试。

在本机起一个真实的 HTTP 服务（回环、随机端口），用 urllib 打过去。
覆盖：鉴权、清单、文件读写、路径逃逸拦截、哈希校验、基线读写。
"""

import http.client
import json
import os
import shutil
import sys
import tempfile
import threading
import unittest
import urllib.parse

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from stctrl_sync import config, paths, store  # noqa: E402
from stctrl_sync.server import Handler, ThreadingHTTPServer  # noqa: E402


class HttpBase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="stctrl-sync-test-")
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
        config.BASELINE_FILE = os.path.join(cls.tmp, "baseline.json")
        config.PROGRESS_FILE = os.path.join(cls.tmp, "progress.json")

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
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def req(self, method, path, body=None, auth=True, extra_headers=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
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
        import hashlib
        digest = hashlib.sha256(payload).hexdigest()
        status, body = self.req(
            "PUT", f"/file?key={key}", body=payload,
            extra_headers={"X-Content-SHA256": digest},
        )
        self.assertEqual(200, status, body)
        target = os.path.join(paths.DATA_DIR, "chats", "a", "new.jsonl")
        with open(target, "rb") as f:
            self.assertEqual(payload, f.read())

    def test_put_file_rejects_sha_mismatch(self):
        key = urllib.parse.quote("data/chats/a/bad.jsonl")
        status, _ = self.req(
            "PUT", f"/file?key={key}", body=b"x",
            extra_headers={"X-Content-SHA256": "0" * 64},
        )
        self.assertEqual(422, status)
        target = os.path.join(paths.DATA_DIR, "chats", "a", "bad.jsonl")
        self.assertFalse(os.path.exists(target), "校验失败不能落位")

    def test_put_leaves_no_partial_on_failure(self):
        key = urllib.parse.quote("data/chats/a/bad2.jsonl")
        self.req("PUT", f"/file?key={key}", body=b"x",
                 extra_headers={"X-Content-SHA256": "0" * 64})
        partial = os.path.join(paths.DATA_DIR, "chats", "a", "bad2.jsonl.partial")
        self.assertFalse(os.path.exists(partial), "临时文件必须清掉")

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
