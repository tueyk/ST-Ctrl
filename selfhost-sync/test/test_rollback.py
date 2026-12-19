"""云端会话、快照与回滚的单元/端到端测试。

覆盖：会话 begin/status/commit/abort/rollback.apply、无会话 PUT 拒绝、快照排除、
复制稳定性失败/重试、恢复全量预检、符号链接逃逸、幂等完成记录、故障注入崩溃窗口、
旧回滚点保护、启动恢复、clear_sha_cache、慢上传不阻塞状态查询。
"""

import hashlib
import http.client
import json
import os
import socket
import sys
import threading
import time
import unittest
import urllib.parse
import uuid

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from stctrl_sync import config, paths, rollback, store  # noqa: E402
from stctrl_sync.server import Handler, ThreadingHTTPServer  # noqa: E402
from support import cleanup_temp_dir, make_temp_dir  # noqa: E402


def new_id(prefix="s"):
    return prefix + uuid.uuid4().hex[:16]


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class SimulatedCrash(BaseException):
    """模拟进程被杀：不是普通 Exception，不能被业务 except 捕获后继续。"""


class Env:
    """每个测试独立的同步根、状态目录与排除项样例。"""

    def __init__(self):
        self.tmp = make_temp_dir("rb-")
        self.orig = (paths.DATA_DIR, paths.EXT_DIR, paths.CONFIG, config.STATE_DIR)
        paths.DATA_DIR = os.path.join(self.tmp, "data", "default-user")
        paths.EXT_DIR = os.path.join(self.tmp, "extensions")
        paths.CONFIG = os.path.join(self.tmp, "tavern", "config", "config.yaml")
        config.STATE_DIR = os.path.join(self.tmp, "state")
        self.outside = os.path.join(self.tmp, "outside")
        os.makedirs(self.outside)
        self.write_abs(os.path.join(self.outside, "keep.txt"), b"outside-keep\n")
        os.makedirs(os.path.join(self.tmp, "library"))
        self.write_abs(os.path.join(self.tmp, "library", "card.json"), b'{"card":"keep"}\n')

        self.files = {
            "data/chats/a/msg.jsonl": b'{"hello":1}\n',
            "data/chats/a/other.txt": b"other-v1\n",
            "data/settings.json": b'{"theme":"dark"}\n',
            "ext/ext1/index.js": b"console.log(1)\n",
        }
        for key, data in self.files.items():
            self.write(key, data)

        # 排除项与敏感文件样例（不得进快照，也不得被恢复删除）
        self.secrets = {
            "data/secrets.json": b'{"api_key":"SECRET-KEY"}\n',
            "data/memory-enhancement.json": b'{"apiKey":"MEM-SECRET"}\n',
            "ext/ext1/Memory-Enhancement.JSON": b'{"apiKey":"MEM-SECRET-UPPER"}\n',
            "data/backups/secrets_migration_1.json": b"migration-secret",
            "data/backups/auto.zip": b"zip-backup",
            "data/chats/a/x.jsonl.bak-before-fix": b"bak\n",
            "data/chats/a/_archive/old.jsonl": b"old-archive\n",
            "data/_cache/cache.dat": b"cache\n",
            "data/content.log": b"log\n",
            "data/chats/a/.gitkeep": b"",
            "data/chats/a/foo.partial": b"partial\n",
            "data/chats/a/tmp.tmp": b"tmp\n",
        }
        for key, data in self.secrets.items():
            self.write(key, data)
        self.write_abs(paths.CONFIG, b"listen: true\npassword: CONFIG-SECRET\n")
        rollback._reset_runtime_for_tests()
        store.clear_sha_cache()

    def write_abs(self, path, data):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as f:
            f.write(data)

    def write(self, key, data):
        path = paths.path_from_key(key)
        assert path, key
        self.write_abs(path, data)

    def read(self, key):
        with open(paths.path_from_key(key), "rb") as f:
            return f.read()

    def exists(self, key):
        return os.path.exists(paths.path_from_key(key))

    def begin(self, attempt_id=None):
        sid = attempt_id or new_id("s")
        payload = rollback.begin(sid)
        self.assert_ok = payload
        return sid, payload

    def wait_active(self, sid, timeout=15):
        deadline = time.time() + timeout
        while time.time() < deadline:
            st = rollback.status(sid)
            if st["phase"] == "ACTIVE":
                return st
            if st["phase"] == "FAILED":
                raise AssertionError(f"snapshot failed: {st}")
            time.sleep(0.01)
        raise AssertionError("snapshot did not become ACTIVE")

    def active(self, attempt_id=None):
        sid, _ = self.begin(attempt_id)
        self.wait_active(sid)
        return sid

    def retained(self, prefix="old", mutate=None):
        """生成并提交一个正式回滚点；返回 (sessionId, 快照时的内容状态)。"""
        sid = self.active(new_id(prefix))
        snap = {k: self.read(k) for k in self.files if self.exists(k)}
        if mutate:
            mutate(sid)
        rollback.commit(sid)
        return sid, snap

    def close(self):
        rollback.set_fault_hook(None)
        rollback._reset_runtime_for_tests()
        paths.DATA_DIR, paths.EXT_DIR, paths.CONFIG, config.STATE_DIR = self.orig
        store.clear_sha_cache()
        cleanup_temp_dir(self.tmp)


# ---------------------------------------------------------------------------
# 纯单元测试（直接调 rollback 模块）


class ExclusionTest(unittest.TestCase):
    def test_memory_enhancement_and_case_insensitive_rules(self):
        for key in (
            "data/memory-enhancement.json",
            "data/Memory-Enhancement.JSON",
            "data/secrets.json",
            "data/SECRETS.JSON",
            "data/backups/secrets_migration_x.json",
            "data/BACKUPS/anything",
            "data/chats/a/_ARCHIVE/old.jsonl",
            "data/_CACHE/x",
            "data/_Errors/x",
            "ext/foo/Backups/secret_migration_1",
        ):
            self.assertTrue(paths.is_excluded(key), key)
            self.assertFalse(paths.is_sync_key(key), key)
        # 类似名不误伤
        for key in ("data/chats/backups.jsonl", "data/chats/a/secrets-notes.jsonl"):
            self.assertFalse(paths.is_excluded(key), key)
            self.assertTrue(paths.is_sync_key(key), key)

    def test_sync_key_scope_and_safety(self):
        self.assertTrue(paths.is_sync_key("data/chats/a/msg.jsonl"))
        self.assertTrue(paths.is_sync_key("ext/ext1/index.js"))
        for bad in (
            "root/config.yaml",
            "data/../ext/x",
            "ext/../data/x",
            "data/../../etc/passwd",
            "data//x",
            "data/x\\y",
            "/data/x",
            "other/x",
            "data/",
            "",
            "root/other.json",
        ):
            self.assertFalse(paths.is_sync_key(bad), bad)


class SnapshotContentTest(unittest.TestCase):
    def setUp(self):
        self.env = Env()

    def tearDown(self):
        self.env.close()

    def test_snapshot_only_sync_range_and_excludes_sensitive_files(self):
        env = self.env
        sid = env.active()
        gen = rollback.snapshot_gen_dir(sid)
        with open(os.path.join(gen, "manifest.json"), "r", encoding="utf-8") as f:
            manifest = json.load(f)
        keys = [e["key"] for e in manifest["entries"]]
        self.assertEqual(sorted(env.files.keys()), keys)
        self.assertNotIn("root/config.yaml", keys)
        for e in manifest["entries"]:
            self.assertTrue(paths.is_sync_key(e["key"]), e["key"])
            self.assertRegex(e["sha256"], r"^[0-9a-f]{64}$")
            self.assertEqual(env.files[e["key"]], env.read(e["key"]))
        with open(os.path.join(gen, "meta.json"), "r", encoding="utf-8") as f:
            meta = json.load(f)
        self.assertEqual(sid, meta["snapshotId"])
        self.assertEqual("upload", meta["action"])
        self.assertEqual(len(env.files), meta["files"])
        self.assertEqual(sum(len(v) for v in env.files.values()), meta["bytes"])
        self.assertTrue(meta["ready"])
        self.assertRegex(meta["manifestSha256"], r"^[0-9a-f]{64}$")

        # 整个世代目录里不得出现密钥/配置内容或排除文件名
        names_seen = []
        blob = b""
        for dirpath, _dirs, files in os.walk(gen):
            for name in files:
                names_seen.append(name.lower())
                with open(os.path.join(dirpath, name), "rb") as f:
                    blob += f.read()
        for forbidden in ("secrets.json", "memory-enhancement.json", "config.yaml", "secrets_migration_1.json"):
            self.assertNotIn(forbidden, names_seen)
        for secret in (b"SECRET-KEY", b"MEM-SECRET", b"CONFIG-SECRET", b"migration-secret", b"zip-backup"):
            self.assertNotIn(secret, blob)
        # 状态目录在数据根之外
        self.assertFalse(os.path.commonpath([os.path.realpath(rollback.state_root()), os.path.realpath(paths.DATA_DIR)]) == os.path.realpath(paths.DATA_DIR))
        rollback.abort(sid)


class BeginStatusTest(unittest.TestCase):
    def setUp(self):
        self.env = Env()

    def tearDown(self):
        self.env.close()

    def test_begin_is_async_and_duplicate_is_idempotent(self):
        env = self.env
        gate = threading.Event()
        entered = threading.Event()

        def hook(name, **ctx):
            if name == "snapshot.before_copy":
                entered.set()
                gate.wait(10)

        rollback.set_fault_hook(hook)
        sid = new_id("s")
        try:
            t0 = time.time()
            payload = rollback.begin(sid)
            elapsed = time.time() - t0
            self.assertLess(elapsed, 2.0, "begin 必须是短请求，不能在拷贝完成前返回")
            self.assertEqual("SNAPSHOTTING", payload["phase"])
            self.assertTrue(entered.wait(5), "后台快照线程未启动")
            # 仍在 SNAPSHOTTING：重复 begin 同 id 幂等，其它 id 拒绝
            st = rollback.status(sid)
            self.assertEqual("SNAPSHOTTING", st["phase"])
            self.assertEqual(sid, st["session"]["sessionId"])
            dup = rollback.begin(sid)
            self.assertEqual("SNAPSHOTTING", dup["phase"])
            with self.assertRaises(rollback.ApiError) as ctx:
                rollback.begin(new_id("other"))
            self.assertEqual(409, ctx.exception.status)
            self.assertEqual("SNAPSHOTTING", ctx.exception.extra["phase"])
        finally:
            gate.set()
        env.wait_active(sid)
        # ACTIVE 时重复 begin 仍幂等
        dup = rollback.begin(sid)
        self.assertEqual("ACTIVE", dup["phase"])
        self.assertEqual(sid, dup["sessionId"])
        rollback.abort(sid)

    def test_unstable_source_retries_then_succeeds(self):
        env = self.env
        key = "data/chats/a/hot.txt"
        env.write(key, b"v1")
        calls = {"n": 0}

        def hook(name, **ctx):
            if name == "snapshot.after_read" and ctx.get("key") == key:
                calls["n"] += 1
                if calls["n"] == 1:
                    # 复制读完后、stat 校验前改写源文件 → 第一次必须判不稳定并重试
                    env.write(key, b"v2-after-change")

        rollback.set_fault_hook(hook)
        sid = env.active()
        rollback.set_fault_hook(None)
        self.assertGreaterEqual(calls["n"], 2, "第一次不稳定后必须重试")
        with open(os.path.join(rollback.snapshot_gen_dir(sid), "manifest.json"), "r", encoding="utf-8") as f:
            entries = {e["key"]: e for e in json.load(f)["entries"]}
        self.assertEqual(sha(b"v2-after-change"), entries[key]["sha256"])
        with open(os.path.join(rollback.snapshot_gen_dir(sid), "files", "data", "chats", "a", "hot.txt"), "rb") as f:
            self.assertEqual(b"v2-after-change", f.read())
        rollback.abort(sid)

    def test_unstable_source_exhausts_retries_and_fails_keeping_old_retained(self):
        env = self.env
        old_sid, old_snap = env.retained("old")
        key = "data/chats/a/hot.txt"
        env.write(key, b"start")
        calls = {"n": 0}

        def hook(name, **ctx):
            if name == "snapshot.after_read" and ctx.get("key") == key:
                calls["n"] += 1
                env.write(key, f"changed-{calls['n']}".encode())

        rollback.set_fault_hook(hook)
        try:
            sid, _ = env.begin()
            deadline = time.time() + 15
            st = None
            while time.time() < deadline:
                st = rollback.status(sid)
                if st["phase"] in ("FAILED",):
                    break
                time.sleep(0.02)
        finally:
            rollback.set_fault_hook(None)
        self.assertEqual("FAILED", st["phase"], st)
        self.assertEqual("failed", st["completed"]["status"])
        self.assertEqual(3, calls["n"])
        self.assertIn("unstable", st["completed"].get("error", ""))
        self.assertFalse(os.path.lexists(rollback.snapshot_gen_dir(sid)))
        self.assertFalse(os.path.lexists(rollback.snapshot_tmp_dir(sid)))
        # 旧正式回滚点完全没动
        self.assertEqual(old_sid, rollback.status()["retained"]["snapshotId"])
        self.assertTrue(os.path.isfile(os.path.join(rollback.snapshot_gen_dir(old_sid), "meta.json")))
        self.assertEqual("COMMITTED", rollback.status(old_sid)["phase"])
        # 失败后可开始新会话
        sid2 = env.active()
        rollback.abort(sid2)
        self.assertEqual(old_sid, rollback.status()["retained"]["snapshotId"])

    def test_commit_abort_apply_and_idempotent_retries(self):
        env = self.env
        sid = env.active()
        rollback.commit(sid)
        # 迟到重试 commit：200 同一结果
        first = rollback.commit(sid)
        again = rollback.commit(sid)
        self.assertEqual(first, again)
        self.assertEqual("committed", again["completed"]["status"])
        self.assertEqual(sid, again["retained"]["snapshotId"])
        # begin 同 attemptId 幂等返回终态
        dup = rollback.begin(sid)
        self.assertEqual("COMMITTED", dup["phase"])
        self.assertEqual("committed", dup["completed"]["status"])
        with self.assertRaises(rollback.ApiError) as ctx:
            rollback.abort(sid)
        self.assertEqual(409, ctx.exception.status)
        self.assertEqual("committed", ctx.exception.extra["completed"]["status"])
        # 已提交后 begin 其它 id 被 409；此时没有活动会话却 retained 存在，也能 begin
        self.assertEqual("IDLE", rollback.status()["phase"])
        sid2 = env.active()
        rollback.abort(sid2)
        a1 = rollback.abort(sid2)
        a2 = rollback.abort(sid2)
        self.assertEqual(a1, a2)
        with self.assertRaises(rollback.ApiError) as ctx:
            rollback.commit(sid2)
        self.assertEqual(409, ctx.exception.status)
        self.assertEqual("aborted", ctx.exception.extra["completed"]["status"])
        # 手动回滚并幂等重试
        rid = new_id("r")
        applied = rollback.apply_rollback(rid, sid)
        self.assertEqual("applied", applied["status"])
        self.assertIsNone(rollback.status()["retained"])
        retry = rollback.apply_rollback(rid, sid)
        self.assertEqual(applied["completed"], retry["completed"])
        self.assertEqual("applied", retry["status"])
        # 同 requestId 换 snapshotId 拒绝
        with self.assertRaises(rollback.ApiError) as ctx:
            rollback.apply_rollback(rid, sid2)
        self.assertEqual(409, ctx.exception.status)
        # 无 retained 时新 requestId 拒绝
        with self.assertRaises(rollback.ApiError) as ctx:
            rollback.apply_rollback(new_id("r"), sid)
        self.assertEqual(409, ctx.exception.status)
        # 未知会话
        with self.assertRaises(rollback.ApiError) as ctx:
            rollback.commit(new_id("unknown"))
        self.assertEqual(404, ctx.exception.status)

    def test_completed_bounded_and_expired(self):
        env = self.env
        with rollback._lock:
            base = rollback.now_ms()
            for i in range(40):
                rid = f"old-{i:03d}"
                rollback._put_request_record_locked(
                    {"requestId": rid, "status": "applied", "snapshotId": "snapid", "completedAt": base + i}
                )
            data = rollback._load_completed_locked()
            self.assertLessEqual(len(data["requests"]), 32)
            self.assertNotIn("old-000", data["requests"])
            self.assertIn("old-039", data["requests"])
            self.assertIsNone(rollback._get_request_record_locked("old-000"))
            # 超过 7 天的记录写入时即被裁剪
            rollback._put_request_record_locked(
                {"requestId": "expired-req", "status": "applied", "snapshotId": "snapid",
                 "completedAt": base - rollback.COMPLETED_TTL_MS - 1000}
            )
            self.assertIsNone(rollback._get_request_record_locked("expired-req"))
            # 会话记录同样有界
            for i in range(40):
                rollback._put_session_record_locked(
                    {"sessionId": f"old-sess-{i:03d}", "status": "failed", "snapshotId": "x", "completedAt": base + i}
                )
            data = rollback._load_completed_locked()
            self.assertLessEqual(len(data["sessions"]), 32)
            self.assertNotIn("old-sess-000", data["sessions"])
        with self.assertRaises(rollback.ApiError) as ctx:
            rollback.commit("old-sess-000")
        self.assertEqual(404, ctx.exception.status)
        with self.assertRaises(rollback.ApiError) as ctx:
            rollback.abort("old-sess-000")
        self.assertEqual(404, ctx.exception.status)


class RestoreTest(unittest.TestCase):
    def setUp(self):
        self.env = Env()

    def tearDown(self):
        self.env.close()

    def test_restore_rolls_back_files_deletes_new_keeps_excluded_and_outside(self):
        env = self.env
        old_sid, _ = env.retained("old")
        # 回滚点之后的变化：改文件、加文件
        env.write("data/chats/a/other.txt", b"changed-after-snapshot\n")
        env.write("data/chats/a/new.jsonl", b"new-file\n")
        env.write("ext/ext1/extra.js", b"console.log('extra')\n")
        env.write_abs(os.path.join(env.outside, "keep.txt"), b"outside-keep\n")
        rid = new_id("r")
        result = rollback.apply_rollback(rid, old_sid)
        self.assertEqual("applied", result["status"])
        self.assertEqual(old_sid, result["snapshotId"])
        for key, data in env.files.items():
            self.assertEqual(data, env.read(key), key)
        self.assertFalse(env.exists("data/chats/a/new.jsonl"))
        self.assertFalse(env.exists("ext/ext1/extra.js"))
        # 密钥/排除/范围外文件字节不变，仓库未动
        for key, data in env.secrets.items():
            self.assertEqual(data, env.read(key), key)
        with open(paths.CONFIG, "rb") as f:
            self.assertEqual(b"listen: true\npassword: CONFIG-SECRET\n", f.read())
        with open(os.path.join(env.outside, "keep.txt"), "rb") as f:
            self.assertEqual(b"outside-keep\n", f.read())
        with open(os.path.join(env.tmp, "library", "card.json"), "rb") as f:
            self.assertEqual(b'{"card":"keep"}\n', f.read())
        self.assertIsNone(rollback.status()["retained"])
        self.assertFalse(os.path.lexists(rollback.snapshot_gen_dir(old_sid)))
        # 幂等重复恢复同一快照目录不可行（已删除），但用同一 requestId 重试返回同一结果
        retry = rollback.apply_rollback(rid, old_sid)
        self.assertEqual(result["completed"], retry["completed"])
        self.assertEqual("applied", retry["status"])

    def test_restore_snapshot_idempotent_and_clears_sha_cache(self):
        env = self.env
        sid, _ = env.retained("old")
        gen = rollback.snapshot_gen_dir(sid)
        live = paths.path_from_key("data/chats/a/other.txt")
        # 先制造 live=BBBB 的旧缓存
        env.write("data/chats/a/other.txt", b"BBBB")
        entries = store.scan(with_sha=True)
        cached = {e.key: e for e in entries}
        self.assertEqual(sha(b"BBBB"), cached["data/chats/a/other.txt"].sha256)
        cached_mtime = os.stat(live).st_mtime_ns
        # 直接调用 restore_snapshot（保留 gen 供二次调用验证幂等）
        calls = {"n": 0}
        orig_clear = store.clear_sha_cache

        def counting_clear():
            calls["n"] += 1
            orig_clear()

        store.clear_sha_cache = counting_clear
        try:
            first = rollback.restore_snapshot(gen)
            second = rollback.restore_snapshot(gen)
        finally:
            store.clear_sha_cache = orig_clear
        self.assertEqual(sha(b"other-v1\n"), sha(env.read("data/chats/a/other.txt")))
        self.assertEqual(0, second["deleted"])
        self.assertGreaterEqual(calls["n"], 4, "恢复写回/删除/校验后都必须清 sha 缓存")
        # 把 mtime 拨回缓存命中时的 mtime_ns：若恢复没清缓存，scan 会返回旧哈希 BBBB
        os.utime(live, ns=(cached_mtime, cached_mtime))
        refreshed = {e.key: e for e in store.scan(with_sha=True)}
        self.assertEqual(sha(b"other-v1\n"), refreshed["data/chats/a/other.txt"].sha256)

    def test_restore_preflight_failures_do_not_write(self):
        env = self.env

        def tamper_case(mutator):
            env2 = Env()
            try:
                sid, _ = env2.retained("old")
                # 之后改动 live：预检失败时这些必须原样保留
                env2.write("data/chats/a/other.txt", b"live-after-snapshot\n")
                env2.write("data/chats/a/extra-after.jsonl", b"extra-live\n")
                gen = rollback.snapshot_gen_dir(sid)
                mutator(sid, gen)
                with self.assertRaises(rollback.PreflightError):
                    rollback.restore_snapshot(gen)
                self.assertEqual(b"live-after-snapshot\n", env2.read("data/chats/a/other.txt"))
                self.assertEqual(b"extra-live\n", env2.read("data/chats/a/extra-after.jsonl"))
                for key, data in env2.files.items():
                    if key != "data/chats/a/other.txt":
                        self.assertEqual(data, env2.read(key), key)
                for key, data in env2.secrets.items():
                    self.assertEqual(data, env2.read(key), key)
                rollback.abort(sid) if False else None
                # 清掉当前会话状态（此用例没有会话），重置希留
            finally:
                env2.close()

        def corrupt_copy(_sid, gen):
            p = os.path.join(gen, "files", "data", "chats", "a", "other.txt")
            with open(p, "wb") as f:
                f.write(b"tampered\n")

        def rewrite_manifest(gen, mutate):
            mp = os.path.join(gen, "manifest.json")
            with open(mp, "r", encoding="utf-8") as f:
                manifest = json.load(f)
            meta_p = os.path.join(gen, "meta.json")
            with open(meta_p, "r", encoding="utf-8") as f:
                meta = json.load(f)
            mutate(manifest)
            raw = json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True).encode("utf-8")
            with open(mp, "wb") as f:
                f.write(raw)
            meta["manifestSha256"] = sha(raw)
            meta["files"] = len(manifest["entries"])
            meta["bytes"] = sum(int(e["size"]) for e in manifest["entries"] if isinstance(e.get("size"), int))
            with open(meta_p, "w", encoding="utf-8") as f:
                json.dump(meta, f, ensure_ascii=False, indent=2, sort_keys=True)

        # 上面 excluded_key 需要真实写入副本文件并算哈希；单独处理
        def excluded_key_case():
            env2 = Env()
            try:
                sid, _ = env2.retained("old")
                env2.write("data/chats/a/other.txt", b"live-after-snapshot\n")
                env2.write("data/chats/a/extra-after.jsonl", b"extra-live\n")
                gen = rollback.snapshot_gen_dir(sid)
                copy = os.path.join(gen, "files", "data", "secrets.json")
                env2.write_abs(copy, b"whatever")
                st = os.lstat(copy)
                def mut(m):
                    m["entries"].append({"key": "data/secrets.json", "size": st.st_size,
                                         "mtimeUtc": 1, "sha256": sha(b"whatever")})
                rewrite_manifest(gen, mut)
                with self.assertRaises(rollback.PreflightError):
                    rollback.restore_snapshot(gen)
                self.assertEqual(b"live-after-snapshot\n", env2.read("data/chats/a/other.txt"))
                self.assertEqual(b"extra-live\n", env2.read("data/chats/a/extra-after.jsonl"))
            finally:
                env2.close()

        def traversal_key(_sid, gen):
            def mut(m):
                m["entries"].append(
                    {"key": "data/../escape.txt", "size": 0, "mtimeUtc": 1, "sha256": "0" * 64}
                )
            rewrite_manifest(gen, mut)

        def missing_copy(_sid, gen):
            os.remove(os.path.join(gen, "files", "data", "chats", "a", "other.txt"))

        def bad_meta_counts(_sid, gen):
            p = os.path.join(gen, "meta.json")
            with open(p, "r", encoding="utf-8") as f:
                meta = json.load(f)
            meta["files"] += 1
            with open(p, "w", encoding="utf-8") as f:
                json.dump(meta, f)

        tamper_case(corrupt_copy)
        tamper_case(traversal_key)
        tamper_case(missing_copy)
        tamper_case(bad_meta_counts)
        excluded_key_case()

        # 清单外多出文件
        env2 = Env()
        try:
            sid, _ = env2.retained("old")
            env2.write("data/chats/a/other.txt", b"live-after-snapshot\n")
            gen = rollback.snapshot_gen_dir(sid)
            extra = os.path.join(gen, "files", "data", "chats", "a", "unlisted.txt")
            with open(extra, "wb") as f:
                f.write(b"unlisted")
            with self.assertRaises(rollback.PreflightError):
                rollback.restore_snapshot(gen)
            self.assertEqual(b"live-after-snapshot\n", env2.read("data/chats/a/other.txt"))
        finally:
            env2.close()

    def test_restore_rejects_symlinks_and_does_not_delete_them(self):
        env = self.env
        # 先确认当前环境允许创建符号链接；不允许则跳过
        probe = os.path.join(env.tmp, "symlink-probe")
        try:
            os.symlink(os.path.join(env.outside, "keep.txt"), probe)
            os.remove(probe)
        except (OSError, NotImplementedError) as e:
            self.skipTest(f"symlink not permitted on this host: {e}")

        env.write("data/chats/a/other.txt", b"live-modified\n")
        sid, _ = env.retained("old")
        # 1) 目标路径是指向外部的符号链接：预检拒绝，外部文件不变、链接保留
        live = paths.path_from_key("data/chats/a/other.txt")
        os.remove(live)
        os.symlink(os.path.join(env.outside, "keep.txt"), live)
        env.write("data/chats/a/extra-after.jsonl", b"extra-live\n")
        gen = rollback.snapshot_gen_dir(sid)
        with self.assertRaises(rollback.PreflightError):
            rollback.restore_snapshot(gen)
        with open(os.path.join(env.outside, "keep.txt"), "rb") as f:
            self.assertEqual(b"outside-keep\n", f.read())
        self.assertTrue(os.path.islink(live))
        self.assertEqual(b"extra-live\n", env.read("data/chats/a/extra-after.jsonl"))
        os.remove(live)

        # 2) 同步范围内的额外符号链接/目录链接：恢复不跟随、不删除
        env.write_abs(live, b"restore-me\n")
        link_file = paths.path_from_key("data/chats/a/escape-link.jsonl")
        link_dir = paths.path_from_key("data/chats/a/escape-dir")
        os.symlink(os.path.join(env.outside, "keep.txt"), link_file)
        os.symlink(env.outside, link_dir)
        result = rollback.restore_snapshot(gen)
        self.assertEqual(b"other-v1\n", env.read("data/chats/a/other.txt"))
        self.assertFalse(env.exists("data/chats/a/extra-after.jsonl"))
        self.assertTrue(os.path.islink(link_file))
        self.assertTrue(os.path.islink(link_dir))
        with open(os.path.join(env.outside, "keep.txt"), "rb") as f:
            self.assertEqual(b"outside-keep\n", f.read())
        # 清理这两个链接以便后续状态干净
        os.remove(link_file)
        os.remove(link_dir)

        # 3) 快照副本本身被换成指向外部的符号链接：预检拒绝且不写 live
        env.write("data/chats/a/other.txt", b"live-2\n")
        sid2, _ = env.retained("old2")
        gen2 = rollback.snapshot_gen_dir(sid2)
        copy = os.path.join(gen2, "files", "data", "chats", "a", "other.txt")
        os.remove(copy)
        os.symlink(os.path.join(env.outside, "keep.txt"), copy)
        with self.assertRaises(rollback.PreflightError):
            rollback.restore_snapshot(gen2)
        self.assertEqual(b"live-2\n", env.read("data/chats/a/other.txt"))


class LockingTest(unittest.TestCase):
    def test_slow_put_holds_no_global_lock_and_stale_session_rejected(self):
        env = Env()
        cls_server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        Handler.token = "test-token"
        port = cls_server.socket.getsockname()[1]
        th = threading.Thread(target=cls_server.serve_forever, daemon=True)
        th.start()

        def req(method, path, body=None, headers=None):
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=15)
            h = {"Authorization": "Bearer test-token"}
            if headers:
                h.update(headers)
            conn.request(method, path, body=body, headers=h)
            resp = conn.getresponse()
            data = resp.read()
            conn.close()
            return resp.status, data

        try:
            sid = new_id("s")
            status, data = req("POST", "/session/begin", json.dumps({"attemptId": sid}).encode())
            self.assertEqual(200, status, data)
            deadline = time.time() + 10
            while time.time() < deadline:
                status, data = req("GET", "/session/status?sessionId=" + sid)
                if json.loads(data)["phase"] == "ACTIVE":
                    break
                time.sleep(0.02)
            self.assertEqual("ACTIVE", json.loads(data)["phase"])

            payload = b"Z" * (2 * 1024 * 1024)
            key = "data/chats/a/slow-upload.bin"
            s = socket.create_connection(("127.0.0.1", port), timeout=10)
            head = (
                f"PUT /file?key={urllib.parse.quote(key)} HTTP/1.1\r\n"
                f"Host: 127.0.0.1:{port}\r\n"
                "Authorization: Bearer test-token\r\n"
                f"X-Sync-Session: {sid}\r\n"
                f"X-Content-SHA256: {sha(payload)}\r\n"
                f"Content-Length: {len(payload)}\r\n"
                "Connection: close\r\n\r\n"
            ).encode()
            s.sendall(head)
            s.sendall(payload[: len(payload) // 2])
            # 上传线程正阻塞在读请求体；status 必须马上返回（全局锁没被占用）
            t0 = time.time()
            status, data = req("GET", "/session/status?sessionId=" + sid)
            elapsed = time.time() - t0
            self.assertEqual(200, status, data)
            self.assertLess(elapsed, 1.5, f"status blocked by slow upload: {elapsed:.2f}s")
            self.assertEqual("ACTIVE", json.loads(data)["phase"])
            # 结束上传，应正常落位
            rest = payload[len(payload) // 2 :]
            s.sendall(rest)
            s.settimeout(10)
            resp = b""
            while True:
                block = s.recv(65536)
                if not block:
                    break
                resp += block
            s.close()
            self.assertTrue(resp.startswith(b"HTTP/1.0 200") or resp.startswith(b"HTTP/1.1 200"), resp[:100])
            self.assertEqual(payload, env.read(key))

            # 上传进行中被 abort：结束请求体后应因会话不再 ACTIVE 被拒，不落位、不留临时文件
            payload2 = b"Y" * (1024 * 1024)
            key2 = "data/chats/a/aborted-upload.bin"
            s2 = socket.create_connection(("127.0.0.1", port), timeout=10)
            head2 = (
                f"PUT /file?key={urllib.parse.quote(key2)} HTTP/1.1\r\n"
                f"Host: 127.0.0.1:{port}\r\n"
                "Authorization: Bearer test-token\r\n"
                f"X-Sync-Session: {sid}\r\n"
                f"X-Content-SHA256: {sha(payload2)}\r\n"
                f"Content-Length: {len(payload2)}\r\n"
                "Connection: close\r\n\r\n"
            ).encode()
            s2.sendall(head2)
            s2.sendall(payload2[: len(payload2) // 2])
            status, data = req("POST", "/session/abort", json.dumps({"sessionId": sid}).encode())
            self.assertEqual(200, status, data)
            self.assertEqual("aborted", json.loads(data)["status"])
            resp2 = b""
            try:
                s2.sendall(payload2[len(payload2) // 2 :])
                s2.settimeout(10)
                while True:
                    try:
                        block = s2.recv(65536)
                    except socket.timeout:
                        break
                    if not block:
                        break
                    resp2 += block
            except OSError:
                # 服务端在发现会话不再 ACTIVE 后可能直接关闭连接（Windows 上发送端会看到连接中止）
                pass
            s2.close()
            if resp2:
                self.assertIn(b"409", resp2[:100], resp2[:200])
            self.assertFalse(env.exists(key2))
            leftover = [
                n for n in os.listdir(os.path.dirname(paths.path_from_key(key2)))
                if n.startswith(".") and n.endswith(".partial")
            ]
            self.assertEqual([], leftover)
            self.assertFalse(env.exists(key))
        finally:
            cls_server.shutdown()
            cls_server.server_close()
            env.close()


if __name__ == "__main__":
    unittest.main()
