"""崩溃窗口、故障注入、启动恢复与 HTTP 会话契约测试。"""

import http.client
import hashlib
import json
import os
import sys
import threading
import time
import unittest
import urllib.parse

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from stctrl_sync import config, paths, rollback, store  # noqa: E402
from stctrl_sync.server import Handler, ThreadingHTTPServer  # noqa: E402
from test_rollback import Env, SimulatedCrash, new_id  # noqa: E402


def read_current():
    with open(rollback._current_path(), "r", encoding="utf-8") as f:
        return json.load(f)["snapshotId"]


def read_journal():
    with open(rollback._journal_path(), "r", encoding="utf-8") as f:
        return json.load(f)


class CrashWindowsTest(unittest.TestCase):
    OTHER = "data/chats/a/other.txt"
    NEW = "data/chats/a/new.jsonl"

    def _crash_at(self, point, fn):
        def hook(name, **ctx):
            if name == point:
                raise SimulatedCrash(point)

        rollback.set_fault_hook(hook)
        try:
            with self.assertRaises(SimulatedCrash):
                fn()
        finally:
            rollback.set_fault_hook(None)

    # ---- commit ----
    def test_commit_crash_windows_keep_old_retained_until_pointer_switch(self):
        points = [
            "commit.after_step_pointer",
            "commit.after_pointer",
            "commit.after_step_recording",
            "commit.after_completed",
            "commit.before_clear_journal",
            "commit.after_clear_journal",
            "commit.before_cleanup",
            "commit.after_cleanup",
        ]
        for point in points:
            with self.subTest(point=point):
                env = Env()
                try:
                    old_sid, _ = env.retained("old")  # 旧回滚点：other.txt = other-v1
                    env.write(self.OTHER, b"v2\n")
                    new_sid = env.active()  # 暂存快照：other.txt = v2
                    env.write(self.OTHER, b"v3\n")  # 上传改成了 v3
                    env.write(self.NEW, b"new\n")
                    self._crash_at(point, lambda: rollback.commit(new_sid))
                    # 崩溃后、恢复前：旧世代不能提前消失
                    if point == "commit.after_step_pointer":
                        self.assertEqual(old_sid, read_current())
                    else:
                        self.assertEqual(new_sid, read_current())
                    if point != "commit.after_cleanup":
                        self.assertTrue(
                            os.path.isfile(os.path.join(rollback.snapshot_gen_dir(old_sid), "meta.json")),
                            f"{point}: 提交完成前旧回滚点世代已被删除",
                        )
                    # 启动恢复补完提交
                    rollback.recover()
                    st = rollback.status()
                    self.assertIsNone(st["session"], point)
                    self.assertEqual(new_sid, st["retained"]["snapshotId"], point)
                    rec = rollback.status(new_sid)
                    self.assertEqual("COMMITTED", rec["phase"], point)
                    self.assertEqual("committed", rec["completed"]["status"], point)
                    self.assertEqual(new_sid, rec["completed"]["snapshotId"], point)
                    self.assertFalse(os.path.lexists(rollback.snapshot_gen_dir(old_sid)), point)
                    self.assertTrue(
                        os.path.isfile(os.path.join(rollback.snapshot_gen_dir(new_sid), "meta.json")), point
                    )
                    # 迟到重试同一结果
                    again = rollback.commit(new_sid)
                    self.assertEqual("committed", again["status"], point)
                    self.assertEqual(rec["completed"], again["completed"], point)
                    # 新回滚点可恢复（other.txt 回 v2，新建文件删除）
                    applied = rollback.apply_rollback(new_id("r"), new_sid)
                    self.assertEqual("applied", applied["status"], point)
                    self.assertEqual(b"v2\n", env.read(self.OTHER), point)
                    self.assertFalse(env.exists(self.NEW), point)
                finally:
                    env.close()

    def test_commit_io_failure_before_pointer_keeps_old_retained_and_retries(self):
        env = Env()
        try:
            old_sid, _ = env.retained("old")
            env.write(self.OTHER, b"v2\n")
            new_sid = env.active()
            env.write(self.OTHER, b"v3\n")

            def hook(name, **ctx):
                if name == "commit.after_step_pointer":
                    raise RuntimeError("injected disk error")

            rollback.set_fault_hook(hook)
            with self.assertRaises(RuntimeError):
                rollback.commit(new_sid)
            rollback.set_fault_hook(None)
            self.assertEqual(old_sid, read_current())
            self.assertTrue(os.path.isfile(os.path.join(rollback.snapshot_gen_dir(old_sid), "meta.json")))
            j = read_journal()
            self.assertEqual("COMMITTING", j["phase"])
            self.assertEqual(new_sid, j["sessionId"])
            self.assertIsNone(rollback.status(new_sid)["completed"])
            # 重试提交成功，之后才删旧世代
            res = rollback.commit(new_sid)
            self.assertEqual("committed", res["status"])
            self.assertEqual(new_sid, res["retained"]["snapshotId"])
            self.assertFalse(os.path.lexists(rollback.snapshot_gen_dir(old_sid)))
            applied = rollback.apply_rollback(new_id("r"), new_sid)
            self.assertEqual("applied", applied["status"])
            self.assertEqual(b"v2\n", env.read(self.OTHER))
        finally:
            env.close()

    # ---- abort ----
    def test_abort_crash_windows_never_touch_old_retained(self):
        points = [
            "abort.after_restore",
            "abort.after_step_recording",
            "abort.after_completed",
            "abort.after_cleanup_gen",
            "abort.after_clear_journal",
        ]
        for point in points:
            with self.subTest(point=point):
                env = Env()
                try:
                    old_sid, _ = env.retained("old")  # 旧回滚点：other-v1
                    env.write(self.OTHER, b"v2\n")
                    sid = env.active()  # 暂存快照：v2
                    env.write(self.OTHER, b"v3\n")
                    env.write(self.NEW, b"new\n")
                    self._crash_at(point, lambda: rollback.abort(sid))
                    self.assertEqual(old_sid, read_current(), point)
                    self.assertTrue(
                        os.path.isfile(os.path.join(rollback.snapshot_gen_dir(old_sid), "meta.json")), point
                    )
                    rollback.recover()
                    self.assertEqual(old_sid, rollback.status()["retained"]["snapshotId"], point)
                    self.assertTrue(
                        os.path.isfile(os.path.join(rollback.snapshot_gen_dir(old_sid), "meta.json")), point
                    )
                    self.assertFalse(os.path.lexists(rollback.snapshot_gen_dir(sid)), point)
                    self.assertIsNone(rollback.status()["session"], point)
                    rec = rollback.status(sid)
                    self.assertEqual("ABORTED", rec["phase"], point)
                    self.assertEqual("aborted", rec["completed"]["status"], point)
                    self.assertEqual(b"v2\n", env.read(self.OTHER), point)
                    self.assertFalse(env.exists(self.NEW), point)
                    # 迟到重试 abbreviation 幂等，旧回滚点仍可用
                    again = rollback.abort(sid)
                    self.assertEqual("aborted", again["status"], point)
                    self.assertEqual(rec["completed"], again["completed"], point)
                    res = rollback.apply_rollback(new_id("r"), old_sid)
                    self.assertEqual("applied", res["status"], point)
                    self.assertEqual(b"other-v1\n", env.read(self.OTHER), point)
                finally:
                    env.close()

    def test_abort_io_failure_keeps_snapshot_journal_and_retries(self):
        env = Env()
        try:
            old_sid, _ = env.retained("old")
            env.write(self.OTHER, b"v2\n")
            sid = env.active()
            env.write(self.OTHER, b"v3\n")
            env.write(self.NEW, b"new\n")
            fired = {"n": 0}

            def hook(name, **ctx):
                if name == "restore.before_write" and fired["n"] == 0:
                    fired["n"] += 1
                    raise RuntimeError("injected restore write error")

            rollback.set_fault_hook(hook)
            with self.assertRaises(RuntimeError):
                rollback.abort(sid)
            rollback.set_fault_hook(None)
            self.assertEqual(old_sid, read_current())
            self.assertTrue(os.path.isfile(os.path.join(rollback.snapshot_gen_dir(old_sid), "meta.json")))
            self.assertTrue(os.path.isfile(os.path.join(rollback.snapshot_gen_dir(sid), "meta.json")))
            j = read_journal()
            self.assertEqual("ROLLING_BACK", j["phase"])
            self.assertEqual("abort", j["rollbackKind"])
            self.assertEqual("restoring", j["step"])
            self.assertIsNone(rollback.status(sid)["completed"])
            # 重试同一 abort：继续恢复直到完成
            again = rollback.abort(sid)
            self.assertEqual("aborted", again["status"])
            self.assertEqual(b"v2\n", env.read(self.OTHER))
            self.assertFalse(env.exists(self.NEW))
            self.assertFalse(os.path.lexists(rollback.snapshot_gen_dir(sid)))
            self.assertEqual(old_sid, read_current())
            self.assertTrue(os.path.isfile(os.path.join(rollback.snapshot_gen_dir(old_sid), "meta.json")))
        finally:
            env.close()

    # ---- manual apply ----
    def test_apply_crash_windows_retained_never_deleted_early_and_recovery_idempotent(self):
        points = [
            "apply.after_journal",
            "apply.after_restore",
            "apply.after_step_consuming",
            "apply.after_consume",
            "apply.after_step_recording",
            "apply.after_completed",
            "apply.before_cleanup_gen",
            "apply.after_cleanup_gen",
            "apply.after_clear_journal",
        ]
        pre_consume = {"apply.after_journal", "apply.after_restore", "apply.after_step_consuming"}
        post_consume_pre_cleanup = {
            "apply.after_consume",
            "apply.after_step_recording",
            "apply.after_completed",
            "apply.before_cleanup_gen",
        }
        for point in points:
            with self.subTest(point=point):
                env = Env()
                try:
                    old_sid, _ = env.retained("old")  # 快照 v1
                    env.write(self.OTHER, b"v2-later\n")
                    env.write(self.NEW, b"new\n")
                    rid = new_id("r")
                    self._crash_at(point, lambda: rollback.apply_rollback(rid, old_sid))
                    gen_ok = os.path.isfile(os.path.join(rollback.snapshot_gen_dir(old_sid), "meta.json"))
                    if point in pre_consume:
                        self.assertEqual(old_sid, read_current(), point)
                        self.assertTrue(gen_ok, point)
                    elif point in post_consume_pre_cleanup:
                        self.assertIsNone(read_current(), point)
                        self.assertTrue(gen_ok, f"{point}: 完成记录/清理前不得提前删世代")
                    # 启动恢复继续/收尾
                    rollback.recover()
                    st = rollback.status()
                    self.assertIsNone(st["retained"], point)
                    self.assertIsNone(st["session"], point)
                    self.assertFalse(os.path.lexists(rollback.snapshot_gen_dir(old_sid)), point)
                    self.assertFalse(env.exists(self.NEW), point)
                    self.assertEqual(b"other-v1\n", env.read(self.OTHER), point)
                    # 该会话的 committed 完成记录仍在（重启后能读出）
                    oldst = rollback.status(old_sid)
                    self.assertEqual("COMMITTED", oldst["phase"], point)
                    self.assertEqual("committed", oldst["completed"]["status"], point)
                    # 同 requestId 迟到重试返回同一完成记录
                    again = rollback.apply_rollback(rid, old_sid)
                    self.assertEqual("applied", again["status"], point)
                    self.assertEqual("applied", again["completed"]["status"], point)
                    self.assertEqual(old_sid, again["snapshotId"], point)
                    again2 = rollback.apply_rollback(rid, old_sid)
                    self.assertEqual(again["completed"], again2["completed"], point)
                finally:
                    env.close()

    def test_apply_io_failure_keeps_retained_and_retries(self):
        env = Env()
        try:
            old_sid, _ = env.retained("old")
            env.write(self.OTHER, b"v2\n")
            rid = new_id("r")
            fired = {"n": 0}

            def hook(name, **ctx):
                if name == "restore.before_write" and fired["n"] == 0:
                    fired["n"] += 1
                    raise RuntimeError("injected restore failure")

            rollback.set_fault_hook(hook)
            with self.assertRaises(RuntimeError):
                rollback.apply_rollback(rid, old_sid)
            rollback.set_fault_hook(None)
            self.assertEqual(old_sid, read_current())
            self.assertTrue(os.path.isfile(os.path.join(rollback.snapshot_gen_dir(old_sid), "meta.json")))
            j = read_journal()
            self.assertEqual("ROLLING_BACK", j["phase"])
            self.assertEqual("manualCloud", j["rollbackKind"])
            self.assertEqual(rid, j["requestId"])
            # 失败后同 requestId 重试成功；回滚点用掉，世代清理
            res = rollback.apply_rollback(rid, old_sid)
            self.assertEqual("applied", res["status"])
            self.assertEqual(b"other-v1\n", env.read(self.OTHER))
            self.assertIsNone(read_current())
            self.assertFalse(os.path.lexists(rollback.snapshot_gen_dir(old_sid)))
            self.assertEqual("applied", rollback.apply_rollback(rid, old_sid)["completed"]["status"])
        finally:
            env.close()


class StartupRecoveryTest(unittest.TestCase):
    def test_snapshotting_restart_marks_failed_and_preserves_retained(self):
        env = Env()
        try:
            old_sid, _ = env.retained("old")
            sid = new_id("snap")
            # 手工构造“快照生成中被杀”的现场：journal SNAPSHOTTING + tmp + 半截 gen
            os.makedirs(rollback.snapshot_tmp_dir(sid), exist_ok=True)
            env.write_abs(os.path.join(rollback.snapshot_tmp_dir(sid), "junk"), b"junk")
            os.makedirs(rollback.snapshot_gen_dir(sid), exist_ok=True)
            env.write_abs(os.path.join(rollback.snapshot_gen_dir(sid), "junk"), b"junk")
            env.write_abs(
                rollback._journal_path(),
                json.dumps(
                    {
                        "phase": "SNAPSHOTTING",
                        "action": "upload",
                        "sessionId": sid,
                        "attemptId": sid,
                        "step": "snapshotting",
                        "startedAt": rollback.now_ms(),
                    }
                ).encode(),
            )
            rollback.recover()
            st = rollback.status(sid)
            self.assertEqual("FAILED", st["phase"])
            self.assertEqual("failed", st["completed"]["status"])
            self.assertIn("interrupted", st["completed"]["error"])
            self.assertFalse(os.path.lexists(rollback.snapshot_tmp_dir(sid)))
            self.assertFalse(os.path.lexists(rollback.snapshot_gen_dir(sid)))
            self.assertIsNone(rollback.status()["session"])
            self.assertEqual(old_sid, rollback.status()["retained"]["snapshotId"])
            self.assertTrue(os.path.isfile(os.path.join(rollback.snapshot_gen_dir(old_sid), "meta.json")))
            # 失败后可开始新会话
            ok = env.active()
            rollback.abort(ok)
        finally:
            env.close()

    def test_active_session_survives_restart_and_accepts_commit(self):
        env = Env()
        try:
            old_sid, _ = env.retained("old")
            env.write("data/chats/a/other.txt", b"v2\n")
            sid = env.active()
            # 模拟服务重启：清运行时登记表并执行启动恢复；ACTIVE 必须保留、绝不自动回滚
            rollback._reset_runtime_for_tests()
            summary = rollback.recover()
            self.assertIn("active-kept", summary["actions"])
            st = rollback.status(sid)
            self.assertEqual("ACTIVE", st["phase"])
            self.assertEqual(sid, st["session"]["sessionId"])
            self.assertEqual(old_sid, rollback.status()["retained"]["snapshotId"])
            self.assertTrue(os.path.isfile(os.path.join(rollback.snapshot_gen_dir(old_sid), "meta.json")))
            # 期间拒绝新 begin
            with self.assertRaises(rollback.ApiError) as ctx:
                rollback.begin(new_id("new"))
            self.assertEqual(409, ctx.exception.status)
            # 同会话可继续提交
            res = rollback.commit(sid)
            self.assertEqual("committed", res["status"])
            self.assertEqual(sid, res["retained"]["snapshotId"])
        finally:
            env.close()

    def test_orphan_generations_cleaned_without_touching_retained(self):
        env = Env()
        try:
            old_sid, _ = env.retained("old")
            orphan = rollback.snapshot_gen_dir(new_id("orph"))
            os.makedirs(orphan)
            env.write_abs(os.path.join(orphan, "x"), b"x")
            tmp = rollback.snapshot_tmp_dir(new_id("tmpx"))
            os.makedirs(tmp)
            env.write_abs(os.path.join(tmp, "x"), b"x")
            rollback.recover()
            self.assertFalse(os.path.lexists(orphan))
            self.assertFalse(os.path.lexists(tmp))
            self.assertEqual(old_sid, read_current())
            self.assertTrue(os.path.isfile(os.path.join(rollback.snapshot_gen_dir(old_sid), "meta.json")))
        finally:
            env.close()


class SnapshotPublishFailureTest(unittest.TestCase):
    def test_journal_write_failure_after_publish_cleans_generation_and_marks_failed(self):
        """rename tmp→gen 已发布、随后写 journal 抛错：失败会话不得残留完整孤儿 gen。"""
        env = Env()
        try:
            old_sid, _ = env.retained("old")
            env.write("data/chats/a/other.txt", b"v2-live\n")
            before = set(os.listdir(rollback.snapshots_root()))
            orig_write = rollback._write_journal_locked
            calls = {"n": 0}

            def fail_on_transferring(data):
                if data.get("phase") == "TRANSFERRING":
                    calls["n"] += 1
                    raise OSError("injected journal write failure after rename")
                return orig_write(data)

            rollback._write_journal_locked = fail_on_transferring
            try:
                sid, _ = env.begin()
                deadline = time.time() + 15
                st = None
                while time.time() < deadline:
                    st = rollback.status(sid)
                    if st["phase"] == "FAILED":
                        break
                    self.assertNotEqual("ACTIVE", st["phase"], st)
                    time.sleep(0.02)
            finally:
                rollback._write_journal_locked = orig_write
            self.assertGreaterEqual(calls["n"], 1, "未命中 rename 后写 journal 的故障注入点")
            self.assertIsNotNone(st)
            self.assertEqual("FAILED", st["phase"], st)
            self.assertEqual("failed", st["completed"]["status"], st)
            self.assertIn("injected journal write failure after rename", st["completed"]["error"])
            self.assertIsNone(st["session"])
            self.assertIsNone(rollback.status()["session"])
            self.assertFalse(os.path.exists(rollback._journal_path()))
            # 已发布的 gen 已清理，没有 tmp/gen 残留
            self.assertFalse(os.path.lexists(rollback.snapshot_gen_dir(sid)), "失败发布不得残留孤儿 gen")
            self.assertFalse(os.path.lexists(rollback.snapshot_tmp_dir(sid)))
            self.assertEqual(before, set(os.listdir(rollback.snapshots_root())))
            # 旧 current / retained 完全不动，同步数据也不受影响
            self.assertEqual(old_sid, read_current())
            self.assertEqual(old_sid, rollback.status()["retained"]["snapshotId"])
            self.assertTrue(os.path.isfile(os.path.join(rollback.snapshot_gen_dir(old_sid), "meta.json")))
            self.assertEqual(b"v2-live\n", env.read("data/chats/a/other.txt"))
            # 失败后可开始新会话；旧回滚点仍可正常应用
            sid2 = env.active()
            rollback.abort(sid2)
            self.assertEqual(old_sid, read_current())
            applied = rollback.apply_rollback(new_id("r"), old_sid)
            self.assertEqual("applied", applied["status"])
            self.assertEqual(b"other-v1\n", env.read("data/chats/a/other.txt"))
        finally:
            rollback.set_fault_hook(None)
            env.close()


class HttpFlowTest(unittest.TestCase):
    def setUp(self):
        self.env = Env()
        Handler.token = "test-token"
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.server.socket.getsockname()[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.env.close()

    def req(self, method, path, body=None, auth=True, headers=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=15)
        h = {}
        if auth:
            h["Authorization"] = "Bearer test-token"
        if headers:
            h.update(headers)
        conn.request(method, path, body=body, headers=h)
        resp = conn.getresponse()
        data = resp.read()
        conn.close()
        return resp.status, data

    def jreq(self, method, path, payload=None, **kw):
        body = None
        headers = dict(kw.pop("headers", None) or {})
        if payload is not None:
            body = json.dumps(payload).encode()
            headers.setdefault("Content-Type", "application/json")
        status, data = self.req(method, path, body=body, headers=headers, **kw)
        return status, (json.loads(data) if data else None)

    def wait_active(self, sid):
        deadline = time.time() + 15
        while time.time() < deadline:
            status, st = self.jreq("GET", "/session/status?sessionId=" + sid)
            self.assertEqual(200, status, st)
            if st["phase"] == "ACTIVE":
                return st
            if st["phase"] == "FAILED":
                self.fail(st)
            time.sleep(0.02)
        self.fail("not active")

    def test_full_http_contract(self):
        env = self.env
        # 鉴权仍覆盖新接口
        status, _ = self.req("GET", "/session/status", auth=False)
        self.assertEqual(401, status)
        status, _ = self.req("POST", "/session/begin", body=b"{}", auth=False)
        self.assertEqual(401, status)

        sid = new_id("http")
        status, data = self.jreq("POST", "/session/begin", {"attemptId": sid})
        self.assertEqual(200, status, data)
        self.assertEqual("SNAPSHOTTING", data["phase"])
        self.assertEqual(sid, data["sessionId"])
        self.wait_active(sid)
        status, st = self.jreq("GET", "/session/status")
        self.assertEqual(200, status)
        self.assertEqual("ACTIVE", st["phase"])
        self.assertEqual(sid, st["session"]["sessionId"])
        self.assertIsNone(st["retained"])
        self.assertIn("sessions", st["completed"])
        # 重复 begin 幂等；其它 begin 409
        status, dup = self.jreq("POST", "/session/begin", {"attemptId": sid})
        self.assertEqual(200, status)
        self.assertEqual("ACTIVE", dup["phase"])
        status, conflict = self.jreq("POST", "/session/begin", {"attemptId": new_id("other")})
        self.assertEqual(409, status)
        self.assertFalse(conflict["ok"])
        self.assertEqual("ACTIVE", conflict["phase"])
        # 非法请求体 / attemptId
        status, _ = self.jreq("POST", "/session/begin", {"attemptId": "../bad"})
        self.assertEqual(400, status)
        status, _ = self.req("POST", "/session/begin", body=b"{not json")
        self.assertEqual(400, status)
        # 旧接口在会话期间 409；/manifest 只读仍可访问
        status, _ = self.req("GET", "/baseline")
        self.assertEqual(409, status)
        status, _ = self.req("POST", "/progress", body=b"{}")
        self.assertEqual(409, status)
        status, _ = self.req("GET", "/manifest")
        self.assertEqual(200, status)
        # PUT 无会话/错会话 409
        key = "data/chats/a/other.txt"
        q = "/file?key=" + urllib.parse.quote(key)
        x_sha = hashlib.sha256(b"x").hexdigest()
        for headers in ({}, {"X-Sync-Session": "wrong-session"}):
            status, _ = self.req("PUT", q, body=b"x", headers={**headers, "X-Content-SHA256": x_sha})
            self.assertEqual(409, status)
            status, _ = self.req("POST", q, body=b"x", headers={**headers, "X-Content-SHA256": x_sha})
            self.assertEqual(409, status)
        # 活动会话下缺头/非法头必须 400，且旧文件不变
        old_other = env.read(key)
        for method in ("PUT", "POST"):
            for bad_headers in ({}, {"X-Content-SHA256": ""}, {"X-Content-SHA256": "not-a-sha"}):
                headers = {"X-Sync-Session": sid}
                headers.update(bad_headers)
                status, body = self.req(method, q, body=b"must-not-land\n", headers=headers)
                self.assertEqual(400, status, (method, bad_headers, body))
                self.assertEqual(old_other, env.read(key), (method, bad_headers))
                parent = os.path.dirname(paths.path_from_key(key))
                self.assertEqual(
                    [],
                    [n for n in os.listdir(parent) if n.startswith(".") and n.endswith(".partial")],
                    (method, bad_headers),
                )
        # 带会话 PUT 与 POST 落位
        new_key = "data/chats/a/http-new.jsonl"
        payload = b"new-from-http\n"
        q2 = "/file?key=" + urllib.parse.quote(new_key)
        status, body = self.req(
            "PUT", q2, body=payload,
            headers={"X-Sync-Session": sid, "X-Content-SHA256": hashlib.sha256(payload).hexdigest()},
        )
        self.assertEqual(200, status, body)
        self.assertEqual(payload, env.read(new_key))
        payload_post = b"posted\n"
        status, body = self.req(
            "POST", q2, body=payload_post,
            headers={"X-Sync-Session": sid, "X-Content-SHA256": hashlib.sha256(payload_post).hexdigest()},
        )
        self.assertEqual(200, status, body)
        self.assertEqual(payload_post, env.read(new_key))

        # commit → retained、completed 结构
        status, committed = self.jreq("POST", "/session/commit", {"sessionId": sid})
        self.assertEqual(200, status, committed)
        self.assertEqual("committed", committed["status"])
        self.assertEqual(sid, committed["snapshotId"])
        snap = committed["snapshot"]
        for field in ("snapshotId", "createdAt", "files", "bytes"):
            self.assertIn(field, snap)
        self.assertEqual(sid, committed["retained"]["snapshotId"])
        self.assertEqual("committed", committed["completed"]["status"])
        self.assertEqual(sid, committed["completed"]["sessionId"])
        self.assertEqual(sid, committed["completed"]["snapshotId"])
        # 提交后旧 session PUT 409
        status, _ = self.req(
            "PUT", q2, body=b"late",
            headers={"X-Sync-Session": sid, "X-Content-SHA256": hashlib.sha256(b"late").hexdigest()},
        )
        self.assertEqual(409, status)
        # status?sessionId 完成记录（进程重启后仍可读出）
        rollback._reset_runtime_for_tests()
        rollback.recover()
        status, st = self.jreq("GET", "/session/status?sessionId=" + sid)
        self.assertEqual(200, status)
        self.assertEqual("COMMITTED", st["phase"])
        self.assertEqual("committed", st["completed"]["status"])
        self.assertEqual(sid, st["completed"]["snapshotId"])
        self.assertEqual(sid, st["retained"]["snapshotId"])
        status, st_all = self.jreq("GET", "/session/status")
        self.assertEqual("IDLE", st_all["phase"])
        self.assertTrue(any(r["sessionId"] == sid for r in st_all["completed"]["sessions"]))
        # 迟到 commit 幂等 200 同一结果
        status, again = self.jreq("POST", "/session/commit", {"sessionId": sid})
        self.assertEqual(200, status)
        self.assertEqual(committed, again)
        # 迟到 abort 对已 committed 返回 409 带 completed
        status, conflict = self.jreq("POST", "/session/abort", {"sessionId": sid})
        self.assertEqual(409, status)
        self.assertEqual("committed", conflict["completed"]["status"])
        # 未知会话
        status, st = self.jreq("GET", "/session/status?sessionId=" + new_id("ghost"))
        self.assertEqual(200, status)
        self.assertEqual("UNKNOWN", st["phase"])
        self.assertIsNone(st["completed"])
        status, _ = self.jreq("POST", "/session/commit", {"sessionId": new_id("ghost")})
        self.assertEqual(404, status)
        status, _ = self.jreq("POST", "/session/abort", {"sessionId": new_id("ghost")})
        self.assertEqual(404, status)
        # 旧接口空闲时仍可用
        status, _ = self.req("GET", "/baseline")
        self.assertEqual(200, status)

        # 手动云端回滚 + 幂等重试
        rid = new_id("req")
        status, applied = self.jreq("POST", "/rollback/apply", {"requestId": rid, "snapshotId": sid})
        self.assertEqual(200, status, applied)
        self.assertEqual("applied", applied["status"])
        self.assertEqual(rid, applied["requestId"])
        self.assertEqual(sid, applied["snapshotId"])
        self.assertEqual("applied", applied["completed"]["status"])
        self.assertEqual(sid, applied["completed"]["snapshotId"])
        self.assertIsNone(applied["retained"])
        # 恢复的是 commit 时的快照：other.txt=v1、http-new.jsonl 被删
        self.assertEqual(b"other-v1\n", env.read("data/chats/a/other.txt"))
        self.assertFalse(env.exists(new_key))
        status, again = self.jreq("POST", "/rollback/apply", {"requestId": rid, "snapshotId": sid})
        self.assertEqual(200, status, again)
        self.assertEqual(applied["completed"], again["completed"])
        status, st = self.jreq("GET", "/session/status")
        self.assertEqual("IDLE", st["phase"])
        self.assertIsNone(st["retained"])
        # 无 retained 时新 apply 409
        status, conflict = self.jreq("POST", "/rollback/apply", {"requestId": new_id("req"), "snapshotId": sid})
        self.assertEqual(409, status)
        # 新会话 abort 后回滚点/文件回到动作前；旧 retained 仍在（无）
        sid2 = new_id("http2")
        status, _ = self.jreq("POST", "/session/begin", {"attemptId": sid2})
        self.wait_active(sid2)
        status, body = self.req(
            "PUT", q,
            body=b"changed\n",
            headers={"X-Sync-Session": sid2, "X-Content-SHA256": hashlib.sha256(b"changed\n").hexdigest()},
        )
        self.assertEqual(200, status, body)
        status, aborted = self.jreq("POST", "/session/abort", {"sessionId": sid2})
        self.assertEqual(200, status, aborted)
        self.assertEqual("aborted", aborted["status"])
        status, again = self.jreq("POST", "/session/abort", {"sessionId": sid2})
        self.assertEqual(200, status, again)
        self.assertEqual(aborted["completed"], again["completed"])
        self.assertEqual("other-v1\n", env.read("data/chats/a/other.txt").decode())
        status, st = self.jreq("GET", "/session/status?sessionId=" + sid2)
        self.assertEqual("ABORTED", st["phase"])
        self.assertEqual("aborted", st["completed"]["status"])

if __name__ == "__main__":
    unittest.main()
