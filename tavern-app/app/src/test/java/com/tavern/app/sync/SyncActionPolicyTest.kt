package com.tavern.app.sync

import org.json.JSONObject
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.File
import java.io.IOException
import kotlinx.coroutines.CancellationException

/**
 * 同步动作纯逻辑测试：重试分类、续传核对/确认、最终基线、journal 回滚步骤往返。
 */
class SyncActionPolicyTest {

    private fun entry(key: String, size: Long = 10, sha: String = "a".repeat(64)) =
        SyncEntry(key, size, 1_000L, sha)

    private fun target(
        key: String = "data/a",
        beforeExists: Boolean = true,
        beforeSize: Long = 5,
        beforeSha: String? = "0".repeat(64),
        desiredSize: Long = 10,
        desiredSha: String? = "1".repeat(64),
    ) = SyncSessionStore.Target(key, beforeExists, beforeSize, beforeSha, desiredSize, desiredSha)

    @Test
    fun retryClassificationMatchesDesign() {
        for (code in listOf(408, 429, 422, 500, 502, 503, 599)) {
            assertTrue("HTTP $code 应可重试", SyncActionPolicy.isRetryableHttpStatus(code))
        }
        for (code in listOf(400, 401, 403, 404, 409, 413, 418)) {
            assertFalse("HTTP $code 不应空等重试", SyncActionPolicy.isRetryableHttpStatus(code))
        }
        assertTrue(SyncActionPolicy.isRetryable(IOException("connection reset")))
        assertTrue(SyncActionPolicy.isRetryable(SyncClient.SyncException("x", httpStatus = 503)))
        assertFalse(SyncActionPolicy.isRetryable(SyncClient.SyncException("auth", httpStatus = 401)))
        assertFalse(SyncActionPolicy.isRetryable(SyncClient.SyncException("session", httpStatus = 409)))
        assertTrue(SyncActionPolicy.isRetryable(SyncClient.SyncException("hash", retryable = true)))
        assertFalse(SyncActionPolicy.isRetryable(SyncClient.SyncException("plan", retryable = false)))
        assertFalse(SyncActionPolicy.isRetryable(CancellationException("cancel")))
        assertFalse(SyncActionPolicy.isRetryable(IllegalArgumentException("bug")))
    }

    @Test
    fun resumeCheckRecognizesDoneClaimPendingAndExternalChanges() {
        val tDone = target("data/done")
        val tClaim = target("data/claim")
        val tPending = target("data/pending")
        val tChanged = target("data/changed")
        val targets = listOf(tDone, tClaim, tPending, tChanged)
        val done = mapOf("data/done" to entry("data/done", 10, "1".repeat(64)))
        val current = mapOf(
            "data/done" to entry("data/done", 10, "1".repeat(64)),
            // claim：已落位到期望状态但进度没来得及写
            "data/claim" to entry("data/claim", 10, "1".repeat(64)),
            // pending：仍是动作前状态
            "data/pending" to entry("data/pending", 5, "0".repeat(64)),
            // changed：目标端被外部改成第三种内容
            "data/changed" to entry("data/changed", 7, "9".repeat(64)),
        )
        val source = targets.associate { it.key to entry(it.key, 10, "1".repeat(64)) }

        val check = SyncActionPolicy.checkResume(targets, done, current, source)
        val byKey = check.checks.associateBy { it.key }

        assertEquals(SyncActionPolicy.TargetStatus.DONE, byKey.getValue("data/done").status)
        assertEquals(SyncActionPolicy.TargetStatus.DONE, byKey.getValue("data/claim").status)
        assertFalse(byKey.getValue("data/claim").needsConfirm)
        assertEquals("1".repeat(64), byKey.getValue("data/claim").doneEntry?.sha256)

        assertEquals(SyncActionPolicy.TargetStatus.PENDING, byKey.getValue("data/pending").status)
        assertFalse(byKey.getValue("data/pending").needsConfirm)

        assertEquals(SyncActionPolicy.TargetStatus.CHANGED, byKey.getValue("data/changed").status)
        assertTrue(byKey.getValue("data/changed").needsConfirm)
        assertEquals("data/changed", check.changes.single().key)

        val proposed = byKey.getValue("data/changed").proposedTarget!!
        assertTrue(proposed.beforeExists)
        assertEquals(7, proposed.beforeSize)
        assertEquals("9".repeat(64), proposed.beforeSha)
        assertEquals(10, proposed.desiredSize)
        assertEquals("1".repeat(64), proposed.desiredSha)
    }

    @Test
    fun applyCheckRequiresConfirmationBeforeRevisingAffectedTargets() {
        val targets = listOf(target("data/a"), target("data/b"))
        val progress = SyncSessionStore.Progress(
            action = SyncSessionStore.Action.DOWNLOAD,
            targets = targets,
            done = linkedMapOf("data/a" to entry("data/a")),
        )
        // a 已完成但目标端被改回动作前状态；b 仍是动作前状态
        val current = mapOf(
            "data/a" to entry("data/a", 5, "0".repeat(64)),
            "data/b" to entry("data/b", 5, "0".repeat(64)),
        )
        val source = targets.associate { it.key to entry(it.key, 10, "1".repeat(64)) }
        val check = SyncActionPolicy.checkResume(targets, progress.done, current, source)
        assertTrue(check.changes.any { it.key == "data/a" })

        // 未确认：原样返回，不能盲改进度
        val unconfirmed = SyncActionPolicy.applyCheck(progress, check, confirmed = false)
        assertEquals(progress, unconfirmed)

        // 确认后：a 的已完成记录撤销，动作前状态改为当前内容，期望状态保持源端
        val confirmed = SyncActionPolicy.applyCheck(progress, check, confirmed = true)
        assertNull(confirmed.done["data/a"])
        assertNull(confirmed.done["data/b"])
        val revised = confirmed.targets.first { it.key == "data/a" }
        assertEquals(5, revised.beforeSize)
        assertEquals("0".repeat(64), revised.beforeSha)
        assertEquals(10, revised.desiredSize)
        assertEquals("1".repeat(64), revised.desiredSha)
        assertEquals(listOf("data/a", "data/b"), SyncActionPolicy.remainingKeys(confirmed))
    }

    @Test
    fun sourceChangeAfterDoneIsSurfacedAndRetargetedOnConfirm() {
        val t = target("data/a")
        val progress = SyncSessionStore.Progress(
            action = SyncSessionStore.Action.DOWNLOAD,
            targets = listOf(t),
            done = linkedMapOf("data/a" to entry("data/a", 10, "1".repeat(64))),
        )
        val current = mapOf("data/a" to entry("data/a", 10, "1".repeat(64)))
        // 源端在完成之后又变成新内容
        val source = mapOf("data/a" to entry("data/a", 12, "2".repeat(64)))
        val check = SyncActionPolicy.checkResume(listOf(t), progress.done, current, source)
        val c = check.checks.single()
        assertTrue(c.needsConfirm)
        assertEquals("2".repeat(64), c.proposedTarget?.desiredSha)
        assertEquals(10L, c.proposedTarget?.beforeSize)

        val confirmed = SyncActionPolicy.applyCheck(progress, check, confirmed = true)
        assertFalse(confirmed.done.containsKey("data/a"))
        assertEquals("2".repeat(64), confirmed.targets.single().desiredSha)
    }

    @Test
    fun unchangedDoneStaysDoneWhenOtherTargetChanges() {
        val targets = listOf(target("data/a"), target("data/b"))
        val progress = SyncSessionStore.Progress(
            action = SyncSessionStore.Action.UPLOAD,
            targets = targets,
            done = linkedMapOf("data/a" to entry("data/a", 10, "1".repeat(64))),
        )
        // 上传：目标端=云端；a 已是期望状态，云端 b 被外部改了
        val current = mapOf(
            "data/a" to entry("data/a", 10, "1".repeat(64)),
            "data/b" to entry("data/b", 9, "8".repeat(64)),
        )
        val source = targets.associate { it.key to entry(it.key, 10, "1".repeat(64)) }
        val check = SyncActionPolicy.checkResume(targets, progress.done, current, source)
        val confirmed = SyncActionPolicy.applyCheck(progress, check, confirmed = true)
        assertEquals("1".repeat(64), confirmed.done["data/a"]?.sha256)
        assertNull(confirmed.done["data/b"])
        assertEquals(listOf("data/b"), SyncActionPolicy.remainingKeys(confirmed))
    }

    @Test
    fun finalBaselinePreservesFieldsAndAppliesDoneEntries() {
        val actionBaseline = JSONObject(
            """
            {
              "entries": [
                {"key":"data/keep","size":3,"mtimeUtc":100,"sha256":"keep"},
                {"key":"data/a","size":1,"mtimeUtc":100,"sha256":"old"}
              ],
              "lastSyncedUtc": 123,
              "lastDirection": "download",
              "initialSyncDone": false,
              "pendingDirection": "remote_only"
            }
            """.trimIndent()
        )
        val done = mapOf(
            "data/a" to SyncEntry("data/a", 10, 200, "new"),
            "data/b" to SyncEntry("data/b", 20, 300, "fresh"),
        )
        val finalRoot = SyncActionPolicy.buildBaseline(actionBaseline, done, "download", 9_999L)

        assertEquals(9_999L, finalRoot.getLong("lastSyncedUtc"))
        assertEquals("download", finalRoot.getString("lastDirection"))
        assertTrue("首次同步成功后 initialSyncDone 必须为 true", finalRoot.getBoolean("initialSyncDone"))
        assertEquals("", finalRoot.getString("pendingDirection"))
        val entries = SyncActionPolicy.baselineEntries(finalRoot)
        assertEquals(setOf("data/keep", "data/a", "data/b"), entries.keys)
        assertEquals("keep", entries.getValue("data/keep").sha256)
        assertEquals("new", entries.getValue("data/a").sha256)
        assertEquals(10, entries.getValue("data/a").size)
        assertEquals("fresh", entries.getValue("data/b").sha256)
    }

    @Test
    fun finalBaselineFromEmptyBaselineIsWellFormed() {
        val root = SyncActionPolicy.buildBaseline(JSONObject(), mapOf("data/a" to entry("data/a")), "upload", 1L)
        assertTrue(root.getBoolean("initialSyncDone"))
        assertEquals("", root.getString("pendingDirection"))
        assertEquals("upload", root.getString("lastDirection"))
        assertEquals(1, SyncActionPolicy.baselineEntries(root).size)
        // 旧基线没有 initialSyncDone 字段时按 entries 是否非空推断
        assertFalse(SyncActionPolicy.isInitialSyncDone(JSONObject("{}")))
        assertTrue(SyncActionPolicy.isInitialSyncDone(JSONObject("{\"entries\":[{\"key\":\"data/a\"}]}")))
    }

    @Test
    fun sourceDeletedOnResumeOffersSkipAndRemovesOldExpectationAfterConfirm() {
        val t = target("data/a")
        val keep = target("data/keep")
        val progress = SyncSessionStore.Progress(
            action = SyncSessionStore.Action.UPLOAD,
            targets = listOf(t, keep),
        )
        // 目标端仍是动作前状态，但源端 a 已删除；keep 源端与目标端正常。
        val current = mapOf(
            "data/a" to entry("data/a", 5, "0".repeat(64)),
            "data/keep" to entry("data/keep", 5, "0".repeat(64)),
        )
        val source = mapOf("data/keep" to entry("data/keep", 10, "1".repeat(64)))

        val check = SyncActionPolicy.checkResume(listOf(t, keep), emptyMap(), current, source)
        val byKey = check.checks.associateBy { it.key }
        val deleted = byKey.getValue("data/a")
        assertEquals(SyncActionPolicy.TargetStatus.CHANGED, deleted.status)
        assertTrue(deleted.needsConfirm)
        assertTrue(deleted.skipTarget)
        assertNull(deleted.proposedTarget)
        assertTrue(deleted.reason.contains("不再同步"))
        assertFalse(byKey.getValue("data/keep").needsConfirm)

        val unconfirmed = SyncActionPolicy.applyCheck(progress, check, confirmed = false)
        assertEquals(progress, unconfirmed)

        val confirmed = SyncActionPolicy.applyCheck(progress, check, confirmed = true)
        assertEquals(listOf("data/keep"), confirmed.targets.map { it.key })
        assertEquals(setOf("data/a"), confirmed.skipped)
        assertNull(confirmed.done["data/a"])
        assertEquals(listOf("data/keep"), SyncActionPolicy.remainingKeys(confirmed))

        val actionBaseline = JSONObject(
            """{"entries":[
              {"key":"data/a","size":10,"mtimeUtc":1,"sha256":"${"1".repeat(64)}"},
              {"key":"data/keep","size":1,"mtimeUtc":1,"sha256":"old"}
            ]}"""
        )
        val done = mapOf("data/keep" to entry("data/keep", 10, "1".repeat(64)))
        val finalRoot = SyncActionPolicy.buildBaseline(
            actionBaseline, done, "upload", 9_999L, confirmed.skipped,
        )
        val entries = SyncActionPolicy.baselineEntries(finalRoot)
        assertFalse("最终基线不得含已跳过目标的旧期望", entries.containsKey("data/a"))
        assertEquals("1".repeat(64), entries.getValue("data/keep").sha256)
    }

    @Test
    fun abortConflictOnFailedOrAbortedCleansLocalStateAndRestoresBaseline() {
        val dir = File.createTempFile("stctrl-abort", "").let {
            it.delete(); it.mkdirs(); it
        }
        try {
            for (terminal in listOf("FAILED", "ABORTED")) {
                val sessions = SyncSessionStore(File(dir, "sessions-$terminal"))
                val baselineFile = File(dir, "baseline-$terminal.json")
                val store = SyncStore(baselineFile)
                val before = JSONObject(
                    """{"entries":[{"key":"data/a","size":1,"mtimeUtc":1,"sha256":"before"}],"initialSyncDone":true}"""
                )
                val after = JSONObject(
                    """{"entries":[{"key":"data/a","size":2,"mtimeUtc":2,"sha256":"after"}],"initialSyncDone":true}"""
                )
                store.saveRoot(after)
                sessions.saveCloudRetained("old-retained", 1L, before)
                sessions.saveCloudStaging("attempt", "session", before)
                sessions.saveProgress(
                    SyncSessionStore.Progress(
                        action = SyncSessionStore.Action.UPLOAD,
                        targets = listOf(target("data/a")),
                    )
                )
                sessions.saveJournal(
                    SyncSessionStore.Journal(
                        phase = SyncSessionStore.Phase.ROLLING_BACK,
                        action = SyncSessionStore.Action.UPLOAD,
                        rollbackKind = SyncSessionStore.RollbackKind.ABANDON,
                        sessionId = "session",
                        step = "abort-start",
                    )
                )

                val status = SyncClient.StatusResult(
                    phase = terminal,
                    completed = SyncClient.Completion(outcome = terminal.lowercase()),
                )
                val resolution = SyncActionPolicy.applyAbortConflict(status, sessions, store)
                assertEquals(SyncActionPolicy.AbortConflictAction.CLEANUP_TERMINATED, resolution.action)
                assertEquals("before", SyncActionPolicy.baselineEntries(store.loadRoot()).getValue("data/a").sha256)
                assertNull(sessions.loadCloudStaging())
                assertNull(sessions.loadProgress())
                assertNull(sessions.loadJournal())
                assertTrue("旧正式回滚点不能被清理", sessions.loadCloudRetained() != null)
            }
        } finally {
            dir.deleteRecursively()
        }
    }

    @Test
    fun abortConflictUnknownAndIdleKeepLocalStateAndPromptServerCheck() {
        val dir = File.createTempFile("stctrl-abort-unknown", "").let {
            it.delete(); it.mkdirs(); it
        }
        try {
            val sessions = SyncSessionStore(File(dir, "sessions"))
            val store = SyncStore(File(dir, "baseline.json"))
            val before = JSONObject(
                """{"entries":[{"key":"data/a","size":1,"mtimeUtc":1,"sha256":"before"}],"initialSyncDone":true}"""
            )
            val after = JSONObject(
                """{"entries":[{"key":"data/a","size":2,"mtimeUtc":2,"sha256":"after"}],"initialSyncDone":true}"""
            )
            store.saveRoot(after)
            sessions.saveCloudStaging("attempt", "session", before)
            sessions.saveProgress(
                SyncSessionStore.Progress(
                    action = SyncSessionStore.Action.UPLOAD,
                    targets = listOf(target("data/a")),
                )
            )
            sessions.saveJournal(
                SyncSessionStore.Journal(
                    phase = SyncSessionStore.Phase.ROLLING_BACK,
                    action = SyncSessionStore.Action.UPLOAD,
                    rollbackKind = SyncSessionStore.RollbackKind.ABANDON,
                    sessionId = "session",
                    step = "abort-start",
                )
            )

            val unknown = SyncActionPolicy.applyAbortConflict(
                SyncClient.StatusResult(phase = "UNKNOWN"), sessions, store,
            )
            assertEquals(SyncActionPolicy.RemotePhase.UNKNOWN, unknown.phase)
            assertEquals(SyncActionPolicy.AbortConflictAction.RETRY, unknown.action)
            assertTrue(unknown.message.contains("核对服务端"))
            assertTrue(sessions.loadCloudStaging() != null)
            assertTrue(sessions.loadProgress() != null)
            assertTrue(sessions.loadJournal() != null)
            assertEquals("after", SyncActionPolicy.baselineEntries(store.loadRoot()).getValue("data/a").sha256)

            val idle = SyncActionPolicy.applyAbortConflict(
                SyncClient.StatusResult(phase = "IDLE"), sessions, store,
            )
            assertEquals(SyncActionPolicy.RemotePhase.IDLE, idle.phase)
            assertEquals(SyncActionPolicy.AbortConflictAction.RETRY, idle.action)
            assertTrue(sessions.loadCloudStaging() != null)
            assertEquals("after", SyncActionPolicy.baselineEntries(store.loadRoot()).getValue("data/a").sha256)

            // committed 优先于其它字段，仍按完成收尾且不清理 staging。
            val committed = SyncActionPolicy.resolveAbortConflict(
                SyncClient.StatusResult(
                    phase = "FAILED",
                    completed = SyncClient.Completion(outcome = "committed"),
                )
            )
            assertEquals(SyncActionPolicy.AbortConflictAction.FINISH_COMMIT, committed.action)
        } finally {
            dir.deleteRecursively()
        }
    }

    @Test
    fun journalRollbackStepAndRequestIdSurviveRoundTrip() {
        val dir = File.createTempFile("stctrl-policy", "").let {
            it.delete()
            it.mkdirs()
            it
        }
        try {
            val store = SyncSessionStore(dir)
            val requestId = "req-1234-5678-9abc"
            store.saveJournal(
                SyncSessionStore.Journal(
                    phase = SyncSessionStore.Phase.ROLLING_BACK,
                    action = null,
                    rollbackKind = SyncSessionStore.RollbackKind.MANUAL_CLOUD,
                    targetSnapshotId = "snap-1",
                    step = "apply-sent|$requestId",
                    startedAt = 111L,
                )
            )
            val loaded = store.loadJournal()!!
            assertEquals(SyncSessionStore.Phase.ROLLING_BACK, loaded.phase)
            assertEquals(SyncSessionStore.RollbackKind.MANUAL_CLOUD, loaded.rollbackKind)
            assertEquals("snap-1", loaded.targetSnapshotId)
            assertEquals("apply-sent|$requestId", loaded.step)
            assertEquals(requestId, loaded.step.substringAfterLast('|'))
            assertEquals(111L, loaded.startedAt)
        } finally {
            dir.deleteRecursively()
        }
    }

    @Test
    fun missingExpectedHashIsFailClosedAndHashCompareIgnoresCase() {
        val missing = target("data/a", desiredSha = null)
        val current = entry("data/a", 10, "2".repeat(64))
        val source = entry("data/a", 10, "2".repeat(64))
        assertFalse(SyncActionPolicy.matchesState(current, true, missing.desiredSize, missing.desiredSha))
        assertFalse(SyncActionPolicy.sourceMatchesDesired(missing, source))
        val check = SyncActionPolicy.checkResume(
            listOf(missing),
            emptyMap(),
            mapOf("data/a" to current),
            mapOf("data/a" to source),
        )
        assertFalse(check.checks.single().status == SyncActionPolicy.TargetStatus.DONE)
        assertTrue(check.checks.single().needsConfirm)

        val upper = entry("data/a", 10, "A".repeat(64))
        assertTrue(SyncActionPolicy.matchesState(upper, true, 10, "a".repeat(64)))
        assertTrue(
            SyncActionPolicy.sourceMatchesDesired(
                target("data/a", desiredSha = "a".repeat(64)),
                upper,
            )
        )
    }
}
