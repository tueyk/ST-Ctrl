package com.tavern.app.sync

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

/**
 * 同步比对器的行为约定。
 *
 * 这块判错一次就是丢楼层或丢改动，所以把设计文档第四节的每一行规则都钉成测试。
 * 判据是行为，不是计数——新增同类代码不该让这些断言失效。
 */
class SyncPlannerTest {

    private fun e(key: String, size: Long = 100, mtime: Long = 1_000_000, sha: String? = null) =
        SyncEntry(key = key, size = size, mtimeUtc = mtime, sha256 = sha)

    @Test
    fun bothUnchangedIsSkipped() {
        val base = mapOf("data/a.jsonl" to e("data/a.jsonl"))
        val local = listOf(e("data/a.jsonl"))
        val remote = listOf(e("data/a.jsonl"))

        val plan = SyncPlanner.plan(base, local, remote)

        assertEquals(1, plan.unchanged)
        assertTrue(plan.toPull.isEmpty())
        assertTrue(plan.toPush.isEmpty())
        assertTrue(plan.conflicts.isEmpty())
        assertTrue(plan.untracked.isEmpty())
        assertFalse(plan.hasWork)
    }

    @Test
    fun onlyRemoteChangedPulls() {
        val base = mapOf("data/a.jsonl" to e("data/a.jsonl", mtime = 1_000_000))
        val local = listOf(e("data/a.jsonl", mtime = 1_000_000))
        val remote = listOf(e("data/a.jsonl", mtime = 2_000_000))

        val plan = SyncPlanner.plan(base, local, remote)

        assertEquals(1, plan.toPull.size)
        assertEquals("data/a.jsonl", plan.toPull.single().key)
        assertTrue(plan.toPush.isEmpty())
        assertTrue(plan.conflicts.isEmpty())
    }

    @Test
    fun onlyLocalChangedPushes() {
        val base = mapOf("data/a.jsonl" to e("data/a.jsonl", mtime = 1_000_000))
        val local = listOf(e("data/a.jsonl", mtime = 2_000_000))
        val remote = listOf(e("data/a.jsonl", mtime = 1_000_000))

        val plan = SyncPlanner.plan(base, local, remote)

        assertEquals(1, plan.toPush.size)
        assertEquals("data/a.jsonl", plan.toPush.single().key)
        assertTrue(plan.toPull.isEmpty())
        assertTrue(plan.conflicts.isEmpty())
    }

    @Test
    fun bothChangedIsConflict() {
        val base = mapOf("data/a.jsonl" to e("data/a.jsonl", mtime = 1_000_000))
        val local = listOf(e("data/a.jsonl", mtime = 2_000_000))
        val remote = listOf(e("data/a.jsonl", mtime = 3_000_000))

        val plan = SyncPlanner.plan(base, local, remote)

        assertEquals(1, plan.conflicts.size)
        val c = plan.conflicts.single()
        assertEquals("data/a.jsonl", c.key)
        assertTrue(plan.mustAskUser)
        // 冲突时不得产生任何自动动作
        assertTrue(plan.toPull.isEmpty())
        assertTrue(plan.toPush.isEmpty())
    }

    @Test
    fun bothChangedToSameContentIsConvergedNotConflict() {
        val base = mapOf("data/a.jsonl" to e("data/a.jsonl", size = 10, mtime = 1_000_000, sha = "a".repeat(64)))
        val local = listOf(e("data/a.jsonl", size = 12, mtime = 2_000_000, sha = "b".repeat(64)))
        val remote = listOf(e("data/a.jsonl", size = 12, mtime = 3_000_000, sha = "B".repeat(64)))

        val plan = SyncPlanner.plan(base, local, remote, initialSyncDone = true)

        assertTrue("两端内容相同（大小写不敏感）不应报冲突", plan.conflicts.isEmpty())
        assertTrue(plan.toPull.isEmpty())
        assertTrue(plan.toPush.isEmpty())
        assertEquals(listOf("data/a.jsonl"), plan.converged.map { it.key })
        assertFalse(plan.mustAskUser)
        assertFalse(plan.hasWork)
    }

    @Test
    fun missingHashStillConflictsEvenWhenSizeMatches() {
        val base = mapOf("data/a.jsonl" to e("data/a.jsonl", size = 10, mtime = 1_000_000, sha = "a".repeat(64)))
        val local = listOf(e("data/a.jsonl", size = 12, mtime = 2_000_000, sha = "b".repeat(64)))
        val remote = listOf(e("data/a.jsonl", size = 12, mtime = 3_000_000, sha = null))

        val plan = SyncPlanner.plan(base, local, remote, initialSyncDone = true)

        assertEquals(1, plan.conflicts.size)
        assertTrue(plan.converged.isEmpty())
    }

    @Test
    fun conflictDoesNotGuessWhichSideWins() {
        val base = mapOf("data/a" to e("data/a", mtime = 1_000_000))
        val local = listOf(e("data/a", mtime = 2_000_000))
        val remote = listOf(e("data/a", mtime = 5_000_000))

        val plan = SyncPlanner.plan(base, local, remote)

        // 即使对端更新，也不许自动拉——只能问人
        assertEquals(1, plan.conflicts.size)
        assertTrue(plan.toPull.isEmpty())
    }

    @Test
    fun conflictWithUserDecisionBecomesPlannedTransfer() {
        // 2026-12-14：冲突原本只列出来、没有处理入口，撞上就卡死。
        // 用户选定后用哪一端之后，它要变成正常的单向传输。
        val base = mapOf("data/a" to e("data/a", mtime = 1_000_000))
        val local = listOf(e("data/a", mtime = 2_000_000))
        val remote = listOf(e("data/a", mtime = 5_000_000))

        val useCloud = SyncPlanner.plan(base, local, remote, conflictResolutions =
            mapOf("data/a" to SyncUntracked.Side.REMOTE_ONLY))
        assertEquals("用云端就该拉下来", listOf("data/a"), useCloud.toPull.map { it.key })
        assertTrue("决定之后不该再拦人", useCloud.conflicts.isEmpty())
        assertTrue(useCloud.toPush.isEmpty())

        val useLocal = SyncPlanner.plan(base, local, remote, conflictResolutions =
            mapOf("data/a" to SyncUntracked.Side.LOCAL_ONLY))
        assertEquals("用本地就该推上去", listOf("data/a"), useLocal.toPush.map { it.key })
        assertTrue(useLocal.conflicts.isEmpty())
        assertTrue(useLocal.toPull.isEmpty())
    }

    @Test
    fun undecidedConflictStillBlocks() {
        // 只决定了其中一个，没决定的那个必须继续拦着
        val base = mapOf(
            "data/a" to e("data/a", mtime = 1_000_000),
            "data/b" to e("data/b", mtime = 1_000_000),
        )
        val local = listOf(e("data/a", mtime = 2_000_000), e("data/b", mtime = 2_000_000))
        val remote = listOf(e("data/a", mtime = 3_000_000), e("data/b", mtime = 3_000_000))

        val plan = SyncPlanner.plan(
            base, local, remote,
            conflictResolutions = mapOf("data/a" to SyncUntracked.Side.LOCAL_ONLY),
        )

        assertEquals(listOf("data/a"), plan.toPush.map { it.key })
        assertEquals("data/b", plan.conflicts.single().key)
        assertTrue("还有没决定的冲突时必须拦住执行", plan.mustAskUser)
    }

    @Test
    fun localMissingAsksInsteadOfDeletingRemote() {
        val base = mapOf("data/a.jsonl" to e("data/a.jsonl"))
        val local = emptyList<SyncEntry>()
        val remote = listOf(e("data/a.jsonl"))

        val plan = SyncPlanner.plan(base, local, remote)

        assertTrue(plan.toPull.isEmpty())
        assertTrue(plan.toPush.isEmpty())
        assertEquals(1, plan.untracked.size)
        assertEquals(SyncUntracked.Side.REMOTE_ONLY, plan.untracked.single().side)
        assertTrue(plan.mustAskUser)
    }

    @Test
    fun remoteMissingAsksInsteadOfDeletingLocal() {
        val base = mapOf("data/a.jsonl" to e("data/a.jsonl"))
        val local = listOf(e("data/a.jsonl"))
        val remote = emptyList<SyncEntry>()

        val plan = SyncPlanner.plan(base, local, remote)

        assertEquals(1, plan.untracked.size)
        assertEquals(SyncUntracked.Side.LOCAL_ONLY, plan.untracked.single().side)
        assertTrue(plan.toPush.isEmpty())
    }

    @Test
    fun bothMissingIsJustCleanup() {
        val base = mapOf("data/gone.jsonl" to e("data/gone.jsonl"))
        val plan = SyncPlanner.plan(base, emptyList(), emptyList())

        assertTrue(plan.toPull.isEmpty())
        assertTrue(plan.toPush.isEmpty())
        assertTrue(plan.conflicts.isEmpty())
        assertTrue(plan.untracked.isEmpty())
        assertFalse(plan.hasWork)
    }

    @Test
    fun firstSyncWithoutChoiceAsksForDirectionOnly() {
        // 2026-12-14 改口径：首次同步不再把每个文件列成待确认（真机上 1340 条没法用），
        // 而是标记「待选方向」并把两边的数量报出来。不产生任何 toPull/toPush。
        val local = listOf(e("data/a.jsonl"), e("data/b.jsonl"))
        val remote = listOf(e("data/a.jsonl"), e("data/c.jsonl"))

        val plan = SyncPlanner.plan(emptyMap(), local, remote)

        assertTrue(plan.firstSyncPending)
        assertEquals(2, plan.firstSyncLocalCount)
        assertEquals(2, plan.firstSyncRemoteCount)
        assertEquals(1, plan.firstSyncCommonCount)  // 只有 a 两边都有
        assertTrue("未选方向时不得有任何文件动作", plan.toPull.isEmpty() && plan.toPush.isEmpty())
        assertTrue("未选方向时必须拦住执行", plan.mustAskUser)
        assertFalse("未选方向不算已应用", plan.firstSyncApplied)
    }

    @Test
    fun firstSyncWithRemoteChoicePullsEverythingRemoteHas() {
        // a 两端内容相同 → 跳过（续传靠这条，见 partialBaselineStillCountsAsFirstSync）
        // b 仅本地 → 列为待确认，不自动删
        // c 仅云端 → 拉下来
        val local = listOf(e("data/a.jsonl"), e("data/b.jsonl"))
        val remote = listOf(e("data/a.jsonl"), e("data/c.jsonl"))

        val plan = SyncPlanner.plan(emptyMap(), local, remote, SyncUntracked.Side.REMOTE_ONLY)

        assertEquals(listOf("data/c.jsonl"), plan.toPull.map { it.key })
        assertTrue(plan.toPush.isEmpty())
        assertEquals(1, plan.untracked.size)
        assertEquals("data/b.jsonl", plan.untracked.single().key)
        assertFalse(plan.firstSyncPending)
        // 2026-12-14：选定方向后的计划要标记成「首次已应用」，
        // 界面文案据此说「覆盖」而不是「比手机新」
        assertTrue(plan.firstSyncApplied)
    }

    @Test
    fun firstSyncWithLocalChoicePushesEverythingLocalHas() {
        val local = listOf(e("data/a.jsonl"), e("data/b.jsonl"))
        val remote = listOf(e("data/a.jsonl"), e("data/c.jsonl"))

        val plan = SyncPlanner.plan(emptyMap(), local, remote, SyncUntracked.Side.LOCAL_ONLY)

        // 以本地为准：b 推上去；a 两端一致跳过；c 只在云端，列为待确认
        assertEquals(listOf("data/b.jsonl"), plan.toPush.map { it.key })
        assertTrue(plan.toPull.isEmpty())
        assertEquals(1, plan.untracked.size)
        assertEquals("data/c.jsonl", plan.untracked.single().key)
    }

    @Test
    fun partialBaselineStillCountsAsFirstSync() {
        // 2026-12-14：断点续传的关键。首次同步每批成功都会写基线，
        // 中断后基线已经非空。此时必须继续按「首次同步」处理，
        // 否则剩下的文件会被判成「仅存在于一端」拦下来，永远传不完。
        val halfSynced = mapOf("data/a.jsonl" to e("data/a.jsonl"))
        // a 已传完（两端一致）；b 云端那份更大，还没落到本地
        val local = listOf(e("data/a.jsonl"), e("data/b.jsonl", size = 100))
        val remote = listOf(e("data/a.jsonl"), e("data/b.jsonl", size = 200), e("data/c.jsonl"))

        val plan = SyncPlanner.plan(
            baseline = halfSynced,
            local = local,
            remote = remote,
            firstSyncChoice = SyncUntracked.Side.REMOTE_ONLY,
            initialSyncDone = false,
        )

        assertFalse("首次未完成，不能当作已选方向后的首次计划", plan.firstSyncPending)
        assertTrue(plan.firstSyncApplied)
        // a 两端已一致（上一轮传完），必须跳过，否则续传等于没做
        assertEquals("只补还没传的 b 与 c",
            listOf("data/b.jsonl", "data/c.jsonl"), plan.toPull.map { it.key })
        assertTrue("首次同步不该产生「仅存在于一端」的拦截", plan.untracked.isEmpty())
    }

    @Test
    fun completedFirstSyncHandsOverToDailyComparison() {        val base = mapOf("data/a.jsonl" to e("data/a.jsonl"))
        val local = listOf(e("data/a.jsonl", mtime = 2_000_000))
        val remote = listOf(e("data/a.jsonl"))

        val plan = SyncPlanner.plan(base, local, remote, initialSyncDone = true)

        assertFalse(plan.firstSyncApplied)
        assertFalse(plan.firstSyncPending)
        assertEquals(listOf("data/a.jsonl"), plan.toPush.map { it.key })
    }

    @Test
    fun sizeDiffersMeansChanged() {
        val a = e("k", size = 100)
        val b = e("k", size = 101)
        assertTrue(SyncPlanner.differs(a, b))
    }

    @Test
    fun mtimeWithinToleranceIsSame() {
        val a = e("k", mtime = 1_000_000)
        val b = e("k", mtime = 1_000_500)
        assertFalse("一秒内的差是两端时钟粗化，不该判为改过", SyncPlanner.differs(a, b))
    }

    @Test
    fun mtimeBeyondToleranceIsChanged() {
        val a = e("k", mtime = 1_000_000)
        val b = e("k", mtime = 1_000_000 + SyncEntry.MTIME_TOLERANCE_MS + 1)
        assertTrue(SyncPlanner.differs(a, b))
    }

    @Test
    fun shaBreaksTieWhenBothPresent() {
        val a = e("k", sha = "aaa")
        val b = e("k", sha = "bbb")
        assertTrue(SyncPlanner.differs(a, b))
    }

    @Test
    fun missingShaFallsBackToSizeAndTime() {
        // 一边没算哈希时不能因为「拿不到哈希」就判不同，否则每次同步都重传
        val a = e("k", sha = null)
        val b = e("k", sha = "bbb")
        assertFalse(SyncPlanner.differs(a, b))
    }

    @Test
    fun sameContentDifferentMtimeIsUnchanged() {
        // 2026-12-14 的核心口径：两端文件的 mtime 天然不同（各自落盘时间），
        // 内容一致就是同一份文件，不能因为时间差判成改过——否则同步永远收敛不了。
        val a = e("k", mtime = 1_000_000, sha = "same-hash")
        val b = e("k", mtime = 9_999_999, sha = "same-hash")
        assertFalse("时间差 2.5 小时但内容相同，不该判为改过", SyncPlanner.differs(a, b))
    }

    @Test
    fun syncedFilesAreNotListedAgainOnNextComparison() {
        // 真实场景回归：刚下完的一轮，基线/l 本地/云端三者内容一致，
        // 只是 mtime 各不相同。下一轮比对必须一个都不列出来。
        val base = mapOf("data/a.jsonl" to e("data/a.jsonl", mtime = 1_000, sha = "h1"))
        val local = listOf(e("data/a.jsonl", mtime = 5_000_000, sha = "h1"))
        val remote = listOf(e("data/a.jsonl", mtime = 2_000, sha = "h1"))

        val plan = SyncPlanner.plan(base, local, remote, initialSyncDone = true)

        assertTrue("不该再要求下载", plan.toPull.isEmpty())
        assertTrue("不该再要求上传", plan.toPush.isEmpty())
        assertTrue(plan.conflicts.isEmpty())
        assertFalse(plan.hasWork)
    }

    @Test
    fun planIsSortedForStableOutput() {
        // 本地都改过、对端都没改 → 全部进 toPush，且按键排序。
        // 2026-12-14 修：原来对端也设成「变过」，按规则那是冲突，测的其实是错的东西。
        val base = mapOf(
            "data/z" to e("data/z", mtime = 1_000_000),
            "data/a" to e("data/a", mtime = 1_000_000),
            "data/m" to e("data/m", mtime = 1_000_000),
        )
        val local = base.values.map { it.copy(mtimeUtc = 9_000_000) }
        val remote = base.values.toList()

        val plan = SyncPlanner.plan(base, local, remote)

        assertEquals(listOf("data/a", "data/m", "data/z"), plan.toPush.map { it.key })
        assertTrue(plan.conflicts.isEmpty())
    }
}
