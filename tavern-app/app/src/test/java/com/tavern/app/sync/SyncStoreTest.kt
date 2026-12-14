package com.tavern.app.sync

import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import java.io.File

/**
 * 基线的读写与兼容。
 *
 * 2026-12-14 加：断点续传引入 [SyncStore.Baseline.initialSyncDone] 与
 * [SyncStore.Baseline.pendingDirection]，这两条要能被读取、也要能兼容旧基线。
 * 用临时文件跑，不依赖 Android 的 Context。
 */
class SyncStoreTest {

    private lateinit var dir: File
    private lateinit var store: SyncStore

    @Before
    fun setUp() {
        dir = File.createTempFile("stctrl-baseline", "").let {
            it.delete()
            it.mkdirs()
            it
        }
        store = SyncStore(File(dir, "sync-baseline.json"))
    }

    @After
    fun tearDown() {
        dir.deleteRecursively()
    }

    private fun entry(key: String, size: Long = 10) =
        SyncEntry(key = key, size = size, mtimeUtc = 1_000)

    @Test
    fun emptyWhenNoFile() {
        val b = store.load()
        assertTrue(b.entries.isEmpty())
        assertFalse("没有基线就是首次同步未完成", b.initialSyncDone)
    }

    @Test
    fun roundTripsResumeFlags() {
        store.saveBaseline(
            mapOf("data/a" to entry("data/a")),
            direction = "download",
            initialSyncDone = true,
            pendingDirection = "remote_only",
        )

        val b = store.load()

        assertEquals(setOf("data/a"), b.entries.keys)
        assertTrue(b.initialSyncDone)
        assertEquals("remote_only", b.pendingDirection)
        assertEquals("download", b.lastDirection)
    }

    @Test
    fun batchWriteKeepsExistingFlags() {
        store.saveBaseline(
            mapOf("data/a" to entry("data/a")),
            direction = "download",
            initialSyncDone = false,
            pendingDirection = "remote_only",
        )
        // 分批写入时只更新条目，不该把标志冲掉
        store.saveBaseline(
            mapOf("data/a" to entry("data/a"), "data/b" to entry("data/b")),
            direction = "download",
        )

        val b = store.load()

        assertFalse("首次完成标志不能被分批写入清掉", b.initialSyncDone)
        assertEquals("进行中的方向要保留", "remote_only", b.pendingDirection)
        assertEquals(2, b.entries.size)
    }

    @Test
    fun legacyBaselineWithoutFlagsCountsAsCompleted() {
        // 旧版本写出的基线没有这两个字段；它有内容就说明当时是全量同步完成的。
        // 不这样兼容的话，装上新版本会把已完成的同步误判成首次，又叫用户二选一。
        File(dir, "sync-baseline.json").writeText(
            """
            {"entries":[{"key":"data/a","size":10,"mtimeUtc":1000,"sha256":null}],
             "lastSyncedUtc":123,"lastDirection":"pull"}
            """.trimIndent()
        )

        val b = store.load()

        assertTrue("旧基线应视为首次已完成", b.initialSyncDone)
        assertEquals("", b.pendingDirection)
        assertEquals(1, b.entries.size)
    }
}
