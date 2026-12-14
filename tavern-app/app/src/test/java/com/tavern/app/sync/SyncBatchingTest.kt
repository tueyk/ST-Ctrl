package com.tavern.app.sync

import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test

/**
 * 分批规则。
 *
 * 2026-12-14 加：分批原来是服务端才有的逻辑，App 端一口气传完才写基线，
 * 中断就要重传。现在两端用同一套规则，这里钉住边界行为。
 */
class SyncBatchingTest {

    private fun e(key: String, size: Long) = SyncEntry(key = key, size = size, mtimeUtc = 1)

    @Test
    fun smallFilesPackIntoOneBatch() {
        val entries = (1..10).map { e("data/f$it", 1024) }
        val batches = SyncBatching.plan(entries)
        assertEquals(1, batches.size)
        assertEquals(entries.size, batches[0].entries.size)
    }

    @Test
    fun fileCountCapIsRespected() {
        val entries = (1..450).map { e("data/f$it", 1) }
        val batches = SyncBatching.plan(entries)
        assertTrue(batches.all { it.entries.size <= SyncBatching.MAX_BATCH_FILES })
        // 每个文件都要出现在某一批里，不丢也不重
        assertEquals(entries.size, batches.sumOf { it.entries.size })
    }

    @Test
    fun byteCapIsRespected() {
        val quarter = SyncBatching.MAX_BATCH_BYTES / 4
        val entries = (1..8).map { e("data/f$it", quarter) }
        val batches = SyncBatching.plan(entries)
        assertTrue(batches.all { it.bytes <= SyncBatching.MAX_BATCH_BYTES })
    }

    @Test
    fun oversizedFileGetsItsOwnBatch() {
        val entries = listOf(
            e("data/small", 10),
            e("data/huge", SyncBatching.MAX_BATCH_BYTES + 1),
            e("data/small2", 10),
        )
        val batches = SyncBatching.plan(entries)
        val hugeBatch = batches.single { it.entries.any { x -> x.key == "data/huge" } }
        assertEquals("超大文件不能与别人拼批，否则上限形同虚设", 1, hugeBatch.entries.size)
    }

    @Test
    fun emptyInputYieldsNoBatch() {
        assertTrue(SyncBatching.plan(emptyList()).isEmpty())
    }
}
