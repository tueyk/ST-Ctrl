package com.tavern.app.sync

/**
 * 分批：把待传清单切成若干批。
 *
 * 与服务端 `transfer.plan_batches` 同一套规则（危晓 2026-12-12 裁定，C 方案）：
 * 单批不超过 50 MB、不超过 200 个文件，取先到者。
 *
 * 2026-12-14 加：原来是「一口气算完 1337 个文件、全部成功才写基线」，
 * 中途断掉重跑会把传过的重新传一遍。按批走之后每批成功就落地进度，
 * 中断后重跑只补没传的。
 *
 * 纯逻辑，可在 JVM 单测里跑。
 */
object SyncBatching {

    const val MAX_BATCH_BYTES = 50L * 1024 * 1024
    const val MAX_BATCH_FILES = 200

    data class Batch(val entries: List<SyncEntry>) {
        val bytes: Long get() = entries.sumOf { it.size }
    }

    /**
     * 切批。
     *
     * 单个文件就超 50 MB 的，自己单独成一批：切不开传输流，只能整传。
     * 这是刻意的——若为了守上限把小文件先塞满，大文件永远轮不到，比超批更糟。
     */
    fun plan(entries: List<SyncEntry>): List<Batch> {
        if (entries.isEmpty()) return emptyList()

        val out = mutableListOf<Batch>()
        var current = mutableListOf<SyncEntry>()
        var currentBytes = 0L

        fun flush() {
            if (current.isNotEmpty()) {
                out += Batch(current)
                current = mutableListOf()
                currentBytes = 0L
            }
        }

        for (e in entries) {
            if (e.size > MAX_BATCH_BYTES) {
                flush()
                out += Batch(listOf(e))
                continue
            }
            if (current.isNotEmpty() &&
                (current.size >= MAX_BATCH_FILES || currentBytes + e.size > MAX_BATCH_BYTES)
            ) {
                flush()
            }
            current += e
            currentBytes += e.size
        }
        flush()
        return out
    }
}
