package com.tavern.app.sync

import android.content.Context
import com.tavern.app.node.NodeRunner
import com.tavern.app.node.NodeState
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.withContext
import java.io.File

/**
 * 把 [SyncPlan] 执行成真实的文件操作。
 *
 * 三条硬约束：
 *   1. **写 data/ 之前必须停 Node**。RestoreScreen 的做法是停进程并等端口释放
 *      （最长 10 秒），否则 Node 还在往 data/ 写聊天，会互相覆盖或写半截。
 *      同步沿用同一套：停 → 写 → 起。云端那份不用停：服务端写入是
 *      tmp + os.replace 的原子替换，运行中的酒馆读到的要么整份旧、要么整份新。
 *   2. **冲突与未跟踪一律不执行**。执行器只做下载 / 上传，其余交给界面问人。
 *   3. **按批落地**。每批传完就把这批的进度写进基线，中断后重跑只补没传的。
 *
 * 这一层依赖 Android（Context / NodeRunner），所以不进 JVM 单测；
 * 判定逻辑在 SyncPlanner、分批规则在 SyncBatching，那两处有测试。
 */
class SyncExecutor(
    private val context: Context,
    private val libraryDir: String,
    private val client: SyncClient,
) {

    /** 只做哪个方向。界面叫「下载云端数据」与「上传本地变更」，两个动作不合并。 */
    enum class Direction { DOWNLOAD, UPLOAD }

    /**
     * 进度快照。界面据此画进度条。
     *
     * 2026-12-14 定（危晓选方案 A）：界面只需三行——
     * 进度条、「已获取 37/1337 个文件 · 58 MB / 461 MB」、「当前：预设「狐神抚」」。
     * 批次号是内部实现，不进界面，所以这里不带。
     *
     * @param totalBytes 这次要传的总体积，用于算比例
     * @param doneBytes  已完成体积（增量累加，含当前文件已传部分）
     * @param uploading  true 表示上传方向，界面动词据此选「已上传 / 已获取」
     * @param failed     目前失败的个数，界面据此提示可以重试
     */
    data class Progress(
        val totalFiles: Int = 0,
        val doneFiles: Int = 0,
        val totalBytes: Long = 0L,
        val doneBytes: Long = 0L,
        val currentFile: String = "",
        val uploading: Boolean = false,
        val failed: Int = 0,
    ) {
        /** 0f..1f。体积未知时退回按文件数算，保证条不会一直停在 0。 */
        val fraction: Float get() = when {
            totalBytes > 0L -> (doneBytes.toDouble() / totalBytes).coerceIn(0.0, 1.0).toFloat()
            totalFiles > 0 -> (doneFiles.toDouble() / totalFiles).coerceIn(0.0, 1.0).toFloat()
            else -> 0f
        }
    }

    data class Outcome(
        val downloaded: Int = 0,
        val uploaded: Int = 0,
        val failed: List<Pair<String, String>> = emptyList(),
        /** 有任一批成功落盘过基线。中途失败时也为 true——已完成的不会重传。 */
        val baselineUpdated: Boolean = false,
    )

    /**
     * 执行一次单方向同步。
     *
     * @param isInitialSync 这次是不是首次全量同步。是的话，全部批次成功后
     *                      才把「首次已完成」写进基线；中途失败则保持未完成，
     *                      下次进来接着传，不会把剩下的当成「仅存在于一端」。
     * @param onProgress 进度回调。**在 IO 线程触发**，已按 100 毫秒节流；
     *                   界面侧直接写快照状态即可，不需要自己再控频。
     */
    suspend fun execute(
        plan: SyncPlan,
        currentBaseline: Map<String, SyncEntry>,
        direction: Direction,
        isInitialSync: Boolean = false,
        onProgress: (Progress) -> Unit = {},
    ): Outcome = withContext(Dispatchers.IO) {
        if (plan.conflicts.isNotEmpty() || plan.untracked.isNotEmpty()) {
            throw IllegalStateException("有冲突或未跟踪项时不得直接执行，必须先让人决定")
        }
        val targets = when (direction) {
            Direction.DOWNLOAD -> plan.toPull
            Direction.UPLOAD -> plan.toPush
        }
        if (targets.isEmpty()) {
            return@withContext Outcome(baselineUpdated = false)
        }

        val batches = SyncBatching.plan(targets)
        val totalBytes = targets.sumOf { it.size }
        val totalFiles = targets.size

        var doneFiles = 0
        var doneBytes = 0L
        var batchIndex = 0
        val failed = mutableListOf<Pair<String, String>>()
        var baseline = LinkedHashMap<String, SyncEntry>(currentBaseline)
        var anyBaselineSaved = false

        // 节流：1337 个文件、每块 16 KB 都刷一次界面会把主线程压满。
        // 但换文件时必须立刻刷——否则「当前」那一行会落后好几百毫秒，
        // 看着像卡在旧文件上。
        var lastEmitAt = 0L
        var lastEmittedCurrent = ""
        fun emit(current: String = "", force: Boolean = false) {
            val now = System.currentTimeMillis()
            val fileChanged = current != lastEmittedCurrent
            if (!force && !fileChanged && now - lastEmitAt < 100L) return
            lastEmitAt = now
            lastEmittedCurrent = current
            onProgress(
                Progress(
                    totalFiles = totalFiles,
                    doneFiles = doneFiles,
                    totalBytes = totalBytes,
                    doneBytes = doneBytes,
                    currentFile = current,
                    uploading = direction == Direction.UPLOAD,
                    failed = failed.size,
                )
            )
        }

        val filesDir = context.filesDir.absolutePath
        emit(force = true)

        stopNodeForWrite()
        try {
            for (batch in batches) {
                batchIndex++
                var batchOk = true

                for (entry in batch.entries) {
                    emit(entry.key)
                    // 失败的文件不补字节数：进度条停在实际传到的位置是诚实的，
                    // 虚报会让最后停在 100% 而实际有文件没传。
                    val result = if (direction == Direction.DOWNLOAD) {
                        downloadOne(entry, filesDir) { written ->
                            doneBytes += written
                            emit(entry.key)
                        }
                    } else {
                        uploadOne(entry, filesDir) { sent ->
                            doneBytes += sent
                            emit(entry.key)
                        }
                    }
                    if (result.error == null) {
                        doneFiles++
                        // 基线立刻记下这次同步后的状态（含哈希）：
                        // 有哈希时比对只认内容，两端 mtime 不同也不影响。
                        result.synced?.let { baseline[it.key] = it }
                    } else {
                        batchOk = false
                        failed += entry.key to result.error
                        // 失败要立刻可见，不然用户看着条还在动，不知道已经有文件没传成。
                        emit(force = true)
                    }
                }

                // 每批成功就落地，这是断点续传的关键：中断后重跑，
                // 这批的文件已在基线里，会被判成「未变」而不重传。
                if (batchOk) {
                    SyncStore(context).saveBaseline(
                        baseline,
                        direction = direction.name.lowercase(),
                    )
                    anyBaselineSaved = true
                }
                // 批次号不进界面（用户不知道「批」是什么），这里只强制刷一次快照。
                emit(force = true)
            }
        } finally {
            startNodeAfterWrite()
            emit(force = true)
        }

        // 首次全量同步：全部批次都成功才算完成，完成后才转入日常比对。
        // 中途失败时保持「未完成」，下次进来继续按原方向补传——
        // 已经写进基线的文件会被判为「未变」，不会重传。
        if (isInitialSync && failed.isEmpty() && anyBaselineSaved) {
            SyncStore(context).saveBaseline(
                baseline,
                direction = direction.name.lowercase(),
                initialSyncDone = true,
                pendingDirection = "",
            )
        }

        Outcome(
            downloaded = if (direction == Direction.DOWNLOAD) doneFiles else 0,
            uploaded = if (direction == Direction.UPLOAD) doneFiles else 0,
            failed = failed,
            baselineUpdated = anyBaselineSaved,
        )
    }

    /**
     * 单个文件的传输结果。
     *
     * @param error  失败原因；null 表示成功
     * @param synced 成功时这条文件同步后的状态（含 sha256），直接进基线。
     *               2026-12-14 加：基线必须带哈希，否则下次比对只能退回 mtime，
     *               而两端 mtime 天然不同，会永远判成有更新。
     */
    private data class TransferResult(val error: String?, val synced: SyncEntry?)

    /** 下载一个文件并校验内容。 */
    private suspend fun downloadOne(
        entry: SyncEntry,
        filesDir: String,
        onBytes: (Long) -> Unit,
    ): TransferResult {
        val dest = SyncPaths.toAppPath(filesDir, libraryDir, entry.key)
            ?: return TransferResult("本地无对应位置", null)
        return try {
            client.download(entry.key, File(dest), entry.sha256, onBytes)
            // 校验通过说明本地内容与远端一致，基线就用远端那条记录
            // （它的 sha256 是权威值，mtime 不参与后续比对）。
            TransferResult(null, entry)
        } catch (e: Exception) {
            TransferResult(e.message ?: "下载失败", null)
        }
    }

    /** 上传一个文件；服务端校验哈希后落位，返回内容哈希。 */
    private suspend fun uploadOne(
        entry: SyncEntry,
        filesDir: String,
        onBytes: (Long) -> Unit,
    ): TransferResult {
        val src = SyncPaths.toAppPath(filesDir, libraryDir, entry.key)
            ?: return TransferResult("本地无对应位置", null)
        val file = File(src)
        if (!file.isFile) return TransferResult("本地文件不存在", null)
        return try {
            val sha = client.upload(entry.key, file.readBytes(), onBytes)
            TransferResult(
                null,
                SyncEntry(
                    key = entry.key,
                    size = file.length(),
                    mtimeUtc = file.lastModified(),
                    sha256 = sha,
                ),
            )
        } catch (e: Exception) {
            TransferResult(e.message ?: "上传失败", null)
        }
    }

    // ---------- Node 生命周期 ----------
    //
    // 用 requestStop / requestStart 这对 IPC 方法，不用 NodeRunner.start(params)：
    // 后者要完整的 StartParams，那是启动路径的事；同步只需要「停一下、再起来」。
    // Node 跑在 :node 进程里，主进程从不直接调 JNI，全靠这对方法转达。

    private suspend fun stopNodeForWrite() {
        NodeRunner.requestStop(context)
        val port = NodeState.port.value
        val deadline = System.currentTimeMillis() + 10_000L
        while (System.currentTimeMillis() < deadline && NodeRunner.isPortOpen(port)) {
            delay(150)
        }
    }

    private fun startNodeAfterWrite() {
        try {
            NodeRunner.requestStart(context)
        } catch (_: Exception) {
            // 起不来不在同步范围内，界面会照常显示 Node 状态
        }
    }
}
