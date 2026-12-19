package com.tavern.app.sync

import android.content.Context
import com.tavern.app.node.NodeRunner
import com.tavern.app.node.NodeState
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.delay
import kotlinx.coroutines.withContext
import org.json.JSONObject
import java.io.File
import java.io.FileOutputStream
import java.io.IOException
import java.util.UUID

/**
 * 把同步计划执行成真实的文件/网络操作，并维护 journal、progress 与回滚点。
 *
 * 生命周期口径（见《20261215-1057-大肥鱼-同步快照与回滚设计》）：
 *   - 下载：写 PREPARING → 确认停稳 Node → 拍本地同步范围快照 → 写 TRANSFERRING/进度
 *     → 按批传输并逐文件写进度 → 全部成功后 final-baseline → COMMITTING 分步提交。
 *   - 上传：staging/基线副本 + PREPARING → begin/status 轮询到 ACTIVE → 带 X-Sync-Session
 *     逐文件 PUT 并写进度 → 全部成功后 staging-final → commit → 本地基线/retained 配对。
 *   - 单批失败只对本批失败的可重试文件自动重试最多 2 轮（1s、3s）；仍失败/取消只转 PAUSED。
 *   - 只有用户明确调用 [abandonAndRollback] 才执行下载暂存快照恢复或云端 abort；
 *     手动回滚分别走 [manualRollbackLocal] / [manualRollbackCloud]。
 *   - 本类不依赖进程内计划，所有恢复/续传都从 journal + progress 与两端当前状态重新核对。
 *
 * 依赖 Android（Context / NodeRunner），所以不进 JVM 单测；纯逻辑在 [SyncActionPolicy]。
 */
class SyncExecutor(
    context: Context,
    private val libraryDir: String,
    private val client: SyncClient? = null,
) {
    private val context: Context = context.applicationContext

    /** 只做哪个方向。界面叫「下载云端数据」与「上传本地变更」，两个动作不合并。 */
    enum class Direction { DOWNLOAD, UPLOAD }

    enum class Stage { PREPARING, TRANSFERRING, RETRYING, COMMITTING, ROLLING_BACK }

    /**
     * 进度快照。界面据此画进度条与阶段说明。
     *
     * @param stage PREPARING=准备回滚点，TRANSFERRING=传输中，RETRYING=本批失败重试中，
     *              COMMITTING=提交最终基线/回滚点，ROLLING_BACK=回滚中
     * @param note 阶段说明（给用户看，不含设备名）
     */
    data class Progress(
        val totalFiles: Int = 0,
        val doneFiles: Int = 0,
        val totalBytes: Long = 0L,
        val doneBytes: Long = 0L,
        val currentFile: String = "",
        val uploading: Boolean = false,
        val failed: Int = 0,
        val stage: Stage = Stage.TRANSFERRING,
        val note: String = "",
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
        val baselineUpdated: Boolean = false,
        val paused: Boolean = false,
        val info: UnfinishedInfo? = null,
        val message: String = "",
        val error: String? = null,
    )

    @Volatile
    private var pauseRequested: Boolean = false

    /** 用户点暂停：当前文件/等待结束后转入 PAUSED，不自动回滚。 */
    fun requestPause() {
        pauseRequested = true
    }

    private val store get() = SyncStore(context)
    private val sessions get() = SyncSessionStore(context)
    private val snapshots get() = SyncSnapshotManager(context.filesDir, libraryDir)
    private val filesDir: File get() = context.filesDir

    private class PauseRequested : Exception("已暂停")

    private data class AttemptResult(val error: Throwable? = null, val entry: SyncEntry? = null)

    private data class TransferOutcome(
        val progress: SyncSessionStore.Progress,
        val failed: List<Pair<String, String>>,
        val complete: Boolean,
    )

    // ==================== 损坏状态与安全读取 ====================

    private fun corruptText(reason: String): String =
        "同步记录已损坏，已锁定为只读错误状态，未改动任何状态数据：$reason"

    /** journal 或 progress 任一是“存在但损坏”，返回错误说明；不存在/正常返回 null。不写任何文件。 */
    private fun corruptStateMessage(): String? {
        val jr = sessions.loadJournalResult()
        if (jr is SyncSessionStore.LoadResult.Corrupt) return corruptText(jr.reason)
        val pr = sessions.loadProgressResult()
        if (pr is SyncSessionStore.LoadResult.Corrupt) return corruptText(pr.reason)
        return null
    }

    private fun journalOrNull(): SyncSessionStore.Journal? =
        when (val r = sessions.loadJournalResult()) {
            is SyncSessionStore.LoadResult.Ok -> r.value
            else -> null
        }

    private fun progressOrNull(): SyncSessionStore.Progress? =
        when (val r = sessions.loadProgressResult()) {
            is SyncSessionStore.LoadResult.Ok -> r.value
            else -> null
        }

    // ==================== 新动作 ====================

    /**
     * 开始一个全新动作。调用方必须先确认 journal 为空、目标非空且冲突/未跟踪已处理。
     * 零目标不在这里建任何状态（由 SyncManager 直接返回“无需同步”）。
     */
    suspend fun startNew(
        plan: SyncPlan,
        direction: Direction,
        onProgress: (Progress) -> Unit = {},
    ): Outcome = withContext(Dispatchers.IO) {
        pauseRequested = false
        corruptStateMessage()?.let { return@withContext Outcome(error = it) }
        when (val r = sessions.loadJournalResult()) {
            is SyncSessionStore.LoadResult.Corrupt ->
                return@withContext Outcome(error = corruptText(r.reason))
            is SyncSessionStore.LoadResult.Ok ->
                return@withContext Outcome(error = "有未完成的同步或回滚，请先处理")
            SyncSessionStore.LoadResult.Absent -> {}
        }
        val baselineRoot = store.loadRoot() ?: JSONObject()
        // 首次同步“以一端为准”：目标端独有项一并清理，形成整端对齐；日常同步不删任何一端文件。
        val deletions = if (plan.firstSyncApplied) {
            when (direction) {
                Direction.DOWNLOAD -> plan.untracked
                    .filter { it.side == SyncUntracked.Side.LOCAL_ONLY }
                    .map { it.key }
                Direction.UPLOAD -> plan.untracked
                    .filter { it.side == SyncUntracked.Side.REMOTE_ONLY }
                    .map { it.key }
            }
        } else emptyList()
        when (direction) {
            Direction.DOWNLOAD -> startDownload(plan.toPull, baselineRoot, deletions, onProgress)
            Direction.UPLOAD -> startUpload(plan.toPush, baselineRoot, deletions, onProgress)
        }
    }

    private suspend fun startDownload(
        targets: List<SyncEntry>,
        baselineRoot: JSONObject,
        deletions: List<String>,
        onProgress: (Progress) -> Unit,
    ): Outcome {
        val c = client ?: return Outcome(error = "尚未连接云端")
        if (targets.isEmpty() && deletions.isEmpty()) return Outcome(message = "无需同步")
        val cleanDeletions = deletions.distinct().sorted()
        for (key in cleanDeletions) {
            if (!SyncPathSafety.isValidSyncKey(key)) return Outcome(error = "待清理项校验失败：$key")
            try {
                SyncPathSafety.resolveAppTarget(filesDir, libraryDir, key, allowMissingRoot = true)
            } catch (ex: IOException) {
                return Outcome(error = "待清理项路径非法：$key")
            }
        }
        // fail-closed 预检：键/哈希不合法直接返回错误，不建 journal/snapshot/progress。
        val preTargets = targets.map {
            SyncSessionStore.Target(
                key = it.key,
                beforeExists = false,
                beforeSize = 0L,
                beforeSha = null,
                desiredSize = it.size,
                desiredSha = it.sha256,
            )
        }
        SyncActionPolicy.validateTargets(preTargets)?.let { msg ->
            return Outcome(error = "同步目标校验失败：$msg")
        }
        val localByKey = LinkedHashMap<String, SyncEntry>()
        for (e in targets) {
            val path = try {
                SyncPathSafety.resolveAppTarget(filesDir, libraryDir, e.key, allowMissingRoot = true)
            } catch (ex: IOException) {
                return Outcome(error = "本地目标路径非法：${ex.message}")
            }
            if (SyncPathSafety.lstat(path.toPath()) == null) continue
            if (!path.isFile) return Outcome(error = "本地目标不是普通文件：${e.key}")
            val sha = SyncScanner.sha256(path) ?: return Outcome(error = "无法计算本地文件哈希：${e.key}")
            if (!SyncActionPolicy.isValidSha256(sha)) return Outcome(error = "本地文件哈希非法：${e.key}")
            localByKey[e.key] = SyncEntry(e.key, path.length(), path.lastModified(), sha)
        }
        // beforeSha 若存在也必须合法；连同动作前状态再校验一遍。
        val checkedTargets = targets.map { e ->
            val local = localByKey[e.key]
            SyncSessionStore.Target(
                key = e.key,
                beforeExists = local != null,
                beforeSize = local?.size ?: 0L,
                beforeSha = local?.sha256,
                desiredSize = e.size,
                desiredSha = e.sha256,
            )
        }
        SyncActionPolicy.validateTargets(checkedTargets)?.let { msg ->
            return Outcome(error = "同步目标校验失败：$msg")
        }
        val snapshotId = UUID.randomUUID().toString()
        val now = System.currentTimeMillis()
        var journal = SyncSessionStore.Journal(
            phase = SyncSessionStore.Phase.PREPARING,
            action = SyncSessionStore.Action.DOWNLOAD,
            snapshotId = snapshotId,
            step = "prepare",
            startedAt = now,
            updatedAt = now,
        )
        sessions.saveJournal(journal)
        onProgress(Progress(stage = Stage.PREPARING, note = "正在准备回滚点…"))
        var nodeStopped = false
        try {
            if (pauseRequested) {
                cleanupPreparingDownload(snapshotId)
                return Outcome(message = "已暂停")
            }
            if (!stopNodeForWrite()) {
                cleanupPreparingDownload(snapshotId)
                return Outcome(error = "本机酒馆服务未能停止，同步未开始")
            }
            nodeStopped = true
            if (pauseRequested) {
                cleanupPreparingDownload(snapshotId)
                return Outcome(message = "已暂停")
            }
            val created = snapshots.create(snapshotId, "download")
            if (created.isFailure) {
                cleanupPreparingDownload(snapshotId)
                return Outcome(error = "回滚点准备失败：${created.exceptionOrNull()?.message ?: "未知错误"}")
            }
            if (pauseRequested) {
                cleanupPreparingDownload(snapshotId)
                return Outcome(message = "已暂停")
            }
            val savedTargets = targets.map { e ->
                val local = localByKey[e.key]
                SyncSessionStore.Target(
                    key = e.key,
                    beforeExists = local != null,
                    beforeSize = local?.size ?: 0L,
                    beforeSha = local?.sha256,
                    desiredSize = e.size,
                    desiredSha = e.sha256,
                )
            }
            SyncActionPolicy.validateTargets(savedTargets)?.let { msg ->
                cleanupPreparingDownload(snapshotId)
                return Outcome(error = "同步目标校验失败：$msg")
            }
            var progress = SyncSessionStore.Progress(
                action = SyncSessionStore.Action.DOWNLOAD,
                targets = savedTargets,
                done = linkedMapOf(),
                deletions = cleanDeletions,
            )
            sessions.saveProgress(progress)
            journal = journal.copy(phase = SyncSessionStore.Phase.TRANSFERRING, step = "transfer")
            sessions.saveJournal(journal)
            onProgress(baseProgress(Direction.DOWNLOAD, progress, Stage.TRANSFERRING))

            val tr = try {
                transfer(c, Direction.DOWNLOAD, progress, null, onProgress)
            } catch (pe: PauseRequested) {
                journal = journal.copy(phase = SyncSessionStore.Phase.PAUSED, step = "paused")
                sessions.saveJournal(journal)
                return pausedOutcome(journal, progressOrNull() ?: progress, message = "已暂停，可稍后继续")
            }
            progress = tr.progress
            if (!tr.complete) {
                journal = journal.copy(phase = SyncSessionStore.Phase.PAUSED, step = "paused")
                sessions.saveJournal(journal)
                return pausedOutcome(
                    journal,
                    progress,
                    message = "同步未完成，可稍后继续",
                    failed = SyncActionPolicy.remainingKeys(progress).size,
                )
            }
            if (progress.deletions.any { it !in progress.deleted }) {
                val dr = applyLocalDeletions(progress)
                progress = dr.progress
                if (dr.error != null) {
                    journal = journal.copy(phase = SyncSessionStore.Phase.PAUSED, step = "paused")
                    sessions.saveJournal(journal)
                    return pausedOutcome(journal, progress, message = "同步未完成，可稍后继续", error = dr.error)
                }
            }
            return commitDownload(journal, progress, onProgress)
        } catch (pe: PauseRequested) {
            val cur = journalOrNull() ?: journal
            if (cur.phase == SyncSessionStore.Phase.PREPARING) {
                cleanupPreparingDownload(snapshotId)
                return Outcome(message = "已暂停")
            }
            val j = cur.copy(phase = SyncSessionStore.Phase.PAUSED, step = "paused")
            sessions.saveJournal(j)
            return pausedOutcome(j, progressOrNull(), message = "已暂停，可稍后继续")
        } catch (ce: CancellationException) {
            withContext(NonCancellable) { markPausedIfTransferring() }
            throw ce
        } finally {
            if (nodeStopped) startNodeAfterWrite()
        }
    }

    private suspend fun startUpload(
        targets: List<SyncEntry>,
        baselineRoot: JSONObject,
        deletions: List<String>,
        onProgress: (Progress) -> Unit,
    ): Outcome {
        val c = client ?: return Outcome(error = "尚未连接云端")
        if (targets.isEmpty() && deletions.isEmpty()) return Outcome(message = "无需同步")
        val cleanDeletions = deletions.distinct().sorted()
        for (key in cleanDeletions) {
            if (!SyncPathSafety.isValidSyncKey(key)) return Outcome(error = "待清理项校验失败：$key")
        }
        // fail-closed 预检：键/哈希不合法直接返回错误，不建 staging/journal/progress。
        val preLocal = ArrayList<SyncEntry>()
        for (e in targets) {
            val path = try {
                SyncPathSafety.resolveAppTarget(filesDir, libraryDir, e.key, allowMissingRoot = true)
            } catch (ex: IOException) {
                return Outcome(error = "本地目标路径非法：${ex.message}")
            }
            if (SyncPathSafety.lstat(path.toPath()) == null || !path.isFile) {
                return Outcome(error = "本地文件不存在：${e.key}")
            }
            val sha = SyncScanner.sha256(path) ?: return Outcome(error = "无法计算本地文件哈希：${e.key}")
            if (!SyncActionPolicy.isValidSha256(sha)) return Outcome(error = "本地文件哈希非法：${e.key}")
            preLocal += SyncEntry(e.key, path.length(), path.lastModified(), sha)
        }
        val preTargets = preLocal.map {
            SyncSessionStore.Target(
                key = it.key,
                beforeExists = false,
                beforeSize = 0L,
                beforeSha = null,
                desiredSize = it.size,
                desiredSha = it.sha256,
            )
        }
        SyncActionPolicy.validateTargets(preTargets)?.let { msg ->
            return Outcome(error = "同步目标校验失败：$msg")
        }
        val attemptId = UUID.randomUUID().toString()
        val now = System.currentTimeMillis()
        sessions.saveCloudStaging(attemptId, attemptId, baselineRoot)
        var journal = SyncSessionStore.Journal(
            phase = SyncSessionStore.Phase.PREPARING,
            action = SyncSessionStore.Action.UPLOAD,
            snapshotId = attemptId,
            attemptId = attemptId,
            sessionId = attemptId,
            step = "prepare",
            startedAt = now,
            updatedAt = now,
        )
        sessions.saveJournal(journal)
        onProgress(Progress(uploading = true, stage = Stage.PREPARING, note = "正在准备回滚点…"))
        var nodeStopped = false
        try {
            if (!stopNodeForWrite()) {
                cleanupUploadLocal()
                return Outcome(error = "本机酒馆服务未能停止，同步未开始")
            }
            nodeStopped = true
            if (pauseRequested) {
                cleanupUploadLocal()
                return Outcome(message = "已暂停")
            }
            val remoteMap = try {
                c.manifest().associateBy { it.key }
            } catch (ce: CancellationException) {
                throw ce
            } catch (e: Exception) {
                cleanupUploadLocal()
                return Outcome(error = "无法获取云端清单：${e.message}")
            }
            val freshLocal = ArrayList<SyncEntry>()
            for (e in targets) {
                val local = localEntry(e.key)
                if (local == null) {
                    cleanupUploadLocal()
                    return Outcome(error = "本地文件不存在：${e.key}")
                }
                freshLocal += local
            }
            val savedTargets = freshLocal.map { local ->
                val remote = remoteMap[local.key]
                SyncSessionStore.Target(
                    key = local.key,
                    beforeExists = remote != null,
                    beforeSize = remote?.size ?: 0L,
                    beforeSha = remote?.sha256,
                    desiredSize = local.size,
                    desiredSha = local.sha256,
                )
            }
            SyncActionPolicy.validateTargets(savedTargets)?.let { msg ->
                cleanupUploadLocal()
                return Outcome(error = "同步目标校验失败：$msg")
            }
            var progress = SyncSessionStore.Progress(
                action = SyncSessionStore.Action.UPLOAD,
                targets = savedTargets,
                done = linkedMapOf(),
                deletions = cleanDeletions,
            )
            sessions.saveProgress(progress)
            journal = journal.copy(step = "begin")
            sessions.saveJournal(journal)

            val begin = try {
                c.begin(attemptId)
            } catch (ce: CancellationException) {
                throw ce
            } catch (e: Exception) {
                if (e is SyncClient.SyncException && e.httpStatus != null && e.httpStatus in 400..499 && e.httpStatus != 408 && e.httpStatus != 429) {
                    // 服务端明确拒绝（如 409：有别的未完成会话/回滚），本次会话没有建立。
                    cleanupUploadLocal()
                    return Outcome(error = "无法开始云端会话：${e.message}")
                }
                // 响应丢失/超时/5xx：服务端结果不明确，保留 staging 与 journal，可继续时按同 attemptId 接回。
                return pausedOutcome(
                    journal,
                    progress,
                    message = "未能确认云端会话，可稍后继续",
                    error = "无法确认云端会话：${e.message}",
                )
            }
            val beginPhase = begin.phase.uppercase().ifBlank { "SNAPSHOTTING" }
            journal = journal.copy(sessionId = attemptId, step = "await-snapshot")
            sessions.saveJournal(journal)
            val phase = when (beginPhase) {
                "ACTIVE" -> "ACTIVE"
                "FAILED", "ABORTED", "UNKNOWN" -> beginPhase
                else -> awaitActive(c, attemptId, onProgress)
            }
            when (phase) {
                "ACTIVE" -> {
                    journal = journal.copy(phase = SyncSessionStore.Phase.TRANSFERRING, step = "transfer")
                    sessions.saveJournal(journal)
                    onProgress(baseProgress(Direction.UPLOAD, progress, Stage.TRANSFERRING))
                    val tr = try {
                        transfer(c, Direction.UPLOAD, progress, attemptId, onProgress)
                    } catch (pe: PauseRequested) {
                        journal = journal.copy(phase = SyncSessionStore.Phase.PAUSED, step = "paused")
                        sessions.saveJournal(journal)
                        return pausedOutcome(journal, progressOrNull() ?: progress, message = "已暂停，可稍后继续")
                    }
                    progress = tr.progress
                    if (!tr.complete) {
                        journal = journal.copy(phase = SyncSessionStore.Phase.PAUSED, step = "paused")
                        sessions.saveJournal(journal)
                        return pausedOutcome(
                            journal,
                            progress,
                            message = "同步未完成，可稍后继续",
                            failed = SyncActionPolicy.remainingKeys(progress).size,
                        )
                    }
                    if (progress.deletions.any { it !in progress.deleted }) {
                        val dr = applyUploadDeletions(c, attemptId, progress, onProgress)
                        progress = dr.progress
                        if (dr.error != null) {
                            journal = journal.copy(phase = SyncSessionStore.Phase.PAUSED, step = "paused")
                            sessions.saveJournal(journal)
                            return pausedOutcome(journal, progress, message = "同步未完成，可稍后继续", error = dr.error)
                        }
                    }
                    return commitUpload(c, journal, progress, onProgress)
                }
                "ROLLING_BACK" -> {
                    val j = journal.copy(phase = SyncSessionStore.Phase.PAUSED, step = "paused")
                    sessions.saveJournal(j)
                    return pausedOutcome(j, progress, message = "同步未完成，可稍后继续", error = "云端正在回滚，本次上传尚未开始传输")
                }
                "COMMITTING", "SNAPSHOTTING" -> {
                    val j = journal.copy(phase = SyncSessionStore.Phase.PAUSED, step = "paused")
                    sessions.saveJournal(j)
                    return pausedOutcome(j, progress, message = "云端正在处理本次会话，可稍后继续", error = "云端会话仍在进行（${phase.lowercase()}），已保留本地状态")
                }
                "UNKNOWN" -> {
                    val j = journal.copy(phase = SyncSessionStore.Phase.PAUSED, step = "paused")
                    sessions.saveJournal(j)
                    return pausedOutcome(
                        j,
                        progress,
                        message = "无法确认云端会话状态，请核对服务端",
                        error = "云端会话状态未知（unknown），已保留本地状态，请核对服务端后再继续或放弃",
                    )
                }
                "IDLE" -> {
                    val j = journal.copy(phase = SyncSessionStore.Phase.PAUSED, step = "paused")
                    sessions.saveJournal(j)
                    return pausedOutcome(
                        j,
                        progress,
                        message = "无法确认云端会话状态，请核对服务端",
                        error = "云端当前空闲（idle），未确认本次上传会话，已保留本地状态",
                    )
                }
                "FAILED", "ABORTED" -> {
                    cleanupUploadLocal()
                    return Outcome(error = "云端回滚点准备失败（${phase.lowercase()}），未写入数据")
                }
                else -> {
                    val j = journal.copy(phase = SyncSessionStore.Phase.PAUSED, step = "paused")
                    sessions.saveJournal(j)
                    return pausedOutcome(
                        j,
                        progress,
                        message = "无法确认云端会话状态，请核对服务端",
                        error = "云端会话状态无法确认（${phase.lowercase()}），已保留本地状态",
                    )
                }
            }
        } catch (pe: PauseRequested) {
            val cur = journalOrNull() ?: journal
            if (cur.phase == SyncSessionStore.Phase.PREPARING) {
                return pausedOutcome(cur, progressOrNull(), message = "云端正在准备回滚点，可稍后继续")
            }
            val j = cur.copy(phase = SyncSessionStore.Phase.PAUSED, step = "paused")
            sessions.saveJournal(j)
            return pausedOutcome(j, progressOrNull(), message = "已暂停，可稍后继续")
        } catch (ce: CancellationException) {
            withContext(NonCancellable) { markPausedIfTransferring() }
            throw ce
        } finally {
            if (nodeStopped) startNodeAfterWrite()
        }
    }

    // ==================== 启动/进入页面时的恢复 ====================

    /**
     * App 启动或进入同步页先调用：只读 journal 决定恢复动作。
     * PREPARING(download) 清理未开始状态；PAUSED/TRANSFERRING 停在未完成；
     * COMMITTING/ROLLING_BACK 按记录步骤继续；绝不自动回滚 PAUSED 的动作。
     */
    suspend fun recoverOnEntry(onProgress: (Progress) -> Unit = {}): Outcome = withContext(Dispatchers.IO) {
        pauseRequested = false
        corruptStateMessage()?.let { return@withContext Outcome(error = it) }
        val journal = when (val r = sessions.loadJournalResult()) {
            SyncSessionStore.LoadResult.Absent -> return@withContext Outcome(message = "")
            is SyncSessionStore.LoadResult.Corrupt -> return@withContext Outcome(error = corruptText(r.reason))
            is SyncSessionStore.LoadResult.Ok -> r.value
        }
        val c = client
        when {
            journal.phase == SyncSessionStore.Phase.PREPARING && journal.action == SyncSessionStore.Action.DOWNLOAD -> {
                cleanupPreparingDownload(journal.snapshotId)
                startNodeAfterWrite()
                Outcome(message = "已清理上次未开始的同步")
            }

            journal.phase == SyncSessionStore.Phase.PREPARING && journal.action == SyncSessionStore.Action.UPLOAD -> {
                if (c == null) return@withContext pausedOutcome(journal, progressOrNull(), message = "同步未完成，需要连接云端后继续", error = "尚未连接云端")
                val sid = journal.sessionId ?: journal.attemptId
                    ?: return@withContext pausedOutcome(journal, progressOrNull(), message = "同步未完成，可稍后继续", error = "缺少上传会话 ID")
                val st = try {
                    c.status(sid)
                } catch (ce: CancellationException) {
                    throw ce
                } catch (e: Exception) {
                    return@withContext pausedOutcome(journal, progressOrNull(), message = "同步未完成，可稍后继续", error = "无法确认云端状态：${e.message}")
                }
                when (val phase = normalizePhase(st)) {
                    "SNAPSHOTTING" -> pausedOutcome(journal, progressOrNull(), message = "云端正在准备回滚点，可稍后继续")
                    "ACTIVE" -> {
                        val j = journal.copy(phase = SyncSessionStore.Phase.PAUSED, step = "paused", sessionId = sid)
                        sessions.saveJournal(j)
                        pausedOutcome(j, progressOrNull(), message = "同步未完成，可稍后继续")
                    }
                    "COMMITTED" -> {
                        val j = journal.copy(phase = SyncSessionStore.Phase.COMMITTING, step = "server-acked", sessionId = sid)
                        sessions.saveJournal(j)
                        finishUploadCommitLocal(sid, j, progressOrNull(), st.completed?.createdAt ?: st.retained?.createdAt)
                    }
                    "ROLLING_BACK" -> pausedOutcome(journal, progressOrNull(), message = "云端正在回滚，请稍后再继续", error = "云端正在回滚，本次同步尚未开始")
                    "COMMITTING" -> pausedOutcome(journal, progressOrNull(), message = "云端正在提交，可稍后继续", error = "云端会话仍在提交（committing），已保留本地状态")
                    "FAILED", "ABORTED" -> {
                        cleanupUploadLocal()
                        Outcome(error = "上次上传未建立云端会话（${phase.lowercase()}），已清理未完成状态")
                    }
                    "UNKNOWN" -> pausedOutcome(
                        journal,
                        progressOrNull(),
                        message = "无法确认云端会话状态，请核对服务端",
                        error = "云端会话状态未知（unknown），已保留本地状态，请核对服务端后再继续或放弃",
                    )
                    "IDLE" -> pausedOutcome(
                        journal,
                        progressOrNull(),
                        message = "无法确认云端会话状态，请核对服务端",
                        error = "云端当前空闲（idle），未确认上次上传会话，已保留本地状态",
                    )
                    else -> pausedOutcome(
                        journal,
                        progressOrNull(),
                        message = "无法确认云端会话状态，请核对服务端",
                        error = "云端会话状态无法确认（${phase.lowercase()}），已保留本地状态",
                    )
                }
            }

            journal.phase == SyncSessionStore.Phase.TRANSFERRING || journal.phase == SyncSessionStore.Phase.PAUSED -> {
                if (journal.phase == SyncSessionStore.Phase.TRANSFERRING) {
                    val j = journal.copy(phase = SyncSessionStore.Phase.PAUSED, step = "paused")
                    sessions.saveJournal(j)
                    return@withContext pausedOutcome(j, progressOrNull(), message = "同步未完成，可稍后继续")
                }
                pausedOutcome(journal, progressOrNull(), message = "同步未完成，可稍后继续")
            }

            journal.phase == SyncSessionStore.Phase.COMMITTING -> {
                if (journal.action == SyncSessionStore.Action.DOWNLOAD) {
                    finishDownloadCommit(journal, progressOrNull())
                } else {
                    if (c == null) return@withContext pausedOutcome(journal, progressOrNull(), message = "同步未完成，需要连接云端后继续", error = "尚未连接云端")
                    inspectUploadCommit(c, journal, retryCommit = false, onProgress = onProgress)
                }
            }

            journal.phase == SyncSessionStore.Phase.ROLLING_BACK -> continueRollback(journal, onProgress)
            else -> pausedOutcome(journal, progressOrNull(), message = "同步未完成")
        }
    }

    /**
     * 用户点「继续同步」或「重试回滚」。从 journal + progress 与两端当前状态核对后继续；
     * 发现外部变化且未确认时只返回变化列表，不修改进展。
     */
    suspend fun continueAction(
        confirmChanges: Boolean,
        onProgress: (Progress) -> Unit = {},
    ): Outcome = withContext(Dispatchers.IO) {
        pauseRequested = false
        corruptStateMessage()?.let { return@withContext Outcome(error = it) }
        val journal = when (val r = sessions.loadJournalResult()) {
            SyncSessionStore.LoadResult.Absent -> return@withContext Outcome(message = "没有未完成的同步")
            is SyncSessionStore.LoadResult.Corrupt -> return@withContext Outcome(error = corruptText(r.reason))
            is SyncSessionStore.LoadResult.Ok -> r.value
        }
        when (journal.phase) {
            SyncSessionStore.Phase.PREPARING -> {
                if (journal.action == SyncSessionStore.Action.UPLOAD) {
                    resumeUpload(journal, confirmChanges, onProgress)
                } else {
                    cleanupPreparingDownload(journal.snapshotId)
                    startNodeAfterWrite()
                    Outcome(message = "已清理上次未开始的同步")
                }
            }
            SyncSessionStore.Phase.TRANSFERRING,
            SyncSessionStore.Phase.PAUSED -> when (journal.action) {
                SyncSessionStore.Action.DOWNLOAD -> resumeDownload(journal, confirmChanges, onProgress)
                SyncSessionStore.Action.UPLOAD -> resumeUpload(journal, confirmChanges, onProgress)
                null -> pausedOutcome(journal, progressOrNull(), message = "同步未完成，可稍后继续", error = "journal 缺少动作方向")
            }
            SyncSessionStore.Phase.COMMITTING -> {
                if (journal.action == SyncSessionStore.Action.DOWNLOAD) {
                    finishDownloadCommit(journal, progressOrNull())
                } else {
                    val c = client ?: return@withContext pausedOutcome(journal, progressOrNull(), message = "同步未完成，需要连接云端后继续", error = "尚未连接云端")
                    inspectUploadCommit(c, journal, retryCommit = true, onProgress = onProgress)
                }
            }
            SyncSessionStore.Phase.ROLLING_BACK -> continueRollback(journal, onProgress)
        }
    }

    // ==================== 下载续传/提交 ====================

    private suspend fun resumeDownload(
        journalIn: SyncSessionStore.Journal,
        confirmChanges: Boolean,
        onProgress: (Progress) -> Unit,
    ): Outcome {
        val c = client ?: return pausedOutcome(journalIn, progressOrNull(), message = "同步未完成，需要连接云端后继续", error = "尚未连接云端")
        val progress0 = progressOrNull()?.takeIf { it.action == SyncSessionStore.Action.DOWNLOAD }
            ?: return pausedOutcome(journalIn, null, message = "同步未完成，只能放弃并回滚", error = "续传进度缺失或损坏，只能放弃并回滚")
        SyncActionPolicy.validateTargets(progress0.targets)?.let { msg ->
            return Outcome(error = "续传进度校验失败：$msg")
        }
        var journal = journalIn
        var nodeStopped = false
        try {
            if (!stopNodeForWrite()) {
                journal = journal.copy(phase = SyncSessionStore.Phase.PAUSED, step = "paused")
                sessions.saveJournal(journal)
                return pausedOutcome(journal, progress0, message = "同步未完成，可稍后继续", error = "本机酒馆服务未能停止，无法继续同步")
            }
            nodeStopped = true
            onProgress(baseProgress(Direction.DOWNLOAD, progress0, Stage.PREPARING, note = "正在核对两端数据…"))
            checkPause()
            val localCurrent = LinkedHashMap<String, SyncEntry>()
            for (t in progress0.targets) localEntry(t.key)?.let { localCurrent[t.key] = it }
            val remote = try {
                c.manifest().associate { it.key to SyncEntry(it.key, it.size, it.mtimeUtc, it.sha256) }
            } catch (ce: CancellationException) {
                throw ce
            } catch (e: Exception) {
                journal = journal.copy(phase = SyncSessionStore.Phase.PAUSED, step = "paused")
                sessions.saveJournal(journal)
                return pausedOutcome(journal, progress0, message = "同步未完成，可稍后继续", error = "无法获取云端清单：${e.message}")
            }
            val check = SyncActionPolicy.checkResume(progress0.targets, progress0.done, localCurrent, remote)
            if (check.changes.isNotEmpty() && !confirmChanges) {
                journal = journal.copy(phase = SyncSessionStore.Phase.PAUSED, step = "paused")
                sessions.saveJournal(journal)
                return pausedOutcome(
                    journal,
                    progress0,
                    message = "检测到两端数据有变化，请确认后继续",
                    changes = check.changes,
                    needsConfirm = true,
                    note = "确认后只补未完成或受影响的目标",
                )
            }
            var progress = SyncActionPolicy.applyCheck(progress0, check, confirmed = confirmChanges || check.changes.isEmpty())
            SyncActionPolicy.validateTargets(progress.targets)?.let { msg ->
                return Outcome(error = "续传目标校验失败：$msg")
            }
            sessions.saveProgress(progress)
            journal = journal.copy(phase = SyncSessionStore.Phase.TRANSFERRING, step = "transfer")
            sessions.saveJournal(journal)
            onProgress(baseProgress(Direction.DOWNLOAD, progress, Stage.TRANSFERRING))

            val tr = try {
                transfer(c, Direction.DOWNLOAD, progress, null, onProgress)
            } catch (pe: PauseRequested) {
                journal = journal.copy(phase = SyncSessionStore.Phase.PAUSED, step = "paused")
                sessions.saveJournal(journal)
                return pausedOutcome(journal, progressOrNull() ?: progress, message = "已暂停，可稍后继续")
            }
            progress = tr.progress
            if (!tr.complete) {
                journal = journal.copy(phase = SyncSessionStore.Phase.PAUSED, step = "paused")
                sessions.saveJournal(journal)
                return pausedOutcome(
                    journal,
                    progress,
                    message = "同步未完成，可稍后继续",
                    failed = SyncActionPolicy.remainingKeys(progress).size,
                )
            }
            if (progress.deletions.any { it !in progress.deleted }) {
                val dr = applyLocalDeletions(progress)
                progress = dr.progress
                if (dr.error != null) {
                    journal = journal.copy(phase = SyncSessionStore.Phase.PAUSED, step = "paused")
                    sessions.saveJournal(journal)
                    return pausedOutcome(journal, progress, message = "同步未完成，可稍后继续", error = dr.error)
                }
            }
            return commitDownload(journal, progress, onProgress)
        } catch (pe: PauseRequested) {
            val cur = journalOrNull() ?: journal
            val j = cur.copy(phase = SyncSessionStore.Phase.PAUSED, step = "paused")
            sessions.saveJournal(j)
            return pausedOutcome(j, progressOrNull(), message = "已暂停，可稍后继续")
        } catch (ce: CancellationException) {
            withContext(NonCancellable) { markPausedIfTransferring() }
            throw ce
        } finally {
            if (nodeStopped) startNodeAfterWrite()
        }
    }

    private suspend fun commitDownload(
        journalIn: SyncSessionStore.Journal,
        progress: SyncSessionStore.Progress,
        onProgress: (Progress) -> Unit,
    ): Outcome {
        SyncActionPolicy.validateTargets(progress.targets)?.let { msg ->
            return pausedOutcome(journalIn, progress, message = "同步未完成，可稍后继续", error = "同步目标校验失败：$msg")
        }
        val snapshotId = journalIn.snapshotId ?: return pausedOutcome(journalIn, progress, message = "同步未完成，可稍后继续", error = "缺少本地快照 ID")
        val gen = sessions.phoneGeneration(snapshotId)
        val baselineFile = File(gen, "action-baseline.json")
        if (!baselineFile.isFile) return pausedOutcome(journalIn, progress, message = "同步未完成，可稍后继续", error = "动作前基线副本缺失")
        val actionBaseline = try {
            JSONObject(baselineFile.readText())
        } catch (e: Exception) {
            return pausedOutcome(journalIn, progress, message = "同步未完成，可稍后继续", error = "动作前基线副本损坏")
        }
        val finalRoot = SyncActionPolicy.buildBaseline(
            actionBaseline, progress.done, "download", System.currentTimeMillis(), progress.skipped,
        )
        try {
            writeJsonAtomic(File(gen, "final-baseline.json"), finalRoot)
        } catch (e: Exception) {
            return pausedOutcome(journalIn, progress, message = "同步未完成，可稍后继续", error = "写最终基线失败：${e.message}")
        }
        var journal = journalIn.copy(phase = SyncSessionStore.Phase.COMMITTING, step = "finalizing")
        sessions.saveJournal(journal)
        onProgress(baseProgress(Direction.DOWNLOAD, progress, Stage.COMMITTING, note = "正在提交同步结果…"))
        return finishDownloadCommit(journal, progress)
    }

    private fun finishDownloadCommit(
        journalIn: SyncSessionStore.Journal,
        progress: SyncSessionStore.Progress?,
    ): Outcome {
        val snapshotId = journalIn.snapshotId
            ?: return pausedOutcome(journalIn, progress, message = "同步未完成，可稍后继续", error = "缺少本地快照 ID")
        var journal = journalIn
        val gen = sessions.phoneGeneration(snapshotId)
        if (journal.step != "baseline-written" && journal.step != "current-switched") {
            val finalFile = File(gen, "final-baseline.json")
            if (!finalFile.isFile) {
                return pausedOutcome(journal, progress, message = "同步未完成，可稍后继续", error = "最终基线文件缺失，无法完成提交")
            }
            try {
                store.saveRoot(JSONObject(finalFile.readText()))
            } catch (e: Exception) {
                return pausedOutcome(journal, progress, message = "同步未完成，可稍后继续", error = "写本地基线失败：${e.message}")
            }
            journal = journal.copy(step = "baseline-written")
            sessions.saveJournal(journal)
        }
        if (journal.step == "baseline-written") {
            try {
                sessions.setPhoneCurrent(snapshotId)
            } catch (e: Exception) {
                return pausedOutcome(journal, progress, message = "同步未完成，可稍后继续", error = "切换本地回滚点失败：${e.message}")
            }
            journal = journal.copy(step = "current-switched")
            sessions.saveJournal(journal)
        }
        val count = progress?.done?.size ?: 0
        sessions.clearProgress()
        sessions.clearJournal()
        cleanupPhoneGenerations(snapshotId)
        // 下载已改写本地同步范围文件：本地 size+mtime 哈希缓存必须清掉，避免返回旧哈希。
        SyncScanner.clearShaCache()
        return Outcome(
            downloaded = count,
            baselineUpdated = true,
            message = "已从云端获取 $count 个文件",
        )
    }

    // ==================== 上传续传/提交 ====================

    private suspend fun resumeUpload(
        journalIn: SyncSessionStore.Journal,
        confirmChanges: Boolean,
        onProgress: (Progress) -> Unit,
    ): Outcome {
        val c = client ?: return pausedOutcome(journalIn, progressOrNull(), message = "同步未完成，需要连接云端后继续", error = "尚未连接云端")
        val sessionId = journalIn.sessionId ?: journalIn.attemptId ?: journalIn.snapshotId
            ?: return pausedOutcome(journalIn, progressOrNull(), message = "同步未完成，可稍后继续", error = "缺少云端会话 ID")
        var journal = journalIn
        val progress0 = progressOrNull()?.takeIf { it.action == SyncSessionStore.Action.UPLOAD }
        if (progress0 != null) {
            SyncActionPolicy.validateTargets(progress0.targets)?.let { msg ->
                return Outcome(error = "续传进度校验失败：$msg")
            }
        }
        var nodeStopped = false
        try {
            // 先向服务端确认会话状态，再决定是否停 Node 读写本地文件。
            var active = false
            while (!active) {
                checkPause()
                val st = try {
                    c.status(sessionId)
                } catch (ce: CancellationException) {
                    throw ce
                } catch (e: Exception) {
                    return pausedOutcome(journalIn, progress0, message = "同步未完成，可稍后继续", error = "无法确认云端会话：${e.message}")
                }
                when (val phase = normalizePhase(st)) {
                    "SNAPSHOTTING" -> {
                        onProgress(Progress(uploading = true, stage = Stage.PREPARING, note = "云端正在准备回滚点…"))
                        delay(500)
                    }
                    "ACTIVE" -> active = true
                    "COMMITTED" -> {
                        val j = journal.copy(phase = SyncSessionStore.Phase.COMMITTING, step = "server-acked", sessionId = sessionId)
                        sessions.saveJournal(j)
                        return finishUploadCommitLocal(sessionId, j, progress0, st.completed?.createdAt ?: st.retained?.createdAt)
                    }
                    "ROLLING_BACK" -> {
                        if (journal.phase == SyncSessionStore.Phase.PREPARING) {
                            journal = journal.copy(phase = SyncSessionStore.Phase.PAUSED, step = "paused")
                            sessions.saveJournal(journal)
                        }
                        return pausedOutcome(journal, progress0, message = "同步未完成，可稍后继续", error = "云端正在回滚，请稍后再继续")
                    }
                    "COMMITTING" -> return pausedOutcome(
                        journal,
                        progress0,
                        message = "同步未完成，可稍后继续",
                        error = "云端正在提交，请稍后再继续",
                    )
                    "ABORTED", "FAILED" -> {
                        cleanupUploadLocal()
                        return Outcome(
                            error = when (phase) {
                                "ABORTED" -> "云端会话已被放弃，本次上传已终止"
                                else -> "云端会话已失败，本次上传已终止"
                            }
                        )
                    }
                    "UNKNOWN" -> return pausedOutcome(
                        journal,
                        progress0,
                        message = "无法确认云端会话状态，请核对服务端",
                        error = "云端会话状态未知（unknown），已保留本地状态，请核对服务端后再继续或放弃",
                    )
                    "IDLE" -> return pausedOutcome(
                        journal,
                        progress0,
                        message = "无法确认云端会话状态，请核对服务端",
                        error = "云端当前空闲（idle），未确认本次上传会话，已保留本地状态",
                    )
                    else -> {
                        return pausedOutcome(
                            journal,
                            progress0,
                            message = "无法确认云端会话状态，请核对服务端",
                            error = "云端会话状态无法确认（${phase.lowercase()}），已保留本地状态",
                        )
                    }
                }
            }
            if (progress0 == null) {
                return pausedOutcome(journal, null, message = "同步未完成，可稍后继续", error = "续传进度缺失或损坏，无法继续上传")
            }
            if (!stopNodeForWrite()) {
                return pausedOutcome(journal, progress0, message = "同步未完成，可稍后继续", error = "本机酒馆服务未能停止，无法继续同步")
            }
            nodeStopped = true
            onProgress(baseProgress(Direction.UPLOAD, progress0, Stage.PREPARING, note = "正在核对两端数据…"))
            checkPause()
            val localCurrent = LinkedHashMap<String, SyncEntry>()
            for (t in progress0.targets) localEntry(t.key)?.let { localCurrent[t.key] = it }
            val remoteMap = try {
                c.manifest().associate { it.key to SyncEntry(it.key, it.size, it.mtimeUtc, it.sha256) }
            } catch (ce: CancellationException) {
                throw ce
            } catch (e: Exception) {
                return pausedOutcome(journal, progress0, message = "同步未完成，可稍后继续", error = "无法获取云端清单：${e.message}")
            }
            val check = SyncActionPolicy.checkResume(progress0.targets, progress0.done, remoteMap, localCurrent)
            if (check.changes.isNotEmpty() && !confirmChanges) {
                journal = journal.copy(phase = SyncSessionStore.Phase.PAUSED, step = "paused")
                sessions.saveJournal(journal)
                return pausedOutcome(
                    journal,
                    progress0,
                    message = "检测到两端数据有变化，请确认后继续",
                    changes = check.changes,
                    needsConfirm = true,
                    note = "确认后只补未完成或受影响的目标",
                )
            }
            var progress = SyncActionPolicy.applyCheck(progress0, check, confirmed = confirmChanges || check.changes.isEmpty())
            SyncActionPolicy.validateTargets(progress.targets)?.let { msg ->
                return Outcome(error = "续传目标校验失败：$msg")
            }
            sessions.saveProgress(progress)
            journal = journal.copy(
                phase = SyncSessionStore.Phase.TRANSFERRING,
                step = "transfer",
                sessionId = sessionId,
                attemptId = journal.attemptId ?: sessionId,
            )
            sessions.saveJournal(journal)
            onProgress(baseProgress(Direction.UPLOAD, progress, Stage.TRANSFERRING))

            val tr = try {
                transfer(c, Direction.UPLOAD, progress, sessionId, onProgress)
            } catch (pe: PauseRequested) {
                journal = journal.copy(phase = SyncSessionStore.Phase.PAUSED, step = "paused")
                sessions.saveJournal(journal)
                return pausedOutcome(journal, progressOrNull() ?: progress, message = "已暂停，可稍后继续")
            }
            progress = tr.progress
            if (!tr.complete) {
                journal = journal.copy(phase = SyncSessionStore.Phase.PAUSED, step = "paused")
                sessions.saveJournal(journal)
                return pausedOutcome(
                    journal,
                    progress,
                    message = "同步未完成，可稍后继续",
                    failed = SyncActionPolicy.remainingKeys(progress).size,
                )
            }
            if (progress.deletions.any { it !in progress.deleted }) {
                val dr = applyUploadDeletions(c, sessionId, progress, onProgress)
                progress = dr.progress
                if (dr.error != null) {
                    journal = journal.copy(phase = SyncSessionStore.Phase.PAUSED, step = "paused")
                    sessions.saveJournal(journal)
                    return pausedOutcome(journal, progress, message = "同步未完成，可稍后继续", error = dr.error)
                }
            }
            return commitUpload(c, journal, progress, onProgress)
        } catch (pe: PauseRequested) {
            val cur = journalOrNull() ?: journal
            if (cur.phase == SyncSessionStore.Phase.PREPARING) {
                return pausedOutcome(cur, progress0, message = "云端正在准备回滚点，可稍后继续")
            }
            val j = cur.copy(phase = SyncSessionStore.Phase.PAUSED, step = "paused")
            sessions.saveJournal(j)
            return pausedOutcome(j, progressOrNull(), message = "已暂停，可稍后继续")
        } catch (ce: CancellationException) {
            withContext(NonCancellable) { markPausedIfTransferring() }
            throw ce
        } finally {
            if (nodeStopped) startNodeAfterWrite()
        }
    }

    private suspend fun commitUpload(
        c: SyncClient,
        journalIn: SyncSessionStore.Journal,
        progress: SyncSessionStore.Progress,
        onProgress: (Progress) -> Unit,
    ): Outcome {
        SyncActionPolicy.validateTargets(progress.targets)?.let { msg ->
            return pausedOutcome(journalIn, progress, message = "同步未完成，可稍后继续", error = "同步目标校验失败：$msg")
        }
        val sessionId = journalIn.sessionId ?: journalIn.attemptId ?: journalIn.snapshotId
            ?: return pausedOutcome(journalIn, progress, message = "同步未完成，可稍后继续", error = "缺少云端会话 ID")
        if (SyncActionPolicy.remainingKeys(progress).isNotEmpty()) {
            return pausedOutcome(journalIn, progress, message = "同步未完成，可稍后继续", error = "仍有未完成的文件，不能提交")
        }
        val staging = sessions.loadCloudStaging()
        val actionBaseline = staging?.optJSONObject("actionBaseline")
            ?: return pausedOutcome(journalIn, progress, message = "同步未完成，可稍后继续", error = "缺少上传前基线副本，无法提交")
        val finalRoot = SyncActionPolicy.buildBaseline(
            actionBaseline, progress.done, "upload", System.currentTimeMillis(), progress.skipped,
        )
        try {
            sessions.saveCloudFinalBaseline(finalRoot)
        } catch (e: Exception) {
            return pausedOutcome(journalIn, progress, message = "同步未完成，可稍后继续", error = "写最终基线失败：${e.message}")
        }
        var journal = journalIn.copy(phase = SyncSessionStore.Phase.COMMITTING, step = "finalizing", sessionId = sessionId)
        sessions.saveJournal(journal)
        onProgress(baseProgress(Direction.UPLOAD, progress, Stage.COMMITTING, note = "正在提交同步结果…"))
        return requestCommitAndFinish(c, journal, progress)
    }

    private suspend fun requestCommitAndFinish(
        c: SyncClient,
        journalIn: SyncSessionStore.Journal,
        progress: SyncSessionStore.Progress?,
    ): Outcome {
        val sessionId = journalIn.sessionId ?: journalIn.attemptId ?: journalIn.snapshotId
            ?: return pausedOutcome(journalIn, progress, message = "同步未完成，可稍后继续", error = "缺少云端会话 ID")
        var journal = journalIn
        val res = try {
            c.commit(sessionId)
        } catch (ce: CancellationException) {
            throw ce
        } catch (e: Exception) {
            if (e is SyncClient.SyncException && e.httpStatus == 409) {
                val st = try {
                    c.status(sessionId)
                } catch (ce: CancellationException) {
                    throw ce
                } catch (_: Exception) {
                    null
                }
                val phase = st?.let { normalizePhase(it) }
                if (phase == "COMMITTED") {
                    journal = journal.copy(step = "server-acked")
                    sessions.saveJournal(journal)
                    return finishUploadCommitLocal(sessionId, journal, progress, st.completed?.createdAt ?: st.retained?.createdAt)
                }
                if (phase == "ABORTED" || phase == "FAILED") {
                    cleanupUploadLocal()
                    return Outcome(error = "云端会话已${if (phase == "ABORTED") "被放弃" else "失败"}，本次上传未完成")
                }
                if (phase == "UNKNOWN") {
                    return pausedOutcome(
                        journal,
                        progress,
                        message = "提交结果无法确认，请核对服务端",
                        error = "云端会话状态未知（unknown），已保留本地状态，请核对服务端后再重试提交",
                    )
                }
                if (phase == "IDLE") {
                    return pausedOutcome(
                        journal,
                        progress,
                        message = "提交结果无法确认，请核对服务端",
                        error = "云端当前空闲（idle），未确认提交结果，已保留本地状态，请核对服务端",
                    )
                }
            }
            return pausedOutcome(
                journal,
                progress,
                message = "同步未完成，可稍后继续",
                error = "提交未确认：${e.message}（可点继续同步重试提交）",
            )
        }
        journal = journal.copy(step = "server-acked", sessionId = sessionId)
        sessions.saveJournal(journal)
        return finishUploadCommitLocal(sessionId, journal, progress, res.createdAt ?: res.retained?.createdAt)
    }

    private suspend fun inspectUploadCommit(
        c: SyncClient,
        journalIn: SyncSessionStore.Journal,
        retryCommit: Boolean,
        onProgress: (Progress) -> Unit,
    ): Outcome {
        val sessionId = journalIn.sessionId ?: journalIn.attemptId ?: journalIn.snapshotId
            ?: return pausedOutcome(journalIn, progressOrNull(), message = "同步未完成，可稍后继续", error = "缺少云端会话 ID")
        val progress = progressOrNull()
        val st = try {
            c.status(sessionId)
        } catch (ce: CancellationException) {
            throw ce
        } catch (e: Exception) {
            return pausedOutcome(journalIn, progress, message = "同步未完成，可稍后继续", error = "无法确认云端提交结果：${e.message}")
        }
        val phase = normalizePhase(st)
        return when (phase) {
            "COMMITTED" -> {
                var journal = journalIn
                val step = stepNameOf(journal.step)
                if (step != "server-acked" && step != "baseline-written" && step != "retained-written") {
                    journal = journal.copy(step = "server-acked")
                    sessions.saveJournal(journal)
                }
                finishUploadCommitLocal(sessionId, journal, progress, st.completed?.createdAt ?: st.retained?.createdAt)
            }
            "ACTIVE", "SNAPSHOTTING" -> {
                if (!retryCommit) {
                    return pausedOutcome(journalIn, progress, message = "同步未完成，可稍后继续", note = "云端提交尚未确认")
                }
                if (progress == null || SyncActionPolicy.remainingKeys(progress).isNotEmpty()) {
                    return pausedOutcome(journalIn, progress, message = "同步未完成，可稍后继续", error = "传输进度不完整，无法完成提交")
                }
                if (sessions.loadCloudFinalBaseline() == null) {
                    val actionBaseline = sessions.loadCloudStaging()?.optJSONObject("actionBaseline")
                        ?: return pausedOutcome(journalIn, progress, message = "同步未完成，可稍后继续", error = "缺少最终基线副本")
                    sessions.saveCloudFinalBaseline(
                        SyncActionPolicy.buildBaseline(
                            actionBaseline, progress.done, "upload", System.currentTimeMillis(), progress.skipped,
                        )
                    )
                }
                var journal = journalIn
                journal = journal.copy(phase = SyncSessionStore.Phase.COMMITTING, step = "finalizing", sessionId = sessionId)
                sessions.saveJournal(journal)
                onProgress(baseProgress(Direction.UPLOAD, progress, Stage.COMMITTING, note = "正在提交同步结果…"))
                requestCommitAndFinish(c, journal, progress)
            }
            "ABORTED", "FAILED" -> {
                cleanupUploadLocal()
                Outcome(error = "云端会话已${if (phase == "ABORTED") "被放弃" else "失败"}，本次上传未完成")
            }
            "UNKNOWN" -> pausedOutcome(
                journalIn,
                progress,
                message = "无法确认云端提交结果，请核对服务端",
                error = "云端会话状态未知（unknown），已保留本地状态，请核对服务端后再继续或重试提交",
            )
            "IDLE" -> pausedOutcome(
                journalIn,
                progress,
                message = "无法确认云端提交结果，请核对服务端",
                error = "云端当前空闲（idle），未确认提交结果，已保留本地状态，请核对服务端",
            )
            "COMMITTING" -> pausedOutcome(journalIn, progress, message = "同步未完成，可稍后继续", error = "云端正在提交，请稍后重试")
            "ROLLING_BACK" -> pausedOutcome(journalIn, progress, message = "同步未完成，可稍后继续", error = "云端正在回滚，请稍后再试")
            else -> pausedOutcome(journalIn, progress, message = "同步未完成，可稍后继续", error = "云端会话状态异常：${phase.lowercase()}")
        }
    }

    private fun finishUploadCommitLocal(
        sessionId: String,
        journalIn: SyncSessionStore.Journal,
        progress: SyncSessionStore.Progress?,
        createdAtHint: Long? = null,
    ): Outcome {
        var journal = journalIn
        val step = stepNameOf(journal.step).ifBlank { "finalizing" }
        try {
            if (step != "baseline-written" && step != "retained-written") {
                if (step != "server-acked") {
                    // 还没记录服务端已确认提交：finalizing 阶段直接进入本地完成步骤是不安全的。
                    return pausedOutcome(journal, progress, message = "同步未完成，可稍后继续", error = "提交尚未确认")
                    }
                    val finalRoot = sessions.loadCloudFinalBaseline() ?: run {
                        val baseline = sessions.loadCloudStaging()?.optJSONObject("actionBaseline")
                        val done = progress?.done
                        if (baseline == null || done == null) {
                            return pausedOutcome(journal, progress, message = "同步未完成，可稍后继续", error = "缺少最终基线副本，无法完成本地入账")
                        }
                        SyncActionPolicy.buildBaseline(
                            baseline, done, "upload", System.currentTimeMillis(), progress?.skipped ?: emptySet(),
                        )
                    }
                try {
                    store.saveRoot(finalRoot)
                } catch (e: Exception) {
                    return pausedOutcome(journal, progress, message = "同步未完成，可稍后继续", error = "写本地基线失败：${e.message}")
                }
                journal = journal.copy(step = "baseline-written")
                sessions.saveJournal(journal)
            }
            if (stepNameOf(journal.step) == "baseline-written") {
                val staging = sessions.loadCloudStaging()
                val actionBaseline = staging?.optJSONObject("actionBaseline")
                val retained = sessions.loadCloudRetained()
                val alreadyPaired = retained != null && retained.optString("snapshotId") == sessionId
                if (actionBaseline == null) {
                    if (!alreadyPaired) {
                        return pausedOutcome(journal, progress, message = "同步未完成，可稍后继续", error = "缺少上传前基线副本，无法保存回滚点配对")
                    }
                } else {
                    val createdAt = createdAtHint
                        ?: retained?.takeIf { it.optString("snapshotId") == sessionId }?.optLong("createdAt")?.takeIf { it > 0L }
                        ?: journal.startedAt
                    sessions.saveCloudRetained(sessionId, createdAt, actionBaseline)
                }
                journal = journal.copy(step = "retained-written")
                sessions.saveJournal(journal)
            }
            val count = progress?.done?.size ?: 0
            sessions.clearCloudStaging()
            sessions.clearProgress()
            sessions.clearJournal()
            return Outcome(uploaded = count, baselineUpdated = true, message = "已上传 $count 个文件")
        } catch (ce: CancellationException) {
            throw ce
        } catch (e: Exception) {
            return pausedOutcome(journal, progress, message = "同步未完成，可稍后继续", error = "本地入账失败：${e.message}")
        }
    }

    // ==================== 放弃并回滚 ====================

    /**
     * 用户明确点「放弃并回滚」才调这里：下载用本次暂存快照恢复本地；上传调云端 abort。
     * 未完成动作之外的断线/失败/取消都不应走到这里。
     */
    suspend fun abandonAndRollback(onProgress: (Progress) -> Unit = {}): Outcome = withContext(Dispatchers.IO) {
        pauseRequested = false
        corruptStateMessage()?.let { return@withContext Outcome(error = it) }
        val journal = when (val r = sessions.loadJournalResult()) {
            SyncSessionStore.LoadResult.Absent -> return@withContext Outcome(message = "没有需要放弃的同步")
            is SyncSessionStore.LoadResult.Corrupt -> return@withContext Outcome(error = corruptText(r.reason))
            is SyncSessionStore.LoadResult.Ok -> r.value
        }
        if (journal.phase == SyncSessionStore.Phase.ROLLING_BACK) {
            return@withContext continueRollback(journal, onProgress)
        }
        when (journal.action) {
            SyncSessionStore.Action.DOWNLOAD -> {
                val id = journal.snapshotId ?: return@withContext Outcome(error = "缺少暂存快照 ID")
                val j = journal.copy(
                    phase = SyncSessionStore.Phase.ROLLING_BACK,
                    rollbackKind = SyncSessionStore.RollbackKind.ABANDON,
                    targetSnapshotId = id,
                    step = "rollback-start",
                )
                sessions.saveJournal(j)
                runAbandonDownloadRollback(j, onProgress)
            }
            SyncSessionStore.Action.UPLOAD -> {
                val sid = journal.sessionId ?: journal.attemptId ?: journal.snapshotId
                    ?: return@withContext Outcome(error = "缺少上传会话 ID")
                val j = journal.copy(
                    phase = SyncSessionStore.Phase.ROLLING_BACK,
                    rollbackKind = SyncSessionStore.RollbackKind.ABANDON,
                    targetSnapshotId = sid,
                    sessionId = sid,
                    step = if (journal.phase == SyncSessionStore.Phase.PREPARING) "abort-start-preparing" else "abort-start",
                )
                sessions.saveJournal(j)
                val c = client ?: return@withContext pausedOutcome(j, progressOrNull(), message = "尚未连接云端，无法放弃并回滚", error = "尚未连接云端")
                runAbandonUploadRollback(c, j, onProgress)
            }
            null -> pausedOutcome(journal, null, message = "无法放弃该状态", error = "没有可放弃的同步动作")
        }
    }

    private suspend fun runAbandonDownloadRollback(
        journalIn: SyncSessionStore.Journal,
        onProgress: (Progress) -> Unit,
    ): Outcome {
        val id = journalIn.targetSnapshotId ?: journalIn.snapshotId
            ?: return pausedOutcome(journalIn, progressOrNull(), message = "回滚未完成，可稍后重试", error = "缺少放弃回滚的快照 ID")
        var journal = journalIn
        val gen = sessions.phoneGeneration(id)
        var nodeStopped = false
        try {
            if (journal.step == "baseline-written") {
                if (sessions.phoneCurrent() != id) gen.deleteRecursively()
                sessions.clearProgress()
                sessions.clearJournal()
                startNodeAfterWrite()
                return Outcome(message = "已恢复到同步前")
            }
            if (!stopNodeForWrite()) {
                return pausedOutcome(journal, progressOrNull(), message = "回滚未完成，可稍后重试", error = "本机酒馆服务未能停止，无法回滚")
            }
            nodeStopped = true
            if (!gen.isDirectory) {
                return pausedOutcome(journal, progressOrNull(), message = "回滚未完成，可稍后重试", error = "暂存快照缺失，无法回滚")
            }
            journal = journal.copy(step = "restoring")
            sessions.saveJournal(journal)
            onProgress(Progress(stage = Stage.ROLLING_BACK, note = "正在回滚到同步前…"))
            val restored = snapshots.restore(gen)
            if (restored.isFailure) {
                return pausedOutcome(journal, progressOrNull(), message = "回滚未完成，可稍后重试", error = "恢复失败：${restored.exceptionOrNull()?.message}")
            }
            journal = journal.copy(step = "restored")
            sessions.saveJournal(journal)
            val baselineFile = File(gen, "action-baseline.json")
            if (!baselineFile.isFile) {
                return pausedOutcome(journal, progressOrNull(), message = "回滚未完成，可稍后重试", error = "动作前基线副本缺失")
            }
            val root = try {
                JSONObject(baselineFile.readText())
            } catch (e: Exception) {
                return pausedOutcome(journal, progressOrNull(), message = "回滚未完成，可稍后重试", error = "动作前基线副本损坏")
            }
            try {
                store.saveRoot(root)
            } catch (e: Exception) {
                return pausedOutcome(journal, progressOrNull(), message = "回滚未完成，可稍后重试", error = "写本地基线失败：${e.message}")
            }
            journal = journal.copy(step = "baseline-written")
            sessions.saveJournal(journal)
            if (sessions.phoneCurrent() != id) gen.deleteRecursively()
            sessions.clearProgress()
            sessions.clearJournal()
            return Outcome(message = "已恢复到同步前")
        } catch (ce: CancellationException) {
            throw ce
        } finally {
            if (nodeStopped) startNodeAfterWrite()
        }
    }

    private suspend fun runAbandonUploadRollback(
        c: SyncClient,
        journalIn: SyncSessionStore.Journal,
        onProgress: (Progress) -> Unit,
    ): Outcome {
        val sessionId = journalIn.targetSnapshotId ?: journalIn.sessionId ?: journalIn.attemptId
            ?: return pausedOutcome(journalIn, progressOrNull(), message = "回滚未完成，可稍后重试", error = "缺少上传会话 ID")
        var journal = journalIn
        var stepName = stepNameOf(journal.step).ifBlank { "abort-start" }
        try {
            if (stepName == "abort-start" || stepName == "abort-start-preparing") {
                onProgress(Progress(uploading = true, stage = Stage.ROLLING_BACK, note = "正在回滚云端暂存快照…"))
                try {
                    c.abort(sessionId)
                } catch (ce: CancellationException) {
                    throw ce
                } catch (e: Exception) {
                    if (e is SyncClient.SyncException && e.httpStatus == 409) {
                        val st = try {
                            c.status(sessionId)
                        } catch (ce: CancellationException) {
                            throw ce
                        } catch (_: Exception) {
                            null
                        }
                        val resolution = try {
                            SyncActionPolicy.applyAbortConflict(st, sessions, store)
                        } catch (ce: CancellationException) {
                            throw ce
                        } catch (ex: Exception) {
                            return pausedOutcome(
                                journal,
                                progressOrNull(),
                                message = "回滚未完成，可稍后重试",
                                error = "写本地基线失败：${ex.message}",
                            )
                        }
                        when (resolution.action) {
                            SyncActionPolicy.AbortConflictAction.FINISH_COMMIT -> {
                                // 云端已经提交，放弃不成立：按完成收尾，不重复恢复。
                                val j = journal.copy(
                                    phase = SyncSessionStore.Phase.COMMITTING,
                                    rollbackKind = SyncSessionStore.RollbackKind.NONE,
                                    step = "server-acked",
                                )
                                sessions.saveJournal(j)
                                return finishUploadCommitLocal(
                                    sessionId,
                                    j,
                                    progressOrNull(),
                                    st?.completed?.createdAt ?: st?.retained?.createdAt,
                                )
                            }
                            SyncActionPolicy.AbortConflictAction.CLEANUP_TERMINATED -> {
                                return Outcome(message = resolution.message)
                            }
                            SyncActionPolicy.AbortConflictAction.RETRY -> {
                                return pausedOutcome(
                                    journal,
                                    progressOrNull(),
                                    message = "回滚未完成，可稍后重试",
                                    error = resolution.message,
                                )
                            }
                        }
                    }
                    if (e is SyncClient.SyncException && e.httpStatus == 404 && stepName == "abort-start-preparing") {
                        // 会话从未在云端建立：没有需要云端恢复的数据。
                        stepName = "server-acked"
                    } else {
                        return pausedOutcome(journal, progressOrNull(), message = "回滚未完成，可稍后重试", error = "云端放弃回滚失败：${e.message}")
                    }
                }
                if (stepName != "server-acked") {
                    stepName = "server-acked"
                }
                journal = journal.copy(step = "server-acked")
                sessions.saveJournal(journal)
            }
            if (stepName == "server-acked") {
                try {
                    SyncActionPolicy.writeBackAbortBaseline(sessions, store)
                } catch (e: Exception) {
                    return pausedOutcome(journal, progressOrNull(), message = "回滚未完成，可稍后重试", error = "写本地基线失败：${e.message}")
                }
                journal = journal.copy(step = "baseline-written")
                sessions.saveJournal(journal)
                stepName = "baseline-written"
            }
            if (stepName == "baseline-written") {
                SyncActionPolicy.clearAbortUploadState(sessions)
                return Outcome(message = "已恢复到同步前")
            }
            return pausedOutcome(journal, progressOrNull(), message = "回滚未完成，可稍后重试", error = "未知回滚步骤：$stepName")
        } catch (ce: CancellationException) {
            throw ce
        }
    }

    // ==================== 手动回滚（分端） ====================

    /** 手动本地回滚：恢复 phone/current 指向的正式快照，消耗该本地回滚点；云端不动。 */
    suspend fun manualRollbackLocal(snapshotId: String, onProgress: (Progress) -> Unit = {}): Outcome =
        withContext(Dispatchers.IO) {
            pauseRequested = false
            corruptStateMessage()?.let { return@withContext Outcome(error = it) }
            when (val r = sessions.loadJournalResult()) {
                is SyncSessionStore.LoadResult.Corrupt -> return@withContext Outcome(error = corruptText(r.reason))
                is SyncSessionStore.LoadResult.Ok -> return@withContext Outcome(error = "有未完成的同步或回滚，不能手动回滚")
                SyncSessionStore.LoadResult.Absent -> {}
            }
            if (sessions.phoneCurrent() != snapshotId) return@withContext Outcome(error = "本地回滚点不可用")
            val now = System.currentTimeMillis()
            val journal = SyncSessionStore.Journal(
                phase = SyncSessionStore.Phase.ROLLING_BACK,
                action = null,
                rollbackKind = SyncSessionStore.RollbackKind.MANUAL_LOCAL,
                targetSnapshotId = snapshotId,
                step = "start",
                startedAt = now,
                updatedAt = now,
            )
            sessions.saveJournal(journal)
            runManualLocalRollback(journal, onProgress)
        }

    private suspend fun runManualLocalRollback(
        journalIn: SyncSessionStore.Journal,
        onProgress: (Progress) -> Unit,
    ): Outcome {
        val id = journalIn.targetSnapshotId
            ?: return pausedOutcome(journalIn, null, message = "回滚未完成，可稍后重试", error = "缺少本地回滚点 ID")
        var journal = journalIn
        val gen = sessions.phoneGeneration(id)
        val current = sessions.phoneCurrent()
        var nodeStopped = false
        try {
            if (current == null) {
                // 指针已置空：上一次回滚已消耗该点，只做清理。
                if (gen.isDirectory) gen.deleteRecursively()
                sessions.clearJournal()
                startNodeAfterWrite()
                return Outcome(message = "本地已恢复到回滚点")
            }
            if (current != id) {
                return pausedOutcome(journal, null, message = "回滚未完成，可稍后重试", error = "本地回滚点已变化，无法继续该回滚")
            }
            if (!gen.isDirectory) {
                return pausedOutcome(journal, null, message = "回滚未完成，可稍后重试", error = "本地回滚点数据缺失")
            }
            if (!stopNodeForWrite()) {
                return pausedOutcome(journal, null, message = "回滚未完成，可稍后重试", error = "本机酒馆服务未能停止，无法回滚")
            }
            nodeStopped = true
            journal = journal.copy(step = "restoring")
            sessions.saveJournal(journal)
            onProgress(Progress(stage = Stage.ROLLING_BACK, note = "正在回滚到本地回滚点…"))
            val restored = snapshots.restore(gen)
            if (restored.isFailure) {
                return pausedOutcome(journal, null, message = "回滚未完成，可稍后重试", error = "恢复失败：${restored.exceptionOrNull()?.message}")
            }
            journal = journal.copy(step = "restored")
            sessions.saveJournal(journal)
            val baselineFile = File(gen, "action-baseline.json")
            if (!baselineFile.isFile) {
                return pausedOutcome(journal, null, message = "回滚未完成，可稍后重试", error = "动作前基线副本缺失")
            }
            val root = try {
                JSONObject(baselineFile.readText())
            } catch (e: Exception) {
                return pausedOutcome(journal, null, message = "回滚未完成，可稍后重试", error = "动作前基线副本损坏")
            }
            try {
                store.saveRoot(root)
            } catch (e: Exception) {
                return pausedOutcome(journal, null, message = "回滚未完成，可稍后重试", error = "写本地基线失败：${e.message}")
            }
            journal = journal.copy(step = "baseline-written")
            sessions.saveJournal(journal)
            sessions.setPhoneCurrent(null)
            journal = journal.copy(step = "pointer-cleared")
            sessions.saveJournal(journal)
            if (gen.isDirectory) gen.deleteRecursively()
            sessions.clearJournal()
            return Outcome(message = "本地已恢复到回滚点")
        } catch (ce: CancellationException) {
            throw ce
        } finally {
            if (nodeStopped) startNodeAfterWrite()
        }
    }

    /** 手动云端回滚：用 retained 配对账本 + 云端 /rollback/apply；本地回滚点不受影响。 */
    suspend fun manualRollbackCloud(snapshotId: String, onProgress: (Progress) -> Unit = {}): Outcome =
        withContext(Dispatchers.IO) {
            pauseRequested = false
            val c = client ?: return@withContext Outcome(error = "尚未连接云端")
            corruptStateMessage()?.let { return@withContext Outcome(error = it) }
            when (val r = sessions.loadJournalResult()) {
                is SyncSessionStore.LoadResult.Corrupt -> return@withContext Outcome(error = corruptText(r.reason))
                is SyncSessionStore.LoadResult.Ok -> return@withContext Outcome(error = "有未完成的同步或回滚，不能手动回滚")
                SyncSessionStore.LoadResult.Absent -> {}
            }
            val retained = sessions.loadCloudRetained()
            if (retained == null || retained.optString("snapshotId") != snapshotId) return@withContext Outcome(error = "云端回滚点不可用")
            val requestId = UUID.randomUUID().toString()
            val now = System.currentTimeMillis()
            val journal = SyncSessionStore.Journal(
                phase = SyncSessionStore.Phase.ROLLING_BACK,
                action = null,
                rollbackKind = SyncSessionStore.RollbackKind.MANUAL_CLOUD,
                targetSnapshotId = snapshotId,
                step = "start|$requestId",
                startedAt = now,
                updatedAt = now,
            )
            sessions.saveJournal(journal)
            runManualCloudRollback(c, journal, onProgress)
        }

    private suspend fun runManualCloudRollback(
        c: SyncClient,
        journalIn: SyncSessionStore.Journal,
        onProgress: (Progress) -> Unit,
    ): Outcome {
        val snapshotId = journalIn.targetSnapshotId
            ?: return pausedOutcome(journalIn, null, message = "云端回滚未完成，可稍后重试", error = "缺少云端回滚点 ID")
        var journal = journalIn
        val existingRid = requestIdOf(journal.step)
        val requestId = existingRid ?: UUID.randomUUID().toString()
        var stepName = stepNameOf(journal.step).ifBlank { "start" }
        if (existingRid == null) {
            journal = journal.copy(step = "start|$requestId")
            sessions.saveJournal(journal)
            stepName = "start"
        }
        try {
            if (stepName == "start" || stepName == "apply-sent") {
                journal = journal.copy(step = "apply-sent|$requestId")
                sessions.saveJournal(journal)
                onProgress(Progress(stage = Stage.ROLLING_BACK, note = "正在回滚云端…"))
                try {
                    c.rollbackApply(requestId, snapshotId)
                } catch (ce: CancellationException) {
                    throw ce
                } catch (e: Exception) {
                    val msg = if (e is SyncClient.SyncException && (e.httpStatus == 409 || e.httpStatus == 404)) {
                        "云端回滚点已变化或不可用：${e.message}"
                    } else {
                        "云端回滚失败：${e.message}"
                    }
                    return pausedOutcome(journal, null, message = "云端回滚未完成，可稍后重试", error = msg)
                }
                journal = journal.copy(step = "server-applied|$requestId")
                sessions.saveJournal(journal)
                stepName = "server-applied"
            }
            if (stepName == "server-applied") {
                val retained = sessions.loadCloudRetained()
                    ?: return pausedOutcome(journal, null, message = "云端回滚未完成，可稍后重试", error = "本地缺少云端回滚点配对账本")
                if (retained.optString("snapshotId") != snapshotId) {
                    return pausedOutcome(journal, null, message = "云端回滚未完成，可稍后重试", error = "配对账本与回滚点不一致")
                }
                val base = retained.optJSONObject("actionBaseline")
                    ?: return pausedOutcome(journal, null, message = "云端回滚未完成，可稍后重试", error = "上传前基线副本缺失")
                try {
                    store.saveRoot(base)
                } catch (e: Exception) {
                    return pausedOutcome(journal, null, message = "云端回滚未完成，可稍后重试", error = "写本地基线失败：${e.message}")
                }
                journal = journal.copy(step = "baseline-written|$requestId")
                sessions.saveJournal(journal)
                stepName = "baseline-written"
            }
            if (stepName == "baseline-written") {
                sessions.clearCloudRetained()
                journal = journal.copy(step = "retained-cleared|$requestId")
                sessions.saveJournal(journal)
                stepName = "retained-cleared"
            }
            if (stepName == "retained-cleared") {
                sessions.clearJournal()
                return Outcome(message = "云端已回滚，本地基线已恢复到上传前")
            }
            return pausedOutcome(journal, null, message = "云端回滚未完成，可稍后重试", error = "未知回滚步骤：$stepName")
        } catch (ce: CancellationException) {
            throw ce
        }
    }

    private suspend fun continueRollback(
        journal: SyncSessionStore.Journal,
        onProgress: (Progress) -> Unit,
    ): Outcome = when (journal.rollbackKind) {
        SyncSessionStore.RollbackKind.MANUAL_LOCAL -> runManualLocalRollback(journal, onProgress)
        SyncSessionStore.RollbackKind.MANUAL_CLOUD -> {
            val c = client ?: return pausedOutcome(journal, null, message = "云端回滚未完成，可稍后重试", error = "尚未连接云端")
            runManualCloudRollback(c, journal, onProgress)
        }
        SyncSessionStore.RollbackKind.ABANDON -> {
            if (journal.action == SyncSessionStore.Action.UPLOAD || journal.sessionId != null) {
                val c = client ?: return pausedOutcome(journal, progressOrNull(), message = "回滚未完成，可稍后重试", error = "尚未连接云端")
                runAbandonUploadRollback(c, journal, onProgress)
            } else {
                runAbandonDownloadRollback(journal, onProgress)
            }
        }
        SyncSessionStore.RollbackKind.NONE -> Outcome(error = "回滚记录缺少回滚类型")
    }

    // ==================== 传输核心 ====================

    private data class DeletionResult(
        val progress: SyncSessionStore.Progress,
        val error: String? = null,
    )

    private fun markDeleted(
        progress: SyncSessionStore.Progress,
        key: String,
    ): SyncSessionStore.Progress {
        val next = progress.copy(deleted = progress.deleted + key)
        sessions.saveProgress(next)
        return next
    }

    /** 首次同步以云端为准：逐项删除本地独有的同步范围普通文件（快照已先保存，可回滚）。 */
    private suspend fun applyLocalDeletions(progress: SyncSessionStore.Progress): DeletionResult {
        var cur = progress
        for (key in progress.deletions.sorted()) {
            if (key in cur.deleted) continue
            checkPause()
            if (!SyncPathSafety.isValidSyncKey(key)) {
                return DeletionResult(cur, "待清理项校验失败：$key")
            }
            val target = try {
                SyncPathSafety.resolveAppTarget(filesDir, libraryDir, key, allowMissingRoot = true)
            } catch (e: IOException) {
                return DeletionResult(cur, "待清理项路径非法：$key")
            }
            val attrs = SyncPathSafety.lstat(target.toPath())
            if (attrs == null) {
                cur = markDeleted(cur, key)
                continue
            }
            if (SyncPathSafety.isLinkLike(target.toPath()) || !attrs.isRegularFile) {
                return DeletionResult(cur, "待清理项不是普通文件：$key")
            }
            if (!target.delete()) {
                return DeletionResult(cur, "清理本地文件失败：$key")
            }
            cur = markDeleted(cur, key)
        }
        return DeletionResult(cur)
    }

    /** 首次同步以本地为准：在 ACTIVE 上传会话内逐项删除云端独有的同步范围文件。 */
    private suspend fun applyUploadDeletions(
        c: SyncClient,
        sessionId: String,
        progress: SyncSessionStore.Progress,
        onProgress: (Progress) -> Unit,
    ): DeletionResult {
        var cur = progress
        for (key in progress.deletions.sorted()) {
            if (key in cur.deleted) continue
            if (!SyncPathSafety.isValidSyncKey(key)) {
                return DeletionResult(cur, "待清理项校验失败：$key")
            }
            var done = false
            var lastError: Throwable? = null
            var retry = 0
            while (true) {
                checkPause()
                onProgress(baseProgress(Direction.UPLOAD, cur, Stage.TRANSFERRING, note = "正在清理云端旧文件…"))
                try {
                    c.deleteFile(key, sessionId)
                    done = true
                    break
                } catch (ce: CancellationException) {
                    throw ce
                } catch (e: Exception) {
                    lastError = e
                    if (retry >= SyncActionPolicy.RETRY_DELAYS_MS.size || !SyncActionPolicy.isRetryable(e)) break
                    delay(SyncActionPolicy.RETRY_DELAYS_MS[retry])
                    retry++
                }
            }
            if (!done) {
                return DeletionResult(cur, "清理云端文件失败：$key（${lastError?.message ?: "未知错误"}）")
            }
            cur = markDeleted(cur, key)
        }
        return DeletionResult(cur)
    }

    private suspend fun transfer(
        c: SyncClient,
        direction: Direction,
        initialProgress: SyncSessionStore.Progress,
        sessionId: String?,
        onProgress: (Progress) -> Unit,
    ): TransferOutcome {
        var progress = initialProgress
        // 按逻辑键去重：同一文件的多轮失败只算一个未成功文件，成功即移除。
        val failed = LinkedHashMap<String, String>()
        val targetsByKey = progress.targets.associateBy { it.key }
        val remaining = SyncActionPolicy.remainingKeys(progress)
        val entries = remaining.map { key ->
            val t = targetsByKey.getValue(key)
            SyncEntry(t.key, t.desiredSize, 0L, t.desiredSha)
        }
        val batches = SyncBatching.plan(entries)
        if (batches.isEmpty()) return TransferOutcome(progress, emptyList(), true)

        var inFlight = 0L
        var lastEmitAt = 0L
        var lastCurrent = ""

        fun currentStageNote(stage: Stage): String = when (stage) {
            Stage.RETRYING -> "正在重试本批未成功的文件…"
            Stage.TRANSFERRING -> ""
            else -> ""
        }

        fun emit(current: String, stage: Stage, force: Boolean) {
            val now = System.currentTimeMillis()
            if (!force && current == lastCurrent && now - lastEmitAt < 100L) return
            lastEmitAt = now
            lastCurrent = current
            val base = baseProgress(direction, progress, stage, currentFile = current, note = currentStageNote(stage))
            onProgress(base.copy(doneBytes = base.doneBytes + inFlight, failed = failed.size))
        }

        emit("", Stage.TRANSFERRING, true)

        for (batch in batches) {
            checkPause()
            val pending = LinkedHashMap<String, SyncSessionStore.Target>()
            for (e in batch.entries) pending[e.key] = targetsByKey.getValue(e.key)
            val lastErrors = HashMap<String, Throwable>()

            suspend fun attemptPass(keys: List<String>, stage: Stage) {
                for (key in keys) {
                    checkPause()
                    if (!pending.containsKey(key)) continue
                    val target = targetsByKey.getValue(key)
                    inFlight = 0L
                    emit(key, stage, true)
                    val result = if (direction == Direction.DOWNLOAD) {
                        downloadOne(c, target, { inc ->
                            inFlight += inc
                            emit(key, stage, false)
                        })
                    } else {
                        uploadOne(c, target, sessionId!!, { inc ->
                            inFlight += inc
                            emit(key, stage, false)
                        })
                    }
                    inFlight = 0L
                    if (result.error == null && result.entry != null) {
                        pending.remove(key)
                        lastErrors.remove(key)
                        failed.remove(key)
                        val newDone = LinkedHashMap(progress.done)
                        newDone[key] = result.entry
                        progress = progress.copy(done = newDone)
                        sessions.saveProgress(progress)
                        emit(key, stage, true)
                    } else {
                        val err = result.error ?: IOException("传输失败")
                        lastErrors[key] = err
                        failed[key] = err.message ?: err.javaClass.simpleName
                        emit(key, stage, true)
                    }
                }
            }

            val keys = batch.entries.map { it.key }
            // 第一遍按序尝试本批每个文件，单个失败不打断同批其它文件的首次尝试。
            attemptPass(keys, Stage.TRANSFERRING)

            // 第一遍结束后只对本批仍未成功且属于可重试错误的文件重试，最多 2 轮（1s、3s）。
            for ((idx, delayMs) in SyncActionPolicy.RETRY_DELAYS_MS.withIndex()) {
                checkPause()
                val retryable = keys.filter { key ->
                    pending.containsKey(key) && lastErrors[key]?.let { SyncActionPolicy.isRetryable(it) } == true
                }
                if (retryable.isEmpty()) break
                emit("", Stage.RETRYING, true)
                delay(delayMs)
                checkPause()
                attemptPass(retryable, Stage.RETRYING)
            }

            if (pending.isNotEmpty()) {
                // 本批重试后仍失败：停在未完成，不再进入后续批次。
                return TransferOutcome(progress, failed.map { it.key to it.value }, false)
            }
            emit("", Stage.TRANSFERRING, true)
        }
        return TransferOutcome(progress, failed.map { it.key to it.value }, true)
    }

    private suspend fun downloadOne(
        c: SyncClient,
        target: SyncSessionStore.Target,
        onBytes: (Long) -> Unit,
    ): AttemptResult {
        // 目标键与哈希 fail-closed：非法键/缺哈希直接拒绝，不做任何读写。
        SyncActionPolicy.validateTarget(target)?.let { msg ->
            return AttemptResult(SyncClient.SyncException("下载目标校验失败：$msg", retryable = false))
        }
        val desiredSha = target.desiredSha
            ?: return AttemptResult(SyncClient.SyncException("下载目标缺少校验哈希：${target.key}", retryable = false))
        val dest = try {
            SyncPathSafety.resolveAppTarget(filesDir, libraryDir, target.key, allowMissingRoot = true)
        } catch (e: IOException) {
            return AttemptResult(SyncClient.SyncException("非法下载目标：${e.message}", retryable = false))
        }
        return try {
            c.download(target.key, dest, desiredSha, onBytes)
            val actualSize = dest.length()
            if (actualSize != target.desiredSize) {
                val msg = "下载大小不一致：${target.key}"
                throw SyncClient.SyncException(msg, retryable = true)
            }
            // 落位后再核对一次路径与内容哈希，确保目标没有被换成链接、内容就是计划版本。
            val recheck = try {
                SyncPathSafety.resolveAppTarget(filesDir, libraryDir, target.key, allowMissingRoot = false)
            } catch (e: IOException) {
                throw SyncClient.SyncException("下载目标路径不安全：${e.message}", retryable = false)
            }
            if (recheck.canonicalPath != dest.canonicalPath) {
                throw SyncClient.SyncException("下载目标路径发生变化：${target.key}", retryable = false)
            }
            val actualSha = SyncScanner.sha256(dest)
                ?: throw IOException("无法计算下载文件哈希：${target.key}")
            if (!actualSha.equals(desiredSha, ignoreCase = true)) {
                throw SyncClient.SyncException("下载内容与同步计划不一致：${target.key}", retryable = false)
            }
            AttemptResult(
                entry = SyncEntry(
                    key = target.key,
                    size = target.desiredSize,
                    mtimeUtc = System.currentTimeMillis(),
                    sha256 = desiredSha,
                )
            )
        } catch (ce: CancellationException) {
            throw ce
        } catch (pe: PauseRequested) {
            throw pe
        } catch (e: Exception) {
            AttemptResult(error = e)
        }
    }

    private suspend fun uploadOne(
        c: SyncClient,
        target: SyncSessionStore.Target,
        sessionId: String,
        onBytes: (Long) -> Unit,
    ): AttemptResult {
        SyncActionPolicy.validateTarget(target)?.let { msg ->
            return AttemptResult(SyncClient.SyncException("上传目标校验失败：$msg", retryable = false))
        }
        val desiredSha = target.desiredSha
            ?: return AttemptResult(SyncClient.SyncException("上传目标缺少校验哈希：${target.key}", retryable = false))
        val file = try {
            SyncPathSafety.resolveAppTarget(filesDir, libraryDir, target.key, allowMissingRoot = true)
        } catch (e: IOException) {
            return AttemptResult(SyncClient.SyncException("非法上传目标：${e.message}", retryable = false))
        }
        if (!file.isFile) {
            return AttemptResult(SyncClient.SyncException("本地文件不存在：${target.key}", retryable = false))
        }
        return try {
            val uploaded = c.uploadFile(target.key, file, sessionId, onBytes)
            if (!uploaded.sha256.equals(desiredSha, ignoreCase = true)) {
                // 本地内容与计划不一致：重试不会自动变回旧内容，停下来让用户确认后续传。
                return AttemptResult(
                    SyncClient.SyncException("文件内容与同步计划不一致：${target.key}", retryable = false)
                )
            }
            if (uploaded.size != target.desiredSize) {
                return AttemptResult(
                    SyncClient.SyncException("上传大小与同步计划不一致：${target.key}", retryable = false)
                )
            }
            AttemptResult(
                entry = SyncEntry(
                    key = target.key,
                    size = target.desiredSize,
                    mtimeUtc = file.lastModified(),
                    sha256 = desiredSha,
                )
            )
        } catch (ce: CancellationException) {
            throw ce
        } catch (pe: PauseRequested) {
            throw pe
        } catch (e: Exception) {
            AttemptResult(error = e)
        }
    }

    // ==================== 轮询/通用 ====================

    private suspend fun awaitActive(
        c: SyncClient,
        sessionId: String,
        onProgress: (Progress) -> Unit,
    ): String {
        while (true) {
            checkPause()
            val st = c.status(sessionId)
            val phase = normalizePhase(st)
            when (phase) {
                "ACTIVE" -> return "ACTIVE"
                "SNAPSHOTTING" -> {
                    onProgress(Progress(uploading = true, stage = Stage.PREPARING, note = "云端正在准备回滚点…"))
                    delay(500)
                }
                "ROLLING_BACK" -> return "ROLLING_BACK"
                else -> return phase
            }
        }
    }

    private fun normalizePhase(st: SyncClient.StatusResult): String {
        return SyncActionPolicy.classifyRemoteStatus(st).name
    }

    private fun checkPause() {
        if (pauseRequested) throw PauseRequested()
    }

    private fun baseProgress(
        direction: Direction,
        progress: SyncSessionStore.Progress,
        stage: Stage,
        currentFile: String = "",
        note: String = "",
    ): Progress {
        val doneBytes = progress.done.values.sumOf { it.size }
        return Progress(
            totalFiles = progress.targets.size,
            doneFiles = progress.done.size,
            totalBytes = progress.targets.sumOf { it.desiredSize },
            doneBytes = doneBytes,
            currentFile = currentFile,
            uploading = direction == Direction.UPLOAD,
            failed = 0,
            stage = stage,
            note = note,
        )
    }

    private fun infoOf(
        journal: SyncSessionStore.Journal,
        progress: SyncSessionStore.Progress?,
        error: String?,
        note: String,
        changes: List<SyncActionPolicy.TargetChange>,
        needsConfirm: Boolean,
        failed: Int,
    ): UnfinishedInfo {
        val targets = progress?.targets.orEmpty()
        val done = progress?.done.orEmpty()
        val targetKeys = targets.map { it.key }.toSet()
        return UnfinishedInfo(
            action = journal.action,
            phase = journal.phase,
            rollbackKind = journal.rollbackKind,
            startedAt = journal.startedAt,
            snapshotId = journal.snapshotId,
            sessionId = journal.sessionId ?: journal.attemptId,
            doneFiles = done.keys.count { it in targetKeys },
            totalFiles = targets.size,
            doneBytes = done.entries.filter { it.key in targetKeys }.sumOf { it.value.size },
            totalBytes = targets.sumOf { it.desiredSize },
            failedFiles = failed,
            changes = changes,
            needsConfirm = needsConfirm,
            note = note,
            error = error,
        )
    }

    private fun pausedOutcome(
        journal: SyncSessionStore.Journal,
        progress: SyncSessionStore.Progress?,
        message: String,
        error: String? = null,
        note: String = "",
        changes: List<SyncActionPolicy.TargetChange> = emptyList(),
        needsConfirm: Boolean = false,
        failed: Int = 0,
    ): Outcome = Outcome(
        paused = true,
        info = infoOf(journal, progress, error, note, changes, needsConfirm, failed),
        message = message,
    )

    private fun localEntry(key: String): SyncEntry? {
        val file = try {
            SyncPathSafety.resolveAppTarget(filesDir, libraryDir, key, allowMissingRoot = true)
        } catch (_: IOException) {
            return null
        }
        if (SyncPathSafety.lstat(file.toPath()) == null || !file.isFile) return null
        val sha = SyncScanner.sha256(file) ?: return null
        if (!SyncActionPolicy.isValidSha256(sha)) return null
        return SyncEntry(key, file.length(), file.lastModified(), sha)
    }

    private fun cleanupPreparingDownload(snapshotId: String?) {
        if (snapshotId != null && sessions.phoneCurrent() != snapshotId) {
            sessions.phoneTmp(snapshotId).deleteRecursively()
            sessions.phoneGeneration(snapshotId).deleteRecursively()
        }
        sessions.clearProgress()
        sessions.clearJournal()
    }

    private fun cleanupUploadLocal() {
        sessions.clearCloudStaging()
        sessions.clearProgress()
        sessions.clearJournal()
    }

    private fun cleanupPhoneGenerations(currentId: String) {
        try {
            val phoneDir = File(filesDir, "sync-rollback/phone")
            val children = phoneDir.listFiles() ?: return
            for (f in children) {
                val name = f.name
                if (name.startsWith("tmp-")) {
                    f.deleteRecursively()
                } else if (name.startsWith("gen-") && name != "gen-$currentId") {
                    f.deleteRecursively()
                }
            }
        } catch (_: Exception) {
            // 清理旧世代失败不影响本次成功；下次成功时再清。
        }
    }

    private fun markPausedIfTransferring() {
        val j = journalOrNull() ?: return
        if (j.phase == SyncSessionStore.Phase.TRANSFERRING) {
            sessions.saveJournal(j.copy(phase = SyncSessionStore.Phase.PAUSED, step = "paused"))
        }
    }

    private fun writeJsonAtomic(file: File, obj: JSONObject) {
        SyncAtomicJson.write(file, obj)
    }

    private fun requestIdOf(step: String): String? =
        if ('|' in step) step.substringAfterLast('|').takeIf { it.isNotBlank() } else null

    private fun stepNameOf(step: String): String = step.substringBefore('|')

    // ==================== Node 生命周期 ====================

    /**
     * 停 Node 并确认端口已关、状态不再处于 RUNNING/STOPPING。
     * 最多等 10 秒；超时未停稳返回 false，调用方不得进入快照/写入/恢复。
     */
    private suspend fun stopNodeForWrite(): Boolean {
        val port = NodeState.port.value
        try {
            NodeRunner.requestStop(context)
        } catch (_: Exception) {
            // 请求发不出去时仍以端口/状态检查为准；实在停不住会超时失败。
        }
        val deadline = System.currentTimeMillis() + 10_000L
        while (true) {
            val portClosed = !NodeRunner.isPortOpen(port)
            val state = NodeState.state.value
            val stopped = portClosed && state != NodeState.State.RUNNING && state != NodeState.State.STOPPING
            if (stopped) return true
            if (System.currentTimeMillis() >= deadline) return false
            delay(150)
        }
    }

    private fun startNodeAfterWrite() {
        try {
            NodeRunner.requestStart(context)
        } catch (_: Exception) {
            // 起不来不在同步范围内，界面会照常显示 Node 状态。
        }
    }
}
