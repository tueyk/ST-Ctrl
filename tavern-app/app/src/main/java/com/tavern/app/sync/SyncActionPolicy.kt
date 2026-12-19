package com.tavern.app.sync

import kotlinx.coroutines.CancellationException
import org.json.JSONArray
import org.json.JSONObject
import java.io.IOException

/**
 * 同步动作的纯逻辑：重试分类、续传核对（动作前状态 / 期望状态 / 外部变化）、
 * 最终基线计算。不碰文件、不碰网络、不碰 Android API，可在 JVM 单测里直接跑。
 *
 * 设计口径见《20261215-1057-大肥鱼-同步快照与回滚设计》第二、五、七节。
 */
object SyncActionPolicy {

    /** 单批第一遍结束后，对本批仍未成功的可重试文件最多再试 2 轮；轮间等待 1 秒、3 秒。 */
    val RETRY_DELAYS_MS: LongArray = longArrayOf(1_000L, 3_000L)

    // ---------- 哈希与目标预检（fail-closed） ----------

    /** 合法 SHA-256 十六进制串：恰好 64 位 [0-9a-fA-F]，不接受空白/其他字符。 */
    fun isValidSha256(value: String?): Boolean =
        value != null && value.length == 64 && value.all { it in "0123456789abcdefABCDEF" }

    /**
     * 单个同步目标预检：键必须在 data/ext 同步范围内且合法、desiredSha 必须是合法 64 位 hex，
     * beforeSha 若存在也必须是合法 hex。返回错误说明或 null。
     */
    fun validateTarget(target: SyncSessionStore.Target): String? {
        if (!SyncPathSafety.isValidSyncKey(target.key)) return "同步目标键非法：${target.key}"
        if (SyncExclusions.isExcluded(target.key)) return "同步目标命中排除项：${target.key}"
        if (target.desiredSize < 0L) return "同步目标期望大小非法：${target.key}"
        if (target.beforeSize < 0L) return "同步目标动作前大小非法：${target.key}"
        if (!isValidSha256(target.desiredSha)) return "同步目标缺少或非法校验哈希：${target.key}"
        val beforeSha = target.beforeSha
        if (beforeSha != null && !isValidSha256(beforeSha)) {
            return "同步目标动作前哈希非法：${target.key}"
        }
        return null
    }

    /** 一组目标的预检；重复键也按非法处理。返回首个错误说明或 null。 */
    fun validateTargets(targets: List<SyncSessionStore.Target>): String? {
        val seen = HashSet<String>()
        for (target in targets) {
            validateTarget(target)?.let { return it }
            if (!seen.add(target.key)) return "同步目标含重复键：${target.key}"
        }
        return null
    }

    /**
     * HTTP 状态是否属于瞬时错误。认证失效（401/403）、会话不匹配（409）、
     * 文件过大（413）、路径非法（400）、未找到（404）等不空等重试。
     * 422 是传输内容的哈希不一致，重传可恢复；408/429/5xx 属于瞬时错误。
     */
    fun isRetryableHttpStatus(code: Int): Boolean =
        code == 408 || code == 429 || code == 422 || code in 500..599

    /**
     * 是否放进本批的自动重试预算。调用方必须先处理 [CancellationException]，
     * 取消不是文件失败，不能进入重试。
     */
    fun isRetryable(error: Throwable): Boolean = when (error) {
        is CancellationException -> false
        is SyncClient.SyncException -> error.retryable
            ?: error.httpStatus?.let { isRetryableHttpStatus(it) }
            ?: true
        is IOException -> true
        else -> false
    }

    /** 目标端（或源端）当前内容是否等于给定的大小/哈希状态；entry 为 null 表示不存在。 */
    fun matchesState(entry: SyncEntry?, exists: Boolean, size: Long, sha: String?): Boolean {
        if (!exists) return entry == null
        if (entry == null || entry.size != size) return false
        // fail-closed：缺期望哈希时不能凭大小认领成同一版本，否则旧内容可能被写成已完成。
        val expected = sha ?: return false
        val have = entry.sha256 ?: return false
        return have.equals(expected, ignoreCase = true)
    }

    /** 源端当前条目是否仍是进度里记录的期望状态（内容哈希优先，不比较 mtime）。 */
    fun sourceMatchesDesired(target: SyncSessionStore.Target, source: SyncEntry?): Boolean {
        if (source == null || source.size != target.desiredSize) return false
        val desiredSha = target.desiredSha ?: return false
        val have = source.sha256 ?: return false
        return have.equals(desiredSha, ignoreCase = true)
    }

    enum class TargetStatus {
        /** 目标端已是期望状态且源端未变化（含已落位但进度没来得及写的认领）。 */
        DONE,

        /** 目标端仍是动作前状态且源端未变化，可以继续。 */
        PENDING,

        /** 任一端出现外部变化，必须列出给用户重新确认。 */
        CHANGED,
    }

    data class TargetCheck(
        val key: String,
        val status: TargetStatus,
        val doneEntry: SyncEntry? = null,
        val needsConfirm: Boolean = false,
        val reason: String = "",
        /** 用户在确认框点确认后，该目标应改成的新进度记录。 */
        val proposedTarget: SyncSessionStore.Target? = null,
        /** 确认后不再同步该文件（从 targets 移除并记入 skipped），不删除对端文件。 */
        val skipTarget: Boolean = false,
    )

    data class TargetChange(val key: String, val reason: String)

    data class ResumeCheck(val checks: List<TargetCheck>) {
        val changes: List<TargetChange>
            get() = checks.filter { it.needsConfirm }.map { TargetChange(it.key, it.reason) }
    }

    /**
     * 继续同步前核对两端状态。
     *
     * @param targets 进度里保存的计划目标（动作前目标端状态 + 期望新状态）
     * @param done    进度里已完成的逻辑键
     * @param currentTargets 目标端当前清单（下载=本地，上传=云端），带 sha256；不存在的不在 map 里
     * @param sourceEntries  源端当前清单（下载=云端，上传=本地），带 sha256；不存在的不在 map 里
     */
    fun checkResume(
        targets: List<SyncSessionStore.Target>,
        done: Map<String, SyncEntry>,
        currentTargets: Map<String, SyncEntry>,
        sourceEntries: Map<String, SyncEntry>,
    ): ResumeCheck {
        val checks = targets.map { target ->
            val key = target.key
            val current = currentTargets[key]
            val source = sourceEntries[key]
            val wasDone = done.containsKey(key)
            val atDesired = matchesState(current, true, target.desiredSize, target.desiredSha)
            val atBefore = matchesState(current, target.beforeExists, target.beforeSize, target.beforeSha)
            val sourceSame = sourceMatchesDesired(target, source)

            when {
                // 目标端已是期望状态：源端缺失或未变都算完成（不因源端后来删除而重传）。
                atDesired && (source == null || sourceSame) -> {
                    val existing = done[key]
                    val entry = if (existing != null &&
                        existing.size == target.desiredSize &&
                        target.desiredSha != null &&
                        existing.sha256?.equals(target.desiredSha, ignoreCase = true) == true
                    ) existing else buildDoneEntry(target, source, current)
                    TargetCheck(key, TargetStatus.DONE, doneEntry = entry)
                }

                // 目标端已是期望状态，但源端之后又变了：列出变化；确认后以新源端状态为目标。
                atDesired && !sourceSame -> {
                    TargetCheck(
                        key = key,
                        status = TargetStatus.CHANGED,
                        needsConfirm = true,
                        reason = "源端内容在完成后又有变化",
                        proposedTarget = retarget(target, current, source!!),
                    )
                }

                // 目标端仍是动作前状态，源端也没变：可继续。已完成又被改回动作前状态的要确认。
                atBefore && sourceSame && source != null -> {
                    if (wasDone) {
                        TargetCheck(
                            key = key,
                            status = TargetStatus.CHANGED,
                            needsConfirm = true,
                            reason = "已完成的文件被外部改动",
                            proposedTarget = retarget(target, current, source),
                        )
                    } else {
                        TargetCheck(key, TargetStatus.PENDING)
                    }
                }

                // 源端已不存在：给出“不再同步该文件”的确认选项；确认后跳过，保留对端文件不动。
                source == null -> {
                    TargetCheck(
                        key = key,
                        status = TargetStatus.CHANGED,
                        needsConfirm = true,
                        reason = "源端文件已不存在，确认后不再同步该文件",
                        skipTarget = true,
                    )
                }

                // 目标端仍是动作前状态，但源端内容变了：列出变化让用户确认。
                atBefore && !sourceSame -> {
                    TargetCheck(
                        key = key,
                        status = TargetStatus.CHANGED,
                        needsConfirm = true,
                        reason = "源端内容已变化",
                        proposedTarget = retarget(target, current, source),
                    )
                }

                // 目标端既不等于期望状态，也不等于动作前状态：外部修改。
                else -> {
                    TargetCheck(
                        key = key,
                        status = TargetStatus.CHANGED,
                        needsConfirm = true,
                        reason = "目标端内容已被外部修改",
                        proposedTarget = retarget(target, current, source),
                    )
                }
            }
        }
        return ResumeCheck(checks)
    }

    /**
     * 把核对结果落到进度上。
     *
     * - 没点确认且存在外部变化时，原样返回（不能盲续）。
     * - 确认后只更新未完成/受影响目标的动作前状态与期望状态，并移除它们的已完成记录；
     *   已完成且未变的目标保持完成。
     * - 没有外部变化时也会补记“已落位但进度没来得及写”的完成项。
     */
    fun applyCheck(
        progress: SyncSessionStore.Progress,
        check: ResumeCheck,
        confirmed: Boolean,
    ): SyncSessionStore.Progress {
        if (!confirmed && check.checks.any { it.needsConfirm }) return progress
        val byKey = check.checks.associateBy { it.key }

        val newTargets = ArrayList<SyncSessionStore.Target>()
        val skippedNow = LinkedHashSet<String>()
        for (target in progress.targets) {
            val c = byKey[target.key]
            if (c != null && c.needsConfirm && confirmed) {
                if (c.skipTarget) {
                    skippedNow += target.key
                    continue
                }
                if (c.proposedTarget != null) {
                    newTargets += c.proposedTarget
                    continue
                }
            }
            newTargets += target
        }
        val newDone = LinkedHashMap<String, SyncEntry>()
        for (target in progress.targets) {
            val c = byKey[target.key] ?: continue
            if (!c.needsConfirm && c.status == TargetStatus.DONE && c.doneEntry != null) {
                newDone[target.key] = c.doneEntry
            }
        }
        val newSkipped = LinkedHashSet(progress.skipped)
        newSkipped += skippedNow
        newDone.keys.removeAll(newSkipped)
        return progress.copy(targets = newTargets, done = newDone, skipped = newSkipped)
    }

    /** 进度里尚未完成的逻辑键，按计划顺序。 */
    fun remainingKeys(progress: SyncSessionStore.Progress): List<String> =
        progress.targets.map { it.key }.filter { !progress.done.containsKey(it) }

    // ---------- 最终基线 ----------

    /** 从完整基线 JSON 还原 entries；空对象或旧格式兼容。 */
    fun baselineEntries(root: JSONObject?): LinkedHashMap<String, SyncEntry> {
        val out = LinkedHashMap<String, SyncEntry>()
        val arr = root?.optJSONArray("entries") ?: return out
        for (i in 0 until arr.length()) {
            val o = arr.optJSONObject(i) ?: continue
            val key = o.optString("key")
            if (key.isEmpty()) continue
            out[key] = SyncEntry(
                key = key,
                size = o.optLong("size", 0),
                mtimeUtc = o.optLong("mtimeUtc", 0),
                sha256 = if (o.isNull("sha256")) null else o.optString("sha256").ifEmpty { null },
            )
        }
        return out
    }

    /** 与 SyncStore.load 的兼容口径一致：缺字段时按 entries 是否非空推断。 */
    fun isInitialSyncDone(root: JSONObject?): Boolean {
        if (root == null) return false
        if (root.has("initialSyncDone")) return root.optBoolean("initialSyncDone", false)
        val arr = root.optJSONArray("entries") ?: return false
        return arr.length() > 0
    }

    /**
     * 全部计划文件成功后一次性算出的最终完整基线：
     * 动作前基线的全部条目 + 本次已完成项（覆盖同名键），显式设对四个字段。
     * 首次同步完成后 initialSyncDone=true、pendingDirection 清空。
     */
    fun buildBaseline(
        actionBaseline: JSONObject?,
        done: Map<String, SyncEntry>,
        direction: String,
        lastSyncedUtc: Long,
        skippedKeys: Set<String> = emptySet(),
    ): JSONObject {
        val map = baselineEntries(actionBaseline)
        for (key in skippedKeys) {
            if (!done.containsKey(key)) map.remove(key)
        }
        for ((key, entry) in done) {
            map[key] = entry.copy(key = key)
        }
        // 整次动作全部成功即代表首次同步（若尚未完成）也已完成：
        // 最终基线显式设 initialSyncDone=true 并清掉首次同步的进行中方向。
        val arr = JSONArray()
        for (entry in map.values.sortedBy { it.key }) {
            arr.put(
                JSONObject()
                    .put("key", entry.key)
                    .put("size", entry.size)
                    .put("mtimeUtc", entry.mtimeUtc)
                    .put("sha256", entry.sha256 ?: JSONObject.NULL)
            )
        }
        return JSONObject()
            .put("entries", arr)
            .put("lastSyncedUtc", lastSyncedUtc)
            .put("lastDirection", direction)
            .put("initialSyncDone", true)
            .put("pendingDirection", "")
    }

    // ---------- 内部 ----------

    private fun buildDoneEntry(
        target: SyncSessionStore.Target,
        source: SyncEntry?,
        current: SyncEntry?,
    ): SyncEntry = SyncEntry(
        key = target.key,
        size = target.desiredSize,
        mtimeUtc = source?.mtimeUtc ?: current?.mtimeUtc ?: System.currentTimeMillis(),
        sha256 = target.desiredSha ?: source?.sha256 ?: current?.sha256,
    )

    private fun retarget(
        target: SyncSessionStore.Target,
        current: SyncEntry?,
        source: SyncEntry,
    ): SyncSessionStore.Target {
        val beforeExists = current != null
        val desiredSize = source.size
        val desiredSha = source.sha256
        return target.copy(
            beforeExists = beforeExists,
            beforeSize = current?.size ?: 0L,
            beforeSha = current?.sha256,
            desiredSize = desiredSize,
            desiredSha = desiredSha,
        )
    }

    // ---------- 云端会话状态分类与放弃回滚收尾 ----------

    enum class RemotePhase {
        COMMITTED, ABORTED, FAILED, SNAPSHOTTING, ACTIVE, COMMITTING, ROLLING_BACK, IDLE, UNKNOWN
    }

    enum class AbortConflictAction { FINISH_COMMIT, CLEANUP_TERMINATED, RETRY }

    data class AbortConflictResolution(
        val action: AbortConflictAction,
        val phase: RemotePhase,
        val message: String,
    )

    /**
     * 带 sessionId 的 status 响应分类。UNKNOWN（服务端无该会话记录/不可判定）与
     * IDLE（无参 status 的空闲态）必须分开；committed 优先于其它终态。
     */
    fun classifyRemoteStatus(st: SyncClient.StatusResult?): RemotePhase {
        if (st == null) return RemotePhase.UNKNOWN
        val outcome = st.completed?.outcome?.trim()?.uppercase().orEmpty()
        val top = st.phase.trim().uppercase()
        val session = st.session?.phase?.trim()?.uppercase().orEmpty()

        fun map(p: String): RemotePhase? = when (p) {
            "COMMITTED" -> RemotePhase.COMMITTED
            "ABORTED" -> RemotePhase.ABORTED
            "FAILED" -> RemotePhase.FAILED
            "SNAPSHOTTING" -> RemotePhase.SNAPSHOTTING
            "ACTIVE", "TRANSFERRING" -> RemotePhase.ACTIVE
            "COMMITTING" -> RemotePhase.COMMITTING
            "ROLLING_BACK" -> RemotePhase.ROLLING_BACK
            "IDLE" -> RemotePhase.IDLE
            else -> null
        }

        for (p in listOf(outcome, top, session)) {
            if (map(p) == RemotePhase.COMMITTED) return RemotePhase.COMMITTED
        }
        for (p in listOf(outcome, top)) {
            when (map(p)) {
                RemotePhase.ABORTED -> return RemotePhase.ABORTED
                RemotePhase.FAILED -> return RemotePhase.FAILED
                else -> {}
            }
        }
        for (p in listOf(top, session)) {
            when (val mapped = map(p)) {
                RemotePhase.SNAPSHOTTING, RemotePhase.ACTIVE, RemotePhase.COMMITTING,
                RemotePhase.ROLLING_BACK -> return mapped
                else -> {}
            }
        }
        if (top == "IDLE") return RemotePhase.IDLE
        return RemotePhase.UNKNOWN
    }

    /** abort 409 时的处理决定：committed 走完成；只有明确 ABORTED/FAILED 才清理本地。 */
    fun resolveAbortConflict(status: SyncClient.StatusResult?): AbortConflictResolution {
        val phase = classifyRemoteStatus(status)
        return when (phase) {
            RemotePhase.COMMITTED -> AbortConflictResolution(
                AbortConflictAction.FINISH_COMMIT, phase, "云端会话已提交，按完成收尾",
            )
            RemotePhase.ABORTED -> AbortConflictResolution(
                AbortConflictAction.CLEANUP_TERMINATED, phase, "云端会话已被放弃，本次上传已终止",
            )
            RemotePhase.FAILED -> AbortConflictResolution(
                AbortConflictAction.CLEANUP_TERMINATED, phase, "云端会话已失败，本次上传已终止",
            )
            RemotePhase.UNKNOWN -> AbortConflictResolution(
                AbortConflictAction.RETRY, phase,
                "云端会话状态未知（unknown），已保留本地状态，请核对服务端后再重试",
            )
            RemotePhase.IDLE -> AbortConflictResolution(
                AbortConflictAction.RETRY, phase,
                "云端当前空闲（idle），无法确认本次上传会话，已保留本地状态，请核对服务端后再重试",
            )
            else -> AbortConflictResolution(
                AbortConflictAction.RETRY, phase,
                "云端会话仍在进行（${phase.name.lowercase()}），已保留本地状态，请稍后重试",
            )
        }
    }

    /** 把上传前基线副本写回；没有副本时返回 false。不触碰 retained 正式回滚点。 */
    fun writeBackAbortBaseline(sessions: SyncSessionStore, store: SyncStore): Boolean {
        val actionBaseline = sessions.loadCloudStaging()?.optJSONObject("actionBaseline") ?: return false
        store.saveRoot(actionBaseline)
        return true
    }

    /** 清理本次上传的本地暂存状态（staging/progress/journal），不删旧 retained。 */
    fun clearAbortUploadState(sessions: SyncSessionStore) {
        sessions.clearCloudStaging()
        sessions.clearProgress()
        sessions.clearJournal()
    }

    /** abort 409 且服务端明确会话已终止：写回 actionBaseline 并清理本地状态。 */
    fun applyAbortConflict(
        status: SyncClient.StatusResult?,
        sessions: SyncSessionStore,
        store: SyncStore,
    ): AbortConflictResolution {
        val resolution = resolveAbortConflict(status)
        if (resolution.action == AbortConflictAction.CLEANUP_TERMINATED) {
            writeBackAbortBaseline(sessions, store)
            clearAbortUploadState(sessions)
        }
        return resolution
    }
}

/**
 * 给界面和状态机看的未完成动作概要（不落盘，从 journal + progress 现算）。
 */
data class UnfinishedInfo(
    val action: SyncSessionStore.Action?,
    val phase: SyncSessionStore.Phase,
    val rollbackKind: SyncSessionStore.RollbackKind = SyncSessionStore.RollbackKind.NONE,
    val startedAt: Long = 0L,
    val snapshotId: String? = null,
    val sessionId: String? = null,
    val doneFiles: Int = 0,
    val totalFiles: Int = 0,
    val doneBytes: Long = 0L,
    val totalBytes: Long = 0L,
    val failedFiles: Int = 0,
    val changes: List<SyncActionPolicy.TargetChange> = emptyList(),
    val needsConfirm: Boolean = false,
    val note: String = "",
    val error: String? = null,
) {
    val isRollback: Boolean get() = phase == SyncSessionStore.Phase.ROLLING_BACK
    val isCommitting: Boolean get() = phase == SyncSessionStore.Phase.COMMITTING
    val canAbandon: Boolean
        get() = !isRollback && (action == SyncSessionStore.Action.DOWNLOAD || action == SyncSessionStore.Action.UPLOAD)
}
