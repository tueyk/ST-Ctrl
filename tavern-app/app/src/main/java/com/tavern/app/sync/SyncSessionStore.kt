package com.tavern.app.sync

import android.content.Context
import org.json.JSONArray
import org.json.JSONObject
import java.io.File
import java.io.IOException

/**
 * 同步动作的持久化状态：journal、单文件进度、回滚点指针与云端配对账本。
 *
 * 不碰 Node、不发网络请求；所有写入都先落临时文件再改名，保证进程被杀后能读回
 * 上一次完整状态。路径与文件名按设计稿第四节。
 */
class SyncSessionStore(root: File) {

    constructor(context: Context) : this(File(context.filesDir, "sync-rollback"))

    private val journalFile = File(root, "journal.json")
    private val progressFile = File(root, "progress.json")
    private val phoneDir = File(root, "phone")
    private val cloudDir = File(root, "cloud")

    init {
        root.mkdirs()
        phoneDir.mkdirs()
        cloudDir.mkdirs()
    }

    enum class Phase { PREPARING, TRANSFERRING, PAUSED, COMMITTING, ROLLING_BACK }

    enum class Action(val wire: String) {
        DOWNLOAD("download"),
        UPLOAD("upload");

        companion object {
            fun from(value: String?): Action? = entries.firstOrNull { it.wire == value || it.name.equals(value, true) }
        }
    }

    enum class RollbackKind { NONE, ABANDON, MANUAL_LOCAL, MANUAL_CLOUD }

    /**
     * 读取结果必须区分“文件不存在”和“文件存在但不可解析/字段非法”：
     * 后者绝不能返回 null 让上层当成空闲然后开始新同步或清理状态。
     */
    sealed interface LoadResult<out T> {
        data object Absent : LoadResult<Nothing>
        data class Ok<T>(val value: T) : LoadResult<T>
        data class Corrupt(val reason: String) : LoadResult<Nothing>
    }

    class CorruptSyncStateException(message: String) : IOException(message)

    data class Journal(
        val phase: Phase,
        val action: Action?,
        val rollbackKind: RollbackKind = RollbackKind.NONE,
        val snapshotId: String? = null,
        val targetSnapshotId: String? = null,
        val attemptId: String? = null,
        val sessionId: String? = null,
        val step: String = "",
        val startedAt: Long = System.currentTimeMillis(),
        val updatedAt: Long = System.currentTimeMillis(),
    ) {
        fun toJson(): JSONObject = JSONObject()
            .put("phase", phase.name)
            .put("action", action?.wire ?: JSONObject.NULL)
            .put("rollbackKind", rollbackKind.name)
            .put("snapshotId", snapshotId ?: JSONObject.NULL)
            .put("targetSnapshotId", targetSnapshotId ?: JSONObject.NULL)
            .put("attemptId", attemptId ?: JSONObject.NULL)
            .put("sessionId", sessionId ?: JSONObject.NULL)
            .put("step", step)
            .put("startedAt", startedAt)
            .put("updatedAt", updatedAt)

        companion object {
            /** 严格解析：字段缺失/类型不对/枚举非法都抛异常，由 store 归类为 Corrupt。 */
            fun parse(o: JSONObject): Journal {
                val phaseStr = requireString(o, "phase")
                val phase = try {
                    Phase.valueOf(phaseStr)
                } catch (e: IllegalArgumentException) {
                    throw IllegalArgumentException("phase 非法：$phaseStr", e)
                }
                val action = optionalString(o, "action")?.let { raw ->
                    Action.from(raw) ?: throw IllegalArgumentException("action 非法：$raw")
                }
                val rollbackKind = optionalString(o, "rollbackKind")?.let { raw ->
                    try {
                        RollbackKind.valueOf(raw)
                    } catch (e: IllegalArgumentException) {
                        throw IllegalArgumentException("rollbackKind 非法：$raw", e)
                    }
                } ?: RollbackKind.NONE
                val step = if (!o.has("step") || o.isNull("step")) "" else {
                    val v = o.opt("step")
                    if (v !is String) throw IllegalArgumentException("step 不是字符串") else v
                }
                return Journal(
                    phase = phase,
                    action = action,
                    rollbackKind = rollbackKind,
                    snapshotId = optionalString(o, "snapshotId"),
                    targetSnapshotId = optionalString(o, "targetSnapshotId"),
                    attemptId = optionalString(o, "attemptId"),
                    sessionId = optionalString(o, "sessionId"),
                    step = step,
                    startedAt = optionalLong(o, "startedAt") ?: 0L,
                    updatedAt = optionalLong(o, "updatedAt") ?: 0L,
                )
            }

            fun from(o: JSONObject): Journal? = runCatching { parse(o) }.getOrNull()
        }
    }

    data class Target(
        val key: String,
        val beforeExists: Boolean,
        val beforeSize: Long,
        val beforeSha: String?,
        val desiredSize: Long,
        val desiredSha: String?,
    ) {
        fun toJson(): JSONObject = JSONObject()
            .put("key", key)
            .put("beforeExists", beforeExists)
            .put("beforeSize", beforeSize)
            .put("beforeSha", beforeSha ?: JSONObject.NULL)
            .put("desiredSize", desiredSize)
            .put("desiredSha", desiredSha ?: JSONObject.NULL)

        companion object {
            fun parse(o: JSONObject): Target {
                val key = requireString(o, "key")
                if (key.isBlank()) throw IllegalArgumentException("target.key 为空")
                val beforeExists = requireBoolean(o, "beforeExists")
                val beforeSize = requireLong(o, "beforeSize")
                if (beforeSize < 0L) throw IllegalArgumentException("beforeSize 为负：$key")
                val desiredSize = requireLong(o, "desiredSize")
                if (desiredSize < 0L) throw IllegalArgumentException("desiredSize 为负：$key")
                return Target(
                    key = key,
                    beforeExists = beforeExists,
                    beforeSize = beforeSize,
                    beforeSha = optionalString(o, "beforeSha"),
                    desiredSize = desiredSize,
                    desiredSha = optionalString(o, "desiredSha"),
                )
            }

            fun from(o: JSONObject): Target? = runCatching { parse(o) }.getOrNull()
        }
    }

    data class Progress(
        val action: Action,
        val targets: List<Target> = emptyList(),
        val done: LinkedHashMap<String, SyncEntry> = linkedMapOf(),
        /** 续传确认后不再参与本次动作的目标（例如源端文件已删除）。 */
        val skipped: Set<String> = emptySet(),
        /** 首次同步整端对齐时，计划从被写入一端清理的同步范围键。 */
        val deletions: List<String> = emptyList(),
        /** 已确认清理完成的键（逐文件落盘，暂停/重试可续）。 */
        val deleted: Set<String> = emptySet(),
    ) {
        fun toJson(): JSONObject {
            val arr = JSONArray()
            targets.forEach { arr.put(it.toJson()) }
            val doneObj = JSONObject()
            for ((key, entry) in done) {
                doneObj.put(
                    key,
                    JSONObject()
                        .put("size", entry.size)
                        .put("mtimeUtc", entry.mtimeUtc)
                        .put("sha256", entry.sha256 ?: JSONObject.NULL)
                )
            }
            return JSONObject()
                .put("action", action.wire)
                .put("targets", arr)
                .put("done", doneObj)
                .put("skipped", JSONArray(skipped.sorted()))
                .put("deletions", JSONArray(deletions.sorted()))
                .put("deleted", JSONArray(deleted.sorted()))
        }

        companion object {
            fun parse(o: JSONObject): Progress {
                val rawAction = requireString(o, "action")
                val action = Action.from(rawAction)
                    ?: throw IllegalArgumentException("progress.action 非法：$rawAction")
                val arr = o.optJSONArray("targets")
                    ?: throw IllegalArgumentException("progress 缺少 targets 数组")
                val targets = ArrayList<Target>(arr.length())
                val seenKeys = HashSet<String>()
                for (i in 0 until arr.length()) {
                    val item = arr.optJSONObject(i)
                        ?: throw IllegalArgumentException("progress.targets[$i] 不是对象")
                    val target = Target.parse(item)
                    if (!seenKeys.add(target.key)) {
                        throw IllegalArgumentException("progress.targets 含重复键：${target.key}")
                    }
                    targets += target
                }
                val done = LinkedHashMap<String, SyncEntry>()
                val doneObj = o.optJSONObject("done")
                    ?: throw IllegalArgumentException("progress 缺少 done 对象")
                for (key in doneObj.keys()) {
                    if (key.isBlank()) throw IllegalArgumentException("progress.done 含空键")
                    val e = doneObj.optJSONObject(key)
                        ?: throw IllegalArgumentException("progress.done[$key] 不是对象")
                    val size = requireLong(e, "size", "done[$key]")
                    if (size < 0L) throw IllegalArgumentException("progress.done[$key].size 为负")
                    done[key] = SyncEntry(
                        key = key,
                        size = size,
                        mtimeUtc = requireLong(e, "mtimeUtc", "done[$key]"),
                        sha256 = optionalString(e, "sha256"),
                    )
                }
                val skippedArr = o.optJSONArray("skipped") ?: JSONArray()
                val skipped = LinkedHashSet<String>()
                for (i in 0 until skippedArr.length()) {
                    val key = skippedArr.opt(i)
                    if (key !is String || key.isBlank()) {
                        throw IllegalArgumentException("progress.skipped[$i] 不是合法字符串")
                    }
                    skipped += key
                }
                fun readKeySet(name: String): LinkedHashSet<String> {
                    val set = LinkedHashSet<String>()
                    val a = o.optJSONArray(name) ?: return set
                    for (i in 0 until a.length()) {
                        val raw = a.opt(i)
                        if (raw !is String || raw.isBlank()) {
                            throw IllegalArgumentException("progress.$name[$i] 不是合法字符串")
                        }
                        set += raw
                    }
                    return set
                }
                val deletions = readKeySet("deletions")
                val deleted = readKeySet("deleted")
                deleted.forEach { k ->
                    if (k !in deletions) throw IllegalArgumentException("progress.deleted 含未计划删除键：$k")
                }
                return Progress(action, targets, done, skipped, deletions.toList(), deleted)
            }

            fun from(o: JSONObject): Progress? = runCatching { parse(o) }.getOrNull()
        }
    }

    fun loadJournalResult(): LoadResult<Journal> = loadStructured(journalFile) { Journal.parse(it) }

    /**
     * 兼容旧调用点：文件不存在返回 null；文件存在但损坏直接抛 [CorruptSyncStateException]，
     * 不再静默返回 null。新代码请用 [loadJournalResult] 显式分流损坏状态。
     */
    fun loadJournal(): Journal? = when (val r = loadJournalResult()) {
        LoadResult.Absent -> null
        is LoadResult.Ok -> r.value
        is LoadResult.Corrupt -> throw CorruptSyncStateException(r.reason)
    }

    fun saveJournal(journal: Journal) {
        writeJsonAtomic(journalFile, journal.copy(updatedAt = System.currentTimeMillis()).toJson())
    }

    fun clearJournal() {
        journalFile.delete()
    }

    fun loadProgressResult(): LoadResult<Progress> = loadStructured(progressFile) { Progress.parse(it) }

    fun loadProgress(): Progress? = when (val r = loadProgressResult()) {
        LoadResult.Absent -> null
        is LoadResult.Ok -> r.value
        is LoadResult.Corrupt -> throw CorruptSyncStateException(r.reason)
    }

    fun saveProgress(progress: Progress) {
        writeJsonAtomic(progressFile, progress.toJson())
    }

    fun clearProgress() {
        progressFile.delete()
    }

    // ---------- 手机本地正式回滚点 ----------

    fun phoneGeneration(id: String): File = File(phoneDir, "gen-$id")

    fun phoneTmp(id: String): File = File(phoneDir, "tmp-$id")

    fun phoneCurrent(): String? {
        val obj = loadJson(File(phoneDir, "current.json")) ?: return null
        return optStr(obj, "snapshotId")
    }

    fun setPhoneCurrent(snapshotId: String?) {
        writeJsonAtomic(
            File(phoneDir, "current.json"),
            JSONObject().put("snapshotId", snapshotId ?: JSONObject.NULL),
        )
    }

    // ---------- 云端回滚点在手机侧的配对账本 ----------

    fun loadCloudStaging(): JSONObject? = loadJson(File(cloudDir, "staging.json"))

    fun saveCloudStaging(attemptId: String, sessionId: String?, baseline: JSONObject) {
        writeJsonAtomic(
            File(cloudDir, "staging.json"),
            JSONObject()
                .put("attemptId", attemptId)
                .put("sessionId", sessionId ?: JSONObject.NULL)
                .put("actionBaseline", baseline),
        )
    }

    fun clearCloudStaging() {
        File(cloudDir, "staging.json").delete()
        File(cloudDir, "staging-final-baseline.json").delete()
    }

    fun loadCloudFinalBaseline(): JSONObject? = loadJson(File(cloudDir, "staging-final-baseline.json"))

    fun saveCloudFinalBaseline(root: JSONObject) {
        writeJsonAtomic(File(cloudDir, "staging-final-baseline.json"), root)
    }

    fun loadCloudRetained(): JSONObject? = loadJson(File(cloudDir, "retained.json"))

    fun saveCloudRetained(snapshotId: String, createdAt: Long, baseline: JSONObject) {
        writeJsonAtomic(
            File(cloudDir, "retained.json"),
            JSONObject()
                .put("snapshotId", snapshotId)
                .put("createdAt", createdAt)
                .put("actionBaseline", baseline),
        )
    }

    fun clearCloudRetained() {
        File(cloudDir, "retained.json").delete()
    }

    // ---------- 原子 JSON ----------

    private fun <T> loadStructured(file: File, parse: (JSONObject) -> T): LoadResult<T> {
        if (!file.exists()) return LoadResult.Absent
        if (!file.isFile) return LoadResult.Corrupt("${file.name} 不是普通文件")
        val text = try {
            file.readText()
        } catch (e: Exception) {
            return LoadResult.Corrupt("${file.name} 读取失败：${e.message ?: e.javaClass.simpleName}")
        }
        if (text.isBlank()) return LoadResult.Corrupt("${file.name} 为空")
        val obj = try {
            JSONObject(text)
        } catch (e: Exception) {
            return LoadResult.Corrupt("${file.name} 无法解析：${e.message ?: e.javaClass.simpleName}")
        }
        return try {
            LoadResult.Ok(parse(obj))
        } catch (e: Exception) {
            LoadResult.Corrupt("${file.name} 字段非法：${e.message ?: e.javaClass.simpleName}")
        }
    }

    private fun loadJson(file: File): JSONObject? {
        if (!file.isFile) return null
        return try {
            JSONObject(file.readText())
        } catch (_: Exception) {
            null
        }
    }

    private fun writeJsonAtomic(file: File, obj: JSONObject) {
        SyncAtomicJson.write(file, obj)
    }

}

private fun optStr(o: JSONObject, name: String): String? {
    if (o.isNull(name)) return null
    return o.optString(name).ifBlank { null }
}

private fun requireString(o: JSONObject, name: String): String {
    if (!o.has(name) || o.isNull(name)) throw IllegalArgumentException("缺少字段 $name")
    val v = o.opt(name)
    if (v !is String) throw IllegalArgumentException("字段 $name 不是字符串")
    return v
}

private fun optionalString(o: JSONObject, name: String): String? {
    if (!o.has(name) || o.isNull(name)) return null
    val v = o.opt(name)
    if (v !is String) throw IllegalArgumentException("字段 $name 不是字符串")
    return v.ifBlank { null }
}

private fun requireBoolean(o: JSONObject, name: String): Boolean {
    if (!o.has(name) || o.isNull(name)) throw IllegalArgumentException("缺少字段 $name")
    val v = o.opt(name)
    if (v !is Boolean) throw IllegalArgumentException("字段 $name 不是布尔值")
    return v
}

private fun requireLong(o: JSONObject, name: String, scope: String = ""): Long {
    val v = optionalLong(o, name)
        ?: throw IllegalArgumentException("缺少或非法的数字字段 ${if (scope.isEmpty()) name else "$scope.$name"}")
    return v
}

private fun optionalLong(o: JSONObject, name: String): Long? {
    if (!o.has(name) || o.isNull(name)) return null
    return when (val v = o.opt(name)) {
        is Number -> v.toLong()
        is String -> v.toLongOrNull() ?: throw IllegalArgumentException("字段 $name 不是数字")
        else -> throw IllegalArgumentException("字段 $name 不是数字")
    }
}
