package com.tavern.app.sync

import android.content.Context
import org.json.JSONArray
import org.json.JSONObject
import java.io.File

/**
 * 同步基线：上一次成功同步后两端的清单。
 *
 * 存成 App 私有目录下的一个 JSON 文件，不进系统备份、不进同步包。
 * 用 org.json 而不是手写解析：这里结构固定，且工程本来就带 org.json 依赖。
 *
 * 基线是判定「谁改过」的唯一依据（SyncPlanner.plan 的 baseline 参数）。
 * 它丢了就等于回到首次同步——所有文件都要人确认，所以读写都做成原子替换。
 *
 * 2026-12-14：改为接收 [File] 而不是只收 [Context]，是为了能在 JVM 单测里
 * 用临时目录跑（工程没装 Robolectric，Context 在单测里拿不到 filesDir）。
 * 界面侧继续用 SyncStore(context) 这个次构造，调用方不用改。
 */
class SyncStore(private val file: File) {

    constructor(context: Context) : this(File(context.filesDir, "sync-baseline.json"))

    data class Baseline(
        val entries: Map<String, SyncEntry>,
        val lastSyncedUtc: Long,
        val lastDirection: String,
        /**
         * 首次全量同步是否已经完成。
         *
         * 2026-12-14 加：断点续传要让「基线空不空」不再可用作首次同步的判据——
         * 首次同步每传完一批就把这批写进基线，中断后基线已经非空。
         * 那时若还按基线判，剩下的文件会被当成「仅存在于一端」拦下来，
         * 反而永远传不完。所以首次同步是否结束要单独记一个标志。
         */
        val initialSyncDone: Boolean = false,
        /**
         * 首次同步进行中的方向（REMOTE_ONLY / LOCAL_ONLY），空表示没有进行中的。
         *
         * 2026-12-14 加：方向原本只存在界面内存里，退出页面就丢，
         * 中断后重进又要二选一。存下来之后能直接接着传。
         */
        val pendingDirection: String = "",
    ) {
        companion object {
            val EMPTY = Baseline(emptyMap(), 0L, "")
        }
    }

    fun load(): Baseline {
        val root = loadRoot() ?: return Baseline.EMPTY
        return try {
            val arr = root.optJSONArray("entries") ?: JSONArray()
            val map = LinkedHashMap<String, SyncEntry>()
            for (i in 0 until arr.length()) {
                val o = arr.getJSONObject(i)
                val key = o.optString("key")
                if (key.isEmpty()) continue
                map[key] = SyncEntry(
                    key = key,
                    size = o.optLong("size", 0),
                    mtimeUtc = o.optLong("mtimeUtc", 0),
                    sha256 = if (o.isNull("sha256")) null else o.optString("sha256", "").ifEmpty { null },
                )
            }
            Baseline(
                entries = map,
                lastSyncedUtc = root.optLong("lastSyncedUtc", 0),
                lastDirection = root.optString("lastDirection", ""),
                // 2026-12-14 兼容：这两个字段是断点续传加的，本次拉取跑的还是旧版本，
                // 它写出的基线没有这两个键。旧版本只在全部成功后才写基线，
                // 所以「有内容」就等价于「首次同步已完成」——按此推断，
                // 否则装上新版本会把已完成的同步误判成首次，又叫用户二选一。
                initialSyncDone = if (root.has("initialSyncDone")) {
                    root.optBoolean("initialSyncDone", false)
                } else {
                    arr.length() > 0
                },
                pendingDirection = root.optString("pendingDirection", ""),
            )
        } catch (_: Exception) {
            // 基线损坏不静默当空用——那会把下一轮变成首次同步，让所有文件都要人确认。
            // 这里保留文件原样，返回空并把是否可读的判断交给界面。
            Baseline.EMPTY
        }
    }

    /** 原样读取基线 JSON；快照/回滚要保存完整字段时用。 */
    fun loadRoot(): JSONObject? {
        if (!file.isFile) return null
        return try {
            JSONObject(file.readText())
        } catch (_: Exception) {
            null
        }
    }

    /** 原样写基线 JSON（快照回滚用），整份原子替换。 */
    fun saveRoot(root: JSONObject) {
        SyncAtomicJson.write(file, root)
    }

    /**
     * 原子写：先写 .tmp 再改名，避免中途崩溃留下半截基线。
     *
     * @param initialSyncDone  首次全量同步是否已完成。分批写入时保持原值，
     *                         全部批次成功后才由执行器置 true。
     * @param pendingDirection 首次同步进行中的方向；传 null 表示保持原值。
     * @param lastSyncedUtc    只在两端内容已一致、仅补基线时传原值；普通同步默认取当前时刻。
     */
    fun saveBaseline(
        entries: Map<String, SyncEntry>,
        direction: String = "",
        initialSyncDone: Boolean? = null,
        pendingDirection: String? = null,
        lastSyncedUtc: Long? = null,
    ) {
        // 未显式指定的字段沿用磁盘上的现值，避免分批写入时把标志冲掉。
        val prev = if (initialSyncDone == null || pendingDirection == null) load() else null

        val arr = JSONArray()
        for (e in entries.values.sortedBy { it.key }) {
            val o = JSONObject()
            o.put("key", e.key)
            o.put("size", e.size)
            o.put("mtimeUtc", e.mtimeUtc)
            if (e.sha256 != null) o.put("sha256", e.sha256) else o.put("sha256", JSONObject.NULL)
            arr.put(o)
        }
        val root = JSONObject()
        root.put("entries", arr)
        root.put("lastSyncedUtc", lastSyncedUtc ?: System.currentTimeMillis())
        root.put("lastDirection", direction)
        root.put("initialSyncDone", initialSyncDone ?: prev?.initialSyncDone ?: false)
        root.put("pendingDirection", pendingDirection ?: prev?.pendingDirection ?: "")

        SyncAtomicJson.write(file, root)
    }

    fun clear() {
        if (file.isFile) file.delete()
    }
}
