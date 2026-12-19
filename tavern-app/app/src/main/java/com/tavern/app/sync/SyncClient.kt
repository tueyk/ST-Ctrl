package com.tavern.app.sync

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.json.JSONObject
import java.io.File
import java.io.IOException
import java.net.HttpURLConnection
import java.net.URL
import java.net.URLEncoder
import java.nio.file.Files
import java.nio.file.StandardCopyOption
import java.security.MessageDigest

/**
 * 与云端同步服务通信的客户端。
 *
 * 只走 HTTP，不需要 SSH：服务只监听云端回环，经现有隧道转发到本地的地址。
 * 令牌在首次配对时输入一次，之后每次都带在头里。
 *
 * 网络调用全部在 IO 线程，且每个请求单独建连接（用完即关），
 * 因为经隧道时长连接会被中间层掐断，重连比复用可靠。
 *
 * 2026-12-15 加快照/回滚会话接口（接口契约以《同步快照与回滚设计》第六节及
 * 服务端实现对齐结果为准）：
 *   POST /session/begin {attemptId}         短请求，不等云端长拷贝
 *   GET  /session/status[?sessionId=]       短轮询
 *   POST /session/commit {sessionId}        长超时（可能提升数百 MB 快照）
 *   POST /session/abort {sessionId}         长超时（可能恢复数百 MB 快照）
 *   POST /rollback/apply {requestId,snapshotId}  长超时
 *   PUT  /file 必须带 X-Sync-Session
 */
class SyncClient(
    private val baseUrl: String,
    private val token: String,
    private val connectTimeoutMs: Int = 15_000,
    private val readTimeoutMs: Int = 60_000,
    private val shortReadTimeoutMs: Int = 20_000,
    private val longReadTimeoutMs: Int = 900_000,
) {

    data class RemoteEntry(val key: String, val size: Long, val mtimeUtc: Long, val sha256: String?)

    /**
     * 服务不可达、令牌错、返回不符合预期时抛这个，带上人能读懂的原因。
     *
     * @param httpStatus 服务端 HTTP 状态码；网络层异常时为 null
     * @param retryable  显式指定是否可自动重试；null 时由 HTTP 状态决定
     */
    class SyncException(
        message: String,
        cause: Throwable? = null,
        val httpStatus: Int? = null,
        val retryable: Boolean? = null,
    ) : IOException(message, cause)

    data class Session(
        val sessionId: String?,
        val phase: String,
        val attemptId: String? = null,
        val action: String? = null,
        val snapshotId: String? = null,
        val createdAt: Long? = null,
    )

    data class RetainedInfo(
        val snapshotId: String,
        val createdAt: Long? = null,
        val files: Int? = null,
        val bytes: Long? = null,
    )

    data class Completion(
        val outcome: String,
        val sessionId: String? = null,
        val snapshotId: String? = null,
        val createdAt: Long? = null,
        val files: Int? = null,
        val bytes: Long? = null,
    )

    data class StatusResult(
        /** 无参 status：IDLE/SNAPSHOTTING/ACTIVE/ROLLING_BACK；带 sessionId：SNAPSHOTTING/ACTIVE/ROLLING_BACK/COMMITTED/ABORTED/FAILED/UNKNOWN。 */
        val phase: String,
        val session: Session? = null,
        val retained: RetainedInfo? = null,
        val completed: Completion? = null,
    )

    data class BeginResult(
        val sessionId: String?,
        val phase: String,
        val status: StatusResult,
    )

    data class CommitResult(
        val status: String,
        val sessionId: String?,
        val snapshotId: String?,
        val createdAt: Long?,
        val files: Int?,
        val bytes: Long?,
        val retained: RetainedInfo?,
        val statusResult: StatusResult,
    )

    data class RollbackResult(
        val status: String,
        val requestId: String?,
        val snapshotId: String?,
        val appliedAt: Long?,
        val retained: RetainedInfo?,
    )

    data class Uploaded(val sha256: String, val size: Long)

    suspend fun health(): Boolean = withContext(Dispatchers.IO) {
        val conn = open("/health", "GET", authorized = false, readTimeout = shortReadTimeoutMs)
        try {
            conn.responseCode == 200
        } finally {
            conn.disconnect()
        }
    }

    suspend fun manifest(): List<RemoteEntry> = withContext(Dispatchers.IO) {
        val conn = open("/manifest", "GET")
        val body = try {
            readBody(conn)
        } finally {
            conn.disconnect()
        }
        parseManifest(body)
    }

    // ---------- 快照/回滚会话接口 ----------

    /** 开始一次上传会话。短请求；云端在后台拍快照，随后用 [status] 轮询。 */
    suspend fun begin(attemptId: String): BeginResult = withContext(Dispatchers.IO) {
        val body = requestJson(
            path = "/session/begin",
            method = "POST",
            body = JSONObject().put("attemptId", attemptId),
            timeoutMs = shortReadTimeoutMs,
        )
        val status = parseStatus(body)
        val sessionId = body.optString("sessionId").ifBlank { status.session?.sessionId }
        val phase = body.optString("phase").ifBlank { status.session?.phase ?: status.phase }
        BeginResult(sessionId = sessionId, phase = phase, status = status)
    }

    /** 查询当前会话/回滚状态；带 sessionId 时还返回该会话的完成记录或阶段。 */
    suspend fun status(sessionId: String? = null): StatusResult = withContext(Dispatchers.IO) {
        val path = if (sessionId == null) "/session/status" else "/session/status?sessionId=${encode(sessionId)}"
        val body = requestJson(path = path, method = "GET", timeoutMs = shortReadTimeoutMs)
        parseStatus(body)
    }

    /** 提交上传会话：云端把暂存快照提升为正式云端回滚点。长超时，按 sessionId 幂等。 */
    suspend fun commit(sessionId: String): CommitResult = withContext(Dispatchers.IO) {
        val body = requestJson(
            path = "/session/commit",
            method = "POST",
            body = JSONObject().put("sessionId", sessionId),
            timeoutMs = longReadTimeoutMs,
        )
        val status = parseStatus(body)
        val snapObj = body.optJSONObject("snapshot")
        val sessionObj = body.optJSONObject("session")
        val completedObj = body.optJSONObject("completed")
        val snapshotId = sequenceOf(
            optStr(body, "snapshotId"),
            snapObj?.let { optStr(it, "snapshotId") },
            sessionObj?.let { optStr(it, "snapshotId") },
            status.session?.snapshotId,
            status.retained?.snapshotId,
        ).filterNotNull().firstOrNull() ?: sessionId
        val createdAt = extractLong(body, "createdAt", "created_at", "time")
            ?: extractLong(snapObj, "createdAt", "created_at", "time")
            ?: extractLong(sessionObj, "createdAt", "created_at", "time")
            ?: extractLong(completedObj, "createdAt", "completedAt", "time")
            ?: status.retained?.createdAt
        val files = extractInt(body, "files", "fileCount", "file_count")
            ?: extractInt(snapObj, "files", "fileCount", "file_count")
            ?: status.retained?.files
        val bytes = extractLong(body, "bytes", "totalBytes", "total_bytes")
            ?: extractLong(snapObj, "bytes", "totalBytes", "total_bytes")
            ?: status.retained?.bytes
        CommitResult(
            status = body.optString("status").ifBlank { "committed" },
            sessionId = body.optString("sessionId").ifBlank { sessionId },
            snapshotId = snapshotId,
            createdAt = createdAt,
            files = files,
            bytes = bytes,
            retained = status.retained,
            statusResult = status,
        )
    }

    /** 放弃本次未完成上传：云端用该会话暂存快照恢复。长超时，幂等。只在用户明确选择放弃时调用。 */
    suspend fun abort(sessionId: String): StatusResult = withContext(Dispatchers.IO) {
        val body = requestJson(
            path = "/session/abort",
            method = "POST",
            body = JSONObject().put("sessionId", sessionId),
            timeoutMs = longReadTimeoutMs,
        )
        parseStatus(body)
    }

    /** 手动云端回滚：恢复云端正式回滚点并消费它。长超时，同 requestId 幂等。 */
    suspend fun rollbackApply(requestId: String, snapshotId: String): RollbackResult = withContext(Dispatchers.IO) {
        val body = requestJson(
            path = "/rollback/apply",
            method = "POST",
            body = JSONObject().put("requestId", requestId).put("snapshotId", snapshotId),
            timeoutMs = longReadTimeoutMs,
        )
        val status = parseStatus(body)
        val rec = body.optJSONObject("completed")
        RollbackResult(
            status = body.optString("status").ifBlank { "applied" },
            requestId = body.optString("requestId").ifBlank { requestId },
            snapshotId = body.optString("snapshotId").ifBlank { snapshotId },
            appliedAt = extractLong(rec, "completedAt", "appliedAt", "createdAt", "time")
                ?: extractLong(body, "completedAt")
                ?: extractLong(body.optJSONObject("result"), "completedAt", "appliedAt", "createdAt", "time"),
            retained = status.retained,
        )
    }

    // ---------- 文件传输 ----------

    /**
     * 下载单个文件到 [dest]，校验 sha256 后原子落位。返回实际写入的字节数。
     *
     * @param onBytes 每读一块回调一次这一块的字节数（增量，不是累计）。
     *                抛异常（例如用户暂停）时本方法删除临时文件并把异常原样抛给调用方。
     */
    suspend fun download(
        key: String,
        dest: File,
        expectedSha: String?,
        onBytes: ((Long) -> Unit)? = null,
    ): Long = withContext(Dispatchers.IO) {
        // fail-closed：期望哈希必须非空且是合法 64 位 hex；缺省/null 不允许跳过校验。
        val expected = expectedSha?.takeIf { SyncActionPolicy.isValidSha256(it) }
            ?: throw SyncException("缺少或非法校验哈希：$key", retryable = false)
        val conn = open("/file?key=${encode(key)}", "GET")
        val tmp = File(dest.absolutePath + ".partial")
        try {
            val code = conn.responseCode
            if (code != 200) {
                val text = readStream(conn.errorStream)
                throw SyncException(
                    "下载失败（HTTP $code）：$key${errorSuffix(text)}",
                    httpStatus = code,
                )
            }
            dest.parentFile?.mkdirs()
            val digest = MessageDigest.getInstance("SHA-256")
            var written = 0L
            conn.inputStream.use { input ->
                tmp.outputStream().use { out ->
                    val buf = ByteArray(1 shl 16)
                    while (true) {
                        val n = input.read(buf)
                        if (n < 0) break
                        out.write(buf, 0, n)
                        digest.update(buf, 0, n)
                        written += n
                        onBytes?.invoke(n.toLong())
                    }
                    out.flush()
                }
            }
            val actual = digest.digest().joinToString("") { "%02x".format(it) }
            if (!actual.equals(expected, ignoreCase = true)) {
                tmp.delete()
                throw SyncException("校验失败，已丢弃：$key", retryable = false)
            }
            try {
                Files.move(tmp.toPath(), dest.toPath(), StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE)
            } catch (_: Exception) {
                if (!tmp.renameTo(dest)) {
                    tmp.copyTo(dest, overwrite = true)
                    tmp.delete()
                }
            }
            written
        } catch (e: Exception) {
            // 中断/暂停/校验失败/网络断开都不留半截 .partial。
            try { tmp.delete() } catch (_: Exception) {}
            throw e
        } finally {
            conn.disconnect()
        }
    }

    /**
     * 上传单个文件内容（内存版，保留给兼容调用）。服务端会自己算哈希并与头里的一致才落位。
     * @return 内容 sha256（十六进制）。
     */
    suspend fun upload(
        key: String,
        bytes: ByteArray,
        onBytes: ((Long) -> Unit)? = null,
        sessionId: String? = null,
    ): String = withContext(Dispatchers.IO) {
        val sha = MessageDigest.getInstance("SHA-256").digest(bytes).joinToString("") { "%02x".format(it) }
        val conn = open("/file?key=${encode(key)}", "PUT")
        try {
            conn.doOutput = true
            conn.setRequestProperty("Content-Type", "application/octet-stream")
            conn.setRequestProperty("X-Content-SHA256", sha)
            if (sessionId != null) conn.setRequestProperty("X-Sync-Session", sessionId)
            conn.setFixedLengthStreamingMode(bytes.size)
            conn.outputStream.use { out ->
                val chunk = 1 shl 16
                var sent = 0
                while (sent < bytes.size) {
                    val n = minOf(chunk, bytes.size - sent)
                    out.write(bytes, sent, n)
                    sent += n
                    onBytes?.invoke(n.toLong())
                }
            }
            val code = conn.responseCode
            val text = if (code in 200..299) readStream(conn.inputStream) else readStream(conn.errorStream)
            if (code != 200) {
                throw SyncException("上传失败（HTTP $code）：$key${errorSuffix(text)}", httpStatus = code)
            }
            val returned = extractString(text, "sha256")?.takeIf { SyncActionPolicy.isValidSha256(it) }
                ?: throw SyncException("上传响应缺少或非法校验哈希：$key", retryable = false)
            if (!returned.equals(sha, ignoreCase = true)) {
                throw SyncException("服务端返回哈希与上传内容不一致：$key", retryable = false)
            }
            returned
        } finally {
            conn.disconnect()
        }
    }

    /**
     * 流式上传本地文件，避免把大文件整份 readBytes() 进内存。
     * PUT /file 必带 X-Sync-Session；服务端只在会话 ACTIVE 时接受。
     */
    suspend fun uploadFile(
        key: String,
        file: File,
        sessionId: String,
        onBytes: ((Long) -> Unit)? = null,
    ): Uploaded = withContext(Dispatchers.IO) {
        if (!file.isFile) throw SyncException("本地文件不存在：$key", retryable = false)
        val size = file.length()
        val sha = sha256(file)
        val conn = open("/file?key=${encode(key)}", "PUT")
        try {
            conn.doOutput = true
            conn.setRequestProperty("Content-Type", "application/octet-stream")
            conn.setRequestProperty("X-Content-SHA256", sha)
            conn.setRequestProperty("X-Sync-Session", sessionId)
            conn.setFixedLengthStreamingMode(size)
            conn.outputStream.use { out ->
                file.inputStream().use { input ->
                    val chunk = 1 shl 16
                    val buf = ByteArray(chunk)
                    var sent = 0L
                    while (true) {
                        val n = input.read(buf)
                        if (n < 0) break
                        out.write(buf, 0, n)
                        sent += n
                        onBytes?.invoke(n.toLong())
                    }
                    if (sent != size) {
                        throw IOException("本地文件在上传期间发生变化：$key")
                    }
                }
            }
            val code = conn.responseCode
            val text = if (code in 200..299) readStream(conn.inputStream) else readStream(conn.errorStream)
            if (code != 200) {
                throw SyncException("上传失败（HTTP $code）：$key${errorSuffix(text)}", httpStatus = code)
            }
            val returnedSha = extractString(text, "sha256")?.takeIf { SyncActionPolicy.isValidSha256(it) }
                ?: throw SyncException("上传响应缺少或非法校验哈希：$key", retryable = false)
            if (!returnedSha.equals(sha, ignoreCase = true)) {
                throw SyncException("服务端返回哈希与上传内容不一致：$key", retryable = false)
            }
            val returnedSize = extractNumber(text, "size") ?: size
            Uploaded(returnedSha, returnedSize)
        } finally {
            conn.disconnect()
        }
    }

    /** 首次同步整端对齐：在 ACTIVE 上传会话内删除云端独有的同步范围普通文件。 */
    suspend fun deleteFile(key: String, sessionId: String): Boolean = withContext(Dispatchers.IO) {
        val body = requestJson(
            path = "/session/delete",
            method = "POST",
            body = JSONObject().put("sessionId", sessionId).put("key", key),
            timeoutMs = readTimeoutMs,
        )
        if (body.optBoolean("ok", false)) body.optBoolean("deleted", false) else false
    }

    // ---------- 内部：HTTP ----------

    private fun open(
        path: String,
        method: String,
        authorized: Boolean = true,
        readTimeout: Int = readTimeoutMs,
    ): HttpURLConnection {
        val conn = URL(baseUrl.trimEnd('/') + path).openConnection() as HttpURLConnection
        conn.requestMethod = method
        conn.connectTimeout = connectTimeoutMs
        conn.readTimeout = readTimeout
        conn.useCaches = false
        conn.instanceFollowRedirects = false
        if (authorized) conn.setRequestProperty("Authorization", "Bearer $token")
        return conn
    }

    private fun requestJson(
        path: String,
        method: String,
        body: JSONObject? = null,
        timeoutMs: Int = readTimeoutMs,
    ): JSONObject {
        val conn = open(path, method, readTimeout = timeoutMs)
        try {
            if (body != null) {
                conn.doOutput = true
                conn.setRequestProperty("Content-Type", "application/json; charset=utf-8")
                conn.setRequestProperty("Accept", "application/json")
                val bytes = body.toString().toByteArray(Charsets.UTF_8)
                conn.setFixedLengthStreamingMode(bytes.size)
                conn.outputStream.use { it.write(bytes) }
            }
            val code = conn.responseCode
            val text = if (code in 200..299) readStream(conn.inputStream) else readStream(conn.errorStream)
            if (code !in 200..299) {
                val msg = parseError(text) ?: "服务返回 HTTP $code：${conn.responseMessage.orEmpty()}"
                throw SyncException(msg, httpStatus = code)
            }
            if (text.isBlank()) return JSONObject()
            return try {
                JSONObject(text)
            } catch (e: Exception) {
                throw SyncException("服务响应格式不符合预期：${e.message}", e, retryable = false)
            }
        } finally {
            conn.disconnect()
        }
    }

    private fun readStream(stream: java.io.InputStream?): String =
        try {
            stream?.bufferedReader(Charsets.UTF_8)?.use { it.readText() } ?: ""
        } catch (_: Exception) {
            ""
        }

    private fun readBody(conn: HttpURLConnection): String {
        val code = conn.responseCode
        if (code != 200) {
            val text = readStream(conn.errorStream)
            val msg = parseError(text) ?: "服务返回 HTTP $code：${conn.responseMessage.orEmpty()}"
            throw SyncException(msg, httpStatus = code)
        }
        return conn.inputStream.bufferedReader(Charsets.UTF_8).use { it.readText() }
    }

    private fun parseError(text: String): String? {
        if (text.isBlank()) return null
        return try {
            val o = JSONObject(text)
            o.optString("error").ifBlank { o.optString("message").ifBlank { null } }
        } catch (_: Exception) {
            text.trim().take(200).ifBlank { null }
        }
    }

    private fun errorSuffix(text: String): String {
        val msg = parseError(text) ?: return ""
        return "：$msg"
    }

    private fun encode(s: String): String = URLEncoder.encode(s, "UTF-8").replace("+", "%20")

    // ---------- 内部：响应解析 ----------

    /**
     * 解析 {ok, phase, session, retained, completed}。
     * 兼容服务端把完成记录放在 completed 里的约定；completed 可以是对象或 null。
     */
    private fun parseStatus(body: JSONObject): StatusResult {
        val sessionObj = body.optJSONObject("session") ?: body.optJSONObject("current")
        val session = sessionObj?.let { parseSession(it) } ?: run {
            // 有些响应把 sessionId/phase 直接平铺在顶层。
            if (body.has("sessionId") && body.has("phase") && !isTerminalOutcome(body.optString("phase"))) {
                Session(
                    sessionId = optStr(body, "sessionId"),
                    phase = body.optString("phase"),
                    attemptId = optStr(body, "attemptId"),
                    action = optStr(body, "action"),
                    snapshotId = optStr(body, "snapshotId"),
                    createdAt = extractLong(body, "createdAt", "created_at", "time"),
                )
            } else null
        }
        val retained = body.optJSONObject("retained")?.let { parseRetained(it) }
        val completedObj = body.optJSONObject("completed")
        val completed = completedObj?.let { parseCompletion(it) } ?: run {
            val phase = body.optString("phase")
            if (isTerminalOutcome(phase)) {
                Completion(
                    outcome = phase.lowercase(),
                    sessionId = optStr(body, "sessionId"),
                    snapshotId = optStr(body, "snapshotId") ?: session?.snapshotId,
                    createdAt = extractLong(body, "createdAt", "created_at", "time")
                        ?: session?.createdAt,
                )
            } else null
        }
        val phase = body.optString("phase").ifBlank {
            completed?.outcome?.uppercase() ?: session?.phase ?: ""
        }
        return StatusResult(phase = phase, session = session, retained = retained, completed = completed)
    }

    private fun parseSession(o: JSONObject): Session = Session(
        sessionId = optStr(o, "sessionId") ?: optStr(o, "id"),
        phase = o.optString("phase").ifBlank { o.optString("status") },
        attemptId = optStr(o, "attemptId"),
        action = optStr(o, "action"),
        snapshotId = optStr(o, "snapshotId"),
        createdAt = extractLong(o, "createdAt", "created_at", "startedAt", "time"),
    )

    private fun parseRetained(o: JSONObject): RetainedInfo? {
        val id = optStr(o, "snapshotId") ?: return null
        return RetainedInfo(
            snapshotId = id,
            createdAt = extractLong(o, "createdAt", "created_at", "time"),
            files = extractInt(o, "files", "fileCount", "file_count"),
            bytes = extractLong(o, "bytes", "totalBytes", "total_bytes"),
        )
    }

    private fun parseCompletion(o: JSONObject): Completion {
        val outcome = (optStr(o, "status") ?: optStr(o, "outcome") ?: optStr(o, "state")
            ?: optStr(o, "phase") ?: optStr(o, "result") ?: "").lowercase()
        return Completion(
            outcome = outcome,
            sessionId = optStr(o, "sessionId"),
            snapshotId = optStr(o, "snapshotId"),
            createdAt = extractLong(o, "createdAt", "completedAt", "appliedAt", "time"),
            files = extractInt(o, "files", "fileCount", "file_count"),
            bytes = extractLong(o, "bytes", "totalBytes", "total_bytes"),
        )
    }

    private fun isTerminalOutcome(phase: String): Boolean = when (phase.uppercase()) {
        "COMMITTED", "ABORTED", "FAILED", "APPLIED", "UNKNOWN" -> true
        else -> false
    }

    private fun optStr(o: JSONObject, name: String): String? {
        if (!o.has(name) || o.isNull(name)) return null
        return o.optString(name).ifBlank { null }
    }

    private fun extractLong(o: JSONObject?, vararg names: String): Long? {
        if (o == null) return null
        for (name in names) {
            if (!o.has(name) || o.isNull(name)) continue
            val v = o.opt(name)
            when (v) {
                is Number -> return v.toLong()
                is String -> v.toLongOrNull()?.let { return it }
            }
        }
        return null
    }

    private fun extractInt(o: JSONObject?, vararg names: String): Int? {
        val v = extractLong(o, *names) ?: return null
        return v.toInt()
    }

    private fun sha256(file: File): String {
        val digest = MessageDigest.getInstance("SHA-256")
        file.inputStream().use { input ->
            val buf = ByteArray(64 * 1024)
            while (true) {
                val n = input.read(buf)
                if (n < 0) break
                digest.update(buf, 0, n)
            }
        }
        return digest.digest().joinToString("") { "%02x".format(it) }
    }

    /**
     * 解析清单。手写而不是引 JSONObject：这个文件在两个平台（JVM 单测与真机）都要跑，
     * 结构固定且简单，手写解析能避免对上 json 库版本。
     */
    internal fun parseManifest(body: String): List<RemoteEntry> {
        val out = mutableListOf<RemoteEntry>()
        // 服务端返回 {"ok":true,"entries":[{...},...]}
        val entriesIdx = body.indexOf("\"entries\"")
        if (entriesIdx < 0) throw SyncException("清单格式不符合预期：缺少 entries", retryable = false)
        val arrStart = body.indexOf('[', entriesIdx)
        if (arrStart < 0) throw SyncException("清单格式不符合预期：entries 不是数组", retryable = false)
        var i = arrStart + 1
        while (i < body.length) {
            val objStart = body.indexOf('{', i)
            if (objStart < 0) break
            val objEnd = matchingBrace(body, objStart)
            if (objEnd < 0) throw SyncException("清单格式不符合预期：对象未闭合", retryable = false)
            val key = extractString(body, objStart, objEnd, "key")
            if (key != null) {
                val size = extractNumber(body, objStart, objEnd, "size") ?: 0L
                val mtime = extractNumber(body, objStart, objEnd, "mtimeUtc") ?: 0L
                val sha = extractString(body, objStart, objEnd, "sha256")
                out += RemoteEntry(key, size, mtime, sha)
            }
            i = objEnd + 1
        }
        return out
    }

    private fun matchingBrace(s: String, start: Int): Int {
        var depth = 0
        var inStr = false
        var esc = false
        for (i in start until s.length) {
            val c = s[i]
            when {
                esc -> esc = false
                c == '\\' && inStr -> esc = true
                c == '"' -> inStr = !inStr
                inStr -> {}
                c == '{' -> depth++
                c == '}' -> { depth--; if (depth == 0) return i }
            }
        }
        return -1
    }

    private fun extractString(s: String, from: Int, to: Int, field: String): String? {
        val idx = s.indexOf("\"$field\"", from)
        if (idx < 0 || idx > to) return null
        val colon = s.indexOf(':', idx)
        if (colon < 0) return null
        var p = colon + 1
        while (p < to && s[p].isWhitespace()) p++
        if (p < to && s[p] == 'n') return null // null
        if (p >= to || s[p] != '"') return null
        p++
        val sb = StringBuilder()
        var esc = false
        while (p < to) {
            val c = s[p]
            if (esc) {
                when (c) {
                    'n' -> sb.append('\n')
                    'r' -> sb.append('\r')
                    't' -> sb.append('\t')
                    'u' -> {
                        val hex = s.substring(p + 1, minOf(p + 5, to))
                        runCatching { sb.append(hex.toInt(16).toChar()) }
                        p += 4
                    }
                    else -> sb.append(c)
                }
                esc = false
            } else if (c == '\\') {
                esc = true
            } else if (c == '"') {
                return sb.toString()
            } else {
                sb.append(c)
            }
            p++
        }
        return sb.toString()
    }

    private fun extractNumber(s: String, from: Int, to: Int, field: String): Long? {
        val idx = s.indexOf("\"$field\"", from)
        if (idx < 0 || idx > to) return null
        val colon = s.indexOf(':', idx)
        if (colon < 0) return null
        var p = colon + 1
        while (p < to && s[p].isWhitespace()) p++
        val start = p
        while (p < to && (s[p].isDigit() || s[p] == '-' || s[p] == '.')) p++
        if (p == start) return null
        val raw = s.substring(start, p)
        return raw.toLongOrNull() ?: raw.toDoubleOrNull()?.toLong()
    }

    private fun extractString(text: String, field: String): String? {
        val o = try { JSONObject(text) } catch (_: Exception) { return null }
        return optStr(o, field)
    }

    private fun extractNumber(text: String, field: String): Long? {
        val o = try { JSONObject(text) } catch (_: Exception) { return null }
        return extractLong(o, field)
    }
}
