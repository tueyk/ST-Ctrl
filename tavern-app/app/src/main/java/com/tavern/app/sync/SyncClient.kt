package com.tavern.app.sync

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import java.io.File
import java.io.IOException
import java.net.HttpURLConnection
import java.net.URL
import java.net.URLEncoder
import java.security.MessageDigest

/**
 * 与 VPS 同步服务通信的客户端。
 *
 * 只走 HTTP，不需要 SSH：服务只监听 VPS 回环，经现有隧道转发到手机的本地地址。
 * 令牌在首次配对时输入一次，之后每次都带在头里。
 *
 * 网络调用全部在 IO 线程，且每个请求单独建连接（用完即关），
 * 因为经隧道时长连接会被中间层掐断，重连比复用可靠。
 */
class SyncClient(
    private val baseUrl: String,
    private val token: String,
    private val connectTimeoutMs: Int = 15_000,
    private val readTimeoutMs: Int = 60_000,
) {

    data class RemoteEntry(val key: String, val size: Long, val mtimeUtc: Long, val sha256: String?)

    /** 服务不可达、令牌错、返回不符合预期时抛这个，带上人能读懂的原因。 */
    class SyncException(message: String, cause: Throwable? = null) : IOException(message, cause)

    suspend fun health(): Boolean = withContext(Dispatchers.IO) {
        val conn = open("/health", "GET", authorized = false)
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

    /**
     * 下载单个文件到 [dest]，校验 sha256 后落位。返回实际写入的字节数。
     *
     * @param onBytes 每读一块回调一次**这一块的字节数（增量，不是累计）**。
     *                2026-12-14 修：原来传累计值，调用方按增量累加，
     *                结果一个 1 MB 的文件被算成 1+2+…+1024 KB，进度条显示
     *                2.5 GB / 461 MB 这种不可能的数字。增量语义没有歧义。
     *                回调在 IO 线程触发，调用方负责切线程与节流。
     */
    suspend fun download(
        key: String,
        dest: File,
        expectedSha: String?,
        onBytes: ((Long) -> Unit)? = null,
    ): Long = withContext(Dispatchers.IO) {
        val conn = open("/file?key=${encode(key)}", "GET")
        try {
            if (conn.responseCode != 200) throw SyncException("下载失败（HTTP ${conn.responseCode}）：$key")
            dest.parentFile?.mkdirs()
            val tmp = File(dest.absolutePath + ".partial")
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
                }
            }
            val actual = digest.digest().joinToString("") { "%02x".format(it) }
            if (expectedSha != null && !actual.equals(expectedSha, ignoreCase = true)) {
                tmp.delete()
                throw SyncException("校验失败，已丢弃：$key")
            }
            if (!tmp.renameTo(dest)) {
                tmp.copyTo(dest, overwrite = true)
                tmp.delete()
            }
            written
        } finally {
            conn.disconnect()
        }
    }

    /**
     * 上传单个文件内容，服务端会自己算哈希并与头里的一致才落位。
     *
     * @param onBytes 每写一块回调一次**这一块的字节数（增量）**，理由同 [download]。
     * @return 内容 sha256（十六进制）。2026-12-14 起返回它：基线要记哈希，
     *         有哈希时比对只认内容，不再被两端不同的 mtime 影响。
     */
    suspend fun upload(
        key: String,
        bytes: ByteArray,
        onBytes: ((Long) -> Unit)? = null,
    ): String = withContext(Dispatchers.IO) {
        val sha = MessageDigest.getInstance("SHA-256").digest(bytes).joinToString("") { "%02x".format(it) }
        val conn = open("/file?key=${encode(key)}", "PUT")
        try {
            conn.doOutput = true
            conn.setRequestProperty("Content-Type", "application/octet-stream")
            conn.setRequestProperty("X-Content-SHA256", sha)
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
            if (conn.responseCode != 200) {
                throw SyncException("上传失败（HTTP ${conn.responseCode}）：$key")
            }
            sha
        } finally {
            conn.disconnect()
        }
    }

    // ---------- 内部 ----------

    private fun open(path: String, method: String, authorized: Boolean = true): HttpURLConnection {
        val conn = URL(baseUrl.trimEnd('/') + path).openConnection() as HttpURLConnection
        conn.requestMethod = method
        conn.connectTimeout = connectTimeoutMs
        conn.readTimeout = readTimeoutMs
        if (authorized) conn.setRequestProperty("Authorization", "Bearer $token")
        return conn
    }

    private fun readBody(conn: HttpURLConnection): String {
        if (conn.responseCode != 200) {
            throw SyncException("服务返回 HTTP ${conn.responseCode}：${conn.responseMessage.orEmpty()}")
        }
        return conn.inputStream.bufferedReader(Charsets.UTF_8).use { it.readText() }
    }

    private fun encode(s: String): String = URLEncoder.encode(s, "UTF-8").replace("+", "%20")

    /**
     * 解析清单。手写而不是引 org.json：这个文件在两个平台（JVM 单测与真机）都要跑，
     * 结构固定且简单，手写解析能避免对上 json 库版本。
     */
    internal fun parseManifest(body: String): List<RemoteEntry> {
        val out = mutableListOf<RemoteEntry>()
        // 服务端返回 {"ok":true,"entries":[{...},...]}
        val entriesIdx = body.indexOf("\"entries\"")
        if (entriesIdx < 0) throw SyncException("清单格式不符合预期：缺少 entries")
        val arrStart = body.indexOf('[', entriesIdx)
        if (arrStart < 0) throw SyncException("清单格式不符合预期：entries 不是数组")
        var i = arrStart + 1
        while (i < body.length) {
            val objStart = body.indexOf('{', i)
            if (objStart < 0) break
            val objEnd = matchingBrace(body, objStart)
            if (objEnd < 0) throw SyncException("清单格式不符合预期：对象未闭合")
            // 2026-12-14 修：原来是 `?: run { i = ...; continue }`，continue 落在
            // run 这个内联 lambda 里，Kotlin 视为实验特性直接拒编。改成显式判空。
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
                        sb.append(hex.toInt(16).toChar())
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
        while (p < to && (s[p].isDigit() || s[p] == '-')) p++
        if (p == start) return null
        return s.substring(start, p).toLongOrNull()
    }
}
