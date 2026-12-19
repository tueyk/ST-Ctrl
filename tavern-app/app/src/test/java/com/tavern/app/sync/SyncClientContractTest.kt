package com.tavern.app.sync

import kotlinx.coroutines.runBlocking
import org.junit.After
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Assert.fail
import org.junit.Before
import org.junit.Test
import java.io.File
import java.net.InetAddress
import java.net.ServerSocket
import java.security.MessageDigest
import java.util.concurrent.atomic.AtomicReference

/**
 * SyncClient 的传输契约测试（本地回环 HTTP 测试服务）：
 *   · download 缺/非法 expectedSha 不发起网络请求、不可重试；校验不匹配同样不可重试
 *   · uploadFile 必须带 X-Content-SHA256，服务端返回缺 sha / 不一致要报错，不回退本地哈希
 *   · rollbackApply 的 appliedAt 优先取服务端 completedAt
 */
class SyncClientContractTest {

    private lateinit var dir: File

    @Before
    fun setUp() {
        dir = File.createTempFile("stctrl-client", "").let {
            it.delete()
            it.mkdirs()
            it
        }
    }

    @After
    fun tearDown() {
        dir.deleteRecursively()
    }

    private fun sha256(text: String): String = sha256(text.toByteArray(Charsets.UTF_8))

    private fun sha256(bytes: ByteArray): String =
        MessageDigest.getInstance("SHA-256").digest(bytes).joinToString("") { "%02x".format(it) }

    private fun serve(
        status: Int,
        response: String,
        onRequest: (requestLine: String, headers: Map<String, String>, body: ByteArray) -> Unit = { _, _, _ -> },
        block: (baseUrl: String) -> Unit,
    ) {
        val server = ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))
        val port = server.localPort
        val failure = AtomicReference<Throwable?>(null)
        val thread = Thread {
            try {
                server.use { s ->
                    s.accept().use { socket ->
                        socket.soTimeout = 5_000
                        val input = socket.getInputStream()
                        val headerText = StringBuilder()
                        while (!headerText.endsWith("\r\n\r\n")) {
                            val b = input.read()
                            if (b < 0) break
                            headerText.append(b.toChar())
                        }
                        val lines = headerText.toString().split("\r\n")
                        val requestLine = lines.firstOrNull().orEmpty()
                        val headers = lines.drop(1)
                            .filter { it.contains(':') }
                            .associate {
                                it.substringBefore(':').trim().lowercase() to it.substringAfter(':').trim()
                            }
                        val len = headers["content-length"]?.toIntOrNull() ?: 0
                        val body = ByteArray(len)
                        var off = 0
                        while (off < len) {
                            val n = input.read(body, off, len - off)
                            if (n < 0) break
                            off += n
                        }
                        onRequest(requestLine, headers, body)
                        val bytes = response.toByteArray(Charsets.UTF_8)
                        val out = socket.getOutputStream()
                        out.write(
                            ("HTTP/1.1 $status ${if (status == 200) "OK" else "ERR"}\r\n" +
                                "Content-Type: application/json; charset=utf-8\r\n" +
                                "Content-Length: ${bytes.size}\r\n" +
                                "Connection: close\r\n\r\n").toByteArray(Charsets.US_ASCII)
                        )
                        out.write(bytes)
                        out.flush()
                    }
                }
            } catch (e: Throwable) {
                failure.set(e)
            }
        }
        thread.isDaemon = true
        thread.start()
        try {
            block("http://127.0.0.1:$port")
        } finally {
            try {
                server.close()
            } catch (_: Exception) {
            }
            thread.join(2_000)
        }
        failure.get()?.let { throw it }
    }

    @Test
    fun downloadRejectsMissingOrIllegalExpectedShaWithoutNetwork() = runBlocking {
        // 端口 1 不可连接：若校验失败没有在 open() 之前发生，会得到 ConnectException 而不是这里的 SyncException
        val client = SyncClient("http://127.0.0.1:1", "token", connectTimeoutMs = 500, readTimeoutMs = 500)
        val dest = File(dir, "a.jsonl")
        val badValues = listOf<String?>(null, "", "abc", "g".repeat(64), "a".repeat(63), "a".repeat(65), "a".repeat(63) + " ")
        for (bad in badValues) {
            try {
                client.download("data/a.jsonl", dest, bad)
                fail("expectedSha=$bad 应抛 SyncException")
            } catch (e: SyncClient.SyncException) {
                assertFalse("缺/非法 sha 必须不可重试：$bad", e.retryable == true)
                assertNull("不应发起网络请求", e.httpStatus)
            }
        }
        assertFalse(dest.exists())
        assertFalse(File(dir, "a.jsonl.partial").exists())
    }

    @Test
    fun downloadWritesWhenShaMatchesAndRejectsMismatchAsNonRetryable() = runBlocking {
        val content = "hello\n"
        val good = sha256(content)
        serve(200, content, { requestLine, _, _ ->
            assertTrue(requestLine.startsWith("GET /file?key=data%2Fa.jsonl "))
        }) { baseUrl ->
            runBlocking {
                val client = SyncClient(baseUrl, "token")
                val dest = File(dir, "ok/a.jsonl")
                val written = client.download("data/a.jsonl", dest, good)
                assertEquals(content.toByteArray().size.toLong(), written)
                assertEquals(content, dest.readText())
                assertFalse(File(dest.absolutePath + ".partial").exists())
            }
        }

        val wrong = sha256("other\n")
        serve(200, content, { _, _, _ -> }) { baseUrl ->
            runBlocking {
                val client = SyncClient(baseUrl, "token")
                val dest = File(dir, "bad/a.jsonl")
                dest.parentFile?.mkdirs()
                dest.writeText("OLD")
                try {
                    client.download("data/a.jsonl", dest, wrong)
                    fail("哈希不匹配必须抛错")
                } catch (e: SyncClient.SyncException) {
                    assertFalse("哈希不匹配必须不可重试", e.retryable == true)
                    assertNull(e.httpStatus)
                }
                assertEquals("校验失败不能覆盖旧目标文件", "OLD", dest.readText())
                assertFalse("校验失败必须清理 .partial", File(dest.absolutePath + ".partial").exists())
            }
        }
    }

    @Test
    fun uploadFileSendsContentShaAndRequiresValidServerSha() {
        val content = "hello"
        val good = sha256(content)
        val file = File(dir, "upload.txt").apply { writeText(content) }

        fun runUpload(response: String, expectOk: Boolean) {
            var requestLineSeen = ""
            var headerSeen = ""
            var bodySeen: ByteArray = ByteArray(0)
            serve(200, response, { requestLine, headers, body ->
                requestLineSeen = requestLine
                headerSeen = headers["x-content-sha256"].orEmpty()
                bodySeen = body
            }) { baseUrl ->
                runBlocking {
                    val client = SyncClient(baseUrl, "token")
                    if (expectOk) {
                        val uploaded = client.uploadFile("data/upload.txt", file, "session-1")
                        assertEquals(good, uploaded.sha256)
                        assertEquals(content.toByteArray().size.toLong(), uploaded.size)
                    } else {
                        try {
                            client.uploadFile("data/upload.txt", file, "session-1")
                            fail("服务端缺/错 sha 返回必须报错：$response")
                        } catch (e: SyncClient.SyncException) {
                            assertFalse("缺/错 sha 返回必须不可重试", e.retryable == true)
                        }
                    }
                }
            }
            assertTrue(requestLineSeen.startsWith("PUT /file?key=data%2Fupload.txt "))
            assertEquals("上传必须带内容哈希头", good, headerSeen)
            assertArrayEquals(content.toByteArray(), bodySeen)
            assertTrue(file.isFile)
        }

        // 1) 缺 sha 字段：不能回退成本地哈希当成成功
        runUpload("{\"ok\":true,\"size\":5}", expectOk = false)
        // 2) 返回非法 sha
        runUpload("{\"ok\":true,\"size\":5,\"sha256\":\"not-a-sha\"}", expectOk = false)
        // 3) 返回与上传内容不一致的 sha
        runUpload("{\"ok\":true,\"size\":5,\"sha256\":\"" + "b".repeat(64) + "\"}", expectOk = false)
        // 4) 正常响应
        runUpload("{\"ok\":true,\"size\":5,\"sha256\":\"$good\"}", expectOk = true)
    }

    @Test
    fun rollbackApplyPrefersServerCompletedAt() = runBlocking {
        val body = """{"ok":true,"status":"applied","requestId":"r1","snapshotId":"s1",""" +
            """"completed":{"requestId":"r1","status":"applied","snapshotId":"s1","completedAt":222,"createdAt":111,"appliedAt":999},""" +
            """"retained":null}"""
        var seenRequest = ""
        serve(200, body, { requestLine, _, _ -> seenRequest = requestLine }) { baseUrl ->
            runBlocking {
                val client = SyncClient(baseUrl, "token")
                val res = client.rollbackApply("r1", "s1")
                assertEquals("applied", res.status)
                assertEquals("r1", res.requestId)
                assertEquals("s1", res.snapshotId)
                assertEquals("appliedAt 应优先取服务端 completedAt", 222L, res.appliedAt)
            }
        }
        assertTrue(seenRequest.startsWith("POST /rollback/apply "))
    }
}
