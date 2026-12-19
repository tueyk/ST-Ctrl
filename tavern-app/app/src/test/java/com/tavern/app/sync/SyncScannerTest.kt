package com.tavern.app.sync

import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Assume.assumeTrue
import org.junit.Before
import org.junit.Test
import java.io.File
import java.nio.file.Files
import java.nio.file.LinkOption

/**
 * 扫描的排除规则。
 *
 * 2026-12-14 加：那天「两条入口、排除只挂一条」的错犯了两遍——
 * 服务端 store.iter_files 与这里 scan 的 config.yaml 分支，
 * 都把已判定不同步的文件放进了清单。判据只能有一处，这里钉死。
 */
class SyncScannerTest {

    private lateinit var filesDir: File
    private val libraryDir = "character-library"

    @Before
    fun setUp() {
        filesDir = File.createTempFile("stctrl-scan", "").let {
            it.delete()
            it.mkdirs()
            it
        }
    }

    @After
    fun tearDown() {
        filesDir.deleteRecursively()
    }

    private fun write(rel: String, body: String = "x") {
        val f = File(filesDir, rel)
        f.parentFile?.mkdirs()
        f.writeText(body)
    }

    private fun createDirLink(link: File, target: File): Boolean {
        try {
            Files.createSymbolicLink(link.toPath(), target.toPath().toAbsolutePath())
            if (Files.exists(link.toPath(), LinkOption.NOFOLLOW_LINKS)) return true
        } catch (_: Exception) {
        }
        if (System.getProperty("os.name").lowercase().contains("win")) {
            return try {
                val p = ProcessBuilder("cmd", "/c", "mklink", "/J", link.absolutePath, target.absolutePath)
                    .redirectErrorStream(true).start()
                p.inputStream.use { it.readBytes() }
                p.waitFor() == 0 && Files.exists(link.toPath(), LinkOption.NOFOLLOW_LINKS)
            } catch (_: Exception) {
                false
            }
        }
        return false
    }

    @Test
    fun configYamlIsNotScanned() {
        write("core/config.yaml", "listen: false\n")
        write("core/data/default-user/settings.json", "{}")

        val out = SyncScanner.scan(filesDir.absolutePath, libraryDir)

        assertFalse("config.yaml 已判定不同步，不能出现在清单里", out.containsKey("root/config.yaml"))
        assertTrue("同目录下正常文件仍要扫到", out.containsKey("data/settings.json"))
    }

    @Test
    fun secretsFileIsNotScanned() {
        write("core/data/default-user/secrets.json", "{\"api_key\":\"x\"}")
        write("core/data/default-user/settings.json", "{}")

        val out = SyncScanner.scan(filesDir.absolutePath, libraryDir)

        assertFalse("API Key 不同步是红线", out.containsKey("data/secrets.json"))
        assertTrue(out.containsKey("data/settings.json"))
    }

    @Test
    fun gitkeepAndBackupsAreNotScanned() {
        write("core/public/scripts/extensions/third-party/shujuku/.gitkeep", "")
        write("core/data/default-user/chats/a.jsonl.bak-before-fix", "old")
        write("core/data/default-user/chats/a.jsonl", "new")
        write("core/data/default-user/backups/auto.zip", "z")

        val out = SyncScanner.scan(filesDir.absolutePath, libraryDir)

        assertEquals(setOf("data/chats/a.jsonl"), out.keys)
    }

    @Test
    fun partialTempFilesAreNotScanned() {
        // 2026-12-14：断线或进程被杀时 SyncClient 留下 <目标>.partial，
        // 扫进清单就会被当正常文件、甚至反向传到云端。
        write("core/data/default-user/chats/a.jsonl.partial", "half")
        write("core/data/default-user/chats/a.jsonl", "full")

        val out = SyncScanner.scan(filesDir.absolutePath, libraryDir)

        assertEquals(setOf("data/chats/a.jsonl"), out.keys)
    }

    @Test
    fun directoryJunctionOrSymlinkIsNotFollowed() {
        write("core/data/default-user/normal.txt", "ok\n")
        write("core/public/scripts/extensions/third-party/foo/index.js", "ok\n")
        val outside = File(filesDir, "outside").apply { mkdirs() }
        File(outside, "secret.txt").writeText("secret\n")
        val linkInData = File(filesDir, "core/data/default-user/linked")
        val linkInExt = File(filesDir, "core/public/scripts/extensions/third-party/linked-ext")
        assumeTrue("当前环境无法创建目录符号链接/junction", createDirLink(linkInData, outside))
        assumeTrue("当前环境无法创建扩展目录链接", createDirLink(linkInExt, outside))

        val out = SyncScanner.scan(filesDir.absolutePath, libraryDir, withSha = true)

        assertEquals(setOf("data/normal.txt", "ext/foo/index.js"), out.keys)
        assertFalse("链接目标里的文件不能被扫进清单", out.containsKey("data/linked/secret.txt"))
        assertFalse("扩展链接目标里的文件不能被扫进清单", out.containsKey("ext/linked-ext/secret.txt"))
    }

    @Test
    fun fileSymlinkIsNotScanned() {
        write("core/data/default-user/normal.txt", "ok\n")
        val outside = File(filesDir, "outside.txt").apply { writeText("secret\n") }
        val link = File(filesDir, "core/data/default-user/link.txt")
        val created = try {
            Files.createSymbolicLink(link.toPath(), outside.toPath().toAbsolutePath())
            Files.exists(link.toPath(), LinkOption.NOFOLLOW_LINKS)
        } catch (_: Exception) {
            false
        }
        assumeTrue("当前环境无法创建文件符号链接", created)

        val out = SyncScanner.scan(filesDir.absolutePath, libraryDir, withSha = true)

        assertEquals(setOf("data/normal.txt"), out.keys)
        assertFalse("文件符号链接不能出现在清单里", out.containsKey("data/link.txt"))
    }
}
