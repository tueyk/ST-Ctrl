package com.tavern.app.sync

import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import java.io.File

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
}
