package com.tavern.app.sync

import org.json.JSONObject
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import java.io.File
import java.io.IOException
import java.nio.file.AtomicMoveNotSupportedException
import java.nio.file.Files
import java.nio.file.LinkOption

/**
 * 2026-12-16 审查修复的纯逻辑/契约测试：
 *   · 缺/非法 sha 的目标预检（fail-closed）
 *   · 路径安全 helper（data/ext 范围、非法段、链接/junction 父目录）
 *   · journal/progress 损坏检测与“不存在”区分
 *   · JSON 原子写失败保留旧文件、清理临时文件
 */
class SyncSafetyAndIntegrityTest {

    private lateinit var dir: File
    private val goodSha = "a".repeat(64)

    @Before
    fun setUp() {
        dir = File.createTempFile("stctrl-integrity", "").let {
            it.delete()
            it.mkdirs()
            it
        }
    }

    @After
    fun tearDown() {
        dir.deleteRecursively()
    }

    private fun target(
        key: String = "data/a",
        beforeExists: Boolean = true,
        beforeSha: String? = "0".repeat(64),
        desiredSha: String? = goodSha,
    ) = SyncSessionStore.Target(
        key = key,
        beforeExists = beforeExists,
        beforeSize = if (beforeExists) 3L else 0L,
        beforeSha = beforeSha,
        desiredSize = 3L,
        desiredSha = desiredSha,
    )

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

    // ---------- sha 与目标预检 ----------

    @Test
    fun shaValidationRequiresExactly64HexChars() {
        assertTrue(SyncActionPolicy.isValidSha256("a".repeat(64)))
        assertTrue(SyncActionPolicy.isValidSha256("0123456789ABCDEF".repeat(4)))
        assertFalse(SyncActionPolicy.isValidSha256(null))
        assertFalse(SyncActionPolicy.isValidSha256(""))
        assertFalse(SyncActionPolicy.isValidSha256("abc"))
        assertFalse(SyncActionPolicy.isValidSha256("a".repeat(63)))
        assertFalse(SyncActionPolicy.isValidSha256("a".repeat(65)))
        assertFalse(SyncActionPolicy.isValidSha256("g".repeat(64)))
        assertFalse(SyncActionPolicy.isValidSha256("a".repeat(63) + " "))
        assertFalse(SyncActionPolicy.isValidSha256(" " + "a".repeat(63)))
    }

    @Test
    fun targetValidationRejectsMissingOrIllegalDesiredAndBeforeSha() {
        assertNull(SyncActionPolicy.validateTarget(target()))
        // desiredSha 缺失/非法一律拒绝
        assertNotNull(SyncActionPolicy.validateTarget(target(desiredSha = null)))
        assertNotNull(SyncActionPolicy.validateTarget(target(desiredSha = "")))
        assertNotNull(SyncActionPolicy.validateTarget(target(desiredSha = "abc")))
        assertNotNull(SyncActionPolicy.validateTarget(target(desiredSha = "z".repeat(64))))
        assertNotNull(SyncActionPolicy.validateTarget(target(desiredSha = "A".repeat(63))))
        // beforeExists=false 时 beforeSha 可以是 null；但只要给出就必须合法
        assertNull(SyncActionPolicy.validateTarget(target(beforeExists = false, beforeSha = null)))
        assertNotNull(SyncActionPolicy.validateTarget(target(beforeExists = false, beforeSha = "xyz")))
        assertNotNull(SyncActionPolicy.validateTarget(target(beforeExists = true, beforeSha = "1234")))
        assertNull(SyncActionPolicy.validateTarget(target(beforeExists = true, beforeSha = "B".repeat(64))))
        // 键必须属于 data/ext 同步范围，且不能命中排除项
        assertNotNull(SyncActionPolicy.validateTarget(target(key = "library/cards/a.png")))
        assertNotNull(SyncActionPolicy.validateTarget(target(key = "root/config.yaml")))
        assertNotNull(SyncActionPolicy.validateTarget(target(key = "data/../escape.txt")))
        assertNotNull(SyncActionPolicy.validateTarget(target(key = "data//empty.txt")))
        assertNotNull(SyncActionPolicy.validateTarget(target(key = "data/secrets.json")))
        assertNotNull(SyncActionPolicy.validateTarget(target(key = "ext/foo/.gitkeep")))
        // 批量校验也拦截重复键
        assertNotNull(SyncActionPolicy.validateTargets(listOf(target(key = "data/a"), target(key = "data/a"))))
        assertNull(SyncActionPolicy.validateTargets(listOf(target(key = "data/a"), target(key = "ext/b.txt"))))
    }

    // ---------- 路径安全 ----------

    @Test
    fun syncKeyValidationOnlyAllowsSafeDataAndExtPaths() {
        val valid = listOf(
            "data/a.json",
            "data/chats/伊瑟利亚3.7.jsonl",
            "ext/shujuku/index.js",
            "ext/foo/bar/baz.txt",
        )
        for (key in valid) assertTrue("应接受合法键 $key", SyncPathSafety.isValidSyncKey(key))

        val invalid = listOf(
            "library/cards/a.png",
            "root/config.yaml",
            "",
            "data",
            "data/",
            "data//a",
            "data/./a",
            "data/../a",
            "data/a/..",
            "ext/../secret",
            "data\\a.txt",
            "/data/a.txt",
            "data/a:b",
            "data/a*b",
            "data/a?b",
            "data/a\"b",
            "data/a<b",
            "data/a>b",
            "data/a|b",
            "data/a ",
            "data/a.",
            "data/\u0001a",
            "data/\u007fa",
            "../data/a",
            "data/a/../../b",
        )
        for (key in invalid) assertFalse("应拒绝非法键 [$key]", SyncPathSafety.isValidSyncKey(key))
    }

    @Test
    fun resolveAppTargetStaysInsideSyncRootsAndRejectsLinks() {
        val filesDir = File(dir, "files").apply { mkdirs() }
        val dataRoot = File(filesDir, "core/data/default-user").apply { mkdirs() }
        val extRoot = File(filesDir, "core/public/scripts/extensions/third-party").apply { mkdirs() }

        val dataTarget = SyncPathSafety.resolveAppTarget(filesDir, "library", "data/chats/a.jsonl", allowMissingRoot = true)
        assertEquals(File(dataRoot, "chats/a.jsonl").canonicalPath.replace('\\', '/'), dataTarget.canonicalPath.replace('\\', '/'))

        val extTarget = SyncPathSafety.resolveAppTarget(filesDir, "library", "ext/foo/index.js", allowMissingRoot = true)
        assertEquals(File(extRoot, "foo/index.js").canonicalPath.replace('\\', '/'), extTarget.canonicalPath.replace('\\', '/'))

        // 库、核心配置、排除项、越界键都必须拒绝（抛 IOException）
        for (key in listOf(
            "library/cards/a.png",
            "root/config.yaml",
            "data/secrets.json",
            "data/memory-enhancement.json",
            "data/chats/a.jsonl.partial",
            "data/../outside.txt",
            "data//a.txt",
            "data/bad:name.txt",
        )) {
            var failed = false
            try {
                SyncPathSafety.resolveAppTarget(filesDir, "library", key, allowMissingRoot = true)
            } catch (_: IOException) {
                failed = true
            }
            assertTrue("resolveAppTarget 应拒绝 $key", failed)
        }

        // 父目录是目录链接/junction：文件即使真实存在于链接目标里也必须拒绝
        val outside = File(filesDir, "outside").apply { mkdirs() }
        File(outside, "secret.txt").writeText("secret")
        val linkedParent = File(dataRoot, "linked")
        val linked = createDirLink(linkedParent, outside)
        if (linked) {
            var failed = false
            try {
                SyncPathSafety.resolveAppTarget(filesDir, "library", "data/linked/secret.txt", allowMissingRoot = true)
            } catch (_: IOException) {
                failed = true
            }
            assertTrue("含链接父目录的目标必须被拒绝", failed)
            assertTrue("链接检查不得读取/改写链接目标", File(outside, "secret.txt").isFile)
        }
    }

    // ---------- 损坏 journal / progress ----------

    @Test
    fun absentStateIsDistinctFromCorruptJournal() {
        val sessions = SyncSessionStore(File(dir, "sessions"))
        assertTrue(sessions.loadJournalResult() is SyncSessionStore.LoadResult.Absent)
        assertNull(sessions.loadJournal())

        val journalFile = File(dir, "sessions/journal.json")
        journalFile.writeText("{not json")
        val result = sessions.loadJournalResult()
        assertTrue("坏 JSON 必须归类为 Corrupt", result is SyncSessionStore.LoadResult.Corrupt)
        assertNotNull((result as SyncSessionStore.LoadResult.Corrupt).reason)

        // 旧入口不再把损坏当“不存在”：抛 CorruptSyncStateException
        var thrown = false
        try {
            sessions.loadJournal()
        } catch (_: SyncSessionStore.CorruptSyncStateException) {
            thrown = true
        }
        assertTrue("loadJournal() 遇到损坏必须抛异常而不是返回 null", thrown)
        // 读失败不能改写/删除原文件
        assertEquals("{not json", journalFile.readText())
    }

    @Test
    fun journalWithIllegalFieldsIsCorrupt() {
        val sessions = SyncSessionStore(File(dir, "sessions-illegal"))
        val journalFile = File(dir, "sessions-illegal/journal.json")
        val cases = listOf(
            "{}",
            "{\"phase\":\"BOGUS\"}",
            "{\"phase\":123}",
            "{\"phase\":\"PAUSED\",\"action\":\"sideways\"}",
            "{\"phase\":\"PAUSED\",\"action\":123}",
            "{\"phase\":\"ROLLING_BACK\",\"rollbackKind\":\"UNKNOWN_KIND\"}",
            "{\"phase\":\"PAUSED\",\"step\":123}",
            "{\"phase\":\"PAUSED\",\"startedAt\":\"not-a-number\"}",
            "{\"phase\":\"PAUSED\",\"snapshotId\":{\"x\":1}}",
        )
        for (raw in cases) {
            journalFile.writeText(raw)
            assertTrue("应判为损坏：$raw", sessions.loadJournalResult() is SyncSessionStore.LoadResult.Corrupt)
        }
        // 合法完整 journal 仍能正常读取
        sessions.saveJournal(
            SyncSessionStore.Journal(
                phase = SyncSessionStore.Phase.PAUSED,
                action = SyncSessionStore.Action.DOWNLOAD,
                snapshotId = "s1",
                step = "paused",
            )
        )
        val ok = sessions.loadJournalResult()
        assertTrue(ok is SyncSessionStore.LoadResult.Ok)
        assertEquals("s1", (ok as SyncSessionStore.LoadResult.Ok).value.snapshotId)
    }

    @Test
    fun corruptProgressIsDetected() {
        val sessions = SyncSessionStore(File(dir, "sessions-progress"))
        val progressFile = File(dir, "sessions-progress/progress.json")
        val cases = listOf(
            "{broken",
            "[]",
            "{}",
            "{\"action\":\"download\"}",
            "{\"action\":\"download\",\"targets\":{},\"done\":{}}",
            "{\"action\":\"download\",\"targets\":[1],\"done\":{}}",
            "{\"action\":\"download\",\"targets\":[{\"key\":\"data/a\"}],\"done\":{}}",
            "{\"action\":\"download\",\"targets\":[],\"done\":{\"data/a\":1}}",
            "{\"action\":\"download\",\"targets\":[],\"done\":{\"data/a\":{\"size\":\"x\",\"mtimeUtc\":1}}}",
            "{\"action\":\"download\",\"targets\":[],\"done\":{},,\"skipped\":[]}",
            "{\"action\":\"download\",\"targets\":[],\"done\":{},\"skipped\":[1]}",
            "{\"action\":\"upload\",\"targets\":[{\"key\":\"data/a\",\"beforeExists\":true,\"beforeSize\":1,\"beforeSha\":null,\"desiredSize\":1,\"desiredSha\":null},{\"key\":\"data/a\",\"beforeExists\":true,\"beforeSize\":1,\"beforeSha\":null,\"desiredSize\":1,\"desiredSha\":null}],\"done\":{}}",
        )
        for (raw in cases) {
            progressFile.writeText(raw)
            assertTrue("应判为损坏 progress：$raw", sessions.loadProgressResult() is SyncSessionStore.LoadResult.Corrupt)
        }
        // 合法 progress 往返
        sessions.saveProgress(
            SyncSessionStore.Progress(
                action = SyncSessionStore.Action.DOWNLOAD,
                targets = listOf(target()),
                done = linkedMapOf("data/a" to SyncEntry("data/a", 3, 1, goodSha)),
            )
        )
        val ok = sessions.loadProgressResult()
        assertTrue(ok is SyncSessionStore.LoadResult.Ok)
        assertEquals(1, (ok as SyncSessionStore.LoadResult.Ok).value.targets.size)
    }

    // ---------- JSON 原子写 ----------

    @Test
    fun atomicJsonWriteReplacesWholeFileAndCleansTemp() {
        val file = File(dir, "state.json")
        SyncAtomicJson.write(file, JSONObject().put("version", 1).put("name", "旧"))
        assertEquals(1, JSONObject(file.readText()).getInt("version"))
        SyncAtomicJson.write(file, JSONObject().put("version", 2).put("name", "新"))
        val loaded = JSONObject(file.readText())
        assertEquals(2, loaded.getInt("version"))
        assertEquals("新", loaded.getString("name"))
        assertFalse(File(dir, "state.json.tmp").exists())

        val store = SyncStore(file)
        store.saveRoot(JSONObject().put("entries", org.json.JSONArray()).put("initialSyncDone", true))
        assertTrue(JSONObject(file.readText()).getBoolean("initialSyncDone"))
        assertFalse(File(dir, "state.json.tmp").exists())
    }

    @Test
    fun atomicJsonMoveFailureKeepsOldFileAndCleansTemp() {
        val file = File(dir, "journal.json")
        file.writeText("OLD")
        var observedTemp = ""
        var thrown: Throwable? = null
        try {
            SyncAtomicJson.writeTextWithMover(file, "NEW") { from, to ->
                // 临时文件已在同目录写完并 fsync；移动前旧文件仍原样
                observedTemp = from.toFile().readText()
                assertEquals("OLD", to.toFile().readText())
                throw AtomicMoveNotSupportedException(from.toString(), to.toString(), "injected")
            }
        } catch (e: IOException) {
            thrown = e
        }
        assertNotNull("移动失败必须报错而不是回退非原子覆盖", thrown)
        assertEquals("NEW", observedTemp)
        assertEquals("旧文件内容必须保留", "OLD", file.readText())
        assertFalse("失败后不能留下半截临时文件", File(dir, "journal.json.tmp").exists())
    }

    @Test
    fun atomicJsonWriteFailureBeforeMoveKeepsOldFile() {
        val file = File(dir, "progress.json")
        file.writeText("OLD")
        // 让临时路径无法创建（目标目录下同名 .tmp 是目录）→ 写临时文件失败
        File(dir, "progress.json.tmp").mkdirs()
        var thrown = false
        try {
            SyncAtomicJson.writeText(file, "NEW")
        } catch (_: IOException) {
            thrown = true
        }
        assertTrue(thrown)
        assertEquals("OLD", file.readText())
    }
}
