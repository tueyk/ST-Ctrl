package com.tavern.app.sync

import org.json.JSONObject
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Assume.assumeTrue
import org.junit.Before
import org.junit.Test
import java.io.File
import java.nio.file.Files
import java.security.MessageDigest

/**
 * 同步专用快照：只含 data/default-user 与第三方扩展，密钥、config.yaml、
 * 角色卡库不进快照；恢复先预检、后写/删，排除项不碰。
 */
class SyncSnapshotManagerTest {

    private lateinit var filesDir: File
    private lateinit var dataDir: File
    private lateinit var extDir: File
    private lateinit var manager: SyncSnapshotManager

    @Before
    fun setUp() {
        filesDir = File.createTempFile("stctrl-sync-snapshot", "").let {
            it.delete()
            it.mkdirs()
            it
        }
        dataDir = File(filesDir, "core/data/default-user").apply { mkdirs() }
        extDir = File(filesDir, "core/public/scripts/extensions/third-party").apply { mkdirs() }
        File(filesDir, "core").mkdirs()
        File(filesDir, "core/config.yaml").writeText("listen: false\n")
        File(filesDir, "library").mkdirs()
        File(filesDir, "library/card.png").writeBytes(byteArrayOf(1, 2, 3))
        manager = SyncSnapshotManager(filesDir, "library")
    }

    @After
    fun tearDown() {
        filesDir.deleteRecursively()
    }

    private fun write(file: File, text: String) {
        file.parentFile?.mkdirs()
        file.writeText(text)
    }

    private fun createDirLink(link: File, target: File): Boolean {
        try {
            Files.createSymbolicLink(link.toPath(), target.toPath().toAbsolutePath())
            if (Files.exists(link.toPath(), java.nio.file.LinkOption.NOFOLLOW_LINKS)) return true
        } catch (_: Exception) {
        }
        if (System.getProperty("os.name").lowercase().contains("win")) {
            return try {
                val p = ProcessBuilder("cmd", "/c", "mklink", "/J", link.absolutePath, target.absolutePath)
                    .redirectErrorStream(true).start()
                p.inputStream.use { it.readBytes() }
                p.waitFor() == 0 && Files.exists(link.toPath(), java.nio.file.LinkOption.NOFOLLOW_LINKS)
            } catch (_: Exception) {
                false
            }
        }
        return false
    }

    @Test
    fun snapshotCarriesOnlySyncScopeAndRestores() {
        write(File(dataDir, "chats/a.jsonl"), "line1\n")
        write(File(dataDir, "secrets.json"), "{\"key\":\"secret\"}")
        write(File(dataDir, "memory-enhancement.json"), "{\"key\":\"secret2\"}")
        write(File(dataDir, "settings.json"), "{\"theme\":\"dark\"}")
        write(File(extDir, "foo/config.json"), "{\"on\":true}")
        File(filesDir, "sync-baseline.json").writeText("{\"entries\":[],\"initialSyncDone\":true}")

        val gen = manager.create("snap1").getOrThrow()
        val manifest = JSONObject(File(gen, "manifest.json").readText())
            .getJSONArray("entries")
        val keys = (0 until manifest.length()).map { manifest.getJSONObject(it).getString("key") }.toSet()

        assertEquals(setOf("data/chats/a.jsonl", "data/settings.json", "ext/foo/config.json"), keys)
        assertNull(manager.validate(gen))

        write(File(dataDir, "chats/a.jsonl"), "line1\nline2\n")
        write(File(dataDir, "chats/new.jsonl"), "new\n")
        write(File(extDir, "bar/new.bin"), "new")

        val result = manager.restore(gen)
        assertTrue(result.isSuccess)
        assertEquals("line1\n", File(dataDir, "chats/a.jsonl").readText())
        assertFalse(File(dataDir, "chats/new.jsonl").exists())
        assertFalse(File(extDir, "bar/new.bin").exists())
        assertEquals("{\"theme\":\"dark\"}", File(dataDir, "settings.json").readText())
        assertEquals("{\"key\":\"secret\"}", File(dataDir, "secrets.json").readText())
        assertEquals("{\"key\":\"secret2\"}", File(dataDir, "memory-enhancement.json").readText())
        assertEquals("listen: false\n", File(filesDir, "core/config.yaml").readText())
        assertEquals(3, File(filesDir, "library/card.png").readBytes().size)
    }

    @Test
    fun missingOrTamperedArchiveFailsBeforeWriting() {
        write(File(dataDir, "chats/a.jsonl"), "keep\n")
        val gen = manager.create("snap2").getOrThrow()
        File(gen, "snapshot.zip").writeBytes(byteArrayOf(1, 2, 3))
        write(File(dataDir, "chats/a.jsonl"), "changed\n")

        val result = manager.restore(gen)
        assertTrue(result.isFailure)
        assertEquals("changed\n", File(dataDir, "chats/a.jsonl").readText())
    }

    @Test
    fun illegalManifestKeysFailPreflightWithoutChangingTargets() {
        write(File(dataDir, "chats/a.jsonl"), "orig\n")
        val gen = manager.create("snap-illegal").getOrThrow()
        write(File(dataDir, "chats/a.jsonl"), "changed\n")
        write(File(dataDir, "new.txt"), "new\n")

        val manifestFile = File(gen, "manifest.json")
        val original = manifestFile.readText()
        val illegalKeys = listOf(
            "data/../escape.txt",
            "data//empty.txt",
            "data/./dot.txt",
            "/data/abs.txt",
            "data\\windows.txt",
            "data/bad:name.txt",
            "data/bad*name.txt",
            "ext/../escape.txt",
        )
        for (key in illegalKeys) {
            val root = JSONObject(original)
            val arr = root.getJSONArray("entries")
            arr.put(
                JSONObject()
                    .put("key", key)
                    .put("size", 1L)
                    .put("mtimeUtc", 1L)
                    .put("sha256", "0".repeat(64))
            )
            manifestFile.writeText(root.toString())
            assertNotNull("应拒绝非法键 $key", manager.validate(gen))
            assertTrue("restore 应失败 $key", manager.restore(gen).isFailure)
            assertEquals("changed\n", File(dataDir, "chats/a.jsonl").readText())
            assertTrue(File(dataDir, "new.txt").isFile)
            assertFalse(File(filesDir, "escape.txt").exists())
            assertFalse(File(filesDir, "core/data/escape.txt").exists())
        }
        manifestFile.writeText(original)
        assertNull(manager.validate(gen))
    }

    @Test
    fun createRejectsDirectoryLink() {
        val outside = File(filesDir, "outside").apply { mkdirs() }
        write(File(outside, "secret.txt"), "secret\n")
        val link = File(dataDir, "linked")
        assumeTrue("当前环境无法创建目录链接", createDirLink(link, outside))
        write(File(dataDir, "normal.txt"), "normal\n")

        val result = manager.create("snap-link")
        assertTrue("含目录链接时创建快照必须失败", result.isFailure)
        assertFalse(File(filesDir, "sync-rollback/phone/tmp-snap-link").exists())
        assertFalse(File(filesDir, "sync-rollback/phone/gen-snap-link").exists())
    }

    @Test
    fun restoreRejectsLinkedParentPathBeforeWriting() {
        write(File(dataDir, "chats/a.jsonl"), "orig\n")
        write(File(dataDir, "keep.txt"), "keep\n")
        val gen = manager.create("snap-parent-link").getOrThrow()
        val outside = File(filesDir, "outside").apply { mkdirs() }
        write(File(outside, "a.jsonl"), "outside\n")
        val chats = File(dataDir, "chats")
        chats.deleteRecursively()
        assumeTrue("当前环境无法创建目录链接", createDirLink(chats, outside))
        write(File(dataDir, "new.txt"), "new\n")

        assertNotNull("含链接的父路径必须被预检拒绝", manager.validate(gen))
        val result = manager.restore(gen)
        assertTrue(result.isFailure)
        assertEquals("outside\n", File(outside, "a.jsonl").readText())
        assertEquals("new\n", File(dataDir, "new.txt").readText())
    }

    @Test
    fun restoreDeletionDoesNotFollowDirectoryLinks() {
        write(File(dataDir, "keep.txt"), "orig\n")
        val gen = manager.create("snap-delete-link").getOrThrow()
        val outside = File(filesDir, "outside").apply { mkdirs() }
        write(File(outside, "victim.txt"), "victim\n")
        val link = File(dataDir, "linked")
        assumeTrue("当前环境无法创建目录链接", createDirLink(link, outside))
        write(File(dataDir, "new.txt"), "new\n")

        val result = manager.restore(gen)
        assertTrue(result.isSuccess)
        assertFalse(File(dataDir, "new.txt").exists())
        assertTrue(File(outside, "victim.txt").isFile)
        assertEquals("victim\n", File(outside, "victim.txt").readText())
        assertEquals("orig\n", File(dataDir, "keep.txt").readText())
    }

    private fun sha256Hex(text: String): String =
        MessageDigest.getInstance("SHA-256").digest(text.toByteArray(Charsets.UTF_8))
            .joinToString("") { "%02x".format(it) }

    @Test
    fun restorePreflightRejectsMetaSnapshotIdMismatch() {
        write(File(dataDir, "chats/a.jsonl"), "orig\n")
        val gen = manager.create("snap-meta-id").getOrThrow()
        write(File(dataDir, "chats/a.jsonl"), "changed\n")
        val metaFile = File(gen, "meta.json")
        val meta = JSONObject(metaFile.readText())
        meta.put("snapshotId", "another-id")
        metaFile.writeText(meta.toString())

        assertNotNull("meta.snapshotId 与 gen-<id> 目录名不一致必须预检失败", manager.validate(gen))
        assertTrue(manager.restore(gen).isFailure)
        assertEquals("预检失败不能写目标", "changed\n", File(dataDir, "chats/a.jsonl").readText())
    }

    @Test
    fun restorePreflightRejectsMetaFileCountOrTotalBytesMismatch() {
        write(File(dataDir, "chats/a.jsonl"), "orig\n")
        write(File(dataDir, "settings.json"), "{\"x\":1}\n")
        val gen = manager.create("snap-meta-stats").getOrThrow()
        write(File(dataDir, "chats/a.jsonl"), "changed\n")
        val metaFile = File(gen, "meta.json")
        val original = metaFile.readText()

        for (field in listOf("fileCount", "totalBytes")) {
            for (delta in listOf(1L, -1L)) {
                val meta = JSONObject(original)
                meta.put(field, meta.getLong(field) + delta)
                metaFile.writeText(meta.toString())
                assertNotNull("$field 偏差 $delta 应预检失败", manager.validate(gen))
                assertTrue(manager.restore(gen).isFailure)
                assertEquals("预检失败不能写目标", "changed\n", File(dataDir, "chats/a.jsonl").readText())
            }
        }

        metaFile.writeText(original)
        assertNull(manager.validate(gen))
    }

    @Test
    fun restoreClearsLocalShaCacheAfterWrite() {
        val file = File(dataDir, "chats/a.jsonl")
        write(file, "aaaa\n")
        val gen = manager.create("snap-cache").getOrThrow()
        val originalMtime = file.lastModified()
        // 改成同样大小的不同内容并保持 mtime 不变，使 size+mtime 哈希缓存键与旧内容相同
        file.writeText("bbbb\n")
        file.setLastModified(originalMtime)
        SyncScanner.clearShaCache()
        val before = SyncScanner.scan(filesDir.absolutePath, "library", withSha = true)["data/chats/a.jsonl"]?.sha256
        assertEquals("改动后的缓存应为 bbbb", sha256Hex("bbbb\n"), before)

        assertTrue(manager.restore(gen).isSuccess)
        assertEquals("aaaa\n", file.readText())
        val after = SyncScanner.scan(filesDir.absolutePath, "library", withSha = true)["data/chats/a.jsonl"]?.sha256
        assertEquals("恢复后不能返回旧哈希", sha256Hex("aaaa\n"), after)
    }
}
