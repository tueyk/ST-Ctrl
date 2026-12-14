package com.tavern.app.sync

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

/**
 * 逻辑键与两端路径的互转。
 *
 * 这里最容易错的是扩展：VPS 上 `/opt/tavern/extensions/<名>`，
 * App 里却是 `third-party/<名>`。两边用同一个逻辑键对上，才谈得上同步。
 *
 * 输出路径一律用正斜杠（见 SyncPaths 的说明）：Android 与 Linux 本就如此，
 * Windows 的 File 也接受。所以期望值也写正斜杠，不按输入的平台写法。
 */
class SyncPathsTest {

    private val filesDir = "C:\\data\\user\\0\\com.stctrl.mobile\\files"
    private val libraryDir = "character-library"
    private val rootSlash = filesDir.replace('\\', '/')

    @Test
    fun appDataPathBecomesDataKey() {
        val abs = "$filesDir\\core\\data\\default-user\\chats\\foo\\bar.jsonl"
        assertEquals(
            "data/chats/foo/bar.jsonl",
            SyncPaths.keyFromApp(filesDir, libraryDir, abs),
        )
    }

    @Test
    fun appExtensionPathBecomesExtKey() {
        // App 内扩展在 third-party 下
        val abs = "$filesDir\\core\\public\\scripts\\extensions\\third-party\\shujuku\\index.js"
        assertEquals("ext/shujuku/index.js", SyncPaths.keyFromApp(filesDir, libraryDir, abs))
    }

    @Test
    fun vpsExtensionPathBecomesSameExtKey() {
        // VPS 上扩展直接在 extensions 下，不带 third-party
        assertEquals(
            "ext/shujuku/index.js",
            SyncPaths.keyFromVps("/opt/tavern/extensions/shujuku/index.js"),
        )
    }

    @Test
    fun extensionKeyMapsBackToEachSide() {
        val key = "ext/shujuku/index.js"
        assertEquals(
            "$rootSlash/core/public/scripts/extensions/third-party/shujuku/index.js",
            SyncPaths.toAppPath(filesDir, libraryDir, key),
        )
        assertEquals(
            "/opt/tavern/extensions/shujuku/index.js",
            SyncPaths.toVpsPath(key),
        )
    }

    @Test
    fun worldbookPathMapsBothWays() {
        val key = "data/worlds/伊瑟利亚3.7.json"
        assertEquals("$rootSlash/core/data/default-user/worlds/伊瑟利亚3.7.json", SyncPaths.toAppPath(filesDir, libraryDir, key))
        assertEquals("/opt/tavern/data/default-user/worlds/伊瑟利亚3.7.json", SyncPaths.toVpsPath(key))
    }

    @Test
    fun libraryExistsOnlyOnAppSide() {
        val abs = "$filesDir\\$libraryDir\\cards\\a\\versions\\v1\\card.png"
        val key = SyncPaths.keyFromApp(filesDir, libraryDir, abs)
        assertEquals("library/cards/a/versions/v1/card.png", key)
        // VPS 上没有角色卡仓库，不能凭空造一个位置
        assertNull(SyncPaths.toVpsPath(key!!))
    }

    @Test
    fun rootConfigIsKeyed() {
        assertEquals(
            "root/config.yaml",
            SyncPaths.keyFromApp(filesDir, libraryDir, "$filesDir\\core\\config.yaml"),
        )
        assertEquals(
            "root/config.yaml",
            SyncPaths.keyFromVps("/opt/tavern/config.yaml"),
        )
        assertEquals("$rootSlash/core/config.yaml", SyncPaths.toAppPath(filesDir, libraryDir, "root/config.yaml"))
        assertEquals("/opt/tavern/config.yaml", SyncPaths.toVpsPath("root/config.yaml"))
    }

    @Test
    fun outOfScopeReturnsNull() {
        assertNull(SyncPaths.keyFromApp(filesDir, libraryDir, "$filesDir\\core\\public\\scripts\\app.js"))
        assertNull(SyncPaths.keyFromVps("/opt/tavern/config/other.yaml"))
        assertNull(SyncPaths.keyFromVps("/etc/passwd"))
    }

    @Test
    fun isInScopeMatchesCategories() {
        assertTrue(SyncPaths.isInScope("data/chats/a.jsonl"))
        assertTrue(SyncPaths.isInScope("ext/x/index.js"))
        assertTrue(SyncPaths.isInScope("library/a.png"))
        assertTrue(SyncPaths.isInScope("root/config.yaml"))
        assertFalse(SyncPaths.isInScope("build/output.apk"))
    }

    @Test
    fun mixedSeparatorsAreNormalized() {
        val abs = "$filesDir/core/data/default-user/chats/a.jsonl"
        assertEquals("data/chats/a.jsonl", SyncPaths.keyFromApp(filesDir, libraryDir, abs))
    }

    @Test
    fun chineseNamesSurviveTheRoundTrip() {
        val key = "data/chats/伊瑟利亚大陆3.7/兰开斯特堡·第二卷.jsonl"
        val back = SyncPaths.keyFromVps("/opt/tavern/data/default-user/chats/伊瑟利亚大陆3.7/兰开斯特堡·第二卷.jsonl")
        assertEquals(key, back)
    }

    @Test
    fun appPathOutsideFilesDirIsRejected() {
        assertNull(SyncPaths.keyFromApp(filesDir, libraryDir, "D:\\other\\file.txt"))
    }
}
