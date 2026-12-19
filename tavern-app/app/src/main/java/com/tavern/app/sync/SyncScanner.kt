package com.tavern.app.sync

import java.io.File
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest

/**
 * 本地文件扫描：把 App 私有目录里的文件整理成 [SyncEntry] 清单。
 *
 * 与 VPS 侧的 store.scan 对应，排除规则必须一致，否则两边清单永远对不上：
 *   · `.bak` / `.bak-*` 手工备份
 *   · `_archive` 老存档目录
 *   · `backups` 自动备份目录
 *   · `_cache` `_errors` `_storage` `_webpack` `_uploads` 运行时目录
 *   · `content.log` `access.log` `heartbeat.json` 日志
 *
 * 这是纯文件系统操作，不依赖 Android API，可在 JVM 单测里用临时目录跑。
 */
object SyncScanner {

    /** 与服务端 paths.is_excluded 保持一致的排除判据；名单已收口到 SyncExclusions。 */
    fun isExcluded(key: String): Boolean = SyncExclusions.isExcluded(key)

    /**
     * 扫描四类根，返回逻辑键 → 条目。
     *
     * @param filesDir      `context.filesDir` 绝对路径
     * @param libraryDir    App 角色卡仓库目录名（相对 filesDir）
     * @param withSha       是否计算 sha256。全量扫描时默认不计算——439 MB 现算太慢，
     *                      只有确实需要判定内容时才按需计算。
     */
    fun scan(filesDir: String, libraryDir: String, withSha: Boolean = false): Map<String, SyncEntry> {
        val out = LinkedHashMap<String, SyncEntry>()
        val roots = listOf(
            File(filesDir, SyncPaths.APP_CORE_REL + "/" + SyncPaths.APP_DATA_DIR_REL),
            File(filesDir, SyncPaths.APP_CORE_REL + "/" + SyncPaths.APP_EXT_DIR_REL),
            File(filesDir, libraryDir),
        )
        for (root in roots) {
            val rootPath = root.toPath()
            // 不跟随文件/目录符号链接与 Windows junction：链接目录整个跳过。
            if (SyncPathSafety.isLinkLike(rootPath)) continue
            val attrs = try { SyncPathSafety.lstat(rootPath) } catch (_: Exception) { null }
            if (attrs == null || !attrs.isDirectory) continue
            walk(rootPath, filesDir, libraryDir, withSha, out)
        }
        // config.yaml 单独处理：它在 core 根下，不属于上面三个目录。
        // 2026-12-14 修：这一支原来没过 isExcluded，所以 config.yaml 明明已判定不同步，
        // 界面上仍显示「核心配置 只在手机」。排除判据只能有一处，统一走 isExcluded。
        // （服务端 store.iter_files 是同一个毛病，同日一起修的。）
        val config = File(filesDir, SyncPaths.APP_CORE_REL + "/config.yaml")
        val configPath = config.toPath()
        if (!SyncPathSafety.isLinkLike(configPath) &&
            SyncPathSafety.lstat(configPath)?.isRegularFile == true
        ) {
            val key = SyncPaths.keyFromApp(filesDir, libraryDir, config.absolutePath)
            if (key != null && !isExcluded(key)) out[key] = entryFor(config, key, withSha)
        }
        return out
    }

    private fun walk(
        dir: Path,
        filesDir: String,
        libraryDir: String,
        withSha: Boolean,
        out: MutableMap<String, SyncEntry>,
    ) {
        val children = try {
            Files.newDirectoryStream(dir).use { it.toList() }
        } catch (_: Exception) {
            return
        }
        for (child in children.sortedBy { it.fileName.toString() }) {
            // 符号链接 / junction：无论指向文件还是目录，一律跳过、不跟随、不算哈希。
            if (SyncPathSafety.isLinkLike(child)) continue
            val attrs = try { SyncPathSafety.lstat(child) } catch (_: Exception) { null } ?: continue
            val childFile = child.toFile()
            val key = SyncPaths.keyFromApp(filesDir, libraryDir, childFile.absolutePath) ?: continue
            if (isExcluded(key)) continue
            if (attrs.isDirectory) {
                walk(child, filesDir, libraryDir, withSha, out)
            } else if (attrs.isRegularFile) {
                out[key] = entryFor(childFile, key, withSha)
            }
        }
    }

    /** 按现有磁盘内容造一条记录。 */
    fun entryFor(file: File, key: String, withSha: Boolean = false): SyncEntry =
        SyncEntry(
            key = key,
            size = file.length(),
            mtimeUtc = file.lastModified(),
            sha256 = if (withSha) cachedSha256(file, key) else null,
        )

    /**
     * 本地哈希缓存：逻辑键 → (size, mtime, sha256)。
     *
     * 2026-12-14 加。清单现在带哈希（见 SyncPlanner.differs 的注释），本地也必须能
     * 给出哈希才能比。代价是 1337 个文件 / 439 MB 要算一遍——手机上算一次要十几秒，
     * 所以按 size + mtime 缓存：文件没动就直接复用，之后每次比对接近零成本。
     */
    private val shaCache = java.util.concurrent.ConcurrentHashMap<String, Triple<Long, Long, String>>()

    private fun cachedSha256(file: File, key: String): String? {
        val size = file.length()
        val mtime = file.lastModified()
        shaCache[key]?.let { (cachedSize, cachedMtime, cachedSha) ->
            if (cachedSize == size && cachedMtime == mtime) return cachedSha
        }
        val digest = sha256(file) ?: return null
        shaCache[key] = Triple(size, mtime, digest)
        return digest
    }

    /** 测试与排查用：丢掉缓存，强制下次重算。 */
    fun clearShaCache() {
        shaCache.clear()
    }

    fun sha256(file: File): String? = try {
        val digest = MessageDigest.getInstance("SHA-256")
        file.inputStream().use { input ->
            val buf = ByteArray(1 shl 16)
            while (true) {
                val n = input.read(buf)
                if (n < 0) break
                digest.update(buf, 0, n)
            }
        }
        digest.digest().joinToString("") { "%02x".format(it) }
    } catch (_: Exception) {
        null
    }
}
