package com.tavern.app.sync

import java.io.File
import java.io.FileNotFoundException
import java.io.IOException
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.NoSuchFileException
import java.nio.file.Path
import java.nio.file.attribute.BasicFileAttributes

/**
 * 同步逻辑键到 App 端磁盘目标的统一安全判据。
 *
 * SyncScanner / SyncSnapshotManager / SyncExecutor 必须共用这一处规则：
 *   · 逻辑键只允许 data/ 与 ext/（不接受 library/、root/，角色卡库永不参与传输）；
 *   · 无空段、`.`、`..`、反斜杠、`\\ : * ? " < > |` 与控制字符，段不以空格或点结尾；
 *   · 解析目标必须落在 filesDir/core/data/default-user 或
 *     filesDir/core/public/scripts/extensions/third-party 之内；
 *   · 从 filesDir 到目标的每一级已存在分量都不能是符号链接 / Windows junction。
 *
 * 纯文件系统判断，不依赖 Android API，可在 JVM 单测里跑。
 */
object SyncPathSafety {

    private const val ILLEGAL_NAME_CHARS = "\\:*?\"<>|"

    fun isValidSyncKey(key: String): Boolean {
        if (key.isEmpty() || key.startsWith("/") || key.contains('\\')) return false
        if (key.any { it.code < 0x20 || it.code == 0x7f }) return false
        val parts = key.split('/')
        if (parts.size < 2) return false
        if (parts[0] != "data" && parts[0] != "ext") return false
        for (part in parts.drop(1)) {
            if (part.isEmpty() || part == "." || part == "..") return false
            if (part.any { it in ILLEGAL_NAME_CHARS }) return false
            if (part.endsWith(' ') || part.endsWith('.')) return false
        }
        return true
    }

    fun lstat(path: Path): BasicFileAttributes? = try {
        Files.readAttributes(path, BasicFileAttributes::class.java, LinkOption.NOFOLLOW_LINKS)
    } catch (_: NoSuchFileException) {
        null
    } catch (_: FileNotFoundException) {
        null
    }

    /**
     * 符号链接或 Windows junction / 目录链接。
     * NOFOLLOW 的 isSymbolicLink 能认出普通符号链接；Windows junction 的 real path 会离开
     * 原路径（普通目录/文件两者相等），所以再用 toRealPath 比对补一道。
     */
    fun isLinkLike(path: Path): Boolean {
        if (Files.isSymbolicLink(path)) return true
        if (!System.getProperty("os.name").orEmpty().lowercase().contains("win")) return false
        return try {
            val absolute = path.toAbsolutePath().normalize()
            val real = path.toRealPath()
            !real.toString().equals(absolute.toString(), ignoreCase = true)
        } catch (_: Exception) {
            false
        }
    }

    /** 逻辑键对应的 App 端同步根；非 data/ext 返回 null。 */
    fun rootFor(filesDir: File, key: String): File? = when (SyncPaths.Category.of(key)) {
        SyncPaths.Category.DATA -> File(filesDir, SyncPaths.APP_CORE_REL + "/" + SyncPaths.APP_DATA_DIR_REL)
        SyncPaths.Category.EXTENSION -> File(filesDir, SyncPaths.APP_CORE_REL + "/" + SyncPaths.APP_EXT_DIR_REL)
        else -> null
    }

    /**
     * 校验逻辑键并把已校验的键映射为 App 内目标路径。
     *
     * @param allowMissingRoot 下载首次写入时同步根可能尚未创建；为 true 时允许根及其下目录
     *                         缺失（已存在的分量仍必须不是链接/类型正确），为 false 时要求
     *                         同步根已存在（快照恢复沿用的口径）。
     * @throws IOException 键非法、命中排除项、越界或任一路径分量是链接/类型不对
     */
    fun resolveAppTarget(
        filesDir: File,
        libraryDir: String,
        key: String,
        allowMissingRoot: Boolean,
    ): File {
        if (!isValidSyncKey(key)) throw IOException("非法键：$key")
        if (SyncExclusions.isExcluded(key)) throw IOException("键命中排除项：$key")
        val root = rootFor(filesDir, key) ?: throw IOException("键超出同步范围：$key")
        val rootParts = root.relativeTo(filesDir).invariantSeparatorsPath.split('/')
        val targetParts = key.substringAfter('/').split('/')
        val components = rootParts + targetParts
        val rootLastIndex = rootParts.size - 1
        var cur: Path = filesDir.toPath().toAbsolutePath().normalize()
        for ((index, part) in components.withIndex()) {
            cur = cur.resolve(part)
            if (isLinkLike(cur)) throw IOException("目标路径含链接：$key")
            val attrs = lstat(cur)
            val isLast = index == components.lastIndex
            if (attrs != null) {
                if (isLast) {
                    if (!attrs.isRegularFile) throw IOException("目标已存在但不是普通文件：$key")
                } else if (!attrs.isDirectory) {
                    throw IOException("目标父路径不是目录：$key")
                }
            } else if (!allowMissingRoot && index <= rootLastIndex) {
                throw IOException("同步根缺失：$key")
            }
        }
        val target = File(
            SyncPaths.toAppPath(filesDir.absolutePath, libraryDir, key)
                ?: throw IOException("无法映射目标路径：$key")
        )
        val rootNorm = root.toPath().toAbsolutePath().normalize()
        val targetNorm = target.toPath().toAbsolutePath().normalize()
        if (!targetNorm.startsWith(rootNorm)) throw IOException("目标越出同步根：$key")
        // canonical 根校验：根或任一父目录被换成链接时，解析后的目标会跑出同步根。
        val rootCanonical = root.canonicalFile
        val targetCanonical = target.canonicalFile
        if (targetCanonical != rootCanonical &&
            !targetCanonical.path.startsWith(rootCanonical.path + File.separator)
        ) {
            throw IOException("目标越出同步根：$key")
        }
        return target
    }
}
