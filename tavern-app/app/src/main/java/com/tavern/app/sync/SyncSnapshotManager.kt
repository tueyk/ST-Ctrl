package com.tavern.app.sync

import org.json.JSONArray
import org.json.JSONObject
import java.io.BufferedOutputStream
import java.io.File
import java.io.FileInputStream
import java.io.FileNotFoundException
import java.io.FileOutputStream
import java.io.IOException
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.NoSuchFileException
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.nio.file.attribute.BasicFileAttributes
import java.security.MessageDigest
import java.security.DigestOutputStream
import java.util.zip.ZipEntry
import java.util.zip.ZipInputStream
import java.util.zip.ZipOutputStream

/**
 * 同步专用原生快照：只含 data/default-user 与第三 party 扩展，
 * 不含角色卡库、config.yaml、App 设置与任何密钥；角色卡库由普通原生备份保护。
 *
 * 快照以世代目录保存（tmp-<id>/ -> gen-<id>/），目录内：
 *   snapshot.zip          原生备份格式的 zip（条目名 data/default-user/...、extensions/...）
 *   manifest.json         逻辑键 -> size/mtimeUtc/sha256
 *   action-baseline.json  动作前完整本地基线（原样复制；缺失时写 {}）
 *   meta.json             snapshotId/action/createdAt/文件数/字节数/归档 sha256
 *
 * 纯文件操作，不依赖 Android API，可在 JVM 单测里用临时目录跑。调用方负责在
 * 写/恢复期间停稳 Node；本类只做校验和文件读写。
 */
class SyncSnapshotManager(
    private val filesDir: File,
    private val libraryDir: String,
) {

    private val coreDir = File(filesDir, "core")
    private val dataRoot = File(coreDir, "data/default-user")
    private val extRoot = File(coreDir, "public/scripts/extensions/third-party")
    private val phoneDir = File(filesDir, "sync-rollback/phone")

    private data class SnapshotFile(val key: String, val entryName: String, val file: File)

    private data class RestorePlan(
        val manifest: LinkedHashMap<String, Entry>,
        val archive: File,
        val targets: LinkedHashMap<String, File>,
        val deletions: LinkedHashMap<String, File>,
    )

    data class Entry(val key: String, val size: Long, val mtimeUtc: Long, val sha256: String) {
        fun toJson(): JSONObject = JSONObject()
            .put("key", key)
            .put("size", size)
            .put("mtimeUtc", mtimeUtc)
            .put("sha256", sha256)
    }

    /**
     * 生成一份暂存快照，成功返回 gen 目录。
     *
     * 调用方必须先停稳 Node；这里不做生命周期管理。
     */
    fun create(snapshotId: String, action: String = "download"): Result<File> {
        if (snapshotId.isBlank() || snapshotId.any { !it.isLetterOrDigit() && it != '-' && it != '_' }) {
            return Result.failure(IOException("非法 snapshotId"))
        }
        val tmp = File(phoneDir, "tmp-$snapshotId")
        val gen = File(phoneDir, "gen-$snapshotId")
        return try {
            if (gen.exists()) throw IOException("快照世代已存在：${gen.name}")
            tmp.deleteRecursively()
            if (!tmp.mkdirs()) throw IOException("无法创建快照临时目录")
            val items = collectItems()
            val manifest = JSONArray()
            val archive = File(tmp, "snapshot.zip")
            val written = writeArchive(items, archive)
            written.values.forEach { manifest.put(it.toJson()) }
            val bytes = written.values.sumOf { it.size }
            val archiveSha = sha256(archive)
            writeJsonAtomic(File(tmp, "manifest.json"), JSONObject().put("entries", manifest))
            val baseline = File(filesDir, "sync-baseline.json")
            val baselineCopy = File(tmp, "action-baseline.json")
            if (baseline.isFile) SyncAtomicJson.writeText(baselineCopy, baseline.readText())
            else SyncAtomicJson.write(baselineCopy, JSONObject())
            val meta = JSONObject()
                .put("schemaVersion", 1)
                .put("snapshotId", snapshotId)
                .put("action", action)
                .put("createdAt", System.currentTimeMillis())
                .put("fileCount", items.size)
                .put("totalBytes", bytes)
                .put("archiveSha256", archiveSha)
                .put("libraryIncluded", false)
            writeJsonAtomic(File(tmp, "meta.json"), meta)
            if (!tmp.renameTo(gen)) throw IOException("无法落位快照世代")
            Result.success(gen)
        } catch (e: Exception) {
            tmp.deleteRecursively()
            Result.failure(e)
        }
    }

    /** 全量预检；不写任何目标文件。返回错误说明或 null。 */
    fun validate(gen: File): String? = try {
        buildRestorePlan(gen)
        null
    } catch (e: Exception) {
        "预检失败：${e.message ?: e.javaClass.simpleName}"
    }

    /**
     * 按快照恢复同步范围（data + 扩展），并删除快照之后新建的同步范围普通文件。
     * 调用方必须停稳 Node，并在成功后写回 action-baseline.json。
     */
    fun restore(gen: File): Result<Unit> {
        val plan = try {
            buildRestorePlan(gen)
        } catch (e: Exception) {
            return Result.failure(e as? IOException ?: IOException(e.message ?: "预检失败", e))
        }
        return try {
            // 写回清单中的文件（逐文件临时文件 + 原子替换）。
            ZipInputStream(FileInputStream(plan.archive).buffered()).use { zis ->
                var ze = zis.nextEntry
                while (ze != null) {
                    val name = ze.name
                    if (!ze.isDirectory) {
                        val key = archiveToKey(name) ?: throw IOException("归档含非法条目：$name")
                        val expected = plan.manifest[key] ?: throw IOException("归档含清单外条目：$name")
                        plan.targets[key] ?: throw IOException("没有对应落点：$key")
                        val target = targetInSyncRoot(key)
                        writeEntry(zis, target, expected.sha256, expected.mtimeUtc)
                    }
                    ze = zis.nextEntry
                }
            }
            // 删除快照之后新建的同步范围普通文件；不删目录/符号链接、不碰排除项。
            for ((key, file) in plan.deletions) {
                if (plan.manifest.containsKey(key)) continue
                val verified = targetInSyncRoot(key)
                if (verified.canonicalPath != file.canonicalPath) {
                    throw IOException("删除候选路径发生变化：$key")
                }
                val path = verified.toPath()
                val attrs = lstat(path) ?: continue
                if (isLinkLike(path) || !attrs.isRegularFile) continue
                Files.deleteIfExists(path)
            }
            // 写完删完后复核：目标键集合与逐文件 sha 必须与清单完全一致，对不上按失败返回。
            val after = collectCurrentFiles()
            if (after.keys != plan.manifest.keys) {
                throw IOException("恢复后文件集合与快照清单不一致")
            }
            for ((key, entry) in plan.manifest) {
                val file = after[key] ?: throw IOException("恢复后缺少：$key")
                if (file.length() != entry.size) throw IOException("恢复后大小不一致：$key")
                val actual = sha256(file)
                if (!actual.equals(entry.sha256, ignoreCase = true)) {
                    throw IOException("恢复后内容哈希不一致：$key")
                }
            }
            Result.success(Unit)
        } catch (e: Exception) {
            Result.failure(e)
        } finally {
            // 恢复会改写文件内容与 mtime，本地 size+mtime 哈希缓存必须整体作废。
            SyncScanner.clearShaCache()
        }
    }

    // ---------- 采集与归档 ----------

    private fun collectItems(): List<SnapshotFile> {
        val out = ArrayList<SnapshotFile>()
        val seenKeys = HashSet<String>()

        fun add(root: File, entryPrefix: String, category: String) {
            val rootPath = root.toPath()
            val rootAttrs = lstat(rootPath) ?: return
            if (isLinkLike(rootPath)) throw IOException("同步根是链接：${root.name}")
            if (!rootAttrs.isDirectory) return

            fun walk(dir: Path, relParts: List<String>) {
                for (child in listChildren(dir)) {
                    val name = child.fileName.toString()
                    val parts = relParts + name
                    val rel = parts.joinToString("/")
                    val key = "$category/$rel"
                    if (isLinkLike(child)) throw IOException("同步范围含符号链接，拒绝跟随：$key")
                    val attrs = lstat(child) ?: continue
                    when {
                        attrs.isDirectory -> {
                            if (SyncExclusions.isExcluded("$key/")) continue
                            walk(child, parts)
                        }

                        attrs.isRegularFile -> {
                            if (SyncExclusions.isExcluded(key)) continue
                            if (!isValidSyncKey(key)) throw IOException("同步范围含非法键：$key")
                            if (!seenKeys.add(key)) throw IOException("重复逻辑键：$key")
                            out += SnapshotFile(key, "$entryPrefix/$rel", child.toFile())
                        }
                    }
                }
            }

            walk(rootPath, emptyList())
        }
        add(dataRoot, "data/default-user", "data")
        add(extRoot, "extensions", "ext")
        return out.sortedBy { it.entryName }
    }

    private fun writeArchive(
        items: List<SnapshotFile>,
        target: File,
    ): LinkedHashMap<String, Entry> {
        val out = LinkedHashMap<String, Entry>()
        FileOutputStream(target).use { fos ->
            val digest = MessageDigest.getInstance("SHA-256")
            val digestOut = DigestOutputStream(fos, digest)
            ZipOutputStream(BufferedOutputStream(digestOut)).use { zos ->
                for (item in items) {
                    val entry = ZipEntry(item.entryName)
                    if (item.file.lastModified() > 0L) entry.time = item.file.lastModified()
                    zos.putNextEntry(entry)
                    val expected = item.file.length()
                    var written = 0L
                    val fileDigest = MessageDigest.getInstance("SHA-256")
                    FileInputStream(item.file).use { input ->
                        val buf = ByteArray(64 * 1024)
                        while (true) {
                            val n = input.read(buf)
                            if (n < 0) break
                            zos.write(buf, 0, n)
                            fileDigest.update(buf, 0, n)
                            written += n
                        }
                    }
                    if (written != expected) throw IOException("文件在压缩时被改写：${item.file.name}")
                    zos.closeEntry()
                    out[item.key] = Entry(
                        key = item.key,
                        size = written,
                        mtimeUtc = item.file.lastModified(),
                        sha256 = fileDigest.digest().joinToString("") { "%02x".format(it) },
                    )
                }
            }
        }
        return out
    }

    private fun readManifest(gen: File): LinkedHashMap<String, Entry> {
        val root = JSONObject(File(gen, "manifest.json").readText())
        val arr = root.optJSONArray("entries") ?: throw IOException("manifest 缺少 entries")
        val out = LinkedHashMap<String, Entry>()
        for (i in 0 until arr.length()) {
            val o = arr.getJSONObject(i)
            val key = o.getString("key")
            if (!isValidSyncKey(key)) throw IOException("清单含非法键：$key")
            val category = SyncPaths.Category.of(key)
                ?: throw IOException("清单含非法范围：$key")
            if (category != SyncPaths.Category.DATA && category != SyncPaths.Category.EXTENSION) {
                throw IOException("清单含非法范围：$key")
            }
            if (SyncExclusions.isExcluded(key)) throw IOException("清单含排除项：$key")
            if (out.containsKey(key)) throw IOException("清单含重复键：$key")
            val size = o.getLong("size")
            if (size < 0L) throw IOException("清单含非法大小：$key")
            val sha = o.getString("sha256")
            if (!SyncPathSafety.isValidSyncKey(key)) throw IOException("清单含非法键：$key")
            if (sha.length != 64 || !sha.all { it in "0123456789abcdefABCDEF" }) {
                throw IOException("清单含非法哈希：$key")
            }
            out[key] = Entry(
                key = key,
                size = size,
                mtimeUtc = o.getLong("mtimeUtc"),
                sha256 = sha,
            )
        }
        return out
    }

    private fun readArchiveEntries(
        archive: File,
        manifest: Map<String, Entry>,
    ): Map<String, Entry> {
        val out = LinkedHashMap<String, Entry>()
        ZipInputStream(FileInputStream(archive).buffered()).use { zis ->
            var ze = zis.nextEntry
            while (ze != null) {
                if (!ze.isDirectory) {
                    val name = ze.name
                    val key = archiveToKey(name) ?: throw IOException("归档含非法条目：$name")
                    if (out.containsKey(key)) throw IOException("归档条目重复：$name")
                    val digest = MessageDigest.getInstance("SHA-256")
                    var size = 0L
                    val buf = ByteArray(64 * 1024)
                    while (true) {
                        val n = zis.read(buf)
                        if (n < 0) break
                        digest.update(buf, 0, n)
                        size += n
                    }
                    val sha = digest.digest().joinToString("") { "%02x".format(it) }
                    out[key] = Entry(key, size, ze.time, sha)
                }
                ze = zis.nextEntry
            }
        }
        return out
    }

    private fun collectCurrentFiles(): Map<String, File> {
        val out = LinkedHashMap<String, File>()

        fun add(root: File, category: String) {
            val rootPath = root.toPath()
            val rootAttrs = lstat(rootPath) ?: return
            if (isLinkLike(rootPath)) throw IOException("同步根是链接：${root.name}")
            if (!rootAttrs.isDirectory) return

            fun walk(dir: Path, relParts: List<String>) {
                for (child in listChildren(dir)) {
                    val name = child.fileName.toString()
                    val parts = relParts + name
                    val rel = parts.joinToString("/")
                    val key = "$category/$rel"
                    // 不跟随、不删除符号链接/目录链接（Windows junction 同样按链接跳过）。
                    if (isLinkLike(child)) continue
                    val attrs = lstat(child) ?: continue
                    when {
                        attrs.isDirectory -> {
                            if (SyncExclusions.isExcluded("$key/")) continue
                            walk(child, parts)
                        }

                        attrs.isRegularFile -> {
                            if (SyncExclusions.isExcluded(key)) continue
                            if (!isValidSyncKey(key)) continue
                            out[key] = child.toFile()
                        }
                    }
                }
            }

            walk(rootPath, emptyList())
        }
        add(dataRoot, "data")
        add(extRoot, "ext")
        return out
    }

    // ---------- 路径与写入 ----------

    private fun archiveToKey(entryName: String): String? {
        if (entryName.isEmpty() || entryName.contains('\\')) return null
        val key = when {
            entryName.startsWith("data/default-user/") ->
                "data/" + entryName.removePrefix("data/default-user/")
            entryName.startsWith("extensions/") ->
                "ext/" + entryName.removePrefix("extensions/")
            else -> null
        } ?: return null
        return key.takeIf { isValidSyncKey(it) }
    }

    private fun isValidSyncKey(key: String): Boolean {
        return SyncPathSafety.isValidSyncKey(key)
    }

    private fun rootFor(key: String): File = when (SyncPaths.Category.of(key)) {
        SyncPaths.Category.DATA -> dataRoot
        SyncPaths.Category.EXTENSION -> extRoot
        else -> throw IOException("键超出同步范围：$key")
    }

    /** 把已校验的键映射到目标路径，并确认根、父目录与目标分量都没有链接且不越出同步根。 */
    private fun targetInSyncRoot(key: String): File {
        return SyncPathSafety.resolveAppTarget(filesDir, libraryDir, key, allowMissingRoot = false)
    }

    /** 完整预检并生成恢复计划；只读，不创建目录、不写不删。 */
    private fun buildRestorePlan(gen: File): RestorePlan {
        val meta = JSONObject(File(gen, "meta.json").readText())
        if (meta.optInt("schemaVersion", 0) != 1) throw IOException("快照版本不支持")
        if (!gen.name.startsWith("gen-")) throw IOException("快照目录名非法：${gen.name}")
        val metaSnapshotId = meta.optString("snapshotId")
        if (metaSnapshotId.isBlank() || metaSnapshotId != gen.name.removePrefix("gen-")) {
            throw IOException("快照 meta.snapshotId 与目录名不一致")
        }
        val metaFileCount = (meta.opt("fileCount") as? Number)?.toLong()
            ?: throw IOException("快照 meta 缺少合法 fileCount")
        val metaTotalBytes = (meta.opt("totalBytes") as? Number)?.toLong()
            ?: throw IOException("快照 meta 缺少合法 totalBytes")
        if (metaFileCount < 0L || metaTotalBytes < 0L) throw IOException("快照 meta 统计非法")
        val archive = File(gen, "snapshot.zip")
        if (!archive.isFile) throw IOException("快照归档缺失")
        if (!meta.optString("archiveSha256").equals(sha256(archive), ignoreCase = true)) {
            throw IOException("快照归档哈希不一致")
        }
        val manifest = readManifest(gen)
        val entries = readArchiveEntries(archive, manifest)
        if (entries.keys != manifest.keys) throw IOException("归档条目与清单不一致")
        val manifestBytes = manifest.values.sumOf { it.size }
        val archiveBytes = entries.values.sumOf { it.size }
        if (metaFileCount != manifest.size.toLong() || metaFileCount != entries.size.toLong()) {
            throw IOException("快照文件数与清单/归档不一致")
        }
        if (metaTotalBytes != manifestBytes || metaTotalBytes != archiveBytes) {
            throw IOException("快照字节数与清单/归档不一致")
        }
        for ((key, entry) in manifest) {
            val item = entries[key] ?: throw IOException("归档缺少 $key")
            if (!item.sha256.equals(entry.sha256, ignoreCase = true)) {
                throw IOException("归档内容哈希不一致：$key")
            }
            if (item.size != entry.size) throw IOException("归档大小不一致：$key")
            if (SyncExclusions.isExcluded(key)) throw IOException("快照含排除项：$key")
            if (!isValidSyncKey(key)) throw IOException("清单含非法键：$key")
        }

        val targets = LinkedHashMap<String, File>()
        for (key in manifest.keys) {
            targets[key] = targetInSyncRoot(key)
        }
        val current = collectCurrentFiles()
        val deletions = LinkedHashMap<String, File>()
        for ((key, file) in current) {
            if (manifest.containsKey(key)) continue
            val checked = targetInSyncRoot(key)
            if (checked.canonicalPath != file.canonicalPath) {
                throw IOException("删除候选路径不一致：$key")
            }
            val attrs = lstat(checked.toPath()) ?: continue
            if (isLinkLike(checked.toPath())) throw IOException("删除候选含链接：$key")
            if (!attrs.isRegularFile) throw IOException("删除候选不是普通文件：$key")
            deletions[key] = checked
        }
        return RestorePlan(manifest, archive, targets, deletions)
    }

    private fun lstat(path: Path): BasicFileAttributes? = try {
        SyncPathSafety.lstat(path)
    } catch (_: Exception) { null }

    private fun isLinkLike(path: Path): Boolean {
        return SyncPathSafety.isLinkLike(path)
    }

    private fun listChildren(dir: Path): List<Path> {
        val out = ArrayList<Path>()
        Files.newDirectoryStream(dir).use { stream ->
            for (p in stream) out.add(p)
        }
        out.sortBy { it.fileName.toString() }
        return out
    }

    private fun writeEntry(
        zis: ZipInputStream,
        target: File,
        expectedSha: String,
        mtimeUtc: Long,
    ) {
        target.parentFile?.mkdirs()
        val tmp = File(target.absolutePath + ".partial")
        val tmpPath = tmp.toPath()
        if (lstat(tmpPath) != null) {
            if (isLinkLike(tmpPath)) {
                Files.deleteIfExists(tmpPath)
            } else {
                val attrs = lstat(tmpPath)
                if (attrs != null && attrs.isDirectory) throw IOException("临时路径被目录占用：${tmp.name}")
                Files.deleteIfExists(tmpPath)
            }
        }
        val digest = MessageDigest.getInstance("SHA-256")
        try {
            FileOutputStream(tmp).use { out ->
                val buf = ByteArray(64 * 1024)
                while (true) {
                    val n = zis.read(buf)
                    if (n < 0) break
                    out.write(buf, 0, n)
                    digest.update(buf, 0, n)
                }
                out.fd.sync()
            }
            val actual = digest.digest().joinToString("") { "%02x".format(it) }
            if (!actual.equals(expectedSha, ignoreCase = true)) {
                Files.deleteIfExists(tmpPath)
                throw IOException("恢复校验失败：${target.name}")
            }
            try {
                Files.move(
                    tmpPath,
                    target.toPath(),
                    StandardCopyOption.REPLACE_EXISTING,
                    StandardCopyOption.ATOMIC_MOVE,
                )
            } catch (_: Exception) {
                Files.move(tmpPath, target.toPath(), StandardCopyOption.REPLACE_EXISTING)
            }
            if (mtimeUtc > 0L) target.setLastModified(mtimeUtc)
        } catch (e: Exception) {
            try {
                Files.deleteIfExists(tmpPath)
            } catch (_: Exception) {
                // 保留原始失败原因。
            }
            throw e
        }
    }

    // ---------- JSON / 哈希 ----------

    private fun writeJsonAtomic(file: File, obj: JSONObject) {
        SyncAtomicJson.write(file, obj)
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

}
