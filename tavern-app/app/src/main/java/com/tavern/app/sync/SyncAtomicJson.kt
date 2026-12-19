package com.tavern.app.sync

import org.json.JSONObject
import java.io.File
import java.io.FileOutputStream
import java.io.IOException
import java.nio.file.AtomicMoveNotSupportedException
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption

/**
 * JSON / 文本的原子替换写，同步状态相关文件统一走这里。
 *
 * 同目录临时文件写完并 fsync，再用 Files.move(ATOMIC_MOVE, REPLACE_EXISTING) 原子替换。
 * 移动失败时保留旧文件并抛出 IOException，绝不回退到 tmp.copyTo 之类的非原子覆盖
 * （2026-12-16 审查项：覆盖失败会把旧 journal 写坏，比失败本身更危险）。
 */
object SyncAtomicJson {

    fun write(file: File, obj: JSONObject) {
        writeText(file, obj.toString(2))
    }

    fun writeText(file: File, text: String) {
        writeTextWithMover(file, text) { from, to ->
            Files.move(from, to, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
        }
    }

    /** mover 可注入仅用于单测：验证移动失败时旧文件保持原样、临时文件被清理。 */
    internal fun writeTextWithMover(file: File, text: String, mover: (Path, Path) -> Unit) {
        val abs = file.absoluteFile
        val dir = abs.parentFile ?: throw IOException("无法确定目标目录：${file.name}")
        if (!dir.isDirectory && !dir.mkdirs()) throw IOException("无法创建目标目录：${dir.name}")
        val tmp = File(dir, abs.name + ".tmp")
        try {
            FileOutputStream(tmp).use { out ->
                out.write(text.toByteArray(Charsets.UTF_8))
                out.flush()
                out.fd.sync()
            }
            try {
                mover(tmp.toPath(), abs.toPath())
            } catch (e: AtomicMoveNotSupportedException) {
                throw IOException("原子替换失败，已保留旧文件：${file.name}", e)
            }
        } catch (e: Exception) {
            try {
                Files.deleteIfExists(tmp.toPath())
            } catch (_: Exception) {
                // 保留原始失败原因。
            }
            throw e
        }
    }
}
