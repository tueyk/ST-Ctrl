package com.tavern.app.sync

/**
 * 同步范围与密钥的单一判据。
 *
 * 2026-12-15 审查后收口：同步扫描、同步专用快照采集/恢复、原生备份的敏感文件判断
 * 必须从同一处取名单，避免像之前那样 App 只挡 secrets.json、服务端也只挡一个名字，
 * 而 memory-enhancement.json 被当普通文件传来传去。
 *
 * 这里只做纯字符串判断，不碰文件系统；服务端 paths.py 有同一份名单，改这里时同步改那边。
 */
object SyncExclusions {

    /** 酒馆/App 能确认的密钥文件名（不含目录判断）。 */
    private val SENSITIVE_NAMES = setOf(
        "secrets.json",
        "memory-enhancement.json",
    )

    private val RUNTIME_DIRS = setOf("_cache", "_errors", "_storage", "_webpack", "_uploads")

    /** 文件名是否属于敏感密钥文件；调用方负责决定是否再按相对路径做 backup 特判。 */
    fun isSensitiveName(fileName: String): Boolean = SENSITIVE_NAMES.contains(fileName.lowercase())

    /**
     * 逻辑键是否不参与同步。
     *
     * 与现有 paths.is_excluded 保持一致，并补上 2026-12-15 审查发现的
     * memory-enhancement.json；目录名判断同样大小写不敏感。
     */
    fun isExcluded(key: String): Boolean {
        val name = key.substringAfterLast('/').lowercase()
        if (isSensitiveName(name)) return true
        if (key == SyncPaths.keyOfConfig()) return true
        if (name == ".gitkeep") return true
        if (name.endsWith(".partial")) return true
        if (name.endsWith(".bak") || name.endsWith(".tmp")) return true
        if (".bak-" in name) return true
        val parts = key.split('/').map { it.lowercase() }
        if ("_archive" in parts) return true
        if ("backups" in parts) return true
        if (parts.any { it in RUNTIME_DIRS }) return true
        if (name in setOf("content.log", "access.log", "heartbeat.json")) return true
        return false
    }
}
