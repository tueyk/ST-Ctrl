package com.tavern.app.sync

/**
 * 把逻辑键翻译成人能读懂的说明。
 *
 * 界面不该出现 `data/KoboldAI Settings/Deterministic.json` 这种路径——
 * 用户不知道 `data/` 是什么，也不知道点了会怎样。这里负责把键变成
 * 「聊天记录 · 伊瑟利亚大陆3.7」「世界书 · 伊瑟利亚3.7」这类说法。
 *
 * 纯字符串处理，可在 JVM 单测里跑。
 */
object SyncNaming {

    /** 一条键的人类可读描述，例如「聊天记录 · 兰开斯特堡·第二卷」。 */
    fun describe(key: String): String {
        val cat = SyncPaths.Category.of(key) ?: return key
        val rel = SyncPaths.stripPrefix(key)
        return when (cat) {
            SyncPaths.Category.DATA -> describeData(rel)
            SyncPaths.Category.EXTENSION -> describeExtension(rel)
            SyncPaths.Category.LIBRARY -> "角色卡 · " + baseName(rel)
            SyncPaths.Category.ROOT -> "核心配置"
        }
    }

    private fun describeData(rel: String): String {
        val parts = rel.split('/')
        val top = parts.firstOrNull() ?: return "数据"
        return when (top) {
            "chats" -> {
                // chats/<角色>/<文件名>.jsonl
                val who = parts.getOrNull(1) ?: "聊天"
                if (parts.size >= 3) "聊天记录 · $who" else "聊天目录 · $who"
            }
            "worlds" -> "世界书 · " + baseName(rel)
            "characters" -> "角色卡 · " + baseName(rel)
            "groups" -> "角色分组"
            "group chats" -> "群聊"
            "settings.json" -> "酒馆设置"
            "themes" -> "主题 · " + baseName(rel)
            "QuickReplies" -> "快捷回复 · " + baseName(rel)
            "OpenAI Settings", "TextGen Settings", "KoboldAI Settings",
            "NovelAI Settings", "instruct", "context", "sysprompt", "reasoning" ->
                "预设 · " + baseName(rel)
            "assets", "backgrounds", "User Avatars", "thumbnails" -> "图片素材 · " + baseName(rel)
            "user" -> "用户数据 · " + baseName(rel)
            "vectors" -> "向量缓存 · " + baseName(rel)
            "extensions" -> "扩展配置 · " + baseName(rel)
            else -> "数据 · " + baseName(rel)
        }
    }

    private fun describeExtension(rel: String): String {
        // <扩展名>/<文件...>：第一段就是扩展名，取它做标签。
        val name = rel.substringBefore('/')
        return if (name.isBlank()) "扩展程序" else "扩展 · $name"
    }

    private fun baseName(rel: String): String {
        val name = rel.substringAfterLast('/')
        return name.substringBeforeLast('.').ifBlank { name }
    }

    /** 一组文件按类别归并成一句话，用于「这次要传什么」的摘要。 */
    fun summarize(keys: Iterable<String>): String {
        if (keys.none()) return "没有需要传的内容"
        val buckets = linkedMapOf<String, Int>()
        for (k in keys) {
            val label = bucketOf(k)
            buckets[label] = (buckets[label] ?: 0) + 1
        }
        return buckets.entries.joinToString("、") { (label, n) -> "$label $n 个" }
    }

    /** 归并用的粗粒度标签，比 describe 更短。 */
    fun bucketOf(key: String): String {
        val cat = SyncPaths.Category.of(key) ?: return "其它"
        val rel = SyncPaths.stripPrefix(key)
        return when (cat) {
            SyncPaths.Category.DATA -> when (rel.substringBefore('/')) {
                "chats" -> "聊天记录"
                "worlds" -> "世界书"
                "characters" -> "角色卡"
                "settings.json" -> "酒馆设置"
                "themes" -> "主题"
                "groups", "group chats" -> "分组与群聊"
                "OpenAI Settings", "TextGen Settings", "KoboldAI Settings",
                "NovelAI Settings", "instruct", "context", "sysprompt", "reasoning" -> "预设"
                "assets", "backgrounds", "User Avatars", "thumbnails" -> "图片素材"
                else -> "其它数据"
            }
            SyncPaths.Category.EXTENSION -> "扩展程序"
            SyncPaths.Category.LIBRARY -> "角色卡仓库"
            SyncPaths.Category.ROOT -> "核心配置"
        }
    }
}
