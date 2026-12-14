package com.tavern.app.sync

/**
 * 两端路径的互转。同步清单用逻辑键，两端各自映射到自己的磁盘路径。
 *
 * 为什么必须有一张表，不能直接用相对路径：
 *   · VPS 上扩展在 `/opt/tavern/extensions/<名>`，而 shujuku 这类不带 third-party 前缀
 *   · App 内扩展在 `core/public/scripts/extensions/third-party/<名>`
 *   · 角色卡仓库在 App 的 `filesDir/library`，VPS 上根本没有对应位置
 *
 * 键的格式：`<类别>/<相对路径>`，类别见 [Category]。
 *
 * 本类同样是纯逻辑，不碰文件系统，路径拼接只做字符串处理，便于单测。
 */
object SyncPaths {

    /** 同步单元按数据性质分类，每类的相对根不同。 */
    enum class Category(val keyPrefix: String) {
        /** 聊天、角色卡、世界书、预设、设置：`data/default-user/` 之下。 */
        DATA("data"),

        /** 第三方扩展本体：两端的绝对位置不同，由 [extensionPath] 转换。 */
        EXTENSION("ext"),

        /** 角色卡仓库：App 私有目录，VPS 无对应。 */
        LIBRARY("library"),

        /** 核心配置 `config.yaml`。 */
        ROOT("root");

        companion object {
            fun of(key: String): Category? =
                entries.firstOrNull { key.startsWith(it.keyPrefix + "/") }
        }
    }

    /** App 内核心目录的相对位置（相对 `context.filesDir`）。 */
    const val APP_CORE_REL = "core"

    /** App 内第三方扩展目录（相对核心目录）。 */
    const val APP_EXT_DIR_REL = "public/scripts/extensions/third-party"

    /** App 内用户数据目录（相对核心目录）。 */
    const val APP_DATA_DIR_REL = "data/default-user"

    /** VPS 上核心目录。 */
    const val VPS_CORE = "/opt/tavern"

    /**
     * 核心配置的逻辑键。
     *
     * 2026-12-14：这个键**不参与同步**（见 SyncScanner.isExcluded 的理由），
     * 但映射关系仍保留——扫描时它会被生成出来再被排除，
     * 这样两端判定用的是同一个常量，不会各写一个字面量。
     */
    fun keyOfConfig(): String = "${Category.ROOT.keyPrefix}/config.yaml"

    /** VPS 上扩展目录（注意：不带 third-party，逐个扩展名在它下面）。 */
    const val VPS_EXT_DIR = "/opt/tavern/extensions"

    /** VPS 上用户数据目录。 */
    const val VPS_DATA_DIR = "/opt/tavern/data/default-user"

    /**
     * 把 App 内的绝对路径转成逻辑键。
     *
     * @param filesDir      `context.filesDir` 的绝对路径
     * @param libraryDir    App 角色卡仓库目录名（相对 filesDir）
     * @param absolutePath  要转换的绝对路径
     * @return 逻辑键；不属于同步范围时返回 null
     */
    fun keyFromApp(filesDir: String, libraryDir: String, absolutePath: String): String? {
        val root = normalize(filesDir)
        val path = normalize(absolutePath)
        if (!path.startsWith("$root/")) return null
        val rel = path.removePrefix("$root/")

        val corePrefix = "$APP_CORE_REL/"
        val dataPrefix = "$corePrefix$APP_DATA_DIR_REL/"
        val extPrefix = "$corePrefix$APP_EXT_DIR_REL/"
        val libPrefix = normalize(libraryDir) + "/"
        val configRel = "$APP_CORE_REL/config.yaml"

        return when {
            rel.startsWith(dataPrefix) ->
                "${Category.DATA.keyPrefix}/" + rel.removePrefix(dataPrefix)
            rel.startsWith(extPrefix) ->
                "${Category.EXTENSION.keyPrefix}/" + rel.removePrefix(extPrefix)
            rel.startsWith(libPrefix) ->
                "${Category.LIBRARY.keyPrefix}/" + rel.removePrefix(libPrefix)
            // 2026-12-14 修：原来写 rel == "$core/config.yaml"，而 $core 自带尾斜杠，
            // 拼出来的是 "core//config.yaml"，永远对不上，config.yaml 判不出来。
            rel == configRel -> keyOfConfig()
            else -> null
        }
    }

    /**
     * 把 VPS 上的绝对路径转成逻辑键。
     *
     * 注意扩展目录的坑：VPS 上 `/opt/tavern/extensions/<名>`，而 App 里是
     * `third-party/<名>`。所以这里只把 `/opt/tavern/extensions/` 之后的部分
     * 当作扩展内的相对路径，前缀统一成 `ext/`。
     */
    fun keyFromVps(absolutePath: String): String? {
        val path = normalize(absolutePath)
        return when {
            path.startsWith("$VPS_DATA_DIR/") ->
                "${Category.DATA.keyPrefix}/" + path.removePrefix("$VPS_DATA_DIR/")
            path.startsWith("$VPS_EXT_DIR/") ->
                "${Category.EXTENSION.keyPrefix}/" + path.removePrefix("$VPS_EXT_DIR/")
            path == "$VPS_CORE/config.yaml" ->
                "${Category.ROOT.keyPrefix}/config.yaml"
            else -> null
        }
    }

    /**
     * 逻辑键 → App 内绝对路径。角色卡仓库与扩展都在 App 侧有位置。
     *
     * @return 绝对路径；这类数据 App 侧没有对应位置时返回 null（目前没有这种情况）
     */
    fun toAppPath(filesDir: String, libraryDir: String, key: String): String? {
        val root = normalize(filesDir)
        return when (Category.of(key)) {
            Category.DATA -> "$root/$APP_CORE_REL/$APP_DATA_DIR_REL/" + stripPrefix(key)
            Category.EXTENSION -> "$root/$APP_CORE_REL/$APP_EXT_DIR_REL/" + stripPrefix(key)
            Category.LIBRARY -> "$root/" + normalize(libraryDir) + "/" + stripPrefix(key)
            Category.ROOT -> "$root/$APP_CORE_REL/" + stripPrefix(key)
            null -> null
        }
    }

    /**
     * 逻辑键 → VPS 上绝对路径。
     *
     * @return 绝对路径；这类数据 VPS 上没有对应位置时返回 null（角色卡仓库）
     */
    fun toVpsPath(key: String): String? = when (Category.of(key)) {
        Category.DATA -> "$VPS_DATA_DIR/" + stripPrefix(key)
        Category.EXTENSION -> "$VPS_EXT_DIR/" + stripPrefix(key)
        Category.ROOT -> "$VPS_CORE/" + stripPrefix(key)
        Category.LIBRARY -> null
        null -> null
    }

    /** 去掉 `<类别>/` 前缀，只留类别内部的相对路径。 */
    fun stripPrefix(key: String): String {
        val cat = Category.of(key) ?: return key
        return key.removePrefix(cat.keyPrefix + "/")
    }

    /** 判断键是否属于同步范围。 */
    fun isInScope(key: String): Boolean = Category.of(key) != null

    /**
     * 反斜杠统一成正斜杠，去掉末尾斜杠。两端的路径写法不同，比较前必须先归一。
     */
    private fun normalize(path: String): String =
        path.replace('\\', '/').trimEnd('/')
}
