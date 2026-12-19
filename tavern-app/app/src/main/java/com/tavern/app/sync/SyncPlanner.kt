package com.tavern.app.sync

/**
 * 同步清单里的一条：一个文件的相对路径、大小、修改时间、内容哈希。
 *
 * 路径一律用「逻辑键」，不是任一端磁盘上的绝对路径。两端目录结构不同
 * （VPS 上扩展在 `extensions/<名>`，App 里在 `third-party/<名>`），所以键由
 * [SyncPaths] 在两端各自映射。
 *
 * mtime 统一用 UTC 毫秒。宿主机与容器时区不同，直接比本地时间会误判。
 */
data class SyncEntry(
    val key: String,
    val size: Long,
    val mtimeUtc: Long,
    /** 只在两边 size 与 mtime 都对不上时才需要计算；为空表示「没算」。 */
    val sha256: String? = null,
) {
    companion object {
        /**
         * 两端时钟不可能完全一致，判「同一版本」时允许这一秒级的差。
         * 与设计文档第四节一致。
         */
        const val MTIME_TOLERANCE_MS = 1000L
    }
}

/**
 * 一次同步的比对结果。
 *
 * 四个列表互斥，合起来是这次要动或要问的全部内容。除 [conflicts] 外都可以直接执行；
 * 有冲突时调用方必须停下来问人，不得自行取舍（见《项目规约》第八节数据红线）。
 */
data class SyncPlan(
    /** 对端更新，需要拉到本地。 */
    val toPull: List<SyncEntry> = emptyList(),
    /** 本地更新，需要推到对端。 */
    val toPush: List<SyncEntry> = emptyList(),
    /** 两端都改过，停下来问人。 */
    val conflicts: List<SyncConflict> = emptyList(),
    /**
     * 两端内容完全一致、但都偏离旧基线的条目（例如回滚后基线过期）。
     * 它们不是冲突：调用方只需把两端共同的新状态补回基线，不需要传文件。
     */
    val converged: List<SyncEntry> = emptyList(),
    /** 一边存在、另一边没有，且基线里也没记录过。 */
    val untracked: List<SyncUntracked> = emptyList(),
    /** 双端都未变，跳过。数量用来给用户一个「没什么可做」的直观数字。 */
    val unchanged: Int = 0,
    /**
     * 首次同步还没选方向。界面据此显示二选一，而不是列出上千个文件。
     * 2026-12-14 加：原来首次同步把每个文件都列成待确认，真机上 1340 条，没法用。
     */
    val firstSyncPending: Boolean = false,
    val firstSyncLocalCount: Int = 0,
    val firstSyncRemoteCount: Int = 0,
    val firstSyncCommonCount: Int = 0,
    /**
     * 这份计划是「首次同步选完方向」算出来的，不是日常比对。
     *
     * 2026-12-14 加：两者看着都是一堆 toPull/toPush，但含义完全不同——
     * 首次是「按你选的方向整体覆盖」，日常是「谁改过传谁」。
     * 界面文案必须分开，否则用户会以为 1338 个是「比手机新」。
     */
    val firstSyncApplied: Boolean = false,
) {
    val hasWork: Boolean get() = toPull.isNotEmpty() || toPush.isNotEmpty()
    val mustAskUser: Boolean get() = conflicts.isNotEmpty() || untracked.isNotEmpty() || firstSyncPending
}

/** 两端都改过的同一个键。 */
data class SyncConflict(
    val key: String,
    val local: SyncEntry,
    val remote: SyncEntry,
    val baseline: SyncEntry,
) {
    /** 两边改动的时间先后，只给人看，不用于自动取舍。 */
    val localIsNewer: Boolean get() = local.mtimeUtc > remote.mtimeUtc
}

/** 一边有、另一边没有，且基线里没有记录的情况。 */
data class SyncUntracked(
    val key: String,
    val side: Side,
    val entry: SyncEntry,
) {
    enum class Side { LOCAL_ONLY, REMOTE_ONLY }
}

/**
 * 同步比对器。**纯逻辑：不碰文件、不碰网络、不碰 Android API。**
 *
 * 这样它能用普通 JVM 单元测试跑，不需要真机。冲突判定是整个同步的核心，
 * 判错一次就是丢楼层或丢改动，所以把它单独拎出来先钉死。
 *
 * 判定规则（设计文档第四节）：
 * | 本地 | 对端 | 结果 |
 * |---|---|---|
 * | 未变 | 未变 | 跳过 |
 * | 未变 | 已变 | 拉到本地 |
 * | 已变 | 未变 | 推到对端 |
 * | 已变 | 已变 | 冲突，问人 |
 * | 新增 | 无 | 未跟踪，问人（不自动删也不自动建） |
 * | 被删 | 有 | 未跟踪，问人 |
 *
 * 「未变」一律以基线为准：基线里没有的条目，改没改过无从判断，
 * 因此不进入 toPull / toPush，只进 untracked 等用户决定。
 */
object SyncPlanner {

    /**
     * @param baseline 上一次成功同步后记下的清单，键 → 条目。
     * @param local    本次本地扫描结果。
     * @param remote   本次对端扫描结果。
     * @param firstSyncChoice 首次同步时用户选的「以哪端为准」。null 表示还没选。
     * @param initialSyncDone 首次全量同步是否已完成。
     * @param conflictResolutions 用户对冲突逐个做的决定：键 → 用哪一端。
     *        2026-12-14 加：原来冲突只列出来、没有处理入口，撞上就卡住。
     *        有决定的不再进 conflicts，直接按决定落到 toPull / toPush。
     *        没决定的仍然留在 conflicts 里，执行器会拒绝执行。
     *
     * 2026-12-14 改：原来用「基线是否为空」判断首次同步，断点续传一落地就失效了——
     * 首次同步每批成功都会写基线，中断后基线非空，剩下的文件会被当成
     * 「仅存在于一端」拦下来，永远传不完。现在改用显式标志，由 [SyncStore] 记录。
     * 默认值仍按基线推断，保持原有调用方的行为不变。
     */
    fun plan(
        baseline: Map<String, SyncEntry>,
        local: List<SyncEntry>,
        remote: List<SyncEntry>,
        firstSyncChoice: SyncUntracked.Side? = null,
        initialSyncDone: Boolean = baseline.isNotEmpty(),
        conflictResolutions: Map<String, SyncUntracked.Side> = emptyMap(),
    ): SyncPlan {
        val localMap = local.associateBy { it.key }
        val remoteMap = remote.associateBy { it.key }

        // 2026-12-14 改：首次同步不再把上千个文件逐条列为「待确认」。
        //
        // 原来的做法在真机上撞了墙：基线为空时，任何文件都「不知道改没改过」，
        // 于是 1340 个文件全要人逐条确认——那不是保守，是没法用。
        //
        // 首次同步的真实语义是「以某一端为准建立基线」，所以改成一次二选一：
        // 选定后，按选择方向算出单向拷贝计划，不再产生 untracked。
        if (!initialSyncDone) {
            return planFirstSync(localMap, remoteMap, firstSyncChoice)
        }

        val toPull = mutableListOf<SyncEntry>()
        val toPush = mutableListOf<SyncEntry>()
        val conflicts = mutableListOf<SyncConflict>()
        val converged = mutableListOf<SyncEntry>()
        val untracked = mutableListOf<SyncUntracked>()
        var unchanged = 0

        // 先看基线里的键，判断谁改过。
        for (key in baseline.keys) {
            val base = baseline.getValue(key)
            val loc = localMap[key]
            val rem = remoteMap[key]

            // 两边都没了：正常删除，清掉基线即可，不需要动文件。
            if (loc == null && rem == null) continue

            // 一边没了：不自动传播删除（设计里刻意保守，人误删的概率更高）。
            if (loc == null) {
                untracked += SyncUntracked(key, SyncUntracked.Side.REMOTE_ONLY, rem!!)
                continue
            }
            if (rem == null) {
                untracked += SyncUntracked(key, SyncUntracked.Side.LOCAL_ONLY, loc)
                continue
            }

            val localChanged = differs(loc, base)
            val remoteChanged = differs(rem, base)

            when {
                !localChanged && !remoteChanged -> unchanged++
                !localChanged && remoteChanged -> toPull += rem
                localChanged && !remoteChanged -> toPush += loc
                sameContent(loc, rem) -> converged += rem
                else -> {
                    // 2026-12-14：冲突有用户决定时按决定走，没决定才留给界面问人。
                    when (conflictResolutions[key]) {
                        SyncUntracked.Side.REMOTE_ONLY -> toPull += rem
                        SyncUntracked.Side.LOCAL_ONLY -> toPush += loc
                        null -> conflicts += SyncConflict(key, loc, rem, base)
                    }
                }
            }
        }

        // 基线里没有的键：正常同步阶段新出现的文件，一律问人。
        // （首次同步已在开头分流，走不到这里。）
        for (key in localMap.keys - baseline.keys) {
            untracked += SyncUntracked(key, SyncUntracked.Side.LOCAL_ONLY, localMap.getValue(key))
        }
        for (key in remoteMap.keys - baseline.keys - localMap.keys) {
            untracked += SyncUntracked(key, SyncUntracked.Side.REMOTE_ONLY, remoteMap.getValue(key))
        }

        return SyncPlan(
            toPull = toPull.sortedBy { it.key },
            toPush = toPush.sortedBy { it.key },
            conflicts = conflicts.sortedBy { it.key },
            converged = converged.sortedBy { it.key },
            untracked = untracked.sortedBy { it.key },
            unchanged = unchanged,
        )
    }

    /** 两端都有哈希且内容完全相同；缺哈希时不能凭大小或时间认作已一致。 */
    fun sameContent(a: SyncEntry, b: SyncEntry): Boolean =
        a.size == b.size &&
            a.sha256 != null &&
            b.sha256 != null &&
            a.sha256.equals(b.sha256, ignoreCase = true)

    /**
     * 首次同步的计划。
     *
     * 用户还没选方向时，返回一个只带统计、不做任何动作的计划——
     * 界面据此显示「请先选以哪端为准」，而不是列出上千个文件。
     *
     * 选了之后：
     *   · 以 VPS 为准 → 对端有、本地没有的，全部拉下来；本地独有且对端没有的，
     *     列为「对端没有」，由界面提示（不自动删，删除永远要人点头）
     *   · 以手机为准 → 本地有、对端没有的，全部推上去；对端独有同理
     *   · 两边都有的键：按选择方向覆盖那一端
     */
    private fun planFirstSync(
        localMap: Map<String, SyncEntry>,
        remoteMap: Map<String, SyncEntry>,
        choice: SyncUntracked.Side?,
    ): SyncPlan {
        val allKeys = (localMap.keys + remoteMap.keys).sorted()

        // 还没选：只报数量，不动任何文件。
        if (choice == null) {
            return SyncPlan(
                firstSyncPending = true,
                firstSyncLocalCount = localMap.size,
                firstSyncRemoteCount = remoteMap.size,
                firstSyncCommonCount = localMap.keys.intersect(remoteMap.keys).size,
            )
        }

        val toPull = mutableListOf<SyncEntry>()
        val toPush = mutableListOf<SyncEntry>()
        val untracked = mutableListOf<SyncUntracked>()

        for (key in allKeys) {
            val loc = localMap[key]
            val rem = remoteMap[key]
            when {
                loc != null && rem != null -> {
                    // 2026-12-14 修：两端内容已经一致就跳过。
                    //
                    // 断点续传要靠这条：中断后重跑，已传完的文件在两端已经一样，
                    // 若还按「两边都有就覆盖」传一遍，续传等于没做。
                    // 内容不同时才按用户选的方向覆盖——首次同步没有「谁更新」的信息，
                    // 按选择来就是用户的意图。
                    if (!differs(loc, rem)) continue
                    if (choice == SyncUntracked.Side.REMOTE_ONLY) toPull += rem else toPush += loc
                }
                rem != null -> {
                    // 只在 VPS 上有
                    if (choice == SyncUntracked.Side.REMOTE_ONLY) {
                        toPull += rem
                    } else {
                        // 以手机为准时，这些文件在手机上不存在，不自动删——
                        // 删东西必须人点头，列为待确认。
                        untracked += SyncUntracked(key, SyncUntracked.Side.REMOTE_ONLY, rem)
                    }
                }
                loc != null -> {
                    // 只在手机上有
                    if (choice == SyncUntracked.Side.LOCAL_ONLY) {
                        toPush += loc
                    } else {
                        untracked += SyncUntracked(key, SyncUntracked.Side.LOCAL_ONLY, loc)
                    }
                }
            }
        }

        return SyncPlan(
            toPull = toPull,
            toPush = toPush,
            untracked = untracked,
            firstSyncPending = false,
            firstSyncLocalCount = localMap.size,
            firstSyncRemoteCount = remoteMap.size,
            firstSyncCommonCount = localMap.keys.intersect(remoteMap.keys).size,
            firstSyncApplied = true,
        )
    }

    /**
     * 两条记录是否代表不同版本。
     *
     * 2026-12-14 改口径：**有哈希时只看大小和哈希，不看修改时间**。
     *
     * 原来先比 mtime，容差 1 秒。但两端文件是在各自机器上落盘的，mtime 天然不同
     * （手机刚下完是现在，云端那份是几天前改的），于是刚同步完的文件每轮都被判成
     * 「远端有更新」，同步永远收敛不了、每次重传 439 MB。
     *
     * 现在：大小不同立刻判不同；两边都有 sha256 就按内容比，mtime 完全不参与；
     * 缺哈希时（清单没带或旧数据）才退回 mtime 容差，容差仍是 1 秒，理由是
     * VPS 宿主机与容器时区不同、落盘时间会被粗化到秒。
     */
    fun differs(a: SyncEntry, b: SyncEntry): Boolean {
        if (a.size != b.size) return true
        if (a.sha256 != null && b.sha256 != null) {
            return !a.sha256.equals(b.sha256, ignoreCase = true)
        }
        return kotlin.math.abs(a.mtimeUtc - b.mtimeUtc) > SyncEntry.MTIME_TOLERANCE_MS
    }
}
