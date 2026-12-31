package com.tavern.app.sync

import android.content.Context
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.launch

/**
 * 云同步的状态与执行者，独立于页面存在。
 *
 * 2026-12-14 加：原来比对和传输都跑在页面自己的 `rememberCoroutineScope` 上，
 * 用户切到别的页签，Composition 被销毁 → 协程取消 → 进度清零、请求中断，
 * 过一会显示「同步失败」。同步本来要跑几分钟，用户不可能一直盯着这一页。
 *
 * 现在：
 *   · 任务跑在进程级作用域，页面只是观察者
 *   · 进度、比对结果、待确认的冲突都存在这里，切页再回来原样还在
 *   · 取消只发生在主动放弃时（[reset]），页面销毁不会中断传输
 *
 * 注意：这里保存的是**进程内**状态。进程被系统杀掉，同步就没了——
 * 想扛住这一层要用前台服务，另开一项，不在本次范围。
 *
 * 线程：所有写入都在 StateFlow 上，任意线程安全；界面用 collectAsState 订阅。
 */
object SyncManager {

    sealed interface State {
        /** 还没做过比对。 */
        data object Idle : State

        /** 正在拉取清单并比对。 */
        data object Checking : State

        /** 比对完成，[message] 是一句话结论；具体结果看 [plan]。 */
        data class Checked(val message: String) : State

        /** 正在传输。 */
        data class Running(val progress: SyncExecutor.Progress) : State

        /** 这次传完了，[message] 含成功与失败数量。 */
        data class Finished(val message: String) : State

        /** 出错。[message] 给人看。 */
        data class Failed(val message: String) : State
    }

    /**
     * 进程级作用域。用 SupervisorJob：一次失败不影响后续任务。
     * 不用 GlobalScope，是为了能显式取消与测试。
     */
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)

    private val _state = MutableStateFlow<State>(State.Idle)
    val state: StateFlow<State> = _state.asStateFlow()

    private val _plan = MutableStateFlow<SyncPlan?>(null)
    val plan: StateFlow<SyncPlan?> = _plan.asStateFlow()

    private val _firstChoice = MutableStateFlow<SyncUntracked.Side?>(null)
    val firstChoice: StateFlow<SyncUntracked.Side?> = _firstChoice.asStateFlow()

    // 比对时拿到的两端清单：用户逐个决定冲突时要用它重算，不必再拉一遍。
    private var localEntries: List<SyncEntry> = emptyList()
    private var remoteEntries: List<SyncEntry> = emptyList()
    private var decisions: Map<String, SyncUntracked.Side> = emptyMap()

    /** 传输是否进行中。界面据此禁用动作按钮。 */
    val isBusy: Boolean get() = _state.value is State.Checking || _state.value is State.Running

    /**
     * 从基线恢复首次同步的方向。
     *
     * 页面第一次进来时调：方向存在基线里，中断后重进不必重新二选一。
     */
    fun restoreDirection(context: Context) {
        if (_firstChoice.value != null) return
        _firstChoice.value = when (SyncStore(context).load().pendingDirection) {
            SyncUntracked.Side.LOCAL_ONLY.name.lowercase() -> SyncUntracked.Side.LOCAL_ONLY
            SyncUntracked.Side.REMOTE_ONLY.name.lowercase() -> SyncUntracked.Side.REMOTE_ONLY
            else -> null
        }
    }

    /** 首次同步选方向。落盘之后中断重进仍沿这个方向继续。 */
    fun setFirstChoice(context: Context, side: SyncUntracked.Side) {
        _firstChoice.value = side
        val store = SyncStore(context)
        store.saveBaseline(
            store.load().entries,
            pendingDirection = side.name.lowercase(),
        )
    }

    /** 拉清单 + 扫本地 + 比对。 */
    fun check(context: Context, libraryDir: String, client: SyncClient) {
        if (isBusy) return
        val app = context.applicationContext
        scope.launch {
            _state.value = State.Checking
            try {
                val manifest = client.manifest()
                val remote = manifest.map { SyncEntry(it.key, it.size, it.mtimeUtc, it.sha256) }
                // 2026-12-14：本地也要带哈希。清单带哈希之后只按内容判等，
                // 这笔计算按 size+mtime 缓存，文件没动就不重算。
                localEntries = SyncScanner.scan(app.filesDir.absolutePath, libraryDir, withSha = true)
                    .values.toList()
                remoteEntries = remote
                _plan.value = computePlan(app)
                _state.value = State.Checked(describe(_plan.value, app))
            } catch (ce: CancellationException) {
                throw ce
            } catch (e: Exception) {
                _state.value = State.Failed("比对失败：${e.message}")
            }
        }
    }

    /** 用户对某个冲突选定用哪一端，立刻重算（不联网）。 */
    fun decide(context: Context, key: String, side: SyncUntracked.Side) {
        decisions = decisions + (key to side)
        _plan.value = computePlan(context.applicationContext)
        _state.value = State.Checked(describe(_plan.value, context.applicationContext))
    }

    /** 一次决定全部冲突。 */
    fun decideAll(context: Context, side: SyncUntracked.Side) {
        val p = _plan.value ?: return
        decisions = decisions + p.conflicts.associate { it.key to side }
        _plan.value = computePlan(context.applicationContext)
        _state.value = State.Checked(describe(_plan.value, context.applicationContext))
    }

    /**
     * 开始传输。
     *
     * 调用前必须先 [check]，且 [SyncPlan.mustAskUser] 为 false（冲突都决定了）。
     */
    fun start(
        context: Context,
        libraryDir: String,
        client: SyncClient,
        direction: SyncExecutor.Direction,
    ) {
        if (isBusy) return
        val p = _plan.value ?: return
        val app = context.applicationContext
        scope.launch {
            _state.value = State.Running(SyncExecutor.Progress())
            try {
                val executor = SyncExecutor(app, libraryDir, client)
                val baseline = SyncStore(app).load()
                val outcome = executor.execute(
                    plan = p,
                    currentBaseline = baseline.entries,
                    direction = direction,
                    isInitialSync = p.firstSyncApplied,
                ) { prog ->
                    _state.value = State.Running(prog)
                }
                _state.value = State.Finished(summarize(outcome, direction))
                // 这一轮结束：计划与逐项决定都清掉，下一步重新比对。
                _plan.value = null
                decisions = emptyMap()
            } catch (ce: CancellationException) {
                // 主动放弃才取消；页面销毁不再走这里（任务不在页面作用域）
                _state.value = State.Idle
                throw ce
            } catch (e: Exception) {
                _state.value = State.Failed("同步失败：${e.message}")
            }
        }
    }

    /** 清掉当前一轮的状态（用户主动重新开始）。 */
    fun reset() {
        if (isBusy) return
        _plan.value = null
        decisions = emptyMap()
        _state.value = State.Idle
    }

    // ---------- 内部 ----------

    private fun computePlan(context: Context): SyncPlan {
        val baseline = SyncStore(context).load()
        return SyncPlanner.plan(
            baseline = baseline.entries,
            local = localEntries,
            remote = remoteEntries,
            firstSyncChoice = _firstChoice.value,
            initialSyncDone = baseline.initialSyncDone,
            conflictResolutions = decisions,
        )
    }

    private fun describe(p: SyncPlan?, context: Context): String = when {
        p == null -> "还没有比对"
        p.firstSyncPending -> "首次同步，请先选择以哪一端为准"
        p.conflicts.isNotEmpty() -> "有 ${p.conflicts.size} 个文件两端都改过，需要你决定"
        p.firstSyncApplied && p.hasWork -> "已完成比对，可开始同步"
        !p.hasWork && p.untracked.isEmpty() -> "两端数据一致，没有需要传输的文件"
        else -> "已完成比对"
    }

    private fun summarize(outcome: SyncExecutor.Outcome, direction: SyncExecutor.Direction): String =
        buildString {
            append(
                when (direction) {
                    SyncExecutor.Direction.DOWNLOAD -> "已从云端获取 ${outcome.downloaded} 个文件"
                    SyncExecutor.Direction.UPLOAD -> "已上传 ${outcome.uploaded} 个文件"
                }
            )
            if (outcome.failed.isNotEmpty()) {
                append("，${outcome.failed.size} 个失败")
            }
            if (outcome.baselineUpdated) {
                append("。已完成的进度已记录，重试时不会重传")
            }
        }
}
