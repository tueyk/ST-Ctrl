package com.tavern.app.sync

import android.content.Context
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.withContext
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.launch
import org.json.JSONObject
import java.io.File
import java.util.concurrent.atomic.AtomicBoolean

/**
 * 云同步的状态与执行者，独立于页面存在。
 *
 * 2026-12-15 起状态以磁盘上的 sync-rollback/journal.json + progress.json 为准：
 *   - 进程被杀/切页不再丢失未完成动作；进入页面先按 journal 恢复判定
 *     （PAUSED 停在未完成，COMMITTING/ROLLING_BACK 按步骤继续，不靠内存里的 _plan）。
 *   - 有未完成动作或进行中回滚时，禁止新的比对、下载、上传、手动回滚，
 *     界面只给“继续同步/放弃并回滚”（回滚未完成时只给“重试回滚”）。
 *   - 只有用户明确“放弃并回滚”才调用 abort 或应用暂存快照；断线、失败、取消、
 *     进程被杀都只停在未完成（PAUSED），绝不自动回滚。
 *   - journal/progress 文件存在但不可解析或字段非法时进入 [State.Locked] 只读错误态：
 *     只提示，不清 staging/progress，不开始任何新同步/回滚（fail-closed）。
 *
 * 线程：文件读写统一在 Dispatchers.IO；网络在自己内部切 IO；只在回到调用协程的
 * 默认线程（Dispatchers.Default）时更新 StateFlow。
 */
object SyncManager {

    sealed interface State {
        /** 还没做过比对。 */
        data object Idle : State

        /** 正在拉取清单并比对。 */
        data object Checking : State

        /** 比对完成，[message] 是一句话结论；具体结果看 [plan]。 */
        data class Checked(val message: String) : State

        /** 正在传输/准备/提交/回滚。 */
        data class Running(val progress: SyncExecutor.Progress) : State

        /** 这次传完了或明确回滚完成，[message] 是结论。 */
        data class Finished(val message: String) : State

        /** 出错（且磁盘上没有留下未完成动作）。[message] 给人看。 */
        data class Failed(val message: String) : State

        /** 未完成、可继续；或回滚/提交未完成等待重试。 */
        data class Paused(val info: UnfinishedInfo) : State

        /**
         * 同步状态文件（journal/progress）损坏：已锁定为只读错误态。
         * 只允许告知用户，不清理 staging/progress/journal，不开始新同步或回滚。
         */
        data class Locked(val message: String) : State
    }

    data class RollbackPointInfo(
        val available: Boolean = false,
        val snapshotId: String? = null,
        val createdAt: Long? = null,
    )

    data class RollbackPoints(
        val local: RollbackPointInfo = RollbackPointInfo(),
        val cloud: RollbackPointInfo = RollbackPointInfo(),
    )

    /** 磁盘状态判定：不存在、存在且完整、存在但损坏。 */
    private sealed interface DiskState {
        data object Idle : DiskState
        data class Unfinished(val journal: SyncSessionStore.Journal) : DiskState
        data class Corrupt(val message: String) : DiskState
    }

    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)

    /**
     * 同步入口互斥占位：必须在当前线程 compareAndSet 成功后才允许 scope.launch，
     * 协程 finally 释放。避免两次快速点击/页面恢复重叠时启动两个执行器同时写同一 journal。
     */
    private val entryGate = AtomicBoolean(false)

    private val _state = MutableStateFlow<State>(State.Idle)
    val state: StateFlow<State> = _state.asStateFlow()

    private val _plan = MutableStateFlow<SyncPlan?>(null)
    val plan: StateFlow<SyncPlan?> = _plan.asStateFlow()

    private val _firstChoice = MutableStateFlow<SyncUntracked.Side?>(null)
    val firstChoice: StateFlow<SyncUntracked.Side?> = _firstChoice.asStateFlow()

    /** 磁盘上未完成动作的概要；非空即锁定普通同步与手动回滚入口。 */
    private val _unfinished = MutableStateFlow<UnfinishedInfo?>(null)
    val unfinished: StateFlow<UnfinishedInfo?> = _unfinished.asStateFlow()

    /** 本地/云端回滚点信息，供分端入口显示与置灰。 */
    private val _rollbackPoints = MutableStateFlow(RollbackPoints())
    val rollbackPoints: StateFlow<RollbackPoints> = _rollbackPoints.asStateFlow()

    /** 简短操作提示（例如 busy 时点了首次同步方向、正在保存设置），不覆盖正在运行的状态。 */
    private val _notice = MutableStateFlow<String?>(null)
    val notice: StateFlow<String?> = _notice.asStateFlow()

    // 比对时拿到的两端清单：用户逐个决定冲突时要用它重算，不必再拉一遍。
    private var localEntries: List<SyncEntry> = emptyList()
    private var remoteEntries: List<SyncEntry> = emptyList()
    private var decisions: Map<String, SyncUntracked.Side> = emptyMap()
    @Volatile
    private var activeExecutor: SyncExecutor? = null

    /** 传输/比对是否正在进行中。 */
    val isBusy: Boolean
        get() = entryGate.get() || _state.value is State.Checking || _state.value is State.Running

    private fun corruptText(reason: String): String =
        "同步记录已损坏，已锁定为只读错误状态，未改动任何状态数据：$reason"

    /**
     * 进入锁定错误态。只更新内存里的展示状态，绝不清理 staging/progress/journal 或任何文件。
     */
    private fun lockCorrupt(message: String) {
        _notice.value = null
        _unfinished.value = null
        _state.value = State.Locked(message)
    }

    /** 文件读全部在 IO 线程；只有判定结果返回给默认线程。 */
    private suspend fun readDiskState(app: Context): DiskState = withContext(Dispatchers.IO) {
        val sessions = SyncSessionStore(app)
        val jr = sessions.loadJournalResult()
        if (jr is SyncSessionStore.LoadResult.Corrupt) {
            return@withContext DiskState.Corrupt(corruptText(jr.reason))
        }
        val pr = sessions.loadProgressResult()
        if (pr is SyncSessionStore.LoadResult.Corrupt) {
            return@withContext DiskState.Corrupt(corruptText(pr.reason))
        }
        when (jr) {
            SyncSessionStore.LoadResult.Absent -> DiskState.Idle
            is SyncSessionStore.LoadResult.Ok -> DiskState.Unfinished(jr.value)
            is SyncSessionStore.LoadResult.Corrupt -> DiskState.Corrupt(corruptText(jr.reason))
        }
    }

    private fun readUnfinishedBlocking(app: Context): UnfinishedInfo? {
        val sessions = SyncSessionStore(app)
        val journal = when (val r = sessions.loadJournalResult()) {
            is SyncSessionStore.LoadResult.Ok -> r.value
            else -> return null
        }
        val progress = when (val r = sessions.loadProgressResult()) {
            is SyncSessionStore.LoadResult.Ok -> r.value
            else -> null
        }
        val targets = progress?.targets.orEmpty()
        val done = progress?.done.orEmpty()
        val targetKeys = targets.map { it.key }.toSet()
        return UnfinishedInfo(
            action = journal.action,
            phase = journal.phase,
            rollbackKind = journal.rollbackKind,
            startedAt = journal.startedAt,
            snapshotId = journal.snapshotId,
            sessionId = journal.sessionId ?: journal.attemptId,
            doneFiles = done.keys.count { it in targetKeys },
            totalFiles = targets.size,
            doneBytes = done.entries.filter { it.key in targetKeys }.sumOf { it.value.size },
            totalBytes = targets.sumOf { it.desiredSize },
        )
    }

    private suspend fun readUnfinished(app: Context): UnfinishedInfo? =
        withContext(Dispatchers.IO) { readUnfinishedBlocking(app) }

    /**
     * 从基线恢复首次同步的方向。页面第一次进来时调：方向存在基线里，中断后重进不必重新二选一。
     * 基线读取在 IO 线程，结果只写 StateFlow。
     */
    suspend fun restoreDirection(context: Context) {
        if (_firstChoice.value != null) return
        val pending = withContext(Dispatchers.IO) {
            SyncStore(context.applicationContext).load().pendingDirection
        }
        _firstChoice.value = when (pending.lowercase()) {
            SyncUntracked.Side.LOCAL_ONLY.name.lowercase() -> SyncUntracked.Side.LOCAL_ONLY
            SyncUntracked.Side.REMOTE_ONLY.name.lowercase() -> SyncUntracked.Side.REMOTE_ONLY
            else -> null
        }
    }

    /**
     * 首次同步选方向。落盘之后中断重进仍沿这个方向继续。
     *
     * 保存失败回滚内存里的方向并进入 Failed 错误态（不静默）；保存成功后先释放 entryGate
     * 再在主线程回调 onSaved。busy 时不再静默 return，而是通过 [notice] 给出提示。
     */
    fun setFirstChoice(context: Context, side: SyncUntracked.Side, onSaved: (() -> Unit)? = null) {
        if (!entryGate.compareAndSet(false, true)) {
            _notice.value = "正在处理其他同步操作，请稍后再试"
            return
        }
        val app = context.applicationContext
        val previous = _firstChoice.value
        _firstChoice.value = side
        _notice.value = "正在保存首次同步方向…"
        scope.launch {
            var savedOk = false
            var gateReleased = false
            fun releaseGate() {
                if (!gateReleased) {
                    gateReleased = true
                    entryGate.set(false)
                }
            }
            try {
                withContext(Dispatchers.IO) {
                    val store = SyncStore(app)
                    store.saveBaseline(
                        store.load().entries,
                        pendingDirection = side.name.lowercase(),
                    )
                }
                savedOk = true
                _notice.value = null
                // 先释放 gate，再回主线程回调（回调里可能立刻发起新的比对）。
                releaseGate()
                if (onSaved != null) {
                    withContext(Dispatchers.Main) { onSaved.invoke() }
                }
            } catch (ce: CancellationException) {
                if (!savedOk) {
                    _firstChoice.value = previous
                    _notice.value = null
                }
                throw ce
            } catch (e: Exception) {
                if (!savedOk) {
                    _firstChoice.value = previous
                    _notice.value = null
                    _state.value = State.Failed("保存首次同步方向失败：${e.message ?: e.javaClass.simpleName}")
                } else {
                    _state.value = State.Failed("首次同步方向已保存，但后续比对未开始：${e.message ?: e.javaClass.simpleName}")
                }
            } finally {
                releaseGate()
            }
        }
    }

    // ==================== 比对 ====================

    /** 拉清单 + 扫本地 + 比对。存在未完成动作时只做恢复判定，不开始新比对。 */
    fun check(context: Context, libraryDir: String, client: SyncClient) {
        if (!entryGate.compareAndSet(false, true)) {
            _notice.value = "正在处理其他同步操作，请稍后再试"
            return
        }
        val app = context.applicationContext
        scope.launch {
            _notice.value = null
            try {
                when (val disk = readDiskState(app)) {
                    is DiskState.Corrupt -> {
                        lockCorrupt(disk.message)
                        return@launch
                    }
                    is DiskState.Unfinished -> {
                        runRecovery(app, libraryDir, client)
                        return@launch
                    }
                    DiskState.Idle -> {}
                }
                _state.value = State.Checking
                try {
                    val manifest = client.manifest()
                    val remote = manifest.map { SyncEntry(it.key, it.size, it.mtimeUtc, it.sha256) }
                    val local = withContext(Dispatchers.IO) {
                        SyncScanner.scan(app.filesDir.absolutePath, libraryDir, withSha = true).values.toList()
                    }
                    localEntries = local
                    remoteEntries = remote
                    val p = withContext(Dispatchers.IO) {
                        val plan = computePlan(app)
                        reconcileConverged(app, plan.converged)
                        plan
                    }
                    _plan.value = p
                    _state.value = State.Checked(describe(p, app))
                } catch (ce: CancellationException) {
                    throw ce
                } catch (e: Exception) {
                    _state.value = State.Failed("比对失败：${e.message}")
                }
            } finally {
                entryGate.set(false)
            }
        }
    }

    /** 用户对某个冲突选定用哪一端，立刻重算（不联网）。 */
    fun decide(context: Context, key: String, side: SyncUntracked.Side) {
        if (!entryGate.compareAndSet(false, true)) {
            _notice.value = "正在处理其他同步操作，请稍后再试"
            return
        }
        val app = context.applicationContext
        scope.launch {
            try {
                when (val disk = readDiskState(app)) {
                    is DiskState.Corrupt -> {
                        lockCorrupt(disk.message)
                        return@launch
                    }
                    is DiskState.Unfinished -> return@launch
                    DiskState.Idle -> {}
                }
                if (_unfinished.value != null) return@launch
                decisions = decisions + (key to side)
                val p = withContext(Dispatchers.IO) { computePlan(app) }
                _plan.value = p
                _state.value = State.Checked(describe(p, app))
            } finally {
                entryGate.set(false)
            }
        }
    }

    /** 一次决定全部冲突。 */
    fun decideAll(context: Context, side: SyncUntracked.Side) {
        if (!entryGate.compareAndSet(false, true)) {
            _notice.value = "正在处理其他同步操作，请稍后再试"
            return
        }
        val app = context.applicationContext
        scope.launch {
            try {
                when (val disk = readDiskState(app)) {
                    is DiskState.Corrupt -> {
                        lockCorrupt(disk.message)
                        return@launch
                    }
                    is DiskState.Unfinished -> return@launch
                    DiskState.Idle -> {}
                }
                if (_unfinished.value != null) return@launch
                val p0 = _plan.value ?: return@launch
                decisions = decisions + p0.conflicts.associate { it.key to side }
                val p = withContext(Dispatchers.IO) { computePlan(app) }
                _plan.value = p
                _state.value = State.Checked(describe(p, app))
            } finally {
                entryGate.set(false)
            }
        }
    }

    // ==================== 新动作 / 暂停 ====================

    /**
     * 开始传输。调用前必须先 [check]；有冲突或首次方向未定时不能开始。
     * 「仅存于一端」的 untracked 项按设计不删不传，只作提示，不阻止已确定方向的传输
     * （首次同步以云端为准时手机独有的 2 项就是这种）。
     * 计划目标为零时不建 journal/progress、不拍快照、不动基线，只提示“无需同步”。
     */
    fun start(
        context: Context,
        libraryDir: String,
        client: SyncClient,
        direction: SyncExecutor.Direction,
    ) {
        if (!entryGate.compareAndSet(false, true)) {
            _notice.value = "正在处理其他同步操作，请稍后再试"
            return
        }
        val app = context.applicationContext
        scope.launch {
            _notice.value = null
            try {
                when (val disk = readDiskState(app)) {
                    is DiskState.Corrupt -> {
                        lockCorrupt(disk.message)
                        return@launch
                    }
                    is DiskState.Unfinished -> {
                        runRecovery(app, libraryDir, client)
                        return@launch
                    }
                    DiskState.Idle -> {}
                }
                val p = _plan.value ?: return@launch
                if (p.conflicts.isNotEmpty() || p.firstSyncPending) return@launch
                val targets = if (direction == SyncExecutor.Direction.DOWNLOAD) p.toPull else p.toPush
                val deletions = if (p.firstSyncApplied) {
                    p.untracked.filter {
                        if (direction == SyncExecutor.Direction.DOWNLOAD) {
                            it.side == SyncUntracked.Side.LOCAL_ONLY
                        } else {
                            it.side == SyncUntracked.Side.REMOTE_ONLY
                        }
                    }
                } else emptyList()
                if (targets.isEmpty() && deletions.isEmpty()) {
                    _state.value = State.Finished("无需同步")
                    return@launch
                }
                val executor = SyncExecutor(app, libraryDir, client)
                activeExecutor = executor
                _state.value = State.Running(
                    SyncExecutor.Progress(
                        totalFiles = targets.size,
                        totalBytes = targets.sumOf { it.size },
                        uploading = direction == SyncExecutor.Direction.UPLOAD,
                        stage = SyncExecutor.Stage.PREPARING,
                        note = "正在准备回滚点…",
                    )
                )
                _unfinished.value = null
                try {
                    val outcome = executor.startNew(p, direction) { prog ->
                        _state.value = State.Running(prog)
                    }
                    if (!outcome.paused) {
                        _plan.value = null
                        decisions = emptyMap()
                    }
                    applyOutcome(app, outcome, clearPlan = outcome.paused, libraryDir = libraryDir, client = client)
                } catch (ce: CancellationException) {
                    withContext(NonCancellable) { withContextPaused(app) }
                    throw ce
                } catch (e: Exception) {
                    applyFailure(app, libraryDir, client, e)
                } finally {
                    activeExecutor = null
                }
            } finally {
                entryGate.set(false)
            }
        }
    }

    /** 暂停当前传输：等当前文件/重试等待结束，转 PAUSED 可续传；不自动回滚。 */
    fun pause() {
        activeExecutor?.requestPause()
    }

    // ==================== 继续 / 放弃 / 恢复 ====================

    /** 继续同步（或重试未完成的回滚）。已检测到外部变化时 [confirmChanges] 必须为 true。 */
    fun continueSync(
        context: Context,
        libraryDir: String,
        client: SyncClient?,
        confirmChanges: Boolean = false,
    ) {
        if (!entryGate.compareAndSet(false, true)) {
            _notice.value = "正在处理其他同步操作，请稍后再试"
            return
        }
        val app = context.applicationContext
        scope.launch {
            _notice.value = null
            try {
                when (val disk = readDiskState(app)) {
                    is DiskState.Corrupt -> {
                        lockCorrupt(disk.message)
                        return@launch
                    }
                    DiskState.Idle -> {
                        _unfinished.value = null
                        _state.value = State.Idle
                        return@launch
                    }
                    is DiskState.Unfinished -> {}
                }
                val info = readUnfinished(app)
                if (info == null) {
                    _unfinished.value = null
                    _state.value = State.Idle
                    return@launch
                }
                _state.value = State.Running(
                    SyncExecutor.Progress(
                        uploading = info.action == SyncSessionStore.Action.UPLOAD,
                        stage = stageFor(info.phase),
                        note = if (info.isRollback) "正在重试回滚…" else "正在继续同步…",
                    )
                )
                val executor = SyncExecutor(app, libraryDir, client)
                activeExecutor = executor
                try {
                    val outcome = executor.continueAction(confirmChanges) { prog ->
                        _state.value = State.Running(prog)
                    }
                    applyOutcome(app, outcome, clearPlan = true, libraryDir = libraryDir, client = client)
                } catch (ce: CancellationException) {
                    withContext(NonCancellable) { withContextPaused(app) }
                    throw ce
                } catch (e: Exception) {
                    applyFailure(app, libraryDir, client, e)
                } finally {
                    activeExecutor = null
                }
            } finally {
                entryGate.set(false)
            }
        }
    }

    /** 明确放弃当前未完成动作并回滚：下载用暂存快照恢复本地；上传调用云端 abort。 */
    fun abandonAndRollback(context: Context, libraryDir: String, client: SyncClient?) {
        if (!entryGate.compareAndSet(false, true)) {
            _notice.value = "正在处理其他同步操作，请稍后再试"
            return
        }
        val app = context.applicationContext
        scope.launch {
            _notice.value = null
            try {
                when (val disk = readDiskState(app)) {
                    is DiskState.Corrupt -> {
                        lockCorrupt(disk.message)
                        return@launch
                    }
                    DiskState.Idle -> {
                        _unfinished.value = null
                        _state.value = State.Idle
                        return@launch
                    }
                    is DiskState.Unfinished -> {}
                }
                _state.value = State.Running(
                    SyncExecutor.Progress(stage = SyncExecutor.Stage.ROLLING_BACK, note = "正在放弃并回滚…")
                )
                val executor = SyncExecutor(app, libraryDir, client)
                activeExecutor = executor
                try {
                    val outcome = executor.abandonAndRollback { prog ->
                        _state.value = State.Running(prog)
                    }
                    applyOutcome(app, outcome, clearPlan = true, libraryDir = libraryDir, client = client)
                } catch (ce: CancellationException) {
                    withContext(NonCancellable) { withContextPaused(app) }
                    throw ce
                } catch (e: Exception) {
                    applyFailure(app, libraryDir, client, e)
                } finally {
                    activeExecutor = null
                }
            } finally {
                entryGate.set(false)
            }
        }
    }

    /** 手动本地回滚：只恢复本地回滚点，消耗该本地回滚点；云端与云端回滚点不受影响。 */
    fun manualRollbackLocal(
        context: Context,
        libraryDir: String,
        snapshotId: String,
        client: SyncClient? = null,
    ) {
        if (!entryGate.compareAndSet(false, true)) {
            _notice.value = "正在处理其他同步操作，请稍后再试"
            return
        }
        val app = context.applicationContext
        scope.launch {
            _notice.value = null
            try {
                when (val disk = readDiskState(app)) {
                    is DiskState.Corrupt -> {
                        lockCorrupt(disk.message)
                        return@launch
                    }
                    is DiskState.Unfinished -> {
                        runRecovery(app, libraryDir, client)
                        return@launch
                    }
                    DiskState.Idle -> {}
                }
                _state.value = State.Running(
                    SyncExecutor.Progress(stage = SyncExecutor.Stage.ROLLING_BACK, note = "正在回滚本地…")
                )
                val executor = SyncExecutor(app, libraryDir, client)
                activeExecutor = executor
                try {
                    val outcome = executor.manualRollbackLocal(snapshotId) { prog ->
                        _state.value = State.Running(prog)
                    }
                    applyOutcome(app, outcome, clearPlan = true, libraryDir = libraryDir, client = client)
                } catch (ce: CancellationException) {
                    withContext(NonCancellable) { withContextPaused(app) }
                    throw ce
                } catch (e: Exception) {
                    applyFailure(app, libraryDir, client, e)
                } finally {
                    activeExecutor = null
                }
            } finally {
                entryGate.set(false)
            }
        }
    }

    /** 手动云端回滚：恢复云端正式回滚点并消耗它，同时把本地基线写回上传前；本地数据不动。 */
    fun manualRollbackCloud(
        context: Context,
        libraryDir: String,
        client: SyncClient,
        snapshotId: String,
    ) {
        if (!entryGate.compareAndSet(false, true)) {
            _notice.value = "正在处理其他同步操作，请稍后再试"
            return
        }
        val app = context.applicationContext
        scope.launch {
            _notice.value = null
            try {
                when (val disk = readDiskState(app)) {
                    is DiskState.Corrupt -> {
                        lockCorrupt(disk.message)
                        return@launch
                    }
                    is DiskState.Unfinished -> {
                        runRecovery(app, libraryDir, client)
                        return@launch
                    }
                    DiskState.Idle -> {}
                }
                _state.value = State.Running(
                    SyncExecutor.Progress(uploading = true, stage = SyncExecutor.Stage.ROLLING_BACK, note = "正在回滚云端…")
                )
                val executor = SyncExecutor(app, libraryDir, client)
                activeExecutor = executor
                try {
                    val outcome = executor.manualRollbackCloud(snapshotId) { prog ->
                        _state.value = State.Running(prog)
                    }
                    applyOutcome(app, outcome, clearPlan = true, libraryDir = libraryDir, client = client)
                } catch (ce: CancellationException) {
                    withContext(NonCancellable) { withContextPaused(app) }
                    throw ce
                } catch (e: Exception) {
                    applyFailure(app, libraryDir, client, e)
                } finally {
                    activeExecutor = null
                }
            } finally {
                entryGate.set(false)
            }
        }
    }

    /**
     * 进入同步页时调用：读 journal，未完成则按状态机恢复（PAUSED 停在未完成展示，
     * COMMITTING/ROLLING_BACK 按步骤继续）；并刷新本地/云端回滚点信息。
     * 状态文件损坏时进入锁定错误态，不清理任何文件。
     */
    fun recoverOnEntry(context: Context, libraryDir: String, client: SyncClient?) {
        if (!entryGate.compareAndSet(false, true)) {
            _notice.value = "正在处理其他同步操作，请稍后再试"
            return
        }
        val app = context.applicationContext
        scope.launch {
            try {
                when (val disk = readDiskState(app)) {
                    is DiskState.Corrupt -> {
                        lockCorrupt(disk.message)
                        return@launch
                    }
                    is DiskState.Unfinished -> runRecovery(app, libraryDir, client)
                    DiskState.Idle -> {
                        _unfinished.value = null
                        if (_state.value is State.Paused || _state.value is State.Running || _state.value is State.Locked) {
                            _state.value = State.Idle
                        }
                        refreshPointsInternal(app, client)
                    }
                }
            } finally {
                entryGate.set(false)
            }
        }
    }

    /** 仅刷新本地/云端回滚点信息（云端可用性需要向服务端核对 retained）。 */
    fun refreshRollbackPoints(context: Context, client: SyncClient?) {
        val app = context.applicationContext
        scope.launch {
            try {
                refreshPointsInternal(app, client)
            } catch (ce: CancellationException) {
                throw ce
            } catch (_: Exception) {
                // 刷新失败不影响主状态。
            }
        }
    }

    private suspend fun runRecovery(app: Context, libraryDir: String, client: SyncClient?) {
        val disk = readDiskState(app)
        if (disk is DiskState.Corrupt) {
            lockCorrupt(disk.message)
            return
        }
        if (disk !is DiskState.Unfinished) {
            _unfinished.value = null
            refreshPointsInternal(app, client)
            return
        }
        val journal = disk.journal
        val info0 = readUnfinished(app)
        _state.value = State.Running(
            SyncExecutor.Progress(
                uploading = journal.action == SyncSessionStore.Action.UPLOAD,
                stage = stageFor(journal.phase),
                note = phaseNote(journal),
                totalFiles = info0?.totalFiles ?: 0,
                doneFiles = info0?.doneFiles ?: 0,
                totalBytes = info0?.totalBytes ?: 0L,
                doneBytes = info0?.doneBytes ?: 0L,
            )
        )
        val executor = SyncExecutor(app, libraryDir, client)
        activeExecutor = executor
        try {
            val outcome = executor.recoverOnEntry { prog ->
                _state.value = State.Running(prog)
            }
            if (outcome.message.isBlank() && !outcome.paused && outcome.error == null) {
                val info = readUnfinished(app)
                if (info != null) {
                    _state.value = State.Paused(info)
                    _unfinished.value = info
                } else {
                    _state.value = State.Idle
                    _unfinished.value = null
                }
            } else {
                applyOutcome(app, outcome, clearPlan = true, libraryDir = libraryDir, client = client)
            }
        } catch (ce: CancellationException) {
            withContext(NonCancellable) { withContextPaused(app) }
            throw ce
        } catch (e: Exception) {
            applyFailure(app, libraryDir, client, e)
        } finally {
            activeExecutor = null
        }
    }

    // ==================== 内部 ====================

    private suspend fun applyOutcome(
        app: Context,
        outcome: SyncExecutor.Outcome,
        clearPlan: Boolean,
        libraryDir: String,
        client: SyncClient?,
    ) {
        when (val disk = readDiskState(app)) {
            is DiskState.Corrupt -> {
                lockCorrupt(disk.message)
                if (clearPlan) {
                    _plan.value = null
                    decisions = emptyMap()
                }
                return
            }
            else -> {}
        }
        _notice.value = null
        if (outcome.paused) {
            val info = outcome.info ?: readUnfinished(app)
            if (info != null) {
                _state.value = State.Paused(info)
                _unfinished.value = info
            } else {
                _state.value = State.Failed(outcome.message.ifBlank { "同步未完成" })
                _unfinished.value = null
            }
        } else if (outcome.error != null) {
            val info = readUnfinished(app)
            if (info != null) {
                val merged = info.copy(error = info.error ?: outcome.error)
                _state.value = State.Paused(merged)
                _unfinished.value = merged
            } else {
                _state.value = State.Failed(outcome.error)
                _unfinished.value = null
            }
        } else {
            _state.value = if (outcome.message.isNotBlank()) State.Finished(outcome.message) else State.Idle
            val info = readUnfinished(app)
            _unfinished.value = info
            if (info != null) _state.value = State.Paused(info)
        }
        if (clearPlan) {
            _plan.value = null
            decisions = emptyMap()
        }
        scope.launch {
            try {
                refreshPointsInternal(app, client)
            } catch (ce: CancellationException) {
                throw ce
            } catch (_: Exception) {
                // 刷新失败不影响主状态。
            }
        }
    }

    private suspend fun applyFailure(app: Context, libraryDir: String, client: SyncClient?, e: Exception) {
        when (val disk = readDiskState(app)) {
            is DiskState.Corrupt -> {
                lockCorrupt(disk.message)
                return
            }
            else -> {}
        }
        _notice.value = null
        val info = readUnfinished(app)
        if (info != null) {
            val merged = info.copy(error = info.error ?: e.message ?: "同步异常")
            _state.value = State.Paused(merged)
            _unfinished.value = merged
        } else {
            _state.value = State.Failed("同步失败：${e.message ?: e.javaClass.simpleName}")
            _unfinished.value = null
        }
        try {
            refreshPointsInternal(app, client)
        } catch (ce: CancellationException) {
            throw ce
        } catch (_: Exception) {
            // 刷新失败不影响主状态。
        }
    }

    private suspend fun withContextPaused(app: Context) {
        when (val disk = readDiskState(app)) {
            is DiskState.Corrupt -> {
                lockCorrupt(disk.message)
                return
            }
            else -> {}
        }
        _notice.value = null
        val info = readUnfinished(app)
        if (info != null) {
            _state.value = State.Paused(info)
            _unfinished.value = info
        } else {
            _state.value = State.Failed("同步被中断，请重新比对")
            _unfinished.value = null
        }
    }

    private suspend fun refreshPointsInternal(app: Context, client: SyncClient?) {
        val read = withContext(Dispatchers.IO) {
            val sessions = SyncSessionStore(app)
            val local = localPointInfoBlocking(sessions)
            val retained = sessions.loadCloudRetained()
            val sid = if (retained != null) retained.optString("snapshotId").ifBlank { null } else null
            val localTime = if (retained != null) {
                retained.optLong("createdAt", 0L).takeIf { it > 0L }
            } else {
                null
            }
            Triple(local, sid, localTime)
        }
        val local = read.first
        val sid = read.second
        val localTime = read.third
        var cloud = RollbackPointInfo()
        if (sid != null && client != null) {
            val st = try {
                client.status(null)
            } catch (ce: CancellationException) {
                throw ce
            } catch (_: Exception) {
                null
            }
            if (st != null) {
                val noSession = st.session == null || st.session.sessionId == null
                val idle = st.phase.equals("IDLE", ignoreCase = true) && noSession
                val serverRetained = st.retained
                if (idle && serverRetained != null && serverRetained.snapshotId == sid) {
                    cloud = RollbackPointInfo(true, sid, serverRetained.createdAt ?: localTime)
                }
            }
        }
        _rollbackPoints.value = RollbackPoints(local = local, cloud = cloud)
    }

    private fun localPointInfoBlocking(sessions: SyncSessionStore): RollbackPointInfo {
        val id = sessions.phoneCurrent() ?: return RollbackPointInfo()
        val gen = sessions.phoneGeneration(id)
        val metaFile = File(gen, "meta.json")
        if (!File(gen, "snapshot.zip").isFile ||
            !File(gen, "manifest.json").isFile ||
            !File(gen, "action-baseline.json").isFile ||
            !metaFile.isFile
        ) {
            return RollbackPointInfo()
        }
        val meta = try {
            JSONObject(metaFile.readText())
        } catch (_: Exception) {
            return RollbackPointInfo()
        }
        val metaId = meta.optString("snapshotId")
        if (metaId.isNotBlank() && metaId != id) return RollbackPointInfo()
        return RollbackPointInfo(
            available = true,
            snapshotId = id,
            createdAt = meta.optLong("createdAt", 0L).takeIf { it > 0L },
        )
    }

    private fun stageFor(phase: SyncSessionStore.Phase): SyncExecutor.Stage = when (phase) {
        SyncSessionStore.Phase.PREPARING -> SyncExecutor.Stage.PREPARING
        SyncSessionStore.Phase.COMMITTING -> SyncExecutor.Stage.COMMITTING
        SyncSessionStore.Phase.ROLLING_BACK -> SyncExecutor.Stage.ROLLING_BACK
        else -> SyncExecutor.Stage.TRANSFERRING
    }

    private fun phaseNote(journal: SyncSessionStore.Journal): String = when {
        journal.phase == SyncSessionStore.Phase.PREPARING -> "正在准备回滚点…"
        journal.phase == SyncSessionStore.Phase.COMMITTING -> "正在提交同步结果…"
        journal.phase == SyncSessionStore.Phase.ROLLING_BACK -> "正在恢复快照…"
        journal.phase == SyncSessionStore.Phase.PAUSED -> "正在继续同步…"
        else -> "正在恢复同步…"
    }

    /** 清掉当前一轮的状态（用户主动重新开始）；有未完成动作或处于损坏锁定态时保留。 */
    fun reset() {
        if (isBusy) return
        if (_state.value is State.Locked) return
        _plan.value = null
        decisions = emptyMap()
        if (_unfinished.value == null) _state.value = State.Idle
    }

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

    /**
     * 两端内容已完全一致、只是本地基线落后时，把共同内容补回基线（不动任何数据文件）。
     * 保留原 lastSyncedUtc/lastDirection/标志位；只补条目，避免下次再把同一收敛状态判成冲突。
     */
    private fun reconcileConverged(app: Context, converged: List<SyncEntry>) {
        if (converged.isEmpty()) return
        val store = SyncStore(app)
        val current = store.load()
        val merged = LinkedHashMap(current.entries)
        for (entry in converged) merged[entry.key] = entry
        store.saveBaseline(
            entries = merged,
            direction = current.lastDirection,
            initialSyncDone = current.initialSyncDone,
            pendingDirection = current.pendingDirection,
            lastSyncedUtc = current.lastSyncedUtc.takeIf { it > 0L },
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
}
