package com.tavern.app.console.pages

import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.verticalScroll
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.LinearProgressIndicator
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.rememberCoroutineScope
import androidx.compose.runtime.setValue
import androidx.compose.ui.Modifier
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.unit.dp
import androidx.lifecycle.compose.collectAsStateWithLifecycle
import com.tavern.app.console.components.DialogConfirmButton
import com.tavern.app.console.components.DialogDismissButton
import com.tavern.app.console.components.PageTopBar
import com.tavern.app.console.components.SoftActionButton
import com.tavern.app.console.components.appTextFieldColors
import com.tavern.app.console.theme.AppCardShape
import com.tavern.app.console.theme.AppPanelShape
import com.tavern.app.console.theme.AppSpacing
import com.tavern.app.console.theme.LocalAppColors
import com.tavern.app.sync.SyncExecutor
import com.tavern.app.sync.SyncManager
import com.tavern.app.sync.SyncNaming
import com.tavern.app.sync.SyncSessionStore
import com.tavern.app.sync.SyncSettings
import com.tavern.app.sync.SyncUntracked
import com.tavern.app.sync.UnfinishedInfo
import com.tavern.app.util.FormatUtils
import kotlinx.coroutines.launch

/**
 * 云同步。
 *
 * 界面措辞与代码指称不一致，规矩见 [com.tavern.app.sync.SyncGlossary]：
 * 用户只看“云端 / 本地”，代码里仍写 VPS 与手机。
 *
 * 2026-12-15：加入未完成面板（继续同步/放弃并回滚）、本地/云端分端回滚入口、
 * 快照准备/重试/暂停/提交/回滚状态展示与二次确认文案。任务与持久化状态都在
 * [SyncManager] 与 sync-rollback 目录里，页面只是观察者；切页/重启后从 journal 恢复。
 */
@Composable
fun SyncScreen(
    onBack: () -> Unit,
    libraryDir: String,
) {
    val ctx = LocalContext.current
    val app = ctx.applicationContext
    val scope = rememberCoroutineScope()
    val settings = remember { SyncSettings(ctx) }

    val state by SyncManager.state.collectAsStateWithLifecycle()
    val plan by SyncManager.plan.collectAsStateWithLifecycle()
    val firstChoice by SyncManager.firstChoice.collectAsStateWithLifecycle()
    val unfinished by SyncManager.unfinished.collectAsStateWithLifecycle()
    val rollbackPoints by SyncManager.rollbackPoints.collectAsStateWithLifecycle()
    val notice by SyncManager.notice.collectAsStateWithLifecycle()

    var configured by remember { mutableStateOf(settings.isConfigured) }
    var showConnect by remember { mutableStateOf(!settings.isConfigured) }
    var testing by remember { mutableStateOf(false) }
    var testLine by remember { mutableStateOf("") }
    var confirmTarget by remember { mutableStateOf<SyncExecutor.Direction?>(null) }
    var confirmAbandon by remember { mutableStateOf(false) }
    var confirmLocalRollback by remember { mutableStateOf(false) }
    var confirmCloudRollback by remember { mutableStateOf(false) }
    var confirmChanges by remember { mutableStateOf(false) }
    var pauseAsked by remember { mutableStateOf(false) }

    val accent = LocalAppColors.current.action
    val muted = MaterialTheme.colorScheme.onSurfaceVariant
    val danger = LocalAppColors.current.error

    val busy = state is SyncManager.State.Checking || state is SyncManager.State.Running
    val running = state is SyncManager.State.Running
    val progress = (state as? SyncManager.State.Running)?.progress
    val locked = busy || unfinished != null || state is SyncManager.State.Locked

    // 首次进页面时恢复「首次同步进行中的方向」（suspend，内部切 IO 读基线），
    // 并按 journal 恢复未完成动作/刷新回滚点。
    LaunchedEffect(Unit) {
        SyncManager.restoreDirection(ctx)
        SyncManager.recoverOnEntry(ctx, libraryDir, settings.client())
    }
    LaunchedEffect(running) {
        if (!running) pauseAsked = false
    }

    fun runCheck() {
        val client = settings.client()
        if (client == null) { showConnect = true; return }
        SyncManager.check(ctx, libraryDir, client)
    }

    fun run(direction: SyncExecutor.Direction) {
        val client = settings.client() ?: return
        SyncManager.start(ctx, libraryDir, client, direction)
    }

    Column(modifier = Modifier.fillMaxSize()) {
        PageTopBar(title = "云同步", onBack = onBack)
        Column(
            modifier = Modifier
                .fillMaxSize()
                .verticalScroll(rememberScrollState())
                .padding(horizontal = AppSpacing.page)
        ) {
            Spacer(modifier = Modifier.height(AppSpacing.lg))

            // ---------- 连接 ----------
            Surface(
                shape = AppCardShape,
                color = MaterialTheme.colorScheme.surface,
                modifier = Modifier.fillMaxWidth(),
            ) {
                Column(modifier = Modifier.padding(AppSpacing.lg)) {
                    Text(
                        if (configured) "云端已连接" else "云端未连接",
                        style = MaterialTheme.typography.bodySmall,
                        color = if (configured) muted else danger,
                    )
                    if (!configured) {
                        Spacer(modifier = Modifier.height(10.dp))
                        SoftActionButton(
                            text = "连接云端",
                            onClick = { showConnect = true },
                            modifier = Modifier.fillMaxWidth(),
                        )
                    }
                }
            }

            // ---------- 未完成面板：继续同步 / 放弃并回滚 ----------
            val pending = unfinished
            if (pending != null && !running) {
                Spacer(modifier = Modifier.height(AppSpacing.lg))
                Surface(
                    shape = AppCardShape,
                    color = MaterialTheme.colorScheme.surface,
                    modifier = Modifier.fillMaxWidth(),
                ) {
                    Column(modifier = Modifier.padding(AppSpacing.lg)) {
                        Text(
                            if (pending.isRollback) "回滚还没完成" else "同步未完成",
                            style = MaterialTheme.typography.titleSmall,
                            color = if (pending.isRollback) danger else MaterialTheme.colorScheme.onSurface,
                        )
                        if (pending.totalFiles > 0) {
                            Spacer(modifier = Modifier.height(10.dp))
                            val frac = if (pending.totalBytes > 0L) {
                                (pending.doneBytes.toDouble() / pending.totalBytes).coerceIn(0.0, 1.0).toFloat()
                            } else {
                                (pending.doneFiles.toDouble() / pending.totalFiles).coerceIn(0.0, 1.0).toFloat()
                            }
                            LinearProgressIndicator(
                                progress = { frac },
                                modifier = Modifier
                                    .fillMaxWidth()
                                    .height(8.dp),
                                color = accent,
                                trackColor = MaterialTheme.colorScheme.surfaceVariant,
                                strokeCap = androidx.compose.ui.graphics.StrokeCap.Round,
                                gapSize = 0.dp,
                                drawStopIndicator = {},
                            )
                            Spacer(modifier = Modifier.height(8.dp))
                            Text(
                                "已完成 ${pending.doneFiles} / ${pending.totalFiles} 个文件，" +
                                    "${FormatUtils.fileSize(pending.doneBytes)} / ${FormatUtils.fileSize(pending.totalBytes)}",
                                style = MaterialTheme.typography.bodySmall,
                                color = muted,
                            )
                        }
                        if (pending.note.isNotBlank()) {
                            Spacer(modifier = Modifier.height(6.dp))
                            Text(
                                pending.note,
                                style = MaterialTheme.typography.bodySmall,
                                color = muted,
                            )
                        }
                        if (!pending.error.isNullOrBlank()) {
                            Spacer(modifier = Modifier.height(6.dp))
                            Text(
                                pending.error,
                                style = MaterialTheme.typography.bodySmall,
                                color = danger,
                            )
                        }

                        if (pending.isRollback) {
                            Spacer(modifier = Modifier.height(8.dp))
                            Text(
                                "回滚完成后才能继续同步。",
                                style = MaterialTheme.typography.bodySmall,
                                color = muted,
                            )
                            Spacer(modifier = Modifier.height(12.dp))
                            SoftActionButton(
                                text = "重试回滚",
                                onClick = {
                                    SyncManager.continueSync(ctx, libraryDir, settings.client(), false)
                                },
                                enabled = !busy,
                                modifier = Modifier.fillMaxWidth(),
                            )
                        } else if (pending.action != null) {
                            if (pending.needsConfirm && pending.changes.isNotEmpty()) {
                                Spacer(modifier = Modifier.height(8.dp))
                                Text(
                                    "暂停期间有文件变化，确认后继续：",
                                    style = MaterialTheme.typography.bodySmall,
                                    color = danger,
                                )
                                Spacer(modifier = Modifier.height(4.dp))
                                pending.changes.take(10).forEach { change ->
                                    Text(
                                        "· " + SyncNaming.describe(change.key) + "（${change.reason}）",
                                        style = MaterialTheme.typography.bodySmall,
                                        color = muted,
                                    )
                                }
                                if (pending.changes.size > 10) {
                                    Text(
                                        "…另有 ${pending.changes.size - 10} 项",
                                        style = MaterialTheme.typography.bodySmall,
                                        color = muted,
                                    )
                                }
                                Spacer(modifier = Modifier.height(6.dp))
                                Text(
                                    "确认后继续同步；放弃会回到本次开始前。",
                                    style = MaterialTheme.typography.bodySmall,
                                    color = muted,
                                )
                                Spacer(modifier = Modifier.height(12.dp))
                                SoftActionButton(
                                    text = "确认变化并继续",
                                    onClick = { confirmChanges = true },
                                    enabled = !busy,
                                    modifier = Modifier.fillMaxWidth(),
                                )
                                Spacer(modifier = Modifier.height(8.dp))
                                SoftActionButton(
                                    text = "放弃并回滚",
                                    onClick = { confirmAbandon = true },
                                    enabled = !busy,
                                    color = danger,
                                    modifier = Modifier.fillMaxWidth(),
                                )
                            } else {
                                Spacer(modifier = Modifier.height(12.dp))
                                SoftActionButton(
                                    text = "继续同步",
                                    onClick = {
                                        SyncManager.continueSync(ctx, libraryDir, settings.client(), false)
                                    },
                                    enabled = !busy,
                                    modifier = Modifier.fillMaxWidth(),
                                )
                                Spacer(modifier = Modifier.height(8.dp))
                                SoftActionButton(
                                    text = "放弃并回滚",
                                    onClick = { confirmAbandon = true },
                                    enabled = !busy,
                                    color = danger,
                                    modifier = Modifier.fillMaxWidth(),
                                )
                            }
                        }
                    }
                }
            }

            // ---------- 首次同步：二选一 ----------
            if (plan?.firstSyncPending == true && !locked) {
                Spacer(modifier = Modifier.height(AppSpacing.lg))
                Surface(
                    shape = AppCardShape,
                    color = MaterialTheme.colorScheme.surface,
                    modifier = Modifier.fillMaxWidth(),
                ) {
                    Column(modifier = Modifier.padding(AppSpacing.lg)) {
                        val p = plan!!
                        Text(
                            "首次同步：选择以哪一端为准",
                            style = MaterialTheme.typography.titleSmall,
                            color = MaterialTheme.colorScheme.onSurface,
                        )
                        Spacer(modifier = Modifier.height(8.dp))
                        Text(
                            "本地 ${p.firstSyncLocalCount} 个文件，云端 ${p.firstSyncRemoteCount} 个",
                            style = MaterialTheme.typography.bodySmall,
                            color = muted,
                        )
                        Spacer(modifier = Modifier.height(14.dp))
                        SoftActionButton(
                            text = "以云端为准",
                            onClick = {
                                SyncManager.setFirstChoice(ctx, SyncUntracked.Side.REMOTE_ONLY) { runCheck() }
                            },
                            enabled = !locked,
                            modifier = Modifier.fillMaxWidth(),
                        )
                        Spacer(modifier = Modifier.height(4.dp))
                        Text("本地将被云端覆盖", style = MaterialTheme.typography.bodySmall, color = muted)
                        Spacer(modifier = Modifier.height(12.dp))
                        SoftActionButton(
                            text = "以本地为准",
                            onClick = {
                                SyncManager.setFirstChoice(ctx, SyncUntracked.Side.LOCAL_ONLY) { runCheck() }
                            },
                            enabled = !locked,
                            modifier = Modifier.fillMaxWidth(),
                        )
                        Spacer(modifier = Modifier.height(4.dp))
                        Text("云端将被本地覆盖", style = MaterialTheme.typography.bodySmall, color = muted)
                    }
                }
            }

            // ---------- 比对结果 ----------
            if (plan != null && plan?.firstSyncPending == false && !locked) {
                Spacer(modifier = Modifier.height(AppSpacing.lg))
                Surface(
                    shape = AppCardShape,
                    color = MaterialTheme.colorScheme.surface,
                    modifier = Modifier.fillMaxWidth(),
                ) {
                    Column(modifier = Modifier.padding(AppSpacing.lg)) {
                        val p = plan!!
                        if (!p.hasWork && p.conflicts.isEmpty()) {
                            Text("没有需要同步的内容", style = MaterialTheme.typography.bodySmall, color = muted)
                        }
                        if (p.toPull.isNotEmpty()) {
                            Text(
                                "可下载 ${p.toPull.size} 个文件（${FormatUtils.fileSize(p.toPull.sumOf { it.size })}）",
                                style = MaterialTheme.typography.bodySmall,
                                color = muted,
                            )
                        }
                        if (p.toPush.isNotEmpty()) {
                            if (p.toPull.isNotEmpty()) Spacer(modifier = Modifier.height(8.dp))
                            Text(
                                "可上传 ${p.toPush.size} 个文件（${FormatUtils.fileSize(p.toPush.sumOf { it.size })}）",
                                style = MaterialTheme.typography.bodySmall,
                                color = muted,
                            )
                        }
                    }
                }
            }

            // ---------- 冲突：逐项选边 ----------
            plan?.let { p ->
                if (p.conflicts.isNotEmpty() && !locked) {
                    Spacer(modifier = Modifier.height(AppSpacing.lg))
                    Surface(
                        shape = AppCardShape,
                        color = MaterialTheme.colorScheme.surface,
                        modifier = Modifier.fillMaxWidth(),
                    ) {
                        Column(modifier = Modifier.padding(AppSpacing.lg)) {
                            Text(
                                "${p.conflicts.size} 个文件两边都改过",
                                style = MaterialTheme.typography.titleSmall,
                                color = danger,
                            )
                            Spacer(modifier = Modifier.height(8.dp))
                            Text(
                                "选择保留哪一边；选中即覆盖另一边。",
                                style = MaterialTheme.typography.bodySmall,
                                color = muted,
                            )
                            if (p.conflicts.size > 1) {
                                Spacer(modifier = Modifier.height(6.dp))
                                Row {
                                    TextButton(
                                        onClick = {
                                            SyncManager.decideAll(ctx, SyncUntracked.Side.REMOTE_ONLY)
                                        },
                                        enabled = !locked,
                                    ) { Text("全部用云端") }
                                    TextButton(
                                        onClick = {
                                            SyncManager.decideAll(ctx, SyncUntracked.Side.LOCAL_ONLY)
                                        },
                                        enabled = !locked,
                                    ) { Text("全部用本地") }
                                }
                            }
                            Spacer(modifier = Modifier.height(8.dp))
                            p.conflicts.take(10).forEach { c ->
                                Column(modifier = Modifier.padding(vertical = 4.dp)) {
                                    Text(
                                        "· " + SyncNaming.describe(c.key),
                                        style = MaterialTheme.typography.bodySmall,
                                        color = muted,
                                    )
                                    Text(
                                        "本地 ${hhmm(c.local.mtimeUtc)} · 云端 ${hhmm(c.remote.mtimeUtc)}",
                                        style = MaterialTheme.typography.bodySmall,
                                        color = muted,
                                    )
                                    Row {
                                        TextButton(
                                            onClick = {
                                                SyncManager.decide(ctx, c.key, SyncUntracked.Side.REMOTE_ONLY)
                                            },
                                            enabled = !locked,
                                        ) { Text("用云端") }
                                        TextButton(
                                            onClick = {
                                                SyncManager.decide(ctx, c.key, SyncUntracked.Side.LOCAL_ONLY)
                                            },
                                            enabled = !locked,
                                        ) { Text("用本地") }
                                    }
                                }
                            }
                            if (p.conflicts.size > 10) {
                                Text(
                                    "…另有 ${p.conflicts.size - 10} 个",
                                    style = MaterialTheme.typography.bodySmall,
                                    color = muted,
                                )
                            }
                        }
                    }
                }
            }

            // ---------- 仅一端存在 ----------
            plan?.let { p ->
                if (!p.firstSyncPending && p.untracked.isNotEmpty() && !locked) {
                    Spacer(modifier = Modifier.height(8.dp))
                    Text(
                        if (p.firstSyncApplied) {
                            "另有 ${p.untracked.size} 项只在一端，首次同步将清理"
                        } else {
                            "另有 ${p.untracked.size} 项只在一端，不会同步"
                        },
                        style = MaterialTheme.typography.bodySmall,
                        color = muted,
                    )
                }
            }

            // ---------- 进度与阶段 ----------
            if (running && progress != null) {
                Spacer(modifier = Modifier.height(AppSpacing.lg))
                Surface(
                    shape = AppCardShape,
                    color = MaterialTheme.colorScheme.surface,
                    modifier = Modifier.fillMaxWidth(),
                ) {
                    Column(modifier = Modifier.padding(AppSpacing.lg)) {
                        when (progress.stage) {
                            SyncExecutor.Stage.PREPARING -> {
                                LinearProgressIndicator(
                                    modifier = Modifier
                                        .fillMaxWidth()
                                        .height(8.dp),
                                    color = accent,
                                    trackColor = MaterialTheme.colorScheme.surfaceVariant,
                                )
                                Spacer(modifier = Modifier.height(10.dp))
                                Text(
                                    progress.note.ifBlank { "正在准备回滚点…" },
                                    style = MaterialTheme.typography.bodySmall,
                                    color = muted,
                                )
                                Spacer(modifier = Modifier.height(4.dp))
                                Text(
                                    "准备完成前不会改动文件。",
                                    style = MaterialTheme.typography.bodySmall,
                                    color = muted,
                                )
                            }
                            SyncExecutor.Stage.COMMITTING -> {
                                LinearProgressIndicator(
                                    modifier = Modifier
                                        .fillMaxWidth()
                                        .height(8.dp),
                                    color = accent,
                                    trackColor = MaterialTheme.colorScheme.surfaceVariant,
                                )
                                Spacer(modifier = Modifier.height(10.dp))
                                Text(
                                    progress.note.ifBlank { "正在提交同步结果…" },
                                    style = MaterialTheme.typography.bodySmall,
                                    color = muted,
                                )
                                Spacer(modifier = Modifier.height(4.dp))
                                Text(
                                    "请勿关闭应用或使用云端酒馆。",
                                    style = MaterialTheme.typography.bodySmall,
                                    color = muted,
                                )
                            }
                            SyncExecutor.Stage.ROLLING_BACK -> {
                                LinearProgressIndicator(
                                    modifier = Modifier
                                        .fillMaxWidth()
                                        .height(8.dp),
                                    color = accent,
                                    trackColor = MaterialTheme.colorScheme.surfaceVariant,
                                )
                                Spacer(modifier = Modifier.height(10.dp))
                                Text(
                                    progress.note.ifBlank { "正在回滚…" },
                                    style = MaterialTheme.typography.bodySmall,
                                    color = muted,
                                )
                                Spacer(modifier = Modifier.height(4.dp))
                                Text(
                                    "完成前请勿关闭应用。",
                                    style = MaterialTheme.typography.bodySmall,
                                    color = muted,
                                )
                            }
                            SyncExecutor.Stage.TRANSFERRING,
                            SyncExecutor.Stage.RETRYING -> {
                                LinearProgressIndicator(
                                    progress = { progress.fraction },
                                    modifier = Modifier
                                        .fillMaxWidth()
                                        .height(8.dp),
                                    color = accent,
                                    trackColor = MaterialTheme.colorScheme.surfaceVariant,
                                    strokeCap = androidx.compose.ui.graphics.StrokeCap.Round,
                                    gapSize = 0.dp,
                                    drawStopIndicator = {},
                                )
                                Spacer(modifier = Modifier.height(10.dp))
                                Text(
                                    buildString {
                                        append(if (progress.uploading) "已上传 " else "已获取 ")
                                        append("${progress.doneFiles} / ${progress.totalFiles} 个文件")
                                        append("，")
                                        append(FormatUtils.fileSize(progress.doneBytes))
                                        append(" / ")
                                        append(FormatUtils.fileSize(progress.totalBytes))
                                    },
                                    style = MaterialTheme.typography.bodySmall,
                                    color = muted,
                                )
                                if (progress.stage == SyncExecutor.Stage.RETRYING) {
                                    Spacer(modifier = Modifier.height(4.dp))
                                    Text(
                                        "正在重试未成功的文件…",
                                        style = MaterialTheme.typography.bodySmall,
                                        color = muted,
                                    )
                                }
                                if (progress.currentFile.isNotBlank()) {
                                    Spacer(modifier = Modifier.height(4.dp))
                                    Text(
                                        "当前：" + friendly(progress.currentFile),
                                        style = MaterialTheme.typography.bodySmall,
                                        color = muted,
                                    )
                                }
                                if (progress.failed > 0) {
                                    Spacer(modifier = Modifier.height(4.dp))
                                    Text(
                                        "${progress.failed} 个文件未成功，稍后重试",
                                        style = MaterialTheme.typography.bodySmall,
                                        color = danger,
                                    )
                                }
                            }
                        }

                        val canPause = progress.stage == SyncExecutor.Stage.PREPARING ||
                            progress.stage == SyncExecutor.Stage.TRANSFERRING ||
                            progress.stage == SyncExecutor.Stage.RETRYING
                        if (canPause) {
                            Spacer(modifier = Modifier.height(12.dp))
                            if (pauseAsked) {
                                Text(
                                    "正在暂停，随后可继续。",
                                    style = MaterialTheme.typography.bodySmall,
                                    color = muted,
                                )
                            } else {
                                SoftActionButton(
                                    text = "暂停同步",
                                    onClick = {
                                        pauseAsked = true
                                        SyncManager.pause()
                                    },
                                    enabled = running,
                                    modifier = Modifier.fillMaxWidth(),
                                )
                            }
                        }
                    }
                }
            }

            Spacer(modifier = Modifier.height(AppSpacing.lg))

            // ---------- 动作 ----------
            if (configured) {
                SoftActionButton(
                    text = if (state is SyncManager.State.Checking) "正在比对…" else "比对差异",
                    onClick = { runCheck() },
                    enabled = !locked,
                    loading = state is SyncManager.State.Checking,
                    modifier = Modifier.fillMaxWidth(),
                )
                Spacer(modifier = Modifier.height(8.dp))
                SoftActionButton(
                    text = "下载云端数据",
                    onClick = { confirmTarget = SyncExecutor.Direction.DOWNLOAD },
                    enabled = !locked && plan?.firstSyncPending == false &&
                        plan?.conflicts?.isEmpty() == true && plan?.toPull?.isNotEmpty() == true,
                    modifier = Modifier.fillMaxWidth(),
                )
                Spacer(modifier = Modifier.height(8.dp))
                SoftActionButton(
                    text = "上传本地变更",
                    onClick = { confirmTarget = SyncExecutor.Direction.UPLOAD },
                    enabled = !locked && plan?.firstSyncPending == false &&
                        plan?.conflicts?.isEmpty() == true && plan?.toPush?.isNotEmpty() == true,
                    modifier = Modifier.fillMaxWidth(),
                )
            }

            // ---------- 状态 ----------
            val status = when (val s = state) {
                is SyncManager.State.Idle -> null
                is SyncManager.State.Checking -> "正在比对…"
                is SyncManager.State.Checked -> s.message
                is SyncManager.State.Running -> when (s.progress.stage) {
                    SyncExecutor.Stage.PREPARING -> s.progress.note.ifBlank { "正在准备回滚点…" }
                    SyncExecutor.Stage.COMMITTING -> s.progress.note.ifBlank { "正在提交同步结果…" }
                    SyncExecutor.Stage.ROLLING_BACK -> s.progress.note.ifBlank { "正在回滚…" }
                    else -> if (s.progress.note.isNotBlank()) s.progress.note else "正在同步…"
                }
                is SyncManager.State.Finished -> s.message
                is SyncManager.State.Failed -> s.message
                is SyncManager.State.Paused -> null
                is SyncManager.State.Locked -> s.message
            }
            val statusColor = when (state) {
                is SyncManager.State.Failed, is SyncManager.State.Locked -> danger
                else -> muted
            }
            if (status != null || testLine.isNotBlank()) {
                Spacer(modifier = Modifier.height(AppSpacing.lg))
                Text(
                    testLine.ifBlank { status.orEmpty() },
                    style = MaterialTheme.typography.bodySmall,
                    color = statusColor,
                )
            }
            if (notice != null && testLine.isBlank()) {
                Spacer(modifier = Modifier.height(AppSpacing.lg))
                Text(
                    notice.orEmpty(),
                    style = MaterialTheme.typography.bodySmall,
                    color = muted,
                )
            }

            // ---------- 分端回滚点（低频功能，放在页面最下方） ----------
            Spacer(modifier = Modifier.height(AppSpacing.lg))
            Surface(
                shape = AppCardShape,
                color = MaterialTheme.colorScheme.surface,
                modifier = Modifier.fillMaxWidth(),
            ) {
                Column(modifier = Modifier.padding(AppSpacing.lg)) {
                    Text(
                        "回滚点",
                        style = MaterialTheme.typography.titleSmall,
                        color = MaterialTheme.colorScheme.onSurface,
                    )
                    Spacer(modifier = Modifier.height(10.dp))

                    val local = rollbackPoints.local
                    Text(
                        "本地回滚点",
                        style = MaterialTheme.typography.bodySmall,
                        color = MaterialTheme.colorScheme.onSurface,
                    )
                    Text(
                        if (local.available) "上次下载前 ${fmtTime(local.createdAt)}" else "暂无回滚点",
                        style = MaterialTheme.typography.bodySmall,
                        color = muted,
                    )
                    Spacer(modifier = Modifier.height(8.dp))
                    SoftActionButton(
                        text = "本地回滚",
                        onClick = { confirmLocalRollback = true },
                        enabled = !locked && local.available,
                        modifier = Modifier.fillMaxWidth(),
                    )

                    Spacer(modifier = Modifier.height(14.dp))
                    val cloud = rollbackPoints.cloud
                    Text(
                        "云端回滚点",
                        style = MaterialTheme.typography.bodySmall,
                        color = MaterialTheme.colorScheme.onSurface,
                    )
                    Text(
                        if (cloud.available) "上次上传前 ${fmtTime(cloud.createdAt)}" else "暂无回滚点",
                        style = MaterialTheme.typography.bodySmall,
                        color = muted,
                    )
                    Spacer(modifier = Modifier.height(8.dp))
                    SoftActionButton(
                        text = "云端回滚",
                        onClick = { confirmCloudRollback = true },
                        enabled = !locked && configured && cloud.available,
                        modifier = Modifier.fillMaxWidth(),
                    )
                }
            }

            Spacer(modifier = Modifier.height(32.dp))
        }
    }

    // ---------- 下载 / 上传前的确认 ----------
    confirmTarget?.let { target ->
        val entries = when (target) {
            SyncExecutor.Direction.DOWNLOAD -> plan?.toPull.orEmpty()
            SyncExecutor.Direction.UPLOAD -> plan?.toPush.orEmpty()
        }
        val bytes = entries.sumOf { it.size }
        val isDownload = target == SyncExecutor.Direction.DOWNLOAD
        AlertDialog(
            onDismissRequest = { confirmTarget = null },
            containerColor = MaterialTheme.colorScheme.surface,
            shape = AppPanelShape,
            title = { Text(if (isDownload) "确认下载" else "确认上传") },
            text = {
                Column {
                    Text(
                        if (isDownload) {
                            "将下载 ${entries.size} 个文件（${FormatUtils.fileSize(bytes)}），" +
                                "覆盖本地同名文件。"
                        } else {
                            "将上传 ${entries.size} 个文件（${FormatUtils.fileSize(bytes)}），" +
                                "覆盖云端同名文件。"
                        },
                        style = MaterialTheme.typography.bodySmall,
                        color = muted,
                    )
                    Spacer(modifier = Modifier.height(8.dp))
                    Text(
                        "开始前会先保存回滚点。",
                        style = MaterialTheme.typography.bodySmall,
                        color = muted,
                    )
                    Spacer(modifier = Modifier.height(8.dp))
                    Text(
                        "同步时酒馆会暂停，请勿同时使用云端酒馆。",
                        style = MaterialTheme.typography.bodySmall,
                        color = muted,
                    )
                    val firstMirror = plan?.firstSyncApplied == true
                    val extra = if (firstMirror) {
                        plan?.untracked?.count {
                            if (isDownload) it.side == SyncUntracked.Side.LOCAL_ONLY
                            else it.side == SyncUntracked.Side.REMOTE_ONLY
                        } ?: 0
                    } else {
                        plan?.untracked?.size ?: 0
                    }
                    if (extra > 0) {
                        Spacer(modifier = Modifier.height(8.dp))
                        Text(
                            if (firstMirror) {
                                "将删除目标端独有的 $extra 项，可用本次回滚恢复。"
                            } else {
                                "另有 $extra 项只在一端，不会同步。"
                            },
                            style = MaterialTheme.typography.bodySmall,
                            color = muted,
                        )
                    }
                }
            },
            confirmButton = {
                DialogConfirmButton(
                    text = if (isDownload) "开始下载" else "开始上传",
                    color = accent,
                    onClick = {
                        confirmTarget = null
                        run(target)
                    },
                )
            },
            dismissButton = {
                DialogDismissButton(text = "取消", onClick = { confirmTarget = null })
            },
        )
    }

    // ---------- 放弃并回滚确认 ----------
    val pendingForDialog = unfinished
    if (confirmAbandon && pendingForDialog != null) {
        val info = pendingForDialog
        val isUpload = info.action == SyncSessionStore.Action.UPLOAD
        val side = if (isUpload) "云端" else "本地"
        AlertDialog(
            onDismissRequest = { confirmAbandon = false },
            containerColor = MaterialTheme.colorScheme.surface,
            shape = AppPanelShape,
            title = { Text("放弃并回滚") },
            text = {
                Column {
                    Text(
                        "将把$side 恢复到本次开始前（${fmtTime(info.startedAt)}）。",
                        style = MaterialTheme.typography.bodySmall,
                        color = muted,
                    )
                    Spacer(modifier = Modifier.height(8.dp))
                    Text(
                        "本次写入的文件会退回，期间的新改动也会一并撤销。" +
                            if (isUpload) "本地文件不动。" else "云端不受影响。",
                        style = MaterialTheme.typography.bodySmall,
                        color = muted,
                    )
                }
            },
            confirmButton = {
                DialogConfirmButton(
                    text = "放弃并回滚",
                    color = danger,
                    onClick = {
                        confirmAbandon = false
                        SyncManager.abandonAndRollback(ctx, libraryDir, settings.client())
                    },
                )
            },
            dismissButton = {
                DialogDismissButton(text = "取消", onClick = { confirmAbandon = false })
            },
        )
    }

    // ---------- 继续前变化确认 ----------
    if (confirmChanges && pendingForDialog != null && pendingForDialog.changes.isNotEmpty()) {
        val info = pendingForDialog
        AlertDialog(
            onDismissRequest = { confirmChanges = false },
            containerColor = MaterialTheme.colorScheme.surface,
            shape = AppPanelShape,
            title = { Text("继续同步") },
            text = {
                Column {
                    Text(
                        "暂停期间有文件变化：",
                        style = MaterialTheme.typography.bodySmall,
                        color = muted,
                    )
                    Spacer(modifier = Modifier.height(4.dp))
                    info.changes.take(10).forEach { change ->
                        Text(
                            "· " + SyncNaming.describe(change.key) + "（${change.reason}）",
                            style = MaterialTheme.typography.bodySmall,
                            color = muted,
                        )
                    }
                    if (info.changes.size > 10) {
                        Text(
                            "…另有 ${info.changes.size - 10} 项",
                            style = MaterialTheme.typography.bodySmall,
                            color = muted,
                        )
                    }
                    Spacer(modifier = Modifier.height(8.dp))
                    Text(
                        "确认后继续同步；放弃会回到本次开始前。",
                        style = MaterialTheme.typography.bodySmall,
                        color = muted,
                    )
                }
            },
            confirmButton = {
                DialogConfirmButton(
                    text = "确认并继续",
                    color = accent,
                    onClick = {
                        confirmChanges = false
                        SyncManager.continueSync(ctx, libraryDir, settings.client(), true)
                    },
                )
            },
            dismissButton = {
                DialogDismissButton(text = "取消", onClick = { confirmChanges = false })
            },
        )
    }

    // ---------- 手动本地回滚确认 ----------
    val localPoint = rollbackPoints.local
    if (confirmLocalRollback && localPoint.available) {
        AlertDialog(
            onDismissRequest = { confirmLocalRollback = false },
            containerColor = MaterialTheme.colorScheme.surface,
            shape = AppPanelShape,
            title = { Text("本地回滚") },
            text = {
                Column {
                    Text(
                        "本地将恢复到 ${fmtTime(localPoint.createdAt)} 的状态。",
                        style = MaterialTheme.typography.bodySmall,
                        color = muted,
                    )
                    Text(
                        "之后的本地改动会被撤销，云端不受影响。",
                        style = MaterialTheme.typography.bodySmall,
                        color = muted,
                    )
                }
            },
            confirmButton = {
                DialogConfirmButton(
                    text = "本地回滚",
                    color = danger,
                    onClick = {
                        confirmLocalRollback = false
                        localPoint.snapshotId?.let { id ->
                            SyncManager.manualRollbackLocal(ctx, libraryDir, id, settings.client())
                        }
                    },
                )
            },
            dismissButton = {
                DialogDismissButton(text = "取消", onClick = { confirmLocalRollback = false })
            },
        )
    }

    // ---------- 手动云端回滚确认 ----------
    val cloudPoint = rollbackPoints.cloud
    if (confirmCloudRollback && cloudPoint.available) {
        AlertDialog(
            onDismissRequest = { confirmCloudRollback = false },
            containerColor = MaterialTheme.colorScheme.surface,
            shape = AppPanelShape,
            title = { Text("云端回滚") },
            text = {
                Column {
                    Text(
                        "云端将恢复到 ${fmtTime(cloudPoint.createdAt)} 上传前的状态。",
                        style = MaterialTheme.typography.bodySmall,
                        color = muted,
                    )
                    Text(
                        "之后的云端改动会被撤销；本地文件不变，本地基线回到上传前。",
                        style = MaterialTheme.typography.bodySmall,
                        color = muted,
                    )
                }
            },
            confirmButton = {
                DialogConfirmButton(
                    text = "云端回滚",
                    color = danger,
                    onClick = {
                        confirmCloudRollback = false
                        val client = settings.client()
                        val id = cloudPoint.snapshotId
                        if (client != null && id != null) {
                            SyncManager.manualRollbackCloud(ctx, libraryDir, client, id)
                        }
                    },
                )
            },
            dismissButton = {
                DialogDismissButton(text = "取消", onClick = { confirmCloudRollback = false })
            },
        )
    }

    // ---------- 连接对话框 ----------
    if (showConnect) {
        var url by remember { mutableStateOf(settings.baseUrl.ifBlank { SyncSettings.DEFAULT_URL }) }
        var token by remember { mutableStateOf("") }
        AlertDialog(
            onDismissRequest = { showConnect = false },
            containerColor = MaterialTheme.colorScheme.surface,
            shape = AppPanelShape,
            title = { Text("连接云端") },
            text = {
                Column {
                    Text(
                        "填写云端地址和令牌（只需一次）。",
                        style = MaterialTheme.typography.bodySmall,
                        color = muted,
                    )
                    Spacer(modifier = Modifier.height(12.dp))
                    OutlinedTextField(
                        value = url,
                        onValueChange = { url = it },
                        label = { Text("服务地址") },
                        singleLine = true,
                        modifier = Modifier.fillMaxWidth(),
                        colors = appTextFieldColors(),
                    )
                    Spacer(modifier = Modifier.height(10.dp))
                    OutlinedTextField(
                        value = token,
                        onValueChange = { token = it },
                        label = { Text(if (settings.token.isNotBlank()) "令牌（留空保持不变）" else "令牌") },
                        singleLine = true,
                        modifier = Modifier.fillMaxWidth(),
                        colors = appTextFieldColors(),
                    )
                }
            },
            confirmButton = {
                DialogConfirmButton(text = "保存并测试", color = accent, onClick = {
                    settings.baseUrl = url
                    if (token.isNotBlank()) settings.token = token
                    configured = settings.isConfigured
                    showConnect = false
                    scope.launch {
                        testing = true
                        testLine = "正在测试连接…"
                        try {
                            val client = settings.client()
                            val ok = client?.health() == true
                            testLine = if (ok) "连接成功" else "连接失败，请检查地址与令牌"
                            SyncManager.refreshRollbackPoints(app, client)
                            if (SyncManager.unfinished.value != null) {
                                SyncManager.recoverOnEntry(app, libraryDir, client)
                            }
                        } catch (e: Exception) {
                            testLine = "连接失败：${e.message}"
                        } finally {
                            testing = false
                        }
                    }
                })
            },
            dismissButton = {
                DialogDismissButton(text = "取消", onClick = { showConnect = false })
            },
        )
    }
}

/**
 * 进度里显示的当前项：是逻辑键就翻译成中文名，是别的说明文字原样显示。
 * 判据是键前缀，不是长度。
 */
private fun friendly(text: String): String =
    if (text.startsWith("data/") || text.startsWith("ext/") ||
        text.startsWith("root/") || text.startsWith("library/")
    ) {
        SyncNaming.describe(text)
    } else {
        text
    }

/**
 * 冲突里显示「这边什么时候改的」。用设备时区的 24 小时制。
 */
private fun hhmm(epochMs: Long): String =
    if (epochMs <= 0) "未知时间"
    else java.text.SimpleDateFormat("HH:mm", java.util.Locale.getDefault())
        .format(java.util.Date(epochMs))

/** 回滚点/动作开始时间的完整显示。 */
private fun fmtTime(epochMs: Long?): String =
    if (epochMs == null || epochMs <= 0L) "未知时间"
    else java.text.SimpleDateFormat("yyyy-MM-dd HH:mm", java.util.Locale.getDefault())
        .format(java.util.Date(epochMs))
