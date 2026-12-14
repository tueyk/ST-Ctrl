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
import androidx.compose.ui.text.font.FontWeight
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
import com.tavern.app.sync.SyncSettings
import com.tavern.app.sync.SyncUntracked
import com.tavern.app.util.FormatUtils
import kotlinx.coroutines.launch

/**
 * 云同步。
 *
 * 界面措辞与代码指称不一致，规矩见 [com.tavern.app.sync.SyncGlossary]：
 * 用户只看「云端 / 本地」，代码里仍写 VPS 与手机。
 *
 * 2026-12-14 改：这个页面不再自己跑同步。任务和状态都在 [SyncManager] 里，
 * 页面只订阅并显示——否则用户切到别的页签就把传输打断了（协程随页面取消），
 * 回来看到进度清零、过会显示失败。
 */
@Composable
fun SyncScreen(
    onBack: () -> Unit,
    libraryDir: String,
) {
    val ctx = LocalContext.current
    val scope = rememberCoroutineScope()
    val settings = remember { SyncSettings(ctx) }

    val state by SyncManager.state.collectAsStateWithLifecycle()
    val plan by SyncManager.plan.collectAsStateWithLifecycle()
    val firstChoice by SyncManager.firstChoice.collectAsStateWithLifecycle()

    var configured by remember { mutableStateOf(settings.isConfigured) }
    var showConnect by remember { mutableStateOf(!settings.isConfigured) }
    var testing by remember { mutableStateOf(false) }
    var testLine by remember { mutableStateOf("") }
    var confirmTarget by remember { mutableStateOf<SyncExecutor.Direction?>(null) }

    val accent = LocalAppColors.current.action
    val muted = MaterialTheme.colorScheme.onSurfaceVariant
    val danger = LocalAppColors.current.error

    val busy = state is SyncManager.State.Checking || state is SyncManager.State.Running
    val running = state is SyncManager.State.Running
    val progress = (state as? SyncManager.State.Running)?.progress

    // 首次进页面时恢复「首次同步进行中的方向」
    LaunchedEffect(Unit) { SyncManager.restoreDirection(ctx) }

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
            Text(
                "开始游戏前获取云端数据，结束后上传本地变更。",
                style = MaterialTheme.typography.bodySmall,
                color = muted,
            )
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

            // ---------- 首次同步：二选一 ----------
            if (plan?.firstSyncPending == true) {
                Spacer(modifier = Modifier.height(AppSpacing.lg))
                Surface(
                    shape = AppCardShape,
                    color = MaterialTheme.colorScheme.surface,
                    modifier = Modifier.fillMaxWidth(),
                ) {
                    Column(modifier = Modifier.padding(AppSpacing.lg)) {
                        val p = plan!!
                        Text(
                            "首次同步，请先确定以哪一端为准",
                            style = MaterialTheme.typography.titleSmall,
                            color = MaterialTheme.colorScheme.onSurface,
                        )
                        Spacer(modifier = Modifier.height(8.dp))
                        Text(
                            "本地 ${p.firstSyncLocalCount} 个文件，云端 ${p.firstSyncRemoteCount} 个，" +
                                "其中 ${p.firstSyncCommonCount} 个两端都有。",
                            style = MaterialTheme.typography.bodySmall,
                            color = muted,
                        )
                        Spacer(modifier = Modifier.height(14.dp))
                        SoftActionButton(
                            text = "以云端为准",
                            onClick = {
                                SyncManager.setFirstChoice(ctx, SyncUntracked.Side.REMOTE_ONLY)
                                runCheck()
                            },
                            enabled = !busy,
                            modifier = Modifier.fillMaxWidth(),
                        )
                        Spacer(modifier = Modifier.height(4.dp))
                        Text("本地内容将被云端覆盖", style = MaterialTheme.typography.bodySmall, color = muted)
                        Spacer(modifier = Modifier.height(12.dp))
                        SoftActionButton(
                            text = "以本地为准",
                            onClick = {
                                SyncManager.setFirstChoice(ctx, SyncUntracked.Side.LOCAL_ONLY)
                                runCheck()
                            },
                            enabled = !busy,
                            modifier = Modifier.fillMaxWidth(),
                        )
                        Spacer(modifier = Modifier.height(4.dp))
                        Text("云端内容将被本地覆盖", style = MaterialTheme.typography.bodySmall, color = muted)
                    }
                }
            }

            // ---------- 比对结果 ----------
            if (plan != null && plan?.firstSyncPending == false) {
                Spacer(modifier = Modifier.height(AppSpacing.lg))
                Surface(
                    shape = AppCardShape,
                    color = MaterialTheme.colorScheme.surface,
                    modifier = Modifier.fillMaxWidth(),
                ) {
                    Column(modifier = Modifier.padding(AppSpacing.lg)) {
                        val p = plan!!
                        if (!p.hasWork && p.untracked.isEmpty() && p.conflicts.isEmpty()) {
                            Text("两端数据一致", style = MaterialTheme.typography.bodySmall, color = muted)
                        }
                        if (p.toPull.isNotEmpty()) {
                            Text(
                                if (p.firstSyncApplied) {
                                    "将从云端获取 ${p.toPull.size} 个文件，覆盖本地同名文件"
                                } else {
                                    "云端有 ${p.toPull.size} 个文件与本地不同"
                                },
                                style = MaterialTheme.typography.bodySmall,
                                color = muted,
                            )
                            Text(
                                SyncNaming.summarize(p.toPull.map { it.key }),
                                style = MaterialTheme.typography.bodySmall,
                                color = muted,
                            )
                        }
                        if (p.toPush.isNotEmpty()) {
                            if (p.toPull.isNotEmpty()) Spacer(modifier = Modifier.height(8.dp))
                            Text(
                                if (p.firstSyncApplied) {
                                    "将上传 ${p.toPush.size} 个文件，覆盖云端同名文件"
                                } else {
                                    "本地有 ${p.toPush.size} 个文件与云端不同"
                                },
                                style = MaterialTheme.typography.bodySmall,
                                color = muted,
                            )
                            Text(
                                SyncNaming.summarize(p.toPush.map { it.key }),
                                style = MaterialTheme.typography.bodySmall,
                                color = muted,
                            )
                        }
                    }
                }
            }

            // ---------- 冲突：逐项选边 ----------
            plan?.let { p ->
                if (p.conflicts.isNotEmpty()) {
                    Spacer(modifier = Modifier.height(AppSpacing.lg))
                    Surface(
                        shape = AppCardShape,
                        color = MaterialTheme.colorScheme.surface,
                        modifier = Modifier.fillMaxWidth(),
                    ) {
                        Column(modifier = Modifier.padding(AppSpacing.lg)) {
                            Text(
                                "有 ${p.conflicts.size} 个文件两端都改过",
                                style = MaterialTheme.typography.titleSmall,
                                color = danger,
                            )
                            Spacer(modifier = Modifier.height(8.dp))
                            Text(
                                "逐个选定采用哪一端。选中的那一端会覆盖另一端，未选之前不会执行。",
                                style = MaterialTheme.typography.bodySmall,
                                color = muted,
                            )
                            if (p.conflicts.size > 1) {
                                Spacer(modifier = Modifier.height(6.dp))
                                Row {
                                    TextButton(onClick = {
                                        SyncManager.decideAll(ctx, SyncUntracked.Side.REMOTE_ONLY)
                                    }) { Text("全部用云端") }
                                    TextButton(onClick = {
                                        SyncManager.decideAll(ctx, SyncUntracked.Side.LOCAL_ONLY)
                                    }) { Text("全部用本地") }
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
                                        "本地 ${hhmm(c.local.mtimeUtc)} 改过 · 云端 ${hhmm(c.remote.mtimeUtc)} 改过",
                                        style = MaterialTheme.typography.bodySmall,
                                        color = muted,
                                    )
                                    Row {
                                        TextButton(onClick = {
                                            SyncManager.decide(ctx, c.key, SyncUntracked.Side.REMOTE_ONLY)
                                        }) { Text("用云端") }
                                        TextButton(onClick = {
                                            SyncManager.decide(ctx, c.key, SyncUntracked.Side.LOCAL_ONLY)
                                        }) { Text("用本地") }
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
                if (!p.firstSyncPending && p.untracked.isNotEmpty()) {
                    Spacer(modifier = Modifier.height(AppSpacing.lg))
                    Surface(
                        shape = AppCardShape,
                        color = MaterialTheme.colorScheme.surface,
                        modifier = Modifier.fillMaxWidth(),
                    ) {
                        Column(modifier = Modifier.padding(AppSpacing.lg)) {
                            Text(
                                if (p.firstSyncApplied) {
                                    "另有 ${p.untracked.size} 项仅存在于本地"
                                } else {
                                    "有 ${p.untracked.size} 项仅存在于一端"
                                },
                                style = MaterialTheme.typography.titleSmall,
                                color = danger,
                            )
                            Spacer(modifier = Modifier.height(8.dp))
                            Text(
                                if (p.firstSyncApplied) {
                                    "这些不会被删除，仍保留在原处。"
                                } else {
                                    "自动删除容易误删，暂时不做处理。"
                                },
                                style = MaterialTheme.typography.bodySmall,
                                color = muted,
                            )
                            Spacer(modifier = Modifier.height(8.dp))
                            p.untracked.take(10).forEach { u ->
                                val where = if (u.side == SyncUntracked.Side.LOCAL_ONLY) "仅本地" else "仅云端"
                                Text(
                                    "· " + SyncNaming.describe(u.key) + "（$where）",
                                    style = MaterialTheme.typography.bodySmall,
                                    color = muted,
                                )
                            }
                            if (p.untracked.size > 10) {
                                Text(
                                    "…另有 ${p.untracked.size - 10} 个",
                                    style = MaterialTheme.typography.bodySmall,
                                    color = muted,
                                )
                            }
                        }
                    }
                }
            }

            // ---------- 进度（方案 A）----------
            // 三行：进度条 / 数量与体积 / 当前项。批次号是内部实现，不进界面。
            if (running && progress != null) {
                Spacer(modifier = Modifier.height(AppSpacing.lg))
                Surface(
                    shape = AppCardShape,
                    color = MaterialTheme.colorScheme.surface,
                    modifier = Modifier.fillMaxWidth(),
                ) {
                    Column(modifier = Modifier.padding(AppSpacing.lg)) {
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
                                append(" · ")
                                append(FormatUtils.fileSize(progress.doneBytes))
                                append(" / ")
                                append(FormatUtils.fileSize(progress.totalBytes))
                            },
                            style = MaterialTheme.typography.bodySmall,
                            color = muted,
                        )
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
                                "${progress.failed} 个失败，同步结束后可重试",
                                style = MaterialTheme.typography.bodySmall,
                                color = danger,
                            )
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
                    enabled = !busy,
                    loading = state is SyncManager.State.Checking,
                    modifier = Modifier.fillMaxWidth(),
                )
                Spacer(modifier = Modifier.height(8.dp))
                SoftActionButton(
                    text = "下载云端数据",
                    onClick = { confirmTarget = SyncExecutor.Direction.DOWNLOAD },
                    enabled = !busy && plan?.firstSyncPending == false && plan?.conflicts?.isEmpty() == true,
                    modifier = Modifier.fillMaxWidth(),
                )
                Spacer(modifier = Modifier.height(8.dp))
                SoftActionButton(
                    text = "上传本地变更",
                    onClick = { confirmTarget = SyncExecutor.Direction.UPLOAD },
                    enabled = !busy && plan?.firstSyncPending == false && plan?.conflicts?.isEmpty() == true,
                    modifier = Modifier.fillMaxWidth(),
                )
            }

            // ---------- 状态 ----------
            val status = when (val s = state) {
                is SyncManager.State.Idle -> null
                is SyncManager.State.Checking -> "正在比对两端数据…"
                is SyncManager.State.Checked -> s.message
                is SyncManager.State.Running -> "正在同步，本机酒馆服务暂时停止…"
                is SyncManager.State.Finished -> s.message
                is SyncManager.State.Failed -> s.message
            }
            val statusColor = when (state) {
                is SyncManager.State.Failed -> danger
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
                            "将从云端获取 ${entries.size} 个文件（${FormatUtils.fileSize(bytes)}），" +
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
                        "同步期间本机酒馆服务会暂停，完成后自动恢复。",
                        style = MaterialTheme.typography.bodySmall,
                        color = muted,
                    )
                    val extra = plan?.untracked?.size ?: 0
                    if (extra > 0) {
                        Spacer(modifier = Modifier.height(8.dp))
                        Text(
                            "另有 $extra 项仅存在于一端，不会被删除。",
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
                        "地址与令牌在服务端生成，仅需填写一次。",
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
                            val ok = settings.client()?.health() == true
                            testLine = if (ok) "连接成功" else "连接失败，请检查地址与令牌"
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
 * 冲突里显示「这边什么时候改的」。
 *
 * 2026-12-14 加：只给文件名不够判断——用户要靠时间才知道自己最后一次动的是哪台。
 * 用设备时区的 24 小时制，跟手机系统一致。
 */
private fun hhmm(epochMs: Long): String =
    if (epochMs <= 0) "未知时间"
    else java.text.SimpleDateFormat("HH:mm", java.util.Locale.getDefault())
        .format(java.util.Date(epochMs))
