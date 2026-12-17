package com.drift.drop.ui.screens

import android.content.Intent
import androidx.activity.compose.rememberLauncherForActivityResult
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.foundation.BorderStroke
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.ExperimentalLayoutApi
import androidx.compose.foundation.layout.FlowRow
import androidx.compose.foundation.layout.PaddingValues
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.heightIn
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.verticalScroll
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.automirrored.outlined.ArrowBack
import androidx.compose.material.icons.outlined.Add
import androidx.compose.material.icons.outlined.CheckCircle
import androidx.compose.material.icons.outlined.Close
import androidx.compose.material.icons.outlined.CloudOff
import androidx.compose.material.icons.outlined.CloudUpload
import androidx.compose.material.icons.outlined.Collections
import androidx.compose.material.icons.outlined.DeleteOutline
import androidx.compose.material.icons.outlined.Description
import androidx.compose.material.icons.outlined.Download
import androidx.compose.material.icons.outlined.Edit
import androidx.compose.material.icons.outlined.Folder
import androidx.compose.material.icons.outlined.FolderOpen
import androidx.compose.material.icons.outlined.History
import androidx.compose.material.icons.outlined.Pause
import androidx.compose.material.icons.outlined.PhotoLibrary
import androidx.compose.material.icons.outlined.PlayArrow
import androidx.compose.material.icons.outlined.Refresh
import androidx.compose.material.icons.outlined.Restore
import androidx.compose.material.icons.outlined.Share
import androidx.compose.material.icons.outlined.Stop
import androidx.compose.material.icons.outlined.WarningAmber
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.Button
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.Checkbox
import androidx.compose.material3.CircularProgressIndicator
import androidx.compose.material3.FilterChip
import androidx.compose.material3.HorizontalDivider
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.LinearProgressIndicator
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.Surface
import androidx.compose.material3.Switch
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableIntStateOf
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.rememberCoroutineScope
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.graphics.vector.ImageVector
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import androidx.compose.ui.window.Dialog
import androidx.compose.ui.window.DialogProperties
import com.drift.drop.data.BackupPreflightPrompt
import com.drift.drop.data.BackupPruneRequestDto
import com.drift.drop.data.BackupRunStatus
import com.drift.drop.data.BackupSourceType
import com.drift.drop.data.BackupTargetRef
import com.drift.drop.data.BackupTaskConfig
import com.drift.drop.data.BackupTaskState
import com.drift.drop.data.BackupVersionsResponseDto
import com.drift.drop.data.DriftRepository
import com.drift.drop.data.LocalBackupFileEntryDto
import com.drift.drop.data.LocalIncomingBackupDto
import com.drift.drop.data.PhotoAlbumBucket
import com.drift.drop.data.PickedMediaEntry
import com.drift.drop.data.ProgressEventDto
import com.drift.drop.data.UnifiedPeer
import com.drift.drop.data.formatBytes
import com.drift.drop.data.formatSpeed
import kotlinx.coroutines.launch
import java.text.SimpleDateFormat
import java.util.Date
import java.util.Locale
import java.util.UUID

@OptIn(ExperimentalLayoutApi::class)
@Composable
fun BackupScreen(
    repo: DriftRepository,
    onRequestNotificationPermission: () -> Unit,
    onRequestMediaPermissions: ((Boolean) -> Unit) -> Unit,
    onShowToast: (String) -> Unit,
) {
    val context = LocalContext.current
    val tasks by repo.backupTasks.collectAsState()
    val taskStates by repo.backupTaskStates.collectAsState()
    val incomingBackups by repo.incomingBackups.collectAsState()
    val incomingCustomDirs by repo.incomingCustomDirs.collectAsState()
    val settings by repo.settings.collectAsState()
    val recvState by repo.receiverState.collectAsState()
    val runStatus by repo.backupRunStatus.collectAsState()
    val recvProgress by repo.backupRecvProgress.collectAsState()
    val preflightPrompt by repo.backupPreflightPrompt.collectAsState()
    val peers by repo.unifiedPeers.collectAsState()
    val albums by repo.photoAlbums.collectAsState()

    var activeRoleTab by remember { mutableIntStateOf(0) } // 0: Outgoing, 1: Incoming
    var showEditor by remember { mutableStateOf(false) }
    var editingTask by remember { mutableStateOf<BackupTaskConfig?>(null) }
    var deletingTask by remember { mutableStateOf<BackupTaskConfig?>(null) }
    var versionsTask by remember { mutableStateOf<BackupTaskConfig?>(null) }
    var browsingIncoming by remember { mutableStateOf<LocalIncomingBackupDto?>(null) }
    var versionsIncoming by remember { mutableStateOf<LocalIncomingBackupDto?>(null) }
    var deletingIncoming by remember { mutableStateOf<LocalIncomingBackupDto?>(null) }
    var pickingDirForIncomingTask by remember { mutableStateOf<String?>(null) }

    val defaultDirPicker = rememberLauncherForActivityResult(ActivityResultContracts.OpenDocumentTree()) { uri ->
        if (uri != null) {
            runCatching {
                context.contentResolver.takePersistableUriPermission(
                    uri,
                    Intent.FLAG_GRANT_READ_URI_PERMISSION or Intent.FLAG_GRANT_WRITE_URI_PERMISSION,
                )
            }
            repo.setDefaultCustomBackupDir(uri)
        }
    }

    val incomingTaskDirPicker = rememberLauncherForActivityResult(ActivityResultContracts.OpenDocumentTree()) { uri ->
        val task = pickingDirForIncomingTask
        pickingDirForIncomingTask = null
        if (uri != null && !task.isNullOrBlank()) {
            runCatching {
                context.contentResolver.takePersistableUriPermission(
                    uri,
                    Intent.FLAG_GRANT_READ_URI_PERMISSION or Intent.FLAG_GRANT_WRITE_URI_PERMISSION,
                )
            }
            repo.setIncomingTaskCustomDir(task, uri)
        }
    }

    val isBusy = runStatus.running || runStatus.verifying
    val dateFmt = remember { SimpleDateFormat("MM-dd HH:mm", Locale.getDefault()) }

    LaunchedEffect(Unit) {
        repo.refreshIncomingBackups()
    }

    val startTaskWithPermCheck: (BackupTaskConfig, Boolean) -> Unit = { task, fullCheck ->
        onRequestNotificationPermission()
        if (task.sourceType == BackupSourceType.ALBUM) {
            onRequestMediaPermissions { granted ->
                if (granted) {
                    repo.requestRunBackupTask(task.id, fullCheck = fullCheck)
                } else {
                    onShowToast("需要相册读取权限才能执行相册增量备份")
                }
            }
        } else {
            repo.requestRunBackupTask(task.id, fullCheck = fullCheck)
        }
    }

    Column(
        modifier = Modifier
            .fillMaxSize()
            .padding(horizontal = 16.dp, vertical = 12.dp),
        verticalArrangement = Arrangement.spacedBy(12.dp),
    ) {
        // Header
        Row(
            modifier = Modifier.fillMaxWidth(),
            verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.SpaceBetween,
        ) {
            Column(modifier = Modifier.weight(1f)) {
                Text(
                    text = "增量备份",
                    style = MaterialTheme.typography.headlineSmall,
                    fontWeight = FontWeight.Bold,
                )
                Text(
                    text = "收发双向管理 · 已配对自动接收 · 独立于快传",
                    style = MaterialTheme.typography.bodySmall,
                    color = MaterialTheme.colorScheme.onSurfaceVariant,
                )
            }
            Row(horizontalArrangement = Arrangement.spacedBy(6.dp), verticalAlignment = Alignment.CenterVertically) {
                IconButton(
                    onClick = {
                        repo.verifyAllBackupTargets()
                        repo.refreshIncomingBackups()
                    },
                    enabled = !isBusy,
                ) {
                    Icon(Icons.Outlined.Refresh, contentDescription = "刷新状态")
                }
                Button(
                    onClick = {
                        editingTask = null
                        showEditor = true
                    },
                    contentPadding = PaddingValues(horizontal = 14.dp, vertical = 8.dp),
                ) {
                    Icon(Icons.Outlined.Add, contentDescription = null, modifier = Modifier.size(18.dp))
                    Spacer(Modifier.width(4.dp))
                    Text("新建")
                }
            }
        }

        // Role Tabs: Outgoing (Initiated) vs Incoming (Received)
        Row(
            modifier = Modifier.fillMaxWidth(),
            horizontalArrangement = Arrangement.spacedBy(8.dp),
        ) {
            FilterChip(
                selected = activeRoleTab == 0,
                onClick = { activeRoleTab = 0 },
                leadingIcon = { Icon(Icons.Outlined.CloudUpload, contentDescription = null, modifier = Modifier.size(16.dp)) },
                label = { Text("我发起的 (${tasks.size})") },
                modifier = Modifier.weight(1f),
            )
            FilterChip(
                selected = activeRoleTab == 1,
                onClick = {
                    activeRoleTab = 1
                    repo.refreshIncomingBackups()
                },
                leadingIcon = { Icon(Icons.Outlined.Download, contentDescription = null, modifier = Modifier.size(16.dp)) },
                label = { Text("收到的 (${incomingBackups.size})") },
                modifier = Modifier.weight(1f),
            )
        }

        // Live active verification / send transfer progress banner
        if (isBusy || runStatus.error.isNotBlank()) {
            ActiveBackupBanner(
                status = runStatus,
                onTogglePause = { repo.togglePauseBackup() },
                onCancel = { repo.cancelBackup() },
            )
        }

        // Live incoming backup receive progress banner (separate from Quick Drop)
        recvProgress?.let { rp ->
            IncomingBackupProgressBanner(progress = rp)
        }

        // Tab Body
        if (activeRoleTab == 0) {
            if (tasks.isEmpty()) {
                EmptyBackupStateCard(
                    onCreateTask = {
                        editingTask = null
                        showEditor = true
                    },
                )
            } else {
                LazyColumn(
                    modifier = Modifier.weight(1f),
                    verticalArrangement = Arrangement.spacedBy(12.dp),
                    contentPadding = PaddingValues(bottom = 24.dp),
                ) {
                    items(tasks, key = { it.id }) { task ->
                        BackupTaskCard(
                            task = task,
                            state = taskStates[task.id],
                            peers = peers,
                            repo = repo,
                            isBusy = isBusy,
                            isThisTaskActive = isBusy && runStatus.taskId == task.id,
                            dateFmt = dateFmt,
                            onRunIncremental = { startTaskWithPermCheck(task, false) },
                            onRunFullCheck = { startTaskWithPermCheck(task, true) },
                            onEdit = {
                                editingTask = task
                                showEditor = true
                            },
                            onDelete = { deletingTask = task },
                            onOpenVersions = { versionsTask = task },
                        )
                    }
                }
            }
        } else {
            // Unified Receiver Service Toggle + Default Received Backup Location Card
            Surface(
                shape = RoundedCornerShape(12.dp),
                color = MaterialTheme.colorScheme.surfaceVariant.copy(alpha = 0.45f),
                modifier = Modifier.fillMaxWidth(),
            ) {
                Column(
                    modifier = Modifier
                        .fillMaxWidth()
                        .padding(horizontal = 12.dp, vertical = 10.dp),
                    verticalArrangement = Arrangement.spacedBy(8.dp),
                ) {
                    Row(
                        modifier = Modifier.fillMaxWidth(),
                        verticalAlignment = Alignment.CenterVertically,
                        horizontalArrangement = Arrangement.SpaceBetween,
                    ) {
                        Column(modifier = Modifier.weight(1f)) {
                            Text(
                                text = if (recvState.running) "接收服务：已开启" else "接收服务：未开启",
                                style = MaterialTheme.typography.labelLarge,
                                fontWeight = FontWeight.Medium,
                            )
                            Text(
                                text = when {
                                    recvState.lanRunning && recvState.tailcatRunning -> "局域网 :${recvState.lanPort} + 跨网 P2P（已配对自动接收）"
                                    recvState.tailcatRunning -> "跨网 P2P 在线（已配对自动接收）"
                                    recvState.lanRunning -> "局域网 :${recvState.lanPort} 在线（已配对自动接收）"
                                    recvState.tailcatBusy -> "正在连接跨网 P2P…"
                                    else -> "开启后本机可接收来自电脑/手机的增量备份与快传"
                                },
                                style = MaterialTheme.typography.labelSmall,
                                color = MaterialTheme.colorScheme.onSurfaceVariant,
                            )
                        }
                        Switch(
                            checked = recvState.running || recvState.tailcatBusy,
                            onCheckedChange = { enabled ->
                                if (enabled) onRequestNotificationPermission()
                                repo.setReceiverEnabled(enabled)
                            },
                        )
                    }
                    HorizontalDivider(color = MaterialTheme.colorScheme.outlineVariant.copy(alpha = 0.45f))
                    Row(
                        modifier = Modifier.fillMaxWidth(),
                        verticalAlignment = Alignment.CenterVertically,
                        horizontalArrangement = Arrangement.SpaceBetween,
                    ) {
                        Column(modifier = Modifier.weight(1f)) {
                            Text(
                                text = if (settings.customBackupTreeLabel.isNotBlank()) {
                                    "默认位置：${settings.customBackupTreeLabel}"
                                } else {
                                    "默认位置：应用内置备份目录"
                                },
                                style = MaterialTheme.typography.labelMedium,
                                fontWeight = FontWeight.Medium,
                                maxLines = 1,
                                overflow = TextOverflow.Ellipsis,
                            )
                            Text(
                                text = "可统一或按单个任务自定义保存文件夹",
                                style = MaterialTheme.typography.labelSmall,
                                color = MaterialTheme.colorScheme.onSurfaceVariant,
                            )
                        }
                        Row(horizontalArrangement = Arrangement.spacedBy(4.dp), verticalAlignment = Alignment.CenterVertically) {
                            if (settings.customBackupTreeUri.isNotBlank()) {
                                TextButton(
                                    onClick = { repo.setDefaultCustomBackupDir(null) },
                                    contentPadding = PaddingValues(horizontal = 6.dp, vertical = 4.dp),
                                ) {
                                    Text("恢复默认")
                                }
                            }
                            OutlinedButton(
                                onClick = { defaultDirPicker.launch(null) },
                                contentPadding = PaddingValues(horizontal = 10.dp, vertical = 6.dp),
                            ) {
                                Text("更改位置")
                            }
                        }
                    }
                }
            }

            if (incomingBackups.isEmpty()) {
                Card(
                    modifier = Modifier.fillMaxWidth(),
                    colors = CardDefaults.cardColors(containerColor = MaterialTheme.colorScheme.surfaceVariant.copy(alpha = 0.45f)),
                ) {
                    Column(
                        modifier = Modifier
                            .fillMaxWidth()
                            .padding(24.dp),
                        horizontalAlignment = Alignment.CenterHorizontally,
                        verticalArrangement = Arrangement.spacedBy(10.dp),
                    ) {
                        Icon(
                            Icons.Outlined.Download,
                            contentDescription = null,
                            modifier = Modifier.size(40.dp),
                            tint = MaterialTheme.colorScheme.primary,
                        )
                        Text("暂未收到其他设备的增量备份", style = MaterialTheme.typography.titleMedium, fontWeight = FontWeight.SemiBold)
                        Text(
                            text = "当其他手机或电脑向本机发起增量备份时，会自动接收并在此创建独立管理卡片，支持文件浏览、自定义保存位置及历史版本无损恢复。",
                            style = MaterialTheme.typography.bodySmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                        )
                    }
                }
            } else {
                LazyColumn(
                    modifier = Modifier.weight(1f),
                    verticalArrangement = Arrangement.spacedBy(12.dp),
                    contentPadding = PaddingValues(bottom = 24.dp),
                ) {
                    items(incomingBackups, key = { it.task }) { inc ->
                        val taskCustomDir = incomingCustomDirs[inc.task]
                        val locationLabel = when {
                            taskCustomDir != null -> "自定义位置：${taskCustomDir.label}"
                            settings.customBackupTreeLabel.isNotBlank() -> "默认目录：${settings.customBackupTreeLabel}/${inc.task}"
                            else -> "应用内置备份目录"
                        }
                        IncomingBackupCard(
                            item = inc,
                            locationLabel = locationLabel,
                            hasTaskCustomDir = taskCustomDir != null,
                            dateFmt = dateFmt,
                            onBrowseFiles = { browsingIncoming = inc },
                            onOpenVersions = { versionsIncoming = inc },
                            onPickCustomDir = {
                                pickingDirForIncomingTask = inc.task
                                incomingTaskDirPicker.launch(null)
                            },
                            onResetCustomDir = { repo.setIncomingTaskCustomDir(inc.task, null) },
                            onDelete = { deletingIncoming = inc },
                        )
                    }
                }
            }
        }
    }

    // Create / Edit Task Dialog
    if (showEditor) {
        BackupTaskEditorDialog(
            initialTask = editingTask,
            peers = peers,
            albums = albums,
            repo = repo,
            onRequestMediaPermissions = onRequestMediaPermissions,
            onShowToast = onShowToast,
            onDismiss = { showEditor = false },
            onSave = { draft ->
                val err = repo.saveBackupTask(draft)
                if (err == null) {
                    showEditor = false
                }
                err
            },
        )
    }

    // Pre-sync Online Verification Alert Dialog
    preflightPrompt?.let { prompt ->
        BackupPreflightDialog(
            prompt = prompt,
            onDismiss = { repo.dismissBackupPreflight() },
            onRecheck = { repo.recheckBackupPreflight() },
            onProceedOnlineOnly = { repo.proceedBackupWithOnlineTargets() },
        )
    }

    // Delete Confirmation Dialog
    deletingTask?.let { task ->
        AlertDialog(
            onDismissRequest = { deletingTask = null },
            title = { Text("删除备份任务「${task.name}」？") },
            text = {
                Text("仅删除本机任务配置与增量索引记录，不会删除目标设备上已经备份的文件。")
            },
            confirmButton = {
                Button(
                    onClick = {
                        repo.deleteBackupTask(task.id)
                        deletingTask = null
                    },
                ) {
                    Text("确认删除")
                }
            },
            dismissButton = {
                TextButton(onClick = { deletingTask = null }) {
                    Text("取消")
                }
            },
        )
    }

    // Remote History Versions Dialog (Outgoing Tasks)
    versionsTask?.let { task ->
        BackupVersionsDialog(
            task = task,
            repo = repo,
            onShowToast = onShowToast,
            onDismiss = { versionsTask = null },
        )
    }

    // Local Received Backup File Browser Dialog
    browsingIncoming?.let { inc ->
        LocalBackupFileBrowserDialog(
            incoming = inc,
            repo = repo,
            onShowToast = onShowToast,
            onDismiss = { browsingIncoming = null },
        )
    }

    // Local Received Backup Versions & Lossless Restore Dialog
    versionsIncoming?.let { inc ->
        LocalBackupVersionsDialog(
            incoming = inc,
            repo = repo,
            onShowToast = onShowToast,
            onDismiss = { versionsIncoming = null },
        )
    }

    // Delete Incoming Backup Dialog (Record Only vs Local Files)
    deletingIncoming?.let { inc ->
        AlertDialog(
            onDismissRequest = { deletingIncoming = null },
            title = { Text("删除收到的备份「${inc.task}」？") },
            text = {
                Text("选择仅从列表隐藏记录（保留本地文件），或彻底删除本地 ${inc.fileCount} 个文件与 ${inc.versionCount} 份历史版本（释放 ${formatBytes(inc.totalBytes + inc.versionBytes)}）。")
            },
            confirmButton = {
                Column(verticalArrangement = Arrangement.spacedBy(6.dp)) {
                    OutlinedButton(
                        onClick = {
                            repo.deleteIncomingBackup(inc.task, deleteFiles = false)
                            deletingIncoming = null
                        },
                    ) {
                        Text("仅移除记录（保留文件）")
                    }
                    Button(
                        onClick = {
                            repo.deleteIncomingBackup(inc.task, deleteFiles = true)
                            deletingIncoming = null
                        },
                    ) {
                        Text("彻底删除本地文件")
                    }
                }
            },
            dismissButton = {
                TextButton(onClick = { deletingIncoming = null }) {
                    Text("取消")
                }
            },
        )
    }
}

@Composable
private fun ActiveBackupBanner(
    status: BackupRunStatus,
    onTogglePause: () -> Unit,
    onCancel: () -> Unit,
) {
    Card(
        modifier = Modifier.fillMaxWidth(),
        colors = CardDefaults.cardColors(
            containerColor = if (status.error.isNotBlank() && !status.running && !status.verifying) {
                MaterialTheme.colorScheme.errorContainer
            } else {
                MaterialTheme.colorScheme.primaryContainer
            },
        ),
    ) {
        Column(
            modifier = Modifier.padding(14.dp),
            verticalArrangement = Arrangement.spacedBy(8.dp),
        ) {
            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = Alignment.CenterVertically,
            ) {
                Column(modifier = Modifier.weight(1f)) {
                    Text(
                        text = buildString {
                            if (status.taskName.isNotBlank()) append("「${status.taskName}」")
                            append(
                                when {
                                    status.verifying -> "校验目标在线状态"
                                    status.paused -> "已暂停"
                                    status.running -> "正在增量备份"
                                    status.error.isNotBlank() -> "备份中断"
                                    else -> "完成"
                                },
                            )
                        },
                        style = MaterialTheme.typography.titleSmall,
                        fontWeight = FontWeight.SemiBold,
                    )
                    if (status.phase.isNotBlank()) {
                        Text(
                            text = status.phase,
                            style = MaterialTheme.typography.bodySmall,
                        )
                    }
                }
                if (status.connSummary.isNotBlank()) {
                    Surface(
                        shape = RoundedCornerShape(10.dp),
                        color = MaterialTheme.colorScheme.surface.copy(alpha = 0.7f),
                    ) {
                        Text(
                            text = status.connSummary,
                            style = MaterialTheme.typography.labelSmall,
                            modifier = Modifier.padding(horizontal = 8.dp, vertical = 3.dp),
                        )
                    }
                }
            }

            if (status.verifying || (status.running && status.totalToUpload == 0)) {
                LinearProgressIndicator(modifier = Modifier.fillMaxWidth())
            } else if (status.running) {
                LinearProgressIndicator(
                    progress = { status.percent.coerceIn(0f, 1f) },
                    modifier = Modifier.fillMaxWidth(),
                )
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    horizontalArrangement = Arrangement.SpaceBetween,
                ) {
                    Text(
                        text = status.currentFile.ifBlank { "已上传 ${status.uploaded} / ${status.totalToUpload}" },
                        style = MaterialTheme.typography.bodySmall,
                        maxLines = 1,
                        overflow = TextOverflow.Ellipsis,
                        modifier = Modifier.weight(1f),
                    )
                    Spacer(Modifier.width(8.dp))
                    Text(
                        text = if (status.speedBps > 0.0) formatSpeed(status.speedBps) else "${(status.percent * 100).toInt()}%",
                        style = MaterialTheme.typography.labelSmall,
                    )
                }
            }

            if (status.error.isNotBlank()) {
                Text(
                    text = status.error,
                    style = MaterialTheme.typography.bodySmall,
                    color = MaterialTheme.colorScheme.error,
                )
            }

            if (status.running || status.verifying) {
                Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                    if (status.running) {
                        OutlinedButton(
                            onClick = onTogglePause,
                            modifier = Modifier.weight(1f),
                        ) {
                            Icon(
                                if (status.paused) Icons.Outlined.PlayArrow else Icons.Outlined.Pause,
                                contentDescription = null,
                                modifier = Modifier.size(16.dp),
                            )
                            Spacer(Modifier.width(4.dp))
                            Text(if (status.paused) "继续" else "暂停")
                        }
                    }
                    OutlinedButton(
                        onClick = onCancel,
                        modifier = Modifier.weight(1f),
                    ) {
                        Icon(Icons.Outlined.Stop, contentDescription = null, modifier = Modifier.size(16.dp))
                        Spacer(Modifier.width(4.dp))
                        Text("取消")
                    }
                }
            }
        }
    }
}

@Composable
private fun EmptyBackupStateCard(onCreateTask: () -> Unit) {
    Card(
        modifier = Modifier.fillMaxWidth(),
        colors = CardDefaults.cardColors(containerColor = MaterialTheme.colorScheme.surfaceVariant.copy(alpha = 0.45f)),
    ) {
        Column(
            modifier = Modifier
                .fillMaxWidth()
                .padding(24.dp),
            horizontalAlignment = Alignment.CenterHorizontally,
            verticalArrangement = Arrangement.spacedBy(12.dp),
        ) {
            Icon(
                Icons.Outlined.CloudUpload,
                contentDescription = null,
                modifier = Modifier.size(44.dp),
                tint = MaterialTheme.colorScheme.primary,
            )
            Text(
                text = "还没有增量备份任务",
                style = MaterialTheme.typography.titleMedium,
                fontWeight = FontWeight.SemiBold,
            )
            Text(
                text = "支持创建多个独立任务：备份本地文件夹、按相册自动增量备份、或手动多选照片/视频；新建时固定绑定一台或多台目标设备，每次备份前自动校验在线状态。",
                style = MaterialTheme.typography.bodySmall,
                color = MaterialTheme.colorScheme.onSurfaceVariant,
            )
            Button(onClick = onCreateTask) {
                Icon(Icons.Outlined.Add, contentDescription = null, modifier = Modifier.size(18.dp))
                Spacer(Modifier.width(6.dp))
                Text("新建第一个备份任务")
            }
        }
    }
}

@OptIn(ExperimentalLayoutApi::class)
@Composable
private fun BackupTaskCard(
    task: BackupTaskConfig,
    state: BackupTaskState?,
    peers: List<UnifiedPeer>,
    repo: DriftRepository,
    isBusy: Boolean,
    isThisTaskActive: Boolean,
    dateFmt: SimpleDateFormat,
    onRunIncremental: () -> Unit,
    onRunFullCheck: () -> Unit,
    onEdit: () -> Unit,
    onDelete: () -> Unit,
    onOpenVersions: () -> Unit,
) {
    val (typeIcon, typeLabel, typeColor) = sourceTypeBadge(task.sourceType)
    val sourceSummary = remember(task) {
        when (task.sourceType) {
            BackupSourceType.FOLDER ->
                "文件夹：${task.folderLabel.ifBlank { "未选择目录" }}"
            BackupSourceType.ALBUM -> {
                val names = task.selectedBuckets.mapNotNull { task.selectedBucketNames[it] }
                val albumText = when {
                    names.isNotEmpty() -> names.take(3).joinToString("、") + if (names.size > 3) " 等 ${names.size} 个" else ""
                    task.selectedBuckets.isNotEmpty() -> "${task.selectedBuckets.size} 个相册"
                    else -> "未选择相册"
                }
                "相册：$albumText${if (task.includeVideos) " · 含视频" else " · 仅图片"}"
            }
            BackupSourceType.PICKED_MEDIA ->
                "多选照片/视频：已选 ${task.pickedItems.size} 项（${formatBytes(task.pickedItems.sumOf { it.size })}）"
        }
    }

    val policyLabel = when (task.conflictMode) {
        "keep_versions" -> "保留历史(${task.maxVersions}份)"
        "overwrite" -> "直接覆盖"
        else -> "同名跳过"
    }

    Card(
        modifier = Modifier.fillMaxWidth(),
        border = if (isThisTaskActive) BorderStroke(1.5.dp, MaterialTheme.colorScheme.primary) else null,
    ) {
        Column(
            modifier = Modifier.padding(14.dp),
            verticalArrangement = Arrangement.spacedBy(10.dp),
        ) {
            // Title + Source Type Pill + Edit/Delete
            Row(
                modifier = Modifier.fillMaxWidth(),
                verticalAlignment = Alignment.CenterVertically,
                horizontalArrangement = Arrangement.SpaceBetween,
            ) {
                Row(
                    modifier = Modifier.weight(1f),
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.spacedBy(8.dp),
                ) {
                    Surface(
                        shape = RoundedCornerShape(8.dp),
                        color = typeColor.copy(alpha = 0.14f),
                    ) {
                        Row(
                            modifier = Modifier.padding(horizontal = 8.dp, vertical = 4.dp),
                            verticalAlignment = Alignment.CenterVertically,
                            horizontalArrangement = Arrangement.spacedBy(4.dp),
                        ) {
                            Icon(typeIcon, contentDescription = null, tint = typeColor, modifier = Modifier.size(14.dp))
                            Text(
                                text = typeLabel,
                                style = MaterialTheme.typography.labelSmall,
                                color = typeColor,
                                fontWeight = FontWeight.Medium,
                            )
                        }
                    }
                    Text(
                        text = task.name,
                        style = MaterialTheme.typography.titleMedium,
                        fontWeight = FontWeight.SemiBold,
                        maxLines = 1,
                        overflow = TextOverflow.Ellipsis,
                    )
                }
                Row {
                    IconButton(onClick = onEdit, enabled = !isBusy, modifier = Modifier.size(34.dp)) {
                        Icon(Icons.Outlined.Edit, contentDescription = "编辑", modifier = Modifier.size(18.dp))
                    }
                    IconButton(onClick = onDelete, enabled = !isBusy, modifier = Modifier.size(34.dp)) {
                        Icon(
                            Icons.Outlined.DeleteOutline,
                            contentDescription = "删除",
                            modifier = Modifier.size(18.dp),
                            tint = MaterialTheme.colorScheme.error,
                        )
                    }
                }
            }

            // Source & policy summary
            Column(verticalArrangement = Arrangement.spacedBy(2.dp)) {
                Text(
                    text = sourceSummary,
                    style = MaterialTheme.typography.bodySmall,
                    color = MaterialTheme.colorScheme.onSurface,
                )
                Text(
                    text = "冲突策略：$policyLabel",
                    style = MaterialTheme.typography.labelSmall,
                    color = MaterialTheme.colorScheme.onSurfaceVariant,
                )
            }

            // Bound Fixed Target Devices with Live Presence Chips
            FlowRow(
                horizontalArrangement = Arrangement.spacedBy(6.dp),
                verticalArrangement = Arrangement.spacedBy(6.dp),
            ) {
                if (task.targets.isEmpty()) {
                    Text(
                        text = "未绑定目标设备，请点击编辑绑定",
                        style = MaterialTheme.typography.labelSmall,
                        color = MaterialTheme.colorScheme.error,
                    )
                } else {
                    task.targets.forEach { ref ->
                        val (statusCode, statusText) = repo.boundTargetLivePresence(ref, peers)
                        val dotColor = when (statusCode) {
                            "online" -> Color(0xFF2E7D32)
                            "unpaired" -> MaterialTheme.colorScheme.error
                            "offline" -> MaterialTheme.colorScheme.onSurfaceVariant
                            else -> MaterialTheme.colorScheme.outline
                        }
                        Surface(
                            shape = RoundedCornerShape(10.dp),
                            color = MaterialTheme.colorScheme.surfaceVariant.copy(alpha = 0.65f),
                        ) {
                            Row(
                                modifier = Modifier.padding(horizontal = 8.dp, vertical = 4.dp),
                                verticalAlignment = Alignment.CenterVertically,
                                horizontalArrangement = Arrangement.spacedBy(5.dp),
                            ) {
                                Text(
                                    text = if (statusCode == "online") "●" else "○",
                                    color = dotColor,
                                    style = MaterialTheme.typography.labelSmall,
                                )
                                Text(
                                    text = "${ref.name} · $statusText",
                                    style = MaterialTheme.typography.labelSmall,
                                    color = if (statusCode == "unpaired") MaterialTheme.colorScheme.error else MaterialTheme.colorScheme.onSurface,
                                    maxLines = 1,
                                    overflow = TextOverflow.Ellipsis,
                                )
                            }
                        }
                    }
                }
            }

            // Last Run Summary
            if (state != null && state.lastRunAt > 0L) {
                Text(
                    text = "上次 ${dateFmt.format(Date(state.lastRunAt))} · ${state.lastSummary}",
                    style = MaterialTheme.typography.labelSmall,
                    color = MaterialTheme.colorScheme.onSurfaceVariant,
                )
            }

            HorizontalDivider(color = MaterialTheme.colorScheme.outlineVariant.copy(alpha = 0.5f))

            // Action Buttons
            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.spacedBy(8.dp),
                verticalAlignment = Alignment.CenterVertically,
            ) {
                Button(
                    onClick = onRunIncremental,
                    enabled = !isBusy && task.targets.isNotEmpty(),
                    modifier = Modifier.weight(1.2f),
                    contentPadding = PaddingValues(horizontal = 12.dp, vertical = 8.dp),
                ) {
                    Icon(Icons.Outlined.CloudUpload, contentDescription = null, modifier = Modifier.size(16.dp))
                    Spacer(Modifier.width(4.dp))
                    Text("立即备份")
                }
                OutlinedButton(
                    onClick = onRunFullCheck,
                    enabled = !isBusy && task.targets.isNotEmpty(),
                    modifier = Modifier.weight(1f),
                    contentPadding = PaddingValues(horizontal = 8.dp, vertical = 8.dp),
                ) {
                    Text("完整校验", maxLines = 1)
                }
                TextButton(
                    onClick = onOpenVersions,
                    enabled = task.targets.isNotEmpty(),
                    contentPadding = PaddingValues(horizontal = 8.dp, vertical = 8.dp),
                ) {
                    Icon(Icons.Outlined.History, contentDescription = null, modifier = Modifier.size(16.dp))
                    Spacer(Modifier.width(3.dp))
                    Text("历史")
                }
            }
        }
    }
}

@Composable
private fun sourceTypeBadge(type: BackupSourceType): Triple<ImageVector, String, Color> = when (type) {
    BackupSourceType.FOLDER -> Triple(Icons.Outlined.Folder, "文件夹", Color(0xFF1565C0))
    BackupSourceType.ALBUM -> Triple(Icons.Outlined.PhotoLibrary, "相册", Color(0xFF2E7D32))
    BackupSourceType.PICKED_MEDIA -> Triple(Icons.Outlined.Collections, "多选照片", Color(0xFF7B1FA2))
}

@OptIn(ExperimentalLayoutApi::class)
@Composable
private fun BackupTaskEditorDialog(
    initialTask: BackupTaskConfig?,
    peers: List<UnifiedPeer>,
    albums: List<PhotoAlbumBucket>,
    repo: DriftRepository,
    onRequestMediaPermissions: ((Boolean) -> Unit) -> Unit,
    onShowToast: (String) -> Unit,
    onDismiss: () -> Unit,
    onSave: (BackupTaskConfig) -> String?,
) {
    val context = LocalContext.current
    val scope = rememberCoroutineScope()
    val isEdit = initialTask != null
    val devicePrefix = remember { (android.os.Build.MODEL ?: "Android").replace(Regex("[/\\\\]"), "-") }

    var sourceType by remember { mutableStateOf(initialTask?.sourceType ?: BackupSourceType.ALBUM) }
    var taskName by remember {
        mutableStateOf(
            initialTask?.name ?: when (sourceType) {
                BackupSourceType.FOLDER -> "$devicePrefix-文档"
                BackupSourceType.ALBUM -> "$devicePrefix-相册"
                BackupSourceType.PICKED_MEDIA -> "$devicePrefix-精选照片"
            },
        )
    }
    var userEditedName by remember { mutableStateOf(isEdit) }

    // Album fields
    var selectedBuckets by remember { mutableStateOf(initialTask?.selectedBuckets ?: emptySet()) }
    var selectedBucketNames by remember { mutableStateOf(initialTask?.selectedBucketNames ?: emptyMap()) }
    var includeVideos by remember { mutableStateOf(initialTask?.includeVideos ?: true) }
    var albumsRequested by remember { mutableStateOf(false) }

    // Folder fields
    var folderUri by remember { mutableStateOf(initialTask?.folderUri.orEmpty()) }
    var folderLabel by remember { mutableStateOf(initialTask?.folderLabel.orEmpty()) }

    // Picked media fields
    var pickedItems by remember { mutableStateOf(initialTask?.pickedItems ?: emptyList()) }

    // Fixed bound target devices (multi-select)
    var selectedTargets by remember {
        mutableStateOf<Map<String, BackupTargetRef>>(
            initialTask?.targets?.associateBy { it.key } ?: emptyMap(),
        )
    }

    // Conflict policy
    var conflictMode by remember {
        mutableStateOf(
            initialTask?.conflictMode
                ?: if (sourceType == BackupSourceType.FOLDER) "keep_versions" else "skip",
        )
    }
    var maxVersions by remember { mutableIntStateOf(initialTask?.maxVersions ?: 5) }
    var errorMsg by remember { mutableStateOf("") }

    // SAF Folder Picker (persists read permission across reboots)
    val folderPicker = rememberLauncherForActivityResult(ActivityResultContracts.OpenDocumentTree()) { uri ->
        if (uri != null) {
            runCatching {
                context.contentResolver.takePersistableUriPermission(
                    uri,
                    Intent.FLAG_GRANT_READ_URI_PERMISSION,
                )
            }
            val label = repo.resolveFolderLabel(uri)
            folderUri = uri.toString()
            folderLabel = label
            if (!userEditedName) {
                taskName = "$devicePrefix-$label"
            }
            errorMsg = ""
        }
    }

    // Multi-Photo/Video Picker via OpenMultipleDocuments (supports persistable read permissions)
    val mediaPicker = rememberLauncherForActivityResult(ActivityResultContracts.OpenMultipleDocuments()) { uris ->
        if (uris.isNotEmpty()) {
            for (u in uris) {
                runCatching {
                    context.contentResolver.takePersistableUriPermission(
                        u,
                        Intent.FLAG_GRANT_READ_URI_PERMISSION,
                    )
                }
            }
            scope.launch {
                val inspected = repo.inspectPickedMedia(uris)
                val existing = pickedItems.associateBy { it.uriString }.toMutableMap()
                for (item in inspected) {
                    existing[item.uriString] = item
                }
                pickedItems = existing.values.toList()
                errorMsg = ""
            }
        }
    }

    // Auto-load albums when ALBUM mode is selected inside the editor
    LaunchedEffect(sourceType, includeVideos) {
        if (sourceType == BackupSourceType.ALBUM && !albumsRequested) {
            albumsRequested = true
            onRequestMediaPermissions { granted ->
                if (granted) {
                    repo.refreshPhotoAlbums(includeVideos)
                }
            }
        }
    }

    // Auto-select Camera album for a brand-new ALBUM task when albums first arrive
    LaunchedEffect(albums) {
        if (!isEdit && sourceType == BackupSourceType.ALBUM && selectedBuckets.isEmpty() && albums.isNotEmpty()) {
            val cam = albums.firstOrNull { it.name.equals("Camera", ignoreCase = true) } ?: albums.first()
            selectedBuckets = setOf(cam.bucketId)
            selectedBucketNames = mapOf(cam.bucketId to cam.name)
        }
    }

    // Build unified selectable device list: live peers + any previously bound targets
    val selectableTargets = remember(peers, selectedTargets) {
        val out = LinkedHashMap<String, Pair<BackupTargetRef, UnifiedPeer?>>()
        for (p in peers) {
            val ref = BackupTargetRef(
                key = p.key,
                name = p.name,
                nodeKey = p.nodeKey,
                addr = p.addr,
                lanAddr = p.lanAddr,
                tailcatAddr = p.tailcatAddr,
                pairToken = p.pairToken,
                derpNodes = p.derpNodes,
            )
            out[p.key] = ref to p
        }
        for ((k, existingRef) in selectedTargets) {
            if (k !in out) {
                out[k] = existingRef to null
            }
        }
        out.values.toList()
    }

    Dialog(
        onDismissRequest = onDismiss,
        properties = DialogProperties(usePlatformDefaultWidth = false),
    ) {
        Surface(
            modifier = Modifier
                .fillMaxWidth()
                .padding(horizontal = 16.dp, vertical = 24.dp),
            shape = RoundedCornerShape(20.dp),
            tonalElevation = 6.dp,
        ) {
            Column(
                modifier = Modifier.padding(18.dp),
                verticalArrangement = Arrangement.spacedBy(12.dp),
            ) {
                // Dialog Title
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    horizontalArrangement = Arrangement.SpaceBetween,
                    verticalAlignment = Alignment.CenterVertically,
                ) {
                    Text(
                        text = if (isEdit) "编辑备份任务" else "新建增量备份任务",
                        style = MaterialTheme.typography.titleLarge,
                        fontWeight = FontWeight.Bold,
                    )
                    IconButton(onClick = onDismiss) {
                        Icon(Icons.Outlined.Close, contentDescription = "关闭")
                    }
                }

                Column(
                    modifier = Modifier
                        .weight(1f, fill = false)
                        .heightIn(max = 540.dp)
                        .verticalScroll(rememberScrollState()),
                    verticalArrangement = Arrangement.spacedBy(14.dp),
                ) {
                    // 1. Source Type Selector
                    Column(verticalArrangement = Arrangement.spacedBy(6.dp)) {
                        Text("1. 备份来源类型", style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.SemiBold)
                        FlowRow(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                            listOf(
                                Triple(BackupSourceType.FOLDER, "文件夹", Icons.Outlined.Folder),
                                Triple(BackupSourceType.ALBUM, "相册", Icons.Outlined.PhotoLibrary),
                                Triple(BackupSourceType.PICKED_MEDIA, "多选照片", Icons.Outlined.Collections),
                            ).forEach { (type, label, icon) ->
                                FilterChip(
                                    selected = sourceType == type,
                                    onClick = {
                                        if (sourceType != type) {
                                            sourceType = type
                                            if (!isEdit) {
                                                conflictMode = if (type == BackupSourceType.FOLDER) "keep_versions" else "skip"
                                                if (!userEditedName) {
                                                    taskName = when (type) {
                                                        BackupSourceType.FOLDER -> if (folderLabel.isNotBlank()) "$devicePrefix-$folderLabel" else "$devicePrefix-文档"
                                                        BackupSourceType.ALBUM -> "$devicePrefix-相册"
                                                        BackupSourceType.PICKED_MEDIA -> "$devicePrefix-精选照片"
                                                    }
                                                }
                                            }
                                            if (type == BackupSourceType.ALBUM) {
                                                onRequestMediaPermissions { granted ->
                                                    if (granted) repo.refreshPhotoAlbums(includeVideos)
                                                }
                                            }
                                        }
                                    },
                                    leadingIcon = { Icon(icon, contentDescription = null, modifier = Modifier.size(16.dp)) },
                                    label = { Text(label) },
                                )
                            }
                        }
                    }

                    // 2. Source Details
                    Surface(
                        shape = RoundedCornerShape(12.dp),
                        color = MaterialTheme.colorScheme.surfaceVariant.copy(alpha = 0.4f),
                    ) {
                        Column(
                            modifier = Modifier
                                .fillMaxWidth()
                                .padding(12.dp),
                            verticalArrangement = Arrangement.spacedBy(8.dp),
                        ) {
                            when (sourceType) {
                                BackupSourceType.FOLDER -> {
                                    Text("选择本地文件夹（持久授权，支持子目录递归增量）", style = MaterialTheme.typography.labelMedium)
                                    Row(
                                        modifier = Modifier.fillMaxWidth(),
                                        verticalAlignment = Alignment.CenterVertically,
                                        horizontalArrangement = Arrangement.SpaceBetween,
                                    ) {
                                        Text(
                                            text = if (folderLabel.isNotBlank()) "已选：$folderLabel" else "尚未选择文件夹",
                                            style = MaterialTheme.typography.bodySmall,
                                            color = if (folderLabel.isNotBlank()) MaterialTheme.colorScheme.primary else MaterialTheme.colorScheme.onSurfaceVariant,
                                            modifier = Modifier.weight(1f),
                                        )
                                        OutlinedButton(onClick = { folderPicker.launch(null) }) {
                                            Icon(Icons.Outlined.Folder, contentDescription = null, modifier = Modifier.size(16.dp))
                                            Spacer(Modifier.width(4.dp))
                                            Text(if (folderUri.isBlank()) "选择文件夹" else "更换")
                                        }
                                    }
                                }

                                BackupSourceType.ALBUM -> {
                                    Row(
                                        modifier = Modifier.fillMaxWidth(),
                                        horizontalArrangement = Arrangement.SpaceBetween,
                                        verticalAlignment = Alignment.CenterVertically,
                                    ) {
                                        Text("选择相册（支持多选）", style = MaterialTheme.typography.labelMedium)
                                        TextButton(
                                            onClick = {
                                                onRequestMediaPermissions { granted ->
                                                    if (granted) repo.refreshPhotoAlbums(includeVideos)
                                                    else onShowToast("请授予相册读取权限")
                                                }
                                            },
                                        ) {
                                            Text("刷新相册")
                                        }
                                    }
                                    if (albums.isEmpty()) {
                                        Text(
                                            text = "暂无相册列表，点击「刷新相册」授权并加载。",
                                            style = MaterialTheme.typography.bodySmall,
                                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                                        )
                                    } else {
                                        FlowRow(
                                            horizontalArrangement = Arrangement.spacedBy(6.dp),
                                            verticalArrangement = Arrangement.spacedBy(6.dp),
                                        ) {
                                            albums.forEach { album ->
                                                val picked = album.bucketId in selectedBuckets
                                                FilterChip(
                                                    selected = picked,
                                                    onClick = {
                                                        if (picked) {
                                                            selectedBuckets = selectedBuckets - album.bucketId
                                                            selectedBucketNames = selectedBucketNames - album.bucketId
                                                        } else {
                                                            selectedBuckets = selectedBuckets + album.bucketId
                                                            selectedBucketNames = selectedBucketNames + (album.bucketId to album.name)
                                                        }
                                                    },
                                                    label = { Text("${album.name} (${album.count})") },
                                                )
                                            }
                                        }
                                    }
                                    Row(
                                        modifier = Modifier.fillMaxWidth(),
                                        horizontalArrangement = Arrangement.SpaceBetween,
                                        verticalAlignment = Alignment.CenterVertically,
                                    ) {
                                        Text("包含视频文件", style = MaterialTheme.typography.bodySmall)
                                        Switch(
                                            checked = includeVideos,
                                            onCheckedChange = { checked ->
                                                includeVideos = checked
                                                repo.refreshPhotoAlbums(checked)
                                            },
                                        )
                                    }
                                }

                                BackupSourceType.PICKED_MEDIA -> {
                                    Row(
                                        modifier = Modifier.fillMaxWidth(),
                                        horizontalArrangement = Arrangement.SpaceBetween,
                                        verticalAlignment = Alignment.CenterVertically,
                                    ) {
                                        Text(
                                            text = "已选 ${pickedItems.size} 项（${formatBytes(pickedItems.sumOf { it.size })}）",
                                            style = MaterialTheme.typography.labelMedium,
                                        )
                                        Row(horizontalArrangement = Arrangement.spacedBy(6.dp)) {
                                            if (pickedItems.isNotEmpty()) {
                                                TextButton(onClick = { pickedItems = emptyList() }) {
                                                    Text("清空")
                                                }
                                            }
                                            OutlinedButton(
                                                onClick = { mediaPicker.launch(arrayOf("image/*", "video/*")) },
                                            ) {
                                                Icon(Icons.Outlined.Add, contentDescription = null, modifier = Modifier.size(16.dp))
                                                Spacer(Modifier.width(4.dp))
                                                Text("选择照片")
                                            }
                                        }
                                    }
                                    if (pickedItems.isEmpty()) {
                                        Text(
                                            text = "点击「选择照片」多选指定照片或视频，支持随时继续追加。",
                                            style = MaterialTheme.typography.bodySmall,
                                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                                        )
                                    } else {
                                        Column(verticalArrangement = Arrangement.spacedBy(4.dp)) {
                                            pickedItems.take(6).forEach { entry ->
                                                Row(
                                                    modifier = Modifier.fillMaxWidth(),
                                                    verticalAlignment = Alignment.CenterVertically,
                                                    horizontalArrangement = Arrangement.SpaceBetween,
                                                ) {
                                                    Text(
                                                        text = "${entry.displayName} (${formatBytes(entry.size)})",
                                                        style = MaterialTheme.typography.bodySmall,
                                                        maxLines = 1,
                                                        overflow = TextOverflow.Ellipsis,
                                                        modifier = Modifier.weight(1f),
                                                    )
                                                    IconButton(
                                                        onClick = { pickedItems = pickedItems.filterNot { it.uriString == entry.uriString } },
                                                        modifier = Modifier.size(28.dp),
                                                    ) {
                                                        Icon(Icons.Outlined.Close, contentDescription = "移除", modifier = Modifier.size(14.dp))
                                                    }
                                                }
                                            }
                                            if (pickedItems.size > 6) {
                                                Text(
                                                    text = "… 以及其余 ${pickedItems.size - 6} 项",
                                                    style = MaterialTheme.typography.labelSmall,
                                                    color = MaterialTheme.colorScheme.onSurfaceVariant,
                                                )
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }

                    // 3. Fixed Bound Target Devices (Multi-Select, Independent of Quick Drop)
                    Column(verticalArrangement = Arrangement.spacedBy(6.dp)) {
                        Row(
                            modifier = Modifier.fillMaxWidth(),
                            horizontalArrangement = Arrangement.SpaceBetween,
                            verticalAlignment = Alignment.CenterVertically,
                        ) {
                            Column(modifier = Modifier.weight(1f)) {
                                Text(
                                    text = "2. 固定同步设备（可多选，已选 ${selectedTargets.size} 台）",
                                    style = MaterialTheme.typography.titleSmall,
                                    fontWeight = FontWeight.SemiBold,
                                )
                                Text(
                                    text = "与快传发送目标完全独立；每次备份前实时校验设备是否在线",
                                    style = MaterialTheme.typography.labelSmall,
                                    color = MaterialTheme.colorScheme.onSurfaceVariant,
                                )
                            }
                            IconButton(onClick = { repo.refreshPeers(userInitiated = true) }) {
                                Icon(Icons.Outlined.Refresh, contentDescription = "刷新设备列表")
                            }
                        }

                        if (selectableTargets.isEmpty()) {
                            Surface(
                                shape = RoundedCornerShape(10.dp),
                                color = MaterialTheme.colorScheme.errorContainer.copy(alpha = 0.45f),
                            ) {
                                Text(
                                    text = "暂无已配对或已发现的设备。请先在「接收」或「发送」页扫码配对目标电脑 / NAS。",
                                    style = MaterialTheme.typography.bodySmall,
                                    modifier = Modifier.padding(10.dp),
                                )
                            }
                        } else {
                            Surface(
                                shape = RoundedCornerShape(12.dp),
                                border = BorderStroke(1.dp, MaterialTheme.colorScheme.outlineVariant),
                            ) {
                                Column {
                                    selectableTargets.forEachIndexed { idx, (ref, livePeer) ->
                                        val checked = ref.key in selectedTargets
                                        val statusLabel = when {
                                            livePeer?.unpaired == true -> "需重配"
                                            livePeer?.online == true -> livePeer.connSummary.ifBlank {
                                                if (livePeer.routeKind == "lan") "在线 · 局域网" else "在线 · 跨网"
                                            }
                                            livePeer?.checked == true -> "当前离线"
                                            else -> "未检测"
                                        }
                                        val statusColor = when {
                                            livePeer?.online == true -> Color(0xFF2E7D32)
                                            livePeer?.unpaired == true -> MaterialTheme.colorScheme.error
                                            else -> MaterialTheme.colorScheme.onSurfaceVariant
                                        }
                                        Row(
                                            modifier = Modifier
                                                .fillMaxWidth()
                                                .clickable {
                                                    selectedTargets = if (checked) {
                                                        selectedTargets - ref.key
                                                    } else {
                                                        selectedTargets + (ref.key to ref)
                                                    }
                                                }
                                                .padding(horizontal = 8.dp, vertical = 6.dp),
                                            verticalAlignment = Alignment.CenterVertically,
                                        ) {
                                            Checkbox(
                                                checked = checked,
                                                onCheckedChange = { isChecked ->
                                                    selectedTargets = if (isChecked) {
                                                        selectedTargets + (ref.key to ref)
                                                    } else {
                                                        selectedTargets - ref.key
                                                    }
                                                },
                                            )
                                            Column(modifier = Modifier.weight(1f)) {
                                                Text(
                                                    text = ref.name,
                                                    style = MaterialTheme.typography.bodyMedium,
                                                    fontWeight = FontWeight.Medium,
                                                    maxLines = 1,
                                                    overflow = TextOverflow.Ellipsis,
                                                )
                                                Text(
                                                    text = statusLabel,
                                                    style = MaterialTheme.typography.labelSmall,
                                                    color = statusColor,
                                                )
                                            }
                                        }
                                        if (idx < selectableTargets.lastIndex) {
                                            HorizontalDivider(color = MaterialTheme.colorScheme.outlineVariant.copy(alpha = 0.4f))
                                        }
                                    }
                                }
                            }
                        }
                    }

                    // 4. Task Name & Conflict Policy
                    Column(verticalArrangement = Arrangement.spacedBy(8.dp)) {
                        Text("3. 任务名称与冲突策略", style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.SemiBold)
                        OutlinedTextField(
                            value = taskName,
                            onValueChange = {
                                taskName = it
                                userEditedName = true
                                errorMsg = ""
                            },
                            label = { Text("任务名称（目标设备上的备份子目录名）") },
                            singleLine = true,
                            modifier = Modifier.fillMaxWidth(),
                        )

                        FlowRow(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                            listOf(
                                "keep_versions" to "保留历史版本",
                                "skip" to "同名跳过",
                                "overwrite" to "直接覆盖",
                            ).forEach { (mode, label) ->
                                FilterChip(
                                    selected = conflictMode == mode,
                                    onClick = { conflictMode = mode },
                                    label = { Text(label) },
                                )
                            }
                        }

                        if (conflictMode == "keep_versions") {
                            Row(
                                verticalAlignment = Alignment.CenterVertically,
                                horizontalArrangement = Arrangement.spacedBy(8.dp),
                            ) {
                                Text("单文件保留历史份数：", style = MaterialTheme.typography.bodySmall)
                                listOf(3, 5, 10, 20).forEach { count ->
                                    FilterChip(
                                        selected = maxVersions == count,
                                        onClick = { maxVersions = count },
                                        label = { Text("$count") },
                                    )
                                }
                            }
                        }
                    }

                    if (errorMsg.isNotBlank()) {
                        Text(
                            text = errorMsg,
                            style = MaterialTheme.typography.bodySmall,
                            color = MaterialTheme.colorScheme.error,
                        )
                    }
                }

                // Footer Save/Cancel
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    horizontalArrangement = Arrangement.End,
                    verticalAlignment = Alignment.CenterVertically,
                ) {
                    TextButton(onClick = onDismiss) {
                        Text("取消")
                    }
                    Spacer(Modifier.width(8.dp))
                    Button(
                        onClick = {
                            val draft = BackupTaskConfig(
                                id = initialTask?.id ?: UUID.randomUUID().toString(),
                                name = taskName,
                                sourceType = sourceType,
                                selectedBuckets = if (sourceType == BackupSourceType.ALBUM) selectedBuckets else emptySet(),
                                selectedBucketNames = if (sourceType == BackupSourceType.ALBUM) selectedBucketNames else emptyMap(),
                                includeVideos = includeVideos,
                                folderUri = if (sourceType == BackupSourceType.FOLDER) folderUri else "",
                                folderLabel = if (sourceType == BackupSourceType.FOLDER) folderLabel else "",
                                pickedItems = if (sourceType == BackupSourceType.PICKED_MEDIA) pickedItems else emptyList(),
                                targets = selectedTargets.values.toList(),
                                conflictMode = conflictMode,
                                maxVersions = maxVersions,
                                createdAt = initialTask?.createdAt ?: System.currentTimeMillis(),
                            )
                            val err = onSave(draft)
                            if (err != null) {
                                errorMsg = err
                            }
                        },
                    ) {
                        Text(if (isEdit) "保存修改" else "创建任务")
                    }
                }
            }
        }
    }
}

@Composable
private fun BackupPreflightDialog(
    prompt: BackupPreflightPrompt,
    onDismiss: () -> Unit,
    onRecheck: () -> Unit,
    onProceedOnlineOnly: () -> Unit,
) {
    AlertDialog(
        onDismissRequest = onDismiss,
        icon = {
            Icon(
                imageVector = if (prompt.allUnavailable) Icons.Outlined.CloudOff else Icons.Outlined.WarningAmber,
                contentDescription = null,
                tint = if (prompt.allUnavailable) MaterialTheme.colorScheme.error else Color(0xFFE65100),
            )
        },
        title = {
            Text(
                text = if (prompt.allUnavailable) "同步设备当前不在线" else "部分同步设备当前不在线",
            )
        },
        text = {
            Column(verticalArrangement = Arrangement.spacedBy(10.dp)) {
                Text(
                    text = if (prompt.allUnavailable) {
                        "任务「${prompt.taskName}」绑定的设备均不可达，请确认目标设备已打开 Drift 并处于联网状态："
                    } else {
                        "任务「${prompt.taskName}」部分目标当前不可达（离线设备下次上线时会自动补齐增量），是否仅备份到在线设备？"
                    },
                    style = MaterialTheme.typography.bodySmall,
                )

                Surface(
                    shape = RoundedCornerShape(10.dp),
                    color = MaterialTheme.colorScheme.surfaceVariant.copy(alpha = 0.5f),
                ) {
                    Column(
                        modifier = Modifier
                            .fillMaxWidth()
                            .padding(10.dp),
                        verticalArrangement = Arrangement.spacedBy(8.dp),
                    ) {
                        prompt.results.forEach { item ->
                            val (icon, tint, label) = when (item.status) {
                                "online" -> Triple(
                                    Icons.Outlined.CheckCircle,
                                    Color(0xFF2E7D32),
                                    item.connSummary.ifBlank { "在线" } + if (item.latencyMs > 0L) " · ${item.latencyMs}ms" else "",
                                )
                                "unpaired" -> Triple(
                                    Icons.Outlined.WarningAmber,
                                    MaterialTheme.colorScheme.error,
                                    "已取消配对，请重新扫码",
                                )
                                else -> Triple(
                                    Icons.Outlined.CloudOff,
                                    MaterialTheme.colorScheme.onSurfaceVariant,
                                    "离线或未开启接收服务",
                                )
                            }
                            Row(
                                verticalAlignment = Alignment.CenterVertically,
                                horizontalArrangement = Arrangement.spacedBy(8.dp),
                            ) {
                                Icon(icon, contentDescription = null, tint = tint, modifier = Modifier.size(18.dp))
                                Column(modifier = Modifier.weight(1f)) {
                                    Text(item.target.name, style = MaterialTheme.typography.bodyMedium, fontWeight = FontWeight.Medium)
                                    Text(label, style = MaterialTheme.typography.labelSmall, color = tint)
                                }
                            }
                        }
                    }
                }
            }
        },
        confirmButton = {
            if (!prompt.allUnavailable) {
                Button(onClick = onProceedOnlineOnly) {
                    Text("仅备份在线 (${prompt.onlineItems.size} 台)")
                }
            } else {
                Button(onClick = onRecheck) {
                    Text("重新检测")
                }
            }
        },
        dismissButton = {
            Row(horizontalArrangement = Arrangement.spacedBy(4.dp)) {
                if (!prompt.allUnavailable) {
                    TextButton(onClick = onRecheck) {
                        Text("重新检测")
                    }
                }
                TextButton(onClick = onDismiss) {
                    Text(if (prompt.allUnavailable) "关闭" else "取消")
                }
            }
        },
    )
}

@OptIn(ExperimentalLayoutApi::class)
@Composable
private fun BackupVersionsDialog(
    task: BackupTaskConfig,
    repo: DriftRepository,
    onShowToast: (String) -> Unit,
    onDismiss: () -> Unit,
) {
    val scope = rememberCoroutineScope()
    var selectedTarget by remember(task) { mutableStateOf(task.targets.firstOrNull()) }
    var loading by remember { mutableStateOf(false) }
    var error by remember { mutableStateOf("") }
    var resp by remember { mutableStateOf<BackupVersionsResponseDto?>(null) }

    fun reload(target: BackupTargetRef?) {
        if (target == null) return
        loading = true
        error = ""
        scope.launch {
            repo.loadRemoteBackupVersions(task, target)
                .onSuccess { resp = it }
                .onFailure { error = it.message ?: "读取远端历史版本失败" }
            loading = false
        }
    }

    LaunchedEffect(selectedTarget) {
        reload(selectedTarget)
    }

    AlertDialog(
        onDismissRequest = onDismiss,
        title = { Text("历史版本 · ${task.name}") },
        text = {
            Column(
                modifier = Modifier
                    .fillMaxWidth()
                    .heightIn(max = 420.dp),
                verticalArrangement = Arrangement.spacedBy(10.dp),
            ) {
                if (task.targets.size > 1) {
                    FlowRow(horizontalArrangement = Arrangement.spacedBy(6.dp)) {
                        task.targets.forEach { t ->
                            FilterChip(
                                selected = selectedTarget?.key == t.key,
                                onClick = { selectedTarget = t },
                                label = { Text(t.name) },
                            )
                        }
                    }
                } else if (selectedTarget != null) {
                    Text(
                        text = "目标设备：${selectedTarget!!.name}",
                        style = MaterialTheme.typography.labelMedium,
                        color = MaterialTheme.colorScheme.onSurfaceVariant,
                    )
                }

                when {
                    loading -> {
                        Box(
                            modifier = Modifier
                                .fillMaxWidth()
                                .height(120.dp),
                            contentAlignment = Alignment.Center,
                        ) {
                            CircularProgressIndicator()
                        }
                    }
                    error.isNotBlank() -> {
                        Text(error, color = MaterialTheme.colorScheme.error, style = MaterialTheme.typography.bodySmall)
                    }
                    resp == null || resp!!.versions.isEmpty() -> {
                        Text(
                            text = "该目标设备下暂无 .drift-versions 归档历史版本。",
                            style = MaterialTheme.typography.bodySmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                        )
                    }
                    else -> {
                        val current = resp!!
                        Text(
                            text = "共 ${current.count} 份历史副本，占用 ${formatBytes(current.totalBytes)}",
                            style = MaterialTheme.typography.labelMedium,
                        )
                        Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                            OutlinedButton(
                                onClick = {
                                    val t = selectedTarget ?: return@OutlinedButton
                                    scope.launch {
                                        repo.pruneRemoteBackupVersions(
                                            task,
                                            t,
                                            BackupPruneRequestDto(task = task.name, keepLast = task.maxVersions),
                                        ).onSuccess {
                                            onShowToast("已清理 ${it.deleted} 份，释放 ${formatBytes(it.freedBytes)}")
                                            reload(t)
                                        }.onFailure { onShowToast("清理失败: ${it.message}") }
                                    }
                                },
                            ) {
                                Text("保留最新 ${task.maxVersions} 份")
                            }
                            OutlinedButton(
                                onClick = {
                                    val t = selectedTarget ?: return@OutlinedButton
                                    scope.launch {
                                        repo.pruneRemoteBackupVersions(
                                            task,
                                            t,
                                            BackupPruneRequestDto(task = task.name, all = true),
                                        ).onSuccess {
                                            onShowToast("已清空 ${it.deleted} 份，释放 ${formatBytes(it.freedBytes)}")
                                            reload(t)
                                        }.onFailure { onShowToast("清空失败: ${it.message}") }
                                    }
                                },
                            ) {
                                Text("清空全部")
                            }
                        }

                        HorizontalDivider()

                        LazyColumn(
                            modifier = Modifier.weight(1f, fill = false),
                            verticalArrangement = Arrangement.spacedBy(6.dp),
                        ) {
                            items(current.versions, key = { it.versionPath }) { entry ->
                                Row(
                                    modifier = Modifier.fillMaxWidth(),
                                    verticalAlignment = Alignment.CenterVertically,
                                    horizontalArrangement = Arrangement.SpaceBetween,
                                ) {
                                    Column(modifier = Modifier.weight(1f)) {
                                        Text(
                                            text = entry.origRelPath,
                                            style = MaterialTheme.typography.bodySmall,
                                            fontWeight = FontWeight.Medium,
                                            maxLines = 1,
                                            overflow = TextOverflow.Ellipsis,
                                        )
                                        Text(
                                            text = "${entry.timestamp} · ${formatBytes(entry.size)}",
                                            style = MaterialTheme.typography.labelSmall,
                                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                                        )
                                    }
                                    IconButton(
                                        onClick = {
                                            val t = selectedTarget ?: return@IconButton
                                            scope.launch {
                                                repo.pruneRemoteBackupVersions(
                                                    task,
                                                    t,
                                                    BackupPruneRequestDto(task = task.name, paths = listOf(entry.versionPath)),
                                                ).onSuccess {
                                                    onShowToast("已删除 1 份历史版本")
                                                    reload(t)
                                                }.onFailure { onShowToast("删除失败: ${it.message}") }
                                            }
                                        },
                                        modifier = Modifier.size(32.dp),
                                    ) {
                                        Icon(
                                            Icons.Outlined.DeleteOutline,
                                            contentDescription = "删除此版本",
                                            modifier = Modifier.size(16.dp),
                                        )
                                    }
                                }
                            }
                        }
                    }
                }
            }
        },
        confirmButton = {
            TextButton(onClick = { reload(selectedTarget) }) {
                Text("刷新")
            }
        },
        dismissButton = {
            TextButton(onClick = onDismiss) {
                Text("关闭")
            }
        },
    )
}

@Composable
private fun IncomingBackupProgressBanner(progress: ProgressEventDto) {
    Card(
        modifier = Modifier.fillMaxWidth(),
        colors = CardDefaults.cardColors(containerColor = MaterialTheme.colorScheme.secondaryContainer),
    ) {
        Column(
            modifier = Modifier.padding(14.dp),
            verticalArrangement = Arrangement.spacedBy(6.dp),
        ) {
            Text(
                text = "正在接收增量备份「${progress.backupTask}」（来自 ${progress.peerName.ifBlank { "远端设备" }}）",
                style = MaterialTheme.typography.titleSmall,
                fontWeight = FontWeight.SemiBold,
            )
            LinearProgressIndicator(
                progress = { progress.percent.toFloat().coerceIn(0f, 1f) },
                modifier = Modifier.fillMaxWidth(),
            )
            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween,
            ) {
                Text(
                    text = progress.fileName.ifBlank { "${progress.fileIndex}/${progress.fileCount}" },
                    style = MaterialTheme.typography.bodySmall,
                    maxLines = 1,
                    overflow = TextOverflow.Ellipsis,
                    modifier = Modifier.weight(1f),
                )
                Spacer(Modifier.width(8.dp))
                Text(
                    text = if (progress.speedBps > 0.0) formatSpeed(progress.speedBps) else "${(progress.percent * 100).toInt()}%",
                    style = MaterialTheme.typography.labelSmall,
                )
            }
        }
    }
}

@OptIn(ExperimentalLayoutApi::class)
@Composable
private fun IncomingBackupCard(
    item: LocalIncomingBackupDto,
    locationLabel: String,
    hasTaskCustomDir: Boolean,
    dateFmt: SimpleDateFormat,
    onBrowseFiles: () -> Unit,
    onOpenVersions: () -> Unit,
    onPickCustomDir: () -> Unit,
    onResetCustomDir: () -> Unit,
    onDelete: () -> Unit,
) {
    val senderName = item.senderName.ifBlank { "未知来源设备" }

    Card(modifier = Modifier.fillMaxWidth()) {
        Column(
            modifier = Modifier.padding(14.dp),
            verticalArrangement = Arrangement.spacedBy(10.dp),
        ) {
            Row(
                modifier = Modifier.fillMaxWidth(),
                verticalAlignment = Alignment.CenterVertically,
                horizontalArrangement = Arrangement.SpaceBetween,
            ) {
                Row(
                    modifier = Modifier.weight(1f),
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.spacedBy(8.dp),
                ) {
                    Surface(
                        shape = RoundedCornerShape(8.dp),
                        color = Color(0xFF2E7D32).copy(alpha = 0.14f),
                    ) {
                        Row(
                            modifier = Modifier.padding(horizontal = 8.dp, vertical = 4.dp),
                            verticalAlignment = Alignment.CenterVertically,
                            horizontalArrangement = Arrangement.spacedBy(4.dp),
                        ) {
                            Icon(
                                Icons.Outlined.Download,
                                contentDescription = null,
                                tint = Color(0xFF2E7D32),
                                modifier = Modifier.size(14.dp),
                            )
                            Text(
                                text = "接收",
                                style = MaterialTheme.typography.labelSmall,
                                color = Color(0xFF2E7D32),
                                fontWeight = FontWeight.Medium,
                            )
                        }
                    }
                    Text(
                        text = item.task,
                        style = MaterialTheme.typography.titleMedium,
                        fontWeight = FontWeight.SemiBold,
                        maxLines = 1,
                        overflow = TextOverflow.Ellipsis,
                    )
                }
                IconButton(onClick = onDelete, modifier = Modifier.size(34.dp)) {
                    Icon(
                        Icons.Outlined.DeleteOutline,
                        contentDescription = "删除",
                        modifier = Modifier.size(18.dp),
                        tint = MaterialTheme.colorScheme.error,
                    )
                }
            }

            FlowRow(
                horizontalArrangement = Arrangement.spacedBy(6.dp),
                verticalArrangement = Arrangement.spacedBy(6.dp),
            ) {
                Surface(
                    shape = RoundedCornerShape(10.dp),
                    color = MaterialTheme.colorScheme.primaryContainer.copy(alpha = 0.7f),
                ) {
                    Text(
                        text = "来自：$senderName",
                        style = MaterialTheme.typography.labelSmall,
                        modifier = Modifier.padding(horizontal = 8.dp, vertical = 3.dp),
                    )
                }
                Surface(
                    shape = RoundedCornerShape(10.dp),
                    color = MaterialTheme.colorScheme.surfaceVariant,
                ) {
                    Text(
                        text = locationLabel,
                        style = MaterialTheme.typography.labelSmall,
                        modifier = Modifier.padding(horizontal = 8.dp, vertical = 3.dp),
                    )
                }
                if (item.versionCount > 0) {
                    Surface(
                        shape = RoundedCornerShape(10.dp),
                        color = Color(0xFFF59E0B).copy(alpha = 0.18f),
                    ) {
                        Text(
                            text = "${item.versionCount} 份历史 (${formatBytes(item.versionBytes)})",
                            style = MaterialTheme.typography.labelSmall,
                            color = Color(0xFFB45309),
                            modifier = Modifier.padding(horizontal = 8.dp, vertical = 3.dp),
                        )
                    }
                }
            }

            Column(verticalArrangement = Arrangement.spacedBy(2.dp)) {
                Text(
                    text = "已保存 ${item.fileCount} 个文件 · 共 ${formatBytes(item.totalBytes)}",
                    style = MaterialTheme.typography.bodySmall,
                )
                if (item.lastReceivedAt > 0L) {
                    Text(
                        text = "上次接收 ${dateFmt.format(Date(item.lastReceivedAt))} · 新增 ${item.lastReceivedCount} 项，跳过 ${item.lastSkippedCount} 项",
                        style = MaterialTheme.typography.labelSmall,
                        color = MaterialTheme.colorScheme.onSurfaceVariant,
                    )
                }
            }

            HorizontalDivider(color = MaterialTheme.colorScheme.outlineVariant.copy(alpha = 0.5f))

            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.spacedBy(6.dp),
                verticalAlignment = Alignment.CenterVertically,
            ) {
                Button(
                    onClick = onBrowseFiles,
                    modifier = Modifier.weight(1.05f),
                    contentPadding = PaddingValues(horizontal = 8.dp, vertical = 8.dp),
                ) {
                    Icon(Icons.Outlined.FolderOpen, contentDescription = null, modifier = Modifier.size(16.dp))
                    Spacer(Modifier.width(4.dp))
                    Text("浏览文件", maxLines = 1)
                }
                OutlinedButton(
                    onClick = onOpenVersions,
                    modifier = Modifier.weight(1f),
                    contentPadding = PaddingValues(horizontal = 6.dp, vertical = 8.dp),
                ) {
                    Icon(Icons.Outlined.History, contentDescription = null, modifier = Modifier.size(16.dp))
                    Spacer(Modifier.width(3.dp))
                    Text("历史/恢复", maxLines = 1)
                }
                TextButton(
                    onClick = onPickCustomDir,
                    contentPadding = PaddingValues(horizontal = 6.dp, vertical = 8.dp),
                ) {
                    Text("改位置", maxLines = 1)
                }
                if (hasTaskCustomDir) {
                    TextButton(
                        onClick = onResetCustomDir,
                        contentPadding = PaddingValues(horizontal = 4.dp, vertical = 8.dp),
                    ) {
                        Text("默认", maxLines = 1)
                    }
                }
            }
        }
    }
}

@Composable
private fun LocalBackupFileBrowserDialog(
    incoming: LocalIncomingBackupDto,
    repo: DriftRepository,
    onShowToast: (String) -> Unit,
    onDismiss: () -> Unit,
) {
    val scope = rememberCoroutineScope()
    var currentSubDir by remember { mutableStateOf("") }
    var loading by remember { mutableStateOf(false) }
    var error by remember { mutableStateOf("") }
    var entries by remember { mutableStateOf<List<LocalBackupFileEntryDto>>(emptyList()) }

    fun loadDir(sub: String) {
        loading = true
        error = ""
        scope.launch {
            repo.listLocalBackupFiles(incoming.task, sub)
                .onSuccess { entries = it }
                .onFailure { error = it.message ?: "读取目录失败" }
            loading = false
        }
    }

    LaunchedEffect(incoming.task, currentSubDir) {
        loadDir(currentSubDir)
    }

    AlertDialog(
        onDismissRequest = onDismiss,
        title = {
            Row(
                verticalAlignment = Alignment.CenterVertically,
                horizontalArrangement = Arrangement.spacedBy(6.dp),
            ) {
                if (currentSubDir.isNotBlank()) {
                    IconButton(
                        onClick = {
                            currentSubDir = currentSubDir.substringBeforeLast('/', "")
                        },
                        modifier = Modifier.size(30.dp),
                    ) {
                        Icon(Icons.AutoMirrored.Outlined.ArrowBack, contentDescription = "返回上级")
                    }
                }
                Column {
                    Text("浏览备份 · ${incoming.task}", maxLines = 1, overflow = TextOverflow.Ellipsis)
                    Text(
                        text = if (currentSubDir.isBlank()) "/" else "/$currentSubDir",
                        style = MaterialTheme.typography.labelSmall,
                        color = MaterialTheme.colorScheme.onSurfaceVariant,
                    )
                }
            }
        },
        text = {
            Column(
                modifier = Modifier
                    .fillMaxWidth()
                    .heightIn(max = 420.dp),
                verticalArrangement = Arrangement.spacedBy(8.dp),
            ) {
                when {
                    loading -> {
                        Box(
                            modifier = Modifier
                                .fillMaxWidth()
                                .height(120.dp),
                            contentAlignment = Alignment.Center,
                        ) {
                            CircularProgressIndicator()
                        }
                    }
                    error.isNotBlank() -> {
                        Text(error, color = MaterialTheme.colorScheme.error, style = MaterialTheme.typography.bodySmall)
                    }
                    entries.isEmpty() -> {
                        Text("此目录暂无文件。", style = MaterialTheme.typography.bodySmall, color = MaterialTheme.colorScheme.onSurfaceVariant)
                    }
                    else -> {
                        LazyColumn(verticalArrangement = Arrangement.spacedBy(4.dp)) {
                            items(entries, key = { it.relPath }) { entry ->
                                Row(
                                    modifier = Modifier
                                        .fillMaxWidth()
                                        .clickable {
                                            if (entry.isDir) {
                                                currentSubDir = entry.relPath
                                            } else {
                                                val ok = repo.storage.openLocalFile(entry.absPath)
                                                if (!ok) onShowToast("未找到可打开该文件的应用")
                                            }
                                        }
                                        .padding(vertical = 6.dp, horizontal = 4.dp),
                                    verticalAlignment = Alignment.CenterVertically,
                                    horizontalArrangement = Arrangement.spacedBy(8.dp),
                                ) {
                                    Icon(
                                        imageVector = if (entry.isDir) Icons.Outlined.Folder else Icons.Outlined.Description,
                                        contentDescription = null,
                                        tint = if (entry.isDir) MaterialTheme.colorScheme.primary else MaterialTheme.colorScheme.onSurfaceVariant,
                                        modifier = Modifier.size(20.dp),
                                    )
                                    Column(modifier = Modifier.weight(1f)) {
                                        Text(
                                            text = entry.name,
                                            style = MaterialTheme.typography.bodySmall,
                                            fontWeight = if (entry.isDir) FontWeight.Medium else FontWeight.Normal,
                                            maxLines = 1,
                                            overflow = TextOverflow.Ellipsis,
                                        )
                                        if (!entry.isDir) {
                                            Text(
                                                text = formatBytes(entry.size),
                                                style = MaterialTheme.typography.labelSmall,
                                                color = MaterialTheme.colorScheme.onSurfaceVariant,
                                            )
                                        }
                                    }
                                    if (!entry.isDir) {
                                        IconButton(
                                            onClick = {
                                                val ok = repo.storage.shareLocalFile(entry.absPath)
                                                if (!ok) onShowToast("无法分享该文件")
                                            },
                                            modifier = Modifier.size(32.dp),
                                        ) {
                                            Icon(Icons.Outlined.Share, contentDescription = "分享", modifier = Modifier.size(16.dp))
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        },
        confirmButton = {
            TextButton(onClick = { loadDir(currentSubDir) }) {
                Text("刷新")
            }
        },
        dismissButton = {
            TextButton(onClick = onDismiss) {
                Text("关闭")
            }
        },
    )
}

@Composable
private fun LocalBackupVersionsDialog(
    incoming: LocalIncomingBackupDto,
    repo: DriftRepository,
    onShowToast: (String) -> Unit,
    onDismiss: () -> Unit,
) {
    val scope = rememberCoroutineScope()
    var loading by remember { mutableStateOf(false) }
    var error by remember { mutableStateOf("") }
    var resp by remember { mutableStateOf<BackupVersionsResponseDto?>(null) }

    fun reload() {
        loading = true
        error = ""
        scope.launch {
            repo.loadLocalBackupVersions(incoming.task)
                .onSuccess { resp = it }
                .onFailure { error = it.message ?: "读取本地历史版本失败" }
            loading = false
        }
    }

    LaunchedEffect(incoming.task) {
        reload()
    }

    AlertDialog(
        onDismissRequest = onDismiss,
        title = { Text("本地历史版本 · ${incoming.task}") },
        text = {
            Column(
                modifier = Modifier
                    .fillMaxWidth()
                    .heightIn(max = 420.dp),
                verticalArrangement = Arrangement.spacedBy(10.dp),
            ) {
                when {
                    loading -> {
                        Box(
                            modifier = Modifier
                                .fillMaxWidth()
                                .height(120.dp),
                            contentAlignment = Alignment.Center,
                        ) {
                            CircularProgressIndicator()
                        }
                    }
                    error.isNotBlank() -> {
                        Text(error, color = MaterialTheme.colorScheme.error, style = MaterialTheme.typography.bodySmall)
                    }
                    resp == null || resp!!.versions.isEmpty() -> {
                        Text(
                            text = "本地 .drift-versions 暂无归档历史版本。",
                            style = MaterialTheme.typography.bodySmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                        )
                    }
                    else -> {
                        val current = resp!!
                        Text(
                            text = "共 ${current.count} 份历史副本，占用 ${formatBytes(current.totalBytes)}（恢复时会自动先归档当前版本）",
                            style = MaterialTheme.typography.labelSmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                        )
                        Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                            OutlinedButton(
                                onClick = {
                                    scope.launch {
                                        repo.pruneLocalBackupVersions(
                                            BackupPruneRequestDto(task = incoming.task, keepLast = 5),
                                        ).onSuccess {
                                            onShowToast("已清理 ${it.deleted} 份，释放 ${formatBytes(it.freedBytes)}")
                                            reload()
                                        }.onFailure { onShowToast("清理失败: ${it.message}") }
                                    }
                                },
                            ) {
                                Text("保留最新 5 份")
                            }
                            OutlinedButton(
                                onClick = {
                                    scope.launch {
                                        repo.pruneLocalBackupVersions(
                                            BackupPruneRequestDto(task = incoming.task, all = true),
                                        ).onSuccess {
                                            onShowToast("已清空 ${it.deleted} 份，释放 ${formatBytes(it.freedBytes)}")
                                            reload()
                                        }.onFailure { onShowToast("清空失败: ${it.message}") }
                                    }
                                },
                            ) {
                                Text("清空全部")
                            }
                        }

                        HorizontalDivider()

                        LazyColumn(
                            modifier = Modifier.weight(1f, fill = false),
                            verticalArrangement = Arrangement.spacedBy(6.dp),
                        ) {
                            items(current.versions, key = { it.versionPath }) { entry ->
                                Row(
                                    modifier = Modifier.fillMaxWidth(),
                                    verticalAlignment = Alignment.CenterVertically,
                                    horizontalArrangement = Arrangement.SpaceBetween,
                                ) {
                                    Column(modifier = Modifier.weight(1f)) {
                                        Text(
                                            text = entry.origRelPath,
                                            style = MaterialTheme.typography.bodySmall,
                                            fontWeight = FontWeight.Medium,
                                            maxLines = 1,
                                            overflow = TextOverflow.Ellipsis,
                                        )
                                        Text(
                                            text = "${entry.timestamp} · ${formatBytes(entry.size)}",
                                            style = MaterialTheme.typography.labelSmall,
                                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                                        )
                                    }
                                    IconButton(
                                        onClick = {
                                            scope.launch {
                                                repo.restoreLocalBackupVersion(incoming.task, entry.versionPath)
                                                    .onSuccess { orig ->
                                                        onShowToast("已无损恢复至 $orig")
                                                        reload()
                                                    }
                                                    .onFailure { onShowToast("恢复失败: ${it.message}") }
                                            }
                                        },
                                        modifier = Modifier.size(32.dp),
                                    ) {
                                        Icon(
                                            Icons.Outlined.Restore,
                                            contentDescription = "恢复此版本",
                                            tint = MaterialTheme.colorScheme.primary,
                                            modifier = Modifier.size(18.dp),
                                        )
                                    }
                                    IconButton(
                                        onClick = {
                                            scope.launch {
                                                repo.pruneLocalBackupVersions(
                                                    BackupPruneRequestDto(task = incoming.task, paths = listOf(entry.versionPath)),
                                                ).onSuccess {
                                                    onShowToast("已删除 1 份历史版本")
                                                    reload()
                                                }.onFailure { onShowToast("删除失败: ${it.message}") }
                                            }
                                        },
                                        modifier = Modifier.size(32.dp),
                                    ) {
                                        Icon(
                                            Icons.Outlined.DeleteOutline,
                                            contentDescription = "删除此版本",
                                            modifier = Modifier.size(16.dp),
                                        )
                                    }
                                }
                            }
                        }
                    }
                }
            }
        },
        confirmButton = {
            TextButton(onClick = { reload() }) {
                Text("刷新")
            }
        },
        dismissButton = {
            TextButton(onClick = onDismiss) {
                Text("关闭")
            }
        },
    )
}
