package com.drift.drop.ui.screens

import androidx.activity.compose.rememberLauncherForActivityResult
import androidx.activity.result.PickVisualMediaRequest
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.foundation.BorderStroke
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.PaddingValues
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.automirrored.outlined.InsertDriveFile
import androidx.compose.material.icons.automirrored.outlined.Send
import androidx.compose.material.icons.outlined.Add
import androidx.compose.material.icons.outlined.BookmarkBorder
import androidx.compose.material.icons.outlined.CheckCircle
import androidx.compose.material.icons.outlined.Close
import androidx.compose.material.icons.outlined.ContentPaste
import androidx.compose.material.icons.outlined.DeleteOutline
import androidx.compose.material.icons.outlined.FolderOpen
import androidx.compose.material.icons.outlined.PhotoLibrary
import androidx.compose.material.icons.outlined.QrCodeScanner
import androidx.compose.material.icons.outlined.Refresh
import androidx.compose.material3.Button
import androidx.compose.material3.CircularProgressIndicator
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.FilledTonalButton
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.SegmentedButton
import androidx.compose.material3.SegmentedButtonDefaults
import androidx.compose.material3.SingleChoiceSegmentedButtonRow
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.material3.pulltorefresh.PullToRefreshBox
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableIntStateOf
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.alpha
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import com.drift.drop.data.DriftRepository
import com.drift.drop.data.UnifiedPeer
import com.drift.drop.data.formatBytes
import com.drift.drop.ui.components.AddPeerDialog
import com.drift.drop.ui.components.DriftCard
import com.drift.drop.ui.components.QrScannerDialog
import com.drift.drop.ui.components.StatusDot
import com.drift.drop.ui.components.StatusPill
import com.drift.drop.ui.components.TransferProgressCard
import com.drift.drop.ui.components.readTextFromClipboard
import com.drift.drop.ui.components.truncateMiddle
import com.drift.drop.ui.theme.LocalDriftColors

@OptIn(ExperimentalMaterial3Api::class)
@Composable
fun SendScreen(
    repo: DriftRepository,
    onRequestNotificationPermission: () -> Unit,
) {
    val peers by repo.unifiedPeers.collectAsState()
    val selectedTargets by repo.selectedTargets.collectAsState()
    val isScanning by repo.isScanning.collectAsState()
    val probingPeers by repo.probingPeers.collectAsState()
    val lanAutoDiscoveryActive by repo.lanAutoDiscoveryActive.collectAsState()
    val isPairing by repo.isPairing.collectAsState()
    val pendingFiles by repo.pendingFiles.collectAsState()
    val sendProgress by repo.sendProgress.collectAsState()
    val activeSendTaskId by repo.activeSendTaskId.collectAsState()
    val sharedTextDraft by repo.sharedTextDraft.collectAsState()

    var sendMode by rememberSaveable { mutableIntStateOf(0) } // 0 = files, 1 = text
    var textInput by rememberSaveable { mutableStateOf("") }
    var showAddPeerDialog by remember { mutableStateOf(false) }
    var showQrScanner by remember { mutableStateOf(false) }

    LaunchedEffect(sharedTextDraft) {
        val draft = sharedTextDraft
        if (!draft.isNullOrBlank()) {
            sendMode = 1
            textInput = draft
            repo.consumeSharedTextDraft()
        }
    }

    val context = LocalContext.current
    val extra = LocalDriftColors.current

    val photoPicker = rememberLauncherForActivityResult(
        contract = ActivityResultContracts.PickMultipleVisualMedia(maxItems = 50),
    ) { uris ->
        repo.addPendingUris(uris)
    }
    val filePicker = rememberLauncherForActivityResult(
        contract = ActivityResultContracts.OpenMultipleDocuments(),
    ) { uris ->
        repo.addPendingUris(uris)
    }
    val folderPicker = rememberLauncherForActivityResult(
        contract = ActivityResultContracts.OpenDocumentTree(),
    ) { treeUri ->
        if (treeUri != null) repo.addPendingFolder(treeUri)
    }

    val selectedOnlineCount = peers.count { it.online && it.addr in selectedTargets }
    val onlineCount = peers.count { it.online }

    PullToRefreshBox(
        isRefreshing = isScanning,
        onRefresh = { repo.refreshPeers(userInitiated = true) },
        modifier = Modifier.fillMaxSize(),
    ) {
        LazyColumn(
            modifier = Modifier.fillMaxSize(),
            contentPadding = PaddingValues(16.dp),
            verticalArrangement = Arrangement.spacedBy(14.dp),
        ) {
            item {
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.spacedBy(8.dp),
                ) {
                    Column(modifier = Modifier.weight(1f)) {
                        Text(
                            text = "极速快传",
                            style = MaterialTheme.typography.headlineSmall,
                            fontWeight = FontWeight.Bold,
                            maxLines = 1,
                            overflow = TextOverflow.Ellipsis,
                        )
                        Text(
                            text = "局域网直连 · Tailcat 跨网 P2P",
                            style = MaterialTheme.typography.bodySmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                            maxLines = 1,
                            overflow = TextOverflow.Ellipsis,
                        )
                    }
                    Row(
                        verticalAlignment = Alignment.CenterVertically,
                        horizontalArrangement = Arrangement.spacedBy(2.dp),
                    ) {
                        StatusPill(
                            text = "在线 $onlineCount",
                            bg = if (onlineCount > 0) extra.pillGreenBg else extra.pillGrayBg,
                            fg = if (onlineCount > 0) extra.pillGreenFg else extra.pillGrayFg,
                        )
                        IconButton(
                            onClick = { showQrScanner = true },
                            enabled = !isPairing,
                            modifier = Modifier.size(40.dp),
                        ) {
                            if (isPairing) {
                                CircularProgressIndicator(modifier = Modifier.size(18.dp), strokeWidth = 2.dp)
                            } else {
                                Icon(Icons.Outlined.QrCodeScanner, contentDescription = "扫码配对设备")
                            }
                        }
                        IconButton(
                            onClick = { showAddPeerDialog = true },
                            modifier = Modifier.size(40.dp),
                        ) {
                            Icon(Icons.Outlined.Add, contentDescription = "添加常用设备")
                        }
                    }
                }
            }

            // Active transfer progress card
            sendProgress?.let { prog ->
                item {
                    TransferProgressCard(
                        progress = prog,
                        showControls = true,
                        onTogglePause = { repo.togglePauseSend() },
                        onCancel = { repo.cancelSend() },
                    )
                }
            }

            // Target devices card
            item {
                DriftCard {
                    Row(
                        modifier = Modifier.fillMaxWidth(),
                        horizontalArrangement = Arrangement.spacedBy(8.dp),
                        verticalAlignment = Alignment.CenterVertically,
                    ) {
                        Column(
                            modifier = Modifier.weight(1f),
                            verticalArrangement = Arrangement.spacedBy(2.dp),
                        ) {
                            Row(
                                verticalAlignment = Alignment.CenterVertically,
                                horizontalArrangement = Arrangement.spacedBy(6.dp),
                            ) {
                                Text(
                                    text = "目标设备",
                                    style = MaterialTheme.typography.titleSmall,
                                    fontWeight = FontWeight.SemiBold,
                                    maxLines = 1,
                                )
                                if (selectedOnlineCount > 0) {
                                    StatusPill(
                                        text = "已选 $selectedOnlineCount 台",
                                        bg = extra.pillBlueBg,
                                        fg = extra.pillBlueFg,
                                    )
                                }
                            }
                            Text(
                                text = if (lanAutoDiscoveryActive) {
                                    "局域网自动发现中 · 可多选群发"
                                } else {
                                    "可多选群发 · 下拉或点刷新探测远端"
                                },
                                style = MaterialTheme.typography.labelSmall,
                                color = MaterialTheme.colorScheme.onSurfaceVariant,
                                maxLines = 1,
                                overflow = TextOverflow.Ellipsis,
                            )
                        }
                        FilledTonalButton(
                            onClick = { repo.refreshPeers(userInitiated = true) },
                            enabled = !isScanning,
                            contentPadding = PaddingValues(horizontal = 12.dp, vertical = 6.dp),
                        ) {
                            if (isScanning) {
                                CircularProgressIndicator(
                                    modifier = Modifier.size(15.dp),
                                    strokeWidth = 2.dp,
                                )
                                Spacer(Modifier.width(6.dp))
                                Text("探测中…", maxLines = 1)
                            } else {
                                Icon(
                                    imageVector = Icons.Outlined.Refresh,
                                    contentDescription = null,
                                    modifier = Modifier.size(16.dp),
                                )
                                Spacer(Modifier.width(4.dp))
                                Text("刷新", maxLines = 1)
                            }
                        }
                    }

                    if (peers.isEmpty()) {
                        Surface(
                            color = extra.subtleSurface,
                            shape = RoundedCornerShape(10.dp),
                            modifier = Modifier.fillMaxWidth(),
                        ) {
                            Column(
                                modifier = Modifier.padding(18.dp),
                                horizontalAlignment = Alignment.CenterHorizontally,
                                verticalArrangement = Arrangement.spacedBy(8.dp),
                            ) {
                                Text(
                                    text = if (isScanning) "正在扫描局域网并探测常用设备…" else "暂未发现设备",
                                    style = MaterialTheme.typography.bodyMedium,
                                    fontWeight = FontWeight.Medium,
                                )
                                Text(
                                    text = "同局域网开启接收服务的设备会自动出现；跨网设备可点击右上角扫码配对或 + 添加",
                                    style = MaterialTheme.typography.bodySmall,
                                    color = MaterialTheme.colorScheme.onSurfaceVariant,
                                )
                                if (!isScanning) {
                                    FilledTonalButton(
                                        onClick = { repo.refreshPeers(userInitiated = true) },
                                        contentPadding = PaddingValues(horizontal = 16.dp, vertical = 8.dp),
                                    ) {
                                        Icon(
                                            imageVector = Icons.Outlined.Refresh,
                                            contentDescription = null,
                                            modifier = Modifier.size(16.dp),
                                        )
                                        Spacer(Modifier.width(6.dp))
                                        Text("立即刷新")
                                    }
                                }
                            }
                        }
                    } else {
                        Column(verticalArrangement = Arrangement.spacedBy(8.dp)) {
                            peers.forEach { peer ->
                                val isPeerProbing = peer.key in probingPeers ||
                                    (isScanning && peer.isSaved && !peer.online && !peer.unpaired)
                                PeerRowCard(
                                    peer = peer,
                                    selected = peer.online && !peer.unpaired && peer.addr in selectedTargets,
                                    isProbing = isPeerProbing,
                                    onToggle = {
                                        when {
                                            peer.unpaired -> showQrScanner = true
                                            peer.online -> repo.togglePeerSelection(peer)
                                            peer.isSaved -> repo.probePeer(peer)
                                        }
                                    },
                                    onProbe = { repo.probePeer(peer) },
                                    onSaveLanPeer = { repo.addSavedPeer(peer.name, peer.addr) },
                                    onDeleteSaved = { repo.removeSavedPeer(peer.addr) },
                                )
                            }
                        }
                    }
                }
            }

        // Send content card (Files vs Text)
        item {
            DriftCard {
                SingleChoiceSegmentedButtonRow(modifier = Modifier.fillMaxWidth()) {
                    SegmentedButton(
                        selected = sendMode == 0,
                        onClick = { sendMode = 0 },
                        shape = SegmentedButtonDefaults.itemShape(index = 0, count = 2),
                    ) {
                        Text("文件 / 照片")
                    }
                    SegmentedButton(
                        selected = sendMode == 1,
                        onClick = { sendMode = 1 },
                        shape = SegmentedButtonDefaults.itemShape(index = 1, count = 2),
                    ) {
                        Text("文本 / 剪贴板")
                    }
                }

                if (sendMode == 0) {
                    Row(
                        modifier = Modifier.fillMaxWidth(),
                        horizontalArrangement = Arrangement.spacedBy(8.dp),
                    ) {
                        FilledTonalButton(
                            onClick = {
                                photoPicker.launch(
                                    PickVisualMediaRequest(ActivityResultContracts.PickVisualMedia.ImageAndVideo),
                                )
                            },
                            modifier = Modifier.weight(1f),
                            contentPadding = PaddingValues(horizontal = 8.dp, vertical = 10.dp),
                        ) {
                            Icon(Icons.Outlined.PhotoLibrary, contentDescription = null, modifier = Modifier.size(17.dp))
                            Spacer(Modifier.width(4.dp))
                            Text("相册", maxLines = 1)
                        }
                        FilledTonalButton(
                            onClick = { filePicker.launch(arrayOf("*/*")) },
                            modifier = Modifier.weight(1f),
                            contentPadding = PaddingValues(horizontal = 8.dp, vertical = 10.dp),
                        ) {
                            Icon(Icons.AutoMirrored.Outlined.InsertDriveFile, contentDescription = null, modifier = Modifier.size(17.dp))
                            Spacer(Modifier.width(4.dp))
                            Text("文件", maxLines = 1)
                        }
                        FilledTonalButton(
                            onClick = { folderPicker.launch(null) },
                            modifier = Modifier.weight(1f),
                            contentPadding = PaddingValues(horizontal = 8.dp, vertical = 10.dp),
                        ) {
                            Icon(Icons.Outlined.FolderOpen, contentDescription = null, modifier = Modifier.size(17.dp))
                            Spacer(Modifier.width(4.dp))
                            Text("文件夹", maxLines = 1)
                        }
                    }

                    if (pendingFiles.isNotEmpty()) {
                        val totalBytes = pendingFiles.sumOf { it.size }
                        Row(
                            modifier = Modifier.fillMaxWidth(),
                            horizontalArrangement = Arrangement.SpaceBetween,
                            verticalAlignment = Alignment.CenterVertically,
                        ) {
                            Text(
                                text = "待发队列：${pendingFiles.size} 项 · ${formatBytes(totalBytes)}",
                                style = MaterialTheme.typography.labelMedium,
                                color = MaterialTheme.colorScheme.onSurfaceVariant,
                            )
                            TextButton(onClick = { repo.clearPendingFiles() }) {
                                Text("清空")
                            }
                        }
                        Column(verticalArrangement = Arrangement.spacedBy(6.dp)) {
                            pendingFiles.forEach { item ->
                                Surface(
                                    color = extra.subtleSurface,
                                    shape = RoundedCornerShape(10.dp),
                                    modifier = Modifier.fillMaxWidth(),
                                ) {
                                    Row(
                                        modifier = Modifier.padding(horizontal = 12.dp, vertical = 8.dp),
                                        verticalAlignment = Alignment.CenterVertically,
                                    ) {
                                        Column(modifier = Modifier.weight(1f)) {
                                            Text(
                                                text = item.relPath,
                                                style = MaterialTheme.typography.bodySmall,
                                                fontWeight = FontWeight.Medium,
                                                maxLines = 1,
                                                overflow = TextOverflow.Ellipsis,
                                            )
                                            Text(
                                                text = formatBytes(item.size),
                                                style = MaterialTheme.typography.labelSmall,
                                                color = MaterialTheme.colorScheme.onSurfaceVariant,
                                            )
                                        }
                                        IconButton(
                                            onClick = { repo.removePendingFile(item.id) },
                                            modifier = Modifier.size(32.dp),
                                        ) {
                                            Icon(Icons.Outlined.Close, contentDescription = "移除", modifier = Modifier.size(16.dp))
                                        }
                                    }
                                }
                            }
                        }
                    }

                    Button(
                        onClick = {
                            onRequestNotificationPermission()
                            repo.startSendingFiles()
                        },
                        enabled = activeSendTaskId == null && pendingFiles.isNotEmpty() && selectedOnlineCount > 0,
                        modifier = Modifier
                            .fillMaxWidth()
                            .height(48.dp),
                    ) {
                        Icon(Icons.AutoMirrored.Outlined.Send, contentDescription = null, modifier = Modifier.size(18.dp))
                        Spacer(Modifier.width(8.dp))
                        Text(
                            text = if (activeSendTaskId != null) {
                                "正在发送中…"
                            } else if (selectedOnlineCount > 1) {
                                "群发给 $selectedOnlineCount 台设备"
                            } else {
                                "立即发送"
                            },
                            fontWeight = FontWeight.SemiBold,
                        )
                    }
                } else {
                    OutlinedTextField(
                        value = textInput,
                        onValueChange = { textInput = it },
                        label = { Text("输入文本、链接或代码片段") },
                        minLines = 4,
                        maxLines = 8,
                        modifier = Modifier.fillMaxWidth(),
                    )
                    Row(
                        modifier = Modifier.fillMaxWidth(),
                        horizontalArrangement = Arrangement.spacedBy(10.dp),
                    ) {
                        OutlinedButton(
                            onClick = {
                                val clip = readTextFromClipboard(context)
                                if (clip.isNotBlank()) textInput = clip
                            },
                            modifier = Modifier.weight(1f),
                        ) {
                            Icon(Icons.Outlined.ContentPaste, contentDescription = null, modifier = Modifier.size(18.dp))
                            Spacer(Modifier.width(6.dp))
                            Text("粘贴剪贴板")
                        }
                        Button(
                            onClick = {
                                repo.sendText(textInput) { textInput = "" }
                            },
                            enabled = textInput.isNotBlank() && selectedOnlineCount > 0,
                            modifier = Modifier.weight(1f),
                        ) {
                            Icon(Icons.AutoMirrored.Outlined.Send, contentDescription = null, modifier = Modifier.size(18.dp))
                            Spacer(Modifier.width(6.dp))
                            Text("发送文本")
                        }
                    }
                }
            }
        }
        } // end LazyColumn
    } // end PullToRefreshBox

    if (showAddPeerDialog) {
        AddPeerDialog(
            onDismiss = { showAddPeerDialog = false },
            onAdd = { name, addr -> repo.addSavedPeer(name, addr) },
        )
    }

    if (showQrScanner) {
        QrScannerDialog(
            onScanned = { raw ->
                showQrScanner = false
                repo.importPeerFromQr(raw)
            },
            onDismiss = { showQrScanner = false },
        )
    }
}

@Composable
private fun PeerRowCard(
    peer: UnifiedPeer,
    selected: Boolean,
    isProbing: Boolean,
    onToggle: () -> Unit,
    onProbe: () -> Unit,
    onSaveLanPeer: () -> Unit,
    onDeleteSaved: () -> Unit,
) {
    val extra = LocalDriftColors.current
    val border = if (selected) {
        BorderStroke(1.5.dp, MaterialTheme.colorScheme.primary)
    } else {
        BorderStroke(1.dp, MaterialTheme.colorScheme.outline)
    }
    val bg = if (selected) extra.pillBlueBg else extra.subtleSurface
    val clickable = peer.online || peer.unpaired || (peer.isSaved && !isProbing)

    Surface(
        shape = RoundedCornerShape(11.dp),
        color = bg,
        border = border,
        modifier = Modifier
            .fillMaxWidth()
            .alpha(if (peer.online || peer.unpaired || isProbing) 1f else 0.78f)
            .clickable(enabled = clickable, onClick = onToggle),
    ) {
        Row(
            modifier = Modifier.padding(horizontal = 12.dp, vertical = 10.dp),
            verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.spacedBy(10.dp),
        ) {
            when {
                isProbing -> CircularProgressIndicator(
                    modifier = Modifier.size(18.dp),
                    strokeWidth = 2.dp,
                )
                selected -> Icon(
                    imageVector = Icons.Outlined.CheckCircle,
                    contentDescription = "已选中",
                    tint = MaterialTheme.colorScheme.primary,
                    modifier = Modifier.size(20.dp),
                )
                else -> StatusDot(online = peer.online)
            }

            Column(modifier = Modifier.weight(1f), verticalArrangement = Arrangement.spacedBy(2.dp)) {
                Row(verticalAlignment = Alignment.CenterVertically, horizontalArrangement = Arrangement.spacedBy(6.dp)) {
                    Text(
                        text = peer.name,
                        style = MaterialTheme.typography.bodyMedium,
                        fontWeight = FontWeight.SemiBold,
                        maxLines = 1,
                        overflow = TextOverflow.Ellipsis,
                        modifier = Modifier.weight(1f, fill = false),
                    )
                    when {
                        peer.unpaired -> StatusPill("配对失效 · 点此重扫", extra.pillRedBg, extra.pillRedFg)
                        peer.online && peer.routeKind == "lan" -> StatusPill("局域网直连", extra.pillGreenBg, extra.pillGreenFg)
                        peer.online && peer.connSummary.startsWith("P2P") -> StatusPill("P2P 直连", extra.pillGreenBg, extra.pillGreenFg)
                        peer.online && (peer.connSummary.contains("DERP") || peer.connSummary.contains("中继")) -> StatusPill(peer.connSummary.substringBefore(" ("), extra.pillGrayBg, extra.pillGrayFg)
                        peer.online && peer.routeKind == "tailcat" -> StatusPill("跨网 P2P", extra.pillBlueBg, extra.pillBlueFg)
                        peer.isTailcat && peer.isLan -> StatusPill("智能双路", extra.pillGrayBg, extra.pillGrayFg)
                        peer.isTailcat -> StatusPill("跨网", extra.pillGrayBg, extra.pillGrayFg)
                        else -> StatusPill("局域网", extra.pillGrayBg, extra.pillGrayFg)
                    }
                    if (isProbing) {
                        Text(
                            text = "探测中…",
                            style = MaterialTheme.typography.labelSmall,
                            color = MaterialTheme.colorScheme.primary,
                        )
                    } else if (peer.online && peer.latencyMs > 0) {
                        Text(
                            text = "${peer.latencyMs}ms",
                            style = MaterialTheme.typography.labelSmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                        )
                    } else if (!peer.online && !peer.unpaired) {
                        Text(
                            text = if (peer.checked) "离线" else "未探测",
                            style = MaterialTheme.typography.labelSmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                        )
                    }
                }
                Text(
                    text = when {
                        peer.unpaired -> "对方已移除本设备，点击卡片重新扫码配对"
                        !peer.online && peer.isSaved && !isProbing -> "点击重新探测 · ${truncateMiddle(peer.addr, 28)}"
                        else -> truncateMiddle(peer.addr, 42)
                    },
                    style = MaterialTheme.typography.labelSmall,
                    fontFamily = if (peer.unpaired || (!peer.online && peer.isSaved)) FontFamily.Default else FontFamily.Monospace,
                    color = if (peer.unpaired) extra.pillRedFg else MaterialTheme.colorScheme.onSurfaceVariant,
                    maxLines = 1,
                    overflow = TextOverflow.Ellipsis,
                )
            }

            if (!peer.isSaved && peer.isLan) {
                IconButton(onClick = onSaveLanPeer, modifier = Modifier.size(32.dp)) {
                    Icon(Icons.Outlined.BookmarkBorder, contentDescription = "收藏为常用设备", modifier = Modifier.size(18.dp))
                }
            } else if (peer.isSaved) {
                Row(verticalAlignment = Alignment.CenterVertically) {
                    if (!peer.online && !peer.unpaired) {
                        IconButton(
                            onClick = onProbe,
                            enabled = !isProbing,
                            modifier = Modifier.size(32.dp),
                        ) {
                            Icon(Icons.Outlined.Refresh, contentDescription = "探测在线状态", modifier = Modifier.size(18.dp))
                        }
                    }
                    IconButton(onClick = onDeleteSaved, modifier = Modifier.size(32.dp)) {
                        Icon(Icons.Outlined.DeleteOutline, contentDescription = "移除常用设备", modifier = Modifier.size(18.dp))
                    }
                }
            }
        }
    }
}
