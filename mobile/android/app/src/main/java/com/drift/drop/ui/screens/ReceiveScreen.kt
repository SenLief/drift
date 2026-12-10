package com.drift.drop.ui.screens

import android.content.Intent
import android.net.Uri
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.PaddingValues
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.automirrored.outlined.OpenInNew
import androidx.compose.material.icons.outlined.ContentCopy
import androidx.compose.material.icons.outlined.Description
import androidx.compose.material.icons.outlined.QrCode2
import androidx.compose.material.icons.outlined.Share
import androidx.compose.material.icons.outlined.TextFields
import androidx.compose.material3.CircularProgressIndicator
import androidx.compose.material3.FilledTonalButton
import androidx.compose.material3.HorizontalDivider
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Surface
import androidx.compose.material3.Switch
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.runtime.Composable
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import com.drift.drop.data.DriftRepository
import com.drift.drop.data.TransferHistoryItem
import com.drift.drop.data.formatBytes
import com.drift.drop.ui.components.DriftCard
import com.drift.drop.ui.components.QrCodeDialog
import com.drift.drop.ui.components.StatusPill
import com.drift.drop.ui.components.TransferProgressCard
import com.drift.drop.ui.components.copyTextToClipboard
import com.drift.drop.ui.components.truncateMiddle
import com.drift.drop.ui.theme.LocalDriftColors
import java.text.SimpleDateFormat
import java.util.Date
import java.util.Locale

@Composable
fun ReceiveScreen(
    repo: DriftRepository,
    onRequestNotificationPermission: () -> Unit,
    onShowToast: (String) -> Unit,
) {
    val recvState by repo.receiverState.collectAsState()
    val recvProgress by repo.receiveProgress.collectAsState()
    val history by repo.history.collectAsState()
    val context = LocalContext.current
    val extra = LocalDriftColors.current
    var qrModalState by remember { mutableStateOf<Triple<String, String, String>?>(null) }
    var generatingQr by remember { mutableStateOf(false) }

    LazyColumn(
        modifier = Modifier.fillMaxSize(),
        contentPadding = PaddingValues(16.dp),
        verticalArrangement = Arrangement.spacedBy(14.dp),
    ) {
        item {
            Row(
                modifier = Modifier.fillMaxWidth(),
                verticalAlignment = Alignment.CenterVertically,
                horizontalArrangement = Arrangement.SpaceBetween,
            ) {
                Column {
                    Text(
                        text = "接收服务",
                        style = MaterialTheme.typography.headlineSmall,
                        fontWeight = FontWeight.Bold,
                    )
                    Text(
                        text = "文件默认保存至 Downloads/DriftDrop",
                        style = MaterialTheme.typography.bodySmall,
                        color = MaterialTheme.colorScheme.onSurfaceVariant,
                    )
                }
                Row(horizontalArrangement = Arrangement.spacedBy(6.dp)) {
                    if (recvState.lanRunning) {
                        StatusPill("局域网直连", extra.pillGreenBg, extra.pillGreenFg)
                    }
                    if (recvState.tailcatRunning) {
                        StatusPill(
                            text = if (recvState.tailcatBusy) "跨网连接中" else "跨网 P2P",
                            bg = extra.pillBlueBg,
                            fg = extra.pillBlueFg,
                        )
                    }
                    if (!recvState.running && !recvState.lanRunning && !recvState.tailcatRunning) {
                        StatusPill("已停止", extra.pillGrayBg, extra.pillGrayFg)
                    }
                }
            }
        }

        // Unified Receiver Card (Strategy B: single switch + automatic LAN fast-path & Tailcat P2P)
        item {
            DriftCard {
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.SpaceBetween,
                ) {
                    Column(modifier = Modifier.weight(1f)) {
                        Text("开启快传接收", style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.SemiBold)
                        Text(
                            "自动融合局域网直连与跨网 P2P，发送端智能择优",
                            style = MaterialTheme.typography.bodySmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                        )
                    }
                    Switch(
                        checked = recvState.running || recvState.lanRunning || recvState.tailcatRunning,
                        onCheckedChange = { on ->
                            if (on) onRequestNotificationPermission()
                            repo.setReceiverEnabled(on)
                        },
                    )
                }

                if (recvState.lanRunning || recvState.tailcatRunning) {
                    Surface(
                        color = extra.subtleSurface,
                        shape = RoundedCornerShape(10.dp),
                        modifier = Modifier.fillMaxWidth(),
                    ) {
                        Row(
                            modifier = Modifier.padding(horizontal = 12.dp, vertical = 10.dp),
                            verticalAlignment = Alignment.CenterVertically,
                            horizontalArrangement = Arrangement.spacedBy(10.dp),
                        ) {
                            if (recvState.tailcatBusy) {
                                CircularProgressIndicator(modifier = Modifier.size(16.dp), strokeWidth = 2.dp)
                            }
                            Column(modifier = Modifier.weight(1f)) {
                                Text(
                                    text = when {
                                        recvState.lanUrl.isNotBlank() && recvState.tailcatUrl.isNotBlank() ->
                                            "局域网直连 + 跨网 P2P 均已就绪"
                                        recvState.lanUrl.isNotBlank() && recvState.tailcatBusy ->
                                            "局域网已就绪，跨网 P2P 连接中…"
                                        recvState.tailcatUrl.isNotBlank() ->
                                            "跨网 P2P 已就绪"
                                        recvState.lanUrl.isNotBlank() ->
                                            "局域网直连已就绪"
                                        else -> "正在启动接收通道…"
                                    },
                                    style = MaterialTheme.typography.labelMedium,
                                    fontWeight = FontWeight.Medium,
                                )
                                val detail = recvState.tailcatUrl.ifBlank { recvState.lanUrl }
                                if (detail.isNotBlank()) {
                                    Text(
                                        text = truncateMiddle(detail, 40),
                                        style = MaterialTheme.typography.bodySmall,
                                        fontFamily = FontFamily.Monospace,
                                        color = MaterialTheme.colorScheme.onSurfaceVariant,
                                        maxLines = 1,
                                    )
                                }
                            }
                            val copyVal = recvState.tailcatUrl.ifBlank { recvState.lanUrl }
                            if (copyVal.isNotBlank()) {
                                IconButton(
                                    onClick = {
                                        copyTextToClipboard(context, "Drift Address", copyVal)
                                        onShowToast("已复制本机收件地址")
                                    },
                                ) {
                                    Icon(Icons.Outlined.ContentCopy, contentDescription = "复制", modifier = Modifier.size(18.dp))
                                }
                            }
                        }
                    }

                    FilledTonalButton(
                        onClick = {
                            if (generatingQr) return@FilledTonalButton
                            generatingQr = true
                            onRequestNotificationPermission()
                            repo.generatePairingQr { qr ->
                                generatingQr = false
                                if (qr != null) {
                                    qrModalState = Triple(
                                        "本机配对二维码",
                                        "另一台设备扫码即完成双向配对（5 分钟内有效）",
                                        qr.qrPayload,
                                    )
                                }
                            }
                        },
                        enabled = !generatingQr,
                        modifier = Modifier.fillMaxWidth(),
                    ) {
                        if (generatingQr) {
                            CircularProgressIndicator(modifier = Modifier.size(16.dp), strokeWidth = 2.dp)
                        } else {
                            Icon(Icons.Outlined.QrCode2, contentDescription = null, modifier = Modifier.size(18.dp))
                        }
                        Spacer(Modifier.width(6.dp))
                        Text(if (generatingQr) "正在生成配对二维码…" else "展示配对二维码")
                    }
                }

                if (recvState.lanError.isNotBlank()) {
                    StatusPill(recvState.lanError, extra.pillRedBg, extra.pillRedFg)
                }
                if (recvState.tailcatError.isNotBlank()) {
                    StatusPill(recvState.tailcatError, extra.pillRedBg, extra.pillRedFg)
                }

                HorizontalDivider(color = MaterialTheme.colorScheme.outline)

                // Auto-accept switch
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.SpaceBetween,
                ) {
                    Column(modifier = Modifier.weight(1f)) {
                        Text("自动接收", style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.SemiBold)
                        Text(
                            "关闭时每次收到文件或文本都会弹窗确认",
                            style = MaterialTheme.typography.bodySmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                        )
                    }
                    Switch(
                        checked = recvState.autoAccept,
                        onCheckedChange = { repo.setAutoAccept(it) },
                    )
                }
            }
        }

        // Live receive progress
        recvProgress?.let { prog ->
            item {
                TransferProgressCard(progress = prog, showControls = false)
            }
        }

        // Transfer history header
        item {
            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = Alignment.CenterVertically,
            ) {
                Text(
                    text = "传输记录 (${history.size})",
                    style = MaterialTheme.typography.titleMedium,
                    fontWeight = FontWeight.Bold,
                )
                if (history.isNotEmpty()) {
                    TextButton(onClick = { repo.clearHistory() }) {
                        Text("清空记录")
                    }
                }
            }
        }

        if (history.isEmpty()) {
            item {
                DriftCard {
                    Text(
                        text = "暂无收发记录",
                        style = MaterialTheme.typography.bodyMedium,
                        color = MaterialTheme.colorScheme.onSurfaceVariant,
                    )
                }
            }
        } else {
            items(history, key = { it.id }) { item ->
                HistoryRowCard(
                    item = item,
                    onCopyText = {
                        copyTextToClipboard(context, "Drift Text", item.text)
                        onShowToast("已复制文本到剪贴板")
                    },
                    onOpenLink = { url ->
                        runCatching {
                            val intent = Intent(Intent.ACTION_VIEW, Uri.parse(url)).apply {
                                addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
                            }
                            context.startActivity(intent)
                        }.onFailure { onShowToast("无法打开链接") }
                    },
                    onOpenFile = {
                        if (!repo.storage.openFile(item.uriString, item.mimeType)) {
                            onShowToast("未找到可打开此文件的应用")
                        }
                    },
                    onShareFile = {
                        repo.storage.shareFile(item.uriString, item.mimeType)
                    },
                )
            }
        }
    }

    qrModalState?.let { (title, subtitle, payload) ->
        QrCodeDialog(
            title = title,
            subtitle = subtitle,
            payload = payload,
            onDismiss = { qrModalState = null },
            onCopy = {
                copyTextToClipboard(context, "Drift Pairing QR", payload)
                onShowToast("已复制二维码配对地址")
            },
        )
    }
}

@Composable
private fun HistoryRowCard(
    item: TransferHistoryItem,
    onCopyText: () -> Unit,
    onOpenLink: (String) -> Unit,
    onOpenFile: () -> Unit,
    onShareFile: () -> Unit,
) {
    val extra = LocalDriftColors.current
    val isIn = item.direction == "in"
    val timeStr = SimpleDateFormat("MM-dd HH:mm", Locale.getDefault()).format(Date(item.timestamp))
    val isLink = item.kind == "text" &&
        (item.text.trim().startsWith("http://") || item.text.trim().startsWith("https://"))

    DriftCard {
        Row(
            modifier = Modifier.fillMaxWidth(),
            verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.spacedBy(10.dp),
        ) {
            Icon(
                imageVector = if (item.kind == "text") Icons.Outlined.TextFields else Icons.Outlined.Description,
                contentDescription = null,
                tint = MaterialTheme.colorScheme.primary,
                modifier = Modifier.size(22.dp),
            )
            Column(modifier = Modifier.weight(1f), verticalArrangement = Arrangement.spacedBy(3.dp)) {
                Row(verticalAlignment = Alignment.CenterVertically, horizontalArrangement = Arrangement.spacedBy(6.dp)) {
                    StatusPill(
                        text = if (isIn) "接收" else "发送",
                        bg = if (isIn) extra.pillGreenBg else extra.pillBlueBg,
                        fg = if (isIn) extra.pillGreenFg else extra.pillBlueFg,
                    )
                    Text(
                        text = item.peerName.ifBlank { "未知设备" },
                        style = MaterialTheme.typography.labelMedium,
                        color = MaterialTheme.colorScheme.onSurfaceVariant,
                        maxLines = 1,
                        overflow = TextOverflow.Ellipsis,
                        modifier = Modifier.weight(1f, fill = false),
                    )
                    Spacer(Modifier.width(2.dp))
                    Text(
                        text = timeStr,
                        style = MaterialTheme.typography.labelSmall,
                        color = MaterialTheme.colorScheme.onSurfaceVariant,
                    )
                }
                Text(
                    text = item.title,
                    style = MaterialTheme.typography.bodyMedium,
                    fontWeight = FontWeight.Medium,
                    maxLines = 2,
                    overflow = TextOverflow.Ellipsis,
                )
                val meta = buildList {
                    if (item.size > 0) add(formatBytes(item.size))
                    if (item.savedLocation.isNotBlank()) add(item.savedLocation)
                }.joinToString(" · ")
                if (meta.isNotBlank()) {
                    Text(
                        text = meta,
                        style = MaterialTheme.typography.labelSmall,
                        color = MaterialTheme.colorScheme.onSurfaceVariant,
                    )
                }
            }

            if (item.kind == "text") {
                Row {
                    if (isLink) {
                        IconButton(onClick = { onOpenLink(item.text.trim()) }, modifier = Modifier.size(34.dp)) {
                            Icon(Icons.AutoMirrored.Outlined.OpenInNew, contentDescription = "打开链接", modifier = Modifier.size(18.dp))
                        }
                    }
                    IconButton(onClick = onCopyText, modifier = Modifier.size(34.dp)) {
                        Icon(Icons.Outlined.ContentCopy, contentDescription = "复制文本", modifier = Modifier.size(18.dp))
                    }
                }
            } else if (item.uriString.isNotBlank()) {
                Row {
                    IconButton(onClick = onOpenFile, modifier = Modifier.size(34.dp)) {
                        Icon(Icons.AutoMirrored.Outlined.OpenInNew, contentDescription = "打开文件", modifier = Modifier.size(18.dp))
                    }
                    IconButton(onClick = onShareFile, modifier = Modifier.size(34.dp)) {
                        Icon(Icons.Outlined.Share, contentDescription = "分享文件", modifier = Modifier.size(18.dp))
                    }
                }
            }
        }
    }
}
