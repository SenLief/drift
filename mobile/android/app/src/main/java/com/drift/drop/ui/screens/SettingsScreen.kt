package com.drift.drop.ui.screens

import androidx.compose.foundation.clickable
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
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.text.KeyboardOptions
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.outlined.Add
import androidx.compose.material.icons.outlined.ContentCopy
import androidx.compose.material.icons.outlined.DeleteOutline
import androidx.compose.material.icons.outlined.Edit
import androidx.compose.material.icons.outlined.ExpandLess
import androidx.compose.material.icons.outlined.ExpandMore
import androidx.compose.material.icons.outlined.QrCodeScanner
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.Button
import androidx.compose.material3.HorizontalDivider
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
import androidx.compose.ui.text.input.KeyboardType
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import com.drift.core.driftcore.Driftcore
import com.drift.drop.BuildConfig
import com.drift.drop.data.CustomDerpNodeDto
import com.drift.drop.data.DriftRepository
import com.drift.drop.data.ThemeMode
import com.drift.drop.ui.components.AddPeerDialog
import com.drift.drop.ui.components.DriftCard
import com.drift.drop.ui.components.DriftSwitch
import com.drift.drop.ui.components.DriftSwitchRow
import com.drift.drop.ui.components.QrScannerDialog
import com.drift.drop.ui.components.copyTextToClipboard
import com.drift.drop.ui.components.truncateMiddle
import com.drift.drop.ui.theme.LocalDriftColors
import java.text.SimpleDateFormat
import java.util.Date
import java.util.Locale

@Composable
fun SettingsScreen(
    repo: DriftRepository,
    onShowToast: (String) -> Unit,
) {
    val settings by repo.settings.collectAsState()
    val recvState by repo.receiverState.collectAsState()
    val savedPeers by repo.savedPeers.collectAsState()
    val derpProbeResults by repo.derpProbeResults.collectAsState()
    val isProbingDerp by repo.isProbingDerp.collectAsState()
    val nodePubKey by repo.nodePublicKey.collectAsState()
    val logs by repo.logs.collectAsState()
    val context = LocalContext.current
    val extra = LocalDriftColors.current

    var deviceName by remember(settings.deviceName) { mutableStateOf(settings.deviceName) }
    var portText by remember(settings.port) { mutableStateOf(settings.port.toString()) }
    var saveMediaToGallery by remember(settings.saveMediaToGallery) { mutableStateOf(settings.saveMediaToGallery) }
    var allowPeersRaw by remember(settings.allowPeersRaw) { mutableStateOf(settings.allowPeersRaw) }
    var presharedKey by remember(settings.presharedKey) { mutableStateOf(settings.presharedKey) }
    var derpMapJson by remember(settings.derpMapJson) { mutableStateOf(settings.derpMapJson) }

    var showAdvanced by remember { mutableStateOf(false) }
    var showLogs by remember { mutableStateOf(false) }
    var showAddPeerDialog by remember { mutableStateOf(false) }
    var showDerpDialog by remember { mutableStateOf(false) }
    var editingDerpIndex by remember { mutableStateOf<Int?>(null) }
    var showQrScanner by remember { mutableStateOf(false) }

    val commitSettings = {
        val port = portText.toIntOrNull()?.coerceIn(1, 65535) ?: 7777
        repo.saveSettings(
            settings.copy(
                deviceName = deviceName.trim().ifBlank { settings.deviceName },
                port = port,
                saveMediaToGallery = saveMediaToGallery,
                allowPeersRaw = allowPeersRaw,
                presharedKey = presharedKey,
                derpMapJson = derpMapJson,
            ),
        )
    }

    LazyColumn(
        modifier = Modifier.fillMaxSize(),
        contentPadding = PaddingValues(16.dp),
        verticalArrangement = Arrangement.spacedBy(14.dp),
    ) {
        item {
            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = Alignment.CenterVertically,
            ) {
                Column(modifier = Modifier.weight(1f)) {
                    Text(
                        text = "设置",
                        style = MaterialTheme.typography.headlineSmall,
                        fontWeight = FontWeight.Bold,
                    )
                    Text(
                        text = "本机身份、常用设备与 Tailcat 网络参数",
                        style = MaterialTheme.typography.bodySmall,
                        color = MaterialTheme.colorScheme.onSurfaceVariant,
                    )
                }
                Surface(
                    color = extra.subtleSurface,
                    shape = RoundedCornerShape(999.dp),
                ) {
                    Text(
                        text = "v${BuildConfig.VERSION_NAME}",
                        style = MaterialTheme.typography.labelMedium,
                        fontFamily = FontFamily.Monospace,
                        color = MaterialTheme.colorScheme.onSurfaceVariant,
                        modifier = Modifier.padding(horizontal = 10.dp, vertical = 4.dp),
                    )
                }
            }
        }

        // General settings
        item {
            DriftCard {
                Text("基础设置", style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.SemiBold)

                OutlinedTextField(
                    value = deviceName,
                    onValueChange = { deviceName = it },
                    label = { Text("设备名称") },
                    singleLine = true,
                    modifier = Modifier.fillMaxWidth(),
                )

                OutlinedTextField(
                    value = portText,
                    onValueChange = { portText = it.filter(Char::isDigit).take(5) },
                    label = { Text("局域网监听端口（默认 7777）") },
                    keyboardOptions = KeyboardOptions(keyboardType = KeyboardType.Number),
                    singleLine = true,
                    modifier = Modifier.fillMaxWidth(),
                )

                DriftSwitchRow(
                    title = "图片与视频自动保存到相册",
                    subtitle = "关闭时全部文件统一保存到 Downloads/DriftDrop",
                    checked = saveMediaToGallery,
                    onCheckedChange = { saveMediaToGallery = it },
                )

                Button(
                    onClick = commitSettings,
                    modifier = Modifier.fillMaxWidth(),
                ) {
                    Text("保存设置")
                }
            }
        }

        // Theme selection
        item {
            DriftCard {
                Text("外观主题", style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.SemiBold)
                val modes = listOf(
                    ThemeMode.SYSTEM to "跟随系统",
                    ThemeMode.LIGHT to "浅色",
                    ThemeMode.DARK to "深色",
                )
                SingleChoiceSegmentedButtonRow(modifier = Modifier.fillMaxWidth()) {
                    modes.forEachIndexed { idx, (mode, label) ->
                        SegmentedButton(
                            selected = settings.themeMode == mode,
                            onClick = { repo.saveSettings(settings.copy(themeMode = mode)) },
                            shape = SegmentedButtonDefaults.itemShape(index = idx, count = modes.size),
                        ) {
                            Text(label)
                        }
                    }
                }
            }
        }

        // Node Identity & Saved Peers
        item {
            DriftCard {
                Text("本机节点公钥", style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.SemiBold)
                Text(
                    text = "如需在服务端或桌面端启用 allow_peers 白名单，可复制此公钥填入对端配置",
                    style = MaterialTheme.typography.bodySmall,
                    color = MaterialTheme.colorScheme.onSurfaceVariant,
                )
                Surface(
                    color = extra.subtleSurface,
                    shape = RoundedCornerShape(10.dp),
                    modifier = Modifier.fillMaxWidth(),
                ) {
                    Row(
                        modifier = Modifier.padding(horizontal = 12.dp, vertical = 8.dp),
                        verticalAlignment = Alignment.CenterVertically,
                    ) {
                        Text(
                            text = truncateMiddle(nodePubKey.ifBlank { "未初始化" }, 42),
                            style = MaterialTheme.typography.bodySmall,
                            fontFamily = FontFamily.Monospace,
                            modifier = Modifier.weight(1f),
                            maxLines = 1,
                        )
                        IconButton(
                            onClick = {
                                if (nodePubKey.isNotBlank()) {
                                    copyTextToClipboard(context, "Drift Node Key", nodePubKey)
                                    onShowToast("已复制本机节点公钥")
                                }
                            },
                        ) {
                            Icon(Icons.Outlined.ContentCopy, contentDescription = "复制公钥", modifier = Modifier.size(18.dp))
                        }
                    }
                }

                HorizontalDivider(color = MaterialTheme.colorScheme.outlineVariant)

                Row(
                    modifier = Modifier.fillMaxWidth(),
                    horizontalArrangement = Arrangement.SpaceBetween,
                    verticalAlignment = Alignment.CenterVertically,
                ) {
                    Text("常用设备 (${savedPeers.size})", style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.SemiBold)
                    Row {
                        TextButton(onClick = { showQrScanner = true }) {
                            Icon(Icons.Outlined.QrCodeScanner, contentDescription = null, modifier = Modifier.size(16.dp))
                            Text(" 扫码")
                        }
                        TextButton(onClick = { showAddPeerDialog = true }) {
                            Icon(Icons.Outlined.Add, contentDescription = null, modifier = Modifier.size(16.dp))
                            Text("添加")
                        }
                    }
                }

                if (savedPeers.isEmpty()) {
                    Text(
                        text = "尚未添加常用设备",
                        style = MaterialTheme.typography.bodySmall,
                        color = MaterialTheme.colorScheme.onSurfaceVariant,
                    )
                } else {
                    Column(verticalArrangement = Arrangement.spacedBy(8.dp)) {
                        savedPeers.forEach { sp ->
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
                                            text = sp.name,
                                            style = MaterialTheme.typography.bodyMedium,
                                            fontWeight = FontWeight.Medium,
                                            maxLines = 1,
                                            overflow = TextOverflow.Ellipsis,
                                        )
                                        Text(
                                            text = if (sp.pairToken.isNotBlank()) {
                                                "双向已配对 · ${truncateMiddle(sp.primaryAddr(), 34)}"
                                            } else {
                                                truncateMiddle(sp.primaryAddr(), 42)
                                            },
                                            style = MaterialTheme.typography.labelSmall,
                                            fontFamily = FontFamily.Monospace,
                                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                                            maxLines = 1,
                                        )
                                    }
                                    IconButton(onClick = { repo.removeSavedPeer(sp.primaryAddr()) }) {
                                        Icon(Icons.Outlined.DeleteOutline, contentDescription = "删除", modifier = Modifier.size(18.dp))
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        // Custom DERP Relay Servers (Multi-node HA + Toggle)
        item {
            DriftCard {
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    horizontalArrangement = Arrangement.SpaceBetween,
                    verticalAlignment = Alignment.CenterVertically,
                ) {
                    Column(modifier = Modifier.weight(1f)) {
                        Text("自定义中继服务器 (DERP)", style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.SemiBold)
                        Text(
                            text = "当前中继：${recvState.activeDerp.ifBlank { "官方公用 DERP" }}",
                            style = MaterialTheme.typography.bodySmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                        )
                    }
                    TextButton(
                        onClick = { repo.probeCustomDerpNodes(settings.customDerpNodes) },
                        enabled = !isProbingDerp && settings.customDerpNodes.isNotEmpty(),
                    ) {
                        Text(if (isProbingDerp) "测速中…" else "全部测速")
                    }
                }

                DriftSwitchRow(
                    title = "启用自建 DERP",
                    subtitle = "关闭时使用官方公用 DERP（下方节点列表会保留）",
                    checked = settings.useCustomDerp,
                    onCheckedChange = { enabled ->
                        repo.saveSettings(settings.copy(useCustomDerp = enabled))
                    },
                )

                if (settings.useCustomDerp) {
                    DriftSwitchRow(
                        title = "不可达时自动回退公用 DERP",
                        subtitle = "全部自建节点超时时兜底使用官方公用中继",
                        checked = settings.derpFallbackPublic,
                        onCheckedChange = { fb ->
                            repo.saveSettings(settings.copy(derpFallbackPublic = fb))
                        },
                        titleWeight = FontWeight.Normal,
                    )
                }

                if (settings.customDerpNodes.isEmpty()) {
                    Text(
                        "暂未添加自建 DERP 节点；支持配置多台独立 DERP 实现自动测速选优与跨网容灾切换。",
                        style = MaterialTheme.typography.bodySmall,
                        color = MaterialTheme.colorScheme.onSurfaceVariant,
                    )
                } else {
                    settings.customDerpNodes.forEachIndexed { idx, node ->
                        val probe = derpProbeResults[node.key()]
                        val statusLabel = when {
                            node.disabled -> "已停用"
                            probe == null -> "已启用"
                            probe.ok -> "${probe.latencyMs}ms"
                            else -> "不可达"
                        }
                        Row(
                            modifier = Modifier.fillMaxWidth(),
                            verticalAlignment = Alignment.CenterVertically,
                            horizontalArrangement = Arrangement.SpaceBetween,
                        ) {
                            Column(modifier = Modifier.weight(1f)) {
                                Text(
                                    text = node.name.ifBlank { node.host },
                                    style = MaterialTheme.typography.bodyMedium,
                                    fontWeight = FontWeight.Medium,
                                )
                                Text(
                                    text = "${node.host}:${node.derpPort} · STUN ${node.stunPort} · $statusLabel",
                                    style = MaterialTheme.typography.labelSmall,
                                    fontFamily = FontFamily.Monospace,
                                    color = MaterialTheme.colorScheme.onSurfaceVariant,
                                )
                            }
                            IconButton(
                                onClick = {
                                    editingDerpIndex = idx
                                    showDerpDialog = true
                                },
                            ) {
                                Icon(Icons.Outlined.Edit, contentDescription = "编辑 DERP 节点")
                            }
                            TextButton(
                                onClick = {
                                    val updated = settings.customDerpNodes.toMutableList()
                                    updated[idx] = node.copy(disabled = !node.disabled)
                                    repo.saveSettings(settings.copy(customDerpNodes = updated))
                                },
                            ) {
                                Text(if (node.disabled) "启用" else "停用")
                            }
                            IconButton(
                                onClick = {
                                    val updated = settings.customDerpNodes.toMutableList().apply { removeAt(idx) }
                                    repo.saveSettings(settings.copy(customDerpNodes = updated))
                                },
                            ) {
                                Icon(Icons.Outlined.DeleteOutline, contentDescription = "删除 DERP 节点")
                            }
                        }
                    }
                }

                OutlinedButton(
                    onClick = {
                        editingDerpIndex = null
                        showDerpDialog = true
                    },
                    modifier = Modifier.fillMaxWidth(),
                ) {
                    Icon(Icons.Outlined.Add, contentDescription = null, modifier = Modifier.size(16.dp))
                    Spacer(Modifier.width(4.dp))
                    Text("添加自建 DERP 节点")
                }
            }
        }

        // Advanced Tailcat Settings (collapsible)
        item {
            DriftCard {
                Row(
                    modifier = Modifier
                        .fillMaxWidth()
                        .clickable { showAdvanced = !showAdvanced },
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.SpaceBetween,
                ) {
                    Column(modifier = Modifier.weight(1f)) {
                        Text("Tailcat 高级网络设置", style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.SemiBold)
                        Text(
                            "白名单 allow_peers、预共享密钥 PSK、自定义 DERP",
                            style = MaterialTheme.typography.bodySmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                        )
                    }
                    Icon(
                        imageVector = if (showAdvanced) Icons.Outlined.ExpandLess else Icons.Outlined.ExpandMore,
                        contentDescription = null,
                    )
                }

                if (showAdvanced) {
                    OutlinedTextField(
                        value = allowPeersRaw,
                        onValueChange = { allowPeersRaw = it },
                        label = { Text("允许的节点公钥（逗号或换行分隔，留空则不限制）") },
                        minLines = 2,
                        maxLines = 4,
                        modifier = Modifier.fillMaxWidth(),
                    )
                    OutlinedTextField(
                        value = presharedKey,
                        onValueChange = { presharedKey = it },
                        label = { Text("预共享密钥 PSK（可选）") },
                        singleLine = true,
                        modifier = Modifier.fillMaxWidth(),
                    )
                    OutlinedTextField(
                        value = derpMapJson,
                        onValueChange = { derpMapJson = it },
                        label = { Text("自定义 DERP JSON（可选）") },
                        minLines = 2,
                        maxLines = 5,
                        modifier = Modifier.fillMaxWidth(),
                    )
                    Button(
                        onClick = commitSettings,
                        modifier = Modifier.fillMaxWidth(),
                    ) {
                        Text("保存高级设置（重启接收服务后生效）")
                    }
                }
            }
        }

        // Runtime logs viewer
        item {
            DriftCard {
                Row(
                    modifier = Modifier
                        .fillMaxWidth()
                        .clickable { showLogs = !showLogs },
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.SpaceBetween,
                ) {
                    Text("运行日志 (${logs.size})", style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.SemiBold)
                    Row(verticalAlignment = Alignment.CenterVertically) {
                        if (showLogs && logs.isNotEmpty()) {
                            TextButton(onClick = { repo.clearLogs() }) { Text("清空") }
                        }
                        Icon(
                            imageVector = if (showLogs) Icons.Outlined.ExpandLess else Icons.Outlined.ExpandMore,
                            contentDescription = null,
                        )
                    }
                }
                if (showLogs) {
                    if (logs.isEmpty()) {
                        Text("暂无日志", style = MaterialTheme.typography.bodySmall, color = MaterialTheme.colorScheme.onSurfaceVariant)
                    } else {
                        val fmt = remember { SimpleDateFormat("HH:mm:ss", Locale.getDefault()) }
                        Column(verticalArrangement = Arrangement.spacedBy(4.dp)) {
                            logs.take(40).forEach { entry ->
                                Text(
                                    text = "[${fmt.format(Date(entry.timestamp))}] [${entry.source}] ${entry.message}",
                                    style = MaterialTheme.typography.labelSmall,
                                    fontFamily = FontFamily.Monospace,
                                    color = when (entry.level) {
                                        "err" -> MaterialTheme.colorScheme.error
                                        "ok" -> extra.pillGreenFg
                                        else -> MaterialTheme.colorScheme.onSurfaceVariant
                                    },
                                )
                            }
                        }
                    }
                }
            }
        }

        // Version info
        item {
            val coreVersion = remember {
                runCatching { Driftcore.version() }.getOrDefault("")
            }
            DriftCard {
                Text("关于 Drift", style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.SemiBold)
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    horizontalArrangement = Arrangement.SpaceBetween,
                    verticalAlignment = Alignment.CenterVertically,
                ) {
                    Text("客户端版本", style = MaterialTheme.typography.bodySmall, color = MaterialTheme.colorScheme.onSurfaceVariant)
                    Text(
                        text = "v${BuildConfig.VERSION_NAME}",
                        style = MaterialTheme.typography.bodySmall,
                        fontFamily = FontFamily.Monospace,
                    )
                }
                if (coreVersion.isNotBlank()) {
                    Row(
                        modifier = Modifier.fillMaxWidth(),
                        horizontalArrangement = Arrangement.SpaceBetween,
                        verticalAlignment = Alignment.CenterVertically,
                    ) {
                        Text("内核版本", style = MaterialTheme.typography.bodySmall, color = MaterialTheme.colorScheme.onSurfaceVariant)
                        Text(
                            text = coreVersion,
                            style = MaterialTheme.typography.bodySmall,
                            fontFamily = FontFamily.Monospace,
                        )
                    }
                }
            }
        }
    }

    if (showDerpDialog) {
        val editIdx = editingDerpIndex
        val editingNode = editIdx?.let { settings.customDerpNodes.getOrNull(it) }
        val isEditing = editingNode != null
        var nameInput by remember(editIdx, showDerpDialog) { mutableStateOf(editingNode?.name.orEmpty()) }
        var hostInput by remember(editIdx, showDerpDialog) { mutableStateOf(editingNode?.host.orEmpty()) }
        var portInput by remember(editIdx, showDerpDialog) {
            mutableStateOf((editingNode?.derpPort?.takeIf { it in 1..65535 } ?: 443).toString())
        }
        var stunInput by remember(editIdx, showDerpDialog) {
            mutableStateOf((editingNode?.stunPort?.takeIf { it != 0 } ?: 3478).toString())
        }
        var insecureTls by remember(editIdx, showDerpDialog) { mutableStateOf(editingNode?.insecureForTests ?: false) }
        AlertDialog(
            onDismissRequest = {
                showDerpDialog = false
                editingDerpIndex = null
            },
            title = { Text(if (isEditing) "编辑自建 DERP 节点" else "添加自建 DERP 节点") },
            text = {
                Column(verticalArrangement = Arrangement.spacedBy(10.dp)) {
                    OutlinedTextField(
                        value = nameInput,
                        onValueChange = { nameInput = it },
                        label = { Text("备注名（如 香港-1）") },
                        singleLine = true,
                        modifier = Modifier.fillMaxWidth(),
                    )
                    OutlinedTextField(
                        value = hostInput,
                        onValueChange = { hostInput = it },
                        label = { Text("主机名或 IP（如 derp.example.com）") },
                        singleLine = true,
                        modifier = Modifier.fillMaxWidth(),
                    )
                    Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                        OutlinedTextField(
                            value = portInput,
                            onValueChange = { portInput = it.filter(Char::isDigit) },
                            label = { Text("DERP 端口") },
                            singleLine = true,
                            modifier = Modifier.weight(1f),
                        )
                        OutlinedTextField(
                            value = stunInput,
                            onValueChange = { raw ->
                                stunInput = raw.filterIndexed { i, c -> c.isDigit() || (i == 0 && c == '-') }
                            },
                            label = { Text("STUN 端口") },
                            singleLine = true,
                            modifier = Modifier.weight(1f),
                        )
                    }
                    Row(
                        modifier = Modifier.fillMaxWidth(),
                        horizontalArrangement = Arrangement.SpaceBetween,
                        verticalAlignment = Alignment.CenterVertically,
                    ) {
                        Text("跳过 TLS 证书校验（自签证书）", style = MaterialTheme.typography.bodySmall)
                        DriftSwitch(checked = insecureTls, onCheckedChange = { insecureTls = it })
                    }
                }
            },
            confirmButton = {
                Button(
                    onClick = {
                        val host = hostInput.trim()
                            .removePrefix("https://")
                            .removePrefix("http://")
                            .removePrefix("derp://")
                            .substringBefore('/')
                        if (host.isBlank()) {
                            onShowToast("请输入主机名或 IP")
                            return@Button
                        }
                        val parsedStun = stunInput.toIntOrNull()?.let { p ->
                            if (p == 0 || p !in -1..65535) 3478 else p
                        } ?: 3478
                        val nextPort = portInput.toIntOrNull()?.coerceIn(1, 65535) ?: 443
                        val node = if (editingNode != null) {
                            val nextKey = "${host.lowercase()}:$nextPort"
                            editingNode.copy(
                                name = nameInput.trim(),
                                host = host,
                                derpPort = nextPort,
                                stunPort = parsedStun,
                                ipv4 = if (editingNode.key() == nextKey) editingNode.ipv4 else "",
                                insecureForTests = insecureTls,
                            )
                        } else {
                            CustomDerpNodeDto(
                                name = nameInput.trim(),
                                host = host,
                                derpPort = nextPort,
                                stunPort = parsedStun,
                                insecureForTests = insecureTls,
                            )
                        }
                        val updated = if (editingNode != null && editIdx != null) {
                            settings.customDerpNodes.mapIndexedNotNull { idx, item ->
                                when {
                                    idx == editIdx -> node
                                    item.key() == node.key() -> null
                                    else -> item
                                }
                            }
                        } else {
                            val existing = settings.customDerpNodes.firstOrNull { it.key() == node.key() }
                            val merged = if (existing != null) node.copy(disabled = existing.disabled) else node
                            settings.customDerpNodes.filterNot { it.key() == merged.key() } + merged
                        }
                        repo.saveSettings(settings.copy(customDerpNodes = updated))
                        showDerpDialog = false
                        editingDerpIndex = null
                    },
                ) {
                    Text(if (isEditing) "保存" else "添加")
                }
            },
            dismissButton = {
                TextButton(
                    onClick = {
                        showDerpDialog = false
                        editingDerpIndex = null
                    },
                ) {
                    Text("取消")
                }
            },
        )
    }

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
