package com.drift.drop.ui

import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.padding
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.automirrored.outlined.Send
import androidx.compose.material.icons.outlined.CloudUpload
import androidx.compose.material.icons.outlined.Download
import androidx.compose.material.icons.outlined.Settings
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.Badge
import androidx.compose.material3.BadgedBox
import androidx.compose.material3.Button
import androidx.compose.material3.Icon
import androidx.compose.material3.NavigationBar
import androidx.compose.material3.NavigationBarItem
import androidx.compose.material3.Scaffold
import androidx.compose.material3.SnackbarHost
import androidx.compose.material3.SnackbarHostState
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.runtime.Composable
import androidx.compose.runtime.DisposableEffect
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableIntStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.rememberCoroutineScope
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.runtime.setValue
import androidx.compose.ui.Modifier
import androidx.lifecycle.Lifecycle
import androidx.lifecycle.LifecycleEventObserver
import androidx.lifecycle.compose.LocalLifecycleOwner
import com.drift.drop.data.DriftRepository
import com.drift.drop.ui.components.OfferApprovalDialog
import com.drift.drop.ui.screens.BackupScreen
import com.drift.drop.ui.screens.ReceiveScreen
import com.drift.drop.ui.screens.SendScreen
import com.drift.drop.ui.screens.SettingsScreen
import com.drift.drop.ui.theme.DriftTheme
import kotlinx.coroutines.launch

@Composable
fun DriftAppRoot(
    repo: DriftRepository,
    onRequestNotificationPermission: () -> Unit,
    onRequestMediaPermissions: ((Boolean) -> Unit) -> Unit = { it(true) },
) {
    val settings by repo.settings.collectAsState()
    val recvState by repo.receiverState.collectAsState()
    val backupRunStatus by repo.backupRunStatus.collectAsState()
    val backupRecvProgress by repo.backupRecvProgress.collectAsState()
    val pendingOffer by repo.pendingOffer.collectAsState()
    val pendingDerpSync by repo.pendingDerpSync.collectAsState()

    var currentTab by rememberSaveable { mutableIntStateOf(0) }
    val snackbarHostState = remember { SnackbarHostState() }
    val coroutineScope = rememberCoroutineScope()
    val lifecycleOwner = LocalLifecycleOwner.current

    DisposableEffect(lifecycleOwner, repo) {
        val observer = LifecycleEventObserver { _, event ->
            when (event) {
                Lifecycle.Event.ON_START -> repo.onAppForegrounded()
                Lifecycle.Event.ON_STOP -> repo.onAppBackgrounded()
                else -> Unit
            }
        }
        lifecycleOwner.lifecycle.addObserver(observer)
        onDispose {
            lifecycleOwner.lifecycle.removeObserver(observer)
            repo.onAppBackgrounded()
        }
    }

    LaunchedEffect(repo) {
        repo.toastEvents.collect { msg ->
            snackbarHostState.currentSnackbarData?.dismiss()
            snackbarHostState.showSnackbar(msg)
        }
    }

    LaunchedEffect(repo) {
        repo.incomingTabEvents.collect { tab ->
            currentTab = tab
        }
    }

    val showToast: (String) -> Unit = { msg ->
        coroutineScope.launch {
            snackbarHostState.currentSnackbarData?.dismiss()
            snackbarHostState.showSnackbar(msg)
        }
    }

    DriftTheme(themeMode = settings.themeMode) {
        Scaffold(
            snackbarHost = { SnackbarHost(snackbarHostState) },
            bottomBar = {
                NavigationBar {
                    NavigationBarItem(
                        selected = currentTab == 0,
                        onClick = { currentTab = 0 },
                        icon = { Icon(Icons.AutoMirrored.Outlined.Send, contentDescription = "发送") },
                        label = { Text("发送") },
                    )
                    NavigationBarItem(
                        selected = currentTab == 1,
                        onClick = { currentTab = 1 },
                        icon = {
                            BadgedBox(
                                badge = {
                                    if (recvState.lanRunning || recvState.tailcatRunning) {
                                        Badge()
                                    }
                                },
                            ) {
                                Icon(Icons.Outlined.Download, contentDescription = "接收")
                            }
                        },
                        label = { Text("接收") },
                    )
                    NavigationBarItem(
                        selected = currentTab == 2,
                        onClick = { currentTab = 2 },
                        icon = {
                            BadgedBox(
                                badge = {
                                    if (backupRunStatus.running || backupRunStatus.verifying || backupRecvProgress != null) {
                                        Badge()
                                    }
                                },
                            ) {
                                Icon(Icons.Outlined.CloudUpload, contentDescription = "备份")
                            }
                        },
                        label = { Text("备份") },
                    )
                    NavigationBarItem(
                        selected = currentTab == 3,
                        onClick = { currentTab = 3 },
                        icon = { Icon(Icons.Outlined.Settings, contentDescription = "设置") },
                        label = { Text("设置") },
                    )
                }
            },
        ) { innerPadding ->
            Box(
                modifier = Modifier
                    .fillMaxSize()
                    .padding(innerPadding),
            ) {
                when (currentTab) {
                    0 -> SendScreen(
                        repo = repo,
                        onRequestNotificationPermission = onRequestNotificationPermission,
                    )
                    1 -> ReceiveScreen(
                        repo = repo,
                        onRequestNotificationPermission = onRequestNotificationPermission,
                        onShowToast = showToast,
                    )
                    2 -> BackupScreen(
                        repo = repo,
                        onRequestNotificationPermission = onRequestNotificationPermission,
                        onRequestMediaPermissions = onRequestMediaPermissions,
                        onShowToast = showToast,
                    )
                    else -> SettingsScreen(
                        repo = repo,
                        onShowToast = showToast,
                    )
                }
            }
        }

        pendingOffer?.let { offer ->
            OfferApprovalDialog(
                offer = offer,
                onAccept = { repo.respondOffer(offer.offerId, true) },
                onReject = { repo.respondOffer(offer.offerId, false) },
            )
        }

        pendingDerpSync?.let { offer ->
            val preview = offer.nodes.take(3).joinToString("、") {
                it.name.ifBlank { "${it.host}:${it.derpPort}" }
            }
            AlertDialog(
                onDismissRequest = { repo.dismissPendingDerpSync() },
                title = { Text("同步对方自建 DERP？") },
                text = {
                    Text(
                        "检测到「${offer.peerName}」配置了 ${offer.nodes.size} 台自建 DERP（$preview）。\n" +
                            "是否同步到本机并启用自建 DERP，实现双向高速中继与自动容灾？",
                    )
                },
                confirmButton = {
                    Button(onClick = { repo.acceptPendingDerpSync() }) {
                        Text("同步并启用")
                    }
                },
                dismissButton = {
                    TextButton(onClick = { repo.dismissPendingDerpSync() }) {
                        Text("暂不同步")
                    }
                },
            )
        }
    }
}
