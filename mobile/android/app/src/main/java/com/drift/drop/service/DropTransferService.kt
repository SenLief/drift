package com.drift.drop.service

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Context
import android.content.Intent
import android.content.pm.ServiceInfo
import android.net.wifi.WifiManager
import android.os.Build
import android.os.IBinder
import android.os.PowerManager
import androidx.core.app.NotificationCompat
import androidx.core.content.ContextCompat
import com.drift.drop.DriftApplication
import com.drift.drop.MainActivity
import com.drift.drop.data.ProgressEventDto
import com.drift.drop.data.ReceiverStateDto
import com.drift.drop.data.formatSpeed
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.launch

class DropTransferService : Service() {

    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Main.immediate)
    private lateinit var notificationManager: NotificationManager
    private var multicastLock: WifiManager.MulticastLock? = null
    private var wifiLock: WifiManager.WifiLock? = null
    private var wakeLock: PowerManager.WakeLock? = null
    private var lastNotifyMs = 0L

    override fun onCreate() {
        super.onCreate()
        notificationManager = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
        ensureNotificationChannel(this)

        val wifi = applicationContext.getSystemService(Context.WIFI_SERVICE) as WifiManager
        multicastLock = wifi.createMulticastLock("drift-drop-multicast").apply {
            setReferenceCounted(false)
        }
        @Suppress("DEPRECATION")
        val lockMode = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
            WifiManager.WIFI_MODE_FULL_LOW_LATENCY
        } else {
            WifiManager.WIFI_MODE_FULL_HIGH_PERF
        }
        wifiLock = wifi.createWifiLock(lockMode, "drift-drop-wifi").apply {
            setReferenceCounted(false)
        }
        val pm = getSystemService(Context.POWER_SERVICE) as PowerManager
        wakeLock = pm.newWakeLock(PowerManager.PARTIAL_WAKE_LOCK, "drift:transfer").apply {
            setReferenceCounted(false)
        }

        val repo = (application as DriftApplication).repository
        startAsForeground(buildNotification(repo.receiverState.value, repo.sendProgress.value, repo.receiveProgress.value))

        scope.launch {
            combine(
                repo.receiverState,
                repo.sendProgress,
                repo.receiveProgress,
                repo.isScanning,
                repo.activeSendTaskId,
            ) { recv, sendProg, recvProg, scanning, sendTaskId ->
                ServiceSnapshot(recv, sendProg, recvProg, scanning, sendTaskId != null)
            }.collect { snap ->
                updateLocks(snap)
                val activeRecv = snap.recv.lanRunning || snap.recv.tailcatRunning
                val activeTransfer = snap.sending || (snap.recvProg != null && !snap.recvProg.done)
                if (!activeRecv && !activeTransfer) {
                    stopSelf()
                    return@collect
                }
                val now = System.currentTimeMillis()
                if (!activeTransfer || now - lastNotifyMs >= 350L) {
                    lastNotifyMs = now
                    notificationManager.notify(
                        NOTIFICATION_ID,
                        buildNotification(snap.recv, snap.sendProg, snap.recvProg),
                    )
                }
            }
        }
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        if (intent?.action == ACTION_STOP_ALL) {
            val repo = (application as DriftApplication).repository
            repo.stopAllReceiversAndTransfers()
            stopSelf()
            return START_NOT_STICKY
        }
        return START_STICKY
    }

    override fun onDestroy() {
        releaseAllLocks()
        scope.cancel()
        super.onDestroy()
    }

    override fun onBind(intent: Intent?): IBinder? = null

    private fun startAsForeground(notification: Notification) {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.UPSIDE_DOWN_CAKE) {
            startForeground(NOTIFICATION_ID, notification, ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC)
        } else {
            startForeground(NOTIFICATION_ID, notification)
        }
    }

    private fun updateLocks(snap: ServiceSnapshot) {
        val wantMulticast = snap.recv.lanRunning || snap.scanning
        if (wantMulticast) {
            runCatching { if (multicastLock?.isHeld == false) multicastLock?.acquire() }
        } else {
            runCatching { if (multicastLock?.isHeld == true) multicastLock?.release() }
        }

        val wantTransferLocks = snap.sending || (snap.recvProg != null && !snap.recvProg.done)
        if (wantTransferLocks) {
            runCatching { if (wifiLock?.isHeld == false) wifiLock?.acquire() }
            runCatching { if (wakeLock?.isHeld == false) wakeLock?.acquire(30 * 60 * 1000L) }
        } else {
            runCatching { if (wifiLock?.isHeld == true) wifiLock?.release() }
            runCatching { if (wakeLock?.isHeld == true) wakeLock?.release() }
        }
    }

    private fun releaseAllLocks() {
        runCatching { if (multicastLock?.isHeld == true) multicastLock?.release() }
        runCatching { if (wifiLock?.isHeld == true) wifiLock?.release() }
        runCatching { if (wakeLock?.isHeld == true) wakeLock?.release() }
    }

    private fun buildNotification(
        recv: ReceiverStateDto,
        sendProg: ProgressEventDto?,
        recvProg: ProgressEventDto?,
    ): Notification {
        val openIntent = PendingIntent.getActivity(
            this,
            0,
            Intent(this, MainActivity::class.java).apply {
                flags = Intent.FLAG_ACTIVITY_SINGLE_TOP or Intent.FLAG_ACTIVITY_CLEAR_TOP
            },
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE,
        )
        val stopIntent = PendingIntent.getService(
            this,
            1,
            Intent(this, DropTransferService::class.java).apply { action = ACTION_STOP_ALL },
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE,
        )

        val builder = NotificationCompat.Builder(this, CHANNEL_ID)
            .setSmallIcon(android.R.drawable.stat_sys_download_done)
            .setContentIntent(openIntent)
            .setOngoing(true)
            .setOnlyAlertOnce(true)
            .addAction(android.R.drawable.ic_menu_close_clear_cancel, "全部停止", stopIntent)

        val activeProg = when {
            sendProg != null && !sendProg.done -> sendProg
            recvProg != null && !recvProg.done -> recvProg
            else -> null
        }

        if (activeProg != null) {
            val pct = (activeProg.percent * 100).toInt().coerceIn(0, 100)
            val dirLabel = if (activeProg.direction == "send") "正在发送" else "正在接收"
            val stateLabel = if (activeProg.paused) "已暂停" else formatSpeed(activeProg.speedBps)
            builder
                .setSmallIcon(
                    if (activeProg.direction == "send") android.R.drawable.stat_sys_upload
                    else android.R.drawable.stat_sys_download
                )
                .setContentTitle("$dirLabel · ${activeProg.fileName.ifBlank { activeProg.peerName }}")
                .setContentText("$pct% · $stateLabel (${activeProg.fileIndex}/${activeProg.fileCount})")
                .setProgress(100, pct, false)
        } else {
            val parts = buildList {
                if (recv.lanRunning) add("局域网 ${recv.lanUrl.ifBlank { ":${recv.lanPort}" }}")
                if (recv.tailcatBusy) add("跨网 P2P 启动中…")
                else if (recv.tailcatRunning) add("跨网 P2P 在线")
            }
            builder
                .setContentTitle("Drift 快传等待接收中")
                .setContentText(parts.joinToString(" · ").ifBlank { "快传服务运行中" })
        }

        return builder.build()
    }

    private data class ServiceSnapshot(
        val recv: ReceiverStateDto,
        val sendProg: ProgressEventDto?,
        val recvProg: ProgressEventDto?,
        val scanning: Boolean,
        val sending: Boolean,
    )

    companion object {
        const val CHANNEL_ID = "drift_drop_service"
        const val NOTIFICATION_ID = 7777
        const val ACTION_STOP_ALL = "com.drift.drop.action.STOP_ALL"

        fun ensureNotificationChannel(context: Context) {
            val nm = context.getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
            if (nm.getNotificationChannel(CHANNEL_ID) == null) {
                val channel = NotificationChannel(
                    CHANNEL_ID,
                    "Drift 快传服务",
                    NotificationManager.IMPORTANCE_LOW,
                ).apply {
                    description = "局域网与跨网快传后台保活及传输进度通知"
                    setShowBadge(false)
                }
                nm.createNotificationChannel(channel)
            }
        }

        fun ensureRunning(context: Context) {
            val intent = Intent(context, DropTransferService::class.java)
            runCatching { ContextCompat.startForegroundService(context, intent) }
        }
    }
}
