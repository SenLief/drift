package com.drift.drop.data

import android.net.Uri
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

// --- Go mobile/core JSON DTOs ---

@Serializable
data class CustomDerpNodeDto(
    val name: String = "",
    val host: String = "",
    @SerialName("derp_port") val derpPort: Int = 443,
    @SerialName("stun_port") val stunPort: Int = 3478,
    val ipv4: String = "",
    @SerialName("insecure_for_tests") val insecureForTests: Boolean = false,
    val disabled: Boolean = false,
) {
    fun key(): String = "${host.trim().lowercase()}:${if (derpPort in 1..65535) derpPort else 443}"
}

@Serializable
data class DerpProbeResultDto(
    val name: String = "",
    val host: String = "",
    @SerialName("derp_port") val derpPort: Int = 443,
    val ok: Boolean = false,
    @SerialName("latency_ms") val latencyMs: Long = 0L,
    val error: String = "",
) {
    fun key(): String = "${host.trim().lowercase()}:${if (derpPort in 1..65535) derpPort else 443}"
}

data class PendingDerpSyncOffer(
    val peerName: String,
    val nodes: List<CustomDerpNodeDto>,
)

@Serializable
data class EngineConfigDto(
    @SerialName("data_dir") val dataDir: String,
    @SerialName("receive_dir") val receiveDir: String,
    @SerialName("backup_dir") val backupDir: String = "",
    @SerialName("device_name") val deviceName: String,
    val port: Int = 7777,
    @SerialName("multicast_addr") val multicastAddr: String = "239.255.77.77:53318",
    @SerialName("auto_accept") val autoAccept: Boolean = false,
    @SerialName("allow_peers") val allowPeers: List<String> = emptyList(),
    @SerialName("preshared_key") val presharedKey: String = "",
    @SerialName("use_custom_derp") val useCustomDerp: Boolean = false,
    @SerialName("derp_fallback_public") val derpFallbackPublic: Boolean = false,
    @SerialName("custom_derp_nodes") val customDerpNodes: List<CustomDerpNodeDto> = emptyList(),
    @SerialName("derp_map_json") val derpMapJson: String = "",
    @SerialName("mem_limit_mb") val memLimitMb: Int = 96,
    @SerialName("idle_grace_sec") val idleGraceSec: Int = 180,
    @SerialName("offer_timeout_ms") val offerTimeoutMs: Int = 28_000,
)

@Serializable
data class ReceiverStateDto(
    val running: Boolean = false,
    @SerialName("lan_running") val lanRunning: Boolean = false,
    @SerialName("lan_port") val lanPort: Int = 7777,
    @SerialName("lan_url") val lanUrl: String = "",
    @SerialName("lan_error") val lanError: String = "",
    @SerialName("tailcat_running") val tailcatRunning: Boolean = false,
    @SerialName("tailcat_busy") val tailcatBusy: Boolean = false,
    @SerialName("tailcat_url") val tailcatUrl: String = "",
    @SerialName("tailcat_error") val tailcatError: String = "",
    @SerialName("active_derp") val activeDerp: String = "",
    @SerialName("auto_accept") val autoAccept: Boolean = false,
    @SerialName("device_name") val deviceName: String = "",
    @SerialName("receive_dir") val receiveDir: String = "",
)

@Serializable
data class OfferFileItemDto(
    @SerialName("rel_path") val relPath: String = "",
    val size: Long = 0L,
)

@Serializable
data class OfferEventDto(
    @SerialName("offer_id") val offerId: String = "",
    val kind: String = "file", // "file" or "text"
    @SerialName("sender_name") val senderName: String = "",
    val files: List<OfferFileItemDto> = emptyList(),
    @SerialName("total_bytes") val totalBytes: Long = 0L,
    val text: String = "",
    @SerialName("timeout_sec") val timeoutSec: Int = 60,
)

@Serializable
data class ProgressEventDto(
    @SerialName("task_id") val taskId: String = "",
    val direction: String = "",
    @SerialName("peer_name") val peerName: String = "",
    @SerialName("backup_task") val backupTask: String = "",
    @SerialName("file_name") val fileName: String = "",
    @SerialName("file_index") val fileIndex: Int = 0,
    @SerialName("file_count") val fileCount: Int = 0,
    @SerialName("bytes_done") val bytesDone: Long = 0L,
    @SerialName("bytes_total") val bytesTotal: Long = 0L,
    @SerialName("speed_bps") val speedBps: Double = 0.0,
    val percent: Double = 0.0,
    val paused: Boolean = false,
    val done: Boolean = false,
)

@Serializable
data class FileReceivedEventDto(
    @SerialName("saved_path") val savedPath: String = "",
    @SerialName("file_name") val fileName: String = "",
    @SerialName("rel_path") val relPath: String = "",
    val size: Long = 0L,
    val timestamp: Long = 0L,
)

@Serializable
data class TextReceivedEventDto(
    @SerialName("sender_name") val senderName: String = "",
    val text: String = "",
    val timestamp: Long = 0L,
)

@Serializable
data class PeerDto(
    @SerialName("device_name") val deviceName: String = "",
    @SerialName("node_key") val nodeKey: String = "",
    @SerialName("lan_addr") val lanAddr: String = "",
    val port: Int = 7777,
    val addr: String = "",
)

@Serializable
data class SendTargetDto(
    val name: String,
    @SerialName("node_key") val nodeKey: String = "",
    val addr: String,
    @SerialName("lan_addr") val lanAddr: String = "",
    @SerialName("tailcat_addr") val tailcatAddr: String = "",
    @SerialName("pair_token") val pairToken: String = "",
    @SerialName("route_kind") val routeKind: String = "",
    @SerialName("derp_nodes") val derpNodes: List<CustomDerpNodeDto> = emptyList(),
)

@Serializable
data class SendFileItemDto(
    val path: String? = null,
    val fd: Int? = null,
    @SerialName("rel_path") val relPath: String? = null,
    val size: Long? = null,
    @SerialName("mod_time_sec") val modTimeSec: Long = 0L,
    @SerialName("force_upload") val forceUpload: Boolean = false,
)

@Serializable
data class SendFilesRequestDto(
    val targets: List<SendTargetDto>,
    val items: List<SendFileItemDto>,
    @SerialName("backup_task") val backupTask: String = "",
    @SerialName("conflict_mode") val conflictMode: String = "",
    @SerialName("max_versions") val maxVersions: Int = 0,
    @SerialName("skip_same_size") val skipSameSize: Boolean = false,
)

@Serializable
data class TargetResultDto(
    val name: String = "",
    @SerialName("node_key") val nodeKey: String = "",
    val addr: String = "",
    val ok: Boolean = false,
    val unpaired: Boolean = false,
    @SerialName("route_kind") val routeKind: String = "",
    @SerialName("conn_summary") val connSummary: String = "",
    @SerialName("latency_ms") val latencyMs: Long = 0L,
    @SerialName("lan_addr") val lanAddr: String = "",
    @SerialName("tailcat_addr") val tailcatAddr: String = "",
    @SerialName("uploaded_paths") val uploadedPaths: List<String> = emptyList(),
    @SerialName("skipped_paths") val skippedPaths: List<String> = emptyList(),
    val error: String = "",
)

@Serializable
data class BackupVersionEntryDto(
    @SerialName("version_path") val versionPath: String = "",
    @SerialName("orig_rel_path") val origRelPath: String = "",
    val timestamp: String = "",
    val size: Long = 0L,
    @SerialName("mod_time") val modTime: String = "",
)

@Serializable
data class BackupVersionsResponseDto(
    val task: String = "",
    val versions: List<BackupVersionEntryDto> = emptyList(),
    @SerialName("total_bytes") val totalBytes: Long = 0L,
    val count: Int = 0,
)

@Serializable
data class BackupPruneRequestDto(
    val task: String,
    val paths: List<String> = emptyList(),
    @SerialName("keep_last") val keepLast: Int = 0,
    @SerialName("older_than_days") val olderThanDays: Int = 0,
    val all: Boolean = false,
)

@Serializable
data class BackupPruneResponseDto(
    val task: String = "",
    val deleted: Int = 0,
    @SerialName("freed_bytes") val freedBytes: Long = 0L,
)

@Serializable
data class BackupReceiveEventDto(
    val task: String = "",
    @SerialName("sender_name") val senderName: String = "",
    @SerialName("local_dir") val localDir: String = "",
    @SerialName("conflict_mode") val conflictMode: String = "",
    @SerialName("received_count") val receivedCount: Int = 0,
    @SerialName("skipped_count") val skippedCount: Int = 0,
    @SerialName("received_bytes") val receivedBytes: Long = 0L,
    @SerialName("received_files") val receivedFiles: List<String> = emptyList(),
    val timestamp: Long = 0L,
)

@Serializable
data class LocalIncomingBackupDto(
    val task: String = "",
    @SerialName("sender_name") val senderName: String = "",
    @SerialName("local_dir") val localDir: String = "",
    @SerialName("is_custom_dir") val isCustomDir: Boolean = false,
    @SerialName("conflict_mode") val conflictMode: String = "",
    @SerialName("file_count") val fileCount: Int = 0,
    @SerialName("total_bytes") val totalBytes: Long = 0L,
    @SerialName("version_count") val versionCount: Int = 0,
    @SerialName("version_bytes") val versionBytes: Long = 0L,
    @SerialName("last_received_at") val lastReceivedAt: Long = 0L,
    @SerialName("last_received_count") val lastReceivedCount: Int = 0,
    @SerialName("last_skipped_count") val lastSkippedCount: Int = 0,
)

@Serializable
data class CustomBackupDir(
    val treeUri: String,
    val label: String,
)

@Serializable
data class LocalBackupFileEntryDto(
    val name: String = "",
    @SerialName("rel_path") val relPath: String = "",
    @SerialName("abs_path") val absPath: String = "",
    @SerialName("is_dir") val isDir: Boolean = false,
    val size: Long = 0L,
    @SerialName("mod_time") val modTime: Long = 0L,
)

@Serializable
data class PairedPeerDto(
    val key: String = "",
    val name: String = "",
    @SerialName("node_key") val nodeKey: String = "",
    val addr: String = "",
    @SerialName("lan_addr") val lanAddr: String = "",
    @SerialName("tailcat_addr") val tailcatAddr: String = "",
    @SerialName("pair_token") val pairToken: String = "",
    @SerialName("route_kind") val routeKind: String = "",
    @SerialName("derp_nodes") val derpNodes: List<CustomDerpNodeDto> = emptyList(),
)

@Serializable
data class VerifyPeerResultDto(
    val key: String = "",
    val status: String = "offline", // "online", "unpaired", or "offline"
    @SerialName("route_kind") val routeKind: String = "",
    @SerialName("conn_summary") val connSummary: String = "",
    @SerialName("latency_ms") val latencyMs: Long = 0L,
    val name: String = "",
    @SerialName("node_key") val nodeKey: String = "",
    @SerialName("lan_addr") val lanAddr: String = "",
    @SerialName("tailcat_addr") val tailcatAddr: String = "",
    @SerialName("derp_nodes") val derpNodes: List<CustomDerpNodeDto> = emptyList(),
)

@Serializable
data class PairingQrDto(
    @SerialName("qr_payload") val qrPayload: String = "",
    @SerialName("pair_code") val pairCode: String = "",
    @SerialName("lan_url") val lanUrl: String = "",
    @SerialName("tailcat_url") val tailcatUrl: String = "",
    @SerialName("expires_in_sec") val expiresInSec: Int = 300,
)

@Serializable
data class SendFinishedEventDto(
    @SerialName("task_id") val taskId: String = "",
    val canceled: Boolean = false,
    val results: List<TargetResultDto> = emptyList(),
)

@Serializable
data class NetworkInterfaceDto(
    val name: String,
    val index: Int = 0,
    val mtu: Int = 1500,
    @SerialName("is_up") val isUp: Boolean = true,
    val loopback: Boolean = false,
    val multicast: Boolean = true,
    val addrs: List<String> = emptyList(),
)

@Serializable
data class NetworkSnapshotDto(
    @SerialName("wifi_ipv4") val wifiIpv4: String = "",
    @SerialName("lan_ipv4s") val lanIpv4s: List<String> = emptyList(),
    @SerialName("default_if_name") val defaultIfName: String = "",
    @SerialName("default_gateway") val defaultGateway: String = "",
    val interfaces: List<NetworkInterfaceDto> = emptyList(),
    @SerialName("network_changed") val networkChanged: Boolean = false,
)

// --- Android App Persistent & UI Models ---

@Serializable
enum class ThemeMode {
    SYSTEM,
    LIGHT,
    DARK,
}

@Serializable
data class AppSettings(
    val deviceName: String = android.os.Build.MODEL ?: "Android",
    val port: Int = 7777,
    val autoAccept: Boolean = false,
    val customBackupTreeUri: String = "",
    val customBackupTreeLabel: String = "",
    val saveMediaToGallery: Boolean = false,
    val allowPeersRaw: String = "",
    val presharedKey: String = "",
    val useCustomDerp: Boolean = false,
    val derpFallbackPublic: Boolean = true,
    val customDerpNodes: List<CustomDerpNodeDto> = emptyList(),
    val derpMapJson: String = "",
    val themeMode: ThemeMode = ThemeMode.SYSTEM,
)

// --- Standalone Multi-Task Incremental Backup Models (M3+) ---

data class PhotoAlbumBucket(
    val bucketId: String,
    val name: String,
    val count: Int,
)

@Serializable
enum class BackupSourceType {
    ALBUM,
    FOLDER,
    PICKED_MEDIA,
}

@Serializable
data class BackupTargetRef(
    val key: String,
    val name: String,
    val nodeKey: String = "",
    val addr: String = "",
    val lanAddr: String = "",
    val tailcatAddr: String = "",
    val pairToken: String = "",
    val derpNodes: List<CustomDerpNodeDto> = emptyList(),
)

@Serializable
data class PickedMediaEntry(
    val uriString: String,
    val displayName: String,
    val size: Long = 0L,
    val modTimeSec: Long = 0L,
)

@Serializable
data class BackupTaskConfig(
    val id: String,
    val name: String,
    val sourceType: BackupSourceType = BackupSourceType.ALBUM,
    // Album source
    val selectedBuckets: Set<String> = emptySet(),
    val selectedBucketNames: Map<String, String> = emptyMap(),
    val includeVideos: Boolean = true,
    // Folder (SAF tree) source
    val folderUri: String = "",
    val folderLabel: String = "",
    // Picked photos/videos source
    val pickedItems: List<PickedMediaEntry> = emptyList(),
    // Fixed bound target devices (independent of Quick Drop selection; supports multi-target)
    val targets: List<BackupTargetRef> = emptyList(),
    // Conflict policy: "skip" (default for media), "keep_versions" (default for folders), "overwrite"
    val conflictMode: String = "skip",
    val maxVersions: Int = 5,
    val createdAt: Long = System.currentTimeMillis(),
)

@Serializable
data class BackupFileStamp(
    val size: Long = 0L,
    val modTimeSec: Long = 0L,
)

@Serializable
data class BackupTargetProgressState(
    val targetKey: String = "",
    val targetName: String = "",
    val selectedBuckets: Set<String> = emptySet(),
    val includeVideos: Boolean = true,
    val folderUri: String = "",
    val watermarkSec: Long = 0L,
    val backedUpFiles: Map<String, BackupFileStamp> = emptyMap(),
    val lastBackupAt: Long = 0L,
    val lastUploaded: Int = 0,
    val lastSkipped: Int = 0,
    val lastRoute: String = "",
    val lastError: String = "",
)

@Serializable
data class BackupTaskState(
    val taskId: String = "",
    val targetStates: Map<String, BackupTargetProgressState> = emptyMap(),
    val lastRunAt: Long = 0L,
    val lastSummary: String = "",
)

data class BackupTargetCheckItem(
    val target: BackupTargetRef,
    val resolvedSendTarget: SendTargetDto?,
    val status: String, // "online", "offline", "unpaired"
    val connSummary: String = "",
    val latencyMs: Long = 0L,
)

data class BackupPreflightPrompt(
    val taskId: String,
    val taskName: String,
    val fullCheck: Boolean,
    val results: List<BackupTargetCheckItem>,
) {
    val onlineItems: List<BackupTargetCheckItem> get() = results.filter { it.status == "online" && it.resolvedSendTarget != null }
    val offlineItems: List<BackupTargetCheckItem> get() = results.filter { it.status == "offline" }
    val unpairedItems: List<BackupTargetCheckItem> get() = results.filter { it.status == "unpaired" }
    val allUnavailable: Boolean get() = onlineItems.isEmpty()
}

data class BackupRunStatus(
    val taskId: String = "",
    val taskName: String = "",
    val running: Boolean = false,
    val verifying: Boolean = false,
    val paused: Boolean = false,
    val currentTargetName: String = "",
    val targetIndex: Int = 0,
    val targetCount: Int = 0,
    val phase: String = "",
    val scanned: Int = 0,
    val totalToUpload: Int = 0,
    val uploaded: Int = 0,
    val skipped: Int = 0,
    val currentFile: String = "",
    val percent: Float = 0f,
    val speedBps: Double = 0.0,
    val connSummary: String = "",
    val error: String = "",
)

@Serializable
data class SavedPeer(
    val name: String,
    val addr: String,
    val nodeKey: String = "",
    val lanAddr: String = "",
    val tailcatAddr: String = "",
    val pairToken: String = "",
    val derpNodes: List<CustomDerpNodeDto> = emptyList(),
) {
    fun primaryAddr(): String =
        tailcatAddr.ifBlank { lanAddr.ifBlank { addr } }

    fun effectiveLanAddr(): String = lanAddr.ifBlank {
        val primary = primaryAddr()
        if (primary.startsWith("http://") || primary.startsWith("https://")) primary else ""
    }

    fun effectiveTailcatAddr(): String = tailcatAddr.ifBlank {
        val primary = primaryAddr()
        if (primary.startsWith("tailcat://")) primary else ""
    }
}

data class PeerPresence(
    val checked: Boolean = false,
    val online: Boolean = false,
    val unpaired: Boolean = false,
    val routeKind: String = "", // "lan" or "tailcat"
    val connSummary: String = "",
    val latencyMs: Long = 0L,
)

data class UnifiedPeer(
    val key: String,
    val name: String,
    val nodeKey: String = "",
    val addr: String,
    val lanAddr: String = "",
    val tailcatAddr: String = "",
    val pairToken: String = "",
    val derpNodes: List<CustomDerpNodeDto> = emptyList(),
    val isSaved: Boolean,
    val isLan: Boolean,
    val isTailcat: Boolean,
    val online: Boolean,
    val unpaired: Boolean = false,
    val checked: Boolean,
    val routeKind: String = "",
    val connSummary: String = "",
    val latencyMs: Long,
)

data class PendingSendItem(
    val id: String,
    val uri: Uri,
    val displayName: String,
    val relPath: String,
    val size: Long,
    val mimeType: String,
)

@Serializable
data class TransferHistoryItem(
    val id: String,
    val timestamp: Long,
    val direction: String, // "in" or "out"
    val kind: String, // "file" or "text"
    val peerName: String,
    val title: String,
    val size: Long = 0L,
    val uriString: String = "",
    val mimeType: String = "",
    val text: String = "",
    val savedLocation: String = "",
)

data class LogEntry(
    val id: Long,
    val timestamp: Long,
    val level: String,
    val source: String,
    val message: String,
)

fun formatBytes(bytes: Long): String = when {
    bytes >= 1L shl 30 -> String.format("%.2f GB", bytes.toDouble() / (1L shl 30))
    bytes >= 1L shl 20 -> String.format("%.1f MB", bytes.toDouble() / (1L shl 20))
    bytes >= 1L shl 10 -> String.format("%.1f KB", bytes.toDouble() / (1L shl 10))
    else -> "$bytes B"
}

fun formatSpeed(bps: Double): String {
    if (bps <= 0.0) return "0 B/s"
    return "${formatBytes(bps.toLong())}/s"
}
