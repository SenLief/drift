package com.drift.drop.data

import android.content.Context
import android.net.Uri
import android.net.wifi.WifiManager
import android.os.ParcelFileDescriptor
import com.drift.core.driftcore.Driftcore
import com.drift.core.driftcore.Engine
import com.drift.core.driftcore.EventListener
import com.drift.drop.service.DropTransferService
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.stateIn
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import java.io.File
import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong

class DriftRepository(private val appContext: Context) : EventListener {

    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val json = Json {
        ignoreUnknownKeys = true
        encodeDefaults = true
    }

    val prefs = PrefsStore(appContext)
    val storage = FileStorageHelper(appContext)
    private val logSeq = AtomicLong(1L)

    private var engine: Engine? = null
    private var networkMonitor: NetworkMonitor? = null
    private var activeTempCleanup: (() -> Unit)? = null
    private var offerTimeoutJob: Job? = null
    private var fgDiscoveryLock: WifiManager.MulticastLock? = null
    private val fgDiscMutex = Mutex()
    private val isAppForeground = AtomicBoolean(false)
    private val hasInitialRefresh = AtomicBoolean(false)

    @Volatile
    private var lastRefreshAtMs: Long = 0L

    @Volatile
    private var lastReceivePeerName: String = ""

    private val _settings = MutableStateFlow(prefs.loadSettings())
    val settings: StateFlow<AppSettings> = _settings.asStateFlow()

    private val _receiverState = MutableStateFlow(ReceiverStateDto())
    val receiverState: StateFlow<ReceiverStateDto> = _receiverState.asStateFlow()

    private val _lanPeers = MutableStateFlow<List<PeerDto>>(emptyList())
    private val _savedPeers = MutableStateFlow(migrateSavedPeers(prefs.loadSavedPeers()))
    val savedPeers: StateFlow<List<SavedPeer>> = _savedPeers.asStateFlow()

    private val _peerStatus = MutableStateFlow<Map<String, PeerPresence>>(emptyMap())

    val unifiedPeers: StateFlow<List<UnifiedPeer>> = combine(
        _savedPeers,
        _lanPeers,
        _peerStatus,
    ) { saved, lan, status ->
        buildUnifiedPeers(saved, lan, status)
    }.stateIn(scope, SharingStarted.Eagerly, emptyList())

    private val _selectedTargets = MutableStateFlow<Set<String>>(emptySet())
    val selectedTargets: StateFlow<Set<String>> = _selectedTargets.asStateFlow()

    private val _isScanning = MutableStateFlow(false)
    val isScanning: StateFlow<Boolean> = _isScanning.asStateFlow()

    private val _probingPeers = MutableStateFlow<Set<String>>(emptySet())
    val probingPeers: StateFlow<Set<String>> = _probingPeers.asStateFlow()

    private val _lanAutoDiscoveryActive = MutableStateFlow(false)
    val lanAutoDiscoveryActive: StateFlow<Boolean> = _lanAutoDiscoveryActive.asStateFlow()

    private val _isPairing = MutableStateFlow(false)
    val isPairing: StateFlow<Boolean> = _isPairing.asStateFlow()

    private val _pendingDerpSync = MutableStateFlow<PendingDerpSyncOffer?>(null)
    val pendingDerpSync: StateFlow<PendingDerpSyncOffer?> = _pendingDerpSync.asStateFlow()

    private val _derpProbeResults = MutableStateFlow<Map<String, DerpProbeResultDto>>(emptyMap())
    val derpProbeResults: StateFlow<Map<String, DerpProbeResultDto>> = _derpProbeResults.asStateFlow()

    private val _isProbingDerp = MutableStateFlow(false)
    val isProbingDerp: StateFlow<Boolean> = _isProbingDerp.asStateFlow()

    private val _pendingFiles = MutableStateFlow<List<PendingSendItem>>(emptyList())
    val pendingFiles: StateFlow<List<PendingSendItem>> = _pendingFiles.asStateFlow()

    private val _activeSendTaskId = MutableStateFlow<String?>(null)
    val activeSendTaskId: StateFlow<String?> = _activeSendTaskId.asStateFlow()

    private val _sendProgress = MutableStateFlow<ProgressEventDto?>(null)
    val sendProgress: StateFlow<ProgressEventDto?> = _sendProgress.asStateFlow()

    private val _receiveProgress = MutableStateFlow<ProgressEventDto?>(null)
    val receiveProgress: StateFlow<ProgressEventDto?> = _receiveProgress.asStateFlow()

    private val _pendingOffer = MutableStateFlow<OfferEventDto?>(null)
    val pendingOffer: StateFlow<OfferEventDto?> = _pendingOffer.asStateFlow()

    private val _backupRecvProgress = MutableStateFlow<ProgressEventDto?>(null)
    val backupRecvProgress: StateFlow<ProgressEventDto?> = _backupRecvProgress.asStateFlow()

    private val _incomingBackups = MutableStateFlow<List<LocalIncomingBackupDto>>(emptyList())
    val incomingBackups: StateFlow<List<LocalIncomingBackupDto>> = _incomingBackups.asStateFlow()

    private val _incomingCustomDirs = MutableStateFlow(prefs.loadIncomingBackupCustomDirs())
    val incomingCustomDirs: StateFlow<Map<String, CustomBackupDir>> = _incomingCustomDirs.asStateFlow()

    private val _history = MutableStateFlow(prefs.loadHistory())
    val history: StateFlow<List<TransferHistoryItem>> = _history.asStateFlow()

    private val _logs = MutableStateFlow<List<LogEntry>>(emptyList())
    val logs: StateFlow<List<LogEntry>> = _logs.asStateFlow()

    private val _nodePublicKey = MutableStateFlow("")
    val nodePublicKey: StateFlow<String> = _nodePublicKey.asStateFlow()

    private val _toastEvents = MutableSharedFlow<String>(extraBufferCapacity = 8)
    val toastEvents: SharedFlow<String> = _toastEvents.asSharedFlow()

    private val _sharedTextDraft = MutableStateFlow<String?>(null)
    val sharedTextDraft: StateFlow<String?> = _sharedTextDraft.asStateFlow()

    private val _incomingTabEvents = MutableSharedFlow<Int>(extraBufferCapacity = 4)
    val incomingTabEvents: SharedFlow<Int> = _incomingTabEvents.asSharedFlow()

    // Standalone Multi-Task Incremental Backup state (M3+)
    private val _backupTasks = MutableStateFlow(prefs.loadBackupTasks())
    val backupTasks: StateFlow<List<BackupTaskConfig>> = _backupTasks.asStateFlow()

    private val _backupTaskStates = MutableStateFlow(prefs.loadBackupTaskStates())
    val backupTaskStates: StateFlow<Map<String, BackupTaskState>> = _backupTaskStates.asStateFlow()

    private val _photoAlbums = MutableStateFlow<List<PhotoAlbumBucket>>(emptyList())
    val photoAlbums: StateFlow<List<PhotoAlbumBucket>> = _photoAlbums.asStateFlow()

    private val _backupRunStatus = MutableStateFlow(BackupRunStatus())
    val backupRunStatus: StateFlow<BackupRunStatus> = _backupRunStatus.asStateFlow()

    private val _backupPreflightPrompt = MutableStateFlow<BackupPreflightPrompt?>(null)
    val backupPreflightPrompt: StateFlow<BackupPreflightPrompt?> = _backupPreflightPrompt.asStateFlow()

    private var backupJob: Job? = null

    @Volatile
    private var activeBackupTaskId: String? = null

    @Volatile
    private var backupBatchDeferred: CompletableDeferred<SendFinishedEventDto>? = null

    @Volatile
    private var backupBaseUploaded: Int = 0

    @Volatile
    private var backupTotalCandidates: Int = 0

    fun init() {
        if (engine != null) return
        scope.launch { storage.sweepOrphanTempFiles() }
        val cfg = buildEngineConfig(_settings.value)
        try {
            val eng = Driftcore.newEngine(json.encodeToString(cfg), this)
            engine = eng
            _nodePublicKey.value = eng.nodePublicKey()
            syncTrustedPeersToCore(eng, _savedPeers.value)
            parseReceiverState(eng.getReceiverState())?.let { _receiverState.value = it }
            refreshIncomingBackups()
            appendLog("info", "Core", "内核已就绪 (${Driftcore.version()})")

            networkMonitor = NetworkMonitor(appContext) { snap ->
                scope.launch {
                    runCatching { eng.updateNetworkState(json.encodeToString(snap)) }
                    if (snap.networkChanged && isAppForeground.get()) {
                        refreshPeers(userInitiated = false)
                    }
                }
            }.also { it.start() }
        } catch (t: Throwable) {
            appendLog("err", "Core", "初始化内核失败: ${t.message}")
            emitToast("初始化快传内核失败: ${t.message}")
        }
    }

    private fun migrateSavedPeers(raw: List<SavedPeer>): List<SavedPeer> =
        raw.map { sp ->
            val norm = Driftcore.normalizeAddr(sp.addr)
            val lan = sp.lanAddr.ifBlank {
                if (norm.startsWith("http://") || norm.startsWith("https://")) norm else ""
            }
            val tc = Driftcore.normalizeAddr(sp.tailcatAddr).ifBlank {
                if (norm.startsWith("tailcat://")) norm else ""
            }
            val primary = tc.ifBlank { lan.ifBlank { norm } }
            sp.copy(addr = primary, lanAddr = lan, tailcatAddr = tc)
        }

    private fun buildEngineConfig(s: AppSettings): EngineConfigDto {
        val dataDir = File(appContext.filesDir, "drift_core").apply { mkdirs() }
        val recvDir = File(appContext.filesDir, "incoming").apply { mkdirs() }
        val backupDir = File(appContext.filesDir, "backups").apply { mkdirs() }
        val allowList = s.allowPeersRaw
            .split(',', '，', ';', '；', '\n', '\r')
            .map { it.trim() }
            .filter { it.isNotEmpty() }
        return EngineConfigDto(
            dataDir = dataDir.absolutePath,
            receiveDir = recvDir.absolutePath,
            backupDir = backupDir.absolutePath,
            deviceName = s.deviceName.ifBlank { android.os.Build.MODEL ?: "Android" },
            port = s.port.coerceIn(1, 65535),
            autoAccept = s.autoAccept,
            allowPeers = allowList,
            presharedKey = s.presharedKey.trim(),
            useCustomDerp = s.useCustomDerp,
            derpFallbackPublic = s.derpFallbackPublic,
            customDerpNodes = s.customDerpNodes,
            derpMapJson = s.derpMapJson.trim(),
        )
    }

    private fun syncTrustedPeersToCore(eng: Engine?, peers: List<SavedPeer>) {
        if (eng == null) return
        val dtos = peers.map { it.toPairedPeerDto() }
        runCatching { eng.setTrustedPeers(json.encodeToString(dtos)) }
    }

    private fun pushNetworkSnapshot(eng: Engine) {
        networkMonitor?.currentSnapshot(false)?.let { snap ->
            runCatching { eng.updateNetworkState(json.encodeToString(snap)) }
        }
    }

    private fun SavedPeer.toPairedPeerDto(): PairedPeerDto {
        val primary = primaryAddr()
        return PairedPeerDto(
            key = primary,
            name = name,
            nodeKey = nodeKey,
            addr = primary,
            lanAddr = lanAddr,
            tailcatAddr = tailcatAddr,
            pairToken = pairToken,
            derpNodes = derpNodes,
        )
    }

    private fun PairedPeerDto.toSavedPeer(): SavedPeer = SavedPeer(
        name = name.ifBlank { addr },
        addr = tailcatAddr.ifBlank { lanAddr.ifBlank { addr } },
        nodeKey = nodeKey,
        lanAddr = lanAddr,
        tailcatAddr = tailcatAddr,
        pairToken = pairToken,
        derpNodes = derpNodes,
    )

    // --- Go EventListener callbacks ---

    override fun onReceiverStateChanged(stateJSON: String) {
        val st = parseReceiverState(stateJSON) ?: return
        _receiverState.value = st
        if (st.running || st.lanRunning || st.tailcatRunning) {
            DropTransferService.ensureRunning(appContext)
        }
    }

    override fun onOfferReceived(offerID: String, offerJSON: String) {
        val ev = runCatching { json.decodeFromString<OfferEventDto>(offerJSON) }.getOrNull() ?: return
        if (ev.senderName.isNotBlank()) {
            lastReceivePeerName = ev.senderName
        }
        _pendingOffer.value = ev
        offerTimeoutJob?.cancel()
        val waitSec = ev.timeoutSec.coerceIn(5, 60)
        offerTimeoutJob = scope.launch {
            delay(waitSec * 1000L)
            if (_pendingOffer.value?.offerId == ev.offerId) {
                _pendingOffer.value = null
            }
        }
    }

    override fun onBackupReceived(eventJSON: String) {
        val ev = runCatching { json.decodeFromString<BackupReceiveEventDto>(eventJSON) }.getOrNull() ?: return
        refreshIncomingBackups()
        val sender = ev.senderName.ifBlank { "远端设备" }
        val customPerTask = _incomingCustomDirs.value[ev.task]
        val globalCustomUri = _settings.value.customBackupTreeUri
        val targetTreeUriStr = customPerTask?.treeUri?.ifBlank { null } ?: globalCustomUri.ifBlank { null }
        val subRoot = if (customPerTask != null) null else ev.task

        if (targetTreeUriStr != null && ev.receivedFiles.isNotEmpty() && ev.localDir.isNotBlank()) {
            scope.launch {
                val treeUri = Uri.parse(targetTreeUriStr)
                val baseDir = File(ev.localDir)
                var mirrored = 0
                for (rel in ev.receivedFiles) {
                    val f = File(baseDir, rel)
                    if (storage.mirrorFileToDocumentTree(f, rel, treeUri, subRoot)) {
                        mirrored++
                    }
                }
                if (mirrored > 0) {
                    val label = customPerTask?.label ?: _settings.value.customBackupTreeLabel.ifBlank { "自定义目录" }
                    appendLog("ok", "Backup", "已同步 $mirrored 个文件至自定义目录「$label」")
                }
            }
        }
        if (ev.receivedCount > 0) {
            emitToast("已自动接收增量备份「${ev.task}」（来自 $sender，新增 ${ev.receivedCount} 项）")
        }
    }

    override fun onTransferProgress(progressJSON: String) {
        val ev = runCatching { json.decodeFromString<ProgressEventDto>(progressJSON) }.getOrNull() ?: return
        if (ev.direction == "send") {
            val backupId = activeBackupTaskId
            if (backupId != null && ev.taskId == backupId) {
                val total = backupTotalCandidates.coerceAtLeast(1)
                val doneApprox = (backupBaseUploaded + ev.fileIndex - 1).coerceIn(0, total)
                val overallPct = ((doneApprox.toFloat() + ev.percent.toFloat()) / total.toFloat()).coerceIn(0f, 1f)
                _backupRunStatus.update { cur ->
                    cur.copy(
                        paused = ev.paused,
                        currentFile = ev.fileName.ifBlank { cur.currentFile },
                        speedBps = ev.speedBps,
                        percent = overallPct,
                    )
                }
                return
            }
            _sendProgress.value = if (ev.done) null else ev
        } else {
            if (ev.backupTask.isNotBlank()) {
                _backupRecvProgress.value = if (ev.done) null else ev
                return
            }
            if (ev.peerName.isNotBlank()) {
                lastReceivePeerName = ev.peerName
            }
            _receiveProgress.value = if (ev.done) null else ev
        }
    }

    override fun onFileReceived(eventJSON: String) {
        val ev = runCatching { json.decodeFromString<FileReceivedEventDto>(eventJSON) }.getOrNull() ?: return
        val sender = _receiveProgress.value?.peerName.orEmpty()
            .ifBlank { lastReceivePeerName }
            .ifBlank { "对端设备" }
        scope.launch {
            val exported = storage.exportReceivedFile(
                savedPath = ev.savedPath,
                relPath = ev.relPath,
                fileName = ev.fileName,
                saveMediaToGallery = _settings.value.saveMediaToGallery,
            )
            appendHistory(
                TransferHistoryItem(
                    id = UUID.randomUUID().toString(),
                    timestamp = ev.timestamp.takeIf { it > 0 } ?: System.currentTimeMillis(),
                    direction = "in",
                    kind = "file",
                    peerName = sender,
                    title = ev.fileName,
                    size = ev.size,
                    uriString = exported.uriString,
                    mimeType = exported.mimeType,
                    savedLocation = exported.savedLocation,
                ),
            )
            emitToast("已接收: ${ev.fileName} (${exported.savedLocation})")
        }
    }

    override fun onTextReceived(eventJSON: String) {
        val ev = runCatching { json.decodeFromString<TextReceivedEventDto>(eventJSON) }.getOrNull() ?: return
        val preview = ev.text.replace(Regex("\\s+"), " ").trim().take(80)
        appendHistory(
            TransferHistoryItem(
                id = UUID.randomUUID().toString(),
                timestamp = ev.timestamp.takeIf { it > 0 } ?: System.currentTimeMillis(),
                direction = "in",
                kind = "text",
                peerName = ev.senderName.ifBlank { "对端设备" },
                title = preview,
                text = ev.text,
            ),
        )
        emitToast("收到来自 ${ev.senderName} 的文本")
    }

    override fun onPeerPaired(peerJSON: String) {
        val dto = runCatching { json.decodeFromString<PairedPeerDto>(peerJSON) }.getOrNull() ?: return
        val sp = dto.toSavedPeer()
        val routeKind = dto.routeKind.ifBlank {
            if (sp.lanAddr.isNotBlank() && sp.tailcatAddr.isBlank()) "lan" else "tailcat"
        }
        upsertUnifiedPeer(sp, markOnline = true, routeKind = routeKind)
        emitToast("已与 ${sp.name} 完成双向配对")
    }

    override fun onPeerUpdated(peerJSON: String) {
        val dto = runCatching { json.decodeFromString<PairedPeerDto>(peerJSON) }.getOrNull() ?: return
        upsertUnifiedPeer(dto.toSavedPeer(), markOnline = false, routeKind = "")
    }

    override fun onLANPeersChanged(peersJSON: String) {
        val found = runCatching { json.decodeFromString<List<PeerDto>>(peersJSON) }.getOrNull() ?: return
        val prevList = _lanPeers.value
        val prevByAddr = prevList.associateBy { it.addr }
        val prevByNodeKey = prevList.filter { it.nodeKey.isNotBlank() }.associateBy { it.nodeKey }
        val nextByAddr = found.associateBy { it.addr }
        val nextByNodeKey = found.filter { it.nodeKey.isNotBlank() }.associateBy { it.nodeKey }
        _lanPeers.value = found

        val savedSnap = _savedPeers.value
        val statusSnap = _peerStatus.value
        var savedMutated = false
        val toVerify = mutableListOf<SavedPeer>()

        val updatedSaved = savedSnap.map { sp ->
            val lanUrl = sp.effectiveLanAddr()
            val prevMatch = (sp.nodeKey.takeIf { it.isNotBlank() }?.let { prevByNodeKey[it] })
                ?: lanUrl.takeIf { it.isNotBlank() }?.let { prevByAddr[it] }
            val nextMatch = (sp.nodeKey.takeIf { it.isNotBlank() }?.let { nextByNodeKey[it] })
                ?: lanUrl.takeIf { it.isNotBlank() }?.let { nextByAddr[it] }
            val st = statusSnap[sp.primaryAddr()]

            if (nextMatch != null) {
                var updatedSp = sp
                if (nextMatch.addr.isNotBlank() && nextMatch.addr != sp.lanAddr) {
                    updatedSp = updatedSp.copy(lanAddr = nextMatch.addr)
                    savedMutated = true
                }
                if (nextMatch.nodeKey.isNotBlank() && sp.nodeKey.isBlank()) {
                    updatedSp = updatedSp.copy(nodeKey = nextMatch.nodeKey)
                    savedMutated = true
                }
                val ipChanged = prevMatch == null || prevMatch.addr != nextMatch.addr
                val needsUpgrade = st?.unpaired != true && (st?.online != true || st.routeKind != "lan")
                if (needsUpgrade && (ipChanged || updatedSp.lanAddr != sp.lanAddr)) {
                    toVerify += updatedSp
                }
                updatedSp
            } else {
                if (prevMatch != null && st?.online == true && st.routeKind == "lan") {
                    // Saved peer disappeared from LAN beacons: re-verify so it falls back to Tailcat or shows offline.
                    toVerify += sp
                }
                sp
            }
        }

        if (savedMutated) {
            _savedPeers.value = updatedSaved
            prefs.saveSavedPeers(updatedSaved)
            syncTrustedPeersToCore(engine, updatedSaved)
        }
        for (sp in toVerify) {
            verifySinglePeer(sp, notifyUser = false)
        }
        reconcileSelectedTargets()
    }

    override fun onSendFinished(resultJSON: String) {
        val ev = runCatching { json.decodeFromString<SendFinishedEventDto>(resultJSON) }.getOrNull()
        val backupId = activeBackupTaskId
        if (ev != null && backupId != null && ev.taskId == backupId) {
            activeBackupTaskId = null
            backupBatchDeferred?.complete(ev)
            backupBatchDeferred = null
            return
        }
        _activeSendTaskId.value = null
        _sendProgress.value = null
        activeTempCleanup?.invoke()
        activeTempCleanup = null

        if (ev == null) return
        if (ev.canceled) {
            appendLog("info", "Send", "已取消发送任务")
            emitToast("已取消发送")
            return
        }
        val okTargets = ev.results.filter { it.ok }
        val unpairedTargets = ev.results.filter { it.unpaired }
        val failTargets = ev.results.filter { !it.ok }

        if (unpairedTargets.isNotEmpty()) {
            markPeersUnpaired(unpairedTargets.map { it.addr })
        }
        markPeersOfflineIfUnreachable(failTargets)
        applySendRouteOutcomes(okTargets)

        if (okTargets.isNotEmpty()) {
            val count = _pendingFiles.value.size
            val totalSize = _pendingFiles.value.sumOf { it.size }
            val title = if (count == 1) {
                _pendingFiles.value.first().displayName
            } else {
                "$count 个文件"
            }
            appendHistory(
                TransferHistoryItem(
                    id = UUID.randomUUID().toString(),
                    timestamp = System.currentTimeMillis(),
                    direction = "out",
                    kind = "file",
                    peerName = okTargets.joinToString(", ") { it.name },
                    title = title,
                    size = totalSize,
                ),
            )
            if (failTargets.isEmpty()) {
                _pendingFiles.value = emptyList()
                emitToast("发送完成 (${okTargets.size} 台设备)")
            } else if (unpairedTargets.isNotEmpty()) {
                emitToast("部分成功，${unpairedTargets.joinToString("、") { it.name }} 已移除配对需重新扫码")
            } else {
                emitToast("部分成功：成功 ${okTargets.size} 台，失败 ${failTargets.size} 台")
            }
        } else if (unpairedTargets.isNotEmpty()) {
            emitToast("${unpairedTargets.first().name} 已移除配对，请重新扫码配对")
        } else {
            val firstErr = failTargets.firstOrNull()?.error.orEmpty()
            appendLog("err", "Send", "发送失败: $firstErr")
            emitToast("发送失败: ${firstErr.ifBlank { "目标不可达" }}")
        }
    }

    override fun onLog(level: String, source: String, message: String) {
        appendLog(level, source, message)
    }

    // --- Unified Receiver Controls (Strategy B: single switch) ---

    fun setReceiverEnabled(enabled: Boolean) {
        val eng = engine ?: return
        scope.launch {
            if (enabled) {
                DropTransferService.ensureRunning(appContext)
                pushNetworkSnapshot(eng)
                runCatching { eng.startReceiver() }
                    .onFailure { emitToast("开启快传接收失败: ${it.message}") }
            } else {
                eng.stopReceiver()
            }
        }
    }

    fun generatePairingQr(onResult: (PairingQrDto?) -> Unit) {
        val eng = engine ?: run {
            onResult(null)
            return
        }
        scope.launch {
            DropTransferService.ensureRunning(appContext)
            pushNetworkSnapshot(eng)
            val qr = runCatching {
                json.decodeFromString<PairingQrDto>(eng.generatePairingQR())
            }.onFailure {
                emitToast("生成配对二维码失败: ${it.message}")
            }.getOrNull()
            withContext(Dispatchers.Main) {
                onResult(qr)
            }
        }
    }

    fun setAutoAccept(enabled: Boolean) {
        val updated = _settings.value.copy(autoAccept = enabled)
        _settings.value = updated
        prefs.saveSettings(updated)
        engine?.setAutoAccept(enabled)
    }

    fun respondOffer(offerId: String, accepted: Boolean) {
        offerTimeoutJob?.cancel()
        _pendingOffer.value = null
        scope.launch {
            engine?.respondOffer(offerId, accepted)
        }
    }

    fun stopAllReceiversAndTransfers() {
        val taskId = _activeSendTaskId.value
        if (taskId != null) {
            engine?.cancelSend(taskId)
        }
        val bTaskId = activeBackupTaskId
        if (bTaskId != null) {
            engine?.cancelSend(bTaskId)
        }
        backupJob?.cancel()
        scope.launch {
            engine?.stopReceiver()
        }
    }

    // --- Discovery, Mutual Pairing & Saved Peers ---

    fun trimMemory() {
        scope.launch {
            runCatching { engine?.trimMemory() }
        }
    }

    fun onAppForegrounded() {
        isAppForeground.set(true)
        syncForegroundLanDiscovery()
        val now = System.currentTimeMillis()
        val firstStart = hasInitialRefresh.compareAndSet(false, true)
        if (firstStart || now - lastRefreshAtMs >= 15_000L) {
            refreshPeers(userInitiated = false)
        }
    }

    fun onAppBackgrounded() {
        isAppForeground.set(false)
        _lanAutoDiscoveryActive.value = false
        syncForegroundLanDiscovery()
    }

    private fun syncForegroundLanDiscovery() {
        val eng = engine ?: return
        scope.launch {
            fgDiscMutex.withLock {
                if (isAppForeground.get()) {
                    val wifi = appContext.getSystemService(Context.WIFI_SERVICE) as WifiManager
                    val lock = fgDiscoveryLock ?: wifi.createMulticastLock("drift-lan-autodisc").apply {
                        setReferenceCounted(false)
                        fgDiscoveryLock = this
                    }
                    runCatching { if (!lock.isHeld) lock.acquire() }
                    pushNetworkSnapshot(eng)
                    runCatching { eng.startLANDiscovery() }
                    _lanAutoDiscoveryActive.value = true
                } else {
                    runCatching { eng.stopLANDiscovery() }
                    runCatching {
                        if (fgDiscoveryLock?.isHeld == true) {
                            fgDiscoveryLock?.release()
                        }
                    }
                    _lanAutoDiscoveryActive.value = false
                }
            }
        }
    }

    fun refreshPeers(userInitiated: Boolean = false) {
        val eng = engine ?: return
        if (_isScanning.value) return
        _isScanning.value = true

        scope.launch {
            val needTempLock = fgDiscoveryLock?.isHeld != true
            val tempLock = if (needTempLock) {
                val wifi = appContext.getSystemService(Context.WIFI_SERVICE) as WifiManager
                wifi.createMulticastLock("drift-scan-once").apply {
                    setReferenceCounted(false)
                    runCatching { acquire() }
                }
            } else {
                null
            }
            try {
                pushNetworkSnapshot(eng)

                // Run LAN multicast scan burst and saved-peer verification concurrently for faster feedback.
                val savedSnap = _savedPeers.value
                coroutineScope {
                    val lanJob = async {
                        runCatching {
                            val peersJson = eng.scanLANPeers(2500L)
                            val found = json.decodeFromString<List<PeerDto>>(peersJson)
                            _lanPeers.value = found
                        }.onFailure {
                            appendLog("err", "LAN", "局域网扫描失败: ${it.message}")
                        }
                    }

                    val verifyJob = async {
                        if (savedSnap.isNotEmpty()) {
                            val reqDtos = savedSnap.map { it.toPairedPeerDto() }
                            runCatching {
                                val resJson = eng.verifyPeers(json.encodeToString(reqDtos))
                                val verified = json.decodeFromString<List<VerifyPeerResultDto>>(resJson)
                                applyVerifyResults(eng, verified)
                            }.onFailure {
                                appendLog("err", "Probe", "探测常用设备失败: ${it.message}")
                            }
                        }
                    }

                    lanJob.await()
                    verifyJob.await()
                }

                lastRefreshAtMs = System.currentTimeMillis()
                val all = reconcileSelectedTargets()
                if (userInitiated) {
                    val onlineCount = all.count { it.online && !it.unpaired }
                    emitToast(
                        if (onlineCount > 0) "刷新完成：发现 $onlineCount 台在线设备"
                        else "刷新完成：暂未发现在线设备",
                    )
                }
            } finally {
                runCatching { if (tempLock?.isHeld == true) tempLock.release() }
                _isScanning.value = false
            }
        }
    }

    fun probePeer(peer: UnifiedPeer) {
        val sp = _savedPeers.value.firstOrNull {
            it.primaryAddr() == peer.key || it.addr == peer.addr ||
                (peer.nodeKey.isNotBlank() && it.nodeKey == peer.nodeKey)
        } ?: SavedPeer(
            name = peer.name,
            addr = peer.addr,
            nodeKey = peer.nodeKey,
            lanAddr = peer.lanAddr,
            tailcatAddr = peer.tailcatAddr,
            pairToken = peer.pairToken,
            derpNodes = peer.derpNodes,
        )
        verifySinglePeer(sp, notifyUser = true)
    }

    fun addSavedPeer(name: String, rawAddr: String): String? {
        val norm = Driftcore.normalizeAddr(rawAddr.trim())
        if (norm.isBlank()) return "地址不能为空"
        if (!norm.startsWith("http://") && !norm.startsWith("https://") && !norm.startsWith("tailcat://")) {
            return "请输入 http://IP:端口 或 tailcat://tc... 地址"
        }
        val isTc = norm.startsWith("tailcat://")
        val sp = SavedPeer(
            name = name.trim().ifBlank { norm },
            addr = norm,
            lanAddr = if (!isTc) norm else "",
            tailcatAddr = if (isTc) norm else "",
        )
        upsertUnifiedPeer(sp, markOnline = false, routeKind = "")
        verifySinglePeer(sp)
        emitToast("已添加常用设备: ${sp.name}")
        return null
    }

    fun removeSavedPeer(addr: String) {
        val updated = _savedPeers.value.filterNot {
            it.primaryAddr() == addr || it.addr == addr || (it.nodeKey.isNotBlank() && it.nodeKey == addr)
        }
        _savedPeers.value = updated
        prefs.saveSavedPeers(updated)
        syncTrustedPeersToCore(engine, updated)
        _selectedTargets.value = _selectedTargets.value - addr
        val nextStatus = _peerStatus.value.toMutableMap()
        nextStatus.remove(addr)
        _peerStatus.value = nextStatus
    }

    fun importPeerFromQr(rawQr: String) {
        val eng = engine ?: return
        if (_isPairing.value) return
        _isPairing.value = true
        emitToast("正在建立双向配对…")

        scope.launch {
            try {
                DropTransferService.ensureRunning(appContext)
                pushNetworkSnapshot(eng)
                val pairedJson = eng.pairByQR(rawQr)
                val pairedDto = json.decodeFromString<PairedPeerDto>(pairedJson)
                val sp = pairedDto.toSavedPeer()
                val routeKind = pairedDto.routeKind.ifBlank {
                    if (sp.lanAddr.isNotBlank() && sp.tailcatAddr.isBlank()) "lan" else "tailcat"
                }
                upsertUnifiedPeer(sp, markOnline = true, routeKind = routeKind)
                if (sp.pairToken.isNotBlank()) {
                    emitToast("双向配对成功：${sp.name}（两端均已加入常用设备）")
                    if (sp.derpNodes.isNotEmpty()) {
                        val cur = _settings.value
                        if (!cur.useCustomDerp || cur.customDerpNodes != sp.derpNodes) {
                            _pendingDerpSync.value = PendingDerpSyncOffer(
                                peerName = sp.name,
                                nodes = sp.derpNodes,
                            )
                        }
                    }
                } else {
                    emitToast("已添加设备：${sp.name}")
                    verifySinglePeer(sp)
                }
            } catch (t: Throwable) {
                appendLog("err", "Pair", "扫码配对失败: ${t.message}")
                emitToast("配对失败：${t.message ?: "请刷新二维码后重试"}")
            } finally {
                _isPairing.value = false
            }
        }
    }

    private fun upsertUnifiedPeer(sp: SavedPeer, markOnline: Boolean, routeKind: String) {
        val primary = sp.primaryAddr()
        if (primary.isBlank()) return
        val curList = _savedPeers.value
        val prevMatch = curList.firstOrNull { cur ->
            (sp.nodeKey.isNotBlank() && cur.nodeKey == sp.nodeKey) ||
                (sp.pairToken.isNotBlank() && cur.pairToken == sp.pairToken) ||
                cur.primaryAddr() == primary ||
                (sp.lanAddr.isNotBlank() && cur.lanAddr == sp.lanAddr)
        }
        val merged = sp.copy(
            nodeKey = sp.nodeKey.ifBlank { prevMatch?.nodeKey.orEmpty() },
            lanAddr = sp.lanAddr.ifBlank { prevMatch?.lanAddr.orEmpty() },
            tailcatAddr = sp.tailcatAddr.ifBlank { prevMatch?.tailcatAddr.orEmpty() },
            derpNodes = sp.derpNodes.ifEmpty { prevMatch?.derpNodes.orEmpty() },
        )
        val mergedPrimary = merged.primaryAddr()
        val normalized = merged.copy(addr = mergedPrimary)
        val existing = curList.filterNot { cur ->
            (normalized.nodeKey.isNotBlank() && cur.nodeKey == normalized.nodeKey) ||
                (normalized.pairToken.isNotBlank() && cur.pairToken == normalized.pairToken) ||
                cur.primaryAddr() == mergedPrimary ||
                (prevMatch != null && cur.primaryAddr() == prevMatch.primaryAddr()) ||
                (normalized.lanAddr.isNotBlank() && cur.lanAddr == normalized.lanAddr)
        }
        val updated = listOf(normalized) + existing
        _savedPeers.value = updated
        prefs.saveSavedPeers(updated)
        syncTrustedPeersToCore(engine, updated)

        val oldPrimary = prevMatch?.primaryAddr().orEmpty()
        if (oldPrimary.isNotBlank() && oldPrimary != mergedPrimary) {
            _peerStatus.update { stMap ->
                val prevSt = stMap[oldPrimary] ?: return@update stMap
                stMap.toMutableMap().apply {
                    remove(oldPrimary)
                    this[mergedPrimary] = prevSt
                }
            }
            _selectedTargets.update { sel ->
                if (oldPrimary in sel) (sel - oldPrimary) + mergedPrimary else sel
            }
        }

        if (markOnline) {
            val nextStatus = _peerStatus.value.toMutableMap()
            nextStatus[mergedPrimary] = PeerPresence(
                checked = true,
                online = true,
                unpaired = false,
                routeKind = routeKind.ifBlank { if (normalized.lanAddr.isNotBlank() && normalized.tailcatAddr.isBlank()) "lan" else "tailcat" },
            )
            _peerStatus.value = nextStatus
            _selectedTargets.value = _selectedTargets.value + mergedPrimary
        }
    }

    private fun markPeersUnpaired(addrs: List<String>) {
        if (addrs.isEmpty()) return
        _peerStatus.update { cur ->
            cur.toMutableMap().apply {
                for (a in addrs) {
                    this[a] = PeerPresence(checked = true, online = false, unpaired = true)
                }
            }
        }
        _selectedTargets.update { it - addrs.toSet() }
    }

    private fun applySendRouteOutcomes(results: List<TargetResultDto>) {
        val valid = results.filter {
            it.addr.isNotBlank() && (it.routeKind.isNotBlank() || it.connSummary.isNotBlank() || it.lanAddr.isNotBlank() || it.tailcatAddr.isNotBlank())
        }
        if (valid.isEmpty()) return
        _peerStatus.update { cur ->
            cur.toMutableMap().apply {
                for (r in valid) {
                    val prev = this[r.addr]
                    this[r.addr] = PeerPresence(
                        checked = true,
                        online = true,
                        unpaired = false,
                        routeKind = r.routeKind.ifBlank { prev?.routeKind ?: "" },
                        connSummary = r.connSummary.ifBlank { prev?.connSummary ?: "" },
                        latencyMs = if (r.latencyMs > 0L) r.latencyMs else (prev?.latencyMs ?: 0L),
                    )
                }
            }
        }
        var savedMutated = false
        val updatedSaved = _savedPeers.value.map { sp ->
            val match = valid.firstOrNull {
                it.addr == sp.primaryAddr() || (it.nodeKey.isNotBlank() && it.nodeKey == sp.nodeKey)
            } ?: return@map sp
            val nextNodeKey = match.nodeKey.ifBlank { sp.nodeKey }
            val nextLan = match.lanAddr.ifBlank { sp.lanAddr }
            val nextTc = match.tailcatAddr.ifBlank { sp.tailcatAddr }
            val nextPrimary = nextTc.ifBlank { nextLan.ifBlank { sp.addr } }
            if (nextNodeKey != sp.nodeKey || nextLan != sp.lanAddr || nextTc != sp.tailcatAddr) {
                savedMutated = true
                sp.copy(addr = nextPrimary, nodeKey = nextNodeKey, lanAddr = nextLan, tailcatAddr = nextTc)
            } else {
                sp
            }
        }
        if (savedMutated) {
            _savedPeers.value = updatedSaved
            prefs.saveSavedPeers(updatedSaved)
            syncTrustedPeersToCore(engine, updatedSaved)
        }
    }

    private fun markPeersOfflineIfUnreachable(failed: List<TargetResultDto>) {
        val offlineAddrs = failed.filter { r ->
            !r.ok && !r.unpaired && r.addr.isNotBlank() &&
                !r.error.contains("rejected", ignoreCase = true) &&
                !r.error.contains("拒绝")
        }.map { it.addr }
        if (offlineAddrs.isEmpty()) return
        _peerStatus.update { cur ->
            cur.toMutableMap().apply {
                for (a in offlineAddrs) {
                    val prev = this[a]
                    this[a] = PeerPresence(
                        checked = true,
                        online = false,
                        unpaired = false,
                        routeKind = prev?.routeKind ?: "",
                    )
                }
            }
        }
        _selectedTargets.update { it - offlineAddrs.toSet() }
    }

    private fun applyVerifyResults(eng: Engine, verified: List<VerifyPeerResultDto>) {
        if (verified.isEmpty()) return
        val statusUpdates = mutableMapOf<String, PeerPresence>()
        val removedKeys = mutableSetOf<String>()
        var savedList = _savedPeers.value
        var savedMutated = false

        for (v in verified) {
            val presence = PeerPresence(
                checked = true,
                online = v.status == "online",
                unpaired = v.status == "unpaired",
                routeKind = v.routeKind,
                connSummary = v.connSummary,
                latencyMs = v.latencyMs,
            )
            statusUpdates[v.key] = presence
            if (v.status == "online") {
                savedList = savedList.map { sp ->
                    if (sp.primaryAddr() == v.key) {
                        val newName = v.name.ifBlank { sp.name }
                        val newNodeKey = v.nodeKey.ifBlank { sp.nodeKey }
                        val newLan = v.lanAddr.ifBlank { sp.lanAddr }
                        val newTc = v.tailcatAddr.ifBlank { sp.tailcatAddr }
                        val newDerp = v.derpNodes.ifEmpty { sp.derpNodes }
                        val newPrimary = newTc.ifBlank { newLan.ifBlank { sp.addr } }
                        if (newName != sp.name || newNodeKey != sp.nodeKey || newLan != sp.lanAddr || newTc != sp.tailcatAddr || newDerp != sp.derpNodes) {
                            savedMutated = true
                            if (newPrimary != v.key) {
                                removedKeys += v.key
                                statusUpdates[newPrimary] = presence
                            }
                            sp.copy(name = newName, nodeKey = newNodeKey, addr = newPrimary, lanAddr = newLan, tailcatAddr = newTc, derpNodes = newDerp)
                        } else {
                            sp
                        }
                    } else {
                        sp
                    }
                }
            }
        }
        _peerStatus.update { cur ->
            cur.toMutableMap().apply {
                removedKeys.forEach(::remove)
                putAll(statusUpdates)
            }
        }
        if (savedMutated) {
            _savedPeers.value = savedList
            prefs.saveSavedPeers(savedList)
            syncTrustedPeersToCore(eng, savedList)
        }
    }

    private fun reconcileSelectedTargets(preferredAddr: String? = null): List<UnifiedPeer> {
        val all = buildUnifiedPeers(_savedPeers.value, _lanPeers.value, _peerStatus.value)
        _selectedTargets.update { cur ->
            val validSelected = cur.filter { addr ->
                all.any { it.addr == addr && it.online && !it.unpaired }
            }.toSet()
            when {
                preferredAddr != null && all.any { it.addr == preferredAddr && it.online && !it.unpaired } ->
                    validSelected + preferredAddr
                validSelected.isNotEmpty() -> validSelected
                else -> all.firstOrNull { it.online && !it.unpaired }?.let { setOf(it.addr) } ?: emptySet()
            }
        }
        return all
    }

    private fun verifySinglePeer(sp: SavedPeer, notifyUser: Boolean = false) {
        val eng = engine ?: return
        val key = sp.primaryAddr()
        var started = false
        _probingPeers.update { cur ->
            if (key in cur) {
                cur
            } else {
                started = true
                cur + key
            }
        }
        if (!started) return
        scope.launch {
            try {
                pushNetworkSnapshot(eng)
                runCatching {
                    val resJson = eng.verifyPeers(json.encodeToString(listOf(sp.toPairedPeerDto())))
                    val first = json.decodeFromString<List<VerifyPeerResultDto>>(resJson).firstOrNull() ?: return@runCatching
                    applyVerifyResults(eng, listOf(first))
                    val resolvedKey = _savedPeers.value
                        .firstOrNull { it.primaryAddr() == first.key || it.lanAddr == first.key }
                        ?.primaryAddr() ?: first.key
                    reconcileSelectedTargets(preferredAddr = if (first.status == "online") resolvedKey else null)
                    if (notifyUser) {
                        val label = first.name.ifBlank { sp.name }
                        when (first.status) {
                            "online" -> {
                                val via = first.connSummary.ifBlank {
                                    if (first.routeKind == "lan") "局域网直连" else "跨网 P2P"
                                }
                                emitToast("$label 已上线 ($via)")
                            }
                            "unpaired" -> emitToast("$label 已移除配对，请重新扫码")
                            else -> emitToast("$label 当前离线或未开启接收服务")
                        }
                    }
                }.onFailure {
                    if (notifyUser) emitToast("探测 ${sp.name} 失败: ${it.message}")
                }
            } finally {
                _probingPeers.update { it - key }
            }
        }
    }

    fun handleSharedFiles(uris: List<Uri>) {
        if (uris.isEmpty()) return
        addPendingUris(uris)
        _incomingTabEvents.tryEmit(0)
        emitToast("已接收系统分享的 ${uris.size} 个文件，请选择目标设备发送")
        if (unifiedPeers.value.none { it.online }) {
            refreshPeers()
        }
    }

    fun handleSharedText(text: String) {
        val clean = text.trim()
        if (clean.isEmpty()) return
        _sharedTextDraft.value = clean
        _incomingTabEvents.tryEmit(0)
        emitToast("已填入系统分享的文本，请选择目标设备发送")
        if (unifiedPeers.value.none { it.online }) {
            refreshPeers()
        }
    }

    fun consumeSharedTextDraft() {
        _sharedTextDraft.value = null
    }

    fun togglePeerSelection(peer: UnifiedPeer) {
        if (!peer.online || peer.unpaired) return
        val cur = _selectedTargets.value
        _selectedTargets.value = if (peer.addr in cur) cur - peer.addr else cur + peer.addr
    }

    // --- Sending Files & Text (with pre-send online & pairing check) ---

    fun addPendingUris(uris: List<Uri>) {
        if (uris.isEmpty()) return
        scope.launch {
            val inspected = uris.mapNotNull { storage.inspectUri(it) }
            if (inspected.isNotEmpty()) {
                _pendingFiles.value = _pendingFiles.value + inspected
            }
        }
    }

    fun addPendingFolder(treeUri: Uri) {
        scope.launch {
            val items = storage.inspectDocumentTree(treeUri)
            if (items.isEmpty()) {
                emitToast("所选文件夹内没有可发送的文件")
            } else {
                _pendingFiles.value = _pendingFiles.value + items
                emitToast("已添加文件夹内 ${items.size} 个文件")
            }
        }
    }

    fun removePendingFile(id: String) {
        _pendingFiles.value = _pendingFiles.value.filterNot { it.id == id }
    }

    fun clearPendingFiles() {
        _pendingFiles.value = emptyList()
    }

    fun startSendingFiles() {
        val eng = engine ?: return
        if (_activeSendTaskId.value != null) return
        val targets = selectedOnlineTargets()
        if (targets.isEmpty()) {
            emitToast("请先选择至少一台在线设备")
            return
        }
        val items = _pendingFiles.value
        if (items.isEmpty()) {
            emitToast("请先选择要发送的文件或照片")
            return
        }

        DropTransferService.ensureRunning(appContext)
        scope.launch {
            try {
                val batch = storage.prepareSendBatch(items)
                activeTempCleanup = batch.cleanupTempFiles
                val req = SendFilesRequestDto(
                    targets = targets.map {
                        SendTargetDto(
                            name = it.name,
                            nodeKey = it.nodeKey,
                            addr = it.addr,
                            lanAddr = it.lanAddr,
                            tailcatAddr = it.tailcatAddr,
                            pairToken = it.pairToken,
                            routeKind = it.routeKind,
                            derpNodes = it.derpNodes,
                        )
                    },
                    items = batch.items,
                )
                val taskId = eng.startSendFiles(json.encodeToString(req))
                _activeSendTaskId.value = taskId
            } catch (t: Throwable) {
                activeTempCleanup?.invoke()
                activeTempCleanup = null
                appendLog("err", "Send", "发起发送失败: ${t.message}")
                emitToast("发送失败: ${t.message}")
            }
        }
    }

    fun togglePauseSend() {
        val eng = engine ?: return
        val taskId = _activeSendTaskId.value ?: return
        val paused = _sendProgress.value?.paused == true
        if (paused) eng.resumeSend(taskId) else eng.pauseSend(taskId)
    }

    fun cancelSend() {
        val taskId = _activeSendTaskId.value ?: return
        engine?.cancelSend(taskId)
    }

    fun sendText(text: String, onSuccess: () -> Unit = {}) {
        val eng = engine ?: return
        val clean = text.trim()
        if (clean.isEmpty()) {
            emitToast("请输入要发送的文本")
            return
        }
        val targets = selectedOnlineTargets()
        if (targets.isEmpty()) {
            emitToast("请先选择至少一台在线设备")
            return
        }
        scope.launch {
            try {
                val payload = json.encodeToString(
                    targets.map {
                        SendTargetDto(
                            name = it.name,
                            nodeKey = it.nodeKey,
                            addr = it.addr,
                            lanAddr = it.lanAddr,
                            tailcatAddr = it.tailcatAddr,
                            pairToken = it.pairToken,
                            routeKind = it.routeKind,
                            derpNodes = it.derpNodes,
                        )
                    },
                )
                val resJson = eng.sendText(payload, clean)
                val results = json.decodeFromString<List<TargetResultDto>>(resJson)
                val ok = results.filter { it.ok }
                val unpaired = results.filter { it.unpaired }
                val fail = results.filter { !it.ok }

                if (unpaired.isNotEmpty()) {
                    markPeersUnpaired(unpaired.map { it.addr })
                }
                markPeersOfflineIfUnreachable(fail)
                applySendRouteOutcomes(ok)

                if (ok.isNotEmpty()) {
                    appendHistory(
                        TransferHistoryItem(
                            id = UUID.randomUUID().toString(),
                            timestamp = System.currentTimeMillis(),
                            direction = "out",
                            kind = "text",
                            peerName = ok.joinToString(", ") { it.name },
                            title = clean.replace(Regex("\\s+"), " ").take(80),
                            text = clean,
                        ),
                    )
                    if (fail.isEmpty()) {
                        emitToast("文本已发送 (${ok.size} 台设备)")
                        withContext(Dispatchers.Main) { onSuccess() }
                    } else if (unpaired.isNotEmpty()) {
                        emitToast("部分成功，${unpaired.first().name} 已移除配对需重新扫码")
                    } else {
                        emitToast("部分发送成功：成功 ${ok.size} 台，失败 ${fail.size} 台")
                    }
                } else if (unpaired.isNotEmpty()) {
                    emitToast("${unpaired.first().name} 已移除配对，请重新扫码配对")
                } else {
                    emitToast("文本发送失败: ${fail.firstOrNull()?.error.orEmpty()}")
                }
            } catch (t: Throwable) {
                emitToast("文本发送失败: ${t.message}")
            }
        }
    }

    // --- Settings & History ---

    fun acceptPendingDerpSync() {
        val offer = _pendingDerpSync.value ?: return
        _pendingDerpSync.value = null
        val next = _settings.value.copy(
            useCustomDerp = true,
            customDerpNodes = offer.nodes,
        )
        saveSettings(next)
        emitToast("已同步 ${offer.nodes.size} 台自建 DERP 并重启跨网接收")
    }

    fun dismissPendingDerpSync() {
        _pendingDerpSync.value = null
    }

    fun probeCustomDerpNodes(nodes: List<CustomDerpNodeDto>) {
        val eng = engine ?: return
        if (nodes.isEmpty()) {
            emitToast("请先添加至少一台自建 DERP 节点")
            return
        }
        if (_isProbingDerp.value) return
        _isProbingDerp.value = true
        scope.launch {
            try {
                val resJson = eng.probeDERPNodes(json.encodeToString(nodes))
                val results = json.decodeFromString<List<DerpProbeResultDto>>(resJson)
                _derpProbeResults.value = results.associateBy { it.key() }
                val okCount = results.count { it.ok }
                emitToast("DERP 测速完成：$okCount/${results.size} 台可用")
            } catch (t: Throwable) {
                emitToast("DERP 测速失败: ${t.message}")
            } finally {
                _isProbingDerp.value = false
            }
        }
    }

    fun saveSettings(next: AppSettings) {
        val prev = _settings.value
        val derpChanged = prev.useCustomDerp != next.useCustomDerp ||
            prev.derpFallbackPublic != next.derpFallbackPublic ||
            prev.customDerpNodes != next.customDerpNodes ||
            prev.derpMapJson != next.derpMapJson
        _settings.value = next
        prefs.saveSettings(next)
        scope.launch {
            runCatching {
                engine?.updateConfig(json.encodeToString(buildEngineConfig(next)))
                if (derpChanged && (_receiverState.value.tailcatRunning || _receiverState.value.tailcatBusy)) {
                    engine?.stopTailcatReceiver()
                    engine?.startTailcatReceiver()
                }
            }.onFailure {
                appendLog("err", "Config", "应用配置失败: ${it.message}")
            }
        }
        emitToast("设置已保存")
    }

    fun clearHistory() {
        _history.value = emptyList()
        prefs.saveHistory(emptyList())
    }

    fun clearLogs() {
        _logs.value = emptyList()
    }

    private fun selectedOnlineTargets(): List<UnifiedPeer> {
        val sel = _selectedTargets.value
        return unifiedPeers.value.filter { it.online && !it.unpaired && it.addr in sel }
    }

    private fun parseReceiverState(raw: String): ReceiverStateDto? =
        runCatching { json.decodeFromString<ReceiverStateDto>(raw) }.getOrNull()

    private fun appendHistory(item: TransferHistoryItem) {
        val updated = (listOf(item) + _history.value).take(100)
        _history.value = updated
        prefs.saveHistory(updated)
    }

    private fun appendLog(level: String, source: String, message: String) {
        val entry = LogEntry(
            id = logSeq.getAndIncrement(),
            timestamp = System.currentTimeMillis(),
            level = level,
            source = source,
            message = message,
        )
        _logs.update { (listOf(entry) + it).take(200) }
    }

    private fun emitToast(msg: String) {
        _toastEvents.tryEmit(msg)
    }

    private fun buildUnifiedPeers(
        saved: List<SavedPeer>,
        lan: List<PeerDto>,
        statusMap: Map<String, PeerPresence>,
    ): List<UnifiedPeer> {
        val lanByNodeKey = lan.filter { it.nodeKey.isNotBlank() }.associateBy { it.nodeKey }
        val lanByAddr = lan.associateBy { it.addr }
        val usedLanKeys = mutableSetOf<String>()
        val out = mutableListOf<UnifiedPeer>()

        for (sp in saved) {
            val primary = sp.primaryAddr()
            val lanUrl = sp.effectiveLanAddr()
            val tcUrl = sp.effectiveTailcatAddr()
            val st = statusMap[primary]
            val matchedLan = sp.nodeKey.takeIf { it.isNotBlank() }?.let { lanByNodeKey[it] }
                ?: if (lanUrl.isNotBlank()) lanByAddr[lanUrl] else lanByAddr[primary]
            if (matchedLan != null) {
                usedLanKeys += matchedLan.nodeKey
            }
            val effectiveLan = matchedLan?.addr?.ifBlank { lanUrl } ?: lanUrl
            val effectiveNodeKey = sp.nodeKey.ifBlank { matchedLan?.nodeKey.orEmpty() }

            val unpaired = st?.unpaired == true
            val online = when {
                unpaired -> false
                st?.online == true -> true
                matchedLan != null && sp.pairToken.isBlank() -> true
                st?.checked == true -> false
                matchedLan != null -> true
                else -> false
            }
            val routeKind = when {
                st?.online == true && st.routeKind.isNotBlank() -> st.routeKind
                matchedLan != null -> "lan"
                st?.routeKind?.isNotBlank() == true -> st.routeKind
                tcUrl.isNotBlank() -> "tailcat"
                else -> "lan"
            }

            out += UnifiedPeer(
                key = primary,
                name = sp.name,
                nodeKey = effectiveNodeKey,
                addr = primary,
                lanAddr = effectiveLan,
                tailcatAddr = tcUrl,
                pairToken = sp.pairToken,
                derpNodes = sp.derpNodes,
                isSaved = true,
                isLan = effectiveLan.isNotBlank(),
                isTailcat = tcUrl.isNotBlank(),
                online = online,
                unpaired = unpaired,
                checked = st?.checked == true || matchedLan != null,
                routeKind = routeKind,
                connSummary = st?.connSummary ?: "",
                latencyMs = st?.latencyMs ?: 0L,
            )
        }

        for (lp in lan) {
            if (lp.nodeKey in usedLanKeys || lp.addr.isBlank()) continue
            out += UnifiedPeer(
                key = lp.nodeKey,
                name = lp.deviceName.ifBlank { lp.lanAddr },
                nodeKey = lp.nodeKey,
                addr = lp.addr,
                lanAddr = lp.addr,
                isSaved = false,
                isLan = true,
                isTailcat = false,
                online = true,
                unpaired = false,
                checked = true,
                routeKind = "lan",
                latencyMs = 0L,
            )
        }

        return out.sortedWith(
            compareBy<UnifiedPeer> {
                when {
                    it.online -> 0
                    it.unpaired -> 1
                    !it.checked -> 2
                    else -> 3
                }
            }.thenBy { it.name.lowercase() },
        )
    }

    // --- Standalone Multi-Task Incremental Backup Pipeline (M3+) ---

    private fun sanitizeBackupTaskName(raw: String): String =
        raw.trim().replace('/', '_').replace('\\', '_').replace("\u0000", "").trimStart('.')

    fun refreshPhotoAlbums(includeVideos: Boolean = true) {
        scope.launch {
            val albums = runCatching { PhotoScanner.listAlbums(appContext, includeVideos) }
                .getOrElse { emptyList() }
            _photoAlbums.value = albums
        }
    }

    fun resolveFolderLabel(treeUri: Uri): String =
        BackupScanner.resolveFolderLabel(appContext, treeUri)

    suspend fun inspectPickedMedia(uris: List<Uri>): List<PickedMediaEntry> = withContext(Dispatchers.IO) {
        BackupScanner.inspectPickedUris(appContext, uris)
    }

    fun saveBackupTask(task: BackupTaskConfig): String? {
        val cleanName = sanitizeBackupTaskName(task.name)
        if (cleanName.isBlank()) return "请填写备份任务名称（不能含 / 或 \\）"
        when (task.sourceType) {
            BackupSourceType.ALBUM -> {
                if (task.selectedBuckets.isEmpty()) return "请至少选择一个相册"
            }
            BackupSourceType.FOLDER -> {
                if (task.folderUri.isBlank()) return "请先选择要备份的本地文件夹"
            }
            BackupSourceType.PICKED_MEDIA -> {
                if (task.pickedItems.isEmpty()) return "请先添加至少一张照片或视频"
            }
        }
        if (task.targets.isEmpty()) {
            return "请至少绑定一台固定目标设备"
        }
        val normalized = task.copy(
            id = task.id.ifBlank { UUID.randomUUID().toString() },
            name = cleanName,
            maxVersions = task.maxVersions.coerceIn(1, 50),
            conflictMode = when (task.conflictMode) {
                "keep_versions", "overwrite", "skip" -> task.conflictMode
                else -> if (task.sourceType == BackupSourceType.FOLDER) "keep_versions" else "skip"
            },
        )
        val cur = _backupTasks.value
        val exists = cur.any { it.id == normalized.id }
        val updated = if (exists) {
            cur.map { if (it.id == normalized.id) normalized else it }
        } else {
            listOf(normalized) + cur
        }
        _backupTasks.value = updated
        prefs.saveBackupTasks(updated)
        emitToast(if (exists) "已更新备份任务「${normalized.name}」" else "已创建备份任务「${normalized.name}」")
        return null
    }

    fun deleteBackupTask(taskId: String) {
        val target = _backupTasks.value.firstOrNull { it.id == taskId } ?: return
        val updated = _backupTasks.value.filterNot { it.id == taskId }
        _backupTasks.value = updated
        prefs.saveBackupTasks(updated)
        val nextStates = _backupTaskStates.value.toMutableMap()
        nextStates.remove(taskId)
        _backupTaskStates.value = nextStates
        prefs.saveBackupTaskStates(nextStates)
        emitToast("已删除备份任务「${target.name}」（远端已备份文件不受影响）")
    }

    /**
     * Resolves a task's fixed bound BackupTargetRef against live paired/discovered peers
     * so updated LAN IPs / Tailcat addresses / DERP nodes are automatically picked up.
     * Deliberately NEVER falls back to Quick Drop's selected targets.
     */
    private fun resolveBoundTarget(ref: BackupTargetRef): Pair<PairedPeerDto, SendTargetDto> {
        val livePeer = unifiedPeers.value.firstOrNull { p ->
            (ref.nodeKey.isNotBlank() && p.nodeKey == ref.nodeKey) ||
                (ref.pairToken.isNotBlank() && p.pairToken == ref.pairToken) ||
                p.key == ref.key ||
                (ref.addr.isNotBlank() && p.addr == ref.addr)
        }
        val savedPeer = _savedPeers.value.firstOrNull { sp ->
            (ref.nodeKey.isNotBlank() && sp.nodeKey == ref.nodeKey) ||
                (ref.pairToken.isNotBlank() && sp.pairToken == ref.pairToken) ||
                sp.primaryAddr() == ref.key ||
                (ref.addr.isNotBlank() && sp.addr == ref.addr)
        }
        val name = livePeer?.name?.ifBlank { null } ?: savedPeer?.name?.ifBlank { null } ?: ref.name
        val nodeKey = livePeer?.nodeKey?.ifBlank { null } ?: savedPeer?.nodeKey?.ifBlank { null } ?: ref.nodeKey
        val lanAddr = livePeer?.lanAddr?.ifBlank { null } ?: savedPeer?.effectiveLanAddr()?.ifBlank { null } ?: ref.lanAddr
        val tcAddr = livePeer?.tailcatAddr?.ifBlank { null } ?: savedPeer?.effectiveTailcatAddr()?.ifBlank { null } ?: ref.tailcatAddr
        val addr = tcAddr.ifBlank { lanAddr.ifBlank { livePeer?.addr ?: savedPeer?.primaryAddr() ?: ref.addr.ifBlank { ref.key } } }
        val pairToken = livePeer?.pairToken?.ifBlank { null } ?: savedPeer?.pairToken?.ifBlank { null } ?: ref.pairToken
        val derpNodes = livePeer?.derpNodes?.ifEmpty { null } ?: savedPeer?.derpNodes?.ifEmpty { null } ?: ref.derpNodes
        val routeKind = livePeer?.routeKind.orEmpty()

        val pairedDto = PairedPeerDto(
            key = ref.key,
            name = name,
            nodeKey = nodeKey,
            addr = addr,
            lanAddr = lanAddr,
            tailcatAddr = tcAddr,
            pairToken = pairToken,
            routeKind = routeKind,
            derpNodes = derpNodes,
        )
        val sendDto = SendTargetDto(
            name = name,
            nodeKey = nodeKey,
            addr = addr,
            lanAddr = lanAddr,
            tailcatAddr = tcAddr,
            pairToken = pairToken,
            routeKind = routeKind,
            derpNodes = derpNodes,
        )
        return pairedDto to sendDto
    }

    /**
     * Looks up live status of a task's bound target without modifying Quick Drop state.
     */
    fun boundTargetLivePresence(ref: BackupTargetRef, peers: List<UnifiedPeer>): Pair<String, String> {
        val live = peers.firstOrNull { p ->
            (ref.nodeKey.isNotBlank() && p.nodeKey == ref.nodeKey) ||
                (ref.pairToken.isNotBlank() && p.pairToken == ref.pairToken) ||
                p.key == ref.key ||
                (ref.addr.isNotBlank() && p.addr == ref.addr)
        }
        val directStatus = _peerStatus.value[ref.key] ?: _peerStatus.value[ref.addr]
        return when {
            live?.unpaired == true || directStatus?.unpaired == true -> "unpaired" to "需重配"
            live?.online == true -> {
                val via = live.connSummary.ifBlank { if (live.routeKind == "lan") "局域网" else "跨网 P2P" }
                "online" to via
            }
            directStatus?.online == true -> {
                val via = directStatus.connSummary.ifBlank { if (directStatus.routeKind == "lan") "局域网" else "跨网 P2P" }
                "online" to via
            }
            live?.checked == true || directStatus?.checked == true -> "offline" to "离线"
            else -> "unknown" to "未检测"
        }
    }

    fun verifyAllBackupTargets() {
        val eng = engine ?: return
        val allRefs = _backupTasks.value.flatMap { it.targets }.distinctBy { it.key }
        if (allRefs.isEmpty()) {
            refreshPeers(userInitiated = true)
            return
        }
        scope.launch {
            emitToast("正在检测 ${allRefs.size} 台备份目标设备在线状态…")
            pushNetworkSnapshot(eng)
            val reqDtos = allRefs.map { resolveBoundTarget(it).first }
            val verified = runCatching {
                val resJson = eng.verifyPeers(json.encodeToString(reqDtos))
                json.decodeFromString<List<VerifyPeerResultDto>>(resJson)
            }.getOrElse { err ->
                emitToast("检测目标设备失败: ${err.message}")
                return@launch
            }
            applyVerifyResults(eng, verified)
            val onlineCount = verified.count { it.status == "online" }
            emitToast("检测完成：$onlineCount/${verified.size} 台备份目标在线")
        }
    }

    /**
     * Entry point for running a standalone backup task:
     * 1. Always probes every bound target device live BEFORE scanning/uploading.
     * 2. If all bound targets are online -> starts backup immediately.
     * 3. If some or all bound targets are offline/unpaired -> opens BackupPreflightPrompt
     *    to alert the user and let them decide (proceed with online subset / recheck / cancel).
     */
    fun requestRunBackupTask(taskId: String, fullCheck: Boolean) {
        val eng = engine ?: return
        if (_backupRunStatus.value.running || _backupRunStatus.value.verifying || _activeSendTaskId.value != null) {
            emitToast("已有传输或备份任务正在运行")
            return
        }
        val task = _backupTasks.value.firstOrNull { it.id == taskId } ?: run {
            emitToast("未找到该备份任务")
            return
        }
        if (task.targets.isEmpty()) {
            emitToast("请先编辑任务并绑定至少一台固定目标设备")
            return
        }
        _backupPreflightPrompt.value = null

        backupJob = scope.launch {
            _backupRunStatus.value = BackupRunStatus(
                taskId = task.id,
                taskName = task.name,
                running = false,
                verifying = true,
                phase = "正在验证 ${task.targets.size} 台目标设备在线状态…",
                targetCount = task.targets.size,
            )

            try {
                pushNetworkSnapshot(eng)
                val resolvedPairs = task.targets.map { ref -> ref to resolveBoundTarget(ref) }
                val verifyReqs = resolvedPairs.map { (_, pair) -> pair.first }
                val verified = runCatching {
                    val resJson = eng.verifyPeers(json.encodeToString(verifyReqs))
                    json.decodeFromString<List<VerifyPeerResultDto>>(resJson)
                }.getOrElse { err ->
                    _backupRunStatus.value = BackupRunStatus(
                        taskId = task.id,
                        taskName = task.name,
                        error = "在线状态验证失败: ${err.message}",
                    )
                    emitToast("在线状态验证失败: ${err.message}")
                    return@launch
                }

                applyVerifyResults(eng, verified)
                val verifiedByKey = verified.associateBy { it.key }

                val checkItems = resolvedPairs.map { (ref, pair) ->
                    val baseSend = pair.second
                    val vr = verifiedByKey[ref.key]
                    val status = vr?.status ?: "offline"
                    val enrichedSend = if (status == "online" && vr != null) {
                        val nextLan = vr.lanAddr.ifBlank { baseSend.lanAddr }
                        val nextTc = vr.tailcatAddr.ifBlank { baseSend.tailcatAddr }
                        val nextAddr = nextTc.ifBlank { nextLan.ifBlank { baseSend.addr } }
                        baseSend.copy(
                            name = vr.name.ifBlank { baseSend.name },
                            nodeKey = vr.nodeKey.ifBlank { baseSend.nodeKey },
                            addr = nextAddr,
                            lanAddr = nextLan,
                            tailcatAddr = nextTc,
                            routeKind = vr.routeKind.ifBlank { baseSend.routeKind },
                            derpNodes = vr.derpNodes.ifEmpty { baseSend.derpNodes },
                        )
                    } else {
                        null
                    }
                    BackupTargetCheckItem(
                        target = ref,
                        resolvedSendTarget = enrichedSend,
                        status = status,
                        connSummary = vr?.connSummary.orEmpty(),
                        latencyMs = vr?.latencyMs ?: 0L,
                    )
                }

                val onlineItems = checkItems.filter { it.status == "online" && it.resolvedSendTarget != null }
                val allOnline = onlineItems.size == checkItems.size && onlineItems.isNotEmpty()

                if (!allOnline) {
                    _backupRunStatus.value = BackupRunStatus()
                    _backupPreflightPrompt.value = BackupPreflightPrompt(
                        taskId = task.id,
                        taskName = task.name,
                        fullCheck = fullCheck,
                        results = checkItems,
                    )
                    val offlineNames = checkItems.filter { it.status != "online" }.joinToString("、") { it.target.name }
                    appendLog("warn", "Backup", "任务「${task.name}」备份前校验：以下目标不可达 -> $offlineNames")
                    return@launch
                }

                executeBackupTaskInternal(eng, task, onlineItems, fullCheck)
            } catch (_: CancellationException) {
                _backupRunStatus.value = BackupRunStatus()
            } catch (t: Throwable) {
                _backupRunStatus.value = BackupRunStatus(
                    taskId = task.id,
                    taskName = task.name,
                    error = t.message ?: "备份校验异常",
                )
                emitToast("备份异常: ${t.message}")
            }
        }
    }

    fun dismissBackupPreflight() {
        _backupPreflightPrompt.value = null
    }

    fun recheckBackupPreflight() {
        val prompt = _backupPreflightPrompt.value ?: return
        _backupPreflightPrompt.value = null
        requestRunBackupTask(prompt.taskId, prompt.fullCheck)
    }

    fun proceedBackupWithOnlineTargets() {
        val eng = engine ?: return
        val prompt = _backupPreflightPrompt.value ?: return
        val task = _backupTasks.value.firstOrNull { it.id == prompt.taskId } ?: run {
            _backupPreflightPrompt.value = null
            return
        }
        val onlineItems = prompt.onlineItems
        _backupPreflightPrompt.value = null
        if (onlineItems.isEmpty()) {
            emitToast("当前没有可用的在线目标设备")
            return
        }
        backupJob = scope.launch {
            executeBackupTaskInternal(eng, task, onlineItems, prompt.fullCheck)
        }
    }

    private suspend fun executeBackupTaskInternal(
        eng: Engine,
        task: BackupTaskConfig,
        onlineItems: List<BackupTargetCheckItem>,
        fullCheck: Boolean,
    ) {
        DropTransferService.ensureRunning(appContext)
        val taskName = sanitizeBackupTaskName(task.name)
        val prevTaskState = _backupTaskStates.value[task.id] ?: BackupTaskState(taskId = task.id)
        val targetStatesMap = prevTaskState.targetStates.toMutableMap()

        var grandUploaded = 0
        var grandSkipped = 0
        var succeededTargets = 0
        val failedTargets = mutableListOf<String>()

        try {
            for ((targetIdx, checkItem) in onlineItems.withIndex()) {
                val target = checkItem.resolvedSendTarget ?: continue
                val targetKey = checkItem.target.key
                val prevTargetState = targetStatesMap[targetKey]

                _backupRunStatus.value = BackupRunStatus(
                    taskId = task.id,
                    taskName = task.name,
                    running = true,
                    verifying = false,
                    currentTargetName = target.name,
                    targetIndex = targetIdx + 1,
                    targetCount = onlineItems.size,
                    phase = if (fullCheck) "正在全量扫描（目标 ${targetIdx + 1}/${onlineItems.size}：${target.name}）…"
                    else "正在增量扫描（目标 ${targetIdx + 1}/${onlineItems.size}：${target.name}）…",
                    connSummary = checkItem.connSummary,
                )

                val scan = runCatching {
                    BackupScanner.scanTaskForTarget(appContext, task, prevTargetState, fullCheck)
                }.getOrElse { err ->
                    val msg = err.message ?: "扫描来源失败"
                    _backupRunStatus.value = BackupRunStatus(
                        taskId = task.id,
                        taskName = task.name,
                        running = false,
                        error = msg,
                    )
                    emitToast(msg)
                    return
                }

                appendLog(
                    "info",
                    "Backup",
                    "任务「${task.name}」-> ${target.name} 扫描完成：共 ${scan.scanned} 项，本地跳过 ${scan.skippedLocal} 项，待上传 ${scan.candidates.size} 项（${scan.scanMs}ms）",
                )

                val backedUpMap = prevTargetState?.backedUpFiles?.toMutableMap() ?: mutableMapOf()
                var targetUploaded = 0
                var targetSkipped = scan.skippedLocal
                var latestWatermark = prevTargetState?.watermarkSec ?: 0L
                var lastRoute = checkItem.connSummary.ifBlank { prevTargetState?.lastRoute.orEmpty() }

                if (scan.candidates.isEmpty()) {
                    val updatedTargetState = BackupTargetProgressState(
                        targetKey = targetKey,
                        targetName = target.name,
                        selectedBuckets = task.selectedBuckets,
                        includeVideos = task.includeVideos,
                        folderUri = task.folderUri,
                        watermarkSec = maxOf(scan.maxWatermarkSec, latestWatermark),
                        backedUpFiles = backedUpMap,
                        lastBackupAt = System.currentTimeMillis(),
                        lastUploaded = 0,
                        lastSkipped = scan.skippedLocal,
                        lastRoute = lastRoute,
                        lastError = "",
                    )
                    targetStatesMap[targetKey] = updatedTargetState
                    persistTaskState(task.id, targetStatesMap, "已同步（${target.name} 无需上传）")
                    grandSkipped += scan.skippedLocal
                    succeededTargets++
                    continue
                }

                val batches = scan.candidates.chunked(40)
                backupTotalCandidates = scan.candidates.size
                backupBaseUploaded = 0
                var targetFailed = false

                for ((batchIdx, batch) in batches.withIndex()) {
                    val prepared = BackupScanner.prepareBatch(appContext, batch)
                    if (prepared.items.isEmpty()) {
                        prepared.cleanupTempFiles()
                        continue
                    }

                    _backupRunStatus.update {
                        it.copy(
                            running = true,
                            currentTargetName = target.name,
                            targetIndex = targetIdx + 1,
                            targetCount = onlineItems.size,
                            phase = "${target.name}（${targetIdx + 1}/${onlineItems.size}）· 第 ${batchIdx + 1}/${batches.size} 批",
                            scanned = scan.scanned,
                            totalToUpload = scan.candidates.size,
                            uploaded = targetUploaded,
                            skipped = targetSkipped,
                            connSummary = lastRoute,
                        )
                    }

                    val deferred = CompletableDeferred<SendFinishedEventDto>()
                    backupBatchDeferred = deferred

                    val req = SendFilesRequestDto(
                        targets = listOf(target),
                        items = prepared.items,
                        backupTask = taskName,
                        conflictMode = task.conflictMode,
                        maxVersions = task.maxVersions,
                        skipSameSize = task.conflictMode == "skip",
                    )

                    val ev = try {
                        val sendTaskId = try {
                            eng.startSendFiles(json.encodeToString(req))
                        } catch (t: Throwable) {
                            for (it in prepared.items) {
                                it.fd?.let { rawFd -> runCatching { ParcelFileDescriptor.adoptFd(rawFd).close() } }
                            }
                            backupBatchDeferred = null
                            throw t
                        }
                        activeBackupTaskId = sendTaskId
                        deferred.await()
                    } finally {
                        prepared.cleanupTempFiles()
                    }

                    if (ev.canceled) {
                        _backupRunStatus.update {
                            it.copy(running = false, paused = false, phase = "已取消（本次已上传 $grandUploaded 项）")
                        }
                        emitToast("已取消备份任务「${task.name}」")
                        return
                    }

                    val res = ev.results.firstOrNull()
                    if (res == null || !res.ok) {
                        val errMsg = when {
                            res?.unpaired == true -> "对方已移除配对，请重新扫码"
                            !res?.error.isNullOrBlank() -> res!!.error
                            else -> "目标设备不可达"
                        }
                        if (res?.unpaired == true) {
                            markPeersUnpaired(listOf(target.addr))
                        }
                        targetStatesMap[targetKey] = BackupTargetProgressState(
                            targetKey = targetKey,
                            targetName = target.name,
                            selectedBuckets = task.selectedBuckets,
                            includeVideos = task.includeVideos,
                            folderUri = task.folderUri,
                            watermarkSec = latestWatermark,
                            backedUpFiles = backedUpMap.toMap(),
                            lastBackupAt = System.currentTimeMillis(),
                            lastUploaded = targetUploaded,
                            lastSkipped = targetSkipped,
                            lastRoute = lastRoute,
                            lastError = errMsg,
                        )
                        persistTaskState(task.id, targetStatesMap, "${target.name} 失败：$errMsg")
                        failedTargets += "${target.name}($errMsg)"
                        targetFailed = true
                        break
                    }

                    applySendRouteOutcomes(listOf(res))
                    if (res.connSummary.isNotBlank()) {
                        lastRoute = res.connSummary
                    }
                    for (rp in res.uploadedPaths) {
                        prepared.byRelPath[rp]?.let { c ->
                            backedUpMap[c.stableId] = BackupFileStamp(size = c.size, modTimeSec = c.modTimeSec)
                            if (c.modTimeSec > latestWatermark) latestWatermark = c.modTimeSec
                        }
                    }
                    for (rp in res.skippedPaths) {
                        prepared.byRelPath[rp]?.let { c ->
                            backedUpMap[c.stableId] = BackupFileStamp(size = c.size, modTimeSec = c.modTimeSec)
                            if (c.modTimeSec > latestWatermark) latestWatermark = c.modTimeSec
                        }
                    }
                    targetUploaded += res.uploadedPaths.size
                    targetSkipped += res.skippedPaths.size
                    grandUploaded += res.uploadedPaths.size
                    grandSkipped += res.skippedPaths.size
                    backupBaseUploaded += batch.size

                    targetStatesMap[targetKey] = BackupTargetProgressState(
                        targetKey = targetKey,
                        targetName = target.name,
                        selectedBuckets = task.selectedBuckets,
                        includeVideos = task.includeVideos,
                        folderUri = task.folderUri,
                        watermarkSec = latestWatermark,
                        backedUpFiles = backedUpMap.toMap(),
                        lastBackupAt = System.currentTimeMillis(),
                        lastUploaded = targetUploaded,
                        lastSkipped = targetSkipped,
                        lastRoute = lastRoute,
                        lastError = "",
                    )
                    persistTaskState(task.id, targetStatesMap, "备份中：已上传 $grandUploaded 项")
                }

                if (!targetFailed) {
                    targetStatesMap[targetKey] = BackupTargetProgressState(
                        targetKey = targetKey,
                        targetName = target.name,
                        selectedBuckets = task.selectedBuckets,
                        includeVideos = task.includeVideos,
                        folderUri = task.folderUri,
                        watermarkSec = maxOf(scan.maxWatermarkSec, latestWatermark),
                        backedUpFiles = backedUpMap.toMap(),
                        lastBackupAt = System.currentTimeMillis(),
                        lastUploaded = targetUploaded,
                        lastSkipped = targetSkipped,
                        lastRoute = lastRoute,
                        lastError = "",
                    )
                    succeededTargets++
                }
            }

            val summary = when {
                failedTargets.isEmpty() && grandUploaded == 0 ->
                    "$succeededTargets 台设备均已是最新（跳过 $grandSkipped 项）"
                failedTargets.isEmpty() ->
                    "$succeededTargets 台设备完成：上传 $grandUploaded 项，跳过 $grandSkipped 项"
                succeededTargets > 0 ->
                    "成功 $succeededTargets 台（上传 $grandUploaded 项），失败：${failedTargets.joinToString("；")}"
                else ->
                    "备份失败：${failedTargets.joinToString("；")}"
            }
            persistTaskState(task.id, targetStatesMap, summary)
            _backupRunStatus.value = BackupRunStatus(
                taskId = task.id,
                taskName = task.name,
                running = false,
                phase = summary,
                uploaded = grandUploaded,
                skipped = grandSkipped,
                percent = if (failedTargets.isEmpty()) 1f else 0f,
                error = if (failedTargets.isNotEmpty() && succeededTargets == 0) summary else "",
            )
            appendLog(if (failedTargets.isEmpty()) "ok" else "warn", "Backup", "任务「${task.name}」：$summary")
            emitToast("「${task.name}」$summary")
        } catch (_: CancellationException) {
            activeBackupTaskId = null
            backupBatchDeferred = null
            _backupRunStatus.update {
                it.copy(running = false, verifying = false, paused = false, phase = "已取消（已上传 $grandUploaded 项）")
            }
        } catch (t: Throwable) {
            activeBackupTaskId = null
            backupBatchDeferred = null
            val msg = t.message ?: "备份异常"
            _backupRunStatus.update {
                it.copy(running = false, verifying = false, paused = false, error = msg)
            }
            appendLog("err", "Backup", "任务「${task.name}」异常: $msg")
            emitToast("备份异常: $msg")
        }
    }

    private fun persistTaskState(
        taskId: String,
        targetStates: Map<String, BackupTargetProgressState>,
        summary: String,
    ) {
        val next = _backupTaskStates.value.toMutableMap()
        next[taskId] = BackupTaskState(
            taskId = taskId,
            targetStates = targetStates.toMap(),
            lastRunAt = System.currentTimeMillis(),
            lastSummary = summary,
        )
        _backupTaskStates.value = next
        prefs.saveBackupTaskStates(next)
    }

    fun togglePauseBackup() {
        val eng = engine ?: return
        val taskId = activeBackupTaskId ?: return
        if (_backupRunStatus.value.paused) {
            eng.resumeSend(taskId)
            _backupRunStatus.update { it.copy(paused = false) }
        } else {
            eng.pauseSend(taskId)
            _backupRunStatus.update { it.copy(paused = true) }
        }
    }

    fun cancelBackup() {
        val taskId = activeBackupTaskId
        if (taskId != null) {
            engine?.cancelSend(taskId)
        }
        backupJob?.cancel()
    }

    suspend fun loadRemoteBackupVersions(
        task: BackupTaskConfig,
        targetRef: BackupTargetRef,
    ): Result<BackupVersionsResponseDto> = withContext(Dispatchers.IO) {
        val eng = engine ?: return@withContext Result.failure(IllegalStateException("引擎未就绪"))
        val (_, target) = resolveBoundTarget(targetRef)
        val taskName = sanitizeBackupTaskName(task.name)
        if (taskName.isBlank()) return@withContext Result.failure(IllegalStateException("备份目录名无效"))
        runCatching {
            val raw = eng.listBackupVersions(json.encodeToString(target), taskName)
            json.decodeFromString<BackupVersionsResponseDto>(raw)
        }
    }

    fun setDefaultCustomBackupDir(treeUri: Uri?) {
        val uriStr = treeUri?.toString().orEmpty()
        val label = if (treeUri != null) resolveFolderLabel(treeUri) else ""
        val updated = _settings.value.copy(
            customBackupTreeUri = uriStr,
            customBackupTreeLabel = label,
        )
        _settings.value = updated
        prefs.saveSettings(updated)
        emitToast(if (label.isNotBlank()) "默认备份接收目录已设为：$label" else "已恢复为应用默认备份目录")
    }

    fun setIncomingTaskCustomDir(task: String, treeUri: Uri?) {
        val next = _incomingCustomDirs.value.toMutableMap()
        if (treeUri == null) {
            next.remove(task)
            _incomingCustomDirs.value = next
            prefs.saveIncomingBackupCustomDirs(next)
            emitToast("「$task」已恢复默认备份位置")
            return
        }
        val label = resolveFolderLabel(treeUri)
        next[task] = CustomBackupDir(treeUri = treeUri.toString(), label = label)
        _incomingCustomDirs.value = next
        prefs.saveIncomingBackupCustomDirs(next)
        emitToast("「$task」已绑定自定义目录「$label」，正在同步已有文件…")

        val localDir = _incomingBackups.value.firstOrNull { it.task == task }?.localDir
            ?: File(File(appContext.filesDir, "backups"), task).absolutePath
        scope.launch {
            val count = storage.mirrorDirectoryToDocumentTree(File(localDir), treeUri, subRoot = null)
            if (count > 0) {
                appendLog("ok", "Backup", "已将「$task」内 $count 个文件同步至自定义目录「$label」")
                emitToast("已同步 $count 个文件至「$label」")
            }
        }
    }

    fun refreshIncomingBackups() {
        val eng = engine ?: return
        scope.launch {
            runCatching {
                val raw = eng.listLocalIncomingBackups()
                json.decodeFromString<List<LocalIncomingBackupDto>>(raw)
            }.onSuccess { list ->
                _incomingBackups.value = list
            }
        }
    }

    fun deleteIncomingBackup(task: String, deleteFiles: Boolean) {
        val eng = engine ?: return
        scope.launch {
            runCatching { eng.deleteLocalBackup(task, deleteFiles) }
                .onSuccess {
                    if (task in _incomingCustomDirs.value) {
                        val next = _incomingCustomDirs.value.toMutableMap()
                        next.remove(task)
                        _incomingCustomDirs.value = next
                        prefs.saveIncomingBackupCustomDirs(next)
                    }
                    refreshIncomingBackups()
                    emitToast(if (deleteFiles) "已删除「$task」及本地备份文件" else "已移除「$task」记录（保留本地文件）")
                }
                .onFailure { emitToast("删除失败: ${it.message}") }
        }
    }

    suspend fun listLocalBackupFiles(task: String, subDir: String): Result<List<LocalBackupFileEntryDto>> =
        withContext(Dispatchers.IO) {
            val eng = engine ?: return@withContext Result.failure(IllegalStateException("引擎未就绪"))
            runCatching {
                val raw = eng.listLocalBackupFiles(task, subDir)
                json.decodeFromString<List<LocalBackupFileEntryDto>>(raw)
            }
        }

    suspend fun loadLocalBackupVersions(task: String): Result<BackupVersionsResponseDto> =
        withContext(Dispatchers.IO) {
            val eng = engine ?: return@withContext Result.failure(IllegalStateException("引擎未就绪"))
            runCatching {
                val raw = eng.listLocalBackupVersions(task)
                json.decodeFromString<BackupVersionsResponseDto>(raw)
            }
        }

    suspend fun pruneLocalBackupVersions(req: BackupPruneRequestDto): Result<BackupPruneResponseDto> =
        withContext(Dispatchers.IO) {
            val eng = engine ?: return@withContext Result.failure(IllegalStateException("引擎未就绪"))
            runCatching {
                val raw = eng.pruneLocalBackupVersions(json.encodeToString(req))
                val res = json.decodeFromString<BackupPruneResponseDto>(raw)
                refreshIncomingBackups()
                res
            }
        }

    suspend fun restoreLocalBackupVersion(task: String, versionPath: String): Result<String> =
        withContext(Dispatchers.IO) {
            val eng = engine ?: return@withContext Result.failure(IllegalStateException("引擎未就绪"))
            runCatching {
                val origRel = eng.restoreLocalBackupVersion(task, versionPath)
                refreshIncomingBackups()
                origRel
            }
        }

    suspend fun pruneRemoteBackupVersions(
        task: BackupTaskConfig,
        targetRef: BackupTargetRef,
        req: BackupPruneRequestDto,
    ): Result<BackupPruneResponseDto> = withContext(Dispatchers.IO) {
        val eng = engine ?: return@withContext Result.failure(IllegalStateException("引擎未就绪"))
        val (_, target) = resolveBoundTarget(targetRef)
        val cleanTask = sanitizeBackupTaskName(req.task.ifBlank { task.name })
        if (cleanTask.isBlank()) return@withContext Result.failure(IllegalStateException("备份目录名无效"))
        runCatching {
            val raw = eng.pruneBackupVersions(json.encodeToString(target), json.encodeToString(req.copy(task = cleanTask)))
            json.decodeFromString<BackupPruneResponseDto>(raw)
        }
    }
}
