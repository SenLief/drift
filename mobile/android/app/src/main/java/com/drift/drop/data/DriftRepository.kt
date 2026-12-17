package com.drift.drop.data

import android.content.Context
import android.net.Uri
import android.net.wifi.WifiManager
import com.drift.core.driftcore.Driftcore
import com.drift.core.driftcore.Engine
import com.drift.core.driftcore.EventListener
import com.drift.drop.service.DropTransferService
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
        val allowList = s.allowPeersRaw
            .split(',', '，', ';', '；', '\n', '\r')
            .map { it.trim() }
            .filter { it.isNotEmpty() }
        return EngineConfigDto(
            dataDir = dataDir.absolutePath,
            receiveDir = recvDir.absolutePath,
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

    override fun onTransferProgress(progressJSON: String) {
        val ev = runCatching { json.decodeFromString<ProgressEventDto>(progressJSON) }.getOrNull() ?: return
        if (ev.direction == "send") {
            _sendProgress.value = if (ev.done) null else ev
        } else {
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
}
