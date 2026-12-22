package com.drift.drop.data

import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import android.content.IntentFilter
import android.net.ConnectivityManager
import android.net.LinkProperties
import android.net.Network
import android.net.NetworkCapabilities
import android.net.NetworkRequest
import androidx.core.content.ContextCompat
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import java.net.Inet4Address
import java.net.InetAddress
import java.net.NetworkInterface
import java.util.Collections
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Observes Android network connectivity (Wi-Fi, Ethernet, Personal Hotspot / Wi-Fi AP,
 * and USB tethering) and collects OS interface metadata via Java/Android APIs (avoiding
 * Android 11+ Go netlink RTM_GETLINK restrictions) to feed Tailscale netmon and LAN
 * multicast discovery inside driftcore.
 */
class NetworkMonitor(
    context: Context,
    private val onSnapshot: (NetworkSnapshotDto) -> Unit,
) {
    private val appContext = context.applicationContext
    private val cm = appContext.getSystemService(Context.CONNECTIVITY_SERVICE) as ConnectivityManager
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val pendingNetChanged = AtomicBoolean(false)
    private var debounceJob: Job? = null
    private var hotspotFollowUpJob: Job? = null
    private var registered = false
    private var receiverRegistered = false

    private val callback = object : ConnectivityManager.NetworkCallback() {
        override fun onAvailable(network: Network) {
            scheduleSnapshot(networkChanged = true)
        }

        override fun onLost(network: Network) {
            scheduleSnapshot(networkChanged = true)
        }

        override fun onLinkPropertiesChanged(network: Network, linkProperties: LinkProperties) {
            scheduleSnapshot(networkChanged = false)
        }
    }

    private val tetherReceiver = object : BroadcastReceiver() {
        override fun onReceive(context: Context?, intent: Intent?) {
            // Toggling Android Personal Hotspot / USB tethering does not trigger
            // ConnectivityManager.NetworkCallback(NET_CAPABILITY_INTERNET); refresh
            // immediately and once more after IP assignment settles on ap0/swlan0/rndis0.
            scheduleSnapshot(networkChanged = true)
            hotspotFollowUpJob?.cancel()
            hotspotFollowUpJob = scope.launch {
                delay(900L)
                emitSnapshotNow(networkChanged = true)
            }
        }
    }

    fun start() {
        emitSnapshotNow(networkChanged = false)
        if (!registered) {
            val req = NetworkRequest.Builder()
                .addCapability(NetworkCapabilities.NET_CAPABILITY_INTERNET)
                .build()
            runCatching {
                cm.registerNetworkCallback(req, callback)
                registered = true
            }
        }
        if (!receiverRegistered) {
            val filter = IntentFilter().apply {
                addAction(ACTION_WIFI_AP_STATE_CHANGED)
                addAction(ACTION_TETHER_STATE_CHANGED)
            }
            runCatching {
                ContextCompat.registerReceiver(
                    appContext,
                    tetherReceiver,
                    filter,
                    ContextCompat.RECEIVER_EXPORTED,
                )
                receiverRegistered = true
            }
        }
    }

    fun stop() {
        debounceJob?.cancel()
        hotspotFollowUpJob?.cancel()
        if (registered) {
            runCatching { cm.unregisterNetworkCallback(callback) }
            registered = false
        }
        if (receiverRegistered) {
            runCatching { appContext.unregisterReceiver(tetherReceiver) }
            receiverRegistered = false
        }
        scope.cancel()
    }

    private fun scheduleSnapshot(networkChanged: Boolean) {
        if (networkChanged) pendingNetChanged.set(true)
        debounceJob?.cancel()
        debounceJob = scope.launch {
            delay(250L)
            val changed = pendingNetChanged.getAndSet(false)
            emitSnapshotNow(changed)
        }
    }

    private fun emitSnapshotNow(networkChanged: Boolean) {
        runCatching { onSnapshot(currentSnapshot(networkChanged)) }
    }

    fun currentSnapshot(networkChanged: Boolean = false): NetworkSnapshotDto {
        val activeNetwork = cm.activeNetwork
        val activeLP = activeNetwork?.let { cm.getLinkProperties(it) }
        val defaultIfName = activeLP?.interfaceName.orEmpty()
        val defaultGateway = activeLP?.routes
            ?.firstOrNull { it.isDefaultRoute && it.gateway != null }
            ?.gateway?.hostAddress.orEmpty()

        val lanIpv4s = findLanIpv4s()
        val wifiIpv4 = lanIpv4s.firstOrNull().orEmpty()
        val interfaces = collectNetworkInterfaces()

        return NetworkSnapshotDto(
            wifiIpv4 = wifiIpv4,
            lanIpv4s = lanIpv4s,
            defaultIfName = defaultIfName,
            defaultGateway = defaultGateway,
            interfaces = interfaces,
            networkChanged = networkChanged,
        )
    }

    private fun isUsableLanIpv4(addr: InetAddress?): Boolean {
        if (addr !is Inet4Address || addr.isLoopbackAddress || addr.isLinkLocalAddress || addr.isMulticastAddress || addr.isAnyLocalAddress) {
            return false
        }
        val b = addr.address
        val b0 = b[0].toInt() and 0xff
        val b1 = b[1].toInt() and 0xff
        val isCgnat = b0 == 100 && b1 in 64..127
        val isFakeIp = b0 == 198 && (b1 == 18 || b1 == 19)
        return !isCgnat && !isFakeIp
    }

    private fun interfacePriority(name: String): Int {
        val n = name.lowercase()
        return when {
            n.startsWith("wlan") || n.startsWith("wifi") -> 0
            n.startsWith("eth") || n.startsWith("rndis") || n.startsWith("usb") || n.startsWith("ncm") -> 1
            n.startsWith("ap") || n.startsWith("swlan") || n.startsWith("softap") || n.startsWith("bridge") -> 2
            else -> 3
        }
    }

    private fun isExcludedInterface(ni: NetworkInterface): Boolean {
        if (!ni.isUp || ni.isLoopback || ni.isPointToPoint) return true
        val n = ni.name?.lowercase().orEmpty()
        if (n.isEmpty()) return true
        return n.startsWith("tun") || n.startsWith("tap") || n.startsWith("wg") ||
            n.startsWith("utun") || n.startsWith("tailscale") || n.startsWith("ppp") ||
            n.startsWith("rmnet") || n.startsWith("v4-rmnet") || n.startsWith("ccmni") ||
            n.startsWith("pdp") || n.startsWith("wwan") || n.startsWith("epdg") ||
            n.startsWith("ims") || n.startsWith("dummy")
    }

    @Suppress("DEPRECATION")
    private fun findLanIpv4s(): List<String> {
        val seen = LinkedHashSet<String>()
        // 1. Collect active Wi-Fi and Ethernet IPv4s via ConnectivityManager.
        runCatching {
            for (net in cm.allNetworks) {
                val caps = cm.getNetworkCapabilities(net) ?: continue
                if (!caps.hasTransport(NetworkCapabilities.TRANSPORT_WIFI) &&
                    !caps.hasTransport(NetworkCapabilities.TRANSPORT_ETHERNET)
                ) {
                    continue
                }
                val lp = cm.getLinkProperties(net) ?: continue
                for (la in lp.linkAddresses) {
                    if (isUsableLanIpv4(la.address)) {
                        la.address.hostAddress?.takeIf { it.isNotBlank() }?.let { seen.add(it) }
                    }
                }
            }
        }
        // 2. Also collect Personal Hotspot AP (ap0/ap_br_*/swlan0/softap0), USB tethering
        //    (rndis0/usb0/ncm0), and fallback LAN IPv4s from Java NetworkInterface so dual-homed
        //    Wi-Fi + Hotspot and hotspot-only modes both advertise their reachable local IPv4s.
        runCatching {
            val all = Collections.list(NetworkInterface.getNetworkInterfaces())
            val preferred = all.filter { !isExcludedInterface(it) }
                .sortedWith(compareBy<NetworkInterface> { interfacePriority(it.name.orEmpty()) }.thenBy { it.name.orEmpty() })
            for (ni in preferred) {
                for (addr in Collections.list(ni.inetAddresses)) {
                    if (isUsableLanIpv4(addr)) {
                        addr.hostAddress?.takeIf { it.isNotBlank() }?.let { seen.add(it) }
                    }
                }
            }
        }
        return seen.toList()
    }

    private fun collectNetworkInterfaces(): List<NetworkInterfaceDto> {
        return runCatching {
            Collections.list(NetworkInterface.getNetworkInterfaces()).mapNotNull { ni ->
                val name = ni.name ?: return@mapNotNull null
                val addrs = ni.interfaceAddresses.mapNotNull { ia ->
                    val host = ia.address?.hostAddress?.substringBefore('%') ?: return@mapNotNull null
                    val prefix = ia.networkPrefixLength.toInt()
                    if (prefix > 0) "$host/$prefix" else host
                }
                if (addrs.isEmpty()) return@mapNotNull null
                NetworkInterfaceDto(
                    name = name,
                    index = ni.index,
                    mtu = if (ni.mtu > 0) ni.mtu else 1500,
                    isUp = ni.isUp,
                    loopback = ni.isLoopback,
                    multicast = ni.supportsMulticast(),
                    addrs = addrs,
                )
            }
        }.getOrDefault(emptyList())
    }

    companion object {
        private const val ACTION_WIFI_AP_STATE_CHANGED = "android.net.wifi.WIFI_AP_STATE_CHANGED"
        private const val ACTION_TETHER_STATE_CHANGED = "android.net.conn.TETHER_STATE_CHANGED"
    }
}
