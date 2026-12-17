package com.drift.drop.data

import android.content.Context
import android.net.ConnectivityManager
import android.net.LinkProperties
import android.net.Network
import android.net.NetworkCapabilities
import android.net.NetworkRequest
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import java.net.Inet4Address
import java.net.NetworkInterface
import java.util.Collections
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Observes Android network connectivity and collects OS interface metadata via Java/Android
 * APIs (avoiding Android 11+ Go netlink RTM_GETLINK restrictions) to feed Tailscale netmon
 * and LAN multicast discovery inside driftcore.
 */
class NetworkMonitor(
    context: Context,
    private val onSnapshot: (NetworkSnapshotDto) -> Unit,
) {
    private val cm = context.getSystemService(Context.CONNECTIVITY_SERVICE) as ConnectivityManager
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val pendingNetChanged = AtomicBoolean(false)
    private var debounceJob: Job? = null
    private var registered = false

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

    fun start() {
        emitSnapshotNow(networkChanged = false)
        if (registered) return
        val req = NetworkRequest.Builder()
            .addCapability(NetworkCapabilities.NET_CAPABILITY_INTERNET)
            .build()
        runCatching {
            cm.registerNetworkCallback(req, callback)
            registered = true
        }
    }

    fun stop() {
        debounceJob?.cancel()
        if (registered) {
            runCatching { cm.unregisterNetworkCallback(callback) }
            registered = false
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

        val wifiIpv4 = findWifiIpv4()
        val interfaces = collectNetworkInterfaces()

        return NetworkSnapshotDto(
            wifiIpv4 = wifiIpv4,
            defaultIfName = defaultIfName,
            defaultGateway = defaultGateway,
            interfaces = interfaces,
            networkChanged = networkChanged,
        )
    }

    @Suppress("DEPRECATION")
    private fun findWifiIpv4(): String {
        // First inspect any active Wi-Fi network via ConnectivityManager.
        runCatching {
            for (net in cm.allNetworks) {
                val caps = cm.getNetworkCapabilities(net) ?: continue
                if (!caps.hasTransport(NetworkCapabilities.TRANSPORT_WIFI)) continue
                val lp = cm.getLinkProperties(net) ?: continue
                val ipv4 = lp.linkAddresses
                    .map { it.address }
                    .firstOrNull { it is Inet4Address && !it.isLoopbackAddress && !it.isLinkLocalAddress }
                    ?.hostAddress
                if (!ipv4.isNullOrBlank()) return ipv4
            }
        }
        // Fallback: inspect Java NetworkInterface list for physical wlan/eth IPv4,
        // excluding VPN/TUN/Tailscale/Fake-IP addresses.
        return runCatching {
            val all = Collections.list(NetworkInterface.getNetworkInterfaces())
            val preferred = all.filter { ni ->
                if (!ni.isUp || ni.isLoopback || ni.isPointToPoint) return@filter false
                val n = ni.name.lowercase()
                !n.startsWith("tun") && !n.startsWith("tap") && !n.startsWith("wg") &&
                    !n.startsWith("utun") && !n.startsWith("tailscale") && !n.startsWith("ppp") &&
                    !n.startsWith("rmnet") && !n.startsWith("ccmni")
            }.sortedByDescending { it.name.startsWith("wlan") || it.name.startsWith("eth") }
            for (ni in preferred) {
                val addr = Collections.list(ni.inetAddresses)
                    .firstOrNull { a ->
                        if (a !is Inet4Address || a.isLoopbackAddress || a.isLinkLocalAddress) return@firstOrNull false
                        val b = a.address
                        val b0 = b[0].toInt() and 0xff
                        val b1 = b[1].toInt() and 0xff
                        val isCgnat = b0 == 100 && b1 in 64..127
                        val isFakeIp = b0 == 198 && (b1 == 18 || b1 == 19)
                        !isCgnat && !isFakeIp
                    }
                    ?.hostAddress
                if (!addr.isNullOrBlank()) return addr
            }
            ""
        }.getOrDefault("")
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
}
