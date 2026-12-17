package drop

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/ipv4"
)

const (
	DefaultMulticastAddr = "239.255.77.77:53318"
	ProtocolTag          = "drift-drop-v1"
	peerTTL              = 20 * time.Second
	beaconInterval       = 5 * time.Second
)

type PeerInfo struct {
	DeviceName string    `json:"device_name"`
	NodeKey    string    `json:"node_key"`
	LANAddr    string    `json:"lan_addr,omitempty"`
	LANIfIndex int       `json:"-"`
	Port       int       `json:"port"`
	LastSeen   time.Time `json:"last_seen"`
}

// HTTPURL returns the peer's reachable LAN HTTP base URL ("http://<ip>:<port>"),
// or empty when LANAddr or Port is missing.
func (p PeerInfo) HTTPURL() string {
	if p.LANAddr == "" || p.Port <= 0 {
		return ""
	}
	return fmt.Sprintf("http://%s:%d", p.LANAddr, p.Port)
}

type beacon struct {
	Proto      string `json:"proto"`
	Kind       string `json:"kind"`
	DeviceName string `json:"device_name"`
	NodeKey    string `json:"node_key"`
	Port       int    `json:"port"`
}

var excludedIfacePrefixes = []string{
	"utun", "tun", "tap", "ppp", "tailscale", "wg",
	"docker", "br-", "veth", "virbr", "vmnet", "vboxnet",
	"bridge", "awdl", "llw", "anpi", "ap",
	"clash", "meta", "mihomo", "sing", "wintun", "zerotier", "zt", "hamachi",
}

func isVirtualOrTunnelInterface(ifi net.Interface) bool {
	if ifi.Flags&net.FlagPointToPoint != 0 {
		return true
	}
	name := strings.ToLower(strings.TrimSpace(ifi.Name))
	for _, prefix := range excludedIfacePrefixes {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	if strings.Contains(name, "vethernet (wsl") || strings.Contains(name, "vethernet (default switch") ||
		strings.Contains(name, "clash") || strings.Contains(name, "mihomo") || strings.Contains(name, "tailscale") ||
		strings.Contains(name, "wintun") || strings.Contains(name, "virtualbox") || strings.Contains(name, "vmware") {
		return true
	}
	return false
}

func isExcludedLANIPv4(v4 net.IP) bool {
	if v4 == nil || v4.IsLoopback() || v4.IsLinkLocalUnicast() || v4.IsMulticast() || v4.IsUnspecified() {
		return true
	}
	// Exclude CGNAT / Tailscale (100.64.0.0/10).
	if v4[0] == 100 && v4[1] >= 64 && v4[1] <= 127 {
		return true
	}
	// Exclude RFC 2544 / Clash & mihomo TUN fake-ip range (198.18.0.0/15).
	if v4[0] == 198 && (v4[1] == 18 || v4[1] == 19) {
		return true
	}
	return false
}

func lanInterfaceRank(name string, v4 net.IP) int {
	n := strings.ToLower(strings.TrimSpace(name))
	ifaceBonus := 20
	switch {
	case n == "en0" || strings.HasPrefix(n, "wlan") || strings.HasPrefix(n, "wl") || strings.Contains(n, "wi-fi") || strings.Contains(n, "wifi"):
		ifaceBonus = 0
	case strings.HasPrefix(n, "en") || strings.HasPrefix(n, "eth") || strings.Contains(n, "ethernet") || strings.Contains(n, "以太网"):
		ifaceBonus = 5
	}
	ipRank := 50
	switch {
	case v4[0] == 192 && v4[1] == 168:
		ipRank = 0
	case v4[0] == 10:
		ipRank = 10
	case v4[0] == 172 && v4[1] >= 16 && v4[1] <= 31:
		ipRank = 20
	}
	return ipRank + ifaceBonus
}

type rankedLANIP struct {
	ip   string
	rank int
}

// LocalLANIPs returns prioritized physical LAN IPv4 addresses on active network
// interfaces, excluding virtual/TUN/Docker/Tailscale/Fake-IP adapters so QR codes
// and LAN announcements advertise real reachable LAN endpoints first.
func LocalLANIPs() []string {
	ifaces, err := net.Interfaces()
	if err != nil {
		return nil
	}
	var primary []rankedLANIP
	var fallback []string
	for _, ifi := range ifaces {
		if ifi.Flags&net.FlagUp == 0 || ifi.Flags&net.FlagLoopback != 0 {
			continue
		}
		addrs, err := ifi.Addrs()
		if err != nil {
			continue
		}
		isVirt := isVirtualOrTunnelInterface(ifi)
		for _, a := range addrs {
			ipNet, ok := a.(*net.IPNet)
			if !ok || ipNet.IP == nil {
				continue
			}
			v4 := ipNet.IP.To4()
			if isExcludedLANIPv4(v4) {
				continue
			}
			if isVirt {
				fallback = append(fallback, v4.String())
				continue
			}
			primary = append(primary, rankedLANIP{
				ip:   v4.String(),
				rank: lanInterfaceRank(ifi.Name, v4),
			})
		}
	}
	if len(primary) > 0 {
		slices.SortFunc(primary, func(a, b rankedLANIP) int {
			if c := cmp.Compare(a.rank, b.rank); c != 0 {
				return c
			}
			return cmp.Compare(a.ip, b.ip)
		})
		out := make([]string, 0, len(primary))
		for _, p := range primary {
			if len(out) == 0 || out[len(out)-1] != p.ip {
				out = append(out, p.ip)
			}
		}
		return out
	}
	slices.Sort(fallback)
	return slices.Compact(fallback)
}

// PrimaryMulticastInterface returns the best physical multicast-capable LAN interface.
func PrimaryMulticastInterface() *net.Interface {
	return primaryMulticastInterface()
}

func primaryMulticastInterface() *net.Interface {
	ifaces, err := net.Interfaces()
	if err != nil {
		return nil
	}
	var best *net.Interface
	bestRank := 1 << 30
	for i := range ifaces {
		ifi := &ifaces[i]
		if ifi.Flags&net.FlagUp == 0 || ifi.Flags&net.FlagMulticast == 0 || ifi.Flags&net.FlagLoopback != 0 {
			continue
		}
		if isVirtualOrTunnelInterface(*ifi) {
			continue
		}
		addrs, err := ifi.Addrs()
		if err != nil {
			continue
		}
		for _, a := range addrs {
			if ipNet, ok := a.(*net.IPNet); ok && ipNet.IP != nil {
				v4 := ipNet.IP.To4()
				if isExcludedLANIPv4(v4) {
					continue
				}
				r := lanInterfaceRank(ifi.Name, v4)
				if r < bestRank {
					bestRank = r
					best = ifi
				}
			}
		}
	}
	return best
}

type Discovery struct {
	mu      sync.RWMutex
	peers   map[string]PeerInfo
	self    PeerInfo
	maddr   string
	probeCh chan struct{}

	// ProbeOnly suppresses outgoing "announce" beacons and probe replies so a
	// foreground scanner does not advertise itself as an active receiver.
	ProbeOnly bool
	// OnChange is called (outside internal locks) whenever the live LAN peer
	// set changes due to discovery, metadata update, or TTL expiration.
	OnChange func([]PeerInfo)
}

func NewDiscovery(self PeerInfo, multicastAddr string) *Discovery {
	if strings.TrimSpace(multicastAddr) == "" {
		multicastAddr = DefaultMulticastAddr
	}
	return &Discovery{
		peers:   make(map[string]PeerInfo),
		self:    self,
		maddr:   multicastAddr,
		probeCh: make(chan struct{}, 1),
	}
}

// TriggerProbe requests an immediate multicast probe burst on a running Discovery loop.
func (d *Discovery) TriggerProbe() {
	if d == nil || d.probeCh == nil {
		return
	}
	select {
	case d.probeCh <- struct{}{}:
	default:
	}
}

func (d *Discovery) Peers() []PeerInfo {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.peersLocked(time.Now())
}

func (d *Discovery) peersLocked(now time.Time) []PeerInfo {
	cutoff := now.Add(-peerTTL)
	out := make([]PeerInfo, 0, len(d.peers))
	for _, p := range d.peers {
		if p.LastSeen.After(cutoff) {
			out = append(out, p)
		}
	}
	slices.SortFunc(out, func(a, b PeerInfo) int {
		if c := cmp.Compare(a.DeviceName, b.DeviceName); c != 0 {
			return c
		}
		return cmp.Compare(a.NodeKey, b.NodeKey)
	})
	return out
}

// ScanOnce runs a short on-demand LAN multicast probe (LocalSend-style) and returns
// discovered peers without keeping a permanent background UDP loop running.
func ScanOnce(ctx context.Context, self PeerInfo, multicastAddr string, window time.Duration) ([]PeerInfo, error) {
	if window <= 0 {
		window = 2500 * time.Millisecond
	}
	scanCtx, cancel := context.WithTimeout(ctx, window)
	defer cancel()

	d := NewDiscovery(self, multicastAddr)
	if self.Port <= 0 {
		d.ProbeOnly = true
	}
	err := d.Run(scanCtx)
	if err != nil && ctx.Err() == nil && scanCtx.Err() != nil {
		// Normal end of scan window.
		err = nil
	}
	return d.Peers(), err
}

func (d *Discovery) pruneStale() ([]PeerInfo, bool) {
	now := time.Now()
	cutoff := now.Add(-peerTTL)
	d.mu.Lock()
	removed := false
	for k, p := range d.peers {
		if !p.LastSeen.After(cutoff) {
			delete(d.peers, k)
			removed = true
		}
	}
	var snap []PeerInfo
	if removed {
		snap = d.peersLocked(now)
	}
	d.mu.Unlock()
	return snap, removed
}

func (d *Discovery) recordPeer(p PeerInfo) ([]PeerInfo, bool) {
	now := time.Now()
	p.LastSeen = now
	d.mu.Lock()
	prev, existed := d.peers[p.NodeKey]
	changed := !existed || prev.DeviceName != p.DeviceName || prev.LANAddr != p.LANAddr || prev.Port != p.Port
	d.peers[p.NodeKey] = p
	var snap []PeerInfo
	if changed {
		snap = d.peersLocked(now)
	}
	d.mu.Unlock()
	return snap, changed
}

func (d *Discovery) resolveMulticastInterface() *net.Interface {
	if d.self.LANIfIndex > 0 {
		if ifi, err := net.InterfaceByIndex(d.self.LANIfIndex); err == nil && ifi != nil {
			return ifi
		}
		// Android 11+ blocks netlink RTM_GETLINK, so net.InterfaceByIndex fails;
		// Linux IP_ADD_MEMBERSHIP / IP_MULTICAST_IF still accepts a synthetic index.
		return &net.Interface{Index: d.self.LANIfIndex}
	}
	return primaryMulticastInterface()
}

func (d *Discovery) Run(ctx context.Context) error {
	addr, err := net.ResolveUDPAddr("udp4", d.maddr)
	if err != nil {
		return err
	}
	ifi := d.resolveMulticastInterface()
	conn, err := net.ListenMulticastUDP("udp4", ifi, addr)
	if err != nil && ifi != nil {
		fallbackIfi := primaryMulticastInterface()
		if fallbackIfi != nil && fallbackIfi.Index != ifi.Index {
			conn, err = net.ListenMulticastUDP("udp4", fallbackIfi, addr)
			if err == nil {
				ifi = fallbackIfi
			}
		}
		if err != nil {
			conn, err = net.ListenMulticastUDP("udp4", nil, addr)
			ifi = nil
		}
	}
	if err != nil {
		return err
	}
	defer conn.Close()

	// Immediately unblock ReadFromUDP when ctx is cancelled.
	stopWatch := context.AfterFunc(ctx, func() {
		_ = conn.SetReadDeadline(time.Now())
	})
	defer stopWatch()

	// Reuse a single UDP send socket for all beacons to avoid repeated fd churn.
	// When self.LANAddr / self.LANIfIndex is set (e.g., Wi-Fi IPv4 + ifIndex injected
	// by Android ConnectivityManager where netlink interface enumeration is blocked),
	// bind outbound multicast beacons and IP_MULTICAST_IF to Wi-Fi so they do not exit
	// over cellular or VPN TUN interfaces.
	var localSendAddr *net.UDPAddr
	if ip := net.ParseIP(strings.TrimSpace(d.self.LANAddr)); ip != nil {
		if v4 := ip.To4(); v4 != nil {
			localSendAddr = &net.UDPAddr{IP: v4, Port: 0}
		}
	}
	dialSendConn := func() *net.UDPConn {
		sc, derr := net.DialUDP("udp4", localSendAddr, addr)
		if derr != nil && localSendAddr != nil {
			sc, derr = net.DialUDP("udp4", nil, addr)
		}
		if derr != nil || sc == nil {
			return nil
		}
		if ifi != nil {
			_ = ipv4.NewPacketConn(sc).SetMulticastInterface(ifi)
		}
		return sc
	}
	sendConn := dialSendConn()
	if sendConn != nil {
		defer sendConn.Close()
	}
	var sendMu sync.Mutex
	sendBeacon := func(kind string) {
		port := d.self.Port
		if port <= 0 {
			// Keep a valid port on probe beacons for compatibility with older receivers.
			port = VirtualPort
		}
		b, err := json.Marshal(beacon{
			Proto:      ProtocolTag,
			Kind:       kind,
			DeviceName: d.self.DeviceName,
			NodeKey:    d.self.NodeKey,
			Port:       port,
		})
		if err != nil {
			return
		}
		sendMu.Lock()
		defer sendMu.Unlock()
		if sendConn != nil {
			if _, err := sendConn.Write(b); err == nil {
				return
			}
		}
		if sc := dialSendConn(); sc != nil {
			_, _ = sc.Write(b)
			_ = sc.Close()
		}
	}
	sleepCtx := func(wait time.Duration) bool {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return false
		case <-timer.C:
			return true
		}
	}
	sendProbeBurst := func(includeAnnounce bool, followUps ...time.Duration) bool {
		sendBeacon("probe")
		if includeAnnounce && !d.ProbeOnly {
			sendBeacon("announce")
		}
		for _, wait := range followUps {
			if !sleepCtx(wait) {
				return false
			}
			sendBeacon("probe")
		}
		return true
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		// Follow-up probes handle Android Wi-Fi MulticastLock warm-up & lossy multicast.
		if !sendProbeBurst(true, 450*time.Millisecond, 650*time.Millisecond) {
			return
		}
		tk := time.NewTicker(beaconInterval)
		defer tk.Stop()
		ticks := 0
		for {
			select {
			case <-ctx.Done():
				return
			case <-d.probeCh:
				if !sendProbeBurst(false, 450*time.Millisecond) {
					return
				}
			case <-tk.C:
				ticks++
				if snap, removed := d.pruneStale(); removed && d.OnChange != nil {
					d.OnChange(snap)
				}
				if !d.ProbeOnly {
					sendBeacon("announce")
				} else if ticks%2 == 0 {
					// Periodically re-probe every ~10s while in foreground discovery mode.
					sendBeacon("probe")
				}
			}
		}
	}()
	defer wg.Wait()

	buf := make([]byte, 4096)
	for {
		_ = conn.SetReadDeadline(time.Now().Add(1 * time.Second))
		n, src, err := conn.ReadFromUDP(buf)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			continue
		}
		var msg beacon
		if err := json.Unmarshal(buf[:n], &msg); err != nil || msg.Proto != ProtocolTag {
			continue
		}
		if msg.NodeKey == "" || msg.Port <= 0 || msg.Port > 65535 {
			continue
		}
		if d.self.NodeKey != "" && msg.NodeKey == d.self.NodeKey {
			continue
		}
		if msg.Kind == "probe" {
			if !d.ProbeOnly {
				sendBeacon("announce")
			}
			continue
		}
		if snap, changed := d.recordPeer(PeerInfo{
			DeviceName: msg.DeviceName,
			NodeKey:    msg.NodeKey,
			LANAddr:    src.IP.String(),
			Port:       msg.Port,
		}); changed && d.OnChange != nil {
			d.OnChange(snap)
		}
	}
}
