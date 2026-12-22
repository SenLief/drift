package drop

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/url"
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
	DeviceName   string    `json:"device_name"`
	NodeKey      string    `json:"node_key"`
	LANAddr      string    `json:"lan_addr,omitempty"`
	LANAddrs     []string  `json:"-"`
	LANIfIndex   int       `json:"-"`
	LANIfIndices []int     `json:"-"`
	Port         int       `json:"port"`
	LastSeen     time.Time `json:"last_seen"`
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
	"awdl", "llw", "anpi",
	"rmnet", "ccmni", "v4-rmnet", "pdp", "wwan", "dummy",
	"clash", "meta", "mihomo", "sing", "wintun", "zerotier", "zt", "hamachi",
}

func isVirtualOrTunnelInterface(ifi net.Interface) bool {
	if ifi.Flags&net.FlagPointToPoint != 0 {
		return true
	}
	return isExcludedInterfaceName(ifi.Name)
}

func isExcludedInterfaceName(name string) bool {
	n := strings.ToLower(strings.TrimSpace(name))
	if n == "" {
		return true
	}
	for _, prefix := range excludedIfacePrefixes {
		if strings.HasPrefix(n, prefix) {
			return true
		}
	}
	if strings.Contains(n, "vethernet (wsl") || strings.Contains(n, "vethernet (default switch") ||
		strings.Contains(n, "clash") || strings.Contains(n, "mihomo") || strings.Contains(n, "tailscale") ||
		strings.Contains(n, "wintun") || strings.Contains(n, "virtualbox") || strings.Contains(n, "vmware") {
		return true
	}
	return false
}

// IsHotspotOrLANInterfaceName reports whether an OS interface name represents a
// physical LAN, Wi-Fi, Personal Hotspot AP, or USB tethering adapter (e.g. wlan0,
// eth0, en0, ap0, ap_br_wlan2, swlan0, softap0, rndis0, bridge100) rather than a
// VPN, TUN, cellular, Docker, or VM virtual interface.
func IsHotspotOrLANInterfaceName(name string) bool {
	if isExcludedInterfaceName(name) {
		return false
	}
	n := strings.ToLower(strings.TrimSpace(name))
	return strings.HasPrefix(n, "wlan") ||
		strings.HasPrefix(n, "wifi") ||
		strings.HasPrefix(n, "wl") ||
		strings.HasPrefix(n, "eth") ||
		strings.HasPrefix(n, "en") ||
		strings.HasPrefix(n, "ap") ||
		strings.HasPrefix(n, "softap") ||
		strings.HasPrefix(n, "swlan") ||
		strings.HasPrefix(n, "rndis") ||
		strings.HasPrefix(n, "usb") ||
		strings.HasPrefix(n, "ncm") ||
		strings.HasPrefix(n, "bridge") ||
		strings.Contains(n, "wi-fi") ||
		strings.Contains(n, "wifi") ||
		strings.Contains(n, "ethernet") ||
		strings.Contains(n, "以太网") ||
		strings.Contains(n, "local area connection")
}

// IsExcludedLANIPv4 reports whether v4 should never be advertised or dialed as a LAN address
// (loopback, link-local, multicast, CGNAT/Tailscale 100.64.0.0/10, Clash/mihomo fake-ip 198.18.0.0/15).
func IsExcludedLANIPv4(v4 net.IP) bool {
	return isExcludedLANIPv4(v4)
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
	case strings.HasPrefix(n, "en") || strings.HasPrefix(n, "eth") || strings.Contains(n, "ethernet") || strings.Contains(n, "以太网") ||
		strings.HasPrefix(n, "rndis") || strings.HasPrefix(n, "usb") || strings.HasPrefix(n, "ncm"):
		ifaceBonus = 5
	case strings.HasPrefix(n, "ap") || strings.HasPrefix(n, "softap") || strings.HasPrefix(n, "swlan") ||
		strings.HasPrefix(n, "bridge") || strings.Contains(n, "local area connection"):
		ifaceBonus = 10
	}
	ipRank := 50
	switch {
	case v4[0] == 192 && v4[1] == 168:
		ipRank = 0
	case v4[0] == 10:
		ipRank = 10
	case v4[0] == 172 && v4[1] >= 16 && v4[1] <= 31:
		ipRank = 15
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

// LocalLANSubnets returns all active non-virtual IPv4 subnets (LAN, Wi-Fi, Personal
// Hotspot, USB tethering) on this host.
func LocalLANSubnets() []*net.IPNet {
	ifaces, err := net.Interfaces()
	if err != nil {
		return nil
	}
	var out []*net.IPNet
	for _, ifi := range ifaces {
		if ifi.Flags&net.FlagUp == 0 || ifi.Flags&net.FlagLoopback != 0 || isVirtualOrTunnelInterface(ifi) {
			continue
		}
		addrs, err := ifi.Addrs()
		if err != nil {
			continue
		}
		for _, a := range addrs {
			ipNet, ok := a.(*net.IPNet)
			if !ok || ipNet.IP == nil {
				continue
			}
			v4 := ipNet.IP.To4()
			if isExcludedLANIPv4(v4) {
				continue
			}
			mask := ipNet.Mask
			if len(mask) == net.IPv6len {
				mask = mask[12:]
			}
			if len(mask) != net.IPv4len {
				mask = net.CIDRMask(24, 32)
			}
			out = append(out, &net.IPNet{IP: v4.Mask(mask), Mask: mask})
		}
	}
	return out
}

func extractURLIPv4(raw string) net.IP {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil
	}
	if !strings.Contains(s, "://") {
		if ip := net.ParseIP(s); ip != nil {
			return ip.To4()
		}
		if host, _, err := net.SplitHostPort(s); err == nil {
			if ip := net.ParseIP(host); ip != nil {
				return ip.To4()
			}
		}
		return nil
	}
	u, err := url.Parse(s)
	if err != nil || u.Host == "" {
		return nil
	}
	if ip := net.ParseIP(strings.TrimSpace(u.Hostname())); ip != nil {
		return ip.To4()
	}
	return nil
}

// SortLANURLsByLocalAffinity deduplicates candidate LAN URLs and orders any URL whose
// IPv4 shares a subnet with this host's active LAN/hotspot interfaces (or selfLANURLs)
// ahead of unrelated subnets, preserving relative order within each affinity tier.
func SortLANURLsByLocalAffinity(candidates []string, selfLANURLs []string) []string {
	return sortLANURLsWithSubnets(candidates, LocalLANSubnets(), selfLANURLs)
}

func sortLANURLsWithSubnets(candidates []string, localSubnets []*net.IPNet, selfLANURLs []string) []string {
	seen := make(map[string]struct{}, len(candidates))
	dedup := make([]string, 0, len(candidates))
	for _, raw := range candidates {
		u := strings.TrimRight(strings.TrimSpace(raw), "/")
		if u == "" {
			continue
		}
		if _, dup := seen[u]; dup {
			continue
		}
		seen[u] = struct{}{}
		dedup = append(dedup, u)
	}
	if len(dedup) <= 1 {
		return dedup
	}

	var selfV4s []net.IP
	for _, raw := range selfLANURLs {
		if v4 := extractURLIPv4(raw); v4 != nil && !isExcludedLANIPv4(v4) {
			selfV4s = append(selfV4s, v4)
		}
	}

	affinityScore := func(raw string) int {
		v4 := extractURLIPv4(raw)
		if v4 == nil {
			return 3
		}
		for _, sn := range localSubnets {
			if sn != nil && sn.Contains(v4) {
				return 0
			}
		}
		for _, selfIP := range selfV4s {
			if selfIP[0] == v4[0] && selfIP[1] == v4[1] && selfIP[2] == v4[2] {
				return 1
			}
		}
		return 2
	}

	type scored struct {
		url   string
		score int
		idx   int
	}
	items := make([]scored, len(dedup))
	for i, u := range dedup {
		items[i] = scored{url: u, score: affinityScore(u), idx: i}
	}
	slices.SortFunc(items, func(a, b scored) int {
		if c := cmp.Compare(a.score, b.score); c != 0 {
			return c
		}
		return cmp.Compare(a.idx, b.idx)
	})
	out := make([]string, len(items))
	for i, it := range items {
		out[i] = it.url
	}
	return out
}

// PickBestLANURLForLocal selects the candidate LAN URL most likely reachable on a
// shared local or Personal Hotspot subnet, falling back to the first non-empty candidate.
func PickBestLANURLForLocal(candidates []string, selfLANURLs []string) string {
	sorted := SortLANURLsByLocalAffinity(candidates, selfLANURLs)
	if len(sorted) == 0 {
		return ""
	}
	return sorted[0]
}

type multicastTarget struct {
	ifi  *net.Interface
	ip   net.IP
	rank int
}

func multicastTargetsFromOS() []multicastTarget {
	ifaces, err := net.Interfaces()
	if err != nil {
		return nil
	}
	targets := make([]multicastTarget, 0, len(ifaces))
	for i := range ifaces {
		ifi := ifaces[i]
		if ifi.Flags&net.FlagUp == 0 || ifi.Flags&net.FlagMulticast == 0 || ifi.Flags&net.FlagLoopback != 0 {
			continue
		}
		if isVirtualOrTunnelInterface(ifi) {
			continue
		}
		addrs, err := ifi.Addrs()
		if err != nil {
			continue
		}
		var bestIP net.IP
		bestRank := 1 << 30
		for _, a := range addrs {
			if ipNet, ok := a.(*net.IPNet); ok && ipNet.IP != nil {
				v4 := ipNet.IP.To4()
				if isExcludedLANIPv4(v4) {
					continue
				}
				r := lanInterfaceRank(ifi.Name, v4)
				if r < bestRank {
					bestRank = r
					bestIP = v4
				}
			}
		}
		if bestIP != nil {
			cp := ifi
			targets = append(targets, multicastTarget{
				ifi:  &cp,
				ip:   bestIP,
				rank: bestRank,
			})
		}
	}
	slices.SortFunc(targets, func(a, b multicastTarget) int {
		if c := cmp.Compare(a.rank, b.rank); c != 0 {
			return c
		}
		return cmp.Compare(a.ifi.Index, b.ifi.Index)
	})
	return targets
}

// MulticastInterfaces returns all active multicast-capable physical LAN, Wi-Fi,
// Personal Hotspot, and USB tethering interfaces prioritized by rank.
func MulticastInterfaces() []*net.Interface {
	targets := multicastTargetsFromOS()
	if len(targets) == 0 {
		return nil
	}
	out := make([]*net.Interface, 0, len(targets))
	for _, t := range targets {
		out = append(out, t.ifi)
	}
	return out
}

// OpenMulticastUDP listens on gaddr across the first bindable interface in ifaces
// (falling back to the OS default interface) and joins gaddr on all remaining ifaces.
func OpenMulticastUDP(gaddr *net.UDPAddr, ifaces []*net.Interface) (*net.UDPConn, *ipv4.PacketConn, map[int]struct{}, error) {
	var (
		conn *net.UDPConn
		err  error
	)
	joined := make(map[int]struct{}, len(ifaces))
	for _, ifi := range ifaces {
		c, lerr := net.ListenMulticastUDP("udp4", ifi, gaddr)
		if lerr == nil {
			conn = c
			if ifi != nil && ifi.Index > 0 {
				joined[ifi.Index] = struct{}{}
			}
			break
		}
		err = lerr
	}
	if conn == nil {
		conn, err = net.ListenMulticastUDP("udp4", nil, gaddr)
		if err != nil {
			return nil, nil, nil, err
		}
	}
	pc := ipv4.NewPacketConn(conn)
	JoinMulticastInterfaces(pc, gaddr, joined, ifaces)
	return conn, pc, joined, nil
}

// JoinMulticastInterfaces joins gaddr on any interface in ifaces not yet present in joined.
func JoinMulticastInterfaces(pc *ipv4.PacketConn, gaddr *net.UDPAddr, joined map[int]struct{}, ifaces []*net.Interface) {
	for _, ifi := range ifaces {
		if ifi == nil || ifi.Index <= 0 {
			continue
		}
		if _, ok := joined[ifi.Index]; ok {
			continue
		}
		if err := pc.JoinGroup(ifi, gaddr); err == nil {
			joined[ifi.Index] = struct{}{}
		}
	}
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

func (d *Discovery) hasExplicitMulticastTargets() bool {
	return len(d.self.LANIfIndices) > 0 || d.self.LANIfIndex > 0
}

func (d *Discovery) resolveMulticastTargets() []multicastTarget {
	if d.hasExplicitMulticastTargets() {
		var indices []int
		var addrs []string
		if len(d.self.LANIfIndices) > 0 {
			indices = d.self.LANIfIndices
			addrs = d.self.LANAddrs
		} else {
			indices = []int{d.self.LANIfIndex}
			if d.self.LANAddr != "" {
				addrs = []string{d.self.LANAddr}
			}
		}
		seen := make(map[int]struct{}, len(indices))
		out := make([]multicastTarget, 0, len(indices))
		for i, idx := range indices {
			if idx <= 0 {
				continue
			}
			if _, dup := seen[idx]; dup {
				continue
			}
			seen[idx] = struct{}{}
			var ifi *net.Interface
			if resolved, err := net.InterfaceByIndex(idx); err == nil && resolved != nil {
				ifi = resolved
			} else {
				// Android 11+ blocks netlink RTM_GETLINK, so net.InterfaceByIndex fails;
				// Linux IP_ADD_MEMBERSHIP / IP_MULTICAST_IF still accepts a synthetic index.
				ifi = &net.Interface{Index: idx}
			}
			var ip net.IP
			if i < len(addrs) {
				if parsed := net.ParseIP(strings.TrimSpace(addrs[i])); parsed != nil {
					ip = parsed.To4()
				}
			}
			if ip == nil && i == 0 && d.self.LANAddr != "" {
				if parsed := net.ParseIP(strings.TrimSpace(d.self.LANAddr)); parsed != nil {
					ip = parsed.To4()
				}
			}
			out = append(out, multicastTarget{ifi: ifi, ip: ip})
		}
		if len(out) > 0 {
			return out
		}
	}
	return multicastTargetsFromOS()
}

func (d *Discovery) Run(ctx context.Context) error {
	addr, err := net.ResolveUDPAddr("udp4", d.maddr)
	if err != nil {
		return err
	}
	targets := d.resolveMulticastTargets()
	targetIfaces := func(list []multicastTarget) []*net.Interface {
		out := make([]*net.Interface, 0, len(list))
		for _, t := range list {
			if t.ifi != nil {
				out = append(out, t.ifi)
			}
		}
		return out
	}

	conn, pc, joined, err := OpenMulticastUDP(addr, targetIfaces(targets))
	if err != nil {
		return err
	}
	defer conn.Close()

	joinTargets := func(list []multicastTarget) {
		JoinMulticastInterfaces(pc, addr, joined, targetIfaces(list))
	}

	// Immediately unblock ReadFromUDP when ctx is cancelled.
	stopWatch := context.AfterFunc(ctx, func() {
		_ = conn.SetReadDeadline(time.Now())
	})
	defer stopWatch()

	// Maintain per-interface UDP send sockets so multi-homed hosts (e.g. Wi-Fi +
	// Personal Hotspot or Ethernet + USB tethering) emit beacons out EVERY active
	// LAN/hotspot interface with the matching source IP for that subnet.
	dialTargetSendConn := func(t multicastTarget) *net.UDPConn {
		var localSendAddr *net.UDPAddr
		if t.ip != nil {
			localSendAddr = &net.UDPAddr{IP: t.ip, Port: 0}
		}
		sc, derr := net.DialUDP("udp4", localSendAddr, addr)
		if derr != nil && localSendAddr != nil {
			sc, derr = net.DialUDP("udp4", nil, addr)
		}
		if derr != nil || sc == nil {
			return nil
		}
		if t.ifi != nil {
			_ = ipv4.NewPacketConn(sc).SetMulticastInterface(t.ifi)
		}
		return sc
	}

	var sendMu sync.Mutex
	sendConns := make(map[int]*net.UDPConn, len(targets))
	var fallbackSendConn *net.UDPConn
	defer func() {
		sendMu.Lock()
		for _, sc := range sendConns {
			_ = sc.Close()
		}
		clear(sendConns)
		if fallbackSendConn != nil {
			_ = fallbackSendConn.Close()
			fallbackSendConn = nil
		}
		sendMu.Unlock()
	}()

	explicitTargets := d.hasExplicitMulticastTargets()
	lastRefresh := time.Now()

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

		// Periodically re-check OS interfaces on desktop/CLI so hotspots enabled
		// after Discovery started are joined and announced automatically.
		if !explicitTargets && time.Since(lastRefresh) >= beaconInterval {
			lastRefresh = time.Now()
			fresh := multicastTargetsFromOS()
			if len(fresh) > 0 {
				targets = fresh
				joinTargets(targets)
				activeIdx := make(map[int]struct{}, len(targets))
				for _, t := range targets {
					if t.ifi != nil && t.ifi.Index > 0 {
						activeIdx[t.ifi.Index] = struct{}{}
					}
				}
				for idx, sc := range sendConns {
					if _, ok := activeIdx[idx]; !ok {
						_ = sc.Close()
						delete(sendConns, idx)
					}
				}
			}
		}

		if len(targets) == 0 {
			if fallbackSendConn == nil {
				var localAddr *net.UDPAddr
				if ip := net.ParseIP(strings.TrimSpace(d.self.LANAddr)); ip != nil {
					if v4 := ip.To4(); v4 != nil {
						localAddr = &net.UDPAddr{IP: v4, Port: 0}
					}
				}
				sc, derr := net.DialUDP("udp4", localAddr, addr)
				if derr != nil && localAddr != nil {
					sc, derr = net.DialUDP("udp4", nil, addr)
				}
				if derr == nil {
					fallbackSendConn = sc
				}
			}
			if fallbackSendConn != nil {
				if _, werr := fallbackSendConn.Write(b); werr != nil {
					_ = fallbackSendConn.Close()
					fallbackSendConn = nil
				}
			}
			return
		}

		for _, t := range targets {
			key := 0
			if t.ifi != nil {
				key = t.ifi.Index
			}
			sc := sendConns[key]
			if sc == nil {
				sc = dialTargetSendConn(t)
				if sc != nil {
					sendConns[key] = sc
				}
			}
			if sc != nil {
				if _, werr := sc.Write(b); werr != nil {
					_ = sc.Close()
					delete(sendConns, key)
					if retrySC := dialTargetSendConn(t); retrySC != nil {
						_, _ = retrySC.Write(b)
						sendConns[key] = retrySC
					}
				}
			}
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
