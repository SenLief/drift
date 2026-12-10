package drop

import (
	"cmp"
	"context"
	"encoding/json"
	"net"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	DefaultMulticastAddr = "239.255.77.77:53318"
	ProtocolTag          = "drift-drop-v1"
	legacyProtocolTag    = "agsync-drop-v1"
	peerTTL              = 30 * time.Second
	beaconInterval       = 5 * time.Second
)

type PeerInfo struct {
	DeviceName string    `json:"device_name"`
	NodeKey    string    `json:"node_key"`
	LANAddr    string    `json:"lan_addr,omitempty"`
	Port       int       `json:"port"`
	LastSeen   time.Time `json:"last_seen"`
}

type beacon struct {
	Proto      string `json:"proto"`
	Kind       string `json:"kind"`
	DeviceName string `json:"device_name"`
	NodeKey    string `json:"node_key"`
	Port       int    `json:"port"`
}

// LocalLANIPs returns sorted non-loopback IPv4 addresses on active network interfaces.
func LocalLANIPs() []string {
	ifaces, err := net.Interfaces()
	if err != nil {
		return nil
	}
	var ips []string
	for _, ifi := range ifaces {
		if ifi.Flags&net.FlagUp == 0 || ifi.Flags&net.FlagLoopback != 0 {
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
			if v4 == nil || v4.IsLoopback() || v4.IsLinkLocalUnicast() {
				continue
			}
			ips = append(ips, v4.String())
		}
	}
	slices.Sort(ips)
	return slices.Compact(ips)
}

func primaryMulticastInterface() *net.Interface {
	ifaces, err := net.Interfaces()
	if err != nil {
		return nil
	}
	for i := range ifaces {
		ifi := &ifaces[i]
		if ifi.Flags&net.FlagUp == 0 || ifi.Flags&net.FlagMulticast == 0 || ifi.Flags&net.FlagLoopback != 0 {
			continue
		}
		addrs, err := ifi.Addrs()
		if err != nil {
			continue
		}
		for _, a := range addrs {
			if ipNet, ok := a.(*net.IPNet); ok && ipNet.IP != nil {
				if v4 := ipNet.IP.To4(); v4 != nil && !v4.IsLoopback() && !v4.IsLinkLocalUnicast() {
					return ifi
				}
			}
		}
	}
	return nil
}

type Discovery struct {
	mu    sync.RWMutex
	peers map[string]PeerInfo
	self  PeerInfo
	maddr string
}

func NewDiscovery(self PeerInfo, multicastAddr string) *Discovery {
	if strings.TrimSpace(multicastAddr) == "" {
		multicastAddr = DefaultMulticastAddr
	}
	return &Discovery{
		peers: make(map[string]PeerInfo),
		self:  self,
		maddr: multicastAddr,
	}
}

func (d *Discovery) Peers() []PeerInfo {
	d.mu.RLock()
	defer d.mu.RUnlock()
	cutoff := time.Now().Add(-peerTTL)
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
	err := d.Run(scanCtx)
	if err != nil && ctx.Err() == nil && scanCtx.Err() != nil {
		// Normal end of scan window.
		err = nil
	}
	return d.Peers(), err
}

func (d *Discovery) pruneStale() {
	cutoff := time.Now().Add(-peerTTL)
	d.mu.Lock()
	for k, p := range d.peers {
		if !p.LastSeen.After(cutoff) {
			delete(d.peers, k)
		}
	}
	d.mu.Unlock()
}

func (d *Discovery) Run(ctx context.Context) error {
	addr, err := net.ResolveUDPAddr("udp4", d.maddr)
	if err != nil {
		return err
	}
	ifi := primaryMulticastInterface()
	conn, err := net.ListenMulticastUDP("udp4", ifi, addr)
	if err != nil && ifi != nil {
		conn, err = net.ListenMulticastUDP("udp4", nil, addr)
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
	// When self.LANAddr is set (e.g., Wi-Fi IPv4 injected by Android ConnectivityManager
	// where netlink interface enumeration is blocked), bind outbound multicast beacons
	// to that local IP so they exit over Wi-Fi rather than cellular.
	var localSendAddr *net.UDPAddr
	if ip := net.ParseIP(strings.TrimSpace(d.self.LANAddr)); ip != nil {
		if v4 := ip.To4(); v4 != nil {
			localSendAddr = &net.UDPAddr{IP: v4, Port: 0}
		}
	}
	sendConn, err := net.DialUDP("udp4", localSendAddr, addr)
	if err != nil && localSendAddr != nil {
		sendConn, _ = net.DialUDP("udp4", nil, addr)
	}
	if sendConn != nil {
		defer sendConn.Close()
	}
	var sendMu sync.Mutex
	sendBeacon := func(kind string) {
		b, err := json.Marshal(beacon{
			Proto:      ProtocolTag,
			Kind:       kind,
			DeviceName: d.self.DeviceName,
			NodeKey:    d.self.NodeKey,
			Port:       d.self.Port,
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
		if sc, err := net.DialUDP("udp4", localSendAddr, addr); err == nil {
			_, _ = sc.Write(b)
			_ = sc.Close()
			return
		}
		if sc, err := net.DialUDP("udp4", nil, addr); err == nil {
			_, _ = sc.Write(b)
			_ = sc.Close()
		}
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		sendBeacon("probe")
		sendBeacon("announce")
		tk := time.NewTicker(beaconInterval)
		defer tk.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tk.C:
				d.pruneStale()
				sendBeacon("announce")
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
		if err := json.Unmarshal(buf[:n], &msg); err != nil || (msg.Proto != ProtocolTag && msg.Proto != legacyProtocolTag) {
			continue
		}
		if msg.NodeKey == "" || msg.Port <= 0 || msg.Port > 65535 {
			continue
		}
		if d.self.NodeKey != "" && msg.NodeKey == d.self.NodeKey {
			continue
		}
		if msg.Kind == "probe" {
			sendBeacon("announce")
		}
		d.mu.Lock()
		d.peers[msg.NodeKey] = PeerInfo{
			DeviceName: msg.DeviceName,
			NodeKey:    msg.NodeKey,
			LANAddr:    src.IP.String(),
			Port:       msg.Port,
			LastSeen:   time.Now(),
		}
		d.mu.Unlock()
	}
}
