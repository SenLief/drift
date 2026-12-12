package tunnel

import (
	"bufio"
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/drift/drift/internal/drop"
	"github.com/tailscale/tailcat"
	"tailscale.com/derp"
	"tailscale.com/tailcfg"
	"tailscale.com/types/key"
	"tailscale.com/types/logger"
)

// CustomDERPNode aliases drop.DERPNode so config, pairing, tunnel, and mobile
// layers share one schema without circular imports.
type CustomDERPNode = drop.DERPNode

// CustomDERPConfig describes how a Drift receiver selects its DERP relay.
type CustomDERPConfig struct {
	Enabled          bool             `yaml:"enabled,omitempty" json:"enabled,omitempty"`
	FallbackToPublic bool             `yaml:"fallback_to_public,omitempty" json:"fallback_to_public,omitempty"`
	Nodes            []CustomDERPNode `yaml:"nodes,omitempty" json:"nodes,omitempty"`
	LegacyMapJSON    string           `yaml:"-" json:"legacy_map_json,omitempty"`
}

// DERPProbeResult reports reachability and latency for a single custom DERP node.
type DERPProbeResult struct {
	Name      string `json:"name,omitempty"`
	Host      string `json:"host"`
	DERPPort  int    `json:"derp_port"`
	OK        bool   `json:"ok"`
	LatencyMs int64  `json:"latency_ms,omitempty"`
	Error     string `json:"error,omitempty"`
}

// SelectedDERP is returned by SelectBestDERPRegion.
type SelectedDERP struct {
	Region           *tailcfg.DERPRegion
	Label            string // human-readable summary for UI/logs
	FellBackToPublic bool
	Warning          string
}

// NormalizeDERPNode trims whitespace, fills sensible defaults, and rejects empty hosts.
func NormalizeDERPNode(n CustomDERPNode) (CustomDERPNode, bool) {
	n.Name = strings.TrimSpace(n.Name)
	host := strings.TrimSpace(n.Host)
	host = strings.TrimPrefix(host, "https://")
	host = strings.TrimPrefix(host, "http://")
	host = strings.TrimPrefix(host, "derp://")
	if idx := strings.IndexByte(host, '/'); idx >= 0 {
		host = host[:idx]
	}
	if h, pStr, err := net.SplitHostPort(host); err == nil && h != "" {
		host = h
		if n.DERPPort == 0 {
			if p, perr := strconv.Atoi(pStr); perr == nil && p > 0 && p <= 65535 {
				n.DERPPort = p
			}
		}
	}
	n.Host = strings.TrimSpace(host)
	n.IPv4 = strings.TrimSpace(n.IPv4)
	if n.Host == "" {
		return CustomDERPNode{}, false
	}
	if n.DERPPort <= 0 || n.DERPPort > 65535 {
		n.DERPPort = 443
	}
	if n.STUNPort == 0 {
		n.STUNPort = 3478
	}
	return n, true
}

// DERPNodeKey returns the canonical deduplication key ("host:port") for a DERP node.
func DERPNodeKey(n CustomDERPNode) string {
	norm, ok := NormalizeDERPNode(n)
	if !ok {
		return strings.ToLower(strings.TrimSpace(n.Host))
	}
	return fmt.Sprintf("%s:%d", strings.ToLower(norm.Host), norm.DERPPort)
}

// EnabledDERPNodes returns normalized, deduplicated enabled custom DERP nodes.
func EnabledDERPNodes(nodes []CustomDERPNode) []CustomDERPNode {
	seen := make(map[string]struct{}, len(nodes))
	out := make([]CustomDERPNode, 0, len(nodes))
	for _, raw := range nodes {
		if raw.Disabled {
			continue
		}
		n, ok := NormalizeDERPNode(raw)
		if !ok {
			continue
		}
		key := DERPNodeKey(n)
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, n)
	}
	return out
}

// NodeToDERPRegion builds a compact tailcfg.DERPRegion for one custom DERP node,
// stripping redundant metadata so encoded tc... addresses stay as short as possible.
func NodeToDERPRegion(raw CustomDERPNode, regionID int) (*tailcfg.DERPRegion, error) {
	n, ok := NormalizeDERPNode(raw)
	if !ok {
		return nil, fmt.Errorf("custom DERP node has empty host")
	}
	if regionID <= 0 {
		regionID = 900
	}
	rid := tailcfg.DERPRegionID(regionID)
	node := &tailcfg.DERPNode{
		Name:             fmt.Sprintf("%da", regionID),
		RegionID:         rid,
		HostName:         n.Host,
		IPv4:             n.IPv4,
		InsecureForTests: n.InsecureForTests,
	}
	if n.DERPPort != 443 {
		node.DERPPort = n.DERPPort
	}
	if n.STUNPort != 3478 {
		node.STUNPort = n.STUNPort
	}
	return &tailcfg.DERPRegion{
		RegionID: rid,
		Nodes:    []*tailcfg.DERPNode{node},
	}, nil
}

// CompactDERPRegion clears optional cosmetic fields on a DERPRegion so tc...
// addresses remain compact while keeping all routing fields intact.
func CompactDERPRegion(r *tailcfg.DERPRegion) *tailcfg.DERPRegion {
	if r == nil {
		return nil
	}
	cp := *r
	cp.RegionCode = ""
	cp.RegionName = ""
	if len(r.Nodes) > 0 {
		cp.Nodes = make([]*tailcfg.DERPNode, len(r.Nodes))
		for i, n := range r.Nodes {
			if n == nil {
				continue
			}
			nc := *n
			if nc.DERPPort == 443 {
				nc.DERPPort = 0
			}
			if nc.STUNPort == 3478 {
				nc.STUNPort = 0
			}
			cp.Nodes[i] = &nc
		}
	}
	return &cp
}

// ProbeDERPNode tests real DERP relay reachability for a custom DERP node:
// TCP + TLS + HTTP "Upgrade: derp" + DERP server key/client info handshake + Ping/Pong.
// This catches reverse-proxy misconfigurations (e.g. HAProxy HTTP mode blocking Upgrade: derp)
// and servers with client verification enabled (--verify-clients / verify_client_endpoint),
// which plain GET /derp/probe would falsely report as healthy.
func ProbeDERPNode(ctx context.Context, raw CustomDERPNode) DERPProbeResult {
	n, ok := NormalizeDERPNode(raw)
	if !ok {
		return DERPProbeResult{Host: raw.Host, Error: "主机地址为空"}
	}
	res := DERPProbeResult{
		Name:     n.Name,
		Host:     n.Host,
		DERPPort: n.DERPPort,
	}
	dialHost := n.Host
	if n.IPv4 != "" {
		dialHost = n.IPv4
	}
	addr := net.JoinHostPort(dialHost, strconv.Itoa(n.DERPPort))
	probeCtx, cancel := context.WithTimeout(ctx, 3500*time.Millisecond)
	defer cancel()

	dialer := &net.Dialer{Timeout: 2500 * time.Millisecond}
	rawConn, err := dialer.DialContext(probeCtx, "tcp", addr)
	if err != nil {
		res.Error = fmt.Sprintf("TCP 连接失败: %v", err)
		return res
	}
	defer rawConn.Close()
	if dl, hasDL := probeCtx.Deadline(); hasDL {
		_ = rawConn.SetDeadline(dl)
	}

	tlsConn := tls.Client(rawConn, &tls.Config{
		ServerName:         n.Host,
		InsecureSkipVerify: n.InsecureForTests, //nolint:gosec // explicit opt-in for self-signed DERP
	})
	if err := tlsConn.HandshakeContext(probeCtx); err != nil {
		res.Error = fmt.Sprintf("TLS 握手失败: %v", err)
		return res
	}

	brw := bufio.NewReadWriter(bufio.NewReader(tlsConn), bufio.NewWriter(tlsConn))
	reqStr := fmt.Sprintf("GET /derp HTTP/1.1\r\nHost: %s\r\nConnection: Upgrade\r\nUpgrade: derp\r\n\r\n", n.Host)
	if _, err := brw.WriteString(reqStr); err != nil {
		res.Error = fmt.Sprintf("发送 Upgrade 请求失败: %v", err)
		return res
	}
	if err := brw.Flush(); err != nil {
		res.Error = fmt.Sprintf("发送 Upgrade 请求失败: %v", err)
		return res
	}

	resp, err := http.ReadResponse(brw.Reader, &http.Request{Method: http.MethodGet})
	if err != nil {
		res.Error = fmt.Sprintf("读取 DERP 响应失败: %v", err)
		return res
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		_ = resp.Body.Close()
		res.Error = fmt.Sprintf("HTTP %d（非 101 Upgrade: derp，请确认 HAProxy/反代为 TCP 透传模式）", resp.StatusCode)
		return res
	}

	dc, err := derp.NewClient(key.NewNode(), tlsConn, brw, logger.Discard)
	if err != nil {
		res.Error = fmt.Sprintf("DERP 握手失败（请确认未开启客户端鉴权 verify-clients）: %v", err)
		return res
	}

	// Measure real DERP relay RTT via Ping/Pong (also verifies server did not drop
	// unverified clients immediately after SendClientInfo).
	pingData := [8]byte{'d', 'r', 'i', 'f', 't', 'p', 'n', 'g'}
	start := time.Now()
	if err := dc.SendPing(pingData); err != nil {
		res.Error = fmt.Sprintf("DERP Ping 失败（可能开启了客户端鉴权）: %v", err)
		return res
	}
	for {
		msg, rerr := dc.Recv()
		if rerr != nil {
			res.Error = fmt.Sprintf("DERP 通道被关闭（请确认服务端未开启 verify-clients）: %v", rerr)
			return res
		}
		if pong, ok := msg.(derp.PongMessage); ok && pong == derp.PongMessage(pingData) {
			break
		}
	}
	lat := time.Since(start)
	res.OK = true
	res.LatencyMs = max(lat.Milliseconds(), 1)
	return res
}

// ProbeDERPNodes probes all provided custom DERP nodes concurrently, preserving input order.
func ProbeDERPNodes(ctx context.Context, nodes []CustomDERPNode) []DERPProbeResult {
	results := make([]DERPProbeResult, len(nodes))
	var wg sync.WaitGroup
	for i, n := range nodes {
		wg.Add(1)
		go func(idx int, node CustomDERPNode) {
			defer wg.Done()
			results[idx] = ProbeDERPNode(ctx, node)
		}(i, n)
	}
	wg.Wait()
	return results
}

// SelectBestDERPRegion resolves the optimal DERP region for a receiver according to cfg:
//   - If !cfg.Enabled: returns nil region (official public Tailscale DERP).
//   - If enabled with >=1 custom nodes: probes concurrently and picks the lowest-latency healthy node.
//   - If all custom nodes fail and cfg.FallbackToPublic is true: falls back to public DERP with warning.
//   - If enabled with no custom nodes but LegacyMapJSON is set: parses LegacyMapJSON.
func SelectBestDERPRegion(ctx context.Context, cfg CustomDERPConfig) (SelectedDERP, error) {
	if !cfg.Enabled {
		return SelectedDERP{Label: "官方公用 DERP"}, nil
	}
	nodes := EnabledDERPNodes(cfg.Nodes)
	if len(nodes) == 0 {
		if strings.TrimSpace(cfg.LegacyMapJSON) != "" {
			r, err := ParseDERPRegion(cfg.LegacyMapJSON)
			if err != nil {
				return SelectedDERP{}, err
			}
			r = CompactDERPRegion(r)
			label := "自建 DERP (JSON)"
			if r != nil && len(r.Nodes) > 0 && r.Nodes[0] != nil {
				label = fmt.Sprintf("自建 DERP (%s)", r.Nodes[0].HostName)
			}
			return SelectedDERP{Region: r, Label: label}, nil
		}
		if cfg.FallbackToPublic {
			return SelectedDERP{
				Label:            "官方公用 DERP（无可用自建节点）",
				FellBackToPublic: true,
				Warning:          "已启用自建 DERP 但未配置可用节点，已自动回退至官方公用 DERP",
			}, nil
		}
		return SelectedDERP{}, fmt.Errorf("已启用自建 DERP，但未配置任何启用的节点")
	}

	results := ProbeDERPNodes(ctx, nodes)
	type cand struct {
		idx     int
		node    CustomDERPNode
		latency int64
	}
	var healthy []cand
	for i, r := range results {
		if r.OK {
			healthy = append(healthy, cand{idx: i, node: nodes[i], latency: r.LatencyMs})
		}
	}
	if len(healthy) > 0 {
		sort.SliceStable(healthy, func(i, j int) bool {
			return healthy[i].latency < healthy[j].latency
		})
		best := healthy[0]
		reg, err := NodeToDERPRegion(best.node, 900+best.idx)
		if err != nil {
			return SelectedDERP{}, err
		}
		name := best.node.Name
		if name == "" {
			name = best.node.Host
		}
		return SelectedDERP{
			Region: reg,
			Label:  fmt.Sprintf("%s (%s:%d, %dms)", name, best.node.Host, best.node.DERPPort, best.latency),
		}, nil
	}

	if cfg.FallbackToPublic {
		return SelectedDERP{
			Label:            "官方公用 DERP（自建不可达已回退）",
			FellBackToPublic: true,
			Warning:          fmt.Sprintf("全部 %d 台自建 DERP 探测超时，已自动回退至官方公用 DERP", len(nodes)),
		}, nil
	}

	// No fallback enabled: still start on the first configured node so Tailcat can retry
	// when the network recovers, while surfacing a warning.
	reg, err := NodeToDERPRegion(nodes[0], 900)
	if err != nil {
		return SelectedDERP{}, err
	}
	name := nodes[0].Name
	if name == "" {
		name = nodes[0].Host
	}
	return SelectedDERP{
		Region:  reg,
		Label:   fmt.Sprintf("%s (%s:%d, 探测超时)", name, nodes[0].Host, nodes[0].DERPPort),
		Warning: fmt.Sprintf("自建 DERP 探测均超时，仍尝试使用首选节点 %s:%d", nodes[0].Host, nodes[0].DERPPort),
	}, nil
}

// RewriteTailcatAddrRegion replaces the embedded DERP region of an existing tc...
// address while preserving ServerPublic, ServerDiscoPublic, PresharedKey, and Hybrid.
func RewriteTailcatAddrRegion(tcAddr string, region *tailcfg.DERPRegion) (string, error) {
	if region == nil || len(region.Nodes) == 0 {
		return "", fmt.Errorf("replacement DERP region is empty")
	}
	raw := strings.TrimSpace(tcAddr)
	hadScheme := strings.HasPrefix(raw, "tailcat://")
	bare := strings.TrimPrefix(raw, "tailcat://")
	ci, err := tailcat.ParseAddr(tailcat.Addr(bare))
	if err != nil {
		return "", fmt.Errorf("parse tailcat addr: %w", err)
	}
	ci.RegionID = 0
	ci.Region = []*tailcfg.DERPRegion{CompactDERPRegion(region)}
	rewritten := string(ci.Addr())
	if hadScheme {
		return "tailcat://" + rewritten, nil
	}
	return rewritten, nil
}

// BuildBackupTailcatAddrs synthesizes deduplicated failover tailcat://tc... addresses
// for a peer by swapping its embedded DERP region with each backup custom DERP node.
// Any node whose host:port already matches primaryTC's current DERP node is skipped.
func BuildBackupTailcatAddrs(primaryTC string, backupNodes []CustomDERPNode) []string {
	primaryNorm := drop.NormalizeAddr(primaryTC)
	bare, ok := strings.CutPrefix(primaryNorm, "tailcat://")
	if !ok || bare == "" {
		return nil
	}
	ci, err := tailcat.ParseAddr(tailcat.Addr(bare))
	if err != nil {
		return nil
	}
	existingHosts := map[string]struct{}{}
	for _, r := range ci.Region {
		if r == nil {
			continue
		}
		for _, n := range r.Nodes {
			if n == nil || n.HostName == "" {
				continue
			}
			p := n.DERPPort
			if p == 0 {
				p = 443
			}
			existingHosts[fmt.Sprintf("%s:%d", strings.ToLower(n.HostName), p)] = struct{}{}
		}
	}

	nodes := EnabledDERPNodes(backupNodes)
	out := make([]string, 0, len(nodes))
	for idx, node := range nodes {
		key := DERPNodeKey(node)
		if _, dup := existingHosts[key]; dup {
			continue
		}
		existingHosts[key] = struct{}{}
		reg, err := NodeToDERPRegion(node, 900+idx)
		if err != nil {
			continue
		}
		rewritten, err := RewriteTailcatAddrRegion(primaryNorm, reg)
		if err != nil {
			continue
		}
		out = append(out, rewritten)
	}
	return out
}
