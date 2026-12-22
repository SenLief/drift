package dropengine

import (
	"crypto/rand"
	"encoding/hex"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/drift/drift/internal/drop"
	"github.com/drift/drift/internal/droptransport"
	"github.com/drift/drift/internal/tunnel"
)

// TrustedPeer represents a mutually paired remote device tracked by PairRegistry.
type TrustedPeer struct {
	Name        string
	NodeKey     string
	Addr        string
	LANAddr     string
	TailcatAddr string
	PairToken   string
	DERPNodes   []drop.DERPNode
}

// NewSecret returns a cryptographically random hex-encoded secret of byteLen bytes.
func NewSecret(byteLen int) string {
	b := make([]byte, byteLen)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// PairRegistry manages one-time QR pairing codes and the trusted peer token table
// shared between desktop GUI and mobile Drop hosts.
type PairRegistry struct {
	mu           sync.Mutex
	pairCodes    map[string]time.Time
	trusted      map[string]TrustedPeer
	activeQRCode string
}

// NewPairRegistry creates an empty PairRegistry.
func NewPairRegistry() *PairRegistry {
	return &PairRegistry{
		pairCodes: make(map[string]time.Time),
		trusted:   make(map[string]TrustedPeer),
	}
}

// SetTrusted replaces the active trusted-peer map from the caller's saved peers list.
func (r *PairRegistry) SetTrusted(peers []TrustedPeer) {
	m := make(map[string]TrustedPeer, len(peers))
	for _, p := range peers {
		if tok := strings.TrimSpace(p.PairToken); tok != "" {
			m[tok] = p
		}
	}
	r.mu.Lock()
	r.trusted = m
	r.mu.Unlock()
}

// AddTrusted inserts or updates a single trusted peer by its PairToken.
func (r *PairRegistry) AddTrusted(peer TrustedPeer) {
	tok := strings.TrimSpace(peer.PairToken)
	if tok == "" {
		return
	}
	r.mu.Lock()
	r.trusted[tok] = peer
	r.mu.Unlock()
}

// IssueCode generates a one-time pairing code valid for ttl, prunes expired codes,
// and records it as the active QR code.
func (r *PairRegistry) IssueCode(ttl time.Duration) string {
	code := NewSecret(8)
	now := time.Now()
	r.mu.Lock()
	for c, exp := range r.pairCodes {
		if now.After(exp) {
			delete(r.pairCodes, c)
		}
	}
	r.pairCodes[code] = now.Add(ttl)
	r.activeQRCode = code
	r.mu.Unlock()
	return code
}

// ActiveQRCode returns the most recently issued QR pairing code, if still active.
func (r *PairRegistry) ActiveQRCode() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.activeQRCode
}

// ClearActiveQRCode clears the tracked active QR code (e.g. when closing the QR dialog).
func (r *PairRegistry) ClearActiveQRCode() {
	r.mu.Lock()
	r.activeQRCode = ""
	r.mu.Unlock()
}

func pickPeerLANURL(primary string, extras []string, self droptransport.SelfAnnounce) string {
	cands := make([]string, 0, 1+len(extras))
	cands = append(cands, primary)
	cands = append(cands, extras...)
	return drop.PickBestLANURLForLocal(cands, self.AllLANURLs())
}

// HandlePairRequest validates a one-time pairing code, records the remote peer as trusted,
// invokes onPaired if non-nil, and builds the mutual PairResponse using self.
func (r *PairRegistry) HandlePairRequest(req drop.PairRequest, self droptransport.SelfAnnounce, onPaired func(TrustedPeer)) drop.PairResponse {
	code := strings.TrimSpace(req.PairCode)
	tok := strings.TrimSpace(req.PairToken)
	if code == "" || tok == "" {
		return drop.PairResponse{Accepted: false, Reason: "missing pair_code or pair_token"}
	}
	now := time.Now()
	r.mu.Lock()
	exp, ok := r.pairCodes[code]
	if ok {
		delete(r.pairCodes, code)
		if r.activeQRCode == code {
			r.activeQRCode = ""
		}
	}
	r.mu.Unlock()
	if !ok || now.After(exp) {
		return drop.PairResponse{Accepted: false, Reason: "配对二维码已过期，请刷新二维码重试"}
	}

	lan := pickPeerLANURL(req.PeerLANURL, req.PeerLANURLs, self)
	tc := drop.NormalizeAddr(req.PeerTailcatURL)
	primary := tc
	if primary == "" {
		primary = lan
	}
	if primary == "" {
		return drop.PairResponse{Accepted: false, Reason: "peer provided no reachable address"}
	}
	peerName := strings.TrimSpace(req.PeerName)
	if peerName == "" {
		peerName = primary
	}

	peer := TrustedPeer{
		Name:        peerName,
		NodeKey:     strings.TrimSpace(req.PeerNodeKey),
		Addr:        primary,
		LANAddr:     lan,
		TailcatAddr: tc,
		PairToken:   tok,
		DERPNodes:   tunnel.EnabledDERPNodes(req.DERPNodes),
	}
	r.mu.Lock()
	r.trusted[tok] = peer
	r.mu.Unlock()

	if onPaired != nil {
		onPaired(peer)
	}

	return drop.PairResponse{
		Accepted:   true,
		DeviceName: self.DeviceName,
		NodeKey:    self.NodeKey,
		LANURL:     self.LANURL,
		LANURLs:    append([]string(nil), self.LANURLs...),
		TailcatURL: self.TailcatURL,
		PairToken:  tok,
		DERPNodes:  self.DERPNodes,
	}
}

// HandlePairCheck verifies whether req.PairToken is still trusted, merges any refreshed
// peer name/LAN/Tailcat/DERP metadata, invokes onUpdated when changed, and responds with self.
func (r *PairRegistry) HandlePairCheck(req drop.PairCheckRequest, self droptransport.SelfAnnounce, onUpdated func(TrustedPeer)) drop.PairCheckResponse {
	tok := strings.TrimSpace(req.PairToken)
	r.mu.Lock()
	peer, ok := r.trusted[tok]
	changed := false
	if ok {
		if n := strings.TrimSpace(req.PeerName); n != "" && n != peer.Name {
			peer.Name = n
			changed = true
		}
		if nk := strings.TrimSpace(req.PeerNodeKey); nk != "" && nk != peer.NodeKey {
			peer.NodeKey = nk
			changed = true
		}
		if lan := pickPeerLANURL(req.PeerLANURL, req.PeerLANURLs, self); lan != "" && lan != peer.LANAddr {
			peer.LANAddr = lan
			changed = true
		}
		if tc := drop.NormalizeAddr(req.PeerTailcatURL); tc != "" && tc != peer.TailcatAddr {
			peer.TailcatAddr = tc
			peer.Addr = tc
			changed = true
		}
		if incomingDERP := tunnel.EnabledDERPNodes(req.DERPNodes); len(incomingDERP) > 0 && !slices.Equal(incomingDERP, peer.DERPNodes) {
			peer.DERPNodes = incomingDERP
			changed = true
		}
		if changed {
			r.trusted[tok] = peer
		}
	}
	r.mu.Unlock()

	if !ok {
		return drop.PairCheckResponse{Valid: false, Reason: "unpaired"}
	}
	if changed && onUpdated != nil {
		onUpdated(peer)
	}
	return drop.PairCheckResponse{
		Valid:      true,
		DeviceName: self.DeviceName,
		NodeKey:    self.NodeKey,
		LANURL:     self.LANURL,
		LANURLs:    append([]string(nil), self.LANURLs...),
		TailcatURL: self.TailcatURL,
		DERPNodes:  self.DERPNodes,
	}
}
