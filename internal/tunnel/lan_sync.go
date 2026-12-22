package tunnel

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/drift/drift/internal/drop"
	"github.com/tailscale/tailcat"
	"golang.org/x/net/ipv4"
	"tailscale.com/types/key"
)

const (
	// DefaultLANSyncPort is the default TCP port for authenticated LAN direct
	// Sync (SFTP + SyncRPC multiplexed over a single 1-RTT mutually-authenticated port).
	DefaultLANSyncPort = 7778

	// LANSyncProbePort is a virtual service port used to verify LAN reachability
	// and cryptographic NAS identity without launching SFTP or SyncRPC.
	LANSyncProbePort uint16 = 0

	lanSyncMagic      = "DRIFTLN1"
	lanSyncProtoTag   = "drift-sync-v1"
	lanSyncMaxPubLen  = 128
	lanSyncMaxBoxLen  = 4096
	lanSyncNonceBytes = 16
)

var (
	// ErrLANSyncAuthFailed indicates that the LAN peer failed mutual cryptographic authentication.
	ErrLANSyncAuthFailed = errors.New("lan sync authentication failed")
	// ErrLANSyncDenied indicates the server rejected the client (e.g. not in allow_peers or bad PSK).
	ErrLANSyncDenied = errors.New("lan sync access denied")
)

// NormalizeLANSyncAddr trims whitespace, strips optional tcp:// or http(s):// prefix,
// and appends DefaultLANSyncPort when no explicit port is provided.
func NormalizeLANSyncAddr(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	for _, pfx := range []string{"tcp://", "http://", "https://"} {
		s = strings.TrimPrefix(s, pfx)
	}
	s = strings.TrimSuffix(s, "/")
	if s == "" {
		return ""
	}
	if _, _, err := net.SplitHostPort(s); err == nil {
		return s
	}
	return net.JoinHostPort(s, strconv.Itoa(DefaultLANSyncPort))
}

// ParseTailcatServerIdentity extracts the NAS ServerPublic key and PresharedKey
// embedded in a tc... / tailcat://tc... address.
func ParseTailcatServerIdentity(remotePeer string) (key.NodePublic, tailcat.PresharedKey, error) {
	bare := strings.TrimPrefix(strings.TrimSpace(remotePeer), "tailcat://")
	if bare == "" {
		return key.NodePublic{}, tailcat.PresharedKey{}, errors.New("empty remote tailcat address")
	}
	ci, err := tailcat.ParseAddr(tailcat.Addr(bare))
	if err != nil {
		return key.NodePublic{}, tailcat.PresharedKey{}, fmt.Errorf("parse remote tailcat addr: %w", err)
	}
	pubText, err := ci.ServerPublic.MarshalText()
	if err != nil {
		return key.NodePublic{}, tailcat.PresharedKey{}, fmt.Errorf("marshal server public key: %w", err)
	}
	var pub key.NodePublic
	if err := pub.UnmarshalText(pubText); err != nil {
		return key.NodePublic{}, tailcat.PresharedKey{}, fmt.Errorf("parse server public key: %w", err)
	}
	return pub, ci.PresharedKey, nil
}

// LANSyncServer exposes authenticated LAN direct SFTP & SyncRPC on a single TCP port
// alongside optional UDP multicast discovery (drift-sync-v1).
type LANSyncServer struct {
	ln       net.Listener
	port     int
	addr     string
	priv     key.NodePrivate
	pub      key.NodePublic
	pskText  []byte
	allow    func(key.NodePublic) bool
	handlers map[uint16]func(net.Conn)

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// Addr returns the best reachable LAN host:port string for display/logging.
func (s *LANSyncServer) Addr() string {
	if s == nil {
		return ""
	}
	return s.addr
}

// Port returns the bound TCP port.
func (s *LANSyncServer) Port() int {
	if s == nil {
		return 0
	}
	return s.port
}

// Close stops accepting new LAN sync connections and shuts down the announcer.
func (s *LANSyncServer) Close() error {
	if s == nil {
		return nil
	}
	if s.cancel != nil {
		s.cancel()
	}
	var err error
	if s.ln != nil {
		err = s.ln.Close()
	}
	s.wg.Wait()
	return err
}

// LANSyncServerOptions configures a standalone authenticated LAN Sync server.
type LANSyncServerOptions struct {
	Port          int
	MulticastAddr string
	PrivateKey    key.NodePrivate
	PresharedKey  tailcat.PresharedKey
	AllowClient   func(key.NodePublic) bool
	Handlers      map[uint16]func(net.Conn)
}

// StartLANSyncServer starts a standalone authenticated LAN Sync TCP server.
func StartLANSyncServer(ctx context.Context, opts LANSyncServerOptions) (*LANSyncServer, error) {
	return startLANSyncServer(ctx, opts.Port, opts.MulticastAddr, opts.PrivateKey, opts.PresharedKey, opts.AllowClient, opts.Handlers)
}

func startLANSyncServer(
	parentCtx context.Context,
	port int,
	multicastAddr string,
	priv key.NodePrivate,
	psk tailcat.PresharedKey,
	allow func(key.NodePublic) bool,
	handlers map[uint16]func(net.Conn),
) (*LANSyncServer, error) {
	if port < 0 {
		return nil, nil
	}
	listenAddr := fmt.Sprintf(":%d", port)
	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return nil, err
	}
	boundPort := port
	if ta, ok := ln.Addr().(*net.TCPAddr); ok && ta.Port > 0 {
		boundPort = ta.Port
	}
	host := "127.0.0.1"
	if ips := drop.LocalLANIPs(); len(ips) > 0 {
		host = ips[0]
	}
	pskText, err := psk.MarshalText()
	if err != nil {
		_ = ln.Close()
		return nil, err
	}

	ctx, cancel := context.WithCancel(parentCtx)
	srv := &LANSyncServer{
		ln:       ln,
		port:     boundPort,
		addr:     net.JoinHostPort(host, strconv.Itoa(boundPort)),
		priv:     priv,
		pub:      priv.Public(),
		pskText:  pskText,
		allow:    allow,
		handlers: handlers,
		cancel:   cancel,
	}

	srv.wg.Add(1)
	go srv.acceptLoop(ctx)

	if strings.TrimSpace(multicastAddr) != "" {
		srv.wg.Add(1)
		go func() {
			defer srv.wg.Done()
			_ = runLANSyncAnnouncer(ctx, srv.pub, boundPort, multicastAddr)
		}()
	}

	return srv, nil
}

func (s *LANSyncServer) acceptLoop(ctx context.Context) {
	defer s.wg.Done()
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		go s.handleConn(conn)
	}
}

func writeLANSyncDeny(conn net.Conn) {
	_, _ = conn.Write([]byte{0, 0, 0})
}

func (s *LANSyncServer) handleConn(conn net.Conn) {
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	var header [12]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		_ = conn.Close()
		return
	}
	if string(header[:8]) != lanSyncMagic {
		_ = conn.Close()
		return
	}
	servicePort := binary.BigEndian.Uint16(header[8:10])
	pubLen := int(binary.BigEndian.Uint16(header[10:12]))
	if pubLen <= 0 || pubLen > lanSyncMaxPubLen {
		_ = conn.Close()
		return
	}

	pubBuf := make([]byte, pubLen)
	if _, err := io.ReadFull(conn, pubBuf); err != nil {
		_ = conn.Close()
		return
	}
	var clientPub key.NodePublic
	if err := clientPub.UnmarshalText(pubBuf); err != nil {
		writeLANSyncDeny(conn)
		_ = conn.Close()
		return
	}
	if s.allow != nil && !s.allow(clientPub) {
		writeLANSyncDeny(conn)
		_ = conn.Close()
		return
	}

	var boxLenBuf [2]byte
	if _, err := io.ReadFull(conn, boxLenBuf[:]); err != nil {
		_ = conn.Close()
		return
	}
	boxLen := int(binary.BigEndian.Uint16(boxLenBuf[:]))
	if boxLen <= 0 || boxLen > lanSyncMaxBoxLen {
		writeLANSyncDeny(conn)
		_ = conn.Close()
		return
	}
	sealed := make([]byte, boxLen)
	if _, err := io.ReadFull(conn, sealed); err != nil {
		_ = conn.Close()
		return
	}

	plain, ok := s.priv.OpenFrom(clientPub, sealed)
	if !ok || len(plain) < lanSyncNonceBytes+2 {
		writeLANSyncDeny(conn)
		_ = conn.Close()
		return
	}
	nonce := plain[:lanSyncNonceBytes]
	innerPort := binary.BigEndian.Uint16(plain[lanSyncNonceBytes : lanSyncNonceBytes+2])
	clientPSK := plain[lanSyncNonceBytes+2:]
	if innerPort != servicePort || subtle.ConstantTimeCompare(clientPSK, s.pskText) != 1 {
		writeLANSyncDeny(conn)
		_ = conn.Close()
		return
	}

	var handler func(net.Conn)
	if servicePort != LANSyncProbePort {
		handler = s.handlers[servicePort]
		if handler == nil {
			writeLANSyncDeny(conn)
			_ = conn.Close()
			return
		}
	}

	ackPlain := make([]byte, 0, 3+lanSyncNonceBytes+2)
	ackPlain = append(ackPlain, 'O', 'K', ':')
	ackPlain = append(ackPlain, nonce...)
	ackPlain = binary.BigEndian.AppendUint16(ackPlain, servicePort)
	ackBox := s.priv.SealTo(clientPub, ackPlain)

	resp := make([]byte, 3+len(ackBox))
	resp[0] = 1
	binary.BigEndian.PutUint16(resp[1:3], uint16(len(ackBox)))
	copy(resp[3:], ackBox)
	if _, err := conn.Write(resp); err != nil {
		_ = conn.Close()
		return
	}

	_ = conn.SetDeadline(time.Time{})
	if servicePort == LANSyncProbePort {
		_ = conn.Close()
		return
	}
	handler(conn)
}

type cachedServerIdentity struct {
	pub     key.NodePublic
	psk     tailcat.PresharedKey
	pskText []byte
}

type cachedClientKey struct {
	modTime time.Time
	size    int64
	priv    key.NodePrivate
	pubText []byte
}

var (
	lanServerIDCacheMu sync.RWMutex
	lanServerIDCache   = map[string]cachedServerIdentity{}

	lanClientKeyCacheMu sync.RWMutex
	lanClientKeyCache   = map[string]cachedClientKey{}
)

func loadCachedServerIdentity(remotePeer string) (cachedServerIdentity, error) {
	norm := strings.TrimSpace(remotePeer)
	lanServerIDCacheMu.RLock()
	if c, ok := lanServerIDCache[norm]; ok {
		lanServerIDCacheMu.RUnlock()
		return c, nil
	}
	lanServerIDCacheMu.RUnlock()

	pub, psk, err := ParseTailcatServerIdentity(norm)
	if err != nil {
		return cachedServerIdentity{}, err
	}
	pskText, err := psk.MarshalText()
	if err != nil {
		return cachedServerIdentity{}, err
	}
	entry := cachedServerIdentity{pub: pub, psk: psk, pskText: pskText}
	lanServerIDCacheMu.Lock()
	if len(lanServerIDCache) > 64 {
		clear(lanServerIDCache)
	}
	lanServerIDCache[norm] = entry
	lanServerIDCacheMu.Unlock()
	return entry, nil
}

func loadCachedClientKey(keyFile string) (key.NodePrivate, []byte, error) {
	if fi, err := os.Stat(keyFile); err == nil {
		lanClientKeyCacheMu.RLock()
		if c, ok := lanClientKeyCache[keyFile]; ok && c.size == fi.Size() && c.modTime.Equal(fi.ModTime()) {
			lanClientKeyCacheMu.RUnlock()
			return c.priv, c.pubText, nil
		}
		lanClientKeyCacheMu.RUnlock()
	}

	pk, err := LoadOrCreateKey(keyFile)
	if err != nil {
		return key.NodePrivate{}, nil, err
	}
	pubText, err := pk.NodeKey.Public().MarshalText()
	if err != nil {
		return key.NodePrivate{}, nil, err
	}
	if fi, err := os.Stat(keyFile); err == nil {
		lanClientKeyCacheMu.Lock()
		if len(lanClientKeyCache) > 32 {
			clear(lanClientKeyCache)
		}
		lanClientKeyCache[keyFile] = cachedClientKey{
			modTime: fi.ModTime(),
			size:    fi.Size(),
			priv:    pk.NodeKey,
			pubText: pubText,
		}
		lanClientKeyCacheMu.Unlock()
	}
	return pk.NodeKey, pubText, nil
}

// DialLANSync opens a direct TCP connection to a Drift NAS over LAN and performs
// 1-RTT mutual cryptographic authentication using the client's NodePrivate key and
// the server's NodePublic + PresharedKey parsed from remoteTailcatAddr.
func DialLANSync(ctx context.Context, keyFile, remoteTailcatAddr, lanHostPort string, servicePort uint16) (net.Conn, time.Duration, error) {
	lanHostPort = NormalizeLANSyncAddr(lanHostPort)
	if lanHostPort == "" {
		return nil, 0, errors.New("empty lan sync address")
	}
	srvID, err := loadCachedServerIdentity(remoteTailcatAddr)
	if err != nil {
		return nil, 0, err
	}
	clientPriv, pubText, err := loadCachedClientKey(keyFile)
	if err != nil {
		return nil, 0, err
	}

	var nonce [lanSyncNonceBytes]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, 0, err
	}

	plain := make([]byte, 0, lanSyncNonceBytes+2+len(srvID.pskText))
	plain = append(plain, nonce[:]...)
	plain = binary.BigEndian.AppendUint16(plain, servicePort)
	plain = append(plain, srvID.pskText...)
	sealed := clientPriv.SealTo(srvID.pub, plain)

	start := time.Now()
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp", lanHostPort)
	if err != nil {
		return nil, 0, err
	}
	deadline := time.Now().Add(5 * time.Second)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	_ = conn.SetDeadline(deadline)

	req := make([]byte, 0, 12+len(pubText)+2+len(sealed))
	req = append(req, lanSyncMagic...)
	req = binary.BigEndian.AppendUint16(req, servicePort)
	req = binary.BigEndian.AppendUint16(req, uint16(len(pubText)))
	req = append(req, pubText...)
	req = binary.BigEndian.AppendUint16(req, uint16(len(sealed)))
	req = append(req, sealed...)

	if _, err := conn.Write(req); err != nil {
		_ = conn.Close()
		return nil, 0, err
	}

	var respHdr [3]byte
	if _, err := io.ReadFull(conn, respHdr[:]); err != nil {
		_ = conn.Close()
		return nil, 0, fmt.Errorf("%w: %v", ErrLANSyncAuthFailed, err)
	}
	if respHdr[0] != 1 {
		_ = conn.Close()
		return nil, 0, ErrLANSyncDenied
	}
	ackLen := int(binary.BigEndian.Uint16(respHdr[1:3]))
	if ackLen <= 0 || ackLen > lanSyncMaxBoxLen {
		_ = conn.Close()
		return nil, 0, ErrLANSyncAuthFailed
	}
	ackBox := make([]byte, ackLen)
	if _, err := io.ReadFull(conn, ackBox); err != nil {
		_ = conn.Close()
		return nil, 0, fmt.Errorf("%w: %v", ErrLANSyncAuthFailed, err)
	}

	ackPlain, ok := clientPriv.OpenFrom(srvID.pub, ackBox)
	expectedAck := make([]byte, 0, 3+lanSyncNonceBytes+2)
	expectedAck = append(expectedAck, 'O', 'K', ':')
	expectedAck = append(expectedAck, nonce[:]...)
	expectedAck = binary.BigEndian.AppendUint16(expectedAck, servicePort)
	if !ok || !bytes.Equal(ackPlain, expectedAck) {
		_ = conn.Close()
		return nil, 0, ErrLANSyncAuthFailed
	}

	_ = conn.SetDeadline(time.Time{})
	return conn, time.Since(start), nil
}

// ProbeLANSync verifies LAN reachability and mutual cryptographic identity of the NAS.
func ProbeLANSync(ctx context.Context, keyFile, remoteTailcatAddr, lanHostPort string) (time.Duration, error) {
	conn, rtt, err := DialLANSync(ctx, keyFile, remoteTailcatAddr, lanHostPort, LANSyncProbePort)
	if err != nil {
		return 0, err
	}
	_ = conn.Close()
	return rtt, nil
}

type lanSyncBeacon struct {
	Proto   string `json:"proto"`
	Kind    string `json:"kind"` // "announce" or "probe"
	NodeKey string `json:"node_key"`
	Port    int    `json:"port"`
}

type lanSyncMulticast struct {
	conn   *net.UDPConn
	pc     *ipv4.PacketConn
	gaddr  *net.UDPAddr
	mu     sync.Mutex
	joined map[int]struct{}
	ifaces []*net.Interface
}

func openLANSyncMulticast(multicastAddr string) (*lanSyncMulticast, error) {
	if strings.TrimSpace(multicastAddr) == "" {
		multicastAddr = drop.DefaultMulticastAddr
	}
	gaddr, err := net.ResolveUDPAddr("udp4", multicastAddr)
	if err != nil {
		return nil, err
	}
	ifaces := drop.MulticastInterfaces()
	conn, pc, joined, err := drop.OpenMulticastUDP(gaddr, ifaces)
	if err != nil {
		return nil, err
	}
	_ = pc.SetMulticastLoopback(true)
	return &lanSyncMulticast{
		conn:   conn,
		pc:     pc,
		gaddr:  gaddr,
		joined: joined,
		ifaces: ifaces,
	}, nil
}

func (m *lanSyncMulticast) sendAll(payload []byte, refreshIfaces bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if refreshIfaces {
		if fresh := drop.MulticastInterfaces(); len(fresh) > 0 {
			m.ifaces = fresh
			drop.JoinMulticastInterfaces(m.pc, m.gaddr, m.joined, fresh)
		}
	}
	if len(m.ifaces) == 0 {
		_, _ = m.conn.WriteToUDP(payload, m.gaddr)
		return
	}
	for _, ifi := range m.ifaces {
		if ifi != nil {
			_ = m.pc.SetMulticastInterface(ifi)
		}
		_, _ = m.conn.WriteToUDP(payload, m.gaddr)
	}
}

func (m *lanSyncMulticast) close() {
	_ = m.conn.Close()
}

func runLANSyncAnnouncer(ctx context.Context, serverPub key.NodePublic, port int, multicastAddr string) error {
	mc, err := openLANSyncMulticast(multicastAddr)
	if err != nil {
		return err
	}
	defer mc.close()

	selfKey := serverPub.String()
	sendAnnounce := func(refresh bool) {
		payload, err := json.Marshal(lanSyncBeacon{
			Proto:   lanSyncProtoTag,
			Kind:    "announce",
			NodeKey: selfKey,
			Port:    port,
		})
		if err != nil {
			return
		}
		mc.sendAll(payload, refresh)
	}

	go func() {
		<-ctx.Done()
		mc.close()
	}()

	go func() {
		sendAnnounce(false)
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				sendAnnounce(true)
			}
		}
	}()

	buf := make([]byte, 2048)
	for {
		n, _, err := mc.conn.ReadFromUDP(buf)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			continue
		}
		var msg lanSyncBeacon
		if err := json.Unmarshal(buf[:n], &msg); err != nil || msg.Proto != lanSyncProtoTag {
			continue
		}
		if msg.Kind == "probe" && (msg.NodeKey == "" || msg.NodeKey == selfKey) {
			sendAnnounce(false)
		}
	}
}

// DiscoverLANSyncServer sends a short UDP multicast probe on all active LAN and
// Personal Hotspot interfaces to locate the Drift NAS matching serverPub, returning
// "<ip>:<port>" when found.
func DiscoverLANSyncServer(ctx context.Context, serverPub key.NodePublic, multicastAddr string, timeout time.Duration) (string, error) {
	if timeout <= 0 {
		timeout = 350 * time.Millisecond
	}
	mc, err := openLANSyncMulticast(multicastAddr)
	if err != nil {
		return "", err
	}
	defer mc.close()

	deadline := time.Now().Add(timeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	_ = mc.conn.SetReadDeadline(deadline)

	wantKey := serverPub.String()
	probePayload, err := json.Marshal(lanSyncBeacon{
		Proto:   lanSyncProtoTag,
		Kind:    "probe",
		NodeKey: wantKey,
	})
	if err != nil {
		return "", err
	}
	mc.sendAll(probePayload, false)

	buf := make([]byte, 2048)
	for {
		n, src, err := mc.conn.ReadFromUDP(buf)
		if err != nil {
			return "", err
		}
		var msg lanSyncBeacon
		if err := json.Unmarshal(buf[:n], &msg); err != nil || msg.Proto != lanSyncProtoTag {
			continue
		}
		if msg.Kind != "announce" || msg.NodeKey != wantKey || msg.Port <= 0 || msg.Port > 65535 {
			continue
		}
		if src == nil || src.IP == nil {
			continue
		}
		ip := src.IP.To4()
		if ip == nil {
			continue
		}
		return net.JoinHostPort(ip.String(), strconv.Itoa(msg.Port)), nil
	}
}
