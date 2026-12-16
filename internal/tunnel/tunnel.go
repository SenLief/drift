package tunnel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/drift/drift/internal/fsutil"
	"github.com/tailscale/tailcat"
	"tailscale.com/tailcfg"
	"tailscale.com/types/key"
	wgfilter "tailscale.com/wgengine/filter"
)

const SFTPPort uint16 = 22

type PersistedKey struct {
	NodeKey      key.NodePrivate `json:"node_key"`
	PresharedKey string          `json:"preshared_key,omitempty"`
}

// PSK parses and returns the persisted WireGuard pre-shared key.
func (pk *PersistedKey) PSK() (tailcat.PresharedKey, error) {
	var psk tailcat.PresharedKey
	if strings.TrimSpace(pk.PresharedKey) == "" {
		return psk, nil
	}
	if err := psk.UnmarshalText([]byte(pk.PresharedKey)); err != nil {
		return tailcat.PresharedKey{}, err
	}
	return psk, nil
}

func saveKeyAtomic(path string, pk *PersistedKey) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	return fsutil.WriteJSONAtomic(path, pk, 0o600)
}

// DropKeyFile derives a dedicated persistent key file path for the client-side
// Tailcat Drop receiver so running a local P2P Drop receiver never collides on
// DERP with outgoing Tailcat client connections using the primary key file.
func DropKeyFile(baseKeyFile string) string {
	baseKeyFile = strings.TrimSpace(baseKeyFile)
	if baseKeyFile == "" {
		return "tailcat_drop_key.json"
	}
	ext := filepath.Ext(baseKeyFile)
	stem := strings.TrimSuffix(baseKeyFile, ext)
	if ext == "" {
		ext = ".json"
	}
	return stem + "_drop" + ext
}

func LoadOrCreateKey(path string) (*PersistedKey, error) {
	b, err := os.ReadFile(path)
	if err == nil {
		var pk PersistedKey
		if err := json.Unmarshal(b, &pk); err != nil {
			return nil, fmt.Errorf("parse key file %s: %w", path, err)
		}
		if pk.NodeKey.IsZero() {
			return nil, fmt.Errorf("key file %s contains zero node_key", path)
		}
		if strings.TrimSpace(pk.PresharedKey) == "" {
			pskBytes, err := tailcat.NewPresharedKey().MarshalText()
			if err != nil {
				return nil, err
			}
			pk.PresharedKey = string(pskBytes)
			if err := saveKeyAtomic(path, &pk); err != nil {
				return nil, err
			}
		} else if _, err := pk.PSK(); err != nil {
			return nil, fmt.Errorf("key file %s invalid preshared_key: %w", path, err)
		}
		return &pk, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("read key file %s: %w", path, err)
	}

	pskBytes, err := tailcat.NewPresharedKey().MarshalText()
	if err != nil {
		return nil, err
	}
	pk := &PersistedKey{
		NodeKey:      key.NewNode(),
		PresharedKey: string(pskBytes),
	}
	if err := saveKeyAtomic(path, pk); err != nil {
		return nil, err
	}
	return pk, nil
}

// ParseDERPRegion parses optional JSON representing either a single
// tailcfg.DERPRegion or a tailcfg.DERPMap (picking the first region).
func ParseDERPRegion(raw string) (*tailcfg.DERPRegion, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	var region tailcfg.DERPRegion
	if err := json.Unmarshal([]byte(raw), &region); err == nil && len(region.Nodes) > 0 {
		return &region, nil
	}
	var dm tailcfg.DERPMap
	if err := json.Unmarshal([]byte(raw), &dm); err != nil {
		return nil, fmt.Errorf("parse derp_map_json: %w", err)
	}
	for _, r := range dm.Regions {
		if r != nil && len(r.Nodes) > 0 {
			return r, nil
		}
	}
	return nil, fmt.Errorf("derp_map_json contains no usable DERP regions")
}

type SFTPServerOptions struct {
	KeyFile          string
	DataDir          string
	AllowPeers       []string
	PresharedKey     string
	Region           *tailcfg.DERPRegion
	ExtraTCP         map[uint16]func(net.Conn)
	EnableLAN        bool
	LANPort          int // 0 with EnableLAN=true picks ephemeral port; <0 disables LAN listener
	LANMulticastAddr string
}

type SFTPServer struct {
	Server  *tailcat.Server
	LANSync *LANSyncServer
	PubKey  key.NodePublic
	Addr    tailcat.Addr
	LANAddr string
	LANPort int
	LANWarn string
}

func newBaseTailcatServer(keyFile, presharedKey string, allowPeers []string, region *tailcfg.DERPRegion) (*tailcat.Server, key.NodePublic, error) {
	pk, err := LoadOrCreateKey(keyFile)
	if err != nil {
		return nil, key.NodePublic{}, err
	}
	psk, err := pk.PSK()
	if err != nil {
		return nil, key.NodePublic{}, err
	}
	if strings.TrimSpace(presharedKey) != "" {
		if err := psk.UnmarshalText([]byte(presharedKey)); err != nil {
			return nil, key.NodePublic{}, fmt.Errorf("invalid preshared_key: %w", err)
		}
	}

	var allow tailcat.KeySet
	allowCount := 0
	for _, peerStr := range allowPeers {
		peerStr = strings.TrimSpace(peerStr)
		if peerStr == "" {
			continue
		}
		var pub key.NodePublic
		if err := pub.UnmarshalText([]byte(peerStr)); err != nil {
			return nil, key.NodePublic{}, fmt.Errorf("invalid allow peer %q: %w", peerStr, err)
		}
		allow.Add(pub)
		allowCount++
	}

	srv := &tailcat.Server{
		Key:          pk.NodeKey,
		PresharedKey: psk,
		Region:       region,
	}
	if allowCount > 0 {
		srv.AllowClient = allow.Contains
	}
	return srv, pk.NodeKey.Public(), nil
}

func StartSFTPServer(ctx context.Context, opts SFTPServerOptions) (*SFTPServer, error) {
	if strings.TrimSpace(opts.DataDir) == "" {
		return nil, errors.New("data dir must not be empty")
	}
	if err := os.MkdirAll(opts.DataDir, 0o755); err != nil {
		return nil, err
	}
	srv, pubKey, err := newBaseTailcatServer(opts.KeyFile, opts.PresharedKey, opts.AllowPeers, opts.Region)
	if err != nil {
		return nil, err
	}

	sshHandler := srv.SSHConnHandler(tailcat.SSHOptions{
		Files: &tailcat.FileService{
			Dir:  opts.DataDir,
			Mode: tailcat.FileServeRW,
		},
	})

	handlers := map[uint16]func(net.Conn){
		SFTPPort: sshHandler,
	}
	servedPorts := []wgfilter.PortRange{{First: SFTPPort, Last: SFTPPort}}
	for port, h := range opts.ExtraTCP {
		if h == nil || port == SFTPPort {
			continue
		}
		handlers[port] = h
		servedPorts = append(servedPorts, wgfilter.PortRange{First: port, Last: port})
	}
	srv.ServedTCPPorts = servedPorts
	srv.OnTCP = func(port uint16) func(net.Conn) {
		return handlers[port]
	}

	if err := srv.StartContext(ctx); err != nil {
		return nil, err
	}

	out := &SFTPServer{
		Server: srv,
		PubKey: pubKey,
		Addr:   srv.TailcatAddr(),
	}
	if opts.EnableLAN && opts.LANPort >= 0 {
		lanSrv, lanErr := startLANSyncServer(ctx, opts.LANPort, opts.LANMulticastAddr, srv.Key, srv.PresharedKey, srv.AllowClient, handlers)
		if lanErr != nil {
			out.LANWarn = lanErr.Error()
		} else if lanSrv != nil {
			out.LANSync = lanSrv
			out.LANAddr = lanSrv.Addr()
			out.LANPort = lanSrv.Port()
		}
	}
	return out, nil
}

func (s *SFTPServer) Close() error {
	if s == nil {
		return nil
	}
	if s.LANSync != nil {
		_ = s.LANSync.Close()
	}
	if s.Server == nil {
		return nil
	}
	return s.Server.Close()
}

type DropServerOptions struct {
	KeyFile      string
	AllowPeers   []string
	PresharedKey string
	Region       *tailcfg.DERPRegion
	VirtualPort  uint16
	OnConn       func(net.Conn)
}

type DropServer struct {
	Server *tailcat.Server
	PubKey key.NodePublic
	Addr   tailcat.Addr
}

// StartDropServer starts a lightweight Tailcat server that exposes only the Drop
// virtual TCP port (default 7777) for direct client-to-client P2P file drops.
func StartDropServer(ctx context.Context, opts DropServerOptions) (*DropServer, error) {
	if opts.OnConn == nil {
		return nil, errors.New("OnConn handler must not be nil")
	}
	port := opts.VirtualPort
	if port == 0 {
		port = 7777
	}
	srv, pubKey, err := newBaseTailcatServer(opts.KeyFile, opts.PresharedKey, opts.AllowPeers, opts.Region)
	if err != nil {
		return nil, err
	}
	srv.ServedTCPPorts = []wgfilter.PortRange{{First: port, Last: port}}
	srv.OnTCP = func(p uint16) func(net.Conn) {
		if p == port {
			return opts.OnConn
		}
		return nil
	}

	if err := srv.StartContext(ctx); err != nil {
		return nil, err
	}
	return &DropServer{
		Server: srv,
		PubKey: pubKey,
		Addr:   srv.TailcatAddr(),
	}, nil
}

func (d *DropServer) Close() error {
	if d == nil || d.Server == nil {
		return nil
	}
	return d.Server.Close()
}

// NewClient constructs a Tailcat client authenticated with the persisted local node key.
func NewClient(keyFile, remoteAddr string) (*tailcat.Client, error) {
	remoteAddr = strings.TrimSpace(remoteAddr)
	if remoteAddr == "" {
		return nil, errors.New("remote_peer tailcat address must not be empty")
	}
	pk, err := LoadOrCreateKey(keyFile)
	if err != nil {
		return nil, err
	}
	return &tailcat.Client{
		Key:    pk.NodeKey,
		Server: tailcat.Addr(remoteAddr),
	}, nil
}

type Forwarder struct {
	ln        net.Listener
	dial      func(ctx context.Context) (net.Conn, error)
	cancel    context.CancelFunc
	stopWatch func() bool

	mu        sync.Mutex
	closed    bool
	conns     map[net.Conn]struct{}
	lastErr   error
	closeOnce sync.Once
	closeErr  error
	wg        sync.WaitGroup
}

func NewForwarder(ctx context.Context, dial func(ctx context.Context) (net.Conn, error)) (*Forwarder, error) {
	if dial == nil {
		return nil, errors.New("dial function must not be nil")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	fctx, cancel := context.WithCancel(ctx)
	f := &Forwarder{
		ln:     ln,
		dial:   dial,
		cancel: cancel,
		conns:  make(map[net.Conn]struct{}),
	}
	f.stopWatch = context.AfterFunc(fctx, func() {
		_ = f.ln.Close()
	})
	f.wg.Add(1)
	go f.acceptLoop(fctx)
	return f, nil
}

func (f *Forwarder) Addr() string {
	return f.ln.Addr().String()
}

// LastError returns the most recent dial error observed by the forwarder, if any.
func (f *Forwarder) LastError() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lastErr
}

func (f *Forwarder) track(c net.Conn) bool {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		_ = c.Close()
		return false
	}
	f.conns[c] = struct{}{}
	f.mu.Unlock()
	return true
}

func (f *Forwarder) untrack(c net.Conn) {
	f.mu.Lock()
	delete(f.conns, c)
	f.mu.Unlock()
}

var forwarderBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 128*1024)
		return &b
	},
}

func copyWithPool(dst io.Writer, src io.Reader) {
	bp := forwarderBufPool.Get().(*[]byte)
	defer forwarderBufPool.Put(bp)
	_, _ = io.CopyBuffer(dst, src, *bp)
}

func (f *Forwarder) acceptLoop(ctx context.Context) {
	defer f.wg.Done()
	for {
		localConn, err := f.ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) || ctx.Err() != nil {
				return
			}
			select {
			case <-time.After(10 * time.Millisecond):
			case <-ctx.Done():
				return
			}
			continue
		}
		if !f.track(localConn) {
			return
		}
		f.wg.Add(1)
		go func(lc net.Conn) {
			defer f.wg.Done()
			defer func() {
				_ = lc.Close()
				f.untrack(lc)
			}()
			rc, err := f.dial(ctx)
			if err != nil {
				f.mu.Lock()
				f.lastErr = err
				f.mu.Unlock()
				return
			}
			if !f.track(rc) {
				return
			}
			defer func() {
				_ = rc.Close()
				f.untrack(rc)
			}()

			done := make(chan struct{}, 2)
			go func() {
				copyWithPool(rc, lc)
				done <- struct{}{}
			}()
			go func() {
				copyWithPool(lc, rc)
				done <- struct{}{}
			}()

			gotOne := false
			select {
			case <-done:
				gotOne = true
			case <-ctx.Done():
			}
			_ = lc.Close()
			_ = rc.Close()

			// Wait for both copy goroutines to exit before releasing wg.
			if !gotOne {
				<-done
			}
			<-done
		}(localConn)
	}
}

func (f *Forwarder) Close() error {
	f.closeOnce.Do(func() {
		f.cancel()
		if f.stopWatch != nil {
			f.stopWatch()
		}
		f.mu.Lock()
		f.closed = true
		for c := range f.conns {
			_ = c.Close()
		}
		f.mu.Unlock()
		err := f.ln.Close()
		if errors.Is(err, net.ErrClosed) {
			err = nil
		}
		f.closeErr = err
		f.wg.Wait()
	})
	return f.closeErr
}
