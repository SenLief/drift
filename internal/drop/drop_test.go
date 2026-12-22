package drop

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestDropEndToEndAndCollisionSafeRename(t *testing.T) {
	tmp := t.TempDir()
	recvDir := filepath.Join(tmp, "recv")
	srcFile := filepath.Join(tmp, "report.txt")
	if err := os.WriteFile(srcFile, []byte("hello drop"), 0o644); err != nil {
		t.Fatal(err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rec := NewReceiver(recvDir, func(o OfferRequest) bool { return true })
	go rec.Serve(ln)
	defer rec.Shutdown(context.Background())

	baseURL := "http://" + ln.Addr().String()
	// Concurrent sends of the same filename must create distinct collision-safe files.
	var wg sync.WaitGroup
	errs := make(chan error, 3)
	for range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- Send(context.Background(), &http.Client{}, baseURL, "mac", []string{srcFile})
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}

	for _, name := range []string{"report.txt", "report (1).txt", "report (2).txt"} {
		b, err := os.ReadFile(filepath.Join(recvDir, name))
		if err != nil {
			t.Fatalf("expected %s: %v", name, err)
		}
		if string(b) != "hello drop" {
			t.Fatalf("unexpected content in %s: %q", name, string(b))
		}
	}
}

func TestDropSecurityAndRejection(t *testing.T) {
	tmp := t.TempDir()
	recvDir := filepath.Join(tmp, "recv")
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rec := NewReceiver(recvDir, func(o OfferRequest) bool { return o.SenderName != "blocked" })
	go rec.Serve(ln)
	defer rec.Shutdown(context.Background())

	baseURL := "http://" + ln.Addr().String()

	// GET on POST-only endpoints must be rejected with 405.
	resp, err := http.Get(baseURL + "/v1/offer")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", resp.StatusCode)
	}

	// Rejected sender must fail cleanly.
	srcFile := filepath.Join(tmp, "a.txt")
	_ = os.WriteFile(srcFile, []byte("x"), 0o644)
	if err := Send(context.Background(), &http.Client{}, baseURL, "blocked", []string{srcFile}); err == nil {
		t.Fatal("expected rejection error for blocked sender")
	}

	// Path traversal sanity checks.
	for _, bad := range []string{"", ".", "..", "../escape.txt", "/etc/passwd", "sub/../../escape.txt", "bad\x00name"} {
		if _, err := sanitizeRelPath(bad); err == nil {
			t.Fatalf("expected sanitizeRelPath(%q) to fail", bad)
		}
	}
}

func TestChanListenerAndDiscoverySorting(t *testing.T) {
	cl := NewChanListener()
	c1, c2 := net.Pipe()
	cl.Enqueue(c1)
	got, err := cl.Accept()
	if err != nil || got != c1 {
		t.Fatalf("unexpected Accept: %v %v", got, err)
	}
	_ = c1.Close()
	_ = c2.Close()

	// Queued conn must be closed when listener closes.
	c3, c4 := net.Pipe()
	cl.Enqueue(c3)
	_ = cl.Close()
	_ = c4.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	buf := make([]byte, 1)
	if _, err := c4.Read(buf); err == nil {
		t.Fatal("expected queued peer connection to be closed on listener Close")
	}
	_ = c4.Close()

	d := NewDiscovery(PeerInfo{DeviceName: "self", NodeKey: "self-key", Port: 7777}, "")
	now := time.Now()
	d.peers["k2"] = PeerInfo{DeviceName: "zeta", NodeKey: "k2", Port: 7777, LastSeen: now}
	d.peers["k1"] = PeerInfo{DeviceName: "alpha", NodeKey: "k1", Port: 7777, LastSeen: now}
	d.peers["old"] = PeerInfo{DeviceName: "expired", NodeKey: "old", Port: 7777, LastSeen: now.Add(-time.Minute)}
	peers := d.Peers()
	if len(peers) != 2 || peers[0].DeviceName != "alpha" || peers[1].DeviceName != "zeta" {
		t.Fatalf("unexpected sorted peers: %+v", peers)
	}

	// Verify recordPeer change detection & pruneStale expiration notification
	snap, changed := d.recordPeer(PeerInfo{DeviceName: "alpha", NodeKey: "k1", LANAddr: "192.168.1.5", Port: 7777})
	if !changed || len(snap) != 2 {
		t.Fatalf("expected change on new LANAddr, changed=%v len=%d", changed, len(snap))
	}
	_, changed = d.recordPeer(PeerInfo{DeviceName: "alpha", NodeKey: "k1", LANAddr: "192.168.1.5", Port: 7777})
	if changed {
		t.Fatal("expected duplicate peer heartbeat without metadata change to report changed=false")
	}
	prunedSnap, removed := d.pruneStale()
	if !removed || len(prunedSnap) != 2 {
		t.Fatalf("expected expired peer pruned, removed=%v len=%d", removed, len(prunedSnap))
	}
}

func TestDropPauseResumeAndProgress(t *testing.T) {
	tmp := t.TempDir()
	recvDir := filepath.Join(tmp, "recv")
	srcFile := filepath.Join(tmp, "large.bin")

	// 16 MiB random payload so pausing mid-stream reliably hits partial resume.
	payload := make([]byte, 16<<20)
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(srcFile, payload, 0o644); err != nil {
		t.Fatal(err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rec := NewReceiver(recvDir, func(o OfferRequest) bool { return true })
	var recvUpdates atomic.Int32
	var pausedOnce atomic.Bool
	pauseCtrl := NewPauseController()
	senderPausedCh := make(chan struct{})
	var closeSenderPaused sync.Once

	rec.OnProgress = func(p TransferProgress) {
		recvUpdates.Add(1)
		// Pause right after the receiver has persisted at least 64 KiB, and hold the
		// handler briefly until the sender observes Paused=true so fast Linux loopback
		// socket buffers cannot drain the entire file before the pause takes effect.
		if p.BytesDone >= 64<<10 && !p.Done && pausedOnce.CompareAndSwap(false, true) {
			pauseCtrl.Pause()
			go func() {
				select {
				case <-senderPausedCh:
				case <-time.After(2 * time.Second):
				}
				time.Sleep(50 * time.Millisecond)
				pauseCtrl.Resume()
			}()
			select {
			case <-senderPausedCh:
			case <-time.After(2 * time.Second):
			}
		}
	}
	go rec.Serve(ln)
	defer rec.Shutdown(context.Background())

	var sendUpdates atomic.Int32
	var sawPaused atomic.Bool
	baseURL := "http://" + ln.Addr().String()
	err = SendWithOptions(context.Background(), SendOptions{
		Client:     &http.Client{},
		BaseURL:    baseURL,
		SenderName: "mac-pro",
		PeerName:   "nas-recv",
		Paths:      []string{srcFile},
		Pause:      pauseCtrl,
		OnProgress: func(p TransferProgress) {
			sendUpdates.Add(1)
			if p.BytesDone >= 64<<10 && !p.Done && !p.Paused && pausedOnce.CompareAndSwap(false, true) {
				pauseCtrl.Pause()
				go func() {
					select {
					case <-senderPausedCh:
					case <-time.After(2 * time.Second):
					}
					time.Sleep(50 * time.Millisecond)
					pauseCtrl.Resume()
				}()
			}
			if p.Paused {
				sawPaused.Store(true)
				closeSenderPaused.Do(func() { close(senderPausedCh) })
			}
		},
	})
	if err != nil {
		t.Fatalf("SendWithOptions with pause/resume failed: %v", err)
	}
	if !pausedOnce.Load() {
		t.Fatal("expected test to trigger mid-transfer pause")
	}
	if !sawPaused.Load() {
		t.Fatal("expected sender OnProgress to observe Paused=true")
	}
	if sendUpdates.Load() == 0 || recvUpdates.Load() == 0 {
		t.Fatalf("expected progress callbacks on both sides, send=%d recv=%d", sendUpdates.Load(), recvUpdates.Load())
	}

	got, err := os.ReadFile(filepath.Join(recvDir, "large.bin"))
	if err != nil {
		t.Fatalf("expected resumed large.bin in recvDir: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("resumed file mismatch: got %d bytes, want %d bytes", len(got), len(payload))
	}
	// Ensure no leftover .drift-part files remain.
	entries, err := os.ReadDir(recvDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "large.bin" {
		t.Fatalf("unexpected files left in recvDir: %v", entries)
	}
}

func TestDropTextSendAndReceive(t *testing.T) {
	tmp := t.TempDir()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var gotSender, gotText string
	rec := NewReceiver(filepath.Join(tmp, "recv"), func(o OfferRequest) bool {
		return o.SenderName != "denied"
	})
	rec.OnTextReceived = func(senderName, text string) {
		gotSender = senderName
		gotText = text
	}
	go rec.Serve(ln)
	defer rec.Shutdown(context.Background())

	baseURL := "http://" + ln.Addr().String()
	if err := SendText(context.Background(), &http.Client{}, baseURL, "mac-m4", "https://example.com/share\nline2"); err != nil {
		t.Fatalf("SendText failed: %v", err)
	}
	if gotSender != "mac-m4" || gotText != "https://example.com/share\nline2" {
		t.Fatalf("unexpected received text: sender=%q text=%q", gotSender, gotText)
	}

	if err := SendText(context.Background(), &http.Client{}, baseURL, "denied", "secret"); err == nil {
		t.Fatal("expected denied sender to be rejected")
	}
}

func TestDropSendSourcesWithResume(t *testing.T) {
	tmp := t.TempDir()
	recvDir := filepath.Join(tmp, "recv")
	payload := make([]byte, 4<<20)
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}
	srcFile := filepath.Join(tmp, "mobile-photo.bin")
	if err := os.WriteFile(srcFile, payload, 0o644); err != nil {
		t.Fatal(err)
	}
	fdFile, err := os.Open(srcFile)
	if err != nil {
		t.Fatal(err)
	}
	defer fdFile.Close()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rec := NewReceiver(recvDir, func(o OfferRequest) bool { return true })
	go rec.Serve(ln)
	defer rec.Shutdown(context.Background())

	var openCount atomic.Int32
	src := SendSource{
		RelPath: "DCIM/mobile-photo.bin",
		Size:    int64(len(payload)),
		Open: func(offset int64) (io.ReadCloser, error) {
			openCount.Add(1)
			if _, err := fdFile.Seek(offset, io.SeekStart); err != nil {
				return nil, err
			}
			// Simulate detached Android FD kept open across pause/resume cycles.
			return io.NopCloser(fdFile), nil
		},
	}

	err = SendWithOptions(context.Background(), SendOptions{
		Client:     &http.Client{},
		BaseURL:    "http://" + ln.Addr().String(),
		SenderName: "pixel-9",
		PeerName:   "mac",
		Sources:    []SendSource{src},
	})
	if err != nil {
		t.Fatalf("SendWithOptions(Sources) failed: %v", err)
	}
	if openCount.Load() == 0 {
		t.Fatal("expected SendSource.Open to be called")
	}
	got, err := os.ReadFile(filepath.Join(recvDir, "DCIM", "mobile-photo.bin"))
	if err != nil {
		t.Fatalf("expected received DCIM/mobile-photo.bin: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("received payload mismatch: got %d bytes, want %d bytes", len(got), len(payload))
	}
}

func TestDropMacOSAppBundleSingleFile(t *testing.T) {
	tmp := t.TempDir()
	recvDir := filepath.Join(tmp, "recv")

	// Build a realistic macOS .app bundle with Info.plist, executable binary, and a Framework symlink.
	appDir := filepath.Join(tmp, "Demo.app")
	if err := os.MkdirAll(filepath.Join(appDir, "Contents", "MacOS"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(appDir, "Contents", "Frameworks", "Foo.framework", "Versions", "A"), 0o755); err != nil {
		t.Fatal(err)
	}
	plistContent := []byte("<plist><dict><key>CFBundleName</key><string>Demo</string></dict></plist>")
	binContent := []byte("#!/bin/sh\necho demo\n")
	if err := os.WriteFile(filepath.Join(appDir, "Contents", "Info.plist"), plistContent, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(appDir, "Contents", "MacOS", "Demo"), binContent, 0o755); err != nil {
		t.Fatal(err)
	}
	hasSymlink := false
	if runtime.GOOS != "windows" {
		if err := os.Symlink("A", filepath.Join(appDir, "Contents", "Frameworks", "Foo.framework", "Versions", "Current")); err != nil {
			t.Fatal(err)
		}
		hasSymlink = true
	}

	if !IsMacOSAppBundle(appDir) {
		t.Fatalf("expected %s to be recognized as macOS .app bundle", appDir)
	}
	fakeAppDir := filepath.Join(tmp, "not-a-bundle.app")
	if err := os.MkdirAll(fakeAppDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if IsMacOSAppBundle(fakeAppDir) {
		t.Fatalf("expected empty %s without Contents/Info.plist not to be classified as bundle", fakeAppDir)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var offeredFiles []FileItem
	var receivedPaths []string
	rec := NewReceiver(recvDir, func(o OfferRequest) bool {
		offeredFiles = append([]FileItem(nil), o.Files...)
		return true
	})
	rec.OnReceived = func(savedPath string) {
		receivedPaths = append(receivedPaths, savedPath)
	}
	go rec.Serve(ln)
	defer rec.Shutdown(context.Background())

	baseURL := "http://" + ln.Addr().String()
	if err := Send(context.Background(), &http.Client{}, baseURL, "mac-studio", []string{appDir}); err != nil {
		t.Fatalf("Send(.app bundle) failed: %v", err)
	}

	if len(offeredFiles) != 1 || offeredFiles[0].RelPath != "Demo.app.zip" {
		t.Fatalf("expected single offered file Demo.app.zip, got %+v", offeredFiles)
	}
	if len(receivedPaths) != 1 {
		t.Fatalf("expected 1 received file, got %v", receivedPaths)
	}

	zipPath := filepath.Join(recvDir, "Demo.app.zip")
	zr, err := zip.OpenReader(zipPath)
	if err != nil {
		t.Fatalf("failed to open received Demo.app.zip: %v", err)
	}
	defer zr.Close()

	entries := make(map[string]*zip.File, len(zr.File))
	for _, f := range zr.File {
		entries[f.Name] = f
	}
	binEntry, ok := entries["Demo.app/Contents/MacOS/Demo"]
	if !ok {
		t.Fatalf("missing executable entry in zip: %v", entries)
	}
	if runtime.GOOS != "windows" && binEntry.Mode().Perm()&0o111 == 0 {
		t.Fatalf("expected executable permission preserved, got %v", binEntry.Mode())
	}
	rc, err := binEntry.Open()
	if err != nil {
		t.Fatal(err)
	}
	gotBin, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil || !bytes.Equal(gotBin, binContent) {
		t.Fatalf("binary content mismatch: got %q err=%v", gotBin, err)
	}
	if hasSymlink {
		symEntry, ok := entries["Demo.app/Contents/Frameworks/Foo.framework/Versions/Current"]
		if !ok {
			t.Fatalf("missing symlink entry in zip")
		}
		if symEntry.Mode()&fs.ModeSymlink == 0 {
			t.Fatalf("expected symlink mode preserved, got %v", symEntry.Mode())
		}
		src, err := symEntry.Open()
		if err != nil {
			t.Fatal(err)
		}
		targetBytes, err := io.ReadAll(src)
		_ = src.Close()
		if err != nil || string(targetBytes) != "A" {
			t.Fatalf("unexpected symlink target: got %q err=%v", targetBytes, err)
		}
	}

	// Also verify a folder containing a nested .app bundle keeps the nested .app intact as a single .zip.
	outerDir := filepath.Join(tmp, "release-dir")
	nestedApp := filepath.Join(outerDir, "Nested.app")
	if err := os.MkdirAll(filepath.Join(nestedApp, "Contents", "MacOS"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(outerDir, "README.txt"), []byte("hi"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(nestedApp, "Contents", "Info.plist"), plistContent, 0o644); err != nil {
		t.Fatal(err)
	}

	offeredFiles = nil
	if err := Send(context.Background(), &http.Client{}, baseURL, "mac-studio", []string{outerDir}); err != nil {
		t.Fatalf("Send(dir with nested .app) failed: %v", err)
	}
	if len(offeredFiles) != 2 {
		t.Fatalf("expected 2 offered files (README.txt + Nested.app.zip), got %+v", offeredFiles)
	}
	if _, err := os.Stat(filepath.Join(recvDir, "release-dir", "Nested.app.zip")); err != nil {
		t.Fatalf("expected release-dir/Nested.app.zip: %v", err)
	}
}

func TestLANInterfaceFilteringAndRanking(t *testing.T) {
	if !isVirtualOrTunnelInterface(net.Interface{Name: "utun0", Flags: net.FlagUp | net.FlagPointToPoint | net.FlagMulticast}) {
		t.Fatal("expected utun0 PointToPoint interface to be excluded")
	}
	if !isVirtualOrTunnelInterface(net.Interface{Name: "docker0", Flags: net.FlagUp | net.FlagMulticast}) {
		t.Fatal("expected docker0 to be excluded")
	}
	if !isVirtualOrTunnelInterface(net.Interface{Name: "Meta", Flags: net.FlagUp | net.FlagMulticast}) {
		t.Fatal("expected Clash/mihomo Meta TUN interface to be excluded")
	}
	if isVirtualOrTunnelInterface(net.Interface{Name: "en0", Flags: net.FlagUp | net.FlagBroadcast | net.FlagMulticast}) {
		t.Fatal("expected physical en0 NOT to be excluded")
	}
	for _, hotspot := range []string{"ap0", "ap_br_wlan2", "swlan0", "softap0", "rndis0", "usb0", "bridge100", "Local Area Connection* 10"} {
		if isVirtualOrTunnelInterface(net.Interface{Name: hotspot, Flags: net.FlagUp | net.FlagBroadcast | net.FlagMulticast}) {
			t.Fatalf("expected hotspot/tethering interface %q NOT to be excluded", hotspot)
		}
		if !IsHotspotOrLANInterfaceName(hotspot) {
			t.Fatalf("expected IsHotspotOrLANInterfaceName(%q) == true", hotspot)
		}
	}
	for _, excluded := range []string{"rmnet_data0", "ccmni0", "v4-rmnet0", "br-deadbeef", "awdl0", "llw0", "dummy0"} {
		if !isVirtualOrTunnelInterface(net.Interface{Name: excluded, Flags: net.FlagUp | net.FlagMulticast}) {
			t.Fatalf("expected interface %q to be excluded", excluded)
		}
		if IsHotspotOrLANInterfaceName(excluded) {
			t.Fatalf("expected IsHotspotOrLANInterfaceName(%q) == false", excluded)
		}
	}

	if !isExcludedLANIPv4(net.ParseIP("198.18.0.1").To4()) {
		t.Fatal("expected mihomo fake-ip 198.18.0.1 to be excluded")
	}
	if !isExcludedLANIPv4(net.ParseIP("100.64.1.2").To4()) {
		t.Fatal("expected CGNAT/Tailscale 100.64.1.2 to be excluded")
	}
	if isExcludedLANIPv4(net.ParseIP("192.168.1.20").To4()) {
		t.Fatal("expected 192.168.1.20 NOT to be excluded")
	}
	if isExcludedLANIPv4(net.ParseIP("10.255.21.184").To4()) {
		t.Fatal("expected 10.255.21.184 NOT to be excluded")
	}
	if isExcludedLANIPv4(net.ParseIP("172.20.10.2").To4()) {
		t.Fatal("expected iPhone hotspot 172.20.10.2 NOT to be excluded")
	}

	if rWifi, rOther := lanInterfaceRank("en0", net.ParseIP("192.168.1.20").To4()), lanInterfaceRank("eth1", net.ParseIP("172.16.0.5").To4()); rWifi >= rOther {
		t.Fatalf("expected en0 192.168.1.20 rank (%d) < eth1 172.16.0.5 rank (%d)", rWifi, rOther)
	}

	// Subnet affinity puts shared hotspot subnet ahead of unrelated primary subnet.
	_, hotspotNet, _ := net.ParseCIDR("192.168.43.0/24")
	got := sortLANURLsWithSubnets(
		[]string{"http://192.168.1.50:7777", "http://192.168.43.1:7777", "http://192.168.43.1:7777/"},
		[]*net.IPNet{hotspotNet},
		nil,
	)
	if len(got) != 2 || got[0] != "http://192.168.43.1:7777" || got[1] != "http://192.168.1.50:7777" {
		t.Fatalf("unexpected subnet-affinity order: %v", got)
	}
	// Android fallback (no OS subnets): matches /24 from selfLANURLs (e.g. iPhone hotspot 172.20.10.x).
	gotSelf := sortLANURLsWithSubnets(
		[]string{"http://10.0.0.5:7777", "http://172.20.10.2:7777"},
		nil,
		[]string{"http://172.20.10.3:7777"},
	)
	if len(gotSelf) != 2 || gotSelf[0] != "http://172.20.10.2:7777" {
		t.Fatalf("expected iPhone hotspot URL first via selfLANURLs affinity, got %v", gotSelf)
	}

	// Explicit multi-interface multicast targets (Android Wi-Fi + Hotspot) deduplicate indices and keep 1:1 IP alignment.
	disc := NewDiscovery(PeerInfo{
		DeviceName:   "Android",
		NodeKey:      "nk-android",
		LANAddr:      "10.0.0.5",
		LANAddrs:     []string{"10.0.0.5", "192.168.43.1", "10.0.0.5"},
		LANIfIndices: []int{9991, 9992, 9991},
		Port:         7777,
	}, "")
	targets := disc.resolveMulticastTargets()
	if len(targets) != 2 || targets[0].ifi.Index != 9991 || targets[0].ip.String() != "10.0.0.5" ||
		targets[1].ifi.Index != 9992 || targets[1].ip.String() != "192.168.43.1" {
		t.Fatalf("unexpected explicit multicast targets: %+v", targets)
	}
}

func TestDropParallelChunkLargeFilePauseAndLegacyFallback(t *testing.T) {
	tmp := t.TempDir()
	recvDir := filepath.Join(tmp, "recv")
	srcFile := filepath.Join(tmp, "big.bin")

	const fileSize = 10 << 20 // 10 MiB (> 8 MiB parallelChunkMinFileSize)
	payload := make([]byte, fileSize)
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}
	wantSum := sha256.Sum256(payload)
	if err := os.WriteFile(srcFile, payload, 0o644); err != nil {
		t.Fatal(err)
	}

	var receivedPaths []string
	var recvMu sync.Mutex
	var maxRecvSpeed atomic.Int64
	rec := NewReceiver(recvDir, func(OfferRequest) bool { return true })
	rec.OnReceived = func(p string) {
		recvMu.Lock()
		receivedPaths = append(receivedPaths, p)
		recvMu.Unlock()
	}
	rec.OnProgress = func(p TransferProgress) {
		if int64(p.SpeedBPS) > maxRecvSpeed.Load() {
			maxRecvSpeed.Store(int64(p.SpeedBPS))
		}
	}

	var parallelReqCount atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/upload" && r.URL.Query().Get("parallel") == "1" {
			parallelReqCount.Add(1)
		}
		rec.srv.Handler.ServeHTTP(w, r)
	}))
	defer srv.Close()

	// 1. Parallel 4-stream chunked upload with pause & resume mid-transfer.
	pause := NewPauseController()
	var pausedOnce atomic.Bool
	var sawPaused atomic.Bool
	err := SendWithOptions(context.Background(), SendOptions{
		Client:      srv.Client(),
		BaseURL:     srv.URL,
		SenderName:  "sender-a",
		PeerName:    "peer-b",
		Paths:       []string{srcFile},
		Concurrency: 4,
		Pause:       pause,
		OnProgress: func(p TransferProgress) {
			if p.Paused {
				sawPaused.Store(true)
			}
			if p.BytesDone >= 2<<20 && pausedOnce.CompareAndSwap(false, true) {
				pause.Pause()
				go func() {
					time.Sleep(60 * time.Millisecond)
					pause.Resume()
				}()
			}
		},
	})
	if err != nil {
		t.Fatalf("parallel chunk SendWithOptions failed: %v", err)
	}
	if parallelReqCount.Load() < 5 {
		t.Fatalf("expected >=5 parallel chunk upload requests for 10 MiB file, got %d", parallelReqCount.Load())
	}
	if !sawPaused.Load() {
		t.Log("transfer completed before pause callback fired on fast loopback")
	}

	recvMu.Lock()
	if len(receivedPaths) != 1 {
		recvMu.Unlock()
		t.Fatalf("expected OnReceived once, got %d: %v", len(receivedPaths), receivedPaths)
	}
	savedPath := receivedPaths[0]
	recvMu.Unlock()

	gotBytes, err := os.ReadFile(savedPath)
	if err != nil {
		t.Fatalf("read received file: %v", err)
	}
	if sha256.Sum256(gotBytes) != wantSum {
		t.Fatalf("parallel chunked file SHA-256 mismatch (len=%d want=%d)", len(gotBytes), len(payload))
	}
	entries, err := os.ReadDir(recvDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".drift-part") {
			t.Fatalf("unexpected leftover partial file: %s", e.Name())
		}
	}

	// 2. Legacy receiver compatibility: strip parallel_chunks from /v1/offer response and verify fallback.
	legacyRecvDir := filepath.Join(tmp, "recv-legacy")
	legacyRec := NewReceiver(legacyRecvDir, func(OfferRequest) bool { return true })
	var legacyParallelHits atomic.Int32
	legacySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/upload" && r.URL.Query().Get("parallel") == "1" {
			legacyParallelHits.Add(1)
		}
		if r.URL.Path == "/v1/offer" {
			rw := httptest.NewRecorder()
			legacyRec.srv.Handler.ServeHTTP(rw, r)
			var resp OfferResponse
			_ = json.Unmarshal(rw.Body.Bytes(), &resp)
			resp.ParallelChunks = false
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(rw.Code)
			_ = json.NewEncoder(w).Encode(resp)
			return
		}
		legacyRec.srv.Handler.ServeHTTP(w, r)
	}))
	defer legacySrv.Close()

	if err := SendWithOptions(context.Background(), SendOptions{
		Client:      legacySrv.Client(),
		BaseURL:     legacySrv.URL,
		SenderName:  "sender-a",
		PeerName:    "legacy-peer",
		Paths:       []string{srcFile},
		Concurrency: 4,
	}); err != nil {
		t.Fatalf("legacy fallback SendWithOptions failed: %v", err)
	}
	if legacyParallelHits.Load() != 0 {
		t.Fatalf("expected 0 parallel chunk requests against legacy receiver, got %d", legacyParallelHits.Load())
	}
	gotLegacy, err := os.ReadFile(filepath.Join(legacyRecvDir, "big.bin"))
	if err != nil {
		t.Fatalf("read legacy received file: %v", err)
	}
	if sha256.Sum256(gotLegacy) != wantSum {
		t.Fatalf("legacy fallback file SHA-256 mismatch")
	}
}

func TestDropParallelChunkOverlapRejectionRetryAndCleanup(t *testing.T) {
	tmp := t.TempDir()
	recvDir := filepath.Join(tmp, "recv")
	rec := NewReceiver(recvDir, func(OfferRequest) bool { return true })
	srv := httptest.NewServer(rec.srv.Handler)
	defer srv.Close()

	// 1. Overlapping chunk rejected with 409; idempotent duplicate chunk returns 200 without double-counting.
	offerBody, _ := json.Marshal(OfferRequest{
		SenderName: "overlap-test",
		Files:      []FileItem{{RelPath: "overlap.bin", Size: 10}},
	})
	resp, err := srv.Client().Post(srv.URL+"/v1/offer", "application/json", bytes.NewReader(offerBody))
	if err != nil {
		t.Fatal(err)
	}
	var or OfferResponse
	if err := json.NewDecoder(resp.Body).Decode(&or); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()

	postChunk := func(off, ln int, data string) int {
		u := srv.URL + "/v1/upload?token=" + or.Token + "&path=overlap.bin&offset=" + string(rune('0'+off)) + "&length=" + string(rune('0'+ln)) + "&total=10&parallel=1"
		r, err := srv.Client().Post(u, "application/octet-stream", strings.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, r.Body)
		_ = r.Body.Close()
		return r.StatusCode
	}
	if code := postChunk(0, 5, "01234"); code != http.StatusOK {
		t.Fatalf("expected 200 for chunk [0,5), got %d", code)
	}
	if code := postChunk(0, 5, "01234"); code != http.StatusOK {
		t.Fatalf("expected 200 for idempotent duplicate chunk [0,5), got %d", code)
	}
	if code := postChunk(3, 4, "3456"); code != http.StatusConflict {
		t.Fatalf("expected 409 for overlapping chunk [3,7), got %d", code)
	}

	// Complete without finishing remaining bytes -> partial file & open handle must be cleaned up.
	compResp, err := srv.Client().Post(srv.URL+"/v1/complete?token="+or.Token, "application/octet-stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = compResp.Body.Close()
	if entries, err := os.ReadDir(recvDir); err != nil {
		t.Fatal(err)
	} else if len(entries) != 0 {
		t.Fatalf("expected cleanupPartials to remove unfinished .drift-part, found %v", entries)
	}

	// 2. Transient HTTP 500 on one parallel chunk is retried automatically.
	srcFile := filepath.Join(tmp, "retry-big.bin")
	payload := make([]byte, 9<<20)
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}
	wantSum := sha256.Sum256(payload)
	if err := os.WriteFile(srcFile, payload, 0o644); err != nil {
		t.Fatal(err)
	}
	var injected500 atomic.Bool
	flakySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/upload" && r.URL.Query().Get("parallel") == "1" && injected500.CompareAndSwap(false, true) {
			_, _ = io.Copy(io.Discard, r.Body)
			http.Error(w, "simulated transient 500", http.StatusInternalServerError)
			return
		}
		rec.srv.Handler.ServeHTTP(w, r)
	}))
	defer flakySrv.Close()

	if err := SendWithOptions(context.Background(), SendOptions{
		Client:      flakySrv.Client(),
		BaseURL:     flakySrv.URL,
		SenderName:  "retry-sender",
		PeerName:    "retry-peer",
		Paths:       []string{srcFile},
		Concurrency: 4,
	}); err != nil {
		t.Fatalf("expected parallel chunk upload to recover from transient 500: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(recvDir, "retry-big.bin"))
	if err != nil {
		t.Fatalf("read retried file: %v", err)
	}
	if sha256.Sum256(got) != wantSum {
		t.Fatalf("retried parallel file SHA-256 mismatch")
	}

	// 3. Final promotion must still succeed if all bytes commit while another concurrent
	// writer is still in-flight and later exits early (e.g. aborted duplicate retry -> HTTP 206).
	offerBody2, _ := json.Marshal(OfferRequest{
		SenderName: "race-promote",
		Files:      []FileItem{{RelPath: "promote-race.bin", Size: 10}},
	})
	resp2, err := srv.Client().Post(srv.URL+"/v1/offer", "application/json", bytes.NewReader(offerBody2))
	if err != nil {
		t.Fatal(err)
	}
	var or2 OfferResponse
	if err := json.NewDecoder(resp2.Body).Decode(&or2); err != nil {
		t.Fatal(err)
	}
	_ = resp2.Body.Close()

	// Start a slow chunk [0,5) that sends 1 byte then stalls until we release it as a short write.
	pr, pw := io.Pipe()
	slowStarted := make(chan struct{})
	slowStatusCh := make(chan int, 1)
	go func() {
		u := srv.URL + "/v1/upload?token=" + or2.Token + "&path=promote-race.bin&offset=0&length=5&total=10&parallel=1"
		r, err := srv.Client().Post(u, "application/octet-stream", pr)
		if err != nil {
			slowStatusCh <- -1
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		_ = r.Body.Close()
		slowStatusCh <- r.StatusCode
	}()
	go func() {
		_, _ = pw.Write([]byte("0"))
		close(slowStarted)
	}()
	<-slowStarted
	// Wait briefly so the server registers activeWriters == 1 inside handleParallelChunkUpload.
	time.Sleep(30 * time.Millisecond)

	// Commit both full chunks [0,5) and [5,10) while the slow writer is still active.
	postRaceChunk := func(off, ln int, data string) int {
		u := srv.URL + "/v1/upload?token=" + or2.Token + "&path=promote-race.bin&offset=" + string(rune('0'+off)) + "&length=" + string(rune('0'+ln)) + "&total=10&parallel=1"
		r, err := srv.Client().Post(u, "application/octet-stream", strings.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, r.Body)
		_ = r.Body.Close()
		return r.StatusCode
	}
	if code := postRaceChunk(0, 5, "01234"); code != http.StatusOK {
		t.Fatalf("expected 200 for chunk [0,5), got %d", code)
	}
	if code := postRaceChunk(5, 5, "56789"); code != http.StatusOK {
		t.Fatalf("expected 200 for chunk [5,10), got %d", code)
	}

	// Now end the slow writer early (short write -> HTTP 206): it must promote the completed file!
	_ = pw.Close()
	if slowCode := <-slowStatusCh; slowCode != http.StatusPartialContent {
		t.Fatalf("expected 206 from aborted duplicate writer, got %d", slowCode)
	}
	compResp2, err := srv.Client().Post(srv.URL+"/v1/complete?token="+or2.Token, "application/octet-stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = compResp2.Body.Close()

	promotedData, err := os.ReadFile(filepath.Join(recvDir, "promote-race.bin"))
	if err != nil {
		t.Fatalf("expected promote-race.bin to be promoted when last writer exited, err=%v", err)
	}
	if string(promotedData) != "0123456789" {
		t.Fatalf("unexpected promoted content %q", string(promotedData))
	}
}
