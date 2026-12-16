package drop

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/rand"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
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

	if rWifi, rOther := lanInterfaceRank("en0", net.ParseIP("192.168.1.20").To4()), lanInterfaceRank("eth1", net.ParseIP("172.16.0.5").To4()); rWifi >= rOther {
		t.Fatalf("expected en0 192.168.1.20 rank (%d) < eth1 172.16.0.5 rank (%d)", rWifi, rOther)
	}
}
