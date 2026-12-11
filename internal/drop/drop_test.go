package drop

import (
	"bytes"
	"context"
	"crypto/rand"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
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
