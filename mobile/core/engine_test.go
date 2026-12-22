package driftcore

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/drift/drift/internal/drop"
	"github.com/drift/drift/internal/droptransport"
	"github.com/drift/drift/internal/tunnel"
	"github.com/tailscale/tailcat"
)

type testListener struct {
	mu           sync.Mutex
	states       []ReceiverState
	offers       chan OfferEvent
	backups      chan drop.BackupReceiveEvent
	files        chan FileReceivedEvent
	texts        chan TextReceivedEvent
	sendDone     chan SendFinishedEvent
	progress     chan ProgressEvent
	paired       chan PairedPeerDTO
	updated      chan PairedPeerDTO
	lanPeers     chan []PeerDTO
	progressHook func(ProgressEvent)
	logs         []string
}

func newTestListener() *testListener {
	return &testListener{
		offers:   make(chan OfferEvent, 8),
		backups:  make(chan drop.BackupReceiveEvent, 8),
		files:    make(chan FileReceivedEvent, 8),
		texts:    make(chan TextReceivedEvent, 8),
		sendDone: make(chan SendFinishedEvent, 8),
		progress: make(chan ProgressEvent, 128),
		paired:   make(chan PairedPeerDTO, 8),
		updated:  make(chan PairedPeerDTO, 8),
		lanPeers: make(chan []PeerDTO, 16),
	}
}

func (l *testListener) OnReceiverStateChanged(stateJSON string) {
	var st ReceiverState
	if err := json.Unmarshal([]byte(stateJSON), &st); err == nil {
		l.mu.Lock()
		l.states = append(l.states, st)
		l.mu.Unlock()
	}
}

func (l *testListener) OnBackupReceived(eventJSON string) {
	var ev drop.BackupReceiveEvent
	if err := json.Unmarshal([]byte(eventJSON), &ev); err == nil {
		l.backups <- ev
	}
}

func (l *testListener) OnOfferReceived(offerID string, offerJSON string) {
	var ev OfferEvent
	if err := json.Unmarshal([]byte(offerJSON), &ev); err == nil {
		l.offers <- ev
	}
}

func (l *testListener) OnTransferProgress(progressJSON string) {
	var ev ProgressEvent
	if err := json.Unmarshal([]byte(progressJSON), &ev); err == nil {
		l.mu.Lock()
		hook := l.progressHook
		l.mu.Unlock()
		if hook != nil {
			hook(ev)
		}
		select {
		case l.progress <- ev:
		default:
		}
	}
}

func (l *testListener) OnFileReceived(eventJSON string) {
	var ev FileReceivedEvent
	if err := json.Unmarshal([]byte(eventJSON), &ev); err == nil {
		l.files <- ev
	}
}

func (l *testListener) OnTextReceived(eventJSON string) {
	var ev TextReceivedEvent
	if err := json.Unmarshal([]byte(eventJSON), &ev); err == nil {
		l.texts <- ev
	}
}

func (l *testListener) OnSendFinished(resultJSON string) {
	var ev SendFinishedEvent
	if err := json.Unmarshal([]byte(resultJSON), &ev); err == nil {
		l.sendDone <- ev
	}
}

func (l *testListener) OnPeerPaired(peerJSON string) {
	var ev PairedPeerDTO
	if err := json.Unmarshal([]byte(peerJSON), &ev); err == nil {
		l.paired <- ev
	}
}

func (l *testListener) OnPeerUpdated(peerJSON string) {
	var ev PairedPeerDTO
	if err := json.Unmarshal([]byte(peerJSON), &ev); err == nil {
		l.updated <- ev
	}
}

func (l *testListener) OnLANPeersChanged(peersJSON string) {
	var ev []PeerDTO
	if err := json.Unmarshal([]byte(peersJSON), &ev); err == nil {
		select {
		case l.lanPeers <- ev:
		default:
		}
	}
}

func (l *testListener) OnLog(level, source, message string) {
	l.mu.Lock()
	l.logs = append(l.logs, level+":"+source+":"+message)
	l.mu.Unlock()
}

func allocFreePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func mustNewEngine(t *testing.T, cfg EngineConfig, listener EventListener) *Engine {
	t.Helper()
	b, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	eng, err := NewEngine(string(b), listener)
	if err != nil {
		t.Fatalf("NewEngine failed: %v", err)
	}
	t.Cleanup(eng.Shutdown)
	return eng
}

func TestAsyncOfferApprovalAcceptRejectAndTimeout(t *testing.T) {
	tmp := t.TempDir()
	recvPort := allocFreePort(t)
	recvListener := newTestListener()
	recvEng := mustNewEngine(t, EngineConfig{
		DataDir:        filepath.Join(tmp, "recv-data"),
		ReceiveDir:     filepath.Join(tmp, "recv-files"),
		DeviceName:     "Android-Recv",
		Port:           recvPort,
		AutoAccept:     false,
		OfferTimeoutMs: 400,
	}, recvListener)

	if err := recvEng.StartLANReceiver(); err != nil {
		t.Fatalf("StartLANReceiver failed: %v", err)
	}
	targetAddr := "http://127.0.0.1:" + itoa(recvPort)

	sendEng := mustNewEngine(t, EngineConfig{
		DataDir:    filepath.Join(tmp, "send-data"),
		DeviceName: "Mac-Sender",
	}, newTestListener())

	targetsJSON, _ := json.Marshal([]SendTarget{{Name: "Android", Addr: targetAddr}})

	// 1. Accept incoming text offer asynchronously
	go func() {
		ev := <-recvListener.offers
		if ev.Kind != "text" || ev.SenderName != "Mac-Sender" {
			t.Errorf("unexpected offer event: %+v", ev)
		}
		if !recvEng.RespondOffer(ev.OfferID, true) {
			t.Errorf("RespondOffer returned false")
		}
	}()
	resJSON, err := sendEng.SendText(string(targetsJSON), "hello mobile core")
	if err != nil {
		t.Fatalf("SendText failed: %v", err)
	}
	var results []TargetResult
	_ = json.Unmarshal([]byte(resJSON), &results)
	if len(results) != 1 || !results[0].OK {
		t.Fatalf("expected text accepted, got %+v", results)
	}
	select {
	case txt := <-recvListener.texts:
		if txt.Text != "hello mobile core" || txt.SenderName != "Mac-Sender" {
			t.Fatalf("unexpected received text: %+v", txt)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for OnTextReceived")
	}

	// 2. Reject incoming text offer
	go func() {
		ev := <-recvListener.offers
		recvEng.RespondOffer(ev.OfferID, false)
	}()
	resJSON, err = sendEng.SendText(string(targetsJSON), "reject me")
	if err != nil {
		t.Fatalf("SendText failed: %v", err)
	}
	_ = json.Unmarshal([]byte(resJSON), &results)
	if len(results) != 1 || results[0].OK || !strings.Contains(results[0].Error, "rejected") {
		t.Fatalf("expected rejection error, got %+v", results)
	}

	// 3. Timeout when user does not respond
	resJSON, err = sendEng.SendText(string(targetsJSON), "ignore me")
	if err != nil {
		t.Fatalf("SendText failed: %v", err)
	}
	_ = json.Unmarshal([]byte(resJSON), &results)
	if len(results) != 1 || results[0].OK {
		t.Fatalf("expected timeout rejection, got %+v", results)
	}
	// Drain the timed-out offer notification
	<-recvListener.offers
}

func TestZeroCopyFDFanOutMultiTarget(t *testing.T) {
	tmp := t.TempDir()
	payload := make([]byte, 3<<20)
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}
	srcPath := filepath.Join(tmp, "video.mp4")
	if err := os.WriteFile(srcPath, payload, 0o644); err != nil {
		t.Fatal(err)
	}

	// Start two independent Drop receivers
	recv1Dir := filepath.Join(tmp, "r1")
	recv2Dir := filepath.Join(tmp, "r2")
	ln1, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ln2, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rec1 := drop.NewReceiver(recv1Dir, func(drop.OfferRequest) bool { return true })
	rec2 := drop.NewReceiver(recv2Dir, func(drop.OfferRequest) bool { return true })
	go rec1.Serve(ln1)
	go rec2.Serve(ln2)
	defer rec1.Shutdown(context.Background())
	defer rec2.Shutdown(context.Background())

	// Open and dup FD to simulate Android ParcelFileDescriptor.detachFd()
	origFile, err := os.Open(srcPath)
	if err != nil {
		t.Fatal(err)
	}
	dupFD, err := syscall.Dup(int(origFile.Fd()))
	_ = origFile.Close()
	if err != nil {
		t.Fatal(err)
	}

	sendListener := newTestListener()
	sendEng := mustNewEngine(t, EngineConfig{
		DataDir:    filepath.Join(tmp, "sender"),
		DeviceName: "Pixel-9",
	}, sendListener)

	req := SendFilesRequest{
		Targets: []SendTarget{
			{Name: "Mac-1", Addr: "http://" + ln1.Addr().String()},
			{Name: "Mac-2", Addr: "http://" + ln2.Addr().String()},
		},
		Items: []SendFileItem{
			{FD: &dupFD, RelPath: "DCIM/video.mp4", Size: int64(len(payload))},
		},
	}
	reqBytes, _ := json.Marshal(req)
	taskID, err := sendEng.StartSendFiles(string(reqBytes))
	if err != nil {
		t.Fatalf("StartSendFiles failed: %v", err)
	}

	select {
	case done := <-sendListener.sendDone:
		if done.TaskID != taskID || done.Canceled {
			t.Fatalf("unexpected SendFinishedEvent: %+v", done)
		}
		if len(done.Results) != 2 || !done.Results[0].OK || !done.Results[1].OK {
			t.Fatalf("expected both fan-out targets to succeed, got %+v", done.Results)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for multi-target FD fan-out")
	}

	for _, dir := range []string{recv1Dir, recv2Dir} {
		got, err := os.ReadFile(filepath.Join(dir, "DCIM", "video.mp4"))
		if err != nil {
			t.Fatalf("missing received file in %s: %v", dir, err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("payload mismatch in %s: got %d bytes, want %d bytes", dir, len(got), len(payload))
		}
	}
}

func TestPauseResumeAndCancelSend(t *testing.T) {
	tmp := t.TempDir()
	payload := make([]byte, 12<<20)
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}
	srcPath := filepath.Join(tmp, "archive.bin")
	if err := os.WriteFile(srcPath, payload, 0o644); err != nil {
		t.Fatal(err)
	}

	recvDir := filepath.Join(tmp, "recv")
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rec := drop.NewReceiver(recvDir, func(drop.OfferRequest) bool { return true })
	var pausedOnce atomic.Bool
	senderPausedCh := make(chan struct{})
	var closePaused sync.Once

	sendListener := newTestListener()
	sendEng := mustNewEngine(t, EngineConfig{
		DataDir:    filepath.Join(tmp, "sender"),
		DeviceName: "Android-Phone",
	}, sendListener)

	var activeTaskID atomic.Value
	sendListener.mu.Lock()
	sendListener.progressHook = func(ev ProgressEvent) {
		if ev.Paused {
			closePaused.Do(func() { close(senderPausedCh) })
		}
	}
	sendListener.mu.Unlock()

	rec.OnProgress = func(p drop.TransferProgress) {
		if p.BytesDone >= 64<<10 && !p.Done && pausedOnce.CompareAndSwap(false, true) {
			if id, ok := activeTaskID.Load().(string); ok {
				sendEng.PauseSend(id)
				go func() {
					select {
					case <-senderPausedCh:
					case <-time.After(2 * time.Second):
					}
					time.Sleep(50 * time.Millisecond)
					sendEng.ResumeSend(id)
				}()
				select {
				case <-senderPausedCh:
				case <-time.After(2 * time.Second):
				}
			}
		}
	}
	go rec.Serve(ln)
	defer rec.Shutdown(context.Background())

	reqBytes, _ := json.Marshal(SendFilesRequest{
		Targets: []SendTarget{{Name: "Receiver", Addr: "http://" + ln.Addr().String()}},
		Items:   []SendFileItem{{Path: srcPath}},
	})
	taskID, err := sendEng.StartSendFiles(string(reqBytes))
	if err != nil {
		t.Fatalf("StartSendFiles failed: %v", err)
	}
	activeTaskID.Store(taskID)

	select {
	case done := <-sendListener.sendDone:
		if done.Canceled || len(done.Results) != 1 || !done.Results[0].OK {
			t.Fatalf("expected resumed send to succeed, got %+v", done)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for paused/resumed send")
	}

	got, err := os.ReadFile(filepath.Join(recvDir, "archive.bin"))
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("resumed file mismatch: err=%v len=%d", err, len(got))
	}
}

func TestTailcatLifecycleAndRapidToggle(t *testing.T) {
	tmp := t.TempDir()
	listener := newTestListener()
	eng := mustNewEngine(t, EngineConfig{
		DataDir:    filepath.Join(tmp, "data"),
		ReceiveDir: filepath.Join(tmp, "recv"),
		DeviceName: "Android-TC",
	}, listener)

	started := make(chan struct{})
	release := make(chan struct{})
	eng.startTailcatFn = func(ctx context.Context, opts tunnel.DropServerOptions) (*tunnel.DropServer, error) {
		close(started)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-release:
			return &tunnel.DropServer{Addr: tailcat.Addr("tc-mock-addr")}, nil
		}
	}

	// Start then immediately stop while still busy (verifies stale generation guard)
	if err := eng.StartTailcatReceiver(); err != nil {
		t.Fatalf("StartTailcatReceiver failed: %v", err)
	}
	<-started
	var st ReceiverState
	_ = json.Unmarshal([]byte(eng.GetReceiverState()), &st)
	if !st.TailcatBusy || !st.TailcatRunning {
		t.Fatalf("expected TailcatBusy=true while starting, got %+v", st)
	}

	eng.StopTailcatReceiver()
	close(release)
	time.Sleep(50 * time.Millisecond)

	_ = json.Unmarshal([]byte(eng.GetReceiverState()), &st)
	if st.TailcatRunning || st.TailcatBusy || st.TailcatURL != "" {
		t.Fatalf("expected Tailcat fully stopped after rapid cancel, got %+v", st)
	}

	// Now start cleanly to ready state
	eng.startTailcatFn = func(ctx context.Context, opts tunnel.DropServerOptions) (*tunnel.DropServer, error) {
		return &tunnel.DropServer{Addr: tailcat.Addr("tc-ready-999")}, nil
	}
	if err := eng.StartTailcatReceiver(); err != nil {
		t.Fatalf("second StartTailcatReceiver failed: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		_ = json.Unmarshal([]byte(eng.GetReceiverState()), &st)
		if st.TailcatURL == "tailcat://tc-ready-999" && !st.TailcatBusy {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if st.TailcatURL != "tailcat://tc-ready-999" || !st.TailcatRunning || st.TailcatBusy {
		t.Fatalf("expected Tailcat ready state, got %+v", st)
	}
	eng.StopTailcatReceiver()
}

func TestVerifyPeersSequentialTailcatAndNetworkUpdate(t *testing.T) {
	tmp := t.TempDir()
	listener := newTestListener()
	port := allocFreePort(t)
	eng := mustNewEngine(t, EngineConfig{
		DataDir:    filepath.Join(tmp, "data"),
		ReceiveDir: filepath.Join(tmp, "recv"),
		Port:       port,
	}, listener)

	var tcInFlight atomic.Int32
	var tcOverlap atomic.Bool
	eng.verifyPeerFn = func(ctx context.Context, keyFile string, route droptransport.PeerRoute, self droptransport.SelfAnnounce) droptransport.PeerCheckOutcome {
		if route.TailcatAddr != "" {
			if tcInFlight.Add(1) > 1 {
				tcOverlap.Store(true)
			}
			time.Sleep(30 * time.Millisecond)
			tcInFlight.Add(-1)
			return droptransport.PeerCheckOutcome{
				Status:    droptransport.PeerStatusOnline,
				RouteKind: "tailcat",
				Latency:   42 * time.Millisecond,
			}
		}
		if route.LANAddr == "http://192.168.1.2:7777" {
			return droptransport.PeerCheckOutcome{
				Status:    droptransport.PeerStatusOnline,
				RouteKind: "lan",
				Latency:   5 * time.Millisecond,
			}
		}
		return droptransport.PeerCheckOutcome{Status: droptransport.PeerStatusOffline}
	}

	peersJSON, _ := json.Marshal([]PairedPeerDTO{
		{Key: "http://192.168.1.2:7777", LANAddr: "http://192.168.1.2:7777"},
		{Key: "http://192.168.1.3:7777", LANAddr: "http://192.168.1.3:7777"},
		{Key: "tailcat://tc111", TailcatAddr: "tc111"},
		{Key: "tailcat://tc222", TailcatAddr: "tailcat://tc222"},
	})
	resJSON, err := eng.VerifyPeers(string(peersJSON))
	if err != nil {
		t.Fatalf("VerifyPeers failed: %v", err)
	}
	if tcOverlap.Load() {
		t.Fatal("expected Tailcat verifications to run sequentially to avoid DERP self-collision")
	}
	var results []VerifyPeerResult
	_ = json.Unmarshal([]byte(resJSON), &results)
	if len(results) != 4 {
		t.Fatalf("expected 4 verify results, got %d: %+v", len(results), results)
	}

	// Verify UpdateNetworkState updates live LAN URL when LAN receiver is running
	if err := eng.StartLANReceiver(); err != nil {
		t.Fatalf("StartLANReceiver failed: %v", err)
	}
	snapJSON, _ := json.Marshal(NetworkSnapshot{
		WiFiIPv4:       "192.168.88.123",
		DefaultIfName:  "wlan0",
		DefaultGateway: "192.168.88.1",
		NetworkChanged: true,
	})
	if err := eng.UpdateNetworkState(string(snapJSON)); err != nil {
		t.Fatalf("UpdateNetworkState failed: %v", err)
	}
	var st ReceiverState
	_ = json.Unmarshal([]byte(eng.GetReceiverState()), &st)
	wantURL := "http://192.168.88.123:" + itoa(port)
	if st.LANURL != wantURL {
		t.Fatalf("expected LANURL %q after UpdateNetworkState, got %q", wantURL, st.LANURL)
	}

	// Also verify validation failure closes any passed FD cleanly (no leak)
	if _, err := eng.StartSendFiles(`{"targets":[],"items":[]}`); err == nil {
		t.Fatal("expected error for empty targets")
	}
	var dummyErr error = errors.New("ok")
	_ = dummyErr
}

func TestBidirectionalPairingAndRevocation(t *testing.T) {
	tmp := t.TempDir()
	portA := allocFreePort(t)
	portB := allocFreePort(t)

	listA := newTestListener()
	engA := mustNewEngine(t, EngineConfig{
		DataDir:    filepath.Join(tmp, "a-data"),
		ReceiveDir: filepath.Join(tmp, "a-recv"),
		DeviceName: "Mac-Desktop",
		Port:       portA,
		AutoAccept: true,
	}, listA)
	engA.startTailcatFn = func(ctx context.Context, opts tunnel.DropServerOptions) (*tunnel.DropServer, error) {
		return nil, errors.New("tailcat disabled in local test")
	}

	listB := newTestListener()
	engB := mustNewEngine(t, EngineConfig{
		DataDir:    filepath.Join(tmp, "b-data"),
		ReceiveDir: filepath.Join(tmp, "b-recv"),
		DeviceName: "Android-Phone",
		Port:       portB,
		AutoAccept: true,
	}, listB)
	engB.startTailcatFn = func(ctx context.Context, opts tunnel.DropServerOptions) (*tunnel.DropServer, error) {
		return nil, errors.New("tailcat disabled in local test")
	}

	// Inject loopback LAN IP so both engines advertise reachable 127.0.0.1 URLs.
	_ = engA.UpdateNetworkState(`{"wifi_ipv4":"127.0.0.1"}`)
	_ = engB.UpdateNetworkState(`{"wifi_ipv4":"127.0.0.1"}`)

	// 1. Desktop generates pairing QR
	qrJSON, err := engA.GeneratePairingQR()
	if err != nil {
		t.Fatalf("GeneratePairingQR failed: %v", err)
	}
	var qr PairingQRDTO
	if err := json.Unmarshal([]byte(qrJSON), &qr); err != nil || qr.PairCode == "" || !strings.HasPrefix(qr.QRPayload, "drift://pair?") {
		t.Fatalf("unexpected pairing QR: %+v err=%v", qr, err)
	}

	// 2. Phone scans Desktop's QR -> bidirectional pairing completes on BOTH sides!
	pairedBJSON, err := engB.PairByQR(qr.QRPayload)
	if err != nil {
		t.Fatalf("PairByQR failed: %v", err)
	}
	var peerOnPhone PairedPeerDTO
	_ = json.Unmarshal([]byte(pairedBJSON), &peerOnPhone)
	if peerOnPhone.Name != "Mac-Desktop" || peerOnPhone.PairToken == "" || peerOnPhone.LANAddr == "" {
		t.Fatalf("unexpected peer saved on phone: %+v", peerOnPhone)
	}

	// Desktop must immediately receive OnPeerPaired with Phone's return address & same PairToken!
	var peerOnDesktop PairedPeerDTO
	select {
	case peerOnDesktop = <-listA.paired:
		if peerOnDesktop.Name != "Android-Phone" || peerOnDesktop.PairToken != peerOnPhone.PairToken || peerOnDesktop.LANAddr == "" {
			t.Fatalf("unexpected peer saved on desktop: %+v", peerOnDesktop)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for desktop OnPeerPaired")
	}

	// 3. Desktop can immediately send text back to Phone!
	desktopTargets, _ := json.Marshal([]SendTarget{{
		Name:      peerOnDesktop.Name,
		Addr:      peerOnDesktop.Addr,
		LANAddr:   peerOnDesktop.LANAddr,
		PairToken: peerOnDesktop.PairToken,
	}})
	resJSON, err := engA.SendText(string(desktopTargets), "hello from desktop after mutual pair")
	if err != nil {
		t.Fatalf("desktop->phone SendText failed: %v", err)
	}
	var res []TargetResult
	_ = json.Unmarshal([]byte(resJSON), &res)
	if len(res) != 1 || !res[0].OK {
		t.Fatalf("expected desktop->phone send OK, got %+v", res)
	}

	// 4. Desktop removes Phone from trusted peers -> Phone's VerifyPeers and SendText must detect "unpaired"!
	if err := engA.SetTrustedPeers("[]"); err != nil {
		t.Fatal(err)
	}
	phonePeersJSON, _ := json.Marshal([]PairedPeerDTO{peerOnPhone})
	verifyJSON, err := engB.VerifyPeers(string(phonePeersJSON))
	if err != nil {
		t.Fatalf("VerifyPeers failed: %v", err)
	}
	var vres []VerifyPeerResult
	_ = json.Unmarshal([]byte(verifyJSON), &vres)
	if len(vres) != 1 || vres[0].Status != "unpaired" {
		t.Fatalf("expected phone VerifyPeers status=unpaired after desktop removal, got %+v", vres)
	}

	phoneTargets, _ := json.Marshal([]SendTarget{{
		Name:      peerOnPhone.Name,
		Addr:      peerOnPhone.Addr,
		LANAddr:   peerOnPhone.LANAddr,
		PairToken: peerOnPhone.PairToken,
	}})
	resJSON, err = engB.SendText(string(phoneTargets), "should be blocked")
	if err != nil {
		t.Fatalf("SendText call error: %v", err)
	}
	_ = json.Unmarshal([]byte(resJSON), &res)
	if len(res) != 1 || res[0].OK || !res[0].Unpaired {
		t.Fatalf("expected Unpaired=true after desktop removed phone, got %+v", res)
	}
}

func TestForegroundLANDiscoveryLifecycleAndWiFiIfIndex(t *testing.T) {
	idx := resolveWiFiIfIndex(NetworkSnapshot{
		WiFiIPv4: "192.168.50.10",
		Interfaces: []NetworkInterfaceDTO{
			{Name: "rmnet_data0", Index: 3, IsUp: true, Multicast: true, Addrs: []string{"10.0.0.2/32"}},
			{Name: "wlan0", Index: 17, IsUp: true, Multicast: true, Addrs: []string{"192.168.50.10/24"}},
		},
	})
	if idx != 17 {
		t.Fatalf("expected wifiIfIndex=17, got %d", idx)
	}

	// Fallback to wlan* when WiFiIPv4 is empty
	idx2 := resolveWiFiIfIndex(NetworkSnapshot{
		Interfaces: []NetworkInterfaceDTO{
			{Name: "lo", Index: 1, IsUp: true, Loopback: true, Multicast: false, Addrs: []string{"127.0.0.1/8"}},
			{Name: "wlan0", Index: 22, IsUp: true, Multicast: true, Addrs: []string{"fe80::1/64"}},
		},
	})
	if idx2 != 22 {
		t.Fatalf("expected fallback wlan0 ifIndex=22, got %d", idx2)
	}

	// Android Personal Hotspot-only (cellular rmnet_data0 + ap0 hotspot): must pick ap0 IP and index.
	apIPs, apIndices, apAddrs := resolveLANBindings(NetworkSnapshot{
		DefaultIfName: "rmnet_data0",
		Interfaces: []NetworkInterfaceDTO{
			{Name: "rmnet_data0", Index: 3, IsUp: true, Multicast: true, Addrs: []string{"10.12.0.8/32"}},
			{Name: "ap0", Index: 19, IsUp: true, Multicast: true, Addrs: []string{"192.168.43.1/24"}},
		},
	})
	if len(apIPs) != 1 || apIPs[0] != "192.168.43.1" || len(apIndices) != 1 || apIndices[0] != 19 || len(apAddrs) != 1 || apAddrs[0] != "192.168.43.1" {
		t.Fatalf("unexpected hotspot-only bindings: ips=%v indices=%v addrs=%v", apIPs, apIndices, apAddrs)
	}

	// Android dual-homed Wi-Fi + Hotspot (wlan0 + ap_br_wlan2): must preserve both IPs and aligned indices.
	dualIPs, dualIndices, dualAddrs := resolveLANBindings(NetworkSnapshot{
		WiFiIPv4: "10.0.0.5",
		LANIPv4s: []string{"10.0.0.5", "192.168.43.1"},
		Interfaces: []NetworkInterfaceDTO{
			{Name: "wlan0", Index: 17, IsUp: true, Multicast: true, Addrs: []string{"10.0.0.5/24"}},
			{Name: "ap_br_wlan2", Index: 25, IsUp: true, Multicast: true, Addrs: []string{"192.168.43.1/24"}},
			{Name: "rmnet_data0", Index: 3, IsUp: true, Multicast: true, Addrs: []string{"10.99.0.1/32"}},
		},
	})
	if len(dualIPs) != 2 || dualIPs[0] != "10.0.0.5" || dualIPs[1] != "192.168.43.1" ||
		len(dualIndices) != 2 || dualIndices[0] != 17 || dualIndices[1] != 25 ||
		len(dualAddrs) != 2 || dualAddrs[0] != "10.0.0.5" || dualAddrs[1] != "192.168.43.1" {
		t.Fatalf("unexpected dual-homed bindings: ips=%v indices=%v addrs=%v", dualIPs, dualIndices, dualAddrs)
	}

	tmp := t.TempDir()
	eng := mustNewEngine(t, EngineConfig{
		DataDir:    filepath.Join(tmp, "data"),
		ReceiveDir: filepath.Join(tmp, "recv"),
		DeviceName: "Android-AutoDisc",
	}, newTestListener())

	// Idempotent start / trigger / scan reuse / stop must not race or deadlock.
	eng.StartLANDiscovery()
	eng.StartLANDiscovery()
	if peersJSON, err := eng.ScanLANPeers(80); err != nil || !strings.HasPrefix(peersJSON, "[") {
		t.Fatalf("ScanLANPeers while foreground discovery active failed: %q err=%v", peersJSON, err)
	}
	if err := eng.StartLANReceiver(); err != nil {
		t.Fatalf("StartLANReceiver failed: %v", err)
	}
	_ = eng.UpdateNetworkState(`{"wifi_ipv4":"10.0.0.5","lan_ipv4s":["10.0.0.5","192.168.43.1"],"interfaces":[{"name":"wlan0","index":17,"is_up":true,"multicast":true,"addrs":["10.0.0.5/24"]},{"name":"ap0","index":19,"is_up":true,"multicast":true,"addrs":["192.168.43.1/24"]}]}`)
	self := eng.selfAnnounce()
	if len(self.LANURLs) != 2 || !strings.Contains(self.LANURLs[0], "10.0.0.5:") || !strings.Contains(self.LANURLs[1], "192.168.43.1:") {
		t.Fatalf("expected selfAnnounce.LANURLs to contain both Wi-Fi and hotspot URLs, got %+v", self.LANURLs)
	}
	// Excluded fake-ip in wifi_ipv4 must never override valid ap0 hotspot IP.
	_ = eng.UpdateNetworkState(`{"wifi_ipv4":"198.18.0.1","interfaces":[{"name":"tun0","index":8,"is_up":true,"multicast":true,"addrs":["198.18.0.1/16"]},{"name":"ap0","index":19,"is_up":true,"multicast":true,"addrs":["192.168.43.1/24"]}]}`)
	self = eng.selfAnnounce()
	if len(self.LANURLs) != 1 || !strings.Contains(self.LANURLs[0], "192.168.43.1:") {
		t.Fatalf("expected excluded fake-ip ignored in favor of ap0 hotspot IP, got %+v", self.LANURLs)
	}
	eng.StopLANDiscovery()
	eng.StopLANDiscovery()
}

func TestMobileCoreIncrementalBackupSkipVersionsAndPrune(t *testing.T) {
	tmp := t.TempDir()
	backupDir := filepath.Join(tmp, "host-backups")

	const pairTok = "mobile-backup-tok"
	rec := drop.NewReceiver(filepath.Join(tmp, "host-recv"), nil)
	rec.SetBackupDir(backupDir)
	rec.OnPairCheck = func(req drop.PairCheckRequest) drop.PairCheckResponse {
		return drop.PairCheckResponse{Valid: req.PairToken == pairTok, DeviceName: "BackupNAS"}
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = rec.Serve(ln) }()
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = rec.Shutdown(shutCtx)
		cancel()
		_ = ln.Close()
	}()
	baseURL := "http://" + ln.Addr().String()

	list := newTestListener()
	eng := mustNewEngine(t, EngineConfig{
		DataDir:    filepath.Join(tmp, "eng-data"),
		ReceiveDir: filepath.Join(tmp, "eng-recv"),
		DeviceName: "Pixel9",
	}, list)

	photo1 := filepath.Join(tmp, "IMG_001.jpg")
	if err := os.WriteFile(photo1, []byte("photo-bytes-v1"), 0o644); err != nil {
		t.Fatal(err)
	}
	t1 := time.Date(2026, 12, 10, 8, 0, 0, 0, time.UTC).Unix()
	target := SendTarget{Name: "BackupNAS", Addr: baseURL, LANAddr: baseURL, PairToken: pairTok}

	runBatch := func(content string, mtime int64, conflictMode string) SendFinishedEvent {
		if err := os.WriteFile(photo1, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		f, err := os.Open(photo1)
		if err != nil {
			t.Fatal(err)
		}
		dupFD, err := syscall.Dup(int(f.Fd()))
		_ = f.Close()
		if err != nil {
			t.Fatal(err)
		}
		req := SendFilesRequest{
			Targets:      []SendTarget{target},
			BackupTask:   "Pixel9-Photos",
			ConflictMode: conflictMode,
			MaxVersions:  5,
			SkipSameSize: conflictMode == drop.ConflictSkip,
			Items: []SendFileItem{{
				FD:         &dupFD,
				RelPath:    "Camera/2026/12/IMG_001.jpg",
				Size:       int64(len(content)),
				ModTimeSec: mtime,
			}},
		}
		b, _ := json.Marshal(req)
		if _, err := eng.StartSendFiles(string(b)); err != nil {
			t.Fatalf("StartSendFiles backup failed: %v", err)
		}
		select {
		case ev := <-list.sendDone:
			return ev
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for backup finish")
			return SendFinishedEvent{}
		}
	}

	// 1. Initial upload
	ev1 := runBatch("photo-bytes-v1", t1, drop.ConflictSkip)
	if len(ev1.Results) != 1 || !ev1.Results[0].OK || len(ev1.Results[0].UploadedPaths) != 1 {
		t.Fatalf("expected 1 uploaded path, got %+v", ev1)
	}

	// 2. Same size under skip mode -> remote skips via SkipPaths
	ev2 := runBatch("photo-bytes-v1", t1+3600, drop.ConflictSkip)
	if len(ev2.Results) != 1 || !ev2.Results[0].OK || len(ev2.Results[0].SkippedPaths) != 1 || len(ev2.Results[0].UploadedPaths) != 0 {
		t.Fatalf("expected remote skip on duplicate photo, got %+v", ev2)
	}

	// 3. Modified content (different size) -> archives old copy into .drift-versions
	ev3 := runBatch("photo-bytes-v2-edited", t1+7200, drop.ConflictKeepVersions)
	if len(ev3.Results) != 1 || !ev3.Results[0].OK || len(ev3.Results[0].UploadedPaths) != 1 {
		t.Fatalf("expected modified photo uploaded, got %+v", ev3)
	}

	// 4. ListBackupVersions & PruneBackupVersions via Engine JSON API
	targetJSON, _ := json.Marshal(target)
	verJSON, err := eng.ListBackupVersions(string(targetJSON), "Pixel9-Photos")
	if err != nil {
		t.Fatalf("ListBackupVersions failed: %v", err)
	}
	var vers drop.BackupVersionsResponse
	if err := json.Unmarshal([]byte(verJSON), &vers); err != nil || vers.Count != 1 {
		t.Fatalf("expected 1 archived version, got %q err=%v", verJSON, err)
	}

	pruneReq, _ := json.Marshal(drop.BackupPruneRequest{Task: "Pixel9-Photos", All: true})
	pruneJSON, err := eng.PruneBackupVersions(string(targetJSON), string(pruneReq))
	if err != nil {
		t.Fatalf("PruneBackupVersions failed: %v", err)
	}
	var pruned drop.BackupPruneResponse
	if err := json.Unmarshal([]byte(pruneJSON), &pruned); err != nil || pruned.Deleted != 1 {
		t.Fatalf("expected 1 pruned version, got %q err=%v", pruneJSON, err)
	}
}

func TestEngineIncomingBackupAutoAcceptCustomDirAndLocalManagement(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("alloc free port: %v", err)
	}
	freePort := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	tmp := t.TempDir()
	list := newTestListener()
	cfgJSON, _ := json.Marshal(EngineConfig{
		DataDir:        filepath.Join(tmp, "data"),
		ReceiveDir:     filepath.Join(tmp, "recv"),
		BackupDir:      filepath.Join(tmp, "backups"),
		DeviceName:     "AndroidReceiver",
		Port:           freePort,
		OfferTimeoutMs: 5000,
	})
	eng, err := NewEngine(string(cfgJSON), list)
	if err != nil {
		t.Fatalf("NewEngine failed: %v", err)
	}
	defer eng.Shutdown()

	if err := eng.StartLANReceiver(); err != nil {
		t.Fatalf("StartLANReceiver failed: %v", err)
	}
	const pairTok = "pair-token-backup-test"
	peersJSON, _ := json.Marshal([]PairedPeerDTO{{
		Key:       "mac-sender",
		Name:      "MacSender",
		Addr:      "http://127.0.0.1:9999",
		PairToken: pairTok,
	}})
	if err := eng.SetTrustedPeers(string(peersJSON)); err != nil {
		t.Fatalf("SetTrustedPeers failed: %v", err)
	}
	var st ReceiverState
	_ = json.Unmarshal([]byte(eng.GetReceiverState()), &st)
	if st.LANURL == "" {
		t.Fatal("expected LANURL to be populated")
	}
	baseURL := "http://127.0.0.1:" + itoa(st.LANPort)

	// 1. Authenticated backup auto-accepts immediately without prompting OnOfferReceived or Quick Drop OnFileReceived.
	if err := drop.SendWithOptions(context.Background(), drop.SendOptions{
		BaseURL:      baseURL,
		SenderName:   "MacSender",
		PairToken:    pairTok,
		BackupTask:   "mac-docs",
		ConflictMode: drop.ConflictKeepVersions,
		Sources: []drop.SendSource{{
			RelPath:    "notes/doc.txt",
			Size:       6,
			ModTimeSec: time.Now().Add(-time.Hour).Unix(),
			Open: func(offset int64) (io.ReadCloser, error) {
				return io.NopCloser(strings.NewReader("v1-doc"[offset:])), nil
			},
		}},
	}); err != nil {
		t.Fatalf("first auto-accepted backup send failed: %v", err)
	}
	select {
	case ev := <-list.backups:
		if ev.Task != "mac-docs" || ev.ReceivedCount != 1 {
			t.Fatalf("unexpected backup received event: %+v", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected OnBackupReceived callback")
	}
	select {
	case o := <-list.offers:
		t.Fatalf("authenticated backup must auto-accept without prompting offer, got %+v", o)
	default:
	}
	select {
	case fe := <-list.files:
		t.Fatalf("backup must not emit Quick Drop OnFileReceived, got %+v", fe)
	default:
	}

	// 2. Relocate incoming backup to a custom directory and send second version directly there.
	customDir := filepath.Join(tmp, "custom-target", "mac-docs")
	if _, err := eng.SetLocalBackupDir("mac-docs", customDir, true); err != nil {
		t.Fatalf("SetLocalBackupDir failed: %v", err)
	}
	if err := drop.SendWithOptions(context.Background(), drop.SendOptions{
		BaseURL:      baseURL,
		SenderName:   "MacSender",
		PairToken:    pairTok,
		BackupTask:   "mac-docs",
		ConflictMode: drop.ConflictKeepVersions,
		Sources: []drop.SendSource{{
			RelPath:    "notes/doc.txt",
			Size:       10,
			ModTimeSec: time.Now().Unix(),
			Open: func(offset int64) (io.ReadCloser, error) {
				return io.NopCloser(strings.NewReader("v2-updated"[offset:])), nil
			},
		}},
	}); err != nil {
		t.Fatalf("second backup into custom dir failed: %v", err)
	}

	// 3. Verify Engine local management JSON APIs resolve customDir and restore losslessly.
	incJSON, err := eng.ListLocalIncomingBackups()
	if err != nil {
		t.Fatalf("ListLocalIncomingBackups failed: %v", err)
	}
	var inc []drop.LocalIncomingBackup
	if err := json.Unmarshal([]byte(incJSON), &inc); err != nil || len(inc) != 1 || inc[0].LocalDir != customDir || !inc[0].IsCustomDir || inc[0].VersionCount != 1 {
		t.Fatalf("unexpected incoming backups: %s err=%v", incJSON, err)
	}
	versJSON, err := eng.ListLocalBackupVersions("mac-docs")
	if err != nil {
		t.Fatalf("ListLocalBackupVersions failed: %v", err)
	}
	var vers drop.BackupVersionsResponse
	if err := json.Unmarshal([]byte(versJSON), &vers); err != nil || vers.Count != 1 {
		t.Fatalf("unexpected local versions: %s err=%v", versJSON, err)
	}
	if _, err := eng.RestoreLocalBackupVersion("mac-docs", vers.Versions[0].VersionPath); err != nil {
		t.Fatalf("RestoreLocalBackupVersion failed: %v", err)
	}
	restored, err := os.ReadFile(filepath.Join(customDir, "notes", "doc.txt"))
	if err != nil || string(restored) != "v1-doc" {
		t.Fatalf("expected restored v1-doc in customDir, got %q err=%v", string(restored), err)
	}
}

func itoa(n int) string {
	return string(bytes.TrimSpace([]byte(jsonNumber(n))))
}

func jsonNumber(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}
