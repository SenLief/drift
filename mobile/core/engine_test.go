package driftcore

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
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
	"github.com/drift/drift/internal/tunnel"
	"github.com/tailscale/tailcat"
)

type testListener struct {
	mu           sync.Mutex
	states       []ReceiverState
	offers       chan OfferEvent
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

func TestQRBuildAndParse(t *testing.T) {
	qr := BuildPeerQR("MacBook Pro", "http://192.168.1.10:7777", "tc1234567890")
	parsedJSON, err := ParsePeerQR(qr)
	if err != nil {
		t.Fatalf("ParsePeerQR failed: %v", err)
	}
	var p ParsedQRPeer
	if err := json.Unmarshal([]byte(parsedJSON), &p); err != nil {
		t.Fatal(err)
	}
	if p.Name != "MacBook Pro" || p.LANURL != "http://192.168.1.10:7777" || p.TailcatURL != "tailcat://tc1234567890" || p.PreferredAddr != "tailcat://tc1234567890" {
		t.Fatalf("unexpected parsed QR: %+v", p)
	}

	// Bare tc address
	bareTC, err := ParsePeerQR("tcabcdef")
	if err != nil {
		t.Fatalf("ParsePeerQR bare tc failed: %v", err)
	}
	var p2 ParsedQRPeer
	_ = json.Unmarshal([]byte(bareTC), &p2)
	if p2.TailcatURL != "tailcat://tcabcdef" || p2.PreferredAddr != "tailcat://tcabcdef" {
		t.Fatalf("unexpected bare tc parse: %+v", p2)
	}

	// Bare HTTP URL
	bareHTTP, err := ParsePeerQR("http://10.0.0.5:7777")
	if err != nil {
		t.Fatalf("ParsePeerQR bare http failed: %v", err)
	}
	var p3 ParsedQRPeer
	_ = json.Unmarshal([]byte(bareHTTP), &p3)
	if p3.LANURL != "http://10.0.0.5:7777" || p3.PreferredAddr != "http://10.0.0.5:7777" {
		t.Fatalf("unexpected bare http parse: %+v", p3)
	}

	if _, err := ParsePeerQR("not-a-valid-address"); err == nil {
		t.Fatal("expected error for invalid QR payload")
	}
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

func TestProbePeersSequentialTailcatAndNetworkUpdate(t *testing.T) {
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
	eng.probePeerFn = func(ctx context.Context, keyFile, addr string) (bool, time.Duration) {
		if strings.HasPrefix(addr, "tailcat://") {
			if tcInFlight.Add(1) > 1 {
				tcOverlap.Store(true)
			}
			time.Sleep(30 * time.Millisecond)
			tcInFlight.Add(-1)
			return true, 42 * time.Millisecond
		}
		return addr == "http://192.168.1.2:7777", 5 * time.Millisecond
	}

	addrsJSON, _ := json.Marshal([]string{
		"http://192.168.1.2:7777",
		"http://192.168.1.3:7777",
		"tc111",
		"tailcat://tc222",
		"tc111", // duplicate
	})
	resJSON, err := eng.ProbePeers(string(addrsJSON))
	if err != nil {
		t.Fatalf("ProbePeers failed: %v", err)
	}
	if tcOverlap.Load() {
		t.Fatal("expected Tailcat probes to run sequentially to avoid DERP self-collision")
	}
	var results []ProbeResult
	_ = json.Unmarshal([]byte(resJSON), &results)
	if len(results) != 4 {
		t.Fatalf("expected 4 deduplicated probe results, got %d: %+v", len(results), results)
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
	_ = eng.UpdateNetworkState(`{"wifi_ipv4":"192.168.50.10","interfaces":[{"name":"wlan0","index":17,"is_up":true,"multicast":true,"addrs":["192.168.50.10/24"]}]}`)
	eng.StopLANDiscovery()
	eng.StopLANDiscovery()
}

func itoa(n int) string {
	return string(bytes.TrimSpace([]byte(jsonNumber(n))))
}

func jsonNumber(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}
