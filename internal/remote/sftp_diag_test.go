//go:build diag

package remote

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/drift/drift/internal/syncer"
	"github.com/drift/drift/internal/tunnel"
	"github.com/pkg/sftp"
	"github.com/rclone/rclone/fs/operations"
	gliderssh "github.com/tailscale/gliderssh"
)

func sftpTypeName(t byte) string {
	switch t {
	case 1:
		return "INIT"
	case 2:
		return "VERSION"
	case 3:
		return "OPEN"
	case 4:
		return "CLOSE"
	case 5:
		return "READ"
	case 6:
		return "WRITE"
	case 7:
		return "LSTAT"
	case 8:
		return "FSTAT"
	case 9:
		return "SETSTAT"
	case 10:
		return "FSETSTAT"
	case 11:
		return "OPENDIR"
	case 12:
		return "READDIR"
	case 13:
		return "REMOVE"
	case 14:
		return "MKDIR"
	case 15:
		return "RMDIR"
	case 16:
		return "REALPATH"
	case 17:
		return "STAT"
	case 18:
		return "RENAME"
	case 101:
		return "STATUS"
	case 102:
		return "HANDLE"
	case 103:
		return "DATA"
	case 104:
		return "NAME"
	case 105:
		return "ATTRS"
	case 200:
		return "EXTENDED"
	case 201:
		return "EXTENDED_REPLY"
	default:
		return fmt.Sprintf("TYPE_%d", t)
	}
}

type sftpTraceEvent struct {
	seq      int
	elapsed  time.Duration
	typ      byte
	reqID    uint32
	writeLen int
	pathHint string
}

type sftpWireStats struct {
	mu sync.Mutex

	startTime time.Time

	totalDials     atomic.Int32
	activeConns    atomic.Int32
	maxActiveConns atomic.Int32

	inFlightReqs        int
	maxInFlightReqs     int
	inFlightWrites      int
	maxInFlightWrites   int
	inFlightWriteBytes  int64
	maxInFlightWriteB   int64
	writeChunkSizes     map[int]int
	typeCounts          map[byte]int
	pendingByConnReq    map[string]int // key: connID:reqID -> writeLen (0 if non-write)
	trace               []sftpTraceEvent
	recordTrace         bool
	seq                 int
}

func newSftpWireStats(recordTrace bool) *sftpWireStats {
	return &sftpWireStats{
		startTime:        time.Now(),
		writeChunkSizes:  map[int]int{},
		typeCounts:       map[byte]int{},
		pendingByConnReq: map[string]int{},
		recordTrace:      recordTrace,
	}
}

func (s *sftpWireStats) onDial() func() {
	s.totalDials.Add(1)
	cur := s.activeConns.Add(1)
	for {
		old := s.maxActiveConns.Load()
		if cur <= old || s.maxActiveConns.CompareAndSwap(old, cur) {
			break
		}
	}
	return func() { s.activeConns.Add(-1) }
}

func (s *sftpWireStats) onClientPacket(connID int, typ byte, payload []byte) {
	if typ == 1 { // INIT has version, not reqID
		s.mu.Lock()
		s.typeCounts[typ]++
		s.mu.Unlock()
		return
	}
	if len(payload) < 4 {
		return
	}
	reqID := binary.BigEndian.Uint32(payload[:4])
	writeLen := 0
	pathHint := ""
	if typ == 6 && len(payload) >= 4+4 { // WRITE: reqID(4) + handleLen(4) + handle + offset(8) + dataLen(4)
		hLen := int(binary.BigEndian.Uint32(payload[4:8]))
		off := 8 + hLen + 8
		if len(payload) >= off+4 {
			writeLen = int(binary.BigEndian.Uint32(payload[off : off+4]))
		}
	} else if (typ == 3 || typ == 7 || typ == 9 || typ == 11 || typ == 13 || typ == 14 || typ == 16 || typ == 17 || typ == 18 || typ == 200) && len(payload) >= 8 {
		strLen := int(binary.BigEndian.Uint32(payload[4:8]))
		if strLen > 0 && len(payload) >= 8+strLen {
			pathHint = string(payload[8 : 8+strLen])
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.typeCounts[typ]++
	key := fmt.Sprintf("%d:%d", connID, reqID)
	s.pendingByConnReq[key] = writeLen
	s.inFlightReqs++
	if s.inFlightReqs > s.maxInFlightReqs {
		s.maxInFlightReqs = s.inFlightReqs
	}
	if typ == 6 {
		s.inFlightWrites++
		if s.inFlightWrites > s.maxInFlightWrites {
			s.maxInFlightWrites = s.inFlightWrites
		}
		s.inFlightWriteBytes += int64(writeLen)
		if s.inFlightWriteBytes > s.maxInFlightWriteB {
			s.maxInFlightWriteB = s.inFlightWriteBytes
		}
		s.writeChunkSizes[writeLen]++
	}
	if s.recordTrace {
		s.seq++
		s.trace = append(s.trace, sftpTraceEvent{
			seq:      s.seq,
			elapsed:  time.Since(s.startTime),
			typ:      typ,
			reqID:    reqID,
			writeLen: writeLen,
			pathHint: pathHint,
		})
	}
}

func (s *sftpWireStats) onServerPacket(connID int, typ byte, payload []byte) {
	if typ == 2 || len(payload) < 4 {
		return
	}
	reqID := binary.BigEndian.Uint32(payload[:4])
	key := fmt.Sprintf("%d:%d", connID, reqID)
	s.mu.Lock()
	defer s.mu.Unlock()
	if wLen, ok := s.pendingByConnReq[key]; ok {
		delete(s.pendingByConnReq, key)
		s.inFlightReqs--
		if wLen > 0 {
			s.inFlightWrites--
			s.inFlightWriteBytes -= int64(wLen)
		}
	}
}

// tapRWC intercepts SFTP binary frames on an SSH subsystem session without altering bytes.
type tapRWC struct {
	inner  io.ReadWriteCloser
	connID int
	stats  *sftpWireStats

	rBuf []byte
	wBuf []byte
}

func (t *tapRWC) Read(p []byte) (int, error) {
	n, err := t.inner.Read(p)
	if n > 0 {
		t.rBuf = append(t.rBuf, p[:n]...)
		for len(t.rBuf) >= 4 {
			pktLen := int(binary.BigEndian.Uint32(t.rBuf[:4]))
			if len(t.rBuf) < 4+pktLen {
				break
			}
			if pktLen >= 1 {
				t.stats.onClientPacket(t.connID, t.rBuf[4], t.rBuf[5:4+pktLen])
			}
			t.rBuf = t.rBuf[4+pktLen:]
		}
	}
	return n, err
}

func (t *tapRWC) Write(p []byte) (int, error) {
	t.wBuf = append(t.wBuf, p...)
	for len(t.wBuf) >= 4 {
		pktLen := int(binary.BigEndian.Uint32(t.wBuf[:4]))
		if len(t.wBuf) < 4+pktLen {
			break
		}
		if pktLen >= 1 {
			t.stats.onServerPacket(t.connID, t.wBuf[4], t.wBuf[5:4+pktLen])
		}
		t.wBuf = t.wBuf[4+pktLen:]
	}
	return t.inner.Write(p)
}

func (t *tapRWC) Close() error { return t.inner.Close() }

// startTappedSFTPServer starts an SSH+SFTP server backed by pkg/sftp.NewRequestServer
// (matching tailcat.FileService's exact RequestServer handlers) with SFTP frame telemetry.
func startTappedSFTPServer(t *testing.T, rootDir string, stats *sftpWireStats) (net.Listener, func()) {
	t.Helper()
	var connSeq atomic.Int32
	srv := &gliderssh.Server{
		SubsystemHandlers: map[string]gliderssh.SubsystemHandler{
			"sftp": func(sess gliderssh.Session) {
				cid := int(connSeq.Add(1))
				tap := &tapRWC{inner: sess, connID: cid, stats: stats}
				handlers := sftp.InMemHandler()
				_ = handlers
				// Use os-backed handlers rooted at rootDir via sftp.NewRequestServer
				osHandlers := newDiagOSHandlers(rootDir)
				rs := sftp.NewRequestServer(tap, osHandlers)
				_ = rs.Serve()
				_ = rs.Close()
			},
		},
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		_ = srv.Serve(ln)
	}()
	return ln, func() {
		_ = srv.Close()
		_ = ln.Close()
	}
}

type diagOSHandler struct {
	root string
}

func newDiagOSHandlers(root string) sftp.Handlers {
	h := &diagOSHandler{root: root}
	return sftp.Handlers{FileGet: h, FilePut: h, FileCmd: h, FileList: h}
}

func (h *diagOSHandler) full(p string) string {
	return filepath.Join(h.root, filepath.FromSlash(p))
}

func (h *diagOSHandler) Fileread(r *sftp.Request) (io.ReaderAt, error) {
	return os.Open(h.full(r.Filepath))
}

func (h *diagOSHandler) Filewrite(r *sftp.Request) (io.WriterAt, error) {
	p := h.full(r.Filepath)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return nil, err
	}
	pf := r.Pflags()
	flags := os.O_WRONLY
	if pf.Read && pf.Write {
		flags = os.O_RDWR
	}
	if pf.Creat {
		flags |= os.O_CREATE
	}
	if pf.Trunc {
		flags |= os.O_TRUNC
	}
	return os.OpenFile(p, flags, 0o644)
}

func (h *diagOSHandler) Filecmd(r *sftp.Request) error {
	switch r.Method {
	case "Setstat":
		attrs := r.Attributes()
		if attrs.Mtime != 0 {
			mt := time.Unix(int64(attrs.Mtime), 0)
			_ = os.Chtimes(h.full(r.Filepath), mt, mt)
		}
		return nil
	case "Rename":
		return os.Rename(h.full(r.Filepath), h.full(r.Target))
	case "Rmdir", "Remove":
		return os.Remove(h.full(r.Filepath))
	case "Mkdir":
		return os.MkdirAll(h.full(r.Filepath), 0o755)
	default:
		return nil
	}
}

type listerAt []os.FileInfo

func (l listerAt) ListAt(ls []os.FileInfo, offset int64) (int, error) {
	if offset >= int64(len(l)) {
		return 0, io.EOF
	}
	n := copy(ls, l[offset:])
	if n < len(ls) {
		return n, io.EOF
	}
	return n, nil
}

func (h *diagOSHandler) Filelist(r *sftp.Request) (sftp.ListerAt, error) {
	p := h.full(r.Filepath)
	switch r.Method {
	case "List":
		entries, err := os.ReadDir(p)
		if err != nil {
			return nil, err
		}
		infos := make([]os.FileInfo, 0, len(entries))
		for _, e := range entries {
			if info, err := e.Info(); err == nil {
				infos = append(infos, info)
			}
		}
		return listerAt(infos), nil
	case "Stat":
		info, err := os.Stat(p)
		if err != nil {
			return nil, err
		}
		return listerAt([]os.FileInfo{info}), nil
	default:
		return nil, sftp.ErrSSHFxOpUnsupported
	}
}

func TestDiagnoseSFTPConcurrencyWindowAndRPCs(t *testing.T) {
	if os.Getenv("DRIFT_RUN_DIAG") == "" {
		t.Skip("set DRIFT_RUN_DIAG=1 to run SFTP wire diagnostic probe")
	}
	ctx := context.Background()

	// === Part A: Trace EVERY SFTP RPC for a single 4 KiB file upload ===
	t.Run("SingleSmallFileRPCTrace", func(t *testing.T) {
		srvDir := t.TempDir()
		locDir := t.TempDir()
		buildNestedTree(t, locDir, 1, 1, 4*1024, 1)

		stats := newSftpWireStats(true)
		ln, stopSrv := startTappedSFTPServer(t, srvDir, stats)
		defer stopSrv()

		fwd, err := tunnel.NewForwarder(ctx, func(dctx context.Context) (net.Conn, error) {
			var d net.Dialer
			c, err := d.DialContext(dctx, "tcp", ln.Addr().String())
			if err != nil {
				return nil, err
			}
			done := stats.onDial()
			return &trackedCloseConn{Conn: newPipelinedDelayConn(c, 10*time.Millisecond), onClose: done}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		defer fwd.Close()

		rfs, err := syncer.OpenSFTPFs(ctx, syncer.SFTPTarget{
			RemoteName: "remote",
			HostPort:   fwd.Addr(),
			User:       "drift",
			RemotePath: "single",
		})
		if err != nil {
			t.Fatal(err)
		}
		defer syncer.ShutdownFs(ctx, rfs)

		// Reset trace after OpenSFTPFs init so we only see the 1-file operations.Copy RPCs.
		stats.mu.Lock()
		stats.trace = nil
		stats.seq = 0
		stats.startTime = time.Now()
		stats.mu.Unlock()

		lfs, err := syncer.OpenLocalFs(ctx, locDir)
		if err != nil {
			t.Fatal(err)
		}
		defer syncer.ShutdownFs(ctx, lfs)
		srcObj, err := lfs.NewObject(ctx, "g00/sub000/f_00000.bin")
		if err != nil {
			t.Fatal(err)
		}
		t0 := time.Now()
		if _, err := operations.Copy(ctx, rfs, nil, "g00/sub000/f_00000.bin", srcObj); err != nil {
			t.Fatal(err)
		}
		dur := time.Since(t0)

		t.Logf("Single 4KiB file upload took %v (10ms RTT), dials=%d:", dur, stats.totalDials.Load())
		for _, ev := range stats.trace {
			t.Logf("  #%02d +%6.1fms %-10s id=%d write=%d path=%q",
				ev.seq, float64(ev.elapsed.Microseconds())/1000.0, sftpTypeName(ev.typ), ev.reqID, ev.writeLen, ev.pathHint)
		}
	})

	// === Part B: Measure Transfers=1 vs Transfers=8 concurrency on ManySmallFiles (80ms RTT) ===
	for _, xfers := range []int{1, 8} {
		t.Run(fmt.Sprintf("ManySmallFiles_Drive_T%d_80ms", xfers), func(t *testing.T) {
			srvDir := t.TempDir()
			locDir := t.TempDir()
			buildNestedTree(t, locDir, 10, 40, 4*1024, 42) // 40 files across 10 subdirs

			stats := newSftpWireStats(false)
			ln, stopSrv := startTappedSFTPServer(t, srvDir, stats)
			defer stopSrv()

			fwd, err := tunnel.NewForwarder(ctx, func(dctx context.Context) (net.Conn, error) {
				var d net.Dialer
				c, err := d.DialContext(dctx, "tcp", ln.Addr().String())
				if err != nil {
					return nil, err
				}
				done := stats.onDial()
				return &trackedCloseConn{Conn: newPipelinedDelayConn(c, 80*time.Millisecond), onClose: done}, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			defer fwd.Close()

			rfs, err := syncer.OpenSFTPFs(ctx, syncer.SFTPTarget{
				RemoteName: "remote",
				HostPort:   fwd.Addr(),
				User:       "drift",
				RemotePath: "many",
			})
			if err != nil {
				t.Fatal(err)
			}
			defer syncer.ShutdownFs(ctx, rfs)

			var m syncer.SyncMetrics
			if _, err := syncer.DriveSync(ctx, syncer.SyncOptions{
				ProjectName: "many",
				DeviceName:  "diag",
				LocalDir:    locDir,
				RemoteFs:    rfs,
				Transfers:   xfers,
				OnMetrics:   func(sm syncer.SyncMetrics) { m = sm },
			}); err != nil {
				t.Fatal(err)
			}
			t.Logf("Transfers=%d: total=%v transfer=%v | dials=%d maxConns=%d | maxInFlightReqs=%d maxInFlightWrites=%d | RPC counts=%v",
				xfers, m.Stages.Total, m.Stages.Transfer,
				stats.totalDials.Load(), stats.maxActiveConns.Load(),
				stats.maxInFlightReqs, stats.maxInFlightWrites, formatTypeCounts(stats.typeCounts))
		})
	}

	// === Part C: Measure in-flight window on FewLargeFiles (4x16MiB & 1x16MiB, 80ms RTT) ===
	// Plus a 1x15MiB control (just below 16 MiB MultiThreadCutoff, using single-stream Object.Update -> ReadFrom).
	largeCases := []struct {
		name   string
		nFiles int
		size   int
	}{
		{"1x16MiB_MultiThreadPath_80ms", 1, 16 * 1024 * 1024},
		{"1x15MiB_SingleStreamReadFrom_80ms", 1, 15 * 1024 * 1024},
		{"4x16MiB_MultiThreadPath_80ms", 4, 16 * 1024 * 1024},
	}
	for _, lc := range largeCases {
		t.Run(lc.name, func(t *testing.T) {
			srvDir := t.TempDir()
			locDir := t.TempDir()
			buildNestedTree(t, locDir, 1, lc.nFiles, lc.size, 99)

			stats := newSftpWireStats(false)
			ln, stopSrv := startTappedSFTPServer(t, srvDir, stats)
			defer stopSrv()

			fwd, err := tunnel.NewForwarder(ctx, func(dctx context.Context) (net.Conn, error) {
				var d net.Dialer
				c, err := d.DialContext(dctx, "tcp", ln.Addr().String())
				if err != nil {
					return nil, err
				}
				done := stats.onDial()
				return &trackedCloseConn{Conn: newPipelinedDelayConn(c, 80*time.Millisecond), onClose: done}, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			defer fwd.Close()

			rfs, err := syncer.OpenSFTPFs(ctx, syncer.SFTPTarget{
				RemoteName: "remote",
				HostPort:   fwd.Addr(),
				User:       "drift",
				RemotePath: "large",
			})
			if err != nil {
				t.Fatal(err)
			}
			defer syncer.ShutdownFs(ctx, rfs)

			var m syncer.SyncMetrics
			if _, err := syncer.DriveSync(ctx, syncer.SyncOptions{
				ProjectName: "large",
				DeviceName:  "diag",
				LocalDir:    locDir,
				RemoteFs:    rfs,
				Transfers:   8,
				OnMetrics:   func(sm syncer.SyncMetrics) { m = sm },
			}); err != nil {
				t.Fatal(err)
			}
			t.Logf("%s: total=%v transfer=%v rate=%.2f MiB/s | dials=%d maxConns=%d | maxInFlightReqs=%d maxInFlightWrites=%d maxInFlightWriteBytes=%d KiB",
				lc.name, m.Stages.Total, m.Stages.Transfer, m.TransferSpeedBPS/(1024*1024),
				stats.totalDials.Load(), stats.maxActiveConns.Load(),
				stats.maxInFlightReqs, stats.maxInFlightWrites, stats.maxInFlightWriteB/1024)
		})
	}
}

type trackedCloseConn struct {
	net.Conn
	once    sync.Once
	onClose func()
}

func (c *trackedCloseConn) Close() error {
	c.once.Do(c.onClose)
	return c.Conn.Close()
}

func formatTypeCounts(m map[byte]int) string {
	type kv struct {
		k byte
		v int
	}
	var list []kv
	for k, v := range m {
		list = append(list, kv{k, v})
	}
	sort.Slice(list, func(i, j int) bool { return list[i].v > list[j].v })
	out := ""
	for i, it := range list {
		if i > 0 {
			out += ", "
		}
		out += fmt.Sprintf("%s:%d", sftpTypeName(it.k), it.v)
	}
	return out
}

// clientSideByteCounter wraps pipelinedDelayConn to measure true client-side in-flight
// wire bytes (total bytes written into client->server pipe minus bytes read back or delivered).
type wireInFlightTracker struct {
	net.Conn
	inFlightBytes atomic.Int64
	maxInFlight   atomic.Int64
	totalWritten  atomic.Int64
}

func (w *wireInFlightTracker) Write(p []byte) (int, error) {
	n, err := w.Conn.Write(p)
	if n > 0 {
		w.totalWritten.Add(int64(n))
	}
	return n, err
}

func TestDiagnoseSecondCeilingAndMetaRPC(t *testing.T) {
	if os.Getenv("DRIFT_RUN_DIAG") == "" {
		t.Skip("set DRIFT_RUN_DIAG=1 to run SFTP second-ceiling diagnostic probe")
	}
	ctx := context.Background()

	// Experiment A: Raw pkg/sftp Client -> pipelinedDelayConn(80ms) -> pkg/sftp RequestServer (NO SSH, NO rclone).
	// Measure BOTH client-side in-flight writes and server-side in-flight writes.
	t.Run("RawSFTP_NoSSH_15MiB_80ms", func(t *testing.T) {
		srvDir := t.TempDir()
		cliStats := newSftpWireStats(false)
		srvStats := newSftpWireStats(false)

		c1, c2 := net.Pipe()
		defer c1.Close()
		defer c2.Close()

		dc := newPipelinedDelayConn(c1, 80*time.Millisecond)
		defer dc.Close()

		// Server side: tap on c2 -> RequestServer
		srvTap := &tapRWC{inner: c2, connID: 1, stats: srvStats}
		rs := sftp.NewRequestServer(srvTap, newDiagOSHandlers(srvDir))
		go func() { _ = rs.Serve() }()
		defer rs.Close()

		// Client side: tap on dc (note: client writes are client->server, reads are server->client)
		cliTap := &clientTapRWC{inner: dc, connID: 1, stats: cliStats}
		cli, err := sftp.NewClientPipe(cliTap, cliTap,
			sftp.UseConcurrentWrites(true),
			sftp.MaxPacketUnchecked(32768),
			sftp.MaxConcurrentRequestsPerFile(64),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer cli.Close()

		payload := make([]byte, 15*1024*1024)
		f, err := cli.OpenFile("/raw15.bin", os.O_WRONLY|os.O_CREATE|os.O_TRUNC)
		if err != nil {
			t.Fatal(err)
		}
		t0 := time.Now()
		n, err := f.ReadFrom(&sizedBytesReader{b: payload})
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		dur := time.Since(t0)
		t.Logf("RawSFTP (NO SSH) 15MiB @ 80ms: n=%d dur=%v rate=%.2f MiB/s | clientMaxInFlightWrites=%d (%d KiB) | serverMaxInFlightWrites=%d (%d KiB)",
			n, dur, float64(n)/(1024*1024)/dur.Seconds(),
			cliStats.maxInFlightWrites, cliStats.maxInFlightWriteB/1024,
			srvStats.maxInFlightWrites, srvStats.maxInFlightWriteB/1024)
	})

	// Experiment B: rclone SFTP over SSH + pipelinedDelayConn(80ms) on 15MiB, measuring server-side tap + delay pipe queue.
	t.Run("RcloneSFTP_OverSSH_15MiB_80ms", func(t *testing.T) {
		srvDir := t.TempDir()
		locDir := t.TempDir()
		buildNestedTree(t, locDir, 1, 1, 15*1024*1024, 99)

		stats := newSftpWireStats(false)
		ln, stopSrv := startTappedSFTPServer(t, srvDir, stats)
		defer stopSrv()

		var maxDelayWCh atomic.Int64
		fwd, err := tunnel.NewForwarder(ctx, func(dctx context.Context) (net.Conn, error) {
			var d net.Dialer
			c, err := d.DialContext(dctx, "tcp", ln.Addr().String())
			if err != nil {
				return nil, err
			}
			done := stats.onDial()
			dc := newPipelinedDelayConn(c, 80*time.Millisecond).(*pipelinedDelayConn)
			go func() {
				tk := time.NewTicker(2 * time.Millisecond)
				defer tk.Stop()
				for {
					select {
					case <-dc.wDone:
						return
					case <-tk.C:
						q := int64(len(dc.wCh))
						for {
							old := maxDelayWCh.Load()
							if q <= old || maxDelayWCh.CompareAndSwap(old, q) {
								break
							}
						}
					}
				}
			}()
			return &trackedCloseConn{Conn: dc, onClose: done}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		defer fwd.Close()

		rfs, err := syncer.OpenSFTPFs(ctx, syncer.SFTPTarget{
			RemoteName: "remote",
			HostPort:   fwd.Addr(),
			User:       "drift",
			RemotePath: "ceil",
		})
		if err != nil {
			t.Fatal(err)
		}
		defer syncer.ShutdownFs(ctx, rfs)

		var m syncer.SyncMetrics
		if _, err := syncer.DriveSync(ctx, syncer.SyncOptions{
			ProjectName: "ceil",
			DeviceName:  "diag",
			LocalDir:    locDir,
			RemoteFs:    rfs,
			Transfers:   8,
			OnMetrics:   func(sm syncer.SyncMetrics) { m = sm },
		}); err != nil {
			t.Fatal(err)
		}
		t.Logf("RcloneSFTP (over SSH) 15MiB @ 80ms: transfer=%v rate=%.2f MiB/s | srvMaxInFlightWrites=%d (%d KiB) | maxDelayPipeWChChunks=%d",
			m.Stages.Transfer, m.TransferSpeedBPS/(1024*1024),
			stats.maxInFlightWrites, stats.maxInFlightWriteB/1024, maxDelayWCh.Load())
	})

	// Experiment C: Trace WriteRemoteMeta SFTP RPCs.
	t.Run("WriteRemoteMetaRPCTrace", func(t *testing.T) {
		srvDir := t.TempDir()
		stats := newSftpWireStats(true)
		ln, stopSrv := startTappedSFTPServer(t, srvDir, stats)
		defer stopSrv()

		fwd, err := tunnel.NewForwarder(ctx, func(dctx context.Context) (net.Conn, error) {
			var d net.Dialer
			c, err := d.DialContext(dctx, "tcp", ln.Addr().String())
			if err != nil {
				return nil, err
			}
			done := stats.onDial()
			return &trackedCloseConn{Conn: newPipelinedDelayConn(c, 10*time.Millisecond), onClose: done}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		defer fwd.Close()

		rfs, err := syncer.OpenSFTPFs(ctx, syncer.SFTPTarget{
			RemoteName: "remote",
			HostPort:   fwd.Addr(),
			User:       "drift",
			RemotePath: "metatest",
		})
		if err != nil {
			t.Fatal(err)
		}
		defer syncer.ShutdownFs(ctx, rfs)

		stats.mu.Lock()
		stats.trace = nil
		stats.seq = 0
		stats.startTime = time.Now()
		stats.mu.Unlock()

		t0 := time.Now()
		err = syncer.WriteRemoteMeta(ctx, rfs, &syncer.ProjectMeta{
			Revision:   2,
			LastDevice: "diag",
			UpdatedAt:  time.Now().UTC().Format(time.RFC3339),
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("WriteRemoteMeta (first) took %v:", time.Since(t0))
		for _, ev := range stats.trace {
			t.Logf("  #%02d +%6.1fms %-10s id=%d write=%d path=%q",
				ev.seq, float64(ev.elapsed.Microseconds())/1000.0, sftpTypeName(ev.typ), ev.reqID, ev.writeLen, ev.pathHint)
		}
	})
}

type sizedBytesReader struct {
	b   []byte
	off int
}

func (r *sizedBytesReader) Size() int64 { return int64(len(r.b)) }
func (r *sizedBytesReader) Read(p []byte) (int, error) {
	if r.off >= len(r.b) {
		return 0, io.EOF
	}
	n := copy(p, r.b[r.off:])
	r.off += n
	return n, nil
}

// clientTapRWC intercepts SFTP frames on the client side (Write=client->server, Read=server->client).
type clientTapRWC struct {
	inner  io.ReadWriteCloser
	connID int
	stats  *sftpWireStats
	rBuf   []byte
	wBuf   []byte
}

func (t *clientTapRWC) Write(p []byte) (int, error) {
	t.wBuf = append(t.wBuf, p...)
	for len(t.wBuf) >= 4 {
		pktLen := int(binary.BigEndian.Uint32(t.wBuf[:4]))
		if len(t.wBuf) < 4+pktLen {
			break
		}
		if pktLen >= 1 {
			t.stats.onClientPacket(t.connID, t.wBuf[4], t.wBuf[5:4+pktLen])
		}
		t.wBuf = t.wBuf[4+pktLen:]
	}
	return t.inner.Write(p)
}

func (t *clientTapRWC) Read(p []byte) (int, error) {
	n, err := t.inner.Read(p)
	if n > 0 {
		t.rBuf = append(t.rBuf, p[:n]...)
		for len(t.rBuf) >= 4 {
			pktLen := int(binary.BigEndian.Uint32(t.rBuf[:4]))
			if len(t.rBuf) < 4+pktLen {
				break
			}
			if pktLen >= 1 {
				t.stats.onServerPacket(t.connID, t.rBuf[4], t.rBuf[5:4+pktLen])
			}
			t.rBuf = t.rBuf[4+pktLen:]
		}
	}
	return n, err
}

func (t *clientTapRWC) Close() error { return t.inner.Close() }
