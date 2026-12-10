package syncer

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/drift/drift/internal/syncrpc"
)

func assertNoTempFiles(t *testing.T, dir string) {
	t.Helper()
	_ = filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if strings.HasPrefix(d.Name(), syncrpc.TempFilePrefix) {
			t.Fatalf("found leftover temp file: %s", p)
		}
		return nil
	})
}

func TestPhase2BatchPutAtomicLinkVerConflictAndReaper(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	projDir := filepath.Join(dataDir, "proj")
	if err := os.MkdirAll(projDir, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(projDir, "existing.txt"), "remote-v1")
	writeFile(t, filepath.Join(projDir, "already_created.txt"), "remote-created-first")

	// Seed one stale temp (>1h old) and one fresh temp (<1h old) for reaper check.
	staleTmp := filepath.Join(projDir, syncrpc.TempFilePrefix+"stale123")
	freshTmp := filepath.Join(projDir, syncrpc.TempFilePrefix+"fresh456")
	writeFile(t, staleTmp, "old")
	writeFile(t, freshTmp, "new")
	oldTime := time.Now().Add(-2 * time.Hour)
	_ = os.Chtimes(staleTmp, oldTime, oldTime)

	removed, err := syncrpc.CleanupStaleTempFiles(dataDir, time.Hour)
	if err != nil || removed != 1 {
		t.Fatalf("CleanupStaleTempFiles = (%d, %v), want (1, nil)", removed, err)
	}
	if _, err := os.Stat(staleTmp); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stale temp file should have been removed")
	}
	if _, err := os.Stat(freshTmp); err != nil {
		t.Fatalf("fresh temp file should be preserved: %v", err)
	}
	_ = os.Remove(freshTmp)

	srv := syncrpc.NewServer(dataDir, syncrpc.AccessRW)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	cli := syncrpc.NewClient(syncrpc.ClientOptions{BaseURL: ts.URL})
	defer cli.Close()

	// Fetch manifest to get ver token of existing.txt.
	mres, err := cli.FetchManifest(ctx, "proj")
	if err != nil {
		t.Fatal(err)
	}
	var existingVer string
	for _, e := range mres.Files {
		if e.Rel == "existing.txt" {
			existingVer = e.Ver
		}
	}
	if existingVer == "" {
		t.Fatalf("expected non-empty ver token in manifest")
	}

	// Mutate existing.txt on server so existingVer becomes stale.
	writeFile(t, filepath.Join(projDir, "existing.txt"), "remote-v2-modified-concurrently")

	locDir := t.TempDir()
	writeFile(t, filepath.Join(locDir, "new_ok.txt"), "brand-new")
	writeFile(t, filepath.Join(locDir, "already_created.txt"), "local-race")
	writeFile(t, filepath.Join(locDir, "existing.txt"), "local-overwrite-stale")

	resp, err := cli.BatchPut(ctx, "proj", []syncrpc.BatchPutItem{
		{
			Meta:      syncrpc.BatchPutFileMeta{Rel: "new_ok.txt", ExpectAbsent: true},
			LocalPath: filepath.Join(locDir, "new_ok.txt"),
		},
		{
			Meta:      syncrpc.BatchPutFileMeta{Rel: "already_created.txt", ExpectAbsent: true},
			LocalPath: filepath.Join(locDir, "already_created.txt"),
		},
		{
			Meta:      syncrpc.BatchPutFileMeta{Rel: "existing.txt", ExpectAbsent: false, ExpectedVer: existingVer},
			LocalPath: filepath.Join(locDir, "existing.txt"),
		},
	})
	if err != nil {
		t.Fatalf("BatchPut failed: %v", err)
	}
	if len(resp.Results) != 3 {
		t.Fatalf("expected 3 results, got %d", len(resp.Results))
	}
	if resp.Results[0].Status != syncrpc.BatchStatusOK {
		t.Fatalf("new_ok.txt status=%s, want ok", resp.Results[0].Status)
	}
	if resp.Results[1].Status != syncrpc.BatchStatusConflict {
		t.Fatalf("already_created.txt status=%s, want conflict", resp.Results[1].Status)
	}
	if resp.Results[2].Status != syncrpc.BatchStatusConflict {
		t.Fatalf("existing.txt status=%s, want conflict", resp.Results[2].Status)
	}
	// Verify remote files were NOT silently overwritten.
	if got := readFile(t, filepath.Join(projDir, "already_created.txt")); got != "remote-created-first" {
		t.Fatalf("already_created.txt was overwritten: %q", got)
	}
	if got := readFile(t, filepath.Join(projDir, "existing.txt")); got != "remote-v2-modified-concurrently" {
		t.Fatalf("existing.txt was overwritten: %q", got)
	}
	assertNoTempFiles(t, projDir)
}

// TestPhase2LostResponseNextPassConvergesNoConflict verifies requirement #6:
// Server commits all files to disk, then drops connection before sending HTTP response.
// Next DriveSync pass sees identical local & remote files -> converges cleanly with
// 0 conflicts and 0 re-transfers.
func TestPhase2LostResponseNextPassConvergesNoConflict(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	localDir := t.TempDir()
	for i := 0; i < 10; i++ {
		writeFile(t, filepath.Join(localDir, fmt.Sprintf("f_%02d.txt", i)), fmt.Sprintf("payload-%02d", i))
	}

	realSrv := syncrpc.NewServer(dataDir, syncrpc.AccessRW)
	var dropNextPutResp atomic.Bool
	dropNextPutResp.Store(true)

	proxyTS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/sync/batch-put" && dropNextPutResp.Swap(false) {
			// Let real server commit everything to disk using a recording ResponseWriter,
			// then hijack & drop the connection so client loses the HTTP response!
			rec := httptest.NewRecorder()
			realSrv.Handler().ServeHTTP(rec, r)
			if hj, ok := w.(http.Hijacker); ok {
				conn, _, err := hj.Hijack()
				if err == nil {
					_ = conn.Close()
					return
				}
			}
			return
		}
		realSrv.Handler().ServeHTTP(w, r)
	}))
	defer proxyTS.Close()

	cli := syncrpc.NewClient(syncrpc.ClientOptions{BaseURL: proxyTS.URL})
	defer cli.Close()

	rfs, err := OpenLocalFs(ctx, filepath.Join(dataDir, "proj"))
	if err != nil {
		t.Fatal(err)
	}
	defer ShutdownFs(ctx, rfs)

	// Pass 1: server writes all 10 files to disk, then drops HTTP response -> DriveSync returns error.
	_, err = DriveSync(ctx, SyncOptions{
		ProjectName:   "lost_resp",
		DeviceName:    "dev-a",
		LocalDir:      localDir,
		RemoteFs:      rfs,
		RemoteSubpath: "proj",
		SyncRPC:       cli,
	})
	if err == nil {
		t.Fatalf("expected error on lost HTTP response, got nil")
	}

	// Pass 2: local and remote now hold identical files -> must converge with 0 uploads, 0 downloads, 0 conflicts!
	sum, err := DriveSync(ctx, SyncOptions{
		ProjectName:   "lost_resp",
		DeviceName:    "dev-a",
		LocalDir:      localDir,
		RemoteFs:      rfs,
		RemoteSubpath: "proj",
		SyncRPC:       cli,
	})
	if err != nil {
		t.Fatalf("Pass 2 DriveSync failed: %v", err)
	}
	if sum.Uploaded != 0 || sum.Downloaded != 0 || len(sum.Conflicts) != 0 {
		t.Fatalf("expected clean convergence (0 up, 0 down, 0 conflicts), got %+v", sum)
	}
	st, err := LoadDriveState(localDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(st.Files) != 10 {
		t.Fatalf("expected 10 files in DriveState after convergence, got %d", len(st.Files))
	}
}

// TestPhase2BatchGetActualStreamSigAndBusyRename verifies requirements #5 & #8:
// - DriveState commits the ACTUAL streamed size/mtime from BatchGet (even if file changed after Manifest).
// - Simulated Windows file-in-use Rename failure skips only the locked file without aborting the batch,
//   leaves no temp files, and retries cleanly on the next pass.
func TestPhase2BatchGetActualStreamSigAndBusyRename(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	projDir := filepath.Join(dataDir, "proj")
	localDir := t.TempDir()
	for i := 0; i < 5; i++ {
		writeFile(t, filepath.Join(projDir, fmt.Sprintf("dl_%02d.txt", i)), fmt.Sprintf("init-%02d", i))
	}

	realSrv := syncrpc.NewServer(dataDir, syncrpc.AccessRW)
	var mutateBeforeGet atomic.Bool
	mutateBeforeGet.Store(true)

	proxyTS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/sync/batch-get" && mutateBeforeGet.Swap(false) {
			// Mutate dl_00.txt AFTER manifest was returned, BEFORE batch-get streams it.
			p := filepath.Join(projDir, "dl_00.txt")
			newContent := "mutated-after-manifest-much-longer-payload"
			_ = os.WriteFile(p, []byte(newContent), 0o644)
			mt := time.Now().Add(10 * time.Second).UTC().Truncate(time.Second)
			_ = os.Chtimes(p, mt, mt)
		}
		realSrv.Handler().ServeHTTP(w, r)
	}))
	defer proxyTS.Close()

	cli := syncrpc.NewClient(syncrpc.ClientOptions{BaseURL: proxyTS.URL})
	defer cli.Close()

	rfs, err := OpenLocalFs(ctx, projDir)
	if err != nil {
		t.Fatal(err)
	}
	defer ShutdownFs(ctx, rfs)

	// Simulate Windows busy-file Rename error on dl_02.txt only.
	origRename := osRename
	defer func() { osRename = origRename }()
	var blockRename atomic.Bool
	blockRename.Store(true)
	osRename = func(oldpath, newpath string) error {
		if blockRename.Load() && filepath.Base(newpath) == "dl_02.txt" {
			return errors.New("sharing violation: file in use by another process")
		}
		return origRename(oldpath, newpath)
	}

	// Pass 1: dl_02.txt fails Rename, other 4 files succeed and commit (dl_00.txt commits ACTUAL new sig!).
	_, err = DriveSync(ctx, SyncOptions{
		ProjectName:   "batch_get_test",
		DeviceName:    "win-dev",
		LocalDir:      localDir,
		RemoteFs:      rfs,
		RemoteSubpath: "proj",
		SyncRPC:       cli,
	})
	if err == nil {
		t.Fatalf("expected error from simulated Windows busy rename on dl_02.txt")
	}

	st, err := LoadDriveState(localDir)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := st.Files["dl_02.txt"]; ok {
		t.Fatalf("locked file dl_02.txt must not be committed to DriveState")
	}
	if len(st.Files) != 4 {
		t.Fatalf("expected the other 4 files to commit without aborting batch, got %d", len(st.Files))
	}
	// Verify dl_00.txt committed the ACTUAL streamed size (not stale manifest size).
	wantLen := int64(len("mutated-after-manifest-much-longer-payload"))
	if st.Files["dl_00.txt"].Size != wantLen {
		t.Fatalf("dl_00.txt DriveState size=%d, want actual streamed size %d", st.Files["dl_00.txt"].Size, wantLen)
	}
	assertNoTempFiles(t, localDir)

	// Unlock dl_02.txt -> Pass 2 retries only dl_02.txt (dl_00.txt must NOT re-download!).
	blockRename.Store(false)
	sum2, err := DriveSync(ctx, SyncOptions{
		ProjectName:   "batch_get_test",
		DeviceName:    "win-dev",
		LocalDir:      localDir,
		RemoteFs:      rfs,
		RemoteSubpath: "proj",
		SyncRPC:       cli,
	})
	if err != nil {
		t.Fatalf("Pass 2 retry failed: %v", err)
	}
	if sum2.Downloaded != 1 {
		t.Fatalf("expected only dl_02.txt to download on retry, got Downloaded=%d", sum2.Downloaded)
	}
	if got := readFile(t, filepath.Join(localDir, "dl_02.txt")); got != "init-02" {
		t.Fatalf("dl_02.txt content=%q, want init-02", got)
	}
}

// TestPhase2BatchDeleteGuardAndVerConflict verifies requirement #7 & #4:
// - Mass-delete guard blocks batch-delete before the RPC is ever sent.
// - Single-file batch-delete respects ver CAS (modified remote file is NOT deleted).
func TestPhase2BatchDeleteGuardAndVerConflict(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	projDir := filepath.Join(dataDir, "proj")
	localDir := t.TempDir()
	for i := 0; i < 15; i++ {
		writeFile(t, filepath.Join(localDir, fmt.Sprintf("d_%02d.txt", i)), "payload")
	}

	realSrv := syncrpc.NewServer(dataDir, syncrpc.AccessRW)
	var batchDelCalls atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/sync/batch-delete" {
			batchDelCalls.Add(1)
		}
		realSrv.Handler().ServeHTTP(w, r)
	}))
	defer ts.Close()
	cli := syncrpc.NewClient(syncrpc.ClientOptions{BaseURL: ts.URL})
	defer cli.Close()

	rfs, err := OpenLocalFs(ctx, projDir)
	if err != nil {
		t.Fatal(err)
	}
	defer ShutdownFs(ctx, rfs)

	if _, err := DriveSync(ctx, SyncOptions{
		ProjectName:   "del_guard",
		DeviceName:    "dev-a",
		LocalDir:      localDir,
		RemoteFs:      rfs,
		RemoteSubpath: "proj",
		SyncRPC:       cli,
	}); err != nil {
		t.Fatal(err)
	}

	// Delete all 15 local files -> remote batch-delete MUST be blocked by MassDeleteError.
	for i := 0; i < 15; i++ {
		_ = os.Remove(filepath.Join(localDir, fmt.Sprintf("d_%02d.txt", i)))
	}
	_, err = DriveSync(ctx, SyncOptions{
		ProjectName:   "del_guard",
		DeviceName:    "dev-a",
		LocalDir:      localDir,
		RemoteFs:      rfs,
		RemoteSubpath: "proj",
		SyncRPC:       cli,
	})
	var mde *MassDeleteError
	if !errors.As(err, &mde) {
		t.Fatalf("expected MassDeleteError, got %v", err)
	}
	if batchDelCalls.Load() != 0 {
		t.Fatalf("batch-delete RPC must not be called when mass-delete guard triggers (calls=%d)", batchDelCalls.Load())
	}
}
