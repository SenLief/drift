package syncer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
)

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// faultFs wraps a local fs.Fs with controllable per-path errors, slow reads for
// cancellation testing, and concurrent same-path access detection.
type faultFs struct {
	fs.Fs
	features *fs.Features

	mu         sync.Mutex
	failPuts   map[string]error
	inFlight   map[string]int
	concurrent []string // paths that saw overlapping concurrent operations

	putDelay      time.Duration
	chunkDelay    time.Duration
	chunkSize     int
	startedPuts   atomic.Int32
	onPutStarted  func(remote string)
}

type faultObject struct {
	fs.Object
	parent *faultFs
}

func newFaultFs(base fs.Fs) *faultFs {
	f := &faultFs{
		Fs:       base,
		failPuts: map[string]error{},
		inFlight: map[string]int{},
	}
	orig := *base.Features()
	origMove := orig.Move
	if origMove != nil {
		orig.Move = func(ctx context.Context, src fs.Object, remote string) (fs.Object, error) {
			innerSrc := src
			if fo, ok := src.(*faultObject); ok {
				innerSrc = fo.Object
			}
			obj, err := origMove(ctx, innerSrc, remote)
			if err != nil {
				return nil, err
			}
			return &faultObject{Object: obj, parent: f}, nil
		}
	}
	orig.ListR = nil
	orig.Copy = nil
	orig.OpenWriterAt = nil
	orig.OpenChunkWriter = nil
	f.features = &orig
	return f
}

func (f *faultFs) Features() *fs.Features { return f.features }

func (f *faultFs) enterPath(remote string) func() {
	// Normalize partial temp suffixes back to logical path for concurrency checks.
	logical := remote
	if idx := strings.Index(logical, ".partial"); idx > 0 {
		// rclone uses "<name>.<8hex>.partial"
		if dot := strings.LastIndex(logical[:idx], "."); dot > 0 {
			logical = logical[:dot]
		}
	}
	f.mu.Lock()
	f.inFlight[logical]++
	if f.inFlight[logical] > 1 {
		f.concurrent = append(f.concurrent, logical)
	}
	f.mu.Unlock()
	return func() {
		f.mu.Lock()
		f.inFlight[logical]--
		f.mu.Unlock()
	}
}

func (f *faultFs) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	entries, err := f.Fs.List(ctx, dir)
	if err != nil {
		return nil, err
	}
	out := make(fs.DirEntries, len(entries))
	for i, e := range entries {
		if obj, ok := e.(fs.Object); ok {
			out[i] = &faultObject{Object: obj, parent: f}
		} else {
			out[i] = e
		}
	}
	return out, nil
}

func (f *faultFs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	obj, err := f.Fs.NewObject(ctx, remote)
	if err != nil {
		return nil, err
	}
	return &faultObject{Object: obj, parent: f}, nil
}

type slowCtxReader struct {
	ctx        context.Context
	r          io.Reader
	chunkDelay time.Duration
	chunkSize  int
}

func (s *slowCtxReader) Read(p []byte) (int, error) {
	if err := s.ctx.Err(); err != nil {
		return 0, err
	}
	if s.chunkSize > 0 && len(p) > s.chunkSize {
		p = p[:s.chunkSize]
	}
	if s.chunkDelay > 0 {
		if err := sleepCtx(s.ctx, s.chunkDelay); err != nil {
			return 0, err
		}
	}
	return s.r.Read(p)
}

func (f *faultFs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	remote := src.Remote()
	leave := f.enterPath(remote)
	defer leave()

	f.startedPuts.Add(1)
	if f.onPutStarted != nil {
		f.onPutStarted(remote)
	}

	f.mu.Lock()
	var injectedErr error
	for target, err := range f.failPuts {
		if remote == target || strings.HasPrefix(remote, target+".") {
			injectedErr = err
			break
		}
	}
	f.mu.Unlock()

	if f.putDelay > 0 {
		if err := sleepCtx(ctx, f.putDelay); err != nil {
			return nil, err
		}
	}
	if injectedErr != nil {
		return nil, injectedErr
	}

	reader := in
	if f.chunkDelay > 0 {
		reader = &slowCtxReader{
			ctx:        ctx,
			r:          in,
			chunkDelay: f.chunkDelay,
			chunkSize:  f.chunkSize,
		}
	}
	obj, err := f.Fs.Put(ctx, reader, src, options...)
	if err != nil {
		return nil, err
	}
	return &faultObject{Object: obj, parent: f}, nil
}

func (o *faultObject) Fs() fs.Info { return o.parent }

func (o *faultObject) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	leave := o.parent.enterPath(o.Remote())
	defer leave()
	return o.Object.Open(ctx, options...)
}

func (o *faultObject) Remove(ctx context.Context) error {
	leave := o.parent.enterPath(o.Remote())
	defer leave()
	return o.Object.Remove(ctx)
}

func TestDriveSyncPartialFailureOnlyCommitsSucceeded(t *testing.T) {
	ctx := context.Background()
	localDir := t.TempDir()
	remoteDir := t.TempDir()

	for i := 0; i < 10; i++ {
		name := fmt.Sprintf("file_%02d.txt", i)
		writeFile(t, filepath.Join(localDir, name), fmt.Sprintf("payload-%02d", i))
	}

	rawRemote, err := OpenLocalFs(ctx, remoteDir)
	if err != nil {
		t.Fatal(err)
	}
	defer ShutdownFs(ctx, rawRemote)

	ffs := newFaultFs(rawRemote)
	ffs.putDelay = 10 * time.Millisecond
	ffs.failPuts["file_05.txt"] = errors.New("injected write failure for file_05")
	ffs.failPuts["file_07.txt"] = errors.New("injected write failure for file_07")

	_, syncErr := DriveSync(ctx, SyncOptions{
		ProjectName: "partial-fail",
		DeviceName:  "dev-a",
		LocalDir:    localDir,
		RemoteFs:    ffs,
		Transfers:   4,
	})
	if syncErr == nil {
		t.Fatalf("expected DriveSync error on injected failure, got nil")
	}

	st, err := LoadDriveState(localDir)
	if err != nil {
		t.Fatalf("LoadDriveState failed: %v", err)
	}
	// Failed files must NEVER be recorded as synced in DriveState.
	for _, failed := range []string{"file_05.txt", "file_07.txt"} {
		if _, ok := st.Files[failed]; ok {
			t.Fatalf("failed file %s must not be recorded in DriveState", failed)
		}
		if _, err := os.Stat(filepath.Join(remoteDir, failed)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("failed file %s should not exist on remote, stat err=%v", failed, err)
		}
	}
	// Every file recorded in DriveState must actually exist on remote with exact content.
	for rel := range st.Files {
		got := readFile(t, filepath.Join(remoteDir, rel))
		want := readFile(t, filepath.Join(localDir, rel))
		if got != want {
			t.Fatalf("committed file %s content mismatch: got %q want %q", rel, got, want)
		}
	}

	// Clear faults and re-run: all 10 files must converge cleanly.
	ffs.mu.Lock()
	clear(ffs.failPuts)
	ffs.putDelay = 0
	ffs.mu.Unlock()

	sum, err := DriveSync(ctx, SyncOptions{
		ProjectName: "partial-fail",
		DeviceName:  "dev-a",
		LocalDir:    localDir,
		RemoteFs:    ffs,
		Transfers:   4,
	})
	if err != nil {
		t.Fatalf("recovery DriveSync failed: %v", err)
	}
	if sum.Uploaded == 0 {
		t.Fatalf("expected remaining failed files to upload on recovery")
	}
	st2, err := LoadDriveState(localDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(st2.Files) != 10 {
		t.Fatalf("expected 10 files in recovered DriveState, got %d", len(st2.Files))
	}
}

func TestDriveSyncContextCancelNoPartialFiles(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	localDir := t.TempDir()
	remoteDir := t.TempDir()

	const fileSize = 512 * 1024 // 512 KiB each
	payload := bytes.Repeat([]byte("A"), fileSize)
	for i := 0; i < 12; i++ {
		name := fmt.Sprintf("blob_%02d.bin", i)
		if err := os.WriteFile(filepath.Join(localDir, name), payload, 0o644); err != nil {
			t.Fatal(err)
		}
	}

	rawRemote, err := OpenLocalFs(context.Background(), remoteDir)
	if err != nil {
		t.Fatal(err)
	}
	defer ShutdownFs(context.Background(), rawRemote)

	ffs := newFaultFs(rawRemote)
	ffs.chunkSize = 32 * 1024
	ffs.chunkDelay = 8 * time.Millisecond
	var cancelOnce sync.Once
	ffs.onPutStarted = func(string) {
		if ffs.startedPuts.Load() >= 4 {
			cancelOnce.Do(func() {
				go func() {
					time.Sleep(35 * time.Millisecond)
					cancel()
				}()
			})
		}
	}

	_, syncErr := DriveSync(ctx, SyncOptions{
		ProjectName: "cancel-test",
		DeviceName:  "dev-a",
		LocalDir:    localDir,
		RemoteFs:    ffs,
		Transfers:   4,
	})
	if syncErr == nil {
		t.Fatalf("expected cancellation error, got nil")
	}
	if !errors.Is(syncErr, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", syncErr)
	}

	// Verify no .partial leftovers and no truncated files on remote.
	entries, err := os.ReadDir(remoteDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, ent := range entries {
		name := ent.Name()
		if strings.HasSuffix(name, ".partial") {
			t.Fatalf("found leftover partial temp file after cancel: %s", name)
		}
		info, err := ent.Info()
		if err != nil {
			t.Fatal(err)
		}
		if info.Size() != fileSize {
			t.Fatalf("found truncated file %s after cancel: size=%d, want %d", name, info.Size(), fileSize)
		}
	}

	// Any file recorded in DriveState must exist completely on remote.
	st, err := LoadDriveState(localDir)
	if err != nil {
		t.Fatal(err)
	}
	for rel := range st.Files {
		info, err := os.Stat(filepath.Join(remoteDir, rel))
		if err != nil {
			t.Fatalf("DriveState recorded %s but remote stat failed: %v", rel, err)
		}
		if info.Size() != fileSize {
			t.Fatalf("DriveState recorded %s with incomplete size %d", rel, info.Size())
		}
	}
}

func TestDriveSyncConcurrentBothSidesModifiedConflict(t *testing.T) {
	ctx := context.Background()
	localDir := t.TempDir()
	remoteDir := t.TempDir()

	// Seed baseline with 8 files.
	for i := 0; i < 8; i++ {
		writeFile(t, filepath.Join(localDir, fmt.Sprintf("doc_%02d.txt", i)), fmt.Sprintf("base-%02d", i))
	}

	rawRemote, err := OpenLocalFs(ctx, remoteDir)
	if err != nil {
		t.Fatal(err)
	}
	defer ShutdownFs(ctx, rawRemote)

	ffs := newFaultFs(rawRemote)
	opts := SyncOptions{
		ProjectName: "conflict-concurrent",
		DeviceName:  "MacBook-Air",
		LocalDir:    localDir,
		RemoteFs:    ffs,
		Transfers:   4,
	}
	if _, err := DriveSync(ctx, opts); err != nil {
		t.Fatalf("initial DriveSync failed: %v", err)
	}

	// Mutate 4 files on BOTH local and remote, 2 local-only, 2 remote-only.
	future := time.Now().Add(3 * time.Second)
	for i := 0; i < 4; i++ {
		name := fmt.Sprintf("doc_%02d.txt", i)
		lp := filepath.Join(localDir, name)
		rp := filepath.Join(remoteDir, name)
		writeFile(t, lp, fmt.Sprintf("local-edit-%02d", i))
		writeFile(t, rp, fmt.Sprintf("remote-edit-longer-%02d", i))
		_ = os.Chtimes(lp, future, future)
		_ = os.Chtimes(rp, future.Add(time.Second), future.Add(time.Second))
	}
	for i := 4; i < 6; i++ {
		name := fmt.Sprintf("doc_%02d.txt", i)
		lp := filepath.Join(localDir, name)
		writeFile(t, lp, fmt.Sprintf("local-only-%02d", i))
		_ = os.Chtimes(lp, future, future)
	}
	for i := 6; i < 8; i++ {
		name := fmt.Sprintf("doc_%02d.txt", i)
		rp := filepath.Join(remoteDir, name)
		writeFile(t, rp, fmt.Sprintf("remote-only-%02d", i))
		_ = os.Chtimes(rp, future, future)
	}

	ffs.putDelay = 5 * time.Millisecond
	sum, err := DriveSync(ctx, opts)
	if err != nil {
		t.Fatalf("conflict DriveSync failed: %v", err)
	}
	if len(sum.Conflicts) != 4 {
		t.Fatalf("expected 4 conflicts, got %d (%v)", len(sum.Conflicts), sum.Conflicts)
	}
	if sum.Uploaded != 2 {
		t.Fatalf("expected 2 local-only uploads, got %d", sum.Uploaded)
	}
	if sum.Downloaded != 6 { // 4 conflict remote overwrites + 2 remote-only downloads
		t.Fatalf("expected 6 downloads, got %d", sum.Downloaded)
	}

	// Verify no path was ever accessed concurrently by two workers.
	ffs.mu.Lock()
	conc := append([]string(nil), ffs.concurrent...)
	ffs.mu.Unlock()
	if len(conc) > 0 {
		t.Fatalf("detected concurrent access to same path(s): %v", conc)
	}

	// Verify conflict copies exist on both sides with original local edits,
	// and primary files hold the remote edits.
	for i := 0; i < 4; i++ {
		name := fmt.Sprintf("doc_%02d.txt", i)
		wantRemote := fmt.Sprintf("remote-edit-longer-%02d", i)
		if got := readFile(t, filepath.Join(localDir, name)); got != wantRemote {
			t.Fatalf("local %s = %q, want %q", name, got, wantRemote)
		}
		cRel := sum.Conflicts[i]
		wantLocal := fmt.Sprintf("local-edit-%02d", i)
		if got := readFile(t, filepath.Join(localDir, cRel)); got != wantLocal {
			t.Fatalf("local conflict %s = %q, want %q", cRel, got, wantLocal)
		}
		if got := readFile(t, filepath.Join(remoteDir, cRel)); got != wantLocal {
			t.Fatalf("remote conflict %s = %q, want %q", cRel, got, wantLocal)
		}
	}

	// Second pass must be a complete no-op.
	ffs.putDelay = 0
	sum2, err := DriveSync(ctx, opts)
	if err != nil {
		t.Fatalf("second DriveSync failed: %v", err)
	}
	if sum2.Uploaded != 0 || sum2.Downloaded != 0 || len(sum2.Conflicts) != 0 {
		t.Fatalf("expected clean convergence on second pass, got %+v", sum2)
	}
}
