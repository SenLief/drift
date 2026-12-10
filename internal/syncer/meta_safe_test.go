package syncer

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/rclone/rclone/fs"
)

type failOncePutFs struct {
	fs.Fs
	failNextPut bool
	truncate    bool
	rootDir     string
}

func (f *failOncePutFs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	if f.failNextPut {
		f.failNextPut = false
		if f.truncate {
			p := filepath.Join(f.rootDir, filepath.FromSlash(src.Remote()))
			_ = os.MkdirAll(filepath.Dir(p), 0o755)
			// Simulate a truncated/corrupted partial JSON written before disconnect.
			_ = os.WriteFile(p, []byte("{\"revision\": 99, \"last_de"), 0o644)
		}
		return nil, errors.New("simulated disconnect during inplace meta write")
	}
	return f.Fs.Put(ctx, in, src, options...)
}

func TestRemoteMetaCorruptedFallbackAndRecovery(t *testing.T) {
	ctx := context.Background()
	remoteDir := t.TempDir()
	localDir := t.TempDir()
	writeFile(t, filepath.Join(localDir, "a.txt"), "hello")

	rfs, err := OpenLocalFs(ctx, remoteDir)
	if err != nil {
		t.Fatal(err)
	}
	defer ShutdownFs(ctx, rfs)

	// 1. Seed valid revision 3 on remote.
	prev := &ProjectMeta{Revision: 3, LastDevice: "dev-a", UpdatedAt: "2026-12-10T00:00:00Z"}
	if err := WriteRemoteMetaSafe(ctx, rfs, prev, nil); err != nil {
		t.Fatal(err)
	}

	// 2. Simulate interrupted inplace write that leaves truncated JSON -> WriteRemoteMetaSafe must roll back to rev 3.
	ff := &failOncePutFs{Fs: rfs, failNextPut: true, truncate: true, rootDir: remoteDir}
	next := &ProjectMeta{Revision: 4, LastDevice: "dev-a", UpdatedAt: "2026-12-10T01:00:00Z"}
	if err := WriteRemoteMetaSafe(ctx, ff, next, prev); err == nil {
		t.Fatalf("expected WriteRemoteMetaSafe to return simulated error")
	}
	got, err := ReadRemoteMeta(ctx, rfs)
	if err != nil {
		t.Fatalf("ReadRemoteMeta after rollback failed: %v", err)
	}
	if got.Corrupted || got.Revision != 3 {
		t.Fatalf("expected rollback to rev 3 (Corrupted=false), got %+v", got)
	}

	// 3. Manually corrupt .drift/meta.json without fallback -> ReadRemoteMeta detects Corrupted=true.
	if err := os.WriteFile(filepath.Join(remoteDir, MetaRelPath), []byte("{\"revision\":"), 0o644); err != nil {
		t.Fatal(err)
	}
	corruptMeta, err := ReadRemoteMeta(ctx, rfs)
	if err != nil {
		t.Fatalf("ReadRemoteMeta on corrupted file must not hard-fail, got %v", err)
	}
	if !corruptMeta.Corrupted {
		t.Fatalf("expected Corrupted=true, got %+v", corruptMeta)
	}

	// Non-force Push must refuse to silently overwrite when remote meta is corrupted.
	_, err = Push(ctx, SyncOptions{
		ProjectName: "meta-test",
		DeviceName:  "dev-a",
		LocalDir:    localDir,
		RemoteFs:    rfs,
	})
	var conflictErr *SyncConflictError
	if !errors.As(err, &conflictErr) {
		t.Fatalf("expected SyncConflictError on corrupted remote meta, got %v", err)
	}

	// Force Push rebuilds valid remote meta.json.
	rebuilt, err := Push(ctx, SyncOptions{
		ProjectName: "meta-test",
		DeviceName:  "dev-a",
		LocalDir:    localDir,
		RemoteFs:    rfs,
		Force:       true,
	})
	if err != nil {
		t.Fatalf("force Push recovery failed: %v", err)
	}
	if rebuilt.Revision != 1 {
		t.Fatalf("expected rebuilt revision 1, got %d", rebuilt.Revision)
	}
	after, err := ReadRemoteMeta(ctx, rfs)
	if err != nil || after.Corrupted || after.Revision != 1 {
		t.Fatalf("expected clean rev 1 after force push, got %+v err=%v", after, err)
	}

	// 4. If .drift/meta.json is corrupted but legacy .agsync/meta.json is valid, ReadRemoteMeta falls back cleanly.
	writeFile(t, filepath.Join(remoteDir, LegacyMetaRelPath), `{"revision":7,"last_device":"legacy","updated_at":"2026-12-09T00:00:00Z"}`)
	if err := os.WriteFile(filepath.Join(remoteDir, MetaRelPath), []byte("{broken"), 0o644); err != nil {
		t.Fatal(err)
	}
	fb, err := ReadRemoteMeta(ctx, rfs)
	if err != nil || fb.Corrupted || fb.Revision != 7 {
		t.Fatalf("expected legacy fallback rev 7, got %+v err=%v", fb, err)
	}
}
