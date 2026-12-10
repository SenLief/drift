package syncer

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestManualPushPullAndRevisionLock(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	devA := filepath.Join(tmp, "devA")
	devB := filepath.Join(tmp, "devB")
	rem := filepath.Join(tmp, "remote")
	snap := filepath.Join(tmp, "_snapshots", "p1", "20260101-000000")

	if err := os.MkdirAll(devA, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(devA, "hello.txt"), []byte("v1"), 0o644); err != nil {
		t.Fatal(err)
	}
	rfs, err := OpenLocalFs(ctx, rem)
	if err != nil {
		t.Fatal(err)
	}
	m, err := Push(ctx, SyncOptions{ProjectName: "p1", DeviceName: "A", LocalDir: devA, RemoteFs: rfs})
	if err != nil || m.Revision != 1 {
		t.Fatalf("push1 failed: m=%+v err=%v", m, err)
	}
	if err := os.MkdirAll(devB, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := Push(ctx, SyncOptions{ProjectName: "p1", DeviceName: "B", LocalDir: devB, RemoteFs: rfs}); err == nil {
		t.Fatal("expected revision lock error on stale push")
	}
	if _, err := Pull(ctx, SyncOptions{ProjectName: "p1", DeviceName: "B", LocalDir: devB, RemoteFs: rfs}); err != nil {
		t.Fatalf("pull failed: %v", err)
	}

	// Modify file on devA and push with SnapshotRoot; previous version must be preserved in snapshot dir.
	time.Sleep(1100 * time.Millisecond)
	if err := os.WriteFile(filepath.Join(devA, "hello.txt"), []byte("v2-updated"), 0o644); err != nil {
		t.Fatal(err)
	}
	snapFs, err := OpenLocalFs(ctx, snap)
	if err != nil {
		t.Fatal(err)
	}
	m2, err := Push(ctx, SyncOptions{ProjectName: "p1", DeviceName: "A", LocalDir: devA, RemoteFs: rfs, SnapshotRoot: snapFs})
	if err != nil || m2.Revision != 2 {
		t.Fatalf("push2 with snapshot failed: m=%+v err=%v", m2, err)
	}
	b, err := os.ReadFile(filepath.Join(snap, "hello.txt"))
	if err != nil || string(b) != "v1" {
		t.Fatalf("expected snapshot backup of v1, got %q err=%v", string(b), err)
	}
}

func TestDriveBiSyncAndConflict(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	loc := filepath.Join(tmp, "loc")
	rem := filepath.Join(tmp, "rem")
	_ = os.MkdirAll(loc, 0o755)
	_ = os.WriteFile(filepath.Join(loc, "doc.txt"), []byte("base"), 0o644)
	_ = os.WriteFile(filepath.Join(loc, "del.txt"), []byte("remove-me"), 0o644)

	rfs, err := OpenLocalFs(ctx, rem)
	if err != nil {
		t.Fatal(err)
	}
	opts := SyncOptions{ProjectName: "drive1", DeviceName: "mac", LocalDir: loc, RemoteFs: rfs}
	if _, err := DriveSync(ctx, opts); err != nil {
		t.Fatal(err)
	}

	// Test concurrent modification conflict + local delete propagation.
	time.Sleep(1100 * time.Millisecond)
	_ = os.WriteFile(filepath.Join(loc, "doc.txt"), []byte("local-edit"), 0o644)
	_ = os.WriteFile(filepath.Join(rem, "doc.txt"), []byte("remote-edit-longer"), 0o644)
	_ = os.Remove(filepath.Join(loc, "del.txt"))

	sum, err := DriveSync(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	if len(sum.Conflicts) != 1 || sum.DeletedRem != 1 {
		t.Fatalf("expected 1 conflict and 1 remote delete, got %+v", sum)
	}
	if _, err := os.Stat(filepath.Join(rem, "del.txt")); !os.IsNotExist(err) {
		t.Fatalf("expected remote del.txt to be deleted, err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(rem, sum.Conflicts[0])); err != nil {
		t.Fatalf("expected conflict copy synced to remote: %v", err)
	}
}

func TestExtraIgnoresAndProgressCallback(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	loc := filepath.Join(tmp, "src")
	rem := filepath.Join(tmp, "rem")
	remDrive := filepath.Join(tmp, "rem-drive")

	mustWrite := func(rel, content string) {
		p := filepath.Join(loc, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	mustWrite("keep.txt", "important data")
	mustWrite("nested/ok.md", "keep me too")
	mustWrite("node_modules/pkg/index.js", "should be ignored")
	mustWrite("dist/app.js", "ignored build artifact")
	mustWrite("sub/cache/tmp.bin", "ignored nested dir")
	mustWrite("debug.log", "ignored log")

	rfs, err := OpenLocalFs(ctx, rem)
	if err != nil {
		t.Fatal(err)
	}
	var gotProgress []SyncProgress
	ignores := []string{"node_modules", "dist/", "sub/cache", "*.log"}
	if _, err := Push(ctx, SyncOptions{
		ProjectName:        "ign-test",
		DeviceName:         "mac",
		LocalDir:           loc,
		RemoteFs:           rfs,
		IgnoreGit:          true,
		ExtraIgnores:       ignores,
		Transfers:          4,
		MultiThreadStreams: 2,
		OnProgress: func(p SyncProgress) {
			gotProgress = append(gotProgress, p)
		},
	}); err != nil {
		t.Fatalf("Push with ExtraIgnores failed: %v", err)
	}

	if _, err := os.Stat(filepath.Join(rem, "keep.txt")); err != nil {
		t.Fatalf("expected keep.txt synced: %v", err)
	}
	if _, err := os.Stat(filepath.Join(rem, "nested/ok.md")); err != nil {
		t.Fatalf("expected nested/ok.md synced: %v", err)
	}
	for _, excluded := range []string{
		"node_modules/pkg/index.js",
		"dist/app.js",
		"sub/cache/tmp.bin",
		"debug.log",
	} {
		if _, err := os.Stat(filepath.Join(rem, excluded)); !os.IsNotExist(err) {
			t.Fatalf("expected %s to be excluded by ExtraIgnores, stat err=%v", excluded, err)
		}
	}
	if len(gotProgress) == 0 || gotProgress[len(gotProgress)-1].BytesDone == 0 {
		t.Fatalf("expected OnProgress reports with non-zero bytes, got %+v", gotProgress)
	}

	// Verify DriveSync also honors the exact same ExtraIgnores.
	rfsDrive, err := OpenLocalFs(ctx, remDrive)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DriveSync(ctx, SyncOptions{
		ProjectName:  "ign-drive",
		DeviceName:   "mac",
		LocalDir:     loc,
		RemoteFs:     rfsDrive,
		IgnoreGit:    true,
		ExtraIgnores: ignores,
	}); err != nil {
		t.Fatalf("DriveSync with ExtraIgnores failed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(remDrive, "keep.txt")); err != nil {
		t.Fatalf("expected keep.txt synced in DriveSync: %v", err)
	}
	for _, excluded := range []string{
		"node_modules/pkg/index.js",
		"dist/app.js",
		"sub/cache/tmp.bin",
		"debug.log",
	} {
		if _, err := os.Stat(filepath.Join(remDrive, excluded)); !os.IsNotExist(err) {
			t.Fatalf("expected %s excluded in DriveSync, stat err=%v", excluded, err)
		}
	}
}

func TestPushAndPullConflictProtection(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	devA := filepath.Join(tmp, "devA")
	devB := filepath.Join(tmp, "devB")
	rem := filepath.Join(tmp, "remote")

	_ = os.MkdirAll(devA, 0o755)
	_ = os.MkdirAll(devB, 0o755)
	_ = os.WriteFile(filepath.Join(devA, "a.txt"), []byte("from-A"), 0o644)
	_ = os.WriteFile(filepath.Join(devB, "b.txt"), []byte("from-B"), 0o644)

	rfs, err := OpenLocalFs(ctx, rem)
	if err != nil {
		t.Fatal(err)
	}

	// 1. A pushes rev 1 to remote.
	if _, err := Push(ctx, SyncOptions{ProjectName: "p-conf", DeviceName: "A", LocalDir: devA, RemoteFs: rfs}); err != nil {
		t.Fatalf("A push failed: %v", err)
	}

	// 2. B tries to Push without pulling -> must fail with SyncConflictError{Action: "push"} and NOT overwrite remote!
	_, err = Push(ctx, SyncOptions{ProjectName: "p-conf", DeviceName: "B", LocalDir: devB, RemoteFs: rfs})
	var ce *SyncConflictError
	if !errors.As(err, &ce) || ce.Action != "push" {
		t.Fatalf("expected push SyncConflictError, got %v", err)
	}
	if _, statErr := os.Stat(filepath.Join(rem, "a.txt")); statErr != nil {
		t.Fatalf("remote a.txt must not be overwritten on blocked push: %v", statErr)
	}

	// 3. B tries to Pull while devB already has local file b.txt -> must fail with SyncConflictError{Action: "pull"}!
	_, err = Pull(ctx, SyncOptions{ProjectName: "p-conf", DeviceName: "B", LocalDir: devB, RemoteFs: rfs})
	ce = nil
	if !errors.As(err, &ce) || ce.Action != "pull" || ce.LocalNewerCount != 1 {
		t.Fatalf("expected pull SyncConflictError with LocalNewerCount=1, got %v", err)
	}
	if _, statErr := os.Stat(filepath.Join(devB, "b.txt")); statErr != nil {
		t.Fatalf("local b.txt must not be overwritten on blocked pull: %v", statErr)
	}

	// 4. B explicitly forces Pull -> succeeds and pulls a.txt cleanly.
	if _, err := Pull(ctx, SyncOptions{ProjectName: "p-conf", DeviceName: "B", LocalDir: devB, RemoteFs: rfs, Force: true}); err != nil {
		t.Fatalf("forced pull failed: %v", err)
	}
	if _, statErr := os.Stat(filepath.Join(devB, "a.txt")); statErr != nil {
		t.Fatalf("expected a.txt pulled after forced pull: %v", statErr)
	}

	// 5. After clean pull, modifying a.txt locally with a future mtime must trigger Pull warning again.
	future := time.Now().Add(5 * time.Second)
	_ = os.WriteFile(filepath.Join(devB, "a.txt"), []byte("local-unsaved-edit"), 0o644)
	_ = os.Chtimes(filepath.Join(devB, "a.txt"), future, future)
	_, err = Pull(ctx, SyncOptions{ProjectName: "p-conf", DeviceName: "B", LocalDir: devB, RemoteFs: rfs})
	ce = nil
	if !errors.As(err, &ce) || ce.Action != "pull" {
		t.Fatalf("expected pull SyncConflictError after local edit, got %v", err)
	}

	// 6. Unversioned non-empty remote must warn on initial Push (local rev 0, remote rev 0).
	remUnver := filepath.Join(tmp, "rem-unver")
	_ = os.MkdirAll(remUnver, 0o755)
	_ = os.WriteFile(filepath.Join(remUnver, "existing.txt"), []byte("keep"), 0o644)
	rfsUnver, err := OpenLocalFs(ctx, remUnver)
	if err != nil {
		t.Fatal(err)
	}
	freshLocal := filepath.Join(tmp, "fresh")
	_ = os.MkdirAll(freshLocal, 0o755)
	_ = os.WriteFile(filepath.Join(freshLocal, "new.txt"), []byte("new"), 0o644)
	_, err = Push(ctx, SyncOptions{ProjectName: "p-unver", DeviceName: "B", LocalDir: freshLocal, RemoteFs: rfsUnver})
	ce = nil
	if !errors.As(err, &ce) || ce.Action != "push" || !ce.RemoteHasFiles {
		t.Fatalf("expected unversioned remote push conflict, got %v", err)
	}
}

func TestDriftIgnoreOverridesGitIgnore(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	loc := filepath.Join(tmp, "loc")
	rem := filepath.Join(tmp, "rem")
	pulled := filepath.Join(tmp, "pulled")

	if err := os.MkdirAll(filepath.Join(loc, "dist"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(loc, ".gitignore"), []byte("dist/\nPROJECT_MEMORY.md\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(loc, ".driftignore"), []byte("!PROJECT_MEMORY.md\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(loc, "PROJECT_MEMORY.md"), []byte("# memory"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(loc, "dist", "bin"), []byte("artifact"), 0o644); err != nil {
		t.Fatal(err)
	}

	rfs, err := OpenLocalFs(ctx, rem)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Push(ctx, SyncOptions{ProjectName: "mem-sync", DeviceName: "A", LocalDir: loc, RemoteFs: rfs}); err != nil {
		t.Fatalf("Push failed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(rem, "PROJECT_MEMORY.md")); err != nil {
		t.Fatalf("expected PROJECT_MEMORY.md synced despite .gitignore: %v", err)
	}
	if _, err := os.Stat(filepath.Join(rem, "dist", "bin")); !os.IsNotExist(err) {
		t.Fatalf("expected dist/bin to remain excluded by .gitignore, stat err=%v", err)
	}

	if _, err := Pull(ctx, SyncOptions{ProjectName: "mem-sync", DeviceName: "B", LocalDir: pulled, RemoteFs: rfs, Force: true}); err != nil {
		t.Fatalf("Pull failed: %v", err)
	}
	b, err := os.ReadFile(filepath.Join(pulled, "PROJECT_MEMORY.md"))
	if err != nil || string(b) != "# memory" {
		t.Fatalf("expected pulled PROJECT_MEMORY.md, got %q err=%v", string(b), err)
	}
}
