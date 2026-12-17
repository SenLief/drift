package remote

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/drift/drift/internal/config"
	"github.com/drift/drift/internal/drop"
)

func TestRunBackupIncrementalFastHashOneWayAndFullCheck(t *testing.T) {
	tmp := t.TempDir()
	srcDir := filepath.Join(tmp, "source")
	stateDir := filepath.Join(tmp, "state")
	backupDir := filepath.Join(tmp, "remote-backups")

	if err := os.MkdirAll(filepath.Join(srcDir, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(srcDir, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, ".git", "HEAD"), []byte("ref: refs/heads/main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "a.txt"), []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "sub", "b.txt"), []byte("keep-me-forever"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "ignored.log"), []byte("skip"), 0o644); err != nil {
		t.Fatal(err)
	}

	const pairTok = "backup-pair-tok"
	rec := drop.NewReceiver(filepath.Join(tmp, "recv"), nil)
	rec.SetBackupDir(backupDir)
	rec.OnPairCheck = func(req drop.PairCheckRequest) drop.PairCheckResponse {
		return drop.PairCheckResponse{Valid: req.PairToken == pairTok, DeviceName: "BackupHost"}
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

	cfg := config.DefaultConfig()
	cfg.DeviceName = "WorkMac"
	cfg.Server.KeyFile = filepath.Join(tmp, "key.json")
	cfg.Drop.SavedPeers = []config.SavedPeer{
		{Name: "BackupHost", Addr: baseURL, LANAddr: baseURL, PairToken: pairTok},
	}

	task := config.BackupTaskConfig{
		Name:         "work-docs",
		LocalPath:    srcDir,
		Target:       "BackupHost",
		ConflictMode: drop.ConflictKeepVersions,
		MaxVersions:  5,
		IgnoreGit:    true,
		ExtraIgnores: []string{"*.log"},
	}

	ctx := context.Background()

	// 1. Initial backup: uploads 2 files (.git and *.log filtered out).
	sum1, err := RunBackup(ctx, cfg, BackupRunOptions{Task: task, StateDir: stateDir})
	if err != nil {
		t.Fatalf("initial RunBackup failed: %v", err)
	}
	if sum1.Scanned != 2 || sum1.Uploaded != 2 || sum1.SkippedLocal != 0 || sum1.SkippedRemote != 0 {
		t.Fatalf("unexpected initial summary: %+v", sum1)
	}
	if _, err := os.Stat(filepath.Join(backupDir, "work-docs", ".git", "HEAD")); !os.IsNotExist(err) {
		t.Fatalf("expected .git to be ignored")
	}
	if _, err := os.Stat(filepath.Join(backupDir, "work-docs", "ignored.log")); !os.IsNotExist(err) {
		t.Fatalf("expected *.log to be ignored")
	}

	// 2. Immediate re-run: 100% skipped locally (zero network upload).
	sum2, err := RunBackup(ctx, cfg, BackupRunOptions{Task: task, StateDir: stateDir})
	if err != nil {
		t.Fatalf("second RunBackup failed: %v", err)
	}
	if sum2.Scanned != 2 || sum2.Uploaded != 0 || sum2.SkippedLocal != 2 {
		t.Fatalf("expected 100%% local skip, got %+v", sum2)
	}

	// 3. Touch mtime without changing content: FastFileHash must avoid false re-upload.
	future := time.Now().Add(2 * time.Minute)
	if err := os.Chtimes(filepath.Join(srcDir, "a.txt"), future, future); err != nil {
		t.Fatal(err)
	}
	sum3, err := RunBackup(ctx, cfg, BackupRunOptions{Task: task, StateDir: stateDir})
	if err != nil {
		t.Fatalf("touch RunBackup failed: %v", err)
	}
	if sum3.Uploaded != 0 || sum3.SkippedLocal != 2 {
		t.Fatalf("expected FastFileHash to skip touched unchanged file, got %+v", sum3)
	}

	// 4. Same-size content modification ("hello" -> "world", 5 bytes) with new mtime:
	// must upload with ForceUpload and archive previous "hello" into .drift-versions.
	if err := os.WriteFile(filepath.Join(srcDir, "a.txt"), []byte("world"), 0o644); err != nil {
		t.Fatal(err)
	}
	future2 := future.Add(2 * time.Minute)
	if err := os.Chtimes(filepath.Join(srcDir, "a.txt"), future2, future2); err != nil {
		t.Fatal(err)
	}
	sum4, err := RunBackup(ctx, cfg, BackupRunOptions{Task: task, StateDir: stateDir})
	if err != nil {
		t.Fatalf("same-size edit RunBackup failed: %v", err)
	}
	if sum4.Uploaded != 1 || sum4.SkippedLocal != 1 {
		t.Fatalf("expected 1 uploaded & 1 skipped, got %+v", sum4)
	}
	if b, err := os.ReadFile(filepath.Join(backupDir, "work-docs", "a.txt")); err != nil || string(b) != "world" {
		t.Fatalf("expected updated remote content 'world', got %q err=%v", string(b), err)
	}
	vers, _, err := ListBackupVersions(ctx, cfg, "BackupHost", "work-docs")
	if err != nil || vers.Count != 1 || vers.Versions[0].OrigRelPath != "a.txt" {
		t.Fatalf("expected 1 archived version of a.txt, got %+v err=%v", vers, err)
	}

	// 5. Local deletion MUST NOT delete remote backup (strict one-way append-only).
	if err := os.Remove(filepath.Join(srcDir, "sub", "b.txt")); err != nil {
		t.Fatal(err)
	}
	sum5, err := RunBackup(ctx, cfg, BackupRunOptions{Task: task, StateDir: stateDir})
	if err != nil {
		t.Fatalf("post-delete RunBackup failed: %v", err)
	}
	if sum5.Scanned != 1 || sum5.Uploaded != 0 {
		t.Fatalf("unexpected post-delete summary: %+v", sum5)
	}
	if b, err := os.ReadFile(filepath.Join(backupDir, "work-docs", "sub", "b.txt")); err != nil || string(b) != "keep-me-forever" {
		t.Fatalf("expected remote b.txt to remain intact after local delete, got %q err=%v", string(b), err)
	}

	// 6. Simulate fresh client (empty stateDir) + FullCheck: receiver SkipPaths avoids re-upload.
	emptyStateDir := filepath.Join(tmp, "fresh-state")
	sum6, err := RunBackup(ctx, cfg, BackupRunOptions{Task: task, FullCheck: true, StateDir: emptyStateDir})
	if err != nil {
		t.Fatalf("fresh-state FullCheck RunBackup failed: %v", err)
	}
	if sum6.Uploaded != 0 || sum6.SkippedRemote != 1 {
		t.Fatalf("expected remote SkipPaths to avoid re-upload on fresh state, got %+v", sum6)
	}

	// 7. Prune remote versions via remote wrapper.
	pr, _, err := PruneBackupVersions(ctx, cfg, "BackupHost", drop.BackupPruneRequest{
		Task: "work-docs",
		All:  true,
	})
	if err != nil || pr.Deleted != 1 {
		t.Fatalf("expected PruneBackupVersions to delete 1 version, got %+v err=%v", pr, err)
	}
}
