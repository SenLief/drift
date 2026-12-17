package drop

import (
	"context"
	"errors"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func newBackupSource(rel, content string, modTime time.Time, force bool) SendSource {
	return SendSource{
		RelPath:     rel,
		Size:        int64(len(content)),
		ModTimeSec:  modTime.Unix(),
		ForceUpload: force,
		Open: func(offset int64) (io.ReadCloser, error) {
			return io.NopCloser(strings.NewReader(content[offset:])), nil
		},
	}
}

func TestBackupProtocolAuthVersioningOverwriteSkipAndPrune(t *testing.T) {
	tmp := t.TempDir()
	recvDir := filepath.Join(tmp, "recv")
	backupDir := filepath.Join(tmp, "backups")

	const validToken = "pair-secret-123"
	approveCalls := 0
	rec := NewReceiver(recvDir, func(OfferRequest) bool {
		approveCalls++
		return true
	})
	rec.SetBackupDir(backupDir)
	rec.OnPairCheck = func(req PairCheckRequest) PairCheckResponse {
		return PairCheckResponse{Valid: req.PairToken == validToken}
	}
	srv := httptest.NewServer(rec.srv.Handler)
	defer srv.Close()

	ctx := context.Background()
	t1 := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	t3 := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	t4 := time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)

	// 1. Fail-closed auth: missing or wrong PairToken must be rejected with ErrUnpaired.
	err := SendWithOptions(ctx, SendOptions{
		Client:       srv.Client(),
		BaseURL:      srv.URL,
		SenderName:   "mac",
		BackupTask:   "docs",
		ConflictMode: ConflictKeepVersions,
		Sources:      []SendSource{newBackupSource("a.txt", "v1", t1, false)},
	})
	if !errors.Is(err, ErrUnpaired) {
		t.Fatalf("expected ErrUnpaired without pair token, got %v", err)
	}
	if _, err := ListBackupVersions(ctx, srv.Client(), srv.URL, "wrong", "docs"); !errors.Is(err, ErrUnpaired) {
		t.Fatalf("expected ErrUnpaired on ListBackupVersions with wrong token, got %v", err)
	}

	// 2. Initial backup auto-accepts without triggering interactive Approve and preserves mtime on disk.
	var uploaded []string
	err = SendWithOptions(ctx, SendOptions{
		Client:       srv.Client(),
		BaseURL:      srv.URL,
		SenderName:   "mac",
		PairToken:    validToken,
		BackupTask:   "docs",
		ConflictMode: ConflictKeepVersions,
		MaxVersions:  2,
		Sources:      []SendSource{newBackupSource("sub/note.txt", "version-1", t1, false)},
		OnFileDone:   func(rel string) { uploaded = append(uploaded, rel) },
	})
	if err != nil {
		t.Fatalf("initial backup failed: %v", err)
	}
	if approveCalls != 0 {
		t.Fatalf("expected authenticated backup to bypass Approve, got %d calls", approveCalls)
	}
	if len(uploaded) != 1 || uploaded[0] != "sub/note.txt" {
		t.Fatalf("unexpected uploaded callbacks: %v", uploaded)
	}
	dst := filepath.Join(backupDir, "docs", "sub", "note.txt")
	if b, err := os.ReadFile(dst); err != nil || string(b) != "version-1" {
		t.Fatalf("unexpected initial backup content: %q err=%v", string(b), err)
	}
	if fi, err := os.Stat(dst); err != nil || fi.ModTime().Unix() != t1.Unix() {
		t.Fatalf("expected preserved mtime %d, got %v (err=%v)", t1.Unix(), fi.ModTime().Unix(), err)
	}

	// 3. Re-sending identical size + mtime is skipped via OfferResponse.SkipPaths.
	var skipped []string
	uploaded = nil
	err = SendWithOptions(ctx, SendOptions{
		Client:       srv.Client(),
		BaseURL:      srv.URL,
		SenderName:   "mac",
		PairToken:    validToken,
		BackupTask:   "docs",
		ConflictMode: ConflictKeepVersions,
		MaxVersions:  2,
		Sources:      []SendSource{newBackupSource("sub/note.txt", "version-1", t1, false)},
		OnSkipped:    func(paths []string) { skipped = append(skipped, paths...) },
		OnFileDone:   func(rel string) { uploaded = append(uploaded, rel) },
	})
	if err != nil {
		t.Fatalf("re-send skip backup failed: %v", err)
	}
	if len(skipped) != 1 || skipped[0] != "sub/note.txt" || len(uploaded) != 0 {
		t.Fatalf("expected remote skip, skipped=%v uploaded=%v", skipped, uploaded)
	}

	// 4. Three consecutive modifications with MaxVersions=2 must archive old copies into
	// .drift-versions and auto-prune down to 2 archived versions.
	for _, step := range []struct {
		body string
		mt   time.Time
	}{
		{"version-22", t2},
		{"version-333", t3},
		{"version-4444", t4},
	} {
		err = SendWithOptions(ctx, SendOptions{
			Client:       srv.Client(),
			BaseURL:      srv.URL,
			SenderName:   "mac",
			PairToken:    validToken,
			BackupTask:   "docs",
			ConflictMode: ConflictKeepVersions,
			MaxVersions:  2,
			Sources:      []SendSource{newBackupSource("sub/note.txt", step.body, step.mt, false)},
		})
		if err != nil {
			t.Fatalf("modified backup %q failed: %v", step.body, err)
		}
	}
	if b, err := os.ReadFile(dst); err != nil || string(b) != "version-4444" {
		t.Fatalf("expected latest content version-4444, got %q err=%v", string(b), err)
	}
	vers, err := ListBackupVersions(ctx, srv.Client(), srv.URL, validToken, "docs")
	if err != nil {
		t.Fatalf("ListBackupVersions failed: %v", err)
	}
	if vers.Count != 2 {
		t.Fatalf("expected MaxVersions=2 archived copies, got %d: %+v", vers.Count, vers.Versions)
	}
	for _, v := range vers.Versions {
		if v.OrigRelPath != "sub/note.txt" {
			t.Fatalf("expected OrigRelPath sub/note.txt, got %+v", v)
		}
	}

	// 5. Prune keep_last=1 then all=true.
	pr1, err := PruneBackupVersions(ctx, srv.Client(), srv.URL, validToken, BackupPruneRequest{
		Task:     "docs",
		KeepLast: 1,
	})
	if err != nil || pr1.Deleted != 1 {
		t.Fatalf("expected keep_last=1 to delete 1 version, got %+v err=%v", pr1, err)
	}
	prAll, err := PruneBackupVersions(ctx, srv.Client(), srv.URL, validToken, BackupPruneRequest{
		Task: "docs",
		All:  true,
	})
	if err != nil || prAll.Deleted != 1 {
		t.Fatalf("expected all=true to delete remaining 1 version, got %+v err=%v", prAll, err)
	}
	versAfter, err := ListBackupVersions(ctx, srv.Client(), srv.URL, validToken, "docs")
	if err != nil || versAfter.Count != 0 {
		t.Fatalf("expected 0 versions after prune all, got %+v err=%v", versAfter, err)
	}

	// 6. Overwrite mode replaces in place without creating .drift-versions.
	err = SendWithOptions(ctx, SendOptions{
		Client:       srv.Client(),
		BaseURL:      srv.URL,
		SenderName:   "mac",
		PairToken:    validToken,
		BackupTask:   "docs",
		ConflictMode: ConflictOverwrite,
		Sources:      []SendSource{newBackupSource("sub/note.txt", "overwritten-body", t4.Add(time.Hour), false)},
	})
	if err != nil {
		t.Fatalf("overwrite backup failed: %v", err)
	}
	if b, err := os.ReadFile(dst); err != nil || string(b) != "overwritten-body" {
		t.Fatalf("expected overwritten-body, got %q err=%v", string(b), err)
	}
	versOW, err := ListBackupVersions(ctx, srv.Client(), srv.URL, validToken, "docs")
	if err != nil || versOW.Count != 0 {
		t.Fatalf("overwrite mode must not create versions, got %+v err=%v", versOW, err)
	}

	// 7. Skip mode (photo album style): same size skips even if mtime differs.
	err = SendWithOptions(ctx, SendOptions{
		Client:       srv.Client(),
		BaseURL:      srv.URL,
		SenderName:   "pixel",
		PairToken:    validToken,
		BackupTask:   "photos",
		ConflictMode: ConflictSkip,
		Sources:      []SendSource{newBackupSource("2026/12/IMG_001.jpg", "jpeg-bytes", t1, false)},
	})
	if err != nil {
		t.Fatalf("initial photo backup failed: %v", err)
	}
	skipped = nil
	err = SendWithOptions(ctx, SendOptions{
		Client:       srv.Client(),
		BaseURL:      srv.URL,
		SenderName:   "pixel",
		PairToken:    validToken,
		BackupTask:   "photos",
		ConflictMode: ConflictSkip,
		Sources:      []SendSource{newBackupSource("2026/12/IMG_001.jpg", "jpeg-bytes", t4, false)},
		OnSkipped:    func(paths []string) { skipped = append(skipped, paths...) },
	})
	if err != nil || len(skipped) != 1 || skipped[0] != "2026/12/IMG_001.jpg" {
		t.Fatalf("expected ConflictSkip to skip same-size photo, skipped=%v err=%v", skipped, err)
	}

	// 8. Reserved .drift-versions path injection must be rejected.
	err = SendWithOptions(ctx, SendOptions{
		Client:       srv.Client(),
		BaseURL:      srv.URL,
		SenderName:   "mac",
		PairToken:    validToken,
		BackupTask:   "docs",
		ConflictMode: ConflictOverwrite,
		Sources:      []SendSource{newBackupSource(".drift-versions/evil.txt", "bad", t1, true)},
	})
	if err == nil {
		t.Fatal("expected upload into reserved .drift-versions path to fail")
	}
}

func TestSameSecondVersionOrderingAndPruning(t *testing.T) {
	orig0, ts0, key0, ok0 := parseVersionRelPath("sub/note~20261217-170000.txt")
	orig1, ts1, key1, ok1 := parseVersionRelPath("sub/note~20261217-170000-01.txt")
	orig2, ts2, key2, ok2 := parseVersionRelPath("sub/note~20261217-170000-02.txt")
	if !ok0 || !ok1 || !ok2 {
		t.Fatalf("parseVersionRelPath failed: ok=%v,%v,%v", ok0, ok1, ok2)
	}
	if orig0 != "sub/note.txt" || orig1 != "sub/note.txt" || orig2 != "sub/note.txt" {
		t.Fatalf("unexpected orig paths: %q %q %q", orig0, orig1, orig2)
	}
	if ts0 != "20261217-170000" || ts1 != ts0 || ts2 != ts0 {
		t.Fatalf("unexpected timestamps: %q %q %q", ts0, ts1, ts2)
	}
	if !(key0 < key1 && key1 < key2) {
		t.Fatalf("expected strictly increasing sortKey for same-second copies, got %q, %q, %q", key0, key1, key2)
	}

	taskRoot := t.TempDir()
	verDir := filepath.Join(taskRoot, BackupVersionsDir, "sub")
	if err := os.MkdirAll(verDir, 0o755); err != nil {
		t.Fatal(err)
	}
	v0 := filepath.Join(verDir, "note~20261217-170000.txt")
	v1 := filepath.Join(verDir, "note~20261217-170000-01.txt")
	v2 := filepath.Join(verDir, "note~20261217-170000-02.txt")
	for p, body := range map[string]string{v0: "oldest", v1: "middle", v2: "newest"} {
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	pruneFileVersionsExcess(taskRoot, "sub/note.txt", 2)
	if _, err := os.Stat(v0); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected oldest same-second version %s to be pruned, stat err=%v", v0, err)
	}
	for _, keep := range []string{v1, v2} {
		if _, err := os.Stat(keep); err != nil {
			t.Fatalf("expected newer version %s to be preserved, stat err=%v", keep, err)
		}
	}
}

func TestSetBackupDirConcurrentRace(t *testing.T) {
	tmp := t.TempDir()
	rec := NewReceiver(filepath.Join(tmp, "recv"), func(OfferRequest) bool { return true })
	dirA := filepath.Join(tmp, "backups-a")
	dirB := filepath.Join(tmp, "backups-b")
	rec.SetBackupDir(dirA)
	srv := httptest.NewServer(rec.srv.Handler)
	defer srv.Close()

	ctx := context.Background()
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			if i%2 == 0 {
				rec.SetBackupDir(dirA)
			} else {
				rec.SetBackupDir(dirB)
			}
		}
	}()
	go func() {
		defer wg.Done()
		now := time.Now()
		for i := 0; i < 10; i++ {
			_ = SendWithOptions(ctx, SendOptions{
				Client:       srv.Client(),
				BaseURL:      srv.URL,
				SenderName:   "race-test",
				BackupTask:   "concurrent",
				ConflictMode: ConflictOverwrite,
				Sources:      []SendSource{newBackupSource("a.txt", "hello", now, true)},
			})
		}
	}()
	wg.Wait()
}

func TestIncomingBackupAutoAcceptCustomDirAndLocalManagement(t *testing.T) {
	tmp := t.TempDir()
	recvDir := filepath.Join(tmp, "recv")
	backupDir := filepath.Join(tmp, "backups")
	customDir := filepath.Join(tmp, "custom-ssd", "pixel-archive")

	quickApproveCalls := 0
	quickFileDoneCalls := 0
	var backupEvents []BackupReceiveEvent

	rec := NewReceiver(recvDir, func(OfferRequest) bool {
		quickApproveCalls++
		return false // Quick Drop denies; authenticated incremental backups still auto-accept!
	})
	rec.SetBackupDir(backupDir)
	rec.OnReceived = func(string) {
		quickFileDoneCalls++
	}
	rec.OnBackupReceived = func(ev BackupReceiveEvent) {
		backupEvents = append(backupEvents, ev)
	}
	srv := httptest.NewServer(rec.srv.Handler)
	defer srv.Close()

	ctx := context.Background()
	t1 := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)

	// 1. Authenticated backups always auto-accept without invoking Quick Drop Approve or OnReceived.
	if err := SendWithOptions(ctx, SendOptions{
		Client:       srv.Client(),
		BaseURL:      srv.URL,
		SenderName:   "Pixel-9",
		BackupTask:   "phone-photos",
		ConflictMode: ConflictKeepVersions,
		Sources:      []SendSource{newBackupSource("Camera/a.txt", "v1-content", t1, false)},
	}); err != nil {
		t.Fatalf("first backup failed: %v", err)
	}
	if quickApproveCalls != 0 {
		t.Fatalf("expected backups to auto-accept without Quick Drop Approve, got %d", quickApproveCalls)
	}
	if quickFileDoneCalls != 0 {
		t.Fatalf("backup must not trigger Quick Drop OnReceived, got %d", quickFileDoneCalls)
	}
	if len(backupEvents) != 1 || backupEvents[0].Task != "phone-photos" || backupEvents[0].ReceivedCount != 1 ||
		len(backupEvents[0].ReceivedFiles) != 1 || backupEvents[0].ReceivedFiles[0] != "Camera/a.txt" {
		t.Fatalf("unexpected backup receive events: %+v", backupEvents)
	}

	// 2. Relocate incoming task to a custom directory outside backupDir (migrating existing files).
	gotDir, err := SetLocalBackupDir(backupDir, "phone-photos", customDir, true)
	if err != nil || gotDir != customDir {
		t.Fatalf("SetLocalBackupDir failed: dir=%q err=%v", gotDir, err)
	}
	if b, err := os.ReadFile(filepath.Join(customDir, "Camera", "a.txt")); err != nil || string(b) != "v1-content" {
		t.Fatalf("expected migrated file in customDir, got %q err=%v", string(b), err)
	}

	// 3. Subsequent backup automatically writes directly into customDir and archives old version there.
	if err := SendWithOptions(ctx, SendOptions{
		Client:       srv.Client(),
		BaseURL:      srv.URL,
		SenderName:   "Pixel-9",
		BackupTask:   "phone-photos",
		ConflictMode: ConflictKeepVersions,
		Sources:      []SendSource{newBackupSource("Camera/a.txt", "v2-updated", t2, false)},
	}); err != nil {
		t.Fatalf("second backup into customDir failed: %v", err)
	}

	// 4. ListLocalIncomingBackups & ListLocalBackupFiles seamlessly resolve customDir.
	incoming, err := ListLocalIncomingBackups(backupDir)
	if err != nil || len(incoming) != 1 {
		t.Fatalf("expected 1 local incoming backup, got %+v err=%v", incoming, err)
	}
	if incoming[0].SenderName != "Pixel-9" || incoming[0].LocalDir != customDir || !incoming[0].IsCustomDir ||
		incoming[0].FileCount != 1 || incoming[0].VersionCount != 1 {
		t.Fatalf("unexpected incoming backup summary: %+v", incoming[0])
	}
	subEntries, err := ListLocalBackupFiles(backupDir, "phone-photos", "Camera")
	if err != nil || len(subEntries) != 1 || subEntries[0].RelPath != "Camera/a.txt" {
		t.Fatalf("unexpected sub entries: %+v err=%v", subEntries, err)
	}

	// 5. Lossless RestoreLocalBackupVersion restores v1-content inside customDir and archives v2-updated.
	vers, err := ListLocalBackupVersions(backupDir, "phone-photos")
	if err != nil || vers.Count != 1 {
		t.Fatalf("expected 1 local version, got %+v err=%v", vers, err)
	}
	origRestored, err := RestoreLocalBackupVersion(backupDir, "phone-photos", vers.Versions[0].VersionPath)
	if err != nil || origRestored != "Camera/a.txt" {
		t.Fatalf("RestoreLocalBackupVersion failed: orig=%q err=%v", origRestored, err)
	}
	gotBytes, err := os.ReadFile(filepath.Join(customDir, "Camera", "a.txt"))
	if err != nil || string(gotBytes) != "v1-content" {
		t.Fatalf("expected restored v1-content in customDir, got %q err=%v", string(gotBytes), err)
	}

	// 6. DeleteLocalBackupTask(deleteFiles=false) hides record but preserves customDir; deleteFiles=true removes customDir.
	if err := DeleteLocalBackupTask(backupDir, "phone-photos", false); err != nil {
		t.Fatalf("hide incoming backup failed: %v", err)
	}
	afterHide, _ := ListLocalIncomingBackups(backupDir)
	if len(afterHide) != 0 {
		t.Fatalf("expected hidden task excluded from listing, got %+v", afterHide)
	}
	if _, err := os.Stat(filepath.Join(customDir, "Camera", "a.txt")); err != nil {
		t.Fatalf("hide must keep customDir files intact: %v", err)
	}
	if err := DeleteLocalBackupTask(backupDir, "phone-photos", true); err != nil {
		t.Fatalf("delete incoming backup files failed: %v", err)
	}
	if _, err := os.Stat(customDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected customDir removed on deleteFiles=true, err=%v", err)
	}
}
