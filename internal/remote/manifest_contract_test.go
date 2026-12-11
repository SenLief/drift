package remote

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"testing"
	"time"

	"github.com/drift/drift/internal/syncer"
	"github.com/drift/drift/internal/syncrpc"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/filter"
	"github.com/rclone/rclone/fs/walk"
)

func listViaSnapshotFs(t *testing.T, ctx context.Context, rfs fs.Fs, flt *filter.Filter) (map[string]syncer.FileSig, error) {
	t.Helper()
	sctx := filter.ReplaceConfig(ctx, flt)
	res := map[string]syncer.FileSig{}
	err := walk.ListR(sctx, rfs, "", false, -1, walk.ListObjects, func(entries fs.DirEntries) error {
		for _, e := range entries {
			if obj, ok := e.(fs.Object); ok {
				res[obj.Remote()] = syncer.FileSig{
					Size:       obj.Size(),
					ModTimeSec: obj.ModTime(sctx).UTC().Unix(),
				}
			}
		}
		return nil
	})
	if errors.Is(err, fs.ErrorDirNotFound) {
		return res, nil
	}
	return res, err
}

func listViaManifest(t *testing.T, ctx context.Context, cli *syncrpc.Client, subpath string, flt *filter.Filter) (map[string]syncer.FileSig, error) {
	t.Helper()
	mres, err := cli.FetchManifest(ctx, subpath)
	if err != nil {
		return nil, err
	}
	res := map[string]syncer.FileSig{}
	for _, entry := range mres.Files {
		if flt != nil && !flt.Include(entry.Rel, entry.Size, time.Unix(entry.ModTime, 0).UTC(), nil) {
			continue
		}
		res[entry.Rel] = syncer.FileSig{
			Size:       entry.Size,
			ModTimeSec: entry.ModTime,
		}
	}
	return res, nil
}

func isCaseSensitiveDir(t *testing.T, dir string) bool {
	t.Helper()
	probe := filepath.Join(dir, ".cs_probe")
	if err := os.MkdirAll(probe, 0o755); err != nil {
		return false
	}
	defer os.RemoveAll(probe)
	_ = os.WriteFile(filepath.Join(probe, "a"), []byte("1"), 0o644)
	_ = os.WriteFile(filepath.Join(probe, "A"), []byte("2"), 0o644)
	entries, err := os.ReadDir(probe)
	return err == nil && len(entries) == 2
}

// TestManifestVsSnapshotFsContract verifies item-by-item equality between Manifest RPC
// and snapshotFs (over real tailcat.Server SFTP) across tricky edge cases.
func TestManifestVsSnapshotFsContract(t *testing.T) {
	ctx := context.Background()
	harness := startTailcatSFTPHarness(t)
	projDir := filepath.Join(harness.srvData, "contract")
	if err := os.MkdirAll(projDir, 0o755); err != nil {
		t.Fatal(err)
	}

	mustWrite := func(rel, content string, mt time.Time) {
		full := filepath.Join(projDir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		if !mt.IsZero() {
			if err := os.Chtimes(full, mt, mt); err != nil {
				t.Fatal(err)
			}
		}
	}

	// 1. Chinese & NFD/NFC filenames.
	mustWrite("中文目录/文档.txt", "你好世界", time.Date(2026, 5, 1, 10, 20, 30, 0, time.UTC))
	// NFC: café (U+00E9)
	mustWrite("unicode/caf\u00e9_nfc.txt", "nfc", time.Date(2026, 5, 1, 10, 20, 31, 0, time.UTC))
	// NFD: cafe\u0301 (e + combining acute)
	mustWrite("unicode/cafe\u0301_nfd.txt", "nfd", time.Date(2026, 5, 1, 10, 20, 32, 0, time.UTC))

	// 2. Case-only differing filenames (same dir if FS is case-sensitive, else distinct subdirs).
	if isCaseSensitiveDir(t, projDir) {
		mustWrite("case/Readme.md", "UPPER", time.Time{})
		mustWrite("case/readme.md", "lower", time.Time{})
	} else {
		t.Log("host FS is case-insensitive; testing case preservation across distinct subdirs")
		mustWrite("CaseA/Readme.md", "UPPER", time.Time{})
		mustWrite("caseb/readme.md", "lower", time.Time{})
	}

	// 3. Empty directory.
	if err := os.MkdirAll(filepath.Join(projDir, "empty_dir/nested_empty"), 0o755); err != nil {
		t.Fatal(err)
	}

	// 4. Hidden files and internal metadata dir (.drift should be excluded by both).
	mustWrite(".env", "SECRET=1", time.Time{})
	mustWrite(".hidden_dir/.secret", "hidden", time.Time{})
	mustWrite(".drift/meta.json", `{"revision":1}`, time.Time{})

	// 5. Sub-second mtime (987,654,321 ns -> must truncate to integer second, not round up).
	mustWrite("subsec.txt", "fractional-mtime", time.Date(2026, 6, 15, 12, 0, 10, 987654321, time.UTC))

	// Build client filter.
	flt, err := syncer.BuildFilter(projDir, true, nil)
	if err != nil {
		t.Fatal(err)
	}

	rfs, cleanup := harness.openFs(t, ctx, "contract", 0)
	defer cleanup()

	rpcSrv := syncrpc.NewServer(harness.srvData, syncrpc.AccessRW)
	rpcTS := httptest.NewServer(rpcSrv.Handler())
	defer rpcTS.Close()
	rpcCli := syncrpc.NewClient(syncrpc.ClientOptions{BaseURL: rpcTS.URL})
	defer rpcCli.Close()

	snapMap, err := listViaSnapshotFs(t, ctx, rfs, flt)
	if err != nil {
		t.Fatalf("snapshotFs failed: %v", err)
	}
	maniMap, err := listViaManifest(t, ctx, rpcCli, "contract", flt)
	if err != nil {
		t.Fatalf("manifest failed: %v", err)
	}

	if !reflect.DeepEqual(snapMap, maniMap) {
		t.Fatalf("Manifest != snapshotFs:\nsnapshotFs=%+v\nmanifest  =%+v", snapMap, maniMap)
	}
	if got := maniMap["subsec.txt"].ModTimeSec; got != time.Date(2026, 6, 15, 12, 0, 10, 0, time.UTC).Unix() {
		t.Fatalf("subsec.txt ModTimeSec=%d, want truncated %d", got, time.Date(2026, 6, 15, 12, 0, 10, 0, time.UTC).Unix())
	}

	// 6. Unreadable subdirectory (chmod 000): both snapshotFs and Manifest MUST fail-closed (non-nil error).
	if runtime.GOOS != "windows" && os.Geteuid() != 0 {
		noReadDir := filepath.Join(projDir, "no_read_dir")
		if err := os.MkdirAll(noReadDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(noReadDir, "inside.txt"), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(noReadDir, 0o000); err != nil {
			t.Fatal(err)
		}
		defer os.Chmod(noReadDir, 0o755)

		_, snapErr := listViaSnapshotFs(t, ctx, rfs, flt)
		_, maniErr := listViaManifest(t, ctx, rpcCli, "contract", flt)
		t.Logf("Unreadable dir: snapshotFs err=%v | manifest err=%v", snapErr, maniErr)
		if snapErr == nil {
			t.Fatalf("expected snapshotFs to error on unreadable subdir")
		}
		if maniErr == nil {
			t.Fatalf("expected Manifest to fail-closed on unreadable subdir")
		}
	}
}

// TestManifestVsSnapshotFsSymlinkCases tests each of the 5 symlink cases individually
// against real tailcat SFTP (snapshotFs) vs Manifest RPC to verify exact behavioral parity.
func TestManifestVsSnapshotFsSymlinkCases(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlinks require elevated privileges on windows")
	}
	ctx := context.Background()
	outsideFile := filepath.Join(t.TempDir(), "outside_secret.txt")
	if err := os.WriteFile(outsideFile, []byte("outside-secret-payload"), 0o644); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name  string
		setup func(projDir string)
	}{
		{
			name: "SymlinkToInsideFile",
			setup: func(projDir string) {
				_ = os.WriteFile(filepath.Join(projDir, "real.txt"), []byte("inside-file-12345"), 0o644)
				_ = os.Symlink("real.txt", filepath.Join(projDir, "link_to_file.txt"))
			},
		},
		{
			name: "SymlinkToInsideDir",
			setup: func(projDir string) {
				_ = os.MkdirAll(filepath.Join(projDir, "sub"), 0o755)
				_ = os.WriteFile(filepath.Join(projDir, "sub", "a.txt"), []byte("in-sub"), 0o644)
				_ = os.Symlink("sub", filepath.Join(projDir, "link_to_dir"))
			},
		},
		{
			name: "DanglingSymlink",
			setup: func(projDir string) {
				_ = os.WriteFile(filepath.Join(projDir, "ok.txt"), []byte("ok"), 0o644)
				_ = os.Symlink("does_not_exist.txt", filepath.Join(projDir, "dangling.txt"))
			},
		},
		{
			name: "EscapingSymlinkOutsideRoot",
			setup: func(projDir string) {
				_ = os.WriteFile(filepath.Join(projDir, "ok.txt"), []byte("ok"), 0o644)
				_ = os.Symlink(outsideFile, filepath.Join(projDir, "escape.txt"))
			},
		},
		{
			name: "SymlinkCycle",
			setup: func(projDir string) {
				_ = os.MkdirAll(filepath.Join(projDir, "loopdir"), 0o755)
				_ = os.WriteFile(filepath.Join(projDir, "loopdir", "x.txt"), []byte("x"), 0o644)
				_ = os.Symlink("..", filepath.Join(projDir, "loopdir", "back_to_root"))
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			harness := startTailcatSFTPHarness(t)
			projDir := filepath.Join(harness.srvData, tc.name)
			if err := os.MkdirAll(projDir, 0o755); err != nil {
				t.Fatal(err)
			}
			tc.setup(projDir)

			flt, err := syncer.BuildFilter(projDir, true, nil)
			if err != nil {
				t.Fatal(err)
			}

			rfs, cleanup := harness.openFs(t, ctx, tc.name, 0)
			defer cleanup()

			rpcSrv := syncrpc.NewServer(harness.srvData, syncrpc.AccessRW)
			rpcTS := httptest.NewServer(rpcSrv.Handler())
			defer rpcTS.Close()
			rpcCli := syncrpc.NewClient(syncrpc.ClientOptions{BaseURL: rpcTS.URL})
			defer rpcCli.Close()

			// Bound snapshotFs with a short timeout in case symlink cycle causes infinite walk!
			sctx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()

			snapMap, snapErr := listViaSnapshotFs(t, sctx, rfs, flt)
			mres, maniErr := rpcCli.FetchManifest(ctx, tc.name)
			maniMap := map[string]syncer.FileSig{}
			if maniErr == nil {
				for _, entry := range mres.Files {
					if flt != nil && !flt.Include(entry.Rel, entry.Size, time.Unix(entry.ModTime, 0).UTC(), nil) {
						continue
					}
					maniMap[entry.Rel] = syncer.FileSig{Size: entry.Size, ModTimeSec: entry.ModTime}
				}
			}

			t.Logf("[%s] snapshotFs: len=%d err=%v", tc.name, len(snapMap), snapErr)
			t.Logf("[%s] manifest  : len=%d err=%v unknownDirs=%v", tc.name, len(maniMap), maniErr, func() []string {
				if mres != nil {
					return mres.UnknownDirs
				}
				return nil
			}())

			if tc.name == "SymlinkCycle" {
				if maniErr != nil {
					t.Fatalf("manifest should not fail on SymlinkCycle, got %v", maniErr)
				}
				foundCycle := false
				for _, ud := range mres.UnknownDirs {
					if ud == "loopdir/back_to_root" {
						foundCycle = true
						break
					}
				}
				if !foundCycle {
					t.Fatalf("expected loopdir/back_to_root in UnknownDirs, got %v", mres.UnknownDirs)
				}
				return
			}

			if (snapErr != nil) != (maniErr != nil) {
				t.Fatalf("error mismatch: snapshotFs err=%v, manifest err=%v", snapErr, maniErr)
			}
			if snapErr == nil && !reflect.DeepEqual(snapMap, maniMap) {
				t.Fatalf("map mismatch:\nsnapshotFs=%+v\nmanifest  =%+v", snapMap, maniMap)
			}
		})
	}
}

// TestDriveSyncSafetyGuardsAndFaultInjection tests:
// 1. Remote directory emptied (60 files -> 0): MassDeleteError protects local files on BOTH manifest & snapshotFs
// 2. Remote root directory deleted: ErrRemoteRootMissing protects local files on BOTH manifest & snapshotFs
// 3. Manifest stream truncated mid-transfer: falls back to snapshotFs, local files intact
// 4. Remote unreadable directory: both manifest & snapshotFs fail-closed, local files intact
// 5. Legacy server without SyncRPC: short-timeout probe falls back cleanly to snapshotFs
func TestDriveSyncSafetyGuardsAndFaultInjection(t *testing.T) {
	ctx := context.Background()

	// Helper: seed 60 synced files between localDir and harness remote.
	seed60 := func(t *testing.T, harness *tailcatSFTPHarness, subpath string) (string, fs.Fs, func()) {
		t.Helper()
		localDir := t.TempDir()
		for i := 0; i < 60; i++ {
			p := filepath.Join(localDir, fmt.Sprintf("f_%03d.txt", i))
			if err := os.WriteFile(p, []byte(fmt.Sprintf("data-%03d", i)), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		rfs, cleanup := harness.openFs(t, ctx, subpath, 0)
		if _, err := syncer.DriveSync(ctx, syncer.SyncOptions{
			ProjectName: subpath,
			DeviceName:  "dev-a",
			LocalDir:    localDir,
			RemoteFs:    rfs,
		}); err != nil {
			cleanup()
			t.Fatalf("seed DriveSync failed: %v", err)
		}
		return localDir, rfs, cleanup
	}

	assertAll60LocalIntact := func(t *testing.T, localDir string) {
		t.Helper()
		for i := 0; i < 60; i++ {
			p := filepath.Join(localDir, fmt.Sprintf("f_%03d.txt", i))
			if _, err := os.Stat(p); err != nil {
				t.Fatalf("local file %s was unexpectedly deleted: %v", p, err)
			}
		}
	}

	// 1. Remote directory emptied (0 files, dir still exists) -> MassDeleteError on both paths.
	for _, useManifest := range []bool{false, true} {
		t.Run(fmt.Sprintf("RemoteEmptied_Manifest=%v", useManifest), func(t *testing.T) {
			harness := startTailcatSFTPHarness(t)
			localDir, rfs, cleanup := seed60(t, harness, "emptied")
			defer cleanup()

			// Empty remote directory while keeping the directory itself (simulates empty mount point).
			remDir := filepath.Join(harness.srvData, "emptied")
			entries, _ := os.ReadDir(remDir)
			for _, e := range entries {
				_ = os.RemoveAll(filepath.Join(remDir, e.Name()))
			}

			var rpcCli *syncrpc.Client
			if useManifest {
				rpcSrv := syncrpc.NewServer(harness.srvData, syncrpc.AccessRW)
				rpcTS := httptest.NewServer(rpcSrv.Handler())
				defer rpcTS.Close()
				rpcCli = syncrpc.NewClient(syncrpc.ClientOptions{BaseURL: rpcTS.URL})
				defer rpcCli.Close()
			}

			var m syncer.SyncMetrics
			_, err := syncer.DriveSync(ctx, syncer.SyncOptions{
				ProjectName:   "emptied",
				DeviceName:    "dev-a",
				LocalDir:      localDir,
				RemoteFs:      rfs,
				RemoteSubpath: "emptied",
				SyncRPC:       rpcCli,
				OnMetrics:     func(sm syncer.SyncMetrics) { m = sm },
			})
			var mde *syncer.MassDeleteError
			if !errors.As(err, &mde) {
				t.Fatalf("expected MassDeleteError when remote emptied, got %v", err)
			}
			wantSrc := "snapshot_fs"
			if useManifest {
				wantSrc = "manifest"
			}
			if m.RemoteScanSource != wantSrc {
				t.Fatalf("RemoteScanSource=%q, want %q", m.RemoteScanSource, wantSrc)
			}
			assertAll60LocalIntact(t, localDir)
		})
	}

	// 2. Remote root directory deleted completely -> ErrRemoteRootMissing on both paths.
	for _, useManifest := range []bool{false, true} {
		t.Run(fmt.Sprintf("RemoteRootDeleted_Manifest=%v", useManifest), func(t *testing.T) {
			harness := startTailcatSFTPHarness(t)
			localDir, rfs, cleanup := seed60(t, harness, "deleted_root")
			defer cleanup()

			// Remove entire remote project root directory.
			if err := os.RemoveAll(filepath.Join(harness.srvData, "deleted_root")); err != nil {
				t.Fatal(err)
			}

			var rpcCli *syncrpc.Client
			if useManifest {
				rpcSrv := syncrpc.NewServer(harness.srvData, syncrpc.AccessRW)
				rpcTS := httptest.NewServer(rpcSrv.Handler())
				defer rpcTS.Close()
				rpcCli = syncrpc.NewClient(syncrpc.ClientOptions{BaseURL: rpcTS.URL})
				defer rpcCli.Close()
			}

			_, err := syncer.DriveSync(ctx, syncer.SyncOptions{
				ProjectName:   "deleted_root",
				DeviceName:    "dev-a",
				LocalDir:      localDir,
				RemoteFs:      rfs,
				RemoteSubpath: "deleted_root",
				SyncRPC:       rpcCli,
			})
			if !errors.Is(err, syncer.ErrRemoteRootMissing) {
				t.Fatalf("expected ErrRemoteRootMissing, got %v", err)
			}
			assertAll60LocalIntact(t, localDir)
		})
	}

	// 3. Fault injection: manifest stream disconnects mid-transfer -> falls back to snapshotFs, no local deletion.
	t.Run("ManifestMidStreamDisconnectFallback", func(t *testing.T) {
		harness := startTailcatSFTPHarness(t)
		localDir, rfs, cleanup := seed60(t, harness, "mid_disconnect")
		defer cleanup()

		brokenTS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v1/capabilities" {
				_, _ = w.Write([]byte(`{"protocol_version":1,"features":["manifest_v1"]}`))
				return
			}
			hj, ok := w.(http.Hijacker)
			if !ok {
				return
			}
			conn, buf, err := hj.Hijack()
			if err != nil {
				return
			}
			_, _ = buf.WriteString("HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nConnection: close\r\n\r\n")
			_, _ = buf.WriteString(`{"h":{}}` + "\n")
			// Send only 1 of 60 files and cut the connection!
			_, _ = buf.WriteString(`{"e":{"rel":"f_000.txt","size":8,"mtime_sec":1700000000}}` + "\n")
			_ = buf.Flush()
			_ = conn.Close()
		}))
		defer brokenTS.Close()

		rpcCli := syncrpc.NewClient(syncrpc.ClientOptions{BaseURL: brokenTS.URL})
		defer rpcCli.Close()

		var m syncer.SyncMetrics
		sum, err := syncer.DriveSync(ctx, syncer.SyncOptions{
			ProjectName:   "mid_disconnect",
			DeviceName:    "dev-a",
			LocalDir:      localDir,
			RemoteFs:      rfs,
			RemoteSubpath: "mid_disconnect",
			SyncRPC:       rpcCli,
			OnMetrics:     func(sm syncer.SyncMetrics) { m = sm },
		})
		if err != nil {
			t.Fatalf("expected clean fallback to snapshotFs, got err: %v", err)
		}
		if m.RemoteScanSource != "snapshot_fs" {
			t.Fatalf("expected fallback RemoteScanSource=snapshot_fs, got %q", m.RemoteScanSource)
		}
		if sum.DeletedLoc != 0 {
			t.Fatalf("expected 0 local deletions, got %d", sum.DeletedLoc)
		}
		assertAll60LocalIntact(t, localDir)
	})

	// 4. Fault injection: unreadable remote subdir -> fail-closed, local files untouched.
	if runtime.GOOS != "windows" && os.Geteuid() != 0 {
		t.Run("UnreadableRemoteSubdirNoLocalDelete", func(t *testing.T) {
			harness := startTailcatSFTPHarness(t)
			localDir, rfs, cleanup := seed60(t, harness, "unreadable_rem")
			defer cleanup()

			badDir := filepath.Join(harness.srvData, "unreadable_rem", "locked")
			if err := os.MkdirAll(badDir, 0o755); err != nil {
				t.Fatal(err)
			}
			_ = os.WriteFile(filepath.Join(badDir, "x.txt"), []byte("x"), 0o644)
			if err := os.Chmod(badDir, 0o000); err != nil {
				t.Fatal(err)
			}
			defer os.Chmod(badDir, 0o755)

			rpcSrv := syncrpc.NewServer(harness.srvData, syncrpc.AccessRW)
			rpcTS := httptest.NewServer(rpcSrv.Handler())
			defer rpcTS.Close()
			rpcCli := syncrpc.NewClient(syncrpc.ClientOptions{BaseURL: rpcTS.URL})
			defer rpcCli.Close()

			_, err := syncer.DriveSync(ctx, syncer.SyncOptions{
				ProjectName:   "unreadable_rem",
				DeviceName:    "dev-a",
				LocalDir:      localDir,
				RemoteFs:      rfs,
				RemoteSubpath: "unreadable_rem",
				SyncRPC:       rpcCli,
			})
			if err == nil {
				t.Fatalf("expected DriveSync error on unreadable remote dir, got nil")
			}
			assertAll60LocalIntact(t, localDir)
		})
	}

	// 5. Legacy server (no SyncRPC port) -> probe fails fast and falls back to snapshotFs.
	t.Run("LegacyServerProbeFallback", func(t *testing.T) {
		harness := startTailcatSFTPHarness(t)
		localDir, rfs, cleanup := seed60(t, harness, "legacy_srv")
		defer cleanup()

		rpcCli := syncrpc.NewClient(syncrpc.ClientOptions{
			DialContext: func(dctx context.Context, _, _ string) (net.Conn, error) {
				return nil, errors.New("connection refused (legacy server)")
			},
			ProbeTimeout: 200 * time.Millisecond,
		})
		defer rpcCli.Close()

		var m syncer.SyncMetrics
		if _, err := syncer.DriveSync(ctx, syncer.SyncOptions{
			ProjectName:   "legacy_srv",
			DeviceName:    "dev-a",
			LocalDir:      localDir,
			RemoteFs:      rfs,
			RemoteSubpath: "legacy_srv",
			SyncRPC:       rpcCli,
			OnMetrics:     func(sm syncer.SyncMetrics) { m = sm },
		}); err != nil {
			t.Fatalf("legacy fallback DriveSync failed: %v", err)
		}
		if m.RemoteScanSource != "snapshot_fs" {
			t.Fatalf("expected RemoteScanSource=snapshot_fs, got %q", m.RemoteScanSource)
		}
		assertAll60LocalIntact(t, localDir)
	})
}

// TestDriveSyncSymlinkCycleSwitchingNoDelete verifies that alternating between
// snapshot_fs and manifest on a directory tree containing a symlink cycle never
// deletes any local files.
func TestDriveSyncSymlinkCycleSwitchingNoDelete(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlinks require elevated privileges on windows")
	}
	ctx := context.Background()
	harness := startTailcatSFTPHarness(t)
	projDir := filepath.Join(harness.srvData, "cycle_switch")
	if err := os.MkdirAll(filepath.Join(projDir, "loopdir"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(projDir, "loopdir", "x.txt"), []byte("hello-cycle"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("..", filepath.Join(projDir, "loopdir", "back_to_root")); err != nil {
		t.Fatal(err)
	}

	localDir := t.TempDir()
	rfs, cleanup := harness.openFs(t, ctx, "cycle_switch", 0)
	defer cleanup()

	rpcSrv := syncrpc.NewServer(harness.srvData, syncrpc.AccessRW)
	rpcTS := httptest.NewServer(rpcSrv.Handler())
	defer rpcTS.Close()
	rpcCli := syncrpc.NewClient(syncrpc.ClientOptions{BaseURL: rpcTS.URL})
	defer rpcCli.Close()

	// Alternate: snapshot_fs -> manifest -> snapshot_fs -> manifest
	// Note: snapshot_fs expands the cycle until ELOOP and fails when trying to open
	// the deepest looping symlink (while partially committing loopdir/x.txt and any
	// expanded loopdir/back_to_root/... files to local + DriveState). Subsequent
	// manifest passes MUST succeed with 0 local deletions because loopdir/back_to_root
	// is reported in unknown_dirs.
	modes := []struct {
		name           string
		rpc            *syncrpc.Client
		want           string
		allowCycleErr  bool
	}{
		{"pass1_snapshot", nil, "snapshot_fs", true},
		{"pass2_manifest", rpcCli, "manifest", false},
		{"pass3_snapshot", nil, "snapshot_fs", true},
		{"pass4_manifest", rpcCli, "manifest", false},
	}

	var prevLocalFiles map[string]struct{}
	collectLocal := func() map[string]struct{} {
		out := map[string]struct{}{}
		_ = filepath.WalkDir(localDir, func(p string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return nil
			}
			rel, _ := filepath.Rel(localDir, p)
			rel = filepath.ToSlash(rel)
			if rel == ".drift/state.json" {
				return nil
			}
			out[rel] = struct{}{}
			return nil
		})
		return out
	}

	for _, step := range modes {
		var m syncer.SyncMetrics
		sum, err := syncer.DriveSync(ctx, syncer.SyncOptions{
			ProjectName:   "cycle_switch",
			DeviceName:    "dev-a",
			LocalDir:      localDir,
			RemoteFs:      rfs,
			RemoteSubpath: "cycle_switch",
			SyncRPC:       step.rpc,
			OnMetrics:     func(sm syncer.SyncMetrics) { m = sm },
		})
		if err != nil && !step.allowCycleErr {
			t.Fatalf("%s DriveSync failed: %v", step.name, err)
		}
		if m.RemoteScanSource != step.want {
			t.Fatalf("%s RemoteScanSource=%q, want %q", step.name, m.RemoteScanSource, step.want)
		}
		if sum != nil && sum.DeletedLoc != 0 {
			t.Fatalf("%s unexpectedly deleted %d local files", step.name, sum.DeletedLoc)
		}
		curLocal := collectLocal()
		for f := range prevLocalFiles {
			if _, ok := curLocal[f]; !ok {
				t.Fatalf("%s deleted previously present local file %q", step.name, f)
			}
		}
		prevLocalFiles = curLocal
		if !step.allowCycleErr {
			if _, err := os.Stat(filepath.Join(localDir, "loopdir", "x.txt")); err != nil {
				t.Fatalf("%s local loopdir/x.txt missing: %v", step.name, err)
			}
		}
	}
}

// TestDriveSyncSmallProjectAllDeletedProtected verifies that even a small project
// (15 files, <= 50 max_delete_count) triggers MassDeleteError when all files are
// deleted remotely (100% > 30% AND 15 > 10), on both manifest and snapshot_fs.
func TestDriveSyncSmallProjectAllDeletedProtected(t *testing.T) {
	ctx := context.Background()
	for _, useManifest := range []bool{false, true} {
		t.Run(fmt.Sprintf("SmallProject15_Manifest=%v", useManifest), func(t *testing.T) {
			harness := startTailcatSFTPHarness(t)
			localDir := t.TempDir()
			for i := 0; i < 15; i++ {
				p := filepath.Join(localDir, fmt.Sprintf("small_%02d.txt", i))
				if err := os.WriteFile(p, []byte("small"), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			rfs, cleanup := harness.openFs(t, ctx, "small15", 0)
			defer cleanup()

			if _, err := syncer.DriveSync(ctx, syncer.SyncOptions{
				ProjectName: "small15",
				DeviceName:  "dev-a",
				LocalDir:    localDir,
				RemoteFs:    rfs,
			}); err != nil {
				t.Fatalf("seed failed: %v", err)
			}

			// Empty remote directory (all 15 files deleted).
			remDir := filepath.Join(harness.srvData, "small15")
			entries, _ := os.ReadDir(remDir)
			for _, e := range entries {
				_ = os.RemoveAll(filepath.Join(remDir, e.Name()))
			}

			var rpcCli *syncrpc.Client
			if useManifest {
				rpcSrv := syncrpc.NewServer(harness.srvData, syncrpc.AccessRW)
				rpcTS := httptest.NewServer(rpcSrv.Handler())
				defer rpcTS.Close()
				rpcCli = syncrpc.NewClient(syncrpc.ClientOptions{BaseURL: rpcTS.URL})
				defer rpcCli.Close()
			}

			_, err := syncer.DriveSync(ctx, syncer.SyncOptions{
				ProjectName:   "small15",
				DeviceName:    "dev-a",
				LocalDir:      localDir,
				RemoteFs:      rfs,
				RemoteSubpath: "small15",
				SyncRPC:       rpcCli,
			})
			var mde *syncer.MassDeleteError
			if !errors.As(err, &mde) {
				t.Fatalf("expected MassDeleteError for small 15-file project all deleted, got %v", err)
			}
			for i := 0; i < 15; i++ {
				if _, err := os.Stat(filepath.Join(localDir, fmt.Sprintf("small_%02d.txt", i))); err != nil {
					t.Fatalf("local small_%02d.txt was deleted: %v", i, err)
				}
			}
		})
	}
}

// TestDriveSyncLazySFTPZeroDialOnNoChange verifies that when Manifest reports zero
// changes, DriveSync never opens an SFTP connection at all.
func TestDriveSyncLazySFTPZeroDialOnNoChange(t *testing.T) {
	ctx := context.Background()
	harness := startTailcatSFTPHarness(t)
	localDir := t.TempDir()
	for i := 0; i < 5; i++ {
		if err := os.WriteFile(filepath.Join(localDir, fmt.Sprintf("a_%d.txt", i)), []byte("ok"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	rfs, cleanup := harness.openFs(t, ctx, "lazy_noop", 0)
	if _, err := syncer.DriveSync(ctx, syncer.SyncOptions{
		ProjectName: "lazy_noop",
		DeviceName:  "dev-a",
		LocalDir:    localDir,
		RemoteFs:    rfs,
	}); err != nil {
		cleanup()
		t.Fatal(err)
	}
	cleanup()

	rpcSrv := syncrpc.NewServer(harness.srvData, syncrpc.AccessRW)
	rpcTS := httptest.NewServer(rpcSrv.Handler())
	defer rpcTS.Close()
	rpcCli := syncrpc.NewClient(syncrpc.ClientOptions{BaseURL: rpcTS.URL})
	defer rpcCli.Close()

	sftpOpenCalls := 0
	var m syncer.SyncMetrics
	_, err := syncer.DriveSync(ctx, syncer.SyncOptions{
		ProjectName:   "lazy_noop",
		DeviceName:    "dev-a",
		LocalDir:      localDir,
		RemoteSubpath: "lazy_noop",
		SyncRPC:       rpcCli,
		OpenRemoteFs: func(ctx context.Context) (fs.Fs, error) {
			sftpOpenCalls++
			return nil, errors.New("SFTP should not be opened on no-change poll")
		},
		OnMetrics: func(sm syncer.SyncMetrics) { m = sm },
	})
	if err != nil {
		t.Fatalf("no-change DriveSync failed: %v", err)
	}
	if sftpOpenCalls != 0 {
		t.Fatalf("expected 0 SFTP opens on no-change poll, got %d", sftpOpenCalls)
	}
	if m.RemoteScanSource != "manifest" {
		t.Fatalf("expected RemoteScanSource=manifest, got %q", m.RemoteScanSource)
	}
}
