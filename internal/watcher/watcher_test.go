package watcher

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/drift/drift/internal/syncer"
)

func TestDriveWatcherInitialAndDynamicSubdirSync(t *testing.T) {
	tmp := t.TempDir()
	loc := filepath.Join(tmp, "loc")
	rem := filepath.Join(tmp, "rem")
	if err := os.MkdirAll(loc, 0o755); err != nil {
		t.Fatal(err)
	}
	rfs, err := syncer.OpenLocalFs(context.Background(), rem)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	w := New(Options{
		SyncOpts: syncer.SyncOptions{
			ProjectName: "watch-test",
			DeviceName:  "mac",
			LocalDir:    loc,
			RemoteFs:    rfs,
			IgnoreGit:   true,
		},
		Debounce:     100 * time.Millisecond,
		PollInterval: 5 * time.Second,
	})

	errCh := make(chan error, 1)
	go func() {
		errCh <- w.Run(ctx)
	}()

	// Create a new subdirectory and file after watcher starts.
	time.Sleep(150 * time.Millisecond)
	sub := filepath.Join(loc, "nested")
	if err := os.MkdirAll(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sub, "note.txt"), []byte("synced-via-watcher"), 0o644); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(5 * time.Second)
	synced := false
	for time.Now().Before(deadline) {
		if b, err := os.ReadFile(filepath.Join(rem, "nested", "note.txt")); err == nil && string(b) == "synced-via-watcher" {
			synced = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !synced {
		t.Fatal("expected nested/note.txt to sync to remote via DriveWatcher")
	}

	cancel()
	select {
	case <-errCh:
	case <-time.After(3 * time.Second):
		t.Fatal("watcher Run did not exit promptly after context cancel")
	}
}

func TestDriveWatcherLANUpgradeOnTickerAndNotify(t *testing.T) {
	runCase := func(t *testing.T, viaNotify bool) {
		t.Helper()
		tmp := t.TempDir()
		loc := filepath.Join(tmp, "loc")
		rem := filepath.Join(tmp, "rem")
		if err := os.MkdirAll(loc, 0o755); err != nil {
			t.Fatal(err)
		}
		rfs, err := syncer.OpenLocalFs(context.Background(), rem)
		if err != nil {
			t.Fatal(err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		var lanReady atomic.Bool
		notifyCh := make(chan struct{}, 1)
		iv := 30 * time.Millisecond
		if viaNotify {
			iv = time.Hour
		}

		w := New(Options{
			SyncOpts: syncer.SyncOptions{
				ProjectName: "upgrade-test",
				DeviceName:  "mac",
				LocalDir:    loc,
				RemoteFs:    rfs,
				IgnoreGit:   true,
			},
			Debounce:           100 * time.Millisecond,
			PollInterval:       time.Hour,
			LANUpgradeInterval: iv,
			LANUpgradeNotify:   notifyCh,
			LANUpgradeCheck: func(context.Context) bool {
				return lanReady.Load()
			},
		})

		errCh := make(chan error, 1)
		go func() {
			errCh <- w.Run(ctx)
		}()

		time.Sleep(80 * time.Millisecond)
		lanReady.Store(true)
		if viaNotify {
			notifyCh <- struct{}{}
		}

		select {
		case runErr := <-errCh:
			if !errors.Is(runErr, ErrUpgradeToLAN) {
				t.Fatalf("expected ErrUpgradeToLAN, got %v", runErr)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for DriveWatcher to return ErrUpgradeToLAN")
		}
	}

	t.Run("PeriodicTicker", func(t *testing.T) { runCase(t, false) })
	t.Run("NetworkChangeNotify", func(t *testing.T) { runCase(t, true) })
}
