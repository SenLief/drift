package watcher

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/drift/drift/internal/syncer"
	"github.com/fsnotify/fsnotify"
	"github.com/rclone/rclone/fs/filter"
)

const (
	defaultDebounce           = 2500 * time.Millisecond
	defaultPollInterval       = 45 * time.Second
	defaultLANUpgradeInterval = 2 * time.Minute
	defaultSuppressAfter      = 400 * time.Millisecond
	minBackoff                = 2 * time.Second
	maxBackoff                = 60 * time.Second
	maxConsecutiveErrs        = 3
)

// ErrUpgradeToLAN is returned by DriveWatcher.Run when a non-LAN session detects
// that the direct LAN sync server has become reachable so the supervisor can
// immediately reopen the session over LAN without backoff.
var ErrUpgradeToLAN = errors.New("lan sync direct path available")

type Options struct {
	SyncOpts           syncer.SyncOptions
	Debounce           time.Duration
	PollInterval       time.Duration
	LANUpgradeCheck    func(ctx context.Context) bool
	LANUpgradeInterval time.Duration
	LANUpgradeNotify   <-chan struct{}
	OnEvent            func(msg string)
}

type DriveWatcher struct {
	opts Options

	mu            sync.Mutex
	suppressUntil time.Time
}

func New(opts Options) *DriveWatcher {
	if opts.Debounce <= 0 {
		opts.Debounce = defaultDebounce
	}
	if opts.PollInterval <= 0 {
		opts.PollInterval = defaultPollInterval
	}
	return &DriveWatcher{opts: opts}
}

func (w *DriveWatcher) log(msg string) {
	if w.opts.OnEvent != nil {
		w.opts.OnEvent(msg)
	}
}

func shouldSkipDir(name string, ignoreGit bool) bool {
	if name == ".drift" || name == "node_modules" {
		return true
	}
	return ignoreGit && name == ".git"
}

func isInternalMetaPath(root, target string) bool {
	rel, err := filepath.Rel(root, target)
	if err != nil {
		slash := filepath.ToSlash(target)
		return strings.Contains(slash, "/.drift/") || strings.HasSuffix(slash, "/.drift")
	}
	slash := filepath.ToSlash(rel)
	return slash == ".drift" || strings.HasPrefix(slash, ".drift/")
}

func addRecursive(fw *fsnotify.Watcher, root, startDir string, ignoreGit bool, flt *filter.Filter) error {
	return filepath.WalkDir(startDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			if p != root {
				if shouldSkipDir(d.Name(), ignoreGit) {
					return filepath.SkipDir
				}
				if flt != nil {
					if rel, rerr := filepath.Rel(root, p); rerr == nil && rel != "." {
						slash := filepath.ToSlash(rel)
						if !flt.Include(slash+"/_probe", 0, time.Time{}, nil) {
							return filepath.SkipDir
						}
					}
				}
			}
			_ = fw.Add(p)
		}
		return nil
	})
}

func (w *DriveWatcher) Run(ctx context.Context) error {
	if err := os.MkdirAll(w.opts.SyncOpts.LocalDir, 0o755); err != nil {
		return err
	}
	flt, _ := syncer.BuildFilter(w.opts.SyncOpts.LocalDir, w.opts.SyncOpts.IgnoreGit, w.opts.SyncOpts.ExtraIgnores)

	fw, err := fsnotify.NewWatcher()
	if err != nil {
		return err
	}

	if err := addRecursive(fw, w.opts.SyncOpts.LocalDir, w.opts.SyncOpts.LocalDir, w.opts.SyncOpts.IgnoreGit, flt); err != nil {
		_ = fw.Close()
		return err
	}

	runCtx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() {
		cancel()
		_ = fw.Close()
		wg.Wait()
	}()

	trigger := make(chan struct{}, 1)
	signalSync := func() {
		select {
		case trigger <- struct{}{}:
		default:
		}
	}

	signalSync()

	wg.Add(1)
	go func() {
		defer wg.Done()
		var timer *time.Timer
		var timerCh <-chan time.Time
		defer func() {
			if timer != nil {
				timer.Stop()
			}
		}()

		for {
			select {
			case <-runCtx.Done():
				return
			case ev, ok := <-fw.Events:
				if !ok {
					return
				}
				if isInternalMetaPath(w.opts.SyncOpts.LocalDir, ev.Name) {
					continue
				}
				w.mu.Lock()
				suppressed := time.Now().Before(w.suppressUntil)
				w.mu.Unlock()
				if suppressed {
					continue
				}
				if ev.Has(fsnotify.Create) {
					if fi, err := os.Stat(ev.Name); err == nil && fi.IsDir() && !shouldSkipDir(fi.Name(), w.opts.SyncOpts.IgnoreGit) {
						_ = addRecursive(fw, w.opts.SyncOpts.LocalDir, ev.Name, w.opts.SyncOpts.IgnoreGit, flt)
					}
				}
				if timer == nil {
					timer = time.NewTimer(w.opts.Debounce)
					timerCh = timer.C
				} else {
					timer.Reset(w.opts.Debounce)
				}
			case <-timerCh:
				timerCh = nil
				timer = nil
				signalSync()
			case err, ok := <-fw.Errors:
				if !ok {
					return
				}
				if err != nil {
					w.log("watch error: " + err.Error())
				}
			}
		}
	}()

	poll := time.NewTicker(w.opts.PollInterval)
	defer poll.Stop()

	var upgradeTicker *time.Ticker
	var upgradeTickCh <-chan time.Time
	var upgradeNotifyCh <-chan struct{}
	if w.opts.LANUpgradeCheck != nil {
		iv := w.opts.LANUpgradeInterval
		if iv <= 0 {
			iv = defaultLANUpgradeInterval
		}
		upgradeTicker = time.NewTicker(iv)
		defer upgradeTicker.Stop()
		upgradeTickCh = upgradeTicker.C
		upgradeNotifyCh = w.opts.LANUpgradeNotify
	}

	backoff := minBackoff
	consecutiveErrs := 0
	for {
		select {
		case <-runCtx.Done():
			return ctx.Err()
		case <-upgradeTickCh:
			if w.opts.LANUpgradeCheck(runCtx) {
				w.log("检测到局域网直连可用，正在切换至局域网通道…")
				return ErrUpgradeToLAN
			}
		case <-upgradeNotifyCh:
			if w.opts.LANUpgradeCheck(runCtx) {
				w.log("网络切换后检测到局域网直连可用，正在切换至局域网通道…")
				return ErrUpgradeToLAN
			}
		case <-poll.C:
			signalSync()
		case <-trigger:
			sum, err := syncer.DriveSync(runCtx, w.opts.SyncOpts)
			if err != nil {
				if runCtx.Err() != nil {
					return ctx.Err()
				}
				var mde *syncer.MassDeleteError
				if errors.As(err, &mde) || errors.Is(err, syncer.ErrRemoteRootMissing) {
					w.log("sync paused (safety guard): " + err.Error())
					return err
				}
				consecutiveErrs++
				w.log("sync error: " + err.Error())
				if consecutiveErrs >= maxConsecutiveErrs {
					// Return so the supervisor can tear down the broken remote SFTP session
					// and open a fresh connection instead of retrying forever on a dead socket.
					return err
				}
				bt := time.NewTimer(backoff)
				select {
				case <-bt.C:
					backoff = min(backoff*2, maxBackoff)
					signalSync()
				case <-runCtx.Done():
					bt.Stop()
					return ctx.Err()
				}
				continue
			}
			consecutiveErrs = 0
			backoff = minBackoff
			if sum.Downloaded > 0 {
				_ = addRecursive(fw, w.opts.SyncOpts.LocalDir, w.opts.SyncOpts.LocalDir, w.opts.SyncOpts.IgnoreGit, flt)
			}
			w.mu.Lock()
			w.suppressUntil = time.Now().Add(defaultSuppressAfter)
			w.mu.Unlock()
			if sum.Uploaded+sum.Downloaded+sum.DeletedLoc+sum.DeletedRem+len(sum.Conflicts) > 0 {
				w.log(fmt.Sprintf("drive synced: up=%d down=%d delLoc=%d delRem=%d conflicts=%d",
					sum.Uploaded, sum.Downloaded, sum.DeletedLoc, sum.DeletedRem, len(sum.Conflicts)))
			}
		}
	}
}
