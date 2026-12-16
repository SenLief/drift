package syncer

import (
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/rclone/rclone/fs/accounting"
)

// ConnMode classifies the underlying transport path used for a sync run.
type ConnMode string

const (
	ConnModeLocal   ConnMode = "local"
	ConnModeLAN     ConnMode = "lan_direct"
	ConnModeP2P     ConnMode = "p2p_direct"
	ConnModeDERP    ConnMode = "derp_relay"
	ConnModeTailcat ConnMode = "tailcat"
	ConnModeUnknown ConnMode = "unknown"
)

// ClassifyConnMode infers a normalized transport mode from a human-readable
// Session.ConnSummary string (e.g. "P2P 直连 ...", "DERP-hkg 中继 ...", "本地目录").
func ClassifyConnMode(summary string) ConnMode {
	s := strings.TrimSpace(summary)
	if s == "" {
		return ConnModeUnknown
	}
	lower := strings.ToLower(s)
	switch {
	case strings.Contains(s, "本地") || lower == "local":
		return ConnModeLocal
	case strings.Contains(s, "局域网") || lower == "lan" || lower == "lan_direct":
		return ConnModeLAN
	case strings.Contains(lower, "p2p") || strings.Contains(s, "直连"):
		return ConnModeP2P
	case strings.Contains(lower, "derp") || strings.Contains(s, "中继"):
		return ConnModeDERP
	case strings.Contains(lower, "tailcat"):
		return ConnModeTailcat
	default:
		return ConnModeUnknown
	}
}

// StageTimings breaks a single sync run down into four observable phases:
// Scan (list/stat) -> Compare (diff) -> Transfer (copy/delete) -> Commit (metadata persist).
type StageTimings struct {
	Scan     time.Duration
	Compare  time.Duration
	Transfer time.Duration
	Commit   time.Duration
	Total    time.Duration
}

// SyncMetrics captures structured observability data for a Push, Pull, or DriveSync run.
type SyncMetrics struct {
	Action  string // "push", "pull", or "drive"
	Project string

	Stages StageTimings

	FilesScanned     int64
	FilesCompared    int64
	FilesTransferred int64
	FilesDeleted     int64
	BytesTransferred int64

	// TransferSpeedBPS is BytesTransferred / Stages.Transfer.Seconds().
	TransferSpeedBPS float64
	// OverallSpeedBPS is BytesTransferred / Stages.Total.Seconds().
	OverallSpeedBPS float64

	ConnMode         ConnMode
	ConnSummary      string
	RemoteScanSource string        // "manifest" or "snapshot_fs"
	ServerFsync      time.Duration // Cumulative server-side fsync duration reported by SyncRPC batch-put.

	// Retries counts transport/session retries plus rclone retryable transfer errors.
	Retries int
	Errors  int64
}

// finalize computes derived rates and fills ConnMode from ConnSummary if unset.
func (m *SyncMetrics) finalize(total time.Duration) {
	m.Stages.Total = total
	if m.ConnMode == "" {
		m.ConnMode = ClassifyConnMode(m.ConnSummary)
	}
	if m.BytesTransferred > 0 {
		if m.Stages.Transfer > 0 {
			m.TransferSpeedBPS = float64(m.BytesTransferred) / m.Stages.Transfer.Seconds()
		}
		if m.Stages.Total > 0 {
			m.OverallSpeedBPS = float64(m.BytesTransferred) / m.Stages.Total.Seconds()
		}
	}
}

func formatBytesShort(b int64) string {
	const (
		kib = 1024
		mib = 1024 * kib
		gib = 1024 * mib
	)
	switch {
	case b >= gib:
		return fmt.Sprintf("%.2f GiB", float64(b)/gib)
	case b >= mib:
		return fmt.Sprintf("%.2f MiB", float64(b)/mib)
	case b >= kib:
		return fmt.Sprintf("%.1f KiB", float64(b)/kib)
	default:
		return fmt.Sprintf("%d B", b)
	}
}

func formatRateShort(bps float64) string {
	if bps <= 0 {
		return "0 B/s"
	}
	return formatBytesShort(int64(bps)) + "/s"
}

func formatDurMS(d time.Duration) string {
	if d >= time.Second {
		return fmt.Sprintf("%.2fs", d.Seconds())
	}
	return fmt.Sprintf("%.1fms", float64(d)/float64(time.Millisecond))
}

// String renders a single-line human-readable telemetry summary for CLI/logs.
func (m SyncMetrics) String() string {
	conn := string(m.ConnMode)
	if m.ConnSummary != "" {
		conn = fmt.Sprintf("%s (%s)", m.ConnMode, m.ConnSummary)
	}
	scanSrc := ""
	if m.RemoteScanSource != "" {
		scanSrc = " | scan_src=" + m.RemoteScanSource
	}
	return fmt.Sprintf(
		"[metrics %s/%s] stages: scan=%s compare=%s transfer=%s commit=%s total=%s | files: scanned=%d compared=%d xfer=%d del=%d | bytes=%s rate=%s (avg=%s) | conn=%s%s | retries=%d",
		m.Action, m.Project,
		formatDurMS(m.Stages.Scan),
		formatDurMS(m.Stages.Compare),
		formatDurMS(m.Stages.Transfer),
		formatDurMS(m.Stages.Commit),
		formatDurMS(m.Stages.Total),
		m.FilesScanned, m.FilesCompared, m.FilesTransferred, m.FilesDeleted,
		formatBytesShort(m.BytesTransferred),
		formatRateShort(m.TransferSpeedBPS),
		formatRateShort(m.OverallSpeedBPS),
		conn,
		scanSrc,
		m.Retries,
	)
}

// rclonePhaseObserver samples an rclone accounting.StatsInfo at high frequency
// during rcloneSync.Sync without wrapping fs.Fs or altering rclone's pipeline.
// It splits the sync wall-clock into:
//   - scan: start -> first check/transfer observed (initial directory listing)
//   - compare: first check -> first transferred byte/file (or end if 0 transfers)
//   - transfer: first transferred byte/file -> end
type rclonePhaseObserver struct {
	stats *accounting.StatsInfo
	start time.Time

	mu            sync.Mutex
	firstCheck    time.Time
	firstTransfer time.Time

	doneCh chan struct{}
	wg     sync.WaitGroup
}

func startRclonePhaseObserver(stats *accounting.StatsInfo) *rclonePhaseObserver {
	obs := &rclonePhaseObserver{
		stats:  stats,
		start:  time.Now(),
		doneCh: make(chan struct{}),
	}
	obs.wg.Add(1)
	go func() {
		defer obs.wg.Done()
		tk := time.NewTicker(2 * time.Millisecond)
		defer tk.Stop()
		for {
			select {
			case <-obs.doneCh:
				return
			case <-tk.C:
				obs.sample(time.Now())
			}
		}
	}()
	return obs
}

func (o *rclonePhaseObserver) sample(now time.Time) {
	checks := o.stats.GetChecks()
	xfers := o.stats.GetTransfers()
	bytes := o.stats.GetBytes()

	o.mu.Lock()
	defer o.mu.Unlock()
	if o.firstCheck.IsZero() && (checks > 0 || xfers > 0 || bytes > 0) {
		o.firstCheck = now
	}
	if o.firstTransfer.IsZero() && (xfers > 0 || bytes > 0) {
		o.firstTransfer = now
	}
}

func (o *rclonePhaseObserver) finish() (scanDur, compareDur, transferDur time.Duration) {
	close(o.doneCh)
	o.wg.Wait()
	end := time.Now()
	o.sample(end)

	o.mu.Lock()
	fc := o.firstCheck
	ft := o.firstTransfer
	o.mu.Unlock()

	total := end.Sub(o.start)
	if total < 0 {
		total = 0
	}

	switch {
	case !fc.IsZero() && !ft.IsZero():
		if ft.Before(fc) {
			ft = fc
		}
		scanDur = fc.Sub(o.start)
		compareDur = ft.Sub(fc)
		transferDur = end.Sub(ft)
	case !fc.IsZero() && ft.IsZero():
		// Pure no-op / incremental compare with zero transferred bytes.
		scanDur = fc.Sub(o.start)
		compareDur = end.Sub(fc)
		transferDur = 0
	default:
		// Empty directory or finished before first check counter incremented.
		scanDur = total
	}
	return scanDur, compareDur, transferDur
}
