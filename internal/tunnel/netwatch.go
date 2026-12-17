package tunnel

import (
	"context"
	"strings"
	"time"

	"github.com/drift/drift/internal/drop"
)

const defaultNetWatchInterval = 5 * time.Second

// WatchLANIPChanges polls the host's prioritized physical LAN IPv4 fingerprint
// at interval (default 5s) with zero CGO / platform-specific dependencies.
// Whenever the LAN IP list changes (Wi-Fi switch, docking/undocking, sleep/wake),
// onChange is invoked with the previous and current IP lists.
func WatchLANIPChanges(ctx context.Context, interval time.Duration, onChange func(prev, next []string)) {
	watchLANIPChangesWith(ctx, interval, drop.LocalLANIPs, onChange)
}

func watchLANIPChangesWith(ctx context.Context, interval time.Duration, listIPs func() []string, onChange func(prev, next []string)) {
	if onChange == nil || listIPs == nil {
		return
	}
	if interval <= 0 {
		interval = defaultNetWatchInterval
	}
	prevIPs := append([]string(nil), listIPs()...)
	prevSig := strings.Join(prevIPs, ",")

	tk := time.NewTicker(interval)
	defer tk.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-tk.C:
			curIPs := append([]string(nil), listIPs()...)
			curSig := strings.Join(curIPs, ",")
			if curSig == prevSig {
				continue
			}
			oldCopy := prevIPs
			prevIPs = curIPs
			prevSig = curSig
			onChange(oldCopy, append([]string(nil), curIPs...))
		}
	}
}
