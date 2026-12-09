package fsutil

import (
	"os"
	"runtime/debug"
)

// TuneMemory configures sensible Go GC defaults for long-running desktop and NAS
// processes unless explicitly overridden via GOGC or GOMEMLIMIT environment variables.
func TuneMemory(softLimitMiB int64) {
	if os.Getenv("GOGC") == "" {
		debug.SetGCPercent(50)
	}
	if os.Getenv("GOMEMLIMIT") == "" && softLimitMiB > 0 {
		debug.SetMemoryLimit(softLimitMiB << 20)
	}
}
