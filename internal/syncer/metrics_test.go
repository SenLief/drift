package syncer

import (
	"strings"
	"testing"
	"time"
)

func TestClassifyConnMode(t *testing.T) {
	cases := []struct {
		in   string
		want ConnMode
	}{
		{"本地目录", ConnModeLocal},
		{"P2P 直连 192.168.1.10:41641 (2ms)", ConnModeP2P},
		{"DERP-hkg 中继 (38ms)", ConnModeDERP},
		{"Tailcat 12ms", ConnModeTailcat},
		{"", ConnModeUnknown},
	}
	for _, tc := range cases {
		if got := ClassifyConnMode(tc.in); got != tc.want {
			t.Fatalf("ClassifyConnMode(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestSyncMetricsFinalizeAndFormat(t *testing.T) {
	m := SyncMetrics{
		Action:  "push",
		Project: "demo",
		Stages: StageTimings{
			Scan:     10 * time.Millisecond,
			Compare:  20 * time.Millisecond,
			Transfer: 2 * time.Second,
			Commit:   5 * time.Millisecond,
		},
		FilesScanned:     100,
		FilesCompared:    100,
		FilesTransferred: 10,
		BytesTransferred: 20 * 1024 * 1024,
		ConnSummary:      "P2P 直连 10.0.0.2:41641 (3ms)",
		Retries:          1,
	}
	m.finalize(2035 * time.Millisecond)
	if m.ConnMode != ConnModeP2P {
		t.Fatalf("ConnMode = %q, want %q", m.ConnMode, ConnModeP2P)
	}
	if m.TransferSpeedBPS <= 0 || m.OverallSpeedBPS <= 0 {
		t.Fatalf("expected positive rates, got transfer=%v overall=%v", m.TransferSpeedBPS, m.OverallSpeedBPS)
	}
	out := m.String()
	for _, substr := range []string{"[metrics push/demo]", "scan=", "compare=", "transfer=", "commit=", "p2p_direct", "retries=1"} {
		if !strings.Contains(out, substr) {
			t.Fatalf("metrics String() missing %q: %s", substr, out)
		}
	}
}
