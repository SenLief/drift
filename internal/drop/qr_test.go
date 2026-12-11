package drop

import (
	"strings"
	"testing"
)

func TestBuildAndParsePairingQRCompactTailcat(t *testing.T) {
	payload := BuildPairingQR("MacStudio", "http://192.168.1.20:7777", "tailcat://tcDemoAddr123", "0123456789abcdef")
	if !strings.HasPrefix(payload, "drift://pair?") {
		t.Fatalf("expected drift://pair? prefix, got %q", payload)
	}
	// Must omit redundant percent-encoded "tailcat://" scheme to keep QR density low.
	if strings.Contains(payload, "tailcat%3A") || strings.Contains(payload, "tailcat://") {
		t.Fatalf("expected compact bare tc address in QR payload, got %q", payload)
	}
	if !strings.Contains(payload, "tc=tcDemoAddr123") {
		t.Fatalf("expected bare tc=tcDemoAddr123 in QR payload, got %q", payload)
	}

	parsed, err := ParsePeerQR(payload)
	if err != nil {
		t.Fatalf("ParsePeerQR failed: %v", err)
	}
	if parsed.Name != "MacStudio" ||
		parsed.LANURL != "http://192.168.1.20:7777" ||
		parsed.TailcatURL != "tailcat://tcDemoAddr123" ||
		parsed.PreferredAddr != "tailcat://tcDemoAddr123" ||
		parsed.PairCode != "0123456789abcdef" {
		t.Fatalf("unexpected parsed QR: %+v", parsed)
	}
}

func TestParsePeerQRLegacyPrefixedTailcat(t *testing.T) {
	legacy := "drift://pair?code=abc123&lan=http%3A%2F%2F10.0.0.2%3A53317&name=OldMac&tc=tailcat%3A%2F%2FtcLegacy999"
	parsed, err := ParsePeerQR(legacy)
	if err != nil {
		t.Fatalf("ParsePeerQR legacy failed: %v", err)
	}
	if parsed.TailcatURL != "tailcat://tcLegacy999" || parsed.LANURL != "http://10.0.0.2:53317" || parsed.PairCode != "abc123" {
		t.Fatalf("unexpected legacy parsed QR: %+v", parsed)
	}
}
