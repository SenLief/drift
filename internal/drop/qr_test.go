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
	// Must omit redundant schemes and device name in pairing QR to keep unified QR compact.
	if strings.Contains(payload, "tailcat%3A") || strings.Contains(payload, "tailcat://") || strings.Contains(payload, "http://") || strings.Contains(payload, "name=") {
		t.Fatalf("expected compact unified pairing QR payload, got %q", payload)
	}
	if !strings.Contains(payload, "lan=192.168.1.20:7777") || !strings.Contains(payload, "tc=tcDemoAddr123") {
		t.Fatalf("expected compact lan and bare tc in QR payload, got %q", payload)
	}

	parsed, err := ParsePeerQR(payload)
	if err != nil {
		t.Fatalf("ParsePeerQR failed: %v", err)
	}
	if parsed.LANURL != "http://192.168.1.20:7777" ||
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

func TestParsePeerQRBareAddressesAndInvalid(t *testing.T) {
	if p, err := ParsePeerQR("tcabcdef"); err != nil || p.TailcatURL != "tailcat://tcabcdef" || p.PreferredAddr != "tailcat://tcabcdef" {
		t.Fatalf("unexpected bare tc parse: %+v err=%v", p, err)
	}
	if p, err := ParsePeerQR("http://10.0.0.5:7777"); err != nil || p.LANURL != "http://10.0.0.5:7777" || p.PreferredAddr != "http://10.0.0.5:7777" {
		t.Fatalf("unexpected bare http parse: %+v err=%v", p, err)
	}
	if _, err := ParsePeerQR("not-a-valid-address"); err == nil {
		t.Fatal("expected error for invalid QR payload")
	}
}
