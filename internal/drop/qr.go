package drop

import (
	"errors"
	"net/url"
	"strings"
)

// NormalizeAddr trims whitespace and prepends "tailcat://" when given a bare
// Tailcat address ("tc...") without a scheme.
func NormalizeAddr(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if strings.Contains(s, "://") {
		return s
	}
	if strings.HasPrefix(s, "tc") {
		return "tailcat://" + s
	}
	return s
}

// ParsedPeerQR represents a decoded Drift Drop pairing QR payload.
type ParsedPeerQR struct {
	Name          string `json:"name,omitempty"`
	LANURL        string `json:"lan_url,omitempty"`
	TailcatURL    string `json:"tailcat_url,omitempty"`
	PairCode      string `json:"pair_code,omitempty"`
	PreferredAddr string `json:"preferred_addr"`
}

// BuildPeerQR builds a compact QR payload encoding device name and available LAN / Tailcat addresses.
func BuildPeerQR(deviceName, lanURL, tailcatURL string) string {
	return BuildPairingQR(deviceName, lanURL, tailcatURL, "")
}

// BuildLANPairingQR builds an ultra-compact LAN-only pairing QR payload (omitting
// the long tc... address). The scanner dials the LAN endpoint via POST /v1/pair
// and receives the full Tailcat address and backup DERP list in the HTTP response.
func BuildLANPairingQR(deviceName, lanURL, pairCode string) string {
	return BuildPairingQR(deviceName, lanURL, "", pairCode)
}

// BuildPairingQR builds a QR payload for bidirectional pairing (including a short-lived pair_code).
func BuildPairingQR(deviceName, lanURL, tailcatURL, pairCode string) string {
	q := url.Values{}
	if name := strings.TrimSpace(deviceName); name != "" {
		q.Set("name", name)
	}
	if lan := strings.TrimSpace(lanURL); lan != "" {
		q.Set("lan", lan)
	}
	if tc := NormalizeAddr(tailcatURL); tc != "" {
		// Store bare "tc..." without the redundant "tailcat://" scheme to save 16
		// percent-encoded characters and lower the QR code version; ParsePeerQR
		// restores "tailcat://" via NormalizeAddr (100% compatible with older builds).
		q.Set("tc", strings.TrimPrefix(tc, "tailcat://"))
	}
	if code := strings.TrimSpace(pairCode); code != "" {
		q.Set("code", code)
	}
	if len(q) == 0 {
		return ""
	}
	scheme := "drift://drop?"
	if strings.TrimSpace(pairCode) != "" {
		scheme = "drift://pair?"
	}
	return scheme + q.Encode()
}

// ParsePeerQR parses a "drift://pair?..." or "drift://drop?..." QR payload or a bare
// "http(s)://..." / "tailcat://tc..." / "tc..." address.
func ParsePeerQR(raw string) (ParsedPeerQR, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ParsedPeerQR{}, errors.New("empty QR payload")
	}

	var out ParsedPeerQR
	if strings.HasPrefix(strings.ToLower(s), "drift://") {
		u, err := url.Parse(s)
		if err != nil {
			return ParsedPeerQR{}, err
		}
		q := u.Query()
		out.Name = strings.TrimSpace(q.Get("name"))
		out.LANURL = strings.TrimSpace(q.Get("lan"))
		out.TailcatURL = NormalizeAddr(q.Get("tc"))
		out.PairCode = strings.TrimSpace(q.Get("code"))
		switch {
		case out.TailcatURL != "":
			out.PreferredAddr = out.TailcatURL
		case out.LANURL != "":
			out.PreferredAddr = out.LANURL
		default:
			return ParsedPeerQR{}, errors.New("QR payload contains neither lan nor tc address")
		}
		return out, nil
	}

	norm := NormalizeAddr(s)
	switch {
	case strings.HasPrefix(norm, "tailcat://"):
		out.TailcatURL = norm
		out.PreferredAddr = norm
	case strings.HasPrefix(norm, "http://"), strings.HasPrefix(norm, "https://"):
		u, err := url.Parse(norm)
		if err != nil || u.Host == "" {
			return ParsedPeerQR{}, errors.New("invalid HTTP peer URL")
		}
		out.LANURL = norm
		out.PreferredAddr = norm
	default:
		return ParsedPeerQR{}, errors.New("unsupported peer address format")
	}
	return out, nil
}
