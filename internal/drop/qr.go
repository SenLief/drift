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

// BuildPairingQR builds a compact unified QR payload for bidirectional pairing
// (containing both LAN fast-path and Tailcat P2P/DERP address plus pair_code).
// For pairing codes (pairCode != ""), deviceName is omitted (the POST /v1/pair
// response returns the peer's real name) and http:// is stripped from lan to
// minimize QR version and keep a single unified QR easy to scan on any screen.
func BuildPairingQR(deviceName, lanURL, tailcatURL, pairCode string) string {
	code := strings.TrimSpace(pairCode)
	lan := strings.TrimSpace(lanURL)
	tc := strings.TrimPrefix(NormalizeAddr(tailcatURL), "tailcat://")

	if code != "" {
		var parts []string
		if lan != "" {
			shortLAN := strings.TrimPrefix(lan, "http://")
			parts = append(parts, "lan="+shortLAN)
		}
		if tc != "" {
			parts = append(parts, "tc="+tc)
		}
		parts = append(parts, "code="+code)
		if len(parts) == 1 {
			// Neither lan nor tc present.
			return ""
		}
		return "drift://pair?" + strings.Join(parts, "&")
	}

	q := url.Values{}
	if name := strings.TrimSpace(deviceName); name != "" {
		q.Set("name", name)
	}
	if lan != "" {
		q.Set("lan", lan)
	}
	if tc != "" {
		q.Set("tc", tc)
	}
	if len(q) == 0 {
		return ""
	}
	return "drift://drop?" + q.Encode()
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
		lanRaw := strings.TrimSpace(q.Get("lan"))
		if lanRaw != "" && !strings.Contains(lanRaw, "://") {
			lanRaw = "http://" + lanRaw
		}
		out.LANURL = lanRaw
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
