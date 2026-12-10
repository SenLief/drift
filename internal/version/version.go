package version

import "strings"

// Version is the Drift release version matching GitHub tags (e.g. "v0.0.3").
// It can be overridden at build time via:
//
//	-ldflags "-X github.com/drift/drift/internal/version.Version=v0.0.4"
var Version = "v0.0.4"

// Commit is an optional short git commit hash injected at build time.
var Commit = ""

// Display returns the canonical GitHub-style tag version with a leading "v"
// (e.g. "v0.0.3" or "v0.0.3-1-g75e436f").
func Display() string {
	v := strings.TrimSpace(Version)
	if v == "" {
		return "dev"
	}
	if v == "dev" || strings.HasPrefix(v, "v") {
		return v
	}
	return "v" + v
}

// Plain returns the version without a leading "v" (e.g. "0.0.3"),
// suitable for macOS Info.plist, Android versionName, and MCP serverInfo.
func Plain() string {
	v := strings.TrimSpace(Version)
	if v == "" {
		return "0.0.0"
	}
	return strings.TrimPrefix(v, "v")
}

// Full returns the display version plus the short commit hash when available
// and not already embedded in a git-describe suffix.
func Full() string {
	d := Display()
	c := strings.TrimSpace(Commit)
	if c == "" || strings.Contains(d, c) {
		return d
	}
	return d + " (" + c + ")"
}
