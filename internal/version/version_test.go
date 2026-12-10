package version

import "testing"

func TestVersionFormatting(t *testing.T) {
	origV, origC := Version, Commit
	defer func() {
		Version, Commit = origV, origC
	}()

	Version, Commit = "v0.0.3", ""
	if got := Display(); got != "v0.0.3" {
		t.Fatalf("Display() = %q, want v0.0.3", got)
	}
	if got := Plain(); got != "0.0.3" {
		t.Fatalf("Plain() = %q, want 0.0.3", got)
	}
	if got := Full(); got != "v0.0.3" {
		t.Fatalf("Full() = %q, want v0.0.3", got)
	}

	Version, Commit = "0.0.4", "75e436f"
	if got := Display(); got != "v0.0.4" {
		t.Fatalf("Display() = %q, want v0.0.4", got)
	}
	if got := Plain(); got != "0.0.4" {
		t.Fatalf("Plain() = %q, want 0.0.4", got)
	}
	if got := Full(); got != "v0.0.4 (75e436f)" {
		t.Fatalf("Full() = %q, want v0.0.4 (75e436f)", got)
	}

	// Do not duplicate commit when git-describe already embeds it.
	Version, Commit = "v0.0.3-1-g75e436f", "75e436f"
	if got := Full(); got != "v0.0.3-1-g75e436f" {
		t.Fatalf("Full() = %q, want v0.0.3-1-g75e436f", got)
	}
}
