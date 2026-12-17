package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/drift/drift/internal/drop"
)

func TestSaveLoadAndValidation(t *testing.T) {
	tmp := t.TempDir()
	p := filepath.Join(tmp, "drift.yaml")

	cfg := DefaultConfig()
	cfg.DeviceName = "dev-box"
	cfg.Projects = []ProjectConfig{
		{Name: "docs", LocalPath: filepath.Join(tmp, "docs")},
	}
	if err := Save(p, cfg); err != nil {
		t.Fatalf("save failed: %v", err)
	}
	loaded, err := Load(p)
	if err != nil {
		t.Fatalf("load failed: %v", err)
	}
	if loaded.DeviceName != "dev-box" {
		t.Fatalf("expected dev-box, got %q", loaded.DeviceName)
	}
	if loaded.Projects[0].Mode != ModeManual || loaded.Projects[0].RemoteSubpath != "docs" {
		t.Fatalf("expected defaults for mode/subpath, got %+v", loaded.Projects[0])
	}

	// Duplicate project names must fail validation.
	bad := filepath.Join(tmp, "dup.yaml")
	if err := os.WriteFile(bad, []byte("projects:\n  - name: a\n    local_path: /tmp/a\n  - name: a\n    local_path: /tmp/b\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(bad); err == nil {
		t.Fatal("expected duplicate project name validation error")
	}

	// Invalid mode must fail validation.
	badMode := filepath.Join(tmp, "badmode.yaml")
	if err := os.WriteFile(badMode, []byte("projects:\n  - name: a\n    local_path: /tmp/a\n    mode: invalid\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(badMode); err == nil {
		t.Fatal("expected invalid mode validation error")
	}

	// SavedPeers normalization & bare tc... address handling.
	if got := NormalizeDropAddr("  tcExampleAddr123  "); got != "tailcat://tcExampleAddr123" {
		t.Fatalf("expected tailcat:// prefix, got %q", got)
	}
	if got := NormalizeDropAddr("http://192.168.1.5:7777"); got != "http://192.168.1.5:7777" {
		t.Fatalf("unexpected http normalization: %q", got)
	}
	cfg.Drop.SavedPeers = []SavedPeer{
		{
			Name:      "Office Mac",
			Addr:      "tcOffice123",
			PairToken: "tok-office",
			DERPNodes: []drop.DERPNode{
				{Name: " HK-1 ", Host: " derp1.example.com ", DERPPort: 443, STUNPort: 3478},
				{Name: "Empty", Host: "   "},
			},
		},
		{Name: "Dup", Addr: "tailcat://tcOffice123"},
		{Name: "", Addr: "http://10.0.0.2:7777"},
	}
	if err := Save(p, cfg); err != nil {
		t.Fatalf("save with saved peers failed: %v", err)
	}
	loaded2, err := Load(p)
	if err != nil {
		t.Fatalf("reload failed: %v", err)
	}
	if len(loaded2.Drop.SavedPeers) != 2 ||
		loaded2.Drop.SavedPeers[0].Addr != "tailcat://tcOffice123" ||
		loaded2.Drop.SavedPeers[0].Name != "Office Mac" ||
		loaded2.Drop.SavedPeers[0].PairToken != "tok-office" ||
		len(loaded2.Drop.SavedPeers[0].DERPNodes) != 1 ||
		loaded2.Drop.SavedPeers[0].DERPNodes[0].Host != "derp1.example.com" ||
		loaded2.Drop.SavedPeers[0].DERPNodes[0].Name != "HK-1" ||
		loaded2.Drop.SavedPeers[1].Name != "http://10.0.0.2:7777" {
		t.Fatalf("unexpected normalized SavedPeers: %+v", loaded2.Drop.SavedPeers)
	}

	// Backups normalization, defaults, lookup, and validation.
	cfg.Backups = []BackupTaskConfig{
		{Name: "work-docs", LocalPath: filepath.Join(tmp, "docs"), Target: "Office Mac"},
	}
	if err := Save(p, cfg); err != nil {
		t.Fatalf("save with backups failed: %v", err)
	}
	loaded3, err := Load(p)
	if err != nil {
		t.Fatalf("reload backups failed: %v", err)
	}
	bTask, err := loaded3.FindBackup("work-docs")
	if err != nil {
		t.Fatalf("FindBackup failed: %v", err)
	}
	if bTask.ConflictMode != drop.ConflictKeepVersions || bTask.MaxVersions != drop.DefaultBackupMaxVersions {
		t.Fatalf("expected default backup conflict/max_versions, got %+v", bTask)
	}

	badBackup := filepath.Join(tmp, "badbackup.yaml")
	if err := os.WriteFile(badBackup, []byte("backups:\n  - name: ../evil\n    local_path: /tmp/a\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(badBackup); err == nil {
		t.Fatal("expected invalid backup name validation error")
	}
}
