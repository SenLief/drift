package config

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/drift/drift/internal/drop"
	"github.com/drift/drift/internal/fsutil"
	"gopkg.in/yaml.v3"
)

const (
	DefaultDebounceMs         = 2500
	DefaultPollIntervalSec    = 45
	DefaultTransfers          = 8
	DefaultCheckers           = 16
	DefaultMultiThreadStreams = 4
	DefaultMulticastAddr      = "239.255.77.77:53318"
	DefaultDropPort           = 7777
	ModeManual                = "manual"
	ModeDrive                 = "drive"
)

type Config struct {
	DeviceName string             `yaml:"device_name"`
	Server     ServerConfig       `yaml:"server"`
	Drive      DriveConfig        `yaml:"drive"`
	Drop       DropConfig         `yaml:"drop"`
	MCP        MCPConfig          `yaml:"mcp,omitempty"`
	Projects   []ProjectConfig    `yaml:"projects"`
	Backups    []BackupTaskConfig `yaml:"backups,omitempty"`
}

type MCPConfig struct {
	APIKey string `yaml:"api_key,omitempty"`
}

// GenerateMCPKey creates a cryptographically random MCP API secret key.
func GenerateMCPKey() (string, error) {
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return "drift_mcp_" + hex.EncodeToString(raw[:]), nil
}

// EnsureMCPKey guarantees cfg.MCP.APIKey is populated, generating and saving a new
// secret key atomically to cfgPath if currently empty.
func EnsureMCPKey(cfgPath string, cfg *Config) (string, bool, error) {
	if strings.TrimSpace(cfg.MCP.APIKey) != "" {
		return strings.TrimSpace(cfg.MCP.APIKey), false, nil
	}
	key, err := GenerateMCPKey()
	if err != nil {
		return "", false, err
	}
	cfg.MCP.APIKey = key
	if strings.TrimSpace(cfgPath) != "" {
		if err := Save(cfgPath, cfg); err != nil {
			return "", false, err
		}
	}
	return key, true, nil
}

type ServerConfig struct {
	KeyFile            string          `yaml:"key_file"`
	DataDir            string          `yaml:"data_dir"`
	AllowPeers         []string        `yaml:"allow_peers,omitempty"`
	RemotePeer         string          `yaml:"remote_peer,omitempty"`
	RemoteLANAddr      string          `yaml:"remote_lan_addr,omitempty"`
	LANPort            int             `yaml:"lan_port,omitempty"` // Server-side LAN direct sync port (default 7778; <0 disables)
	Preshared          string          `yaml:"preshared_key,omitempty"`
	UseCustomDERP      bool            `yaml:"use_custom_derp,omitempty"`
	DERPFallbackPublic bool            `yaml:"derp_fallback_public,omitempty"`
	CustomDERPNodes    []drop.DERPNode `yaml:"custom_derp_nodes,omitempty"`
	DERPMapJSON        string          `yaml:"derp_map_json,omitempty"`
	SSHUser            string          `yaml:"ssh_user,omitempty"`
	SSHKeyFile         string          `yaml:"ssh_private_key,omitempty"`
}

// EffectiveUseCustomDERP reports whether custom DERP is active (supporting legacy
// configs that only populated derp_map_json before use_custom_derp existed).
func (s ServerConfig) EffectiveUseCustomDERP() bool {
	if s.UseCustomDERP {
		return true
	}
	return len(s.CustomDERPNodes) == 0 && strings.TrimSpace(s.DERPMapJSON) != ""
}

type DriveConfig struct {
	DebounceMs         int     `yaml:"debounce_ms"`
	PollIntervalSec    int     `yaml:"poll_interval_sec"`
	Transfers          int     `yaml:"transfers,omitempty"`
	Checkers           int     `yaml:"checkers,omitempty"`
	MultiThreadStreams int     `yaml:"multi_thread_streams,omitempty"`
	MaxDeleteRatio     float64 `yaml:"max_delete_ratio,omitempty"`
	MaxDeleteCount     int     `yaml:"max_delete_count,omitempty"`
	ProbeTimeoutMs     int     `yaml:"probe_timeout_ms,omitempty"`
	ManifestTimeoutSec int     `yaml:"manifest_timeout_sec,omitempty"`
	SFTPIdleTimeoutSec int     `yaml:"sftp_idle_timeout_sec,omitempty"`
}

type SavedPeer struct {
	Name        string          `yaml:"name" json:"name"`
	NodeKey     string          `yaml:"node_key,omitempty" json:"node_key,omitempty"`
	Addr        string          `yaml:"addr,omitempty" json:"addr,omitempty"`
	LANAddr     string          `yaml:"lan_addr,omitempty" json:"lan_addr,omitempty"`
	TailcatAddr string          `yaml:"tailcat_addr,omitempty" json:"tailcat_addr,omitempty"`
	PairToken   string          `yaml:"pair_token,omitempty" json:"pair_token,omitempty"`
	DERPNodes   []drop.DERPNode `yaml:"derp_nodes,omitempty" json:"derp_nodes,omitempty"`
}

// PrimaryAddr returns the primary address for a SavedPeer
// (preferring TailcatAddr over LANAddr/Addr).
func (p SavedPeer) PrimaryAddr() string {
	if tc := NormalizeDropAddr(p.TailcatAddr); tc != "" {
		return tc
	}
	if lan := strings.TrimSpace(p.LANAddr); lan != "" {
		return lan
	}
	return NormalizeDropAddr(p.Addr)
}

// EffectiveLANAddr returns the peer's LAN HTTP(S) base URL, falling back to Addr/PrimaryAddr
// when LANAddr was not populated separately.
func (p SavedPeer) EffectiveLANAddr() string {
	if lan := strings.TrimSpace(p.LANAddr); lan != "" {
		return lan
	}
	primary := p.PrimaryAddr()
	if strings.HasPrefix(primary, "http://") || strings.HasPrefix(primary, "https://") {
		return primary
	}
	return ""
}

// EffectiveTailcatAddr returns the peer's normalized tailcat:// address, falling back to
// Addr/PrimaryAddr when TailcatAddr was not populated separately.
func (p SavedPeer) EffectiveTailcatAddr() string {
	if tc := NormalizeDropAddr(p.TailcatAddr); tc != "" {
		return tc
	}
	primary := p.PrimaryAddr()
	if strings.HasPrefix(primary, "tailcat://") {
		return primary
	}
	return ""
}

type DropConfig struct {
	EnableLAN       bool        `yaml:"enable_lan"`
	EnableTailcat   bool        `yaml:"enable_tailcat,omitempty"`
	MulticastAddr   string      `yaml:"multicast_addr"`
	Port            int         `yaml:"port"`
	ReceiveDir      string      `yaml:"receive_dir"`
	BackupDir       string      `yaml:"backup_dir,omitempty"`
	AutoAccept      bool        `yaml:"auto_accept"`
	SavedPeers      []SavedPeer `yaml:"saved_peers,omitempty"`
}

// BackupTaskConfig defines a standalone incremental backup task (one-way append-only
// transfer with fast stat scanning, local state index, and optional remote versioning).
type BackupTaskConfig struct {
	Name         string   `yaml:"name" json:"name"`
	LocalPath    string   `yaml:"local_path" json:"local_path"`
	Target       string   `yaml:"target,omitempty" json:"target,omitempty"`               // saved peer name, NodeKey, tc..., or http://...; empty falls back to server.remote_peer
	ConflictMode string   `yaml:"conflict_mode,omitempty" json:"conflict_mode,omitempty"` // keep_versions (default) | overwrite | skip
	MaxVersions  int      `yaml:"max_versions,omitempty" json:"max_versions,omitempty"`   // 0=default(5), <0=unlimited, >0=keep N
	IgnoreGit    bool     `yaml:"ignore_git,omitempty" json:"ignore_git,omitempty"`
	ExtraIgnores []string `yaml:"extra_ignores,omitempty" json:"extra_ignores,omitempty"`
}

// NormalizeDropAddr trims whitespace and prepends "tailcat://" when the user pastes
// a bare Tailcat address ("tc...") without a scheme.
func NormalizeDropAddr(raw string) string {
	return drop.NormalizeAddr(raw)
}

type ProjectConfig struct {
	Name          string   `yaml:"name"`
	LocalPath     string   `yaml:"local_path"`
	RemoteSubpath string   `yaml:"remote_subpath"`
	Mode          string   `yaml:"mode"` // "manual" or "drive"
	Paused        bool     `yaml:"paused,omitempty"`
	IgnoreGit     bool     `yaml:"ignore_git"`
	ExtraIgnores  []string `yaml:"extra_ignores,omitempty"`
}

func defaultConfigDir() string {
	dir, err := os.UserConfigDir()
	if err != nil {
		return ""
	}
	return filepath.Join(dir, "drift")
}

func DefaultConfigPath() string {
	dir := defaultConfigDir()
	if dir == "" {
		return "drift.yaml"
	}
	return filepath.Join(dir, "drift.yaml")
}

func DefaultConfig() *Config {
	host, _ := os.Hostname()
	if host == "" {
		host = "drift-device"
	}
	home, _ := os.UserHomeDir()
	cfgDir := defaultConfigDir()
	if cfgDir == "" {
		cfgDir = filepath.Join(home, ".config", "drift")
	}
	return &Config{
		DeviceName: host,
		Server: ServerConfig{
			KeyFile: filepath.Join(cfgDir, "tailcat_key.json"),
			DataDir: filepath.Join(home, "DriftData"),
			SSHUser: "drift",
		},
		Drive: DriveConfig{
			DebounceMs:         DefaultDebounceMs,
			PollIntervalSec:    DefaultPollIntervalSec,
			Transfers:          DefaultTransfers,
			Checkers:           DefaultCheckers,
			MultiThreadStreams: DefaultMultiThreadStreams,
		},
		Drop: DropConfig{
			EnableLAN:     true,
			MulticastAddr: DefaultMulticastAddr,
			Port:          DefaultDropPort,
			ReceiveDir:    filepath.Join(home, "Downloads", "DriftDrop"),
			AutoAccept:    false,
		},
		Projects: []ProjectConfig{},
		Backups:  []BackupTaskConfig{},
	}
}

func (c *Config) normalize() error {
	def := DefaultConfig()
	if strings.TrimSpace(c.DeviceName) == "" {
		c.DeviceName = def.DeviceName
	}
	if strings.TrimSpace(c.Server.KeyFile) == "" {
		c.Server.KeyFile = def.Server.KeyFile
	}
	if strings.TrimSpace(c.Server.DataDir) == "" {
		c.Server.DataDir = def.Server.DataDir
	}
	if strings.TrimSpace(c.Server.SSHUser) == "" {
		c.Server.SSHUser = def.Server.SSHUser
	}
	if c.Drive.DebounceMs <= 0 {
		c.Drive.DebounceMs = DefaultDebounceMs
	}
	if c.Drive.PollIntervalSec <= 0 {
		c.Drive.PollIntervalSec = DefaultPollIntervalSec
	}
	if c.Drive.Transfers <= 0 {
		c.Drive.Transfers = DefaultTransfers
	}
	if c.Drive.Checkers <= 0 {
		c.Drive.Checkers = DefaultCheckers
	}
	if c.Drive.MultiThreadStreams <= 0 {
		c.Drive.MultiThreadStreams = DefaultMultiThreadStreams
	}
	if strings.TrimSpace(c.Drop.MulticastAddr) == "" {
		c.Drop.MulticastAddr = DefaultMulticastAddr
	}
	if c.Drop.Port <= 0 || c.Drop.Port > 65535 {
		c.Drop.Port = DefaultDropPort
	}
	if strings.TrimSpace(c.Drop.ReceiveDir) == "" {
		c.Drop.ReceiveDir = def.Drop.ReceiveDir
	}
	if len(c.Drop.SavedPeers) > 0 {
		cleaned := make([]SavedPeer, 0, len(c.Drop.SavedPeers))
		seenPeer := make(map[string]struct{}, len(c.Drop.SavedPeers))
		seenNode := make(map[string]struct{}, len(c.Drop.SavedPeers))
		for _, sp := range c.Drop.SavedPeers {
			addr := NormalizeDropAddr(sp.Addr)
			lan := strings.TrimSpace(sp.LANAddr)
			tc := NormalizeDropAddr(sp.TailcatAddr)
			nodeKey := strings.TrimSpace(sp.NodeKey)
			if tc == "" && strings.HasPrefix(addr, "tailcat://") {
				tc = addr
			}
			if lan == "" && (strings.HasPrefix(addr, "http://") || strings.HasPrefix(addr, "https://")) {
				lan = addr
			}
			primary := tc
			if primary == "" {
				primary = lan
			}
			if primary == "" {
				primary = addr
			}
			if primary == "" {
				continue
			}
			name := strings.TrimSpace(sp.Name)
			if name == "" {
				name = primary
			}
			if nodeKey != "" {
				if _, dup := seenNode[nodeKey]; dup {
					continue
				}
				seenNode[nodeKey] = struct{}{}
			}
			if _, dup := seenPeer[primary]; dup {
				continue
			}
			seenPeer[primary] = struct{}{}
			var derpNodes []drop.DERPNode
			if len(sp.DERPNodes) > 0 {
				derpNodes = make([]drop.DERPNode, 0, len(sp.DERPNodes))
				for _, dn := range sp.DERPNodes {
					dn.Name = strings.TrimSpace(dn.Name)
					dn.Host = strings.TrimSpace(dn.Host)
					if dn.Host == "" {
						continue
					}
					derpNodes = append(derpNodes, dn)
				}
			}
			cleaned = append(cleaned, SavedPeer{
				Name:        name,
				NodeKey:     nodeKey,
				Addr:        primary,
				LANAddr:     lan,
				TailcatAddr: tc,
				PairToken:   strings.TrimSpace(sp.PairToken),
				DERPNodes:   derpNodes,
			})
		}
		c.Drop.SavedPeers = cleaned
	}

	seen := make(map[string]struct{}, len(c.Projects))
	for i := range c.Projects {
		p := &c.Projects[i]
		p.Name = strings.TrimSpace(p.Name)
		if p.Name == "" {
			return fmt.Errorf("project[%d]: name must not be empty", i)
		}
		if _, dup := seen[p.Name]; dup {
			return fmt.Errorf("duplicate project name %q", p.Name)
		}
		seen[p.Name] = struct{}{}
		if strings.TrimSpace(p.LocalPath) == "" {
			return fmt.Errorf("project %q: local_path must not be empty", p.Name)
		}
		if strings.TrimSpace(p.RemoteSubpath) == "" {
			p.RemoteSubpath = p.Name
		}
		switch strings.TrimSpace(p.Mode) {
		case "":
			p.Mode = ModeManual
		case ModeManual, ModeDrive:
		default:
			return fmt.Errorf("project %q: invalid mode %q (want %q or %q)", p.Name, p.Mode, ModeManual, ModeDrive)
		}
	}

	seenBackup := make(map[string]struct{}, len(c.Backups))
	for i := range c.Backups {
		b := &c.Backups[i]
		name, err := drop.SanitizeBackupTask(b.Name)
		if err != nil {
			return fmt.Errorf("backup[%d]: %w", i, err)
		}
		b.Name = name
		if _, dup := seenBackup[b.Name]; dup {
			return fmt.Errorf("duplicate backup task name %q", b.Name)
		}
		seenBackup[b.Name] = struct{}{}
		b.LocalPath = strings.TrimSpace(b.LocalPath)
		if b.LocalPath == "" {
			return fmt.Errorf("backup %q: local_path must not be empty", b.Name)
		}
		b.Target = strings.TrimSpace(b.Target)
		cm, err := drop.NormalizeConflictMode(b.ConflictMode)
		if err != nil {
			return fmt.Errorf("backup %q: %w", b.Name, err)
		}
		b.ConflictMode = cm
		if b.MaxVersions == 0 {
			b.MaxVersions = drop.DefaultBackupMaxVersions
		}
	}
	return nil
}

func Load(path string) (*Config, error) {
	if strings.TrimSpace(path) == "" {
		path = DefaultConfigPath()
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	cfg := DefaultConfig()
	if err := yaml.Unmarshal(b, cfg); err != nil {
		return nil, fmt.Errorf("parse config %s: %w", path, err)
	}
	if err := cfg.normalize(); err != nil {
		return nil, fmt.Errorf("validate config %s: %w", path, err)
	}
	return cfg, nil
}

func Save(path string, cfg *Config) error {
	if path == "" {
		path = DefaultConfigPath()
	}
	if cfg == nil {
		return fmt.Errorf("config must not be nil")
	}
	b, err := yaml.Marshal(cfg)
	if err != nil {
		return err
	}
	return fsutil.WriteFileAtomic(path, b, 0o600)
}

func (c *Config) FindProject(name string) (*ProjectConfig, error) {
	for i := range c.Projects {
		if c.Projects[i].Name == name {
			return &c.Projects[i], nil
		}
	}
	return nil, fmt.Errorf("project %q not found in config", name)
}

func (c *Config) FindBackup(name string) (*BackupTaskConfig, error) {
	name = strings.TrimSpace(name)
	for i := range c.Backups {
		if c.Backups[i].Name == name {
			return &c.Backups[i], nil
		}
	}
	return nil, fmt.Errorf("backup task %q not found in config", name)
}
