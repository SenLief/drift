package mcpserver

import (
	"bufio"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/drift/drift/internal/config"
	"github.com/drift/drift/internal/drop"
	"github.com/drift/drift/internal/droptransport"
	"github.com/drift/drift/internal/remote"
	"github.com/drift/drift/internal/syncer"
	"github.com/drift/drift/internal/tunnel"
	"github.com/drift/drift/internal/version"
)

const (
	protocolVersion = "2024-11-05"
	serverName      = "drift"
	EnvAPIKey       = "DRIFT_MCP_KEY"
)

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type toolDefinition struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"inputSchema"`
}

type toolCallParams struct {
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
}

type textContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type toolCallResult struct {
	Content []textContent `json:"content"`
	IsError bool          `json:"isError,omitempty"`
}

type resourceDefinition struct {
	URI         string `json:"uri"`
	Name        string `json:"name"`
	Description string `json:"description"`
	MimeType    string `json:"mimeType"`
}

type resourceReadParams struct {
	URI string `json:"uri"`
}

// Server exposes Drift sync, remote project discovery, and P2P Drop controls over MCP stdio.
// All requests require a valid API key matching cfg.MCP.APIKey (fail-closed).
type Server struct {
	CfgPath string
	AuthKey string

	// Injectable hooks for deterministic testing.
	DiscoverRemoteFn      func(context.Context, *config.Config) ([]remote.RemoteProjectInfo, error)
	ScanLANFn             func(context.Context, drop.PeerInfo, string, time.Duration) ([]drop.PeerInfo, error)
	VerifyPeerRouteFn     func(context.Context, *config.Config, config.SavedPeer) droptransport.PeerCheckOutcome
	SendDropFilesRouteFn  func(context.Context, *config.Config, droptransport.PeerRoute, string, []string, func(droptransport.PeerCheckOutcome)) error
	SendDropTextRouteFn   func(context.Context, *config.Config, droptransport.PeerRoute, string, func(droptransport.PeerCheckOutcome)) error
	RunBackupFn           func(context.Context, *config.Config, remote.BackupRunOptions) (remote.BackupRunSummary, error)
	ListBackupVersionsFn  func(context.Context, *config.Config, string, string) (drop.BackupVersionsResponse, droptransport.PeerCheckOutcome, error)
	PruneBackupVersionsFn func(context.Context, *config.Config, string, drop.BackupPruneRequest) (drop.BackupPruneResponse, droptransport.PeerCheckOutcome, error)
	// Legacy single-URL hooks (when explicitly overridden in tests, take precedence).
	ProbePeerFn     func(context.Context, *config.Config, string) (bool, time.Duration)
	SendDropFilesFn func(context.Context, *config.Config, string, []string) error
	SendDropTextFn  func(context.Context, *config.Config, string, string) error

	writeMu sync.Mutex
}

// ResolveEnvAPIKey reads DRIFT_MCP_KEY from the environment.
func ResolveEnvAPIKey() string {
	return strings.TrimSpace(os.Getenv(EnvAPIKey))
}

func NewWithKey(cfgPath, providedKey string) *Server {
	if strings.TrimSpace(cfgPath) == "" {
		cfgPath = config.DefaultConfigPath()
	}
	return &Server{
		CfgPath:               cfgPath,
		AuthKey:               strings.TrimSpace(providedKey),
		DiscoverRemoteFn:      remote.DiscoverRemoteProjects,
		ScanLANFn:             drop.ScanOnce,
		VerifyPeerRouteFn:     remote.VerifyDropPeerRoute,
		SendDropFilesRouteFn:  remote.SendDropFilesRoute,
		SendDropTextRouteFn:   remote.SendDropTextRoute,
		RunBackupFn:           remote.RunBackup,
		ListBackupVersionsFn:  remote.ListBackupVersions,
		PruneBackupVersionsFn: remote.PruneBackupVersions,
	}
}

func (s *Server) authorize() error {
	cfg, err := config.Load(s.CfgPath)
	if err != nil {
		return errors.New("unauthorized: unable to load drift config for MCP authentication")
	}
	expected := strings.TrimSpace(cfg.MCP.APIKey)
	if expected == "" {
		return errors.New("unauthorized: MCP api_key is not configured (generate one in Drift Settings or run 'drift mcp keygen')")
	}
	provided := strings.TrimSpace(s.AuthKey)
	if provided == "" || subtle.ConstantTimeCompare([]byte(provided), []byte(expected)) != 1 {
		return fmt.Errorf("unauthorized: missing or invalid %s", EnvAPIKey)
	}
	return nil
}

// ServeStdio reads newline-delimited JSON-RPC 2.0 MCP messages from in and writes responses to out.
func (s *Server) ServeStdio(ctx context.Context, in io.Reader, out io.Writer) error {
	defer remote.ClosePool()
	scanner := bufio.NewScanner(in)
	// Support large tool payloads (up to 4 MiB, e.g., sending big text snippets).
	scanner.Buffer(make([]byte, 64*1024), 4<<20)

	writeResp := func(resp rpcResponse) error {
		b, err := json.Marshal(resp)
		if err != nil {
			return err
		}
		s.writeMu.Lock()
		defer s.writeMu.Unlock()
		_, err = out.Write(append(b, '\n'))
		return err
	}

	for scanner.Scan() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var req rpcRequest
		if err := json.Unmarshal([]byte(line), &req); err != nil {
			_ = writeResp(rpcResponse{
				JSONRPC: "2.0",
				Error:   &rpcError{Code: -32700, Message: "parse error: " + err.Error()},
			})
			continue
		}
		// Notifications have no id and expect no response.
		if len(req.ID) == 0 || string(req.ID) == "null" {
			continue
		}
		resp := s.handleRequest(ctx, req)
		if err := writeResp(resp); err != nil {
			return err
		}
	}
	if err := scanner.Err(); err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

func (s *Server) handleRequest(ctx context.Context, req rpcRequest) rpcResponse {
	if err := s.authorize(); err != nil {
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &rpcError{Code: -32001, Message: err.Error()},
		}
	}
	switch req.Method {
	case "initialize":
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"protocolVersion": protocolVersion,
				"capabilities": map[string]any{
					"tools":     map[string]any{},
					"resources": map[string]any{},
				},
				"serverInfo": map[string]any{
					"name":    serverName,
					"version": version.Plain(),
				},
				"instructions": "Use Drift MCP tools to inspect, link, push, pull, and bi-directionally sync project files & AI memory directories, or send files/text over LAN & Tailcat P2P Drop. Always inspect conflict responses before passing force=true.",
			},
		}
	case "ping":
		return rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{}}
	case "tools/list":
		return rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{"tools": s.tools()}}
	case "tools/call":
		var params toolCallParams
		if err := json.Unmarshal(req.Params, &params); err != nil {
			return rpcResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &rpcError{Code: -32602, Message: "invalid tools/call params: " + err.Error()},
			}
		}
		res := s.callTool(ctx, params.Name, params.Arguments)
		return rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: res}
	case "resources/list":
		return rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{"resources": s.resources()}}
	case "resources/read":
		var params resourceReadParams
		if err := json.Unmarshal(req.Params, &params); err != nil {
			return rpcResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &rpcError{Code: -32602, Message: "invalid resources/read params: " + err.Error()},
			}
		}
		data, err := s.readResource(params.URI)
		if err != nil {
			return rpcResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &rpcError{Code: -32002, Message: err.Error()},
			}
		}
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"contents": []map[string]any{{
					"uri":      params.URI,
					"mimeType": "application/json",
					"text":     data,
				}},
			},
		}
	default:
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &rpcError{Code: -32601, Message: "method not found: " + req.Method},
		}
	}
}

func (s *Server) resources() []resourceDefinition {
	return []resourceDefinition{
		{
			URI:         "drift://config",
			Name:        "Drift Configuration",
			Description: "Sanitized Drift device configuration (secrets omitted), remote server target, concurrency settings, and saved drop peers.",
			MimeType:    "application/json",
		},
		{
			URI:         "drift://projects",
			Name:        "Drift Sync Projects",
			Description: "All configured sync projects with local revision metadata.",
			MimeType:    "application/json",
		},
	}
}

func (s *Server) loadCfg() *config.Config {
	cfg, err := config.Load(s.CfgPath)
	if err != nil {
		return config.DefaultConfig()
	}
	return cfg
}

func (s *Server) buildStatusPayload(cfg *config.Config) map[string]any {
	nodePub := ""
	if cfg.Server.KeyFile != "" {
		if pk, err := tunnel.LoadOrCreateKey(cfg.Server.KeyFile); err == nil {
			nodePub = pk.NodeKey.Public().String()
		}
	}
	projects := make([]map[string]any, 0, len(cfg.Projects))
	for _, p := range cfg.Projects {
		meta, _ := syncer.ReadLocalMeta(p.LocalPath)
		if meta == nil {
			meta = &syncer.ProjectMeta{}
		}
		projects = append(projects, map[string]any{
			"name":           p.Name,
			"local_path":     p.LocalPath,
			"remote_subpath": p.RemoteSubpath,
			"mode":           p.Mode,
			"paused":         p.Paused,
			"ignore_git":     p.IgnoreGit,
			"extra_ignores":  p.ExtraIgnores,
			"local_revision": meta.Revision,
			"last_device":    meta.LastDevice,
			"updated_at":     meta.UpdatedAt,
		})
	}
	return map[string]any{
		"config_path":     s.CfgPath,
		"device_name":     cfg.DeviceName,
		"node_public_key": nodePub,
		"remote_peer":     cfg.Server.RemotePeer,
		"local_data_dir":  cfg.Server.DataDir,
		"drive": map[string]any{
			"debounce_ms":          cfg.Drive.DebounceMs,
			"poll_interval_sec":    cfg.Drive.PollIntervalSec,
			"transfers":            cfg.Drive.Transfers,
			"checkers":             cfg.Drive.Checkers,
			"multi_thread_streams": cfg.Drive.MultiThreadStreams,
		},
		"drop": map[string]any{
			"port":           cfg.Drop.Port,
			"receive_dir":    cfg.Drop.ReceiveDir,
			"backup_dir":     cfg.Drop.BackupDir,
			"auto_accept":    cfg.Drop.AutoAccept,
			"enable_lan":     cfg.Drop.EnableLAN,
			"enable_tailcat": cfg.Drop.EnableTailcat,
			"saved_peers":    cfg.Drop.SavedPeers,
		},
		"projects": projects,
		"backups":  cfg.Backups,
	}
}

func (s *Server) readResource(uri string) (string, error) {
	cfg := s.loadCfg()
	st := s.buildStatusPayload(cfg)
	switch uri {
	case "drift://config":
		b, err := json.MarshalIndent(st, "", "  ")
		return string(b), err
	case "drift://projects":
		b, err := json.MarshalIndent(st["projects"], "", "  ")
		return string(b), err
	default:
		return "", fmt.Errorf("unknown resource URI: %s", uri)
	}
}

func (s *Server) tools() []toolDefinition {
	return []toolDefinition{
		{
			Name:        "drift_status",
			Description: "Inspect Drift status, device identity, configured remote server, all sync projects (with local revisions & pause state), and saved Drop peers.",
			InputSchema: map[string]any{"type": "object", "properties": map[string]any{}},
		},
		{
			Name:        "drift_list_remote_projects",
			Description: "Discover existing synced project directories on the configured central server (Tailcat SFTP or local DataDir), including their latest revision and last device.",
			InputSchema: map[string]any{"type": "object", "properties": map[string]any{}},
		},
		{
			Name:        "drift_add_project",
			Description: "Add or link a local directory as a Drift project (manual push/pull or automatic bidirectional drive) and persist to drift.yaml.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"name":           map[string]any{"type": "string", "description": "Unique project name"},
					"local_path":     map[string]any{"type": "string", "description": "Absolute local directory path"},
					"remote_subpath": map[string]any{"type": "string", "description": "Remote directory name on central server (defaults to project name)"},
					"mode":           map[string]any{"type": "string", "enum": []string{"manual", "drive"}, "description": "Sync mode: manual or drive (default manual)"},
					"ignore_git":     map[string]any{"type": "boolean", "description": "Exclude .git directory (default true)"},
					"extra_ignores":  map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "Extra ignore patterns, e.g. [\"node_modules\", \"dist/\", \"*.log\"]"},
				},
				"required": []string{"name", "local_path"},
			},
		},
		{
			Name:        "drift_update_project",
			Description: "Update an existing sync project's settings such as extra_ignores, mode, paused state, ignore_git, local_path, or remote_subpath.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"name":           map[string]any{"type": "string", "description": "Existing project name"},
					"local_path":     map[string]any{"type": "string"},
					"remote_subpath": map[string]any{"type": "string"},
					"mode":           map[string]any{"type": "string", "enum": []string{"manual", "drive"}},
					"paused":         map[string]any{"type": "boolean", "description": "Pause or resume automatic Drive watching for this project"},
					"ignore_git":     map[string]any{"type": "boolean"},
					"extra_ignores":  map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				},
				"required": []string{"name"},
			},
		},
		{
			Name:        "drift_remove_project",
			Description: "Remove a project from Drift configuration without deleting any local or remote files.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"name": map[string]any{"type": "string", "description": "Project name to remove"},
				},
				"required": []string{"name"},
			},
		},
		{
			Name:        "drift_push",
			Description: "Push a manual project to the remote server with revision-lock protection and remote snapshot backup. If a conflict is detected, returns structured conflict details without overwriting unless force=true.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"project": map[string]any{"type": "string", "description": "Project name to push"},
					"force":   map[string]any{"type": "boolean", "description": "Override remote revision lock (default false; confirm with user before setting true)"},
				},
				"required": []string{"project"},
			},
		},
		{
			Name:        "drift_pull",
			Description: "Pull a project from the remote server with local overwrite protection (old files backed up to local trash). If unpushed local changes exist, returns structured conflict details without overwriting unless force=true.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"project": map[string]any{"type": "string", "description": "Project name to pull"},
					"force":   map[string]any{"type": "boolean", "description": "Overwrite newer local files (default false; confirm with user before setting true)"},
				},
				"required": []string{"project"},
			},
		},
		{
			Name:        "drift_drive_sync",
			Description: "Execute a single 3-way bidirectional Sync Drive pass (upload, download, delete propagation, conflict copies) for a project.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"project": map[string]any{"type": "string", "description": "Project name to sync"},
				},
				"required": []string{"project"},
			},
		},
		{
			Name:        "drift_drop_peers",
			Description: "List saved Drop peers and optionally run an on-demand LAN scan and reachability probe to see which peers are currently online.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"scan_lan": map[string]any{"type": "boolean", "description": "Run a 2.5s on-demand LAN multicast discovery scan (default false)"},
					"probe":    map[string]any{"type": "boolean", "description": "Probe saved peers for online status & latency (default false)"},
				},
			},
		},
		{
			Name:        "drift_drop_send_files",
			Description: "Send one or more local files or folders via LAN or Tailcat P2P Drop to one or more target peers (by saved peer name, tailcat://tc..., bare tc..., or http://ip:port).",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"paths":   map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "Absolute paths of files or folders to send"},
					"targets": map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "Target peer names (from saved_peers) or direct URLs / tailcat:// addresses"},
				},
				"required": []string{"paths", "targets"},
			},
		},
		{
			Name:        "drift_drop_send_text",
			Description: "Send a UTF-8 text snippet (links, code, notes, AI memory excerpt) via LAN or Tailcat P2P Drop to one or more target peers.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"text":    map[string]any{"type": "string", "description": "Text message to send"},
					"targets": map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "Target peer names (from saved_peers) or direct URLs / tailcat:// addresses"},
				},
				"required": []string{"text", "targets"},
			},
		},
		{
			Name:        "drift_backup_list",
			Description: "List configured incremental backup tasks along with their last run timestamps and tracked file counts.",
			InputSchema: map[string]any{"type": "object", "properties": map[string]any{}},
		},
		{
			Name:        "drift_backup_save",
			Description: "Create or update an incremental backup task (one-way append-only backup with configurable overwrite or version history).",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"name":          map[string]any{"type": "string", "description": "Unique backup task name (single path segment, e.g. 'work-docs')"},
					"local_path":    map[string]any{"type": "string", "description": "Absolute path of local file or directory to back up"},
					"target":        map[string]any{"type": "string", "description": "Target peer name (from saved_peers), URL, or tailcat:// address; empty defaults to server.remote_peer"},
					"conflict_mode": map[string]any{"type": "string", "enum": []string{"keep_versions", "overwrite", "skip"}, "description": "Action when a source file is modified (default 'keep_versions')"},
					"max_versions":  map[string]any{"type": "integer", "description": "Max archived versions per file (default 5; <0 for unlimited)"},
					"ignore_git":    map[string]any{"type": "boolean", "description": "Ignore .git directory during scan (default true)"},
					"extra_ignores": map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "Additional ignore patterns"},
				},
				"required": []string{"name", "local_path"},
			},
		},
		{
			Name:        "drift_backup_remove",
			Description: "Remove a configured incremental backup task from drift.yaml (does not delete remote backed-up files).",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"name": map[string]any{"type": "string", "description": "Backup task name to remove"},
				},
				"required": []string{"name"},
			},
		},
		{
			Name:        "drift_backup_run",
			Description: "Trigger an incremental one-way backup by saved task name or ad-hoc local_path + target. Uses fast stat-only scanning and local state caching.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"name":          map[string]any{"type": "string", "description": "Saved backup task name (or remote task name when using ad-hoc local_path)"},
					"local_path":    map[string]any{"type": "string", "description": "Ad-hoc local file or directory path (omit when running a saved task by name)"},
					"target":        map[string]any{"type": "string", "description": "Target peer name, URL, or tailcat:// address (optional override for saved tasks)"},
					"conflict_mode": map[string]any{"type": "string", "enum": []string{"keep_versions", "overwrite", "skip"}, "description": "Optional override for conflict policy"},
					"max_versions":  map[string]any{"type": "integer", "description": "Optional override for max archived versions per file"},
					"ignore_git":    map[string]any{"type": "boolean", "description": "Ignore .git directory in ad-hoc mode (default true)"},
					"extra_ignores": map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "Extra ignore patterns in ad-hoc mode"},
					"full_check":    map[string]any{"type": "boolean", "description": "Ignore local state cache and reconcile against remote files (default false)"},
				},
			},
		},
		{
			Name:        "drift_backup_versions",
			Description: "List archived historical file versions and total space usage for a backup task on the remote peer.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"name":   map[string]any{"type": "string", "description": "Saved backup task name or remote task name"},
					"target": map[string]any{"type": "string", "description": "Optional target peer override"},
				},
				"required": []string{"name"},
			},
		},
		{
			Name:        "drift_backup_prune",
			Description: "Prune archived historical file versions on the remote peer by keep_last, older_than_days, explicit paths, or all.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"name":            map[string]any{"type": "string", "description": "Saved backup task name or remote task name"},
					"target":          map[string]any{"type": "string", "description": "Optional target peer override"},
					"paths":           map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "Specific version_path entries to delete"},
					"keep_last":       map[string]any{"type": "integer", "description": "Keep newest N archived versions per file"},
					"older_than_days": map[string]any{"type": "integer", "description": "Delete archived versions older than D days"},
					"all":             map[string]any{"type": "boolean", "description": "Delete all archived versions for this backup task"},
				},
				"required": []string{"name"},
			},
		},
	}
}

func jsonResult(v any, isErr bool) toolCallResult {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return toolCallResult{
			Content: []textContent{{Type: "text", Text: err.Error()}},
			IsError: true,
		}
	}
	return toolCallResult{
		Content: []textContent{{Type: "text", Text: string(b)}},
		IsError: isErr,
	}
}

func errResult(msg string) toolCallResult {
	return jsonResult(map[string]any{"ok": false, "error": msg}, true)
}

func (s *Server) callTool(ctx context.Context, name string, rawArgs json.RawMessage) toolCallResult {
	if len(rawArgs) == 0 {
		rawArgs = []byte("{}")
	}
	switch name {
	case "drift_status":
		return jsonResult(s.buildStatusPayload(s.loadCfg()), false)

	case "drift_list_remote_projects":
		cfg := s.loadCfg()
		dctx, cancel := context.WithTimeout(ctx, 25*time.Second)
		defer cancel()
		found, err := s.DiscoverRemoteFn(dctx, cfg)
		if err != nil {
			return errResult("discover remote projects failed: " + err.Error())
		}
		linked := make(map[string]string, len(cfg.Projects))
		for _, p := range cfg.Projects {
			linked[p.RemoteSubpath] = p.Name
		}
		items := make([]map[string]any, 0, len(found))
		for _, rp := range found {
			localName, isLinked := linked[rp.Subpath]
			items = append(items, map[string]any{
				"remote_subpath":     rp.Subpath,
				"revision":           rp.Revision,
				"last_device":        rp.LastDevice,
				"updated_at":         rp.UpdatedAt,
				"linked_locally":     isLinked,
				"local_project_name": localName,
			})
		}
		return jsonResult(map[string]any{"ok": true, "count": len(items), "remote_projects": items}, false)

	case "drift_add_project":
		var in struct {
			Name          string   `json:"name"`
			LocalPath     string   `json:"local_path"`
			RemoteSubpath string   `json:"remote_subpath"`
			Mode          string   `json:"mode"`
			IgnoreGit     *bool    `json:"ignore_git"`
			ExtraIgnores  []string `json:"extra_ignores"`
		}
		if err := json.Unmarshal(rawArgs, &in); err != nil {
			return errResult("invalid arguments: " + err.Error())
		}
		in.Name = strings.TrimSpace(in.Name)
		in.LocalPath = strings.TrimSpace(in.LocalPath)
		if in.Name == "" || in.LocalPath == "" {
			return errResult("name and local_path are required")
		}
		if in.RemoteSubpath == "" {
			in.RemoteSubpath = in.Name
		}
		mode := strings.ToLower(strings.TrimSpace(in.Mode))
		if mode == "" {
			mode = config.ModeManual
		}
		if mode != config.ModeManual && mode != config.ModeDrive {
			return errResult("mode must be 'manual' or 'drive'")
		}
		ignoreGit := true
		if in.IgnoreGit != nil {
			ignoreGit = *in.IgnoreGit
		}
		cfg := s.loadCfg()
		for _, p := range cfg.Projects {
			if p.Name == in.Name {
				return errResult(fmt.Sprintf("project %q already exists", in.Name))
			}
		}
		proj := config.ProjectConfig{
			Name:          in.Name,
			LocalPath:     filepath.Clean(in.LocalPath),
			RemoteSubpath: strings.TrimSpace(in.RemoteSubpath),
			Mode:          mode,
			IgnoreGit:     ignoreGit,
			ExtraIgnores:  in.ExtraIgnores,
		}
		cfg.Projects = append(cfg.Projects, proj)
		if err := config.Save(s.CfgPath, cfg); err != nil {
			return errResult("save config failed: " + err.Error())
		}
		return jsonResult(map[string]any{"ok": true, "project": proj}, false)

	case "drift_update_project":
		var in struct {
			Name          string   `json:"name"`
			LocalPath     *string  `json:"local_path"`
			RemoteSubpath *string  `json:"remote_subpath"`
			Mode          *string  `json:"mode"`
			Paused        *bool    `json:"paused"`
			IgnoreGit     *bool    `json:"ignore_git"`
			ExtraIgnores  []string `json:"extra_ignores"`
		}
		// Detect whether extra_ignores key was explicitly supplied.
		var rawMap map[string]json.RawMessage
		_ = json.Unmarshal(rawArgs, &rawMap)
		if err := json.Unmarshal(rawArgs, &in); err != nil {
			return errResult("invalid arguments: " + err.Error())
		}
		cfg := s.loadCfg()
		idx := -1
		for i, p := range cfg.Projects {
			if p.Name == strings.TrimSpace(in.Name) {
				idx = i
				break
			}
		}
		if idx < 0 {
			return errResult(fmt.Sprintf("project %q not found", in.Name))
		}
		p := cfg.Projects[idx]
		if in.LocalPath != nil && strings.TrimSpace(*in.LocalPath) != "" {
			p.LocalPath = filepath.Clean(strings.TrimSpace(*in.LocalPath))
		}
		if in.RemoteSubpath != nil && strings.TrimSpace(*in.RemoteSubpath) != "" {
			p.RemoteSubpath = strings.TrimSpace(*in.RemoteSubpath)
		}
		if in.Mode != nil {
			m := strings.ToLower(strings.TrimSpace(*in.Mode))
			if m != config.ModeManual && m != config.ModeDrive {
				return errResult("mode must be 'manual' or 'drive'")
			}
			p.Mode = m
		}
		if in.Paused != nil {
			p.Paused = *in.Paused
		}
		if in.IgnoreGit != nil {
			p.IgnoreGit = *in.IgnoreGit
		}
		if _, hasIgnores := rawMap["extra_ignores"]; hasIgnores {
			p.ExtraIgnores = in.ExtraIgnores
		}
		cfg.Projects[idx] = p
		if err := config.Save(s.CfgPath, cfg); err != nil {
			return errResult("save config failed: " + err.Error())
		}
		return jsonResult(map[string]any{"ok": true, "project": p}, false)

	case "drift_remove_project":
		var in struct {
			Name string `json:"name"`
		}
		if err := json.Unmarshal(rawArgs, &in); err != nil {
			return errResult("invalid arguments: " + err.Error())
		}
		cfg := s.loadCfg()
		next := make([]config.ProjectConfig, 0, len(cfg.Projects))
		found := false
		for _, p := range cfg.Projects {
			if p.Name == strings.TrimSpace(in.Name) {
				found = true
				continue
			}
			next = append(next, p)
		}
		if !found {
			return errResult(fmt.Sprintf("project %q not found", in.Name))
		}
		cfg.Projects = next
		if err := config.Save(s.CfgPath, cfg); err != nil {
			return errResult("save config failed: " + err.Error())
		}
		return jsonResult(map[string]any{"ok": true, "removed": in.Name}, false)

	case "drift_push", "drift_pull", "drift_drive_sync":
		var in struct {
			Project string `json:"project"`
			Force   bool   `json:"force"`
		}
		if err := json.Unmarshal(rawArgs, &in); err != nil {
			return errResult("invalid arguments: " + err.Error())
		}
		cfg := s.loadCfg()
		proj, err := cfg.FindProject(strings.TrimSpace(in.Project))
		if err != nil {
			return errResult(err.Error())
		}
		var sess *remote.Session
		switch name {
		case "drift_drive_sync":
			sess, err = remote.OpenProjectDrive(ctx, cfg, *proj)
		default:
			withSnap := name == "drift_push"
			sess, err = remote.OpenProject(ctx, cfg, *proj, withSnap)
		}
		if err != nil {
			return errResult("connect remote failed: " + err.Error())
		}
		defer sess.Cleanup()

		var lastProg syncer.SyncProgress
		opts := remote.BuildSyncOptions(cfg, *proj, sess, in.Force)
		opts.OnProgress = func(p syncer.SyncProgress) { lastProg = p }

		switch name {
		case "drift_push":
			meta, err := syncer.Push(ctx, opts)
			if err != nil {
				return syncErrorResult(err, sess.ConnSummary)
			}
			return jsonResult(map[string]any{
				"ok":           true,
				"action":       "push",
				"project":      proj.Name,
				"revision":     meta.Revision,
				"conn_summary": sess.ConnSummary,
				"bytes_done":   lastProg.BytesDone,
				"files_done":   lastProg.FilesDone,
			}, false)
		case "drift_pull":
			meta, err := syncer.Pull(ctx, opts)
			if err != nil {
				return syncErrorResult(err, sess.ConnSummary)
			}
			return jsonResult(map[string]any{
				"ok":           true,
				"action":       "pull",
				"project":      proj.Name,
				"revision":     meta.Revision,
				"conn_summary": sess.ConnSummary,
				"bytes_done":   lastProg.BytesDone,
				"files_done":   lastProg.FilesDone,
			}, false)
		default:
			sum, err := syncer.DriveSync(ctx, opts)
			if err != nil {
				return syncErrorResult(err, sess.ConnSummary)
			}
			return jsonResult(map[string]any{
				"ok":             true,
				"action":         "drive_sync",
				"project":        proj.Name,
				"conn_summary":   sess.ConnSummary,
				"uploaded":       sum.Uploaded,
				"downloaded":     sum.Downloaded,
				"deleted_local":  sum.DeletedLoc,
				"deleted_remote": sum.DeletedRem,
				"conflicts":      sum.Conflicts,
			}, false)
		}

	case "drift_drop_peers":
		var in struct {
			ScanLAN bool `json:"scan_lan"`
			Probe   bool `json:"probe"`
		}
		_ = json.Unmarshal(rawArgs, &in)
		cfg := s.loadCfg()
		var lanPeers []drop.PeerInfo
		if in.ScanLAN && cfg.Drop.EnableLAN {
			nodeKey := cfg.DeviceName
			if pk, err := tunnel.LoadOrCreateKey(cfg.Server.KeyFile); err == nil {
				nodeKey = pk.NodeKey.Public().String()
			}
			if found, err := s.ScanLANFn(ctx, drop.PeerInfo{
				DeviceName: cfg.DeviceName,
				NodeKey:    nodeKey,
				Port:       cfg.Drop.Port,
			}, cfg.Drop.MulticastAddr, 2500*time.Millisecond); err == nil {
				lanPeers = found
			}
		}
		savedOut := make([]map[string]any, 0, len(cfg.Drop.SavedPeers))
		for _, sp := range cfg.Drop.SavedPeers {
			row := map[string]any{
				"name": sp.Name,
				"addr": sp.PrimaryAddr(),
			}
			if sp.NodeKey != "" {
				row["node_key"] = sp.NodeKey
			}
			if sp.LANAddr != "" {
				row["lan_addr"] = sp.LANAddr
			}
			if sp.TailcatAddr != "" {
				row["tailcat_addr"] = sp.TailcatAddr
			}
			if in.Probe {
				if s.ProbePeerFn != nil {
					ok, lat := s.ProbePeerFn(ctx, cfg, sp.PrimaryAddr())
					row["online"] = ok
					if ok {
						row["latency_ms"] = lat.Milliseconds()
					}
				} else {
					out := s.VerifyPeerRouteFn(ctx, cfg, sp)
					row["online"] = out.Status == droptransport.PeerStatusOnline
					if out.Status == droptransport.PeerStatusUnpaired {
						row["unpaired"] = true
					}
					if out.RouteKind != "" {
						row["route_kind"] = out.RouteKind
					}
					if out.ConnSummary != "" {
						row["conn_summary"] = out.ConnSummary
					}
					if out.Status == droptransport.PeerStatusOnline {
						row["latency_ms"] = out.Latency.Milliseconds()
					}
				}
			}
			savedOut = append(savedOut, row)
		}
		return jsonResult(map[string]any{
			"ok":          true,
			"saved_peers": savedOut,
			"lan_peers":   lanPeers,
		}, false)

	case "drift_drop_send_files":
		var in struct {
			Paths   []string `json:"paths"`
			Targets []string `json:"targets"`
		}
		if err := json.Unmarshal(rawArgs, &in); err != nil {
			return errResult("invalid arguments: " + err.Error())
		}
		if len(in.Paths) == 0 || len(in.Targets) == 0 {
			return errResult("paths and targets must not be empty")
		}
		cfg := s.loadCfg()
		results := make([]map[string]any, 0, len(in.Targets))
		allOK := true
		for _, rawT := range in.Targets {
			route, addr, label, _ := remote.ResolveDropTarget(cfg, rawT)
			var (
				err          error
				routeOutcome droptransport.PeerCheckOutcome
			)
			if s.SendDropFilesFn != nil {
				err = s.SendDropFilesFn(ctx, cfg, addr, in.Paths)
			} else {
				err = s.SendDropFilesRouteFn(ctx, cfg, route, label, in.Paths, func(out droptransport.PeerCheckOutcome) {
					routeOutcome = out
				})
			}
			item := map[string]any{"target": label, "addr": addr, "ok": err == nil}
			if routeOutcome.RouteKind != "" {
				item["route_kind"] = routeOutcome.RouteKind
			}
			if routeOutcome.ConnSummary != "" {
				item["conn_summary"] = routeOutcome.ConnSummary
			}
			if err != nil {
				allOK = false
				item["error"] = err.Error()
			}
			results = append(results, item)
		}
		return jsonResult(map[string]any{"ok": allOK, "sent_paths": len(in.Paths), "results": results}, !allOK)

	case "drift_drop_send_text":
		var in struct {
			Text    string   `json:"text"`
			Targets []string `json:"targets"`
		}
		if err := json.Unmarshal(rawArgs, &in); err != nil {
			return errResult("invalid arguments: " + err.Error())
		}
		if strings.TrimSpace(in.Text) == "" || len(in.Targets) == 0 {
			return errResult("text and targets must not be empty")
		}
		cfg := s.loadCfg()
		results := make([]map[string]any, 0, len(in.Targets))
		allOK := true
		for _, rawT := range in.Targets {
			route, addr, label, _ := remote.ResolveDropTarget(cfg, rawT)
			var (
				err          error
				routeOutcome droptransport.PeerCheckOutcome
			)
			if s.SendDropTextFn != nil {
				err = s.SendDropTextFn(ctx, cfg, addr, in.Text)
			} else {
				err = s.SendDropTextRouteFn(ctx, cfg, route, in.Text, func(out droptransport.PeerCheckOutcome) {
					routeOutcome = out
				})
			}
			item := map[string]any{"target": label, "addr": addr, "ok": err == nil}
			if routeOutcome.RouteKind != "" {
				item["route_kind"] = routeOutcome.RouteKind
			}
			if routeOutcome.ConnSummary != "" {
				item["conn_summary"] = routeOutcome.ConnSummary
			}
			if err != nil {
				allOK = false
				item["error"] = err.Error()
			}
			results = append(results, item)
		}
		return jsonResult(map[string]any{"ok": allOK, "results": results}, !allOK)

	case "drift_backup_list":
		cfg := s.loadCfg()
		rows := make([]map[string]any, 0, len(cfg.Backups))
		for _, b := range cfg.Backups {
			row := map[string]any{
				"name":          b.Name,
				"local_path":    b.LocalPath,
				"target":        b.Target,
				"conflict_mode": b.ConflictMode,
				"max_versions":  b.MaxVersions,
				"ignore_git":    b.IgnoreGit,
				"extra_ignores": b.ExtraIgnores,
			}
			if st := remote.LoadBackupTaskState(cfg, b, ""); st != nil {
				row["last_updated_at"] = st.UpdatedAt
				row["last_uploaded"] = st.LastUploaded
				row["last_skipped"] = st.LastSkipped
				row["last_bytes_sent"] = st.LastBytesSent
				row["tracked_files"] = len(st.Files)
			}
			rows = append(rows, row)
		}
		return jsonResult(map[string]any{"ok": true, "backups": rows}, false)

	case "drift_backup_save":
		var in struct {
			Name         string   `json:"name"`
			LocalPath    string   `json:"local_path"`
			Target       string   `json:"target"`
			ConflictMode string   `json:"conflict_mode"`
			MaxVersions  int      `json:"max_versions"`
			IgnoreGit    *bool    `json:"ignore_git"`
			ExtraIgnores []string `json:"extra_ignores"`
		}
		if err := json.Unmarshal(rawArgs, &in); err != nil {
			return errResult("invalid arguments: " + err.Error())
		}
		cleanName, err := drop.SanitizeBackupTask(in.Name)
		if err != nil {
			return errResult(err.Error())
		}
		localPath := strings.TrimSpace(in.LocalPath)
		if localPath == "" {
			return errResult("local_path is required")
		}
		cm, err := drop.NormalizeConflictMode(in.ConflictMode)
		if err != nil {
			return errResult(err.Error())
		}
		maxV := in.MaxVersions
		if maxV == 0 {
			maxV = drop.DefaultBackupMaxVersions
		}
		ignoreGit := true
		if in.IgnoreGit != nil {
			ignoreGit = *in.IgnoreGit
		}
		cfg := s.loadCfg()
		task := config.BackupTaskConfig{
			Name:         cleanName,
			LocalPath:    localPath,
			Target:       strings.TrimSpace(in.Target),
			ConflictMode: cm,
			MaxVersions:  maxV,
			IgnoreGit:    ignoreGit,
			ExtraIgnores: in.ExtraIgnores,
		}
		updated := false
		for i := range cfg.Backups {
			if cfg.Backups[i].Name == cleanName {
				cfg.Backups[i] = task
				updated = true
				break
			}
		}
		if !updated {
			cfg.Backups = append(cfg.Backups, task)
		}
		if err := config.Save(s.CfgPath, cfg); err != nil {
			return errResult("save config failed: " + err.Error())
		}
		return jsonResult(map[string]any{"ok": true, "updated": updated, "backup": task}, false)

	case "drift_backup_remove":
		var in struct {
			Name string `json:"name"`
		}
		if err := json.Unmarshal(rawArgs, &in); err != nil {
			return errResult("invalid arguments: " + err.Error())
		}
		cfg := s.loadCfg()
		target := strings.TrimSpace(in.Name)
		next := make([]config.BackupTaskConfig, 0, len(cfg.Backups))
		found := false
		for _, b := range cfg.Backups {
			if b.Name == target {
				found = true
				continue
			}
			next = append(next, b)
		}
		if !found {
			return errResult(fmt.Sprintf("backup task %q not found", target))
		}
		cfg.Backups = next
		if err := config.Save(s.CfgPath, cfg); err != nil {
			return errResult("save config failed: " + err.Error())
		}
		return jsonResult(map[string]any{"ok": true, "removed": target}, false)

	case "drift_backup_run":
		var in struct {
			Name         string   `json:"name"`
			LocalPath    string   `json:"local_path"`
			Target       string   `json:"target"`
			ConflictMode string   `json:"conflict_mode"`
			MaxVersions  int      `json:"max_versions"`
			IgnoreGit    *bool    `json:"ignore_git"`
			ExtraIgnores []string `json:"extra_ignores"`
			FullCheck    bool     `json:"full_check"`
		}
		if err := json.Unmarshal(rawArgs, &in); err != nil {
			return errResult("invalid arguments: " + err.Error())
		}
		cfg := s.loadCfg()
		var task config.BackupTaskConfig
		if strings.TrimSpace(in.LocalPath) == "" {
			if strings.TrimSpace(in.Name) == "" {
				return errResult("provide saved backup task 'name' or ad-hoc 'local_path'")
			}
			found, ferr := cfg.FindBackup(in.Name)
			if ferr != nil {
				return errResult(ferr.Error())
			}
			task = *found
			if strings.TrimSpace(in.Target) != "" {
				task.Target = strings.TrimSpace(in.Target)
			}
			if strings.TrimSpace(in.ConflictMode) != "" {
				task.ConflictMode = in.ConflictMode
			}
			if in.MaxVersions != 0 {
				task.MaxVersions = in.MaxVersions
			}
		} else {
			taskName := strings.TrimSpace(in.Name)
			if taskName == "" {
				taskName = filepath.Base(filepath.Clean(in.LocalPath))
			}
			ignoreGit := true
			if in.IgnoreGit != nil {
				ignoreGit = *in.IgnoreGit
			}
			task = config.BackupTaskConfig{
				Name:         taskName,
				LocalPath:    strings.TrimSpace(in.LocalPath),
				Target:       strings.TrimSpace(in.Target),
				ConflictMode: in.ConflictMode,
				MaxVersions:  in.MaxVersions,
				IgnoreGit:    ignoreGit,
				ExtraIgnores: in.ExtraIgnores,
			}
		}
		summary, err := s.RunBackupFn(ctx, cfg, remote.BackupRunOptions{
			Task:      task,
			FullCheck: in.FullCheck,
		})
		if err != nil {
			return jsonResult(map[string]any{"ok": false, "summary": summary, "error": err.Error()}, true)
		}
		return jsonResult(map[string]any{"ok": true, "summary": summary}, false)

	case "drift_backup_versions":
		var in struct {
			Name   string `json:"name"`
			Target string `json:"target"`
		}
		if err := json.Unmarshal(rawArgs, &in); err != nil {
			return errResult("invalid arguments: " + err.Error())
		}
		cfg := s.loadCfg()
		taskName := strings.TrimSpace(in.Name)
		target := strings.TrimSpace(in.Target)
		if b, err := cfg.FindBackup(taskName); err == nil {
			taskName = b.Name
			if target == "" {
				target = b.Target
			}
		}
		if taskName == "" {
			return errResult("name is required")
		}
		res, out, err := s.ListBackupVersionsFn(ctx, cfg, target, taskName)
		if err != nil {
			return errResult("list backup versions failed: " + err.Error())
		}
		payload := map[string]any{
			"ok":          true,
			"task":        res.Task,
			"count":       res.Count,
			"total_bytes": res.TotalBytes,
			"versions":    res.Versions,
		}
		if out.RouteKind != "" {
			payload["route_kind"] = out.RouteKind
		}
		return jsonResult(payload, false)

	case "drift_backup_prune":
		var in struct {
			Name          string   `json:"name"`
			Target        string   `json:"target"`
			Paths         []string `json:"paths"`
			KeepLast      int      `json:"keep_last"`
			OlderThanDays int      `json:"older_than_days"`
			All           bool     `json:"all"`
		}
		if err := json.Unmarshal(rawArgs, &in); err != nil {
			return errResult("invalid arguments: " + err.Error())
		}
		if !in.All && in.KeepLast <= 0 && in.OlderThanDays <= 0 && len(in.Paths) == 0 {
			return errResult("specify at least one of all, keep_last, older_than_days, or paths")
		}
		cfg := s.loadCfg()
		taskName := strings.TrimSpace(in.Name)
		target := strings.TrimSpace(in.Target)
		if b, err := cfg.FindBackup(taskName); err == nil {
			taskName = b.Name
			if target == "" {
				target = b.Target
			}
		}
		if taskName == "" {
			return errResult("name is required")
		}
		res, out, err := s.PruneBackupVersionsFn(ctx, cfg, target, drop.BackupPruneRequest{
			Task:          taskName,
			Paths:         in.Paths,
			KeepLast:      in.KeepLast,
			OlderThanDays: in.OlderThanDays,
			All:           in.All,
		})
		if err != nil {
			return errResult("prune backup versions failed: " + err.Error())
		}
		payload := map[string]any{
			"ok":          true,
			"task":        res.Task,
			"deleted":     res.Deleted,
			"freed_bytes": res.FreedBytes,
		}
		if out.RouteKind != "" {
			payload["route_kind"] = out.RouteKind
		}
		return jsonResult(payload, false)

	default:
		return errResult("unknown tool: " + name)
	}
}

func syncErrorResult(err error, connSummary string) toolCallResult {
	var ce *syncer.SyncConflictError
	if errors.As(err, &ce) {
		hint := "Run drift_pull first, or ask the user before calling drift_push with force=true."
		if ce.Action == "pull" {
			hint = "Run drift_push first, or ask the user before calling drift_pull with force=true."
		}
		return jsonResult(map[string]any{
			"ok":                 false,
			"conflict":           true,
			"action":             ce.Action,
			"conn_summary":       connSummary,
			"local_revision":     ce.LocalMeta.Revision,
			"remote_revision":    ce.RemoteMeta.Revision,
			"remote_last_device": ce.RemoteMeta.LastDevice,
			"remote_has_files":   ce.RemoteHasFiles,
			"local_newer_count":  ce.LocalNewerCount,
			"local_newer_sample": ce.LocalNewerSample,
			"reason":             ce.Error(),
			"next_steps":         hint,
		}, false)
	}
	return errResult(err.Error())
}

// ConfigSnippetJSON returns a ready-to-paste MCP client configuration snippet
// pointing to the given binary path with its DRIFT_MCP_KEY secret env var.
func ConfigSnippetJSON(binaryPath, apiKey string) string {
	if strings.TrimSpace(binaryPath) == "" {
		if exe, err := os.Executable(); err == nil && exe != "" {
			binaryPath = exe
		} else {
			binaryPath = "drift"
		}
	}
	if strings.TrimSpace(apiKey) == "" {
		apiKey = "<run drift mcp keygen to generate>"
	}
	payload := map[string]any{
		"mcpServers": map[string]any{
			"drift": map[string]any{
				"command": binaryPath,
				"args":    []string{"mcp"},
				"env": map[string]string{
					EnvAPIKey: apiKey,
				},
			},
		},
	}
	b, _ := json.MarshalIndent(payload, "", "  ")
	return string(b)
}
