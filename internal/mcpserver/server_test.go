package mcpserver

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/drift/drift/internal/config"
	"github.com/drift/drift/internal/drop"
	"github.com/drift/drift/internal/droptransport"
	"github.com/drift/drift/internal/remote"
)

func callStdio(t *testing.T, srv *Server, reqs ...map[string]any) []rpcResponse {
	t.Helper()
	var in bytes.Buffer
	for _, r := range reqs {
		b, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		in.Write(b)
		in.WriteByte('\n')
	}
	var out bytes.Buffer
	if err := srv.ServeStdio(context.Background(), &in, &out); err != nil {
		t.Fatalf("ServeStdio failed: %v", err)
	}
	var resps []rpcResponse
	for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var resp rpcResponse
		if err := json.Unmarshal([]byte(line), &resp); err != nil {
			t.Fatalf("unmarshal response %q: %v", line, err)
		}
		resps = append(resps, resp)
	}
	return resps
}

func extractToolJSON(t *testing.T, resp rpcResponse) map[string]any {
	t.Helper()
	if resp.Error != nil {
		t.Fatalf("unexpected rpc error: %+v", resp.Error)
	}
	raw, _ := json.Marshal(resp.Result)
	var tr toolCallResult
	if err := json.Unmarshal(raw, &tr); err != nil {
		t.Fatalf("unmarshal toolCallResult: %v", err)
	}
	if len(tr.Content) == 0 {
		t.Fatalf("empty tool content")
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(tr.Content[0].Text), &m); err != nil {
		t.Fatalf("unmarshal tool text JSON %q: %v", tr.Content[0].Text, err)
	}
	return m
}

func TestMCPHandshakeResourcesAndFullWorkflow(t *testing.T) {
	tmp := t.TempDir()
	cfgPath := filepath.Join(tmp, "drift.yaml")
	dataDir := filepath.Join(tmp, "remote-data")
	projDir := filepath.Join(tmp, "ai-memory")
	if err := os.MkdirAll(projDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(projDir, "memory.md"), []byte("# AI Project Memory"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(projDir, "debug.log"), []byte("ignore me"), 0o644); err != nil {
		t.Fatal(err)
	}

	const testMCPKey = "drift_mcp_test_secret_key_0123456789abcdef"
	cfg := config.DefaultConfig()
	cfg.DeviceName = "mac-ai"
	cfg.Server.KeyFile = filepath.Join(tmp, "key.json")
	cfg.Server.DataDir = dataDir
	cfg.Server.Preshared = "super-secret-psk-must-not-leak"
	cfg.MCP.APIKey = testMCPKey
	cfg.Drop.SavedPeers = []config.SavedPeer{
		{Name: "NAS", Addr: "tailcat://tcNasAddr123"},
	}
	if err := config.Save(cfgPath, cfg); err != nil {
		t.Fatal(err)
	}

	// 0. Unauthenticated / wrong-key callers MUST be rejected (fail-closed).
	for _, badKey := range []string{"", "wrong-key", testMCPKey + "x"} {
		unauthSrv := NewWithKey(cfgPath, badKey)
		badResps := callStdio(t, unauthSrv,
			map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{}},
			map[string]any{"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
			map[string]any{"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": map[string]any{"name": "drift_status", "arguments": map[string]any{}}},
		)
		for _, r := range badResps {
			if r.Error == nil || r.Error.Code != -32001 {
				t.Fatalf("expected -32001 unauthorized for key=%q, got %+v", badKey, r)
			}
		}
	}

	srv := NewWithKey(cfgPath, testMCPKey)
	var gotDropFilesTarget string
	var gotDropTextTarget, gotDropTextBody string
	srv.ProbePeerFn = func(_ context.Context, _ *config.Config, addr string) (bool, time.Duration) {
		return addr == "tailcat://tcNasAddr123", 18 * time.Millisecond
	}
	srv.ScanLANFn = func(_ context.Context, _ drop.PeerInfo, _ string, _ time.Duration) ([]drop.PeerInfo, error) {
		return nil, nil
	}
	srv.SendDropFilesFn = func(_ context.Context, _ *config.Config, target string, paths []string) error {
		gotDropFilesTarget = target
		return nil
	}
	srv.SendDropTextFn = func(_ context.Context, _ *config.Config, target, text string) error {
		gotDropTextTarget = target
		gotDropTextBody = text
		return nil
	}

	// 1. Handshake, notification (no response), tools/list, resources/list, resources/read
	resps := callStdio(t, srv,
		map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{}},
		map[string]any{"jsonrpc": "2.0", "method": "notifications/initialized"},
		map[string]any{"jsonrpc": "2.0", "id": 2, "method": "ping"},
		map[string]any{"jsonrpc": "2.0", "id": 3, "method": "tools/list"},
		map[string]any{"jsonrpc": "2.0", "id": 4, "method": "resources/read", "params": map[string]any{"uri": "drift://config"}},
	)
	if len(resps) != 4 {
		t.Fatalf("expected 4 responses (notification produces none), got %d", len(resps))
	}
	rawRes4, _ := json.Marshal(resps[3].Result)
	if strings.Contains(string(rawRes4), "super-secret-psk-must-not-leak") || strings.Contains(string(rawRes4), testMCPKey) {
		t.Fatal("secret key leaked into drift://config resource!")
	}

	// 2. Add project -> update extra_ignores -> push -> list remote projects
	resps = callStdio(t, srv,
		map[string]any{
			"jsonrpc": "2.0", "id": 10, "method": "tools/call",
			"params": map[string]any{
				"name": "drift_add_project",
				"arguments": map[string]any{
					"name":          "ai-memory",
					"local_path":    projDir,
					"mode":          "manual",
					"extra_ignores": []string{"*.log"},
				},
			},
		},
		map[string]any{
			"jsonrpc": "2.0", "id": 11, "method": "tools/call",
			"params": map[string]any{
				"name":      "drift_push",
				"arguments": map[string]any{"project": "ai-memory"},
			},
		},
		map[string]any{
			"jsonrpc": "2.0", "id": 12, "method": "tools/call",
			"params": map[string]any{
				"name":      "drift_list_remote_projects",
				"arguments": map[string]any{},
			},
		},
	)
	pushOut := extractToolJSON(t, resps[1])
	if pushOut["ok"] != true || pushOut["revision"] != float64(1) {
		t.Fatalf("unexpected push output: %+v", pushOut)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "ai-memory", "memory.md")); err != nil {
		t.Fatalf("expected memory.md pushed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "ai-memory", "debug.log")); !os.IsNotExist(err) {
		t.Fatalf("expected debug.log excluded by extra_ignores")
	}
	listOut := extractToolJSON(t, resps[2])
	if listOut["count"] != float64(1) {
		t.Fatalf("expected 1 discovered remote project, got %+v", listOut)
	}

	// 3. Simulate remote revision bump -> Push must return structured conflict=true!
	_ = os.WriteFile(filepath.Join(dataDir, "ai-memory", ".drift", "meta.json"),
		[]byte(`{"revision":5,"last_device":"other-box","updated_at":"2026-12-09T21:00:00Z"}`), 0o644)
	confResps := callStdio(t, srv, map[string]any{
		"jsonrpc": "2.0", "id": 20, "method": "tools/call",
		"params": map[string]any{
			"name":      "drift_push",
			"arguments": map[string]any{"project": "ai-memory"},
		},
	})
	confOut := extractToolJSON(t, confResps[0])
	if confOut["conflict"] != true || confOut["remote_revision"] != float64(5) {
		t.Fatalf("expected structured push conflict response, got %+v", confOut)
	}

	// 4. Drop peers probe + send files + send text resolving peer name "NAS"
	dropResps := callStdio(t, srv,
		map[string]any{
			"jsonrpc": "2.0", "id": 30, "method": "tools/call",
			"params": map[string]any{
				"name":      "drift_drop_peers",
				"arguments": map[string]any{"probe": true},
			},
		},
		map[string]any{
			"jsonrpc": "2.0", "id": 31, "method": "tools/call",
			"params": map[string]any{
				"name": "drift_drop_send_files",
				"arguments": map[string]any{
					"paths":   []string{filepath.Join(projDir, "memory.md")},
					"targets": []string{"NAS"},
				},
			},
		},
		map[string]any{
			"jsonrpc": "2.0", "id": 32, "method": "tools/call",
			"params": map[string]any{
				"name": "drift_drop_send_text",
				"arguments": map[string]any{
					"text":    "sync complete!",
					"targets": []string{"NAS"},
				},
			},
		},
	)
	if extractToolJSON(t, dropResps[1])["ok"] != true || gotDropFilesTarget != "tailcat://tcNasAddr123" {
		t.Fatalf("unexpected drop send files target=%q resp=%+v", gotDropFilesTarget, dropResps[1])
	}
	if extractToolJSON(t, dropResps[2])["ok"] != true || gotDropTextTarget != "tailcat://tcNasAddr123" || gotDropTextBody != "sync complete!" {
		t.Fatalf("unexpected drop send text target=%q body=%q", gotDropTextTarget, gotDropTextBody)
	}

	// 5. Update pause state & remove project
	updResps := callStdio(t, srv,
		map[string]any{
			"jsonrpc": "2.0", "id": 40, "method": "tools/call",
			"params": map[string]any{
				"name":      "drift_update_project",
				"arguments": map[string]any{"name": "ai-memory", "mode": "drive", "paused": true},
			},
		},
		map[string]any{
			"jsonrpc": "2.0", "id": 41, "method": "tools/call",
			"params": map[string]any{
				"name":      "drift_remove_project",
				"arguments": map[string]any{"name": "ai-memory"},
			},
		},
	)
	if extractToolJSON(t, updResps[0])["ok"] != true || extractToolJSON(t, updResps[1])["ok"] != true {
		t.Fatalf("update/remove project failed: %+v", updResps)
	}

	// 6. Rotating mcp.api_key in drift.yaml must immediately revoke the existing session!
	rotatedCfg, err := config.Load(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	newKey, err := config.GenerateMCPKey()
	if err != nil {
		t.Fatal(err)
	}
	rotatedCfg.MCP.APIKey = newKey
	if err := config.Save(cfgPath, rotatedCfg); err != nil {
		t.Fatal(err)
	}
	revokedResps := callStdio(t, srv, map[string]any{"jsonrpc": "2.0", "id": 99, "method": "ping"})
	if len(revokedResps) != 1 || revokedResps[0].Error == nil || revokedResps[0].Error.Code != -32001 {
		t.Fatalf("expected old key session revoked immediately after rotation, got %+v", revokedResps)
	}
}

func TestResolveEnvAPIKey(t *testing.T) {
	t.Setenv(EnvAPIKey, "")
	if got := ResolveEnvAPIKey(); got != "" {
		t.Fatalf("expected empty key when %s is unset, got %q", EnvAPIKey, got)
	}

	t.Setenv(EnvAPIKey, "  drift-secret  ")
	if got := ResolveEnvAPIKey(); got != "drift-secret" {
		t.Fatalf("expected trimmed %s, got %q", EnvAPIKey, got)
	}
}

func TestMCPDropUsesDualPathLANFirstRoute(t *testing.T) {
	tmp := t.TempDir()
	cfgPath := filepath.Join(tmp, "drift.yaml")
	const apiKey = "drift_mcp_route_test_key_0123456789"
	cfg := config.DefaultConfig()
	cfg.MCP.APIKey = apiKey
	cfg.Server.KeyFile = filepath.Join(tmp, "key.json")
	cfg.Drop.SavedPeers = []config.SavedPeer{
		{
			Name:        "Pixel9",
			NodeKey:     "nodekey:pixel9-abc",
			Addr:        "tailcat://tcPixel999",
			LANAddr:     "http://192.168.1.88:7777",
			TailcatAddr: "tailcat://tcPixel999",
			PairToken:   "pair-tok-pixel9",
			DERPNodes:   []drop.DERPNode{{Name: "HK", Host: "derp.example.com", DERPPort: 443}},
		},
	}
	if err := config.Save(cfgPath, cfg); err != nil {
		t.Fatal(err)
	}

	srv := NewWithKey(cfgPath, apiKey)
	var gotFilesRoute, gotTextRoute droptransport.PeerRoute
	srv.VerifyPeerRouteFn = func(_ context.Context, _ *config.Config, sp config.SavedPeer) droptransport.PeerCheckOutcome {
		if sp.LANAddr != "http://192.168.1.88:7777" || sp.NodeKey != "nodekey:pixel9-abc" || sp.PairToken != "pair-tok-pixel9" {
			t.Fatalf("VerifyPeerRouteFn missing peer route metadata: %+v", sp)
		}
		return droptransport.PeerCheckOutcome{
			Status:      droptransport.PeerStatusOnline,
			ActiveURL:   sp.LANAddr,
			RouteKind:   "lan",
			ConnSummary: "局域网直连 (2ms)",
			Latency:     2 * time.Millisecond,
		}
	}
	srv.SendDropFilesRouteFn = func(_ context.Context, _ *config.Config, route droptransport.PeerRoute, _ string, _ []string, onRoute func(droptransport.PeerCheckOutcome)) error {
		gotFilesRoute = route
		if onRoute != nil {
			onRoute(droptransport.PeerCheckOutcome{Status: droptransport.PeerStatusOnline, RouteKind: "lan", ConnSummary: "局域网直连 (2ms)"})
		}
		return nil
	}
	srv.SendDropTextRouteFn = func(_ context.Context, _ *config.Config, route droptransport.PeerRoute, _ string, onRoute func(droptransport.PeerCheckOutcome)) error {
		gotTextRoute = route
		if onRoute != nil {
			onRoute(droptransport.PeerCheckOutcome{Status: droptransport.PeerStatusOnline, RouteKind: "lan", ConnSummary: "局域网直连 (1ms)"})
		}
		return nil
	}

	resps := callStdio(t, srv,
		map[string]any{
			"jsonrpc": "2.0", "id": 1, "method": "tools/call",
			"params": map[string]any{"name": "drift_drop_peers", "arguments": map[string]any{"probe": true}},
		},
		map[string]any{
			"jsonrpc": "2.0", "id": 2, "method": "tools/call",
			"params": map[string]any{"name": "drift_drop_send_files", "arguments": map[string]any{"paths": []string{"/tmp/a.txt"}, "targets": []string{"Pixel9"}}},
		},
		map[string]any{
			"jsonrpc": "2.0", "id": 3, "method": "tools/call",
			"params": map[string]any{"name": "drift_drop_send_text", "arguments": map[string]any{"text": "hi lan", "targets": []string{"Pixel9"}}},
		},
	)
	if gotFilesRoute.LANAddr != "http://192.168.1.88:7777" || gotFilesRoute.TailcatAddr != "tailcat://tcPixel999" || gotFilesRoute.PairToken != "pair-tok-pixel9" || len(gotFilesRoute.DERPNodes) != 1 {
		t.Fatalf("unexpected MCP files route: %+v", gotFilesRoute)
	}
	if gotTextRoute.LANAddr != "http://192.168.1.88:7777" || gotTextRoute.NodeKey != "nodekey:pixel9-abc" {
		t.Fatalf("unexpected MCP text route: %+v", gotTextRoute)
	}
	peersOut := extractToolJSON(t, resps[0])
	saved := peersOut["saved_peers"].([]any)
	first := saved[0].(map[string]any)
	if first["route_kind"] != "lan" || first["online"] != true {
		t.Fatalf("expected MCP probe to report route_kind=lan, got %+v", first)
	}
}

func TestMCPBackupToolsCRUDRunVersionsAndPrune(t *testing.T) {
	tmp := t.TempDir()
	cfgPath := filepath.Join(tmp, "drift.yaml")
	cfg := config.DefaultConfig()
	cfg.MCP.APIKey = "drift_mcp_backup_key"
	if err := config.Save(cfgPath, cfg); err != nil {
		t.Fatal(err)
	}

	srv := NewWithKey(cfgPath, cfg.MCP.APIKey)
	var gotRunOpts remote.BackupRunOptions
	var gotPruneReq drop.BackupPruneRequest
	srv.RunBackupFn = func(_ context.Context, _ *config.Config, opts remote.BackupRunOptions) (remote.BackupRunSummary, error) {
		gotRunOpts = opts
		return remote.BackupRunSummary{
			TaskName:     opts.Task.Name,
			LocalPath:    opts.Task.LocalPath,
			Target:       opts.Task.Target,
			ConflictMode: opts.Task.ConflictMode,
			Scanned:      12,
			Uploaded:     3,
			SkippedLocal: 9,
			BytesSent:    4096,
			RouteKind:    "lan",
			ConnSummary:  "局域网直连 (2ms)",
		}, nil
	}
	srv.ListBackupVersionsFn = func(_ context.Context, _ *config.Config, target, taskName string) (drop.BackupVersionsResponse, droptransport.PeerCheckOutcome, error) {
		return drop.BackupVersionsResponse{
			Task:       taskName,
			Count:      2,
			TotalBytes: 2048,
			Versions: []drop.BackupVersionEntry{
				{VersionPath: "a~20261217-170000.txt", OrigRelPath: "a.txt", Timestamp: "20261217-170000", Size: 1024},
			},
		}, droptransport.PeerCheckOutcome{RouteKind: "lan"}, nil
	}
	srv.PruneBackupVersionsFn = func(_ context.Context, _ *config.Config, _ string, req drop.BackupPruneRequest) (drop.BackupPruneResponse, droptransport.PeerCheckOutcome, error) {
		gotPruneReq = req
		return drop.BackupPruneResponse{Task: req.Task, Deleted: 1, FreedBytes: 1024}, droptransport.PeerCheckOutcome{RouteKind: "lan"}, nil
	}

	docsDir := filepath.Join(tmp, "docs")
	resps := callStdio(t, srv,
		map[string]any{
			"jsonrpc": "2.0", "id": 1, "method": "tools/call",
			"params": map[string]any{
				"name": "drift_backup_save",
				"arguments": map[string]any{
					"name":          "work-docs",
					"local_path":    docsDir,
					"target":        "NAS",
					"conflict_mode": "keep_versions",
					"max_versions":  5,
				},
			},
		},
		map[string]any{
			"jsonrpc": "2.0", "id": 2, "method": "tools/call",
			"params": map[string]any{"name": "drift_backup_list", "arguments": map[string]any{}},
		},
		map[string]any{
			"jsonrpc": "2.0", "id": 3, "method": "tools/call",
			"params": map[string]any{"name": "drift_backup_run", "arguments": map[string]any{"name": "work-docs", "full_check": true}},
		},
		map[string]any{
			"jsonrpc": "2.0", "id": 4, "method": "tools/call",
			"params": map[string]any{"name": "drift_backup_versions", "arguments": map[string]any{"name": "work-docs"}},
		},
		map[string]any{
			"jsonrpc": "2.0", "id": 5, "method": "tools/call",
			"params": map[string]any{"name": "drift_backup_prune", "arguments": map[string]any{"name": "work-docs", "keep_last": 1}},
		},
		map[string]any{
			"jsonrpc": "2.0", "id": 6, "method": "tools/call",
			"params": map[string]any{"name": "drift_backup_remove", "arguments": map[string]any{"name": "work-docs"}},
		},
	)

	listOut := extractToolJSON(t, resps[1])
	if len(listOut["backups"].([]any)) != 1 {
		t.Fatalf("expected 1 saved backup, got %+v", listOut)
	}
	if gotRunOpts.Task.Name != "work-docs" || gotRunOpts.Task.Target != "NAS" || !gotRunOpts.FullCheck {
		t.Fatalf("unexpected RunBackupFn opts: %+v", gotRunOpts)
	}
	verOut := extractToolJSON(t, resps[3])
	if int(verOut["count"].(float64)) != 2 {
		t.Fatalf("unexpected versions result: %+v", verOut)
	}
	if gotPruneReq.Task != "work-docs" || gotPruneReq.KeepLast != 1 {
		t.Fatalf("unexpected prune request: %+v", gotPruneReq)
	}
	rmOut := extractToolJSON(t, resps[5])
	if rmOut["removed"] != "work-docs" {
		t.Fatalf("unexpected remove result: %+v", rmOut)
	}
}
