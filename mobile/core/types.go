// Package driftcore provides the shared Go mobile core for Drift Quick Transfer (Drop)
// on Android (.aar) and iOS (.xcframework) via gomobile bind.
package driftcore

import (
	"github.com/drift/drift/internal/drop"
	"github.com/drift/drift/internal/version"
)

// Version returns the mobile core version identifier matching GitHub release tags.
func Version() string {
	return version.Full()
}

// NormalizeAddr trims whitespace and normalizes a bare Tailcat address ("tc...")
// to "tailcat://tc...".
func NormalizeAddr(raw string) string {
	return drop.NormalizeAddr(raw)
}

// EventListener receives asynchronous JSON events from the Go mobile core.
// Callbacks may be invoked on background goroutines; Android/iOS callers must
// dispatch UI updates to the main thread.
type EventListener interface {
	OnReceiverStateChanged(stateJSON string)
	OnOfferReceived(offerID string, offerJSON string)
	OnBackupReceived(eventJSON string)
	OnTransferProgress(progressJSON string)
	OnFileReceived(eventJSON string)
	OnTextReceived(eventJSON string)
	OnSendFinished(resultJSON string)
	OnPeerPaired(peerJSON string)
	OnPeerUpdated(peerJSON string)
	OnLANPeersChanged(peersJSON string)
	OnLog(level string, source string, message string)
}

// EngineConfig configures the mobile Drop Engine.
type EngineConfig struct {
	DataDir            string          `json:"data_dir"`
	ReceiveDir         string          `json:"receive_dir"`
	BackupDir          string          `json:"backup_dir,omitempty"`
	DeviceName         string          `json:"device_name"`
	Port               int             `json:"port,omitempty"`
	MulticastAddr      string          `json:"multicast_addr,omitempty"`
	AutoAccept         bool            `json:"auto_accept"`
	AllowPeers         []string        `json:"allow_peers,omitempty"`
	PresharedKey       string          `json:"preshared_key,omitempty"`
	UseCustomDERP      bool            `json:"use_custom_derp,omitempty"`
	DERPFallbackPublic bool            `json:"derp_fallback_public,omitempty"`
	CustomDERPNodes    []drop.DERPNode `json:"custom_derp_nodes,omitempty"`
	DERPMapJSON        string          `json:"derp_map_json,omitempty"`
	MemLimitMB         int             `json:"mem_limit_mb,omitempty"`
	IdleGraceSec       int             `json:"idle_grace_sec,omitempty"`
	OfferTimeoutMs     int             `json:"offer_timeout_ms,omitempty"`
}

// ReceiverState describes the live status of the unified receiver (LAN fast-path + Tailcat P2P).
type ReceiverState struct {
	Running        bool   `json:"running"`
	LANRunning     bool   `json:"lan_running"`
	LANPort        int    `json:"lan_port"`
	LANURL         string `json:"lan_url,omitempty"`
	LANError       string `json:"lan_error,omitempty"`
	TailcatRunning bool   `json:"tailcat_running"`
	TailcatBusy    bool   `json:"tailcat_busy"`
	TailcatURL     string `json:"tailcat_url,omitempty"`
	TailcatError   string `json:"tailcat_error,omitempty"`
	ActiveDERP     string `json:"active_derp,omitempty"`
	AutoAccept     bool   `json:"auto_accept"`
	DeviceName     string `json:"device_name"`
	ReceiveDir     string `json:"receive_dir"`
}

// OfferFileItem mirrors drop.FileItem for JSON events.
type OfferFileItem struct {
	RelPath string `json:"rel_path"`
	Size    int64  `json:"size"`
}

// OfferEvent is delivered to EventListener.OnOfferReceived when interactive confirmation is needed.
type OfferEvent struct {
	OfferID    string          `json:"offer_id"`
	Kind       string          `json:"kind"` // "file" or "text"
	SenderName string          `json:"sender_name"`
	Files      []OfferFileItem `json:"files,omitempty"`
	TotalBytes int64           `json:"total_bytes,omitempty"`
	Text       string          `json:"text,omitempty"`
	TimeoutSec int             `json:"timeout_sec"`
}

// ProgressEvent reports live send/receive progress.
type ProgressEvent struct {
	TaskID     string  `json:"task_id,omitempty"`
	Direction  string  `json:"direction"` // "send" or "receive"
	PeerName   string  `json:"peer_name"`
	BackupTask string  `json:"backup_task,omitempty"`
	FileName   string  `json:"file_name"`
	FileIndex  int     `json:"file_index"`
	FileCount  int     `json:"file_count"`
	BytesDone  int64   `json:"bytes_done"`
	BytesTotal int64   `json:"bytes_total"`
	SpeedBPS   float64 `json:"speed_bps"`
	Percent    float64 `json:"percent"`
	Paused     bool    `json:"paused"`
	Done       bool    `json:"done"`
}

// FileReceivedEvent notifies the native host that a received file has been
// atomically promoted to SavedPath and is ready to be exported (e.g. MediaStore).
type FileReceivedEvent struct {
	SavedPath string `json:"saved_path"`
	FileName  string `json:"file_name"`
	RelPath   string `json:"rel_path"`
	Size      int64  `json:"size"`
	Timestamp int64  `json:"timestamp"`
}

// TextReceivedEvent notifies the native host that a UTF-8 text message arrived.
type TextReceivedEvent struct {
	SenderName string `json:"sender_name"`
	Text       string `json:"text"`
	Timestamp  int64  `json:"timestamp"`
}

// PeerDTO represents a discovered LAN peer.
type PeerDTO struct {
	DeviceName string `json:"device_name"`
	NodeKey    string `json:"node_key"`
	LANAddr    string `json:"lan_addr"`
	Port       int    `json:"port"`
	Addr       string `json:"addr"`
}

// SendTarget specifies one recipient in a single or multi-target send operation.
type SendTarget struct {
	Name        string          `json:"name"`
	NodeKey     string          `json:"node_key,omitempty"`
	Addr        string          `json:"addr"`
	LANAddr     string          `json:"lan_addr,omitempty"`
	TailcatAddr string          `json:"tailcat_addr,omitempty"`
	PairToken   string          `json:"pair_token,omitempty"`
	RouteKind   string          `json:"route_kind,omitempty"`
	DERPNodes   []drop.DERPNode `json:"derp_nodes,omitempty"`
}

// SendFileItem specifies either a filesystem path/directory OR a detached POSIX
// file descriptor (e.g. Android ContentResolver.openFileDescriptor().detachFd()).
// When FD is non-nil and >= 0, Go takes ownership of FD and closes it once the send completes.
type SendFileItem struct {
	Path        string `json:"path,omitempty"`
	FD          *int   `json:"fd,omitempty"`
	RelPath     string `json:"rel_path,omitempty"`
	Size        int64  `json:"size,omitempty"`
	ModTimeSec  int64  `json:"mod_time_sec,omitempty"`
	ForceUpload bool   `json:"force_upload,omitempty"`
}

// SendFilesRequest is the JSON payload passed to Engine.StartSendFiles.
// When BackupTask is non-empty, the transfer runs in one-way incremental backup mode.
type SendFilesRequest struct {
	Targets      []SendTarget   `json:"targets"`
	Items        []SendFileItem `json:"items"`
	BackupTask   string         `json:"backup_task,omitempty"`
	ConflictMode string         `json:"conflict_mode,omitempty"` // keep_versions | overwrite | skip
	MaxVersions  int            `json:"max_versions,omitempty"`
	SkipSameSize bool           `json:"skip_same_size,omitempty"`
}

// TargetResult reports per-recipient send outcome.
type TargetResult struct {
	Name          string   `json:"name"`
	NodeKey       string   `json:"node_key,omitempty"`
	Addr          string   `json:"addr"`
	OK            bool     `json:"ok"`
	Unpaired      bool     `json:"unpaired,omitempty"`
	RouteKind     string   `json:"route_kind,omitempty"`
	ConnSummary   string   `json:"conn_summary,omitempty"`
	LatencyMs     int64    `json:"latency_ms,omitempty"`
	LANAddr       string   `json:"lan_addr,omitempty"`
	TailcatAddr   string   `json:"tailcat_addr,omitempty"`
	UploadedPaths []string `json:"uploaded_paths,omitempty"`
	SkippedPaths  []string `json:"skipped_paths,omitempty"`
	Error         string   `json:"error,omitempty"`
}

// PairedPeerDTO represents one unified saved device (LAN fast-path + Tailcat primary + mutual PairToken).
type PairedPeerDTO struct {
	Key         string          `json:"key"`
	Name        string          `json:"name"`
	NodeKey     string          `json:"node_key,omitempty"`
	Addr        string          `json:"addr"`
	LANAddr     string          `json:"lan_addr,omitempty"`
	TailcatAddr string          `json:"tailcat_addr,omitempty"`
	PairToken   string          `json:"pair_token,omitempty"`
	RouteKind   string          `json:"route_kind,omitempty"`
	DERPNodes   []drop.DERPNode `json:"derp_nodes,omitempty"`
}

// VerifyPeerResult reports online/unpaired/offline status, active route, and refreshed peer addresses.
type VerifyPeerResult struct {
	Key         string          `json:"key"`
	Status      string          `json:"status"` // "online", "unpaired", or "offline"
	RouteKind   string          `json:"route_kind,omitempty"`
	ConnSummary string          `json:"conn_summary,omitempty"`
	LatencyMs   int64           `json:"latency_ms"`
	Name        string          `json:"name,omitempty"`
	NodeKey     string          `json:"node_key,omitempty"`
	LANAddr     string          `json:"lan_addr,omitempty"`
	TailcatAddr string          `json:"tailcat_addr,omitempty"`
	DERPNodes   []drop.DERPNode `json:"derp_nodes,omitempty"`
}

// PairingQRDTO is returned by Engine.GeneratePairingQR.
type PairingQRDTO struct {
	QRPayload    string `json:"qr_payload"`
	PairCode     string `json:"pair_code"`
	LANURL       string `json:"lan_url,omitempty"`
	TailcatURL   string `json:"tailcat_url,omitempty"`
	ExpiresInSec int    `json:"expires_in_sec"`
}

// SendFinishedEvent is emitted when an asynchronous StartSendFiles task ends.
type SendFinishedEvent struct {
	TaskID   string         `json:"task_id"`
	Canceled bool           `json:"canceled"`
	Results  []TargetResult `json:"results"`
}

// NetworkInterfaceDTO describes one OS network interface supplied by Android/iOS.
type NetworkInterfaceDTO struct {
	Name      string   `json:"name"`
	Index     int      `json:"index"`
	MTU       int      `json:"mtu"`
	IsUp      bool     `json:"is_up"`
	Loopback  bool     `json:"loopback"`
	Multicast bool     `json:"multicast"`
	Addrs     []string `json:"addrs"` // CIDR ("192.168.1.5/24") or bare IP ("192.168.1.5")
}

// NetworkSnapshot is pushed by the mobile host when connectivity changes.
type NetworkSnapshot struct {
	WiFiIPv4       string                `json:"wifi_ipv4,omitempty"`
	LANIPv4s       []string              `json:"lan_ipv4s,omitempty"`
	DefaultIfName  string                `json:"default_if_name,omitempty"`
	DefaultGateway string                `json:"default_gateway,omitempty"`
	Interfaces     []NetworkInterfaceDTO `json:"interfaces,omitempty"`
	NetworkChanged bool                  `json:"network_changed,omitempty"`
}
