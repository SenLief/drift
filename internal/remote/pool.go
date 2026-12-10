package remote

import "github.com/drift/drift/internal/droptransport"

// ClosePool closes all pooled Tailcat clients immediately (e.g., on graceful app exit)
// and asks the Go runtime to return freed pages to the OS.
func ClosePool() {
	droptransport.ClosePool()
}
