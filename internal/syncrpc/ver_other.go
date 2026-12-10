//go:build !darwin && !linux

package syncrpc

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"os"
)

// fileVersionToken degrades gracefully on platforms without Unix Stat_t ctime/inode
// (such as Windows) by hashing file size, nanosecond mtime, and file mode.
func fileVersionToken(fi os.FileInfo) string {
	h := sha256.New()
	var buf [24]byte
	binary.LittleEndian.PutUint64(buf[0:8], uint64(fi.Size()))
	binary.LittleEndian.PutUint64(buf[8:16], uint64(fi.ModTime().UnixNano()))
	binary.LittleEndian.PutUint64(buf[16:24], uint64(fi.Mode()))
	h.Write(buf[:])
	sum := h.Sum(nil)
	return "f:" + hex.EncodeToString(sum[:8])
}
