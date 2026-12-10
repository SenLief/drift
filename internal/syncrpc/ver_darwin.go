//go:build darwin

package syncrpc

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"os"
	"syscall"
)

// fileVersionToken computes an opaque 64-bit version token from device, inode,
// size, nanosecond mtime, and nanosecond ctime on macOS (darwin).
func fileVersionToken(fi os.FileInfo) string {
	h := sha256.New()
	var buf [48]byte
	binary.LittleEndian.PutUint64(buf[0:8], uint64(fi.Size()))
	binary.LittleEndian.PutUint64(buf[8:16], uint64(fi.ModTime().UnixNano()))
	if st, ok := fi.Sys().(*syscall.Stat_t); ok && st != nil {
		binary.LittleEndian.PutUint64(buf[16:24], uint64(st.Dev))
		binary.LittleEndian.PutUint64(buf[24:32], uint64(st.Ino))
		binary.LittleEndian.PutUint64(buf[32:40], uint64(st.Ctimespec.Sec))
		binary.LittleEndian.PutUint64(buf[40:48], uint64(st.Ctimespec.Nsec))
	}
	h.Write(buf[:])
	sum := h.Sum(nil)
	return "u:" + hex.EncodeToString(sum[:8])
}
