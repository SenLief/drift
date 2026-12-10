//go:build !windows

package syncrpc

import (
	"errors"
	"os"
	"syscall"
)

// isLinkUnsupportedErr reports whether err from os.Root.Link indicates that the
// underlying filesystem (e.g. exFAT/FAT32, some SMB/NFS/FUSE mounts) does not
// support hard links. It strictly returns false for os.ErrExist / EEXIST so
// concurrent creation conflicts are never misclassified.
func isLinkUnsupportedErr(err error) bool {
	if err == nil || errors.Is(err, os.ErrExist) || errors.Is(err, syscall.EEXIST) {
		return false
	}
	var errno syscall.Errno
	if !errors.As(err, &errno) {
		return false
	}
	// Note: on Linux ENOTSUP and EOPNOTSUPP share the same numeric value (95),
	// whereas on Darwin they are distinct; compare with == instead of switch cases.
	if errno == syscall.ENOTSUP || errno == syscall.EOPNOTSUPP {
		return true
	}
	switch errno {
	case syscall.EPERM,
		syscall.ENOSYS,
		syscall.EXDEV,
		syscall.EMLINK:
		return true
	default:
		return false
	}
}

func devInoOf(fi os.FileInfo) dirDevIno {
	if st, ok := fi.Sys().(*syscall.Stat_t); ok && st != nil {
		return dirDevIno{dev: uint64(st.Dev), ino: uint64(st.Ino), ok: true}
	}
	return dirDevIno{}
}
