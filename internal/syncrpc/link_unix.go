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
	switch errno {
	case syscall.EPERM,
		syscall.ENOTSUP,
		syscall.EOPNOTSUPP,
		syscall.ENOSYS,
		syscall.EXDEV,
		syscall.EMLINK:
		return true
	default:
		return false
	}
}
