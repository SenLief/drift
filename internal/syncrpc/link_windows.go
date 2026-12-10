//go:build windows

package syncrpc

import (
	"errors"
	"os"
	"syscall"
)

const (
	winErrInvalidFunction syscall.Errno = 1  // ERROR_INVALID_FUNCTION (FAT32/exFAT CreateHardLinkW)
	winErrNotSameDevice   syscall.Errno = 17 // ERROR_NOT_SAME_DEVICE
	winErrNotSupported    syscall.Errno = 50 // ERROR_NOT_SUPPORTED (SMB/virtual FS)
)

// isLinkUnsupportedErr reports whether err from os.Root.Link indicates that the
// underlying filesystem (e.g. exFAT/FAT32, some SMB mounts) does not support
// hard links. It strictly returns false for os.ErrExist so concurrent creation
// conflicts are never misclassified.
func isLinkUnsupportedErr(err error) bool {
	if err == nil || errors.Is(err, os.ErrExist) {
		return false
	}
	var errno syscall.Errno
	if !errors.As(err, &errno) {
		return false
	}
	switch errno {
	case winErrInvalidFunction,
		winErrNotSameDevice,
		winErrNotSupported:
		return true
	default:
		return false
	}
}

func devInoOf(_ os.FileInfo) dirDevIno {
	return dirDevIno{}
}
