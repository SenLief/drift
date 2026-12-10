package driftcore

import (
	"fmt"
	"io"
	"os"
	"sync"

	"github.com/drift/drift/internal/drop"
)

// fdHolder owns a detached POSIX file descriptor passed from Android
// (via ParcelFileDescriptor.detachFd) and exposes concurrency-safe,
// zero-copy pread-based readers that survive pause/resume and multi-target fan-out.
type fdHolder struct {
	file    *os.File
	size    int64
	relPath string

	closeOnce sync.Once
}

func newFDHolder(fd int, relPath string, size int64) (*fdHolder, error) {
	if fd < 0 {
		return nil, fmt.Errorf("invalid fd %d", fd)
	}
	f := os.NewFile(uintptr(fd), relPath)
	if f == nil {
		return nil, fmt.Errorf("failed to wrap fd %d", fd)
	}
	if size < 0 {
		if fi, err := f.Stat(); err == nil && fi.Size() >= 0 {
			size = fi.Size()
		} else {
			_ = f.Close()
			return nil, fmt.Errorf("cannot determine size for fd %d (%s)", fd, relPath)
		}
	}
	return &fdHolder{
		file:    f,
		size:    size,
		relPath: relPath,
	}, nil
}

func (h *fdHolder) Close() error {
	var err error
	h.closeOnce.Do(func() {
		if h.file != nil {
			err = h.file.Close()
		}
	})
	return err
}

func (h *fdHolder) toSendSource() drop.SendSource {
	return drop.SendSource{
		RelPath: h.relPath,
		Size:    h.size,
		Open: func(offset int64) (io.ReadCloser, error) {
			if offset < 0 || offset > h.size {
				return nil, fmt.Errorf("offset %d out of range [0, %d]", offset, h.size)
			}
			return &preadCloser{
				f:   h.file,
				off: offset,
				end: h.size,
			}, nil
		},
	}
}

// preadCloser reads sequentially from an underlying *os.File using pread (ReadAt),
// so multiple concurrent fan-out targets and repeated pause/resume attempts never
// race on the kernel's shared file offset.
type preadCloser struct {
	f   *os.File
	off int64
	end int64
}

func (r *preadCloser) Read(p []byte) (int, error) {
	if r.off >= r.end {
		return 0, io.EOF
	}
	remain := r.end - r.off
	if int64(len(p)) > remain {
		p = p[:remain]
	}
	n, err := r.f.ReadAt(p, r.off)
	r.off += int64(n)
	if err == io.EOF && n > 0 {
		return n, nil
	}
	return n, err
}

func (r *preadCloser) Close() error {
	// Ownership stays with fdHolder until the entire SendFiles task completes.
	return nil
}
