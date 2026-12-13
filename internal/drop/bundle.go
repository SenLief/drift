package drop

import (
	"archive/zip"
	"compress/flate"
	"context"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// IsMacOSAppBundle reports whether path is an Apple application bundle directory
// (e.g., Drift.app) that should be transferred as a single archive rather than
// unpacked into loose internal files.
func IsMacOSAppBundle(path string) bool {
	clean := filepath.Clean(strings.TrimSpace(path))
	if clean == "" || clean == "." {
		return false
	}
	fi, err := os.Stat(clean)
	if err != nil || !fi.IsDir() {
		return false
	}
	if !strings.EqualFold(filepath.Ext(filepath.Base(clean)), ".app") {
		return false
	}
	if ci, err := os.Stat(filepath.Join(clean, "Contents")); err == nil && ci.IsDir() {
		return true
	}
	if pi, err := os.Stat(filepath.Join(clean, "Info.plist")); err == nil && !pi.IsDir() {
		return true
	}
	return false
}

func isAlreadyCompressedExt(path string) bool {
	switch strings.ToLower(filepath.Ext(path)) {
	case ".png", ".jpg", ".jpeg", ".gif", ".webp", ".heic", ".avif",
		".mp4", ".mov", ".m4v", ".mkv", ".webm", ".mp3", ".aac", ".m4a", ".ogg",
		".zip", ".gz", ".tgz", ".bz2", ".xz", ".zst", ".7z", ".rar",
		".dmg", ".icns", ".car", ".pdf", ".woff", ".woff2":
		return true
	default:
		return false
	}
}

// packAppBundleToTempZip archives a macOS/iOS .app bundle directory into a single
// temporary .zip file while preserving Unix permissions (including executable bits),
// symlinks, directory structure, and timestamps. The caller owns deleting the returned file.
func packAppBundleToTempZip(ctx context.Context, bundlePath string) (zipPath string, size int64, err error) {
	clean := filepath.Clean(bundlePath)
	bundleName := filepath.Base(clean)

	tmpFile, err := os.CreateTemp("", "drift-app-bundle-*.zip")
	if err != nil {
		return "", 0, err
	}
	tmpPath := tmpFile.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	zw := zip.NewWriter(tmpFile)
	zw.RegisterCompressor(zip.Deflate, func(out io.Writer) (io.WriteCloser, error) {
		return flate.NewWriter(out, flate.BestSpeed)
	})

	bufPtr := uploadBufPool.Get().(*[]byte)
	buf := *bufPtr
	defer uploadBufPool.Put(bufPtr)

	err = filepath.WalkDir(clean, func(wp string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		relSub, err := filepath.Rel(clean, wp)
		if err != nil {
			return err
		}
		var zipName string
		if relSub == "." {
			zipName = bundleName
		} else {
			zipName = filepath.ToSlash(filepath.Join(bundleName, relSub))
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		mode := info.Mode()

		if d.IsDir() {
			hdr, err := zip.FileInfoHeader(info)
			if err != nil {
				return err
			}
			hdr.Name = zipName + "/"
			hdr.Method = zip.Store
			hdr.SetMode(mode)
			_, err = zw.CreateHeader(hdr)
			return err
		}

		if mode&fs.ModeSymlink != 0 {
			target, err := os.Readlink(wp)
			if err != nil {
				return err
			}
			hdr, err := zip.FileInfoHeader(info)
			if err != nil {
				return err
			}
			hdr.Name = zipName
			hdr.Method = zip.Store
			hdr.SetMode(mode)
			w, err := zw.CreateHeader(hdr)
			if err != nil {
				return err
			}
			_, err = io.WriteString(w, target)
			return err
		}

		if !mode.IsRegular() {
			return nil
		}

		hdr, err := zip.FileInfoHeader(info)
		if err != nil {
			return err
		}
		hdr.Name = zipName
		hdr.SetMode(mode)
		if isAlreadyCompressedExt(wp) {
			hdr.Method = zip.Store
		} else {
			hdr.Method = zip.Deflate
		}
		w, err := zw.CreateHeader(hdr)
		if err != nil {
			return err
		}
		f, err := os.Open(wp)
		if err != nil {
			return err
		}
		_, copyErr := io.CopyBuffer(w, f, buf)
		closeErr := f.Close()
		if copyErr != nil {
			return copyErr
		}
		return closeErr
	})
	if err != nil {
		_ = zw.Close()
		return "", 0, err
	}
	if err := zw.Close(); err != nil {
		return "", 0, err
	}
	fi, err := tmpFile.Stat()
	if err != nil {
		return "", 0, err
	}
	if err := tmpFile.Close(); err != nil {
		return "", 0, err
	}
	cleanup = false
	return tmpPath, fi.Size(), nil
}
