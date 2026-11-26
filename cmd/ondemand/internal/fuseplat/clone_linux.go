//go:build linux

package fuseplat

import (
	"errors"
	"io"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

// cloneOrCopyFile duplicates srcPath to dstPath, attempting an O(1) FICLONE reflink first
// and falling back to a full byte copy when the host filesystem does not support reflinks.
func cloneOrCopyFile(srcPath, dstPath string) error {
	src, err := os.Open(srcPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			f, cerr := os.OpenFile(dstPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
			if cerr != nil {
				return cerr
			}
			return f.Close()
		}
		return err
	}
	defer func() { _ = src.Close() }()

	dst, err := os.OpenFile(dstPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}

	if err := unix.IoctlFileClone(int(dst.Fd()), int(src.Fd())); err == nil {
		return dst.Close()
	}

	if _, err := io.Copy(dst, src); err != nil {
		_ = dst.Close()
		_ = os.Remove(dstPath)
		return err
	}
	return dst.Close()
}

// isENOSPC reports whether err represents an out-of-space filesystem error.
func isENOSPC(err error) bool {
	return errors.Is(err, syscall.ENOSPC)
}

// availSpaceBytes returns available bytes for non-root users on the filesystem hosting dir.
func availSpaceBytes(dir string) (int64, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(dir, &st); err != nil {
		return 0, err
	}
	return int64(st.Bavail) * int64(st.Bsize), nil
}
