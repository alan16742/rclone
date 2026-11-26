//go:build linux

package fuseplat

import (
	"errors"
	"io"
	"os"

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
