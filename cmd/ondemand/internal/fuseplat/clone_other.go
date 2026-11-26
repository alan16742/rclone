//go:build !linux

package fuseplat

import (
	"errors"
	"io"
	"os"
)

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
	if _, err := io.Copy(dst, src); err != nil {
		_ = dst.Close()
		_ = os.Remove(dstPath)
		return err
	}
	return dst.Close()
}

func isENOSPC(_ error) bool {
	return false
}

func availSpaceBytes(_ string) (int64, error) {
	return 0, nil
}
