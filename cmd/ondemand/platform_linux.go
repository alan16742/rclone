//go:build linux

package ondemand

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"

	"github.com/rclone/rclone/cmd/ondemand/internal/fuseplat"
	"github.com/rclone/rclone/cmd/ondemand/internal/replica"
	rclonefs "github.com/rclone/rclone/fs"
	"golang.org/x/sys/unix"
)

func preparePlatformProcess() error {
	if os.Getenv("PATH") == "" {
		// PATH can be unset under systemd or autofs; fusermount lives in /bin or /usr/bin.
		rclonefs.Debugf(nil, "Using fallback PATH to run fusermount")
		_ = os.Setenv("PATH", "/bin:/usr/bin")
	}
	return nil
}

func defaultUID() uint32 {
	return uint32(unix.Geteuid())
}

func defaultGID() uint32 {
	return uint32(unix.Getegid())
}

func newPlatform(opts fuseplat.Options) (replica.Platform, func() error) {
	plat := fuseplat.New(opts)
	return plat, plat.Close
}

func readXattrString(p, attr string) (string, error) {
	buf := make([]byte, 128)
	n, err := unix.Getxattr(p, attr, buf)
	if err != nil {
		return "", err
	}
	return string(buf[:n]), nil
}

func tryLiveFree(absRoot, rel string) (handled bool, freed, skipped int, err error) {
	if _, gerr := readXattrString(absRoot, fuseplat.XattrStatus); gerr != nil {
		return false, 0, 0, nil
	}
	if rel != "" {
		target := filepath.Join(absRoot, filepath.FromSlash(rel))
		ok, derr := fuseplat.DehydrateLive(target)
		if !ok {
			return false, 0, 0, nil
		}
		if derr != nil {
			return true, 0, 0, derr
		}
		return true, 1, 0, nil
	}

	walkErr := filepath.WalkDir(absRoot, func(p string, d fs.DirEntry, werr error) error {
		if werr != nil || d.IsDir() {
			return werr
		}
		status, serr := readXattrString(p, fuseplat.XattrStatus)
		if serr != nil {
			return nil
		}
		onDiskStr, oerr := readXattrString(p, fuseplat.XattrOnDisk)
		if oerr != nil {
			return nil
		}
		onDisk, _ := strconv.ParseInt(onDiskStr, 10, 64)
		if onDisk <= 0 {
			return nil
		}
		if status == "dirty" {
			skipped++
			return nil
		}
		_, derr := fuseplat.DehydrateLive(p)
		if derr != nil {
			if errors.Is(derr, replica.ErrDirty) || errors.Is(derr, replica.ErrBusy) {
				skipped++
				return nil
			}
			return derr
		}
		freed++
		return nil
	})
	return true, freed, skipped, walkErr
}
