//go:build linux

package ondemand

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/rclone/rclone/cmd/ondemand/internal/fuseplat"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func requirePlatformE2E(t *testing.T) {
	t.Helper()
	f, err := os.OpenFile("/dev/fuse", os.O_RDWR, 0)
	if err != nil {
		t.Skipf("/dev/fuse unavailable: %v", err)
	}
	_ = f.Close()
	for _, name := range []string{"fusermount3", "fusermount"} {
		if _, err := exec.LookPath(name); err == nil {
			return
		}
	}
	t.Skip("fusermount3/fusermount not found in PATH")
}

func configurePlatformDaemon(_ *exec.Cmd) {}

func interruptPlatformDaemon(p *os.Process) error {
	return p.Signal(syscall.SIGINT)
}

func platformIsMounted(mountDir, _ string) bool {
	data, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return false
	}
	target := filepath.Clean(mountDir)
	if resolved, err := filepath.EvalSymlinks(target); err == nil {
		target = filepath.Clean(resolved)
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.Contains(line, " - fuse.rclone.ondemand ") && strings.Contains(line, " "+target+" ") {
			return true
		}
	}
	return false
}

func platformAssertDehydrated(t *testing.T, mountDir, rel string) {
	t.Helper()
	path := filepath.Join(mountDir, filepath.FromSlash(rel))
	val, err := readXattrString(path, fuseplat.XattrOnDisk)
	require.NoError(t, err)
	assert.Equal(t, "0", val, "expected %s to have 0 bytes on disk", rel)
}

func platformAssertHydrated(t *testing.T, mountDir, rel string) {
	t.Helper()
	path := filepath.Join(mountDir, filepath.FromSlash(rel))
	val, err := readXattrString(path, fuseplat.XattrHydrated)
	require.NoError(t, err)
	assert.Equal(t, "true", val, "expected %s to be fully hydrated", rel)
}

func platformAssertUnmounted(t *testing.T, mountDir, stateDir string) {
	t.Helper()
	assert.False(t, platformIsMounted(mountDir, stateDir), "mountpoint still present in /proc/self/mountinfo")
	_, err := os.Lstat(mountDir)
	require.NoError(t, err, "lstat on unmounted mountpoint failed (possible ENOTCONN)")
	_, err = os.ReadDir(mountDir)
	require.NoError(t, err, "readdir on unmounted mountpoint failed")
	_, err = os.Stat(ctlSocketPath(stateDir))
	assert.ErrorIs(t, err, os.ErrNotExist, "ctl.sock was not cleaned up on shutdown")
}

func platformSafetyCleanup(mountDir string) {
	for _, name := range []string{"fusermount3", "fusermount"} {
		if bin, err := exec.LookPath(name); err == nil {
			_ = exec.Command(bin, "-uz", mountDir).Run()
			return
		}
	}
}
