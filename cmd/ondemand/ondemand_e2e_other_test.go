//go:build !linux && !windows

package ondemand

import (
	"os"
	"os/exec"
	"testing"
)

func requirePlatformE2E(t *testing.T) {
	t.Skip("ondemand E2E workflow is supported on Linux and Windows only")
}

func configurePlatformDaemon(_ *exec.Cmd) {}

func interruptPlatformDaemon(p *os.Process) error { return p.Signal(os.Interrupt) }

func platformIsMounted(_, _ string) bool { return false }

func platformAssertDehydrated(_ *testing.T, _, _ string) {}

func platformAssertHydrated(_ *testing.T, _, _ string) {}

func platformAssertUnmounted(_ *testing.T, _, _ string) {}

func platformSafetyCleanup(_ string) {}
