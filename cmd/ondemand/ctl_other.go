//go:build !unix

package ondemand

import "github.com/rclone/rclone/cmd/ondemand/internal/engine"

func startCtlServer(_ *engine.Engine) func() {
	return func() {}
}

func tryCtlStatus(_ string) (engine.StatusSnapshot, bool, error) {
	return engine.StatusSnapshot{}, false, nil
}

func tryCtlFree(_, _ string) (bool, int, int, error) {
	return false, 0, 0, nil
}

func tryCtlHydrate(_, _ string) (bool, error) {
	return false, nil
}

func tryCtlPin(_, _, _ string) (bool, error) {
	return false, nil
}
