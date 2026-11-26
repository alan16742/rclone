//go:build !linux

package fuseplat

import (
	"context"

	"github.com/rclone/rclone/cmd/ondemand/internal/replica"
)

func volumeSerial(_ string) (uint64, error) {
	return 0, replica.ErrUnsupportedPlatform
}

func mountFUSE(_ context.Context, _ string, _ *Platform, _ *LocalStore) (func() error, <-chan struct{}, error) {
	return nil, nil, replica.ErrUnsupportedPlatform
}

func cleanupStaleMount(_ string) error {
	return nil
}

// DehydrateLive is unsupported on non-Linux platforms.
func DehydrateLive(_ string) (bool, error) {
	return false, nil
}
