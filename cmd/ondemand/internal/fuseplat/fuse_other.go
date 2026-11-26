//go:build !linux

package fuseplat

import (
	"context"

	"github.com/rclone/rclone/cmd/ondemand/internal/replica"
)

func volumeSerial(_ string) (uint64, error) {
	return 0, replica.ErrUnsupportedPlatform
}

func mountFUSE(_ context.Context, _ string, _ *Platform, _ *LocalStore) (func() error, error) {
	return nil, replica.ErrUnsupportedPlatform
}

// DehydrateLive is unsupported on non-Linux platforms.
func DehydrateLive(_ string) (bool, error) {
	return false, nil
}
