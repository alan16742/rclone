//go:build !linux

package ondemand

import (
	"github.com/rclone/rclone/cmd/ondemand/internal/cfapi"
	"github.com/rclone/rclone/cmd/ondemand/internal/fuseplat"
	"github.com/rclone/rclone/cmd/ondemand/internal/replica"
)

func preparePlatformProcess() error {
	return cfapi.PrepareProcess()
}

func defaultUID() uint32 {
	return ^uint32(0)
}

func defaultGID() uint32 {
	return ^uint32(0)
}

func newPlatform(_ fuseplat.Options) (replica.Platform, func() error) {
	return cfapi.NewPlatform(), func() error { return nil }
}

func tryLiveFree(_, _ string) (bool, int, int, error) {
	return false, 0, 0, nil
}
