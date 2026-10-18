package baidudrive_test

import (
	"testing"

	"github.com/rclone/rclone/backend/baidudrive"
	"github.com/rclone/rclone/fstest/fstests"
)

// TestIntegration runs the standard backend tests against a configured remote.
func TestIntegration(t *testing.T) {
	fstests.Run(t, &fstests.Opt{
		RemoteName: "TestBaiduDrive:",
		NilObject:  (*baidudrive.Object)(nil),
	})
}
