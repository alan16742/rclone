package ondemand

import (
	"testing"
	"time"

	"github.com/rclone/rclone/cmd/ondemand/internal/engine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFormatActiveTransferAndLiveProgressLines(t *testing.T) {
	line := formatActiveTransfer(engine.ActiveTransfer{
		Operation:   "hydrate",
		RelPath:     "videos/demo.mkv",
		Bytes:       50 << 20,
		Size:        500 << 20,
		BytesPerSec: 25 << 20,
	})
	assert.Contains(t, line, "[hydrate]")
	assert.Contains(t, line, "videos/demo.mkv")
	assert.Contains(t, line, "10.0%")
	assert.Contains(t, line, "50Mi / 500Mi")
	assert.Contains(t, line, "25Mi/s")

	// Zero-size entries (e.g. mkdir) omit percentage and speed.
	dirLine := formatActiveTransfer(engine.ActiveTransfer{
		Operation: "upload",
		RelPath:   "docs",
	})
	assert.Equal(t, "[upload ] docs", dirLine)

	// Live progress block switches idle -> active when background hydrations are running and caps lines.
	snap := engine.StatusSnapshot{
		Phase:        "idle",
		TrackedFiles: 42,
		TrackedDirs:  5,
		PendingCount: 2,
		LastSync:     time.Date(2026, 11, 29, 15, 0, 0, 0, time.UTC),
		Active: []engine.ActiveTransfer{
			{Operation: "hydrate", RelPath: "a.bin", Bytes: 10, Size: 100},
			{Operation: "upload", RelPath: "b.bin", Bytes: 50, Size: 100},
			{Operation: "upload", RelPath: "c.bin", Bytes: 100, Size: 100},
		},
	}
	lines := formatLiveProgressLines(snap, 2)
	require.Len(t, lines, 4)
	assert.Contains(t, lines[0], "ondemand: active (3 active, 2 pending)")
	assert.Contains(t, lines[0], "42 files, 5 dirs")
	assert.Contains(t, lines[1], "10.0%")
	assert.Contains(t, lines[2], "50.0%")
	assert.Contains(t, lines[3], "... and 1 more active")

	statusLines := formatStatusLines(snap)
	assert.NotEmpty(t, statusLines)
	assert.Contains(t, statusLines, "Active (3):")
}
