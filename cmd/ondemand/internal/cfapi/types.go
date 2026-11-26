// Package cfapi provides the Windows Cloud Filter API (CFAPI) implementation of
// replica.Platform for the ondemand sync engine.
package cfapi

import (
	"github.com/rclone/rclone/cmd/ondemand/internal/replica"
)

// Sentinel errors re-exported from replica for Windows CFAPI code.
var (
	ErrUnsupportedPlatform = replica.ErrUnsupportedPlatform
	ErrRootMismatch        = replica.ErrRootMismatch
	ErrStale               = replica.ErrStale
	ErrDirty               = replica.ErrDirty
	ErrPartialContent      = replica.ErrPartialContent
	ErrBusy                = replica.ErrBusy
)

// Type aliases re-exported from replica so Windows CFAPI implementations share
// the platform-independent types directly without wrapper conversions.
type (
	PinState        = replica.PinState
	Entry           = replica.Entry
	Registration    = replica.Registration
	FetchRequest    = replica.FetchRequest
	FetchHandler    = replica.FetchHandler
	WatchEvent      = replica.WatchEvent
	SyncStamp       = replica.SyncStamp
	PlaceholderSpec = replica.PlaceholderSpec
	LocalPlatform   = replica.Platform
)

// PinState constants re-exported from replica.
const (
	PinUnspecified = replica.PinUnspecified
	PinPinned      = replica.PinPinned
	PinUnpinned    = replica.PinUnpinned
	PinExcluded    = replica.PinExcluded
)

// CancelOverlaps reports whether a CFAPI CANCEL_FETCH_DATA byte range overlaps a fetch job range.
func CancelOverlaps(jobOffset, jobLength, cancelOffset, cancelLength int64) bool {
	return replica.CancelOverlaps(jobOffset, jobLength, cancelOffset, cancelLength)
}
