// Package engine implements a minimal, maintainable on-demand bidirectional sync engine.
package engine

import (
	"github.com/rclone/rclone/cmd/ondemand/internal/replica"
)

// NormalizeRelPath normalizes a sync-root-relative path to forward slashes without leading slash.
func NormalizeRelPath(p string) string {
	return replica.NormalizeRelPath(p)
}

// PathKey returns the canonical lookup key for a relative path using host OS case rules.
func PathKey(relPath string) string {
	return replica.PathKey(relPath)
}

// PathKeyWithFold returns the canonical lookup key for relPath with Unicode NFC normalization
// and explicit case-folding control (the union of local and remote case-insensitivity).
func PathKeyWithFold(relPath string, foldCase bool) string {
	return replica.PathKeyWithFold(relPath, foldCase)
}

// CanonicalLocalPath returns the cleaned absolute path for localPath, resolving symlinks
// and Windows short names when the path already exists on disk.
func CanonicalLocalPath(localPath string) (string, error) {
	return replica.CanonicalLocalPath(localPath)
}

// DefaultStateDir computes a deterministic per-root state directory inside rclone's cache dir.
func DefaultStateDir(localPath string) (string, error) {
	return replica.DefaultStateDir(localPath)
}

// PlaceholderIdentity formats the placeholder identity bound to rootID and itemID.
func PlaceholderIdentity(rootID, itemID string) string {
	return "rclone:1:" + rootID + ":" + itemID
}
