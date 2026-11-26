package replica

import (
	"crypto/sha256"
	"encoding/hex"
	"path"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/rclone/rclone/fs/config"
	"golang.org/x/text/unicode/norm"
)

// LinkSuffix is the standard rclone suffix used to store symlinks on remote backends.
const LinkSuffix = ".rclonelink"

// LocalCaseInsensitive reports whether the host OS filesystem is case-insensitive by default.
func LocalCaseInsensitive() bool {
	return runtime.GOOS == "windows" || runtime.GOOS == "darwin"
}

// NormalizeRelPath normalizes a sync-root-relative path to forward slashes without leading slash.
func NormalizeRelPath(p string) string {
	s := strings.ReplaceAll(p, `\`, "/")
	s = path.Clean("/" + s)
	s = strings.TrimPrefix(s, "/")
	if s == "." {
		return ""
	}
	return s
}

// NameKey returns the canonical lookup key for a single directory entry name.
// It applies Unicode NFC normalization and optional case folding.
func NameKey(name string, foldCase bool) string {
	n := norm.NFC.String(name)
	if foldCase {
		return strings.ToLower(n)
	}
	return n
}

// PathKey returns the canonical lookup key for relPath using the host OS default case rule.
func PathKey(relPath string) string {
	return PathKeyWithFold(relPath, LocalCaseInsensitive())
}

// PathKeyWithFold returns the canonical lookup key for relPath with Unicode NFC normalization
// and explicit case-folding control (the union of local and remote case-insensitivity).
func PathKeyWithFold(relPath string, foldCase bool) string {
	n := norm.NFC.String(NormalizeRelPath(relPath))
	if foldCase {
		return strings.ToLower(n)
	}
	return n
}

// CanonicalLocalPath returns the cleaned absolute path for localPath, resolving symlinks
// and Windows short names when the path already exists on disk.
func CanonicalLocalPath(localPath string) (string, error) {
	abs, err := filepath.Abs(localPath)
	if err != nil {
		return "", err
	}
	clean := filepath.Clean(abs)
	if resolved, err := filepath.EvalSymlinks(clean); err == nil {
		return filepath.Clean(resolved), nil
	}
	return clean, nil
}

// DefaultStateDir computes a deterministic per-root state directory inside rclone's cache dir.
// Path hashing respects host OS case sensitivity so /data/A and /data/a do not collide on Linux.
func DefaultStateDir(localPath string) (string, error) {
	clean, err := CanonicalLocalPath(localPath)
	if err != nil {
		return "", err
	}
	hashInput := clean
	if LocalCaseInsensitive() {
		hashInput = strings.ToLower(clean)
	}
	sum := sha256.Sum256([]byte(hashInput))
	base := filepath.Base(clean)
	base = strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_':
			return r
		default:
			return '_'
		}
	}, base)
	if base == "" {
		base = "root"
	}
	name := base + "-" + hex.EncodeToString(sum[:6])
	return filepath.Join(config.GetCacheDir(), "ondemand", name), nil
}
