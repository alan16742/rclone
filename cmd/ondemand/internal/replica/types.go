// Package replica defines the platform-independent local replica abstraction
// shared between the ondemand sync engine and OS-specific backends (Windows CFAPI,
// Linux FUSE, and future macOS frontends).
package replica

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/rclone/rclone/fs/hash"
)

// Sentinel errors returned by local replica platform operations.
var (
	// ErrUnsupportedPlatform is returned when an operation is invoked on an unsupported OS or architecture.
	ErrUnsupportedPlatform = errors.New("replica: unsupported platform")
	// ErrRootMismatch is returned when a local path is already registered to a different root or provider.
	ErrRootMismatch = errors.New("replica: sync root identity mismatch")
	// ErrStale is returned when a file changed concurrently between observation and operation.
	ErrStale = errors.New("replica: local file changed concurrently")
	// ErrDirty is returned when an operation requires a clean synchronized file.
	ErrDirty = errors.New("replica: local file has unsynchronized changes")
	// ErrPartialContent is returned when a placeholder has missing byte ranges that cannot be uploaded.
	ErrPartialContent = errors.New("replica: file is not fully hydrated on disk")
	// ErrBusy is returned when another process or handle holds a conflicting lock on a local file.
	ErrBusy = errors.New("replica: local file is in use")
	// ErrRangeUnsupported is returned when the remote backend does not honor byte-range reads.
	ErrRangeUnsupported = errors.New("replica: remote backend does not honor byte-range reads")
)

// PinState describes the desired local hydration residency of an item.
type PinState uint32

const (
	// PinUnspecified lets the platform manage dehydration normally.
	PinUnspecified PinState = 0
	// PinPinned requests keeping the file's full content on disk.
	PinPinned PinState = 1
	// PinUnpinned requests freeing local content when synchronized.
	PinUnpinned PinState = 2
	// PinExcluded marks the item excluded from sync.
	PinExcluded PinState = 3
)

// Entry describes one observed local file, directory, or symlink without triggering hydration.
type Entry struct {
	RelPath       string
	IsDir         bool
	IsSymlink     bool
	LinkTarget    string
	FileID        string
	Size          int64
	ModTime       time.Time
	USN           int64
	LastWriteNS   int64
	IsPlaceholder bool
	InSync        bool
	Identity      string
	OnDisk        int64
	Modified      int64
	Pin           PinState
}

// IsClean reports whether the entry is an unmodified synchronized placeholder.
func (e Entry) IsClean() bool {
	return e.IsPlaceholder && e.InSync && e.Modified == 0
}

// IsFullyHydrated reports whether all bytes of a file are present on disk.
func (e Entry) IsFullyHydrated() bool {
	if e.IsDir || e.IsSymlink {
		return true
	}
	if !e.IsPlaceholder {
		return true
	}
	return e.OnDisk >= e.Size
}

// Registration configures durable sync root registration.
type Registration struct {
	Path        string
	RootID      string
	DisplayName string
	Version     string
	NoShell     bool
}

// FetchRequest represents one on-demand byte fetch callback from the local platform.
type FetchRequest struct {
	Identity       string
	FileID         string
	RelPath        string
	Size           int64
	Offset         int64
	Length         int64
	ReportProgress func(completed int64)
	Transfer       func(offset int64, data []byte) error
}

// FetchHandler serves on-demand file data for a connected sync root.
type FetchHandler func(ctx context.Context, req FetchRequest) error

// WatchEvent signals that local filesystem changes were observed under the sync root.
type WatchEvent struct {
	Paths    []string
	Overflow bool
}

// SyncStamp records the last synchronized remote revision on a local file
// so re-binding after unregister or ledger reset can verify identity in O(1) without hashing or downloading.
type SyncStamp struct {
	Remote    string `json:"remote"`
	RemoteRev string `json:"remote_rev"`
	FileID    string `json:"file_id"`
	Size      int64  `json:"size"`
	ModTimeNS int64  `json:"mtime_ns"`
}

// PlaceholderSpec describes one placeholder entry to create in a batch.
type PlaceholderSpec struct {
	RelPath    string
	IsDir      bool
	IsSymlink  bool
	LinkTarget string
	Size       int64
	ModTime    time.Time
	Identity   string
}

// Snapshot represents an immutable read-only upload source for a local file.
// Callers must invoke Release once the upload finishes or fails.
type Snapshot struct {
	Path    string
	Entry   Entry
	Release func()
}

// Change describes one recorded local mutation in a platform's USN change log.
type Change struct {
	USN     int64
	RelPath string
	OldPath string
	Deleted bool
}

// Platform abstracts OS-specific placeholder, mount, and sync root operations.
type Platform interface {
	// IsRegistered reports whether reg.Path is currently registered as this sync root.
	IsRegistered(reg Registration) (bool, error)
	// EnsureRegistered idempotently registers the sync root and verifies its identity.
	EnsureRegistered(ctx context.Context, reg Registration) error
	// Unregister removes the durable sync root registration without deleting remote data.
	Unregister(ctx context.Context, reg Registration) error
	// VolumeSerial returns the volume identifier hosting path.
	VolumeSerial(path string) (uint64, error)
	// Connect attaches the running process to a registered sync root to serve on-demand fetches.
	Connect(ctx context.Context, rootPath string, onFetch FetchHandler) (io.Closer, error)
	// Watch monitors local changes under rootPath until closed or ctx is canceled.
	Watch(ctx context.Context, rootPath string) (<-chan WatchEvent, func() error, error)
	// Scan enumerates all files and directories under rootPath without triggering hydration.
	Scan(ctx context.Context, rootPath string) ([]Entry, error)
	// Stat inspects one relative path under rootPath without triggering hydration.
	Stat(rootPath, relPath string) (Entry, error)
	// CreatePlaceholder creates a new synchronized cloud placeholder file or directory.
	CreatePlaceholder(rootPath, relPath string, isDir bool, size int64, modTime time.Time, identity string) (Entry, error)
	// CreatePlaceholders creates multiple synchronized cloud placeholders, batching entries per parent directory.
	CreatePlaceholders(rootPath string, specs []PlaceholderSpec) ([]Entry, []error)
	// UpdatePlaceholder refreshes a clean placeholder's metadata and identity and invalidates stale bytes.
	UpdatePlaceholder(ctx context.Context, rootPath, relPath string, expected Entry, size int64, modTime time.Time, identity string) (Entry, error)
	// SyncMetadataInSync updates a dehydrated placeholder's metadata and marks it in-sync without recalling data.
	SyncMetadataInSync(ctx context.Context, rootPath, relPath string, expected Entry, modTime time.Time, identity string) (Entry, error)
	// SnapshotAndCheck copies a local file to dstFile while fencing against concurrent edits.
	SnapshotAndCheck(ctx context.Context, rootPath, relPath string, expected Entry, dstFile string) (Entry, error)
	// HashLocal streams a fully hydrated local file into ht under a concurrency fence without copying to disk.
	HashLocal(ctx context.Context, rootPath, relPath string, expected Entry, ht hash.Type) (string, error)
	// ReadSyncStamp reads the persisted per-file SyncStamp if present.
	ReadSyncStamp(rootPath, relPath string) (SyncStamp, bool, error)
	// WriteSyncStamp persists a per-file SyncStamp without changing file modification time.
	WriteSyncStamp(rootPath, relPath string, stamp SyncStamp) error
	// MarkInSync converts or marks an uploaded file as synchronized under an identity/USN fence.
	MarkInSync(ctx context.Context, rootPath, relPath string, expected Entry, identity string) (Entry, error)
	// RemoveLocal removes a clean file or empty directory after verifying its identity.
	RemoveLocal(rootPath, relPath string, expected Entry) error
	// RenameLocal renames or moves a local item after verifying its identity.
	RenameLocal(rootPath, oldRel, newRel string, expected Entry) error
	// Hydrate requests full local download of a placeholder file.
	Hydrate(ctx context.Context, rootPath, relPath string) error
	// Dehydrate frees on-disk bytes of a clean synchronized placeholder file.
	Dehydrate(ctx context.Context, rootPath, relPath string) error
	// ApplyDirPin propagates pin recursively to entries under a directory placeholder
	// and clears transient unpin state on the directory itself.
	ApplyDirPin(ctx context.Context, rootPath, relPath string, pin PinState) error
}

// SnapshotProvider is an optional Platform extension that returns zero-copy CoW upload snapshots.
type SnapshotProvider interface {
	AcquireSnapshot(ctx context.Context, rootPath, relPath string, expected Entry, allowOpenWriters bool) (Snapshot, error)
}

// AtomicSyncStamper is an optional Platform extension that persists MarkInSync and SyncStamp in one transaction.
type AtomicSyncStamper interface {
	MarkInSyncWithStamp(ctx context.Context, rootPath, relPath string, expected Entry, identity string, stamp *SyncStamp) (Entry, error)
}

// ChangeLogProvider is an optional Platform extension backed by a durable USN change log.
type ChangeLogProvider interface {
	CurrentUSN(rootPath string) (int64, error)
	ChangesSince(rootPath string, sinceUSN int64, limit int) (changes []Change, nextUSN int64, overflow bool, err error)
}

// CaseFoldConfigurator is an optional Platform extension that applies combined local/remote case-folding rules.
type CaseFoldConfigurator interface {
	SetCaseInsensitive(rootPath string, fold bool) error
}

// PinController is an optional Platform extension for setting pin state programmatically (e.g. via ctl.sock).
type PinController interface {
	SetPinPath(ctx context.Context, rootPath, relPath string, pin PinState) error
}

// HydrateVerifyRegistrar is an optional Platform extension invoked when chunked hydration completes a full file.
type HydrateVerifyRegistrar interface {
	SetFullHydrateCallback(fn func(relPath, identity string))
}

// StaleRefreshRegistrar is an optional Platform extension invoked after an on-demand fetch
// fails with ErrStale so the engine can refresh stale placeholder metadata before retrying.
type StaleRefreshRegistrar interface {
	SetStaleRefreshCallback(fn func(ctx context.Context, relPath string) error)
}

// SymlinkPlaceholderUpdater is an optional Platform extension for updating symlink placeholder targets.
type SymlinkPlaceholderUpdater interface {
	UpdateSymlinkPlaceholder(ctx context.Context, rootPath, relPath string, expected Entry, target string, modTime time.Time, identity string) (Entry, error)
}

// CacheController is an optional Platform extension for inspecting and evicting hydrated cache bytes.
type CacheController interface {
	EvictCache(ctx context.Context, rootPath string) (freedFiles int, freedBytes int64, err error)
	OnDiskBytes(rootPath string) int64
}

// MountPreparer is an optional Platform extension that prepares a local mountpoint
// before startup or unregister (for example, detaching a stale FUSE mount after a crash).
type MountPreparer interface {
	PrepareMountPath(rootPath string) error
}

// StreamingScanner is an optional Platform extension that streams local entries without
// allocating a full slice of all tracked entries in memory.
type StreamingScanner interface {
	ForEachEntry(ctx context.Context, rootPath string, fn func(Entry) error) error
}

// ConnectionNotifier is an optional extension on the io.Closer returned by Platform.Connect
// whose Done channel closes when the underlying connection or mount terminates externally.
type ConnectionNotifier interface {
	Done() <-chan struct{}
}

// CancelOverlaps reports whether a cancel byte range overlaps a fetch job range.
// A negative cancelLength represents the remainder of the file from cancelOffset.
func CancelOverlaps(jobOffset, jobLength, cancelOffset, cancelLength int64) bool {
	if jobLength <= 0 {
		return false
	}
	jobEnd := jobOffset + jobLength
	if cancelLength < 0 {
		return cancelOffset < jobEnd
	}
	if cancelLength == 0 {
		return false
	}
	cancelEnd := cancelOffset + cancelLength
	return jobOffset < cancelEnd && cancelOffset < jobEnd
}
