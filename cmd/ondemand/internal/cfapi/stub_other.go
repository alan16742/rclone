//go:build !(windows && (amd64 || arm64))

package cfapi

import (
	"context"
	"io"
	"time"

	"github.com/rclone/rclone/fs/hash"
)

// NewPlatform returns the platform implementation for the current OS.
func NewPlatform() LocalPlatform {
	return unsupportedPlatform{}
}

// PrepareProcess is a no-op on non-Windows platforms.
func PrepareProcess() error {
	return ErrUnsupportedPlatform
}

type unsupportedPlatform struct{}

func (unsupportedPlatform) IsRegistered(Registration) (bool, error) {
	return false, ErrUnsupportedPlatform
}
func (unsupportedPlatform) EnsureRegistered(context.Context, Registration) error {
	return ErrUnsupportedPlatform
}
func (unsupportedPlatform) Unregister(context.Context, Registration) error {
	return ErrUnsupportedPlatform
}
func (unsupportedPlatform) VolumeSerial(string) (uint64, error) {
	return 0, ErrUnsupportedPlatform
}
func (unsupportedPlatform) Connect(context.Context, string, FetchHandler) (io.Closer, error) {
	return nil, ErrUnsupportedPlatform
}
func (unsupportedPlatform) Watch(context.Context, string) (<-chan WatchEvent, func() error, error) {
	return nil, nil, ErrUnsupportedPlatform
}
func (unsupportedPlatform) Scan(context.Context, string) ([]Entry, error) {
	return nil, ErrUnsupportedPlatform
}
func (unsupportedPlatform) Stat(string, string) (Entry, error) {
	return Entry{}, ErrUnsupportedPlatform
}
func (unsupportedPlatform) CreatePlaceholder(string, string, bool, int64, time.Time, string) (Entry, error) {
	return Entry{}, ErrUnsupportedPlatform
}
func (unsupportedPlatform) CreatePlaceholders(_ string, specs []PlaceholderSpec) ([]Entry, []error) {
	entries := make([]Entry, len(specs))
	errs := make([]error, len(specs))
	for i := range errs {
		errs[i] = ErrUnsupportedPlatform
	}
	return entries, errs
}
func (unsupportedPlatform) UpdatePlaceholder(context.Context, string, string, Entry, int64, time.Time, string) (Entry, error) {
	return Entry{}, ErrUnsupportedPlatform
}
func (unsupportedPlatform) SyncMetadataInSync(context.Context, string, string, Entry, time.Time, string) (Entry, error) {
	return Entry{}, ErrUnsupportedPlatform
}
func (unsupportedPlatform) SnapshotAndCheck(context.Context, string, string, Entry, string) (Entry, error) {
	return Entry{}, ErrUnsupportedPlatform
}
func (unsupportedPlatform) HashLocal(context.Context, string, string, Entry, hash.Type) (string, error) {
	return "", ErrUnsupportedPlatform
}
func (unsupportedPlatform) ReadSyncStamp(string, string) (SyncStamp, bool, error) {
	return SyncStamp{}, false, ErrUnsupportedPlatform
}
func (unsupportedPlatform) WriteSyncStamp(string, string, SyncStamp) error {
	return ErrUnsupportedPlatform
}
func (unsupportedPlatform) MarkInSync(context.Context, string, string, Entry, string) (Entry, error) {
	return Entry{}, ErrUnsupportedPlatform
}
func (unsupportedPlatform) RemoveLocal(string, string, Entry) error {
	return ErrUnsupportedPlatform
}
func (unsupportedPlatform) RenameLocal(string, string, string, Entry) error {
	return ErrUnsupportedPlatform
}
func (unsupportedPlatform) Hydrate(context.Context, string, string) error {
	return ErrUnsupportedPlatform
}
func (unsupportedPlatform) Dehydrate(context.Context, string, string) error {
	return ErrUnsupportedPlatform
}
func (unsupportedPlatform) ApplyDirPin(context.Context, string, string, PinState) error {
	return ErrUnsupportedPlatform
}
