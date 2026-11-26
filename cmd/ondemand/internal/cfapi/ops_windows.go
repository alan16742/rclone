//go:build windows && (amd64 || arm64)

package cfapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"time"
	"unsafe"

	"github.com/rclone/rclone/fs/hash"
	"github.com/rclone/rclone/lib/file"
	"golang.org/x/sys/windows"
)

const syncStampStreamSuffix = ":rclone.ondemand"

// NewPlatform returns the Windows CFAPI platform implementation.
func NewPlatform() LocalPlatform {
	return WindowsPlatform{}
}

// WindowsPlatform implements LocalPlatform using Windows Cloud Filter APIs.
type WindowsPlatform struct{}

// IsRegistered reports whether reg.Path is currently registered as this sync root.
func (WindowsPlatform) IsRegistered(reg Registration) (bool, error) {
	return nativeRegistrationExists(reg)
}

// EnsureRegistered idempotently registers the native sync root and optional Explorer entry.
func (WindowsPlatform) EnsureRegistered(ctx context.Context, reg Registration) error {
	if err := os.MkdirAll(reg.Path, 0o755); err != nil {
		return err
	}
	if err := registerNative(reg); err != nil {
		return err
	}
	if !reg.NoShell {
		if err := registerShell(ctx, reg); err != nil {
			return err
		}
	}
	return nil
}

// Unregister removes Explorer and native sync root registrations.
func (WindowsPlatform) Unregister(ctx context.Context, reg Registration) error {
	// Unregister the WinRT Shell entry before CfUnregisterSyncRoot so Windows tears down
	// the Explorer navigation pane CLSID instead of returning ERROR_NOT_FOUND.
	if !reg.NoShell {
		if reg.RootID != "" {
			if err := unregisterShell(ctx, reg); err != nil {
				return err
			}
		} else {
			if err := unregisterShellByFolder(ctx, reg.Path); err != nil {
				return err
			}
		}
		cleanOrphanedExplorerEntry(reg.Path, reg.RootID)
	}
	return unregisterNative(reg.Path)
}

// VolumeSerial returns the volume identifier hosting path.
func (WindowsPlatform) VolumeSerial(path string) (uint64, error) {
	return volumeSerial(path)
}

// Connect connects this process to the registered sync root to serve FETCH_DATA.
func (WindowsPlatform) Connect(ctx context.Context, rootPath string, onFetch FetchHandler) (io.Closer, error) {
	return connectProvider(ctx, rootPath, onFetch)
}

// Watch starts a recursive directory change watcher on rootPath.
func (WindowsPlatform) Watch(ctx context.Context, rootPath string) (<-chan WatchEvent, func() error, error) {
	return watchRoot(ctx, rootPath)
}

// Scan enumerates all entries under rootPath without triggering hydration.
func (WindowsPlatform) Scan(ctx context.Context, rootPath string) ([]Entry, error) {
	cleanRoot := filepath.Clean(rootPath)
	var entries []Entry
	err := filepath.WalkDir(cleanRoot, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if path == cleanRoot {
			return nil
		}
		rel, err := filepath.Rel(cleanRoot, path)
		if err != nil {
			return err
		}
		relSlash := filepath.ToSlash(rel)
		e, err := observePath(path, relSlash)
		if err != nil {
			// Skip non-cloud reparse points (symlinks/junctions) without descending.
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		entries = append(entries, e)
		return nil
	})
	return entries, err
}

// Stat inspects one entry under rootPath without triggering hydration.
func (WindowsPlatform) Stat(rootPath, relPath string) (Entry, error) {
	full, err := joinUnderRoot(rootPath, relPath)
	if err != nil {
		return Entry{}, err
	}
	return observePath(full, filepath.ToSlash(relPath))
}

// CreatePlaceholder creates a new synchronized placeholder file or directory.
func (w WindowsPlatform) CreatePlaceholder(rootPath, relPath string, isDir bool, size int64, modTime time.Time, identity string) (Entry, error) {
	entries, errs := w.CreatePlaceholders(rootPath, []PlaceholderSpec{{
		RelPath:  relPath,
		IsDir:    isDir,
		Size:     size,
		ModTime:  modTime,
		Identity: identity,
	}})
	if errs[0] != nil {
		return Entry{}, errs[0]
	}
	return entries[0], nil
}

// CreatePlaceholders creates multiple synchronized placeholders, batching entries per parent directory.
func (WindowsPlatform) CreatePlaceholders(rootPath string, specs []PlaceholderSpec) ([]Entry, []error) {
	const maxBatch = 1024
	entries := make([]Entry, len(specs))
	errs := make([]error, len(specs))
	if len(specs) == 0 {
		return entries, errs
	}

	type resolvedSpec struct {
		idx      int
		full     string
		relSlash string
		name     string
		spec     PlaceholderSpec
	}

	var parentOrder []string
	byParent := make(map[string][]resolvedSpec)
	for i, sp := range specs {
		full, err := joinUnderRoot(rootPath, sp.RelPath)
		if err != nil {
			errs[i] = err
			continue
		}
		parentDir := filepath.Dir(full)
		if _, exists := byParent[parentDir]; !exists {
			parentOrder = append(parentOrder, parentDir)
		}
		byParent[parentDir] = append(byParent[parentDir], resolvedSpec{
			idx:      i,
			full:     full,
			relSlash: filepath.ToSlash(sp.RelPath),
			name:     filepath.Base(full),
			spec:     sp,
		})
	}

	for _, parentDir := range parentOrder {
		items := byParent[parentDir]
		uncParent := file.UNCPath(parentDir)
		if err := os.MkdirAll(uncParent, 0o755); err != nil {
			for _, it := range items {
				errs[it.idx] = err
			}
			continue
		}
		parentPtr, err := windows.UTF16PtrFromString(uncParent)
		if err != nil {
			for _, it := range items {
				errs[it.idx] = err
			}
			continue
		}

		for start := 0; start < len(items); start += maxBatch {
			chunk := items[start:min(start+maxBatch, len(items))]
			infos := make([]CF_PLACEHOLDER_CREATE_INFO, 0, len(chunk))
			active := make([]resolvedSpec, 0, len(chunk))
			namePtrs := make([]*uint16, 0, len(chunk))
			idBufs := make([][]byte, 0, len(chunk))

			for _, it := range chunk {
				namePtr, nerr := windows.UTF16PtrFromString(it.name)
				if nerr != nil {
					errs[it.idx] = nerr
					continue
				}
				idBytes := []byte(it.spec.Identity)
				info := CF_PLACEHOLDER_CREATE_INFO{
					RelativeFileName: namePtr,
					FsMetadata: CF_FS_METADATA{
						BasicInfo: FILE_BASIC_INFO{FileAttributes: windows.FILE_ATTRIBUTE_NORMAL},
						FileSize:  it.spec.Size,
					},
					Flags: CF_PLACEHOLDER_CREATE_FLAG_MARK_IN_SYNC,
				}
				if len(idBytes) > 0 {
					info.FileIdentity = unsafe.Pointer(&idBytes[0])
					info.FileIdentityLength = uint32(len(idBytes))
				}
				if it.spec.IsDir {
					info.Flags |= CF_PLACEHOLDER_CREATE_FLAG_DISABLE_ON_DEMAND_POPULATION
					info.FsMetadata.BasicInfo.FileAttributes = windows.FILE_ATTRIBUTE_DIRECTORY
					info.FsMetadata.FileSize = 0
				}
				if !it.spec.ModTime.IsZero() {
					ft := windows.NsecToFiletime(it.spec.ModTime.UTC().UnixNano())
					t := int64(ft.HighDateTime)<<32 | int64(ft.LowDateTime)
					info.FsMetadata.BasicInfo.CreationTime = t
					info.FsMetadata.BasicInfo.LastAccessTime = t
					info.FsMetadata.BasicInfo.LastWriteTime = t
					info.FsMetadata.BasicInfo.ChangeTime = t
				}
				infos = append(infos, info)
				active = append(active, it)
				namePtrs = append(namePtrs, namePtr)
				idBufs = append(idBufs, idBytes)
			}
			if len(infos) == 0 {
				continue
			}

			var processed uint32
			// SUPERSEDE is omitted so concurrent local creators are not overwritten;
			// CF_CREATE_FLAG_NONE lets independent siblings succeed even if one fails.
			callErr := CfCreatePlaceholders(parentPtr, &infos[0], uint32(len(infos)), CF_CREATE_FLAG_NONE, &processed)
			runtime.KeepAlive(parentPtr)
			runtime.KeepAlive(namePtrs)
			runtime.KeepAlive(idBufs)
			runtime.KeepAlive(infos)

			anyItemErr := false
			for i := range infos {
				if itemErr := infos[i].Result.Err(); itemErr != nil {
					errs[active[i].idx] = fmt.Errorf("cfapi: CfCreatePlaceholders %s: %w", active[i].relSlash, wrapBusy(itemErr))
					anyItemErr = true
				}
			}
			if callErr != nil && !anyItemErr {
				for _, it := range active {
					errs[it.idx] = wrapBusy(callErr)
				}
				continue
			}
			for i, it := range active {
				if errs[it.idx] != nil {
					continue
				}
				if uint32(i) >= processed {
					errs[it.idx] = fmt.Errorf("cfapi: CfCreatePlaceholders did not process %s", it.relSlash)
					continue
				}
				obs, oerr := observePath(it.full, it.relSlash)
				if oerr != nil {
					errs[it.idx] = oerr
					continue
				}
				entries[it.idx] = obs
			}
		}
	}
	return entries, errs
}

// entryUnchanged reports whether actual still represents the same file content as expected.
// NTFS can bump a file's USN on benign non-content events (e.g. LastAccessTime, indexer, or antivirus scans),
// so when FileID, Size, 100ns ModTime, IsPlaceholder, and Modified all match, a USN advance is not treated as a concurrent edit.
func entryUnchanged(actual, expected Entry) bool {
	if actual.FileID != expected.FileID || actual.Size != expected.Size {
		return false
	}
	if expected.USN == 0 || actual.USN == expected.USN {
		return true
	}
	return !expected.ModTime.IsZero() &&
		actual.ModTime.Equal(expected.ModTime) &&
		actual.IsPlaceholder == expected.IsPlaceholder &&
		actual.Modified == expected.Modified
}

// SyncMetadataInSync updates a dehydrated placeholder's metadata and marks it in-sync without recalling data.
func (WindowsPlatform) SyncMetadataInSync(ctx context.Context, rootPath, relPath string, expected Entry, modTime time.Time, identity string) (Entry, error) {
	if err := ctx.Err(); err != nil {
		return Entry{}, err
	}
	full, err := joinUnderRoot(rootPath, relPath)
	if err != nil {
		return Entry{}, err
	}
	pf, err := openProtected(full, CF_OPEN_FILE_FLAG_EXCLUSIVE|CF_OPEN_FILE_FLAG_WRITE_ACCESS)
	if err != nil {
		return Entry{}, err
	}
	defer func() { _ = pf.Close() }()

	cur, err := observeHandle(pf.h, filepath.ToSlash(relPath))
	if err != nil {
		return Entry{}, err
	}
	if !entryUnchanged(cur, expected) {
		return Entry{}, fmt.Errorf("%w: sync metadata mismatch (usn %d->%d, size %d->%d)", ErrStale, expected.USN, cur.USN, expected.Size, cur.Size)
	}
	if !cur.IsPlaceholder || cur.IsDir || cur.Modified != 0 {
		return Entry{}, ErrDirty
	}

	data := CF_FS_METADATA{FileSize: cur.Size}
	if err := windows.GetFileInformationByHandleEx(pf.h, windows.FileBasicInfo, (*byte)(unsafe.Pointer(&data.BasicInfo)), uint32(unsafe.Sizeof(data.BasicInfo))); err != nil {
		return Entry{}, err
	}
	if !modTime.IsZero() {
		ft := windows.NsecToFiletime(modTime.UTC().UnixNano())
		data.BasicInfo.LastWriteTime = int64(ft.HighDateTime)<<32 | int64(ft.LowDateTime)
	}
	idBytes := []byte(identity)
	var idPtr unsafe.Pointer
	if len(idBytes) > 0 {
		idPtr = unsafe.Pointer(&idBytes[0])
	}
	flags := CF_UPDATE_FLAG_MARK_IN_SYNC | CF_UPDATE_FLAG_PASSTHROUGH_FS_METADATA
	err = CfUpdatePlaceholder(pf.h, &data, idPtr, uint32(len(idBytes)), nil, 0, flags, nil, nil)
	runtime.KeepAlive(idBytes)
	runtime.KeepAlive(data)
	if err != nil {
		return Entry{}, wrapBusy(err)
	}
	return observeHandle(pf.h, filepath.ToSlash(relPath))
}

// UpdatePlaceholder refreshes a clean placeholder's metadata and identity and dehydrates stale bytes.
func (WindowsPlatform) UpdatePlaceholder(ctx context.Context, rootPath, relPath string, expected Entry, size int64, modTime time.Time, identity string) (Entry, error) {
	full, err := joinUnderRoot(rootPath, relPath)
	if err != nil {
		return Entry{}, err
	}
	pf, err := openProtected(full, CF_OPEN_FILE_FLAG_EXCLUSIVE|CF_OPEN_FILE_FLAG_WRITE_ACCESS)
	if err != nil {
		return Entry{}, err
	}
	defer func() { _ = pf.Close() }()

	cur, err := observeHandle(pf.h, filepath.ToSlash(relPath))
	if err != nil {
		return Entry{}, err
	}
	if cur.FileID != expected.FileID || (expected.USN != 0 && cur.USN != expected.USN) {
		return Entry{}, fmt.Errorf("%w: update placeholder mismatch (usn %d->%d)", ErrStale, expected.USN, cur.USN)
	}
	if !cur.IsClean() {
		return Entry{}, ErrDirty
	}

	wasPinned := cur.Pin == PinPinned
	if wasPinned {
		if err := CfSetPinState(pf.h, CF_PIN_STATE_UNSPECIFIED, CF_SET_PIN_FLAG_NONE, nil); err != nil {
			return Entry{}, err
		}
	}

	data := CF_FS_METADATA{FileSize: size}
	if err := windows.GetFileInformationByHandleEx(pf.h, windows.FileBasicInfo, (*byte)(unsafe.Pointer(&data.BasicInfo)), uint32(unsafe.Sizeof(data.BasicInfo))); err != nil {
		return Entry{}, err
	}
	if !modTime.IsZero() {
		ft := windows.NsecToFiletime(modTime.UTC().UnixNano())
		data.BasicInfo.LastWriteTime = int64(ft.HighDateTime)<<32 | int64(ft.LowDateTime)
	}
	idBytes := []byte(identity)
	var idPtr unsafe.Pointer
	if len(idBytes) > 0 {
		idPtr = unsafe.Pointer(&idBytes[0])
	}
	flags := CF_UPDATE_FLAG_VERIFY_IN_SYNC |
		CF_UPDATE_FLAG_MARK_IN_SYNC |
		CF_UPDATE_FLAG_DEHYDRATE |
		CF_UPDATE_FLAG_PASSTHROUGH_FS_METADATA
	err = CfUpdatePlaceholder(pf.h, &data, idPtr, uint32(len(idBytes)), nil, 0, flags, nil, nil)
	runtime.KeepAlive(idBytes)
	runtime.KeepAlive(data)
	if err != nil {
		return Entry{}, wrapBusy(err)
	}
	if wasPinned {
		_ = CfSetPinState(pf.h, CF_PIN_STATE_PINNED, CF_SET_PIN_FLAG_NONE, nil)
	}
	return observeHandle(pf.h, filepath.ToSlash(relPath))
}

// SnapshotAndCheck copies a fully hydrated local file to dstFile under an exclusive oplock fence.
func (WindowsPlatform) SnapshotAndCheck(ctx context.Context, rootPath, relPath string, expected Entry, dstFile string) (Entry, error) {
	full, err := joinUnderRoot(rootPath, relPath)
	if err != nil {
		return Entry{}, err
	}
	// Exclusive oplock defers oplock breaks while reading.
	pf, err := openProtected(full, CF_OPEN_FILE_FLAG_EXCLUSIVE)
	if err != nil {
		return Entry{}, err
	}
	defer func() { _ = pf.Close() }()

	before, err := observeHandle(pf.h, filepath.ToSlash(relPath))
	if err != nil {
		return Entry{}, err
	}
	if !entryUnchanged(before, expected) {
		return Entry{}, fmt.Errorf("%w: snapshot before mismatch (usn %d->%d, size %d->%d, mtime %v->%v)", ErrStale, expected.USN, before.USN, expected.Size, before.Size, expected.ModTime, before.ModTime)
	}
	if !before.IsFullyHydrated() {
		return Entry{}, ErrPartialContent
	}

	// Best-effort: prevent reading the snapshot from updating LastAccessTime on close.
	keepAccess := windows.Filetime{LowDateTime: 0xffffffff, HighDateTime: 0xffffffff}
	_ = windows.SetFileTime(pf.h, nil, &keepAccess, nil)

	out, err := os.Create(dstFile)
	if err != nil {
		return Entry{}, err
	}
	buf := make([]byte, 256*1024)
	var copied int64
	for {
		n, rerr := pf.ReadContext(ctx, buf)
		if n > 0 {
			if _, werr := out.Write(buf[:n]); werr != nil {
				_ = out.Close()
				_ = os.Remove(dstFile)
				return Entry{}, werr
			}
			copied += int64(n)
		}
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			_ = out.Close()
			_ = os.Remove(dstFile)
			return Entry{}, rerr
		}
	}
	if err := out.Sync(); err != nil {
		_ = out.Close()
		_ = os.Remove(dstFile)
		return Entry{}, err
	}
	if err := out.Close(); err != nil {
		_ = os.Remove(dstFile)
		return Entry{}, err
	}

	after, err := observeHandle(pf.h, filepath.ToSlash(relPath))
	if err != nil {
		_ = os.Remove(dstFile)
		return Entry{}, err
	}
	if !entryUnchanged(after, before) || copied != before.Size {
		_ = os.Remove(dstFile)
		return Entry{}, fmt.Errorf("%w: snapshot after mismatch (usn %d->%d, size %d->%d, copied %d)", ErrStale, before.USN, after.USN, before.Size, after.Size, copied)
	}
	return after, nil
}

// HashLocal computes ht over a fully hydrated local file under an exclusive oplock fence
// without creating any temporary copy on disk.
func (WindowsPlatform) HashLocal(ctx context.Context, rootPath, relPath string, expected Entry, ht hash.Type) (string, error) {
	full, err := joinUnderRoot(rootPath, relPath)
	if err != nil {
		return "", err
	}
	pf, err := openProtected(full, CF_OPEN_FILE_FLAG_EXCLUSIVE)
	if err != nil {
		return "", err
	}
	defer func() { _ = pf.Close() }()

	before, err := observeHandle(pf.h, filepath.ToSlash(relPath))
	if err != nil {
		return "", err
	}
	if before.FileID != expected.FileID || (expected.USN != 0 && before.USN != expected.USN) || before.Size != expected.Size {
		return "", ErrStale
	}
	if !before.IsFullyHydrated() {
		return "", ErrPartialContent
	}

	hasher, err := hash.NewMultiHasherTypes(hash.NewHashSet(ht))
	if err != nil {
		return "", err
	}
	buf := make([]byte, 256*1024)
	var readBytes int64
	for {
		n, rerr := pf.ReadContext(ctx, buf)
		if n > 0 {
			if _, werr := hasher.Write(buf[:n]); werr != nil {
				return "", werr
			}
			readBytes += int64(n)
		}
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return "", rerr
		}
	}

	after, err := observeHandle(pf.h, filepath.ToSlash(relPath))
	if err != nil {
		return "", err
	}
	if after.FileID != before.FileID || after.USN != before.USN || after.Size != before.Size || readBytes != before.Size {
		return "", ErrStale
	}
	return hasher.Sums()[ht], nil
}

// ReadSyncStamp reads the NTFS Alternate Data Stream sync stamp attached to relPath, if present.
func (WindowsPlatform) ReadSyncStamp(rootPath, relPath string) (SyncStamp, bool, error) {
	full, err := joinUnderRoot(rootPath, relPath)
	if err != nil {
		return SyncStamp{}, false, err
	}
	p, err := windows.UTF16PtrFromString(file.UNCPath(full) + syncStampStreamSuffix)
	if err != nil {
		return SyncStamp{}, false, err
	}
	h, err := windows.CreateFile(
		p,
		windows.GENERIC_READ,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil,
		windows.OPEN_EXISTING,
		windows.FILE_FLAG_OPEN_REPARSE_POINT,
		0,
	)
	if errors.Is(err, windows.ERROR_FILE_NOT_FOUND) || errors.Is(err, windows.ERROR_PATH_NOT_FOUND) {
		return SyncStamp{}, false, nil
	}
	if err != nil {
		return SyncStamp{}, false, err
	}
	defer func() { _ = windows.CloseHandle(h) }()

	buf := make([]byte, 4096)
	var n uint32
	if err := windows.ReadFile(h, buf, &n, nil); err != nil {
		return SyncStamp{}, false, err
	}
	var stamp SyncStamp
	if err := json.Unmarshal(buf[:n], &stamp); err != nil {
		return SyncStamp{}, false, nil
	}
	return stamp, true, nil
}

// WriteSyncStamp writes the NTFS Alternate Data Stream sync stamp to relPath while preserving LastWriteTime.
// It verifies the base file still exists with the expected FileID so creating the ADS can never resurrect a deleted file as 0 bytes.
func (WindowsPlatform) WriteSyncStamp(rootPath, relPath string, stamp SyncStamp) error {
	full, err := joinUnderRoot(rootPath, relPath)
	if err != nil {
		return err
	}
	baseH, err := attributeHandle(full, windows.FILE_READ_ATTRIBUTES)
	if err != nil {
		return err
	}
	defer func() { _ = windows.CloseHandle(baseH) }()
	cur, err := observeHandle(baseH, filepath.ToSlash(relPath))
	if err != nil {
		return err
	}
	if stamp.FileID != "" && cur.FileID != stamp.FileID {
		return ErrStale
	}

	data, err := json.Marshal(stamp)
	if err != nil {
		return err
	}
	p, err := windows.UTF16PtrFromString(file.UNCPath(full) + syncStampStreamSuffix)
	if err != nil {
		return err
	}
	// Use OPEN_ALWAYS instead of CREATE_ALWAYS so overwriting an existing stream does not
	// truncate during CreateFile (which bumps LastWriteTime before SetFileTime can disable it).
	h, err := windows.CreateFile(
		p,
		windows.GENERIC_WRITE|windows.FILE_WRITE_ATTRIBUTES,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil,
		windows.OPEN_ALWAYS,
		windows.FILE_FLAG_OPEN_REPARSE_POINT,
		0,
	)
	if err != nil {
		return err
	}
	// Passing 0xFFFFFFFF tells NTFS not to alter LastWriteTime when updating this alternate stream.
	keepTime := windows.Filetime{LowDateTime: 0xffffffff, HighDateTime: 0xffffffff}
	if err := windows.SetFileTime(h, nil, nil, &keepTime); err != nil {
		_ = windows.CloseHandle(h)
		return err
	}
	var werr error
	for rem := data; len(rem) > 0; {
		var written uint32
		if werr = windows.WriteFile(h, rem, &written, nil); werr != nil {
			break
		}
		if written == 0 {
			werr = io.ErrShortWrite
			break
		}
		rem = rem[written:]
	}
	if werr == nil {
		werr = windows.SetEndOfFile(h)
	}
	cerr := windows.CloseHandle(h)
	if werr != nil {
		return werr
	}
	return cerr
}

// MarkInSync converts an ordinary file or directory, or marks a placeholder synchronized.
// Regular files use an exclusive oplock fence; directories use a shared backup-semantics handle
// so Explorer having the folder open does not block marking it in-sync.
func (WindowsPlatform) MarkInSync(ctx context.Context, rootPath, relPath string, expected Entry, identity string) (Entry, error) {
	if err := ctx.Err(); err != nil {
		return Entry{}, err
	}
	full, err := joinUnderRoot(rootPath, relPath)
	if err != nil {
		return Entry{}, err
	}
	if expected.IsDir {
		return markDirInSync(full, filepath.ToSlash(relPath), expected, identity)
	}
	pf, err := openProtected(full, CF_OPEN_FILE_FLAG_EXCLUSIVE|CF_OPEN_FILE_FLAG_WRITE_ACCESS)
	if err != nil {
		return Entry{}, err
	}
	defer func() { _ = pf.Close() }()

	before, err := observeHandle(pf.h, filepath.ToSlash(relPath))
	if err != nil {
		return Entry{}, err
	}
	if !entryUnchanged(before, expected) {
		return Entry{}, fmt.Errorf("%w: mark-in-sync before mismatch (usn %d->%d, size %d->%d, mtime %v->%v)", ErrStale, expected.USN, before.USN, expected.Size, before.Size, expected.ModTime, before.ModTime)
	}
	if !before.IsFullyHydrated() {
		return Entry{}, ErrPartialContent
	}

	idBytes := []byte(identity)
	var idPtr unsafe.Pointer
	if len(idBytes) > 0 {
		idPtr = unsafe.Pointer(&idBytes[0])
	}
	if !before.IsPlaceholder {
		// CF_CONVERT_FLAG_MARK_IN_SYNC retains all bytes on disk.
		err = CfConvertToPlaceholder(pf.h, idPtr, uint32(len(idBytes)), CF_CONVERT_FLAG_MARK_IN_SYNC, nil, nil)
		runtime.KeepAlive(idBytes)
	} else if before.Identity != identity || before.Modified != 0 {
		// Refresh FileSize, BasicInfo, and FileIdentity while clearing ModifiedDataSize and keeping hydrated data on disk.
		data := CF_FS_METADATA{FileSize: before.Size}
		if err = windows.GetFileInformationByHandleEx(pf.h, windows.FileBasicInfo, (*byte)(unsafe.Pointer(&data.BasicInfo)), uint32(unsafe.Sizeof(data.BasicInfo))); err == nil {
			flags := CF_UPDATE_FLAG_MARK_IN_SYNC | CF_UPDATE_FLAG_PASSTHROUGH_FS_METADATA
			err = CfUpdatePlaceholder(pf.h, &data, idPtr, uint32(len(idBytes)), nil, 0, flags, nil, nil)
			runtime.KeepAlive(idBytes)
			runtime.KeepAlive(data)
		}
	} else {
		// Protected handle fences against concurrent writes; non-zero USN condition is avoided per Windows probe findings.
		err = CfSetInSyncState(pf.h, CF_IN_SYNC_STATE_IN_SYNC, CF_SET_IN_SYNC_FLAG_NONE, nil)
	}
	if err != nil {
		return Entry{}, wrapBusy(err)
	}

	after, err := observeHandle(pf.h, filepath.ToSlash(relPath))
	if err != nil {
		return Entry{}, err
	}
	if after.FileID != before.FileID || after.Size != before.Size || !after.InSync {
		return Entry{}, fmt.Errorf("%w: mark-in-sync after mismatch (size %d->%d, inSync=%v, modified=%d)", ErrStale, before.Size, after.Size, after.InSync, after.Modified)
	}
	return after, nil
}

func markDirInSync(full, relPath string, expected Entry, identity string) (Entry, error) {
	// FILE_WRITE_DATA (0x2, equivalent to FILE_ADD_FILE on directories) satisfies CfConvertToPlaceholder;
	// FILE_WRITE_ATTRIBUTES satisfies CfSetInSyncState.
	h, err := attributeHandle(full, windows.FILE_READ_ATTRIBUTES|windows.FILE_WRITE_ATTRIBUTES|windows.FILE_WRITE_DATA)
	if err != nil {
		return Entry{}, err
	}
	defer func() { _ = windows.CloseHandle(h) }()

	before, err := observeHandle(h, relPath)
	if err != nil {
		return Entry{}, err
	}
	if !before.IsDir {
		return Entry{}, ErrStale
	}
	if expected.FileID != "" && before.FileID != expected.FileID {
		return Entry{}, ErrStale
	}

	idBytes := []byte(identity)
	var idPtr unsafe.Pointer
	if len(idBytes) > 0 {
		idPtr = unsafe.Pointer(&idBytes[0])
	}
	if !before.IsPlaceholder && relPath != "" {
		// Omitting ENABLE_ON_DEMAND_POPULATION keeps the directory fully populated.
		err = CfConvertToPlaceholder(h, idPtr, uint32(len(idBytes)), CF_CONVERT_FLAG_MARK_IN_SYNC, nil, nil)
		runtime.KeepAlive(idBytes)
	} else if before.IsPlaceholder && !before.InSync {
		err = CfSetInSyncState(h, CF_IN_SYNC_STATE_IN_SYNC, CF_SET_IN_SYNC_FLAG_NONE, nil)
	}
	if err != nil {
		return Entry{}, err
	}

	after, err := observeHandle(h, relPath)
	if err != nil {
		return Entry{}, err
	}
	if after.FileID != before.FileID || !after.IsDir {
		return Entry{}, ErrStale
	}
	return after, nil
}

// RemoveLocal removes a clean synchronized file or empty directory after verifying its identity.
func (WindowsPlatform) RemoveLocal(rootPath, relPath string, expected Entry) error {
	full, err := joinUnderRoot(rootPath, relPath)
	if err != nil {
		return err
	}
	cur, err := observePath(full, filepath.ToSlash(relPath))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if cur.FileID != expected.FileID || (expected.USN != 0 && cur.USN != expected.USN) {
		return ErrStale
	}
	if !cur.IsDir && cur.IsPlaceholder && !cur.IsClean() {
		return ErrDirty
	}
	// os.Remove is non-recursive, so non-empty directories are safely rejected by the OS.
	return wrapBusy(os.Remove(file.UNCPath(full)))
}

// RenameLocal moves or renames an entry under rootPath after verifying its FileID.
func (WindowsPlatform) RenameLocal(rootPath, oldRel, newRel string, expected Entry) error {
	oldFull, err := joinUnderRoot(rootPath, oldRel)
	if err != nil {
		return err
	}
	newFull, err := joinUnderRoot(rootPath, newRel)
	if err != nil {
		return err
	}
	cur, err := observePath(oldFull, filepath.ToSlash(oldRel))
	if err != nil {
		return err
	}
	if cur.FileID != expected.FileID {
		return ErrStale
	}
	if err := os.MkdirAll(file.UNCPath(filepath.Dir(newFull)), 0o755); err != nil {
		return err
	}
	return wrapBusy(os.Rename(file.UNCPath(oldFull), file.UNCPath(newFull)))
}

// Hydrate requests full local download of a placeholder file.
func (WindowsPlatform) Hydrate(ctx context.Context, rootPath, relPath string) error {
	full, err := joinUnderRoot(rootPath, relPath)
	if err != nil {
		return err
	}
	pf, err := openProtected(full, CF_OPEN_FILE_FLAG_EXCLUSIVE|CF_OPEN_FILE_FLAG_WRITE_ACCESS)
	if err != nil {
		return err
	}
	defer func() { _ = pf.Close() }()
	cur, err := observeHandle(pf.h, filepath.ToSlash(relPath))
	if err != nil {
		return err
	}
	if !cur.IsPlaceholder || cur.IsDir || cur.IsFullyHydrated() {
		return nil
	}
	ov := windows.Overlapped{HEvent: pf.event}
	err = CfHydratePlaceholder(pf.h, 0, cur.Size, CF_HYDRATE_FLAG_NONE, &ov)
	if errors.Is(err, windows.ERROR_IO_PENDING) {
		_, err = waitOverlapped(ctx, pf.h, &ov)
	}
	return err
}

// Dehydrate frees on-disk bytes of a clean synchronized placeholder file and clears transient unpin state.
func (WindowsPlatform) Dehydrate(ctx context.Context, rootPath, relPath string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	full, err := joinUnderRoot(rootPath, relPath)
	if err != nil {
		return err
	}
	pf, err := openProtected(full, CF_OPEN_FILE_FLAG_EXCLUSIVE|CF_OPEN_FILE_FLAG_WRITE_ACCESS)
	if err != nil {
		return err
	}
	defer func() { _ = pf.Close() }()
	cur, err := observeHandle(pf.h, filepath.ToSlash(relPath))
	if err != nil {
		return err
	}
	if !cur.IsPlaceholder || cur.IsDir {
		return nil
	}
	if !cur.IsClean() {
		return ErrDirty
	}
	if cur.OnDisk > 0 {
		// Windows refuses to dehydrate a pinned placeholder.
		if cur.Pin == PinPinned {
			if err := CfSetPinState(pf.h, CF_PIN_STATE_UNSPECIFIED, CF_SET_PIN_FLAG_NONE, nil); err != nil {
				return err
			}
		}
		ov := windows.Overlapped{HEvent: pf.event}
		err = CfDehydratePlaceholder(pf.h, 0, -1, CF_DEHYDRATE_FLAG_NONE, &ov)
		if errors.Is(err, windows.ERROR_IO_PENDING) {
			_, err = waitOverlapped(ctx, pf.h, &ov)
		}
		if err != nil {
			return wrapBusy(err)
		}
	}
	// Unpinning is a one-shot request to free space, not a lasting state; reset to unspecified
	// so reading the file again later does not immediately trigger another dehydration.
	if cur.Pin == PinUnpinned {
		if err := CfSetPinState(pf.h, CF_PIN_STATE_UNSPECIFIED, CF_SET_PIN_FLAG_NONE, nil); err != nil {
			return err
		}
	}
	if after, err := observeHandle(pf.h, filepath.ToSlash(relPath)); err == nil && after.IsPlaceholder && !after.InSync && after.Modified == 0 {
		return CfSetInSyncState(pf.h, CF_IN_SYNC_STATE_IN_SYNC, CF_SET_IN_SYNC_FLAG_NONE, nil)
	}
	return nil
}

// ApplyDirPin propagates pin recursively to entries under a directory placeholder
// and clears transient unpin state on the directory itself.
func (WindowsPlatform) ApplyDirPin(ctx context.Context, rootPath, relPath string, pin PinState) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	full, err := joinUnderRoot(rootPath, relPath)
	if err != nil {
		return err
	}
	h, err := attributeHandle(full, windows.FILE_READ_ATTRIBUTES|windows.FILE_WRITE_ATTRIBUTES)
	if err != nil {
		return err
	}
	defer func() { _ = windows.CloseHandle(h) }()

	cur, err := observeHandle(h, filepath.ToSlash(relPath))
	if err != nil {
		return err
	}
	if !cur.IsDir || !cur.IsPlaceholder {
		return nil
	}
	if err := CfSetPinState(h, CF_PIN_STATE(pin), CF_SET_PIN_FLAG_RECURSE, nil); err != nil {
		return err
	}
	if pin == PinUnpinned {
		if err := CfSetPinState(h, CF_PIN_STATE_UNSPECIFIED, CF_SET_PIN_FLAG_NONE, nil); err != nil {
			return err
		}
		// Clear transient unpin state on descendant directories without touching files,
		// so nested directories do not re-trigger recursive unpins on subsequent passes.
		_ = filepath.WalkDir(full, func(path string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil || !d.IsDir() || path == full {
				return nil
			}
			ch, cerr := attributeHandle(path, windows.FILE_READ_ATTRIBUTES|windows.FILE_WRITE_ATTRIBUTES)
			if cerr != nil {
				return nil
			}
			defer func() { _ = windows.CloseHandle(ch) }()
			_ = CfSetPinState(ch, CF_PIN_STATE_UNSPECIFIED, CF_SET_PIN_FLAG_NONE, nil)
			return nil
		})
	}
	return nil
}
