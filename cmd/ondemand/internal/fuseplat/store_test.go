package fuseplat

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/rclone/rclone/cmd/ondemand/internal/cfapi"
	"github.com/rclone/rclone/cmd/ondemand/internal/replica"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLocalStorePersistenceAndOperations(t *testing.T) {
	stateDir := t.TempDir()
	store, err := OpenLocalStore(stateDir, "root-1", "/mnt/test")
	require.NoError(t, err)
	assert.Equal(t, "root-1", store.Meta().RootID)

	// Create placeholder dir + file in batch.
	mod := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	entries, errs := store.CreatePlaceholders([]cfapi.PlaceholderSpec{
		{RelPath: "docs", IsDir: true, ModTime: mod, Identity: "id-dir"},
		{RelPath: "docs/a.txt", IsDir: false, Size: 100, ModTime: mod, Identity: "id-a"},
	})
	require.NoError(t, errs[0])
	require.NoError(t, errs[1])
	assert.True(t, entries[1].IsClean())
	assert.Equal(t, int64(0), entries[1].OnDisk)

	// Record partial hydration range, verify status and persistence across reopen.
	it, ok := store.GetByPath("docs/a.txt")
	require.True(t, ok)
	assert.Equal(t, "placeholder", it.StatusString())

	f, err := store.EnsureBackingFile(it.FileID, it.Size)
	require.NoError(t, err)
	_, err = f.WriteAt([]byte("0123456789"), 0)
	require.NoError(t, err)
	require.NoError(t, f.Close())

	it, becameFull, err := store.RecordHydratedRange(it.Ino, it.USN, 0, 10)
	require.NoError(t, err)
	assert.False(t, becameFull)
	assert.Equal(t, "partial", it.StatusString())
	assert.Equal(t, int64(10), it.Entry().OnDisk)

	// Dehydrate cleans up ranges and backing file.
	require.NoError(t, store.Dehydrate("docs/a.txt"))
	_, statErr := os.Stat(store.DataPath(it.FileID))
	assert.ErrorIs(t, statErr, os.ErrNotExist)
	it, _ = store.GetByPath("docs/a.txt")
	assert.Equal(t, "placeholder", it.StatusString())

	// Create a local dirty file, rename directory, close and reopen to verify durability.
	dirItem, _ := store.GetByPath("docs")
	localFile, err := store.CreateLocal(dirItem.Ino, "offline.txt", false, 0o644)
	require.NoError(t, err)
	assert.Equal(t, "dirty", localFile.StatusString())
	require.ErrorIs(t, store.Dehydrate("docs/offline.txt"), cfapi.ErrDirty)

	_, _, err = store.RenameFromFUSE(rootIno, "docs", rootIno, "renamed", 0)
	require.NoError(t, err)

	require.NoError(t, store.Close())

	// Root metadata inspection works when store is closed.
	meta, found, err := InspectRootMeta(stateDir)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, "root-1", meta.RootID)

	// Reopen and verify everything survived.
	store2, err := OpenLocalStore(stateDir, "root-1", "/mnt/test")
	require.NoError(t, err)
	defer func() { _ = store2.Close() }()

	_, ok = store2.GetByPath("docs/offline.txt")
	assert.False(t, ok)
	reloaded, ok := store2.GetByPath("renamed/offline.txt")
	require.True(t, ok)
	assert.Equal(t, localFile.FileID, reloaded.FileID)
	assert.Equal(t, "dirty", reloaded.StatusString())

	// Root mismatch must fail cleanly.
	require.NoError(t, store2.Close())
	_, err = OpenLocalStore(stateDir, "wrong-root", "/mnt/test")
	require.ErrorIs(t, err, cfapi.ErrRootMismatch)
}

func TestLocalStoreOpenUnlinkedRenameFlagsAndGuards(t *testing.T) {
	store, err := OpenLocalStore(t.TempDir(), "root-guard", "/mnt/test")
	require.NoError(t, err)
	defer func() { _ = store.Close() }()

	a, err := store.CreateLocal(rootIno, "a.txt", false, 0o644)
	require.NoError(t, err)
	b, err := store.CreateLocal(rootIno, "b.txt", false, 0o644)
	require.NoError(t, err)

	// RENAME_NOREPLACE must fail with ErrExist when destination exists.
	_, _, err = store.RenameFromFUSE(rootIno, "a.txt", rootIno, "b.txt", renameNoReplace)
	require.ErrorIs(t, err, os.ErrExist)

	// RENAME_EXCHANGE and RENAME_WHITEOUT must fail with errInvalid.
	_, _, err = store.RenameFromFUSE(rootIno, "a.txt", rootIno, "b.txt", renameExchange)
	require.ErrorIs(t, err, errInvalid)
	_, _, err = store.RenameFromFUSE(rootIno, "a.txt", rootIno, "b.txt", renameWhiteout)
	require.ErrorIs(t, err, errInvalid)

	// Open-unlinked: item remains accessible via GetByIno and MarkWritten until last handle closes.
	store.OpenHandle(a.Ino, true)
	f, err := store.EnsureBackingFile(a.FileID, 5)
	require.NoError(t, err)
	_, err = f.WriteAt([]byte("hello"), 0)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	_, err = store.MarkWritten(a.Ino, 5, time.Now().UTC())
	require.NoError(t, err)

	_, err = store.UnlinkLocal(rootIno, "a.txt", false)
	require.NoError(t, err)

	_, okPath := store.GetByPath("a.txt")
	assert.False(t, okPath)
	stillOpen, okIno := store.GetByIno(a.Ino)
	require.True(t, okIno)
	assert.Equal(t, int64(5), stillOpen.Size)
	_, err = store.MarkWritten(a.Ino, 10, time.Now().UTC())
	require.NoError(t, err)
	_, statErr := os.Stat(store.DataPath(a.FileID))
	require.NoError(t, statErr)

	// Closing the last handle deletes the unlinked item and backing file.
	store.CloseHandle(a.Ino, true)
	_, okIno = store.GetByIno(a.Ino)
	assert.False(t, okIno)
	_, statErr = os.Stat(store.DataPath(a.FileID))
	assert.ErrorIs(t, statErr, os.ErrNotExist)

	// Mark b.txt clean, verify Dehydrate rejects open read-only handles and RemoveLocal rejects active hydrators.
	_, err = store.MarkInSyncWithStamp("b.txt", b.Entry(), "id-b", &cfapi.SyncStamp{Remote: "r:", RemoteRev: "rev1"})
	require.NoError(t, err)
	bClean, _ := store.GetByPath("b.txt")

	store.OpenHandle(bClean.Ino, false)
	require.ErrorIs(t, store.Dehydrate("b.txt"), cfapi.ErrBusy)
	store.CloseHandle(bClean.Ino, false)

	store.BeginHydrate(bClean.Ino)
	require.ErrorIs(t, store.RemoveLocal("b.txt", bClean.Entry()), cfapi.ErrBusy)
	store.EndHydrate(bClean.Ino)
	require.NoError(t, store.RemoveLocal("b.txt", bClean.Entry()))
}

func TestLocalStoreCoWSnapshotLRUCaseInsensitiveAndUSN(t *testing.T) {
	store, err := OpenLocalStore(t.TempDir(), "root-cow", "/mnt/test")
	require.NoError(t, err)
	defer func() { _ = store.Close() }()

	// 1. CoW zero-copy snapshot isolates concurrent edits.
	it, err := store.CreateLocal(rootIno, "doc.bin", false, 0o644)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(store.DataPath(it.FileID), []byte("version-1"), 0o600))
	it, err = store.MarkWritten(it.Ino, 9, time.Now().UTC())
	require.NoError(t, err)

	snap, err := store.AcquireSnapshot("doc.bin", it.Entry(), false)
	require.NoError(t, err)
	oldPath := snap.Path

	// Concurrent write forks to a new backing FileID without mutating snap.Path.
	lk := store.FileLock(it.Ino)
	lk.Lock()
	newFileID, forked, err := store.PrepareWriteBackingLocked(it.Ino, false)
	require.NoError(t, err)
	require.True(t, forked)
	assert.NotEqual(t, it.FileID, newFileID)
	require.NoError(t, os.WriteFile(store.DataPath(newFileID), []byte("version-2-longer"), 0o600))
	_, err = store.MarkWritten(it.Ino, 16, time.Now().UTC())
	lk.Unlock()
	require.NoError(t, err)

	snapBytes, err := os.ReadFile(snap.Path)
	require.NoError(t, err)
	assert.Equal(t, "version-1", string(snapBytes))

	// Old snapshot cannot mark the newer file in-sync.
	_, err = store.MarkInSyncWithStamp("doc.bin", snap.Entry, "id-doc", nil)
	require.ErrorIs(t, err, cfapi.ErrStale)

	// Releasing old snapshot removes the orphaned sealed backing file.
	snap.Release()
	_, statErr := os.Stat(oldPath)
	assert.ErrorIs(t, statErr, os.ErrNotExist)

	// 2. LRU eviction frees oldest clean idle files and protects pinned, open, and dirty files.
	mod := time.Now().UTC()
	_, errs := store.CreatePlaceholders([]cfapi.PlaceholderSpec{
		{RelPath: "old.bin", Size: 100, ModTime: mod, Identity: "id-old"},
		{RelPath: "new.bin", Size: 100, ModTime: mod, Identity: "id-new"},
		{RelPath: "pinned.bin", Size: 100, ModTime: mod, Identity: "id-pin"},
		{RelPath: "open.bin", Size: 100, ModTime: mod, Identity: "id-open"},
	})
	for _, e := range errs {
		require.NoError(t, e)
	}
	hydrateDummy := func(name string, accessOffset time.Duration) Item {
		x, _ := store.GetByPath(name)
		require.NoError(t, os.WriteFile(store.DataPath(x.FileID), make([]byte, 100), 0o600))
		x, _, err := store.RecordHydratedRange(x.Ino, x.USN, 0, 100)
		require.NoError(t, err)
		store.mu.Lock()
		if cur, ok := store.getItemForWriteLocked(x.Ino); ok {
			cur.LastAccessNS = time.Now().Add(accessOffset).UnixNano()
			store.dirtyItems[x.Ino] = struct{}{}
		}
		store.mu.Unlock()
		return x
	}
	hydrateDummy("old.bin", -10*time.Minute)
	hydrateDummy("new.bin", -1*time.Minute)
	pinIt := hydrateDummy("pinned.bin", -20*time.Minute)
	openIt := hydrateDummy("open.bin", -30*time.Minute)

	_, err = store.SetPin(pinIt.Ino, cfapi.PinPinned)
	require.NoError(t, err)
	store.OpenHandle(openIt.Ino, false)
	defer store.CloseHandle(openIt.Ino, false)

	assert.Equal(t, int64(400), store.OnDiskBytes())
	freedFiles, freedBytes := store.EvictLRU(300, 0, false)
	assert.Equal(t, 1, freedFiles)
	assert.Equal(t, int64(100), freedBytes)

	oldAfter, _ := store.GetByPath("old.bin")
	newAfter, _ := store.GetByPath("new.bin")
	pinAfter, _ := store.GetByPath("pinned.bin")
	openAfter, _ := store.GetByPath("open.bin")
	assert.Equal(t, int64(0), oldAfter.Entry().OnDisk, "oldest idle clean file should be evicted")
	assert.Equal(t, int64(100), newAfter.Entry().OnDisk)
	assert.Equal(t, int64(100), pinAfter.Entry().OnDisk, "pinned file must not be evicted")
	assert.Equal(t, int64(100), openAfter.Entry().OnDisk, "open file must not be evicted")

	// 3. Case-insensitive mode rejects collisions and allows case-only renames.
	require.NoError(t, store.SetCaseInsensitive(true))
	_, err = store.CreateLocal(rootIno, "OLD.BIN", false, 0o644)
	require.ErrorIs(t, err, os.ErrExist)
	_, _, err = store.RenameFromFUSE(rootIno, "old.bin", rootIno, "Old.Bin", 0)
	require.NoError(t, err)
	renamed, ok := store.GetByPath("old.bin")
	require.True(t, ok)
	assert.Equal(t, "Old.Bin", renamed.Name)

	// 4. USN change log tracks local mutations.
	changes, nextUSN, overflow, err := store.ChangesSince(0, 1000)
	require.NoError(t, err)
	assert.False(t, overflow)
	assert.Greater(t, nextUSN, int64(0))
	assert.NotEmpty(t, changes)
}

func TestLocalStoreEvictMaxAgeAndLastAccessPersistence(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	store, err := OpenLocalStore(stateDir, "root-age", "/mnt/age")
	require.NoError(t, err)

	mod := time.Now().UTC()
	_, errs := store.CreatePlaceholders([]cfapi.PlaceholderSpec{
		{RelPath: "stale.bin", Size: 64, ModTime: mod, Identity: "id-stale"},
		{RelPath: "fresh.bin", Size: 64, ModTime: mod, Identity: "id-fresh"},
		{RelPath: "pinned.bin", Size: 64, ModTime: mod, Identity: "id-pinned"},
		{RelPath: "persist.bin", Size: 64, ModTime: mod, Identity: "id-persist"},
	})
	for _, e := range errs {
		require.NoError(t, e)
	}

	hydrateAt := func(name string, at time.Time) Item {
		it, ok := store.GetByPath(name)
		require.True(t, ok)
		require.NoError(t, os.WriteFile(store.DataPath(it.FileID), make([]byte, 64), 0o600))
		it, _, err := store.RecordHydratedRange(it.Ino, it.USN, 0, 64)
		require.NoError(t, err)
		store.mu.Lock()
		if cur, ok := store.getItemForWriteLocked(it.Ino); ok {
			cur.LastAccessNS = at.UnixNano()
			cur.persistedAccessNS = 0
			store.dirtyItems[it.Ino] = struct{}{}
		}
		store.mu.Unlock()
		return it
	}

	now := time.Now()
	hydrateAt("stale.bin", now.Add(-2*time.Hour))
	hydrateAt("fresh.bin", now.Add(-5*time.Minute))
	pinIt := hydrateAt("pinned.bin", now.Add(-3*time.Hour))
	persistTarget := now.Add(-45 * time.Minute).Truncate(time.Millisecond)
	hydrateAt("persist.bin", persistTarget)

	_, err = store.SetPin(pinIt.Ino, cfapi.PinPinned)
	require.NoError(t, err)

	// Evict with maxAge=1h and no size limit: only stale.bin should be dehydrated.
	freedFiles, freedBytes := store.Evict(0, 0, time.Hour, false)
	assert.Equal(t, 1, freedFiles)
	assert.Equal(t, int64(64), freedBytes)

	staleAfter, _ := store.GetByPath("stale.bin")
	freshAfter, _ := store.GetByPath("fresh.bin")
	pinAfter, _ := store.GetByPath("pinned.bin")
	assert.Equal(t, int64(0), staleAfter.Entry().OnDisk)
	assert.Equal(t, int64(64), freshAfter.Entry().OnDisk)
	assert.Equal(t, int64(64), pinAfter.Entry().OnDisk)

	// Reopen store and verify LastAccessNS survived persistence.
	require.NoError(t, store.Close())
	reopened, err := OpenLocalStore(stateDir, "root-age", "/mnt/age")
	require.NoError(t, err)
	defer func() { _ = reopened.Close() }()

	reopenedPersist, ok := reopened.GetByPath("persist.bin")
	require.True(t, ok)
	assert.Equal(t, persistTarget.UnixNano(), reopenedPersist.LastAccessNS)
}

func TestLocalStoreCustomDefaultModes(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	store, err := openLocalStore(stateDir, "root-modes", "/mnt/modes", 0o750, 0o640, 0o770, 0)
	require.NoError(t, err)
	defer func() { _ = store.Close() }()

	rootIt, ok := store.GetByIno(rootIno)
	require.True(t, ok)
	assert.Equal(t, uint32(0o750), rootIt.Mode)

	mod := time.Now().UTC()
	_, errs := store.CreatePlaceholders([]cfapi.PlaceholderSpec{
		{RelPath: "dir", IsDir: true, ModTime: mod, Identity: "id-dir"},
		{RelPath: "dir/file.txt", Size: 10, ModTime: mod, Identity: "id-file"},
		{RelPath: "dir/link", IsSymlink: true, LinkTarget: "file.txt", ModTime: mod, Identity: "id-link"},
	})
	for _, e := range errs {
		require.NoError(t, e)
	}

	dirIt, _ := store.GetByPath("dir")
	fileIt, _ := store.GetByPath("dir/file.txt")
	linkIt, _ := store.GetByPath("dir/link")
	assert.Equal(t, uint32(0o750), dirIt.Mode)
	assert.Equal(t, uint32(0o640), fileIt.Mode)
	assert.Equal(t, uint32(0o770), linkIt.Mode)

	// Explicit chmod persists independently of configured defaults.
	customMode := uint32(0o600)
	updated, _, err := store.UpdateMetaFromFUSE(fileIt.Ino, &customMode, nil)
	require.NoError(t, err)
	assert.Equal(t, uint32(0o600), updated.Mode)
}

func TestLocalStoreBoundedLRUEvictionAndStreaming(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	// A 4-entry itemCache forces eviction of clean idle items to bbolt.
	store, err := openLocalStore(stateDir, "root-lru", "/mnt/lru", 0, 0, 0, 4)
	require.NoError(t, err)
	defer func() { _ = store.Close() }()

	mod := time.Now().UTC()
	specs := []cfapi.PlaceholderSpec{{RelPath: "sub", IsDir: true, ModTime: mod, Identity: "id-sub"}}
	for i := range 25 {
		name := "sub/f" + string(rune('a'+i)) + ".bin"
		specs = append(specs, cfapi.PlaceholderSpec{
			RelPath:  name,
			Size:     128,
			ModTime:  mod,
			Identity: "id-" + name,
		})
	}
	_, errs := store.CreatePlaceholders(specs)
	for _, e := range errs {
		require.NoError(t, e)
	}

	// Only rootIno should remain pinned; itemCache stays strictly bounded.
	store.mu.RLock()
	pinnedCount := len(store.pinned)
	cacheCount := store.itemCache.Len()
	store.mu.RUnlock()
	assert.Equal(t, 1, pinnedCount, "only rootIno should stay pinned when idle")
	assert.LessOrEqual(t, cacheCount, 4)

	// Hydrate one evicted file, flush it so it unpins, then evict by LRU via bucketLocalRanges.
	first, ok := store.GetByPath("sub/fa.bin")
	require.True(t, ok)
	require.NoError(t, os.WriteFile(store.DataPath(first.FileID), make([]byte, 128), 0o600))
	first, _, err = store.RecordHydratedRange(first.Ino, first.USN, 0, 128)
	require.NoError(t, err)
	require.NoError(t, store.FlushMeta())

	// Push first out of itemCache by reading several other items.
	for i := 1; i <= 10; i++ {
		_, ok := store.GetByPath("sub/f" + string(rune('a'+i)) + ".bin")
		require.True(t, ok)
	}
	assert.Equal(t, int64(128), store.OnDiskBytes())

	// Evict must still discover and dehydrate sub/fa.bin from bucketLocalRanges even when evicted from itemCache.
	freedFiles, freedBytes := store.Evict(64, 0, 0, false)
	assert.Equal(t, 1, freedFiles)
	assert.Equal(t, int64(128), freedBytes)
	assert.Equal(t, int64(0), store.OnDiskBytes())

	// ForEachEntry must stream all 26 non-root items accurately.
	var streamed int
	require.NoError(t, store.ForEachEntry(func(e cfapi.Entry) error {
		assert.NotEmpty(t, e.RelPath)
		streamed++
		return nil
	}))
	assert.Equal(t, 26, streamed)
}

func TestPlatformMidSpanDisconnectPersistsPartialProgress(t *testing.T) {
	ctx := context.Background()
	stateDir := filepath.Join(t.TempDir(), "state")
	mountDir := filepath.Join(t.TempDir(), "mnt")
	require.NoError(t, os.MkdirAll(mountDir, 0o755))

	const fileSize = 256 * 1024
	payload := make([]byte, fileSize)
	for i := range payload {
		payload[i] = byte(i % 251)
	}

	p := New(Options{
		StateDir:  stateDir,
		ChunkSize: 32 * 1024,
	})
	defer func() { _ = p.Close() }()

	require.NoError(t, p.EnsureRegistered(ctx, replica.Registration{Path: mountDir, RootID: "r-resume"}))
	_, err := p.CreatePlaceholder(mountDir, "movie.bin", false, fileSize, time.Now().UTC(), "id-movie")
	require.NoError(t, err)

	store, err := p.ensureStore(mountDir, "")
	require.NoError(t, err)
	it, ok := store.GetByPath("movie.bin")
	require.True(t, ok)

	// First fetch delivers 96 KiB in 32 KiB writes then drops the network mid-span.
	var firstFetched int64
	failOnce := true
	p.mu.Lock()
	p.onFetch = func(_ context.Context, req replica.FetchRequest) error {
		if failOnce {
			failOnce = false
			const deliver = 96 * 1024
			for off := int64(0); off < deliver; off += 32 * 1024 {
				if err := req.Transfer(req.Offset+off, payload[req.Offset+off:req.Offset+off+32*1024]); err != nil {
					return err
				}
				firstFetched += 32 * 1024
			}
			return errors.New("connection reset by peer")
		}
		return req.Transfer(req.Offset, payload[req.Offset:req.Offset+req.Length])
	}
	p.mu.Unlock()

	err = p.Hydrate(ctx, mountDir, "movie.bin")
	require.Error(t, err)
	assert.Equal(t, int64(96*1024), firstFetched)

	// The 96 KiB written before the disconnect must already be recorded on disk.
	afterFail, ok := store.GetByIno(it.Ino)
	require.True(t, ok)
	assert.Equal(t, int64(96*1024), afterFail.Ranges.Size(), "bytes written before disconnect must persist in Ranges")

	// Second Hydrate must only fetch the remaining 160 KiB.
	var secondRequested int64
	p.mu.Lock()
	p.onFetch = func(_ context.Context, req replica.FetchRequest) error {
		secondRequested += req.Length
		return req.Transfer(req.Offset, payload[req.Offset:req.Offset+req.Length])
	}
	p.mu.Unlock()

	require.NoError(t, p.Hydrate(ctx, mountDir, "movie.bin"))
	assert.Equal(t, int64(fileSize-96*1024), secondRequested)

	got, err := os.ReadFile(store.DataPath(afterFail.FileID))
	require.NoError(t, err)
	assert.Equal(t, payload, got)
}
