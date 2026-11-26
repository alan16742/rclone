package fuseplat

import (
	"os"
	"testing"
	"time"

	"github.com/rclone/rclone/cmd/ondemand/internal/cfapi"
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
		store.items[x.Ino].LastAccessNS = time.Now().Add(accessOffset).UnixNano()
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
