package engine

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStoreLifecycleAndCorruptRecovery(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	localRoot := filepath.Join(t.TempDir(), "work")

	s, err := Open(stateDir, "remote:work", localRoot, 0x1234, false, 0)
	require.NoError(t, err)

	m, err := s.Meta()
	require.NoError(t, err)
	assert.True(t, m.ResyncPending)
	assert.NotEmpty(t, m.RootID)

	// Second open while locked must fail with ErrLocked.
	_, err = Open(stateDir, "remote:work", localRoot, 0x1234, false, 0)
	require.ErrorIs(t, err, ErrLocked)

	id := PlaceholderIdentity(m.RootID, "item-1")
	require.NoError(t, s.PutBase(BaseEntry{
		ItemID:      "item-1",
		RelPath:     "Docs/Note.txt",
		LocalFileID: "vol:abc",
		RemoteID:    "rid-1",
		Size:        42,
		RemoteRev:   "42,abc",
		Identity:    id,
	}))

	found, ok, err := s.FindByIdentity(id)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, "Docs/Note.txt", found.RelPath)

	require.NoError(t, s.UpdateMeta(func(mm *Meta) { mm.ResyncPending = false }))
	require.NoError(t, s.Close())

	// Wrong remote binding must be rejected.
	_, err = Open(stateDir, "other:work", localRoot, 0x1234, false, 0)
	require.ErrorIs(t, err, ErrBindingMismatch)

	// Corrupt the DB file and verify safe backup + automatic recreate with ResyncPending.
	require.NoError(t, os.WriteFile(filepath.Join(stateDir, "state.db"), []byte("not-a-bbolt-file"), 0o600))
	s2, err := Open(stateDir, "remote:work", localRoot, 0x1234, false, 0)
	require.NoError(t, err)
	defer func() { _ = s2.Close() }()

	m2, err := s2.Meta()
	require.NoError(t, err)
	assert.True(t, m2.ResyncPending)

	backups, err := filepath.Glob(filepath.Join(stateDir, "state.db.corrupt-*"))
	require.NoError(t, err)
	assert.Len(t, backups, 1)
}

func TestStorePutBaseBatchAndCachedStats(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	localRoot := filepath.Join(t.TempDir(), "work")

	s, err := Open(stateDir, "remote:work", localRoot, 0x1234, false, 0)
	require.NoError(t, err)

	m, err := s.Meta()
	require.NoError(t, err)

	id1 := PlaceholderIdentity(m.RootID, "i1")
	id2 := PlaceholderIdentity(m.RootID, "i2")
	id2New := PlaceholderIdentity(m.RootID, "i2-new")
	require.NoError(t, s.PutBaseBatch([]BaseEntry{
		{ItemID: "d1", RelPath: "dir", IsDir: true},
		{ItemID: "i1", RelPath: "dir/a.txt", Size: 10, Identity: id1},
		{ItemID: "i2", RelPath: "dir/b.txt", Size: 20, Identity: id2},
	}))

	files, dirs, err := s.Stats()
	require.NoError(t, err)
	assert.Equal(t, 2, files)
	assert.Equal(t, 1, dirs)

	// Overwriting an existing entry with a new identity must clean up the old identity index and keep counts stable.
	require.NoError(t, s.PutBaseBatch([]BaseEntry{
		{ItemID: "i2-new", RelPath: "dir/b.txt", Size: 25, Identity: id2New},
	}))
	files, dirs, err = s.Stats()
	require.NoError(t, err)
	assert.Equal(t, 2, files)
	assert.Equal(t, 1, dirs)
	_, ok, err := s.FindByIdentity(id2)
	require.NoError(t, err)
	assert.False(t, ok)
	got, ok, err := s.FindByIdentity(id2New)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, int64(25), got.Size)

	// RenameBasePrefix and DeleteBase must keep in-memory cache consistent with persisted DB.
	require.NoError(t, s.RenameBasePrefix("dir", "renamed"))
	got, ok, err = s.FindByPath("renamed/a.txt")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, id1, got.Identity)
	_, ok, err = s.FindByPath("dir/a.txt")
	require.NoError(t, err)
	assert.False(t, ok)

	require.NoError(t, s.DeleteBase("renamed/b.txt"))
	files, dirs, err = s.Stats()
	require.NoError(t, err)
	assert.Equal(t, 1, files)
	assert.Equal(t, 1, dirs)
	require.NoError(t, s.Close())

	// Reopening read-only must reflect the exact persisted state.
	ro, err := OpenReadOnly(stateDir)
	require.NoError(t, err)
	defer func() { _ = ro.Close() }()
	files, dirs, err = ro.Stats()
	require.NoError(t, err)
	assert.Equal(t, 1, files)
	assert.Equal(t, 1, dirs)
	all, err := ro.AllBase()
	require.NoError(t, err)
	assert.Contains(t, all, PathKey("renamed/a.txt"))
	assert.NotContains(t, all, PathKey("renamed/b.txt"))
}

func TestStoreBoundedLRUCacheAndCursorRename(t *testing.T) {
	stateDir := t.TempDir()
	localPath := filepath.Join(t.TempDir(), "syncroot")
	// A 4-entry limit forces eviction and bbolt fallback reads.
	s, err := Open(stateDir, "remote:path", localPath, 1001, false, 4)
	require.NoError(t, err)
	defer func() { _ = s.Close() }()

	entries := []BaseEntry{
		{ItemID: "d1", RelPath: "dir", IsDir: true},
		{ItemID: "d2", RelPath: "dir-2", IsDir: true},
		{ItemID: "f1", RelPath: "dir/a.txt", Size: 11, Identity: "id-a"},
		{ItemID: "f2", RelPath: "dir/b.txt", Size: 22, Identity: "id-b"},
		{ItemID: "f3", RelPath: "dir-2/keep.txt", Size: 33, Identity: "id-keep"},
	}
	for i := range 20 {
		entries = append(entries, BaseEntry{
			ItemID:   "extra-" + string(rune('a'+i)),
			RelPath:  "extra/" + string(rune('a'+i)) + ".txt",
			Size:     int64(i + 1),
			Identity: "id-extra-" + string(rune('a'+i)),
		})
	}
	require.NoError(t, s.PutBaseBatch(entries))
	assert.LessOrEqual(t, s.pathCache.Len(), 4)

	// Evicted entries must still load accurately from bbolt via FindByPath and FindByIdentity.
	got, ok, err := s.FindByPath("dir/a.txt")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, int64(11), got.Size)

	gotID, ok, err := s.FindByIdentity("id-keep")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, "dir-2/keep.txt", gotID.RelPath)

	// RenameBasePrefix must move "dir" and "dir/*" without touching sibling "dir-2".
	require.NoError(t, s.RenameBasePrefix("dir", "moved"))
	_, ok, err = s.FindByPath("moved/a.txt")
	require.NoError(t, err)
	assert.True(t, ok)
	_, ok, err = s.FindByPath("dir-2/keep.txt")
	require.NoError(t, err)
	assert.True(t, ok)

	// ForEachBase must visit every persisted entry regardless of cache capacity.
	var count int
	require.NoError(t, s.ForEachBase(func(_ string, _ BaseEntry) error {
		count++
		return nil
	}))
	assert.Equal(t, len(entries), count)
}
