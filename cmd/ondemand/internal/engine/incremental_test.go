package engine

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/object"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type countingRemoteFs struct {
	fs.Fs
	mu            sync.Mutex
	rootListCalls atomic.Int64
	listDirs      []string
	newObjects    atomic.Int64
	features      *fs.Features
}

func newCountingRemoteFs(base fs.Fs) *countingRemoteFs {
	c := &countingRemoteFs{Fs: base}
	ft := *base.Features()
	if base.Features().ListR != nil {
		ft.ListR = c.ListR
	}
	c.features = &ft
	return c
}

func (c *countingRemoteFs) Features() *fs.Features { return c.features }

func (c *countingRemoteFs) recordList(dir string) {
	if dir == "" {
		c.rootListCalls.Add(1)
	}
	c.mu.Lock()
	c.listDirs = append(c.listDirs, dir)
	c.mu.Unlock()
}

func (c *countingRemoteFs) reset() {
	c.rootListCalls.Store(0)
	c.newObjects.Store(0)
	c.mu.Lock()
	c.listDirs = nil
	c.mu.Unlock()
}

func (c *countingRemoteFs) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	c.recordList(dir)
	return c.Fs.List(ctx, dir)
}

func (c *countingRemoteFs) ListR(ctx context.Context, dir string, callback fs.ListRCallback) error {
	c.recordList(dir)
	return c.Fs.Features().ListR(ctx, dir, callback)
}

func (c *countingRemoteFs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	c.newObjects.Add(1)
	return c.Fs.NewObject(ctx, remote)
}

func putRemoteStr(t *testing.T, f fs.Fs, relPath, body string, mt time.Time) {
	t.Helper()
	_, err := f.Put(context.Background(), bytes.NewBufferString(body), object.NewStaticObjectInfo(relPath, mt, int64(len(body)), true, nil, nil))
	require.NoError(t, err)
}

func TestSyncLocalAvoidsFullRemoteList(t *testing.T) {
	ctx := context.Background()
	memFs, err := fs.NewFs(ctx, ":memory:ondemand-sync-local-test")
	require.NoError(t, err)
	counted := newCountingRemoteFs(memFs)

	now := time.Now().UTC().Truncate(time.Second)
	putRemoteStr(t, memFs, "keep.txt", "keep", now)
	putRemoteStr(t, memFs, "conflict.txt", "v1", now)
	putRemoteStr(t, memFs, "folder/old.txt", "old", now)

	localDir := filepath.Join(t.TempDir(), "sync")
	stateDir := filepath.Join(t.TempDir(), "state")
	plat := newFakePlatform()

	eng, err := NewEngine(Config{
		RemoteSpec: ":memory:ondemand-sync-local-test",
		LocalPath:  localDir,
		StateDir:   stateDir,
		Platform:   plat,
	}, counted)
	require.NoError(t, err)
	defer func() { _ = eng.Close() }()

	// Initial full sync creates placeholders.
	require.NoError(t, eng.SyncOnce(ctx))
	assert.Equal(t, int64(1), counted.rootListCalls.Load())
	counted.reset()

	// 1. No local changes -> 0 remote requests (eliminates self-echo ListAll storms).
	require.NoError(t, eng.SyncLocal(ctx))
	assert.Equal(t, int64(0), counted.rootListCalls.Load())
	assert.Equal(t, int64(0), counted.newObjects.Load())

	// 2. Local new file -> uploaded with 0 full remote List calls.
	plat.putOrdinary("new_local.txt", []byte("brand new"), now.Add(time.Minute))
	require.NoError(t, eng.SyncLocal(ctx))
	assert.Equal(t, int64(0), counted.rootListCalls.Load())
	obj, err := memFs.NewObject(ctx, "new_local.txt")
	require.NoError(t, err)
	rc, err := obj.Open(ctx)
	require.NoError(t, err)
	got, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.NoError(t, rc.Close())
	assert.Equal(t, "brand new", string(got))

	// 3. Concurrent edit conflict -> detected via targeted Lookup without full remote List.
	counted.reset()
	putRemoteStr(t, memFs, "conflict.txt", "remote-v2", now.Add(2*time.Minute))
	plat.modifyLocal("conflict.txt", []byte("local-v2"), now.Add(3*time.Minute))
	require.NoError(t, eng.SyncLocal(ctx))
	assert.Equal(t, int64(0), counted.rootListCalls.Load())
	// Local should contain conflict copy and refreshed placeholder for conflict.txt.
	plat.mu.Lock()
	var hasConflictCopy bool
	for k := range plat.entries {
		if k != "conflict.txt" && len(k) > len("conflict") && k[:8] == "conflict" {
			hasConflictCopy = true
		}
	}
	plat.mu.Unlock()
	assert.True(t, hasConflictCopy, "expected conflict copy to be preserved")

	// 4. Local directory deletion while remote added a new child inside it -> only that dir is listed, dir kept!
	counted.reset()
	putRemoteStr(t, memFs, "folder/new_remote_child.txt", "surprise", now.Add(4*time.Minute))
	plat.deleteLocalEntry("folder/old.txt")
	plat.deleteLocalEntry("folder")
	require.NoError(t, eng.SyncLocal(ctx))
	assert.Equal(t, int64(0), counted.rootListCalls.Load())
	// Remote folder/old.txt was deleted, folder was preserved, and folder/new_remote_child.txt was projected locally.
	_, err = memFs.NewObject(ctx, "folder/old.txt")
	assert.Equal(t, fs.ErrorObjectNotFound, err)
	_, err = memFs.NewObject(ctx, "folder/new_remote_child.txt")
	require.NoError(t, err)
	_, err = plat.Stat(localDir, "folder/new_remote_child.txt")
	require.NoError(t, err)
}

func TestSyncRemotePathsChangeNotifyIncremental(t *testing.T) {
	ctx := context.Background()
	memFs, err := fs.NewFs(ctx, ":memory:ondemand-changenotify-test")
	require.NoError(t, err)
	counted := newCountingRemoteFs(memFs)

	now := time.Now().UTC().Truncate(time.Second)
	putRemoteStr(t, memFs, "dirA/existing.txt", "v1", now)
	putRemoteStr(t, memFs, "dirB/gone.txt", "bye", now)
	for i := range 10 {
		putRemoteStr(t, memFs, fmt.Sprintf("untouched/file-%d.txt", i), "stay", now)
	}

	localDir := filepath.Join(t.TempDir(), "sync")
	stateDir := filepath.Join(t.TempDir(), "state")
	plat := newFakePlatform()

	eng, err := NewEngine(Config{
		RemoteSpec: ":memory:ondemand-changenotify-test",
		LocalPath:  localDir,
		StateDir:   stateDir,
		Platform:   plat,
	}, counted)
	require.NoError(t, err)
	defer func() { _ = eng.Close() }()

	require.NoError(t, eng.SyncOnce(ctx))
	counted.reset()

	// Remote mutations: add, modify, delete, and add inside a brand new nested directory.
	putRemoteStr(t, memFs, "dirA/added.txt", "added", now.Add(time.Minute))
	putRemoteStr(t, memFs, "dirA/existing.txt", "v2-longer", now.Add(time.Minute))
	goneObj, err := memFs.NewObject(ctx, "dirB/gone.txt")
	require.NoError(t, err)
	require.NoError(t, goneObj.Remove(ctx))
	putRemoteStr(t, memFs, "newdir/sub/deep.txt", "deep", now.Add(time.Minute))

	require.NoError(t, eng.SyncRemotePaths(ctx, map[string]bool{
		"dirA/added.txt":      false,
		"dirA/existing.txt":   false,
		"dirB/gone.txt":       false,
		"newdir/sub/deep.txt": false,
	}))
	assert.Equal(t, int64(0), counted.rootListCalls.Load(), "incremental ChangeNotify must not List root")

	st, err := plat.Stat(localDir, "dirA/added.txt")
	require.NoError(t, err)
	assert.Equal(t, int64(len("added")), st.Size)

	st, err = plat.Stat(localDir, "dirA/existing.txt")
	require.NoError(t, err)
	assert.Equal(t, int64(len("v2-longer")), st.Size)

	_, err = plat.Stat(localDir, "dirB/gone.txt")
	assert.Error(t, err)

	st, err = plat.Stat(localDir, "newdir/sub/deep.txt")
	require.NoError(t, err)
	assert.Equal(t, int64(len("deep")), st.Size)

	// Directory-level notification lists ONLY that directory subtree.
	counted.reset()
	putRemoteStr(t, memFs, "dirA/by_dir_notify.txt", "hello", now.Add(2*time.Minute))
	require.NoError(t, eng.SyncRemotePaths(ctx, map[string]bool{
		"dirA": true,
	}))
	assert.Equal(t, int64(0), counted.rootListCalls.Load())
	counted.mu.Lock()
	assert.Equal(t, []string{"dirA"}, counted.listDirs)
	counted.mu.Unlock()

	_, err = plat.Stat(localDir, "dirA/by_dir_notify.txt")
	require.NoError(t, err)
}

func TestTargetedWatcherRemoteSyncAndStampCache(t *testing.T) {
	ctx := context.Background()
	memFs, err := fs.NewFs(ctx, ":memory:ondemand-targeted-scan-test")
	require.NoError(t, err)

	now := time.Now().UTC().Truncate(time.Second)
	putRemoteStr(t, memFs, "docs/a.txt", "alpha", now)
	putRemoteStr(t, memFs, "docs/b.txt", "beta", now)

	localDir := filepath.Join(t.TempDir(), "sync")
	stateDir := filepath.Join(t.TempDir(), "state")
	plat := newFakePlatform()

	eng, err := NewEngine(Config{
		RemoteSpec: ":memory:ondemand-targeted-scan-test",
		LocalPath:  localDir,
		StateDir:   stateDir,
		Platform:   plat,
	}, memFs)
	require.NoError(t, err)
	defer func() { _ = eng.Close() }()

	require.NoError(t, eng.SyncOnce(ctx))

	// 1. Targeted single-file remote ChangeNotify avoids full local WalkDir (Scan).
	plat.mu.Lock()
	scansBefore := plat.scanCalls
	plat.mu.Unlock()
	putRemoteStr(t, memFs, "docs/a.txt", "alpha-updated", now.Add(time.Minute))
	require.NoError(t, eng.SyncRemotePaths(ctx, map[string]bool{"docs/a.txt": false}))
	plat.mu.Lock()
	assert.Equal(t, scansBefore, plat.scanCalls, "single-file SyncRemotePaths must not run full local Scan")
	plat.mu.Unlock()
	st, err := plat.Stat(localDir, "docs/a.txt")
	require.NoError(t, err)
	assert.Equal(t, int64(len("alpha-updated")), st.Size)

	// 2. Targeted local path sync (from WatchEvent.Paths) uploads a modified file without full Scan.
	plat.mu.Lock()
	scansBefore = plat.scanCalls
	plat.mu.Unlock()
	plat.putOrdinary("docs/local_new.txt", []byte("fresh-local"), now.Add(2*time.Minute))
	require.NoError(t, eng.syncLocalPaths(ctx, map[string]struct{}{"docs/local_new.txt": {}}, false))
	plat.mu.Lock()
	assert.Equal(t, scansBefore, plat.scanCalls, "single-file syncLocalPaths must not run full local Scan")
	plat.mu.Unlock()
	obj, err := memFs.NewObject(ctx, "docs/local_new.txt")
	require.NoError(t, err)
	assert.Equal(t, int64(len("fresh-local")), obj.Size())

	// 3. Repeated passes over already-verified hydrated clean files do not re-read NTFS ADS SyncStamp.
	require.NoError(t, plat.Hydrate(ctx, localDir, "docs/b.txt"))
	require.NoError(t, eng.SyncLocal(ctx))
	plat.mu.Lock()
	readsAfterFirst := plat.readStampCalls
	plat.mu.Unlock()

	require.NoError(t, eng.SyncLocal(ctx))
	require.NoError(t, eng.SyncLocal(ctx))
	plat.mu.Lock()
	assert.Equal(t, readsAfterFirst, plat.readStampCalls, "verified hydrated files must not re-read ADS on every sync pass")
	plat.mu.Unlock()
}
