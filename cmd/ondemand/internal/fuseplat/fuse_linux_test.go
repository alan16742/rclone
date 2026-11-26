//go:build linux

package fuseplat_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	_ "github.com/rclone/rclone/backend/local"
	_ "github.com/rclone/rclone/backend/memory"
	"github.com/rclone/rclone/cmd/ondemand/internal/cfapi"
	"github.com/rclone/rclone/cmd/ondemand/internal/engine"
	"github.com/rclone/rclone/cmd/ondemand/internal/fuseplat"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/object"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

var errTestOffline = errors.New("network offline")

type toggleableFs struct {
	fs.Fs
	features   *fs.Features
	offline    atomic.Bool
	rangeOpens atomic.Int64
	plainOpens atomic.Int64
}

func newToggleableFs(t *testing.T, name string) *toggleableFs {
	t.Helper()
	memFs, err := fs.NewFs(context.Background(), ":memory:"+name)
	require.NoError(t, err)
	tf := &toggleableFs{
		Fs:       memFs,
		features: new(fs.Features),
	}
	*tf.features = *memFs.Features()
	origMove := tf.features.Move
	if origMove != nil {
		tf.features.Move = func(ctx context.Context, src fs.Object, remote string) (fs.Object, error) {
			if tf.offline.Load() {
				return nil, errTestOffline
			}
			if wrapped, ok := src.(*toggleableObj); ok {
				src = wrapped.Object
			}
			obj, err := origMove(ctx, src, remote)
			if err != nil {
				return nil, err
			}
			return &toggleableObj{Object: obj, parent: tf}, nil
		}
	}
	origDirMove := tf.features.DirMove
	if origDirMove != nil {
		tf.features.DirMove = func(ctx context.Context, src fs.Fs, srcRemote, dstRemote string) error {
			if tf.offline.Load() {
				return errTestOffline
			}
			if wrapped, ok := src.(*toggleableFs); ok {
				src = wrapped.Fs
			}
			return origDirMove(ctx, src, srcRemote, dstRemote)
		}
	}
	return tf
}

func (f *toggleableFs) Features() *fs.Features { return f.features }

func (f *toggleableFs) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	if f.offline.Load() {
		return nil, errTestOffline
	}
	entries, err := f.Fs.List(ctx, dir)
	if err != nil {
		return nil, err
	}
	for i, de := range entries {
		if obj, ok := de.(fs.Object); ok {
			entries[i] = &toggleableObj{Object: obj, parent: f}
		}
	}
	return entries, nil
}

func (f *toggleableFs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	if f.offline.Load() {
		return nil, errTestOffline
	}
	obj, err := f.Fs.NewObject(ctx, remote)
	if err != nil {
		return nil, err
	}
	return &toggleableObj{Object: obj, parent: f}, nil
}

func (f *toggleableFs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	if f.offline.Load() {
		return nil, errTestOffline
	}
	obj, err := f.Fs.Put(ctx, in, src, options...)
	if err != nil {
		return nil, err
	}
	return &toggleableObj{Object: obj, parent: f}, nil
}

func (f *toggleableFs) Mkdir(ctx context.Context, dir string) error {
	if f.offline.Load() {
		return errTestOffline
	}
	return f.Fs.Mkdir(ctx, dir)
}

func (f *toggleableFs) Rmdir(ctx context.Context, dir string) error {
	if f.offline.Load() {
		return errTestOffline
	}
	return f.Fs.Rmdir(ctx, dir)
}

type toggleableObj struct {
	fs.Object
	parent *toggleableFs
}

func (o *toggleableObj) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	if o.parent.offline.Load() {
		return nil, errTestOffline
	}
	hasRange := false
	for _, opt := range options {
		if _, ok := opt.(*fs.RangeOption); ok {
			hasRange = true
			break
		}
	}
	if hasRange {
		o.parent.rangeOpens.Add(1)
	} else {
		o.parent.plainOpens.Add(1)
	}
	return o.Object.Open(ctx, options...)
}

func (o *toggleableObj) Remove(ctx context.Context) error {
	if o.parent.offline.Load() {
		return errTestOffline
	}
	return o.Object.Remove(ctx)
}

func (o *toggleableObj) SetModTime(ctx context.Context, modTime time.Time) error {
	if o.parent.offline.Load() {
		return errTestOffline
	}
	return o.Object.SetModTime(ctx, modTime)
}

func putRemoteDirect(t *testing.T, f fs.Fs, remotePath string, data []byte, mod time.Time) {
	t.Helper()
	src := object.NewStaticObjectInfo(remotePath, mod, int64(len(data)), true, nil, f)
	_, err := f.Put(context.Background(), bytes.NewReader(data), src)
	require.NoError(t, err)
}

func readRemoteDirect(t *testing.T, f fs.Fs, remotePath string) ([]byte, bool) {
	t.Helper()
	obj, err := f.NewObject(context.Background(), remotePath)
	if errors.Is(err, fs.ErrorObjectNotFound) {
		return nil, false
	}
	require.NoError(t, err)
	rc, err := obj.Open(context.Background())
	require.NoError(t, err)
	defer func() { _ = rc.Close() }()
	b, err := io.ReadAll(rc)
	require.NoError(t, err)
	return b, true
}

func getXattr(t *testing.T, p, attr string) string {
	t.Helper()
	buf := make([]byte, 256)
	n, err := unix.Getxattr(p, attr, buf)
	require.NoError(t, err, "getxattr %s on %s", attr, p)
	return string(buf[:n])
}

func requireFUSE(t *testing.T) {
	t.Helper()
	if _, err := os.Stat("/dev/fuse"); err != nil {
		t.Skipf("skipping FUSE test: /dev/fuse unavailable: %v", err)
	}
}

func startMountedEngine(t *testing.T, tf *toggleableFs, mountDir, stateDir string, chunkSize int64) (*engine.Engine, func()) {
	t.Helper()
	plat := fuseplat.New(fuseplat.Options{
		StateDir:  stateDir,
		ChunkSize: chunkSize,
	})
	eng, err := engine.NewEngine(engine.Config{
		RemoteSpec:   ":memory:test",
		LocalPath:    mountDir,
		StateDir:     stateDir,
		PollInterval: 30 * time.Minute,
		WriteBack:    0,
		ChangeGrace:  0,
		Platform:     plat,
	}, tf)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- eng.Run(ctx)
	}()

	// Wait until FUSE is mounted (root xattr becomes readable).
	deadline := time.Now().Add(5 * time.Second)
	mounted := false
	buf := make([]byte, 64)
	for time.Now().Before(deadline) {
		if _, err := unix.Getxattr(mountDir, fuseplat.XattrStatus, buf); err == nil {
			mounted = true
			break
		}
		select {
		case rerr := <-runDone:
			cancel()
			_ = eng.Close()
			if rerr != nil {
				t.Skipf("skipping FUSE test: mount failed: %v", rerr)
			}
			t.Fatalf("engine exited prematurely before mount")
		default:
			time.Sleep(20 * time.Millisecond)
		}
	}
	if !mounted {
		cancel()
		<-runDone
		_ = eng.Close()
		t.Fatalf("timed out waiting for FUSE mount at %s", mountDir)
	}

	stop := func() {
		cancel()
		select {
		case err := <-runDone:
			assert.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for FUSE unmount")
		}
		assert.NoError(t, eng.Close())
	}
	return eng, stop
}

func TestFUSEStage1OfflineRWRestartAndConflictMerge(t *testing.T) {
	requireFUSE(t)

	tf := newToggleableFs(t, "fuse-stage1")
	baseMod := time.Now().UTC().Add(-10 * time.Minute).Truncate(time.Second)
	putRemoteDirect(t, tf.Fs, "a.txt", []byte("remote-v1"), baseMod)
	putRemoteDirect(t, tf.Fs, "keep.txt", []byte("stay-data"), baseMod)
	putRemoteDirect(t, tf.Fs, "delme.txt", []byte("to-delete"), baseMod)
	putRemoteDirect(t, tf.Fs, "sub/child.txt", []byte("old-child-content"), baseMod)

	root := t.TempDir()
	mountDir := filepath.Join(root, "mnt")
	stateDir := filepath.Join(root, "state")

	eng, stop := startMountedEngine(t, tf, mountDir, stateDir, 64*1024)
	require.NoError(t, eng.SyncOnce(context.Background()))

	// Initial placeholders have 0 on-disk bytes.
	assert.Equal(t, "placeholder", getXattr(t, filepath.Join(mountDir, "a.txt"), fuseplat.XattrStatus))
	assert.Equal(t, "0", getXattr(t, filepath.Join(mountDir, "a.txt"), fuseplat.XattrOnDisk))

	// Hydrate a.txt and keep.txt by reading them while online.
	gotA, err := os.ReadFile(filepath.Join(mountDir, "a.txt"))
	require.NoError(t, err)
	assert.Equal(t, "remote-v1", string(gotA))
	assert.Equal(t, "hydrated", getXattr(t, filepath.Join(mountDir, "a.txt"), fuseplat.XattrStatus))

	gotKeep, err := os.ReadFile(filepath.Join(mountDir, "keep.txt"))
	require.NoError(t, err)
	assert.Equal(t, "stay-data", string(gotKeep))

	// Go OFFLINE!
	tf.offline.Store(true)

	// Hydrated files remain readable offline; dehydrated files fail fast without hanging.
	gotAOffline, err := os.ReadFile(filepath.Join(mountDir, "a.txt"))
	require.NoError(t, err)
	assert.Equal(t, "remote-v1", string(gotAOffline))
	_, err = os.ReadFile(filepath.Join(mountDir, "delme.txt"))
	require.Error(t, err)

	// Perform offline writes, creates, O_TRUNC overwrite on dehydrated file, rename, and delete.
	require.NoError(t, os.WriteFile(filepath.Join(mountDir, "a.txt"), []byte("local-offline-v2"), 0o644))
	assert.Equal(t, "dirty", getXattr(t, filepath.Join(mountDir, "a.txt"), fuseplat.XattrStatus))

	require.NoError(t, os.WriteFile(filepath.Join(mountDir, "offline_new.txt"), []byte("created-offline"), 0o644))
	require.NoError(t, os.Mkdir(filepath.Join(mountDir, "offdir"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(mountDir, "offdir", "note.txt"), []byte("nested-offline"), 0o644))

	// Overwriting a dehydrated placeholder with O_TRUNC works 100% offline.
	require.NoError(t, os.WriteFile(filepath.Join(mountDir, "sub", "child.txt"), []byte("overwritten-offline"), 0o644))

	require.NoError(t, os.Rename(filepath.Join(mountDir, "keep.txt"), filepath.Join(mountDir, "kept_renamed.txt")))
	require.NoError(t, os.Remove(filepath.Join(mountDir, "delme.txt")))

	// Unmount and restart while STILL offline to verify full durability across restarts!
	stop()
	eng, stop = startMountedEngine(t, tf, mountDir, stateDir, 64*1024)
	defer stop()

	b, err := os.ReadFile(filepath.Join(mountDir, "a.txt"))
	require.NoError(t, err)
	assert.Equal(t, "local-offline-v2", string(b))

	b, err = os.ReadFile(filepath.Join(mountDir, "offline_new.txt"))
	require.NoError(t, err)
	assert.Equal(t, "created-offline", string(b))

	b, err = os.ReadFile(filepath.Join(mountDir, "offdir", "note.txt"))
	require.NoError(t, err)
	assert.Equal(t, "nested-offline", string(b))

	b, err = os.ReadFile(filepath.Join(mountDir, "sub", "child.txt"))
	require.NoError(t, err)
	assert.Equal(t, "overwritten-offline", string(b))

	b, err = os.ReadFile(filepath.Join(mountDir, "kept_renamed.txt"))
	require.NoError(t, err)
	assert.Equal(t, "stay-data", string(b))

	_, err = os.Stat(filepath.Join(mountDir, "delme.txt"))
	assert.True(t, os.IsNotExist(err))

	// Concurrent remote mutations happen while we were offline.
	laterMod := time.Now().UTC().Add(time.Minute).Truncate(time.Second)
	putRemoteDirect(t, tf.Fs, "a.txt", []byte("remote-concurrent-v2"), laterMod)
	putRemoteDirect(t, tf.Fs, "remote_new.txt", []byte("from-cloud"), laterMod)

	// Reconnect network and reconcile!
	tf.offline.Store(false)
	require.NoError(t, eng.SyncOnce(context.Background()))
	// Second pass uploads the newly created conflict copy cleanly.
	require.NoError(t, eng.SyncOnce(context.Background()))

	// Verify remote reflects all offline changes.
	remNew, ok := readRemoteDirect(t, tf.Fs, "offline_new.txt")
	require.True(t, ok)
	assert.Equal(t, "created-offline", string(remNew))

	remNote, ok := readRemoteDirect(t, tf.Fs, "offdir/note.txt")
	require.True(t, ok)
	assert.Equal(t, "nested-offline", string(remNote))

	remChild, ok := readRemoteDirect(t, tf.Fs, "sub/child.txt")
	require.True(t, ok)
	assert.Equal(t, "overwritten-offline", string(remChild))

	_, ok = readRemoteDirect(t, tf.Fs, "keep.txt")
	assert.False(t, ok)
	remKept, ok := readRemoteDirect(t, tf.Fs, "kept_renamed.txt")
	require.True(t, ok)
	assert.Equal(t, "stay-data", string(remKept))

	_, ok = readRemoteDirect(t, tf.Fs, "delme.txt")
	assert.False(t, ok)

	// Remote new file is projected locally and hydrates on read.
	gotRemoteNew, err := os.ReadFile(filepath.Join(mountDir, "remote_new.txt"))
	require.NoError(t, err)
	assert.Equal(t, "from-cloud", string(gotRemoteNew))

	// Conflict on a.txt preserved local data under conflict name and projected remote version.
	gotA, err = os.ReadFile(filepath.Join(mountDir, "a.txt"))
	require.NoError(t, err)
	assert.Equal(t, "remote-concurrent-v2", string(gotA))

	dirEntries, err := os.ReadDir(mountDir)
	require.NoError(t, err)
	var conflictName string
	for _, de := range dirEntries {
		if strings.HasPrefix(de.Name(), "a (conflict ") && strings.HasSuffix(de.Name(), ").txt") {
			conflictName = de.Name()
			break
		}
	}
	require.NotEmpty(t, conflictName, "expected conflict copy for a.txt")
	conflictBytes, err := os.ReadFile(filepath.Join(mountDir, conflictName))
	require.NoError(t, err)
	assert.Equal(t, "local-offline-v2", string(conflictBytes))
	remConflict, ok := readRemoteDirect(t, tf.Fs, conflictName)
	require.True(t, ok)
	assert.Equal(t, "local-offline-v2", string(remConflict))
}

func TestFUSEStage2SparseRangeHydration(t *testing.T) {
	requireFUSE(t)

	tf := newToggleableFs(t, "fuse-stage2-sparse")
	const fileSize = 256 * 1024
	const chunkSize = 16 * 1024
	payload := make([]byte, fileSize)
	for i := range payload {
		payload[i] = byte((i*31 + i/256) & 0xff)
	}
	putRemoteDirect(t, tf.Fs, "big.bin", payload, time.Now().UTC().Add(-time.Minute).Truncate(time.Second))

	root := t.TempDir()
	mountDir := filepath.Join(root, "mnt")
	stateDir := filepath.Join(root, "state")

	eng, stop := startMountedEngine(t, tf, mountDir, stateDir, chunkSize)
	defer stop()
	require.NoError(t, eng.SyncOnce(context.Background()))

	bigPath := filepath.Join(mountDir, "big.bin")
	assert.Equal(t, "placeholder", getXattr(t, bigPath, fuseplat.XattrStatus))
	assert.Equal(t, "0", getXattr(t, bigPath, fuseplat.XattrOnDisk))

	// Sparse stat reports 0 disk blocks before any read.
	var st syscall.Stat_t
	require.NoError(t, syscall.Stat(bigPath, &st))
	assert.Equal(t, int64(fileSize), st.Size)
	assert.Equal(t, int64(0), st.Blocks)

	// Read 100 bytes at offset 0 -> triggers sparse range fetch instead of full download.
	f, err := os.Open(bigPath)
	require.NoError(t, err)
	buf := make([]byte, 100)
	n, err := f.ReadAt(buf, 0)
	require.NoError(t, err)
	assert.Equal(t, 100, n)
	assert.Equal(t, payload[:100], buf)

	onDisk1, err := strconv.ParseInt(getXattr(t, bigPath, fuseplat.XattrOnDisk), 10, 64)
	require.NoError(t, err)
	assert.Greater(t, onDisk1, int64(0))
	assert.Less(t, onDisk1, int64(fileSize))
	assert.Equal(t, "partial", getXattr(t, bigPath, fuseplat.XattrStatus))
	assert.Equal(t, "false", getXattr(t, bigPath, fuseplat.XattrHydrated))
	assert.GreaterOrEqual(t, tf.rangeOpens.Load(), int64(1))
	assert.Equal(t, int64(0), tf.plainOpens.Load())

	// Read 100 bytes near the end (offset 200000) -> fetches another chunk without downloading middle.
	n, err = f.ReadAt(buf, 200000)
	require.NoError(t, err)
	assert.Equal(t, 100, n)
	assert.Equal(t, payload[200000:200100], buf)
	require.NoError(t, f.Close())

	onDisk2, err := strconv.ParseInt(getXattr(t, bigPath, fuseplat.XattrOnDisk), 10, 64)
	require.NoError(t, err)
	assert.Greater(t, onDisk2, onDisk1)
	assert.Less(t, onDisk2, int64(fileSize))

	// Go OFFLINE: hydrated ranges remain readable, unfetched middle hole fails cleanly.
	tf.offline.Store(true)
	f, err = os.Open(bigPath)
	require.NoError(t, err)
	n, err = f.ReadAt(buf, 500)
	require.NoError(t, err)
	assert.Equal(t, payload[500:600], buf[:n])

	n, err = f.ReadAt(buf, 200000)
	require.NoError(t, err)
	assert.Equal(t, payload[200000:200100], buf[:n])

	_, err = f.ReadAt(buf, 110000)
	require.Error(t, err)
	require.NoError(t, f.Close())

	// Go back ONLINE: partial in-place WriteAt auto-hydrates remaining chunks and uploads cleanly!
	tf.offline.Store(false)
	patch := []byte("PATCHED123")
	wf, err := os.OpenFile(bigPath, os.O_RDWR, 0)
	require.NoError(t, err)
	wn, err := wf.WriteAt(patch, 100)
	require.NoError(t, err)
	assert.Equal(t, len(patch), wn)
	require.NoError(t, wf.Close())

	assert.Equal(t, "dirty", getXattr(t, bigPath, fuseplat.XattrStatus))
	assert.Equal(t, "true", getXattr(t, bigPath, fuseplat.XattrHydrated))
	require.NoError(t, eng.SyncOnce(context.Background()))

	expected := append([]byte(nil), payload...)
	copy(expected[100:], patch)
	remBytes, ok := readRemoteDirect(t, tf.Fs, "big.bin")
	require.True(t, ok)
	assert.Equal(t, expected, remBytes)
	assert.Equal(t, "hydrated", getXattr(t, bigPath, fuseplat.XattrStatus))
}

func TestFUSEStage2XattrPinDehydrateAndUnregisterSafety(t *testing.T) {
	requireFUSE(t)

	tf := newToggleableFs(t, "fuse-stage2-pin")
	mod := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	putRemoteDirect(t, tf.Fs, "folder/f1.txt", []byte("file-one-data"), mod)
	putRemoteDirect(t, tf.Fs, "folder/f2.txt", []byte("file-two-data"), mod)

	root := t.TempDir()
	mountDir := filepath.Join(root, "mnt")
	stateDir := filepath.Join(root, "state")

	eng, stop := startMountedEngine(t, tf, mountDir, stateDir, 64*1024)
	require.NoError(t, eng.SyncOnce(context.Background()))

	f1Path := filepath.Join(mountDir, "folder", "f1.txt")
	f2Path := filepath.Join(mountDir, "folder", "f2.txt")
	dirPath := filepath.Join(mountDir, "folder")

	// Listxattr exposes our custom attributes.
	listBuf := make([]byte, 512)
	ln, err := unix.Listxattr(f1Path, listBuf)
	require.NoError(t, err)
	listStr := string(listBuf[:ln])
	assert.Contains(t, listStr, fuseplat.XattrStatus)
	assert.Contains(t, listStr, fuseplat.XattrPin)
	assert.Contains(t, listStr, fuseplat.XattrOnDisk)
	assert.Contains(t, listStr, fuseplat.XattrHydrated)

	// Pinning directory via xattr recursively pins and hydrates all children on sync pass.
	require.NoError(t, unix.Setxattr(dirPath, fuseplat.XattrPin, []byte("pinned"), 0))
	require.NoError(t, eng.SyncOnce(context.Background()))

	assert.Equal(t, "true", getXattr(t, f1Path, fuseplat.XattrHydrated))
	assert.Equal(t, "true", getXattr(t, f2Path, fuseplat.XattrHydrated))
	assert.Equal(t, "pinned", getXattr(t, f1Path, fuseplat.XattrPin))

	// Both files are now readable offline.
	tf.offline.Store(true)
	got1, err := os.ReadFile(f1Path)
	require.NoError(t, err)
	assert.Equal(t, "file-one-data", string(got1))
	tf.offline.Store(false)

	// Live dehydrate on clean f1.txt frees disk space and invalidates kernel page cache.
	handled, err := fuseplat.DehydrateLive(f1Path)
	require.True(t, handled)
	require.NoError(t, err)
	assert.Equal(t, "0", getXattr(t, f1Path, fuseplat.XattrOnDisk))
	assert.Equal(t, "placeholder", getXattr(t, f1Path, fuseplat.XattrStatus))

	// Give async NotifyContent a brief moment to drop kernel page cache, then verify offline read fails!
	time.Sleep(50 * time.Millisecond)
	tf.offline.Store(true)
	_, err = os.ReadFile(f1Path)
	require.Error(t, err, "dehydrated file should not serve stale kernel page cache offline")
	tf.offline.Store(false)

	// Make f2.txt dirty -> live dehydrate must refuse with cfapi.ErrDirty.
	require.NoError(t, os.WriteFile(f2Path, []byte("dirty-unsynced"), 0o644))
	handled, err = fuseplat.DehydrateLive(f2Path)
	require.True(t, handled)
	require.ErrorIs(t, err, cfapi.ErrDirty)

	// Sync f2.txt so it becomes clean, then unpin the folder via xattr -> dehydrates cleanly!
	require.NoError(t, eng.SyncOnce(context.Background()))
	require.NoError(t, unix.Setxattr(dirPath, fuseplat.XattrPin, []byte("unpinned"), 0))
	require.NoError(t, eng.SyncOnce(context.Background()))

	assert.Equal(t, "0", getXattr(t, f2Path, fuseplat.XattrOnDisk))
	assert.Equal(t, "unspecified", getXattr(t, dirPath, fuseplat.XattrPin))

	// Stop mount and verify unregister safety refuses while unhydrated placeholders exist.
	stop()

	plat := fuseplat.New(fuseplat.Options{StateDir: stateDir})
	defer func() { _ = plat.Close() }()
	err = engine.UnregisterRoot(context.Background(), mountDir, stateDir, true, false, plat)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unhydrated")

	// Force unregister succeeds and cleans up stateDir.
	require.NoError(t, engine.UnregisterRoot(context.Background(), mountDir, stateDir, true, true, plat))
	_, err = os.Stat(stateDir)
	assert.True(t, os.IsNotExist(err))
}

func TestFUSEOfflineStartupWithLazyRemote(t *testing.T) {
	requireFUSE(t)

	tf := newToggleableFs(t, "fuse-lazy-offline-startup")
	mod := time.Now().UTC().Add(-5 * time.Minute).Truncate(time.Second)
	putRemoteDirect(t, tf.Fs, "doc.txt", []byte("initial-cloud"), mod)

	root := t.TempDir()
	mountDir := filepath.Join(root, "mnt")
	stateDir := filepath.Join(root, "state")

	// First mount online, sync, and hydrate doc.txt, then stop.
	eng, stop := startMountedEngine(t, tf, mountDir, stateDir, 64*1024)
	require.NoError(t, eng.SyncOnce(context.Background()))
	got, err := os.ReadFile(filepath.Join(mountDir, "doc.txt"))
	require.NoError(t, err)
	assert.Equal(t, "initial-cloud", string(got))
	stop()

	// Second startup while completely offline: RemoteFactory fails with EOF (simulating OneDrive root EOF).
	var remoteOnline atomic.Bool
	plat := fuseplat.New(fuseplat.Options{
		StateDir:  stateDir,
		ChunkSize: 64 * 1024,
	})
	eng2, err := engine.NewEngine(engine.Config{
		RemoteSpec:   ":memory:test",
		LocalPath:    mountDir,
		StateDir:     stateDir,
		PollInterval: 30 * time.Minute,
		WriteBack:    0,
		ChangeGrace:  0,
		Platform:     plat,
		RemoteFactory: func(context.Context) (fs.Fs, error) {
			if !remoteOnline.Load() {
				return nil, io.EOF
			}
			return tf, nil
		},
	}, nil)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- eng2.Run(ctx)
	}()
	defer func() {
		cancel()
		assert.NoError(t, <-runDone)
		assert.NoError(t, eng2.Close())
	}()

	// Mount must become usable immediately despite RemoteFactory returning EOF.
	deadline := time.Now().Add(5 * time.Second)
	buf := make([]byte, 64)
	mounted := false
	for time.Now().Before(deadline) {
		if _, err := unix.Getxattr(mountDir, fuseplat.XattrStatus, buf); err == nil {
			mounted = true
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	require.True(t, mounted, "FUSE should mount even when remote is unreachable at startup")

	// Read and edit hydrated file offline, plus create a new offline file.
	got, err = os.ReadFile(filepath.Join(mountDir, "doc.txt"))
	require.NoError(t, err)
	assert.Equal(t, "initial-cloud", string(got))
	require.NoError(t, os.WriteFile(filepath.Join(mountDir, "doc.txt"), []byte("edited-offline-startup"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(mountDir, "created.txt"), []byte("new-offline"), 0o644))

	// Bring remote back online: engine retry automatically connects RemoteFactory and syncs!
	remoteOnline.Store(true)
	require.Eventually(t, func() bool {
		b1, ok1 := readRemoteDirect(t, tf.Fs, "doc.txt")
		b2, ok2 := readRemoteDirect(t, tf.Fs, "created.txt")
		return ok1 && ok2 && string(b1) == "edited-offline-startup" && string(b2) == "new-offline"
	}, 10*time.Second, 100*time.Millisecond)
}

func TestFUSERenameFlagsOpenUnlinkedSymlinksAndCaseInsensitive(t *testing.T) {
	requireFUSE(t)

	tf := newToggleableFs(t, "fuse-posix-symlinks-ci")
	tf.features.CaseInsensitive = true
	mod := time.Now().UTC().Add(-2 * time.Minute).Truncate(time.Second)
	putRemoteDirect(t, tf.Fs, "RemoteLink.rclonelink", []byte("../target/doc.txt"), mod)
	putRemoteDirect(t, tf.Fs, "A.txt", []byte("alpha"), mod)

	root := t.TempDir()
	mountDir := filepath.Join(root, "mnt")
	stateDir := filepath.Join(root, "state")

	plat := fuseplat.New(fuseplat.Options{
		StateDir:  stateDir,
		ChunkSize: 64 * 1024,
	})
	eng, err := engine.NewEngine(engine.Config{
		RemoteSpec:   ":memory:fuse-posix-symlinks-ci",
		LocalPath:    mountDir,
		StateDir:     stateDir,
		PollInterval: time.Hour,
		WriteBack:    0,
		ChangeGrace:  0,
		Links:        true,
		Platform:     plat,
	}, tf)
	require.NoError(t, err)
	reg := cfapi.Registration{Path: mountDir, RootID: "test-posix", DisplayName: "test", Version: "dev"}
	require.NoError(t, plat.EnsureRegistered(context.Background(), reg))
	conn, err := plat.Connect(context.Background(), mountDir, func(ctx context.Context, req cfapi.FetchRequest) error {
		return nil
	})
	require.NoError(t, err)
	defer func() {
		_ = conn.Close()
		_ = eng.Close()
	}()

	require.NoError(t, eng.SyncOnce(context.Background()))

	// 1. Remote .rclonelink projected as a real POSIX symlink.
	target, err := os.Readlink(filepath.Join(mountDir, "RemoteLink"))
	require.NoError(t, err)
	assert.Equal(t, "../target/doc.txt", target)

	// 2. Local symlink uploads as .rclonelink on remote.
	require.NoError(t, os.Symlink("A.txt", filepath.Join(mountDir, "local_sym")))
	require.NoError(t, eng.SyncOnce(context.Background()))
	rawLink, ok := readRemoteDirect(t, tf.Fs, "local_sym.rclonelink")
	require.True(t, ok)
	assert.Equal(t, "A.txt", string(rawLink))

	// 3. Hard links explicitly return ENOTSUP.
	err = os.Link(filepath.Join(mountDir, "A.txt"), filepath.Join(mountDir, "hard.txt"))
	require.Error(t, err)
	assert.True(t, errors.Is(err, syscall.ENOTSUP) || errors.Is(err, syscall.EOPNOTSUPP))

	// 4. Case-insensitive remote prevents colliding creation on Linux.
	_, err = os.OpenFile(filepath.Join(mountDir, "a.txt"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	require.Error(t, err)
	assert.True(t, errors.Is(err, os.ErrExist) || errors.Is(err, syscall.EEXIST))

	// 5. Real renameat2 RENAME_NOREPLACE and RENAME_EXCHANGE flags.
	p1 := filepath.Join(mountDir, "one.txt")
	p2 := filepath.Join(mountDir, "two.txt")
	require.NoError(t, os.WriteFile(p1, []byte("ONE"), 0o644))
	require.NoError(t, os.WriteFile(p2, []byte("TWO"), 0o644))

	err = unix.Renameat2(unix.AT_FDCWD, p1, unix.AT_FDCWD, p2, unix.RENAME_NOREPLACE)
	require.ErrorIs(t, err, syscall.EEXIST)
	got2, err := os.ReadFile(p2)
	require.NoError(t, err)
	assert.Equal(t, "TWO", string(got2))

	err = unix.Renameat2(unix.AT_FDCWD, p1, unix.AT_FDCWD, p2, unix.RENAME_EXCHANGE)
	require.ErrorIs(t, err, syscall.EINVAL)

	// 6. Real POSIX open-unlinked: open -> unlink -> write -> read -> fstat -> close.
	ouPath := filepath.Join(mountDir, "ephemeral.tmp")
	f, err := os.OpenFile(ouPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	require.NoError(t, err)
	require.NoError(t, os.Remove(ouPath))

	_, err = f.Write([]byte("open-unlinked-payload"))
	require.NoError(t, err)
	info, err := f.Stat()
	require.NoError(t, err)
	assert.Equal(t, int64(21), info.Size())

	buf := make([]byte, 21)
	n, err := f.ReadAt(buf, 0)
	require.NoError(t, err)
	assert.Equal(t, 21, n)
	assert.Equal(t, "open-unlinked-payload", string(buf))
	require.NoError(t, f.Close())
}

type brokenRangeFs struct {
	fs.Fs
}

func (f *brokenRangeFs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	o, err := f.Fs.NewObject(ctx, remote)
	if err != nil {
		return nil, err
	}
	return &brokenRangeObj{Object: o}, nil
}

type brokenRangeObj struct {
	fs.Object
}

func (o *brokenRangeObj) Open(ctx context.Context, _ ...fs.OpenOption) (io.ReadCloser, error) {
	// Deliberately ignore RangeOption and return the entire object.
	return o.Object.Open(ctx)
}

func TestFUSEBrokenRangeFallbackAndLRUEviction(t *testing.T) {
	requireFUSE(t)

	ctx := context.Background()
	memFs, err := fs.NewFs(ctx, ":memory:fuse-broken-range-lru")
	require.NoError(t, err)

	mod := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	bigPayload := bytes.Repeat([]byte("0123456789ABCDEF"), 16*1024) // 256 KiB
	putRemoteDirect(t, memFs, "f1.bin", bigPayload, mod)
	putRemoteDirect(t, memFs, "f2.bin", bigPayload, mod)

	root := t.TempDir()
	mountDir := filepath.Join(root, "mnt")
	stateDir := filepath.Join(root, "state")

	// CacheMaxSize = 300 KiB (< 512 KiB of f1+f2), chunkSize = 64 KiB.
	plat := fuseplat.New(fuseplat.Options{
		StateDir:     stateDir,
		ChunkSize:    64 * 1024,
		CacheMaxSize: 300 * 1024,
	})
	eng, err := engine.NewEngine(engine.Config{
		RemoteSpec:   ":memory:fuse-broken-range-lru",
		LocalPath:    mountDir,
		StateDir:     stateDir,
		PollInterval: time.Hour,
		WriteBack:    0,
		ChangeGrace:  0,
		CacheMaxSize: 300 * 1024,
		Platform:     plat,
	}, &brokenRangeFs{Fs: memFs})
	require.NoError(t, err)

	runCtx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- eng.Run(runCtx) }()
	defer func() {
		cancel()
		assert.NoError(t, <-runDone)
		assert.NoError(t, eng.Close())
	}()

	// Wait for mount and initial sync.
	f1Path := filepath.Join(mountDir, "f1.bin")
	f2Path := filepath.Join(mountDir, "f2.bin")
	require.Eventually(t, func() bool {
		_, err := os.Stat(f1Path)
		return err == nil
	}, 5*time.Second, 20*time.Millisecond)

	// Reading middle of f1.bin triggers broken-range detection -> automatic fallback to full hydration.
	f1, err := os.Open(f1Path)
	require.NoError(t, err)
	mid := make([]byte, 4096)
	_, err = f1.ReadAt(mid, 100*1024)
	require.NoError(t, err)
	assert.Equal(t, bigPayload[100*1024:100*1024+4096], mid)
	require.NoError(t, f1.Close())

	// Reading f2.bin brings total cache to 512 KiB > 300 KiB -> LRU evicts f1.bin automatically!
	time.Sleep(10 * time.Millisecond)
	got2, err := os.ReadFile(f2Path)
	require.NoError(t, err)
	assert.Equal(t, bigPayload, got2)

	require.Eventually(t, func() bool {
		return plat.OnDiskBytes(mountDir) <= 300*1024
	}, 5*time.Second, 50*time.Millisecond)
	assert.Equal(t, "0", getXattr(t, f1Path, fuseplat.XattrOnDisk), "older f1.bin should be evicted by LRU")
}

func TestFUSEBusyUnmountFallsBackToLazy(t *testing.T) {
	requireFUSE(t)

	ctx := context.Background()
	memFs, err := fs.NewFs(ctx, ":memory:fuse-busy-unmount")
	require.NoError(t, err)
	putRemoteDirect(t, memFs, "a.txt", []byte("hello"), time.Now().UTC().Truncate(time.Second))

	root := t.TempDir()
	mountDir := filepath.Join(root, "mnt")
	stateDir := filepath.Join(root, "state")

	plat := fuseplat.New(fuseplat.Options{StateDir: stateDir})
	eng, err := engine.NewEngine(engine.Config{
		RemoteSpec:   ":memory:fuse-busy-unmount",
		LocalPath:    mountDir,
		StateDir:     stateDir,
		PollInterval: time.Hour,
		Platform:     plat,
	}, memFs)
	require.NoError(t, err)
	defer func() { _ = eng.Close() }()

	runCtx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- eng.Run(runCtx) }()

	filePath := filepath.Join(mountDir, "a.txt")
	require.Eventually(t, func() bool {
		_, err := os.Stat(filePath)
		return err == nil
	}, 5*time.Second, 20*time.Millisecond)

	// Hold an open directory handle inside the mountpoint so normal unmount returns EBUSY.
	dirFD, err := os.Open(mountDir)
	require.NoError(t, err)
	defer func() { _ = dirFD.Close() }()

	cancel()
	select {
	case rerr := <-runDone:
		require.NoError(t, rerr)
	case <-time.After(10 * time.Second):
		t.Fatal("Engine.Run hung while unmounting busy FUSE mountpoint")
	}

	// Even before dirFD is closed, the mountpoint must be cleanly detached (no ENOTCONN).
	_, err = os.ReadDir(mountDir)
	require.NoError(t, err)
	require.NoError(t, dirFD.Close())
}

func TestFUSEExternalUnmountStopsEngine(t *testing.T) {
	requireFUSE(t)

	var fusermountBin string
	for _, name := range []string{"fusermount3", "fusermount"} {
		if p, err := exec.LookPath(name); err == nil {
			fusermountBin = p
			break
		}
	}
	if fusermountBin == "" {
		t.Skip("fusermount not found")
	}

	ctx := context.Background()
	memFs, err := fs.NewFs(ctx, ":memory:fuse-external-unmount")
	require.NoError(t, err)
	putRemoteDirect(t, memFs, "a.txt", []byte("hello"), time.Now().UTC().Truncate(time.Second))

	root := t.TempDir()
	mountDir := filepath.Join(root, "mnt")
	stateDir := filepath.Join(root, "state")

	plat := fuseplat.New(fuseplat.Options{StateDir: stateDir})
	eng, err := engine.NewEngine(engine.Config{
		RemoteSpec:   ":memory:fuse-external-unmount",
		LocalPath:    mountDir,
		StateDir:     stateDir,
		PollInterval: time.Hour,
		Platform:     plat,
	}, memFs)
	require.NoError(t, err)
	defer func() { _ = eng.Close() }()

	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- eng.Run(runCtx) }()

	require.Eventually(t, func() bool {
		_, err := os.Stat(filepath.Join(mountDir, "a.txt"))
		return err == nil
	}, 5*time.Second, 20*time.Millisecond)

	out, err := exec.Command(fusermountBin, "-u", mountDir).CombinedOutput()
	require.NoError(t, err, "external unmount failed: %s", string(out))

	select {
	case rerr := <-runDone:
		require.NoError(t, rerr)
	case <-time.After(5 * time.Second):
		t.Fatal("Engine.Run did not exit after external FUSE unmount")
	}
}

func TestFUSEMountOptionsAndPeriodicMaxAgeEviction(t *testing.T) {
	requireFUSE(t)

	// Verify mutually exclusive AllowOther + AllowRoot fails cleanly.
	badPlat := fuseplat.New(fuseplat.Options{
		StateDir:   filepath.Join(t.TempDir(), "bad-state"),
		AllowOther: true,
		AllowRoot:  true,
	})
	defer func() { _ = badPlat.Close() }()
	badMount := filepath.Join(t.TempDir(), "bad-mnt")
	require.NoError(t, os.MkdirAll(badMount, 0o755))
	require.NoError(t, badPlat.EnsureRegistered(context.Background(), cfapi.Registration{
		Path: badMount, RootID: "bad-root", DisplayName: "bad", Version: "dev",
	}))
	_, err := badPlat.Connect(context.Background(), badMount, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "mutually exclusive")

	ctx := context.Background()
	memFs, err := fs.NewFs(ctx, ":memory:fuse-opts-maxage")
	require.NoError(t, err)
	now := time.Now().UTC().Truncate(time.Second)
	putRemoteDirect(t, memFs, "sub/doc.txt", bytes.Repeat([]byte("A"), 4096), now)

	root := t.TempDir()
	mountDir := filepath.Join(root, "mnt")
	stateDir := filepath.Join(root, "state")

	const customDevName = "myremote:custom-path"
	plat := fuseplat.New(fuseplat.Options{
		StateDir:          stateDir,
		DeviceName:        customDevName,
		DirPerms:          0o750,
		FilePerms:         0o640,
		CacheMaxSize:      0,
		CacheMaxAge:       250 * time.Millisecond,
		CachePollInterval: 50 * time.Millisecond,
	})
	eng, err := engine.NewEngine(engine.Config{
		RemoteSpec:   ":memory:fuse-opts-maxage",
		LocalPath:    mountDir,
		StateDir:     stateDir,
		PollInterval: 0,
		CacheMaxSize: 0,
		Platform:     plat,
	}, memFs)
	require.NoError(t, err)
	defer func() { _ = eng.Close() }()

	runCtx, cancel := context.WithCancel(ctx)
	runDone := make(chan error, 1)
	go func() { runDone <- eng.Run(runCtx) }()
	defer func() {
		cancel()
		require.NoError(t, <-runDone)
	}()

	docPath := filepath.Join(mountDir, "sub", "doc.txt")
	require.Eventually(t, func() bool {
		_, err := os.Stat(docPath)
		return err == nil
	}, 5*time.Second, 20*time.Millisecond)

	// Custom FsName is reflected in /proc/self/mountinfo.
	mountInfo, err := os.ReadFile("/proc/self/mountinfo")
	require.NoError(t, err)
	assert.Contains(t, string(mountInfo), customDevName)

	// Custom DirPerms / FilePerms apply to remote-projected placeholders.
	subInfo, err := os.Stat(filepath.Join(mountDir, "sub"))
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o750), subInfo.Mode().Perm())
	docInfo, err := os.Stat(docPath)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o640), docInfo.Mode().Perm())

	// Explicit chmod persists on top of default permissions.
	require.NoError(t, os.Chmod(docPath, 0o600))
	docInfo, err = os.Stat(docPath)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), docInfo.Mode().Perm())

	// Reading hydrates the file, and periodic CacheMaxAge eviction dehydrates it automatically.
	got, err := os.ReadFile(docPath)
	require.NoError(t, err)
	assert.Len(t, got, 4096)

	require.Eventually(t, func() bool {
		return getXattr(t, docPath, fuseplat.XattrOnDisk) == "0"
	}, 5*time.Second, 50*time.Millisecond, "idle clean hydrated file should be dehydrated after CacheMaxAge")
}

func TestFUSERemoteModifiedWhileDehydratedOrPartialRecoversOnReadAndHydrate(t *testing.T) {
	if _, err := os.Stat("/dev/fuse"); err != nil {
		t.Skip("/dev/fuse unavailable")
	}

	ctx := context.Background()
	remoteDir := filepath.Join(t.TempDir(), "remote")
	require.NoError(t, os.MkdirAll(remoteDir, 0o755))
	localRemoteFs, err := fs.NewFs(ctx, remoteDir)
	require.NoError(t, err)

	t1 := time.Now().UTC().Add(-2 * time.Minute).Truncate(time.Second)
	t2 := time.Now().UTC().Truncate(time.Second)

	// File A: dehydrated locally (0 bytes on disk), then modified remotely to a different size.
	aV1 := bytes.Repeat([]byte("A"), 128*1024)
	aV2 := bytes.Repeat([]byte("X"), 96*1024)
	// File B: partially hydrated locally (first 32 KiB on disk), then modified remotely to a larger size.
	bV1 := bytes.Repeat([]byte("B"), 128*1024)
	bV2 := append(bytes.Repeat([]byte("Y"), 64*1024), bytes.Repeat([]byte("Z"), 128*1024)...)
	// File C: partially hydrated locally with an open handle, then modified remotely to a shorter file.
	cV1 := bytes.Repeat([]byte("C"), 128*1024)
	cV2 := bytes.Repeat([]byte("W"), 64*1024)

	putRemoteDirect(t, localRemoteFs, "dehydrated.bin", aV1, t1)
	putRemoteDirect(t, localRemoteFs, "partial_grow.bin", bV1, t1)
	putRemoteDirect(t, localRemoteFs, "partial_shrink.bin", cV1, t1)

	root := t.TempDir()
	mountDir := filepath.Join(root, "mnt")
	stateDir := filepath.Join(root, "state")

	plat := fuseplat.New(fuseplat.Options{
		StateDir:     stateDir,
		ChunkSize:    32 * 1024,
		CacheMaxSize: 0,
	})
	eng, err := engine.NewEngine(engine.Config{
		RemoteSpec:   remoteDir,
		LocalPath:    mountDir,
		StateDir:     stateDir,
		PollInterval: 0, // disable background polling so recovery must happen on-demand
		CacheMaxSize: 0,
		Platform:     plat,
	}, localRemoteFs)
	require.NoError(t, err)
	defer func() { _ = eng.Close() }()

	runCtx, cancel := context.WithCancel(ctx)
	runDone := make(chan error, 1)
	go func() { runDone <- eng.Run(runCtx) }()
	defer func() {
		cancel()
		require.NoError(t, <-runDone)
	}()

	aPath := filepath.Join(mountDir, "dehydrated.bin")
	bPath := filepath.Join(mountDir, "partial_grow.bin")
	cPath := filepath.Join(mountDir, "partial_shrink.bin")

	require.Eventually(t, func() bool {
		_, e1 := os.Stat(aPath)
		_, e2 := os.Stat(bPath)
		_, e3 := os.Stat(cPath)
		return e1 == nil && e2 == nil && e3 == nil
	}, 5*time.Second, 20*time.Millisecond)

	// Partially hydrate B (only first 32 KiB) and C (keep open handle to verify cached FD invalidation).
	fb, err := os.Open(bPath)
	require.NoError(t, err)
	buf := make([]byte, 4096)
	_, err = fb.ReadAt(buf, 0)
	require.NoError(t, err)
	require.NoError(t, fb.Close())
	assert.Equal(t, "partial", getXattr(t, bPath, fuseplat.XattrStatus))

	fc, err := os.Open(cPath)
	require.NoError(t, err)
	defer func() { _ = fc.Close() }()
	_, err = fc.ReadAt(buf, 0)
	require.NoError(t, err)
	assert.Equal(t, "partial", getXattr(t, cPath, fuseplat.XattrStatus))
	assert.Equal(t, "placeholder", getXattr(t, aPath, fuseplat.XattrStatus))

	// Modify all three files directly on the remote without running SyncOnce.
	putRemoteDirect(t, localRemoteFs, "dehydrated.bin", aV2, t2)
	putRemoteDirect(t, localRemoteFs, "partial_grow.bin", bV2, t2)
	putRemoteDirect(t, localRemoteFs, "partial_shrink.bin", cV2, t2)

	// 1. Hydrating dehydrated.bin must recover from remote change and fetch aV2 cleanly.
	require.NoError(t, eng.Hydrate(ctx, "dehydrated.bin"))
	gotA, err := os.ReadFile(aPath)
	require.NoError(t, err)
	assert.Equal(t, aV2, gotA)

	// 2. Hydrating partial_grow.bin must discard stale partial v1 bytes and return bV2.
	require.NoError(t, eng.Hydrate(ctx, "partial_grow.bin"))
	gotB, err := os.ReadFile(bPath)
	require.NoError(t, err)
	assert.Equal(t, bV2, gotB)

	// 3. Reading past the new EOF on ALREADY-OPEN handle fc detects the remote shrink even with
	// a warm objCache, refreshes the placeholder, invalidates stale cached FD and page cache, and updates size.
	tail := make([]byte, 4096)
	_, _ = fc.ReadAt(tail, 96*1024)

	// After async NotifyContent drops the kernel page cache and inode attrs, size is 64 KiB,
	// reading past 64 KiB returns io.EOF, and reading offset 0 via fc returns cV2 (not cV1).
	require.Eventually(t, func() bool {
		fi, serr := os.Stat(cPath)
		if serr != nil || fi.Size() != int64(len(cV2)) {
			return false
		}
		head := make([]byte, 4096)
		rn, rerr := fc.ReadAt(head, 0)
		return rerr == nil && rn == len(head) && bytes.Equal(cV2[:len(head)], head)
	}, 3*time.Second, 25*time.Millisecond, "open handle should observe refreshed cV2 bytes and updated size")

	n, err := fc.ReadAt(tail, 96*1024)
	assert.Equal(t, 0, n)
	assert.ErrorIs(t, err, io.EOF)

	gotC, err := os.ReadFile(cPath)
	require.NoError(t, err)
	assert.Equal(t, cV2, gotC)
}
