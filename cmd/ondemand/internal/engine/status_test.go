package engine

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/rclone/rclone/cmd/ondemand/internal/cfapi"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/accounting"
	"github.com/rclone/rclone/fs/object"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStatusInMemoryWhileRunningAndReadStatusOffline(t *testing.T) {
	ctx := context.Background()
	f, err := fs.NewFs(ctx, ":memory:ondemand-status-running")
	require.NoError(t, err)

	localDir := filepath.Join(t.TempDir(), "sync")
	stateDir := filepath.Join(t.TempDir(), "state")
	plat := newFakePlatform()
	plat.putOrdinary("hello.txt", []byte("hello live status"), time.Now().UTC())

	eng, err := NewEngine(Config{
		RemoteSpec: ":memory:ondemand-status-running",
		LocalPath:  localDir,
		StateDir:   stateDir,
		Platform:   plat,
	}, f)
	require.NoError(t, err)

	// Live status is served directly from memory without writing status.json to disk.
	snap := eng.Status()
	assert.True(t, snap.Running)
	assert.Equal(t, os.Getpid(), snap.PID)
	assert.Equal(t, "idle", snap.Phase)
	assert.Equal(t, ":memory:ondemand-status-running", snap.Remote)
	_, statErr := os.Stat(filepath.Join(stateDir, "status.json"))
	assert.ErrorIs(t, statErr, os.ErrNotExist)

	// Offline ReadStatus while Engine holds state.lock must fail immediately with ErrLocked and guide to RC.
	_, err = ReadStatus(stateDir)
	require.ErrorIs(t, err, ErrLocked)
	assert.Contains(t, err.Error(), "ondemand/status")

	// Run a sync pass and check tracked counts & LastSync updated in memory only.
	require.NoError(t, eng.SyncOnce(ctx))
	snap = eng.Status()
	assert.True(t, snap.Running)
	assert.Equal(t, 1, snap.TrackedFiles)
	assert.False(t, snap.LastSync.IsZero())
	assert.False(t, snap.ResyncPending)
	_, statErr = os.Stat(filepath.Join(stateDir, "status.json"))
	assert.ErrorIs(t, statErr, os.ErrNotExist)

	// Close engine and verify ReadStatus reports stopped with persisted counts from state.db.
	require.NoError(t, eng.Close())
	stopped, err := ReadStatus(stateDir)
	require.NoError(t, err)
	assert.False(t, stopped.Running)
	assert.Equal(t, 0, stopped.PID)
	assert.Equal(t, "stopped", stopped.Phase)
	assert.Equal(t, 1, stopped.TrackedFiles)
	_, statErr = os.Stat(filepath.Join(stateDir, "status.json"))
	assert.ErrorIs(t, statErr, os.ErrNotExist)
}

func TestEngineStatusDuringActiveUploadAndHydrate(t *testing.T) {
	ctx := context.Background()
	memFs, err := fs.NewFs(ctx, ":memory:ondemand-status-active")
	require.NoError(t, err)

	uploadStarted := make(chan struct{})
	releaseUpload := make(chan struct{})
	hydrateStarted := make(chan struct{})
	releaseHydrate := make(chan struct{})

	blockingFs := &blockingTestFs{
		Fs:             memFs,
		uploadStarted:  uploadStarted,
		releaseUpload:  releaseUpload,
		hydrateStarted: hydrateStarted,
		releaseHydrate: releaseHydrate,
	}

	localDir := filepath.Join(t.TempDir(), "sync")
	stateDir := filepath.Join(t.TempDir(), "state")
	plat := newFakePlatform()
	payload := bytes.Repeat([]byte("A"), 4096)
	plat.putOrdinary("up.bin", payload, time.Now().UTC())

	// Also seed a remote file to test hydration tracking.
	remoteBody := bytes.Repeat([]byte("B"), 2048)
	_, err = memFs.Put(ctx, bytes.NewReader(remoteBody), object.NewStaticObjectInfo("down.bin", time.Now().UTC(), int64(len(remoteBody)), true, nil, nil))
	require.NoError(t, err)

	eng, err := NewEngine(Config{
		RemoteSpec: ":memory:ondemand-status-active",
		LocalPath:  localDir,
		StateDir:   stateDir,
		Platform:   plat,
	}, blockingFs)
	require.NoError(t, err)
	defer func() { _ = eng.Close() }()

	// Start SyncOnce in background; wait until upload is in flight.
	syncDone := make(chan error, 1)
	go func() {
		syncDone <- eng.SyncOnce(ctx)
	}()

	<-uploadStarted
	snap := eng.Status()
	assert.True(t, snap.Running)
	assert.Equal(t, "syncing", snap.Phase)
	require.Len(t, snap.Active, 1)
	assert.Equal(t, "upload", snap.Active[0].Operation)
	assert.Equal(t, "up.bin", snap.Active[0].RelPath)
	assert.Equal(t, int64(len(payload)), snap.Active[0].Size)
	_, statErr := os.Stat(filepath.Join(stateDir, "status.json"))
	assert.ErrorIs(t, statErr, os.ErrNotExist)

	close(releaseUpload)
	require.NoError(t, <-syncDone)

	// Now trigger an on-demand hydration and inspect active status mid-download.
	entry, ok, err := eng.Store().FindByPath("down.bin")
	require.NoError(t, err)
	require.True(t, ok)

	fetchDone := make(chan error, 1)
	go func() {
		fetchDone <- eng.handleFetch(ctx, cfapi.FetchRequest{
			RelPath:  entry.RelPath,
			Identity: entry.Identity,
			Size:     entry.Size,
			Offset:   0,
			Length:   entry.Size,
			Transfer: func(int64, []byte) error { return nil },
		})
	}()

	<-hydrateStarted
	snap = eng.Status()
	require.Len(t, snap.Active, 1)
	assert.Equal(t, "hydrate", snap.Active[0].Operation)
	assert.Equal(t, "down.bin", snap.Active[0].RelPath)
	assert.Equal(t, int64(len(remoteBody)), snap.Active[0].Size)

	close(releaseHydrate)
	require.NoError(t, <-fetchDone)

	// After completion, no active transfers remain and accounting recorded both transfers.
	snap = eng.Status()
	assert.Empty(t, snap.Active)
	stats := accounting.Stats(ctx)
	assert.GreaterOrEqual(t, stats.GetTransfers(), int64(2))
}

func TestReadStatusOfflineFromStateDB(t *testing.T) {
	localDir := filepath.Join(t.TempDir(), "sync")
	stateDir := filepath.Join(t.TempDir(), "state")

	store, err := Open(stateDir, "remote:path", localDir, 123, false)
	require.NoError(t, err)
	require.NoError(t, store.PutBase(BaseEntry{ItemID: "1", RelPath: "a.txt", Size: 10}))
	require.NoError(t, store.Close())

	snap, err := ReadStatus(stateDir)
	require.NoError(t, err)
	assert.False(t, snap.Running)
	assert.Equal(t, "stopped", snap.Phase)
	assert.Equal(t, "remote:path", snap.Remote)
	assert.Equal(t, 1, snap.TrackedFiles)
}

func TestStatusTrackerCalculatesTransferSpeedWithoutDiskWrites(t *testing.T) {
	dir := t.TempDir()
	tr := newStatusTracker(dir, Meta{RootID: "r1", Remote: "rem:", LocalPath: "/tmp/local"}, 1, 0)

	id := tr.startActive("hydrate", "big.bin", "", 10<<20)
	// Backdate lastSampleTime so updateActiveBytes computes a deterministic speed without sleeping.
	tr.mu.Lock()
	cur := tr.active[id]
	cur.lastSampleTime = time.Now().UTC().Add(-time.Second)
	cur.transfer.StartedAt = cur.lastSampleTime
	tr.active[id] = cur
	tr.mu.Unlock()

	tr.updateActiveBytes(id, 2<<20)
	snap := tr.snapshot()
	require.Len(t, snap.Active, 1)
	assert.Equal(t, int64(2<<20), snap.Active[0].Bytes)
	assert.InDelta(t, float64(2<<20), float64(snap.Active[0].BytesPerSec), float64(512<<10))

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	assert.Empty(t, entries)
}

type blockingTestFs struct {
	fs.Fs
	uploadStarted  chan struct{}
	releaseUpload  chan struct{}
	hydrateStarted chan struct{}
	releaseHydrate chan struct{}
}

func (b *blockingTestFs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	if src.Remote() == "up.bin" {
		close(b.uploadStarted)
		<-b.releaseUpload
	}
	return b.Fs.Put(ctx, in, src, options...)
}

func (b *blockingTestFs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	obj, err := b.Fs.NewObject(ctx, remote)
	if err != nil {
		return nil, err
	}
	if remote == "down.bin" {
		return &blockingTestObj{
			Object:         obj,
			hydrateStarted: b.hydrateStarted,
			releaseHydrate: b.releaseHydrate,
		}, nil
	}
	return obj, nil
}

type blockingTestObj struct {
	fs.Object
	hydrateStarted chan struct{}
	releaseHydrate chan struct{}
}

func (b *blockingTestObj) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	close(b.hydrateStarted)
	<-b.releaseHydrate
	return b.Object.Open(ctx, options...)
}
