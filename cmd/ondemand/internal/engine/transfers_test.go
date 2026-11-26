package engine

import (
	"context"
	"fmt"
	"io"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rclone/rclone/cmd/ondemand/internal/cfapi"
	"github.com/rclone/rclone/fs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type concurrencyTracker struct {
	mu      sync.Mutex
	cur     int32
	peak    int32
	started int32
	target  int32
	reached chan struct{}
	release chan struct{}
	onEnter func()
}

func newConcurrencyTracker(target int32) *concurrencyTracker {
	return &concurrencyTracker{
		target:  target,
		reached: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (c *concurrencyTracker) enter(ctx context.Context) func() {
	c.mu.Lock()
	c.cur++
	if c.cur > c.peak {
		c.peak = c.cur
	}
	c.started++
	reached := c.target > 0 && c.cur == c.target
	reachedCh := c.reached
	releaseCh := c.release
	cb := c.onEnter
	c.mu.Unlock()

	if cb != nil {
		cb()
	}
	if reached {
		select {
		case <-reachedCh:
		default:
			close(reachedCh)
		}
	}
	if releaseCh != nil {
		select {
		case <-releaseCh:
		case <-ctx.Done():
		}
	}

	return func() {
		c.mu.Lock()
		c.cur--
		c.mu.Unlock()
	}
}

func (c *concurrencyTracker) peakCount() int32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.peak
}

func (c *concurrencyTracker) startedCount() int32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.started
}

type concurrencyTrackFs struct {
	fs.Fs
	putTracker    *concurrencyTracker
	openTracker   *concurrencyTracker
	moveTracker   *concurrencyTracker
	removeTracker *concurrencyTracker
	totalTracker  *concurrencyTracker
}

func (f *concurrencyTrackFs) Features() *fs.Features {
	ft := *f.Fs.Features()
	if f.moveTracker != nil {
		ft.Move = f.move
	}
	return &ft
}

func (f *concurrencyTrackFs) move(ctx context.Context, src fs.Object, remote string) (fs.Object, error) {
	if f.totalTracker != nil {
		defer f.totalTracker.enter(ctx)()
	}
	if f.moveTracker != nil {
		defer f.moveTracker.enter(ctx)()
	}
	rawSrc := src
	if wrapped, ok := src.(*concurrencyTrackObj); ok {
		rawSrc = wrapped.Object
	}
	rc, err := rawSrc.Open(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rc.Close() }()
	dst, err := f.Fs.Put(ctx, rc, newRenameInfo(rawSrc, remote))
	if err != nil {
		return nil, err
	}
	if err := rawSrc.Remove(ctx); err != nil {
		return nil, err
	}
	return dst, nil
}

type renameObjectInfo struct {
	fs.ObjectInfo
	remote string
}

func newRenameInfo(src fs.ObjectInfo, remote string) fs.ObjectInfo {
	return &renameObjectInfo{ObjectInfo: src, remote: remote}
}

func (r *renameObjectInfo) Remote() string { return r.remote }

func (f *concurrencyTrackFs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	if f.totalTracker != nil {
		defer f.totalTracker.enter(ctx)()
	}
	if f.putTracker != nil {
		defer f.putTracker.enter(ctx)()
	}
	return f.Fs.Put(ctx, in, src, options...)
}

func (f *concurrencyTrackFs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	obj, err := f.Fs.NewObject(ctx, remote)
	if err != nil {
		return nil, err
	}
	if f.openTracker == nil && f.removeTracker == nil && f.totalTracker == nil {
		return obj, nil
	}
	return &concurrencyTrackObj{
		Object:        obj,
		openTracker:   f.openTracker,
		removeTracker: f.removeTracker,
		totalTracker:  f.totalTracker,
	}, nil
}

type concurrencyTrackObj struct {
	fs.Object
	openTracker   *concurrencyTracker
	removeTracker *concurrencyTracker
	totalTracker  *concurrencyTracker
}

func (o *concurrencyTrackObj) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	if o.totalTracker != nil {
		defer o.totalTracker.enter(ctx)()
	}
	if o.openTracker != nil {
		defer o.openTracker.enter(ctx)()
	}
	return o.Object.Open(ctx, options...)
}

func (o *concurrencyTrackObj) Remove(ctx context.Context) error {
	if o.totalTracker != nil {
		defer o.totalTracker.enter(ctx)()
	}
	if o.removeTracker != nil {
		defer o.removeTracker.enter(ctx)()
	}
	return o.Object.Remove(ctx)
}

type hookPlatform struct {
	*fakePlatform
	onHydrate func(ctx context.Context, rootPath, relPath string) error
}

func (h *hookPlatform) Hydrate(ctx context.Context, rootPath, relPath string) error {
	if h.onHydrate != nil {
		return h.onHydrate(ctx, rootPath, relPath)
	}
	return h.fakePlatform.Hydrate(ctx, rootPath, relPath)
}

func TestFetchRespectsTransfersLimitAndContextCancel(t *testing.T) {
	ctx := context.Background()
	memFs, err := fs.NewFs(ctx, ":memory:ondemand-fetch-transfers")
	require.NoError(t, err)

	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	for i := range 7 {
		putRemoteFile(t, memFs, fmt.Sprintf("f%d.bin", i), []byte(fmt.Sprintf("payload-%d", i)), now)
	}

	openTracker := newConcurrencyTracker(2)
	wrapped := &concurrencyTrackFs{Fs: memFs, openTracker: openTracker}

	plat := newFakePlatform()
	localRoot := filepath.Join(t.TempDir(), "root")
	stateDir := filepath.Join(t.TempDir(), "state")

	eng, err := NewEngine(Config{
		RemoteSpec: ":memory:ondemand-fetch-transfers",
		LocalPath:  localRoot,
		StateDir:   stateDir,
		Platform:   plat,
	}, wrapped)
	require.NoError(t, err)
	defer func() { _ = eng.Close() }()
	require.NoError(t, plat.EnsureRegistered(ctx, cfapi.Registration{Path: localRoot, RootID: "r1"}))
	require.NoError(t, eng.SyncOnce(ctx))

	tctx, ci := fs.AddConfig(ctx)
	ci.Transfers = 2

	var wg sync.WaitGroup
	errs := make([]error, 6)
	for i := range 6 {
		entry, ok, ferr := eng.Store().FindByPath(fmt.Sprintf("f%d.bin", i))
		require.NoError(t, ferr)
		require.True(t, ok)

		wg.Add(1)
		go func(idx int, be BaseEntry) {
			defer wg.Done()
			errs[idx] = eng.handleFetch(tctx, cfapi.FetchRequest{
				RelPath:  be.RelPath,
				Identity: be.Identity,
				Size:     be.Size,
				Offset:   0,
				Length:   be.Size,
				Transfer: func(int64, []byte) error { return nil },
			})
		}(i, entry)
	}

	select {
	case <-openTracker.reached:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for 2 concurrent fetches")
	}

	// Give other goroutines time to attempt entering; peak must stay capped at 2.
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, int32(2), openTracker.peakCount(), "fetch concurrency must not exceed --transfers")
	assert.LessOrEqual(t, len(eng.Status().Active), 2, "active status entries must reflect --transfers cap")

	// A waiting fetch whose context is canceled must fail immediately without waiting for slots.
	entry6, ok, err := eng.Store().FindByPath("f6.bin")
	require.NoError(t, err)
	require.True(t, ok)
	cancelCtx, cancel := context.WithCancel(tctx)
	cancelDone := make(chan error, 1)
	go func() {
		cancelDone <- eng.handleFetch(cancelCtx, cfapi.FetchRequest{
			RelPath:  entry6.RelPath,
			Identity: entry6.Identity,
			Size:     entry6.Size,
			Offset:   0,
			Length:   entry6.Size,
			Transfer: func(int64, []byte) error { return nil },
		})
	}()
	time.Sleep(30 * time.Millisecond)
	cancel()
	select {
	case cerr := <-cancelDone:
		require.ErrorIs(t, cerr, context.Canceled)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for canceled fetch to abort")
	}

	close(openTracker.release)
	wg.Wait()
	for i, ferr := range errs {
		require.NoError(t, ferr, "fetch %d failed", i)
	}
	assert.Equal(t, int32(2), openTracker.peakCount())
}

func TestSharedTransfersLimitAcrossUploadAndDownload(t *testing.T) {
	ctx := context.Background()
	memFs, err := fs.NewFs(ctx, ":memory:ondemand-shared-transfers")
	require.NoError(t, err)

	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	putRemoteFile(t, memFs, "down.bin", []byte("download-body"), now)

	putStarted := make(chan string, 4)
	releaseUp0 := make(chan struct{})
	releaseUp1 := make(chan struct{})
	openStarted := make(chan struct{}, 1)

	var combinedCur, combinedPeak atomic.Int32
	bumpCombined := func() func() {
		c := combinedCur.Add(1)
		for {
			p := combinedPeak.Load()
			if c <= p || combinedPeak.CompareAndSwap(p, c) {
				break
			}
		}
		return func() { combinedCur.Add(-1) }
	}

	wrapped := &sharedLimitTestFs{
		Fs: memFs,
		onPut: func(remote string) {
			defer bumpCombined()()
			putStarted <- remote
			if remote == "up0.bin" {
				<-releaseUp0
			} else if remote == "up1.bin" {
				<-releaseUp1
			}
		},
		onOpen: func(remote string) {
			defer bumpCombined()()
			if remote == "down.bin" {
				select {
				case openStarted <- struct{}{}:
				default:
				}
			}
		},
	}

	plat := newFakePlatform()
	localRoot := filepath.Join(t.TempDir(), "root")
	stateDir := filepath.Join(t.TempDir(), "state")

	eng, err := NewEngine(Config{
		RemoteSpec: ":memory:ondemand-shared-transfers",
		LocalPath:  localRoot,
		StateDir:   stateDir,
		Platform:   plat,
	}, wrapped)
	require.NoError(t, err)
	defer func() { _ = eng.Close() }()
	require.NoError(t, plat.EnsureRegistered(ctx, cfapi.Registration{Path: localRoot, RootID: "r1"}))
	require.NoError(t, eng.SyncOnce(ctx))

	plat.putOrdinary("up0.bin", []byte("upload-0"), now)
	plat.putOrdinary("up1.bin", []byte("upload-1"), now)

	tctx, ci := fs.AddConfig(ctx)
	ci.Transfers = 2

	syncDone := make(chan error, 1)
	go func() {
		syncDone <- eng.SyncLocal(tctx)
	}()

	// Wait until both uploads hold the 2 transfer slots.
	for range 2 {
		select {
		case <-putStarted:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for uploads to start")
		}
	}

	entry, ok, err := eng.Store().FindByPath("down.bin")
	require.NoError(t, err)
	require.True(t, ok)

	fetchDone := make(chan error, 1)
	go func() {
		fetchDone <- eng.handleFetch(tctx, cfapi.FetchRequest{
			RelPath:  entry.RelPath,
			Identity: entry.Identity,
			Size:     entry.Size,
			Offset:   0,
			Length:   entry.Size,
			Transfer: func(int64, []byte) error { return nil },
		})
	}()

	// While both uploads occupy the 2 slots, the download must wait.
	select {
	case <-openStarted:
		t.Fatal("download started while both transfer slots were held by uploads")
	case <-time.After(80 * time.Millisecond):
	}

	// Releasing one upload frees a slot so the download can proceed immediately.
	close(releaseUp0)
	select {
	case <-openStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for download after one upload slot freed")
	}
	require.NoError(t, <-fetchDone)

	close(releaseUp1)
	require.NoError(t, <-syncDone)
	assert.Equal(t, int32(2), combinedPeak.Load(), "combined upload+download concurrency must not exceed --transfers")
}

type sharedLimitTestFs struct {
	fs.Fs
	onPut  func(remote string)
	onOpen func(remote string)
}

func (s *sharedLimitTestFs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	if s.onPut != nil {
		s.onPut(src.Remote())
	}
	return s.Fs.Put(ctx, in, src, options...)
}

func (s *sharedLimitTestFs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	obj, err := s.Fs.NewObject(ctx, remote)
	if err != nil {
		return nil, err
	}
	return &sharedLimitTestObj{Object: obj, onOpen: s.onOpen}, nil
}

type sharedLimitTestObj struct {
	fs.Object
	onOpen func(remote string)
}

func (o *sharedLimitTestObj) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	if o.onOpen != nil {
		o.onOpen(o.Object.Remote())
	}
	return o.Object.Open(ctx, options...)
}

func TestPinnedHydrationRespectsTransfersAndNoDeadlock(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)

	t.Run("parallel pinned hydration capped at transfers", func(t *testing.T) {
		memFs, err := fs.NewFs(ctx, ":memory:ondemand-pin-parallel")
		require.NoError(t, err)
		for i := range 6 {
			putRemoteFile(t, memFs, fmt.Sprintf("pin/f%d.txt", i), []byte(fmt.Sprintf("body-%d", i)), now)
		}

		tracker := newConcurrencyTracker(3)
		basePlat := newFakePlatform()
		plat := &hookPlatform{
			fakePlatform: basePlat,
			onHydrate: func(hctx context.Context, rootPath, relPath string) error {
				defer tracker.enter(hctx)()
				return basePlat.Hydrate(hctx, rootPath, relPath)
			},
		}

		localRoot := filepath.Join(t.TempDir(), "root")
		stateDir := filepath.Join(t.TempDir(), "state")
		eng, err := NewEngine(Config{
			RemoteSpec: ":memory:ondemand-pin-parallel",
			LocalPath:  localRoot,
			StateDir:   stateDir,
			Platform:   plat,
		}, memFs)
		require.NoError(t, err)
		defer func() { _ = eng.Close() }()
		require.NoError(t, plat.EnsureRegistered(ctx, cfapi.Registration{Path: localRoot, RootID: "r1"}))
		require.NoError(t, eng.SyncOnce(ctx))

		basePlat.setPin("pin", cfapi.PinPinned)

		tctx, ci := fs.AddConfig(ctx)
		ci.Transfers = 3

		done := make(chan error, 1)
		go func() {
			done <- eng.SyncLocal(tctx)
		}()

		select {
		case <-tracker.reached:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for 3 concurrent pinned hydrations")
		}
		time.Sleep(50 * time.Millisecond)
		assert.Equal(t, int32(3), tracker.peakCount(), "pinned hydration concurrency must equal --transfers")

		close(tracker.release)
		require.NoError(t, <-done)

		for i := range 6 {
			st, err := plat.Stat(localRoot, fmt.Sprintf("pin/f%d.txt", i))
			require.NoError(t, err)
			assert.True(t, st.IsFullyHydrated())
		}
	})

	t.Run("hydrate invoking handleFetch does not deadlock with transfers=1", func(t *testing.T) {
		memFs, err := fs.NewFs(ctx, ":memory:ondemand-pin-nodeadlock")
		require.NoError(t, err)
		for i := range 3 {
			putRemoteFile(t, memFs, fmt.Sprintf("d/f%d.txt", i), []byte(fmt.Sprintf("data-%d", i)), now)
		}

		basePlat := newFakePlatform()
		var eng *Engine
		plat := &hookPlatform{
			fakePlatform: basePlat,
			onHydrate: func(hctx context.Context, rootPath, relPath string) error {
				be, ok, err := eng.Store().FindByPath(relPath)
				if err != nil {
					return err
				}
				if !ok {
					return fmt.Errorf("missing base %s", relPath)
				}
				if err := eng.handleFetch(hctx, cfapi.FetchRequest{
					RelPath:  be.RelPath,
					Identity: be.Identity,
					Size:     be.Size,
					Offset:   0,
					Length:   be.Size,
					Transfer: func(int64, []byte) error { return nil },
				}); err != nil {
					return err
				}
				return basePlat.Hydrate(hctx, rootPath, relPath)
			},
		}

		localRoot := filepath.Join(t.TempDir(), "root")
		stateDir := filepath.Join(t.TempDir(), "state")
		eng, err = NewEngine(Config{
			RemoteSpec: ":memory:ondemand-pin-nodeadlock",
			LocalPath:  localRoot,
			StateDir:   stateDir,
			Platform:   plat,
		}, memFs)
		require.NoError(t, err)
		defer func() { _ = eng.Close() }()
		require.NoError(t, plat.EnsureRegistered(ctx, cfapi.Registration{Path: localRoot, RootID: "r1"}))
		require.NoError(t, eng.SyncOnce(ctx))

		basePlat.setPin("d", cfapi.PinPinned)

		tctx, ci := fs.AddConfig(ctx)
		ci.Transfers = 1

		done := make(chan error, 1)
		go func() {
			done <- eng.SyncLocal(tctx)
		}()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("deadlock detected when Hydrate triggers handleFetch under --transfers 1")
		}

		for i := range 3 {
			st, err := plat.Stat(localRoot, fmt.Sprintf("d/f%d.txt", i))
			require.NoError(t, err)
			assert.True(t, st.IsFullyHydrated())
		}
	})
}

func TestRemoteFileMovesAndDeletesRespectTransfers(t *testing.T) {
	ctx := context.Background()
	memFs, err := fs.NewFs(ctx, ":memory:ondemand-move-delete-transfers")
	require.NoError(t, err)

	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	for i := range 6 {
		putRemoteFile(t, memFs, fmt.Sprintf("a%d.txt", i), []byte(fmt.Sprintf("file-%d", i)), now)
	}

	moveTracker := newConcurrencyTracker(3)
	removeTracker := newConcurrencyTracker(3)
	wrapped := &concurrencyTrackFs{
		Fs:            memFs,
		moveTracker:   moveTracker,
		removeTracker: removeTracker,
	}

	plat := newFakePlatform()
	localRoot := filepath.Join(t.TempDir(), "root")
	stateDir := filepath.Join(t.TempDir(), "state")

	eng, err := NewEngine(Config{
		RemoteSpec: ":memory:ondemand-move-delete-transfers",
		LocalPath:  localRoot,
		StateDir:   stateDir,
		Platform:   plat,
	}, wrapped)
	require.NoError(t, err)
	defer func() { _ = eng.Close() }()
	require.NoError(t, plat.EnsureRegistered(ctx, cfapi.Registration{Path: localRoot, RootID: "r1"}))
	require.NoError(t, eng.SyncOnce(ctx))

	// Rename all 6 files locally -> ActionMoveRemote should run concurrently up to --transfers 3.
	for i := range 6 {
		st, err := plat.Stat(localRoot, fmt.Sprintf("a%d.txt", i))
		require.NoError(t, err)
		require.NoError(t, plat.RenameLocal(localRoot, fmt.Sprintf("a%d.txt", i), fmt.Sprintf("b%d.txt", i), st))
	}

	tctx, ci := fs.AddConfig(ctx)
	ci.Transfers = 3

	moveDone := make(chan error, 1)
	go func() {
		moveDone <- eng.SyncLocal(tctx)
	}()

	select {
	case <-moveTracker.reached:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for 3 concurrent remote file moves")
	}
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, int32(3), moveTracker.peakCount(), "remote file move concurrency must equal --transfers")

	close(moveTracker.release)
	require.NoError(t, <-moveDone)
	for i := range 6 {
		_, err := memFs.NewObject(ctx, fmt.Sprintf("b%d.txt", i))
		require.NoError(t, err)
		_, err = memFs.NewObject(ctx, fmt.Sprintf("a%d.txt", i))
		assert.ErrorIs(t, err, fs.ErrorObjectNotFound)
	}

	// Delete all 6 files locally -> ActionDeleteRemote should run concurrently up to --transfers 3.
	for i := range 6 {
		plat.deleteLocalEntry(fmt.Sprintf("b%d.txt", i))
	}

	delDone := make(chan error, 1)
	go func() {
		delDone <- eng.SyncLocal(tctx)
	}()

	select {
	case <-removeTracker.reached:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for 3 concurrent remote file deletes")
	}
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, int32(3), removeTracker.peakCount(), "remote file delete concurrency must equal --transfers")

	close(removeTracker.release)
	require.NoError(t, <-delDone)
	for i := range 6 {
		_, err := memFs.NewObject(ctx, fmt.Sprintf("b%d.txt", i))
		assert.ErrorIs(t, err, fs.ErrorObjectNotFound)
	}
}
