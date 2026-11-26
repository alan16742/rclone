package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/rclone/rclone/backend/memory"
	"github.com/rclone/rclone/cmd/ondemand/internal/cfapi"
	"github.com/rclone/rclone/cmd/ondemand/internal/remote"
	"github.com/rclone/rclone/cmd/ondemand/internal/replica"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/filter"
	"github.com/rclone/rclone/fs/hash"
	"github.com/rclone/rclone/fs/object"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakePlatform simulates Windows CFAPI behavior in memory for cross-platform engine tests.
type fakePlatform struct {
	mu               sync.Mutex
	entries          map[string]*fakeEntry
	stamps           map[string]cfapi.SyncStamp
	hashCalls        int
	dirPinCalls      int
	batchCreateCalls int
	maxBatchSize     int
	syncMetaCalls    int
	scanCalls        int
	readStampCalls   int
	nextFileID       int
	nextUSN          int64
	registered       bool
	unregistered     bool
	reg              cfapi.Registration
	staleOnMark      string
	busyOnSnap       string
	fetchHandler     cfapi.FetchHandler
	watchCh          chan cfapi.WatchEvent
}

type fakeEntry struct {
	entry   cfapi.Entry
	content []byte
}

func newFakePlatform() *fakePlatform {
	return &fakePlatform{
		entries: make(map[string]*fakeEntry),
		stamps:  make(map[string]cfapi.SyncStamp),
		nextUSN: 100,
	}
}

func (p *fakePlatform) putOrdinary(rel string, data []byte, mod time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.nextFileID++
	p.nextUSN++
	p.entries[PathKey(rel)] = &fakeEntry{
		entry: cfapi.Entry{
			RelPath: rel,
			FileID:  fmt.Sprintf("fid-%d", p.nextFileID),
			Size:    int64(len(data)),
			ModTime: mod,
			USN:     p.nextUSN,
			OnDisk:  int64(len(data)),
		},
		content: append([]byte(nil), data...),
	}
}

func (p *fakePlatform) putOrdinaryDir(rel string, mod time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.nextFileID++
	p.nextUSN++
	p.entries[PathKey(rel)] = &fakeEntry{
		entry: cfapi.Entry{
			RelPath: rel,
			IsDir:   true,
			FileID:  fmt.Sprintf("fid-%d", p.nextFileID),
			ModTime: mod,
			USN:     p.nextUSN,
		},
	}
}

func (p *fakePlatform) clearInSync(rel string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if fe, ok := p.entries[PathKey(rel)]; ok {
		p.nextUSN++
		fe.entry.InSync = false
		fe.entry.USN = p.nextUSN
	}
}

func (p *fakePlatform) modifyLocal(rel string, data []byte, mod time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	fe := p.entries[PathKey(rel)]
	p.nextUSN++
	fe.content = append([]byte(nil), data...)
	fe.entry.Size = int64(len(data))
	fe.entry.OnDisk = int64(len(data))
	fe.entry.ModTime = mod
	fe.entry.USN = p.nextUSN
	fe.entry.InSync = false
	fe.entry.Modified = int64(len(data))
}

func (p *fakePlatform) deleteLocalEntry(rel string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.entries, PathKey(rel))
}

func (p *fakePlatform) IsRegistered(cfapi.Registration) (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.registered && !p.unregistered, nil
}

func (p *fakePlatform) EnsureRegistered(_ context.Context, reg cfapi.Registration) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.registered = true
	p.unregistered = false
	p.reg = reg
	return nil
}

func (p *fakePlatform) Unregister(context.Context, cfapi.Registration) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.unregistered = true
	p.registered = false
	// Mirror Windows CfUnregisterSyncRoot: hydrated files become ordinary files and unhydrated placeholders vanish.
	for k, fe := range p.entries {
		if fe.entry.IsDir {
			continue
		}
		if !fe.entry.IsFullyHydrated() {
			delete(p.entries, k)
			continue
		}
		fe.entry.IsPlaceholder = false
		fe.entry.InSync = false
		fe.entry.Identity = ""
	}
	return nil
}

func (p *fakePlatform) VolumeSerial(string) (uint64, error) { return 0xdeadbeef, nil }

func (p *fakePlatform) Connect(_ context.Context, _ string, onFetch cfapi.FetchHandler) (io.Closer, error) {
	p.mu.Lock()
	p.fetchHandler = onFetch
	p.mu.Unlock()
	return io.NopCloser(bytes.NewReader(nil)), nil
}

func (p *fakePlatform) Watch(context.Context, string) (<-chan cfapi.WatchEvent, func() error, error) {
	p.mu.Lock()
	ch := p.watchCh
	p.mu.Unlock()
	if ch != nil {
		return ch, func() error { return nil }, nil
	}
	ch = make(chan cfapi.WatchEvent)
	return ch, func() error { close(ch); return nil }, nil
}

func (p *fakePlatform) Scan(context.Context, string) ([]cfapi.Entry, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.scanCalls++
	out := make([]cfapi.Entry, 0, len(p.entries))
	for _, fe := range p.entries {
		out = append(out, fe.entry)
	}
	return out, nil
}

func (p *fakePlatform) Stat(_, relPath string) (cfapi.Entry, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	fe, ok := p.entries[PathKey(relPath)]
	if !ok {
		return cfapi.Entry{}, os.ErrNotExist
	}
	return fe.entry, nil
}

func (p *fakePlatform) CreatePlaceholder(_, relPath string, isDir bool, size int64, modTime time.Time, identity string) (cfapi.Entry, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.createPlaceholderLocked(relPath, isDir, size, modTime, identity), nil
}

func (p *fakePlatform) createPlaceholderLocked(relPath string, isDir bool, size int64, modTime time.Time, identity string) cfapi.Entry {
	p.nextFileID++
	p.nextUSN++
	e := cfapi.Entry{
		RelPath:       relPath,
		IsDir:         isDir,
		FileID:        fmt.Sprintf("fid-%d", p.nextFileID),
		Size:          size,
		ModTime:       modTime,
		USN:           p.nextUSN,
		IsPlaceholder: true,
		InSync:        true,
		Identity:      identity,
	}
	p.entries[PathKey(relPath)] = &fakeEntry{entry: e}
	return e
}

func (p *fakePlatform) CreatePlaceholders(_ string, specs []cfapi.PlaceholderSpec) ([]cfapi.Entry, []error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.batchCreateCalls++
	if len(specs) > p.maxBatchSize {
		p.maxBatchSize = len(specs)
	}
	entries := make([]cfapi.Entry, len(specs))
	errs := make([]error, len(specs))
	for i, sp := range specs {
		entries[i] = p.createPlaceholderLocked(sp.RelPath, sp.IsDir, sp.Size, sp.ModTime, sp.Identity)
	}
	return entries, errs
}

func (p *fakePlatform) UpdatePlaceholder(_ context.Context, _, relPath string, expected cfapi.Entry, size int64, modTime time.Time, identity string) (cfapi.Entry, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	fe, ok := p.entries[PathKey(relPath)]
	if !ok || fe.entry.FileID != expected.FileID || fe.entry.USN != expected.USN {
		return cfapi.Entry{}, cfapi.ErrStale
	}
	if !fe.entry.IsClean() {
		return cfapi.Entry{}, cfapi.ErrDirty
	}
	p.nextUSN++
	fe.entry.Size = size
	fe.entry.ModTime = modTime
	fe.entry.Identity = identity
	fe.entry.USN = p.nextUSN
	fe.entry.OnDisk = 0
	fe.content = nil
	return fe.entry, nil
}

func (p *fakePlatform) SyncMetadataInSync(_ context.Context, _, relPath string, expected cfapi.Entry, modTime time.Time, identity string) (cfapi.Entry, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.syncMetaCalls++
	fe, ok := p.entries[PathKey(relPath)]
	if !ok || fe.entry.FileID != expected.FileID || fe.entry.USN != expected.USN {
		return cfapi.Entry{}, cfapi.ErrStale
	}
	if !fe.entry.IsPlaceholder || fe.entry.IsDir || fe.entry.Modified != 0 {
		return cfapi.Entry{}, cfapi.ErrDirty
	}
	p.nextUSN++
	fe.entry.ModTime = modTime
	fe.entry.Identity = identity
	fe.entry.InSync = true
	fe.entry.USN = p.nextUSN
	return fe.entry, nil
}

func (p *fakePlatform) SnapshotAndCheck(_ context.Context, _, relPath string, expected cfapi.Entry, dstFile string) (cfapi.Entry, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.busyOnSnap == PathKey(relPath) {
		return cfapi.Entry{}, cfapi.ErrBusy
	}
	fe, ok := p.entries[PathKey(relPath)]
	if !ok || fe.entry.FileID != expected.FileID || fe.entry.USN != expected.USN {
		return cfapi.Entry{}, cfapi.ErrStale
	}
	if err := os.WriteFile(dstFile, fe.content, 0o600); err != nil {
		return cfapi.Entry{}, err
	}
	return fe.entry, nil
}

func (p *fakePlatform) HashLocal(_ context.Context, _, relPath string, expected cfapi.Entry, ht hash.Type) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.hashCalls++
	fe, ok := p.entries[PathKey(relPath)]
	if !ok || fe.entry.FileID != expected.FileID || fe.entry.USN != expected.USN {
		return "", cfapi.ErrStale
	}
	h, err := hash.NewMultiHasherTypes(hash.NewHashSet(ht))
	if err != nil {
		return "", err
	}
	_, _ = h.Write(fe.content)
	return h.Sums()[ht], nil
}

func (p *fakePlatform) ReadSyncStamp(_, relPath string) (cfapi.SyncStamp, bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.readStampCalls++
	s, ok := p.stamps[PathKey(relPath)]
	return s, ok, nil
}

func (p *fakePlatform) WriteSyncStamp(_, relPath string, stamp cfapi.SyncStamp) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.entries[PathKey(relPath)]; !ok {
		return os.ErrNotExist
	}
	p.stamps[PathKey(relPath)] = stamp
	return nil
}

func (p *fakePlatform) MarkInSync(_ context.Context, _, relPath string, expected cfapi.Entry, identity string) (cfapi.Entry, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.staleOnMark == relPath {
		p.staleOnMark = ""
		return cfapi.Entry{}, cfapi.ErrStale
	}
	fe, ok := p.entries[PathKey(relPath)]
	if !ok || fe.entry.FileID != expected.FileID || fe.entry.USN != expected.USN {
		return cfapi.Entry{}, cfapi.ErrStale
	}
	p.nextUSN++
	fe.entry.IsPlaceholder = true
	fe.entry.InSync = true
	fe.entry.Modified = 0
	fe.entry.Identity = identity
	fe.entry.USN = p.nextUSN
	return fe.entry, nil
}

func (p *fakePlatform) RemoveLocal(_, relPath string, expected cfapi.Entry) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	fe, ok := p.entries[PathKey(relPath)]
	if !ok {
		return nil
	}
	if fe.entry.FileID != expected.FileID || fe.entry.USN != expected.USN {
		return cfapi.ErrStale
	}
	delete(p.entries, PathKey(relPath))
	return nil
}

func (p *fakePlatform) RenameLocal(_, oldRel, newRel string, expected cfapi.Entry) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	fe, ok := p.entries[PathKey(oldRel)]
	if !ok || fe.entry.FileID != expected.FileID {
		return cfapi.ErrStale
	}
	delete(p.entries, PathKey(oldRel))
	fe.entry.RelPath = newRel
	p.entries[PathKey(newRel)] = fe
	return nil
}

func (p *fakePlatform) Hydrate(_ context.Context, _, relPath string) error {
	p.mu.Lock()
	fe := p.entries[PathKey(relPath)]
	fe.entry.OnDisk = fe.entry.Size
	p.mu.Unlock()
	return nil
}

func (p *fakePlatform) Dehydrate(_ context.Context, _, relPath string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	fe := p.entries[PathKey(relPath)]
	if !fe.entry.IsClean() {
		return cfapi.ErrDirty
	}
	if fe.entry.OnDisk > 0 {
		if fe.entry.Pin == cfapi.PinPinned {
			fe.entry.Pin = cfapi.PinUnspecified
		}
		fe.entry.OnDisk = 0
		fe.content = nil
	}
	if fe.entry.Pin == cfapi.PinUnpinned {
		fe.entry.Pin = cfapi.PinUnspecified
	}
	return nil
}

func (p *fakePlatform) ApplyDirPin(_ context.Context, _, relPath string, pin cfapi.PinState) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.dirPinCalls++
	dirKey := PathKey(relPath)
	fe, ok := p.entries[dirKey]
	if !ok || !fe.entry.IsDir || !fe.entry.IsPlaceholder {
		return nil
	}
	fe.entry.Pin = pin
	prefix := dirKey + "/"
	for k, child := range p.entries {
		if strings.HasPrefix(k, prefix) && child.entry.IsPlaceholder {
			child.entry.Pin = pin
		}
	}
	if pin == cfapi.PinUnpinned {
		fe.entry.Pin = cfapi.PinUnspecified
		for k, child := range p.entries {
			if strings.HasPrefix(k, prefix) && child.entry.IsDir && child.entry.IsPlaceholder {
				child.entry.Pin = cfapi.PinUnspecified
			}
		}
	}
	return nil
}

func (p *fakePlatform) setPin(rel string, pin cfapi.PinState) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if fe, ok := p.entries[PathKey(rel)]; ok {
		fe.entry.Pin = pin
	}
}

func putRemoteFile(t *testing.T, f fs.Fs, rel string, data []byte, mod time.Time) {
	t.Helper()
	src := object.NewStaticObjectInfo(rel, mod, int64(len(data)), true, nil, f)
	_, err := f.Put(context.Background(), bytes.NewReader(data), src)
	require.NoError(t, err)
}

// newTestEngine returns an engine for plat against f using localRoot and stateDir
// as its directories, after tune has been applied to the config.
func newTestEngine(t *testing.T, remoteSpec string, plat replica.Platform, f fs.Fs, localRoot, stateDir string, tune func(*Config)) (*Engine, error) {
	t.Helper()
	cfg := Config{
		RemoteSpec: remoteSpec,
		LocalPath:  localRoot,
		StateDir:   stateDir,
		Platform:   plat,
	}
	if tune != nil {
		tune(&cfg)
	}
	return NewEngine(cfg, f)
}

func TestEngineEndToEndSyncFetchConflictAndUnregister(t *testing.T) {
	ctx := context.Background()
	f, err := fs.NewFs(ctx, ":memory:ondemand-engine-e2e")
	require.NoError(t, err)

	now := time.Date(2026, 11, 24, 10, 0, 0, 0, time.UTC)
	putRemoteFile(t, f, "remote.txt", []byte("cloud-bytes"), now)

	plat := newFakePlatform()
	plat.putOrdinary("local.txt", []byte("local-bytes"), now)

	localRoot := filepath.Join(t.TempDir(), "root")
	stateDir := filepath.Join(t.TempDir(), "state")

	eng, err := newTestEngine(t, ":memory:ondemand-engine-e2e", plat, f, localRoot, stateDir, nil)
	require.NoError(t, err)
	defer func() { _ = eng.Close() }()

	// Pass 1: remote.txt projected locally as placeholder; local.txt uploaded & marked in-sync.
	require.NoError(t, eng.SyncOnce(ctx))

	remEntry, err := plat.Stat(localRoot, "remote.txt")
	require.NoError(t, err)
	assert.True(t, remEntry.IsPlaceholder)
	assert.True(t, remEntry.InSync)
	assert.Equal(t, int64(0), remEntry.OnDisk)

	locEntry, err := plat.Stat(localRoot, "local.txt")
	require.NoError(t, err)
	assert.True(t, locEntry.IsPlaceholder)
	assert.True(t, locEntry.InSync)

	obj, err := f.NewObject(ctx, "local.txt")
	require.NoError(t, err)
	assert.Equal(t, int64(len("local-bytes")), obj.Size())

	// Simulate on-demand FETCH_DATA for remote.txt.
	var fetched bytes.Buffer
	err = eng.handleFetch(ctx, cfapi.FetchRequest{
		Identity: remEntry.Identity,
		RelPath:  "remote.txt",
		Size:     remEntry.Size,
		Offset:   0,
		Length:   remEntry.Size,
		Transfer: func(_ int64, data []byte) error {
			_, werr := fetched.Write(data)
			return werr
		},
	})
	require.NoError(t, err)
	assert.Equal(t, "cloud-bytes", fetched.String())

	// Simulate both sides modifying local.txt -> conflict copy preserved locally, remote projected at original path.
	plat.modifyLocal("local.txt", []byte("local-v2"), now.Add(time.Minute))
	putRemoteFile(t, f, "local.txt", []byte("remote-v2-longer"), now.Add(2*time.Minute))
	require.NoError(t, eng.SyncOnce(ctx))

	// Next pass uploads the preserved conflict copy to remote.
	require.NoError(t, eng.SyncOnce(ctx))
	allLocal, err := plat.Scan(ctx, localRoot)
	require.NoError(t, err)
	var hasConflict bool
	for _, e := range allLocal {
		if e.RelPath != "local.txt" && e.RelPath != "remote.txt" {
			hasConflict = true
			assert.True(t, e.InSync)
		}
	}
	assert.True(t, hasConflict, "expected preserved conflict copy")

	// Unregister must refuse while unhydrated placeholder exists.
	require.NoError(t, eng.Close())
	err = UnregisterRoot(ctx, localRoot, stateDir, true, false, plat)
	require.Error(t, err)
	assert.False(t, plat.unregistered)

	// Hydrate all placeholders, then unregister succeeds.
	for _, e := range allLocal {
		require.NoError(t, plat.Hydrate(ctx, localRoot, e.RelPath))
	}
	require.NoError(t, UnregisterRoot(ctx, localRoot, stateDir, true, false, plat))
	assert.True(t, plat.unregistered)
}

func TestEngineStaleMarkInSyncKeepsDirtyForRetry(t *testing.T) {
	ctx := context.Background()
	f, err := fs.NewFs(ctx, ":memory:ondemand-engine-stale")
	require.NoError(t, err)

	plat := newFakePlatform()
	plat.putOrdinary("doc.txt", []byte("v1"), time.Now().UTC())
	plat.staleOnMark = "doc.txt"

	eng, err := newTestEngine(t, ":memory:ondemand-engine-stale", plat, f, filepath.Join(t.TempDir(), "root"), filepath.Join(t.TempDir(), "state"), nil)
	require.NoError(t, err)
	defer func() { _ = eng.Close() }()

	// First pass fails MarkInSync with ErrStale -> item stays dirty and not marked converged.
	err = eng.SyncOnce(ctx)
	require.ErrorIs(t, err, cfapi.ErrStale)

	// Second pass retries cleanly and marks in-sync.
	require.NoError(t, eng.SyncOnce(ctx))
	e, err := plat.Stat("", "doc.txt")
	require.NoError(t, err)
	assert.True(t, e.InSync)
}

func TestEngineUnregisterRebindConvergesWithoutConflictsOrDeletions(t *testing.T) {
	ctx := context.Background()
	f, err := fs.NewFs(ctx, ":memory:ondemand-rebind-test")
	require.NoError(t, err)

	now := time.Date(2026, 11, 24, 10, 0, 0, 0, time.UTC)
	putRemoteFile(t, f, "photo.jpg", []byte("identical-jpg-bytes"), now)
	putRemoteFile(t, f, "online-only.bin", []byte("stays-in-cloud"), now)

	plat := newFakePlatform()
	localRoot := filepath.Join(t.TempDir(), "root")
	stateDir := filepath.Join(t.TempDir(), "state")

	// First mount and sync; hydrate only photo.jpg (leaving online-only.bin unhydrated).
	eng1, err := newTestEngine(t, ":memory:ondemand-rebind-test", plat, f, localRoot, stateDir, nil)
	require.NoError(t, err)
	require.NoError(t, plat.EnsureRegistered(ctx, cfapi.Registration{Path: localRoot, RootID: "r1"}))
	require.NoError(t, eng1.SyncOnce(ctx))

	// Hydrate photo.jpg locally with a DIFFERENT modtime (simulating S3/OSS where placeholder mtime may differ).
	plat.mu.Lock()
	plat.entries["photo.jpg"].content = []byte("identical-jpg-bytes")
	plat.entries["photo.jpg"].entry.OnDisk = int64(len("identical-jpg-bytes"))
	plat.entries["photo.jpg"].entry.ModTime = now.Add(48 * time.Hour)
	plat.mu.Unlock()
	require.NoError(t, eng1.Close())

	// Force unregister: Windows deletes online-only.bin placeholder and strips placeholder tag on photo.jpg.
	require.NoError(t, UnregisterRoot(ctx, localRoot, stateDir, true, true, plat))
	_, err = os.Stat(stateDir)
	assert.ErrorIs(t, err, os.ErrNotExist, "unregister must remove stateDir")

	// Re-mount the same remote and local directory.
	eng2, err := newTestEngine(t, ":memory:ondemand-rebind-test", plat, f, localRoot, stateDir, nil)
	require.NoError(t, err)
	defer func() { _ = eng2.Close() }()
	require.NoError(t, plat.EnsureRegistered(ctx, cfapi.Registration{Path: localRoot, RootID: "r2"}))
	require.NoError(t, eng2.SyncOnce(ctx))

	// Both files must still exist on remote, and ZERO conflict copies may be created.
	_, err = f.NewObject(ctx, "online-only.bin")
	require.NoError(t, err, "unhydrated file removed by unregister must never be deleted on remote")
	_, err = f.NewObject(ctx, "photo.jpg")
	require.NoError(t, err)

	localEntries, err := plat.Scan(ctx, localRoot)
	require.NoError(t, err)
	assert.Len(t, localEntries, 2, "identical files must converge without creating conflict copies")
	assert.Equal(t, 1, plat.hashCalls, "first rebind without ADS hashes photo.jpg once")

	// Second unregister + rebind must hit Layer 1 (NTFS ADS SyncStamp) in O(1) with ZERO additional local hashing!
	require.NoError(t, eng2.Close())
	require.NoError(t, UnregisterRoot(ctx, localRoot, stateDir, true, true, plat))
	eng3, err := newTestEngine(t, ":memory:ondemand-rebind-test", plat, f, localRoot, stateDir, nil)
	require.NoError(t, err)
	defer func() { _ = eng3.Close() }()
	require.NoError(t, plat.EnsureRegistered(ctx, cfapi.Registration{Path: localRoot, RootID: "r3"}))
	require.NoError(t, eng3.SyncOnce(ctx))

	assert.Equal(t, 1, plat.hashCalls, "second rebind must converge via SyncStamp ADS without re-hashing disk")
	localEntries, err = plat.Scan(ctx, localRoot)
	require.NoError(t, err)
	assert.Len(t, localEntries, 2)
}

func TestEngineRemoteDeleteDoesNotResurrectViaSyncStamp(t *testing.T) {
	ctx := context.Background()
	f, err := fs.NewFs(ctx, ":memory:ondemand-remote-delete-ads")
	require.NoError(t, err)

	now := time.Date(2026, 11, 25, 10, 0, 0, 0, time.UTC)
	plat := newFakePlatform()
	plat.putOrdinary("photo.jpg", []byte("photo-bytes"), now)

	localRoot := filepath.Join(t.TempDir(), "root")
	stateDir := filepath.Join(t.TempDir(), "state")

	eng, err := newTestEngine(t, ":memory:ondemand-remote-delete-ads", plat, f, localRoot, stateDir, nil)
	require.NoError(t, err)
	defer func() { _ = eng.Close() }()
	require.NoError(t, plat.EnsureRegistered(ctx, cfapi.Registration{Path: localRoot, RootID: "r1"}))

	// Sync uploads photo.jpg and marks it clean & hydrated locally.
	require.NoError(t, eng.SyncOnce(ctx))

	// Remove the stamp so the post-action loop would try to stamp it if it didn't skip deleted entries.
	plat.mu.Lock()
	delete(plat.stamps, "photo.jpg")
	plat.mu.Unlock()

	// Delete photo.jpg on the remote.
	obj, err := f.NewObject(ctx, "photo.jpg")
	require.NoError(t, err)
	require.NoError(t, obj.Remove(ctx))

	// Sync must delete photo.jpg locally and NEVER recreate it via WriteSyncStamp.
	require.NoError(t, eng.SyncOnce(ctx))
	_, err = plat.Stat(localRoot, "photo.jpg")
	assert.ErrorIs(t, err, os.ErrNotExist)

	// A follow-up sync must keep photo.jpg deleted on both sides.
	require.NoError(t, eng.SyncOnce(ctx))
	_, err = f.NewObject(ctx, "photo.jpg")
	assert.ErrorIs(t, err, fs.ErrorObjectNotFound)
}

func TestDirectoryInSyncPropagation(t *testing.T) {
	ctx := context.Background()
	f, err := fs.NewFs(ctx, ":memory:ondemand-dir-insync")
	require.NoError(t, err)

	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	// Seed a remote directory + file that also exist locally as ordinary entries to test convergeEntry.
	require.NoError(t, f.Mkdir(ctx, "existing"))
	_, err = f.Put(ctx, bytes.NewReader([]byte("same")), object.NewStaticObjectInfo("existing/child.txt", now, 4, true, nil, f))
	require.NoError(t, err)

	plat := newFakePlatform()
	plat.putOrdinaryDir("existing", now)
	plat.putOrdinary("existing/child.txt", []byte("same"), now)
	plat.putOrdinaryDir("sub", now)
	plat.putOrdinaryDir("sub/nested", now)
	plat.putOrdinary("sub/nested/a.txt", []byte("alpha"), now)

	localRoot := filepath.Join(t.TempDir(), "root")
	stateDir := filepath.Join(t.TempDir(), "state")

	eng, err := newTestEngine(t, ":memory:ondemand-dir-insync", plat, f, localRoot, stateDir, nil)
	require.NoError(t, err)
	defer func() { _ = eng.Close() }()
	require.NoError(t, plat.EnsureRegistered(ctx, cfapi.Registration{Path: localRoot, RootID: "r1"}))

	// Initial sync must convert and mark both converged and newly uploaded directories InSync.
	require.NoError(t, eng.SyncOnce(ctx))
	for _, dir := range []string{"existing", "sub", "sub/nested"} {
		st, err := plat.Stat(localRoot, dir)
		require.NoError(t, err, "stat %s", dir)
		assert.True(t, st.IsPlaceholder, "%s should be placeholder", dir)
		assert.True(t, st.InSync, "%s should be InSync", dir)
	}

	// Simulate Windows clearing InSync on parent and ancestor directories when a child is added.
	plat.putOrdinary("sub/nested/b.txt", []byte("beta"), now.Add(time.Second))
	plat.clearInSync("sub/nested")
	plat.clearInSync("sub")

	require.NoError(t, eng.SyncLocal(ctx))
	for _, dir := range []string{"sub/nested", "sub"} {
		st, err := plat.Stat(localRoot, dir)
		require.NoError(t, err, "stat %s", dir)
		assert.True(t, st.InSync, "%s should be re-marked InSync after child upload", dir)
	}

	// When a child action fails, ancestor directories must stay not-InSync until the child succeeds.
	plat.putOrdinary("sub/nested/fail.txt", []byte("gamma"), now.Add(2*time.Second))
	plat.clearInSync("sub/nested")
	plat.clearInSync("sub")
	plat.staleOnMark = "sub/nested/fail.txt"

	err = eng.SyncLocal(ctx)
	require.Error(t, err)
	for _, dir := range []string{"sub/nested", "sub"} {
		st, statErr := plat.Stat(localRoot, dir)
		require.NoError(t, statErr, "stat %s", dir)
		assert.False(t, st.InSync, "%s must remain not-InSync while descendant failed", dir)
	}

	// Follow-up sync succeeds and propagates InSync back up through sub/nested and sub.
	require.NoError(t, eng.SyncLocal(ctx))
	for _, dir := range []string{"sub/nested", "sub"} {
		st, statErr := plat.Stat(localRoot, dir)
		require.NoError(t, statErr, "stat %s", dir)
		assert.True(t, st.InSync, "%s should become InSync once descendant succeeds", dir)
	}
}

func TestPinUnpinDirectoryAndResetAfterDehydrate(t *testing.T) {
	ctx := context.Background()
	f, err := fs.NewFs(ctx, ":memory:ondemand-pin-dir")
	require.NoError(t, err)

	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	putRemoteFile(t, f, "top.txt", []byte("top-data"), now)
	putRemoteFile(t, f, "sub/a.txt", []byte("alpha"), now)
	putRemoteFile(t, f, "sub/nested/b.txt", []byte("beta"), now)

	plat := newFakePlatform()
	localRoot := filepath.Join(t.TempDir(), "root")
	stateDir := filepath.Join(t.TempDir(), "state")

	eng, err := newTestEngine(t, ":memory:ondemand-pin-dir", plat, f, localRoot, stateDir, nil)
	require.NoError(t, err)
	defer func() { _ = eng.Close() }()
	require.NoError(t, plat.EnsureRegistered(ctx, cfapi.Registration{Path: localRoot, RootID: "r1"}))

	// Initial sync creates dehydrated placeholders.
	require.NoError(t, eng.SyncOnce(ctx))

	// 1. Single file hydrate then unpin: Dehydrate must clear PinUnpinned back to PinUnspecified
	// so hydrating the file again later does not immediately re-dehydrate it.
	require.NoError(t, plat.Hydrate(ctx, localRoot, "top.txt"))
	plat.setPin("top.txt", cfapi.PinUnpinned)
	require.NoError(t, eng.SyncLocal(ctx))

	st, err := plat.Stat(localRoot, "top.txt")
	require.NoError(t, err)
	assert.Equal(t, int64(0), st.OnDisk)
	assert.Equal(t, cfapi.PinUnspecified, st.Pin)

	require.NoError(t, plat.Hydrate(ctx, localRoot, "top.txt"))
	require.NoError(t, eng.SyncLocal(ctx))
	st, err = plat.Stat(localRoot, "top.txt")
	require.NoError(t, err)
	assert.Equal(t, int64(len("top-data")), st.OnDisk, "re-hydrated file must stay hydrated after unpin reset")

	// Already-dehydrated file marked PinUnpinned must also have its pin reset to PinUnspecified.
	plat.setPin("sub/a.txt", cfapi.PinUnpinned)
	require.NoError(t, eng.SyncLocal(ctx))
	st, err = plat.Stat(localRoot, "sub/a.txt")
	require.NoError(t, err)
	assert.Equal(t, cfapi.PinUnspecified, st.Pin)

	// 2. Pinning a directory recursively propagates PinPinned and hydrates descendants in one pass.
	plat.setPin("sub", cfapi.PinPinned)
	require.NoError(t, eng.SyncLocal(ctx))
	assert.Equal(t, 1, plat.dirPinCalls)
	for _, rel := range []string{"sub/a.txt", "sub/nested/b.txt"} {
		st, err = plat.Stat(localRoot, rel)
		require.NoError(t, err)
		assert.Equal(t, cfapi.PinPinned, st.Pin, "%s should inherit PinPinned", rel)
		assert.True(t, st.IsFullyHydrated(), "%s should be hydrated", rel)
	}

	// Subsequent pass must not re-apply directory pin when directory stays pinned.
	require.NoError(t, eng.SyncLocal(ctx))
	assert.Equal(t, 1, plat.dirPinCalls)

	// 3. Unpinning the directory propagates PinUnpinned, dehydrates descendants, and resets pins to PinUnspecified.
	plat.setPin("sub", cfapi.PinUnpinned)
	require.NoError(t, eng.SyncLocal(ctx))
	assert.Equal(t, 2, plat.dirPinCalls)
	st, err = plat.Stat(localRoot, "sub")
	require.NoError(t, err)
	assert.Equal(t, cfapi.PinUnspecified, st.Pin, "directory unpin state must reset to unspecified")
	for _, rel := range []string{"sub/a.txt", "sub/nested/b.txt"} {
		st, err = plat.Stat(localRoot, rel)
		require.NoError(t, err)
		assert.Equal(t, int64(0), st.OnDisk, "%s should be dehydrated", rel)
		assert.Equal(t, cfapi.PinUnspecified, st.Pin, "%s pin should reset to unspecified", rel)
	}
}

func TestFetchRejectsStaleRemoteRevAndQueuesRefresh(t *testing.T) {
	ctx := context.Background()
	f, err := fs.NewFs(ctx, ":memory:ondemand-fetch-stale")
	require.NoError(t, err)

	t1 := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	putRemoteFile(t, f, "doc.txt", []byte("version-1"), t1)

	plat := newFakePlatform()
	localRoot := filepath.Join(t.TempDir(), "root")
	stateDir := filepath.Join(t.TempDir(), "state")

	eng, err := newTestEngine(t, ":memory:ondemand-fetch-stale", plat, f, localRoot, stateDir, nil)
	require.NoError(t, err)
	defer func() { _ = eng.Close() }()
	require.NoError(t, plat.EnsureRegistered(ctx, cfapi.Registration{Path: localRoot, RootID: "r1"}))

	require.NoError(t, eng.SyncOnce(ctx))

	st, err := plat.Stat(localRoot, "doc.txt")
	require.NoError(t, err)

	// Update remote with the same byte length but new content and modtime so RemoteRev changes.
	putRemoteFile(t, f, "doc.txt", []byte("version-2"), t1.Add(time.Minute))

	transferred := false
	err = eng.handleFetch(ctx, cfapi.FetchRequest{
		Identity: st.Identity,
		RelPath:  "doc.txt",
		Size:     st.Size,
		Offset:   0,
		Length:   st.Size,
		Transfer: func(_ int64, _ []byte) error {
			transferred = true
			return nil
		},
	})
	require.ErrorIs(t, err, cfapi.ErrStale)
	assert.False(t, transferred, "stale fetch must fail before transferring any data")

	targets, full := eng.drainRemoteChanges()
	assert.False(t, full)
	_, queued := targets["doc.txt"]
	assert.True(t, queued, "stale fetch should queue an incremental refresh for doc.txt")
}

func TestBatchCreatePlaceholdersAndConcurrentUploads(t *testing.T) {
	ctx := context.Background()
	f, err := fs.NewFs(ctx, ":memory:ondemand-batch-concurrent")
	require.NoError(t, err)

	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	for i := range 5 {
		putRemoteFile(t, f, fmt.Sprintf("docs/f%d.txt", i), []byte(fmt.Sprintf("remote-%d", i)), now)
	}

	plat := newFakePlatform()
	localRoot := filepath.Join(t.TempDir(), "root")
	stateDir := filepath.Join(t.TempDir(), "state")

	eng, err := newTestEngine(t, ":memory:ondemand-batch-concurrent", plat, f, localRoot, stateDir, nil)
	require.NoError(t, err)
	defer func() { _ = eng.Close() }()
	require.NoError(t, plat.EnsureRegistered(ctx, cfapi.Registration{Path: localRoot, RootID: "r1"}))

	// Initial sync creates dir batch + 5-file batch via CreatePlaceholders.
	require.NoError(t, eng.SyncOnce(ctx))
	assert.Equal(t, 2, plat.batchCreateCalls, "expected one batch for dirs and one batch for files")
	assert.Equal(t, 5, plat.maxBatchSize)

	// Upload 6 new local files concurrently under --transfers 4.
	for i := range 6 {
		plat.putOrdinary(fmt.Sprintf("up/u%d.txt", i), []byte(fmt.Sprintf("local-%d", i)), now)
	}
	plat.putOrdinaryDir("up", now)

	tctx, ci := fs.AddConfig(ctx)
	ci.Transfers = 4
	require.NoError(t, eng.SyncLocal(tctx))

	for i := range 6 {
		o, err := f.NewObject(ctx, fmt.Sprintf("up/u%d.txt", i))
		require.NoError(t, err)
		assert.Equal(t, int64(len(fmt.Sprintf("local-%d", i))), o.Size())
	}
}

func TestWriteBackBusyAndExponentialBackoff(t *testing.T) {
	ctx := context.Background()
	f, err := fs.NewFs(ctx, ":memory:ondemand-writeback-backoff")
	require.NoError(t, err)

	plat := newFakePlatform()
	localRoot := filepath.Join(t.TempDir(), "root")
	stateDir := filepath.Join(t.TempDir(), "state")

	eng, err := newTestEngine(t, ":memory:ondemand-writeback-backoff", plat, f, localRoot, stateDir, func(c *Config) {
		c.WriteBack = 2 * time.Second
	})
	require.NoError(t, err)
	defer func() { _ = eng.Close() }()
	require.NoError(t, plat.EnsureRegistered(ctx, cfapi.Registration{Path: localRoot, RootID: "r1"}))
	require.NoError(t, eng.SyncOnce(ctx))

	// 1. Freshly written file must be deferred by WriteBack without recording an error.
	plat.putOrdinary("fresh.txt", []byte("fresh"), time.Now().UTC())
	require.NoError(t, eng.SyncLocal(ctx))
	_, err = f.NewObject(ctx, "fresh.txt")
	assert.ErrorIs(t, err, fs.ErrorObjectNotFound)
	assert.Empty(t, eng.Status().RecentErrors)
	delay, hasRetry := eng.nextRetryDelay(time.Now())
	assert.True(t, hasRetry)
	assert.Greater(t, delay, time.Duration(0))

	// Once ModTime is older than WriteBack, upload proceeds.
	plat.mu.Lock()
	plat.entries[PathKey("fresh.txt")].entry.ModTime = time.Now().UTC().Add(-5 * time.Second)
	plat.mu.Unlock()
	require.NoError(t, eng.SyncLocal(ctx))
	_, err = f.NewObject(ctx, "fresh.txt")
	require.NoError(t, err)

	// 2. ErrBusy defers upload quietly without recording RecentErrors or returning passErr.
	plat.putOrdinary("busy.txt", []byte("busy"), time.Now().UTC().Add(-5*time.Second))
	plat.busyOnSnap = PathKey("busy.txt")
	require.NoError(t, eng.SyncLocal(ctx))
	_, err = f.NewObject(ctx, "busy.txt")
	assert.ErrorIs(t, err, fs.ErrorObjectNotFound)
	assert.Empty(t, eng.Status().RecentErrors)

	// Clearing busy lets the upload succeed.
	plat.busyOnSnap = ""
	require.NoError(t, eng.SyncLocal(ctx))
	_, err = f.NewObject(ctx, "busy.txt")
	require.NoError(t, err)

	// 3. Real failure records exponential backoff respected by syncLocal(ctx, true).
	plat.putOrdinary("fail.txt", []byte("fail"), time.Now().UTC().Add(-5*time.Second))
	plat.staleOnMark = "fail.txt"
	err = eng.syncLocal(ctx, true)
	require.Error(t, err)
	assert.True(t, eng.isDeferred(PathKey("fail.txt"), time.Now()))
	// Immediate background pass skips fail.txt while backoff is active.
	require.NoError(t, eng.syncLocal(ctx, true))
	st, err := plat.Stat(localRoot, "fail.txt")
	require.NoError(t, err)
	assert.False(t, st.InSync)
}

func TestDehydratedPlaceholderSetModTime(t *testing.T) {
	ctx := context.Background()
	f, err := fs.NewFs(ctx, ":memory:ondemand-dehydrated-mtime")
	require.NoError(t, err)

	t1 := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	putRemoteFile(t, f, "touched.txt", []byte("cloud-only"), t1)

	plat := newFakePlatform()
	localRoot := filepath.Join(t.TempDir(), "root")
	stateDir := filepath.Join(t.TempDir(), "state")

	eng, err := newTestEngine(t, ":memory:ondemand-dehydrated-mtime", plat, f, localRoot, stateDir, nil)
	require.NoError(t, err)
	defer func() { _ = eng.Close() }()
	require.NoError(t, plat.EnsureRegistered(ctx, cfapi.Registration{Path: localRoot, RootID: "r1"}))
	require.NoError(t, eng.SyncOnce(ctx))

	// Simulate Windows clearing InSync after LastWriteTime change on a dehydrated placeholder (Modified == 0).
	t2 := t1.Add(3 * time.Hour)
	plat.mu.Lock()
	fe := plat.entries[PathKey("touched.txt")]
	fe.entry.ModTime = t2
	fe.entry.InSync = false
	fe.entry.Modified = 0
	fe.entry.OnDisk = 0
	plat.nextUSN++
	fe.entry.USN = plat.nextUSN
	plat.mu.Unlock()

	require.NoError(t, eng.SyncLocal(ctx))
	assert.Equal(t, 1, plat.syncMetaCalls)

	st, err := plat.Stat(localRoot, "touched.txt")
	require.NoError(t, err)
	assert.True(t, st.InSync)
	assert.Equal(t, int64(0), st.OnDisk, "updating mtime must not hydrate the placeholder")

	o, err := f.NewObject(ctx, "touched.txt")
	require.NoError(t, err)
	assert.True(t, o.ModTime(ctx).Equal(t2))
}

func TestChangeGraceAndRevCheckedDeleteAndFilter(t *testing.T) {
	ctx := context.Background()
	f, err := fs.NewFs(ctx, ":memory:ondemand-grace-rev-filter")
	require.NoError(t, err)

	t1 := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	putRemoteFile(t, f, "keep.txt", []byte("v1"), t1)
	putRemoteFile(t, f, "ignored.tmp", []byte("skip-remote"), t1)

	plat := newFakePlatform()
	plat.putOrdinary("local.tmp", []byte("skip-local"), t1)

	fi, err := filter.NewFilter(nil)
	require.NoError(t, err)
	require.NoError(t, fi.AddRule("- *.tmp"))
	fctx := filter.ReplaceConfig(ctx, fi)

	localRoot := filepath.Join(t.TempDir(), "root")
	stateDir := filepath.Join(t.TempDir(), "state")

	eng, err := newTestEngine(t, ":memory:ondemand-grace-rev-filter", plat, f, localRoot, stateDir, func(c *Config) {
		c.ChangeGrace = 30 * time.Second
	})
	require.NoError(t, err)
	defer func() { _ = eng.Close() }()
	require.NoError(t, plat.EnsureRegistered(fctx, cfapi.Registration{Path: localRoot, RootID: "r1"}))

	require.NoError(t, eng.SyncOnce(fctx))
	// Filter must prevent projecting ignored.tmp and uploading local.tmp.
	_, err = plat.Stat(localRoot, "ignored.tmp")
	assert.ErrorIs(t, err, os.ErrNotExist)
	_, err = f.NewObject(ctx, "local.tmp")
	assert.ErrorIs(t, err, fs.ErrorObjectNotFound)

	// ChangeGrace defers stale remote delete/update actions right after our own remote write,
	// while still allowing genuinely newer remote revisions through immediately.
	eng.noteRemoteWrite("keep.txt", "old-rev", false)
	actsDel := []Action{{Kind: ActionDeleteLocal, RelPath: "keep.txt"}}
	assert.Empty(t, eng.filterRecentActions(actsDel, time.Now()))
	assert.Len(t, eng.filterRecentActions(actsDel, time.Now().Add(time.Minute)), 1)

	actsStaleRev := []Action{{Kind: ActionUpdateLocalPlaceholder, RelPath: "keep.txt", Remote: &remote.Entry{RelPath: "keep.txt", Rev: "old-rev"}}}
	assert.Empty(t, eng.filterRecentActions(actsStaleRev, time.Now()))

	actsNewRev := []Action{{Kind: ActionUpdateLocalPlaceholder, RelPath: "keep.txt", Remote: &remote.Entry{RelPath: "keep.txt", Rev: "brand-new-rev"}}}
	assert.Len(t, eng.filterRecentActions(actsNewRev, time.Now()), 1)

	// Rev-checked ActionDeleteRemote refuses to delete a newer remote version.
	putRemoteFile(t, f, "keep.txt", []byte("v2-newer"), t1.Add(time.Minute))
	be, ok, err := eng.store.FindByPath("keep.txt")
	require.NoError(t, err)
	require.True(t, ok)
	err = eng.applyAction(fctx, "r1", Action{
		Kind:    ActionDeleteRemote,
		RelPath: "keep.txt",
		Base:    &be,
		Remote:  &remote.Entry{RelPath: "keep.txt"},
	}, 0)
	require.ErrorIs(t, err, cfapi.ErrStale)
	_, err = f.NewObject(ctx, "keep.txt")
	require.NoError(t, err, "newer remote file must not be deleted")
}

func TestDirectoryRenameWithDirMove(t *testing.T) {
	ctx := context.Background()
	f, err := fs.NewFs(ctx, ":memory:ondemand-dir-rename")
	require.NoError(t, err)

	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	putRemoteFile(t, f, "olddir/a.txt", []byte("alpha"), now)
	putRemoteFile(t, f, "olddir/sub/b.txt", []byte("beta"), now)

	plat := newFakePlatform()
	localRoot := filepath.Join(t.TempDir(), "root")
	stateDir := filepath.Join(t.TempDir(), "state")

	eng, err := newTestEngine(t, ":memory:ondemand-dir-rename", plat, f, localRoot, stateDir, nil)
	require.NoError(t, err)
	defer func() { _ = eng.Close() }()
	require.NoError(t, plat.EnsureRegistered(ctx, cfapi.Registration{Path: localRoot, RootID: "r1"}))
	require.NoError(t, eng.SyncOnce(ctx))

	// Simulate local directory rename preserving NTFS FileIDs on dir and descendants.
	plat.mu.Lock()
	for _, pair := range [][2]string{
		{"olddir", "newdir"},
		{"olddir/a.txt", "newdir/a.txt"},
		{"olddir/sub", "newdir/sub"},
		{"olddir/sub/b.txt", "newdir/sub/b.txt"},
	} {
		fe := plat.entries[PathKey(pair[0])]
		delete(plat.entries, PathKey(pair[0]))
		fe.entry.RelPath = pair[1]
		plat.entries[PathKey(pair[1])] = fe
	}
	plat.mu.Unlock()

	require.NoError(t, eng.SyncLocal(ctx))

	_, err = f.NewObject(ctx, "olddir/a.txt")
	assert.ErrorIs(t, err, fs.ErrorObjectNotFound)
	_, err = f.NewObject(ctx, "newdir/a.txt")
	require.NoError(t, err)
	_, err = f.NewObject(ctx, "newdir/sub/b.txt")
	require.NoError(t, err)

	_, oldTracked, err := eng.store.FindByPath("olddir/a.txt")
	require.NoError(t, err)
	assert.False(t, oldTracked)
	_, newTracked, err := eng.store.FindByPath("newdir/sub/b.txt")
	require.NoError(t, err)
	assert.True(t, newTracked)
}

type slowModTimeFs struct {
	fs.Fs
	features *fs.Features
}

func (s slowModTimeFs) Features() *fs.Features { return s.features }

func TestResyncCleanPlaceholderMatrix(t *testing.T) {
	for _, slowModTime := range []bool{false, true} {
		name := "normal"
		if slowModTime {
			name = "slow_modtime_s3_like"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			memFs, err := fs.NewFs(ctx, ":memory:ondemand-resync-matrix-"+name)
			require.NoError(t, err)
			var f fs.Fs = memFs
			if slowModTime {
				ft := *memFs.Features()
				ft.SlowModTime = true
				f = slowModTimeFs{Fs: memFs, features: &ft}
			}

			t1 := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
			t2 := t1.Add(time.Hour)

			// Seed remote files covering every matrix cell:
			// {hydrated, dehydrated} x {remote deleted, same-size modified, size changed} + unchanged + dirs.
			putRemoteFile(t, memFs, "hyd-del.txt", []byte("hyd-del"), t1)
			putRemoteFile(t, memFs, "deh-del.txt", []byte("deh-del"), t1)
			putRemoteFile(t, memFs, "hyd-same-size.txt", []byte("aaaa1111"), t1)
			putRemoteFile(t, memFs, "deh-same-size.txt", []byte("bbbb1111"), t1)
			putRemoteFile(t, memFs, "hyd-resized.txt", []byte("short"), t1)
			putRemoteFile(t, memFs, "deh-resized.txt", []byte("short"), t1)
			putRemoteFile(t, memFs, "hyd-unchanged.txt", []byte("stay-hydrated"), t1)
			putRemoteFile(t, memFs, "gone-dir/child.txt", []byte("gone"), t1)
			putRemoteFile(t, memFs, "keep-dir/child.txt", []byte("gone"), t1)

			plat := newFakePlatform()
			localRoot := filepath.Join(t.TempDir(), "root")
			stateDir := filepath.Join(t.TempDir(), "state")

			eng, err := newTestEngine(t, ":memory:ondemand-resync-matrix-"+name, plat, f, localRoot, stateDir, nil)
			require.NoError(t, err)
			require.NoError(t, plat.EnsureRegistered(ctx, cfapi.Registration{Path: localRoot, RootID: "r1"}))

			// Initial sync creates clean dehydrated placeholders.
			require.NoError(t, eng.SyncOnce(ctx))

			// Hydrate the "hyd-*" files locally (with matching bytes & SyncStamp).
			hydrateWithContent := func(rel string, data []byte) {
				plat.mu.Lock()
				fe := plat.entries[PathKey(rel)]
				fe.content = append([]byte(nil), data...)
				fe.entry.OnDisk = int64(len(data))
				plat.mu.Unlock()
			}
			hydrateWithContent("hyd-del.txt", []byte("hyd-del"))
			hydrateWithContent("hyd-same-size.txt", []byte("aaaa1111"))
			hydrateWithContent("hyd-resized.txt", []byte("short"))
			hydrateWithContent("hyd-unchanged.txt", []byte("stay-hydrated"))
			// Run a local pass so hydrated clean files receive SyncStamp ADS.
			require.NoError(t, eng.SyncLocal(ctx))
			require.NoError(t, eng.Close())

			// Apply remote changes while engine is stopped / before --resync.
			rmObj := func(rel string) {
				o, err := memFs.NewObject(ctx, rel)
				require.NoError(t, err)
				require.NoError(t, o.Remove(ctx))
			}
			rmObj("hyd-del.txt")
			rmObj("deh-del.txt")
			rmObj("gone-dir/child.txt")
			require.NoError(t, memFs.Rmdir(ctx, "gone-dir"))
			rmObj("keep-dir/child.txt")
			require.NoError(t, memFs.Rmdir(ctx, "keep-dir"))

			// Same-size content changes (even with same t1 on normal backend / zero modtime on SlowModTime).
			putRemoteFile(t, memFs, "hyd-same-size.txt", []byte("XXXX9999"), t1)
			putRemoteFile(t, memFs, "deh-same-size.txt", []byte("YYYY9999"), t1)
			// Size changes.
			putRemoteFile(t, memFs, "hyd-resized.txt", []byte("much-longer-remote-v2"), t2)
			putRemoteFile(t, memFs, "deh-resized.txt", []byte("much-longer-remote-v2"), t2)

			// Add a genuinely new ordinary local file inside keep-dir (whose remote dir was deleted).
			plat.putOrdinary("keep-dir/new-local.txt", []byte("brand-new"), t2)

			// Re-open with Resync=true (loses base ledger while keeping placeholders on disk).
			eng2, err := newTestEngine(t, ":memory:ondemand-resync-matrix-"+name, plat, f, localRoot, stateDir, func(c *Config) {
				c.Resync = true
			})
			require.NoError(t, err)
			defer func() { _ = eng2.Close() }()

			require.NoError(t, eng2.SyncOnce(ctx))

			// 1 & 2: Remote-deleted clean placeholders (hydrated & dehydrated) must be removed locally and never resurrected.
			for _, rel := range []string{"hyd-del.txt", "deh-del.txt", "gone-dir/child.txt", "gone-dir"} {
				_, err = plat.Stat(localRoot, rel)
				assert.ErrorIs(t, err, os.ErrNotExist, "%s should be removed locally", rel)
				_, err = memFs.NewObject(ctx, rel)
				assert.ErrorIs(t, err, fs.ErrorObjectNotFound, "%s must not resurrect on remote", rel)
			}

			// 3 & 4: Same-size remote content modification must refresh placeholders (never mark stale bytes as new Rev, never conflict).
			for _, rel := range []string{"hyd-same-size.txt", "deh-same-size.txt"} {
				st, err := plat.Stat(localRoot, rel)
				require.NoError(t, err)
				assert.True(t, st.IsClean(), "%s should be clean", rel)
				assert.Equal(t, int64(0), st.OnDisk, "%s must be dehydrated to avoid serving stale bytes", rel)
				assert.Equal(t, int64(8), st.Size)
			}
			// Fetching hyd-same-size.txt must deliver the new remote content.
			stSame, err := plat.Stat(localRoot, "hyd-same-size.txt")
			require.NoError(t, err)
			var fetched bytes.Buffer
			err = eng2.handleFetch(ctx, cfapi.FetchRequest{
				Identity: stSame.Identity,
				RelPath:  "hyd-same-size.txt",
				Size:     stSame.Size,
				Offset:   0,
				Length:   stSame.Size,
				Transfer: func(_ int64, data []byte) error {
					_, _ = fetched.Write(data)
					return nil
				},
			})
			require.NoError(t, err)
			assert.Equal(t, "XXXX9999", fetched.String())

			// 5 & 6: Resized remote files must update cleanly with zero conflict copies.
			for _, rel := range []string{"hyd-resized.txt", "deh-resized.txt"} {
				st, err := plat.Stat(localRoot, rel)
				require.NoError(t, err)
				assert.True(t, st.IsClean(), "%s should be clean", rel)
				assert.Equal(t, int64(0), st.OnDisk)
				assert.Equal(t, int64(len("much-longer-remote-v2")), st.Size)
			}

			// 7: Unchanged hydrated clean placeholder must remain hydrated without needless dehydration.
			stUnch, err := plat.Stat(localRoot, "hyd-unchanged.txt")
			require.NoError(t, err)
			assert.True(t, stUnch.IsClean())
			assert.Equal(t, int64(len("stay-hydrated")), stUnch.OnDisk)

			// 8: keep-dir held a new local file, so it must survive and upload the new local file.
			_, err = memFs.NewObject(ctx, "keep-dir/new-local.txt")
			require.NoError(t, err)

			// Verify zero spurious conflict copies exist anywhere in local entries.
			entries, err := plat.Scan(ctx, localRoot)
			require.NoError(t, err)
			for _, e := range entries {
				assert.NotContains(t, e.RelPath, "(conflict ", "clean placeholder resync must not create conflict copy: %s", e.RelPath)
			}

			// Follow-up sync pass must succeed cleanly with zero errors.
			require.NoError(t, eng2.SyncLocal(ctx))
			assert.Empty(t, eng2.Status().RecentErrors)
		})
	}
}

func TestConflictCopyUploadsCleanlyOnNextPass(t *testing.T) {
	ctx := context.Background()
	f, err := fs.NewFs(ctx, ":memory:ondemand-conflict-upload")
	require.NoError(t, err)

	t1 := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	putRemoteFile(t, f, "note.txt", []byte("original"), t1)

	plat := newFakePlatform()
	localRoot := filepath.Join(t.TempDir(), "root")
	stateDir := filepath.Join(t.TempDir(), "state")

	eng, err := newTestEngine(t, ":memory:ondemand-conflict-upload", plat, f, localRoot, stateDir, nil)
	require.NoError(t, err)
	defer func() { _ = eng.Close() }()
	require.NoError(t, plat.EnsureRegistered(ctx, cfapi.Registration{Path: localRoot, RootID: "r1"}))

	require.NoError(t, eng.SyncOnce(ctx))

	// Modify both sides independently.
	putRemoteFile(t, f, "note.txt", []byte("remote-version"), t1.Add(time.Minute))
	plat.modifyLocal("note.txt", []byte("local-version-edited"), t1.Add(2*time.Minute))

	// First pass creates the local conflict copy and projects the remote placeholder at note.txt.
	require.NoError(t, eng.SyncOnce(ctx))

	entries, err := plat.Scan(ctx, localRoot)
	require.NoError(t, err)
	var conflictPath string
	for _, e := range entries {
		if strings.Contains(e.RelPath, "(conflict ") {
			conflictPath = e.RelPath
		}
	}
	require.NotEmpty(t, conflictPath, "expected a local conflict copy")

	// Next pass must upload the conflict copy cleanly to remote and mark it InSync.
	require.NoError(t, eng.SyncLocal(ctx))
	stConflict, err := plat.Stat(localRoot, conflictPath)
	require.NoError(t, err)
	assert.True(t, stConflict.IsClean(), "uploaded conflict copy must be clean and InSync")

	obj, err := f.NewObject(ctx, conflictPath)
	require.NoError(t, err)
	rc, err := obj.Open(ctx)
	require.NoError(t, err)
	gotBytes, err := io.ReadAll(rc)
	require.NoError(t, rc.Close())
	require.NoError(t, err)
	assert.Equal(t, "local-version-edited", string(gotBytes))

	// Guard: uploadLocal on a dehydrated placeholder without a baseline must fail with ErrPartialContent.
	err = eng.uploadLocal(ctx, "r1", cfapi.Entry{
		RelPath:       "orphan.txt",
		IsPlaceholder: true,
		Size:          100,
		OnDisk:        0,
		Modified:      0,
	}, nil, 0)
	require.ErrorIs(t, err, cfapi.ErrPartialContent)
}

func TestRunDebounceReArmsAfterFirstEvent(t *testing.T) {
	ctx := context.Background()
	f, err := fs.NewFs(ctx, ":memory:ondemand-run-debounce")
	require.NoError(t, err)

	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	putRemoteFile(t, f, "song.flac", []byte("audio-bytes"), now)

	plat := newFakePlatform()
	plat.watchCh = make(chan cfapi.WatchEvent, 8)
	localRoot := filepath.Join(t.TempDir(), "root")
	stateDir := filepath.Join(t.TempDir(), "state")

	eng, err := newTestEngine(t, ":memory:ondemand-run-debounce", plat, f, localRoot, stateDir, func(c *Config) {
		c.PollInterval = time.Hour
	})
	require.NoError(t, err)
	defer func() { _ = eng.Close() }()

	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- eng.Run(runCtx)
	}()
	defer func() {
		cancel()
		require.NoError(t, <-done)
	}()

	waitFor := func(desc string, check func() bool) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if check() {
				return
			}
			time.Sleep(25 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for %s", desc)
	}

	// Wait for initial sync.
	waitFor("initial sync", func() bool {
		_, err := plat.Stat(localRoot, "song.flac")
		return err == nil
	})

	// Event 1: triggers the first debounce fire (which sets debounceCh = nil).
	plat.putOrdinary("first.txt", []byte("one"), now)
	plat.watchCh <- cfapi.WatchEvent{Paths: []string{"first.txt"}}
	waitFor("first watch upload", func() bool {
		_, err := f.NewObject(ctx, "first.txt")
		return err == nil
	})

	// Event 2: Explorer requests "Free up space" (PinUnpinned) on a hydrated file.
	// resetDebounce must re-arm debounceCh so this second event is actually processed.
	require.NoError(t, plat.Hydrate(ctx, localRoot, "song.flac"))
	plat.setPin("song.flac", cfapi.PinUnpinned)
	plat.watchCh <- cfapi.WatchEvent{Paths: []string{"song.flac"}}
	waitFor("second watch dehydration", func() bool {
		st, err := plat.Stat(localRoot, "song.flac")
		return err == nil && st.OnDisk == 0 && st.Pin == cfapi.PinUnspecified && st.InSync
	})

	// Event 3: verify subsequent local writes still trigger sync promptly.
	plat.putOrdinary("second.txt", []byte("two"), now)
	plat.watchCh <- cfapi.WatchEvent{Paths: []string{"second.txt"}}
	waitFor("third watch upload", func() bool {
		_, err := f.NewObject(ctx, "second.txt")
		return err == nil
	})
}

func TestVerifyHydratedFileReusesLayer3HashAndSyncStamp(t *testing.T) {
	ctx := context.Background()
	memFs, err := fs.NewFs(ctx, ":memory:ondemand-verify-hydrated")
	require.NoError(t, err)

	// Simulate a SlowHash backend so ListAll does not populate BaseEntry.Hash,
	// forcing verifyHydratedFile to reuse Layer 3 targeted ObjectHash lookup.
	ft := *memFs.Features()
	ft.SlowHash = true
	slowFs := slowModTimeFs{Fs: memFs, features: &ft}

	now := time.Now().UTC().Truncate(time.Second)
	putRemoteFile(t, memFs, "good.bin", []byte("good-payload-bytes"), now)
	putRemoteFile(t, memFs, "bad.bin", []byte("expected-payload-1"), now)

	plat := newFakePlatform()
	localRoot := filepath.Join(t.TempDir(), "root")
	eng, err := newTestEngine(t, ":memory:ondemand-verify-hydrated", plat, slowFs, localRoot, filepath.Join(t.TempDir(), "state"), func(c *Config) {
		c.PollInterval = time.Hour
	})
	require.NoError(t, err)
	defer func() { _ = eng.Close() }()

	require.NoError(t, eng.SyncOnce(ctx))

	goodBase, ok, err := eng.Store().FindByPath("good.bin")
	require.True(t, ok)
	require.NoError(t, err)
	assert.Empty(t, goodBase.Hash, "SlowHash listing should leave base.Hash empty")

	// Simulate chunked hydration completing both files: good.bin intact, bad.bin spliced/corrupted.
	plat.mu.Lock()
	plat.entries[PathKey("good.bin")].content = []byte("good-payload-bytes")
	plat.entries[PathKey("good.bin")].entry.OnDisk = int64(len("good-payload-bytes"))
	plat.entries[PathKey("bad.bin")].content = []byte("CORRUPTED-splice-1")
	plat.entries[PathKey("bad.bin")].entry.OnDisk = int64(len("CORRUPTED-splice-1"))
	plat.mu.Unlock()

	badBase, ok, err := eng.Store().FindByPath("bad.bin")
	require.True(t, ok)
	require.NoError(t, err)

	// Good file passes Layer 3 ObjectHash verification and persists SyncStamp (Layer 1 closure).
	eng.verifyHydratedFile(ctx, "good.bin", goodBase.Identity)
	goodStat, err := plat.Stat(localRoot, "good.bin")
	require.NoError(t, err)
	assert.Equal(t, int64(len("good-payload-bytes")), goodStat.OnDisk)
	stamp, hasStamp, err := plat.ReadSyncStamp(localRoot, "good.bin")
	require.NoError(t, err)
	require.True(t, hasStamp)
	assert.Equal(t, goodBase.RemoteRev, stamp.RemoteRev)

	// Corrupted file fails Layer 3 verification, gets dehydrated, and queues remote refresh.
	eng.verifyHydratedFile(ctx, "bad.bin", badBase.Identity)
	badStat, err := plat.Stat(localRoot, "bad.bin")
	require.NoError(t, err)
	assert.Equal(t, int64(0), badStat.OnDisk, "corrupted hydrated file must be dehydrated")
	targets, _ := eng.drainRemoteChanges()
	assert.Contains(t, targets, "bad.bin")
}

func TestEnginePollDisabledDisplayNameAndOnReady(t *testing.T) {
	ctx := context.Background()
	memFs, err := fs.NewFs(ctx, ":memory:ondemand-poll-disabled")
	require.NoError(t, err)
	now := time.Now().UTC().Truncate(time.Second)
	putRemoteFile(t, memFs, "seed.txt", []byte("seed"), now)

	plat := newFakePlatform()
	localRoot := filepath.Join(t.TempDir(), "root")
	readyCh := make(chan struct{}, 1)

	eng, err := newTestEngine(t, ":memory:ondemand-poll-disabled", plat, memFs, localRoot, filepath.Join(t.TempDir(), "state"), func(c *Config) {
		c.PollInterval = 0
		c.CacheMaxSize = 0
		c.DisplayName = "My Cloud Sync"
		c.OnReady = func() {
			readyCh <- struct{}{}
		}
	})
	require.NoError(t, err)
	defer func() { _ = eng.Close() }()

	assert.Equal(t, time.Duration(0), eng.cfg.PollInterval)
	assert.Equal(t, int64(0), eng.cfg.CacheMaxSize)
	assert.Equal(t, DefaultTransferBufferMax, eng.cfg.TransferBufferMax)

	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- eng.Run(runCtx)
	}()

	select {
	case <-readyCh:
	case <-time.After(3 * time.Second):
		t.Fatal("OnReady callback was not invoked")
	}

	require.Eventually(t, func() bool {
		_, err := plat.Stat(localRoot, "seed.txt")
		return err == nil
	}, 3*time.Second, 20*time.Millisecond)

	plat.mu.Lock()
	gotDisplayName := plat.reg.DisplayName
	plat.mu.Unlock()
	assert.Equal(t, "My Cloud Sync", gotDisplayName)

	cancel()
	require.NoError(t, <-done)
}

func TestEngineStreamingSyncInitialAndDelta(t *testing.T) {
	ctx := context.Background()
	memFs, err := fs.NewFs(ctx, ":memory:ondemand-streaming-sync")
	require.NoError(t, err)

	now := time.Now().UTC().Truncate(time.Second)
	for i := range 600 {
		rel := fmt.Sprintf("batch/dir_%02d/file_%04d.txt", i%10, i)
		putRemoteFile(t, memFs, rel, []byte("payload"), now)
	}

	plat := newFakePlatform()
	localRoot := filepath.Join(t.TempDir(), "root")
	stateDir := filepath.Join(t.TempDir(), "state")
	eng, err := newTestEngine(t, ":memory:ondemand-streaming-sync", plat, memFs, localRoot, stateDir, func(cfg *Config) {
		cfg.PollInterval = time.Hour
	})
	require.NoError(t, err)
	defer func() { _ = eng.Close() }()

	// 1. Streaming empty-root initial sync (> placeholderBatchSize=512 files).
	require.NoError(t, eng.SyncOnce(ctx))
	files, dirs, err := eng.Store().Stats()
	require.NoError(t, err)
	assert.Equal(t, 600, files)
	assert.Equal(t, 11, dirs) // "batch" + 10 subdirs

	// 2. Streaming delta sync: remote modify, remote delete, local modify, local cross-dir rename.
	putRemoteFile(t, memFs, "batch/dir_00/file_0000.txt", []byte("remote-updated"), now.Add(time.Minute))
	objDel, err := memFs.NewObject(ctx, "batch/dir_01/file_0001.txt")
	require.NoError(t, err)
	require.NoError(t, objDel.Remove(ctx))

	plat.modifyLocal("batch/dir_02/file_0002.txt", []byte("local-updated"), now.Add(2*time.Minute))
	// Cross-directory local rename of file_0003.txt from dir_03 to dir_09.
	plat.mu.Lock()
	fe3 := plat.entries[PathKey("batch/dir_03/file_0003.txt")]
	delete(plat.entries, PathKey("batch/dir_03/file_0003.txt"))
	fe3.entry.RelPath = "batch/dir_09/moved_0003.txt"
	plat.entries[PathKey("batch/dir_09/moved_0003.txt")] = fe3
	plat.mu.Unlock()

	require.NoError(t, eng.SyncOnce(ctx))

	// Verify all four delta mutations converged accurately.
	st0, err := plat.Stat(localRoot, "batch/dir_00/file_0000.txt")
	require.NoError(t, err)
	assert.Equal(t, int64(len("remote-updated")), st0.Size)

	_, err = plat.Stat(localRoot, "batch/dir_01/file_0001.txt")
	assert.ErrorIs(t, err, os.ErrNotExist)

	obj2, err := memFs.NewObject(ctx, "batch/dir_02/file_0002.txt")
	require.NoError(t, err)
	assert.Equal(t, int64(len("local-updated")), obj2.Size())

	_, err = memFs.NewObject(ctx, "batch/dir_03/file_0003.txt")
	assert.ErrorIs(t, err, fs.ErrorObjectNotFound)
	objMoved, err := memFs.NewObject(ctx, "batch/dir_09/moved_0003.txt")
	require.NoError(t, err)
	assert.Equal(t, int64(len("payload")), objMoved.Size())
}

type cfapiStyleHydratePlatform struct {
	*fakePlatform
	busyUpdates atomic.Int32
}

func (p *cfapiStyleHydratePlatform) UpdatePlaceholder(ctx context.Context, rootPath, relPath string, expected cfapi.Entry, size int64, modTime time.Time, identity string) (cfapi.Entry, error) {
	if p.busyUpdates.Add(-1) >= 0 {
		return cfapi.Entry{}, replica.ErrBusy
	}
	return p.fakePlatform.UpdatePlaceholder(ctx, rootPath, relPath, expected, size, modTime, identity)
}

func (p *cfapiStyleHydratePlatform) Hydrate(ctx context.Context, _, relPath string) error {
	p.mu.Lock()
	fe := p.entries[PathKey(relPath)]
	handler := p.fetchHandler
	if fe == nil || handler == nil {
		p.mu.Unlock()
		return os.ErrNotExist
	}
	ent := fe.entry
	p.mu.Unlock()

	buf := make([]byte, ent.Size)
	err := handler(ctx, replica.FetchRequest{
		Identity: ent.Identity,
		FileID:   ent.FileID,
		RelPath:  ent.RelPath,
		Size:     ent.Size,
		Offset:   0,
		Length:   ent.Size,
		Transfer: func(offset int64, data []byte) error {
			copy(buf[offset:], data)
			return nil
		},
	})
	if err != nil {
		// Simulate Windows CFAPI translating fetch failures into a generic platform error.
		return errors.New("cfapi: cloud file provider failed")
	}
	p.mu.Lock()
	if cur := p.entries[PathKey(relPath)]; cur != nil {
		cur.content = buf
		cur.entry.OnDisk = int64(len(buf))
	}
	p.mu.Unlock()
	return nil
}

func TestEngineHydrateStaleRefreshAndRemoteRetry(t *testing.T) {
	ctx := context.Background()
	memFs, err := fs.NewFs(ctx, ":memory:ondemand-hydrate-stale-retry")
	require.NoError(t, err)

	t1 := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	t2 := t1.Add(time.Minute)
	putRemoteFile(t, memFs, "empty.bin", []byte("old-empty"), t1)
	putRemoteFile(t, memFs, "partial.bin", []byte("old-partial-data"), t1)
	putRemoteFile(t, memFs, "busy.bin", []byte("v1-busy"), t1)

	plat := &cfapiStyleHydratePlatform{fakePlatform: newFakePlatform()}
	localRoot := filepath.Join(t.TempDir(), "root")
	stateDir := filepath.Join(t.TempDir(), "state")

	eng, err := newTestEngine(t, ":memory:ondemand-hydrate-stale-retry", plat, memFs, localRoot, stateDir, nil)
	require.NoError(t, err)
	defer func() { _ = eng.Close() }()
	require.NoError(t, plat.EnsureRegistered(ctx, cfapi.Registration{Path: localRoot, RootID: "r1"}))
	require.NoError(t, eng.SyncOnce(ctx))

	conn, err := plat.Connect(ctx, localRoot, eng.handleFetch)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()

	// Simulate partial hydration on partial.bin (4 bytes on disk out of 16).
	plat.mu.Lock()
	plat.entries[PathKey("partial.bin")].entry.OnDisk = 4
	plat.entries[PathKey("partial.bin")].content = []byte("old-")
	plat.mu.Unlock()

	// Modify both files remotely without running SyncOnce.
	v2Empty := []byte("new-remote-content-for-empty")
	v2Partial := []byte("new-remote-content-for-partial-placeholder")
	putRemoteFile(t, memFs, "empty.bin", v2Empty, t2)
	putRemoteFile(t, memFs, "partial.bin", v2Partial, t2)

	// 1. Engine.Hydrate must recover on both dehydrated and partially hydrated placeholders
	// even when Platform.Hydrate masks replica.ErrStale behind a platform-specific error.
	require.NoError(t, eng.Hydrate(ctx, "empty.bin"))
	require.NoError(t, eng.Hydrate(ctx, "partial.bin"))

	plat.mu.Lock()
	assert.Equal(t, v2Empty, plat.entries[PathKey("empty.bin")].content)
	assert.Equal(t, int64(len(v2Empty)), plat.entries[PathKey("empty.bin")].entry.Size)
	assert.Equal(t, v2Partial, plat.entries[PathKey("partial.bin")].content)
	assert.Equal(t, int64(len(v2Partial)), plat.entries[PathKey("partial.bin")].entry.Size)
	plat.mu.Unlock()

	// 2. When UpdatePlaceholder returns ErrBusy during SyncRemotePaths, the failed remote path
	// must be recorded for retryCh rather than dropped.
	v2Busy := []byte("v2-busy-updated")
	putRemoteFile(t, memFs, "busy.bin", v2Busy, t2)
	plat.busyUpdates.Store(1)

	require.NoError(t, eng.SyncRemotePaths(ctx, map[string]bool{"busy.bin": false}))
	due := eng.drainDueRemoteRetries(time.Now().Add(time.Minute))
	require.Contains(t, due, "busy.bin")

	require.NoError(t, eng.SyncRemotePaths(ctx, due))
	stBusy, err := plat.Stat(localRoot, "busy.bin")
	require.NoError(t, err)
	assert.Equal(t, int64(len(v2Busy)), stBusy.Size)
}
