package fuseplat

import (
	"context"
	"errors"
	"io"
	"os"
	"sync"
	"time"

	"github.com/rclone/rclone/cmd/ondemand/internal/replica"
	"github.com/rclone/rclone/fs/hash"
)

// Options configures a FUSE-backed on-demand replica.Platform instance.
type Options struct {
	StateDir          string
	ChunkSize         int64
	CacheMaxSize      int64
	CacheMinFreeSpace int64
	AllowOther        bool
	DebugFUSE         bool
	NoMount           bool
}

// Platform implements replica.Platform (and optional CoW/ChangeLog/LRU/Symlink extensions)
// backed by LocalStore and a Linux FUSE overlay mount.
type Platform struct {
	opts     Options
	hydrator *hydratorState

	mu           sync.Mutex
	store        *LocalStore
	onFetch      replica.FetchHandler
	onFullHyd    func(relPath, identity string)
	evictCh      chan struct{}
	evictStop    chan struct{}
	evictDone    chan struct{}
	evictStarted bool

	watchMu sync.Mutex
	watchCh chan replica.WatchEvent
}

var (
	_ replica.Platform                  = (*Platform)(nil)
	_ replica.SnapshotProvider          = (*Platform)(nil)
	_ replica.AtomicSyncStamper         = (*Platform)(nil)
	_ replica.ChangeLogProvider         = (*Platform)(nil)
	_ replica.CaseFoldConfigurator      = (*Platform)(nil)
	_ replica.PinController             = (*Platform)(nil)
	_ replica.HydrateVerifyRegistrar    = (*Platform)(nil)
	_ replica.SymlinkPlaceholderUpdater = (*Platform)(nil)
	_ replica.CacheController           = (*Platform)(nil)
)

// New returns a FUSE-backed replica.Platform configured by opts.
func New(opts Options) *Platform {
	if opts.ChunkSize <= 0 {
		opts.ChunkSize = DefaultChunkSize
	}
	return &Platform{
		opts:     opts,
		hydrator: newHydratorState(),
	}
}

func (p *Platform) chunkSize() int64 {
	if p.opts.ChunkSize > 0 {
		return p.opts.ChunkSize
	}
	return DefaultChunkSize
}

func (p *Platform) stateDirFor(rootPath string) (string, error) {
	if p.opts.StateDir != "" {
		return p.opts.StateDir, nil
	}
	return replica.DefaultStateDir(rootPath)
}

func (p *Platform) activeStore() *LocalStore {
	p.mu.Lock()
	s := p.store
	p.mu.Unlock()
	return s
}

func (p *Platform) fetchHandler() replica.FetchHandler {
	p.mu.Lock()
	fn := p.onFetch
	p.mu.Unlock()
	return fn
}

func (p *Platform) notifyFullHydrated(relPath, identity string) {
	p.mu.Lock()
	fn := p.onFullHyd
	p.mu.Unlock()
	if fn != nil {
		go fn(relPath, identity)
	}
}

// SetFullHydrateCallback installs a callback invoked when chunked hydration completes a full file.
func (p *Platform) SetFullHydrateCallback(fn func(relPath, identity string)) {
	p.mu.Lock()
	p.onFullHyd = fn
	p.mu.Unlock()
}

func (p *Platform) startEvictor() {
	p.mu.Lock()
	if p.evictStarted {
		p.mu.Unlock()
		return
	}
	p.evictStarted = true
	p.evictCh = make(chan struct{}, 1)
	p.evictStop = make(chan struct{})
	p.evictDone = make(chan struct{})
	stopCh := p.evictStop
	doneCh := p.evictDone
	evictCh := p.evictCh
	p.mu.Unlock()

	go func() {
		defer close(doneCh)
		for {
			select {
			case <-stopCh:
				return
			case <-evictCh:
				if store := p.activeStore(); store != nil {
					store.EvictLRU(p.opts.CacheMaxSize, p.opts.CacheMinFreeSpace, false)
				}
			}
		}
	}()
}

func (p *Platform) stopEvictor() {
	p.mu.Lock()
	if !p.evictStarted {
		p.mu.Unlock()
		return
	}
	p.evictStarted = false
	stopCh := p.evictStop
	doneCh := p.evictDone
	p.mu.Unlock()

	close(stopCh)
	<-doneCh
}

func (p *Platform) triggerEvict() {
	if p.opts.CacheMaxSize <= 0 && p.opts.CacheMinFreeSpace <= 0 {
		return
	}
	p.mu.Lock()
	ch := p.evictCh
	started := p.evictStarted
	p.mu.Unlock()
	if started && ch != nil {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (p *Platform) ensureStore(rootPath, rootID string) (*LocalStore, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.store != nil {
		if rootID != "" && p.store.Meta().RootID != "" && p.store.Meta().RootID != rootID {
			return nil, replica.ErrRootMismatch
		}
		return p.store, nil
	}
	stateDir, err := p.stateDirFor(rootPath)
	if err != nil {
		return nil, err
	}
	store, err := OpenLocalStore(stateDir, rootID, rootPath)
	if err != nil {
		return nil, err
	}
	p.store = store
	return store, nil
}

// Close closes the underlying LocalStore and stops background workers.
func (p *Platform) Close() error {
	p.stopEvictor()
	p.mu.Lock()
	s := p.store
	p.store = nil
	p.onFetch = nil
	p.mu.Unlock()
	if s != nil {
		return s.Close()
	}
	return nil
}

func (p *Platform) emitWatch(paths ...string) {
	p.watchMu.Lock()
	ch := p.watchCh
	p.watchMu.Unlock()
	if ch == nil {
		return
	}
	ev := replica.WatchEvent{Paths: paths}
	if len(paths) == 0 {
		ev.Overflow = true
	}
	select {
	case ch <- ev:
	default:
		select {
		case <-ch:
		default:
		}
		select {
		case ch <- replica.WatchEvent{Overflow: true}:
		default:
		}
	}
}

// IsRegistered reports whether reg.Path has an existing local.db bound to reg.RootID.
func (p *Platform) IsRegistered(reg replica.Registration) (bool, error) {
	stateDir, err := p.stateDirFor(reg.Path)
	if err != nil {
		return false, err
	}
	if s := p.activeStore(); s != nil {
		m := s.Meta()
		if reg.RootID != "" && m.RootID != "" && m.RootID != reg.RootID {
			return false, replica.ErrRootMismatch
		}
		return true, nil
	}
	meta, found, err := InspectRootMeta(stateDir)
	if err != nil {
		return false, err
	}
	if !found {
		return false, nil
	}
	if reg.RootID != "" && meta.RootID != "" && meta.RootID != reg.RootID {
		return false, replica.ErrRootMismatch
	}
	return true, nil
}

// EnsureRegistered ensures the mountpoint directory and LocalStore exist and match reg.RootID.
func (p *Platform) EnsureRegistered(_ context.Context, reg replica.Registration) error {
	if err := os.MkdirAll(reg.Path, 0o755); err != nil {
		return err
	}
	_, err := p.ensureStore(reg.Path, reg.RootID)
	return err
}

// Unregister closes LocalStore and removes local.db and backing data files.
func (p *Platform) Unregister(_ context.Context, reg replica.Registration) error {
	if err := p.Close(); err != nil {
		return err
	}
	stateDir, err := p.stateDirFor(reg.Path)
	if err != nil {
		return err
	}
	_ = os.Remove(stateDir + "/local.db")
	_ = os.RemoveAll(stateDir + "/data")
	return nil
}

// VolumeSerial returns the backing filesystem device ID for path.
func (p *Platform) VolumeSerial(path string) (uint64, error) {
	return volumeSerial(path)
}

// Connect mounts the FUSE overlay at rootPath (unless Options.NoMount is set) and hooks onFetch.
func (p *Platform) Connect(ctx context.Context, rootPath string, onFetch replica.FetchHandler) (io.Closer, error) {
	store, err := p.ensureStore(rootPath, "")
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	p.onFetch = onFetch
	p.mu.Unlock()
	p.startEvictor()

	if p.opts.NoMount {
		return closerFunc(func() error {
			return p.Close()
		}), nil
	}

	unmount, err := mountFUSE(ctx, rootPath, p, store)
	if err != nil {
		p.stopEvictor()
		p.mu.Lock()
		p.onFetch = nil
		p.mu.Unlock()
		return nil, err
	}
	return closerFunc(func() error {
		uerr := unmount()
		cerr := p.Close()
		return errors.Join(uerr, cerr)
	}), nil
}

// Watch returns a channel receiving local mutation events emitted by the FUSE frontend.
func (p *Platform) Watch(_ context.Context, _ string) (<-chan replica.WatchEvent, func() error, error) {
	ch := make(chan replica.WatchEvent, 256)
	p.watchMu.Lock()
	p.watchCh = ch
	p.watchMu.Unlock()
	var once sync.Once
	stop := func() error {
		once.Do(func() {
			p.watchMu.Lock()
			if p.watchCh == ch {
				p.watchCh = nil
			}
			p.watchMu.Unlock()
			close(ch)
		})
		return nil
	}
	return ch, stop, nil
}

// Scan enumerates all live items under rootPath without triggering hydration.
func (p *Platform) Scan(_ context.Context, rootPath string) ([]replica.Entry, error) {
	store, err := p.ensureStore(rootPath, "")
	if err != nil {
		return nil, err
	}
	return store.Scan(), nil
}

// Stat inspects one relative path without triggering hydration.
func (p *Platform) Stat(rootPath, relPath string) (replica.Entry, error) {
	store, err := p.ensureStore(rootPath, "")
	if err != nil {
		return replica.Entry{}, err
	}
	it, ok := store.GetByPath(relPath)
	if !ok {
		return replica.Entry{}, os.ErrNotExist
	}
	return it.Entry(), nil
}

// CreatePlaceholder creates a single synchronized placeholder.
func (p *Platform) CreatePlaceholder(rootPath, relPath string, isDir bool, size int64, modTime time.Time, identity string) (replica.Entry, error) {
	store, err := p.ensureStore(rootPath, "")
	if err != nil {
		return replica.Entry{}, err
	}
	return store.CreatePlaceholder(replica.PlaceholderSpec{
		RelPath:  relPath,
		IsDir:    isDir,
		Size:     size,
		ModTime:  modTime,
		Identity: identity,
	})
}

// CreatePlaceholders creates multiple synchronized placeholders in one bbolt transaction.
func (p *Platform) CreatePlaceholders(rootPath string, specs []replica.PlaceholderSpec) ([]replica.Entry, []error) {
	store, err := p.ensureStore(rootPath, "")
	if err != nil {
		entries := make([]replica.Entry, len(specs))
		errs := make([]error, len(specs))
		for i := range errs {
			errs[i] = err
		}
		return entries, errs
	}
	return store.CreatePlaceholders(specs)
}

// UpdatePlaceholder refreshes a clean placeholder's remote metadata and discards stale local bytes.
func (p *Platform) UpdatePlaceholder(_ context.Context, rootPath, relPath string, expected replica.Entry, size int64, modTime time.Time, identity string) (replica.Entry, error) {
	store, err := p.ensureStore(rootPath, "")
	if err != nil {
		return replica.Entry{}, err
	}
	return store.UpdatePlaceholder(relPath, expected, size, modTime, identity)
}

// UpdateSymlinkPlaceholder refreshes a clean symlink placeholder's target and metadata.
func (p *Platform) UpdateSymlinkPlaceholder(_ context.Context, rootPath, relPath string, expected replica.Entry, target string, modTime time.Time, identity string) (replica.Entry, error) {
	store, err := p.ensureStore(rootPath, "")
	if err != nil {
		return replica.Entry{}, err
	}
	return store.UpdateSymlinkPlaceholder(relPath, expected, target, modTime, identity)
}

// SyncMetadataInSync updates a placeholder's metadata and marks it clean without downloading bytes.
func (p *Platform) SyncMetadataInSync(_ context.Context, rootPath, relPath string, expected replica.Entry, modTime time.Time, identity string) (replica.Entry, error) {
	store, err := p.ensureStore(rootPath, "")
	if err != nil {
		return replica.Entry{}, err
	}
	return store.SyncMetadataInSync(relPath, expected, modTime, identity)
}

// AcquireSnapshot returns a zero-copy sealed CoW upload snapshot of relPath.
func (p *Platform) AcquireSnapshot(_ context.Context, rootPath, relPath string, expected replica.Entry, allowOpenWriters bool) (replica.Snapshot, error) {
	store, err := p.ensureStore(rootPath, "")
	if err != nil {
		return replica.Snapshot{}, err
	}
	return store.AcquireSnapshot(relPath, expected, allowOpenWriters)
}

// SnapshotAndCheck copies a fully hydrated local file to dstFile under a concurrency fence.
func (p *Platform) SnapshotAndCheck(_ context.Context, rootPath, relPath string, expected replica.Entry, dstFile string) (replica.Entry, error) {
	store, err := p.ensureStore(rootPath, "")
	if err != nil {
		return replica.Entry{}, err
	}
	cur, ok := store.GetByPath(relPath)
	if !ok {
		return replica.Entry{}, os.ErrNotExist
	}
	if cur.IsDir {
		return replica.Entry{}, errIsDir
	}

	lk := store.FileLock(cur.Ino)
	lk.RLock()
	defer lk.RUnlock()

	cur, ok = store.GetByIno(cur.Ino)
	if !ok {
		return replica.Entry{}, os.ErrNotExist
	}
	if (expected.FileID != "" && cur.FileID != expected.FileID) || (expected.USN != 0 && cur.USN != expected.USN) {
		return replica.Entry{}, replica.ErrStale
	}
	if store.HasOpenWriters(cur.Ino) {
		return replica.Entry{}, replica.ErrBusy
	}
	if cur.IsPlaceholder && !cur.Ranges.IsFull(cur.Size) {
		return replica.Entry{}, replica.ErrPartialContent
	}
	if err := store.CopyBackingTo(cur.FileID, cur.Size, dstFile); err != nil {
		return replica.Entry{}, err
	}
	return cur.Entry(), nil
}

// HashLocal streams a fully hydrated local file into ht without copying it to disk.
func (p *Platform) HashLocal(_ context.Context, rootPath, relPath string, expected replica.Entry, ht hash.Type) (string, error) {
	store, err := p.ensureStore(rootPath, "")
	if err != nil {
		return "", err
	}
	cur, ok := store.GetByPath(relPath)
	if !ok {
		return "", os.ErrNotExist
	}
	if cur.IsDir {
		return "", errIsDir
	}

	lk := store.FileLock(cur.Ino)
	lk.RLock()
	defer lk.RUnlock()

	cur, ok = store.GetByIno(cur.Ino)
	if !ok {
		return "", os.ErrNotExist
	}
	if (expected.FileID != "" && cur.FileID != expected.FileID) || (expected.USN != 0 && cur.USN != expected.USN) {
		return "", replica.ErrStale
	}
	if store.HasOpenWriters(cur.Ino) {
		return "", replica.ErrBusy
	}
	if cur.IsPlaceholder && !cur.Ranges.IsFull(cur.Size) {
		return "", replica.ErrPartialContent
	}

	hasher, err := hash.NewMultiHasherTypes(hash.NewHashSet(ht))
	if err != nil {
		return "", err
	}
	if cur.Size > 0 {
		f, err := os.Open(store.DataPath(cur.FileID))
		if err != nil {
			return "", err
		}
		defer func() { _ = f.Close() }()
		if _, err := io.CopyN(hasher, f, cur.Size); err != nil {
			return "", err
		}
	}
	return hasher.Sums()[ht], nil
}

// ReadSyncStamp reads the persisted per-file SyncStamp if present.
func (p *Platform) ReadSyncStamp(rootPath, relPath string) (replica.SyncStamp, bool, error) {
	store, err := p.ensureStore(rootPath, "")
	if err != nil {
		return replica.SyncStamp{}, false, err
	}
	return store.ReadSyncStamp(relPath)
}

// WriteSyncStamp persists a per-file SyncStamp without altering file mtime or USN.
func (p *Platform) WriteSyncStamp(rootPath, relPath string, stamp replica.SyncStamp) error {
	store, err := p.ensureStore(rootPath, "")
	if err != nil {
		return err
	}
	return store.WriteSyncStamp(relPath, stamp)
}

// MarkInSync marks an uploaded file or directory as synchronized under a FileID + USN fence.
func (p *Platform) MarkInSync(_ context.Context, rootPath, relPath string, expected replica.Entry, identity string) (replica.Entry, error) {
	store, err := p.ensureStore(rootPath, "")
	if err != nil {
		return replica.Entry{}, err
	}
	return store.MarkInSync(relPath, expected, identity)
}

// MarkInSyncWithStamp atomically persists MarkInSync and SyncStamp in one bbolt transaction.
func (p *Platform) MarkInSyncWithStamp(_ context.Context, rootPath, relPath string, expected replica.Entry, identity string, stamp *replica.SyncStamp) (replica.Entry, error) {
	store, err := p.ensureStore(rootPath, "")
	if err != nil {
		return replica.Entry{}, err
	}
	return store.MarkInSyncWithStamp(relPath, expected, identity, stamp)
}

// RemoveLocal removes a clean file, symlink, or empty directory after verifying identity.
func (p *Platform) RemoveLocal(rootPath, relPath string, expected replica.Entry) error {
	store, err := p.ensureStore(rootPath, "")
	if err != nil {
		return err
	}
	return store.RemoveLocal(relPath, expected)
}

// RenameLocal moves oldRel to newRel in O(1) time after verifying identity.
func (p *Platform) RenameLocal(rootPath, oldRel, newRel string, expected replica.Entry) error {
	store, err := p.ensureStore(rootPath, "")
	if err != nil {
		return err
	}
	return store.RenameLocal(oldRel, newRel, expected)
}

// Hydrate downloads all missing byte ranges of relPath so it is fully available offline.
func (p *Platform) Hydrate(ctx context.Context, rootPath, relPath string) error {
	store, err := p.ensureStore(rootPath, "")
	if err != nil {
		return err
	}
	it, ok := store.GetByPath(relPath)
	if !ok {
		return os.ErrNotExist
	}
	if it.IsDir || it.IsSymlink {
		return nil
	}
	lk := store.FileLock(it.Ino)
	lk.Lock()
	defer lk.Unlock()
	_, err = p.ensureFullLocked(ctx, store, it.Ino)
	return err
}

// Dehydrate releases on-disk bytes for a clean synchronized placeholder file.
func (p *Platform) Dehydrate(_ context.Context, rootPath, relPath string) error {
	store, err := p.ensureStore(rootPath, "")
	if err != nil {
		return err
	}
	return store.Dehydrate(relPath)
}

// ApplyDirPin propagates pin recursively to placeholder entries under relPath.
func (p *Platform) ApplyDirPin(_ context.Context, rootPath, relPath string, pin replica.PinState) error {
	store, err := p.ensureStore(rootPath, "")
	if err != nil {
		return err
	}
	return store.ApplyDirPin(relPath, pin)
}

// SetPinPath updates the pin state of relPath and emits a watch wake-up event.
func (p *Platform) SetPinPath(_ context.Context, rootPath, relPath string, pin replica.PinState) error {
	store, err := p.ensureStore(rootPath, "")
	if err != nil {
		return err
	}
	it, ok := store.GetByPath(relPath)
	if !ok {
		return os.ErrNotExist
	}
	rel, err := store.SetPin(it.Ino, pin)
	if err != nil {
		return err
	}
	if rel != "" {
		p.emitWatch(rel)
	} else {
		p.emitWatch()
	}
	return nil
}

// CurrentUSN returns the latest USN recorded in LocalStore.
func (p *Platform) CurrentUSN(rootPath string) (int64, error) {
	store, err := p.ensureStore(rootPath, "")
	if err != nil {
		return 0, err
	}
	return store.CurrentUSN(), nil
}

// ChangesSince returns recorded local mutations since sinceUSN.
func (p *Platform) ChangesSince(rootPath string, sinceUSN int64, limit int) ([]replica.Change, int64, bool, error) {
	store, err := p.ensureStore(rootPath, "")
	if err != nil {
		return nil, 0, false, err
	}
	return store.ChangesSince(sinceUSN, limit)
}

// SetCaseInsensitive configures combined local/remote case folding on the LocalStore.
func (p *Platform) SetCaseInsensitive(rootPath string, fold bool) error {
	store, err := p.ensureStore(rootPath, "")
	if err != nil {
		return err
	}
	return store.SetCaseInsensitive(fold)
}

// EvictCache runs an LRU eviction pass against the configured cache limits.
func (p *Platform) EvictCache(_ context.Context, rootPath string) (int, int64, error) {
	store, err := p.ensureStore(rootPath, "")
	if err != nil {
		return 0, 0, err
	}
	files, bytesFreed := store.EvictLRU(p.opts.CacheMaxSize, p.opts.CacheMinFreeSpace, false)
	return files, bytesFreed, nil
}

// OnDiskBytes returns total materialized bytes across clean placeholders.
func (p *Platform) OnDiskBytes(rootPath string) int64 {
	store, err := p.ensureStore(rootPath, "")
	if err != nil {
		return 0
	}
	return store.OnDiskBytes()
}

type closerFunc func() error

func (f closerFunc) Close() error { return f() }
