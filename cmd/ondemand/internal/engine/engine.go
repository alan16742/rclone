package engine

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rclone/rclone/cmd/ondemand/internal/cfapi"
	"github.com/rclone/rclone/cmd/ondemand/internal/remote"
	"github.com/rclone/rclone/cmd/ondemand/internal/replica"
	"github.com/rclone/rclone/fs"
)

const (
	// DefaultPollInterval is the default period between remote reconciliation passes.
	DefaultPollInterval = time.Minute
	// DefaultWriteBack is the default quiet period after a local write before uploading.
	DefaultWriteBack = 5 * time.Second
	// DefaultChangeGrace is how long a remote listing may lag behind our own recent remote writes.
	DefaultChangeGrace = 30 * time.Second
	// DefaultCacheMaxSize is the default LRU budget for hydrated clean local files.
	DefaultCacheMaxSize int64 = 10 << 30
	// DefaultTransferBufferMax is the default disk budget for temporary fetch and snapshot files.
	DefaultTransferBufferMax int64 = 10 << 30

	maxScopedPaths               = 64
	changeNotifyFullSyncInterval = time.Hour
	busyRetryDelay               = time.Second
	maxBackoffDelay              = 5 * time.Minute
)

// Config configures a foreground ondemand sync engine instance.
type Config struct {
	RemoteSpec        string
	LocalPath         string
	StateDir          string
	PollInterval      time.Duration
	WriteBack         time.Duration
	WriteBackMax      time.Duration
	ChangeGrace       time.Duration
	Resync            bool
	ResyncSizeOnly    bool
	Links             bool
	NoShell           bool
	CacheMaxSize      int64
	TransferBufferMax int64
	Version           string
	Platform          replica.Platform
	RemoteFactory     remote.FsFactory
}

type recentWrite struct {
	at      time.Time
	prevRev string
	deleted bool
}

// transferLimiter bounds concurrent file-level transfers across uploads, downloads,
// and remote file mutations according to fs.GetConfig(ctx).Transfers.
type transferLimiter struct {
	mu     sync.Mutex
	active int
	notify chan struct{}
}

func (l *transferLimiter) acquire(ctx context.Context) (func(), error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		limit := max(fs.GetConfig(ctx).Transfers, 1)
		l.mu.Lock()
		if l.active < limit {
			l.active++
			l.mu.Unlock()
			var once sync.Once
			return func() {
				once.Do(l.release)
			}, nil
		}
		if l.notify == nil {
			l.notify = make(chan struct{})
		}
		ch := l.notify
		l.mu.Unlock()

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ch:
		}
	}
}

func (l *transferLimiter) release() {
	l.mu.Lock()
	l.active--
	if l.notify != nil {
		close(l.notify)
		l.notify = nil
	}
	l.mu.Unlock()
}

// Engine coordinates local replica placeholders, remote rclone operations, and the bbolt ledger.
type Engine struct {
	cfg       Config
	platform  replica.Platform
	remote    *remote.Client
	store     *Store
	tempDir   string
	status    *statusTracker
	transfers transferLimiter

	syncMu       sync.Mutex
	activeBytes  atomic.Int64
	remoteWakeCh chan struct{}
	retryWakeCh  chan struct{}
	pinnedDirs   map[string]bool

	recentWritesMu sync.Mutex
	recentWrites   map[string]recentWrite

	retryMu    sync.Mutex
	retryAfter map[string]time.Time
	failCounts map[string]int

	remoteNotifyMu   sync.Mutex
	remoteNotify     map[string]bool
	remoteNotifyFull bool

	stampMu        sync.Mutex
	verifiedStamps map[string]replica.SyncStamp
}

// NewEngine initializes the sync engine, verifies root binding, and acquires the per-root lock.
func NewEngine(cfg Config, f fs.Fs) (*Engine, error) {
	if cfg.LocalPath == "" || cfg.RemoteSpec == "" {
		return nil, errors.New("ondemand: remote and local path are required")
	}
	absLocal, err := filepath.Abs(cfg.LocalPath)
	if err != nil {
		return nil, err
	}
	cfg.LocalPath = filepath.Clean(absLocal)
	if err := os.MkdirAll(cfg.LocalPath, 0o755); err != nil {
		return nil, err
	}
	cfg.LocalPath, err = CanonicalLocalPath(cfg.LocalPath)
	if err != nil {
		return nil, err
	}
	if cfg.Platform == nil {
		cfg.Platform = cfapi.NewPlatform()
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = DefaultPollInterval
	}
	if cfg.TransferBufferMax <= 0 {
		if cfg.CacheMaxSize > 0 {
			cfg.TransferBufferMax = cfg.CacheMaxSize
		} else {
			cfg.TransferBufferMax = DefaultTransferBufferMax
		}
	}
	if cfg.CacheMaxSize <= 0 {
		cfg.CacheMaxSize = DefaultCacheMaxSize
	}
	if cfg.StateDir == "" {
		cfg.StateDir, err = DefaultStateDir(cfg.LocalPath)
		if err != nil {
			return nil, err
		}
	}
	vol, err := cfg.Platform.VolumeSerial(cfg.LocalPath)
	if err != nil {
		return nil, err
	}
	store, err := Open(cfg.StateDir, cfg.RemoteSpec, cfg.LocalPath, vol, cfg.Resync)
	if err != nil {
		return nil, err
	}
	tempDir := filepath.Join(cfg.StateDir, "tmp")
	cleanTempFiles(tempDir)
	meta, _ := store.Meta()
	files, dirs, _ := store.Stats()
	var remClient *remote.Client
	if f != nil {
		remClient = remote.New(f)
	} else if cfg.RemoteFactory != nil {
		remClient = remote.NewLazy(cfg.RemoteFactory)
	} else {
		_ = store.Close()
		return nil, errors.New("ondemand: remote fs or RemoteFactory is required")
	}

	eng := &Engine{
		cfg:            cfg,
		platform:       cfg.Platform,
		remote:         remClient,
		store:          store,
		tempDir:        tempDir,
		status:         newStatusTracker(cfg.StateDir, meta, files, dirs),
		remoteWakeCh:   make(chan struct{}, 1),
		retryWakeCh:    make(chan struct{}, 1),
		pinnedDirs:     make(map[string]bool),
		recentWrites:   make(map[string]recentWrite),
		retryAfter:     make(map[string]time.Time),
		failCounts:     make(map[string]int),
		remoteNotify:   make(map[string]bool),
		verifiedStamps: make(map[string]replica.SyncStamp),
	}
	// Apply persisted or connected remote case-insensitivity immediately so offline FUSE operations enforce it.
	eng.syncCaseInsensitive()
	return eng, nil
}

// Close releases the ledger and lock without unregistering the sync root.
func (e *Engine) Close() error {
	cleanTempFiles(e.tempDir)
	if e.status != nil && e.store != nil && e.store.db != nil {
		meta, _ := e.store.Meta()
		files, dirs, _ := e.store.Stats()
		e.status.markStopped(meta, files, dirs)
	}
	return e.store.Close()
}

// Store returns the engine's ledger.
func (e *Engine) Store() *Store {
	return e.store
}

// LocalPath returns the canonical local sync root path.
func (e *Engine) LocalPath() string {
	return e.cfg.LocalPath
}

// StateDir returns the sync root state directory path.
func (e *Engine) StateDir() string {
	return e.cfg.StateDir
}

// Status returns a live point-in-time snapshot of this engine's sync state.
func (e *Engine) Status() StatusSnapshot {
	if e.status == nil {
		return StatusSnapshot{}
	}
	return e.status.snapshot()
}

// Hydrate requests full local download of relPath through the active platform.
func (e *Engine) Hydrate(ctx context.Context, relPath string) error {
	return e.platform.Hydrate(ctx, e.cfg.LocalPath, NormalizeRelPath(relPath))
}

// Dehydrate releases on-disk bytes of a clean synchronized file through the active platform.
func (e *Engine) Dehydrate(ctx context.Context, relPath string) error {
	return e.platform.Dehydrate(ctx, e.cfg.LocalPath, NormalizeRelPath(relPath))
}

// DehydrateAll releases on-disk bytes for all clean synchronized placeholder files under the sync root.
func (e *Engine) DehydrateAll(ctx context.Context) (freed, skipped int, err error) {
	entries, err := e.platform.Scan(ctx, e.cfg.LocalPath)
	if err != nil {
		return 0, 0, err
	}
	for _, ent := range entries {
		if ent.IsDir || ent.IsSymlink || !ent.IsPlaceholder || ent.OnDisk == 0 {
			continue
		}
		if !ent.IsClean() {
			skipped++
			continue
		}
		if derr := e.platform.Dehydrate(ctx, e.cfg.LocalPath, ent.RelPath); derr != nil {
			if errors.Is(derr, replica.ErrDirty) || errors.Is(derr, replica.ErrBusy) {
				skipped++
				continue
			}
			return freed, skipped, derr
		}
		freed++
	}
	return freed, skipped, nil
}

// SetPin updates the desired PinState of relPath on platforms that support programmatic pin control.
func (e *Engine) SetPin(ctx context.Context, relPath string, pin replica.PinState) error {
	pc, ok := e.platform.(replica.PinController)
	if !ok {
		return replica.ErrUnsupportedPlatform
	}
	return pc.SetPinPath(ctx, e.cfg.LocalPath, NormalizeRelPath(relPath), pin)
}

func (e *Engine) foldCase() bool {
	if e.store != nil {
		return e.store.FoldCase()
	}
	return replica.LocalCaseInsensitive()
}

func (e *Engine) pathKey(relPath string) string {
	return PathKeyWithFold(relPath, e.foldCase())
}

// syncCaseInsensitive propagates the connected remote backend's CaseInsensitive feature
// into both state.db meta and the local platform (e.g. FUSE collision checks).
func (e *Engine) syncCaseInsensitive() {
	if e.store == nil {
		return
	}
	remoteCI := false
	if meta, err := e.store.Meta(); err == nil {
		remoteCI = meta.RemoteCaseInsensitive
	}
	if e.remote != nil && e.remote.Fs() != nil {
		if actual := e.remote.CaseInsensitive(); actual != remoteCI {
			remoteCI = actual
			_ = e.store.SetRemoteCaseInsensitive(remoteCI)
		}
	}
	if cfg, ok := e.platform.(replica.CaseFoldConfigurator); ok {
		_ = cfg.SetCaseInsensitive(e.cfg.LocalPath, remoteCI)
	}
}

func (e *Engine) refreshStatusMeta() {
	if e.status == nil || e.store == nil {
		return
	}
	meta, err := e.store.Meta()
	if err != nil {
		return
	}
	files, dirs, err := e.store.Stats()
	if err != nil {
		return
	}
	e.status.setMetaAndCounts(meta, files, dirs)
}

func (e *Engine) noteRemoteWrite(relPath, prevRev string, deleted bool) {
	if e.cfg.ChangeGrace <= 0 {
		return
	}
	k := e.pathKey(relPath)
	now := time.Now()
	e.recentWritesMu.Lock()
	e.recentWrites[k] = recentWrite{
		at:      now,
		prevRev: prevRev,
		deleted: deleted,
	}
	for rk, rw := range e.recentWrites {
		if now.Sub(rw.at) > e.cfg.ChangeGrace*2 {
			delete(e.recentWrites, rk)
		}
	}
	e.recentWritesMu.Unlock()
}

func (e *Engine) recentWriteFor(relPath string, listStarted time.Time) (recentWrite, bool) {
	if e.cfg.ChangeGrace <= 0 {
		return recentWrite{}, false
	}
	k := e.pathKey(relPath)
	e.recentWritesMu.Lock()
	rw, ok := e.recentWrites[k]
	e.recentWritesMu.Unlock()
	if !ok {
		return recentWrite{}, false
	}
	if listStarted.Sub(rw.at) > e.cfg.ChangeGrace {
		return recentWrite{}, false
	}
	return rw, true
}

func (e *Engine) filterRecentActions(actions []Action, listStarted time.Time) []Action {
	if e.cfg.ChangeGrace <= 0 || len(actions) == 0 {
		return actions
	}
	out := make([]Action, 0, len(actions))
	for _, act := range actions {
		rw, ok := e.recentWriteFor(act.RelPath, listStarted)
		if !ok {
			out = append(out, act)
			continue
		}
		switch act.Kind {
		case ActionDeleteLocal:
			if !rw.deleted {
				fs.Debugf(nil, "ondemand: deferring stale remote delete on %s within grace window", act.RelPath)
				continue
			}
		case ActionUpdateLocalPlaceholder, ActionCreateLocalPlaceholder, ActionConflictPreserve:
			if act.Remote != nil && rw.prevRev != "" && act.Remote.Rev == rw.prevRev {
				fs.Debugf(nil, "ondemand: deferring stale remote revision on %s within grace window", act.RelPath)
				continue
			}
			if rw.deleted && act.Remote != nil && (rw.prevRev == "" || act.Remote.Rev == rw.prevRev) {
				fs.Debugf(nil, "ondemand: deferring stale remote object after delete on %s within grace window", act.RelPath)
				continue
			}
		case ActionUploadLocal:
			if !rw.deleted && act.Local != nil && act.Local.IsClean() && act.Remote == nil {
				fs.Debugf(nil, "ondemand: deferring stale re-upload of recently uploaded %s within grace window", act.RelPath)
				continue
			}
		}
		out = append(out, act)
	}
	return out
}

func (e *Engine) scheduleRetry(key string, delay time.Duration) {
	e.retryMu.Lock()
	due := time.Now().Add(delay)
	if existing, ok := e.retryAfter[key]; !ok || due.Before(existing) {
		e.retryAfter[key] = due
	}
	e.retryMu.Unlock()
	select {
	case e.retryWakeCh <- struct{}{}:
	default:
	}
}

func (e *Engine) recordActionFailure(key string, err error) (quiet bool) {
	if errors.Is(err, replica.ErrBusy) {
		e.scheduleRetry(key, busyRetryDelay)
		return true
	}
	e.retryMu.Lock()
	count := e.failCounts[key] + 1
	e.failCounts[key] = count
	delay := min(time.Duration(1<<min(count, 8))*time.Second, maxBackoffDelay)
	e.retryAfter[key] = time.Now().Add(delay)
	e.retryMu.Unlock()
	select {
	case e.retryWakeCh <- struct{}{}:
	default:
	}
	return false
}

func (e *Engine) clearRetry(key string) {
	e.retryMu.Lock()
	delete(e.retryAfter, key)
	delete(e.failCounts, key)
	e.retryMu.Unlock()
}

func (e *Engine) isDeferred(key string, now time.Time) bool {
	e.retryMu.Lock()
	due, ok := e.retryAfter[key]
	if ok && !now.Before(due) {
		delete(e.retryAfter, key)
		ok = false
	}
	e.retryMu.Unlock()
	return ok
}

func (e *Engine) nextRetryDelay(now time.Time) (time.Duration, bool) {
	e.retryMu.Lock()
	defer e.retryMu.Unlock()
	var earliest time.Time
	for _, due := range e.retryAfter {
		if earliest.IsZero() || due.Before(earliest) {
			earliest = due
		}
	}
	if earliest.IsZero() {
		return 0, false
	}
	if !earliest.After(now) {
		return 0, true
	}
	return earliest.Sub(now), true
}

func (e *Engine) deferredKeys(now time.Time) []string {
	e.retryMu.Lock()
	defer e.retryMu.Unlock()
	var keys []string
	for k, due := range e.retryAfter {
		if now.Before(due) {
			keys = append(keys, k)
		}
	}
	return keys
}

func (e *Engine) queueRemoteChange(relPath string, isDir bool) {
	rel := NormalizeRelPath(relPath)
	e.remoteNotifyMu.Lock()
	if rel == "" {
		e.remoteNotifyFull = true
	} else if !e.remoteNotifyFull {
		e.remoteNotify[rel] = e.remoteNotify[rel] || isDir
	}
	e.remoteNotifyMu.Unlock()
	select {
	case e.remoteWakeCh <- struct{}{}:
	default:
	}
}

func (e *Engine) drainRemoteChanges() (map[string]bool, bool) {
	e.remoteNotifyMu.Lock()
	full := e.remoteNotifyFull
	e.remoteNotifyFull = false
	targets := e.remoteNotify
	e.remoteNotify = make(map[string]bool)
	e.remoteNotifyMu.Unlock()
	return targets, full
}
