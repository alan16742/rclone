package engine

import (
	"context"
	"path/filepath"
	"time"

	"github.com/rclone/rclone/cmd/ondemand/internal/replica"
	"github.com/rclone/rclone/fs"
)

// Run registers and connects the sync root, runs continuous bidirectional sync until ctx is canceled,
// and cleanly disconnects without unregistering or deleting local files.
func (e *Engine) Run(ctx context.Context) error {
	meta, err := e.store.Meta()
	if err != nil {
		return err
	}
	displayName := e.cfg.DisplayName
	if displayName == "" {
		displayName = "rclone - " + filepath.Base(e.cfg.LocalPath)
	}
	reg := replica.Registration{
		Path:        e.cfg.LocalPath,
		RootID:      meta.RootID,
		DisplayName: displayName,
		Version:     e.cfg.Version,
		NoShell:     e.cfg.NoShell,
	}
	// If the folder is not currently registered (for example after unregister), force a safe
	// resync merge so missing placeholders are never misinterpreted as user deletions.
	wasRegistered, err := e.platform.IsRegistered(reg)
	if err != nil {
		return err
	}
	if !wasRegistered && !meta.ResyncPending {
		if err := e.store.ResetForResync(); err != nil {
			return err
		}
	}
	if err := e.platform.EnsureRegistered(ctx, reg); err != nil {
		return err
	}
	e.syncCaseInsensitive()

	if ctx.Err() != nil {
		return nil
	}

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	if hvr, ok := e.platform.(replica.HydrateVerifyRegistrar); ok {
		hvr.SetFullHydrateCallback(func(relPath, identity string) {
			e.verifyHydratedFile(runCtx, relPath, identity)
		})
		defer hvr.SetFullHydrateCallback(nil)
	}
	if srr, ok := e.platform.(replica.StaleRefreshRegistrar); ok {
		srr.SetStaleRefreshCallback(func(rctx context.Context, relPath string) error {
			return e.RefreshRemotePath(rctx, relPath)
		})
		defer srr.SetStaleRefreshCallback(nil)
	}

	conn, err := e.platform.Connect(runCtx, e.cfg.LocalPath, e.handleFetch)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()

	if cn, ok := conn.(replica.ConnectionNotifier); ok {
		go func() {
			select {
			case <-cn.Done():
				cancelRun()
			case <-runCtx.Done():
			}
		}()
	}

	watchCh, stopWatch, err := e.platform.Watch(runCtx, e.cfg.LocalPath)
	if err != nil {
		return err
	}
	defer func() { _ = stopWatch() }()

	if e.cfg.OnReady != nil {
		e.cfg.OnReady()
	}

	if e.cfg.PollInterval > 0 {
		e.remote.StartChangeNotify(runCtx, e.cfg.PollInterval, e.queueRemoteChange)
	}

	initialSyncDone := true
	if err := e.SyncOnce(runCtx); err != nil {
		if runCtx.Err() != nil {
			return nil
		}
		initialSyncDone = false
		fs.Errorf(nil, "ondemand initial sync error: %v", err)
		e.recordActionFailure("__sync__", err)
	}

	var pollCh <-chan time.Time
	if e.cfg.PollInterval > 0 {
		fullPollInterval := e.cfg.PollInterval
		if e.remote.HasChangeNotify() && fullPollInterval < changeNotifyFullSyncInterval {
			fullPollInterval = changeNotifyFullSyncInterval
		}
		poll := time.NewTicker(fullPollInterval)
		defer poll.Stop()
		pollCh = poll.C
	}

	var debounce *time.Timer
	var debounceCh <-chan time.Time
	resetDebounce := func() {
		if debounce == nil {
			debounce = time.NewTimer(500 * time.Millisecond)
			debounceCh = debounce.C
			return
		}
		if !debounce.Stop() {
			select {
			case <-debounce.C:
			default:
			}
		}
		debounce.Reset(500 * time.Millisecond)
		debounceCh = debounce.C
	}
	defer func() {
		if debounce != nil {
			debounce.Stop()
		}
	}()

	var retryTimer *time.Timer
	var retryCh <-chan time.Time
	armRetryTimer := func() {
		delay, ok := e.nextRetryDelay(time.Now())
		if !ok {
			return
		}
		if delay < 10*time.Millisecond {
			delay = 10 * time.Millisecond
		}
		if retryTimer == nil {
			retryTimer = time.NewTimer(delay)
			retryCh = retryTimer.C
			return
		}
		if !retryTimer.Stop() {
			select {
			case <-retryTimer.C:
			default:
			}
		}
		retryTimer.Reset(delay)
		retryCh = retryTimer.C
	}
	defer func() {
		if retryTimer != nil {
			retryTimer.Stop()
		}
	}()
	armRetryTimer()

	var (
		localDirty      bool
		localDirtyFull  bool
		localDirtyPaths map[string]struct{}
		remoteDirty     bool
	)
	for {
		select {
		case <-runCtx.Done():
			return nil
		case ev, ok := <-watchCh:
			if !ok {
				watchCh = nil
				continue
			}
			localDirty = true
			if ev.Overflow || len(ev.Paths) == 0 {
				localDirtyFull = true
				localDirtyPaths = nil
			} else if !localDirtyFull {
				if localDirtyPaths == nil {
					localDirtyPaths = make(map[string]struct{}, len(ev.Paths))
				}
				for _, p := range ev.Paths {
					rel := NormalizeRelPath(p)
					if rel == "" {
						localDirtyFull = true
						localDirtyPaths = nil
						break
					}
					localDirtyPaths[rel] = struct{}{}
					if len(localDirtyPaths) > maxScopedPaths {
						localDirtyFull = true
						localDirtyPaths = nil
						break
					}
				}
			}
			resetDebounce()
		case <-e.remoteWakeCh:
			remoteDirty = true
			resetDebounce()
		case <-e.retryWakeCh:
			armRetryTimer()
		case <-retryCh:
			retryCh = nil
			var rerr error
			if !initialSyncDone {
				rerr = e.SyncOnce(runCtx)
				if rerr == nil {
					initialSyncDone = true
				}
			} else {
				if dueRemote := e.drainDueRemoteRetries(time.Now()); len(dueRemote) > 0 {
					if err := e.SyncRemotePaths(runCtx, dueRemote); err != nil && runCtx.Err() == nil {
						fs.Errorf(nil, "ondemand retry remote sync error: %v", err)
						rerr = err
					}
				}
				if lerr := e.syncLocal(runCtx, true); lerr != nil && rerr == nil {
					rerr = lerr
				}
			}
			if rerr != nil && runCtx.Err() == nil {
				fs.Errorf(nil, "ondemand retry sync error: %v", rerr)
				e.recordActionFailure("__sync__", rerr)
			} else {
				e.clearRetry("__sync__")
			}
			armRetryTimer()
		case <-debounceCh:
			debounceCh = nil
			if remoteDirty {
				targets, full := e.drainRemoteChanges()
				remoteDirty = false
				if full {
					localDirty = false
					localDirtyFull = false
					localDirtyPaths = nil
					if err := e.SyncOnce(runCtx); err != nil && runCtx.Err() == nil {
						fs.Errorf(nil, "ondemand sync error: %v", err)
						e.recordActionFailure("__sync__", err)
					} else {
						e.clearRetry("__sync__")
					}
					armRetryTimer()
					continue
				}
				if err := e.SyncRemotePaths(runCtx, targets); err != nil && runCtx.Err() == nil {
					fs.Errorf(nil, "ondemand incremental remote sync error: %v", err)
					e.recordActionFailure("__sync__", err)
				} else {
					e.clearRetry("__sync__")
				}
			}
			if localDirty {
				full := localDirtyFull
				paths := localDirtyPaths
				localDirty = false
				localDirtyFull = false
				localDirtyPaths = nil
				var err error
				if full || len(paths) == 0 {
					err = e.syncLocalFromCursorOrFull(runCtx, true)
				} else {
					err = e.syncLocalPaths(runCtx, paths, true)
				}
				if err != nil && runCtx.Err() == nil {
					fs.Errorf(nil, "ondemand local sync error: %v", err)
					e.recordActionFailure("__sync__", err)
				} else {
					e.clearRetry("__sync__")
				}
			}
			armRetryTimer()
		case <-pollCh:
			localDirty = false
			localDirtyFull = false
			localDirtyPaths = nil
			remoteDirty = false
			_, _ = e.drainRemoteChanges()
			if err := e.SyncOnce(runCtx); err != nil && runCtx.Err() == nil {
				fs.Errorf(nil, "ondemand poll sync error: %v", err)
			} else {
				initialSyncDone = true
				e.clearRetry("__sync__")
			}
			armRetryTimer()
		}
	}
}
