package engine

import (
	"context"
	"errors"
	"os"
	"path"
	"time"

	"github.com/rclone/rclone/cmd/ondemand/internal/remote"
	"github.com/rclone/rclone/cmd/ondemand/internal/replica"
	"github.com/rclone/rclone/fs"
)

// SyncLocal reconciles only locally modified, added, deleted, or renamed paths against targeted
// remote lookups without issuing a full remote ListAll.
// If a resync is pending or too many paths changed at once, it falls back to a full sync pass.
func (e *Engine) SyncLocal(ctx context.Context) error {
	return e.syncLocal(ctx, false)
}

func (e *Engine) syncLocal(ctx context.Context, respectBackoff bool) error {
	e.syncMu.Lock()
	defer e.syncMu.Unlock()

	e.status.setPhase("scanning")
	defer func() {
		e.status.setPending(nil)
		e.status.setPhase("idle")
		e.refreshStatusMeta()
	}()

	return e.syncLocalFullLocked(ctx, respectBackoff)
}

// syncLocalFromCursorOrFull consumes the durable USN change log when supported by the platform
// (avoiding watchCh path overflow losses while preserving remote Lookup batch limits).
func (e *Engine) syncLocalFromCursorOrFull(ctx context.Context, respectBackoff bool) error {
	clp, ok := e.platform.(replica.ChangeLogProvider)
	if !ok {
		return e.syncLocal(ctx, respectBackoff)
	}
	meta, err := e.store.Meta()
	if err != nil || meta.ResyncPending || meta.LocalCursorUSN <= 0 {
		return e.syncLocal(ctx, respectBackoff)
	}
	changes, nextUSN, overflow, err := clp.ChangesSince(e.cfg.LocalPath, meta.LocalCursorUSN, maxScopedPaths*2)
	if err != nil || overflow {
		return e.syncLocal(ctx, respectBackoff)
	}
	if len(changes) == 0 {
		// Pin changes may not write to usnlog; fall back to full local scan which is in-memory on FUSE.
		return e.syncLocal(ctx, respectBackoff)
	}
	paths := make(map[string]struct{}, len(changes))
	for _, ch := range changes {
		if ch.RelPath != "" {
			paths[ch.RelPath] = struct{}{}
		}
		if ch.OldPath != "" {
			paths[ch.OldPath] = struct{}{}
		}
		if len(paths) > maxScopedPaths {
			return e.syncLocal(ctx, respectBackoff)
		}
	}
	if err := e.syncLocalPaths(ctx, paths, respectBackoff); err != nil {
		return err
	}
	if nextUSN > meta.LocalCursorUSN {
		_ = e.store.UpdateMeta(func(m *Meta) {
			if nextUSN > m.LocalCursorUSN {
				m.LocalCursorUSN = nextUSN
			}
		})
	}
	return nil
}

func (e *Engine) advanceLocalCursor() {
	clp, ok := e.platform.(replica.ChangeLogProvider)
	if !ok {
		return
	}
	cur, err := clp.CurrentUSN(e.cfg.LocalPath)
	if err != nil || cur <= 0 {
		return
	}
	_ = e.store.UpdateMeta(func(m *Meta) {
		if cur > m.LocalCursorUSN {
			m.LocalCursorUSN = cur
		}
	})
}

func (e *Engine) syncLocalPaths(ctx context.Context, paths map[string]struct{}, respectBackoff bool) error {
	e.syncMu.Lock()
	defer e.syncMu.Unlock()

	e.status.setPhase("scanning")
	defer func() {
		e.status.setPending(nil)
		e.status.setPhase("idle")
		e.refreshStatusMeta()
	}()

	meta, err := e.store.Meta()
	if err != nil {
		e.status.recordError("meta", "", err)
		return err
	}
	if meta.ResyncPending || len(paths) == 0 || len(paths) > maxScopedPaths {
		return e.syncLocalFullLocked(ctx, respectBackoff)
	}

	dirIncluded := make(map[string]bool)
	localEntries := make([]replica.Entry, 0, len(paths))
	localMap := make(map[string]replica.Entry, len(paths))
	baseMap := make(map[string]BaseEntry, len(paths))

	for raw := range paths {
		if err := ctx.Err(); err != nil {
			return err
		}
		rel := NormalizeRelPath(raw)
		if rel == "" {
			return e.syncLocalFullLocked(ctx, respectBackoff)
		}
		k := e.pathKey(rel)
		be, inBase, err := e.store.FindByPath(rel)
		if err != nil {
			e.status.recordError("read_base", rel, err)
			return err
		}
		if inBase && be.IsDir {
			return e.syncLocalFullLocked(ctx, respectBackoff)
		}
		le, serr := e.platform.Stat(e.cfg.LocalPath, rel)
		if serr != nil && !errors.Is(serr, os.ErrNotExist) {
			return e.syncLocalFullLocked(ctx, respectBackoff)
		}
		if serr == nil {
			if le.IsDir {
				return e.syncLocalFullLocked(ctx, respectBackoff)
			}
			if !inBase {
				for anc := path.Dir(rel); anc != "." && anc != ""; anc = path.Dir(anc) {
					if _, ancTracked, aerr := e.store.FindByPath(anc); aerr != nil || !ancTracked {
						return e.syncLocalFullLocked(ctx, respectBackoff)
					}
				}
			}
			if e.includedLocalCached(ctx, le.RelPath, false, dirIncluded) {
				localEntries = append(localEntries, le)
				localMap[k] = le
			}
		}
		if inBase {
			baseMap[k] = be
		}
	}

	dirtyKeys := findLocalDirtyKeys(baseMap, localMap)
	if len(dirtyKeys) == 0 {
		pinTouched := e.processPinState(ctx, localEntries, baseMap, nil)
		e.reconcileDirInSync(ctx, localEntries, baseMap, pinTouched, nil)
		return nil
	}

	subBase := make(map[string]BaseEntry, len(dirtyKeys))
	subLocal := make(map[string]replica.Entry, len(dirtyKeys))
	subRemote := make(map[string]remote.Entry, len(dirtyKeys))
	listStart := time.Now()

	for k := range dirtyKeys {
		if err := ctx.Err(); err != nil {
			return err
		}
		be, inBase := baseMap[k]
		le, inLocal := localMap[k]
		if inBase {
			subBase[k] = be
		}
		if inLocal {
			subLocal[k] = le
		}
		relPath := be.RelPath
		isSymlink := be.IsSymlink
		if inLocal {
			relPath = le.RelPath
			isSymlink = le.IsSymlink
		}
		re, found, lerr := e.lookupRemoteLogical(ctx, relPath, false, isSymlink)
		if lerr != nil {
			e.status.recordError("lookup_remote", relPath, lerr)
			return lerr
		}
		if found {
			subRemote[e.pathKey(re.RelPath)] = re
		}
	}

	e.syncCaseInsensitive()
	actions := Plan(subBase, subLocal, subRemote, PlanOptions{
		Precision:       e.remote.Precision(),
		Resync:          false,
		ResyncSizeOnly:  e.cfg.ResyncSizeOnly,
		CanDirMove:      e.remote.HasDirMove(),
		CaseInsensitive: e.foldCase(),
		Now:             time.Now().UTC(),
	})
	actions = e.filterRecentActions(actions, listStart)
	touched, failed, passErr := e.executeActions(ctx, meta.RootID, actions, respectBackoff)
	touched = mergePathSets(touched, e.processPinState(ctx, localEntries, baseMap, touched))
	e.reconcileDirInSync(ctx, localEntries, baseMap, touched, failed)
	return passErr
}

func (e *Engine) syncLocalFullLocked(ctx context.Context, respectBackoff bool) error {
	meta, localEntries, localMap, baseMap, err := e.scanLocalAndBase(ctx)
	if err != nil {
		return err
	}
	if meta.ResyncPending {
		return e.syncAllLocked(ctx, meta, localEntries, localMap, baseMap, respectBackoff)
	}

	dirtyKeys := findLocalDirtyKeys(baseMap, localMap)
	if len(dirtyKeys) == 0 {
		pinTouched := e.processPinState(ctx, localEntries, baseMap, nil)
		e.reconcileDirInSync(ctx, localEntries, baseMap, pinTouched, nil)
		e.advanceLocalCursor()
		return nil
	}
	if len(dirtyKeys) > maxScopedPaths {
		fs.Infof(nil, "ondemand: %d local paths changed, falling back to full reconciliation", len(dirtyKeys))
		return e.syncAllLocked(ctx, meta, localEntries, localMap, baseMap, respectBackoff)
	}

	subBase := make(map[string]BaseEntry, len(dirtyKeys))
	subLocal := make(map[string]replica.Entry, len(dirtyKeys))
	subRemote := make(map[string]remote.Entry, len(dirtyKeys))
	listStart := time.Now()

	for k := range dirtyKeys {
		if err := ctx.Err(); err != nil {
			return err
		}
		be, inBase := baseMap[k]
		le, inLocal := localMap[k]
		if inBase {
			subBase[k] = be
		}
		if inLocal {
			subLocal[k] = le
		}
		relPath := be.RelPath
		isSymlink := be.IsSymlink
		if inLocal {
			relPath = le.RelPath
			isSymlink = le.IsSymlink
		}

		// When a tracked directory is removed locally, inspect its remote subtree so any new
		// remote child inside it prevents deleting the directory and gets projected locally.
		if inBase && be.IsDir && !inLocal {
			entries, exists, lerr := e.remote.ListSubtree(ctx, relPath)
			if lerr != nil {
				e.status.recordError("scan_remote", relPath, lerr)
				return lerr
			}
			if exists {
				subRemote[k] = remote.Entry{RelPath: relPath, IsDir: true}
				for _, rawRe := range entries {
					re := e.translateRemoteEntry(rawRe)
					rk := e.pathKey(re.RelPath)
					subRemote[rk] = re
					if bchild, ok := baseMap[rk]; ok {
						subBase[rk] = bchild
					}
					if lchild, ok := localMap[rk]; ok {
						subLocal[rk] = lchild
					}
				}
			}
			continue
		}

		maybeDir := (inBase && be.IsDir) || (inLocal && le.IsDir)
		re, found, lerr := e.lookupRemoteLogical(ctx, relPath, maybeDir, isSymlink)
		if lerr != nil {
			e.status.recordError("lookup_remote", relPath, lerr)
			return lerr
		}
		if found {
			subRemote[e.pathKey(re.RelPath)] = re
		}
	}

	e.syncCaseInsensitive()
	actions := Plan(subBase, subLocal, subRemote, PlanOptions{
		Precision:       e.remote.Precision(),
		Resync:          false,
		ResyncSizeOnly:  e.cfg.ResyncSizeOnly,
		CanDirMove:      e.remote.HasDirMove(),
		CaseInsensitive: e.foldCase(),
		Now:             time.Now().UTC(),
	})
	actions = e.filterRecentActions(actions, listStart)
	touched, failed, passErr := e.executeActions(ctx, meta.RootID, actions, respectBackoff)
	touched = mergePathSets(touched, e.processPinState(ctx, localEntries, baseMap, touched))
	e.reconcileDirInSync(ctx, localEntries, baseMap, touched, failed)
	if passErr == nil && len(failed) == 0 {
		e.advanceLocalCursor()
	}
	return passErr
}

func findLocalDirtyKeys(baseMap map[string]BaseEntry, localMap map[string]replica.Entry) map[string]struct{} {
	dirty := make(map[string]struct{})
	for k, le := range localMap {
		be, inBase := baseMap[k]
		if !inBase || localDiffersFromBase(le, be) {
			dirty[k] = struct{}{}
		}
	}
	for k := range baseMap {
		if _, inLocal := localMap[k]; !inLocal {
			dirty[k] = struct{}{}
		}
	}
	return dirty
}

func localDiffersFromBase(le replica.Entry, be BaseEntry) bool {
	if le.IsDir != be.IsDir || le.IsSymlink != be.IsSymlink {
		return true
	}
	if le.IsDir {
		return false
	}
	if !le.IsClean() {
		return true
	}
	if le.Size != be.Size {
		return true
	}
	if be.LocalFileID != "" && le.FileID != "" && le.FileID != be.LocalFileID {
		return true
	}
	if be.Identity != "" && le.Identity != "" && le.Identity != be.Identity {
		return true
	}
	return false
}
