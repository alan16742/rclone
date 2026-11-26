package engine

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/rclone/rclone/cmd/ondemand/internal/remote"
	"github.com/rclone/rclone/cmd/ondemand/internal/replica"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/hash"
)

// remotePathFor maps a logical local path to its remote storage path, appending
// .rclonelink for symlinks when Links mode is enabled.
func (e *Engine) remotePathFor(relPath string, isSymlink bool) string {
	if isSymlink && e.cfg.Links && !strings.HasSuffix(relPath, fs.LinkSuffix) {
		return relPath + fs.LinkSuffix
	}
	return relPath
}

// translateRemoteEntry converts a raw remote listing entry into a logical entry,
// mapping *.rclonelink objects to IsSymlink entries when Links mode is enabled.
func (e *Engine) translateRemoteEntry(re remote.Entry) remote.Entry {
	if !e.cfg.Links || re.IsDir {
		return re
	}
	if strings.HasSuffix(re.RelPath, fs.LinkSuffix) {
		re.RelPath = strings.TrimSuffix(re.RelPath, fs.LinkSuffix)
		re.IsSymlink = true
	}
	return re
}

func (e *Engine) lookupRemoteLogical(ctx context.Context, relPath string, maybeDir, preferSymlink bool) (remote.Entry, bool, error) {
	if e.cfg.Links && preferSymlink {
		re, found, err := e.remote.Lookup(ctx, e.remotePathFor(relPath, true), false)
		if err != nil {
			return remote.Entry{}, false, err
		}
		if found {
			return e.translateRemoteEntry(re), true, nil
		}
	}
	re, found, err := e.remote.Lookup(ctx, relPath, maybeDir)
	if err != nil {
		return remote.Entry{}, false, err
	}
	if found {
		return e.translateRemoteEntry(re), true, nil
	}
	if e.cfg.Links && !preferSymlink {
		re, found, err := e.remote.Lookup(ctx, e.remotePathFor(relPath, true), false)
		if err != nil {
			return remote.Entry{}, false, err
		}
		if found {
			return e.translateRemoteEntry(re), true, nil
		}
	}
	return remote.Entry{}, false, nil
}

// SyncOnce executes one complete three-way reconciliation pass.
// Uses streaming initial projection on empty roots and streaming delta-only reconciliation
// on converged roots so peak memory stays bounded even on large repositories.
func (e *Engine) SyncOnce(ctx context.Context) error {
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
	baseFiles, baseDirs, _ := e.store.Stats()

	// Fast streaming path 1: empty baseline + empty local tree (initial sync of a fresh root).
	if baseFiles == 0 && baseDirs == 0 {
		empty, eerr := e.isLocalEmpty(ctx)
		if eerr != nil {
			eerr = fmt.Errorf("ondemand local scan: %w", eerr)
			e.status.recordError("scan_local", "", eerr)
			return eerr
		}
		if empty {
			return e.syncEmptyRootStreamingLocked(ctx, meta)
		}
	}

	// Fast streaming path 2: converged root (!ResyncPending) -> delta-only streaming reconciliation.
	if !meta.ResyncPending && (baseFiles > 0 || baseDirs > 0) {
		handled, serr := e.syncDeltaStreamingLocked(ctx, meta, false)
		if handled {
			return serr
		}
	}

	// Fallback path: explicit --resync merging existing local files with remote, or case-fold transition.
	meta, localEntries, localMap, baseMap, err := e.scanLocalAndBase(ctx)
	if err != nil {
		return err
	}
	return e.syncAllLocked(ctx, meta, localEntries, localMap, baseMap, false)
}

func pathKeyHash(k string) [16]byte {
	sum := sha256.Sum256([]byte(k))
	var h [16]byte
	copy(h[:], sum[:16])
	return h
}

func remoteEntryFromBase(be BaseEntry) remote.Entry {
	var ht hash.Type
	if be.HashType != "" {
		_ = ht.Set(be.HashType)
	}
	return remote.Entry{
		RelPath:   be.RelPath,
		IsDir:     be.IsDir,
		IsSymlink: be.IsSymlink,
		ID:        be.RemoteID,
		Size:      be.Size,
		ModTime:   be.RemoteModTime,
		Rev:       be.RemoteRev,
		HashType:  ht,
		Hash:      be.Hash,
	}
}

func (e *Engine) forEachLocalEntry(ctx context.Context, fn func(replica.Entry) error) error {
	if ss, ok := e.platform.(replica.StreamingScanner); ok {
		return ss.ForEachEntry(ctx, e.cfg.LocalPath, fn)
	}
	entries, err := e.platform.Scan(ctx, e.cfg.LocalPath)
	if err != nil {
		return err
	}
	for _, le := range entries {
		if err := fn(le); err != nil {
			return err
		}
	}
	return nil
}

var errStopScan = errors.New("ondemand: stop scan")

func (e *Engine) isLocalEmpty(ctx context.Context) (bool, error) {
	dirIncluded := make(map[string]bool)
	found := false
	err := e.forEachLocalEntry(ctx, func(le replica.Entry) error {
		if le.IsSymlink && !e.cfg.Links {
			return nil
		}
		if !e.includedLocalCached(ctx, le.RelPath, le.IsDir, dirIncluded) {
			return nil
		}
		found = true
		return errStopScan
	})
	if errors.Is(err, errStopScan) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return !found, nil
}

// syncEmptyRootStreamingLocked projects a fresh remote tree into an empty local root in bounded
// batches as walk.ListR streams entries, keeping peak memory O(directories + batchSize).
func (e *Engine) syncEmptyRootStreamingLocked(ctx context.Context, meta Meta) error {
	createdDirs := make(map[string]struct{})
	seenFiles := make(map[[16]byte]struct{})
	fileBatch := make([]Action, 0, placeholderBatchSize)

	var (
		resMu   sync.Mutex
		passErr error
		failed  bool
	)
	recordResult := func(act Action, err error) {
		key := e.pathKey(act.RelPath)
		if err == nil {
			e.clearRetry(key)
			return
		}
		quiet := e.recordActionFailure(key, err)
		resMu.Lock()
		failed = true
		if quiet {
			fs.Debugf(nil, "ondemand %s on %s deferred (busy): %v", act.Kind, act.RelPath, err)
		} else {
			fs.Errorf(nil, "ondemand %s on %s: %v", act.Kind, act.RelPath, err)
			e.status.recordError(act.Kind.String(), act.RelPath, err)
			passErr = errors.Join(passErr, err)
		}
		resMu.Unlock()
	}

	ensureDir := func(dirRel string, modTime time.Time) {
		dirRel = NormalizeRelPath(dirRel)
		if dirRel == "" {
			return
		}
		dk := e.pathKey(dirRel)
		if _, ok := createdDirs[dk]; ok {
			return
		}
		// Collect missing ancestors shallowest-first.
		var missing []string
		for cur := dirRel; cur != "" && cur != "."; cur = path.Dir(cur) {
			ck := e.pathKey(cur)
			if _, ok := createdDirs[ck]; ok {
				break
			}
			missing = append(missing, cur)
		}
		if len(missing) == 0 {
			return
		}
		dirActs := make([]Action, 0, len(missing))
		for i := len(missing) - 1; i >= 0; i-- {
			rel := missing[i]
			mt := time.Time{}
			if i == 0 {
				mt = modTime
			}
			re := remote.Entry{RelPath: rel, IsDir: true, ModTime: mt}
			rc := re
			dirActs = append(dirActs, Action{
				Kind:    ActionCreateLocalPlaceholder,
				RelPath: rel,
				IsDir:   true,
				Remote:  &rc,
			})
			createdDirs[e.pathKey(rel)] = struct{}{}
		}
		e.status.setPhase("syncing")
		e.applyCreatePlaceholderBatch(ctx, meta.RootID, dirActs, recordResult)
	}

	flushFiles := func() {
		if len(fileBatch) == 0 {
			return
		}
		e.status.setPhase("syncing")
		e.applyCreatePlaceholderBatch(ctx, meta.RootID, fileBatch, recordResult)
		clear(fileBatch)
		fileBatch = fileBatch[:0]
	}

	err := e.remote.StreamAll(ctx, e.syncCaseInsensitive, func(rawRe remote.Entry) error {
		re := e.translateRemoteEntry(rawRe)
		rel := NormalizeRelPath(re.RelPath)
		if rel == "" {
			return nil
		}
		re.RelPath = rel
		if re.IsDir {
			flushFiles()
			ensureDir(rel, re.ModTime)
			return nil
		}
		if parent := path.Dir(rel); parent != "." && parent != "" {
			if _, ok := createdDirs[e.pathKey(parent)]; !ok {
				flushFiles()
				ensureDir(parent, time.Time{})
			}
		}
		h := pathKeyHash(e.pathKey(rel))
		if _, dup := seenFiles[h]; dup {
			return nil
		}
		seenFiles[h] = struct{}{}
		rc := re
		fileBatch = append(fileBatch, Action{
			Kind:    ActionCreateLocalPlaceholder,
			RelPath: rel,
			Remote:  &rc,
		})
		if len(fileBatch) >= placeholderBatchSize {
			flushFiles()
		}
		return nil
	})
	if err != nil {
		err = fmt.Errorf("ondemand remote list: %w", err)
		e.status.recordError("scan_remote", "", err)
		return err
	}
	flushFiles()

	if !failed {
		e.reconcileDirInSync(ctx, nil, nil, map[string]bool{"": true}, nil)
	}
	if passErr == nil {
		_ = e.store.UpdateMeta(func(m *Meta) {
			m.LastSync = time.Now().UTC()
			m.ResyncPending = false
		})
		if !failed {
			e.advanceLocalCursor()
		}
	}
	return passErr
}

// syncDeltaStreamingLocked performs a full three-way reconciliation while only retaining changed,
// added, or deleted entries in memory (O(delta) live structs + 16B hashes for presence checks).
func (e *Engine) syncDeltaStreamingLocked(ctx context.Context, meta Meta, respectBackoff bool) (bool, error) {
	listStart := time.Now()
	prevFold := e.foldCase()
	foldChanged := false

	precision := e.remote.Precision()
	if precision <= 0 {
		precision = time.Second
	}

	seenRemote := make(map[[16]byte]struct{})
	subBase := make(map[string]BaseEntry)
	subRemote := make(map[string]remote.Entry)

	err := e.remote.StreamAll(ctx, func() {
		e.syncCaseInsensitive()
		if e.foldCase() != prevFold {
			foldChanged = true
		}
		if p := e.remote.Precision(); p > 0 {
			precision = p
		}
	}, func(rawRe remote.Entry) error {
		if foldChanged {
			return errStopScan
		}
		re := e.translateRemoteEntry(rawRe)
		k := e.pathKey(re.RelPath)
		seenRemote[pathKeyHash(k)] = struct{}{}
		be, inBase, berr := e.store.FindByPath(re.RelPath)
		if berr != nil {
			return berr
		}
		if !inBase || remoteChanged(be, re, precision) {
			subRemote[k] = re
			if inBase {
				subBase[k] = be
			}
		}
		return nil
	})
	if errors.Is(err, errStopScan) && foldChanged {
		return false, nil
	}
	if err != nil {
		err = fmt.Errorf("ondemand remote list: %w", err)
		e.status.recordError("scan_remote", "", err)
		return true, err
	}

	seenLocal := make(map[[16]byte]struct{})
	subLocal := make(map[string]replica.Entry)
	dirIncluded := make(map[string]bool)
	var pinLocalEntries []replica.Entry
	pinBase := make(map[string]BaseEntry)
	pinDirKeys := make(map[string]struct{})
	var uncleanLocal []replica.Entry
	uncleanBase := make(map[string]BaseEntry)

	err = e.forEachLocalEntry(ctx, func(le replica.Entry) error {
		if le.IsSymlink && !e.cfg.Links {
			return nil
		}
		if !e.includedLocalCached(ctx, le.RelPath, le.IsDir, dirIncluded) {
			return nil
		}
		k := e.pathKey(le.RelPath)
		seenLocal[pathKeyHash(k)] = struct{}{}
		be, inBase, berr := e.store.FindByPath(le.RelPath)
		if berr != nil {
			return berr
		}

		if le.IsDir {
			if !inBase || !le.IsPlaceholder || !le.InSync {
				uncleanLocal = append(uncleanLocal, le)
				if inBase {
					uncleanBase[k] = be
				}
			}
			if le.Pin == replica.PinPinned || le.Pin == replica.PinUnpinned {
				pinLocalEntries = append(pinLocalEntries, le)
				pinDirKeys[k] = struct{}{}
			}
		} else {
			if !le.IsClean() {
				uncleanLocal = append(uncleanLocal, le)
			}
			if le.IsPlaceholder && !le.IsSymlink && (le.Pin == replica.PinPinned || le.Pin == replica.PinUnpinned || (le.IsClean() && le.IsFullyHydrated())) {
				pinLocalEntries = append(pinLocalEntries, le)
				if inBase {
					pinBase[k] = be
				}
			}
		}

		_, remDirty := subRemote[k]
		if !inBase || localChanged(be, le) || remDirty {
			subLocal[k] = le
			if inBase {
				subBase[k] = be
			}
		}
		return nil
	})
	if err != nil {
		err = fmt.Errorf("ondemand local scan: %w", err)
		e.status.recordError("scan_local", "", err)
		return true, err
	}

	// If any directory had a pending Pin/Unpin directive, collect its placeholder descendants for processPinState.
	if len(pinDirKeys) > 0 {
		seenPin := make(map[string]struct{}, len(pinLocalEntries))
		for _, le := range pinLocalEntries {
			seenPin[e.pathKey(le.RelPath)] = struct{}{}
		}
		_ = e.forEachLocalEntry(ctx, func(le replica.Entry) error {
			if le.IsDir || le.IsSymlink || !le.IsPlaceholder {
				return nil
			}
			k := e.pathKey(le.RelPath)
			if _, ok := seenPin[k]; ok {
				return nil
			}
			for anc := path.Dir(NormalizeRelPath(le.RelPath)); anc != "." && anc != ""; anc = path.Dir(anc) {
				if _, match := pinDirKeys[e.pathKey(anc)]; match {
					pinLocalEntries = append(pinLocalEntries, le)
					seenPin[k] = struct{}{}
					break
				}
			}
			return nil
		})
	}

	// Detect deletions on either side by streaming baseline entries against seenRemote/seenLocal.
	if err := e.store.ForEachBase(func(k string, be BaseEntry) error {
		h := pathKeyHash(k)
		_, onRem := seenRemote[h]
		_, onLoc := seenLocal[h]
		if !onRem || !onLoc {
			subBase[k] = be
		}
		return nil
	}); err != nil {
		e.status.recordError("read_base", "", err)
		return true, err
	}

	// Populate unchanged counterparts for keys present in subBase so Plan sees exact 3-way state.
	for k, be := range subBase {
		h := pathKeyHash(k)
		if _, hasRem := subRemote[k]; !hasRem {
			if _, onRem := seenRemote[h]; onRem {
				subRemote[k] = remoteEntryFromBase(be)
			}
		}
		if _, hasLoc := subLocal[k]; !hasLoc {
			if _, onLoc := seenLocal[h]; onLoc {
				if le, serr := e.platform.Stat(e.cfg.LocalPath, be.RelPath); serr == nil {
					subLocal[k] = le
				}
			}
		}
	}

	actions := Plan(subBase, subLocal, subRemote, PlanOptions{
		Precision:       precision,
		Resync:          false,
		ResyncSizeOnly:  e.cfg.ResyncSizeOnly,
		CanDirMove:      e.remote.HasDirMove(),
		CaseInsensitive: e.foldCase(),
		Now:             time.Now().UTC(),
	})
	actions = e.filterRecentActions(actions, listStart)
	touched, failed, passErr := e.executeActions(ctx, meta.RootID, actions, respectBackoff)
	touched = mergePathSets(touched, e.processPinState(ctx, pinLocalEntries, pinBase, touched))
	e.reconcileDirInSync(ctx, uncleanLocal, uncleanBase, touched, failed)

	if passErr == nil {
		_ = e.store.UpdateMeta(func(m *Meta) {
			m.LastSync = time.Now().UTC()
			m.ResyncPending = false
		})
		if len(failed) == 0 {
			e.advanceLocalCursor()
		}
	}
	return true, passErr
}

// SyncRemotePaths reconciles only the remote files or directory subtrees reported by ChangeNotify,
// avoiding a full remote ListAll.
func (e *Engine) SyncRemotePaths(ctx context.Context, targets map[string]bool) error {
	if len(targets) == 0 {
		return nil
	}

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
	if meta.ResyncPending || len(targets) > maxScopedPaths {
		_, localEntries, localMap, baseMap, serr := e.scanLocalAndBase(ctx)
		if serr != nil {
			return serr
		}
		return e.syncAllLocked(ctx, meta, localEntries, localMap, baseMap, false)
	}

	// Fast path: when every notified target is a file (not a directory on either side),
	// stat only those paths instead of walking the entire local tree.
	if handled, err := e.trySyncRemoteFileTargetsLocked(ctx, meta, targets); handled {
		return err
	}

	_, localEntries, localMap, baseMap, err := e.scanLocalAndBase(ctx)
	if err != nil {
		return err
	}

	normalized := make(map[string]bool, len(targets))
	for raw, isDir := range targets {
		rel := NormalizeRelPath(raw)
		if e.cfg.Links && !isDir && strings.HasSuffix(rel, fs.LinkSuffix) {
			rel = strings.TrimSuffix(rel, fs.LinkSuffix)
		}
		if rel == "" {
			return e.syncAllLocked(ctx, meta, localEntries, localMap, baseMap, false)
		}
		k := e.pathKey(rel)
		if be, ok := baseMap[k]; ok && be.IsDir {
			isDir = true
		}
		if le, ok := localMap[k]; ok && le.IsDir {
			isDir = true
		}
		normalized[rel] = normalized[rel] || isDir
	}

	// Skip paths already covered by a notified ancestor directory.
	pruned := make(map[string]bool, len(normalized))
	for rel, isDir := range normalized {
		covered := false
		for anc := path.Dir(rel); anc != "." && anc != ""; anc = path.Dir(anc) {
			if normalized[anc] {
				covered = true
				break
			}
		}
		if !covered {
			pruned[rel] = isDir
		}
	}

	subBase := make(map[string]BaseEntry)
	subLocal := make(map[string]replica.Entry)
	subRemote := make(map[string]remote.Entry)
	subtreeDirs := make(map[string]struct{})

	ensureRemoteAncestors := func(rel string) {
		for anc := path.Dir(rel); anc != "." && anc != ""; anc = path.Dir(anc) {
			ak := e.pathKey(anc)
			if _, ok := subRemote[ak]; ok {
				continue
			}
			_, inBase := baseMap[ak]
			_, inLocal := localMap[ak]
			if !inBase && !inLocal {
				subRemote[ak] = remote.Entry{RelPath: anc, IsDir: true}
			}
		}
	}

	listStart := time.Now()
	for rel, isDir := range pruned {
		if err := ctx.Err(); err != nil {
			return err
		}
		k := e.pathKey(rel)
		if isDir {
			subtreeDirs[k] = struct{}{}
			entries, exists, lerr := e.remote.ListSubtree(ctx, rel)
			if lerr != nil {
				e.status.recordError("scan_remote", rel, lerr)
				return lerr
			}
			if exists {
				subRemote[k] = remote.Entry{RelPath: rel, IsDir: true}
				ensureRemoteAncestors(rel)
				for _, rawRe := range entries {
					re := e.translateRemoteEntry(rawRe)
					subRemote[e.pathKey(re.RelPath)] = re
				}
			}
			continue
		}

		if be, ok := baseMap[k]; ok {
			subBase[k] = be
		}
		if le, ok := localMap[k]; ok {
			subLocal[k] = le
		}
		re, found, lerr := e.lookupRemoteLogical(ctx, rel, true, false)
		if lerr != nil {
			e.status.recordError("lookup_remote", rel, lerr)
			return lerr
		}
		if !found {
			continue
		}
		if re.IsDir {
			subtreeDirs[k] = struct{}{}
			entries, exists, serr := e.remote.ListSubtree(ctx, rel)
			if serr != nil {
				e.status.recordError("scan_remote", rel, serr)
				return serr
			}
			if exists {
				subRemote[k] = remote.Entry{RelPath: rel, IsDir: true}
				ensureRemoteAncestors(rel)
				for _, rawChild := range entries {
					child := e.translateRemoteEntry(rawChild)
					subRemote[e.pathKey(child.RelPath)] = child
				}
			}
			continue
		}
		subRemote[e.pathKey(re.RelPath)] = re
		ensureRemoteAncestors(re.RelPath)
	}

	if len(subtreeDirs) > 0 {
		matchesDir := func(k string) bool {
			if _, ok := subtreeDirs[k]; ok {
				return true
			}
			for cur := path.Dir(k); cur != "." && cur != ""; cur = path.Dir(cur) {
				if _, ok := subtreeDirs[cur]; ok {
					return true
				}
			}
			return false
		}
		for k, be := range baseMap {
			if matchesDir(k) {
				subBase[k] = be
			}
		}
		for k, le := range localMap {
			if matchesDir(k) {
				subLocal[k] = le
			}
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
	touched, failed, passErr := e.executeActions(ctx, meta.RootID, actions, false)
	touched = mergePathSets(touched, e.processPinState(ctx, localEntries, baseMap, touched))
	e.reconcileDirInSync(ctx, localEntries, baseMap, touched, failed)
	return passErr
}

func (e *Engine) trySyncRemoteFileTargetsLocked(ctx context.Context, meta Meta, targets map[string]bool) (bool, error) {
	relTargets := make([]string, 0, len(targets))
	seen := make(map[string]struct{}, len(targets))
	for raw, isDir := range targets {
		if isDir {
			return false, nil
		}
		rel := NormalizeRelPath(raw)
		if e.cfg.Links && strings.HasSuffix(rel, fs.LinkSuffix) {
			rel = strings.TrimSuffix(rel, fs.LinkSuffix)
		}
		if rel == "" {
			return false, nil
		}
		k := e.pathKey(rel)
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		relTargets = append(relTargets, rel)
	}

	dirIncluded := make(map[string]bool)
	subBase := make(map[string]BaseEntry, len(relTargets))
	subLocal := make(map[string]replica.Entry, len(relTargets))
	subRemote := make(map[string]remote.Entry, len(relTargets))
	localEntries := make([]replica.Entry, 0, len(relTargets))

	for _, rel := range relTargets {
		if err := ctx.Err(); err != nil {
			return true, err
		}
		k := e.pathKey(rel)
		be, inBase, err := e.store.FindByPath(rel)
		if err != nil {
			e.status.recordError("read_base", rel, err)
			return true, err
		}
		if inBase {
			if be.IsDir {
				return false, nil
			}
			subBase[k] = be
		}
		le, serr := e.platform.Stat(e.cfg.LocalPath, rel)
		if serr != nil && !errors.Is(serr, os.ErrNotExist) {
			return false, nil
		}
		if serr == nil {
			if le.IsDir {
				return false, nil
			}
			if e.includedLocalCached(ctx, le.RelPath, false, dirIncluded) {
				subLocal[k] = le
				localEntries = append(localEntries, le)
			}
		}
	}

	ensureRemoteAncestors := func(rel string) {
		for anc := path.Dir(rel); anc != "." && anc != ""; anc = path.Dir(anc) {
			ak := e.pathKey(anc)
			if _, ok := subRemote[ak]; ok {
				continue
			}
			_, inBase, _ := e.store.FindByPath(anc)
			_, serr := e.platform.Stat(e.cfg.LocalPath, anc)
			if !inBase && errors.Is(serr, os.ErrNotExist) {
				subRemote[ak] = remote.Entry{RelPath: anc, IsDir: true}
			}
		}
	}

	listStart := time.Now()
	for _, rel := range relTargets {
		if err := ctx.Err(); err != nil {
			return true, err
		}
		re, found, lerr := e.lookupRemoteLogical(ctx, rel, true, false)
		if lerr != nil {
			e.status.recordError("lookup_remote", rel, lerr)
			return true, lerr
		}
		if !found {
			continue
		}
		if re.IsDir {
			return false, nil
		}
		subRemote[e.pathKey(re.RelPath)] = re
		ensureRemoteAncestors(re.RelPath)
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
	touched, failed, passErr := e.executeActions(ctx, meta.RootID, actions, false)
	touched = mergePathSets(touched, e.processPinState(ctx, localEntries, subBase, touched))
	e.reconcileDirInSync(ctx, localEntries, subBase, touched, failed)
	return true, passErr
}

func (e *Engine) scanLocalAndBase(ctx context.Context) (Meta, []replica.Entry, map[string]replica.Entry, map[string]BaseEntry, error) {
	meta, err := e.store.Meta()
	if err != nil {
		e.status.recordError("meta", "", err)
		return Meta{}, nil, nil, nil, err
	}
	rawEntries, err := e.platform.Scan(ctx, e.cfg.LocalPath)
	if err != nil {
		err = fmt.Errorf("ondemand local scan: %w", err)
		e.status.recordError("scan_local", "", err)
		return Meta{}, nil, nil, nil, err
	}
	dirIncluded := make(map[string]bool)
	localEntries := make([]replica.Entry, 0, len(rawEntries))
	localMap := make(map[string]replica.Entry, len(rawEntries))
	for _, le := range rawEntries {
		if le.IsSymlink && !e.cfg.Links {
			continue
		}
		if !e.includedLocalCached(ctx, le.RelPath, le.IsDir, dirIncluded) {
			continue
		}
		localEntries = append(localEntries, le)
		localMap[e.pathKey(le.RelPath)] = le
	}
	baseMap, err := e.store.AllBase()
	if err != nil {
		e.status.recordError("read_base", "", err)
		return Meta{}, nil, nil, nil, err
	}
	return meta, localEntries, localMap, baseMap, nil
}

func (e *Engine) includedLocalCached(ctx context.Context, relPath string, isDir bool, dirCache map[string]bool) bool {
	norm := NormalizeRelPath(relPath)
	if isDir {
		if ok, cached := dirCache[norm]; cached {
			return ok
		}
	}
	for anc := path.Dir(norm); anc != "." && anc != ""; anc = path.Dir(anc) {
		ok, cached := dirCache[anc]
		if !cached {
			ok = e.remote.Included(ctx, anc, true)
			dirCache[anc] = ok
		}
		if !ok {
			if isDir {
				dirCache[norm] = false
			}
			return false
		}
	}
	ok := e.remote.Included(ctx, norm, isDir)
	if isDir {
		dirCache[norm] = ok
	}
	return ok
}

func (e *Engine) syncAllLocked(ctx context.Context, meta Meta, localEntries []replica.Entry, localMap map[string]replica.Entry, baseMap map[string]BaseEntry, respectBackoff bool) error {
	listStart := time.Now()
	prevFold := e.foldCase()
	remoteMap := make(map[string]remote.Entry)
	err := e.remote.StreamAll(ctx, func() {
		// Remote is now connected; propagate remote CaseInsensitive and rebuild local/base maps if fold rule changed.
		e.syncCaseInsensitive()
		if e.foldCase() != prevFold {
			newLocal := make(map[string]replica.Entry, len(localEntries))
			for _, le := range localEntries {
				newLocal[e.pathKey(le.RelPath)] = le
			}
			localMap = newLocal
			if refreshedBase, berr := e.store.AllBase(); berr == nil {
				baseMap = refreshedBase
			}
		}
	}, func(rawRe remote.Entry) error {
		re := e.translateRemoteEntry(rawRe)
		remoteMap[e.pathKey(re.RelPath)] = re
		return nil
	})
	if err != nil {
		err = fmt.Errorf("ondemand remote list: %w", err)
		e.status.recordError("scan_remote", "", err)
		return err
	}

	actions := Plan(baseMap, localMap, remoteMap, PlanOptions{
		Precision:       e.remote.Precision(),
		Resync:          meta.ResyncPending,
		ResyncSizeOnly:  e.cfg.ResyncSizeOnly,
		CanDirMove:      e.remote.HasDirMove(),
		CaseInsensitive: e.foldCase(),
		Now:             time.Now().UTC(),
	})
	actions = e.filterRecentActions(actions, listStart)
	touched, failed, passErr := e.executeActions(ctx, meta.RootID, actions, respectBackoff)
	touched = mergePathSets(touched, e.processPinState(ctx, localEntries, baseMap, touched))
	e.reconcileDirInSync(ctx, localEntries, baseMap, touched, failed)

	if passErr == nil {
		_ = e.store.UpdateMeta(func(m *Meta) {
			m.LastSync = time.Now().UTC()
			m.ResyncPending = false
		})
		if len(failed) == 0 {
			e.advanceLocalCursor()
		}
	}
	return passErr
}

// reconcileDirInSync marks converged directories (and the sync root) back to InSync bottom-up.
func (e *Engine) reconcileDirInSync(ctx context.Context, localEntries []replica.Entry, baseMap map[string]BaseEntry, touched, failed map[string]bool) {
	if ctx.Err() != nil {
		return
	}

	blocked := make(map[string]bool)
	markAncestors := func(rel string, dst map[string]bool) {
		rel = NormalizeRelPath(rel)
		if rel != "" {
			dst[e.pathKey(rel)] = true
		}
		for cur := path.Dir(rel); cur != "." && cur != ""; cur = path.Dir(cur) {
			dst[e.pathKey(cur)] = true
		}
		dst[""] = true
	}

	for fk := range failed {
		markAncestors(fk, blocked)
	}
	for _, dk := range e.deferredKeys(time.Now()) {
		markAncestors(dk, blocked)
	}
	for _, le := range localEntries {
		k := e.pathKey(le.RelPath)
		if touched[k] && !failed[k] {
			continue
		}
		if le.IsDir {
			if _, inBase := baseMap[k]; !inBase {
				markAncestors(le.RelPath, blocked)
			}
			continue
		}
		if !le.IsClean() {
			markAncestors(le.RelPath, blocked)
		}
	}

	candByKey := make(map[string]string)
	for _, le := range localEntries {
		if !le.IsDir {
			continue
		}
		if !le.IsPlaceholder || !le.InSync {
			candByKey[e.pathKey(le.RelPath)] = NormalizeRelPath(le.RelPath)
		}
	}
	for tk := range touched {
		if failed[tk] {
			continue
		}
		for cur := path.Dir(tk); cur != "." && cur != ""; cur = path.Dir(cur) {
			if _, exists := candByKey[cur]; !exists {
				candByKey[cur] = cur
			}
		}
		candByKey[""] = ""
	}
	if !blocked[""] {
		candByKey[""] = ""
	}
	if len(candByKey) == 0 {
		return
	}

	candidates := make([]string, 0, len(candByKey))
	for k, rel := range candByKey {
		if blocked[k] {
			continue
		}
		candidates = append(candidates, rel)
	}
	sort.Slice(candidates, func(i, j int) bool {
		di := dirDepth(candidates[i])
		dj := dirDepth(candidates[j])
		if di != dj {
			return di > dj
		}
		return candidates[i] < candidates[j]
	})

	for _, dirRel := range candidates {
		if ctx.Err() != nil {
			return
		}
		var identity string
		if dirRel != "" {
			be, ok, err := e.store.FindByPath(dirRel)
			if err != nil || !ok || !be.IsDir {
				continue
			}
			dirRel = be.RelPath
			identity = be.Identity
		}
		cur, err := e.platform.Stat(e.cfg.LocalPath, dirRel)
		if err != nil || !cur.IsDir {
			continue
		}
		if cur.IsPlaceholder && cur.InSync {
			continue
		}
		if dirRel == "" && !cur.IsPlaceholder {
			continue
		}
		if _, err := e.platform.MarkInSync(ctx, e.cfg.LocalPath, dirRel, cur, identity); err != nil {
			fs.Debugf(nil, "ondemand mark dir in-sync %q: %v", dirRel, err)
		}
	}
}

func dirDepth(rel string) int {
	if rel == "" {
		return 0
	}
	return strings.Count(rel, "/") + 1
}

func mergePathSets(a, b map[string]bool) map[string]bool {
	if len(b) == 0 {
		return a
	}
	if a == nil {
		return b
	}
	for k, v := range b {
		if v {
			a[k] = true
		}
	}
	return a
}
