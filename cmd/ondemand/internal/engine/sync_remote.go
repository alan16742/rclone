package engine

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"sort"
	"strings"
	"time"

	"github.com/rclone/rclone/cmd/ondemand/internal/remote"
	"github.com/rclone/rclone/cmd/ondemand/internal/replica"
	"github.com/rclone/rclone/fs"
)

// remotePathFor maps a logical local path to its remote storage path, appending
// .rclonelink for symlinks when Links mode is enabled.
func (e *Engine) remotePathFor(relPath string, isSymlink bool) string {
	if isSymlink && e.cfg.Links && !strings.HasSuffix(relPath, replica.LinkSuffix) {
		return relPath + replica.LinkSuffix
	}
	return relPath
}

// translateRemoteEntry converts a raw remote listing entry into a logical entry,
// mapping *.rclonelink objects to IsSymlink entries when Links mode is enabled.
func (e *Engine) translateRemoteEntry(re remote.Entry) remote.Entry {
	if !e.cfg.Links || re.IsDir {
		return re
	}
	if strings.HasSuffix(re.RelPath, replica.LinkSuffix) {
		re.RelPath = strings.TrimSuffix(re.RelPath, replica.LinkSuffix)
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
func (e *Engine) SyncOnce(ctx context.Context) error {
	e.syncMu.Lock()
	defer e.syncMu.Unlock()

	e.status.setPhase("scanning")
	defer func() {
		e.status.setPending(nil)
		e.status.setPhase("idle")
		e.refreshStatusMeta()
	}()

	meta, localEntries, localMap, baseMap, err := e.scanLocalAndBase(ctx)
	if err != nil {
		return err
	}
	return e.syncAllLocked(ctx, meta, localEntries, localMap, baseMap, false)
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
		if e.cfg.Links && !isDir && strings.HasSuffix(rel, replica.LinkSuffix) {
			rel = strings.TrimSuffix(rel, replica.LinkSuffix)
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
		if e.cfg.Links && strings.HasSuffix(rel, replica.LinkSuffix) {
			rel = strings.TrimSuffix(rel, replica.LinkSuffix)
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
	remoteEntries, err := e.remote.ListAll(ctx)
	if err != nil {
		err = fmt.Errorf("ondemand remote list: %w", err)
		e.status.recordError("scan_remote", "", err)
		return err
	}
	// Remote is now connected; propagate remote CaseInsensitive and rebuild local/base maps if fold rule changed.
	prevFold := e.foldCase()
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

	remoteMap := make(map[string]remote.Entry, len(remoteEntries))
	for _, rawRe := range remoteEntries {
		re := e.translateRemoteEntry(rawRe)
		remoteMap[e.pathKey(re.RelPath)] = re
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
