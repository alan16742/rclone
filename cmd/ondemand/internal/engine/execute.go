package engine

import (
	"context"
	"errors"
	"fmt"
	"path"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/rclone/rclone/cmd/ondemand/internal/remote"
	"github.com/rclone/rclone/cmd/ondemand/internal/replica"
	"github.com/rclone/rclone/fs"
	"golang.org/x/sync/errgroup"
)

func (e *Engine) executeActions(ctx context.Context, rootID string, actions []Action, respectBackoff bool) (map[string]bool, map[string]bool, error) {
	pending := make([]string, len(actions))
	for i, act := range actions {
		pending[i] = fmt.Sprintf("%s: %s", act.Kind, formatActionPath(act))
	}
	if len(actions) > 0 {
		e.status.setPhase("syncing")
		e.status.setPending(pending)
	}

	var (
		resMu   sync.Mutex
		passErr error
		touched = make(map[string]bool, len(actions))
		failed  = make(map[string]bool)
	)

	markFailed := func(act Action) {
		failed[e.pathKey(act.RelPath)] = true
		if act.OldRelPath != "" {
			failed[e.pathKey(act.OldRelPath)] = true
		}
	}
	recordResult := func(act Action, err error) {
		key := e.pathKey(act.RelPath)
		if err == nil {
			e.clearRetry(key)
			return
		}
		quiet := e.recordActionFailure(key, err)
		switch act.Kind {
		case ActionCreateLocalPlaceholder, ActionUpdateLocalPlaceholder, ActionDeleteLocal, ActionMoveLocal, ActionConflictPreserve:
			e.noteRemoteRetry(act.RelPath, act.IsDir)
		}
		resMu.Lock()
		markFailed(act)
		if quiet {
			fs.Debugf(nil, "ondemand %s on %s deferred (busy): %v", act.Kind, act.RelPath, err)
		} else {
			fs.Errorf(nil, "ondemand %s on %s: %v", act.Kind, act.RelPath, err)
			e.status.recordError(act.Kind.String(), act.RelPath, err)
			passErr = errors.Join(passErr, err)
		}
		resMu.Unlock()
	}

	now := time.Now()
	for i := 0; i < len(actions); {
		if err := ctx.Err(); err != nil {
			return touched, failed, err
		}

		// Batch contiguous placeholder creations of the same kind (dirs before files) per parent directory.
		if actions[i].Kind == ActionCreateLocalPlaceholder {
			end := i + 1
			for end < len(actions) && actions[end].Kind == ActionCreateLocalPlaceholder && actions[end].IsDir == actions[i].IsDir {
				end++
			}
			e.status.setPending(pending[end:])
			var ready []Action
			for _, act := range actions[i:end] {
				if respectBackoff && e.isDeferred(e.pathKey(act.RelPath), now) {
					markFailed(act)
					continue
				}
				touched[e.pathKey(act.RelPath)] = true
				ready = append(ready, act)
			}
			if len(ready) > 0 {
				e.applyCreatePlaceholderBatch(ctx, rootID, ready, recordResult)
			}
			i = end
			continue
		}

		// Run contiguous file-level remote actions (uploads, moves, deletes) concurrently up to --transfers.
		if isConcurrentFileAction(actions[i]) {
			kind := actions[i].Kind
			end := i + 1
			for end < len(actions) && actions[end].Kind == kind && isConcurrentFileAction(actions[end]) {
				end++
			}
			e.status.setPending(pending[end:])
			var ready []Action
			for _, act := range actions[i:end] {
				key := e.pathKey(act.RelPath)
				if respectBackoff && e.isDeferred(key, now) {
					markFailed(act)
					continue
				}
				if act.Kind == ActionUploadLocal && e.cfg.WriteBack > 0 && !act.Local.ModTime.IsZero() {
					if age := now.Sub(act.Local.ModTime); age >= 0 && age < e.cfg.WriteBack {
						e.scheduleRetry(key, e.cfg.WriteBack-age)
						markFailed(act)
						fs.Debugf(nil, "ondemand: waiting %s before uploading %s", (e.cfg.WriteBack - age).Round(time.Millisecond), act.RelPath)
						continue
					}
				}
				touched[key] = true
				if act.OldRelPath != "" {
					touched[e.pathKey(act.OldRelPath)] = true
				}
				ready = append(ready, act)
			}
			if len(ready) > 0 {
				transfers := max(fs.GetConfig(ctx).Transfers, 1)
				var g errgroup.Group
				g.SetLimit(transfers)
				for _, act := range ready {
					act := act
					g.Go(func() error {
						release, err := e.transfers.acquire(ctx)
						if err != nil {
							return nil
						}
						defer release()
						activeID := e.status.startActive(act.Kind.String(), act.RelPath, act.OldRelPath, actionSize(act))
						fs.Infof(nil, "ondemand: %s %s", act.Kind, formatActionPath(act))
						err = e.applyAction(ctx, rootID, act, activeID)
						e.status.finishActive(activeID)
						recordResult(act, err)
						return nil
					})
				}
				_ = g.Wait()
				if err := ctx.Err(); err != nil {
					return touched, failed, err
				}
			}
			i = end
			continue
		}

		act := actions[i]
		i++
		e.status.setPending(pending[i:])
		if respectBackoff && e.isDeferred(e.pathKey(act.RelPath), now) {
			markFailed(act)
			continue
		}
		touched[e.pathKey(act.RelPath)] = true
		if act.OldRelPath != "" {
			touched[e.pathKey(act.OldRelPath)] = true
		}
		activeID := e.status.startActive(act.Kind.String(), act.RelPath, act.OldRelPath, actionSize(act))
		fs.Infof(nil, "ondemand: %s %s", act.Kind, formatActionPath(act))
		err := e.applyAction(ctx, rootID, act, activeID)
		e.status.finishActive(activeID)
		recordResult(act, err)
	}
	return touched, failed, passErr
}

func isConcurrentFileAction(act Action) bool {
	if act.IsDir {
		return false
	}
	switch act.Kind {
	case ActionUploadLocal:
		return act.Local != nil
	case ActionMoveRemote, ActionDeleteRemote:
		return true
	default:
		return false
	}
}

const placeholderBatchSize = 512

func (e *Engine) applyCreatePlaceholderBatch(ctx context.Context, rootID string, batch []Action, recordResult func(Action, error)) {
	for start := 0; start < len(batch); start += placeholderBatchSize {
		if ctx.Err() != nil {
			return
		}
		end := min(start+placeholderBatchSize, len(batch))
		e.applyCreatePlaceholderChunk(ctx, rootID, batch[start:end], recordResult)
	}
}

func (e *Engine) applyCreatePlaceholderChunk(ctx context.Context, rootID string, batch []Action, recordResult func(Action, error)) {
	specs := make([]replica.PlaceholderSpec, 0, len(batch))
	itemIDs := make([]string, 0, len(batch))
	identities := make([]string, 0, len(batch))
	readyActs := make([]Action, 0, len(batch))

	for _, act := range batch {
		itemID := uuid.NewString()
		if act.Base != nil && act.Base.ItemID != "" {
			itemID = act.Base.ItemID
		}
		identity := PlaceholderIdentity(rootID, itemID)
		var linkTarget string
		if act.Remote.IsSymlink && e.cfg.Links {
			data, err := e.remote.DownloadBytes(ctx, e.remotePathFor(act.Remote.RelPath, true), 64*1024)
			if err != nil {
				recordResult(act, err)
				continue
			}
			linkTarget = string(data)
		}
		itemIDs = append(itemIDs, itemID)
		identities = append(identities, identity)
		readyActs = append(readyActs, act)
		specs = append(specs, replica.PlaceholderSpec{
			RelPath:    act.Remote.RelPath,
			IsDir:      act.Remote.IsDir,
			IsSymlink:  act.Remote.IsSymlink,
			LinkTarget: linkTarget,
			Size:       act.Remote.Size,
			ModTime:    act.Remote.ModTime,
			Identity:   identity,
		})
		fs.Infof(nil, "ondemand: %s %s", act.Kind, formatActionPath(act))
	}

	if len(specs) == 0 {
		return
	}
	created, errs := e.platform.CreatePlaceholders(e.cfg.LocalPath, specs)
	toStore := make([]BaseEntry, 0, len(readyActs))
	toStoreActions := make([]Action, 0, len(readyActs))
	for i, act := range readyActs {
		if ctx.Err() != nil {
			return
		}
		if errs[i] != nil {
			recordResult(act, errs[i])
			continue
		}
		toStore = append(toStore, makeBaseEntry(itemIDs[i], created[i], *act.Remote, identities[i]))
		toStoreActions = append(toStoreActions, act)
	}
	if len(toStore) > 0 {
		err := e.store.PutBaseBatch(toStore)
		for _, act := range toStoreActions {
			recordResult(act, err)
		}
	}
}

func (e *Engine) applyAction(ctx context.Context, rootID string, act Action, activeID uint64) error {
	switch act.Kind {
	case ActionConvergeBase:
		if act.DeleteBase {
			return e.store.DeleteBase(act.RelPath)
		}
		return e.convergeEntry(ctx, rootID, *act.Local, *act.Remote, act.Base)

	case ActionCreateLocalPlaceholder:
		itemID := uuid.NewString()
		if act.Base != nil && act.Base.ItemID != "" {
			itemID = act.Base.ItemID
		}
		identity := PlaceholderIdentity(rootID, itemID)
		if act.Remote.IsSymlink && e.cfg.Links {
			data, err := e.remote.DownloadBytes(ctx, e.remotePathFor(act.Remote.RelPath, true), 64*1024)
			if err != nil {
				return err
			}
			created, errs := e.platform.CreatePlaceholders(e.cfg.LocalPath, []replica.PlaceholderSpec{{
				RelPath:    act.Remote.RelPath,
				IsSymlink:  true,
				LinkTarget: string(data),
				Size:       int64(len(data)),
				ModTime:    act.Remote.ModTime,
				Identity:   identity,
			}})
			if errs[0] != nil {
				return errs[0]
			}
			return e.store.PutBase(makeBaseEntry(itemID, created[0], *act.Remote, identity))
		}
		created, err := e.platform.CreatePlaceholder(e.cfg.LocalPath, act.Remote.RelPath, act.Remote.IsDir, act.Remote.Size, act.Remote.ModTime, identity)
		if err != nil {
			return err
		}
		return e.store.PutBase(makeBaseEntry(itemID, created, *act.Remote, identity))

	case ActionUpdateLocalPlaceholder:
		if act.Remote.IsSymlink && e.cfg.Links {
			if updater, ok := e.platform.(replica.SymlinkPlaceholderUpdater); ok {
				data, err := e.remote.DownloadBytes(ctx, e.remotePathFor(act.Remote.RelPath, true), 64*1024)
				if err != nil {
					return err
				}
				itemID := uuid.NewString()
				if act.Base != nil && act.Base.ItemID != "" {
					itemID = act.Base.ItemID
				}
				identity := PlaceholderIdentity(rootID, itemID)
				updated, err := updater.UpdateSymlinkPlaceholder(ctx, e.cfg.LocalPath, act.Remote.RelPath, *act.Local, string(data), act.Remote.ModTime, identity)
				if err != nil {
					return err
				}
				return e.store.PutBase(makeBaseEntry(itemID, updated, *act.Remote, identity))
			}
		}
		if act.Base == nil && act.Local != nil && act.Local.IsFullyHydrated() && e.verifySameContent(ctx, *act.Local, *act.Remote) {
			return e.convergeEntry(ctx, rootID, *act.Local, *act.Remote, nil)
		}
		itemID := uuid.NewString()
		if act.Base != nil && act.Base.ItemID != "" {
			itemID = act.Base.ItemID
		}
		identity := PlaceholderIdentity(rootID, itemID)
		updated, err := e.platform.UpdatePlaceholder(ctx, e.cfg.LocalPath, act.Remote.RelPath, *act.Local, act.Remote.Size, act.Remote.ModTime, identity)
		if err != nil {
			return err
		}
		return e.store.PutBase(makeBaseEntry(itemID, updated, *act.Remote, identity))

	case ActionUploadLocal:
		return e.uploadLocal(ctx, rootID, *act.Local, act.Base, activeID)

	case ActionDeleteRemote:
		var expectedRev string
		isSymlink := false
		if act.Base != nil {
			expectedRev = act.Base.RemoteRev
			isSymlink = act.Base.IsSymlink
		}
		if act.Remote != nil && act.Remote.IsSymlink {
			isSymlink = true
		}
		e.noteRemoteWrite(act.RelPath, expectedRev, true)
		var err error
		if act.IsDir {
			err = e.remote.RemoveEmptyDir(ctx, act.RelPath)
		} else {
			err = e.remote.DeleteFile(ctx, e.remotePathFor(act.RelPath, isSymlink), expectedRev)
		}
		if err != nil {
			if errors.Is(err, remote.ErrRemoteChanged) {
				e.queueRemoteChange(act.RelPath, act.IsDir)
				return fmt.Errorf("%w: %v", replica.ErrStale, err)
			}
			return err
		}
		e.noteRemoteWrite(act.RelPath, expectedRev, true)
		return e.store.DeleteBase(act.RelPath)

	case ActionDeleteLocal:
		if err := e.platform.RemoveLocal(e.cfg.LocalPath, act.RelPath, *act.Local); err != nil {
			return err
		}
		return e.store.DeleteBase(act.RelPath)

	case ActionMoveRemote:
		var prevRev string
		isSymlink := false
		if act.Base != nil {
			prevRev = act.Base.RemoteRev
			isSymlink = act.Base.IsSymlink
		}
		if act.Local != nil && act.Local.IsSymlink {
			isSymlink = true
		}
		e.noteRemoteWrite(act.OldRelPath, prevRev, true)
		e.noteRemoteWrite(act.RelPath, "", false)
		srcRemote := e.remotePathFor(act.OldRelPath, isSymlink)
		dstRemote := e.remotePathFor(act.RelPath, isSymlink)
		if err := e.remote.Move(ctx, srcRemote, dstRemote, act.IsDir); err != nil {
			if errors.Is(err, remote.ErrMoveUnsupported) && !act.IsDir {
				return e.uploadLocal(ctx, rootID, *act.Local, nil, activeID)
			}
			return err
		}
		e.noteRemoteWrite(act.OldRelPath, prevRev, true)
		e.noteRemoteWrite(act.RelPath, "", false)
		if act.IsDir {
			return e.store.RenameBasePrefix(act.OldRelPath, act.RelPath)
		}
		updated := *act.Base
		updated.RelPath = act.RelPath
		updated.LocalFileID = act.Local.FileID
		if err := e.store.DeleteBase(act.OldRelPath); err != nil {
			return err
		}
		return e.store.PutBase(updated)

	case ActionMoveLocal:
		if err := e.platform.RenameLocal(e.cfg.LocalPath, act.OldRelPath, act.RelPath, *act.Local); err != nil {
			return err
		}
		updated := *act.Base
		updated.RelPath = act.RelPath
		updated.RemoteID = act.Remote.ID
		updated.RemoteRev = act.Remote.Rev
		if err := e.store.DeleteBase(act.OldRelPath); err != nil {
			return err
		}
		return e.store.PutBase(updated)

	case ActionConflictPreserve:
		if !act.Local.IsDir && !act.Local.IsSymlink && act.Local.IsPlaceholder && !act.Local.IsFullyHydrated() {
			itemID := uuid.NewString()
			if act.Base != nil && act.Base.ItemID != "" {
				itemID = act.Base.ItemID
			}
			identity := PlaceholderIdentity(rootID, itemID)
			curLoc := *act.Local
			if !curLoc.IsClean() && curLoc.Modified == 0 {
				var err error
				curLoc, err = e.platform.SyncMetadataInSync(ctx, e.cfg.LocalPath, act.Remote.RelPath, curLoc, act.Remote.ModTime, identity)
				if err != nil {
					return err
				}
			}
			updated, err := e.platform.UpdatePlaceholder(ctx, e.cfg.LocalPath, act.Remote.RelPath, curLoc, act.Remote.Size, act.Remote.ModTime, identity)
			if err != nil {
				return err
			}
			return e.store.PutBase(makeBaseEntry(itemID, updated, *act.Remote, identity))
		}
		if e.verifySameContent(ctx, *act.Local, *act.Remote) {
			return e.convergeEntry(ctx, rootID, *act.Local, *act.Remote, act.Base)
		}
		if err := e.platform.RenameLocal(e.cfg.LocalPath, act.Local.RelPath, act.ConflictPath, *act.Local); err != nil {
			return err
		}
		itemID := uuid.NewString()
		identity := PlaceholderIdentity(rootID, itemID)
		created, err := e.platform.CreatePlaceholder(e.cfg.LocalPath, act.Remote.RelPath, act.Remote.IsDir, act.Remote.Size, act.Remote.ModTime, identity)
		if err != nil {
			return err
		}
		return e.store.PutBase(makeBaseEntry(itemID, created, *act.Remote, identity))

	default:
		return nil
	}
}

// processPinState handles pin/unpin requests on both directories and files,
// and ensures untouched hydrated clean files carry a SyncStamp.
func (e *Engine) processPinState(ctx context.Context, localEntries []replica.Entry, baseMap map[string]BaseEntry, touched map[string]bool) map[string]bool {
	if e.pinnedDirs == nil {
		e.pinnedDirs = make(map[string]bool)
	}
	pinTouched := make(map[string]bool)

	dirs := make([]replica.Entry, 0)
	presentDirs := make(map[string]struct{})
	for _, le := range localEntries {
		if !le.IsDir {
			continue
		}
		k := e.pathKey(le.RelPath)
		presentDirs[k] = struct{}{}
		if le.IsPlaceholder && !touched[k] {
			dirs = append(dirs, le)
		}
	}
	for k := range e.pinnedDirs {
		if _, ok := presentDirs[k]; !ok {
			delete(e.pinnedDirs, k)
		}
	}
	sort.Slice(dirs, func(i, j int) bool {
		di := dirDepth(NormalizeRelPath(dirs[i].RelPath))
		dj := dirDepth(NormalizeRelPath(dirs[j].RelPath))
		if di != dj {
			return di < dj
		}
		return dirs[i].RelPath < dirs[j].RelPath
	})

	propagatedPin := make(map[string]replica.PinState)
	hasPropagatedAncestor := func(rel string) bool {
		for anc := path.Dir(NormalizeRelPath(rel)); anc != "." && anc != ""; anc = path.Dir(anc) {
			if _, ok := propagatedPin[e.pathKey(anc)]; ok {
				return true
			}
		}
		return false
	}
	for _, dir := range dirs {
		if ctx.Err() != nil {
			break
		}
		k := e.pathKey(dir.RelPath)
		if hasPropagatedAncestor(dir.RelPath) {
			continue
		}
		switch dir.Pin {
		case replica.PinPinned:
			if e.pinnedDirs[k] {
				continue
			}
			fs.Infof(nil, "ondemand: pin directory %s", dir.RelPath)
			if err := e.platform.ApplyDirPin(ctx, e.cfg.LocalPath, dir.RelPath, replica.PinPinned); err != nil {
				fs.Errorf(nil, "ondemand pin directory %s: %v", dir.RelPath, err)
				e.status.recordError("pin_dir", dir.RelPath, err)
				continue
			}
			e.pinnedDirs[k] = true
			prefix := k + "/"
			for dk := range presentDirs {
				if strings.HasPrefix(dk, prefix) {
					e.pinnedDirs[dk] = true
				}
			}
			propagatedPin[k] = replica.PinPinned
		case replica.PinUnpinned:
			delete(e.pinnedDirs, k)
			prefix := k + "/"
			for dk := range e.pinnedDirs {
				if strings.HasPrefix(dk, prefix) {
					delete(e.pinnedDirs, dk)
				}
			}
			fs.Infof(nil, "ondemand: unpin directory %s", dir.RelPath)
			if err := e.platform.ApplyDirPin(ctx, e.cfg.LocalPath, dir.RelPath, replica.PinUnpinned); err != nil {
				fs.Errorf(nil, "ondemand unpin directory %s: %v", dir.RelPath, err)
				e.status.recordError("unpin_dir", dir.RelPath, err)
				continue
			}
			propagatedPin[k] = replica.PinUnpinned
		default:
			delete(e.pinnedDirs, k)
		}
	}

	var toHydrate []replica.Entry
	for _, le := range localEntries {
		if ctx.Err() != nil {
			break
		}
		if !le.IsPlaceholder || le.IsDir || le.IsSymlink || touched[e.pathKey(le.RelPath)] {
			continue
		}
		pin := le.Pin
		if len(propagatedPin) > 0 {
			for anc := path.Dir(NormalizeRelPath(le.RelPath)); anc != "." && anc != ""; anc = path.Dir(anc) {
				if p, ok := propagatedPin[e.pathKey(anc)]; ok {
					pin = p
					break
				}
			}
		}
		switch {
		case pin == replica.PinPinned && !le.IsFullyHydrated():
			toHydrate = append(toHydrate, le)
		case pin == replica.PinUnpinned && le.IsClean():
			if le.OnDisk > 0 {
				fs.Infof(nil, "ondemand: dehydrate %s", le.RelPath)
				activeID := e.status.startActive("dehydrate", le.RelPath, "", le.Size)
				err := e.platform.Dehydrate(ctx, e.cfg.LocalPath, le.RelPath)
				e.status.finishActive(activeID)
				if err != nil {
					fs.Errorf(nil, "ondemand dehydrate %s: %v", le.RelPath, err)
					e.status.recordError("dehydrate", le.RelPath, err)
				} else {
					pinTouched[e.pathKey(le.RelPath)] = true
				}
			} else if err := e.platform.Dehydrate(ctx, e.cfg.LocalPath, le.RelPath); err != nil {
				fs.Debugf(nil, "ondemand clear unpin %s: %v", le.RelPath, err)
			} else {
				pinTouched[e.pathKey(le.RelPath)] = true
			}
		case le.IsClean() && le.IsFullyHydrated():
			if base, ok := baseMap[e.pathKey(le.RelPath)]; ok && base.RemoteRev != "" {
				e.ensureSyncStamp(ctx, le, base.RemoteRev, base.Identity)
			}
		}
	}

	if len(toHydrate) > 0 && ctx.Err() == nil {
		sort.Slice(toHydrate, func(i, j int) bool {
			return toHydrate[i].RelPath < toHydrate[j].RelPath
		})
		e.status.setPhase("syncing")
		transfers := max(fs.GetConfig(ctx).Transfers, 1)
		var (
			pinMu sync.Mutex
			g     errgroup.Group
		)
		g.SetLimit(transfers)
		for _, le := range toHydrate {
			le := le
			g.Go(func() error {
				if ctx.Err() != nil {
					return nil
				}
				fs.Infof(nil, "ondemand: hydrate %s", le.RelPath)
				if err := e.platform.Hydrate(withInSyncPass(ctx), e.cfg.LocalPath, le.RelPath); err != nil {
					fs.Errorf(nil, "ondemand hydrate %s: %v", le.RelPath, err)
					e.status.recordError("hydrate", le.RelPath, err)
					return nil
				}
				pinMu.Lock()
				pinTouched[e.pathKey(le.RelPath)] = true
				pinMu.Unlock()
				return nil
			})
		}
		_ = g.Wait()
	}
	return pinTouched
}

func actionSize(act Action) int64 {
	if act.Local != nil && !act.Local.IsDir && act.Local.Size > 0 {
		return act.Local.Size
	}
	if act.Remote != nil && !act.Remote.IsDir && act.Remote.Size > 0 {
		return act.Remote.Size
	}
	return 0
}

func formatActionPath(act Action) string {
	if act.OldRelPath != "" {
		return act.OldRelPath + " -> " + act.RelPath
	}
	return act.RelPath
}
