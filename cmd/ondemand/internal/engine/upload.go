package engine

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	"github.com/rclone/rclone/cmd/ondemand/internal/remote"
	"github.com/rclone/rclone/cmd/ondemand/internal/replica"
	"github.com/rclone/rclone/fs"
)

func (e *Engine) buildSyncStamp(loc replica.Entry, remoteRev string) *replica.SyncStamp {
	if loc.IsDir || remoteRev == "" {
		return nil
	}
	return &replica.SyncStamp{
		Remote:    e.cfg.RemoteSpec,
		RemoteRev: remoteRev,
		FileID:    loc.FileID,
		Size:      loc.Size,
		ModTimeNS: loc.ModTime.UnixNano(),
	}
}

func (e *Engine) markInSyncAtomic(ctx context.Context, relPath string, expected replica.Entry, identity, remoteRev string) (replica.Entry, error) {
	stamp := e.buildSyncStamp(expected, remoteRev)
	if atomicStamper, ok := e.platform.(replica.AtomicSyncStamper); ok {
		marked, err := atomicStamper.MarkInSyncWithStamp(ctx, e.cfg.LocalPath, relPath, expected, identity, stamp)
		if err != nil {
			return replica.Entry{}, err
		}
		if stamp != nil {
			s := *stamp
			s.FileID = marked.FileID
			s.Size = marked.Size
			s.ModTimeNS = marked.ModTime.UnixNano()
			e.stampMu.Lock()
			e.verifiedStamps[e.pathKey(relPath)] = s
			e.stampMu.Unlock()
		}
		return marked, nil
	}
	marked, err := e.platform.MarkInSync(ctx, e.cfg.LocalPath, relPath, expected, identity)
	if err != nil {
		return replica.Entry{}, err
	}
	e.ensureSyncStamp(ctx, marked, remoteRev, identity)
	return marked, nil
}

func (e *Engine) ensureSyncStamp(ctx context.Context, loc replica.Entry, remoteRev, identity string) {
	if loc.IsDir || loc.IsSymlink || !loc.IsFullyHydrated() || remoteRev == "" {
		return
	}
	want := replica.SyncStamp{
		Remote:    e.cfg.RemoteSpec,
		RemoteRev: remoteRev,
		FileID:    loc.FileID,
		Size:      loc.Size,
		ModTimeNS: loc.ModTime.UnixNano(),
	}
	key := e.pathKey(loc.RelPath)
	e.stampMu.Lock()
	cached, ok := e.verifiedStamps[key]
	e.stampMu.Unlock()
	if ok && cached == want {
		return
	}
	if cur, exists, err := e.platform.ReadSyncStamp(e.cfg.LocalPath, loc.RelPath); err == nil && exists && cur == want {
		e.stampMu.Lock()
		e.verifiedStamps[key] = want
		e.stampMu.Unlock()
		return
	}
	if err := e.platform.WriteSyncStamp(e.cfg.LocalPath, loc.RelPath, want); err != nil {
		fs.Debugf(nil, "ondemand write sync stamp %s: %v", loc.RelPath, err)
		return
	}
	e.stampMu.Lock()
	e.verifiedStamps[key] = want
	e.stampMu.Unlock()
	// Writing an NTFS ADS may clear InSync on some Windows builds; re-mark if the file itself is unchanged.
	if _, isAtomic := e.platform.(replica.AtomicSyncStamper); !isAtomic {
		if st, err := e.platform.Stat(e.cfg.LocalPath, loc.RelPath); err == nil && st.IsPlaceholder && !st.InSync && st.FileID == loc.FileID && st.Size == loc.Size && st.ModTime.Equal(loc.ModTime) {
			_, _ = e.platform.MarkInSync(ctx, e.cfg.LocalPath, loc.RelPath, st, identity)
		}
	}
}

func (e *Engine) convergeEntry(ctx context.Context, rootID string, loc replica.Entry, rem remote.Entry, base *BaseEntry) error {
	itemID := uuid.NewString()
	if base != nil && base.ItemID != "" {
		itemID = base.ItemID
	}
	identity := PlaceholderIdentity(rootID, itemID)
	finalLoc := loc
	if !loc.IsPlaceholder || !loc.InSync || (!loc.IsDir && loc.Identity != identity) {
		var err error
		if !loc.IsDir && !loc.IsSymlink && loc.IsPlaceholder && !loc.IsFullyHydrated() {
			finalLoc, err = e.platform.SyncMetadataInSync(ctx, e.cfg.LocalPath, loc.RelPath, loc, rem.ModTime, identity)
		} else {
			finalLoc, err = e.markInSyncAtomic(ctx, loc.RelPath, loc, identity, rem.Rev)
		}
		if err != nil {
			return err
		}
	} else {
		e.ensureSyncStamp(ctx, finalLoc, rem.Rev, identity)
	}
	return e.store.PutBase(makeBaseEntry(itemID, finalLoc, rem, identity))
}

func (e *Engine) uploadLocal(ctx context.Context, rootID string, loc replica.Entry, base *BaseEntry, activeID uint64) error {
	itemID := uuid.NewString()
	if base != nil && base.ItemID != "" {
		itemID = base.ItemID
	}
	identity := PlaceholderIdentity(rootID, itemID)

	if loc.IsDir {
		e.noteRemoteWrite(loc.RelPath, "", false)
		if err := e.remote.Mkdir(ctx, loc.RelPath); err != nil {
			return err
		}
		e.noteRemoteWrite(loc.RelPath, "", false)
		marked := loc
		if !loc.IsPlaceholder || !loc.InSync {
			var err error
			marked, err = e.platform.MarkInSync(ctx, e.cfg.LocalPath, loc.RelPath, loc, identity)
			if err != nil {
				return err
			}
		}
		rem := remote.Entry{RelPath: loc.RelPath, IsDir: true, ModTime: marked.ModTime}
		return e.store.PutBase(makeBaseEntry(itemID, marked, rem, identity))
	}

	var prevRev string
	if base != nil {
		prevRev = base.RemoteRev
	}

	// Symlink upload when --links is enabled: store target string in <relPath>.rclonelink.
	if loc.IsSymlink {
		if !e.cfg.Links {
			return nil
		}
		e.noteRemoteWrite(loc.RelPath, prevRev, false)
		uploaded, err := e.remote.UploadBytes(ctx, e.remotePathFor(loc.RelPath, true), []byte(loc.LinkTarget), loc.ModTime)
		if err != nil {
			return err
		}
		uploaded.RelPath = loc.RelPath
		uploaded.IsSymlink = true
		e.noteRemoteWrite(loc.RelPath, prevRev, false)
		marked, err := e.markInSyncAtomic(ctx, loc.RelPath, loc, identity, uploaded.Rev)
		if err != nil {
			return err
		}
		return e.store.PutBase(makeBaseEntry(itemID, marked, uploaded, identity))
	}

	// Dehydrated placeholder whose only local change is metadata (e.g. LastWriteTime):
	// update remote ModTime without recalling file bytes, only when a remote baseline exists.
	if loc.IsPlaceholder && !loc.IsFullyHydrated() && loc.Modified == 0 {
		if base == nil {
			return fmt.Errorf("%w: cannot upload dehydrated placeholder without remote baseline: %s", replica.ErrPartialContent, loc.RelPath)
		}
		e.noteRemoteWrite(loc.RelPath, prevRev, false)
		updated, err := e.remote.SetModTime(ctx, loc.RelPath, loc.ModTime, prevRev)
		if err != nil {
			if errors.Is(err, remote.ErrRemoteChanged) || errors.Is(err, fs.ErrorObjectNotFound) {
				e.queueRemoteChange(loc.RelPath, false)
				return fmt.Errorf("%w: %v", replica.ErrStale, err)
			}
			return err
		}
		e.noteRemoteWrite(loc.RelPath, prevRev, false)
		marked, err := e.platform.SyncMetadataInSync(ctx, e.cfg.LocalPath, loc.RelPath, loc, updated.ModTime, identity)
		if err != nil {
			return err
		}
		return e.store.PutBase(makeBaseEntry(itemID, marked, updated, identity))
	}

	var onProgress func(int64)
	if e.status != nil && activeID != 0 {
		onProgress = func(done int64) {
			e.status.updateActiveBytes(activeID, done)
		}
	}

	// Fast path: zero-copy CoW snapshot when supported by the platform (e.g. Linux FUSE).
	if sp, ok := e.platform.(replica.SnapshotProvider); ok {
		allowOpenWriters := e.cfg.WriteBackMax > 0 &&
			loc.LastWriteNS > 0 &&
			time.Since(time.Unix(0, loc.LastWriteNS)) >= e.cfg.WriteBackMax
		snap, err := sp.AcquireSnapshot(ctx, e.cfg.LocalPath, loc.RelPath, loc, allowOpenWriters)
		if err != nil {
			return err
		}
		defer snap.Release()

		e.noteRemoteWrite(loc.RelPath, prevRev, false)
		uploaded, err := e.remote.UploadWithProgress(ctx, loc.RelPath, snap.Path, snap.Entry.ModTime, onProgress)
		if err != nil {
			return err
		}
		e.noteRemoteWrite(loc.RelPath, prevRev, false)
		// Crash invariant: commit local.db (MarkInSync + SyncStamp) BEFORE state.db (PutBase).
		// If we crash between the two commits, the next SyncOnce converges cleanly in O(1) via SyncStamp.
		marked, err := e.markInSyncAtomic(ctx, loc.RelPath, snap.Entry, identity, uploaded.Rev)
		if err != nil {
			return err
		}
		return e.store.PutBase(makeBaseEntry(itemID, marked, uploaded, identity))
	}

	// Fallback path (Windows CFAPI): copy stable snapshot under oplock fence into tempDir.
	if !e.reserveTempBytes(loc.Size) {
		return fmt.Errorf("ondemand: transfer buffer budget exceeded (%d bytes) for snapshot %s", e.cfg.TransferBufferMax, loc.RelPath)
	}
	defer e.releaseTempBytes(loc.Size)

	if err := os.MkdirAll(e.tempDir, 0o700); err != nil {
		return err
	}
	snapPath := filepath.Join(e.tempDir, "ondemand-snap-"+uuid.NewString()+".tmp")
	defer func() { _ = os.Remove(snapPath) }()

	snapped, err := e.platform.SnapshotAndCheck(ctx, e.cfg.LocalPath, loc.RelPath, loc, snapPath)
	if err != nil {
		return err
	}
	e.noteRemoteWrite(loc.RelPath, prevRev, false)
	uploaded, err := e.remote.UploadWithProgress(ctx, loc.RelPath, snapPath, snapped.ModTime, onProgress)
	if err != nil {
		return err
	}
	e.noteRemoteWrite(loc.RelPath, prevRev, false)
	marked, err := e.markInSyncAtomic(ctx, loc.RelPath, snapped, identity, uploaded.Rev)
	if err != nil {
		return err
	}
	return e.store.PutBase(makeBaseEntry(itemID, marked, uploaded, identity))
}
