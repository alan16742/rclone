package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/rclone/rclone/cmd/ondemand/internal/remote"
	"github.com/rclone/rclone/cmd/ondemand/internal/replica"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/hash"
)

func (e *Engine) handleFetch(ctx context.Context, req replica.FetchRequest) (err error) {
	entry, ok, err := e.store.FindByIdentity(req.Identity)
	if err != nil {
		return err
	}
	if !ok && req.RelPath != "" {
		entry, ok, err = e.store.FindByPath(req.RelPath)
		if err != nil {
			return err
		}
	}
	if !ok {
		return fmt.Errorf("ondemand: unknown fetch item %q (%q)", req.RelPath, req.Identity)
	}
	if entry.Size != req.Size {
		e.remote.InvalidateObject(entry.RelPath, false)
		e.noteStaleFetch(entry.RelPath)
		e.queueRemoteChange(entry.RelPath, false)
		return replica.ErrStale
	}
	if req.Offset < 0 || req.Length < 0 || req.Offset+req.Length > entry.Size {
		return fmt.Errorf("ondemand: invalid fetch range [%d, +%d) for %s (size %d)", req.Offset, req.Length, entry.RelPath, entry.Size)
	}
	if req.Length == 0 {
		return nil
	}
	release, err := e.transfers.acquire(ctx)
	if err != nil {
		return err
	}
	defer release()

	isPartial := req.Offset > 0 || req.Length < entry.Size
	budgetBytes := entry.Size
	if isPartial {
		budgetBytes = req.Length
	}
	if !e.reserveTempBytes(budgetBytes) {
		return fmt.Errorf("ondemand: transfer buffer budget exceeded (%d bytes) for fetch %s", e.cfg.TransferBufferMax, entry.RelPath)
	}
	defer e.releaseTempBytes(budgetBytes)

	if isPartial {
		fs.Debugf(nil, "ondemand: hydrate range %s [%d, +%d)", entry.RelPath, req.Offset, req.Length)
	} else {
		fs.Infof(nil, "ondemand: hydrate %s (%d bytes)", entry.RelPath, budgetBytes)
	}
	activeID := e.status.startActive("hydrate", entry.RelPath, "", budgetBytes)
	defer func() {
		e.status.finishActive(activeID)
		if err != nil && !errors.Is(err, replica.ErrRangeUnsupported) {
			fs.Errorf(nil, "ondemand hydrate %s: %v", entry.RelPath, err)
			e.status.recordError("hydrate", entry.RelPath, err)
		}
	}()

	reportProgress := func(completed int64) {
		e.status.updateActiveBytes(activeID, completed)
		if req.ReportProgress != nil {
			req.ReportProgress(completed)
		}
	}

	if isPartial {
		err = e.remote.DownloadRange(ctx, entry.RelPath, req.Offset, req.Length, entry.Size, entry.RemoteRev, reportProgress, req.Transfer)
		if err != nil {
			if errors.Is(err, remote.ErrRemoteChanged) {
				e.remote.InvalidateObject(entry.RelPath, false)
				e.noteStaleFetch(entry.RelPath)
				e.queueRemoteChange(entry.RelPath, false)
				return fmt.Errorf("%w: %v", replica.ErrStale, err)
			}
			return err
		}
		return nil
	}

	var ht hash.Type
	if entry.HashType != "" {
		_ = ht.Set(entry.HashType)
	}
	tmpPath, err := e.remote.DownloadToTemp(ctx, entry.RelPath, entry.Size, entry.RemoteRev, ht, entry.Hash, e.tempDir, reportProgress)
	if err != nil {
		if errors.Is(err, remote.ErrRemoteChanged) {
			e.remote.InvalidateObject(entry.RelPath, false)
			e.noteStaleFetch(entry.RelPath)
			e.queueRemoteChange(entry.RelPath, false)
			return fmt.Errorf("%w: %v", replica.ErrStale, err)
		}
		return err
	}
	defer func() { _ = os.Remove(tmpPath) }()

	f, err := os.Open(tmpPath)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()

	if _, err := f.Seek(req.Offset, io.SeekStart); err != nil {
		return err
	}
	// CFAPI requires 4 KiB-aligned chunks except for the final chunk reaching EOF.
	buf := make([]byte, 256*1024)
	offset := req.Offset
	remaining := req.Length
	for remaining > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		chunkLen := int64(len(buf))
		if remaining < chunkLen {
			chunkLen = remaining
		}
		n, rerr := io.ReadFull(f, buf[:chunkLen])
		if n > 0 {
			if err := req.Transfer(offset, buf[:n]); err != nil {
				return err
			}
			offset += int64(n)
			remaining -= int64(n)
		}
		if rerr != nil {
			return rerr
		}
	}
	return nil
}

// verifyHydratedFile validates a file once chunked range hydration completes all bytes.
// It reuses Layer 3 of the verification funnel (streaming local hash against base.Hash or a
// targeted ObjectHash lookup for SlowHash backends), falls back to a remote revision/size check
// on hashless backends to detect cross-version splices, and persists SyncStamp on success so
// future resyncs hit Layer 1 in O(1).
func (e *Engine) verifyHydratedFile(ctx context.Context, relPath, identity string) {
	if ctx.Err() != nil {
		return
	}
	base, ok, err := e.store.FindByIdentity(identity)
	if err != nil || !ok {
		base, ok, err = e.store.FindByPath(relPath)
	}
	if err != nil || !ok {
		return
	}
	loc, err := e.platform.Stat(e.cfg.LocalPath, relPath)
	if err != nil || !loc.IsClean() || !loc.IsFullyHydrated() {
		return
	}

	invalidateCorrupt := func(reason string) {
		herr := fmt.Errorf("ondemand: %s on %s; dehydrating and queuing refresh", reason, relPath)
		fs.Errorf(nil, "%v", herr)
		e.status.recordError("verify_hydrate", relPath, herr)
		e.remote.InvalidateObject(relPath, false)
		_ = e.platform.Dehydrate(ctx, e.cfg.LocalPath, relPath)
		e.queueRemoteChange(relPath, false)
	}

	var ht hash.Type
	if base.HashType != "" {
		_ = ht.Set(base.HashType)
	}
	if checked, match := e.verifyLocalHash(ctx, loc, relPath, ht, base.Hash); checked {
		if !match {
			invalidateCorrupt("hash mismatch after chunked hydration")
			return
		}
		e.ensureSyncStamp(ctx, loc, base.RemoteRev, base.Identity)
		return
	}

	// Hashless backend fallback: confirm the remote revision and size did not change mid-hydration.
	if base.RemoteRev != "" {
		rem, found, lerr := e.remote.Lookup(ctx, relPath, false)
		if lerr == nil {
			if !found || (rem.Rev != "" && rem.Rev != base.RemoteRev) || rem.Size != base.Size {
				invalidateCorrupt("remote revision changed during chunked hydration")
				return
			}
			e.ensureSyncStamp(ctx, loc, base.RemoteRev, base.Identity)
		}
	}
}

func (e *Engine) reserveTempBytes(n int64) bool {
	if n <= 0 {
		return true
	}
	limit := e.cfg.TransferBufferMax
	if limit <= 0 {
		limit = DefaultTransferBufferMax
	}
	for {
		cur := e.activeBytes.Load()
		if cur+n > limit {
			return false
		}
		if e.activeBytes.CompareAndSwap(cur, cur+n) {
			return true
		}
	}
}

func (e *Engine) releaseTempBytes(n int64) {
	if n > 0 {
		e.activeBytes.Add(-n)
	}
}
