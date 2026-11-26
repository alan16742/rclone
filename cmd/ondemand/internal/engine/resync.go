package engine

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/gofrs/flock"
	"github.com/rclone/rclone/cmd/ondemand/internal/cfapi"
	"github.com/rclone/rclone/cmd/ondemand/internal/remote"
	"github.com/rclone/rclone/cmd/ondemand/internal/replica"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/hash"
)

func (e *Engine) verifySameContent(ctx context.Context, loc replica.Entry, rem remote.Entry) bool {
	if loc.IsDir || rem.IsDir || loc.IsSymlink != rem.IsSymlink {
		return false
	}
	if loc.IsSymlink && e.cfg.Links {
		data, err := e.remote.DownloadBytes(ctx, e.remotePathFor(rem.RelPath, true), 64*1024)
		return err == nil && string(data) == loc.LinkTarget
	}
	if loc.Size != rem.Size || !loc.IsFullyHydrated() {
		return false
	}
	// Layer 1 (O(1), zero disk read, zero network): persisted SyncStamp survives unregister and ledger reset.
	if rem.Rev != "" {
		if stamp, ok, err := e.platform.ReadSyncStamp(e.cfg.LocalPath, loc.RelPath); err == nil && ok {
			if stamp.Remote == e.cfg.RemoteSpec &&
				stamp.RemoteRev == rem.Rev &&
				stamp.FileID == loc.FileID &&
				stamp.Size == loc.Size &&
				stamp.ModTimeNS == loc.ModTime.UnixNano() {
				return true
			}
		}
	}
	// Layer 3 (zero network download, zero temp-file copy): stream local file into backend hash.
	if checked, match := e.verifyLocalHash(ctx, loc, rem.RelPath, rem.HashType, rem.Hash); checked {
		return match
	}
	// Fallback when no standard hash is available (e.g. S3/OSS multipart uploads or hashless backends).
	if prec := e.remote.Precision(); prec < fs.ModTimeNotSupported && !loc.ModTime.IsZero() {
		if !rem.ModTime.IsZero() {
			return !modTimeDiffers(loc.ModTime, rem.ModTime, prec)
		}
		if rmod, err := e.remote.ObjectModTime(ctx, rem.RelPath); err == nil && !rmod.IsZero() {
			return !modTimeDiffers(loc.ModTime, rmod, prec)
		}
	}
	return false
}

// verifyLocalHash executes the shared Layer 3 content hash check used by both the four-layer
// resync/conflict funnel and post-hydration integrity verification.
// If remHash is empty (e.g. SlowHash backends), it performs a targeted single-file ObjectHash lookup.
// It returns checked=true when a hash comparison was conclusively performed.
func (e *Engine) verifyLocalHash(ctx context.Context, loc replica.Entry, relPath string, ht hash.Type, remHash string) (checked bool, match bool) {
	if remHash == "" || ht == hash.None {
		if fetchedType, fetchedHash, err := e.remote.ObjectHash(ctx, relPath); err == nil && fetchedHash != "" && fetchedType != hash.None {
			ht, remHash = fetchedType, fetchedHash
		}
	}
	if remHash == "" || ht == hash.None {
		return false, false
	}
	localHash, err := e.platform.HashLocal(ctx, e.cfg.LocalPath, loc.RelPath, loc, ht)
	if err != nil {
		return false, false
	}
	return true, strings.EqualFold(localHash, remHash)
}

func makeBaseEntry(itemID string, loc replica.Entry, rem remote.Entry, identity string) BaseEntry {
	ht := ""
	if rem.HashType != hash.None {
		ht = rem.HashType.String()
	}
	return BaseEntry{
		ItemID:        itemID,
		RelPath:       NormalizeRelPath(rem.RelPath),
		IsDir:         rem.IsDir,
		IsSymlink:     rem.IsSymlink || loc.IsSymlink,
		LinkTarget:    loc.LinkTarget,
		RemoteID:      rem.ID,
		LocalFileID:   loc.FileID,
		Size:          rem.Size,
		LocalModTime:  loc.ModTime.UTC(),
		RemoteModTime: rem.ModTime.UTC(),
		RemoteRev:     rem.Rev,
		HashType:      ht,
		Hash:          rem.Hash,
		Identity:      identity,
	}
}

func cleanTempFiles(tempDir string) {
	entries, err := os.ReadDir(tempDir)
	if err != nil {
		return
	}
	for _, de := range entries {
		if !de.IsDir() {
			_ = os.Remove(filepath.Join(tempDir, de.Name()))
		}
	}
}

// UnregisterRoot verifies local data safety before removing a sync root registration.
// It refuses to unregister if dirty unsynced files or unhydrated placeholders exist unless force is true.
func UnregisterRoot(ctx context.Context, localPath, stateDir string, noShell, force bool, platform replica.Platform) error {
	if platform == nil {
		platform = cfapi.NewPlatform()
	}
	if mp, ok := platform.(replica.MountPreparer); ok {
		if err := mp.PrepareMountPath(localPath); err != nil {
			return err
		}
	}
	absLocal, err := CanonicalLocalPath(localPath)
	if err != nil {
		return err
	}
	if stateDir == "" {
		stateDir, err = DefaultStateDir(absLocal)
		if err != nil {
			return err
		}
	}

	var rootID string
	var lock *flock.Flock
	if _, statErr := os.Stat(stateDir); statErr == nil {
		lock = flock.New(filepath.Join(stateDir, "state.lock"))
		locked, err := lock.TryLock()
		if err != nil {
			return err
		}
		if !locked {
			return ErrLocked
		}
		defer func() {
			if lock != nil {
				_ = lock.Unlock()
			}
		}()
	}
	if s, err := OpenReadOnly(stateDir); err == nil {
		if m, merr := s.Meta(); merr == nil {
			rootID = m.RootID
		}
		_ = s.Close()
	}

	if !force {
		entries, err := platform.Scan(ctx, absLocal)
		if err != nil {
			return fmt.Errorf("ondemand unregister scan: %w", err)
		}
		var dirty, unhydrated int
		for _, e := range entries {
			if e.IsDir {
				continue
			}
			if !e.IsFullyHydrated() {
				unhydrated++
			}
			if !e.IsPlaceholder || !e.IsClean() {
				dirty++
			}
		}
		if dirty > 0 || unhydrated > 0 {
			return fmt.Errorf("ondemand: refusing to unregister %s (%d unsynced/dirty files, %d unhydrated placeholders); sync or pin files first, or pass --force", absLocal, dirty, unhydrated)
		}
	}

	if err := platform.Unregister(ctx, replica.Registration{
		Path:    absLocal,
		RootID:  rootID,
		NoShell: noShell,
	}); err != nil {
		return err
	}
	if lock != nil {
		_ = lock.Unlock()
		lock = nil
	}
	if err := os.RemoveAll(stateDir); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("ondemand unregister cleanup state: %w", err)
	}
	return nil
}
