package chunkstore

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rclone/rclone/fs"
)

// GCResult summarizes the result of a garbage collection run.
type GCResult struct {
	DryRun               bool `json:"dry_run"`
	ActiveDirs           int  `json:"active_dirs"`
	ActiveFiles          int  `json:"active_files"`
	CleanedIndexBlobs    int  `json:"cleaned_index_blobs"`
	CleanedOrphanExtMeta int  `json:"cleaned_orphan_ext_meta"`
	CleanedOrphanChunks  int  `json:"cleaned_orphan_chunks"`
}

// ------------------------------------------------------------
// ChangeNotify driven directly by incremental n~ SSTables
// ------------------------------------------------------------

type changeNotifyState struct {
	initialized        bool
	lastProcessedEpoch uint64
	lastMaxRangeTo     uint64
	hasLastRange       bool
	seenDeltas         map[string]struct{}
}

// ChangeNotify calls notifyFunc for paths changed in newly committed n~ index SSTables.
func (f *Fs) ChangeNotify(ctx context.Context, notifyFunc func(string, fs.EntryType), pollIntervalChan <-chan time.Duration) {
	state := &changeNotifyState{
		seenDeltas: make(map[string]struct{}),
	}

	// Synchronously capture current idx snapshot before returning so subsequent writes are observed.
	// If initial refresh fails, defer baseline capture to the first successful poll instead of replaying history.
	if err := f.store.refreshIdx(ctx, true); err == nil {
		f.seedChangeNotifyState(state)
	} else {
		fs.Debugf(f, "ChangeNotify initial index refresh failed (will resync on first poll): %v", err)
	}

	// Pre-warm anchor chain for f.root so subtree membership checks work immediately.
	if f.root != "" {
		_, _ = f.resolveDirAnchor(ctx, f.root)
	}

	go func() {
		var ticker *time.Ticker
		var tickerC <-chan time.Time
		stopTicker := func() {
			if ticker != nil {
				ticker.Stop()
				ticker = nil
				tickerC = nil
			}
		}
		defer stopTicker()

		for {
			select {
			case <-ctx.Done():
				return
			case interval, ok := <-pollIntervalChan:
				if !ok {
					return
				}
				stopTicker()
				if interval > 0 {
					ticker = time.NewTicker(interval)
					tickerC = ticker.C
				}
			case <-tickerC:
				f.pollIndexChanges(ctx, state, notifyFunc)
			}
		}
	}()
}

func (f *Fs) seedChangeNotifyState(state *changeNotifyState) {
	f.store.mu.RLock()
	state.lastProcessedEpoch = f.store.currentEpoch
	for name, it := range f.store.allIdx {
		if it.kind == idxKindDelta {
			state.seenDeltas[name] = struct{}{}
		}
		if it.kind == idxKindRange && it.epoch == 0 && (!state.hasLastRange || it.epochTo >= state.lastMaxRangeTo) {
			state.hasLastRange = true
			state.lastMaxRangeTo = it.epochTo
		}
	}
	f.store.mu.RUnlock()
	state.initialized = true
}

func (f *Fs) pollIndexChanges(ctx context.Context, state *changeNotifyState, notifyFunc func(string, fs.EntryType)) {
	if err := f.store.refreshIdx(ctx, true); err != nil {
		fs.Debugf(f, "ChangeNotify index refresh failed: %v", err)
		return
	}
	if !state.initialized {
		f.seedChangeNotifyState(state)
		notifyFunc("", fs.EntryDirectory)
		return
	}

	f.store.mu.RLock()
	curEpoch := f.store.currentEpoch
	allCopy := make(map[string]idxObjInfo, len(f.store.allIdx))
	maps.Copy(allCopy, f.store.allIdx)
	f.store.mu.RUnlock()

	// Detect offline gap or compaction advancement that could have folded unseen deltas.
	var maxRangeTo uint64
	var hasZeroRange bool
	for _, it := range allCopy {
		if it.kind == idxKindRange && it.epoch == 0 && it.epochTo >= maxRangeTo {
			hasZeroRange = true
			maxRangeTo = it.epochTo
		}
	}
	rangeAdvanced := hasZeroRange && (!state.hasLastRange || maxRangeTo > state.lastMaxRangeTo)
	if hasZeroRange && (state.lastProcessedEpoch < maxRangeTo || rangeAdvanced) {
		for name, it := range allCopy {
			if it.kind == idxKindDelta {
				state.seenDeltas[name] = struct{}{}
			}
		}
		state.hasLastRange = true
		state.lastMaxRangeTo = maxRangeTo
		state.lastProcessedEpoch = curEpoch
		notifyFunc("", fs.EntryDirectory)
		return
	}

	var newDeltas []idxObjInfo
	for name, it := range allCopy {
		if it.kind != idxKindDelta {
			continue
		}
		if _, seen := state.seenDeltas[name]; seen {
			continue
		}
		newDeltas = append(newDeltas, it)
	}
	if len(newDeltas) == 0 {
		state.lastProcessedEpoch = curEpoch
		return
	}

	// Process newly discovered deltas in chronological order so parent directories register before children.
	sort.Slice(newDeltas, func(i, j int) bool {
		if newDeltas[i].epoch != newDeltas[j].epoch {
			return newDeltas[i].epoch < newDeltas[j].epoch
		}
		if newDeltas[i].tsMs != newDeltas[j].tsMs {
			return newDeltas[i].tsMs < newDeltas[j].tsMs
		}
		return newDeltas[i].name < newDeltas[j].name
	})

	var pending []*indexRecord
	needFullFallback := false
	allSucceeded := true
	highestProcessedEpoch := state.lastProcessedEpoch

	for _, d := range newDeltas {
		h, err := f.store.openSSTable(ctx, d)
		if err != nil {
			fs.Debugf(f, "ChangeNotify failed to open delta %q (triggering full resync): %v", d.name, err)
			needFullFallback = true
			allSucceeded = false
			continue
		}
		recs, err := f.store.sstScanAll(ctx, h)
		if err != nil {
			fs.Debugf(f, "ChangeNotify failed to scan delta %q (triggering full resync): %v", d.name, err)
			needFullFallback = true
			allSucceeded = false
			continue
		}
		state.seenDeltas[d.name] = struct{}{}
		if allSucceeded && d.epoch > highestProcessedEpoch {
			highestProcessedEpoch = d.epoch
		}
		for _, rec := range recs {
			if rec.kind == kindAnchorClaim {
				continue
			}
			if rec.kind == kindDir {
				f.store.recordAnchorLink(rec.anchor, rec.parentAnchor, rec.name)
			}
			pending = append(pending, rec)
		}
	}

	// Prune very old delta names from seenDeltas to keep memory bounded.
	if len(state.seenDeltas) > 4096 {
		for name := range state.seenDeltas {
			if _, stillPresent := allCopy[name]; !stillPresent {
				delete(state.seenDeltas, name)
			}
		}
	}

	for _, rec := range pending {
		absPath, ok := f.reconstructAbsPath(ctx, rec.parentAnchor, rec.name)
		if !ok {
			needFullFallback = true
			continue
		}
		relPath, inScope := f.trimToRoot(absPath)
		if !inScope {
			continue
		}
		et := fs.EntryObject
		if rec.kind == kindDir || (rec.kind == kindTombstone && rec.wasDir) {
			et = fs.EntryDirectory
		}
		notifyFunc(relPath, et)
	}
	if needFullFallback {
		notifyFunc("", fs.EntryDirectory)
	}
	if allSucceeded {
		state.lastProcessedEpoch = max(highestProcessedEpoch, curEpoch)
	} else {
		state.lastProcessedEpoch = highestProcessedEpoch
	}
}

func (f *Fs) reconstructAbsPath(ctx context.Context, parentAnchor, name string) (string, bool) {
	if parentAnchor == rootAnchor {
		return name, true
	}
	if path, ok := f.walkCachedAnchorPath(parentAnchor); ok {
		return joinLogical(path, name), true
	}
	// Populate anchorToParent from active tree if we encountered an anchor created by another client.
	f.warmAnchorLinks(ctx)
	if path, ok := f.walkCachedAnchorPath(parentAnchor); ok {
		return joinLogical(path, name), true
	}
	return "", false
}

func (f *Fs) walkCachedAnchorPath(anchor string) (string, bool) {
	var segs []string
	cur := anchor
	f.store.mu.RLock()
	defer f.store.mu.RUnlock()
	for range 256 {
		if cur == rootAnchor {
			slices.Reverse(segs)
			return strings.Join(segs, "/"), true
		}
		link, ok := f.store.anchorToParent[cur]
		if !ok {
			return "", false
		}
		segs = append(segs, link.name)
		cur = link.parentAnchor
	}
	return "", false
}

func (f *Fs) warmAnchorLinks(ctx context.Context) {
	queue := []string{rootAnchor}
	visited := map[string]struct{}{rootAnchor: {}}
	for len(queue) > 0 {
		a := queue[0]
		queue = queue[1:]
		recs, err := f.store.listAnchor(ctx, a)
		if err != nil {
			return
		}
		for _, rec := range recs {
			if rec.kind == kindDir {
				if _, seen := visited[rec.anchor]; !seen {
					visited[rec.anchor] = struct{}{}
					queue = append(queue, rec.anchor)
				}
			}
		}
	}
}

func (f *Fs) trimToRoot(absPath string) (string, bool) {
	absPath = strings.Trim(absPath, "/")
	if f.root == "" {
		return absPath, true
	}
	if absPath == f.root {
		return "", true
	}
	prefix := f.root + "/"
	if strings.HasPrefix(absPath, prefix) {
		return absPath[len(prefix):], true
	}
	return "", false
}

// ------------------------------------------------------------
// Backend commands: compact and gc
// ------------------------------------------------------------

// Command executes backend-specific commands ("compact", "gc").
func (f *Fs) Command(ctx context.Context, name string, arg []string, opt map[string]string) (any, error) {
	switch name {
	case "compact":
		return f.runCompactCommand(ctx, opt)
	case "gc":
		return f.runGCCommand(ctx, opt)
	default:
		return nil, fs.ErrorCommandNotFound
	}
}

func (f *Fs) runCompactCommand(ctx context.Context, opt map[string]string) (*CompactResult, error) {
	force := false
	if v, ok := opt["force"]; ok {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return nil, fmt.Errorf("invalid force value %q: %w", v, err)
		}
		force = b
	}
	return f.store.runCompaction(ctx, force)
}

func gcWorkers(ctx context.Context) int {
	return max(fs.GetConfig(ctx).Checkers, 1)
}

func (f *Fs) runGCCommand(ctx context.Context, opt map[string]string) (*GCResult, error) {
	dryRun := false
	if v, ok := opt["dry-run"]; ok {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return nil, fmt.Errorf("invalid dry-run value %q: %w", v, err)
		}
		dryRun = b
	}
	skipChunks := false
	if v, ok := opt["skip-chunks"]; ok {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return nil, fmt.Errorf("invalid skip-chunks value %q: %w", v, err)
		}
		skipChunks = b
	}
	gracePeriod := 24 * time.Hour
	if v, ok := opt["grace-period"]; ok && v != "" {
		d, err := fs.ParseDuration(v)
		if err != nil {
			return nil, fmt.Errorf("invalid grace-period %q: %w", v, err)
		}
		if d < 0 {
			return nil, errors.New("grace-period must be >= 0")
		}
		gracePeriod = d
	}

	if err := f.store.refreshIdx(ctx, true); err != nil {
		return nil, err
	}

	res := &GCResult{DryRun: dryRun}
	activeChunkIDs := make(map[string]struct{})
	activeExtIDs := make(map[string]struct{})

	// 1. Walk reachable directory tree starting from rootAnchor.
	queue := []string{rootAnchor}
	visited := map[string]struct{}{rootAnchor: {}}
	for len(queue) > 0 {
		a := queue[0]
		queue = queue[1:]
		recs, err := f.store.listAnchor(ctx, a)
		if err != nil {
			return nil, err
		}
		for _, rec := range recs {
			if rec.extMetaID != "" {
				activeExtIDs[rec.extMetaID] = struct{}{}
			}
			switch rec.kind {
			case kindDir:
				res.ActiveDirs++
				if _, seen := visited[rec.anchor]; !seen {
					visited[rec.anchor] = struct{}{}
					queue = append(queue, rec.anchor)
				}
			case kindChunkedFile:
				res.ActiveFiles++
				if rec.size > 0 && rec.fileID != "" {
					activeChunkIDs[rec.fileID] = struct{}{}
				}
			}
		}
	}

	// 2. Clean superseded index blobs older than gracePeriod.
	cleanedIdx, err := f.store.pruneSupersededIdxBlobs(ctx, gracePeriod, dryRun)
	if err != nil {
		return nil, err
	}
	res.CleanedIndexBlobs = cleanedIdx

	cutoff := time.Now().UTC().Add(-gracePeriod)

	// 3. Clean orphan cold metadata in meta_remote/ext.
	cleanedExt, err := f.gcBucketedMetaObjects(ctx, extDir, activeExtIDs, cutoff, dryRun)
	if err != nil {
		return nil, err
	}
	res.CleanedOrphanExtMeta = cleanedExt

	if skipChunks {
		return res, nil
	}

	// 4. Clean orphan chunk directories in chunk_remote/<xx>/<file_id>.
	topBuckets, err := f.chunkFs.List(ctx, "")
	if err != nil && !errors.Is(err, fs.ErrorDirNotFound) {
		return nil, err
	}
	bucketDirs := make([]fs.Directory, 0, len(topBuckets))
	for _, be := range topBuckets {
		bd, ok := be.(fs.Directory)
		if !ok {
			continue
		}
		_, bName := splitParent(bd.Remote())
		if len(bName) != 2 || !isValidBase36(bName) {
			continue
		}
		bucketDirs = append(bucketDirs, bd)
	}
	if len(bucketDirs) == 0 {
		return res, nil
	}

	workers := min(gcWorkers(ctx), len(bucketDirs))
	jobs := make(chan fs.Directory)
	var cleanedChunks atomic.Int64
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for bd := range jobs {
				if ctx.Err() != nil {
					return
				}
				fileDirs, err := f.chunkFs.List(ctx, bd.Remote())
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					fs.Debugf(f, "GC skipping chunk bucket %q due to list error: %v", bd.Remote(), err)
					continue
				}
				for _, fe := range fileDirs {
					if ctx.Err() != nil {
						return
					}
					fd, ok := fe.(fs.Directory)
					if !ok {
						continue
					}
					_, fid := splitParent(fd.Remote())
					if len(fid) != fileIDLen || !isValidBase36(fid) {
						continue
					}
					if _, alive := activeChunkIDs[fid]; alive {
						continue
					}
					newestMT, mtErr := f.newestChunkModTime(ctx, fd.Remote())
					if mtErr != nil {
						if ctx.Err() != nil {
							return
						}
						fs.Debugf(f, "GC skipping orphan candidate %q due to list error: %v", fid, mtErr)
						continue
					}
					if newestMT.IsZero() {
						// Empty chunk directory (possibly just created by an in-flight upload).
						if gracePeriod > 0 {
							dirMT := fd.ModTime(ctx)
							if dirMT.IsZero() || dirMT.After(cutoff) {
								continue
							}
						}
					} else if newestMT.After(cutoff) {
						continue
					}
					cleanedChunks.Add(1)
					if !dryRun {
						f.cleanupChunksBestEffort(ctx, fid)
					}
				}
			}
		}()
	}
	for _, bd := range bucketDirs {
		if ctx.Err() != nil {
			break
		}
		select {
		case jobs <- bd:
		case <-ctx.Done():
		}
	}
	close(jobs)
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	res.CleanedOrphanChunks = int(cleanedChunks.Load())

	return res, nil
}

func (f *Fs) gcBucketedMetaObjects(ctx context.Context, rootDir string, activeIDs map[string]struct{}, cutoff time.Time, dryRun bool) (int, error) {
	buckets, err := f.metaFs.List(ctx, rootDir)
	if err != nil {
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		if !errors.Is(err, fs.ErrorDirNotFound) {
			fs.Debugf(f, "GC skipping metadata dir %q due to list error: %v", rootDir, err)
		}
		return 0, nil
	}
	bucketDirs := make([]fs.Directory, 0, len(buckets))
	for _, be := range buckets {
		if bd, ok := be.(fs.Directory); ok {
			bucketDirs = append(bucketDirs, bd)
		}
	}
	if len(bucketDirs) == 0 {
		return 0, nil
	}

	workers := min(gcWorkers(ctx), len(bucketDirs))
	jobs := make(chan fs.Directory)
	var cleaned atomic.Int64
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for bd := range jobs {
				if ctx.Err() != nil {
					return
				}
				objs, err := f.metaFs.List(ctx, bd.Remote())
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					if !errors.Is(err, fs.ErrorDirNotFound) {
						fs.Debugf(f, "GC skipping metadata bucket %q due to list error: %v", bd.Remote(), err)
					}
					continue
				}
				for _, oe := range objs {
					if ctx.Err() != nil {
						return
					}
					obj, ok := oe.(fs.Object)
					if !ok {
						continue
					}
					_, id := splitParent(obj.Remote())
					if len(id) != fileIDLen || !isValidBase36(id) {
						continue
					}
					if _, alive := activeIDs[id]; alive {
						continue
					}
					if obj.ModTime(ctx).After(cutoff) {
						continue
					}
					if dryRun {
						cleaned.Add(1)
						continue
					}
					if err := obj.Remove(ctx); err != nil {
						if !errors.Is(err, fs.ErrorObjectNotFound) {
							fs.Debugf(f, "GC failed to remove orphan metadata %q: %v", obj.Remote(), err)
						}
						continue
					}
					cleaned.Add(1)
				}
			}
		}()
	}
	for _, bd := range bucketDirs {
		if ctx.Err() != nil {
			break
		}
		select {
		case jobs <- bd:
		case <-ctx.Done():
		}
	}
	close(jobs)
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return int(cleaned.Load()), err
	}
	return int(cleaned.Load()), nil
}

func (f *Fs) newestChunkModTime(ctx context.Context, fileDir string) (time.Time, error) {
	var newest time.Time
	buckets, err := f.chunkFs.List(ctx, fileDir)
	if err != nil {
		if errors.Is(err, fs.ErrorDirNotFound) {
			return newest, nil
		}
		return time.Time{}, err
	}
	for _, be := range buckets {
		switch x := be.(type) {
		case fs.Object:
			if mt := x.ModTime(ctx); mt.After(newest) {
				newest = mt
			}
		case fs.Directory:
			chunks, err := f.chunkFs.List(ctx, x.Remote())
			if err != nil {
				if errors.Is(err, fs.ErrorDirNotFound) {
					continue
				}
				return time.Time{}, err
			}
			for _, ce := range chunks {
				if obj, ok := ce.(fs.Object); ok {
					if mt := obj.ModTime(ctx); mt.After(newest) {
						newest = mt
					}
				}
			}
		}
	}
	return newest, nil
}
