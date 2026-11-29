package chunkstore

import (
	"bytes"
	"container/heap"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/object"
)

// sstMaxShardSize caps each L2 range-compacted SSTable shard so Bloom filters
// and block indexes remain small even on 10M+ file repositories.
// Declared as var so unit tests can exercise multi-shard compaction cheaply.
var sstMaxShardSize uint64 = 32 * 1024 * 1024

// CompactResult summarizes a compaction run.
type CompactResult struct {
	EpochBefore    uint64 `json:"epoch_before"`
	EpochAfter     uint64 `json:"epoch_after"`
	SingleCompacts int    `json:"single_compacts"`
	RangeCompacts  int    `json:"range_compacts"`
	ActiveBefore   int    `json:"active_before"`
	ActiveAfter    int    `json:"active_after"`
}

func (s *indexStore) triggerAsyncCompact() {
	s.compactWG.Add(1)
	go func() {
		defer s.compactWG.Done()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		if _, err := s.runCompaction(ctx, false); err != nil {
			fs.Debugf(s.metaFs, "Background chunkstore compaction finished with error: %v", err)
		}
	}()
}

// runCompaction advances the epoch when needed and performs streaming L1 single-epoch
// and sharded L2 range compactions.
func (s *indexStore) runCompaction(ctx context.Context, force bool) (*CompactResult, error) {
	s.compactMu.Lock()
	defer s.compactMu.Unlock()

	if err := s.refreshIdx(ctx, true); err != nil {
		return nil, err
	}

	s.mu.RLock()
	res := &CompactResult{
		EpochBefore:  s.currentEpoch,
		ActiveBefore: len(s.activeSet),
	}
	allCopy := make(map[string]idxObjInfo, len(s.allIdx))
	maps.Copy(allCopy, s.allIdx)
	activeCopy := slices.Clone(s.activeSet)
	curEp := s.currentEpoch
	markerTimes := make(map[uint64]time.Time, len(s.markerTimes))
	maps.Copy(markerTimes, s.markerTimes)
	s.mu.RUnlock()

	// Check if current epoch should advance.
	var curCount int
	var curSize int64
	for _, it := range allCopy {
		if it.kind == idxKindDelta && it.epoch == curEp {
			curCount++
			curSize += it.size
		}
	}
	advanceNeeded := false
	if force && curCount > 0 {
		advanceNeeded = true
	} else if curCount >= s.opt.EpochAdvanceCount || curSize >= int64(s.opt.EpochAdvanceSize) {
		mt, ok := markerTimes[curEp]
		if !ok || (!mt.IsZero() && time.Since(mt) >= epochMinDuration) {
			advanceNeeded = true
		}
	}

	if advanceNeeded {
		nextEp := curEp + 1
		if err := s.writeEpochMarker(ctx, nextEp); err != nil {
			return nil, err
		}
		if force {
			if err := s.writeEpochMarker(ctx, nextEp+1); err != nil {
				return nil, err
			}
		}
		if err := s.refreshIdx(ctx, true); err != nil {
			return nil, err
		}
		s.mu.RLock()
		allCopy = make(map[string]idxObjInfo, len(s.allIdx))
		maps.Copy(allCopy, s.allIdx)
		activeCopy = slices.Clone(s.activeSet)
		curEp = s.currentEpoch
		markerTimes = make(map[uint64]time.Time, len(s.markerTimes))
		maps.Copy(markerTimes, s.markerTimes)
		s.mu.RUnlock()
	}

	// Find highest epoch already covered by an active 0..T range SSTable group.
	var hasZeroRange bool
	var maxCoveredRangeTo uint64
	for _, it := range activeCopy {
		if it.kind == idxKindRange && it.epoch == 0 && it.epochTo >= maxCoveredRangeTo {
			hasZeroRange = true
			maxCoveredRangeTo = it.epochTo
		}
	}

	// Determine highest settled epoch. Epochs already covered by xr~0~T remain settled
	// even after their historical e~ markers have been pruned.
	var hasSettled bool
	var maxSettled uint64
	var startEp uint64
	if hasZeroRange {
		hasSettled = true
		maxSettled = maxCoveredRangeTo
		startEp = maxCoveredRangeTo + 1
	}
	if curEp >= 2 {
		settleLimit := curEp - 2
		if force {
			if settleLimit >= startEp {
				hasSettled = true
				maxSettled = settleLimit
			}
		} else {
			for ep := startEp; ep <= settleLimit; ep++ {
				nextMt, ok := markerTimes[ep+1]
				if !ok || nextMt.IsZero() || (s.opt.EpochSettleTime > 0 && time.Since(nextMt) < time.Duration(s.opt.EpochSettleTime)) {
					break
				}
				hasSettled = true
				maxSettled = ep
			}
		}
	}

	if hasSettled {
		type epochRange struct{ from, to uint64 }
		var coveredRanges []epochRange
		hasSingle := make(map[uint64]bool)
		deltasByEp := make(map[uint64][]idxObjInfo)
		for _, it := range activeCopy {
			switch it.kind {
			case idxKindRange:
				coveredRanges = append(coveredRanges, epochRange{from: it.epoch, to: it.epochTo})
			case idxKindSingle:
				hasSingle[it.epoch] = true
			case idxKindDelta:
				deltasByEp[it.epoch] = append(deltasByEp[it.epoch], it)
			}
		}
		isCoveredByRange := func(ep uint64) bool {
			for _, r := range coveredRanges {
				if ep >= r.from && ep <= r.to {
					return true
				}
			}
			return false
		}

		// L1: Single-epoch streaming compaction for settled epochs with deltas and no xs~/xr~.
		deltaEpochs := make([]uint64, 0, len(deltasByEp))
		for ep := range deltasByEp {
			if ep <= maxSettled && !hasSingle[ep] && !isCoveredByRange(ep) {
				deltaEpochs = append(deltaEpochs, ep)
			}
		}
		slices.Sort(deltaEpochs)

		for _, ep := range deltaEpochs {
			shards, err := s.streamCompactToShards(ctx, deltasByEp[ep], false, 0)
			if err != nil {
				return nil, err
			}
			if len(shards) == 0 {
				continue
			}
			rs, err := newRandBase36(randSuffixLen)
			if err != nil {
				cleanupTempShards(shards)
				return nil, err
			}
			ts := s.nextWriteTimestampMs()
			name := formatSingleCompactName(ep, ts, rs)
			err = s.putIdxFileFromPath(ctx, name, shards[0].path, shards[0].size, time.UnixMilli(ts).UTC())
			cleanupTempShards(shards)
			if err != nil {
				return nil, err
			}
			res.SingleCompacts++
		}

		if res.SingleCompacts > 0 {
			if err := s.refreshIdx(ctx, true); err != nil {
				return nil, err
			}
		}

		// L2: Streaming sharded range compaction across [0..maxSettled].
		s.mu.RLock()
		activeNow := slices.Clone(s.activeSet)
		s.mu.RUnlock()

		var settledInputs []idxObjInfo
		var settledSinglesOrRanges int
		var settledLateDeltas int
		var activeRangeGroupID string
		var activeRangeTo uint64
		var allInputsInSingleZeroRange = true

		for _, it := range activeNow {
			if it.epochTo <= maxSettled {
				settledInputs = append(settledInputs, it)
				switch it.kind {
				case idxKindSingle:
					settledSinglesOrRanges++
					allInputsInSingleZeroRange = false
				case idxKindRange:
					settledSinglesOrRanges++
					if it.epoch != 0 {
						allInputsInSingleZeroRange = false
					} else if activeRangeGroupID == "" {
						activeRangeGroupID = it.groupID
						activeRangeTo = it.epochTo
					} else if it.groupID != activeRangeGroupID {
						allInputsInSingleZeroRange = false
					}
				case idxKindDelta:
					settledLateDeltas++
					allInputsInSingleZeroRange = false
				}
			}
		}

		needRangeCompact := settledSinglesOrRanges >= rangeCompactThreshold ||
			settledLateDeltas > 0 ||
			(force && len(settledInputs) > 0 && (!allInputsInSingleZeroRange || activeRangeTo < maxSettled))

		if needRangeCompact && len(settledInputs) > 0 {
			shards, err := s.streamCompactToShards(ctx, settledInputs, true, sstMaxShardSize)
			if err != nil {
				return nil, err
			}
			if len(shards) > 0 {
				groupRand, err := newRandBase36(randSuffixLen)
				if err != nil {
					cleanupTempShards(shards)
					return nil, err
				}
				ts := s.nextWriteTimestampMs()
				mt := time.UnixMilli(ts).UTC()
				var uploadErr error
				for idx, sh := range shards {
					name := formatRangeShardName(0, maxSettled, ts, groupRand, idx, len(shards))
					if uerr := s.putIdxFileFromPath(ctx, name, sh.path, sh.size, mt); uerr != nil {
						uploadErr = uerr
						break
					}
				}
				cleanupTempShards(shards)
				if uploadErr != nil {
					return nil, uploadErr
				}
				res.RangeCompacts++
			}
		}
	}

	if err := s.refreshIdx(ctx, true); err != nil {
		return nil, err
	}

	// Prune clearly superseded old index blobs past compactionGracePeriod.
	if !force {
		_, _ = s.pruneSupersededIdxBlobs(ctx, compactionGracePeriod, false)
	}

	s.mu.RLock()
	res.EpochAfter = s.currentEpoch
	res.ActiveAfter = len(s.activeSet)
	s.mu.RUnlock()
	return res, nil
}

func (s *indexStore) writeEpochMarker(ctx context.Context, epoch uint64) error {
	rs, err := newRandBase36(randSuffixLen)
	if err != nil {
		return err
	}
	s.ensureMetaDir(ctx, idxDir)
	ts := s.nextWriteTimestampMs()
	name := formatMarkerName(epoch, ts, rs)
	info := object.NewStaticObjectInfo(idxDir+"/"+name, time.Now().UTC(), 0, true, nil, nil)
	_, err = s.metaFs.Put(ctx, bytes.NewReader(nil), info)
	return err
}

func (s *indexStore) putIdxFileFromPath(ctx context.Context, name, filePath string, size int64, modTime time.Time) error {
	s.ensureMetaDir(ctx, idxDir)
	f, err := os.Open(filePath)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()

	info := object.NewStaticObjectInfo(idxDir+"/"+name, modTime, size, true, nil, nil)
	obj, err := s.metaFs.Put(ctx, f, info)
	if err != nil {
		return err
	}
	if size <= sstSmallFileThreshold {
		if data, rerr := os.ReadFile(filePath); rerr == nil {
			if h, perr := parseSSTFull(name, obj, data); perr == nil {
				s.sstMetaCache.Add(name, h)
			}
			s.diskCache.put(name+".full", data)
		}
	}
	return nil
}

// ------------------------------------------------------------
// Streaming k-way merge and sharded SSTable emission
// ------------------------------------------------------------

type tempShard struct {
	path string
	size int64
}

func cleanupTempShards(shards []tempShard) {
	for _, sh := range shards {
		_ = os.Remove(sh.path)
	}
}

type mergeHeapItem struct {
	iter *sstBlockIterator
}

type mergeHeap []mergeHeapItem

func (h mergeHeap) Len() int { return len(h) }
func (h mergeHeap) Less(i, j int) bool {
	cmp := bytes.Compare(h[i].iter.curKey, h[j].iter.curKey)
	if cmp != 0 {
		return cmp < 0
	}
	return recordBeats(h[i].iter.cur, h[j].iter.cur)
}
func (h mergeHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *mergeHeap) Push(x any)   { *h = append(*h, x.(mergeHeapItem)) }
func (h *mergeHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

// streamCompactToShards streams records from list through a bounded-memory k-way merge heap
// and writes sorted, deduplicated SSTable shards to temporary files.
// maxShardBytes == 0 writes a single unsharded SSTable.
func (s *indexStore) streamCompactToShards(ctx context.Context, list []idxObjInfo, dropOldTombstones bool, maxShardBytes uint64) ([]tempShard, error) {
	mh := make(mergeHeap, 0, len(list))
	for _, info := range list {
		h, err := s.openSSTable(ctx, info)
		if err != nil {
			return nil, err
		}
		it := s.newSSTBlockIterator(ctx, h)
		if it.next() {
			mh = append(mh, mergeHeapItem{iter: it})
		} else if it.err != nil {
			return nil, it.err
		}
	}
	if len(mh) == 0 {
		return nil, nil
	}
	heap.Init(&mh)

	cutoffMs := time.Now().UTC().Add(-tombstoneRetention).UnixMilli()

	var shards []tempShard
	var curFile *os.File
	var curWriter *sstStreamWriter

	openNewShard := func() error {
		tf, err := os.CreateTemp("", "rclone-cs-sst-*")
		if err != nil {
			return fmt.Errorf("failed to create compaction temp file: %w", err)
		}
		sw, err := newSSTStreamWriter(tf)
		if err != nil {
			_ = tf.Close()
			_ = os.Remove(tf.Name())
			return err
		}
		curFile = tf
		curWriter = sw
		return nil
	}

	finishCurrentShard := func() error {
		if curWriter == nil {
			return nil
		}
		sz, err := curWriter.finish()
		closeErr := curFile.Close()
		path := curFile.Name()
		curWriter = nil
		curFile = nil
		if err != nil {
			_ = os.Remove(path)
			return err
		}
		if closeErr != nil {
			_ = os.Remove(path)
			return closeErr
		}
		shards = append(shards, tempShard{path: path, size: int64(sz)})
		return nil
	}

	cleanupAll := func() {
		if curFile != nil {
			name := curFile.Name()
			_ = curFile.Close()
			_ = os.Remove(name)
		}
		cleanupTempShards(shards)
	}

	for mh.Len() > 0 {
		top := heap.Pop(&mh).(mergeHeapItem)
		winnerKey := append([]byte(nil), top.iter.curKey...)
		winner := top.iter.cur

		if top.iter.next() {
			heap.Push(&mh, top)
		} else if top.iter.err != nil {
			cleanupAll()
			return nil, top.iter.err
		}

		// Drain any duplicate copies of winnerKey from remaining iterators.
		for mh.Len() > 0 && bytes.Equal(mh[0].iter.curKey, winnerKey) {
			dup := heap.Pop(&mh).(mergeHeapItem)
			if recordBeats(dup.iter.cur, winner) {
				winner = dup.iter.cur
			}
			if dup.iter.next() {
				heap.Push(&mh, dup)
			} else if dup.iter.err != nil {
				cleanupAll()
				return nil, dup.iter.err
			}
		}

		if dropOldTombstones && winner.kind == kindTombstone && winner.writeTsMs < cutoffMs {
			continue
		}

		if curWriter == nil {
			if err := openNewShard(); err != nil {
				cleanupAll()
				return nil, err
			}
		}
		if err := curWriter.add(winner); err != nil {
			cleanupAll()
			return nil, err
		}
		if maxShardBytes > 0 && curWriter.approxSize() >= maxShardBytes {
			if err := finishCurrentShard(); err != nil {
				cleanupAll()
				return nil, err
			}
		}
	}

	if err := finishCurrentShard(); err != nil {
		cleanupAll()
		return nil, err
	}
	return shards, nil
}

// pruneSupersededIdxBlobs deletes index blobs that are not in activeSet and whose covering
// replacement has existed for at least gracePeriod without deleting late-arriving deltas
// or markers still needed to settle subsequent epochs.
func (s *indexStore) pruneSupersededIdxBlobs(ctx context.Context, gracePeriod time.Duration, dryRun bool) (int, error) {
	if err := s.refreshIdx(ctx, true); err != nil {
		return 0, err
	}
	s.mu.RLock()
	all := make(map[string]idxObjInfo, len(s.allIdx))
	maps.Copy(all, s.allIdx)
	active := slices.Clone(s.activeSet)
	curEp := s.currentEpoch
	s.mu.RUnlock()

	activeNames := make(map[string]struct{}, len(active))
	var maxCoveredRangeTo uint64
	var hasZeroRange bool
	var zeroRangeModTime time.Time
	singleModTime := make(map[uint64]time.Time)

	for _, it := range active {
		activeNames[it.name] = struct{}{}
		et := it.effectiveTime()
		if it.kind == idxKindRange && it.epoch == 0 && it.epochTo >= maxCoveredRangeTo {
			hasZeroRange = true
			maxCoveredRangeTo = it.epochTo
			if et.After(zeroRangeModTime) {
				zeroRangeModTime = et
			}
		}
		if it.kind == idxKindSingle {
			if prev, ok := singleModTime[it.epoch]; !ok || (!et.IsZero() && et.Before(prev)) {
				singleModTime[it.epoch] = et
			}
		}
	}

	now := time.Now().UTC()
	pastGrace := func(ref time.Time) bool {
		if ref.IsZero() {
			return false
		}
		return gracePeriod == 0 || now.Sub(ref) >= gracePeriod
	}
	var toDelete []idxObjInfo
	for name, it := range all {
		if _, isActive := activeNames[name]; isActive {
			continue
		}
		if it.obj == nil {
			continue
		}
		itTime := it.effectiveTime()
		canDelete := false
		switch it.kind {
		case idxKindMarker:
			// Keep e~(maxCoveredRangeTo+1) and markers for currentEpoch / currentEpoch-1
			// so settling of subsequent epochs never stalls.
			if hasZeroRange && pastGrace(zeroRangeModTime) &&
				it.epoch <= maxCoveredRangeTo &&
				it.epoch+2 <= curEp {
				canDelete = true
			}
		case idxKindDelta:
			if hasZeroRange && pastGrace(zeroRangeModTime) && !itTime.IsZero() &&
				it.epoch <= maxCoveredRangeTo &&
				!itTime.After(zeroRangeModTime) {
				canDelete = true
			} else if smt, ok := singleModTime[it.epoch]; ok && pastGrace(smt) && !itTime.IsZero() &&
				!itTime.After(smt) {
				canDelete = true
			}
		case idxKindSingle:
			if hasZeroRange && pastGrace(zeroRangeModTime) &&
				it.epoch <= maxCoveredRangeTo {
				canDelete = true
			}
		case idxKindRange:
			if hasZeroRange && pastGrace(zeroRangeModTime) &&
				it.epochTo <= maxCoveredRangeTo {
				canDelete = true
			} else if pastGrace(itTime) {
				// Incomplete/abandoned multi-shard range group past gracePeriod.
				canDelete = true
			}
		}
		if !canDelete {
			continue
		}
		toDelete = append(toDelete, it)
	}
	if dryRun || len(toDelete) == 0 {
		return len(toDelete), nil
	}

	workers := min(gcWorkers(ctx), len(toDelete))
	jobs := make(chan idxObjInfo)
	var cleaned atomic.Int64
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for it := range jobs {
				if ctx.Err() != nil {
					return
				}
				if err := it.obj.Remove(ctx); err != nil {
					if !errors.Is(err, fs.ErrorObjectNotFound) {
						fs.Debugf(s.metaFs, "Failed to prune superseded index blob %q: %v", it.name, err)
					}
					continue
				}
				cleaned.Add(1)
			}
		}()
	}
	for _, it := range toDelete {
		if ctx.Err() != nil {
			break
		}
		select {
		case jobs <- it:
		case <-ctx.Done():
		}
	}
	close(jobs)
	wg.Wait()

	n := int(cleaned.Load())
	if ctx.Err() != nil {
		return n, ctx.Err()
	}
	if n > 0 {
		_ = s.refreshIdx(ctx, true)
	}
	return n, nil
}
