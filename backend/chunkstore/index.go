package chunkstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"weak"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/object"
)

func extBucketDir(metaID string) string {
	return extDir + "/" + metaID[:2]
}

func extObjectPath(metaID string) string {
	return extDir + "/" + metaID[:2] + "/" + metaID
}

// ------------------------------------------------------------
// Local immutable disk cache
// ------------------------------------------------------------

type diskCache struct {
	dir     string
	maxSize int64
	mu      sync.Mutex
	curSize int64
}

func newDiskCache(metaFs fs.Fs, configuredDir string, maxSize int64) *diskCache {
	if maxSize <= 0 || strings.EqualFold(strings.TrimSpace(configuredDir), "off") {
		return nil
	}
	dir := strings.TrimSpace(configuredDir)
	if dir == "" {
		base, err := os.UserCacheDir()
		if err != nil || base == "" {
			base = os.TempDir()
		}
		sum := sha256.Sum256([]byte(metaFs.Name() + ":" + metaFs.Root()))
		dir = filepath.Join(base, "rclone", "chunkstore", hex.EncodeToString(sum[:12]))
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		fs.Debugf(metaFs, "Failed to initialize chunkstore disk cache %q (falling back to memory only): %v", dir, err)
		return nil
	}
	dc := &diskCache{
		dir:     dir,
		maxSize: maxSize,
	}
	dc.scanInitialSize()
	return dc
}

func (c *diskCache) scanInitialSize() {
	entries, err := os.ReadDir(c.dir)
	if err != nil {
		return
	}
	var total int64
	for _, e := range entries {
		if info, err := e.Info(); err == nil && !info.IsDir() {
			total += info.Size()
		}
	}
	c.curSize = total
}

func (c *diskCache) filePath(key string) string {
	// Keys are strictly ASCII safe (idx object names + block offsets) or hashed.
	safe := strings.NewReplacer("/", "_", "\\", "_", ":", "_").Replace(key)
	return filepath.Join(c.dir, safe)
}

func (c *diskCache) get(key string) ([]byte, bool) {
	if c == nil {
		return nil, false
	}
	data, err := os.ReadFile(c.filePath(key))
	if err != nil {
		return nil, false
	}
	return data, true
}

func (c *diskCache) put(key string, data []byte) {
	if c == nil || int64(len(data)) > c.maxSize {
		return
	}
	dst := c.filePath(key)
	var oldSize int64
	if st, err := os.Stat(dst); err == nil && !st.IsDir() {
		oldSize = st.Size()
	}
	tmp := dst + ".tmp." + strconv.FormatInt(time.Now().UnixNano(), 36)
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		_ = os.Remove(tmp)
		return
	}
	if err := os.Rename(tmp, dst); err != nil {
		_ = os.Remove(tmp)
		return
	}

	c.mu.Lock()
	c.curSize = max(c.curSize-oldSize+int64(len(data)), 0)
	needPrune := c.curSize > c.maxSize
	c.mu.Unlock()
	if needPrune {
		c.prune()
	}
}

func (c *diskCache) prune() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.curSize <= c.maxSize {
		return
	}
	type item struct {
		name    string
		size    int64
		modTime time.Time
	}
	entries, err := os.ReadDir(c.dir)
	if err != nil {
		return
	}
	items := make([]item, 0, len(entries))
	var total int64
	for _, e := range entries {
		info, err := e.Info()
		if err != nil || info.IsDir() || strings.Contains(e.Name(), ".tmp.") {
			continue
		}
		items = append(items, item{name: e.Name(), size: info.Size(), modTime: info.ModTime()})
		total += info.Size()
	}
	sort.Slice(items, func(i, j int) bool {
		return items[i].modTime.Before(items[j].modTime)
	})
	target := (c.maxSize * 8) / 10
	for _, it := range items {
		if total <= target {
			break
		}
		if err := os.Remove(filepath.Join(c.dir, it.name)); err == nil {
			total -= it.size
		}
	}
	c.curSize = max(total, 0)
}

// ------------------------------------------------------------
// Epoch index parsing and active SSTable set computation
// ------------------------------------------------------------

type idxObjKind uint8

const (
	idxKindMarker idxObjKind = iota + 1 // e~<epoch:08x>~<ts_ms_b36:9>~<rand6>
	idxKindDelta                        // n~<epoch:08x>~<ts_ms_b36:9>~<rand6>
	idxKindSingle                       // xs~<epoch:08x>~<ts_ms_b36:9>~<rand6>
	idxKindRange                        // xr~<from:08x>~<to:08x>~<ts_ms_b36:9>~<groupRand6>[~<shardIdx:04x>~<shardTotal:04x>]
)

type idxObjInfo struct {
	kind       idxObjKind
	name       string
	epoch      uint64 // marker, delta, single, or range 'from'
	epochTo    uint64 // range 'to' (inclusive); equals epoch for non-range
	tsMs       int64  // creation/commit timestamp parsed from filename
	groupID    string // range shard group identifier (shared across shards of one L2 run)
	shardIdx   int    // 0-based shard index for sharded xr~
	shardTotal int    // total shards in group (>= 1 for xr~)
	obj        fs.Object
	size       int64
	localData  []byte // optional in-memory bytes for freshly committed local deltas
}

func (i idxObjInfo) effectiveTime() time.Time {
	if i.tsMs > 0 {
		return time.UnixMilli(i.tsMs).UTC()
	}
	return time.Time{}
}

func parseIdxObjectName(name string, obj fs.Object) (idxObjInfo, bool) {
	var info idxObjInfo
	switch {
	case strings.HasPrefix(name, "e~"):
		parts := strings.Split(name, "~")
		if len(parts) != 4 || len(parts[1]) != 8 || len(parts[2]) != eventTimestampWidth || parts[3] == "" {
			return idxObjInfo{}, false
		}
		ep, err := strconv.ParseUint(parts[1], 16, 64)
		if err != nil {
			return idxObjInfo{}, false
		}
		ts, err := strconv.ParseInt(parts[2], 36, 64)
		if err != nil {
			return idxObjInfo{}, false
		}
		info = idxObjInfo{kind: idxKindMarker, name: name, epoch: ep, epochTo: ep, tsMs: ts}

	case strings.HasPrefix(name, "n~"):
		parts := strings.Split(name, "~")
		if len(parts) != 4 || len(parts[1]) != 8 || len(parts[2]) != eventTimestampWidth || parts[3] == "" {
			return idxObjInfo{}, false
		}
		ep, err := strconv.ParseUint(parts[1], 16, 64)
		if err != nil {
			return idxObjInfo{}, false
		}
		ts, err := strconv.ParseInt(parts[2], 36, 64)
		if err != nil {
			return idxObjInfo{}, false
		}
		info = idxObjInfo{kind: idxKindDelta, name: name, epoch: ep, epochTo: ep, tsMs: ts}

	case strings.HasPrefix(name, "xs~"):
		parts := strings.Split(name, "~")
		if len(parts) != 4 || len(parts[1]) != 8 || len(parts[2]) != eventTimestampWidth || parts[3] == "" {
			return idxObjInfo{}, false
		}
		ep, err := strconv.ParseUint(parts[1], 16, 64)
		if err != nil {
			return idxObjInfo{}, false
		}
		ts, err := strconv.ParseInt(parts[2], 36, 64)
		if err != nil {
			return idxObjInfo{}, false
		}
		info = idxObjInfo{kind: idxKindSingle, name: name, epoch: ep, epochTo: ep, tsMs: ts}

	case strings.HasPrefix(name, "xr~"):
		parts := strings.Split(name, "~")
		if len(parts) != 5 && len(parts) != 7 {
			return idxObjInfo{}, false
		}
		if len(parts[1]) != 8 || len(parts[2]) != 8 || len(parts[3]) != eventTimestampWidth || parts[4] == "" {
			return idxObjInfo{}, false
		}
		from, err := strconv.ParseUint(parts[1], 16, 64)
		if err != nil {
			return idxObjInfo{}, false
		}
		to, err := strconv.ParseUint(parts[2], 16, 64)
		if err != nil || to < from {
			return idxObjInfo{}, false
		}
		ts, err := strconv.ParseInt(parts[3], 36, 64)
		if err != nil {
			return idxObjInfo{}, false
		}
		shardIdx, shardTotal := 0, 1
		if len(parts) == 7 {
			si, err1 := strconv.ParseUint(parts[5], 16, 32)
			st, err2 := strconv.ParseUint(parts[6], 16, 32)
			if err1 != nil || err2 != nil || st == 0 || si >= st {
				return idxObjInfo{}, false
			}
			shardIdx = int(si)
			shardTotal = int(st)
		}
		info = idxObjInfo{
			kind:       idxKindRange,
			name:       name,
			epoch:      from,
			epochTo:    to,
			tsMs:       ts,
			groupID:    fmt.Sprintf("%08x~%08x~%s~%s", from, to, parts[3], parts[4]),
			shardIdx:   shardIdx,
			shardTotal: shardTotal,
		}

	default:
		return idxObjInfo{}, false
	}

	if obj != nil {
		info.obj = obj
		info.size = obj.Size()
	}
	return info, true
}

func formatMarkerName(epoch uint64, tsMs int64, randSuffix string) string {
	return fmt.Sprintf("e~%08x~%s~%s", epoch, formatBase36Fixed(uint64(max(tsMs, 0)), eventTimestampWidth), randSuffix)
}

func formatDeltaName(epoch uint64, tsMs int64, randSuffix string) string {
	return fmt.Sprintf("n~%08x~%s~%s", epoch, formatBase36Fixed(uint64(max(tsMs, 0)), eventTimestampWidth), randSuffix)
}

func formatSingleCompactName(epoch uint64, tsMs int64, randSuffix string) string {
	return fmt.Sprintf("xs~%08x~%s~%s", epoch, formatBase36Fixed(uint64(max(tsMs, 0)), eventTimestampWidth), randSuffix)
}

func formatRangeCompactName(from, to uint64, tsMs int64, randSuffix string) string {
	return fmt.Sprintf("xr~%08x~%08x~%s~%s", from, to, formatBase36Fixed(uint64(max(tsMs, 0)), eventTimestampWidth), randSuffix)
}

func formatRangeShardName(from, to uint64, tsMs int64, groupRand string, shardIdx, shardTotal int) string {
	if shardTotal <= 1 {
		return formatRangeCompactName(from, to, tsMs, groupRand)
	}
	return fmt.Sprintf("xr~%08x~%08x~%s~%s~%04x~%04x", from, to, formatBase36Fixed(uint64(max(tsMs, 0)), eventTimestampWidth), groupRand, shardIdx, shardTotal)
}

type rangeGroup struct {
	groupID    string
	epoch      uint64
	epochTo    uint64
	shardTotal int
	shards     []idxObjInfo
	latestMT   time.Time
}

// computeActiveSet computes the deterministic covering SSTable set from all idx objects.
// Complete multi-shard xr~ groups are activated atomically, duplicate xs~ for an uncovered
// epoch are merged together, and late-arriving n~ deltas written after a covering compaction
// are never hidden.
func computeActiveSet(all map[string]idxObjInfo) (currentEpoch uint64, active []idxObjInfo, markerTimes map[uint64]time.Time) {
	markerTimes = make(map[uint64]time.Time)
	rangeGroupsMap := make(map[string]*rangeGroup)
	singlesByEpoch := make(map[uint64][]idxObjInfo)
	deltasByEpoch := make(map[uint64][]idxObjInfo)

	for _, info := range all {
		if info.epochTo > currentEpoch {
			currentEpoch = info.epochTo
		}
		switch info.kind {
		case idxKindMarker:
			et := info.effectiveTime()
			if !et.IsZero() {
				if prev, ok := markerTimes[info.epoch]; !ok || et.After(prev) {
					markerTimes[info.epoch] = et
				}
			}
		case idxKindRange:
			g, ok := rangeGroupsMap[info.groupID]
			if !ok {
				g = &rangeGroup{
					groupID:    info.groupID,
					epoch:      info.epoch,
					epochTo:    info.epochTo,
					shardTotal: info.shardTotal,
				}
				rangeGroupsMap[info.groupID] = g
			}
			g.shards = append(g.shards, info)
			if et := info.effectiveTime(); !et.IsZero() && et.After(g.latestMT) {
				g.latestMT = et
			}
		case idxKindSingle:
			singlesByEpoch[info.epoch] = append(singlesByEpoch[info.epoch], info)
		case idxKindDelta:
			deltasByEpoch[info.epoch] = append(deltasByEpoch[info.epoch], info)
		}
	}

	// Keep only complete range groups (all shardTotal shards present).
	var completeGroups []*rangeGroup
	for _, g := range rangeGroupsMap {
		if len(g.shards) != g.shardTotal {
			continue
		}
		seenIdx := make(map[int]struct{}, len(g.shards))
		for _, sh := range g.shards {
			seenIdx[sh.shardIdx] = struct{}{}
		}
		if len(seenIdx) != g.shardTotal {
			continue
		}
		completeGroups = append(completeGroups, g)
	}

	// Prefer earliest start, widest end, and newest creation time on ties.
	sort.Slice(completeGroups, func(i, j int) bool {
		if completeGroups[i].epoch != completeGroups[j].epoch {
			return completeGroups[i].epoch < completeGroups[j].epoch
		}
		if completeGroups[i].epochTo != completeGroups[j].epochTo {
			return completeGroups[i].epochTo > completeGroups[j].epochTo
		}
		if !completeGroups[i].latestMT.Equal(completeGroups[j].latestMT) {
			return completeGroups[i].latestMT.After(completeGroups[j].latestMT)
		}
		return completeGroups[i].groupID < completeGroups[j].groupID
	})

	var chosenGroups []*rangeGroup
	coveringRangeTime := func(ep uint64) (time.Time, bool) {
		for _, g := range chosenGroups {
			if ep >= g.epoch && ep <= g.epochTo {
				return g.latestMT, true
			}
		}
		return time.Time{}, false
	}
	for _, g := range completeGroups {
		_, startCov := coveringRangeTime(g.epoch)
		_, endCov := coveringRangeTime(g.epochTo)
		if startCov && endCov {
			continue
		}
		chosenGroups = append(chosenGroups, g)
	}

	for _, g := range chosenGroups {
		active = append(active, g.shards...)
	}

	// Inspect only epochs that actually have singles or deltas present.
	epochSet := make(map[uint64]struct{}, len(singlesByEpoch)+len(deltasByEpoch))
	for ep := range singlesByEpoch {
		epochSet[ep] = struct{}{}
	}
	for ep := range deltasByEpoch {
		epochSet[ep] = struct{}{}
	}
	epochs := make([]uint64, 0, len(epochSet))
	for ep := range epochSet {
		epochs = append(epochs, ep)
	}
	slices.Sort(epochs)

	for _, ep := range epochs {
		if rngMT, covered := coveringRangeTime(ep); covered {
			// Overlay any late-arriving delta whose timestamp is unknown or strictly newer than the covering range.
			for _, d := range deltasByEpoch[ep] {
				dt := d.effectiveTime()
				if dt.IsZero() || rngMT.IsZero() || dt.After(rngMT) {
					active = append(active, d)
				}
			}
			continue
		}
		if singles := singlesByEpoch[ep]; len(singles) > 0 {
			// Include all xs~ for this epoch so concurrent single-epoch compactions never drop a delta.
			var earliestSingleMT time.Time
			hasUnknownMT := false
			for _, s := range singles {
				active = append(active, s)
				st := s.effectiveTime()
				if st.IsZero() {
					hasUnknownMT = true
				} else if earliestSingleMT.IsZero() || st.Before(earliestSingleMT) {
					earliestSingleMT = st
				}
			}
			for _, d := range deltasByEpoch[ep] {
				dt := d.effectiveTime()
				if hasUnknownMT || dt.IsZero() || earliestSingleMT.IsZero() || dt.After(earliestSingleMT) {
					active = append(active, d)
				}
			}
			continue
		}
		active = append(active, deltasByEpoch[ep]...)
	}

	// Order newest first for fast lookup.
	sort.Slice(active, func(i, j int) bool {
		if active[i].epochTo != active[j].epochTo {
			return active[i].epochTo > active[j].epochTo
		}
		if active[i].kind != active[j].kind {
			return active[i].kind < active[j].kind
		}
		return active[i].name > active[j].name
	})
	return currentEpoch, active, markerTimes
}

// ------------------------------------------------------------
// Shared global Epoch index store
// ------------------------------------------------------------

type parentLink struct {
	parentAnchor string
	name         string
}

type batchRequest struct {
	records []*indexRecord
	done    chan error
}

type indexStore struct {
	metaFs fs.Fs
	opt    Options

	probeMu       sync.Mutex
	rangeVerified bool

	mu                 sync.RWMutex
	fetchedAt          time.Time
	hasFetched         bool
	hasSeenNonEmptyIdx bool
	refreshSeq         uint64
	appliedRefreshGen  uint64
	currentEpoch       uint64
	markerTimes        map[uint64]time.Time
	allIdx             map[string]idxObjInfo
	localCommitted     map[string]idxObjInfo
	activeSet          []idxObjInfo
	lastWriteTs        int64
	anchorToParent     map[string]parentLink

	createdDirs sync.Map // tracks metaFs subdirs created (idx, ext/xx)

	sstMetaCache *lru.Cache[string, *sstHandle]
	blockCache   *lru.Cache[string, []*indexRecord]
	extMetaCache *lru.Cache[string, fs.Metadata]
	diskCache    *diskCache

	batchMu      sync.Mutex
	batchPending []*batchRequest
	batchTimer   *time.Timer

	compactMu sync.Mutex
	compactWG sync.WaitGroup
}

var (
	sharedStoreMu sync.Mutex
	sharedStores  = map[string]weak.Pointer[indexStore]{}
)

func canonicalStoreKey(metaFs fs.Fs, opt Options) string {
	return metaFs.Name() + "\x00" + metaFs.Root() + "\x00" + opt.IndexCacheDir
}

func getSharedIndexStore(metaFs fs.Fs, opt Options) *indexStore {
	key := canonicalStoreKey(metaFs, opt)
	sharedStoreMu.Lock()
	defer sharedStoreMu.Unlock()
	if wp, ok := sharedStores[key]; ok {
		if s := wp.Value(); s != nil {
			return s
		}
	}

	memBytes := max(int64(opt.IndexMemCacheSize), 4*1024*1024)
	blockEntries := max(int(memBytes/(sstTargetBlockSize*2)), 64)
	sstMetaEntries := max(blockEntries/2, 64)

	sstCache, _ := lru.New[string, *sstHandle](sstMetaEntries)
	blkCache, _ := lru.New[string, []*indexRecord](blockEntries)
	extCache, _ := lru.New[string, fs.Metadata](1024)

	s := &indexStore{
		metaFs:         metaFs,
		opt:            opt,
		markerTimes:    make(map[uint64]time.Time),
		allIdx:         make(map[string]idxObjInfo),
		localCommitted: make(map[string]idxObjInfo),
		anchorToParent: make(map[string]parentLink),
		sstMetaCache:   sstCache,
		blockCache:     blkCache,
		extMetaCache:   extCache,
		diskCache:      newDiskCache(metaFs, opt.IndexCacheDir, int64(opt.IndexCacheSize)),
	}
	sharedStores[key] = weak.Make(s)
	return s
}

func (s *indexStore) ensureRangeVerified(ctx context.Context) error {
	s.probeMu.Lock()
	defer s.probeMu.Unlock()
	if s.rangeVerified {
		return nil
	}
	if err := verifyRangeReadSupport(ctx, s.metaFs); err != nil {
		return err
	}
	s.rangeVerified = true
	return nil
}

func (s *indexStore) ensureMetaDir(ctx context.Context, dir string) {
	if _, ok := s.createdDirs.Load(dir); ok {
		return
	}
	_ = s.metaFs.Mkdir(ctx, dir)
	s.createdDirs.Store(dir, struct{}{})
}

func (s *indexStore) observeTimestampMs(tsMs int64) {
	if tsMs <= 0 {
		return
	}
	s.mu.Lock()
	if tsMs > s.lastWriteTs {
		s.lastWriteTs = tsMs
	}
	s.mu.Unlock()
}

func (s *indexStore) nextWriteTimestampMs() int64 {
	now := time.Now().UTC().UnixMilli()
	s.mu.Lock()
	if now <= s.lastWriteTs {
		now = s.lastWriteTs + 1
	}
	s.lastWriteTs = now
	s.mu.Unlock()
	return now
}

func (s *indexStore) recordAnchorLink(childAnchor, parentAnchor, name string) {
	if childAnchor == "" || childAnchor == rootAnchor {
		return
	}
	s.mu.Lock()
	s.anchorToParent[childAnchor] = parentLink{parentAnchor: parentAnchor, name: name}
	s.mu.Unlock()
}

func (s *indexStore) flushCaches() {
	s.mu.Lock()
	s.hasFetched = false
	s.fetchedAt = time.Time{}
	s.mu.Unlock()
}

func (s *indexStore) refreshIdx(ctx context.Context, force bool) error {
	if !force {
		s.mu.RLock()
		fresh := s.hasFetched && time.Since(s.fetchedAt) < time.Duration(s.opt.IndexRefreshTime)
		s.mu.RUnlock()
		if fresh {
			return nil
		}
	}

	s.mu.Lock()
	s.refreshSeq++
	myRefreshGen := s.refreshSeq
	s.mu.Unlock()

	entries, err := s.metaFs.List(ctx, idxDir)
	if errors.Is(err, fs.ErrorDirNotFound) {
		s.mu.Lock()
		defer s.mu.Unlock()
		if myRefreshGen < s.appliedRefreshGen {
			return nil
		}
		// Never wipe state back to epoch 0 if this store has already seen index objects.
		if s.hasSeenNonEmptyIdx || len(s.allIdx) > 0 || len(s.localCommitted) > 0 || s.currentEpoch > 0 {
			return fmt.Errorf("unexpected missing %s directory on non-empty repository: %w", idxDir, err)
		}
		s.allIdx = make(map[string]idxObjInfo)
		s.activeSet = nil
		s.currentEpoch = 0
		s.markerTimes = make(map[uint64]time.Time)
		s.hasFetched = true
		s.fetchedAt = time.Now()
		s.appliedRefreshGen = myRefreshGen
		return nil
	}
	if err != nil {
		return err
	}

	all := make(map[string]idxObjInfo, len(entries))
	var maxObservedTs int64
	for _, entry := range entries {
		obj, ok := entry.(fs.Object)
		if !ok {
			continue
		}
		_, base := splitParent(obj.Remote())
		if info, ok := parseIdxObjectName(base, obj); ok {
			all[base] = info
			if info.tsMs > maxObservedTs {
				maxObservedTs = info.tsMs
			}
		}
	}

	s.mu.Lock()
	if maxObservedTs > s.lastWriteTs {
		s.lastWriteTs = maxObservedTs
	}
	if myRefreshGen < s.appliedRefreshGen {
		s.mu.Unlock()
		return nil
	}
	// Preserve any locally committed deltas that were uploaded concurrently with this List.
	for name, localInfo := range s.localCommitted {
		if _, seenRemote := all[name]; seenRemote {
			delete(s.localCommitted, name)
		} else {
			all[name] = localInfo
		}
	}
	curEp, active, markerTimes := computeActiveSet(all)
	if len(all) > 0 {
		s.hasSeenNonEmptyIdx = true
	}
	s.allIdx = all
	s.activeSet = active
	s.currentEpoch = curEp
	s.markerTimes = markerTimes
	s.hasFetched = true
	s.fetchedAt = time.Now()
	s.appliedRefreshGen = myRefreshGen
	s.mu.Unlock()
	return nil
}

func (s *indexStore) getActiveSet(ctx context.Context) ([]idxObjInfo, error) {
	if err := s.refreshIdx(ctx, false); err != nil {
		return nil, err
	}
	s.mu.RLock()
	active := slices.Clone(s.activeSet)
	s.mu.RUnlock()
	return active, nil
}

// openSSTable returns a cached or newly opened sstHandle using full GET for small SSTables
// and Tail Prefetch Range GET for large SSTables.
func (s *indexStore) openSSTable(ctx context.Context, info idxObjInfo) (*sstHandle, error) {
	if h, ok := s.sstMetaCache.Get(info.name); ok {
		s.observeTimestampMs(h.footer.maxTsMs)
		return h, nil
	}

	if len(info.localData) > 0 {
		h, err := parseSSTFull(info.name, info.obj, info.localData)
		if err != nil {
			return nil, err
		}
		s.observeTimestampMs(h.footer.maxTsMs)
		s.sstMetaCache.Add(info.name, h)
		return h, nil
	}

	// Small SSTable fast path: single full GET + immutable disk cache.
	if info.size <= sstSmallFileThreshold {
		if data, ok := s.diskCache.get(info.name + ".full"); ok {
			if h, err := parseSSTFull(info.name, info.obj, data); err == nil {
				s.observeTimestampMs(h.footer.maxTsMs)
				s.sstMetaCache.Add(info.name, h)
				return h, nil
			}
		}
		obj := info.obj
		if obj == nil {
			var err error
			obj, err = s.metaFs.NewObject(ctx, idxDir+"/"+info.name)
			if err != nil {
				return nil, err
			}
		}
		rc, err := obj.Open(ctx)
		if err != nil {
			return nil, err
		}
		data, readErr := io.ReadAll(rc)
		closeErr := rc.Close()
		if readErr != nil {
			return nil, readErr
		}
		if closeErr != nil {
			return nil, closeErr
		}
		h, err := parseSSTFull(info.name, obj, data)
		if err != nil {
			return nil, err
		}
		s.observeTimestampMs(h.footer.maxTsMs)
		s.diskCache.put(info.name+".full", data)
		s.sstMetaCache.Add(info.name, h)
		return h, nil
	}

	// Large SSTable Range-readable path: check disk meta cache first, else Tail Prefetch.
	obj := info.obj
	if obj == nil {
		var err error
		obj, err = s.metaFs.NewObject(ctx, idxDir+"/"+info.name)
		if err != nil {
			return nil, err
		}
	}

	if metaBytes, ok := s.diskCache.get(info.name + ".meta"); ok {
		if h, err := decodeCachedSSTMeta(info.name, info.size, obj, metaBytes); err == nil {
			s.observeTimestampMs(h.footer.maxTsMs)
			s.sstMetaCache.Add(info.name, h)
			return h, nil
		}
	}

	prefetchLen := min(info.size, int64(sstTailPrefetchSize))
	prefetchStart := info.size - prefetchLen
	tailBuf, err := readExactRange(ctx, obj, prefetchStart, prefetchLen)
	if err != nil {
		return nil, fmt.Errorf("failed to range-read sst tail %q: %w", info.name, err)
	}
	ftr, err := decodeFooter(tailBuf[len(tailBuf)-sstFooterSize:])
	if err != nil {
		return nil, fmt.Errorf("corrupt sst footer in %q: %w", info.name, err)
	}

	footerStart := uint64(info.size - sstFooterSize)
	if ftr.bloomOffset+uint64(ftr.bloomLen) > footerStart || ftr.indexOffset+uint64(ftr.indexLen) > footerStart {
		return nil, fmt.Errorf("sst %q footer offsets out of bounds", info.name)
	}

	readSection := func(off uint64, length uint32) ([]byte, error) {
		if off >= uint64(prefetchStart) && off+uint64(length) <= uint64(info.size) {
			rel := off - uint64(prefetchStart)
			return tailBuf[rel : rel+uint64(length)], nil
		}
		return readExactRange(ctx, obj, int64(off), int64(length))
	}

	// If both Bloom and Index extend before the tail prefetch, fetch the contiguous span in one Range GET.
	var bloomBytes, indexBytes []byte
	minMetaOff := min(ftr.bloomOffset, ftr.indexOffset)
	if minMetaOff < uint64(prefetchStart) {
		spanLen := int64(footerStart - minMetaOff)
		spanBuf, err := readExactRange(ctx, obj, int64(minMetaOff), spanLen)
		if err != nil {
			return nil, fmt.Errorf("failed to range-read sst metadata span %q: %w", info.name, err)
		}
		bloomBytes = spanBuf[ftr.bloomOffset-minMetaOff : ftr.bloomOffset-minMetaOff+uint64(ftr.bloomLen)]
		indexBytes = spanBuf[ftr.indexOffset-minMetaOff : ftr.indexOffset-minMetaOff+uint64(ftr.indexLen)]
	} else {
		bloomBytes, err = readSection(ftr.bloomOffset, ftr.bloomLen)
		if err != nil {
			return nil, err
		}
		indexBytes, err = readSection(ftr.indexOffset, ftr.indexLen)
		if err != nil {
			return nil, err
		}
	}

	bloom, err := decodeBloomBlock(bloomBytes)
	if err != nil {
		return nil, fmt.Errorf("corrupt sst bloom in %q: %w", info.name, err)
	}
	blocks, err := decodeBlockIndex(indexBytes)
	if err != nil {
		return nil, fmt.Errorf("corrupt sst block index in %q: %w", info.name, err)
	}

	h := &sstHandle{
		name:    info.name,
		size:    info.size,
		metaObj: obj,
		footer:  ftr,
		blocks:  blocks,
		bloom:   bloom,
	}
	s.observeTimestampMs(h.footer.maxTsMs)
	s.diskCache.put(info.name+".meta", encodeCachedSSTMeta(ftr, bloomBytes, indexBytes))
	s.sstMetaCache.Add(info.name, h)
	return h, nil
}

func (s *indexStore) readSSTBlock(ctx context.Context, h *sstHandle, blockIdx int) ([]*indexRecord, error) {
	cacheKey := h.name + "@" + strconv.Itoa(blockIdx)
	if recs, ok := s.blockCache.Get(cacheKey); ok {
		return recs, nil
	}

	bm := h.blocks[blockIdx]
	var rawBlock []byte
	if h.fullData != nil {
		rawBlock = h.fullData[bm.offset : bm.offset+uint64(bm.length)]
	} else if cached, ok := s.diskCache.get(cacheKey); ok {
		rawBlock = cached
	} else {
		var err error
		rawBlock, err = readExactRange(ctx, h.metaObj, int64(bm.offset), int64(bm.length))
		if err != nil {
			return nil, fmt.Errorf("failed to range-read sst block %s[%d]: %w", h.name, blockIdx, err)
		}
		s.diskCache.put(cacheKey, rawBlock)
	}

	recs, err := decodeDataBlock(rawBlock)
	if err != nil {
		return nil, fmt.Errorf("corrupt sst data block %s[%d]: %w", h.name, blockIdx, err)
	}
	s.blockCache.Add(cacheKey, recs)
	return recs, nil
}

func (s *indexStore) sstGet(ctx context.Context, h *sstHandle, key []byte) (*indexRecord, error) {
	if len(h.blocks) == 0 || !h.bloom.mayContain(key) {
		return nil, nil
	}
	idx := sort.Search(len(h.blocks), func(i int) bool {
		return bytes.Compare(h.blocks[i].lastKey, key) >= 0
	})
	if idx >= len(h.blocks) || bytes.Compare(key, h.blocks[idx].firstKey) < 0 {
		return nil, nil
	}
	recs, err := s.readSSTBlock(ctx, h, idx)
	if err != nil {
		return nil, err
	}
	pos := sort.Search(len(recs), func(i int) bool {
		return bytes.Compare(recs[i].keyBytes(), key) >= 0
	})
	if pos < len(recs) && bytes.Equal(recs[pos].keyBytes(), key) {
		return recs[pos], nil
	}
	return nil, nil
}

func (s *indexStore) sstScanPrefix(ctx context.Context, h *sstHandle, prefix []byte) ([]*indexRecord, error) {
	if len(h.blocks) == 0 {
		return nil, nil
	}
	startIdx := sort.Search(len(h.blocks), func(i int) bool {
		return bytes.Compare(h.blocks[i].lastKey, prefix) >= 0
	})
	var out []*indexRecord
	for i := startIdx; i < len(h.blocks); i++ {
		if !bytes.HasPrefix(h.blocks[i].firstKey, prefix) && bytes.Compare(h.blocks[i].firstKey, prefix) > 0 {
			break
		}
		recs, err := s.readSSTBlock(ctx, h, i)
		if err != nil {
			return nil, err
		}
		for _, rec := range recs {
			k := rec.keyBytes()
			if bytes.HasPrefix(k, prefix) {
				out = append(out, rec)
			} else if bytes.Compare(k, prefix) > 0 {
				return out, nil
			}
		}
	}
	return out, nil
}

func (s *indexStore) sstScanAll(ctx context.Context, h *sstHandle) ([]*indexRecord, error) {
	out := make([]*indexRecord, 0, h.footer.entryCount)
	for i := range h.blocks {
		recs, err := s.readSSTBlock(ctx, h, i)
		if err != nil {
			return nil, err
		}
		out = append(out, recs...)
	}
	return out, nil
}

// sstBlockIterator streams records block-by-block from an SSTable without loading all blocks into memory.
type sstBlockIterator struct {
	ctx      context.Context
	store    *indexStore
	handle   *sstHandle
	blockIdx int
	recs     []*indexRecord
	recIdx   int
	cur      *indexRecord
	curKey   []byte
	err      error
}

func (s *indexStore) newSSTBlockIterator(ctx context.Context, h *sstHandle) *sstBlockIterator {
	return &sstBlockIterator{
		ctx:    ctx,
		store:  s,
		handle: h,
	}
}

func (it *sstBlockIterator) next() bool {
	if it.err != nil {
		return false
	}
	for it.recIdx >= len(it.recs) {
		if it.blockIdx >= len(it.handle.blocks) {
			it.cur = nil
			it.curKey = nil
			return false
		}
		recs, err := it.store.readSSTBlock(it.ctx, it.handle, it.blockIdx)
		if err != nil {
			it.err = err
			it.cur = nil
			it.curKey = nil
			return false
		}
		it.blockIdx++
		it.recs = recs
		it.recIdx = 0
	}
	it.cur = it.recs[it.recIdx]
	it.curKey = it.cur.keyBytes()
	it.recIdx++
	return true
}

// getRawRecord returns the winning record (including tombstones) for (parentAnchor, name).
func (s *indexStore) getRawRecord(ctx context.Context, parentAnchor, name string) (*indexRecord, error) {
	active, err := s.getActiveSet(ctx)
	if err != nil {
		return nil, err
	}
	if len(active) == 0 {
		return nil, nil
	}
	key := encodeRecordKey(parentAnchor, name)

	var best *indexRecord
	for _, info := range active {
		h, err := s.openSSTable(ctx, info)
		if err != nil {
			return nil, err
		}
		rec, err := s.sstGet(ctx, h, key)
		if err != nil {
			return nil, err
		}
		if rec != nil && (best == nil || recordBeats(rec, best)) {
			best = rec
		}
	}
	return best, nil
}

// getRecord returns the winning live record for (parentAnchor, name), or nil if absent/tombstoned.
func (s *indexStore) getRecord(ctx context.Context, parentAnchor, name string) (*indexRecord, error) {
	best, err := s.getRawRecord(ctx, parentAnchor, name)
	if err != nil {
		return nil, err
	}
	if best == nil || best.kind == kindTombstone {
		return nil, nil
	}
	if best.kind == kindDir {
		s.recordAnchorLink(best.anchor, parentAnchor, name)
	}
	return best, nil
}

// isAnchorClaimed reports whether anchor is already claimed anywhere in the repository.
func (s *indexStore) isAnchorClaimed(ctx context.Context, anchor string) (bool, error) {
	rec, err := s.getRecord(ctx, anchorClaimParent, anchor)
	if err != nil {
		return false, err
	}
	return rec != nil && rec.kind == kindAnchorClaim, nil
}

// listAnchor returns all live child records under parentAnchor.
func (s *indexStore) listAnchor(ctx context.Context, parentAnchor string) (map[string]*indexRecord, error) {
	active, err := s.getActiveSet(ctx)
	if err != nil {
		return nil, err
	}
	if len(active) == 0 {
		return map[string]*indexRecord{}, nil
	}
	prefix := anchorPrefix(parentAnchor)

	merged := make(map[string]*indexRecord)
	for _, info := range active {
		h, err := s.openSSTable(ctx, info)
		if err != nil {
			return nil, err
		}
		recs, err := s.sstScanPrefix(ctx, h, prefix)
		if err != nil {
			return nil, err
		}
		for _, rec := range recs {
			if prev, ok := merged[rec.name]; !ok || recordBeats(rec, prev) {
				merged[rec.name] = rec
			}
		}
	}

	live := make(map[string]*indexRecord, len(merged))
	for name, rec := range merged {
		if rec.kind == kindTombstone {
			continue
		}
		live[name] = rec
		if rec.kind == kindDir {
			s.recordAnchorLink(rec.anchor, parentAnchor, name)
		}
	}
	return live, nil
}

// commitRecords writes records as a new immutable incremental SSTable, optionally micro-batched.
func (s *indexStore) commitRecords(ctx context.Context, records []*indexRecord) error {
	if len(records) == 0 {
		return nil
	}
	if s.opt.WriteBatchWindow <= 0 {
		return s.flushCommitBatch(ctx, records)
	}

	req := &batchRequest{
		records: records,
		done:    make(chan error, 1),
	}
	s.batchMu.Lock()
	s.batchPending = append(s.batchPending, req)
	if s.batchTimer == nil {
		s.batchTimer = time.AfterFunc(time.Duration(s.opt.WriteBatchWindow), func() {
			s.drainBatch()
		})
	}
	s.batchMu.Unlock()

	select {
	case err := <-req.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *indexStore) drainBatch() {
	s.batchMu.Lock()
	pending := s.batchPending
	s.batchPending = nil
	s.batchTimer = nil
	s.batchMu.Unlock()
	if len(pending) == 0 {
		return
	}
	var all []*indexRecord
	for _, req := range pending {
		all = append(all, req.records...)
	}
	err := s.flushCommitBatch(context.Background(), all)
	for _, req := range pending {
		req.done <- err
	}
}

func (s *indexStore) flushCommitBatch(ctx context.Context, records []*indexRecord) error {
	if err := s.refreshIdx(ctx, false); err != nil {
		return err
	}

	// Assign strictly increasing timestamps and unique opIDs per record so later
	// mutations in the same micro-batch deterministically beat earlier ones on the same key.
	prepared := make([]*indexRecord, len(records))
	var batchTs int64
	for i, r := range records {
		ts := s.nextWriteTimestampMs()
		opID, err := newOpID()
		if err != nil {
			return err
		}
		cp := r.clone()
		cp.writeTsMs = ts
		cp.opID = opID
		prepared[i] = cp
		batchTs = ts
	}

	sstBytes, err := buildSSTable(prepared)
	if err != nil {
		return err
	}
	randSuffix, err := newRandBase36(randSuffixLen)
	if err != nil {
		return err
	}

	// Never write a new delta into an epoch already covered by an active range SSTable.
	s.mu.RLock()
	curEpoch := s.currentEpoch
	for _, it := range s.activeSet {
		if it.kind == idxKindRange && it.epochTo >= curEpoch {
			curEpoch = it.epochTo + 1
		}
	}
	s.mu.RUnlock()

	s.ensureMetaDir(ctx, idxDir)
	deltaName := formatDeltaName(curEpoch, batchTs, randSuffix)
	deltaPath := idxDir + "/" + deltaName
	now := time.Now().UTC()
	objInfo := object.NewStaticObjectInfo(deltaPath, now, int64(len(sstBytes)), true, nil, nil)
	metaObj, err := s.metaFs.Put(ctx, bytes.NewReader(sstBytes), objInfo)
	if err != nil {
		return fmt.Errorf("failed to commit index delta %q: %w", deltaName, err)
	}

	info := idxObjInfo{
		kind:      idxKindDelta,
		name:      deltaName,
		epoch:     curEpoch,
		epochTo:   curEpoch,
		tsMs:      batchTs,
		obj:       metaObj,
		size:      int64(len(sstBytes)),
		localData: sstBytes,
	}
	if h, err := parseSSTFull(deltaName, metaObj, sstBytes); err == nil {
		s.sstMetaCache.Add(deltaName, h)
	}
	s.diskCache.put(deltaName+".full", sstBytes)

	var shouldAdvance bool
	s.mu.Lock()
	s.hasSeenNonEmptyIdx = true
	s.localCommitted[deltaName] = info
	s.allIdx[deltaName] = info
	s.currentEpoch, s.activeSet, s.markerTimes = computeActiveSet(s.allIdx)
	for _, r := range prepared {
		if r.kind == kindDir {
			s.anchorToParent[r.anchor] = parentLink{parentAnchor: r.parentAnchor, name: r.name}
		}
	}
	if s.opt.AutoCompact {
		var count int
		var totalSize int64
		for _, it := range s.allIdx {
			if it.kind == idxKindDelta && it.epoch == s.currentEpoch {
				count++
				totalSize += it.size
			}
		}
		epochAgeOK := true
		if mt, ok := s.markerTimes[s.currentEpoch]; ok {
			if mt.IsZero() || time.Since(mt) < epochMinDuration {
				epochAgeOK = false
			}
		}
		if epochAgeOK && (count >= s.opt.EpochAdvanceCount || totalSize >= int64(s.opt.EpochAdvanceSize)) {
			shouldAdvance = true
		}
	}
	s.mu.Unlock()

	if shouldAdvance {
		s.triggerAsyncCompact()
	}
	return nil
}

// ------------------------------------------------------------
// Cold extended metadata (meta_remote/ext/<xx>/<meta_id>)
// ------------------------------------------------------------

func extractCustomMetadata(meta fs.Metadata) fs.Metadata {
	if len(meta) == 0 {
		return nil
	}
	var custom fs.Metadata
	for k, v := range meta {
		lk := strings.ToLower(k)
		if lk == "mtime" {
			continue
		}
		if custom == nil {
			custom = make(fs.Metadata)
		}
		custom[lk] = v
	}
	return custom
}

func (s *indexStore) putExtMetadata(ctx context.Context, meta fs.Metadata) (string, error) {
	custom := extractCustomMetadata(meta)
	if len(custom) == 0 {
		return "", nil
	}
	raw, err := json.Marshal(custom)
	if err != nil {
		return "", err
	}
	enc, _ := getZstd()
	comp := enc.EncodeAll(raw, nil)

	metaID, err := newFileID()
	if err != nil {
		return "", err
	}
	s.ensureMetaDir(ctx, extDir)
	s.ensureMetaDir(ctx, extBucketDir(metaID))

	p := extObjectPath(metaID)
	info := object.NewStaticObjectInfo(p, time.Now().UTC(), int64(len(comp)), true, nil, nil)
	if _, err := s.metaFs.Put(ctx, bytes.NewReader(comp), info); err != nil {
		return "", fmt.Errorf("failed to store cold metadata %q: %w", metaID, err)
	}
	cloned := make(fs.Metadata, len(custom))
	maps.Copy(cloned, custom)
	s.extMetaCache.Add(metaID, cloned)
	s.diskCache.put("ext_"+metaID, comp)
	return metaID, nil
}

func (s *indexStore) getExtMetadata(ctx context.Context, metaID string) (fs.Metadata, error) {
	if metaID == "" {
		return nil, nil
	}
	if cached, ok := s.extMetaCache.Get(metaID); ok {
		out := make(fs.Metadata, len(cached))
		maps.Copy(out, cached)
		return out, nil
	}
	var comp []byte
	if diskBytes, ok := s.diskCache.get("ext_" + metaID); ok {
		comp = diskBytes
	} else {
		obj, err := s.metaFs.NewObject(ctx, extObjectPath(metaID))
		if err != nil {
			if errors.Is(err, fs.ErrorObjectNotFound) {
				return nil, nil
			}
			return nil, err
		}
		rc, err := obj.Open(ctx)
		if err != nil {
			return nil, err
		}
		var readErr error
		comp, readErr = io.ReadAll(rc)
		closeErr := rc.Close()
		if readErr != nil {
			return nil, readErr
		}
		if closeErr != nil {
			return nil, closeErr
		}
		s.diskCache.put("ext_"+metaID, comp)
	}
	_, dec := getZstd()
	raw, err := dec.DecodeAll(comp, nil)
	if err != nil {
		return nil, fmt.Errorf("corrupt cold metadata %q: %w", metaID, err)
	}
	var m fs.Metadata
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("corrupt cold metadata json %q: %w", metaID, err)
	}
	s.extMetaCache.Add(metaID, m)
	out := make(fs.Metadata, len(m))
	maps.Copy(out, m)
	return out, nil
}
