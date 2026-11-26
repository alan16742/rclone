package fuseplat

import (
	"context"
	"errors"
	"os"
	"sync"

	"github.com/rclone/rclone/cmd/ondemand/internal/replica"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/fserrors"
	"github.com/rclone/rclone/lib/ranges"
)

// DefaultChunkSize is the default alignment unit for sparse range-based hydration.
const DefaultChunkSize int64 = 1 << 20 // 1 MiB

const maxReadaheadWindow int64 = 16 << 20 // 16 MiB

type chunkFlightKey struct {
	ino      uint64
	usn      int64
	chunkIdx int64
}

type chunkFlightCall struct {
	done chan struct{}
	err  error
}

type seqReadState struct {
	lastEnd int64
	window  int64
}

type hydratorState struct {
	mu      sync.Mutex
	flights map[chunkFlightKey]*chunkFlightCall
	seq     map[uint64]seqReadState
}

func newHydratorState() *hydratorState {
	return &hydratorState{
		flights: make(map[chunkFlightKey]*chunkFlightCall),
		seq:     make(map[uint64]seqReadState),
	}
}

func (h *hydratorState) clearIno(ino uint64) {
	h.mu.Lock()
	delete(h.seq, ino)
	h.mu.Unlock()
}

// nextReadWindow adapts the readahead window for sequential reads and resets on seeks.
func (h *hydratorState) nextReadWindow(ino uint64, offset, length, chunkSize int64) int64 {
	if chunkSize <= 0 {
		return length
	}
	h.mu.Lock()
	defer h.mu.Unlock()

	st := h.seq[ino]
	window := max(chunkSize, length)
	if st.window > 0 && offset >= st.lastEnd && offset <= st.lastEnd+chunkSize {
		window = min(max(st.window*2, chunkSize), maxReadaheadWindow)
	}
	h.seq[ino] = seqReadState{
		lastEnd: offset + length,
		window:  window,
	}
	return window
}

// ensureRange guarantees that [offset, offset+length) of ino is materialized on disk.
// Already-hydrated ranges perform zero network calls and never block behind other chunks' fetches.
// If the remote file changed before hydration, it refreshes the stale placeholder and retries once.
func (p *Platform) ensureRange(ctx context.Context, ino uint64, offset, length int64) (Item, error) {
	store := p.activeStore()
	if store == nil {
		return Item{}, errors.New("fuseplat: local store not initialized")
	}

	for attempt := range 2 {
		// Fast path: check under shared read lock (never blocks on in-flight fetches of other chunks).
		lk := store.FileLock(ino)
		lk.RLock()
		it, ok := store.GetByIno(ino)
		if !ok {
			lk.RUnlock()
			return Item{}, os.ErrNotExist
		}
		if !it.IsPlaceholder || it.IsDir || it.IsSymlink || it.Size == 0 || length <= 0 || offset >= it.Size {
			lk.RUnlock()
			return it, nil
		}
		wantLen := min(length, it.Size-offset)
		if rangesContains(it.Ranges, offset, wantLen) {
			lk.RUnlock()
			store.TouchAccess(ino)
			return it, nil
		}
		relPath := it.RelPath
		lk.RUnlock()

		cur, err := p.hydrateRangeConcurrent(ctx, store, ino, offset, wantLen)
		if err == nil || attempt > 0 || !errors.Is(err, replica.ErrStale) {
			return cur, err
		}
		p.hydrator.clearIno(ino)
		if rerr := p.refreshStale(ctx, relPath); rerr != nil {
			return Item{}, err
		}
	}
	return Item{}, replica.ErrStale
}

func (p *Platform) fetchContext(reqCtx context.Context) (context.Context, context.CancelFunc) {
	p.mu.Lock()
	connCtx := p.connectCtx
	p.mu.Unlock()
	if connCtx == nil {
		return reqCtx, func() {}
	}
	ctx, cancel := context.WithCancel(reqCtx)
	stop := context.AfterFunc(connCtx, cancel)
	return ctx, func() {
		stop()
		cancel()
	}
}

// hydrateRangeConcurrent coordinates chunk-level singleflight fetches without holding
// the exclusive FileLock across network I/O, allowing concurrent reads of already-hydrated
// chunks and parallel hydration of distinct chunks.
func (p *Platform) hydrateRangeConcurrent(ctx context.Context, store *LocalStore, ino uint64, offset, wantLen int64) (Item, error) {
	onFetch := p.fetchHandler()
	if onFetch == nil {
		return Item{}, errors.New("fuseplat: fetch handler unavailable (offline or disconnected)")
	}
	ctx, cancelFetch := p.fetchContext(ctx)
	defer cancelFetch()

	store.BeginHydrate(ino)
	defer store.EndHydrate(ino)

	it, ok := store.GetByIno(ino)
	if !ok {
		return Item{}, os.ErrNotExist
	}
	if !it.IsPlaceholder || it.IsDir || it.IsSymlink || it.Size == 0 || wantLen <= 0 || offset >= it.Size {
		return it, nil
	}
	wantLen = min(wantLen, it.Size-offset)
	if rangesContains(it.Ranges, offset, wantLen) {
		return it, nil
	}

	chunkSize := p.chunkSize()
	if chunkSize <= 0 || it.Size <= chunkSize {
		// Small file: singleflight on chunk 0 and fetch full file so full hash verification applies.
		return p.runSingleflightFull(ctx, store, onFetch, it)
	}

	// Compute required chunks covering [offset, offset+wantLen) plus adaptive sequential readahead.
	reqAligned := alignChunk(offset, wantLen, chunkSize, it.Size)
	window := p.hydrator.nextReadWindow(ino, offset, wantLen, chunkSize)
	prefetchLen := min(max(wantLen, window), it.Size-offset)
	prefAligned := alignChunk(offset, prefetchLen, chunkSize, it.Size)

	startChunk := reqAligned.Pos / chunkSize
	endChunk := (reqAligned.End() - 1) / chunkSize
	prefEndChunk := (prefAligned.End() - 1) / chunkSize

	// Register or join chunk-level singleflight entries.
	hs := p.hydrator
	var ownedChunks []int64
	var waitCalls []*chunkFlightCall
	var myCall *chunkFlightCall

	hs.mu.Lock()
	for idx := startChunk; idx <= prefEndChunk; idx++ {
		cOff := idx * chunkSize
		cLen := min(chunkSize, it.Size-cOff)
		if rangesContains(it.Ranges, cOff, cLen) {
			continue
		}
		key := chunkFlightKey{ino: ino, usn: it.USN, chunkIdx: idx}
		if existing, busy := hs.flights[key]; busy {
			if idx <= endChunk {
				waitCalls = append(waitCalls, existing)
			}
			continue
		}
		if myCall == nil {
			myCall = &chunkFlightCall{done: make(chan struct{})}
		}
		hs.flights[key] = myCall
		ownedChunks = append(ownedChunks, idx)
	}
	hs.mu.Unlock()

	var fetchErr error
	if myCall != nil {
		defer func() {
			myCall.err = fetchErr
			hs.mu.Lock()
			for _, idx := range ownedChunks {
				key := chunkFlightKey{ino: ino, usn: it.USN, chunkIdx: idx}
				if hs.flights[key] == myCall {
					delete(hs.flights, key)
				}
			}
			hs.mu.Unlock()
			close(myCall.done)
		}()

		// Coalesce contiguous owned chunks into minimal HTTP Range streams.
		var spans []ranges.Range
		for _, idx := range ownedChunks {
			cOff := idx * chunkSize
			cLen := min(chunkSize, it.Size-cOff)
			if len(spans) > 0 && spans[len(spans)-1].End() == cOff {
				spans[len(spans)-1].Size += cLen
			} else {
				spans = append(spans, ranges.Range{Pos: cOff, Size: cLen})
			}
		}

		_, fetchErr = p.fetchSpansShared(ctx, store, onFetch, it, spans)
		if errors.Is(fetchErr, replica.ErrRangeUnsupported) {
			// Transparent fallback to full-file fetch when backend ignores RangeOption.
			_, fetchErr = p.fetchSpansShared(ctx, store, onFetch, it, []ranges.Range{{Pos: 0, Size: it.Size}})
		}
	}

	// Wait for any required chunks being fetched concurrently by sibling readers.
	for _, call := range waitCalls {
		select {
		case <-call.done:
			if call.err != nil && fetchErr == nil {
				fetchErr = call.err
			}
		case <-ctx.Done():
			return Item{}, ctx.Err()
		}
	}
	if fetchErr != nil {
		return Item{}, fetchErr
	}

	cur, ok := store.GetByIno(ino)
	if !ok {
		return Item{}, os.ErrNotExist
	}
	if !rangesContains(cur.Ranges, offset, wantLen) {
		// Rare case: sibling fetch finished before writing or file changed; retry missing directly.
		missing := rangesMissing(cur.Ranges, offset, wantLen)
		if len(missing) > 0 {
			cur, err := p.fetchSpansShared(ctx, store, onFetch, cur, missing)
			if err != nil {
				return Item{}, err
			}
			return cur, nil
		}
	}
	return cur, nil
}

func (p *Platform) runSingleflightFull(ctx context.Context, store *LocalStore, onFetch replica.FetchHandler, it Item) (Item, error) {
	hs := p.hydrator
	key := chunkFlightKey{ino: it.Ino, usn: it.USN, chunkIdx: -1}

	hs.mu.Lock()
	if existing, busy := hs.flights[key]; busy {
		hs.mu.Unlock()
		select {
		case <-existing.done:
			if existing.err != nil {
				return Item{}, existing.err
			}
			cur, ok := store.GetByIno(it.Ino)
			if !ok {
				return Item{}, os.ErrNotExist
			}
			return cur, nil
		case <-ctx.Done():
			return Item{}, ctx.Err()
		}
	}
	call := &chunkFlightCall{done: make(chan struct{})}
	hs.flights[key] = call
	hs.mu.Unlock()

	var cur Item
	var err error
	defer func() {
		call.err = err
		hs.mu.Lock()
		if hs.flights[key] == call {
			delete(hs.flights, key)
		}
		hs.mu.Unlock()
		close(call.done)
	}()

	var spans []ranges.Range
	if it.Ranges.Size() == 0 {
		spans = []ranges.Range{{Pos: 0, Size: it.Size}}
	} else {
		spans = rangesMissing(it.Ranges, 0, it.Size)
	}
	cur, err = p.fetchSpansShared(ctx, store, onFetch, it, spans)
	return cur, err
}

// ensureRangeLocked fetches missing chunk-aligned ranges covering [offset, offset+length).
// Caller must hold store.FileLock(ino).Lock().
func (p *Platform) ensureRangeLocked(ctx context.Context, store *LocalStore, ino uint64, offset, length int64) (Item, error) {
	it, ok := store.GetByIno(ino)
	if !ok {
		return Item{}, os.ErrNotExist
	}
	if !it.IsPlaceholder || it.IsDir || it.IsSymlink || it.Size == 0 || length <= 0 || offset >= it.Size {
		return it, nil
	}
	wantLen := min(length, it.Size-offset)
	missing := rangesMissing(it.Ranges, offset, wantLen)
	if len(missing) == 0 {
		return it, nil
	}

	onFetch := p.fetchHandler()
	if onFetch == nil {
		return Item{}, errors.New("fuseplat: fetch handler unavailable (offline or disconnected)")
	}
	ctx, cancelFetch := p.fetchContext(ctx)
	defer cancelFetch()

	store.BeginHydrate(ino)
	defer store.EndHydrate(ino)

	chunkSize := p.chunkSize()
	var spans []ranges.Range
	if chunkSize <= 0 || it.Size <= chunkSize {
		if it.Ranges.Size() == 0 {
			spans = []ranges.Range{{Pos: 0, Size: it.Size}}
		} else {
			spans = rangesMissing(it.Ranges, 0, it.Size)
		}
	} else {
		var wanted ranges.Ranges
		for _, m := range missing {
			aligned := alignChunk(m.Pos, m.Size, chunkSize, it.Size)
			if aligned.Pos >= 0 && aligned.Size > 0 {
				wanted.Insert(aligned)
			}
		}
		for _, w := range wanted {
			spans = append(spans, rangesMissing(it.Ranges, w.Pos, w.Size)...)
		}
	}

	cur, err := p.fetchSpansAlreadyLocked(ctx, store, onFetch, it, spans, true)
	if errors.Is(err, replica.ErrRangeUnsupported) {
		return p.fetchSpansAlreadyLocked(ctx, store, onFetch, it, []ranges.Range{{Pos: 0, Size: it.Size}}, true)
	}
	return cur, err
}

// ensureFullLocked hydrates all missing byte ranges of ino.
// Caller must hold store.FileLock(ino).Lock().
func (p *Platform) ensureFullLocked(ctx context.Context, store *LocalStore, ino uint64, notifyVerify bool) (Item, error) {
	it, ok := store.GetByIno(ino)
	if !ok {
		return Item{}, os.ErrNotExist
	}
	if !it.IsPlaceholder || it.IsDir || it.IsSymlink || it.Size == 0 || rangesIsFull(it.Ranges, it.Size) {
		return it, nil
	}
	onFetch := p.fetchHandler()
	if onFetch == nil {
		return Item{}, errors.New("fuseplat: fetch handler unavailable (offline or disconnected)")
	}
	ctx, cancelFetch := p.fetchContext(ctx)
	defer cancelFetch()
	store.BeginHydrate(ino)
	defer store.EndHydrate(ino)

	spans := rangesMissing(it.Ranges, 0, it.Size)
	cur, err := p.fetchSpansAlreadyLocked(ctx, store, onFetch, it, spans, notifyVerify)
	if errors.Is(err, replica.ErrRangeUnsupported) {
		return p.fetchSpansAlreadyLocked(ctx, store, onFetch, it, []ranges.Range{{Pos: 0, Size: it.Size}}, notifyVerify)
	}
	return cur, err
}

type spanProgressRecorder struct {
	store      *LocalStore
	ino        uint64
	usn        int64
	flushStep  int64
	pendingPos int64
	pendingLen int64
	cur        Item
	becameFull bool
}

func (r *spanProgressRecorder) flush() error {
	if r.pendingLen <= 0 {
		return nil
	}
	pos, length := r.pendingPos, r.pendingLen
	r.pendingLen = 0
	cur, full, err := r.store.RecordHydratedRange(r.ino, r.usn, pos, length)
	if err != nil {
		return err
	}
	r.cur = cur
	if full {
		r.becameFull = true
	}
	return nil
}

func (r *spanProgressRecorder) record(off, n int64) error {
	if n <= 0 {
		return nil
	}
	if r.pendingLen > 0 && off != r.pendingPos+r.pendingLen {
		if err := r.flush(); err != nil {
			return err
		}
	}
	if r.pendingLen == 0 {
		r.pendingPos = off
	}
	r.pendingLen += n
	if r.flushStep > 0 && r.pendingLen >= r.flushStep {
		return r.flush()
	}
	return nil
}

func (p *Platform) progressFlushStep() int64 {
	cs := p.chunkSize()
	if cs > 0 && cs < DefaultChunkSize {
		return cs
	}
	return DefaultChunkSize
}

// fetchSpansShared downloads spans using FileLock(ino).RLock() only around disk writes
// so readers of already-hydrated ranges and sibling chunk hydrators are never blocked.
func (p *Platform) fetchSpansShared(ctx context.Context, store *LocalStore, onFetch replica.FetchHandler, it Item, spans []ranges.Range) (Item, error) {
	if len(spans) == 0 {
		return it, nil
	}
	lk := store.FileLock(it.Ino)

	// Ensure backing file exists and has full logical sparse size under RLock.
	lk.RLock()
	f, err := store.EnsureBackingFile(it.FileID, it.Size)
	lk.RUnlock()
	if err != nil {
		return Item{}, err
	}
	defer func() { _ = f.Close() }()

	flushStep := p.progressFlushStep()
	cur := it
	for _, sp := range spans {
		if sp.Size <= 0 {
			continue
		}
		isPartial := sp.Pos > 0 || sp.Size < cur.Size
		fs.Debugf(nil, "ondemand: hydrate chunk %s [%d, +%d)", cur.RelPath, sp.Pos, sp.Size)
		rec := spanProgressRecorder{
			store:     store,
			ino:       cur.Ino,
			usn:       cur.USN,
			flushStep: flushStep,
			cur:       cur,
		}
		req := replica.FetchRequest{
			Identity: cur.Identity,
			FileID:   cur.FileID,
			RelPath:  cur.RelPath,
			Size:     cur.Size,
			Offset:   sp.Pos,
			Length:   sp.Size,
			Transfer: func(off int64, data []byte) error {
				lk.RLock()
				_, werr := f.WriteAt(data, off)
				lk.RUnlock()
				if fserrors.IsErrNoSpace(werr) {
					store.Evict(p.opts.CacheMaxSize, p.opts.CacheMinFreeSpace, p.opts.CacheMaxAge, true)
					lk.RLock()
					_, werr = f.WriteAt(data, off)
					lk.RUnlock()
				}
				if werr != nil {
					return werr
				}
				return rec.record(off, int64(len(data)))
			},
		}
		if err := onFetch(ctx, req); err != nil {
			if !errors.Is(err, replica.ErrStale) && !errors.Is(err, replica.ErrRangeUnsupported) {
				_ = rec.flush()
			}
			return Item{}, err
		}
		if err := rec.flush(); err != nil {
			return Item{}, err
		}
		cur = rec.cur
		if rec.becameFull && isPartial {
			p.notifyFullHydrated(cur.RelPath, cur.Identity)
		}
	}
	p.triggerEvict()
	return cur, nil
}

// fetchSpansAlreadyLocked downloads spans when caller already holds FileLock(ino).Lock().
func (p *Platform) fetchSpansAlreadyLocked(ctx context.Context, store *LocalStore, onFetch replica.FetchHandler, it Item, spans []ranges.Range, notifyVerify bool) (Item, error) {
	if len(spans) == 0 {
		return it, nil
	}
	f, err := store.EnsureBackingFile(it.FileID, it.Size)
	if err != nil {
		return Item{}, err
	}
	defer func() { _ = f.Close() }()

	flushStep := p.progressFlushStep()
	cur := it
	for _, sp := range spans {
		if sp.Size <= 0 {
			continue
		}
		isPartial := sp.Pos > 0 || sp.Size < cur.Size
		fs.Debugf(nil, "ondemand: hydrate chunk %s [%d, +%d)", cur.RelPath, sp.Pos, sp.Size)
		rec := spanProgressRecorder{
			store:     store,
			ino:       cur.Ino,
			usn:       cur.USN,
			flushStep: flushStep,
			cur:       cur,
		}
		req := replica.FetchRequest{
			Identity: cur.Identity,
			FileID:   cur.FileID,
			RelPath:  cur.RelPath,
			Size:     cur.Size,
			Offset:   sp.Pos,
			Length:   sp.Size,
			Transfer: func(off int64, data []byte) error {
				_, werr := f.WriteAt(data, off)
				if fserrors.IsErrNoSpace(werr) {
					store.Evict(p.opts.CacheMaxSize, p.opts.CacheMinFreeSpace, p.opts.CacheMaxAge, true)
					_, werr = f.WriteAt(data, off)
				}
				if werr != nil {
					return werr
				}
				return rec.record(off, int64(len(data)))
			},
		}
		if err := onFetch(ctx, req); err != nil {
			if !errors.Is(err, replica.ErrStale) && !errors.Is(err, replica.ErrRangeUnsupported) {
				_ = rec.flush()
			}
			return Item{}, err
		}
		if err := rec.flush(); err != nil {
			return Item{}, err
		}
		cur = rec.cur
		if notifyVerify && rec.becameFull && isPartial {
			p.notifyFullHydrated(cur.RelPath, cur.Identity)
		}
	}
	p.triggerEvict()
	return cur, nil
}
