package chunkstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/rclone/rclone/backend/local"
	_ "github.com/rclone/rclone/backend/memory"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/object"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newTestFs(t *testing.T, name, rpath string, cfg map[string]string) *Fs {
	t.Helper()
	defaults := map[string]string{
		"chunk_size":           "1.5M",
		"upload_concurrency":   "4",
		"index_refresh_time":   "30s",
		"index_cache_dir":      "off",
		"index_cache_size":     "256M",
		"index_mem_cache_size": "64M",
		"change_notify":        "true",
		"auto_compact":         "true",
		"epoch_advance_count":  "20",
		"epoch_advance_size":   "10M",
		"epoch_settle_time":    "5m",
		"write_batch_window":   "0s",
	}
	merged := make(map[string]string, len(defaults)+len(cfg))
	for k, v := range defaults {
		merged[k] = v
	}
	for k, v := range cfg {
		merged[k] = v
	}
	m := configmap.Simple(merged)
	f, err := NewFs(context.Background(), name, rpath, m)
	require.NoError(t, err)
	return f.(*Fs)
}

// rangeFaultFs wraps an fs.Fs to simulate range-read faults, read-only behavior, or count I/O.
type rangeFaultFs struct {
	fs.Fs
	rejectRange     bool
	silentIgnoreRng bool
	readOnly        bool
	openCalls       atomic.Int64
	rangeCalls      atomic.Int64
	bytesRead       atomic.Int64
	extOpens        atomic.Int64
}

func (r *rangeFaultFs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	if r.readOnly {
		return nil, errors.New("read-only backend")
	}
	obj, err := r.Fs.Put(ctx, in, src, options...)
	if err != nil {
		return nil, err
	}
	return &rangeFaultObject{Object: obj, parent: r}, nil
}

func (r *rangeFaultFs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	obj, err := r.Fs.NewObject(ctx, remote)
	if err != nil {
		return nil, err
	}
	return &rangeFaultObject{Object: obj, parent: r}, nil
}

func (r *rangeFaultFs) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	entries, err := r.Fs.List(ctx, dir)
	if err != nil {
		return nil, err
	}
	out := make(fs.DirEntries, len(entries))
	for i, e := range entries {
		if obj, ok := e.(fs.Object); ok {
			out[i] = &rangeFaultObject{Object: obj, parent: r}
		} else {
			out[i] = e
		}
	}
	return out, nil
}

type rangeFaultObject struct {
	fs.Object
	parent *rangeFaultFs
}

func (o *rangeFaultObject) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	o.parent.openCalls.Add(1)
	if strings.HasPrefix(o.Remote(), extDir+"/") {
		o.parent.extOpens.Add(1)
	}
	hasRange := false
	for _, opt := range options {
		if _, ok := opt.(*fs.RangeOption); ok {
			hasRange = true
			o.parent.rangeCalls.Add(1)
		}
	}
	if hasRange && o.parent.rejectRange {
		return nil, errors.New("range requests not supported")
	}
	if hasRange && o.parent.silentIgnoreRng {
		// Silently ignore RangeOption and serve the entire object from offset 0.
		rc, err := o.Object.Open(ctx)
		if err != nil {
			return nil, err
		}
		return &countingReadCloser{ReadCloser: rc, counter: &o.parent.bytesRead}, nil
	}
	rc, err := o.Object.Open(ctx, options...)
	if err != nil {
		return nil, err
	}
	return &countingReadCloser{ReadCloser: rc, counter: &o.parent.bytesRead}, nil
}

func (o *rangeFaultObject) Remove(ctx context.Context) error {
	if o.parent.readOnly {
		return errors.New("read-only backend")
	}
	return o.Object.Remove(ctx)
}

type countingReadCloser struct {
	io.ReadCloser
	counter *atomic.Int64
}

func (c *countingReadCloser) Read(p []byte) (int, error) {
	n, err := c.ReadCloser.Read(p)
	c.counter.Add(int64(n))
	return n, err
}

func TestRangeReadProbe(t *testing.T) {
	ctx := context.Background()

	t.Run("normal_and_readonly_remount", func(t *testing.T) {
		base, err := fs.NewFs(ctx, ":memory:cs-probe-ok")
		require.NoError(t, err)
		spy := &rangeFaultFs{Fs: base}

		require.NoError(t, verifyRangeReadSupport(ctx, spy))
		assert.Equal(t, int64(1), spy.rangeCalls.Load())

		// Re-verifying an initialized repo on a read-only backend must succeed with 0 PUTs/DELETEs.
		spy.readOnly = true
		require.NoError(t, verifyRangeReadSupport(ctx, spy))
		assert.Equal(t, int64(2), spy.rangeCalls.Load())
	})

	t.Run("explicit_range_rejection_fails_and_cleans_up", func(t *testing.T) {
		base, err := fs.NewFs(ctx, ":memory:cs-probe-reject")
		require.NoError(t, err)
		spy := &rangeFaultFs{Fs: base, rejectRange: true}

		err = verifyRangeReadSupport(ctx, spy)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "byte-range reads")

		_, statErr := base.NewObject(ctx, formatFilePath)
		assert.ErrorIs(t, statErr, fs.ErrorObjectNotFound)
	})

	t.Run("silent_200_full_response_detected_and_rejected", func(t *testing.T) {
		base, err := fs.NewFs(ctx, ":memory:cs-probe-silent200")
		require.NoError(t, err)
		spy := &rangeFaultFs{Fs: base, silentIgnoreRng: true}

		err = verifyRangeReadSupport(ctx, spy)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "byte-range reads")

		_, statErr := base.NewObject(ctx, formatFilePath)
		assert.ErrorIs(t, statErr, fs.ErrorObjectNotFound)
	})

	t.Run("corrupted_format_file_rejected", func(t *testing.T) {
		base, err := fs.NewFs(ctx, ":memory:cs-probe-corrupt")
		require.NoError(t, err)
		bad := bytes.Repeat([]byte("X"), formatFileSize)
		_, err = base.Put(ctx, bytes.NewReader(bad), object.NewStaticObjectInfo(formatFilePath, time.Now().UTC(), formatFileSize, true, nil, nil))
		require.NoError(t, err)

		err = verifyRangeReadSupport(ctx, base)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "tail bytes mismatch")
	})
}

func TestRecordEncodingAndLWWWithMtimeRewind(t *testing.T) {
	longName := strings.Repeat("超长文件名测试", 50) + ".bin" // > 1000 UTF-8 bytes
	op1 := [opIDLen]byte{1, 2, 3, 4, 5, 6, 7, 8}
	op2 := [opIDLen]byte{1, 2, 3, 4, 5, 6, 7, 9}

	dirAnchor := "00000000z9e2m1k4"
	cases := []*indexRecord{
		{
			parentAnchor: rootAnchor,
			name:         longName,
			writeTsMs:    1700000000000,
			opID:         op1,
			kind:         kindDir,
			dirGen:       2,
			mtimeMs:      1700000000123,
			anchor:       dirAnchor,
			extMetaID:    "a1b2c3d4e5f6g7h8",
			extraTLV:     []byte{0x01, 0x02, 0x03},
		},
		{
			parentAnchor: dirAnchor,
			name:         "movie~with~tildes.mp4",
			writeTsMs:    1700000000500,
			opID:         op2,
			kind:         kindChunkedFile,
			mtimeMs:      946684800000, // year 2000 mtime
			fileID:       "k9m3x2p8q1w4r7t2",
			size:         1024 * 1024 * 500,
			chunkSize:    defaultChunkSize,
		},
		{
			parentAnchor: dirAnchor,
			name:         "deleted_dir",
			writeTsMs:    1700000000700,
			opID:         op2,
			kind:         kindTombstone,
			wasDir:       true,
			dirGen:       3,
		},
		{
			parentAnchor: anchorClaimParent,
			name:         dirAnchor,
			writeTsMs:    1700000000800,
			opID:         op1,
			kind:         kindAnchorClaim,
		},
	}

	for _, tc := range cases {
		k := tc.keyBytes()
		pa, nm, ok := decodeRecordKey(k)
		require.True(t, ok)
		assert.Equal(t, tc.parentAnchor, pa)
		assert.Equal(t, tc.name, nm)

		v := encodeRecordValue(tc)
		got, err := decodeRecordValue(pa, nm, v)
		require.NoError(t, err)
		assert.Equal(t, tc, got)
	}

	// Rewinding mtime to year 1999 with a newer writeTsMs must strictly beat the older 2026 record.
	oldRec := &indexRecord{
		parentAnchor: rootAnchor,
		name:         "doc.txt",
		writeTsMs:    1000,
		opID:         op2,
		kind:         kindChunkedFile,
		mtimeMs:      time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli(),
	}
	rewoundRec := &indexRecord{
		parentAnchor: rootAnchor,
		name:         "doc.txt",
		writeTsMs:    1001,
		opID:         op1,
		kind:         kindChunkedFile,
		mtimeMs:      time.Date(1999, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli(),
	}
	assert.True(t, recordBeats(rewoundRec, oldRec))
	assert.False(t, recordBeats(oldRec, rewoundRec))
}

func TestSSTableLargeRangeReadAndBloomFilter(t *testing.T) {
	ctx := context.Background()

	// Build a large SSTable (> 256 KiB, spanning multiple 64 KiB Data Blocks) with 20 directories x 300 files.
	var records []*indexRecord
	anchors := make([]string, 20)
	for d := range 20 {
		anchors[d] = formatBase36Fixed(uint64(1000+d), anchorLen)
		records = append(records, &indexRecord{
			parentAnchor: rootAnchor,
			name:         fmt.Sprintf("dir_%02d", d),
			writeTsMs:    1700000000000 + int64(d),
			kind:         kindDir,
			mtimeMs:      1700000000000,
			anchor:       anchors[d],
		})
		for f := range 300 {
			fid := formatBase36Fixed(uint64(d*10000+f+1), fileIDLen)
			// Generate high-entropy ~128B names (similar to crypt-encrypted names) so zstd SSTable exceeds 256 KiB.
			h1 := sha256.Sum256([]byte(fmt.Sprintf("k1-%d-%d", d, f)))
			h2 := sha256.Sum256([]byte(fmt.Sprintf("k2-%d-%d", d, f)))
			name := fmt.Sprintf("%x%x", h1, h2)
			records = append(records, &indexRecord{
				parentAnchor: anchors[d],
				name:         name,
				writeTsMs:    1700000001000 + int64(f),
				kind:         kindChunkedFile,
				mtimeMs:      1700000001000,
				fileID:       fid,
				size:         int64(f + 1),
				chunkSize:    defaultChunkSize,
			})
		}
	}

	sstBytes, err := buildSSTable(records)
	require.NoError(t, err)
	require.Greater(t, len(sstBytes), sstSmallFileThreshold, "SSTable must exceed small-file threshold to exercise Range GETs")

	base, err := fs.NewFs(ctx, ":memory:cs-large-sst")
	require.NoError(t, err)
	spy := &rangeFaultFs{Fs: base}

	sstName := formatRangeCompactName(0, 5, time.Now().UTC().UnixMilli(), "abc123")
	sstObj, err := base.Put(ctx, bytes.NewReader(sstBytes), object.NewStaticObjectInfo(idxDir+"/"+sstName, time.Now().UTC(), int64(len(sstBytes)), true, nil, nil))
	require.NoError(t, err)

	opt := Options{
		IndexCacheDir:     "off",
		IndexMemCacheSize: 16 * 1024 * 1024,
		IndexRefreshTime:  fs.Duration(time.Minute),
	}
	store := getSharedIndexStore(spy, opt)
	info := idxObjInfo{
		kind:    idxKindRange,
		name:    sstName,
		epoch:   0,
		epochTo: 5,
		obj:     &rangeFaultObject{Object: sstObj, parent: spy},
		size:    int64(len(sstBytes)),
	}

	// Open large SSTable: should use Tail Prefetch Range GET, not download entire file.
	h, err := store.openSSTable(ctx, info)
	require.NoError(t, err)
	assert.Nil(t, h.fullData)
	assert.Greater(t, len(h.blocks), 3)
	assert.GreaterOrEqual(t, spy.rangeCalls.Load(), int64(1))
	bytesAfterOpen := spy.bytesRead.Load()
	assert.Less(t, bytesAfterOpen, int64(len(sstBytes)), "opening large SSTable should not download the whole file")

	// Bloom filter rejects nonexistent key with 0 additional Range GETs.
	rangeCallsBeforeMiss := spy.rangeCalls.Load()
	missRec, err := store.sstGet(ctx, h, encodeRecordKey(anchors[5], "definitely_not_here.dat"))
	require.NoError(t, err)
	assert.Nil(t, missRec)
	assert.Equal(t, rangeCallsBeforeMiss, spy.rangeCalls.Load(), "bloom filter should prevent Range GET on absent key")

	// Scan a single directory prefix: should only Range GET the 1-2 blocks covering anchors[7].
	rangeCallsBeforeScan := spy.rangeCalls.Load()
	dir7Recs, err := store.sstScanPrefix(ctx, h, anchorPrefix(anchors[7]))
	require.NoError(t, err)
	assert.Len(t, dir7Recs, 300)
	rangeCallsForDir7 := spy.rangeCalls.Load() - rangeCallsBeforeScan
	assert.LessOrEqual(t, rangeCallsForDir7, int64(2), "single dir scan should touch at most 2 blocks")
	assert.Less(t, spy.bytesRead.Load(), int64(len(sstBytes)), "total bytes read must stay strictly below full SSTable size")

	// Corrupt CRC detection test.
	corrupted := append([]byte(nil), sstBytes...)
	corrupted[sstHeaderSize+10] ^= 0xFF
	_, err = decodeDataBlock(corrupted[h.blocks[0].offset : h.blocks[0].offset+uint64(h.blocks[0].length)])
	require.Error(t, err)
	assert.Contains(t, err.Error(), "crc32c mismatch")
}

func TestConfigValidation(t *testing.T) {
	ctx := context.Background()

	_, err := NewFs(ctx, "cs", "", configmap.Simple{})
	require.Error(t, err)

	_, err = NewFs(ctx, "cs", "", configmap.Simple{"remote": "cs:sub"})
	require.Error(t, err)

	_, err = NewFs(ctx, "cs", "", configmap.Simple{
		"meta_remote":  ":memory:cs-overlap-test",
		"chunk_remote": ":memory:cs-overlap-test/sub",
	})
	require.Error(t, err)

	_, err = NewFs(ctx, "cs", "", configmap.Simple{
		"remote":     ":memory:cs-bad-size",
		"chunk_size": "0",
	})
	require.Error(t, err)

	_, err = NewFs(ctx, "cs", "", configmap.Simple{
		"remote":              ":memory:cs-bad-epoch",
		"epoch_advance_count": "0",
	})
	require.Error(t, err)
}

func TestMultiWriterConcurrencyAndCompaction(t *testing.T) {
	ctx := context.Background()
	metaName := ":memory:cs-multiwriter-meta"
	chunkName := ":memory:cs-multiwriter-chunks"

	// Create two independent Fs instances with separate disk cache keys so they have separate indexStore instances.
	fA := newTestFs(t, "csA", "", map[string]string{
		"meta_remote":         metaName,
		"chunk_remote":        chunkName,
		"chunk_size":          "256B",
		"index_refresh_time":  "0s",
		"index_cache_dir":     filepath.Join(t.TempDir(), "cacheA"),
		"auto_compact":        "false",
		"epoch_advance_count": "5",
		"epoch_settle_time":   "0s",
	})
	fB := newTestFs(t, "csB", "", map[string]string{
		"meta_remote":         metaName,
		"chunk_remote":        chunkName,
		"chunk_size":          "256B",
		"index_refresh_time":  "0s",
		"index_cache_dir":     filepath.Join(t.TempDir(), "cacheB"),
		"auto_compact":        "false",
		"epoch_advance_count": "5",
		"epoch_settle_time":   "0s",
	})
	require.NotSame(t, fA.store, fB.store, "simulated clients must not share in-memory store")

	// Concurrent writes from both clients into the same directory.
	var wg sync.WaitGroup
	for i := range 10 {
		wg.Add(2)
		go func(idx int) {
			defer wg.Done()
			name := fmt.Sprintf("shared/a_%02d.txt", idx)
			body := fmt.Sprintf("from-A-%02d", idx)
			_, err := fA.Put(ctx, strings.NewReader(body), object.NewStaticObjectInfo(name, time.Now().UTC(), int64(len(body)), true, nil, nil))
			assert.NoError(t, err)
		}(i)
		go func(idx int) {
			defer wg.Done()
			name := fmt.Sprintf("shared/b_%02d.txt", idx)
			body := fmt.Sprintf("from-B-%02d", idx)
			_, err := fB.Put(ctx, strings.NewReader(body), object.NewStaticObjectInfo(name, time.Now().UTC(), int64(len(body)), true, nil, nil))
			assert.NoError(t, err)
		}(i)
	}
	wg.Wait()

	// Both clients must see all 20 files without lost updates.
	entriesA, err := fA.List(ctx, "shared")
	require.NoError(t, err)
	assert.Len(t, entriesA, 20)

	entriesB, err := fB.List(ctx, "shared")
	require.NoError(t, err)
	assert.Len(t, entriesB, 20)

	// Force compaction via backend command and verify active SSTable set collapses to 1 xr~.
	rawRes, err := fA.Command(ctx, "compact", nil, map[string]string{"force": "true"})
	require.NoError(t, err)
	compRes := rawRes.(*CompactResult)
	assert.Greater(t, compRes.ActiveBefore, 1)
	assert.Equal(t, 1, compRes.ActiveAfter)
	assert.GreaterOrEqual(t, compRes.RangeCompacts, 1)

	// Client B reads after compaction and still sees all 20 files with exact payloads.
	entriesBAfter, err := fB.List(ctx, "shared")
	require.NoError(t, err)
	assert.Len(t, entriesBAfter, 20)

	obj, err := fB.NewObject(ctx, "shared/a_07.txt")
	require.NoError(t, err)
	rc, err := obj.Open(ctx)
	require.NoError(t, err)
	data, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.NoError(t, rc.Close())
	assert.Equal(t, "from-A-07", string(data))
}

func TestHotColdMetadataLazyLoadingAndMtimeRewind(t *testing.T) {
	ctx := context.Background()
	baseMeta, err := fs.NewFs(ctx, ":memory:cs-hotcold-meta")
	require.NoError(t, err)
	spyMeta := &rangeFaultFs{Fs: baseMeta}
	chunkFs, err := fs.NewFs(ctx, ":memory:cs-hotcold-chunks")
	require.NoError(t, err)

	opt := Options{
		ChunkSize:         512,
		UploadConcurrency: 2,
		IndexCacheDir:     "off",
		IndexMemCacheSize: 8 * 1024 * 1024,
		IndexRefreshTime:  fs.Duration(time.Minute),
		EpochAdvanceCount: 20,
		EpochAdvanceSize:  defaultEpochAdvanceSize,
	}
	store := getSharedIndexStore(spyMeta, opt)
	require.NoError(t, store.ensureRangeVerified(ctx))
	f := &Fs{
		name:    "csHotCold",
		opt:     opt,
		metaFs:  spyMeta,
		chunkFs: chunkFs,
		store:   store,
	}

	// 1. Put file with mtime only -> no ext/ object created.
	mt1 := time.Date(2025, 4, 5, 6, 7, 8, 321000000, time.UTC)
	obj1, err := f.Put(ctx, strings.NewReader("hello"), object.NewStaticObjectInfo("plain.txt", mt1, 5, true, nil, nil))
	require.NoError(t, err)
	assert.Equal(t, mt1, obj1.ModTime(ctx))

	// 2. Put file with custom user metadata -> cold ext/ object created.
	mctx, ci := fs.AddConfig(ctx)
	ci.Metadata = true
	metaOpt := fs.MetadataOption{"potato": "jersey", "custom-key": "val1"}
	obj2, err := f.Put(mctx, strings.NewReader("world"), object.NewStaticObjectInfo("rich.txt", mt1, 5, true, nil, nil), metaOpt)
	require.NoError(t, err)

	// 3. List must NOT read ext/ at all (0 cold metadata opens).
	spyMeta.extOpens.Store(0)
	entries, err := f.List(ctx, "")
	require.NoError(t, err)
	assert.Len(t, entries, 2)
	assert.Equal(t, int64(0), spyMeta.extOpens.Load(), "List must not load cold ext metadata")

	// 4. Calling Metadata() on plain.txt performs 0 ext opens.
	plainMeta, err := obj1.(*Object).Metadata(ctx)
	require.NoError(t, err)
	assert.Equal(t, mt1.Format(time.RFC3339Nano), plainMeta["mtime"])
	assert.Equal(t, int64(0), spyMeta.extOpens.Load())

	// 5. Evict extMetaCache and call Metadata() on rich.txt -> lazily fetches ext/ once.
	store.extMetaCache.Purge()
	richMeta, err := obj2.(*Object).Metadata(ctx)
	require.NoError(t, err)
	assert.Equal(t, "jersey", richMeta["potato"])
	assert.Equal(t, "val1", richMeta["custom-key"])
	assert.Equal(t, int64(1), spyMeta.extOpens.Load())

	// 6. Rewind file mtime to 1999 -> persists across fresh NewObject and never reverts.
	mtOld := time.Date(1999, 12, 31, 23, 59, 59, 500000000, time.UTC)
	require.NoError(t, obj2.SetModTime(ctx, mtOld))
	reloaded, err := f.NewObject(ctx, "rich.txt")
	require.NoError(t, err)
	assert.Equal(t, mtOld, reloaded.ModTime(ctx))
}

func TestSubdirectoryMountAndScopedChangeNotify(t *testing.T) {
	ctx := context.Background()
	metaName := ":memory:cs-submount-meta"
	chunkName := ":memory:cs-submount-chunks"

	rootFs := newTestFs(t, "csRoot", "", map[string]string{
		"meta_remote":        metaName,
		"chunk_remote":       chunkName,
		"chunk_size":         "512B",
		"index_refresh_time": "0s",
	})
	require.NoError(t, rootFs.Mkdir(ctx, "movies/2026"))
	require.NoError(t, rootFs.Mkdir(ctx, "other"))
	_, err := rootFs.Put(ctx, strings.NewReader("clip"), object.NewStaticObjectInfo("movies/2026/a.mp4", time.Now().UTC(), 4, true, nil, nil))
	require.NoError(t, err)
	_, err = rootFs.Put(ctx, strings.NewReader("doc"), object.NewStaticObjectInfo("other/b.txt", time.Now().UTC(), 3, true, nil, nil))
	require.NoError(t, err)

	// Mount subdirectory movies/2026 directly.
	subFs := newTestFs(t, "csSub", "movies/2026", map[string]string{
		"meta_remote":        metaName,
		"chunk_remote":       chunkName,
		"chunk_size":         "512B",
		"index_refresh_time": "0s",
	})
	entries, err := subFs.List(ctx, "")
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.Equal(t, "a.mp4", entries[0].Remote())

	// Start ChangeNotify on subFs; writes to other/ must NOT leak, writes under movies/2026 must arrive with trimmed relative paths.
	var mu sync.Mutex
	seen := map[string]fs.EntryType{}
	pollCh := make(chan time.Duration, 1)
	subFs.ChangeNotify(ctx, func(p string, et fs.EntryType) {
		mu.Lock()
		seen[p] = et
		mu.Unlock()
	}, pollCh)
	defer close(pollCh)
	pollCh <- 30 * time.Millisecond

	_, err = rootFs.Put(ctx, strings.NewReader("ignored"), object.NewStaticObjectInfo("other/ignored.txt", time.Now().UTC(), 7, true, nil, nil))
	require.NoError(t, err)
	_, err = rootFs.Put(ctx, strings.NewReader("newclip"), object.NewStaticObjectInfo("movies/2026/sub/c.mp4", time.Now().UTC(), 7, true, nil, nil))
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		_, ok := seen["sub/c.mp4"]
		return ok
	}, 2*time.Second, 20*time.Millisecond)

	mu.Lock()
	_, leaked := seen["other/ignored.txt"]
	_, leaked2 := seen["ignored.txt"]
	mu.Unlock()
	assert.False(t, leaked)
	assert.False(t, leaked2)
}

func TestLongNamesMoveSetModTimeAndGC(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	f := newTestFs(t, "csLongNameGC", "", map[string]string{
		"meta_remote":        filepath.Join(tmp, "meta"),
		"chunk_remote":       filepath.Join(tmp, "chunks"),
		"chunk_size":         "256B",
		"index_refresh_time": "0s",
		"auto_compact":       "false",
	})

	// 420-byte ASCII filename exceeds local 255-byte limit, yet works cleanly with strict meta/data separation.
	longName := strings.Repeat("a", 410) + ".txt"
	mt1 := time.Date(2026, 3, 4, 5, 6, 7, 100000000, time.UTC)
	obj, err := f.Put(ctx, strings.NewReader("small-chunk-body"), object.NewStaticObjectInfo(longName, mt1, 16, true, nil, nil))
	require.NoError(t, err)

	// SetModTime and Move must preserve data and update mtime without rewriting chunk payload.
	mt2 := time.Date(2020, 1, 2, 3, 4, 5, 900000000, time.UTC)
	require.NoError(t, obj.SetModTime(ctx, mt2))
	movedObj, err := f.Move(ctx, obj, "short.txt")
	require.NoError(t, err)
	assert.Equal(t, mt2, movedObj.ModTime(ctx))
	rc, err := movedObj.Open(ctx)
	require.NoError(t, err)
	got, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.NoError(t, rc.Close())
	assert.Equal(t, "small-chunk-body", string(got))

	// Put a multi-chunk file (> 256B) and plant orphan chunk and orphan ext objects.
	big := bytes.Repeat([]byte("Z"), 600)
	_, err = f.Put(ctx, bytes.NewReader(big), object.NewStaticObjectInfo("big.bin", mt1, int64(len(big)), true, nil, nil))
	require.NoError(t, err)

	orphanChunkID := "aaaaaaaaaaaaaaaa"
	_, err = f.chunkFs.Put(ctx, strings.NewReader("orphan"), object.NewStaticObjectInfo(chunkObjectPath(orphanChunkID, 0), time.Now().Add(-48*time.Hour), 6, true, nil, nil))
	require.NoError(t, err)
	orphanExtID := "cccccccccccccccc"
	_, err = f.metaFs.Put(ctx, strings.NewReader("orphan"), object.NewStaticObjectInfo(extObjectPath(orphanExtID), time.Now().Add(-48*time.Hour), 6, true, nil, nil))
	require.NoError(t, err)

	// Compact then run GC dry-run & real run.
	_, err = f.Command(ctx, "compact", nil, map[string]string{"force": "true"})
	require.NoError(t, err)

	dryRaw, err := f.Command(ctx, "gc", nil, map[string]string{"dry-run": "true", "grace-period": "0s"})
	require.NoError(t, err)
	dryRes := dryRaw.(*GCResult)
	assert.True(t, dryRes.DryRun)
	assert.Equal(t, 2, dryRes.ActiveFiles)
	assert.Equal(t, 1, dryRes.CleanedOrphanChunks)
	assert.Equal(t, 1, dryRes.CleanedOrphanExtMeta)
	assert.GreaterOrEqual(t, dryRes.CleanedIndexBlobs, 1)

	realRaw, err := f.Command(ctx, "gc", nil, map[string]string{"dry-run": "false", "grace-period": "0s"})
	require.NoError(t, err)
	realRes := realRaw.(*GCResult)
	assert.False(t, realRes.DryRun)
	assert.Equal(t, 1, realRes.CleanedOrphanChunks)
	assert.Equal(t, 1, realRes.CleanedOrphanExtMeta)

	// Active files must remain completely readable after GC.
	oBig, err := f.NewObject(ctx, "big.bin")
	require.NoError(t, err)
	rc, err = oBig.Open(ctx)
	require.NoError(t, err)
	gotBig, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.NoError(t, rc.Close())
	assert.Equal(t, big, gotBig)
}

func TestShortEOFUploadLeavesNoOrphanOrMetadata(t *testing.T) {
	ctx := context.Background()
	f := newTestFs(t, "csShortEOF", "", map[string]string{
		"remote":     ":memory:cs-short-eof",
		"chunk_size": "128B",
	})

	_, err := f.Put(ctx, strings.NewReader("too short"), object.NewStaticObjectInfo("broken.bin", time.Now().UTC(), 500, true, nil, nil))
	require.Error(t, err)

	_, err = f.NewObject(ctx, "broken.bin")
	assert.ErrorIs(t, err, fs.ErrorObjectNotFound)

	entries, err := f.List(ctx, "")
	require.NoError(t, err)
	assert.Empty(t, entries)
}

func TestChunkRangeSeekMultiBucket(t *testing.T) {
	ctx := context.Background()
	f := newTestFs(t, "csMultiBkt", "", map[string]string{
		"remote":             ":memory:cs-multibucket",
		"chunk_size":         "16B",
		"upload_concurrency": "4",
	})

	// 260 chunks * 16B = 4160 bytes -> spans bucket 0000 (0..255) and bucket 0001 (256..259).
	payload := make([]byte, 260*16+7)
	for i := range payload {
		payload[i] = byte((i * 37) % 251)
	}
	obj, err := f.Put(ctx, bytes.NewReader(payload), object.NewStaticObjectInfo("multi.bin", time.Now().UTC(), int64(len(payload)), true, nil, nil))
	require.NoError(t, err)

	rc, err := obj.Open(ctx)
	require.NoError(t, err)
	defer func() { _ = rc.Close() }()

	rs := rc.(fs.RangeSeeker)
	pos, err := rs.RangeSeek(ctx, 255*16+5, io.SeekStart, 40)
	require.NoError(t, err)
	assert.Equal(t, int64(255*16+5), pos)

	got, err := io.ReadAll(rc)
	require.NoError(t, err)
	assert.Equal(t, payload[255*16+5:255*16+45], got)
}

func TestWriteMicroBatching(t *testing.T) {
	ctx := context.Background()
	f := newTestFs(t, "csBatch", "", map[string]string{
		"remote":             ":memory:cs-batch-test",
		"chunk_size":         "256B",
		"write_batch_window": "40ms",
		"auto_compact":       "false",
	})
	defer func() { _ = f.Shutdown(ctx) }()

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			name := fmt.Sprintf("f%02d.txt", idx)
			_, err := f.Put(ctx, strings.NewReader("v"), object.NewStaticObjectInfo(name, time.Now().UTC(), 1, true, nil, nil))
			assert.NoError(t, err)
		}(i)
	}
	wg.Wait()

	entries, err := f.List(ctx, "")
	require.NoError(t, err)
	assert.Len(t, entries, 8)

	// Coalesced batch should create far fewer than 8 delta SSTables.
	idxEntries, err := f.metaFs.List(ctx, idxDir)
	require.NoError(t, err)
	deltaCount := 0
	for _, e := range idxEntries {
		if strings.HasPrefix(filepath.Base(e.Remote()), "n~") {
			deltaCount++
		}
	}
	assert.GreaterOrEqual(t, deltaCount, 1)
	assert.Less(t, deltaCount, 8)
}

func TestAnchorUniquenessAcrossDirMoveAndRecreate(t *testing.T) {
	ctx := context.Background()
	f := newTestFs(t, "csAnchorUniq", "", map[string]string{
		"remote":             ":memory:cs-anchor-uniq",
		"chunk_size":         "256B",
		"index_refresh_time": "0s",
	})

	// 1. Cross-parent DirMove of an EMPTY directory, then recreate original name.
	require.NoError(t, f.Mkdir(ctx, "x/a"))
	require.NoError(t, f.Mkdir(ctx, "y"))
	origAnchor, err := f.resolveDirAnchor(ctx, "x/a")
	require.NoError(t, err)
	assert.Len(t, origAnchor, anchorLen)

	require.NoError(t, f.DirMove(ctx, f, "x/a", "y/moved_a"))
	require.NoError(t, f.Mkdir(ctx, "x/a"))
	newAnchor, err := f.resolveDirAnchor(ctx, "x/a")
	require.NoError(t, err)
	assert.NotEqual(t, origAnchor, newAnchor, "recreated directory after cross-parent DirMove must get a fresh anchor")

	// Write separate files to both directories and verify complete isolation.
	_, err = f.Put(ctx, strings.NewReader("in-moved"), object.NewStaticObjectInfo("y/moved_a/m.txt", time.Now().UTC(), 8, true, nil, nil))
	require.NoError(t, err)
	_, err = f.Put(ctx, strings.NewReader("in-new"), object.NewStaticObjectInfo("x/a/n.txt", time.Now().UTC(), 6, true, nil, nil))
	require.NoError(t, err)

	eMoved, err := f.List(ctx, "y/moved_a")
	require.NoError(t, err)
	require.Len(t, eMoved, 1)
	assert.Equal(t, "y/moved_a/m.txt", eMoved[0].Remote())

	eNew, err := f.List(ctx, "x/a")
	require.NoError(t, err)
	require.Len(t, eNew, 1)
	assert.Equal(t, "x/a/n.txt", eNew[0].Remote())

	// 2. Rmdir + concurrent orphan child under old anchor must NOT resurrect when recreating same directory.
	require.NoError(t, f.Mkdir(ctx, "z"))
	zOldAnchor, err := f.resolveDirAnchor(ctx, "z")
	require.NoError(t, err)
	require.NoError(t, f.Rmdir(ctx, "z"))

	// Simulate late concurrent write landing under old z anchor after Rmdir.
	require.NoError(t, f.store.commitRecords(ctx, []*indexRecord{{
		parentAnchor: zOldAnchor,
		name:         "ghost.txt",
		kind:         kindChunkedFile,
		mtimeMs:      time.Now().UTC().UnixMilli(),
		fileID:       "1111111111111111",
		size:         5,
		chunkSize:    256,
	}}))

	require.NoError(t, f.Mkdir(ctx, "z"))
	zNewAnchor, err := f.resolveDirAnchor(ctx, "z")
	require.NoError(t, err)
	assert.NotEqual(t, zOldAnchor, zNewAnchor)
	zEntries, err := f.List(ctx, "z")
	require.NoError(t, err)
	assert.Empty(t, zEntries, "recreated directory must not resurrect concurrent orphan children")
}

func TestCompactionContinuesAfterMarkerPrune(t *testing.T) {
	ctx := context.Background()
	f := newTestFs(t, "csCompactAfterPrune", "", map[string]string{
		"remote":              ":memory:cs-compact-after-prune",
		"chunk_size":          "256B",
		"index_refresh_time":  "0s",
		"auto_compact":        "false",
		"epoch_advance_count": "2",
		"epoch_settle_time":   "0s",
	})

	_, err := f.Put(ctx, strings.NewReader("v1"), object.NewStaticObjectInfo("f1.txt", time.Now().UTC(), 2, true, nil, nil))
	require.NoError(t, err)
	_, err = f.Command(ctx, "compact", nil, map[string]string{"force": "true"})
	require.NoError(t, err)

	// Explicitly prune superseded index blobs (including old e~00000001 marker if eligible) and delete e~00000001.
	_, err = f.store.pruneSupersededIdxBlobs(ctx, 0, false)
	require.NoError(t, err)
	idxEntries, err := f.metaFs.List(ctx, idxDir)
	require.NoError(t, err)
	for _, e := range idxEntries {
		if obj, ok := e.(fs.Object); ok && strings.HasPrefix(filepath.Base(obj.Remote()), "e~00000001~") {
			require.NoError(t, obj.Remove(ctx))
		}
	}

	// Write new deltas in epoch 2 and manually write markers e~3 and e~4 so epoch 2 becomes settled.
	_, err = f.Put(ctx, strings.NewReader("v2"), object.NewStaticObjectInfo("f2.txt", time.Now().UTC(), 2, true, nil, nil))
	require.NoError(t, err)
	_, err = f.Put(ctx, strings.NewReader("v3"), object.NewStaticObjectInfo("f3.txt", time.Now().UTC(), 2, true, nil, nil))
	require.NoError(t, err)
	require.NoError(t, f.store.writeEpochMarker(ctx, 3))
	require.NoError(t, f.store.writeEpochMarker(ctx, 4))

	// Non-force compaction must NOT stall even though e~1 was deleted!
	res, err := f.store.runCompaction(ctx, false)
	require.NoError(t, err)
	assert.GreaterOrEqual(t, res.SingleCompacts, 1, "non-force compaction must still settle and compact epoch 2 after e~1 is pruned")

	for _, name := range []string{"f1.txt", "f2.txt", "f3.txt"} {
		_, err := f.NewObject(ctx, name)
		assert.NoError(t, err, "missing %s after post-prune compaction", name)
	}
}

type blockingListFs struct {
	fs.Fs
	blockOnce    atomic.Bool
	entered      chan struct{}
	release      chan struct{}
	failIdxNotFn atomic.Bool
}

func (b *blockingListFs) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	if dir == idxDir && b.failIdxNotFn.Load() {
		return nil, fs.ErrorDirNotFound
	}
	if dir == idxDir && b.blockOnce.CompareAndSwap(true, false) {
		entries, err := b.Fs.List(ctx, dir)
		close(b.entered)
		<-b.release
		return entries, err
	}
	return b.Fs.List(ctx, dir)
}

func TestConcurrentRefreshPreservesReadYourOwnWritesAndMissingIdxGuard(t *testing.T) {
	ctx := context.Background()
	baseMeta, err := fs.NewFs(ctx, ":memory:cs-refresh-race-meta")
	require.NoError(t, err)
	chunkFs, err := fs.NewFs(ctx, ":memory:cs-refresh-race-chunks")
	require.NoError(t, err)

	blk := &blockingListFs{
		Fs:      baseMeta,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}

	opt := Options{
		ChunkSize:         512,
		UploadConcurrency: 2,
		IndexCacheDir:     "off",
		IndexMemCacheSize: 8 * 1024 * 1024,
		IndexRefreshTime:  fs.Duration(time.Minute),
		EpochAdvanceCount: 20,
		EpochAdvanceSize:  defaultEpochAdvanceSize,
	}
	store := getSharedIndexStore(blk, opt)
	require.NoError(t, store.ensureRangeVerified(ctx))
	f := &Fs{name: "csRace", opt: opt, metaFs: blk, chunkFs: chunkFs, store: store}

	// Seed initial file so idx/ is non-empty.
	_, err = f.Put(ctx, strings.NewReader("init"), object.NewStaticObjectInfo("init.txt", time.Now().UTC(), 4, true, nil, nil))
	require.NoError(t, err)

	// Start a refresh that captures the pre-Put snapshot and pauses before applying it.
	blk.blockOnce.Store(true)
	refreshDone := make(chan error, 1)
	go func() {
		refreshDone <- store.refreshIdx(ctx, true)
	}()
	<-blk.entered

	// Commit a new file while the concurrent refresh is in flight.
	_, err = f.Put(ctx, strings.NewReader("fresh"), object.NewStaticObjectInfo("fresh.txt", time.Now().UTC(), 5, true, nil, nil))
	require.NoError(t, err)

	// Let the stale refresh finish; it must NOT erase fresh.txt from memory.
	close(blk.release)
	require.NoError(t, <-refreshDone)

	_, err = f.NewObject(ctx, "fresh.txt")
	require.NoError(t, err, "stale concurrent refreshIdx must not drop locally committed delta")

	// Transient ErrorDirNotFound on non-empty store must return error instead of resetting epoch to 0.
	blk.failIdxNotFn.Store(true)
	err = store.refreshIdx(ctx, true)
	require.Error(t, err)
	blk.failIdxNotFn.Store(false)
}

func TestStaleHandlesCannotResurrectOrRollback(t *testing.T) {
	ctx := context.Background()
	f := newTestFs(t, "csStale", "", map[string]string{
		"remote":             ":memory:cs-stale-handles",
		"chunk_size":         "256B",
		"index_refresh_time": "0s",
	})

	// 1. Stale Object after Move must not resurrect old path.
	mt1 := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	mt2 := time.Date(2026, 2, 2, 0, 0, 0, 0, time.UTC)
	staleObj, err := f.Put(ctx, strings.NewReader("v1"), object.NewStaticObjectInfo("a.txt", mt1, 2, true, nil, nil))
	require.NoError(t, err)

	_, err = f.Move(ctx, staleObj, "b.txt")
	require.NoError(t, err)

	assert.ErrorIs(t, staleObj.SetModTime(ctx, mt2), fs.ErrorObjectNotFound)
	assert.ErrorIs(t, staleObj.(*Object).SetMetadata(ctx, fs.Metadata{"potato": "x"}), fs.ErrorObjectNotFound)
	assert.ErrorIs(t, staleObj.Remove(ctx), fs.ErrorObjectNotFound)
	_, err = f.NewObject(ctx, "a.txt")
	assert.ErrorIs(t, err, fs.ErrorObjectNotFound, "old path must not be resurrected")

	// 2. Stale Object after concurrent overwrite must not roll back content to v1.
	staleV1, err := f.Put(ctx, strings.NewReader("version-1"), object.NewStaticObjectInfo("c.txt", mt1, 9, true, nil, nil))
	require.NoError(t, err)
	_, err = f.Put(ctx, strings.NewReader("version-2-longer"), object.NewStaticObjectInfo("c.txt", mt1, 16, true, nil, nil))
	require.NoError(t, err)

	require.NoError(t, staleV1.SetModTime(ctx, mt2))
	curObj, err := f.NewObject(ctx, "c.txt")
	require.NoError(t, err)
	assert.Equal(t, int64(16), curObj.Size())
	assert.Equal(t, mt2, curObj.ModTime(ctx))
	rc, err := curObj.Open(ctx)
	require.NoError(t, err)
	body, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.NoError(t, rc.Close())
	assert.Equal(t, "version-2-longer", string(body))

	// 3. Stale Directory after DirMove must not resurrect old directory.
	require.NoError(t, f.Mkdir(ctx, "d1"))
	entries, err := f.List(ctx, "")
	require.NoError(t, err)
	var staleDir *Directory
	for _, e := range entries {
		if d, ok := e.(*Directory); ok && d.Remote() == "d1" {
			staleDir = d
		}
	}
	require.NotNil(t, staleDir)
	require.NoError(t, f.DirMove(ctx, f, "d1", "d2"))
	assert.ErrorIs(t, staleDir.SetModTime(ctx, mt2), fs.ErrorDirNotFound)
	assert.ErrorIs(t, staleDir.SetMetadata(ctx, fs.Metadata{"k": "v"}), fs.ErrorDirNotFound)

	// 4. Root Directory SetMetadata must fail cleanly without leaking ext objects.
	rootDir := &Directory{fs: f, remote: "", anchor: rootAnchor}
	assert.ErrorIs(t, rootDir.SetMetadata(ctx, fs.Metadata{"leak": "no"}), fs.ErrorDirNotFound)
	extList, err := f.metaFs.List(ctx, extDir)
	if err == nil {
		assert.Empty(t, extList, "root SetMetadata must not leak cold ext objects")
	}
}

func TestMicroBatchSameKeyLastWriteWins(t *testing.T) {
	ctx := context.Background()
	f := newTestFs(t, "csBatchOrder", "", map[string]string{
		"remote":             ":memory:cs-batch-order",
		"chunk_size":         "256B",
		"write_batch_window": "50ms",
		"auto_compact":       "false",
	})
	defer func() { _ = f.Shutdown(ctx) }()

	// Directly submit two records for the same key in one flushCommitBatch call: later record must win.
	r1 := &indexRecord{
		parentAnchor: rootAnchor,
		name:         "same.txt",
		kind:         kindChunkedFile,
		mtimeMs:      1000,
		fileID:       "1111111111111111",
		size:         10,
		chunkSize:    256,
	}
	r2 := &indexRecord{
		parentAnchor: rootAnchor,
		name:         "same.txt",
		kind:         kindChunkedFile,
		mtimeMs:      2000,
		fileID:       "2222222222222222",
		size:         20,
		chunkSize:    256,
	}
	require.NoError(t, f.store.flushCommitBatch(ctx, []*indexRecord{r1, r2}))

	got, err := f.store.getRecord(ctx, rootAnchor, "same.txt")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, "2222222222222222", got.fileID, "later record in batch must beat earlier record")
	assert.Equal(t, int64(20), got.size)
}

type failingChunkListFs struct {
	fs.Fs
	failPrefix string
}

func (f *failingChunkListFs) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	if f.failPrefix != "" && strings.HasPrefix(dir, f.failPrefix) {
		return nil, errors.New("transient chunk list failure")
	}
	return f.Fs.List(ctx, dir)
}

func TestDeferredChunkDeleteAndGCListErrorSafety(t *testing.T) {
	ctx := context.Background()
	baseMeta, err := fs.NewFs(ctx, ":memory:cs-defer-meta")
	require.NoError(t, err)
	baseChunk, err := fs.NewFs(ctx, ":memory:cs-defer-chunks")
	require.NoError(t, err)
	faultChunk := &failingChunkListFs{Fs: baseChunk}

	opt := Options{
		ChunkSize:         64,
		UploadConcurrency: 2,
		IndexCacheDir:     "off",
		IndexMemCacheSize: 8 * 1024 * 1024,
		IndexRefreshTime:  fs.Duration(0),
		EpochAdvanceCount: 20,
		EpochAdvanceSize:  defaultEpochAdvanceSize,
		EagerChunkDelete:  false,
	}
	store := getSharedIndexStore(baseMeta, opt)
	require.NoError(t, store.ensureRangeVerified(ctx))
	f := &Fs{name: "csDefer", opt: opt, metaFs: baseMeta, chunkFs: faultChunk, store: store}

	// Open a multi-chunk reader, read chunk 0, then concurrently Remove the file;
	// remaining chunks must remain readable until GC.
	payload := bytes.Repeat([]byte("ABCDEFGH"), 32) // 256B = 4 chunks of 64B
	obj, err := f.Put(ctx, bytes.NewReader(payload), object.NewStaticObjectInfo("stream.bin", time.Now().UTC(), int64(len(payload)), true, nil, nil))
	require.NoError(t, err)
	origFileID := obj.(*Object).fileID

	rc, err := obj.Open(ctx)
	require.NoError(t, err)
	head := make([]byte, 32)
	_, err = io.ReadFull(rc, head)
	require.NoError(t, err)
	assert.Equal(t, payload[:32], head)

	require.NoError(t, obj.Remove(ctx))

	rest, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.NoError(t, rc.Close())
	assert.Equal(t, payload[32:], rest, "in-flight reader must not fail when file is removed")

	// Simulate List error on origFileID's chunk dir during GC -> GC must skip instead of deleting!
	faultChunk.failPrefix = chunkFileDir(origFileID)
	gcRaw, err := f.Command(ctx, "gc", nil, map[string]string{"dry-run": "false", "grace-period": "0s"})
	require.NoError(t, err)
	assert.Equal(t, 0, gcRaw.(*GCResult).CleanedOrphanChunks, "GC must not delete orphan chunk dir when List fails")

	// Clear List error -> GC now cleans the orphan chunk dir cleanly.
	faultChunk.failPrefix = ""
	gcRaw2, err := f.Command(ctx, "gc", nil, map[string]string{"dry-run": "false", "grace-period": "0s"})
	require.NoError(t, err)
	assert.Equal(t, 1, gcRaw2.(*GCResult).CleanedOrphanChunks)
}

func TestShardedRangeCompactionLateDeltaAndHLC(t *testing.T) {
	ctx := context.Background()
	f := newTestFs(t, "csSharded", "", map[string]string{
		"remote":              ":memory:cs-sharded-l2",
		"chunk_size":          "256B",
		"index_refresh_time":  "0s",
		"auto_compact":        "false",
		"epoch_advance_count": "20",
		"epoch_settle_time":   "0s",
	})

	// Insert 150 records with high-entropy names and force sharded L2 compaction with a small shard cap.
	var batch []*indexRecord
	for i := range 150 {
		h := sha256.Sum256([]byte(fmt.Sprintf("shard-entry-%d", i)))
		batch = append(batch, &indexRecord{
			parentAnchor: rootAnchor,
			name:         fmt.Sprintf("%x.bin", h),
			kind:         kindChunkedFile,
			mtimeMs:      1700000000000 + int64(i),
			fileID:       formatBase36Fixed(uint64(i+1), fileIDLen),
			size:         int64(i + 1),
			chunkSize:    256,
		})
	}
	require.NoError(t, f.store.commitRecords(ctx, batch))

	oldCap := sstMaxShardSize
	sstMaxShardSize = 4096
	defer func() { sstMaxShardSize = oldCap }()

	res, err := f.store.runCompaction(ctx, true)
	require.NoError(t, err)
	assert.GreaterOrEqual(t, res.RangeCompacts, 1)
	assert.Greater(t, res.ActiveAfter, 1, "expected multiple xr~ shards when exceeding sstMaxShardSize")

	entries, err := f.List(ctx, "")
	require.NoError(t, err)
	assert.Len(t, entries, 150)

	// Plant a late-arriving delta in epoch 0 with ModTime strictly after the xr~ shards;
	// computeActiveSet must NOT hide it!
	futureTs := time.Now().UTC().Add(10 * time.Second).UnixMilli()
	lateRec := &indexRecord{
		parentAnchor: rootAnchor,
		name:         "late-arriving.txt",
		writeTsMs:    futureTs,
		kind:         kindChunkedFile,
		mtimeMs:      futureTs,
		fileID:       "9999999999999999",
		size:         42,
		chunkSize:    256,
	}
	lateBytes, err := buildSSTable([]*indexRecord{lateRec})
	require.NoError(t, err)
	lateName := formatDeltaName(0, futureTs, "late01")
	_, err = f.metaFs.Put(ctx, bytes.NewReader(lateBytes), object.NewStaticObjectInfo(idxDir+"/"+lateName, time.Now().UTC().Add(10*time.Second), int64(len(lateBytes)), true, nil, nil))
	require.NoError(t, err)

	require.NoError(t, f.store.refreshIdx(ctx, true))
	gotLate, err := f.NewObject(ctx, "late-arriving.txt")
	require.NoError(t, err)
	assert.Equal(t, int64(42), gotLate.Size())

	// HLC watermark must have jumped past futureTs so next local write strictly beats it.
	nextTs := f.store.nextWriteTimestampMs()
	assert.Greater(t, nextTs, futureTs, "HLC watermark must advance past observed remote timestamps")
}

func TestChangeNotifyResyncOnCorruptDelta(t *testing.T) {
	ctx := context.Background()
	f := newTestFs(t, "csCNResync", "", map[string]string{
		"remote":             ":memory:cs-cn-resync",
		"chunk_size":         "256B",
		"index_refresh_time": "0s",
		"auto_compact":       "false",
	})

	state := &changeNotifyState{seenDeltas: make(map[string]struct{})}
	require.NoError(t, f.store.refreshIdx(ctx, true))
	f.seedChangeNotifyState(state)

	// Plant a corrupt n~ delta so openSSTable fails during poll.
	badName := formatDeltaName(0, time.Now().UTC().UnixMilli(), "bad001")
	_, err := f.metaFs.Put(ctx, strings.NewReader("not-an-sst"), object.NewStaticObjectInfo(idxDir+"/"+badName, time.Now().UTC(), 9, true, nil, nil))
	require.NoError(t, err)

	var notified []string
	f.pollIndexChanges(ctx, state, func(p string, et fs.EntryType) {
		if et == fs.EntryDirectory {
			notified = append(notified, p)
		}
	})
	assert.Contains(t, notified, "", "corrupt delta read failure must trigger full resync notification")
}

func TestCorruptRecordValidation(t *testing.T) {
	// Zero chunkSize must be rejected during decode instead of causing divide-by-zero later.
	badChunkSize := encodeRecordValue(&indexRecord{
		parentAnchor: rootAnchor,
		name:         "bad.bin",
		writeTsMs:    1000,
		kind:         kindChunkedFile,
		mtimeMs:      1000,
		fileID:       "1111111111111111",
		size:         100,
		chunkSize:    0,
	})
	_, err := decodeRecordValue(rootAnchor, "bad.bin", badChunkSize)
	require.Error(t, err)

	// Negative size must be rejected.
	badSize := encodeRecordValue(&indexRecord{
		parentAnchor: rootAnchor,
		name:         "bad2.bin",
		writeTsMs:    1000,
		kind:         kindChunkedFile,
		mtimeMs:      1000,
		fileID:       "1111111111111111",
		size:         -5,
		chunkSize:    256,
	})
	_, err = decodeRecordValue(rootAnchor, "bad2.bin", badSize)
	require.Error(t, err)

	// Invalid fileID chars must be rejected.
	badID := encodeRecordValue(&indexRecord{
		parentAnchor: rootAnchor,
		name:         "bad3.bin",
		writeTsMs:    1000,
		kind:         kindChunkedFile,
		mtimeMs:      1000,
		fileID:       "BAD!INVALID!ID!!",
		size:         10,
		chunkSize:    256,
	})
	_, err = decodeRecordValue(rootAnchor, "bad3.bin", badID)
	require.Error(t, err)
}

func TestSparseHighEpochComputeActiveSetAndCompact(t *testing.T) {
	const bigEpoch uint64 = 100_000_000
	tRange := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	tLate := tRange.Add(time.Minute)
	tCur := tLate.Add(time.Minute)

	rangeName := formatRangeShardName(0, bigEpoch, tRange.UnixMilli(), "grp001", 0, 1)
	lateName := formatDeltaName(50_000_000, tLate.UnixMilli(), "late01")
	curMarker := formatMarkerName(bigEpoch+2, tCur.UnixMilli(), "mrk001")
	curDelta := formatDeltaName(bigEpoch+2, tCur.UnixMilli(), "cur001")

	all := map[string]idxObjInfo{
		rangeName: {
			kind:       idxKindRange,
			name:       rangeName,
			epoch:      0,
			epochTo:    bigEpoch,
			tsMs:       tRange.UnixMilli(),
			groupID:    fmt.Sprintf("%08x~%08x~%s~grp001", 0, bigEpoch, formatBase36Fixed(uint64(tRange.UnixMilli()), eventTimestampWidth)),
			shardIdx:   0,
			shardTotal: 1,
		},
		lateName: {
			kind:    idxKindDelta,
			name:    lateName,
			epoch:   50_000_000,
			epochTo: 50_000_000,
			tsMs:    tLate.UnixMilli(),
		},
		curMarker: {
			kind:    idxKindMarker,
			name:    curMarker,
			epoch:   bigEpoch + 2,
			epochTo: bigEpoch + 2,
			tsMs:    tCur.UnixMilli(),
		},
		curDelta: {
			kind:    idxKindDelta,
			name:    curDelta,
			epoch:   bigEpoch + 2,
			epochTo: bigEpoch + 2,
			tsMs:    tCur.UnixMilli(),
		},
	}

	start := time.Now()
	curEp, active, markers := computeActiveSet(all)
	elapsed := time.Since(start)
	assert.Less(t, elapsed, time.Second, "computeActiveSet must be O(present epochs), not O(currentEpoch)")
	assert.Equal(t, bigEpoch+2, curEp)
	assert.Contains(t, markers, bigEpoch+2)
	names := make([]string, 0, len(active))
	for _, it := range active {
		names = append(names, it.name)
	}
	assert.ElementsMatch(t, []string{rangeName, lateName, curDelta}, names)

	// Verify force compaction with a huge 0..bigEpoch range also completes quickly without O(bigEpoch) loops.
	ctx := context.Background()
	f := newTestFs(t, "sparse-high-epoch", "", map[string]string{
		"remote":       ":memory:cs-sparse-high-epoch",
		"auto_compact": "false",
	})
	sstBytes, err := buildSSTable([]*indexRecord{{
		parentAnchor: rootAnchor,
		name:         "a.txt",
		writeTsMs:    tRange.UnixMilli(),
		kind:         kindChunkedFile,
		mtimeMs:      tRange.UnixMilli(),
		fileID:       "1111111111111111",
		size:         5,
		chunkSize:    64,
	}})
	require.NoError(t, err)
	f.store.ensureMetaDir(ctx, idxDir)
	for _, nm := range []string{rangeName, curMarker, curDelta} {
		data := sstBytes
		if nm == curMarker {
			data = nil
		}
		_, err := f.metaFs.Put(ctx, bytes.NewReader(data), object.NewStaticObjectInfo(idxDir+"/"+nm, tRange, int64(len(data)), true, nil, nil))
		require.NoError(t, err)
	}
	start = time.Now()
	_, err = f.store.runCompaction(ctx, true)
	require.NoError(t, err)
	assert.Less(t, time.Since(start), 2*time.Second, "runCompaction must not expand 0..bigEpoch linearly")
}

type modTimeCountFs struct {
	fs.Fs
	calls atomic.Int64
}

func (f *modTimeCountFs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	obj, err := f.Fs.Put(ctx, in, src, options...)
	if err != nil {
		return nil, err
	}
	return &modTimeCountObj{Object: obj, calls: &f.calls}, nil
}

func (f *modTimeCountFs) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	entries, err := f.Fs.List(ctx, dir)
	if err != nil {
		return nil, err
	}
	out := make(fs.DirEntries, len(entries))
	for i, e := range entries {
		if obj, ok := e.(fs.Object); ok {
			out[i] = &modTimeCountObj{Object: obj, calls: &f.calls}
		} else {
			out[i] = e
		}
	}
	return out, nil
}

type modTimeCountObj struct {
	fs.Object
	calls *atomic.Int64
}

func (o *modTimeCountObj) ModTime(ctx context.Context) time.Time {
	o.calls.Add(1)
	return o.Object.ModTime(ctx)
}

func TestParseIdxObjectNameZeroModTimeCalls(t *testing.T) {
	ctx := context.Background()
	memFs, err := fs.NewFs(ctx, ":memory:chunkstore-zero-modtime")
	require.NoError(t, err)
	now := time.Date(2026, 12, 2, 12, 0, 0, 123000000, time.UTC)
	tsMs := now.UnixMilli()

	cases := []struct {
		name     string
		wantKind idxObjKind
	}{
		{formatMarkerName(1, tsMs, "mrk001"), idxKindMarker},
		{formatDeltaName(1, tsMs, "dlt001"), idxKindDelta},
		{formatSingleCompactName(1, tsMs, "sgl001"), idxKindSingle},
		{formatRangeCompactName(0, 5, tsMs, "rng001"), idxKindRange},
		{formatRangeShardName(0, 5, tsMs, "shd001", 1, 3), idxKindRange},
	}

	var calls atomic.Int64
	for _, tc := range cases {
		obj, err := memFs.Put(ctx, bytes.NewReader(nil), object.NewStaticObjectInfo(tc.name, now, 0, true, nil, nil))
		require.NoError(t, err)
		info, ok := parseIdxObjectName(tc.name, &modTimeCountObj{Object: obj, calls: &calls})
		require.True(t, ok, "expected valid idx name %q", tc.name)
		assert.Equal(t, tc.wantKind, info.kind)
		assert.Equal(t, tsMs, info.tsMs)
		assert.Equal(t, tsMs, info.effectiveTime().UnixMilli())
	}
	assert.Equal(t, int64(0), calls.Load(), "parseIdxObjectName must never call obj.ModTime")

	// Timestamp-less names are rejected.
	for _, legacy := range []string{
		"e~00000001~abc123",
		"xs~00000001~abc123",
		"xr~00000000~00000005~abc123",
		"xr~00000000~00000005~abc123~0000~0002",
	} {
		_, ok := parseIdxObjectName(legacy, nil)
		assert.False(t, ok, "expected legacy name %q to be rejected", legacy)
	}

	// End-to-end Put, refreshIdx, and force compaction must trigger zero ModTime calls on idx/.
	baseMeta, err := fs.NewFs(ctx, ":memory:chunkstore-zero-modtime-meta")
	require.NoError(t, err)
	baseChunk, err := fs.NewFs(ctx, ":memory:chunkstore-zero-modtime-chunks")
	require.NoError(t, err)
	metaSpy := &modTimeCountFs{Fs: baseMeta}
	opt := Options{
		ChunkSize:         64,
		UploadConcurrency: 2,
		IndexCacheDir:     "off",
		IndexMemCacheSize: 8 * 1024 * 1024,
		IndexRefreshTime:  fs.Duration(0),
		EpochAdvanceCount: 20,
		EpochAdvanceSize:  defaultEpochAdvanceSize,
		AutoCompact:       false,
	}
	store := getSharedIndexStore(metaSpy, opt)
	require.NoError(t, store.ensureRangeVerified(ctx))
	f := &Fs{name: "csZeroMT", opt: opt, metaFs: metaSpy, chunkFs: baseChunk, store: store}

	_, err = f.Put(ctx, strings.NewReader("hello"), object.NewStaticObjectInfo("a.txt", now, 5, true, nil, nil))
	require.NoError(t, err)
	_, err = f.Command(ctx, "compact", nil, map[string]string{"force": "true"})
	require.NoError(t, err)
	require.NoError(t, f.store.refreshIdx(ctx, true))
	_, err = f.store.pruneSupersededIdxBlobs(ctx, 0, false)
	require.NoError(t, err)
	assert.Equal(t, int64(0), metaSpy.calls.Load(), "Put, compact, refreshIdx, and idx pruning must not call ModTime on idx objects")
}

type concurrentListFs struct {
	fs.Fs
	listCalls      atomic.Int64
	inFlightBucket atomic.Int64
	peakBucket     atomic.Int64
	holdMu         sync.Mutex
	holdDone       chan struct{}
	holdTarget     int64
}

func (c *concurrentListFs) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	c.listCalls.Add(1)
	if len(dir) == 2 && isValidBase36(dir) {
		cur := c.inFlightBucket.Add(1)
		for {
			prev := c.peakBucket.Load()
			if cur <= prev || c.peakBucket.CompareAndSwap(prev, cur) {
				break
			}
		}
		if c.holdTarget > 0 {
			c.holdMu.Lock()
			done := c.holdDone
			if cur >= c.holdTarget && done != nil {
				close(done)
				c.holdDone = nil
			}
			c.holdMu.Unlock()
			if done != nil {
				select {
				case <-done:
				case <-ctx.Done():
					c.inFlightBucket.Add(-1)
					return nil, ctx.Err()
				case <-time.After(2 * time.Second):
				}
			}
		}
		defer c.inFlightBucket.Add(-1)
	}
	return c.Fs.List(ctx, dir)
}

func TestGCParallelCheckersAndSkipChunks(t *testing.T) {
	ctx := context.Background()
	baseMeta, err := fs.NewFs(ctx, ":memory:cs-gc-par-meta")
	require.NoError(t, err)
	baseChunk, err := fs.NewFs(ctx, ":memory:cs-gc-par-chunks")
	require.NoError(t, err)
	trackChunk := &concurrentListFs{Fs: baseChunk}

	opt := Options{
		ChunkSize:         64,
		UploadConcurrency: 2,
		IndexCacheDir:     "off",
		IndexMemCacheSize: 8 * 1024 * 1024,
		IndexRefreshTime:  fs.Duration(0),
		EpochAdvanceCount: 20,
		EpochAdvanceSize:  defaultEpochAdvanceSize,
		AutoCompact:       false,
	}
	store := getSharedIndexStore(baseMeta, opt)
	require.NoError(t, store.ensureRangeVerified(ctx))
	f := &Fs{name: "csGCPar", opt: opt, metaFs: baseMeta, chunkFs: trackChunk, store: store}

	// Put one active file and compact to create superseded index blobs.
	activeData := []byte("keep-me-alive")
	_, err = f.Put(ctx, bytes.NewReader(activeData), object.NewStaticObjectInfo("keep.txt", time.Now().UTC(), int64(len(activeData)), true, nil, nil))
	require.NoError(t, err)
	_, err = f.Command(ctx, "compact", nil, map[string]string{"force": "true"})
	require.NoError(t, err)

	// Plant 1 orphan ext metadata blob and 6 orphan chunk dirs across distinct <xx> buckets.
	oldTime := time.Now().UTC().Add(-48 * time.Hour)
	_, err = f.metaFs.Put(ctx, strings.NewReader("orphan-ext"), object.NewStaticObjectInfo(extObjectPath("eeeeeeeeeeeeeeee"), oldTime, 10, true, nil, nil))
	require.NoError(t, err)

	orphanIDs := []string{
		"11aaaaaaaaaaaaaa",
		"22bbbbbbbbbbbbbb",
		"33cccccccccccccc",
		"44dddddddddddddd",
		"55eeeeeeeeeeeeee",
		"66ffffffffffffff",
	}
	for _, id := range orphanIDs {
		_, err = baseChunk.Put(ctx, strings.NewReader("orphan"), object.NewStaticObjectInfo(chunkObjectPath(id, 0), oldTime, 6, true, nil, nil))
		require.NoError(t, err)
	}

	// Invalid skip-chunks option must return an error.
	_, err = f.Command(ctx, "gc", nil, map[string]string{"skip-chunks": "notabool"})
	require.Error(t, err)

	// skip-chunks=true must clean idx and ext without touching chunk_remote at all.
	skipRaw, err := f.Command(ctx, "gc", nil, map[string]string{
		"grace-period": "0s",
		"skip-chunks":  "true",
	})
	require.NoError(t, err)
	skipRes := skipRaw.(*GCResult)
	assert.Equal(t, 1, skipRes.ActiveFiles)
	assert.GreaterOrEqual(t, skipRes.CleanedIndexBlobs, 1)
	assert.Equal(t, 1, skipRes.CleanedOrphanExtMeta)
	assert.Equal(t, 0, skipRes.CleanedOrphanChunks)
	assert.Equal(t, int64(0), trackChunk.listCalls.Load(), "skip-chunks=true must not list chunk_remote")

	// Parallel chunk GC must obey --checkers and run bucket List calls concurrently.
	ctxPar, ci := fs.AddConfig(ctx)
	ci.Checkers = 3
	trackChunk.holdDone = make(chan struct{})
	trackChunk.holdTarget = 2

	parRaw, err := f.Command(ctxPar, "gc", nil, map[string]string{
		"grace-period": "0s",
	})
	require.NoError(t, err)
	parRes := parRaw.(*GCResult)
	assert.Equal(t, len(orphanIDs), parRes.CleanedOrphanChunks)
	assert.GreaterOrEqual(t, trackChunk.peakBucket.Load(), int64(2), "GC must list chunk buckets concurrently when Checkers > 1")
	assert.LessOrEqual(t, trackChunk.peakBucket.Load(), int64(3), "GC must not exceed --checkers concurrency")

	// Active file must still be readable.
	obj, err := f.NewObject(ctx, "keep.txt")
	require.NoError(t, err)
	rc, err := obj.Open(ctx)
	require.NoError(t, err)
	got, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.NoError(t, rc.Close())
	assert.Equal(t, activeData, got)

	// Canceled context must abort GC cleanly.
	cancelCtx, cancel := context.WithCancel(ctxPar)
	cancel()
	_, err = f.Command(cancelCtx, "gc", nil, map[string]string{"grace-period": "0s"})
	require.ErrorIs(t, err, context.Canceled)
}

type failingRemoveFs struct {
	fs.Fs
	failRemove bool
}

func (r *failingRemoveFs) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	entries, err := r.Fs.List(ctx, dir)
	if err != nil {
		return nil, err
	}
	out := make(fs.DirEntries, len(entries))
	for i, e := range entries {
		if obj, ok := e.(fs.Object); ok {
			out[i] = &failingRemoveObject{Object: obj, parent: r}
		} else {
			out[i] = e
		}
	}
	return out, nil
}

type failingRemoveObject struct {
	fs.Object
	parent *failingRemoveFs
}

func (o *failingRemoveObject) Remove(ctx context.Context) error {
	if o.parent.failRemove {
		return errors.New("simulated remove failure")
	}
	return o.Object.Remove(ctx)
}

func TestGCRemoveFailureDoesNotCountAsCleaned(t *testing.T) {
	ctx := context.Background()
	baseMeta, err := fs.NewFs(ctx, ":memory:cs-gc-rmfail-meta")
	require.NoError(t, err)
	baseChunk, err := fs.NewFs(ctx, ":memory:cs-gc-rmfail-chunks")
	require.NoError(t, err)
	metaWrap := &failingRemoveFs{Fs: baseMeta}

	opt := Options{
		ChunkSize:         64,
		UploadConcurrency: 2,
		IndexCacheDir:     "off",
		IndexMemCacheSize: 8 * 1024 * 1024,
		IndexRefreshTime:  fs.Duration(0),
		EpochAdvanceCount: 20,
		EpochAdvanceSize:  defaultEpochAdvanceSize,
		AutoCompact:       false,
	}
	store := getSharedIndexStore(metaWrap, opt)
	require.NoError(t, store.ensureRangeVerified(ctx))
	f := &Fs{name: "csGCRmFail", opt: opt, metaFs: metaWrap, chunkFs: baseChunk, store: store}

	_, err = f.Put(ctx, strings.NewReader("hello"), object.NewStaticObjectInfo("a.txt", time.Now().UTC(), 5, true, nil, nil))
	require.NoError(t, err)
	_, err = f.Command(ctx, "compact", nil, map[string]string{"force": "true"})
	require.NoError(t, err)

	oldTime := time.Now().UTC().Add(-48 * time.Hour)
	_, err = baseMeta.Put(ctx, strings.NewReader("orphan-ext"), object.NewStaticObjectInfo(extObjectPath("ffffffffffffffff"), oldTime, 10, true, nil, nil))
	require.NoError(t, err)

	// When Remove fails, GC must not report failed removals as cleaned.
	metaWrap.failRemove = true
	resRaw, err := f.Command(ctx, "gc", nil, map[string]string{"grace-period": "0s", "skip-chunks": "true"})
	require.NoError(t, err)
	res := resRaw.(*GCResult)
	assert.Equal(t, 0, res.CleanedIndexBlobs)
	assert.Equal(t, 0, res.CleanedOrphanExtMeta)

	// Once Remove succeeds, the same blobs are cleaned and counted.
	metaWrap.failRemove = false
	resRaw2, err := f.Command(ctx, "gc", nil, map[string]string{"grace-period": "0s", "skip-chunks": "true"})
	require.NoError(t, err)
	res2 := resRaw2.(*GCResult)
	assert.GreaterOrEqual(t, res2.CleanedIndexBlobs, 1)
	assert.Equal(t, 1, res2.CleanedOrphanExtMeta)
}
