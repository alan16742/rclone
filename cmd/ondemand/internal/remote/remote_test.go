package remote

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/rclone/rclone/backend/local"
	_ "github.com/rclone/rclone/backend/memory"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/filter"
	"github.com/rclone/rclone/fs/hash"
	"github.com/rclone/rclone/fs/object"
	"github.com/rclone/rclone/lib/encoder"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClientUploadListDownloadMoveDelete(t *testing.T) {
	ctx := context.Background()
	f, err := fs.NewFs(ctx, ":memory:ondemand-remote-test")
	require.NoError(t, err)
	client := New(f)

	tmpDir := t.TempDir()
	srcFile := filepath.Join(tmpDir, "snap.txt")
	content := []byte("hello simplified ondemand")
	require.NoError(t, os.WriteFile(srcFile, content, 0o600))

	mod := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	uploaded, err := client.Upload(ctx, "docs/hello.txt", srcFile, mod)
	require.NoError(t, err)
	assert.Equal(t, "docs/hello.txt", uploaded.RelPath)
	assert.Equal(t, int64(len(content)), uploaded.Size)
	assert.NotEmpty(t, uploaded.Rev)

	entries, err := client.ListAll(ctx)
	require.NoError(t, err)
	var found Entry
	for _, e := range entries {
		if e.RelPath == "docs/hello.txt" {
			found = e
		}
	}
	require.Equal(t, "docs/hello.txt", found.RelPath)
	assert.Equal(t, uploaded.Rev, found.Rev)

	// Download with hash and rev verification.
	dlPath, err := client.DownloadToTemp(ctx, found.RelPath, found.Size, found.Rev, found.HashType, found.Hash, tmpDir, nil)
	require.NoError(t, err)
	defer func() { _ = os.Remove(dlPath) }()
	gotBytes, err := os.ReadFile(dlPath)
	require.NoError(t, err)
	assert.Equal(t, content, gotBytes)

	// Revision mismatch must fail early with ErrRemoteChanged.
	_, err = client.DownloadToTemp(ctx, found.RelPath, found.Size, "stale-rev", hash.None, "", tmpDir, nil)
	require.ErrorIs(t, err, ErrRemoteChanged)

	// Size mismatch must fail and leave no leftover temp file.
	_, err = client.DownloadToTemp(ctx, found.RelPath, found.Size+1, "", hash.None, "", tmpDir, nil)
	require.ErrorIs(t, err, ErrRemoteChanged)

	// DeleteFile with stale rev must refuse to delete the remote file.
	err = client.DeleteFile(ctx, "docs/hello.txt", "stale-rev")
	require.ErrorIs(t, err, ErrRemoteChanged)

	// SetModTime updates modtime when rev matches and rejects stale rev.
	newMod := mod.Add(2 * time.Hour)
	_, err = client.SetModTime(ctx, "docs/hello.txt", newMod, "stale-rev")
	require.ErrorIs(t, err, ErrRemoteChanged)
	updated, err := client.SetModTime(ctx, "docs/hello.txt", newMod, found.Rev)
	require.NoError(t, err)
	assert.True(t, updated.ModTime.Equal(newMod))

	// Move file and verify old path is gone.
	require.NoError(t, client.Move(ctx, "docs/hello.txt", "docs/renamed.txt", false))
	require.NoError(t, client.DeleteFile(ctx, "docs/renamed.txt", updated.Rev))
	require.NoError(t, client.RemoveEmptyDir(ctx, "docs"))

	after, err := client.ListAll(ctx)
	require.NoError(t, err)
	assert.Empty(t, after)
}

type rangeCountingFs struct {
	fs.Fs
	features   *fs.Features
	rangeOpens atomic.Int64
	plainOpens atomic.Int64
}

func (r *rangeCountingFs) Features() *fs.Features { return r.features }

func (r *rangeCountingFs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	obj, err := r.Fs.NewObject(ctx, remote)
	if err != nil {
		return nil, err
	}
	return &rangeCountingObj{Object: obj, parent: r}, nil
}

type rangeCountingObj struct {
	fs.Object
	parent *rangeCountingFs
}

func (o *rangeCountingObj) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	hasRange := false
	for _, opt := range options {
		if _, ok := opt.(*fs.RangeOption); ok {
			hasRange = true
			break
		}
	}
	if hasRange {
		o.parent.rangeOpens.Add(1)
	} else {
		o.parent.plainOpens.Add(1)
	}
	return o.Object.Open(ctx, options...)
}

func TestDownloadToTempMultiThread(t *testing.T) {
	ctx := context.Background()
	memFs, err := fs.NewFs(ctx, ":memory:ondemand-mt-download-test")
	require.NoError(t, err)

	ft := *memFs.Features()
	wrapped := &rangeCountingFs{Fs: memFs, features: &ft}
	client := New(wrapped)

	tmpDir := t.TempDir()
	// Create a 300 KiB deterministic payload so multi-thread splits into multiple 64 KiB+ parts.
	payload := bytes.Repeat([]byte("0123456789abcdef-ondemand-mt-data!"), 9000)
	srcFile := filepath.Join(tmpDir, "big.bin")
	require.NoError(t, os.WriteFile(srcFile, payload, 0o600))

	uploaded, err := client.Upload(ctx, "big.bin", srcFile, time.Now().UTC())
	require.NoError(t, err)

	// Enable multi-thread with cutoff=64 KiB, streams=4.
	mtCtx, ci := fs.AddConfig(ctx)
	ci.MultiThreadStreams = 4
	ci.MultiThreadCutoff = fs.SizeSuffix(64 << 10)
	ci.MultiThreadChunkSize = fs.SizeSuffix(64 << 10)

	var lastProgress int64
	progressMonotonic := true
	dlDir := filepath.Join(tmpDir, "dl")
	dlPath, err := client.DownloadToTemp(mtCtx, "big.bin", uploaded.Size, uploaded.Rev, uploaded.HashType, uploaded.Hash, dlDir, func(done int64) {
		if done < lastProgress {
			progressMonotonic = false
		}
		lastProgress = done
	})
	require.NoError(t, err)
	defer func() { _ = os.Remove(dlPath) }()

	assert.GreaterOrEqual(t, wrapped.rangeOpens.Load(), int64(4), "expected parallel RangeOption opens")
	assert.Equal(t, int64(0), wrapped.plainOpens.Load())
	assert.True(t, progressMonotonic, "progress callbacks must be strictly monotonic")
	assert.Equal(t, uploaded.Size, lastProgress)

	got, err := os.ReadFile(dlPath)
	require.NoError(t, err)
	assert.Equal(t, payload, got)

	// Hash mismatch must fail and clean up the temporary file.
	badDir := filepath.Join(tmpDir, "bad")
	_, err = client.DownloadToTemp(mtCtx, "big.bin", uploaded.Size, uploaded.Rev, hash.MD5, "00000000000000000000000000000000", badDir, nil)
	require.Error(t, err)
	leftovers, err := os.ReadDir(badDir)
	require.NoError(t, err)
	assert.Empty(t, leftovers)

	// NoMultiThreading backend must fall back to single-thread open.
	wrapped.rangeOpens.Store(0)
	wrapped.plainOpens.Store(0)
	ft.NoMultiThreading = true
	dlPath2, err := client.DownloadToTemp(mtCtx, "big.bin", uploaded.Size, uploaded.Rev, uploaded.HashType, uploaded.Hash, dlDir, nil)
	require.NoError(t, err)
	defer func() { _ = os.Remove(dlPath2) }()
	assert.Equal(t, int64(0), wrapped.rangeOpens.Load())
	assert.Equal(t, int64(1), wrapped.plainOpens.Load())
}

type unknownSizeObj struct {
	fs.Object
}

func (unknownSizeObj) Size() int64 { return -1 }

type unknownSizeFs struct {
	fs.Fs
	features *fs.Features
}

func (u unknownSizeFs) Features() *fs.Features { return u.features }

func (u unknownSizeFs) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	entries, err := u.Fs.List(ctx, dir)
	if err != nil {
		return nil, err
	}
	for i, de := range entries {
		if o, ok := de.(fs.Object); ok && o.Remote() == "unknown.gdoc" {
			entries[i] = unknownSizeObj{Object: o}
		}
	}
	return entries, nil
}

func (u unknownSizeFs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	o, err := u.Fs.NewObject(ctx, remote)
	if err != nil {
		return nil, err
	}
	if remote == "unknown.gdoc" {
		return unknownSizeObj{Object: o}, nil
	}
	return o, nil
}

func TestClientEncoderFilterAndUnknownSize(t *testing.T) {
	ctx := context.Background()
	memFs, err := fs.NewFs(ctx, ":memory:ondemand-enc-filter-test")
	require.NoError(t, err)

	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	put := func(name, body string) {
		src := object.NewStaticObjectInfo(name, now, int64(len(body)), true, nil, memFs)
		_, err := memFs.Put(ctx, bytes.NewReader([]byte(body)), src)
		require.NoError(t, err)
	}
	put("dir/a:b?.txt", "colon-and-question")
	put("skip.tmp", "temp")
	put("unknown.gdoc", "doc")

	winEnc := encoder.Base | encoder.EncodeWin | encoder.EncodeBackSlash | encoder.EncodeCtl | encoder.EncodeRightSpace | encoder.EncodeRightPeriod | encoder.EncodeInvalidUtf8
	ft := *memFs.Features()
	ft.ListR = nil
	client := NewWithEncoder(unknownSizeFs{Fs: memFs, features: &ft}, winEnc)

	fi, err := filter.NewFilter(nil)
	require.NoError(t, err)
	require.NoError(t, fi.AddRule("- *.tmp"))
	fctx := filter.ReplaceConfig(ctx, fi)

	entries, err := client.ListAll(fctx)
	require.NoError(t, err)

	wantLocal := winEnc.FromStandardPath("dir/a:b?.txt")
	assert.NotEqual(t, "dir/a:b?.txt", wantLocal, "Windows encoder must rewrite : and ?")

	var files []string
	for _, e := range entries {
		if !e.IsDir {
			files = append(files, e.RelPath)
		}
	}
	assert.Equal(t, []string{wantLocal}, files)

	// Lookup and DownloadToTemp using the local-encoded path map back to the raw remote name.
	got, found, err := client.Lookup(fctx, wantLocal, false)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, wantLocal, got.RelPath)

	dlPath, err := client.DownloadToTemp(fctx, wantLocal, got.Size, got.Rev, got.HashType, got.Hash, t.TempDir(), nil)
	require.NoError(t, err)
	defer func() { _ = os.Remove(dlPath) }()
	data, err := os.ReadFile(dlPath)
	require.NoError(t, err)
	assert.Equal(t, "colon-and-question", string(data))

	// Excluded and unknown-size objects are hidden from Lookup.
	_, found, err = client.Lookup(fctx, "skip.tmp", false)
	require.NoError(t, err)
	assert.False(t, found)

	_, found, err = client.Lookup(fctx, "unknown.gdoc", false)
	require.NoError(t, err)
	assert.False(t, found)
}

func TestDownloadRange(t *testing.T) {
	ctx := context.Background()
	memFs, err := fs.NewFs(ctx, ":memory:ondemand-range-test")
	require.NoError(t, err)
	rcFs := &rangeCountingFs{
		Fs:       memFs,
		features: new(fs.Features),
	}
	*rcFs.features = *memFs.Features()
	client := New(rcFs)

	payload := bytes.Repeat([]byte("0123456789abcdef"), 4096) // 64 KiB
	tmpFile := filepath.Join(t.TempDir(), "range.bin")
	require.NoError(t, os.WriteFile(tmpFile, payload, 0o600))
	uploaded, err := client.Upload(ctx, "big.bin", tmpFile, time.Now().UTC())
	require.NoError(t, err)

	got := make([]byte, 4096)
	var progress int64
	err = client.DownloadRange(ctx, "big.bin", 12345, 4096, uploaded.Size, uploaded.Rev, func(done int64) {
		progress = done
	}, func(off int64, data []byte) error {
		copy(got[off-12345:], data)
		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, payload[12345:12345+4096], got)
	assert.Equal(t, int64(4096), progress)
	assert.Equal(t, int64(1), rcFs.rangeOpens.Load())
	assert.Equal(t, int64(0), rcFs.plainOpens.Load())

	// Stale revision must be rejected without opening.
	err = client.DownloadRange(ctx, "big.bin", 0, 16, uploaded.Size, "stale-rev", nil, func(int64, []byte) error {
		return nil
	})
	require.ErrorIs(t, err, ErrRemoteChanged)
	assert.Equal(t, int64(1), rcFs.rangeOpens.Load())
}

func TestClientLazyReconnect(t *testing.T) {
	ctx := context.Background()
	memFs, err := fs.NewFs(ctx, ":memory:ondemand-lazy-test")
	require.NoError(t, err)

	var online atomic.Bool
	var attempts atomic.Int64
	client := NewLazy(func(context.Context) (fs.Fs, error) {
		attempts.Add(1)
		if !online.Load() {
			return nil, io.EOF
		}
		return memFs, nil
	})

	// Safe metadata defaults while disconnected.
	assert.Nil(t, client.Fs())
	assert.Equal(t, time.Second, client.Precision())
	assert.False(t, client.HasChangeNotify())
	assert.False(t, client.HasDirMove())

	// Remote operations fail cleanly while factory returns error.
	_, err = client.ListAll(ctx)
	require.ErrorIs(t, err, io.EOF)
	assert.Equal(t, int64(1), attempts.Load())

	// Once online, factory connects once and subsequent calls reuse the cached Fs.
	online.Store(true)
	tmpFile := filepath.Join(t.TempDir(), "lazy.txt")
	require.NoError(t, os.WriteFile(tmpFile, []byte("reconnected"), 0o600))
	uploaded, err := client.Upload(ctx, "lazy.txt", tmpFile, time.Now().UTC())
	require.NoError(t, err)
	assert.Equal(t, "lazy.txt", uploaded.RelPath)
	assert.Equal(t, int64(2), attempts.Load())

	entries, err := client.ListAll(ctx)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.Equal(t, int64(2), attempts.Load())
}

type newObjCountingFs struct {
	fs.Fs
	newObjects atomic.Int64
	ignoreRng  bool
}

func (f *newObjCountingFs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	f.newObjects.Add(1)
	o, err := f.Fs.NewObject(ctx, remote)
	if err != nil {
		return nil, err
	}
	if f.ignoreRng {
		return &ignoreRangeObj{Object: o}, nil
	}
	return o, nil
}

type ignoreRangeObj struct {
	fs.Object
}

func (o *ignoreRangeObj) Open(ctx context.Context, _ ...fs.OpenOption) (io.ReadCloser, error) {
	// Intentionally ignore RangeOption and return the entire object.
	return o.Object.Open(ctx)
}

func TestDownloadRangeObjectCacheAndBrokenRangeDetection(t *testing.T) {
	ctx := context.Background()
	memFs, err := fs.NewFs(ctx, ":memory:ondemand-cache-test")
	require.NoError(t, err)

	payload := bytes.Repeat([]byte("abcdefgh"), 1024) // 8 KiB
	tmpFile := filepath.Join(t.TempDir(), "file.bin")
	require.NoError(t, os.WriteFile(tmpFile, payload, 0o600))

	// 1. Object cache avoids repeat NewObject calls across range fetches.
	countingFs := &newObjCountingFs{Fs: memFs}
	client := New(countingFs)
	uploaded, err := client.Upload(ctx, "cached.bin", tmpFile, time.Now().UTC())
	require.NoError(t, err)
	countingFs.newObjects.Store(0)

	for i := int64(0); i < 4; i++ {
		off := i * 1024
		got := make([]byte, 1024)
		err = client.DownloadRange(ctx, "cached.bin", off, 1024, uploaded.Size, uploaded.Rev, nil, func(o int64, d []byte) error {
			copy(got[o-off:], d)
			return nil
		})
		require.NoError(t, err)
		assert.Equal(t, payload[off:off+1024], got)
	}
	// Only the first DownloadRange calls NewObject; subsequent calls hit the object cache.
	assert.Equal(t, int64(1), countingFs.newObjects.Load())

	// After invalidation, one more NewObject occurs and subsequent calls hit cache again.
	client.InvalidateObject("cached.bin", false)
	for i := int64(0); i < 3; i++ {
		off := i * 512
		err = client.DownloadRange(ctx, "cached.bin", off, 512, uploaded.Size, uploaded.Rev, nil, func(int64, []byte) error {
			return nil
		})
		require.NoError(t, err)
	}
	assert.Equal(t, int64(2), countingFs.newObjects.Load())

	// 2. Broken backend ignoring RangeOption is detected and marks SupportsRange() == false.
	brokenFs := &newObjCountingFs{Fs: memFs, ignoreRng: true}
	brokenClient := New(brokenFs)
	assert.True(t, brokenClient.SupportsRange())
	err = brokenClient.DownloadRange(ctx, "cached.bin", 1024, 512, uploaded.Size, uploaded.Rev, nil, func(int64, []byte) error {
		return nil
	})
	require.ErrorIs(t, err, ErrRangeUnsupported)
	assert.False(t, brokenClient.SupportsRange())
	// Subsequent call fails immediately without hitting the backend.
	prevCalls := brokenFs.newObjects.Load()
	err = brokenClient.DownloadRange(ctx, "cached.bin", 0, 512, uploaded.Size, uploaded.Rev, nil, func(int64, []byte) error {
		return nil
	})
	require.ErrorIs(t, err, ErrRangeUnsupported)
	assert.Equal(t, prevCalls, brokenFs.newObjects.Load())

	// 3. UploadBytes and DownloadBytes round-trip.
	_, err = client.UploadBytes(ctx, "link.rclonelink", []byte("../target"), time.Now().UTC())
	require.NoError(t, err)
	raw, err := client.DownloadBytes(ctx, "link.rclonelink", 4096)
	require.NoError(t, err)
	assert.Equal(t, "../target", string(raw))
}

type failingMidStreamFs struct {
	fs.Fs
	failAfter atomic.Int64 // >0: fail after reading this many bytes on the next Open
	opens     atomic.Int64
	bytesRead atomic.Int64
}

func (f *failingMidStreamFs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	o, err := f.Fs.NewObject(ctx, remote)
	if err != nil {
		return nil, err
	}
	return &failingMidStreamObj{Object: o, parent: f}, nil
}

type failingMidStreamObj struct {
	fs.Object
	parent *failingMidStreamFs
}

func (o *failingMidStreamObj) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	o.parent.opens.Add(1)
	rc, err := o.Object.Open(ctx, options...)
	if err != nil {
		return nil, err
	}
	limit := o.parent.failAfter.Swap(0)
	return &countingFailRC{ReadCloser: rc, parent: o.parent, failAfter: limit}, nil
}

type countingFailRC struct {
	io.ReadCloser
	parent    *failingMidStreamFs
	failAfter int64
	seen      int64
}

func (r *countingFailRC) Read(p []byte) (int, error) {
	if r.failAfter > 0 && r.seen >= r.failAfter {
		return 0, errors.New("simulated network disconnect")
	}
	if r.failAfter > 0 && r.seen+int64(len(p)) > r.failAfter {
		p = p[:r.failAfter-r.seen]
	}
	n, err := r.ReadCloser.Read(p)
	r.seen += int64(n)
	r.parent.bytesRead.Add(int64(n))
	if r.failAfter > 0 && r.seen >= r.failAfter && err == nil {
		return n, errors.New("simulated network disconnect")
	}
	return n, err
}

func TestDownloadToTempResumesAfterDisconnect(t *testing.T) {
	ctx := context.Background()
	memFs, err := fs.NewFs(ctx, ":memory:ondemand-resume-test")
	require.NoError(t, err)

	payload := bytes.Repeat([]byte("0123456789abcdef"), 64*1024) // 1 MiB
	srcFile := filepath.Join(t.TempDir(), "big.bin")
	require.NoError(t, os.WriteFile(srcFile, payload, 0o600))

	flaky := &failingMidStreamFs{Fs: memFs}
	client := New(flaky)
	uploaded, err := client.Upload(ctx, "big.bin", srcFile, time.Now().UTC())
	require.NoError(t, err)

	tempDir := filepath.Join(t.TempDir(), "tmp")

	// First attempt disconnects after 300 KiB.
	flaky.failAfter.Store(300 * 1024)
	_, err = client.DownloadToTemp(ctx, "big.bin", uploaded.Size, uploaded.Rev, uploaded.HashType, uploaded.Hash, tempDir, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "simulated network disconnect")

	firstBytes := flaky.bytesRead.Load()
	assert.Equal(t, int64(300*1024), firstBytes)

	// Second attempt must resume from 300 KiB instead of re-downloading the whole 1 MiB.
	flaky.bytesRead.Store(0)
	tmpPath, err := client.DownloadToTemp(ctx, "big.bin", uploaded.Size, uploaded.Rev, uploaded.HashType, uploaded.Hash, tempDir, nil)
	require.NoError(t, err)
	defer func() { _ = os.Remove(tmpPath) }()

	got, err := os.ReadFile(tmpPath)
	require.NoError(t, err)
	assert.Equal(t, payload, got)
	assert.Less(t, flaky.bytesRead.Load(), int64(len(payload)), "resumed download should not re-fetch already-staged bytes")
	assert.Equal(t, int64(len(payload))-firstBytes, flaky.bytesRead.Load())
}

func TestDownloadRangeDetectsRemoteChangeWithCachedObject(t *testing.T) {
	ctx := context.Background()
	localRemoteDir := filepath.Join(t.TempDir(), "remote")
	require.NoError(t, os.MkdirAll(localRemoteDir, 0o755))
	localFs, err := fs.NewFs(ctx, localRemoteDir)
	require.NoError(t, err)

	v1 := bytes.Repeat([]byte("A"), 8192)
	f1 := filepath.Join(t.TempDir(), "v1.bin")
	require.NoError(t, os.WriteFile(f1, v1, 0o600))

	client := New(localFs)
	up1, err := client.Upload(ctx, "doc.bin", f1, time.Now().UTC().Add(-time.Minute))
	require.NoError(t, err)

	// Populate object cache with v1 via a partial range read.
	err = client.DownloadRange(ctx, "doc.bin", 0, 1024, up1.Size, up1.Rev, nil, func(int64, []byte) error {
		return nil
	})
	require.NoError(t, err)

	// Overwrite remote with a shorter v2 directly on the backend (without invalidating client objCache).
	v2 := bytes.Repeat([]byte("B"), 2048)
	f2 := filepath.Join(t.TempDir(), "v2.bin")
	require.NoError(t, os.WriteFile(f2, v2, 0o600))
	directClient := New(localFs)
	_, err = directClient.Upload(ctx, "doc.bin", f2, time.Now().UTC())
	require.NoError(t, err)

	// Requesting a range from v1 while objCache still holds v1 must return ErrRemoteChanged.
	err = client.DownloadRange(ctx, "doc.bin", 4096, 1024, up1.Size, up1.Rev, nil, func(int64, []byte) error {
		return nil
	})
	require.ErrorIs(t, err, ErrRemoteChanged)
}

type noSetModTimeFs struct {
	fs.Fs
}

func (f noSetModTimeFs) Precision() time.Duration { return fs.ModTimeNotSupported }

func TestListAllPreservesReadableModTimeOnModTimeNotSupportedBackend(t *testing.T) {
	ctx := context.Background()
	memFs, err := fs.NewFs(ctx, ":memory:ondemand-modtime-not-supported")
	require.NoError(t, err)

	serverMod := time.Date(2025, 6, 15, 8, 30, 0, 0, time.UTC)
	src := filepath.Join(t.TempDir(), "note.md")
	require.NoError(t, os.WriteFile(src, []byte("hello"), 0o600))
	_, err = New(memFs).Upload(ctx, "note.md", src, serverMod)
	require.NoError(t, err)

	// Wrapping memFs with Precision() == ModTimeNotSupported models WebDAV servers
	// that expose <getlastmodified> in PROPFIND but reject SetModTime.
	client := New(noSetModTimeFs{Fs: memFs})
	entries, err := client.ListAll(ctx)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.True(t, entries[0].ModTime.Equal(serverMod), "expected readable server modtime %v, got %v", serverMod, entries[0].ModTime)
}
