// Package remote wraps ordinary rclone fs.Fs operations for ondemand sync.
package remote

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rclone/rclone/cmd/ondemand/internal/replica"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/accounting"
	"github.com/rclone/rclone/fs/filter"
	"github.com/rclone/rclone/fs/hash"
	"github.com/rclone/rclone/fs/object"
	"github.com/rclone/rclone/fs/operations"
	"github.com/rclone/rclone/fs/walk"
	"github.com/rclone/rclone/lib/encoder"
	"golang.org/x/sync/errgroup"
)

// ErrMoveUnsupported is returned when a backend cannot perform a server-side directory move.
var ErrMoveUnsupported = errors.New("remote: directory move not supported by backend")

// ErrRemoteChanged is returned when a remote object no longer matches the expected revision or size.
var ErrRemoteChanged = errors.New("remote: object changed on remote")

// ErrRangeUnsupported is returned when the remote backend ignores Range options or cannot serve partial ranges.
var ErrRangeUnsupported = replica.ErrRangeUnsupported

const (
	defaultObjCacheTTL = 30 * time.Second
	maxObjCacheEntries = 8192
)

type cachedObj struct {
	obj       fs.Object
	rev       string
	size      int64
	expiresAt time.Time
}

// Entry describes one remote file or directory obtained from a single List pass.
type Entry struct {
	RelPath   string
	IsDir     bool
	IsSymlink bool
	ID        string
	Size      int64
	ModTime   time.Time
	Rev       string
	HashType  hash.Type
	Hash      string
}

// FsFactory lazily constructs the underlying rclone fs.Fs on demand.
type FsFactory func(ctx context.Context) (fs.Fs, error)

// Client executes ordinary rclone backend operations without modifying backend code.
type Client struct {
	mu      sync.RWMutex
	f       fs.Fs
	factory FsFactory
	enc     encoder.MultiEncoder

	cnStarted      bool
	cnCtx          context.Context
	cnPollInterval time.Duration
	cnNotify       func(relPath string, isDir bool)

	objMu          sync.RWMutex
	objCache       map[string]cachedObj
	objMax         int
	noRange        atomic.Bool
	resumeMu       sync.Mutex
	resumeActive   map[string]struct{}
	resumeMaxBytes int64
}

// New creates a remote Client backed by f using the host OS filename encoder.
func New(f fs.Fs) *Client {
	return NewWithEncoder(f, encoder.OS)
}

// NewLazy creates a remote Client that constructs its underlying fs.Fs lazily via factory.
// Until factory succeeds, metadata helpers return safe defaults and network calls retry factory.
func NewLazy(factory FsFactory) *Client {
	return &Client{
		factory: factory,
		enc:     encoder.OS,
	}
}

// NewWithEncoder creates a remote Client backed by f using enc to map between
// standard remote paths and local OS-safe relative paths.
func NewWithEncoder(f fs.Fs, enc encoder.MultiEncoder) *Client {
	return &Client{f: f, enc: enc}
}

func (c *Client) ensureFs(ctx context.Context) (fs.Fs, error) {
	c.mu.RLock()
	f := c.f
	c.mu.RUnlock()
	if f != nil {
		return f, nil
	}

	c.mu.Lock()
	if c.f != nil {
		f = c.f
		c.mu.Unlock()
		return f, nil
	}
	factory := c.factory
	c.mu.Unlock()

	if factory == nil {
		return nil, errors.New("remote: filesystem not initialized")
	}
	f, err := factory(ctx)
	if err != nil {
		return nil, err
	}

	var (
		startCN bool
		cnCtx   context.Context
		cnPoll  time.Duration
		cnFn    func(string, bool)
	)
	c.mu.Lock()
	if c.f == nil {
		c.f = f
	} else {
		f = c.f
	}
	if !c.cnStarted && c.cnNotify != nil {
		c.cnStarted = true
		startCN = true
		cnCtx = c.cnCtx
		cnPoll = c.cnPollInterval
		cnFn = c.cnNotify
	}
	c.mu.Unlock()

	if startCN {
		c.startChangeNotifyOn(cnCtx, f, cnPoll, cnFn)
	}
	return f, nil
}

func cleanSlashPath(p string) string {
	s := strings.Trim(path.Clean("/"+strings.ReplaceAll(p, `\`, "/")), "/")
	if s == "." {
		return ""
	}
	return s
}

func (c *Client) toRemotePath(localRel string) string {
	clean := cleanSlashPath(localRel)
	if clean == "" {
		return ""
	}
	return c.enc.ToStandardPath(clean)
}

func (c *Client) fromRemotePath(remoteRel string) string {
	clean := cleanSlashPath(remoteRel)
	if clean == "" {
		return ""
	}
	return c.enc.FromStandardPath(clean)
}

// Included reports whether localRel passes the active rclone filter configuration.
func (c *Client) Included(ctx context.Context, localRel string, isDir bool) bool {
	fi := filter.GetConfig(ctx)
	if fi.InActive() {
		return true
	}
	remoteRel := c.toRemotePath(localRel)
	if !isDir {
		return fi.IncludeRemote(remoteRel)
	}
	if remoteRel == "" {
		return true
	}
	f := c.Fs()
	if f == nil && len(fi.Opt.ExcludeFile) > 0 {
		return true
	}
	include, err := fi.IncludeDirectory(ctx, f)(remoteRel)
	return include && err == nil
}

// Fs returns the underlying rclone filesystem, or nil if lazy initialization has not yet connected.
func (c *Client) Fs() fs.Fs {
	c.mu.RLock()
	f := c.f
	c.mu.RUnlock()
	return f
}

// Precision returns the backend's modification time precision.
func (c *Client) Precision() time.Duration {
	if f := c.Fs(); f != nil {
		return f.Precision()
	}
	return time.Second
}

// entryFromDirEntry builds an Entry using only fields already available from listing,
// never issuing extra per-file HEAD or GET requests.
// It returns ok=false for objects with unknown size (Size() < 0), which CFAPI cannot represent.
func (c *Client) entryFromDirEntry(ctx context.Context, f fs.Fs, de fs.DirEntry) (Entry, bool) {
	rel := c.fromRemotePath(de.Remote())
	e := Entry{
		RelPath: rel,
	}
	if ider, ok := de.(fs.IDer); ok {
		e.ID = ider.ID()
	}
	switch x := de.(type) {
	case fs.Directory:
		e.IsDir = true
		e.ModTime = x.ModTime(ctx).UTC()
	case fs.Object:
		if x.Size() < 0 {
			fs.Debugf(x, "ondemand: skipping object with unknown size")
			return Entry{}, false
		}
		e.Size = x.Size()
		features := f.Features()
		if !features.SlowModTime || fs.GetConfig(ctx).UseServerModTime {
			if mt := x.ModTime(ctx); !mt.IsZero() {
				e.ModTime = mt.UTC()
			}
		}
		if !features.SlowHash {
			if ht := f.Hashes().GetOne(); ht != hash.None {
				if h, err := x.Hash(ctx, ht); err == nil && h != "" {
					e.HashType = ht
					e.Hash = h
				}
			}
		}
		e.Rev = fs.Fingerprint(ctx, x, true)
	}
	return e, true
}

// CaseInsensitive reports whether the connected remote backend is case-insensitive.
// Returns false if the client has not connected yet.
func (c *Client) CaseInsensitive() bool {
	if f := c.Fs(); f != nil {
		return f.Features().CaseInsensitive
	}
	return false
}

// SupportsRange reports whether the remote backend is believed to honor byte-range reads.
func (c *Client) SupportsRange() bool {
	return !c.noRange.Load()
}

// InvalidateObject evicts any cached fs.Object for relPath (or subtree when isDir is true).
func (c *Client) InvalidateObject(relPath string, isDir bool) {
	remoteRel := c.toRemotePath(relPath)
	c.objMu.Lock()
	defer c.objMu.Unlock()
	if len(c.objCache) == 0 {
		return
	}
	if remoteRel == "" {
		clear(c.objCache)
		return
	}
	delete(c.objCache, remoteRel)
	if isDir {
		prefix := remoteRel + "/"
		for k := range c.objCache {
			if strings.HasPrefix(k, prefix) {
				delete(c.objCache, k)
			}
		}
	}
}

func (c *Client) getCachedObject(remoteRel, expectedRev string, expectedSize int64) (fs.Object, bool) {
	now := time.Now()
	c.objMu.RLock()
	ent, ok := c.objCache[remoteRel]
	c.objMu.RUnlock()
	if !ok || now.After(ent.expiresAt) {
		return nil, false
	}
	if expectedRev != "" && ent.rev != "" && ent.rev != expectedRev {
		return nil, false
	}
	if expectedSize >= 0 && ent.size >= 0 && ent.size != expectedSize {
		return nil, false
	}
	return ent.obj, true
}

// SetObjCacheEntries bounds the number of objects held in the object cache.
// Values <= 0 select the built-in default.
func (c *Client) SetObjCacheEntries(n int) {
	c.objMu.Lock()
	c.objMax = n
	c.objMu.Unlock()
}

func (c *Client) putCachedObject(remoteRel string, obj fs.Object, rev string) {
	if obj == nil || remoteRel == "" {
		return
	}
	c.objMu.Lock()
	if c.objCache == nil {
		c.objCache = make(map[string]cachedObj)
	}
	maxEntries := c.objMax
	if maxEntries <= 0 {
		maxEntries = maxObjCacheEntries
	}
	if len(c.objCache) >= maxEntries {
		clear(c.objCache)
	}
	c.objCache[remoteRel] = cachedObj{
		obj:       obj,
		rev:       rev,
		size:      obj.Size(),
		expiresAt: time.Now().Add(defaultObjCacheTTL),
	}
	c.objMu.Unlock()
}

// HasChangeNotify reports whether the underlying backend supports native ChangeNotify.
func (c *Client) HasChangeNotify() bool {
	if f := c.Fs(); f != nil {
		return f.Features().ChangeNotify != nil
	}
	return false
}

// HasDirMove reports whether the underlying backend supports server-side directory moves.
func (c *Client) HasDirMove() bool {
	if f := c.Fs(); f != nil {
		return f.Features().DirMove != nil
	}
	return false
}

// ListAll enumerates the entire remote root in one pass.
// Any listing error aborts the pass so callers never mistake a partial listing for deletions.
func (c *Client) ListAll(ctx context.Context) ([]Entry, error) {
	entries, _, err := c.ListSubtree(ctx, "")
	return entries, err
}

// StreamAll streams all files and directories in the configured remote root via walk.ListR
// without buffering the entire listing in memory. If onConnect is non-nil, it is called once
// the underlying fs.Fs is connected and before any entry is passed to fn.
func (c *Client) StreamAll(ctx context.Context, onConnect func(), fn func(Entry) error) error {
	f, err := c.ensureFs(ctx)
	if err != nil {
		return fmt.Errorf("remote connect: %w", err)
	}
	if onConnect != nil {
		onConnect()
	}
	remoteDir := c.toRemotePath("")
	err = walk.ListR(ctx, f, remoteDir, false, -1, walk.ListAll, func(entries fs.DirEntries) error {
		for _, de := range entries {
			e, ok := c.entryFromDirEntry(ctx, f, de)
			if !ok || e.RelPath == "" {
				continue
			}
			if err := fn(e); err != nil {
				return err
			}
		}
		return nil
	})
	if errors.Is(err, fs.ErrorDirNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("remote list %q: %w", "", err)
	}
	return nil
}

// ListSubtree enumerates all files and directories under dir (or the entire root when dir == "").
// It returns exists=false with nil error when dir does not exist on the remote.
func (c *Client) ListSubtree(ctx context.Context, dir string) (out []Entry, exists bool, err error) {
	f, err := c.ensureFs(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("remote connect: %w", err)
	}
	remoteDir := c.toRemotePath(dir)
	err = walk.ListR(ctx, f, remoteDir, false, -1, walk.ListAll, func(entries fs.DirEntries) error {
		for _, de := range entries {
			e, ok := c.entryFromDirEntry(ctx, f, de)
			if !ok || e.RelPath == "" {
				continue
			}
			out = append(out, e)
		}
		return nil
	})
	if errors.Is(err, fs.ErrorDirNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("remote list %q: %w", dir, err)
	}
	if remoteDir != "" && len(out) == 0 && !f.Features().CanHaveEmptyDirectories {
		return nil, false, nil
	}
	return out, true, nil
}

// Lookup inspects a single remote path without listing the entire remote.
// When maybeDir is true and NewObject reports not found, it also checks whether relPath is a directory.
func (c *Client) Lookup(ctx context.Context, relPath string, maybeDir bool) (Entry, bool, error) {
	f, err := c.ensureFs(ctx)
	if err != nil {
		return Entry{}, false, fmt.Errorf("remote connect: %w", err)
	}
	localRel := cleanSlashPath(relPath)
	if localRel == "" {
		return Entry{RelPath: "", IsDir: true}, true, nil
	}
	remoteRel := c.toRemotePath(localRel)
	obj, err := f.NewObject(ctx, remoteRel)
	if err == nil {
		if !c.Included(ctx, localRel, false) {
			return Entry{}, false, nil
		}
		e, ok := c.entryFromDirEntry(ctx, f, obj)
		if !ok {
			return Entry{}, false, nil
		}
		return e, true, nil
	}
	if errors.Is(err, fs.ErrorIsDir) {
		if !c.Included(ctx, localRel, true) {
			return Entry{}, false, nil
		}
		return Entry{RelPath: localRel, IsDir: true}, true, nil
	}
	if !errors.Is(err, fs.ErrorObjectNotFound) {
		return Entry{}, false, fmt.Errorf("remote lookup %s: %w", localRel, err)
	}
	if !maybeDir || !c.Included(ctx, localRel, true) {
		return Entry{}, false, nil
	}
	entries, lerr := f.List(ctx, remoteRel)
	if lerr == nil {
		if len(entries) > 0 || f.Features().CanHaveEmptyDirectories {
			return Entry{RelPath: localRel, IsDir: true}, true, nil
		}
		return Entry{}, false, nil
	}
	if errors.Is(lerr, fs.ErrorDirNotFound) {
		return Entry{}, false, nil
	}
	return Entry{}, false, fmt.Errorf("remote dir lookup %s: %w", localRel, lerr)
}

type progressReadCloser struct {
	rc         io.ReadCloser
	readBytes  int64
	onProgress func(int64)
}

func (p *progressReadCloser) Read(b []byte) (int, error) {
	n, err := p.rc.Read(b)
	if n > 0 {
		p.readBytes += int64(n)
		if p.onProgress != nil {
			p.onProgress(p.readBytes)
		}
	}
	return n, err
}

func (p *progressReadCloser) Close() error {
	return p.rc.Close()
}

// Upload uploads a stable local snapshot file to relPath and returns the resulting remote entry.
func (c *Client) Upload(ctx context.Context, relPath, localSnapshotPath string, modTime time.Time) (Entry, error) {
	return c.UploadWithProgress(ctx, relPath, localSnapshotPath, modTime, nil)
}

// UploadWithProgress uploads a stable local snapshot file to relPath, reporting bytes read via onProgress
// and recording the transfer in rclone accounting stats.
func (c *Client) UploadWithProgress(ctx context.Context, relPath, localSnapshotPath string, modTime time.Time, onProgress func(int64)) (_ Entry, err error) {
	rfs, err := c.ensureFs(ctx)
	if err != nil {
		return Entry{}, fmt.Errorf("remote connect: %w", err)
	}
	f, err := os.Open(localSnapshotPath)
	if err != nil {
		return Entry{}, err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return Entry{}, err
	}
	if modTime.IsZero() {
		modTime = info.ModTime().UTC()
	}

	remoteRel := c.toRemotePath(relPath)
	tr := accounting.Stats(ctx).NewTransferRemoteSize(remoteRel, info.Size(), nil, rfs)
	defer func() {
		tr.Done(ctx, err)
	}()

	var in io.ReadCloser = f
	if onProgress != nil {
		in = &progressReadCloser{rc: f, onProgress: onProgress}
	}
	acc := tr.Account(ctx, in)

	src := object.NewStaticObjectInfo(remoteRel, modTime, info.Size(), true, nil, rfs)
	obj, err := rfs.Put(ctx, acc, src)
	if err != nil {
		return Entry{}, fmt.Errorf("remote upload %s: %w", relPath, err)
	}
	e, _ := c.entryFromDirEntry(ctx, rfs, obj)
	c.InvalidateObject(relPath, false)
	return e, nil
}

// UploadBytes uploads an in-memory byte slice to relPath (used for small metadata files like .rclonelink).
func (c *Client) UploadBytes(ctx context.Context, relPath string, data []byte, modTime time.Time) (Entry, error) {
	rfs, err := c.ensureFs(ctx)
	if err != nil {
		return Entry{}, fmt.Errorf("remote connect: %w", err)
	}
	if modTime.IsZero() {
		modTime = time.Now().UTC()
	}
	remoteRel := c.toRemotePath(relPath)
	src := object.NewStaticObjectInfo(remoteRel, modTime, int64(len(data)), true, nil, rfs)
	obj, err := rfs.Put(ctx, bytes.NewReader(data), src)
	if err != nil {
		return Entry{}, fmt.Errorf("remote upload %s: %w", relPath, err)
	}
	e, _ := c.entryFromDirEntry(ctx, rfs, obj)
	c.InvalidateObject(relPath, false)
	return e, nil
}

// DownloadBytes reads a small remote object up to maxBytes into memory.
func (c *Client) DownloadBytes(ctx context.Context, relPath string, maxBytes int64) ([]byte, error) {
	rfs, err := c.ensureFs(ctx)
	if err != nil {
		return nil, fmt.Errorf("remote connect: %w", err)
	}
	remoteRel := c.toRemotePath(relPath)
	obj, err := rfs.NewObject(ctx, remoteRel)
	if err != nil {
		return nil, fmt.Errorf("remote open %s: %w", relPath, err)
	}
	rc, err := obj.Open(ctx)
	if err != nil {
		return nil, fmt.Errorf("remote read %s: %w", relPath, err)
	}
	defer func() { _ = rc.Close() }()
	if maxBytes <= 0 {
		maxBytes = 64 * 1024
	}
	data, err := io.ReadAll(io.LimitReader(rc, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("remote read %s: exceeds max size %d", relPath, maxBytes)
	}
	return data, nil
}

// DownloadToTemp downloads relPath completely into a temporary file under tempDir.
// When expectedRev or expectedSize is provided and disagrees with the current remote object,
// it returns ErrRemoteChanged without opening the object stream.
// When the object meets --multi-thread-cutoff and --multi-thread-streams > 1 (and the backend
// permits multi-threading), it downloads ranges concurrently into the temporary file.
// It checks total byte count and, when expectedHash is provided, verifies the content hash
// before returning the temp file path. The caller owns deleting the returned file.
func (c *Client) DownloadToTemp(ctx context.Context, relPath string, expectedSize int64, expectedRev string, hashType hash.Type, expectedHash, tempDir string, onProgress func(int64)) (_ string, err error) {
	rfs, err := c.ensureFs(ctx)
	if err != nil {
		return "", fmt.Errorf("remote connect: %w", err)
	}
	remoteRel := c.toRemotePath(relPath)
	obj, err := rfs.NewObject(ctx, remoteRel)
	if err != nil {
		if errors.Is(err, fs.ErrorObjectNotFound) {
			c.InvalidateObject(relPath, false)
			removeResumeEntry(filepath.Join(tempDir, resumeSubdir), resumeKey(remoteRel, expectedRev, expectedHash, expectedSize))
			return "", fmt.Errorf("%w: %s: %w", ErrRemoteChanged, relPath, err)
		}
		return "", fmt.Errorf("remote open %s: %w", relPath, err)
	}
	if expectedRev != "" {
		if curRev := fs.Fingerprint(ctx, obj, true); curRev != "" && curRev != expectedRev {
			c.InvalidateObject(relPath, false)
			removeResumeEntry(filepath.Join(tempDir, resumeSubdir), resumeKey(remoteRel, expectedRev, expectedHash, expectedSize))
			return "", fmt.Errorf("%w: %s", ErrRemoteChanged, relPath)
		}
	}
	if expectedSize >= 0 && obj.Size() >= 0 && obj.Size() != expectedSize {
		c.InvalidateObject(relPath, false)
		removeResumeEntry(filepath.Join(tempDir, resumeSubdir), resumeKey(remoteRel, expectedRev, expectedHash, expectedSize))
		return "", fmt.Errorf("%w: %s (size %d != %d)", ErrRemoteChanged, relPath, obj.Size(), expectedSize)
	}
	size := expectedSize
	if size < 0 {
		size = obj.Size()
	}
	tr := accounting.Stats(ctx).NewTransferRemoteSize(remoteRel, size, rfs, nil)
	defer func() {
		tr.Done(ctx, err)
	}()

	if err := os.MkdirAll(tempDir, 0o700); err != nil {
		return "", err
	}
	if size > 0 && (expectedRev != "" || expectedHash != "") {
		return c.downloadResumable(ctx, rfs, relPath, remoteRel, obj, size, expectedRev, hashType, expectedHash, tempDir, tr, onProgress)
	}
	return c.downloadFreshTemp(ctx, rfs, relPath, remoteRel, obj, size, expectedRev, hashType, expectedHash, tempDir, tr, onProgress)
}

func (c *Client) downloadFreshTemp(ctx context.Context, rfs fs.Fs, relPath, remoteRel string, obj fs.Object, size int64, expectedRev string, hashType hash.Type, expectedHash, tempDir string, tr *accounting.Transfer, onProgress func(int64)) (string, error) {
	tmp, err := os.CreateTemp(tempDir, "ondemand-fetch-*.tmp")
	if err != nil {
		return "", err
	}
	tmpPath := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
	}

	var dlErr error
	if c.shouldMultiThreadDownload(ctx, rfs, size) {
		dlErr = c.downloadMultiThread(ctx, relPath, obj, size, hashType, expectedHash, tmp, tr, onProgress)
	} else {
		dlErr = c.downloadSingleThread(ctx, relPath, obj, size, hashType, expectedHash, tmp, tr, onProgress)
	}
	if dlErr != nil {
		cleanup()
		if ctx.Err() == nil {
			if cerr := c.checkRemoteChanged(ctx, rfs, relPath, remoteRel, expectedRev, size); cerr != nil {
				return "", cerr
			}
		}
		return "", dlErr
	}

	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return "", err
	}
	return tmpPath, nil
}

// DownloadRange streams [offset, offset+length) of relPath directly into transfer without creating a temp file.
// When expectedRev or expectedSize is provided and disagrees with the current remote object,
// it returns ErrRemoteChanged without opening the object stream.
// If the backend ignores RangeOption and returns more than length bytes, it caches the finding
// and returns ErrRangeUnsupported so callers can fall back to full-file hydration.
func (c *Client) DownloadRange(ctx context.Context, relPath string, offset, length, expectedSize int64, expectedRev string, onProgress func(int64), transfer func(offset int64, data []byte) error) (err error) {
	if offset < 0 || length < 0 {
		return fmt.Errorf("remote range %s: invalid range [%d, +%d)", relPath, offset, length)
	}
	if length == 0 {
		return nil
	}
	if c.noRange.Load() {
		return ErrRangeUnsupported
	}
	rfs, err := c.ensureFs(ctx)
	if err != nil {
		return fmt.Errorf("remote connect: %w", err)
	}
	remoteRel := c.toRemotePath(relPath)
	obj, cached := c.getCachedObject(remoteRel, expectedRev, expectedSize)
	if !cached {
		obj, err = rfs.NewObject(ctx, remoteRel)
		if err != nil {
			if errors.Is(err, fs.ErrorObjectNotFound) {
				return fmt.Errorf("%w: %s: %w", ErrRemoteChanged, relPath, err)
			}
			return fmt.Errorf("remote open %s: %w", relPath, err)
		}
		curRev := fs.Fingerprint(ctx, obj, true)
		if expectedRev != "" {
			if curRev != "" && curRev != expectedRev {
				return fmt.Errorf("%w: %s", ErrRemoteChanged, relPath)
			}
		}
		if expectedSize >= 0 && obj.Size() >= 0 && obj.Size() != expectedSize {
			return fmt.Errorf("%w: %s (size %d != %d)", ErrRemoteChanged, relPath, obj.Size(), expectedSize)
		}
		c.putCachedObject(remoteRel, obj, curRev)
	}
	if obj.Size() >= 0 && offset+length > obj.Size() {
		c.InvalidateObject(relPath, false)
		return fmt.Errorf("%w: %s (range [%d-%d] exceeds size %d)", ErrRemoteChanged, relPath, offset, offset+length-1, obj.Size())
	}

	tr := accounting.Stats(ctx).NewTransferRemoteSize(remoteRel, length, rfs, nil)
	defer func() {
		tr.Done(ctx, err)
	}()

	rawRC, err := obj.Open(ctx, &fs.RangeOption{Start: offset, End: offset + length - 1})
	if err != nil {
		if cached {
			c.InvalidateObject(relPath, false)
		}
		if ctx.Err() == nil {
			if cerr := c.checkRemoteChanged(ctx, rfs, relPath, remoteRel, expectedRev, expectedSize); cerr != nil {
				return cerr
			}
		}
		return fmt.Errorf("remote range read %s [%d-%d]: %w", relPath, offset, offset+length-1, err)
	}
	defer func() { _ = rawRC.Close() }()

	rc := tr.Account(ctx, rawRC)
	bufLen := min(int64(256*1024), length)
	buf := make([]byte, bufLen)
	var written int64
	var eofSeen bool
	for written < length {
		if err := ctx.Err(); err != nil {
			return err
		}
		want := min(int64(len(buf)), length-written)
		n, rerr := rc.Read(buf[:want])
		if n > 0 {
			if terr := transfer(offset+written, buf[:n]); terr != nil {
				return terr
			}
			written += int64(n)
			if onProgress != nil {
				onProgress(written)
			}
		}
		if errors.Is(rerr, io.EOF) {
			eofSeen = true
			break
		}
		if rerr != nil {
			if cached {
				c.InvalidateObject(relPath, false)
			}
			if ctx.Err() == nil {
				if cerr := c.checkRemoteChanged(ctx, rfs, relPath, remoteRel, expectedRev, expectedSize); cerr != nil {
					return cerr
				}
			}
			return fmt.Errorf("remote range download %s [%d-%d]: %w", relPath, offset, offset+length-1, rerr)
		}
	}
	if written != length {
		if ctx.Err() == nil {
			if cerr := c.checkRemoteChanged(ctx, rfs, relPath, remoteRel, expectedRev, expectedSize); cerr != nil {
				return cerr
			}
		}
		return fmt.Errorf("remote range download %s [%d-%d]: size mismatch (got %d, want %d)", relPath, offset, offset+length-1, written, length)
	}
	// Detect broken backends or proxies that silently ignore RangeOption and return the entire object.
	isPartial := offset > 0 || (obj.Size() >= 0 && length < obj.Size())
	if isPartial && !eofSeen {
		var extra [1]byte
		n, _ := rawRC.Read(extra[:])
		if n > 0 {
			c.noRange.Store(true)
			c.InvalidateObject(relPath, false)
			return fmt.Errorf("%w: %s returned more than %d bytes for range [%d-%d]", ErrRangeUnsupported, relPath, length, offset, offset+length-1)
		}
	}
	return nil
}

func (c *Client) shouldMultiThreadDownload(ctx context.Context, rfs fs.Fs, size int64) bool {
	ci := fs.GetConfig(ctx)
	if ci.MultiThreadStreams <= 1 {
		return false
	}
	if rfs.Features().NoMultiThreading {
		return false
	}
	if size <= 1 || size < int64(ci.MultiThreadCutoff) {
		return false
	}
	if !ci.MultiThreadSet && rfs.Features().IsLocal {
		return false
	}
	return true
}

func (c *Client) downloadSingleThread(ctx context.Context, relPath string, obj fs.Object, expectedSize int64, hashType hash.Type, expectedHash string, tmp *os.File, tr *accounting.Transfer, onProgress func(int64)) error {
	rawRC, err := obj.Open(ctx)
	if err != nil {
		return fmt.Errorf("remote read %s: %w", relPath, err)
	}
	rc := tr.Account(ctx, rawRC)

	var hasher *hash.MultiHasher
	var dst io.Writer = tmp
	if expectedHash != "" && hashType != hash.None {
		hasher, err = hash.NewMultiHasherTypes(hash.NewHashSet(hashType))
		if err != nil {
			return err
		}
		dst = io.MultiWriter(tmp, hasher)
	}

	buf := make([]byte, 256*1024)
	var written int64
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, rerr := rc.Read(buf)
		if n > 0 {
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return werr
			}
			written += int64(n)
			if onProgress != nil {
				onProgress(written)
			}
		}
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return fmt.Errorf("remote download %s: %w", relPath, rerr)
		}
	}

	if expectedSize >= 0 && written != expectedSize {
		return fmt.Errorf("remote download %s: size mismatch (got %d, want %d)", relPath, written, expectedSize)
	}
	if hasher != nil {
		got := hasher.Sums()[hashType]
		if !strings.EqualFold(got, expectedHash) {
			return fmt.Errorf("remote download %s: %s hash mismatch", relPath, hashType)
		}
	}
	return nil
}

func (c *Client) downloadMultiThread(ctx context.Context, relPath string, obj fs.Object, size int64, hashType hash.Type, expectedHash string, tmp *os.File, tr *accounting.Transfer, onProgress func(int64)) error {
	ci := fs.GetConfig(ctx)
	streams := ci.MultiThreadStreams
	partSize := int64(ci.MultiThreadChunkSize)
	if partSize <= 0 {
		partSize = 64 << 20
	}
	maxPart := (size + int64(streams) - 1) / int64(streams)
	if maxPart < partSize {
		const align = 64 << 10
		aligned := ((maxPart + align - 1) / align) * align
		if aligned > 0 && aligned < size {
			partSize = aligned
		} else {
			partSize = maxPart
		}
	}
	if partSize <= 0 {
		partSize = size
	}

	if err := tmp.Truncate(size); err != nil {
		return fmt.Errorf("remote download %s: allocate temp file: %w", relPath, err)
	}

	acc := tr.Account(ctx, nil)
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(streams)

	var totalWritten atomic.Int64
	var progMu sync.Mutex
	var progBytes int64
	reportProgress := func(delta int64) {
		if onProgress == nil {
			return
		}
		progMu.Lock()
		progBytes += delta
		onProgress(progBytes)
		progMu.Unlock()
	}

	fs.Debugf(obj, "Starting multi-thread ondemand download with %d streams (part size %v)", streams, fs.SizeSuffix(partSize))

	for start := int64(0); start < size; start += partSize {
		if gctx.Err() != nil {
			break
		}
		partStart := start
		partEnd := min(start+partSize, size)
		want := partEnd - partStart

		g.Go(func() error {
			rc, err := obj.Open(gctx, &fs.RangeOption{Start: partStart, End: partEnd - 1})
			if err != nil {
				return fmt.Errorf("remote range read %s [%d-%d]: %w", relPath, partStart, partEnd-1, err)
			}
			defer func() { _ = rc.Close() }()

			bufLen := min(int64(256*1024), want)
			buf := make([]byte, bufLen)
			var partWritten int64
			for {
				if err := gctx.Err(); err != nil {
					return err
				}
				n, rerr := rc.Read(buf)
				if n > 0 {
					if partWritten+int64(n) > want {
						return fmt.Errorf("remote download %s: range [%d-%d] overflow (got > %d bytes)", relPath, partStart, partEnd-1, want)
					}
					if _, werr := tmp.WriteAt(buf[:n], partStart+partWritten); werr != nil {
						return werr
					}
					if aerr := acc.AccountRead(n); aerr != nil {
						return aerr
					}
					partWritten += int64(n)
					totalWritten.Add(int64(n))
					reportProgress(int64(n))
				}
				if errors.Is(rerr, io.EOF) {
					break
				}
				if rerr != nil {
					return fmt.Errorf("remote download %s [%d-%d]: %w", relPath, partStart, partEnd-1, rerr)
				}
			}
			if partWritten != want {
				return fmt.Errorf("remote download %s: range [%d-%d] size mismatch (got %d, want %d)", relPath, partStart, partEnd-1, partWritten, want)
			}
			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return err
	}
	if got := totalWritten.Load(); got != size {
		return fmt.Errorf("remote download %s: size mismatch (got %d, want %d)", relPath, got, size)
	}
	if expectedHash != "" && hashType != hash.None {
		if _, err := tmp.Seek(0, io.SeekStart); err != nil {
			return err
		}
		hasher, err := hash.NewMultiHasherTypes(hash.NewHashSet(hashType))
		if err != nil {
			return err
		}
		if _, err := io.Copy(hasher, tmp); err != nil {
			return err
		}
		got := hasher.Sums()[hashType]
		if !strings.EqualFold(got, expectedHash) {
			return fmt.Errorf("remote download %s: %s hash mismatch", relPath, hashType)
		}
	}
	return nil
}

// DeleteFile removes a single remote file. Missing files succeed idempotently.
// When expectedRev is non-empty and the remote object's current revision differs,
// it returns ErrRemoteChanged without deleting the newer remote version.
func (c *Client) DeleteFile(ctx context.Context, relPath, expectedRev string) error {
	rfs, err := c.ensureFs(ctx)
	if err != nil {
		return fmt.Errorf("remote connect: %w", err)
	}
	obj, err := rfs.NewObject(ctx, c.toRemotePath(relPath))
	if errors.Is(err, fs.ErrorObjectNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("remote delete lookup %s: %w", relPath, err)
	}
	if expectedRev != "" {
		if curRev := fs.Fingerprint(ctx, obj, true); curRev != "" && curRev != expectedRev {
			return fmt.Errorf("%w: %s", ErrRemoteChanged, relPath)
		}
	}
	if err := obj.Remove(ctx); err != nil && !errors.Is(err, fs.ErrorObjectNotFound) {
		return fmt.Errorf("remote delete %s: %w", relPath, err)
	}
	c.InvalidateObject(relPath, false)
	return nil
}

// SetModTime updates the modification time of an unchanged remote file without re-uploading its data.
// When expectedRev is non-empty and differs from the remote object, it returns ErrRemoteChanged.
// Backends that do not support SetModTime succeed and return the current remote entry.
func (c *Client) SetModTime(ctx context.Context, relPath string, modTime time.Time, expectedRev string) (Entry, error) {
	rfs, err := c.ensureFs(ctx)
	if err != nil {
		return Entry{}, fmt.Errorf("remote connect: %w", err)
	}
	obj, err := rfs.NewObject(ctx, c.toRemotePath(relPath))
	if err != nil {
		return Entry{}, fmt.Errorf("remote set modtime lookup %s: %w", relPath, err)
	}
	if expectedRev != "" {
		if curRev := fs.Fingerprint(ctx, obj, true); curRev != "" && curRev != expectedRev {
			return Entry{}, fmt.Errorf("%w: %s", ErrRemoteChanged, relPath)
		}
	}
	if err := obj.SetModTime(ctx, modTime); err != nil &&
		!errors.Is(err, fs.ErrorCantSetModTime) &&
		!errors.Is(err, fs.ErrorCantSetModTimeWithoutDelete) {
		return Entry{}, fmt.Errorf("remote set modtime %s: %w", relPath, err)
	}
	e, _ := c.entryFromDirEntry(ctx, rfs, obj)
	c.InvalidateObject(relPath, false)
	return e, nil
}

// RemoveEmptyDir removes an empty remote directory without using recursive Purge.
func (c *Client) RemoveEmptyDir(ctx context.Context, relPath string) error {
	rfs, err := c.ensureFs(ctx)
	if err != nil {
		return fmt.Errorf("remote connect: %w", err)
	}
	err = rfs.Rmdir(ctx, c.toRemotePath(relPath))
	if errors.Is(err, fs.ErrorDirNotFound) {
		return nil
	}
	return err
}

// Mkdir ensures a remote directory exists.
func (c *Client) Mkdir(ctx context.Context, relPath string) error {
	rfs, err := c.ensureFs(ctx)
	if err != nil {
		return fmt.Errorf("remote connect: %w", err)
	}
	return rfs.Mkdir(ctx, c.toRemotePath(relPath))
}

// ObjectModTime queries a single remote object's modification time.
// Used only as a targeted tie-breaker for colliding same-size files on SlowModTime backends.
func (c *Client) ObjectModTime(ctx context.Context, relPath string) (time.Time, error) {
	rfs, err := c.ensureFs(ctx)
	if err != nil {
		return time.Time{}, fmt.Errorf("remote connect: %w", err)
	}
	obj, err := rfs.NewObject(ctx, c.toRemotePath(relPath))
	if err != nil {
		return time.Time{}, err
	}
	return obj.ModTime(ctx).UTC(), nil
}

// ObjectHash queries a single remote object's hash for a colliding same-size file.
// Never called during normal listing.
func (c *Client) ObjectHash(ctx context.Context, relPath string) (hash.Type, string, error) {
	rfs, err := c.ensureFs(ctx)
	if err != nil {
		return hash.None, "", fmt.Errorf("remote connect: %w", err)
	}
	ht := rfs.Hashes().GetOne()
	if ht == hash.None {
		return hash.None, "", nil
	}
	obj, err := rfs.NewObject(ctx, c.toRemotePath(relPath))
	if err != nil {
		return hash.None, "", err
	}
	sum, err := obj.Hash(ctx, ht)
	return ht, sum, err
}

// Move moves a remote file or directory within the same sync root.
func (c *Client) Move(ctx context.Context, srcRel, dstRel string, isDir bool) error {
	rfs, err := c.ensureFs(ctx)
	if err != nil {
		return fmt.Errorf("remote connect: %w", err)
	}
	srcRemote := c.toRemotePath(srcRel)
	dstRemote := c.toRemotePath(dstRel)
	if isDir {
		doDirMove := rfs.Features().DirMove
		if doDirMove == nil {
			return ErrMoveUnsupported
		}
		if err := doDirMove(ctx, rfs, srcRemote, dstRemote); err != nil {
			return err
		}
		c.InvalidateObject(srcRel, true)
		c.InvalidateObject(dstRel, true)
		return nil
	}
	srcObj, err := rfs.NewObject(ctx, srcRemote)
	if err != nil {
		return fmt.Errorf("remote move lookup %s: %w", srcRel, err)
	}
	_, err = operations.Move(ctx, rfs, nil, dstRemote, srcObj)
	if err == nil {
		c.InvalidateObject(srcRel, false)
		c.InvalidateObject(dstRel, false)
	}
	return err
}

// StartChangeNotify hooks optional backend ChangeNotify hints to wake remote reconciliation.
// For lazy clients not yet connected, registration is deferred until the first successful connect.
func (c *Client) StartChangeNotify(ctx context.Context, pollInterval time.Duration, notify func(relPath string, isDir bool)) {
	c.mu.Lock()
	c.cnCtx = ctx
	c.cnPollInterval = pollInterval
	c.cnNotify = notify
	f := c.f
	if f == nil || c.cnStarted {
		c.mu.Unlock()
		return
	}
	c.cnStarted = true
	c.mu.Unlock()

	c.startChangeNotifyOn(ctx, f, pollInterval, notify)
}

func (c *Client) startChangeNotifyOn(ctx context.Context, rfs fs.Fs, pollInterval time.Duration, notify func(relPath string, isDir bool)) {
	doNotify := rfs.Features().ChangeNotify
	if doNotify == nil {
		return
	}
	ch := make(chan time.Duration, 1)
	ch <- pollInterval
	doNotify(ctx, func(p string, t fs.EntryType) {
		localRel := c.fromRemotePath(p)
		isDir := t == fs.EntryDirectory
		c.InvalidateObject(localRel, isDir)
		notify(localRel, isDir)
	}, ch)
}
