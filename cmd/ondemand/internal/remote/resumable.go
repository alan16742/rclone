package remote

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/accounting"
	"github.com/rclone/rclone/fs/hash"
	"github.com/rclone/rclone/lib/file"
	"github.com/rclone/rclone/lib/ranges"
	"golang.org/x/sync/errgroup"
)

const (
	resumeSubdir          = "resume"
	defaultResumeMaxBytes = 1 << 30 // 1 GiB
	defaultResumeMaxAge   = 24 * time.Hour
	resumeMetaFlushBytes  = 1 << 20 // 1 MiB
)

type resumeMeta struct {
	Size      int64         `json:"size"`
	Rev       string        `json:"rev,omitempty"`
	Hash      string        `json:"hash,omitempty"`
	Ranges    ranges.Ranges `json:"ranges,omitempty"`
	UpdatedAt time.Time     `json:"updated_at"`
}

// SetResumeMaxBytes bounds total retained partial staging bytes under tempDir/resume.
// Values <= 0 select the built-in default.
func (c *Client) SetResumeMaxBytes(n int64) {
	c.resumeMu.Lock()
	c.resumeMaxBytes = n
	c.resumeMu.Unlock()
}

func (c *Client) maxResumeBytes() int64 {
	c.resumeMu.Lock()
	n := c.resumeMaxBytes
	c.resumeMu.Unlock()
	if n <= 0 {
		return defaultResumeMaxBytes
	}
	return n
}

func (c *Client) tryAcquireResumeKey(key, resumeDir string) (bool, error) {
	c.resumeMu.Lock()
	defer c.resumeMu.Unlock()
	if c.resumeActive == nil {
		c.resumeActive = make(map[string]struct{})
	}
	if _, busy := c.resumeActive[key]; busy {
		return false, nil
	}
	if err := os.MkdirAll(resumeDir, 0o700); err != nil {
		return false, err
	}
	c.resumeActive[key] = struct{}{}
	return true, nil
}

func (c *Client) releaseResumeKey(key, resumeDir string) {
	c.resumeMu.Lock()
	delete(c.resumeActive, key)
	if len(c.resumeActive) == 0 && resumeDir != "" {
		_ = os.Remove(resumeDir)
	}
	c.resumeMu.Unlock()
}

func (c *Client) isResumeKeyActive(key string) bool {
	c.resumeMu.Lock()
	_, busy := c.resumeActive[key]
	c.resumeMu.Unlock()
	return busy
}

func resumeKey(remoteRel, expectedRev, expectedHash string, size int64) string {
	h := sha256.New()
	_, _ = io.WriteString(h, remoteRel)
	_, _ = h.Write([]byte{0})
	_, _ = io.WriteString(h, expectedRev)
	_, _ = h.Write([]byte{0})
	_, _ = io.WriteString(h, expectedHash)
	_, _ = h.Write([]byte{0})
	_, _ = io.WriteString(h, strconv.FormatInt(size, 10))
	return hex.EncodeToString(h.Sum(nil)[:16])
}

func missingSpans(rs ranges.Ranges, offset, length int64) []ranges.Range {
	if length <= 0 || offset < 0 {
		return nil
	}
	var out []ranges.Range
	for _, fr := range rs.FindAll(ranges.Range{Pos: offset, Size: length}) {
		if !fr.Present {
			out = append(out, fr.R)
		}
	}
	return out
}

func loadResumeMeta(metaPath string) (resumeMeta, bool) {
	raw, err := os.ReadFile(metaPath)
	if err != nil {
		return resumeMeta{}, false
	}
	var m resumeMeta
	if err := json.Unmarshal(raw, &m); err != nil {
		return resumeMeta{}, false
	}
	return m, true
}

func saveResumeMeta(metaPath string, m resumeMeta) error {
	m.UpdatedAt = time.Now().UTC()
	raw, err := json.Marshal(m)
	if err != nil {
		return err
	}
	tmp := metaPath + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, metaPath); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

func removeResumeEntry(resumeDir, key string) {
	_ = os.Remove(filepath.Join(resumeDir, key+".part"))
	_ = os.Remove(filepath.Join(resumeDir, key+".meta"))
	_ = os.Remove(filepath.Join(resumeDir, key+".meta.tmp"))
}

// PruneResumeCache removes expired, orphaned, and over-quota partial download staging files under tempDir/resume.
func PruneResumeCache(tempDir string, maxBytes int64, maxAge time.Duration, skipActive func(key string) bool) {
	resumeDir := filepath.Join(tempDir, resumeSubdir)
	entries, err := os.ReadDir(resumeDir)
	if err != nil {
		return
	}
	if maxAge <= 0 {
		maxAge = defaultResumeMaxAge
	}
	if maxBytes <= 0 {
		maxBytes = defaultResumeMaxBytes
	}
	now := time.Now()
	cutoff := now.Add(-maxAge)

	type item struct {
		key       string
		bytes     int64
		updatedAt time.Time
	}
	havePart := make(map[string]os.FileInfo)
	haveMeta := make(map[string]resumeMeta)

	for _, de := range entries {
		if de.IsDir() {
			continue
		}
		name := de.Name()
		full := filepath.Join(resumeDir, name)
		switch {
		case strings.HasSuffix(name, ".meta.tmp"):
			_ = os.Remove(full)
		case strings.HasSuffix(name, ".part"):
			key := strings.TrimSuffix(name, ".part")
			if skipActive != nil && skipActive(key) {
				continue
			}
			if fi, serr := de.Info(); serr == nil {
				havePart[key] = fi
			}
		case strings.HasSuffix(name, ".meta"):
			key := strings.TrimSuffix(name, ".meta")
			if skipActive != nil && skipActive(key) {
				continue
			}
			if m, ok := loadResumeMeta(full); ok {
				haveMeta[key] = m
			} else {
				_ = os.Remove(full)
			}
		default:
			_ = os.Remove(full)
		}
	}

	// Remove orphaned .part or .meta files and expired entries.
	var live []item
	var totalBytes int64
	for key, fi := range havePart {
		m, ok := haveMeta[key]
		if !ok || m.Size != fi.Size() || m.Ranges.Size() == 0 {
			removeResumeEntry(resumeDir, key)
			continue
		}
		updated := m.UpdatedAt
		if updated.IsZero() {
			updated = fi.ModTime()
		}
		if updated.Before(cutoff) {
			removeResumeEntry(resumeDir, key)
			continue
		}
		b := m.Ranges.Size()
		live = append(live, item{key: key, bytes: b, updatedAt: updated})
		totalBytes += b
	}
	for key := range haveMeta {
		if _, ok := havePart[key]; !ok {
			if skipActive != nil && skipActive(key) {
				continue
			}
			removeResumeEntry(resumeDir, key)
		}
	}

	if totalBytes <= maxBytes {
		return
	}
	sort.Slice(live, func(i, j int) bool {
		return live[i].updatedAt.Before(live[j].updatedAt)
	})
	for _, it := range live {
		if totalBytes <= maxBytes {
			break
		}
		removeResumeEntry(resumeDir, it.key)
		totalBytes -= it.bytes
	}
}

// checkRemoteChanged re-queries relPath without using objCache and returns ErrRemoteChanged
// if the remote object was deleted, resized, or modified to a different revision.
func (c *Client) checkRemoteChanged(ctx context.Context, rfs fs.Fs, relPath, remoteRel, expectedRev string, expectedSize int64) error {
	c.InvalidateObject(relPath, false)
	fresh, err := rfs.NewObject(ctx, remoteRel)
	if errors.Is(err, fs.ErrorObjectNotFound) {
		return fmt.Errorf("%w: %s: %w", ErrRemoteChanged, relPath, err)
	}
	if err != nil {
		return nil
	}
	if expectedRev != "" {
		if curRev := fs.Fingerprint(ctx, fresh, true); curRev != "" && curRev != expectedRev {
			return fmt.Errorf("%w: %s", ErrRemoteChanged, relPath)
		}
	}
	if expectedSize >= 0 && fresh.Size() >= 0 && fresh.Size() != expectedSize {
		return fmt.Errorf("%w: %s (size %d != %d)", ErrRemoteChanged, relPath, fresh.Size(), expectedSize)
	}
	return nil
}

// downloadResumable downloads relPath into a resumable staging file under tempDir/resume,
// persisting completed byte ranges across disconnects and promoting the verified file into tempDir.
func (c *Client) downloadResumable(ctx context.Context, rfs fs.Fs, relPath, remoteRel string, obj fs.Object, size int64, expectedRev string, hashType hash.Type, expectedHash, tempDir string, tr *accounting.Transfer, onProgress func(int64)) (string, error) {
	resumeDir := filepath.Join(tempDir, resumeSubdir)
	key := resumeKey(remoteRel, expectedRev, expectedHash, size)
	acquired, err := c.tryAcquireResumeKey(key, resumeDir)
	if err != nil {
		return "", err
	}
	if !acquired {
		return c.downloadFreshTemp(ctx, rfs, relPath, remoteRel, obj, size, expectedRev, hashType, expectedHash, tempDir, tr, onProgress)
	}
	defer c.releaseResumeKey(key, resumeDir)

	PruneResumeCache(tempDir, c.maxResumeBytes(), defaultResumeMaxAge, c.isResumeKeyActive)

	partPath := filepath.Join(resumeDir, key+".part")
	metaPath := filepath.Join(resumeDir, key+".meta")

	var rs ranges.Ranges
	if m, ok := loadResumeMeta(metaPath); ok && m.Size == size && m.Rev == expectedRev && m.Hash == expectedHash {
		if fi, serr := os.Stat(partPath); serr == nil && fi.Size() == size {
			rs = m.Ranges.Intersection(ranges.Range{Pos: 0, Size: size})
		}
	}

	partFile, err := os.OpenFile(partPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return "", err
	}
	partClosed := false
	closePart := func() error {
		if partClosed {
			return nil
		}
		partClosed = true
		return partFile.Close()
	}
	defer func() { _ = closePart() }()

	if fi, serr := partFile.Stat(); serr != nil || fi.Size() != size {
		rs = nil
		_ = file.SetSparse(partFile)
		if err := partFile.Truncate(size); err != nil {
			removeResumeEntry(resumeDir, key)
			return "", fmt.Errorf("remote download %s: allocate staging file: %w", relPath, err)
		}
	}

	var (
		rsMu         sync.Mutex
		flushedBytes = rs.Size()
		progBytes    = rs.Size()
		metaDirty    bool
	)
	if onProgress != nil && progBytes > 0 {
		onProgress(progBytes)
	}
	flushMetaLocked := func(force bool) {
		curBytes := rs.Size()
		if !force && curBytes-flushedBytes < resumeMetaFlushBytes {
			return
		}
		if curBytes == 0 && !metaDirty {
			return
		}
		_ = saveResumeMeta(metaPath, resumeMeta{
			Size:   size,
			Rev:    expectedRev,
			Hash:   expectedHash,
			Ranges: rs,
		})
		flushedBytes = curBytes
		metaDirty = false
	}
	recordBytes := func(off, n int64) {
		if n <= 0 {
			return
		}
		rsMu.Lock()
		before := rs.Size()
		rs.Insert(ranges.Range{Pos: off, Size: n})
		after := rs.Size()
		metaDirty = true
		if after > before {
			progBytes = after
			if onProgress != nil {
				onProgress(progBytes)
			}
		}
		flushMetaLocked(false)
		rsMu.Unlock()
	}

	missing := missingSpans(rs, 0, size)
	if len(missing) > 0 {
		var dlErr error
		if c.shouldMultiThreadDownload(ctx, rfs, size) && !c.noRange.Load() {
			dlErr = c.downloadResumableMultiThread(ctx, relPath, obj, size, missing, partFile, tr, recordBytes)
		} else {
			dlErr = c.downloadResumableSequential(ctx, relPath, obj, size, missing, partFile, tr, recordBytes)
		}
		if errors.Is(dlErr, ErrRangeUnsupported) {
			rsMu.Lock()
			rs = nil
			flushedBytes = 0
			progBytes = 0
			metaDirty = false
			rsMu.Unlock()
			_ = os.Remove(metaPath)
			dlErr = c.downloadResumableSequential(ctx, relPath, obj, size, []ranges.Range{{Pos: 0, Size: size}}, partFile, tr, recordBytes)
		}
		rsMu.Lock()
		flushMetaLocked(true)
		rsMu.Unlock()

		if dlErr != nil {
			if ctx.Err() == nil {
				if cerr := c.checkRemoteChanged(ctx, rfs, relPath, remoteRel, expectedRev, size); cerr != nil {
					_ = closePart()
					removeResumeEntry(resumeDir, key)
					return "", cerr
				}
			}
			return "", dlErr
		}
	}

	if !rs.Present(ranges.Range{Pos: 0, Size: size}) {
		_ = closePart()
		removeResumeEntry(resumeDir, key)
		return "", fmt.Errorf("remote download %s: incomplete staged download (%d/%d bytes)", relPath, rs.Size(), size)
	}

	if expectedHash != "" && hashType != hash.None {
		if _, err := partFile.Seek(0, io.SeekStart); err != nil {
			return "", err
		}
		hasher, err := hash.NewMultiHasherTypes(hash.NewHashSet(hashType))
		if err != nil {
			return "", err
		}
		if _, err := io.Copy(hasher, partFile); err != nil {
			return "", err
		}
		got := hasher.Sums()[hashType]
		if !strings.EqualFold(got, expectedHash) {
			_ = closePart()
			removeResumeEntry(resumeDir, key)
			if cerr := c.checkRemoteChanged(ctx, rfs, relPath, remoteRel, expectedRev, size); cerr != nil {
				return "", cerr
			}
			return "", fmt.Errorf("remote download %s: %s hash mismatch", relPath, hashType)
		}
	}

	if err := closePart(); err != nil {
		return "", err
	}
	_ = os.Remove(metaPath)

	// Promote the completed staging file into a unique caller-owned temp file in tempDir.
	dst, err := os.CreateTemp(tempDir, "ondemand-fetch-*.tmp")
	if err != nil {
		return "", err
	}
	dstPath := dst.Name()
	_ = dst.Close()
	if err := os.Rename(partPath, dstPath); err != nil {
		_ = os.Remove(dstPath)
		return "", err
	}
	return dstPath, nil
}

func (c *Client) downloadResumableSequential(ctx context.Context, relPath string, obj fs.Object, totalSize int64, spans []ranges.Range, partFile *os.File, tr *accounting.Transfer, recordBytes func(off, n int64)) error {
	for _, sp := range spans {
		if sp.Size <= 0 {
			continue
		}
		isPartial := sp.Pos > 0 || sp.Size < totalSize
		if isPartial && c.noRange.Load() {
			return ErrRangeUnsupported
		}
		var (
			rawRC io.ReadCloser
			err   error
		)
		if isPartial {
			rawRC, err = obj.Open(ctx, &fs.RangeOption{Start: sp.Pos, End: sp.End() - 1})
		} else {
			rawRC, err = obj.Open(ctx)
		}
		if err != nil {
			return fmt.Errorf("remote read %s [%d-%d]: %w", relPath, sp.Pos, sp.End()-1, err)
		}
		rc := tr.Account(ctx, rawRC)
		bufLen := min(int64(256*1024), sp.Size)
		buf := make([]byte, bufLen)
		var written int64
		var eofSeen bool
		for written < sp.Size {
			if err := ctx.Err(); err != nil {
				_ = rawRC.Close()
				return err
			}
			want := min(int64(len(buf)), sp.Size-written)
			n, rerr := rc.Read(buf[:want])
			if n > 0 {
				if _, werr := partFile.WriteAt(buf[:n], sp.Pos+written); werr != nil {
					_ = rawRC.Close()
					return werr
				}
				recordBytes(sp.Pos+written, int64(n))
				written += int64(n)
			}
			if errors.Is(rerr, io.EOF) {
				eofSeen = true
				break
			}
			if rerr != nil {
				_ = rawRC.Close()
				return fmt.Errorf("remote download %s [%d-%d]: %w", relPath, sp.Pos, sp.End()-1, rerr)
			}
		}
		if isPartial && written == sp.Size && !eofSeen {
			var extra [1]byte
			n, _ := rawRC.Read(extra[:])
			if n > 0 {
				_ = rawRC.Close()
				c.noRange.Store(true)
				c.InvalidateObject(relPath, false)
				return fmt.Errorf("%w: %s returned more than %d bytes for range [%d-%d]", ErrRangeUnsupported, relPath, sp.Size, sp.Pos, sp.End()-1)
			}
		}
		_ = rawRC.Close()
		if written != sp.Size {
			return fmt.Errorf("remote download %s [%d-%d]: size mismatch (got %d, want %d)", relPath, sp.Pos, sp.End()-1, written, sp.Size)
		}
	}
	return nil
}

func (c *Client) downloadResumableMultiThread(ctx context.Context, relPath string, obj fs.Object, size int64, spans []ranges.Range, partFile *os.File, tr *accounting.Transfer, recordBytes func(off, n int64)) error {
	ci := fs.GetConfig(ctx)
	streams := ci.MultiThreadStreams
	partSize := int64(ci.MultiThreadChunkSize)
	if partSize <= 0 {
		partSize = 64 << 20
	}
	var remaining int64
	for _, sp := range spans {
		remaining += sp.Size
	}
	maxPart := (remaining + int64(streams) - 1) / int64(streams)
	if maxPart < partSize {
		const align = 64 << 10
		aligned := ((maxPart + align - 1) / align) * align
		if aligned > 0 && aligned < remaining {
			partSize = aligned
		} else {
			partSize = maxPart
		}
	}
	if partSize <= 0 {
		partSize = remaining
	}

	acc := tr.Account(ctx, nil)
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(streams)

	fs.Debugf(obj, "Starting multi-thread resumable ondemand download with %d streams (part size %v, remaining %v)", streams, fs.SizeSuffix(partSize), fs.SizeSuffix(remaining))

	for _, sp := range spans {
		for start := sp.Pos; start < sp.End(); start += partSize {
			if gctx.Err() != nil {
				break
			}
			partStart := start
			partEnd := min(start+partSize, sp.End())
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
							c.noRange.Store(true)
							return fmt.Errorf("%w: %s range [%d-%d] overflow (got > %d bytes)", ErrRangeUnsupported, relPath, partStart, partEnd-1, want)
						}
						if _, werr := partFile.WriteAt(buf[:n], partStart+partWritten); werr != nil {
							return werr
						}
						if aerr := acc.AccountRead(n); aerr != nil {
							return aerr
						}
						recordBytes(partStart+partWritten, int64(n))
						partWritten += int64(n)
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
	}
	return g.Wait()
}
