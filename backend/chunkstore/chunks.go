package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/object"
	"golang.org/x/sync/errgroup"
)

func chunkFileDir(fileID string) string {
	if len(fileID) < 2 {
		return fileID
	}
	return fileID[:2] + "/" + fileID
}

func chunkBucketDir(fileID string, chunkIdx int64) string {
	if len(fileID) < 2 {
		return fmt.Sprintf("%s/%04x", fileID, chunkIdx/chunksPerDir)
	}
	return fmt.Sprintf("%s/%s/%04x", fileID[:2], fileID, chunkIdx/chunksPerDir)
}

func chunkObjectPath(fileID string, chunkIdx int64) string {
	if len(fileID) < 2 {
		return fmt.Sprintf("%s/%04x/%06d", fileID, chunkIdx/chunksPerDir, chunkIdx)
	}
	return fmt.Sprintf("%s/%s/%04x/%06d", fileID[:2], fileID, chunkIdx/chunksPerDir, chunkIdx)
}

func numChunks(size, chunkSize int64) int64 {
	if size <= 0 || chunkSize <= 0 {
		return 0
	}
	return (size + chunkSize - 1) / chunkSize
}

// readChunkUpTo reads up to maxBytes from in without pre-allocating maxBytes for small streams.
func readChunkUpTo(in io.Reader, maxBytes int64) ([]byte, bool, error) {
	var buf bytes.Buffer
	var tmp [readBufStep]byte
	for int64(buf.Len()) < maxBytes {
		want := int(min(int64(len(tmp)), maxBytes-int64(buf.Len())))
		n, err := in.Read(tmp[:want])
		if n > 0 {
			buf.Write(tmp[:n])
		}
		if err == io.EOF {
			return buf.Bytes(), true, nil
		}
		if err != nil {
			return nil, false, err
		}
	}
	return buf.Bytes(), false, nil
}

func (f *Fs) putChunked(ctx context.Context, in io.Reader, rel, parentAnchor, baseName string, declaredSize int64, unknownSize bool, modTime time.Time, extMetaID string, oldRec *indexRecord) (*Object, error) {
	fileID, err := newFileID()
	if err != nil {
		return nil, err
	}
	chunkSize := int64(f.opt.ChunkSize)

	var totalSize int64
	var uploadedAny bool

	if unknownSize || declaredSize > 0 {
		g, gctx := errgroup.WithContext(ctx)
		sem := make(chan struct{}, f.opt.UploadConcurrency)

		var chunkIdx int64
		var readErr error

		for {
			if !unknownSize && totalSize >= declaredSize {
				break
			}
			var data []byte
			var eof bool
			if unknownSize {
				data, eof, readErr = readChunkUpTo(in, chunkSize)
				if readErr != nil {
					break
				}
				if len(data) == 0 && eof {
					break
				}
			} else {
				want := min(chunkSize, declaredSize-totalSize)
				buf := make([]byte, want)
				n, rerr := io.ReadFull(in, buf)
				if rerr != nil {
					if errors.Is(rerr, io.EOF) || errors.Is(rerr, io.ErrUnexpectedEOF) {
						readErr = fmt.Errorf("short read: expected %d bytes, got %d: %w", declaredSize, totalSize+int64(n), io.ErrUnexpectedEOF)
					} else {
						readErr = rerr
					}
					break
				}
				data = buf
			}

			select {
			case sem <- struct{}{}:
			case <-gctx.Done():
				readErr = gctx.Err()
			}
			if readErr != nil {
				break
			}

			idx := chunkIdx
			chunkIdx++
			totalSize += int64(len(data))
			uploadedAny = true

			if idx%chunksPerDir == 0 {
				if mkErr := f.chunkFs.Mkdir(gctx, chunkBucketDir(fileID, idx)); mkErr != nil {
					fs.Debugf(f, "Chunk bucket Mkdir failed (continuing to Put): %v", mkErr)
				}
			}

			chunkData := data
			chunkPath := chunkObjectPath(fileID, idx)
			g.Go(func() error {
				defer func() { <-sem }()
				info := object.NewStaticObjectInfo(chunkPath, modTime, int64(len(chunkData)), true, nil, nil)
				_, putErr := f.chunkFs.Put(gctx, bytes.NewReader(chunkData), info)
				return putErr
			})

			if eof {
				break
			}
		}

		waitErr := g.Wait()
		if readErr != nil {
			if uploadedAny {
				f.cleanupChunksBestEffort(ctx, fileID)
			}
			return nil, readErr
		}
		if waitErr != nil {
			if uploadedAny {
				f.cleanupChunksBestEffort(ctx, fileID)
			}
			return nil, waitErr
		}
	}

	rec := &indexRecord{
		parentAnchor: parentAnchor,
		name:         baseName,
		kind:         kindChunkedFile,
		mtimeMs:      millisFromTime(modTime),
		fileID:       fileID,
		size:         totalSize,
		chunkSize:    chunkSize,
		extMetaID:    extMetaID,
	}
	if err := f.store.commitRecords(ctx, []*indexRecord{rec}); err != nil {
		if uploadedAny {
			f.cleanupChunksBestEffort(ctx, fileID)
		}
		return nil, err
	}

	f.cleanupSupersededPayload(ctx, oldRec, fileID)
	return f.recordToObject(rel, rec), nil
}

func (f *Fs) cleanupSupersededPayload(ctx context.Context, oldRec *indexRecord, newFileID string) {
	if !f.opt.EagerChunkDelete {
		return
	}
	if oldRec == nil || oldRec.fileID == "" || oldRec.fileID == newFileID || oldRec.size == 0 {
		return
	}
	if oldRec.kind == kindChunkedFile {
		f.cleanupChunksBestEffort(ctx, oldRec.fileID)
	}
}

func (f *Fs) cleanupChunksBestEffort(ctx context.Context, fileID string) {
	if fileID == "" {
		return
	}
	dir := chunkFileDir(fileID)
	if doPurge := f.chunkFs.Features().Purge; doPurge != nil {
		if err := doPurge(ctx, dir); err == nil || errors.Is(err, fs.ErrorDirNotFound) {
			return
		}
	}
	buckets, err := f.chunkFs.List(ctx, dir)
	if err != nil {
		return
	}
	for _, be := range buckets {
		bd, ok := be.(fs.Directory)
		if !ok {
			if obj, ok := be.(fs.Object); ok {
				_ = obj.Remove(ctx)
			}
			continue
		}
		chunks, cerr := f.chunkFs.List(ctx, bd.Remote())
		if cerr == nil {
			for _, ce := range chunks {
				if obj, ok := ce.(fs.Object); ok {
					_ = obj.Remove(ctx)
				}
			}
		}
		_ = f.chunkFs.Rmdir(ctx, bd.Remote())
	}
	_ = f.chunkFs.Rmdir(ctx, dir)
}

// ------------------------------------------------------------
// Chunked reader with O(1) seek and 1-chunk sequential read-ahead
// ------------------------------------------------------------

type prefetchResult struct {
	data []byte
	err  error
}

type chunkReader struct {
	ctx             context.Context
	cancel          context.CancelFunc
	chunkFs         fs.Fs
	fileID          string
	fileSize        int64
	chunkSize       int64
	pos             int64
	end             int64
	curIdx          int64
	curReader       io.ReadCloser
	curRemaining    int64
	chunksCompleted int
	prefetchIdx     int64
	prefetchCh      chan prefetchResult
	closed          bool
}

func (r *chunkReader) openChunkRange(ctx context.Context, idx, inChunkStart, inChunkEnd int64) (io.ReadCloser, error) {
	obj, err := r.chunkFs.NewObject(ctx, chunkObjectPath(r.fileID, idx))
	if err != nil {
		return nil, err
	}
	chunkStart := idx * r.chunkSize
	chunkEnd := min(chunkStart+r.chunkSize-1, r.fileSize-1)
	fullLen := chunkEnd - chunkStart + 1
	if inChunkStart == 0 && inChunkEnd == fullLen-1 {
		return obj.Open(ctx)
	}
	return obj.Open(ctx, &fs.RangeOption{Start: inChunkStart, End: inChunkEnd})
}

func (r *chunkReader) startPrefetch(idx, wantEndInChunk int64) {
	ch := make(chan prefetchResult, 1)
	r.prefetchIdx = idx
	r.prefetchCh = ch
	ctx := r.ctx
	go func() {
		rc, err := r.openChunkRange(ctx, idx, 0, wantEndInChunk)
		if err != nil {
			ch <- prefetchResult{err: err}
			return
		}
		data, err := io.ReadAll(rc)
		closeErr := rc.Close()
		if err == nil {
			err = closeErr
		}
		ch <- prefetchResult{data: data, err: err}
	}()
}

func (r *chunkReader) drainPrefetch() {
	if r.prefetchCh != nil {
		<-r.prefetchCh
		r.prefetchCh = nil
		r.prefetchIdx = -1
	}
}

func (r *chunkReader) Read(p []byte) (int, error) {
	if r.closed {
		return 0, io.ErrClosedPipe
	}
	if r.pos > r.end {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}

	if r.curReader == nil {
		idx := r.pos / r.chunkSize
		chunkStart := idx * r.chunkSize
		chunkEnd := min(chunkStart+r.chunkSize-1, r.fileSize-1)
		inChunkStart := r.pos - chunkStart
		inChunkEnd := min(r.end, chunkEnd) - chunkStart
		want := inChunkEnd - inChunkStart + 1

		var rc io.ReadCloser
		var err error
		if r.prefetchCh != nil && r.prefetchIdx == idx && inChunkStart == 0 {
			res := <-r.prefetchCh
			r.prefetchCh = nil
			r.prefetchIdx = -1
			if res.err != nil {
				return 0, res.err
			}
			if int64(len(res.data)) < want {
				return 0, io.ErrUnexpectedEOF
			}
			rc = io.NopCloser(bytes.NewReader(res.data[:want]))
		} else {
			if r.prefetchCh != nil {
				r.drainPrefetch()
			}
			rc, err = r.openChunkRange(r.ctx, idx, inChunkStart, inChunkEnd)
			if err != nil {
				return 0, err
			}
		}

		r.curIdx = idx
		r.curReader = rc
		r.curRemaining = want

		// Only read-ahead after at least one chunk has been consumed sequentially,
		// so short random probes opened without an explicit end offset do not fetch a full extra chunk.
		if chunkEnd < r.end && r.chunksCompleted > 0 {
			nextIdx := idx + 1
			nextChunkStart := nextIdx * r.chunkSize
			nextChunkEnd := min(nextChunkStart+r.chunkSize-1, r.fileSize-1)
			nextInChunkEnd := min(r.end, nextChunkEnd) - nextChunkStart
			r.startPrefetch(nextIdx, nextInChunkEnd)
		}
	}

	if int64(len(p)) > r.curRemaining {
		p = p[:r.curRemaining]
	}
	n, err := r.curReader.Read(p)
	r.pos += int64(n)
	r.curRemaining -= int64(n)

	if r.curRemaining == 0 {
		closeErr := r.curReader.Close()
		r.curReader = nil
		r.chunksCompleted++
		if err == io.EOF {
			err = nil
		}
		if err == nil && closeErr != nil {
			err = closeErr
		}
		if err == nil && r.pos > r.end {
			return n, io.EOF
		}
		return n, err
	}

	if err == io.EOF {
		_ = r.curReader.Close()
		r.curReader = nil
		return n, io.ErrUnexpectedEOF
	}
	return n, err
}

// RangeSeek repositions the reader in O(1) without reopening the underlying chunkstore Object.
func (r *chunkReader) RangeSeek(ctx context.Context, offset int64, whence int, length int64) (int64, error) {
	if r.closed {
		return 0, io.ErrClosedPipe
	}
	var newPos int64
	switch whence {
	case io.SeekStart:
		newPos = offset
	case io.SeekCurrent:
		newPos = r.pos + offset
	case io.SeekEnd:
		newPos = r.fileSize + offset
	default:
		return 0, fmt.Errorf("invalid whence %d", whence)
	}
	if newPos < 0 {
		return 0, errors.New("negative seek position")
	}

	r.cancel()
	if r.curReader != nil {
		_ = r.curReader.Close()
		r.curReader = nil
	}
	r.drainPrefetch()

	r.ctx, r.cancel = context.WithCancel(ctx)
	r.pos = newPos
	r.curIdx = -1
	r.curRemaining = 0
	r.chunksCompleted = 0
	if length < 0 {
		r.end = r.fileSize - 1
	} else if length == 0 {
		r.end = newPos - 1
	} else {
		r.end = min(newPos+length-1, r.fileSize-1)
	}
	return newPos, nil
}

// Close cancels any read-ahead and closes the underlying chunk reader.
func (r *chunkReader) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	r.cancel()
	var err error
	if r.curReader != nil {
		err = r.curReader.Close()
		r.curReader = nil
	}
	r.drainPrefetch()
	return err
}
