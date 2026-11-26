//go:build windows && (amd64 || arm64)

package cfapi

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
	"unsafe"

	"github.com/rclone/rclone/fs"
	"golang.org/x/sys/windows"
)

type providerRequestKey struct{ transfer, request int64 }

type providerJob struct {
	operation         CF_OPERATION_INFO
	correlationVector CORRELATION_VECTOR
	identity          string
	fileID            string
	relPath           string
	size              int64
	offset            int64
	length            int64
	ctx               context.Context
	cancel            context.CancelFunc
}

func (job *providerJob) effectiveLength() int64 {
	if job.offset < 0 || job.offset > job.size {
		return 0
	}
	length := job.size - job.offset
	if job.length >= 0 && job.length < length {
		length = job.length
	}
	return length
}

var (
	connectionsMu sync.RWMutex
	connections   = map[CF_CONNECTION_KEY]*providerConnection{}
)

// Callbacks are process-wide so reconnecting a root does not allocate permanent callback thunks.
var providerCallbacks = sync.OnceValue(func() []CF_CALLBACK_REGISTRATION {
	return []CF_CALLBACK_REGISTRATION{
		{Type: CF_CALLBACK_TYPE_FETCH_DATA, Callback: CF_CALLBACK(windows.NewCallback(providerFetch))},
		{Type: CF_CALLBACK_TYPE_CANCEL_FETCH_DATA, Callback: CF_CALLBACK(windows.NewCallback(providerCancel))},
		{Type: CF_CALLBACK_TYPE_NONE},
	}
})

type providerConnection struct {
	rootPath  string
	handler   FetchHandler
	key       CF_CONNECTION_KEY
	ctx       context.Context
	cancel    context.CancelFunc
	notify    chan struct{}
	workers   sync.WaitGroup
	mu        sync.Mutex
	queue     []*providerJob
	active    map[providerRequestKey]*providerJob
	closing   bool
	closeOnce sync.Once
	closeErr  error
}

func connectProvider(ctx context.Context, rootPath string, handler FetchHandler) (*providerConnection, error) {
	if handler == nil {
		return nil, errors.New("cfapi: fetch handler required")
	}
	pctx, cancel := context.WithCancel(ctx)
	p := &providerConnection{
		rootPath: filepath.Clean(rootPath),
		handler:  handler,
		ctx:      pctx,
		cancel:   cancel,
		notify:   make(chan struct{}, 1),
		active:   make(map[providerRequestKey]*providerJob),
	}

	callbacks := providerCallbacks()
	pathPtr, err := windows.UTF16PtrFromString(p.rootPath)
	if err != nil {
		cancel()
		return nil, err
	}

	// Hold connectionsMu while connecting because callbacks can arrive on Windows
	// threadpool threads before CfConnectSyncRoot returns p.key.
	connectionsMu.Lock()
	err = CfConnectSyncRoot(
		pathPtr,
		&callbacks[0],
		nil,
		CF_CONNECT_FLAG_REQUIRE_FULL_FILE_PATH|CF_CONNECT_FLAG_BLOCK_SELF_IMPLICIT_HYDRATION,
		&p.key,
	)
	if err == nil {
		connections[p.key] = p
	}
	connectionsMu.Unlock()

	if err != nil {
		cancel()
		if p.key != 0 {
			_ = CfDisconnectSyncRoot(p.key)
		}
		return nil, err
	}
	workers := max(fs.GetConfig(ctx).Transfers, 1)
	for range workers {
		p.workers.Add(1)
		go func() {
			defer p.workers.Done()
			p.work()
		}()
	}
	return p, nil
}

// Close disconnects the sync root without unregistering it or removing local files.
func (p *providerConnection) Close() error {
	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.closing = true
		queued := p.queue
		p.queue = nil
		for _, job := range p.active {
			job.cancel()
		}
		p.mu.Unlock()
		for _, job := range queued {
			_ = job.transfer(job.offset, job.length, nil, windows.STATUS_CLOUD_FILE_NETWORK_UNAVAILABLE)
		}
		p.cancel()
		if p.key != 0 {
			p.closeErr = CfDisconnectSyncRoot(p.key)
		}
		p.workers.Wait()
		connectionsMu.Lock()
		delete(connections, p.key)
		connectionsMu.Unlock()
	})
	return p.closeErr
}

func lookupConnection(key CF_CONNECTION_KEY) *providerConnection {
	connectionsMu.RLock()
	p := connections[key]
	connectionsMu.RUnlock()
	return p
}

func callbackRelPath(rootPath string, info *CF_CALLBACK_INFO) string {
	if info.NormalizedPath == nil {
		return ""
	}
	full := windows.UTF16PtrToString(info.NormalizedPath)
	if info.VolumeDosName != nil {
		dos := windows.UTF16PtrToString(info.VolumeDosName)
		if dos != "" && strings.HasPrefix(full, `\`) {
			full = dos + full
		}
	}
	rel, err := filepath.Rel(rootPath, full)
	if err != nil || strings.HasPrefix(rel, "..") {
		return ""
	}
	return filepath.ToSlash(rel)
}

func providerFetch(info *CF_CALLBACK_INFO, params *CF_CALLBACK_PARAMETERS) uintptr {
	p := lookupConnection(info.ConnectionKey)
	if p == nil {
		return 0
	}
	fd := params.FetchData()

	var idBytes []byte
	if info.FileIdentity != nil && info.FileIdentityLength > 0 && info.FileIdentityLength <= CF_PLACEHOLDER_MAX_FILE_IDENTITY_LENGTH {
		idBytes = append([]byte(nil), unsafe.Slice((*byte)(info.FileIdentity), info.FileIdentityLength)...)
	}
	var rawID [16]byte
	binary.LittleEndian.PutUint64(rawID[:8], uint64(info.FileId))
	fileID := fmt.Sprintf("%016x:%s", uint64(info.VolumeSerialNumber), hex.EncodeToString(rawID[:]))

	jctx, jcancel := context.WithCancel(p.ctx)
	job := &providerJob{
		operation: CF_OPERATION_INFO{
			StructSize:    uint32(unsafe.Sizeof(CF_OPERATION_INFO{})),
			Type:          CF_OPERATION_TYPE_TRANSFER_DATA,
			ConnectionKey: info.ConnectionKey,
			TransferKey:   info.TransferKey,
			RequestKey:    info.RequestKey,
		},
		identity: string(idBytes),
		fileID:   fileID,
		relPath:  callbackRelPath(p.rootPath, info),
		size:     info.FileSize,
		offset:   fd.RequiredFileOffset,
		length:   fd.RequiredLength,
		ctx:      jctx,
		cancel:   jcancel,
	}
	if info.CorrelationVector != nil {
		job.correlationVector = *info.CorrelationVector
		job.operation.CorrelationVector = &job.correlationVector
	}

	key := providerRequestKey{info.TransferKey, info.RequestKey}
	p.mu.Lock()
	if old := p.active[key]; old != nil {
		old.cancel()
	}
	queued := false
	if !p.closing {
		p.active[key] = job
		p.queue = append(p.queue, job)
		queued = true
	}
	p.mu.Unlock()
	if !queued {
		job.cancel()
		_ = job.transfer(job.offset, job.length, nil, windows.STATUS_CLOUD_FILE_NETWORK_UNAVAILABLE)
	} else {
		select {
		case p.notify <- struct{}{}:
		default:
		}
	}
	return 0
}

func providerCancel(info *CF_CALLBACK_INFO, params *CF_CALLBACK_PARAMETERS) uintptr {
	p := lookupConnection(info.ConnectionKey)
	if p == nil {
		return 0
	}
	c := params.Cancel().FetchData()
	p.mu.Lock()
	defer p.mu.Unlock()
	// Windows identifies cancelled transfers by TransferKey and overlapping byte range;
	// RequestKey may be 0 and need not match the original FETCH_DATA callback.
	for _, job := range p.active {
		if job.operation.TransferKey == info.TransferKey &&
			CancelOverlaps(job.offset, job.effectiveLength(), c.FileOffset, c.Length) {
			job.cancel()
		}
	}
	return 0
}

func (job *providerJob) transfer(offset, length int64, data []byte, status windows.NTStatus) error {
	var params CF_OPERATION_PARAMETERS
	td := params.TransferData()
	td.CompletionStatus = status
	td.Offset = offset
	td.Length = length
	if len(data) > 0 {
		td.Buffer = unsafe.Pointer(&data[0])
		td.Length = int64(len(data))
	}
	params.ParamSize = uint32(unsafe.Offsetof(params.CF_OPERATION_PARAMETERS_Anonymous) + unsafe.Sizeof(*td))
	err := CfExecute(&job.operation, &params)
	runtime.KeepAlive(data)
	return err
}

func (p *providerConnection) nextJob() (*providerJob, bool) {
	for {
		p.mu.Lock()
		if p.closing {
			p.mu.Unlock()
			return nil, false
		}
		if len(p.queue) > 0 {
			job := p.queue[0]
			p.queue[0] = nil
			p.queue = p.queue[1:]
			if len(p.queue) == 0 {
				p.queue = nil
			}
			more := len(p.queue) > 0
			p.mu.Unlock()
			if more {
				select {
				case p.notify <- struct{}{}:
				default:
				}
			}
			return job, true
		}
		p.mu.Unlock()

		select {
		case <-p.ctx.Done():
			return nil, false
		case <-p.notify:
		}
	}
}

func (p *providerConnection) work() {
	for {
		job, ok := p.nextJob()
		if !ok {
			return
		}
		err := job.ctx.Err()
		if err == nil {
			err = p.runJob(job)
		}
		if err != nil {
			_ = job.transfer(job.offset, job.length, nil, windows.STATUS_CLOUD_FILE_NETWORK_UNAVAILABLE)
		}
		job.cancel()
		key := providerRequestKey{job.operation.TransferKey, job.operation.RequestKey}
		p.mu.Lock()
		if p.active[key] == job {
			delete(p.active, key)
		}
		p.mu.Unlock()
	}
}

func (p *providerConnection) runJob(job *providerJob) error {
	length := job.effectiveLength()
	if job.offset < 0 || length < 0 || job.offset+length > job.size {
		return ErrStale
	}
	var lastReport time.Time
	req := FetchRequest{
		Identity: job.identity,
		FileID:   job.fileID,
		RelPath:  job.relPath,
		Size:     job.size,
		Offset:   job.offset,
		Length:   length,
		ReportProgress: func(completed int64) {
			if time.Since(lastReport) < time.Second && completed != job.size {
				return
			}
			lastReport = time.Now()
			_ = CfReportProviderProgress(p.key, job.operation.TransferKey, job.size, completed)
		},
		Transfer: func(offset int64, data []byte) error {
			return job.transfer(offset, int64(len(data)), data, windows.STATUS_SUCCESS)
		},
	}
	return p.handler(job.ctx, req)
}
