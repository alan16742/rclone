package engine

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/gofrs/flock"
)

const (
	maxPendingPreview   = 20
	maxRecentErrors     = 10
	speedSampleInterval = 250 * time.Millisecond
)

// ActiveTransfer describes an in-progress sync action, upload, or hydration download.
type ActiveTransfer struct {
	Operation   string    `json:"operation"`
	RelPath     string    `json:"rel_path"`
	OldRelPath  string    `json:"old_rel_path,omitempty"`
	Bytes       int64     `json:"bytes,omitempty"`
	Size        int64     `json:"size,omitempty"`
	BytesPerSec int64     `json:"bytes_per_sec,omitempty"`
	StartedAt   time.Time `json:"started_at"`
}

// RecentError records a recent sync or hydration failure.
type RecentError struct {
	Time      time.Time `json:"time"`
	Operation string    `json:"operation"`
	RelPath   string    `json:"rel_path,omitempty"`
	Error     string    `json:"error"`
}

// StatusSnapshot is the live in-memory or offline persisted status summary of one sync root.
type StatusSnapshot struct {
	RootID        string           `json:"root_id"`
	Remote        string           `json:"remote"`
	LocalPath     string           `json:"local_path"`
	StateDir      string           `json:"state_dir"`
	Running       bool             `json:"running"`
	PID           int              `json:"pid,omitempty"`
	Phase         string           `json:"phase"`
	TrackedFiles  int              `json:"tracked_files"`
	TrackedDirs   int              `json:"tracked_dirs"`
	PendingCount  int              `json:"pending_count"`
	Pending       []string         `json:"pending,omitempty"`
	Active        []ActiveTransfer `json:"active,omitempty"`
	RecentErrors  []RecentError    `json:"recent_errors,omitempty"`
	LastSync      time.Time        `json:"last_sync"`
	UpdatedAt     time.Time        `json:"updated_at"`
	ResyncPending bool             `json:"resync_pending"`
}

type activeEntry struct {
	transfer        ActiveTransfer
	lastSampleTime  time.Time
	lastSampleBytes int64
}

type statusTracker struct {
	mu     sync.Mutex
	snap   StatusSnapshot
	active map[uint64]activeEntry
	nextID uint64
}

func newStatusTracker(stateDir string, meta Meta, files, dirs int) *statusTracker {
	return &statusTracker{
		active: make(map[uint64]activeEntry),
		snap: StatusSnapshot{
			RootID:        meta.RootID,
			Remote:        meta.Remote,
			LocalPath:     meta.LocalPath,
			StateDir:      stateDir,
			Running:       true,
			PID:           os.Getpid(),
			Phase:         "idle",
			TrackedFiles:  files,
			TrackedDirs:   dirs,
			LastSync:      meta.LastSync,
			UpdatedAt:     time.Now().UTC(),
			ResyncPending: meta.ResyncPending,
		},
	}
}

func (t *statusTracker) snapshot() StatusSnapshot {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.buildLocked()
}

func (t *statusTracker) buildLocked() StatusSnapshot {
	out := t.snap
	if len(t.snap.Pending) > 0 {
		out.Pending = slices.Clone(t.snap.Pending)
	}
	if len(t.snap.RecentErrors) > 0 {
		out.RecentErrors = slices.Clone(t.snap.RecentErrors)
	}
	if len(t.active) > 0 {
		ids := make([]uint64, 0, len(t.active))
		for id := range t.active {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		out.Active = make([]ActiveTransfer, 0, len(ids))
		for _, id := range ids {
			out.Active = append(out.Active, t.active[id].transfer)
		}
	}
	return out
}

func (t *statusTracker) setPhase(phase string) {
	t.mu.Lock()
	t.snap.Phase = phase
	t.snap.UpdatedAt = time.Now().UTC()
	t.mu.Unlock()
}

func (t *statusTracker) setPending(paths []string) {
	t.mu.Lock()
	t.snap.PendingCount = len(paths)
	if len(paths) == 0 {
		t.snap.Pending = nil
	} else {
		n := min(len(paths), maxPendingPreview)
		t.snap.Pending = slices.Clone(paths[:n])
	}
	t.snap.UpdatedAt = time.Now().UTC()
	t.mu.Unlock()
}

func (t *statusTracker) setMetaAndCounts(meta Meta, files, dirs int) {
	t.mu.Lock()
	t.snap.RootID = meta.RootID
	t.snap.Remote = meta.Remote
	t.snap.LocalPath = meta.LocalPath
	t.snap.TrackedFiles = files
	t.snap.TrackedDirs = dirs
	t.snap.LastSync = meta.LastSync
	t.snap.ResyncPending = meta.ResyncPending
	t.snap.UpdatedAt = time.Now().UTC()
	t.mu.Unlock()
}

func (t *statusTracker) startActive(op, relPath, oldRelPath string, size int64) uint64 {
	t.mu.Lock()
	t.nextID++
	id := t.nextID
	now := time.Now().UTC()
	t.active[id] = activeEntry{
		transfer: ActiveTransfer{
			Operation:  op,
			RelPath:    relPath,
			OldRelPath: oldRelPath,
			Size:       size,
			StartedAt:  now,
		},
		lastSampleTime: now,
	}
	t.snap.UpdatedAt = now
	t.mu.Unlock()
	return id
}

func (t *statusTracker) updateActiveBytes(id uint64, bytes int64) {
	t.mu.Lock()
	if cur, ok := t.active[id]; ok {
		now := time.Now().UTC()
		cur.transfer.Bytes = bytes
		if dt := now.Sub(cur.lastSampleTime); dt >= speedSampleInterval {
			if delta := bytes - cur.lastSampleBytes; delta >= 0 {
				inst := float64(delta) / dt.Seconds()
				if cur.transfer.BytesPerSec <= 0 {
					cur.transfer.BytesPerSec = int64(inst)
				} else {
					cur.transfer.BytesPerSec = int64(0.6*float64(cur.transfer.BytesPerSec) + 0.4*inst)
				}
			}
			cur.lastSampleTime = now
			cur.lastSampleBytes = bytes
		} else if cur.transfer.BytesPerSec == 0 && bytes > 0 {
			if elapsed := now.Sub(cur.transfer.StartedAt).Seconds(); elapsed >= 0.05 {
				cur.transfer.BytesPerSec = int64(float64(bytes) / elapsed)
			}
		}
		t.active[id] = cur
		t.snap.UpdatedAt = now
	}
	t.mu.Unlock()
}

func (t *statusTracker) finishActive(id uint64) {
	t.mu.Lock()
	delete(t.active, id)
	t.snap.UpdatedAt = time.Now().UTC()
	t.mu.Unlock()
}

func (t *statusTracker) recordError(op, relPath string, err error) {
	if err == nil {
		return
	}
	t.mu.Lock()
	now := time.Now().UTC()
	t.snap.RecentErrors = append(t.snap.RecentErrors, RecentError{
		Time:      now,
		Operation: op,
		RelPath:   relPath,
		Error:     err.Error(),
	})
	if len(t.snap.RecentErrors) > maxRecentErrors {
		t.snap.RecentErrors = t.snap.RecentErrors[len(t.snap.RecentErrors)-maxRecentErrors:]
	}
	t.snap.UpdatedAt = now
	t.mu.Unlock()
}

func (t *statusTracker) markStopped(meta Meta, files, dirs int) {
	t.mu.Lock()
	t.snap.Running = false
	t.snap.PID = 0
	t.snap.Phase = "stopped"
	t.snap.PendingCount = 0
	t.snap.Pending = nil
	t.active = make(map[uint64]activeEntry)
	if meta.RootID != "" {
		t.snap.RootID = meta.RootID
		t.snap.Remote = meta.Remote
		t.snap.LocalPath = meta.LocalPath
		t.snap.LastSync = meta.LastSync
		t.snap.ResyncPending = meta.ResyncPending
		t.snap.TrackedFiles = files
		t.snap.TrackedDirs = dirs
	}
	t.snap.UpdatedAt = time.Now().UTC()
	t.mu.Unlock()
}

func isRootRunning(stateDir string) bool {
	lockPath := filepath.Join(stateDir, "state.lock")
	if _, err := os.Stat(lockPath); err != nil {
		return false
	}
	lock := flock.New(lockPath)
	locked, err := lock.TryLock()
	if err != nil {
		return true
	}
	if !locked {
		return true
	}
	_ = lock.Unlock()
	return false
}

// ReadStatus reads the persisted offline status of a stopped sync root from state.db.
// Live runtime status is kept in memory only; if the sync root is currently running,
// ReadStatus returns ErrLocked instructing callers to query via the RC API ("ondemand/status").
func ReadStatus(stateDir string) (StatusSnapshot, error) {
	if isRootRunning(stateDir) {
		return StatusSnapshot{}, fmt.Errorf("%w: live status is kept in memory only; start rclone ondemand with --rc and query via \"rclone rc ondemand/status\"", ErrLocked)
	}

	store, err := OpenReadOnly(stateDir)
	if err != nil {
		return StatusSnapshot{}, err
	}
	defer func() { _ = store.Close() }()

	meta, err := store.Meta()
	if err != nil {
		return StatusSnapshot{}, err
	}
	files, dirs, err := store.Stats()
	if err != nil {
		return StatusSnapshot{}, err
	}

	return StatusSnapshot{
		RootID:        meta.RootID,
		Remote:        meta.Remote,
		LocalPath:     meta.LocalPath,
		StateDir:      stateDir,
		Running:       false,
		Phase:         "stopped",
		TrackedFiles:  files,
		TrackedDirs:   dirs,
		LastSync:      meta.LastSync,
		ResyncPending: meta.ResyncPending,
	}, nil
}
