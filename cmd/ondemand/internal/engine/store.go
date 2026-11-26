package engine

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/gofrs/flock"
	"github.com/google/uuid"
	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/rclone/rclone/cmd/ondemand/internal/replica"
	bolt "go.etcd.io/bbolt"
)

// SchemaVersion is the single supported ledger format version.
const SchemaVersion = 1

var (
	// ErrLocked is returned when another ondemand process already owns the sync root.
	ErrLocked = errors.New("ondemand: sync root is already running in another process")
	// ErrBindingMismatch is returned when an existing root is bound to a different remote or local path.
	ErrBindingMismatch = errors.New("ondemand: local path is already bound to a different remote")
	// ErrNoState is returned when a sync root has no saved state database.
	ErrNoState = errors.New("ondemand: no state database found for sync root")
)

var (
	bucketMeta  = []byte("meta")
	bucketBase  = []byte("base")
	bucketIndex = []byte("index")
	metaKey     = []byte("root")
)

// Meta stores root-level identity and lifecycle metadata.
type Meta struct {
	SchemaVersion         int       `json:"schema_version"`
	RootID                string    `json:"root_id"`
	Remote                string    `json:"remote"`
	LocalPath             string    `json:"local_path"`
	VolumeSerial          uint64    `json:"volume_serial"`
	LastSync              time.Time `json:"last_sync"`
	ResyncPending         bool      `json:"resync_pending"`
	RemoteCaseInsensitive bool      `json:"remote_case_insensitive,omitempty"`
	LocalCursorUSN        int64     `json:"local_cursor_usn,omitempty"`
}

// BaseEntry records the last converged state of one synchronized file, directory, or symlink.
type BaseEntry struct {
	ItemID        string    `json:"item_id"`
	RelPath       string    `json:"rel_path"`
	IsDir         bool      `json:"is_dir"`
	IsSymlink     bool      `json:"is_symlink,omitempty"`
	LinkTarget    string    `json:"link_target,omitempty"`
	RemoteID      string    `json:"remote_id,omitempty"`
	LocalFileID   string    `json:"local_file_id,omitempty"`
	Size          int64     `json:"size"`
	LocalModTime  time.Time `json:"local_mod_time,omitempty"`
	RemoteModTime time.Time `json:"remote_mod_time,omitempty"`
	RemoteRev     string    `json:"remote_rev,omitempty"`
	HashType      string    `json:"hash_type,omitempty"`
	Hash          string    `json:"hash,omitempty"`
	Identity      string    `json:"identity,omitempty"`
}

// Store is the minimal bbolt state ledger for one sync root.
// Baseline entries live on disk in bbolt with bounded in-memory LRU caches so steady-state RAM is O(1).
type Store struct {
	dir      string
	dbPath   string
	db       *bolt.DB
	lock     *flock.Flock
	readOnly bool

	mu        sync.RWMutex
	foldCase  bool
	pathCache *lru.Cache[string, BaseEntry]
	idCache   *lru.Cache[string, string]
	fileCount int
	dirCount  int
}

// newStoreCaches builds the in-memory caches for the baseline bucket, each limited to size entries.
// size <= 0 selects DefaultCacheEntries.
func newStoreCaches(size int) (*lru.Cache[string, BaseEntry], *lru.Cache[string, string]) {
	if size <= 0 {
		size = DefaultCacheEntries
	}
	pc, _ := lru.New[string, BaseEntry](size)
	ic, _ := lru.New[string, string](size)
	return pc, ic
}

// Open opens or initializes the sync root ledger under stateDir.
// cacheEntries limits each in-memory cache; values <= 0 select DefaultCacheEntries.
// If the existing database is corrupt or incompatible, it is backed up aside and recreated
// with ResyncPending set so the engine performs a safe non-destructive merge.
func Open(stateDir, remoteSpec, localPath string, volumeSerial uint64, forceResync bool, cacheEntries int) (*Store, error) {
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		return nil, err
	}
	absLocal, err := filepath.Abs(localPath)
	if err != nil {
		return nil, err
	}
	absLocal = filepath.Clean(absLocal)

	lock := flock.New(filepath.Join(stateDir, "state.lock"))
	locked, err := lock.TryLock()
	if err != nil {
		return nil, err
	}
	if !locked {
		return nil, ErrLocked
	}

	dbPath := filepath.Join(stateDir, "state.db")
	db, resetReason, err := openOrResetDB(dbPath)
	if err != nil {
		_ = lock.Unlock()
		return nil, err
	}
	pc, ic := newStoreCaches(cacheEntries)
	s := &Store{dir: stateDir, dbPath: dbPath, db: db, lock: lock, foldCase: replica.LocalCaseInsensitive(), pathCache: pc, idCache: ic}

	if err := s.initMeta(remoteSpec, absLocal, volumeSerial, forceResync || resetReason != ""); err != nil {
		_ = s.Close()
		return nil, err
	}
	if m, err := s.Meta(); err == nil {
		s.foldCase = replica.LocalCaseInsensitive() || m.RemoteCaseInsensitive
	}
	if err := s.loadStats(); err != nil {
		_ = s.Close()
		return nil, err
	}
	return s, nil
}

// OpenReadOnly opens an existing ledger in read-only mode without taking the process lock.
func OpenReadOnly(stateDir string) (*Store, error) {
	dbPath := filepath.Join(stateDir, "state.db")
	if _, err := os.Stat(dbPath); errors.Is(err, os.ErrNotExist) {
		return nil, ErrNoState
	}
	db, err := bolt.Open(dbPath, 0o600, &bolt.Options{ReadOnly: true, Timeout: 500 * time.Millisecond})
	if err != nil {
		return nil, err
	}
	pc, ic := newStoreCaches(0)
	s := &Store{dir: stateDir, dbPath: dbPath, db: db, readOnly: true, foldCase: replica.LocalCaseInsensitive(), pathCache: pc, idCache: ic}
	if m, err := s.Meta(); err == nil {
		s.foldCase = replica.LocalCaseInsensitive() || m.RemoteCaseInsensitive
	}
	if err := s.loadStats(); err != nil {
		_ = s.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) loadStats() error {
	var files, dirs int
	type dirOnly struct {
		IsDir bool `json:"is_dir"`
	}
	err := s.db.View(func(tx *bolt.Tx) error {
		bb := tx.Bucket(bucketBase)
		if bb == nil {
			return nil
		}
		return bb.ForEach(func(_, v []byte) error {
			var d dirOnly
			if err := json.Unmarshal(v, &d); err != nil {
				return err
			}
			if d.IsDir {
				dirs++
			} else {
				files++
			}
			return nil
		})
	})
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.fileCount = files
	s.dirCount = dirs
	s.mu.Unlock()
	return nil
}

func (s *Store) cachePutLocked(key string, e BaseEntry, old *BaseEntry) {
	if old != nil {
		if old.IsDir {
			s.dirCount--
		} else {
			s.fileCount--
		}
		if old.Identity != "" {
			if prevKey, ok := s.idCache.Peek(old.Identity); ok && prevKey == key {
				s.idCache.Remove(old.Identity)
			}
		}
	}
	s.pathCache.Add(key, e)
	if e.Identity != "" {
		s.idCache.Add(e.Identity, key)
	}
	if e.IsDir {
		s.dirCount++
	} else {
		s.fileCount++
	}
}

func (s *Store) cacheDeleteLocked(key string, old *BaseEntry) {
	s.pathCache.Remove(key)
	if old == nil {
		return
	}
	if old.IsDir {
		s.dirCount--
	} else {
		s.fileCount--
	}
	if old.Identity != "" {
		if prevKey, ok := s.idCache.Peek(old.Identity); ok && prevKey == key {
			s.idCache.Remove(old.Identity)
		}
	}
}

func openOrResetDB(dbPath string) (*bolt.DB, string, error) {
	_, statErr := os.Stat(dbPath)
	existed := statErr == nil

	db, err := bolt.Open(dbPath, 0o600, &bolt.Options{Timeout: time.Second})
	if err == nil {
		// Verify bucket structure and schema version if DB already existed.
		valid := true
		if existed {
			_ = db.View(func(tx *bolt.Tx) error {
				mb := tx.Bucket(bucketMeta)
				if mb == nil {
					valid = false
					return nil
				}
				raw := mb.Get(metaKey)
				if len(raw) == 0 {
					return nil
				}
				var m Meta
				if uerr := json.Unmarshal(raw, &m); uerr != nil || m.SchemaVersion != SchemaVersion {
					valid = false
				}
				return nil
			})
		}
		if valid {
			if err := ensureBuckets(db); err != nil {
				_ = db.Close()
				return nil, "", err
			}
			return db, "", nil
		}
		_ = db.Close()
	}

	if existed {
		backup := fmt.Sprintf("%s.corrupt-%s", dbPath, time.Now().UTC().Format("20060102-150405"))
		if rerr := os.Rename(dbPath, backup); rerr != nil {
			return nil, "", fmt.Errorf("ondemand: backup corrupt state db: %w", rerr)
		}
	}
	db, err = bolt.Open(dbPath, 0o600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, "", err
	}
	if err := ensureBuckets(db); err != nil {
		_ = db.Close()
		return nil, "", err
	}
	return db, "recreated", nil
}

func ensureBuckets(db *bolt.DB) error {
	return db.Update(func(tx *bolt.Tx) error {
		for _, b := range [][]byte{bucketMeta, bucketBase, bucketIndex} {
			if _, err := tx.CreateBucketIfNotExists(b); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) initMeta(remoteSpec, absLocal string, volumeSerial uint64, needResync bool) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		mb := tx.Bucket(bucketMeta)
		raw := mb.Get(metaKey)
		if len(raw) == 0 {
			m := Meta{
				SchemaVersion: SchemaVersion,
				RootID:        uuid.NewString(),
				Remote:        remoteSpec,
				LocalPath:     absLocal,
				VolumeSerial:  volumeSerial,
				ResyncPending: true,
			}
			data, err := json.Marshal(m)
			if err != nil {
				return err
			}
			return mb.Put(metaKey, data)
		}
		var m Meta
		if err := json.Unmarshal(raw, &m); err != nil {
			return err
		}
		if m.Remote != remoteSpec || !strings.EqualFold(filepath.Clean(m.LocalPath), absLocal) {
			return fmt.Errorf("%w: existing=%s -> %s, requested=%s -> %s", ErrBindingMismatch, m.Remote, m.LocalPath, remoteSpec, absLocal)
		}
		if volumeSerial != 0 && m.VolumeSerial != 0 && m.VolumeSerial != volumeSerial {
			return fmt.Errorf("%w: volume serial changed (%x != %x)", ErrBindingMismatch, m.VolumeSerial, volumeSerial)
		}
		if m.VolumeSerial == 0 && volumeSerial != 0 {
			m.VolumeSerial = volumeSerial
		}
		if needResync {
			m.ResyncPending = true
			if err := tx.DeleteBucket(bucketBase); err != nil && !errors.Is(err, bolt.ErrBucketNotFound) {
				return err
			}
			if err := tx.DeleteBucket(bucketIndex); err != nil && !errors.Is(err, bolt.ErrBucketNotFound) {
				return err
			}
			if _, err := tx.CreateBucket(bucketBase); err != nil {
				return err
			}
			if _, err := tx.CreateBucket(bucketIndex); err != nil {
				return err
			}
		}
		data, err := json.Marshal(m)
		if err != nil {
			return err
		}
		return mb.Put(metaKey, data)
	})
}

// Close closes the database and releases the process lock.
func (s *Store) Close() error {
	s.mu.Lock()
	var err error
	if s.db != nil {
		err = s.db.Close()
		s.db = nil
	}
	if s.lock != nil {
		err = errors.Join(err, s.lock.Unlock())
		s.lock = nil
	}
	s.mu.Unlock()
	return err
}

// StateDir returns the directory holding the ledger and temporary files.
func (s *Store) StateDir() string {
	return s.dir
}

// Meta returns the current root metadata.
func (s *Store) Meta() (Meta, error) {
	var m Meta
	err := s.db.View(func(tx *bolt.Tx) error {
		mb := tx.Bucket(bucketMeta)
		if mb == nil {
			return ErrNoState
		}
		raw := mb.Get(metaKey)
		if len(raw) == 0 {
			return ErrNoState
		}
		return json.Unmarshal(raw, &m)
	})
	return m, err
}

// UpdateMeta atomically modifies the root metadata.
func (s *Store) UpdateMeta(fn func(*Meta)) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		mb := tx.Bucket(bucketMeta)
		var m Meta
		if raw := mb.Get(metaKey); len(raw) > 0 {
			if err := json.Unmarshal(raw, &m); err != nil {
				return err
			}
		}
		fn(&m)
		data, err := json.Marshal(m)
		if err != nil {
			return err
		}
		return mb.Put(metaKey, data)
	})
}

// ResetForResync clears the baseline buckets and marks ResyncPending while keeping the root identity.
func (s *Store) ResetForResync() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.db.Update(func(tx *bolt.Tx) error {
		for _, b := range [][]byte{bucketBase, bucketIndex} {
			if err := tx.DeleteBucket(b); err != nil && !errors.Is(err, bolt.ErrBucketNotFound) {
				return err
			}
			if _, err := tx.CreateBucket(b); err != nil {
				return err
			}
		}
		mb := tx.Bucket(bucketMeta)
		var m Meta
		if raw := mb.Get(metaKey); len(raw) > 0 {
			if err := json.Unmarshal(raw, &m); err != nil {
				return err
			}
		}
		m.ResyncPending = true
		data, err := json.Marshal(m)
		if err != nil {
			return err
		}
		return mb.Put(metaKey, data)
	})
	if err != nil {
		return err
	}
	s.pathCache.Purge()
	s.idCache.Purge()
	s.fileCount = 0
	s.dirCount = 0
	return nil
}

// ForEachBase streams all converged baseline entries directly from bbolt without loading them all into RAM.
func (s *Store) ForEachBase(fn func(key string, e BaseEntry) error) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.db == nil {
		return ErrNoState
	}
	return s.db.View(func(tx *bolt.Tx) error {
		bb := tx.Bucket(bucketBase)
		if bb == nil {
			return nil
		}
		return bb.ForEach(func(k, v []byte) error {
			var e BaseEntry
			if err := json.Unmarshal(v, &e); err != nil {
				return err
			}
			return fn(string(k), e)
		})
	})
}

// AllBase returns a snapshot map of all converged baseline entries keyed by PathKey.
func (s *Store) AllBase() (map[string]BaseEntry, error) {
	s.mu.RLock()
	hint := s.fileCount + s.dirCount
	s.mu.RUnlock()
	out := make(map[string]BaseEntry, hint)
	err := s.ForEachBase(func(key string, e BaseEntry) error {
		out[key] = e
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// FoldCase reports whether baseline path keys fold case (union of local and remote).
func (s *Store) FoldCase() bool {
	s.mu.RLock()
	f := s.foldCase
	s.mu.RUnlock()
	return f
}

func (s *Store) pathKeyLocked(relPath string) string {
	return PathKeyWithFold(relPath, s.foldCase)
}

// SetRemoteCaseInsensitive persists the remote backend's case-insensitivity flag and re-keys baseline entries if needed.
func (s *Store) SetRemoteCaseInsensitive(remoteCI bool) error {
	effective := replica.LocalCaseInsensitive() || remoteCI
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.UpdateMeta(func(m *Meta) {
		m.RemoteCaseInsensitive = remoteCI
	}); err != nil {
		return err
	}
	if s.foldCase == effective {
		return nil
	}
	s.foldCase = effective
	// Re-key bbolt buckets and in-memory cache under the updated fold rule.
	err := s.db.Update(func(tx *bolt.Tx) error {
		bb := tx.Bucket(bucketBase)
		ib := tx.Bucket(bucketIndex)
		var entries []BaseEntry
		var oldKeys [][]byte
		if err := bb.ForEach(func(k, v []byte) error {
			var e BaseEntry
			if err := json.Unmarshal(v, &e); err != nil {
				return err
			}
			entries = append(entries, e)
			kc := make([]byte, len(k))
			copy(kc, k)
			oldKeys = append(oldKeys, kc)
			return nil
		}); err != nil {
			return err
		}
		for i, k := range oldKeys {
			deleteIndexKeys(ib, entries[i])
			if err := bb.Delete(k); err != nil {
				return err
			}
		}
		for _, e := range entries {
			nk := PathKeyWithFold(e.RelPath, effective)
			data, err := json.Marshal(e)
			if err != nil {
				return err
			}
			if err := bb.Put([]byte(nk), data); err != nil {
				return err
			}
			if err := putIndexKeys(ib, nk, e); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	s.pathCache.Purge()
	s.idCache.Purge()
	return nil
}

// PutBase stores or updates one converged baseline entry and maintains its lightweight indexes.
func (s *Store) PutBase(e BaseEntry) error {
	return s.PutBaseBatch([]BaseEntry{e})
}

// PutBaseBatch stores or updates multiple converged baseline entries in a single transaction.
func (s *Store) PutBaseBatch(entries []BaseEntry) error {
	if len(entries) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	prepared := make([]BaseEntry, len(entries))
	keys := make([]string, len(entries))
	encoded := make([][]byte, len(entries))
	for i, e := range entries {
		e.RelPath = NormalizeRelPath(e.RelPath)
		if e.RelPath == "" {
			return errors.New("ondemand: empty baseline path")
		}
		if e.ItemID == "" {
			e.ItemID = uuid.NewString()
		}
		data, err := json.Marshal(e)
		if err != nil {
			return err
		}
		prepared[i] = e
		keys[i] = s.pathKeyLocked(e.RelPath)
		encoded[i] = data
	}

	oldEntries := make([]*BaseEntry, len(prepared))
	err := s.db.Update(func(tx *bolt.Tx) error {
		bb := tx.Bucket(bucketBase)
		ib := tx.Bucket(bucketIndex)
		if len(prepared) >= 64 {
			bb.FillPercent = 0.9
			ib.FillPercent = 0.9
		}
		for i, e := range prepared {
			key := keys[i]
			// Clean up stale index keys if overwriting an existing entry.
			if oldRaw := bb.Get([]byte(key)); len(oldRaw) > 0 {
				var old BaseEntry
				if err := json.Unmarshal(oldRaw, &old); err == nil {
					deleteIndexKeys(ib, old)
					oldCopy := old
					oldEntries[i] = &oldCopy
				}
			}
			if err := bb.Put([]byte(key), encoded[i]); err != nil {
				return err
			}
			if err := putIndexKeys(ib, key, e); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	for i, e := range prepared {
		s.cachePutLocked(keys[i], e, oldEntries[i])
	}
	return nil
}

// DeleteBase removes one baseline entry and its index keys.
func (s *Store) DeleteBase(relPath string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := s.pathKeyLocked(relPath)
	var oldEntry *BaseEntry
	err := s.db.Update(func(tx *bolt.Tx) error {
		bb := tx.Bucket(bucketBase)
		ib := tx.Bucket(bucketIndex)
		if oldRaw := bb.Get([]byte(key)); len(oldRaw) > 0 {
			var old BaseEntry
			if err := json.Unmarshal(oldRaw, &old); err == nil {
				deleteIndexKeys(ib, old)
				oldEntry = &old
			}
		}
		return bb.Delete([]byte(key))
	})
	if err != nil {
		return err
	}
	s.cacheDeleteLocked(key, oldEntry)
	return nil
}

// RenameBasePrefix atomically moves a directory baseline entry and all of its descendants
// from oldDir to newDir and updates all lightweight indexes.
func (s *Store) RenameBasePrefix(oldDir, newDir string) error {
	oldNorm := NormalizeRelPath(oldDir)
	newNorm := NormalizeRelPath(newDir)
	if oldNorm == "" || newNorm == "" {
		return errors.New("ondemand: empty directory rename path")
	}

	type movedItem struct {
		oldKey string
		newKey string
		entry  BaseEntry
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	oldKey := s.pathKeyLocked(oldNorm)
	oldPrefix := oldKey + "/"
	oldPrefixBytes := []byte(oldPrefix)
	var moved []movedItem
	var overwritten []*BaseEntry
	err := s.db.Update(func(tx *bolt.Tx) error {
		bb := tx.Bucket(bucketBase)
		ib := tx.Bucket(bucketIndex)
		var items []movedItem
		if raw := bb.Get([]byte(oldKey)); len(raw) > 0 {
			var e BaseEntry
			if err := json.Unmarshal(raw, &e); err != nil {
				return err
			}
			items = append(items, movedItem{oldKey: oldKey, entry: e})
		}
		c := bb.Cursor()
		for k, v := c.Seek(oldPrefixBytes); k != nil && bytes.HasPrefix(k, oldPrefixBytes); k, v = c.Next() {
			var e BaseEntry
			if err := json.Unmarshal(v, &e); err != nil {
				return err
			}
			items = append(items, movedItem{oldKey: string(k), entry: e})
		}
		for _, it := range items {
			deleteIndexKeys(ib, it.entry)
			if err := bb.Delete([]byte(it.oldKey)); err != nil {
				return err
			}
		}
		moved = make([]movedItem, 0, len(items))
		overwritten = make([]*BaseEntry, 0, len(items))
		for _, it := range items {
			e := it.entry
			if it.oldKey == oldKey {
				e.RelPath = newNorm
			} else {
				suffix := strings.TrimPrefix(NormalizeRelPath(e.RelPath), oldNorm+"/")
				// Fallback to key-derived suffix if original casing differed.
				if suffix == NormalizeRelPath(e.RelPath) {
					suffix = it.oldKey[len(oldPrefix):]
				}
				e.RelPath = newNorm + "/" + suffix
			}
			newKey := s.pathKeyLocked(e.RelPath)
			var prev *BaseEntry
			if oldRaw := bb.Get([]byte(newKey)); len(oldRaw) > 0 {
				var old BaseEntry
				if err := json.Unmarshal(oldRaw, &old); err == nil {
					deleteIndexKeys(ib, old)
					prev = &old
				}
			}
			data, err := json.Marshal(e)
			if err != nil {
				return err
			}
			if err := bb.Put([]byte(newKey), data); err != nil {
				return err
			}
			if err := putIndexKeys(ib, newKey, e); err != nil {
				return err
			}
			moved = append(moved, movedItem{oldKey: it.oldKey, newKey: newKey, entry: e})
			overwritten = append(overwritten, prev)
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, it := range moved {
		old := it.entry
		s.cacheDeleteLocked(it.oldKey, &old)
	}
	for i, it := range moved {
		s.cachePutLocked(it.newKey, it.entry, overwritten[i])
	}
	return nil
}

// FindByIdentity looks up a baseline entry by its placeholder identity.
func (s *Store) FindByIdentity(identity string) (BaseEntry, bool, error) {
	if identity == "" {
		return BaseEntry{}, false, nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if key, ok := s.idCache.Get(identity); ok {
		if entry, ok := s.pathCache.Get(key); ok {
			return entry, true, nil
		}
	}
	if s.db == nil {
		return BaseEntry{}, false, ErrNoState
	}
	var (
		found bool
		key   string
		entry BaseEntry
	)
	err := s.db.View(func(tx *bolt.Tx) error {
		ib := tx.Bucket(bucketIndex)
		bb := tx.Bucket(bucketBase)
		if ib == nil || bb == nil {
			return nil
		}
		rawKey := ib.Get([]byte("id:" + identity))
		if len(rawKey) == 0 {
			return nil
		}
		raw := bb.Get(rawKey)
		if len(raw) == 0 {
			return nil
		}
		if err := json.Unmarshal(raw, &entry); err != nil {
			return err
		}
		key = string(rawKey)
		found = true
		return nil
	})
	if err != nil || !found {
		return BaseEntry{}, false, err
	}
	s.pathCache.Add(key, entry)
	s.idCache.Add(identity, key)
	return entry, true, nil
}

// FindByPath looks up a baseline entry by relative path.
func (s *Store) FindByPath(relPath string) (BaseEntry, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	key := s.pathKeyLocked(relPath)
	if entry, ok := s.pathCache.Get(key); ok {
		return entry, true, nil
	}
	if s.db == nil {
		return BaseEntry{}, false, ErrNoState
	}
	var (
		found bool
		entry BaseEntry
	)
	err := s.db.View(func(tx *bolt.Tx) error {
		bb := tx.Bucket(bucketBase)
		if bb == nil {
			return nil
		}
		raw := bb.Get([]byte(key))
		if len(raw) == 0 {
			return nil
		}
		if err := json.Unmarshal(raw, &entry); err != nil {
			return err
		}
		found = true
		return nil
	})
	if err != nil || !found {
		return BaseEntry{}, false, err
	}
	s.pathCache.Add(key, entry)
	if entry.Identity != "" {
		s.idCache.Add(entry.Identity, key)
	}
	return entry, true, nil
}

// Stats returns counts of tracked baseline entries.
func (s *Store) Stats() (files int, dirs int, err error) {
	s.mu.RLock()
	files, dirs = s.fileCount, s.dirCount
	s.mu.RUnlock()
	return files, dirs, nil
}

func putIndexKeys(ib *bolt.Bucket, key string, e BaseEntry) error {
	if e.Identity != "" {
		if err := ib.Put([]byte("id:"+e.Identity), []byte(key)); err != nil {
			return err
		}
	}
	if e.RemoteID != "" {
		if err := ib.Put([]byte("rem:"+e.RemoteID), []byte(key)); err != nil {
			return err
		}
	}
	if e.LocalFileID != "" {
		if err := ib.Put([]byte("loc:"+e.LocalFileID), []byte(key)); err != nil {
			return err
		}
	}
	return nil
}

func deleteIndexKeys(ib *bolt.Bucket, e BaseEntry) {
	if e.Identity != "" {
		_ = ib.Delete([]byte("id:" + e.Identity))
	}
	if e.RemoteID != "" {
		_ = ib.Delete([]byte("rem:" + e.RemoteID))
	}
	if e.LocalFileID != "" {
		_ = ib.Delete([]byte("loc:" + e.LocalFileID))
	}
}
