package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/gofrs/flock"
	"github.com/google/uuid"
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
type Store struct {
	dir      string
	dbPath   string
	db       *bolt.DB
	lock     *flock.Flock
	readOnly bool

	mu        sync.RWMutex
	foldCase  bool
	base      map[string]BaseEntry
	byID      map[string]string
	fileCount int
	dirCount  int
}

// Open opens or initializes the sync root ledger under stateDir.
// If the existing database is corrupt or incompatible, it is backed up aside and recreated
// with ResyncPending set so the engine performs a safe non-destructive merge.
func Open(stateDir, remoteSpec, localPath string, volumeSerial uint64, forceResync bool) (*Store, error) {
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
	s := &Store{dir: stateDir, dbPath: dbPath, db: db, lock: lock, foldCase: replica.LocalCaseInsensitive()}

	if err := s.initMeta(remoteSpec, absLocal, volumeSerial, forceResync || resetReason != ""); err != nil {
		_ = s.Close()
		return nil, err
	}
	if m, err := s.Meta(); err == nil {
		s.foldCase = replica.LocalCaseInsensitive() || m.RemoteCaseInsensitive
	}
	if err := s.loadCache(); err != nil {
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
	s := &Store{dir: stateDir, dbPath: dbPath, db: db, readOnly: true}
	if err := s.loadCache(); err != nil {
		_ = s.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) loadCache() error {
	base := make(map[string]BaseEntry)
	byID := make(map[string]string)
	var files, dirs int
	err := s.db.View(func(tx *bolt.Tx) error {
		bb := tx.Bucket(bucketBase)
		if bb == nil {
			return nil
		}
		return bb.ForEach(func(k, v []byte) error {
			var e BaseEntry
			if err := json.Unmarshal(v, &e); err != nil {
				return err
			}
			ks := string(k)
			base[ks] = e
			if e.Identity != "" {
				byID[e.Identity] = ks
			}
			if e.IsDir {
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
	s.base = base
	s.byID = byID
	s.fileCount = files
	s.dirCount = dirs
	s.mu.Unlock()
	return nil
}

func (s *Store) cachePutLocked(key string, e BaseEntry) {
	if s.base == nil {
		s.base = make(map[string]BaseEntry)
		s.byID = make(map[string]string)
	}
	if old, existed := s.base[key]; existed {
		if old.IsDir {
			s.dirCount--
		} else {
			s.fileCount--
		}
		if old.Identity != "" && s.byID[old.Identity] == key {
			delete(s.byID, old.Identity)
		}
	}
	s.base[key] = e
	if e.Identity != "" {
		s.byID[e.Identity] = key
	}
	if e.IsDir {
		s.dirCount++
	} else {
		s.fileCount++
	}
}

func (s *Store) cacheDeleteLocked(key string) {
	old, existed := s.base[key]
	if !existed {
		return
	}
	delete(s.base, key)
	if old.IsDir {
		s.dirCount--
	} else {
		s.fileCount--
	}
	if old.Identity != "" && s.byID[old.Identity] == key {
		delete(s.byID, old.Identity)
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
	var err error
	if s.db != nil {
		err = s.db.Close()
		s.db = nil
	}
	if s.lock != nil {
		err = errors.Join(err, s.lock.Unlock())
		s.lock = nil
	}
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
	s.base = make(map[string]BaseEntry)
	s.byID = make(map[string]string)
	s.fileCount = 0
	s.dirCount = 0
	return nil
}

// AllBase returns a snapshot map of all converged baseline entries keyed by PathKey.
func (s *Store) AllBase() (map[string]BaseEntry, error) {
	s.mu.RLock()
	out := make(map[string]BaseEntry, len(s.base))
	maps.Copy(out, s.base)
	s.mu.RUnlock()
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
	newBase := make(map[string]BaseEntry, len(s.base))
	newByID := make(map[string]string, len(s.byID))
	for _, e := range s.base {
		nk := PathKeyWithFold(e.RelPath, effective)
		newBase[nk] = e
		if e.Identity != "" {
			newByID[e.Identity] = nk
		}
	}
	s.base = newBase
	s.byID = newByID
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

	err := s.db.Update(func(tx *bolt.Tx) error {
		bb := tx.Bucket(bucketBase)
		ib := tx.Bucket(bucketIndex)
		for i, e := range prepared {
			key := keys[i]
			// Clean up stale index keys if overwriting an existing entry.
			if oldRaw := bb.Get([]byte(key)); len(oldRaw) > 0 {
				var old BaseEntry
				if err := json.Unmarshal(oldRaw, &old); err == nil {
					deleteIndexKeys(ib, old)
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
		s.cachePutLocked(keys[i], e)
	}
	return nil
}

// DeleteBase removes one baseline entry and its index keys.
func (s *Store) DeleteBase(relPath string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := s.pathKeyLocked(relPath)
	err := s.db.Update(func(tx *bolt.Tx) error {
		bb := tx.Bucket(bucketBase)
		ib := tx.Bucket(bucketIndex)
		if oldRaw := bb.Get([]byte(key)); len(oldRaw) > 0 {
			var old BaseEntry
			if err := json.Unmarshal(oldRaw, &old); err == nil {
				deleteIndexKeys(ib, old)
			}
		}
		return bb.Delete([]byte(key))
	})
	if err != nil {
		return err
	}
	s.cacheDeleteLocked(key)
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
	var moved []movedItem
	err := s.db.Update(func(tx *bolt.Tx) error {
		bb := tx.Bucket(bucketBase)
		ib := tx.Bucket(bucketIndex)
		var items []movedItem
		if err := bb.ForEach(func(k, v []byte) error {
			ks := string(k)
			if ks != oldKey && !strings.HasPrefix(ks, oldPrefix) {
				return nil
			}
			var e BaseEntry
			if err := json.Unmarshal(v, &e); err != nil {
				return err
			}
			items = append(items, movedItem{oldKey: ks, entry: e})
			return nil
		}); err != nil {
			return err
		}
		for _, it := range items {
			deleteIndexKeys(ib, it.entry)
			if err := bb.Delete([]byte(it.oldKey)); err != nil {
				return err
			}
		}
		moved = make([]movedItem, 0, len(items))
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
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, it := range moved {
		s.cacheDeleteLocked(it.oldKey)
	}
	for _, it := range moved {
		s.cachePutLocked(it.newKey, it.entry)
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
	key, ok := s.byID[identity]
	if !ok {
		return BaseEntry{}, false, nil
	}
	entry, ok := s.base[key]
	return entry, ok, nil
}

// FindByPath looks up a baseline entry by relative path.
func (s *Store) FindByPath(relPath string) (BaseEntry, bool, error) {
	s.mu.RLock()
	key := s.pathKeyLocked(relPath)
	entry, ok := s.base[key]
	s.mu.RUnlock()
	return entry, ok, nil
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
