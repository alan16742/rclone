package fuseplat

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/rclone/rclone/cmd/ondemand/internal/replica"
	"github.com/rclone/rclone/lib/diskusage"
	"github.com/rclone/rclone/lib/ranges"
	bolt "go.etcd.io/bbolt"
)

const (
	localSchemaVersion    = 1
	rootIno               = 1
	defaultDirMode        = 0o755
	defaultFileMode       = 0o644
	defaultSymlinkMode    = 0o777
	numFileLockStripes    = 256
	metaFlushInterval     = time.Second
	accessPersistInterval = time.Minute
	maxUSNLogEntries      = 50000
	defaultItemCacheSize  = 8192

	// Rename flags mirroring Linux RENAME_* constants.
	renameNoReplace = 1 << 0
	renameExchange  = 1 << 1
	renameWhiteout  = 1 << 2
)

var (
	bucketLocalMeta    = []byte("meta")
	bucketLocalItems   = []byte("items")
	bucketLocalDirents = []byte("dirents")
	bucketLocalRanges  = []byte("ranges")
	bucketLocalUSNLog  = []byte("usnlog")
	localMetaKey       = []byte("root")

	errNotDir   = errors.New("fuseplat: not a directory")
	errIsDir    = errors.New("fuseplat: is a directory")
	errNotEmpty = errors.New("fuseplat: directory not empty")
	errInvalid  = errors.New("fuseplat: invalid argument")
)

// RootMeta stores persistent registration and allocator counters for a FUSE sync root.
type RootMeta struct {
	SchemaVersion   int    `json:"schema_version"`
	RootID          string `json:"root_id"`
	MountPath       string `json:"mount_path"`
	NextIno         uint64 `json:"next_ino"`
	NextUSN         int64  `json:"next_usn"`
	NextGen         uint64 `json:"next_gen,omitempty"`
	OldestLoggedUSN int64  `json:"oldest_logged_usn,omitempty"`
	CaseInsensitive bool   `json:"case_insensitive,omitempty"`
}

// Item stores persistent local filesystem and placeholder state for one file, directory, or symlink.
// Paths are derived dynamically from ParentIno + Name via the dirent graph,
// enabling O(1) directory and file renames without subtree rewrites.
type Item struct {
	RelPath           string             `json:"rel_path,omitempty"` // populated dynamically in memory / clones, omitted on disk
	Ino               uint64             `json:"ino"`
	ParentIno         uint64             `json:"parent_ino,omitempty"`
	Name              string             `json:"name,omitempty"`
	FileID            string             `json:"file_id"`
	IsDir             bool               `json:"is_dir"`
	IsSymlink         bool               `json:"is_symlink,omitempty"`
	LinkTarget        string             `json:"link_target,omitempty"`
	Mode              uint32             `json:"mode"`
	Size              int64              `json:"size"`
	ModTimeNS         int64              `json:"mtime_ns"`
	USN               int64              `json:"usn"`
	LastWriteNS       int64              `json:"last_write_ns,omitempty"`
	IsPlaceholder     bool               `json:"is_placeholder"`
	InSync            bool               `json:"in_sync"`
	Identity          string             `json:"identity,omitempty"`
	Modified          int64              `json:"modified,omitempty"`
	Pin               replica.PinState   `json:"pin,omitempty"`
	Ranges            ranges.Ranges      `json:"ranges,omitempty"` // stored in separate ranges bucket
	Stamp             *replica.SyncStamp `json:"stamp,omitempty"`
	LastAccessNS      int64              `json:"-"` // LRU timestamp (persisted via itemDisk.LastAccessNS)
	persistedAccessNS int64              `json:"-"`
	BackingGen        uint64             `json:"-"` // incremented whenever the backing file is removed/replaced
}

// itemDisk is the compact record persisted in bucketLocalItems (omits RelPath and Ranges).
type itemDisk struct {
	Ino           uint64             `json:"ino"`
	ParentIno     uint64             `json:"parent_ino,omitempty"`
	Name          string             `json:"name,omitempty"`
	FileID        string             `json:"file_id"`
	IsDir         bool               `json:"is_dir,omitempty"`
	IsSymlink     bool               `json:"is_symlink,omitempty"`
	LinkTarget    string             `json:"link_target,omitempty"`
	Mode          uint32             `json:"mode"`
	Size          int64              `json:"size"`
	ModTimeNS     int64              `json:"mtime_ns"`
	USN           int64              `json:"usn"`
	LastWriteNS   int64              `json:"last_write_ns,omitempty"`
	LastAccessNS  int64              `json:"last_access_ns,omitempty"`
	IsPlaceholder bool               `json:"is_placeholder,omitempty"`
	InSync        bool               `json:"in_sync,omitempty"`
	Identity      string             `json:"identity,omitempty"`
	Modified      int64              `json:"modified,omitempty"`
	Pin           replica.PinState   `json:"pin,omitempty"`
	Stamp         *replica.SyncStamp `json:"stamp,omitempty"`
}

func (it *Item) toDisk() itemDisk {
	return itemDisk{
		Ino:           it.Ino,
		ParentIno:     it.ParentIno,
		Name:          it.Name,
		FileID:        it.FileID,
		IsDir:         it.IsDir,
		IsSymlink:     it.IsSymlink,
		LinkTarget:    it.LinkTarget,
		Mode:          it.Mode,
		Size:          it.Size,
		ModTimeNS:     it.ModTimeNS,
		USN:           it.USN,
		LastWriteNS:   it.LastWriteNS,
		LastAccessNS:  it.LastAccessNS,
		IsPlaceholder: it.IsPlaceholder,
		InSync:        it.InSync,
		Identity:      it.Identity,
		Modified:      it.Modified,
		Pin:           it.Pin,
		Stamp:         it.Stamp,
	}
}

func itemFromDisk(d itemDisk) *Item {
	lastAccess := d.LastAccessNS
	if lastAccess <= 0 {
		lastAccess = time.Now().UnixNano()
	}
	return &Item{
		Ino:               d.Ino,
		ParentIno:         d.ParentIno,
		Name:              d.Name,
		FileID:            d.FileID,
		IsDir:             d.IsDir,
		IsSymlink:         d.IsSymlink,
		LinkTarget:        d.LinkTarget,
		Mode:              d.Mode,
		Size:              d.Size,
		ModTimeNS:         d.ModTimeNS,
		USN:               d.USN,
		LastWriteNS:       d.LastWriteNS,
		IsPlaceholder:     d.IsPlaceholder,
		InSync:            d.InSync,
		Identity:          d.Identity,
		Modified:          d.Modified,
		Pin:               d.Pin,
		Stamp:             d.Stamp,
		LastAccessNS:      lastAccess,
		persistedAccessNS: d.LastAccessNS,
	}
}

// Clone returns a deep copy of Item safe for concurrent inspection.
func (it *Item) Clone() Item {
	cp := *it
	if len(it.Ranges) > 0 {
		cp.Ranges = make(ranges.Ranges, len(it.Ranges))
		copy(cp.Ranges, it.Ranges)
	}
	if it.Stamp != nil {
		st := *it.Stamp
		cp.Stamp = &st
	}
	return cp
}

// Entry converts Item into a replica.Entry snapshot for the sync engine.
func (it Item) Entry() replica.Entry {
	onDisk := it.Size
	if !it.IsDir && !it.IsSymlink && it.IsPlaceholder {
		onDisk = it.Ranges.Size()
	}
	var modTime time.Time
	if it.ModTimeNS != 0 {
		modTime = time.Unix(0, it.ModTimeNS).UTC()
	}
	return replica.Entry{
		RelPath:       it.RelPath,
		IsDir:         it.IsDir,
		IsSymlink:     it.IsSymlink,
		LinkTarget:    it.LinkTarget,
		FileID:        it.FileID,
		Size:          it.Size,
		ModTime:       modTime,
		USN:           it.USN,
		LastWriteNS:   it.LastWriteNS,
		IsPlaceholder: it.IsPlaceholder,
		InSync:        it.InSync,
		Identity:      it.Identity,
		OnDisk:        onDisk,
		Modified:      it.Modified,
		Pin:           it.Pin,
	}
}

// StatusString returns a human-readable sync/hydration status for xattr reporting.
func (it Item) StatusString() string {
	if it.IsDir || it.IsSymlink {
		if it.IsPlaceholder && it.InSync {
			return "synced"
		}
		return "dirty"
	}
	if !it.IsPlaceholder || !it.InSync || it.Modified > 0 {
		return "dirty"
	}
	if it.Size == 0 || rangesIsFull(it.Ranges, it.Size) {
		return "hydrated"
	}
	if it.Ranges.Size() > 0 {
		return "partial"
	}
	return "placeholder"
}

// PinString formats a PinState for xattr reporting.
func PinString(p replica.PinState) string {
	switch p {
	case replica.PinPinned:
		return "pinned"
	case replica.PinUnpinned:
		return "unpinned"
	case replica.PinExcluded:
		return "excluded"
	default:
		return "unspecified"
	}
}

// ParsePinString parses a user-supplied xattr value into a PinState.
func ParsePinString(s string) (replica.PinState, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "pinned", "pin", "always", "1", "true":
		return replica.PinPinned, nil
	case "unpinned", "unpin", "free", "0", "false":
		return replica.PinUnpinned, nil
	case "unspecified", "auto", "default", "":
		return replica.PinUnspecified, nil
	case "excluded":
		return replica.PinExcluded, nil
	default:
		return replica.PinUnspecified, fmt.Errorf("invalid pin state %q", s)
	}
}

// InvalidateKind identifies a kernel cache invalidation event from engine-side mutations.
type InvalidateKind int

const (
	// InvalidateEntry invalidates a parent directory's child name lookup.
	InvalidateEntry InvalidateKind = iota + 1
	// InvalidateDelete notifies the kernel that a child entry was deleted from a parent.
	InvalidateDelete
	// InvalidateContent invalidates cached file data and attributes for an inode.
	InvalidateContent
)

// InvalidateEvent describes a kernel cache invalidation emitted after store mutations.
type InvalidateEvent struct {
	Kind      InvalidateKind
	ParentIno uint64
	ChildIno  uint64
	Name      string
}

// txBatch describes a serialized bbolt mutation executed under commitMu without holding s.mu.
type txBatch struct {
	meta       *RootMeta
	putItems   map[uint64][]byte
	delItems   []uint64
	putDirents map[string][]byte // raw dirent key -> 8B ino
	delDirents [][]byte
	putRanges  map[uint64][]byte
	delRanges  []uint64
	putUSN     []replica.Change
}

func newTxBatch() *txBatch {
	return &txBatch{
		putItems:   make(map[uint64][]byte),
		putDirents: make(map[string][]byte),
		putRanges:  make(map[uint64][]byte),
	}
}

func (b *txBatch) isEmpty() bool {
	return b.meta == nil &&
		len(b.putItems) == 0 && len(b.delItems) == 0 &&
		len(b.putDirents) == 0 && len(b.delDirents) == 0 &&
		len(b.putRanges) == 0 && len(b.delRanges) == 0 &&
		len(b.putUSN) == 0
}

func encodeUint64(v uint64) []byte {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], v)
	return buf[:]
}

func encodeInt64(v int64) []byte {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(v))
	return buf[:]
}

func direntKey(parentIno uint64, nameKey string) []byte {
	buf := make([]byte, 8+len(nameKey))
	binary.BigEndian.PutUint64(buf[:8], parentIno)
	copy(buf[8:], nameKey)
	return buf
}

type pendingDirent struct {
	ino     uint64
	deleted bool
}

// LocalStore persists placeholder metadata in bbolt (inode + dirent + ranges + usnlog)
// and file data in sparse backing files with CoW upload snapshots and batched metadata commits.
// Clean idle items live in bbolt behind a bounded in-memory LRU cache so steady-state RAM is O(1).
type LocalStore struct {
	stateDir string
	dbPath   string
	dataDir  string

	// Lock ordering invariant: FileLock(ino) -> commitMu -> mu.
	// Never acquire FileLock while holding commitMu or mu; never acquire commitMu while holding mu.
	fileLocks [numFileLockStripes]sync.RWMutex
	commitMu  sync.Mutex

	mu                   sync.RWMutex
	db                   *bolt.DB
	meta                 RootMeta
	foldCase             bool
	dirMode              uint32
	fileMode             uint32
	linkMode             uint32
	pinned               map[uint64]*Item
	itemCache            *lru.Cache[uint64, *Item]
	inflightInos         map[uint64]struct{}
	deletedInos          map[uint64]struct{}
	pendingDirents       map[string]pendingDirent
	unlinked             map[uint64]*Item
	openHandles          map[uint64]int
	openWriters          map[uint64]int
	hydrating            map[uint64]int
	sealedRef            map[string]int
	sealedDeferredRemove map[string]struct{}

	dirtyItems   map[uint64]struct{}
	dirtyRanges  map[uint64]struct{}
	pendingUSN   []replica.Change
	onDiskBytes  int64
	closed       bool
	flushStop    chan struct{}
	flushDone    chan struct{}
	flushTrigger chan struct{}

	invMu        sync.RWMutex
	onInvalidate func(InvalidateEvent)
}

func normalizeRelPath(p string) string {
	return replica.NormalizeRelPath(p)
}

func splitParentBase(rel string) (parent, base string) {
	rel = normalizeRelPath(rel)
	if rel == "" {
		return "", ""
	}
	i := strings.LastIndex(rel, "/")
	if i < 0 {
		return "", rel
	}
	return rel[:i], rel[i+1:]
}

func formatFileID(ino uint64) string {
	return fmt.Sprintf("ino-%d", ino)
}

func formatGenFileID(ino, gen uint64) string {
	return fmt.Sprintf("ino-%d-g%d", ino, gen)
}

// newItemCache builds the in-memory item cache, limited to size entries.
// size <= 0 selects the built-in default.
func newItemCache(size int) (*lru.Cache[uint64, *Item], error) {
	if size <= 0 {
		size = defaultItemCacheSize
	}
	return lru.New[uint64, *Item](size)
}

// OpenLocalStore opens or initializes <stateDir>/local.db and <stateDir>/data.
func OpenLocalStore(stateDir, rootID, mountPath string) (*LocalStore, error) {
	return openLocalStore(stateDir, rootID, mountPath, defaultDirMode, defaultFileMode, defaultSymlinkMode, 0)
}

// openLocalStore opens or initializes the local ledger; cacheSize limits its in-memory item cache.
func openLocalStore(stateDir, rootID, mountPath string, dirMode, fileMode, linkMode uint32, cacheSize int) (*LocalStore, error) {
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		return nil, err
	}
	dataDir := filepath.Join(stateDir, "data")
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, err
	}
	dbPath := filepath.Join(stateDir, "local.db")
	itemCache, err := newItemCache(cacheSize)
	if err != nil {
		return nil, err
	}
	db, err := bolt.Open(dbPath, 0o600, &bolt.Options{Timeout: 2 * time.Second})
	if err != nil {
		return nil, err
	}
	if dirMode &= 0o7777; dirMode == 0 {
		dirMode = defaultDirMode
	}
	if fileMode &= 0o7777; fileMode == 0 {
		fileMode = defaultFileMode
	}
	if linkMode &= 0o7777; linkMode == 0 {
		linkMode = defaultSymlinkMode
	}

	s := &LocalStore{
		stateDir:             stateDir,
		dbPath:               dbPath,
		dataDir:              dataDir,
		db:                   db,
		foldCase:             replica.LocalCaseInsensitive(),
		dirMode:              dirMode,
		fileMode:             fileMode,
		linkMode:             linkMode,
		pinned:               make(map[uint64]*Item),
		itemCache:            itemCache,
		inflightInos:         make(map[uint64]struct{}),
		deletedInos:          make(map[uint64]struct{}),
		pendingDirents:       make(map[string]pendingDirent),
		unlinked:             make(map[uint64]*Item),
		openHandles:          make(map[uint64]int),
		openWriters:          make(map[uint64]int),
		hydrating:            make(map[uint64]int),
		sealedRef:            make(map[string]int),
		sealedDeferredRemove: make(map[string]struct{}),
		dirtyItems:           make(map[uint64]struct{}),
		dirtyRanges:          make(map[uint64]struct{}),
		flushStop:            make(chan struct{}),
		flushDone:            make(chan struct{}),
		flushTrigger:         make(chan struct{}, 1),
	}

	if err := s.initAndLoad(rootID, mountPath); err != nil {
		_ = db.Close()
		return nil, err
	}
	s.cleanOrphanDataFiles()
	go s.runFlusher()
	return s, nil
}

// InspectRootMeta reads RootMeta from an existing <stateDir>/local.db in read-only mode.
func InspectRootMeta(stateDir string) (RootMeta, bool, error) {
	dbPath := filepath.Join(stateDir, "local.db")
	if _, err := os.Stat(dbPath); errors.Is(err, os.ErrNotExist) {
		return RootMeta{}, false, nil
	}
	db, err := bolt.Open(dbPath, 0o600, &bolt.Options{ReadOnly: true, Timeout: 2 * time.Second})
	if err != nil {
		return RootMeta{}, false, err
	}
	defer func() { _ = db.Close() }()

	var meta RootMeta
	var found bool
	err = db.View(func(tx *bolt.Tx) error {
		mb := tx.Bucket(bucketLocalMeta)
		if mb == nil {
			return nil
		}
		raw := mb.Get(localMetaKey)
		if raw == nil {
			return nil
		}
		if err := json.Unmarshal(raw, &meta); err != nil {
			return err
		}
		found = true
		return nil
	})
	return meta, found, err
}

func (s *LocalStore) initAndLoad(rootID, mountPath string) error {
	nowNS := time.Now().UTC().UnixNano()
	var rootItem *Item
	var meta RootMeta
	var onDiskBytes int64

	err := s.db.Update(func(tx *bolt.Tx) error {
		mb, err := tx.CreateBucketIfNotExists(bucketLocalMeta)
		if err != nil {
			return err
		}
		ib, err := tx.CreateBucketIfNotExists(bucketLocalItems)
		if err != nil {
			return err
		}
		dbkt, err := tx.CreateBucketIfNotExists(bucketLocalDirents)
		if err != nil {
			return err
		}
		rb, err := tx.CreateBucketIfNotExists(bucketLocalRanges)
		if err != nil {
			return err
		}
		if _, err := tx.CreateBucketIfNotExists(bucketLocalUSNLog); err != nil {
			return err
		}

		if raw := mb.Get(localMetaKey); raw != nil {
			if err := json.Unmarshal(raw, &meta); err != nil {
				return fmt.Errorf("fuseplat: corrupt local.db meta: %w", err)
			}
			if rootID != "" && meta.RootID != "" && meta.RootID != rootID {
				return replica.ErrRootMismatch
			}
			if rootID != "" && meta.RootID == "" {
				meta.RootID = rootID
			}
			if mountPath != "" {
				meta.MountPath = mountPath
			}
		} else {
			meta = RootMeta{
				SchemaVersion: localSchemaVersion,
				RootID:        rootID,
				MountPath:     mountPath,
				NextIno:       rootIno + 1,
				NextUSN:       1,
				NextGen:       1,
			}
		}

		if meta.SchemaVersion != localSchemaVersion {
			return fmt.Errorf("fuseplat: unsupported local.db schema version %d (want %d)", meta.SchemaVersion, localSchemaVersion)
		}
		if meta.NextIno < rootIno+1 {
			meta.NextIno = rootIno + 1
		}
		if meta.NextUSN < 1 {
			meta.NextUSN = 1
		}
		if meta.NextGen < 1 {
			meta.NextGen = 1
		}

		// Stream items once to validate counters, run crash recovery on dirty files,
		// and tally clean on-disk bytes without retaining all items in memory.
		var dirtyReconcile []*Item
		if err := ib.ForEach(func(k, v []byte) error {
			var d itemDisk
			if err := json.Unmarshal(v, &d); err != nil {
				return fmt.Errorf("fuseplat: corrupt local.db item: %w", err)
			}
			it := itemFromDisk(d)
			if it.Ino >= meta.NextIno {
				meta.NextIno = it.Ino + 1
			}
			if it.USN >= meta.NextUSN {
				meta.NextUSN = it.USN + 1
			}
			if it.Ino == rootIno {
				rootItem = it
				return nil
			}
			if !it.IsDir && !it.IsSymlink {
				isDirty := !it.IsPlaceholder || !it.InSync || it.Modified > 0
				if isDirty {
					dirtyReconcile = append(dirtyReconcile, it)
				} else if rRaw := rb.Get(k); rRaw != nil {
					if rs, err := unmarshalRanges(rRaw); err == nil {
						onDiskBytes += rs.Size()
					}
				}
			}
			return nil
		}); err != nil {
			return err
		}

		// Ensure root directory item exists.
		if rootItem == nil {
			rootItem = &Item{
				Ino:           rootIno,
				ParentIno:     0,
				Name:          "",
				FileID:        formatFileID(rootIno),
				IsDir:         true,
				Mode:          s.dirMode,
				ModTimeNS:     nowNS,
				USN:           meta.NextUSN,
				IsPlaceholder: true,
				InSync:        true,
				LastAccessNS:  nowNS,
			}
			meta.NextUSN++
			raw, err := json.Marshal(rootItem.toDisk())
			if err != nil {
				return err
			}
			if err := ib.Put(encodeUint64(rootIno), raw); err != nil {
				return err
			}
		}

		// Crash recovery: reconcile dirty files' Size against their actual backing file on disk.
		for _, it := range dirtyReconcile {
			info, serr := os.Stat(filepath.Join(s.dataDir, it.FileID))
			if serr == nil && info.Size() != it.Size {
				it.Size = info.Size()
				if it.Size == 0 {
					it.Ranges = nil
				} else {
					it.Ranges = ranges.Ranges{{Pos: 0, Size: it.Size}}
				}
				raw, merr := json.Marshal(it.toDisk())
				if merr == nil {
					_ = ib.Put(encodeUint64(it.Ino), raw)
				}
				if len(it.Ranges) > 0 {
					if rraw, rerr := json.Marshal(it.Ranges); rerr == nil {
						_ = rb.Put(encodeUint64(it.Ino), rraw)
					}
				} else {
					_ = rb.Delete(encodeUint64(it.Ino))
				}
			}
		}

		// Self-heal dirents bucket if empty while non-root items exist.
		if dbkt.Stats().KeyN == 0 && ib.Stats().KeyN > 1 {
			fold := replica.LocalCaseInsensitive() || meta.CaseInsensitive
			dbkt.FillPercent = 0.9
			if err := ib.ForEach(func(_, v []byte) error {
				var d itemDisk
				if err := json.Unmarshal(v, &d); err != nil {
					return err
				}
				if d.Ino != rootIno && d.ParentIno != 0 {
					dk := direntKey(d.ParentIno, replica.NameKey(d.Name, fold))
					if err := dbkt.Put(dk, encodeUint64(d.Ino)); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				return err
			}
		}

		metaBytes, err := json.Marshal(meta)
		if err != nil {
			return err
		}
		if err := mb.Put(localMetaKey, metaBytes); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return err
	}

	s.mu.Lock()
	s.meta = meta
	s.foldCase = replica.LocalCaseInsensitive() || meta.CaseInsensitive
	s.pinned = map[uint64]*Item{rootIno: rootItem}
	s.itemCache.Purge()
	s.onDiskBytes = onDiskBytes
	s.mu.Unlock()
	return nil
}

func isCleanPlaceholder(it *Item) bool {
	return it != nil && !it.IsDir && !it.IsSymlink && it.IsPlaceholder && it.InSync && it.Modified == 0
}

func (s *LocalStore) cleanOrphanDataFiles() {
	entries, err := os.ReadDir(s.dataDir)
	if err != nil || len(entries) == 0 {
		return
	}
	orphans := make(map[string]struct{}, len(entries))
	for _, de := range entries {
		if !de.IsDir() {
			orphans[de.Name()] = struct{}{}
		}
	}
	if len(orphans) == 0 {
		return
	}
	s.mu.RLock()
	db := s.db
	if db != nil {
		type fileIDOnly struct {
			FileID    string `json:"file_id"`
			IsDir     bool   `json:"is_dir,omitempty"`
			IsSymlink bool   `json:"is_symlink,omitempty"`
		}
		_ = db.View(func(tx *bolt.Tx) error {
			ib := tx.Bucket(bucketLocalItems)
			if ib == nil {
				return nil
			}
			return ib.ForEach(func(_, v []byte) error {
				var d fileIDOnly
				if err := json.Unmarshal(v, &d); err == nil && !d.IsDir && !d.IsSymlink && d.FileID != "" {
					delete(orphans, d.FileID)
				}
				return nil
			})
		})
	}
	s.mu.RUnlock()

	for name := range orphans {
		_ = os.Remove(filepath.Join(s.dataDir, name))
	}
}

func (s *LocalStore) runFlusher() {
	defer close(s.flushDone)
	ticker := time.NewTicker(metaFlushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-s.flushStop:
			_ = s.FlushMeta()
			return
		case <-ticker.C:
			_ = s.FlushMeta()
		case <-s.flushTrigger:
			_ = s.FlushMeta()
		}
	}
}

// FlushMeta commits all pending batched item, range, and USN log updates in a single bbolt transaction.
func (s *LocalStore) FlushMeta() error {
	s.commitMu.Lock()
	defer s.commitMu.Unlock()

	batch := newTxBatch()
	var flushedItems []uint64
	var flushedRanges []uint64
	var flushedUSN []replica.Change

	s.mu.Lock()
	if s.db == nil || (len(s.dirtyItems) == 0 && len(s.dirtyRanges) == 0 && len(s.pendingUSN) == 0) {
		s.mu.Unlock()
		return nil
	}
	metaCopy := s.meta
	batch.meta = &metaCopy

	for ino := range s.dirtyItems {
		if it, ok := s.getItemLocked(ino); ok {
			if raw, err := json.Marshal(it.toDisk()); err == nil {
				batch.putItems[ino] = raw
			}
		}
		flushedItems = append(flushedItems, ino)
	}
	clear(s.dirtyItems)

	for ino := range s.dirtyRanges {
		if it, ok := s.getItemLocked(ino); ok {
			if len(it.Ranges) > 0 {
				if raw, err := json.Marshal(it.Ranges); err == nil {
					batch.putRanges[ino] = raw
				}
			} else {
				batch.delRanges = append(batch.delRanges, ino)
			}
		}
		flushedRanges = append(flushedRanges, ino)
	}
	clear(s.dirtyRanges)

	if len(s.pendingUSN) > 0 {
		batch.putUSN = s.pendingUSN
		flushedUSN = s.pendingUSN
		s.pendingUSN = nil
	}
	s.stageBatchLocked(batch)
	s.mu.Unlock()

	if err := s.applyTxLocked(batch); err != nil {
		// Restore dirty markers so the next flush retries cleanly.
		s.mu.Lock()
		for _, ino := range flushedItems {
			if it, ok := s.getItemLocked(ino); ok {
				s.pinItemLocked(it)
				s.dirtyItems[ino] = struct{}{}
			}
		}
		for _, ino := range flushedRanges {
			if it, ok := s.getItemLocked(ino); ok {
				s.pinItemLocked(it)
				s.dirtyRanges[ino] = struct{}{}
			}
		}
		if len(flushedUSN) > 0 {
			s.pendingUSN = append(flushedUSN, s.pendingUSN...)
		}
		s.mu.Unlock()
		return err
	}
	return nil
}

// stageBatchLocked records in-flight item/dirent mutations under s.mu.Lock() so concurrent readers
// observe consistent state while applyTxLocked fsyncs bbolt without holding s.mu.
func (s *LocalStore) stageBatchLocked(batch *txBatch) {
	if batch == nil {
		return
	}
	for ino := range batch.putItems {
		s.inflightInos[ino] = struct{}{}
		delete(s.deletedInos, ino)
	}
	for ino := range batch.putRanges {
		s.inflightInos[ino] = struct{}{}
	}
	for _, ino := range batch.delItems {
		s.deletedInos[ino] = struct{}{}
	}
	for _, dk := range batch.delDirents {
		s.pendingDirents[string(dk)] = pendingDirent{deleted: true}
	}
	for dk, val := range batch.putDirents {
		if len(val) == 8 {
			s.pendingDirents[dk] = pendingDirent{ino: binary.BigEndian.Uint64(val)}
		}
	}
}

// applyTxLocked executes batch in a single bbolt Update transaction.
// Caller must hold s.commitMu and must NOT hold s.mu.
func (s *LocalStore) applyTxLocked(batch *txBatch) error {
	if batch == nil || batch.isEmpty() {
		return nil
	}
	s.mu.RLock()
	db := s.db
	s.mu.RUnlock()
	if db == nil {
		return errors.New("fuseplat: local store is closed")
	}

	var oldestUSN int64
	err := db.Update(func(tx *bolt.Tx) error {
		mb := tx.Bucket(bucketLocalMeta)
		ib := tx.Bucket(bucketLocalItems)
		dbkt := tx.Bucket(bucketLocalDirents)
		rb := tx.Bucket(bucketLocalRanges)
		ub := tx.Bucket(bucketLocalUSNLog)

		if len(batch.putItems) >= 64 {
			ib.FillPercent = 0.9
			dbkt.FillPercent = 0.9
		}

		for _, ino := range batch.delItems {
			if err := ib.Delete(encodeUint64(ino)); err != nil {
				return err
			}
		}
		for ino, raw := range batch.putItems {
			if err := ib.Put(encodeUint64(ino), raw); err != nil {
				return err
			}
		}
		for _, dk := range batch.delDirents {
			if err := dbkt.Delete(dk); err != nil {
				return err
			}
		}
		for dk, val := range batch.putDirents {
			if err := dbkt.Put([]byte(dk), val); err != nil {
				return err
			}
		}
		for _, ino := range batch.delRanges {
			if err := rb.Delete(encodeUint64(ino)); err != nil {
				return err
			}
		}
		for ino, raw := range batch.putRanges {
			if err := rb.Put(encodeUint64(ino), raw); err != nil {
				return err
			}
		}
		for _, ch := range batch.putUSN {
			raw, err := json.Marshal(ch)
			if err != nil {
				return err
			}
			if err := ub.Put(encodeInt64(ch.USN), raw); err != nil {
				return err
			}
		}
		// Keep USN log bounded so bbolt does not grow indefinitely.
		if len(batch.putUSN) > 0 && ub.Stats().KeyN > maxUSNLogEntries {
			excess := ub.Stats().KeyN - maxUSNLogEntries
			c := ub.Cursor()
			for k, _ := c.First(); k != nil && excess > 0; k, _ = c.Next() {
				if err := c.Delete(); err != nil {
					return err
				}
				excess--
			}
			if k, _ := c.First(); k != nil && len(k) == 8 {
				oldestUSN = int64(binary.BigEndian.Uint64(k))
			}
		}

		if batch.meta != nil {
			m := *batch.meta
			if oldestUSN > m.OldestLoggedUSN {
				m.OldestLoggedUSN = oldestUSN
			}
			metaBytes, err := json.Marshal(m)
			if err != nil {
				return err
			}
			if err := mb.Put(localMetaKey, metaBytes); err != nil {
				return err
			}
		}
		return nil
	})

	s.mu.Lock()
	clear(s.pendingDirents)
	clear(s.deletedInos)
	clear(s.inflightInos)
	if err == nil {
		if oldestUSN > s.meta.OldestLoggedUSN {
			s.meta.OldestLoggedUSN = oldestUSN
		}
		for ino := range batch.putItems {
			s.unpinIfIdleLocked(ino)
		}
		for ino := range batch.putRanges {
			s.unpinIfIdleLocked(ino)
		}
	}
	s.mu.Unlock()
	return err
}

// Close flushes pending batched metadata and closes the underlying bbolt database.
func (s *LocalStore) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()

	close(s.flushStop)
	<-s.flushDone

	s.commitMu.Lock()
	defer s.commitMu.Unlock()
	s.mu.Lock()
	db := s.db
	s.db = nil
	s.mu.Unlock()
	if db == nil {
		return nil
	}
	return db.Close()
}

// Meta returns a copy of the store's RootMeta.
func (s *LocalStore) Meta() RootMeta {
	s.mu.RLock()
	m := s.meta
	s.mu.RUnlock()
	return m
}

// CaseInsensitive reports whether directory lookups and path keys fold case.
func (s *LocalStore) CaseInsensitive() bool {
	s.mu.RLock()
	f := s.foldCase
	s.mu.RUnlock()
	return f
}

// SetCaseInsensitive configures combined local/remote case-folding and persists it to meta.
func (s *LocalStore) SetCaseInsensitive(fold bool) error {
	effective := replica.LocalCaseInsensitive() || fold
	s.commitMu.Lock()
	defer s.commitMu.Unlock()

	s.mu.Lock()
	if s.meta.CaseInsensitive == fold && s.foldCase == effective {
		s.mu.Unlock()
		return nil
	}
	db := s.db
	if db == nil {
		s.mu.Unlock()
		return errors.New("fuseplat: local store is closed")
	}
	newMeta := s.meta
	newMeta.CaseInsensitive = fold
	s.mu.Unlock()

	err := db.Update(func(tx *bolt.Tx) error {
		mb := tx.Bucket(bucketLocalMeta)
		ib := tx.Bucket(bucketLocalItems)
		if err := tx.DeleteBucket(bucketLocalDirents); err != nil && !errors.Is(err, bolt.ErrBucketNotFound) {
			return err
		}
		dbkt, err := tx.CreateBucket(bucketLocalDirents)
		if err != nil {
			return err
		}
		dbkt.FillPercent = 0.9
		if err := ib.ForEach(func(_, v []byte) error {
			var d itemDisk
			if err := json.Unmarshal(v, &d); err != nil {
				return err
			}
			if d.Ino != rootIno && d.ParentIno != 0 {
				dk := direntKey(d.ParentIno, replica.NameKey(d.Name, effective))
				if err := dbkt.Put(dk, encodeUint64(d.Ino)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
		metaBytes, err := json.Marshal(newMeta)
		if err != nil {
			return err
		}
		return mb.Put(localMetaKey, metaBytes)
	})
	if err != nil {
		return err
	}

	s.mu.Lock()
	s.meta.CaseInsensitive = fold
	s.foldCase = effective
	s.mu.Unlock()
	return nil
}

// SetInvalidateHandler installs a callback notified whenever engine-side mutations invalidate kernel caches.
func (s *LocalStore) SetInvalidateHandler(fn func(InvalidateEvent)) {
	s.invMu.Lock()
	s.onInvalidate = fn
	s.invMu.Unlock()
}

func (s *LocalStore) emitInvalidate(ev InvalidateEvent) {
	s.invMu.RLock()
	fn := s.onInvalidate
	s.invMu.RUnlock()
	if fn != nil {
		fn(ev)
	}
}

// DataPath returns the backing sparse file path for fileID.
func (s *LocalStore) DataPath(fileID string) string {
	return filepath.Join(s.dataDir, fileID)
}

// FileLock returns the striped RWMutex for ino used to serialize data file mutations against reads/snapshots.
// Callers must never acquire a FileLock while holding s.commitMu or s.mu.
func (s *LocalStore) FileLock(ino uint64) *sync.RWMutex {
	return &s.fileLocks[ino&(numFileLockStripes-1)]
}

func (s *LocalStore) nextInoLocked() uint64 {
	ino := s.meta.NextIno
	s.meta.NextIno++
	return ino
}

func (s *LocalStore) nextUSNLocked() int64 {
	s.meta.NextUSN++
	return s.meta.NextUSN
}

func (s *LocalStore) nextGenLocked() uint64 {
	s.meta.NextGen++
	return s.meta.NextGen
}

func (s *LocalStore) isPinnedLocked(ino uint64, fileID string) bool {
	if ino == rootIno {
		return true
	}
	if _, ok := s.dirtyItems[ino]; ok {
		return true
	}
	if _, ok := s.dirtyRanges[ino]; ok {
		return true
	}
	if _, ok := s.inflightInos[ino]; ok {
		return true
	}
	if s.openHandles[ino] > 0 || s.openWriters[ino] > 0 || s.hydrating[ino] > 0 {
		return true
	}
	if fileID != "" && s.sealedRef[fileID] > 0 {
		return true
	}
	return false
}

func (s *LocalStore) pinItemLocked(it *Item) {
	if it == nil {
		return
	}
	delete(s.deletedInos, it.Ino)
	s.pinned[it.Ino] = it
	s.itemCache.Remove(it.Ino)
}

func (s *LocalStore) unpinIfIdleLocked(ino uint64) {
	it, ok := s.pinned[ino]
	if !ok {
		return
	}
	if !s.isPinnedLocked(ino, it.FileID) {
		delete(s.pinned, ino)
		s.itemCache.Add(ino, it)
	}
}

func (s *LocalStore) deleteItemLocked(ino uint64) {
	delete(s.pinned, ino)
	s.itemCache.Remove(ino)
	s.deletedInos[ino] = struct{}{}
}

// getItemLocked returns the live *Item for ino, loading from bbolt into the bounded LRU on cache miss.
// Safe to call under either s.mu.RLock() or s.mu.Lock().
func (s *LocalStore) getItemLocked(ino uint64) (*Item, bool) {
	if _, del := s.deletedInos[ino]; del {
		return nil, false
	}
	if it, ok := s.pinned[ino]; ok {
		return it, true
	}
	if it, ok := s.itemCache.Get(ino); ok {
		return it, true
	}
	if s.db == nil {
		return nil, false
	}
	var loaded *Item
	_ = s.db.View(func(tx *bolt.Tx) error {
		ib := tx.Bucket(bucketLocalItems)
		if ib == nil {
			return nil
		}
		k := encodeUint64(ino)
		raw := ib.Get(k)
		if len(raw) == 0 {
			return nil
		}
		var d itemDisk
		if err := json.Unmarshal(raw, &d); err != nil {
			return err
		}
		it := itemFromDisk(d)
		if rb := tx.Bucket(bucketLocalRanges); rb != nil {
			if rRaw := rb.Get(k); len(rRaw) > 0 {
				if rs, err := unmarshalRanges(rRaw); err == nil {
					it.Ranges = rs
				}
			}
		}
		loaded = it
		return nil
	})
	if loaded == nil {
		return nil, false
	}
	s.itemCache.Add(ino, loaded)
	return loaded, true
}

// getItemForWriteLocked fetches ino and pins it in s.pinned so mutations stay live until committed/idle.
// Caller must hold s.mu.Lock().
func (s *LocalStore) getItemForWriteLocked(ino uint64) (*Item, bool) {
	it, ok := s.getItemLocked(ino)
	if !ok {
		return nil, false
	}
	s.pinItemLocked(it)
	return it, true
}

func (s *LocalStore) linkChildLocked(parentIno uint64, name string, childIno uint64) {
	dk := string(direntKey(parentIno, replica.NameKey(name, s.foldCase)))
	s.pendingDirents[dk] = pendingDirent{ino: childIno}
}

func (s *LocalStore) unlinkChildLocked(parentIno uint64, name string, _ uint64) {
	dk := string(direntKey(parentIno, replica.NameKey(name, s.foldCase)))
	s.pendingDirents[dk] = pendingDirent{deleted: true}
}

func (s *LocalStore) lookupChildInoLocked(parentIno uint64, nameKey string) (uint64, bool) {
	dk := direntKey(parentIno, nameKey)
	if len(s.pendingDirents) > 0 {
		if pd, ok := s.pendingDirents[string(dk)]; ok {
			if pd.deleted {
				return 0, false
			}
			return pd.ino, true
		}
	}
	if s.db == nil {
		return 0, false
	}
	var childIno uint64
	var found bool
	_ = s.db.View(func(tx *bolt.Tx) error {
		dbkt := tx.Bucket(bucketLocalDirents)
		if dbkt == nil {
			return nil
		}
		v := dbkt.Get(dk)
		if len(v) == 8 {
			childIno = binary.BigEndian.Uint64(v)
			found = true
		}
		return nil
	})
	return childIno, found
}

func (s *LocalStore) listChildInosLocked(parentIno uint64) []uint64 {
	prefix := encodeUint64(parentIno)
	byName := make(map[string]uint64)
	if s.db != nil {
		_ = s.db.View(func(tx *bolt.Tx) error {
			dbkt := tx.Bucket(bucketLocalDirents)
			if dbkt == nil {
				return nil
			}
			c := dbkt.Cursor()
			for k, v := c.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix); k, v = c.Next() {
				if len(v) == 8 {
					byName[string(k[8:])] = binary.BigEndian.Uint64(v)
				}
			}
			return nil
		})
	}
	if len(s.pendingDirents) > 0 {
		pStr := string(prefix)
		for dk, pd := range s.pendingDirents {
			if !strings.HasPrefix(dk, pStr) {
				continue
			}
			nk := dk[8:]
			if pd.deleted {
				delete(byName, nk)
			} else {
				byName[nk] = pd.ino
			}
		}
	}
	out := make([]uint64, 0, len(byName))
	for _, ino := range byName {
		out = append(out, ino)
	}
	return out
}

func (s *LocalStore) hasChildrenLocked(parentIno uint64) bool {
	if len(s.pendingDirents) == 0 && s.db != nil {
		prefix := encodeUint64(parentIno)
		has := false
		_ = s.db.View(func(tx *bolt.Tx) error {
			dbkt := tx.Bucket(bucketLocalDirents)
			if dbkt == nil {
				return nil
			}
			k, _ := dbkt.Cursor().Seek(prefix)
			has = k != nil && bytes.HasPrefix(k, prefix)
			return nil
		})
		return has
	}
	return len(s.listChildInosLocked(parentIno)) > 0
}

func (s *LocalStore) relPathLocked(ino uint64) string {
	if ino == rootIno || ino == 0 {
		return ""
	}
	var parts []string
	cur := ino
	for guard := 0; guard < 1024; guard++ {
		if cur == rootIno || cur == 0 {
			break
		}
		it, ok := s.getItemLocked(cur)
		if !ok {
			return ""
		}
		parts = append(parts, it.Name)
		cur = it.ParentIno
	}
	for i, j := 0, len(parts)-1; i < j; i, j = i+1, j-1 {
		parts[i], parts[j] = parts[j], parts[i]
	}
	return strings.Join(parts, "/")
}

func (s *LocalStore) cloneWithRelLocked(it *Item) Item {
	cp := it.Clone()
	if _, live := s.getItemLocked(it.Ino); live {
		cp.RelPath = s.relPathLocked(it.Ino)
	} else {
		cp.RelPath = ""
	}
	return cp
}

func (s *LocalStore) entryLocked(it *Item) replica.Entry {
	return s.cloneWithRelLocked(it).Entry()
}

func (s *LocalStore) lookupByPathLocked(relPath string) (*Item, bool) {
	rel := normalizeRelPath(relPath)
	if rel == "" {
		return s.getItemLocked(rootIno)
	}
	curIno := uint64(rootIno)
	for _, seg := range strings.Split(rel, "/") {
		nextIno, ok := s.lookupChildInoLocked(curIno, replica.NameKey(seg, s.foldCase))
		if !ok {
			return nil, false
		}
		curIno = nextIno
	}
	return s.getItemLocked(curIno)
}

func (s *LocalStore) lookupByPathForWriteLocked(relPath string) (*Item, bool) {
	it, ok := s.lookupByPathLocked(relPath)
	if !ok {
		return nil, false
	}
	s.pinItemLocked(it)
	return it, true
}

func (s *LocalStore) isDescendantLocked(ancestorIno, candidateIno uint64) bool {
	cur := candidateIno
	for guard := 0; guard < 1024 && cur != 0; guard++ {
		if cur == ancestorIno {
			return true
		}
		if cur == rootIno {
			return false
		}
		it, ok := s.getItemLocked(cur)
		if !ok {
			return false
		}
		cur = it.ParentIno
	}
	return false
}

// GetByPath returns a copy of the live item at relPath.
func (s *LocalStore) GetByPath(relPath string) (Item, bool) {
	s.mu.RLock()
	it, ok := s.lookupByPathLocked(relPath)
	if !ok {
		s.mu.RUnlock()
		return Item{}, false
	}
	cp := s.cloneWithRelLocked(it)
	s.mu.RUnlock()
	return cp, true
}

// GetByIno returns a copy of the item with inode ino, including open-unlinked inodes.
func (s *LocalStore) GetByIno(ino uint64) (Item, bool) {
	s.mu.RLock()
	it, ok := s.getItemLocked(ino)
	if ok {
		cp := s.cloneWithRelLocked(it)
		s.mu.RUnlock()
		return cp, true
	}
	if u, ok := s.unlinked[ino]; ok {
		cp := u.Clone()
		cp.RelPath = ""
		s.mu.RUnlock()
		return cp, true
	}
	s.mu.RUnlock()
	return Item{}, false
}

// LookupChild looks up child name inside parentIno.
func (s *LocalStore) LookupChild(parentIno uint64, name string) (Item, bool) {
	s.mu.RLock()
	parent, ok := s.getItemLocked(parentIno)
	if !ok || !parent.IsDir {
		s.mu.RUnlock()
		return Item{}, false
	}
	childIno, ok := s.lookupChildInoLocked(parentIno, replica.NameKey(name, s.foldCase))
	if !ok {
		s.mu.RUnlock()
		return Item{}, false
	}
	child, ok := s.getItemLocked(childIno)
	if !ok {
		s.mu.RUnlock()
		return Item{}, false
	}
	cp := s.cloneWithRelLocked(child)
	s.mu.RUnlock()
	return cp, true
}

// ListChildren returns all direct children of dirIno sorted by name.
func (s *LocalStore) ListChildren(dirIno uint64) ([]Item, bool) {
	s.mu.RLock()
	dir, ok := s.getItemLocked(dirIno)
	if !ok || !dir.IsDir {
		s.mu.RUnlock()
		return nil, false
	}
	childInos := s.listChildInosLocked(dirIno)
	out := make([]Item, 0, len(childInos))
	for _, cIno := range childInos {
		if c, ok := s.getItemLocked(cIno); ok {
			out = append(out, s.cloneWithRelLocked(c))
		}
	}
	s.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, true
}

// ForEachEntry streams replica.Entry snapshots for all live non-root items directly from bbolt
// (overlaid with pinned in-memory items) without holding all files in RAM.
func (s *LocalStore) ForEachEntry(fn func(replica.Entry) error) error {
	s.mu.RLock()
	db := s.db
	if db == nil {
		s.mu.RUnlock()
		return errors.New("fuseplat: local store is closed")
	}
	pinnedSnap := make(map[uint64]Item, len(s.pinned))
	for ino, it := range s.pinned {
		pinnedSnap[ino] = it.Clone()
	}
	deletedSnap := make(map[uint64]struct{}, len(s.deletedInos))
	for ino := range s.deletedInos {
		deletedSnap[ino] = struct{}{}
	}
	s.mu.RUnlock()

	type dirRef struct {
		parentIno uint64
		name      string
	}
	dirs := make(map[uint64]dirRef)
	for ino, it := range pinnedSnap {
		if it.IsDir && ino != rootIno {
			dirs[ino] = dirRef{parentIno: it.ParentIno, name: it.Name}
		}
	}

	// Pass 1: collect directory parent/name links only (O(dirs) memory).
	type dirOnlyDisk struct {
		Ino       uint64 `json:"ino"`
		ParentIno uint64 `json:"parent_ino,omitempty"`
		Name      string `json:"name,omitempty"`
		IsDir     bool   `json:"is_dir,omitempty"`
	}
	if err := db.View(func(tx *bolt.Tx) error {
		ib := tx.Bucket(bucketLocalItems)
		if ib == nil {
			return nil
		}
		return ib.ForEach(func(_, v []byte) error {
			var d dirOnlyDisk
			if err := json.Unmarshal(v, &d); err != nil {
				return err
			}
			if !d.IsDir || d.Ino == rootIno {
				return nil
			}
			if _, del := deletedSnap[d.Ino]; del {
				return nil
			}
			if _, ok := pinnedSnap[d.Ino]; !ok {
				dirs[d.Ino] = dirRef{parentIno: d.ParentIno, name: d.Name}
			}
			return nil
		})
	}); err != nil {
		return err
	}

	dirRelCache := make(map[uint64]string, len(dirs))
	var resolveDir func(ino uint64, depth int) string
	resolveDir = func(ino uint64, depth int) string {
		if ino == rootIno || ino == 0 || depth > 1024 {
			return ""
		}
		if cached, ok := dirRelCache[ino]; ok {
			return cached
		}
		dr, ok := dirs[ino]
		if !ok {
			return ""
		}
		parentRel := resolveDir(dr.parentIno, depth+1)
		var rel string
		if parentRel == "" {
			rel = dr.name
		} else {
			rel = parentRel + "/" + dr.name
		}
		dirRelCache[ino] = rel
		return rel
	}

	buildRel := func(it *Item) string {
		if it.ParentIno == rootIno {
			return it.Name
		}
		parentRel := resolveDir(it.ParentIno, 0)
		if parentRel == "" {
			return it.Name
		}
		return parentRel + "/" + it.Name
	}

	// Pass 2: stream all items from bbolt, overlaying pinned items.
	emittedPinned := make(map[uint64]struct{}, len(pinnedSnap))
	if err := db.View(func(tx *bolt.Tx) error {
		ib := tx.Bucket(bucketLocalItems)
		rb := tx.Bucket(bucketLocalRanges)
		if ib == nil {
			return nil
		}
		return ib.ForEach(func(k, v []byte) error {
			if len(k) != 8 {
				return nil
			}
			ino := binary.BigEndian.Uint64(k)
			if ino == rootIno {
				return nil
			}
			if _, del := deletedSnap[ino]; del {
				return nil
			}
			var it Item
			if p, ok := pinnedSnap[ino]; ok {
				it = p
				emittedPinned[ino] = struct{}{}
			} else {
				var d itemDisk
				if err := json.Unmarshal(v, &d); err != nil {
					return err
				}
				it = *itemFromDisk(d)
				if !it.IsDir && !it.IsSymlink && rb != nil {
					if rRaw := rb.Get(k); len(rRaw) > 0 {
						if rs, err := unmarshalRanges(rRaw); err == nil {
							it.Ranges = rs
						}
					}
				}
			}
			it.RelPath = buildRel(&it)
			return fn(it.Entry())
		})
	}); err != nil {
		return err
	}

	for ino, it := range pinnedSnap {
		if ino == rootIno {
			continue
		}
		if _, del := deletedSnap[ino]; del {
			continue
		}
		if _, done := emittedPinned[ino]; done {
			continue
		}
		it.RelPath = buildRel(&it)
		if err := fn(it.Entry()); err != nil {
			return err
		}
	}
	return nil
}

// Scan returns replica.Entry snapshots for all live non-root items without triggering hydration.
func (s *LocalStore) Scan() []replica.Entry {
	var out []replica.Entry
	_ = s.ForEachEntry(func(e replica.Entry) error {
		out = append(out, e)
		return nil
	})
	sort.Slice(out, func(i, j int) bool { return out[i].RelPath < out[j].RelPath })
	return out
}

// SetDefaultModes configures the default permission bits for newly projected remote placeholders.
// Zero values retain the built-in defaults (0755, 0644, 0777).
func (s *LocalStore) SetDefaultModes(dirMode, fileMode, linkMode uint32) {
	s.mu.Lock()
	if dirMode &= 0o7777; dirMode != 0 {
		s.dirMode = dirMode
	}
	if fileMode &= 0o7777; fileMode != 0 {
		s.fileMode = fileMode
	}
	if linkMode &= 0o7777; linkMode != 0 {
		s.linkMode = linkMode
	}
	s.mu.Unlock()
}

func (s *LocalStore) defaultModes() (dirMode, fileMode, linkMode uint32) {
	s.mu.RLock()
	dirMode, fileMode, linkMode = s.dirMode, s.fileMode, s.linkMode
	s.mu.RUnlock()
	return dirMode, fileMode, linkMode
}

// TouchAccess updates the LRU access time for ino and schedules throttled persistence.
func (s *LocalStore) TouchAccess(ino uint64) {
	now := time.Now().UnixNano()
	s.mu.Lock()
	if it, ok := s.getItemLocked(ino); ok {
		it.LastAccessNS = now
		if it.persistedAccessNS == 0 || now-it.persistedAccessNS >= int64(accessPersistInterval) {
			it.persistedAccessNS = now
			s.dirtyItems[ino] = struct{}{}
			s.pinItemLocked(it)
		}
	}
	s.mu.Unlock()
}

// OnDiskBytes returns the current total materialized bytes across clean synchronized placeholders.
func (s *LocalStore) OnDiskBytes() int64 {
	s.mu.RLock()
	n := s.onDiskBytes
	s.mu.RUnlock()
	return n
}

// OpenHandle increments open handle counters for ino.
func (s *LocalStore) OpenHandle(ino uint64, writable bool) {
	s.mu.Lock()
	s.openHandles[ino]++
	if writable {
		s.openWriters[ino]++
	}
	if it, ok := s.getItemForWriteLocked(ino); ok {
		now := time.Now().UnixNano()
		it.LastAccessNS = now
		if it.persistedAccessNS == 0 || now-it.persistedAccessNS >= int64(accessPersistInterval) {
			it.persistedAccessNS = now
			s.dirtyItems[ino] = struct{}{}
		}
	}
	s.mu.Unlock()
}

// CloseHandle decrements open handle counters for ino and frees any open-unlinked item & backing file.
func (s *LocalStore) CloseHandle(ino uint64, writable bool) {
	var removePath string
	s.mu.Lock()
	if s.openHandles[ino] > 0 {
		s.openHandles[ino]--
		if s.openHandles[ino] == 0 {
			delete(s.openHandles, ino)
			if u, ok := s.unlinked[ino]; ok {
				delete(s.unlinked, ino)
				removePath = s.scheduleRemoveFileIDLocked(u.FileID)
			}
		}
	}
	if writable && s.openWriters[ino] > 0 {
		s.openWriters[ino]--
		if s.openWriters[ino] == 0 {
			delete(s.openWriters, ino)
		}
	}
	s.unpinIfIdleLocked(ino)
	s.mu.Unlock()

	if removePath != "" {
		_ = os.Remove(removePath)
	}
}

// BeginHydrate increments the active hydration refcount for ino.
func (s *LocalStore) BeginHydrate(ino uint64) {
	s.mu.Lock()
	s.hydrating[ino]++
	_, _ = s.getItemForWriteLocked(ino)
	s.mu.Unlock()
}

// EndHydrate decrements the active hydration refcount for ino.
func (s *LocalStore) EndHydrate(ino uint64) {
	s.mu.Lock()
	if s.hydrating[ino] > 0 {
		s.hydrating[ino]--
		if s.hydrating[ino] == 0 {
			delete(s.hydrating, ino)
		}
	}
	s.unpinIfIdleLocked(ino)
	s.mu.Unlock()
}

// HasOpenWriters reports whether ino currently has any open writable handles.
func (s *LocalStore) HasOpenWriters(ino uint64) bool {
	s.mu.RLock()
	n := s.openWriters[ino]
	s.mu.RUnlock()
	return n > 0
}

// scheduleRemoveFileIDLocked returns the file path to remove immediately, or defers removal
// if fileID is currently sealed by an active CoW upload snapshot.
func (s *LocalStore) scheduleRemoveFileIDLocked(fileID string) string {
	if fileID == "" {
		return ""
	}
	if s.sealedRef[fileID] > 0 {
		s.sealedDeferredRemove[fileID] = struct{}{}
		return ""
	}
	return s.DataPath(fileID)
}

// releaseSealed decrements the sealed snapshot reference count for fileID and deletes
// the file if it was replaced or unlinked while sealed.
func (s *LocalStore) releaseSealed(fileID string) {
	if fileID == "" {
		return
	}
	var removePath string
	s.mu.Lock()
	if s.sealedRef[fileID] > 0 {
		s.sealedRef[fileID]--
		if s.sealedRef[fileID] == 0 {
			delete(s.sealedRef, fileID)
			if _, deferred := s.sealedDeferredRemove[fileID]; deferred {
				delete(s.sealedDeferredRemove, fileID)
				removePath = s.DataPath(fileID)
			}
			for ino, it := range s.pinned {
				if it.FileID == fileID {
					s.unpinIfIdleLocked(ino)
				}
			}
		}
	}
	s.mu.Unlock()
	if removePath != "" {
		_ = os.Remove(removePath)
	}
}

// AcquireSnapshot pins the current backing file of relPath as an immutable CoW snapshot
// for zero-copy upload. Concurrent writes will fork via FICLONE/copy to a new FileID.
func (s *LocalStore) AcquireSnapshot(relPath string, expected replica.Entry, allowOpenWriters bool) (replica.Snapshot, error) {
	cur, ok := s.GetByPath(relPath)
	if !ok {
		return replica.Snapshot{}, os.ErrNotExist
	}
	if cur.IsDir || cur.IsSymlink {
		return replica.Snapshot{}, errIsDir
	}

	lk := s.FileLock(cur.Ino)
	lk.RLock()

	s.mu.Lock()
	it, ok := s.getItemForWriteLocked(cur.Ino)
	if !ok {
		s.mu.Unlock()
		lk.RUnlock()
		return replica.Snapshot{}, os.ErrNotExist
	}
	if (expected.FileID != "" && it.FileID != expected.FileID) || (expected.USN != 0 && it.USN != expected.USN) {
		s.mu.Unlock()
		lk.RUnlock()
		return replica.Snapshot{}, replica.ErrStale
	}
	if !allowOpenWriters && s.openWriters[it.Ino] > 0 {
		s.mu.Unlock()
		lk.RUnlock()
		return replica.Snapshot{}, replica.ErrBusy
	}
	if it.IsPlaceholder && !rangesIsFull(it.Ranges, it.Size) {
		s.mu.Unlock()
		lk.RUnlock()
		return replica.Snapshot{}, replica.ErrPartialContent
	}
	fileID := it.FileID
	size := it.Size
	s.sealedRef[fileID]++
	ent := s.entryLocked(it)
	s.mu.Unlock()
	lk.RUnlock()

	snapPath := s.DataPath(fileID)
	if size == 0 {
		if _, err := os.Stat(snapPath); errors.Is(err, os.ErrNotExist) {
			f, cerr := os.OpenFile(snapPath, os.O_CREATE|os.O_RDWR, 0o600)
			if cerr != nil {
				s.releaseSealed(fileID)
				return replica.Snapshot{}, cerr
			}
			_ = f.Close()
		}
	}

	var once sync.Once
	return replica.Snapshot{
		Path:  snapPath,
		Entry: ent,
		Release: func() {
			once.Do(func() { s.releaseSealed(fileID) })
		},
	}, nil
}

// PrepareWriteBackingLocked ensures ino's backing file is writable. If the current backing file
// is sealed for an in-flight CoW upload snapshot, it allocates a new FileID and forks via FICLONE/copy.
// Caller must hold FileLock(ino).Lock().
func (s *LocalStore) PrepareWriteBackingLocked(ino uint64, truncateZero bool) (string, bool, error) {
	s.mu.RLock()
	it, live := s.getItemLocked(ino)
	if !live {
		it = s.unlinked[ino]
	}
	if it == nil {
		s.mu.RUnlock()
		return "", false, os.ErrNotExist
	}
	oldFileID := it.FileID
	sealed := s.sealedRef[oldFileID] > 0
	s.mu.RUnlock()

	if !sealed {
		return oldFileID, false, nil
	}

	s.commitMu.Lock()
	defer s.commitMu.Unlock()

	s.mu.Lock()
	it, live = s.getItemForWriteLocked(ino)
	if !live {
		it = s.unlinked[ino]
	}
	if it == nil {
		s.mu.Unlock()
		return "", false, os.ErrNotExist
	}
	if s.sealedRef[it.FileID] == 0 {
		fid := it.FileID
		s.unpinIfIdleLocked(ino)
		s.mu.Unlock()
		return fid, false, nil
	}
	oldFileID = it.FileID
	newFileID := formatGenFileID(ino, s.nextGenLocked())
	s.mu.Unlock()

	newPath := s.DataPath(newFileID)
	if !truncateZero {
		if err := cloneOrCopyFile(s.DataPath(oldFileID), newPath); err != nil {
			return "", false, err
		}
	}

	batch := newTxBatch()
	s.mu.Lock()
	it, live = s.getItemForWriteLocked(ino)
	if !live {
		it = s.unlinked[ino]
	}
	if it == nil {
		s.mu.Unlock()
		_ = os.Remove(newPath)
		return "", false, os.ErrNotExist
	}
	oldSnapshot := it.Clone()
	it.FileID = newFileID
	it.USN = s.nextUSNLocked()
	removeOld := s.scheduleRemoveFileIDLocked(oldFileID)
	if live {
		metaCopy := s.meta
		batch.meta = &metaCopy
		raw, err := json.Marshal(it.toDisk())
		if err != nil {
			*it = oldSnapshot
			s.unpinIfIdleLocked(ino)
			s.mu.Unlock()
			_ = os.Remove(newPath)
			return "", false, err
		}
		batch.putItems[ino] = raw
		s.stageBatchLocked(batch)
	}
	s.mu.Unlock()

	if live {
		if err := s.applyTxLocked(batch); err != nil {
			s.mu.Lock()
			if cur, ok := s.getItemLocked(ino); ok {
				*cur = oldSnapshot
				s.unpinIfIdleLocked(ino)
			}
			s.mu.Unlock()
			_ = os.Remove(newPath)
			return "", false, err
		}
	}
	if removeOld != "" {
		_ = os.Remove(removeOld)
	}
	return newFileID, true, nil
}

// CurrentUSN returns the highest USN assigned so far.
func (s *LocalStore) CurrentUSN() int64 {
	s.mu.RLock()
	u := s.meta.NextUSN - 1
	s.mu.RUnlock()
	return u
}

// ChangesSince returns recorded local mutations with USN > sinceUSN.
// If the USN log rolled past sinceUSN or exceeds limit, overflow is true.
func (s *LocalStore) ChangesSince(sinceUSN int64, limit int) (changes []replica.Change, nextUSN int64, overflow bool, err error) {
	if err := s.FlushMeta(); err != nil {
		return nil, 0, false, err
	}
	s.mu.RLock()
	db := s.db
	oldest := s.meta.OldestLoggedUSN
	nextUSN = s.meta.NextUSN - 1
	s.mu.RUnlock()
	if db == nil {
		return nil, 0, false, errors.New("fuseplat: local store is closed")
	}
	if sinceUSN > 0 && oldest > 0 && sinceUSN < oldest {
		return nil, nextUSN, true, nil
	}
	err = db.View(func(tx *bolt.Tx) error {
		ub := tx.Bucket(bucketLocalUSNLog)
		if ub == nil {
			return nil
		}
		c := ub.Cursor()
		startKey := encodeInt64(sinceUSN + 1)
		for k, v := c.Seek(startKey); k != nil; k, v = c.Next() {
			if limit > 0 && len(changes) >= limit {
				overflow = true
				return nil
			}
			var ch replica.Change
			if err := json.Unmarshal(v, &ch); err != nil {
				return err
			}
			changes = append(changes, ch)
		}
		return nil
	})
	return changes, nextUSN, overflow, err
}

// CreatePlaceholder creates one synchronized placeholder file, directory, or symlink.
func (s *LocalStore) CreatePlaceholder(spec replica.PlaceholderSpec) (replica.Entry, error) {
	entries, errs := s.CreatePlaceholders([]replica.PlaceholderSpec{spec})
	return entries[0], errs[0]
}

// CreatePlaceholders creates multiple synchronized cloud placeholders in a single bbolt transaction.
func (s *LocalStore) CreatePlaceholders(specs []replica.PlaceholderSpec) ([]replica.Entry, []error) {
	entries := make([]replica.Entry, len(specs))
	errs := make([]error, len(specs))
	if len(specs) == 0 {
		return entries, errs
	}

	s.commitMu.Lock()
	defer s.commitMu.Unlock()

	batch := newTxBatch()
	var created []*Item
	var createdIdx []int
	var invEvents []InvalidateEvent
	nowNS := time.Now().UTC().UnixNano()

	s.mu.Lock()
	for i, sp := range specs {
		rel := normalizeRelPath(sp.RelPath)
		if rel == "" {
			errs[i] = errors.New("fuseplat: cannot create root placeholder")
			continue
		}
		if _, exists := s.lookupByPathLocked(rel); exists {
			errs[i] = os.ErrExist
			continue
		}
		parentRel, base := splitParentBase(rel)
		parentItem, ok := s.lookupByPathLocked(parentRel)
		if !ok || !parentItem.IsDir {
			errs[i] = os.ErrNotExist
			continue
		}
		ino := s.nextInoLocked()
		usn := s.nextUSNLocked()
		mode := s.fileMode
		sz := sp.Size
		if sp.IsDir {
			mode = s.dirMode
			sz = 0
		} else if sp.IsSymlink {
			mode = s.linkMode
			sz = int64(len(sp.LinkTarget))
		}
		modNS := nowNS
		if !sp.ModTime.IsZero() {
			modNS = sp.ModTime.UTC().UnixNano()
		}
		pin := replica.PinUnspecified
		if parentItem.Pin == replica.PinPinned {
			pin = replica.PinPinned
		}
		it := &Item{
			Ino:           ino,
			ParentIno:     parentItem.Ino,
			Name:          base,
			FileID:        formatFileID(ino),
			IsDir:         sp.IsDir,
			IsSymlink:     sp.IsSymlink,
			LinkTarget:    sp.LinkTarget,
			Mode:          mode,
			Size:          sz,
			ModTimeNS:     modNS,
			USN:           usn,
			IsPlaceholder: true,
			InSync:        true,
			Identity:      sp.Identity,
			Pin:           pin,
			LastAccessNS:  nowNS,
		}
		raw, err := json.Marshal(it.toDisk())
		if err != nil {
			errs[i] = err
			continue
		}
		s.pinItemLocked(it)
		s.linkChildLocked(parentItem.Ino, base, ino)
		batch.putItems[ino] = raw
		dk := direntKey(parentItem.Ino, replica.NameKey(base, s.foldCase))
		batch.putDirents[string(dk)] = encodeUint64(ino)
		created = append(created, it)
		createdIdx = append(createdIdx, i)
		entries[i] = s.entryLocked(it)
		invEvents = append(invEvents, InvalidateEvent{
			Kind:      InvalidateEntry,
			ParentIno: parentItem.Ino,
			ChildIno:  ino,
			Name:      base,
		})
	}
	if len(created) > 0 {
		metaCopy := s.meta
		batch.meta = &metaCopy
		s.stageBatchLocked(batch)
	}
	s.mu.Unlock()

	if len(created) > 0 {
		if err := s.applyTxLocked(batch); err != nil {
			s.mu.Lock()
			for j, idx := range createdIdx {
				it := created[j]
				delete(s.pinned, it.Ino)
				s.itemCache.Remove(it.Ino)
				entries[idx] = replica.Entry{}
				errs[idx] = err
			}
			s.mu.Unlock()
			invEvents = nil
		}
	}

	for _, ev := range invEvents {
		s.emitInvalidate(ev)
	}
	return entries, errs
}

// UpdatePlaceholder refreshes a clean placeholder's remote metadata and discards stale local bytes.
func (s *LocalStore) UpdatePlaceholder(relPath string, expected replica.Entry, size int64, modTime time.Time, identity string) (replica.Entry, error) {
	cur, ok := s.GetByPath(relPath)
	if !ok {
		return replica.Entry{}, os.ErrNotExist
	}
	lk := s.FileLock(cur.Ino)
	lk.Lock()
	defer lk.Unlock()

	s.commitMu.Lock()
	defer s.commitMu.Unlock()

	var removePath string
	var inv InvalidateEvent
	batch := newTxBatch()

	s.mu.Lock()
	it, ok := s.lookupByPathForWriteLocked(relPath)
	if !ok {
		s.mu.Unlock()
		return replica.Entry{}, os.ErrNotExist
	}
	if it.Ino != cur.Ino || (expected.FileID != "" && it.FileID != expected.FileID) || (expected.USN != 0 && it.USN != expected.USN) {
		s.unpinIfIdleLocked(it.Ino)
		s.mu.Unlock()
		return replica.Entry{}, replica.ErrStale
	}
	if s.hydrating[it.Ino] > 0 {
		s.unpinIfIdleLocked(it.Ino)
		s.mu.Unlock()
		return replica.Entry{}, replica.ErrBusy
	}
	if !it.IsDir && !it.IsSymlink && (!it.IsPlaceholder || !it.InSync || it.Modified != 0) {
		s.unpinIfIdleLocked(it.Ino)
		s.mu.Unlock()
		return replica.Entry{}, replica.ErrDirty
	}

	old := it.Clone()
	oldOnDisk := old.Ranges.Size()
	it.Size = size
	if !modTime.IsZero() {
		it.ModTimeNS = modTime.UTC().UnixNano()
	}
	it.Identity = identity
	it.IsPlaceholder = true
	it.InSync = true
	it.Modified = 0
	it.Ranges = nil
	it.Stamp = nil
	it.USN = s.nextUSNLocked()

	raw, err := json.Marshal(it.toDisk())
	if err != nil {
		*it = old
		s.unpinIfIdleLocked(it.Ino)
		s.mu.Unlock()
		return replica.Entry{}, err
	}
	metaCopy := s.meta
	batch.meta = &metaCopy
	batch.putItems[it.Ino] = raw
	batch.delRanges = append(batch.delRanges, it.Ino)
	delete(s.dirtyItems, it.Ino)
	delete(s.dirtyRanges, it.Ino)
	if isCleanPlaceholder(&old) {
		s.onDiskBytes = max(int64(0), s.onDiskBytes-oldOnDisk)
	}
	if !it.IsDir && !it.IsSymlink {
		it.BackingGen++
		removePath = s.scheduleRemoveFileIDLocked(it.FileID)
	}
	ent := s.entryLocked(it)
	inv = InvalidateEvent{Kind: InvalidateContent, ChildIno: it.Ino}
	s.stageBatchLocked(batch)
	s.mu.Unlock()

	if err := s.applyTxLocked(batch); err != nil {
		s.mu.Lock()
		if curIt, ok := s.getItemLocked(cur.Ino); ok {
			*curIt = old
			if isCleanPlaceholder(&old) {
				s.onDiskBytes += oldOnDisk
			}
			s.unpinIfIdleLocked(cur.Ino)
		}
		s.mu.Unlock()
		return replica.Entry{}, err
	}
	if removePath != "" {
		_ = os.Remove(removePath)
	}
	s.emitInvalidate(inv)
	return ent, nil
}

// UpdateSymlinkPlaceholder refreshes a clean symlink placeholder's target and metadata.
func (s *LocalStore) UpdateSymlinkPlaceholder(relPath string, expected replica.Entry, target string, modTime time.Time, identity string) (replica.Entry, error) {
	s.commitMu.Lock()
	defer s.commitMu.Unlock()

	batch := newTxBatch()
	var inv InvalidateEvent

	s.mu.Lock()
	it, ok := s.lookupByPathForWriteLocked(relPath)
	if !ok {
		s.mu.Unlock()
		return replica.Entry{}, os.ErrNotExist
	}
	if (expected.FileID != "" && it.FileID != expected.FileID) || (expected.USN != 0 && it.USN != expected.USN) {
		s.unpinIfIdleLocked(it.Ino)
		s.mu.Unlock()
		return replica.Entry{}, replica.ErrStale
	}
	if !it.IsSymlink {
		s.unpinIfIdleLocked(it.Ino)
		s.mu.Unlock()
		return replica.Entry{}, errInvalid
	}
	if !it.IsPlaceholder || !it.InSync || it.Modified != 0 {
		s.unpinIfIdleLocked(it.Ino)
		s.mu.Unlock()
		return replica.Entry{}, replica.ErrDirty
	}
	old := it.Clone()
	it.LinkTarget = target
	it.Size = int64(len(target))
	if !modTime.IsZero() {
		it.ModTimeNS = modTime.UTC().UnixNano()
	}
	it.Identity = identity
	it.IsPlaceholder = true
	it.InSync = true
	it.Modified = 0
	it.Stamp = nil
	it.USN = s.nextUSNLocked()

	raw, err := json.Marshal(it.toDisk())
	if err != nil {
		*it = old
		s.unpinIfIdleLocked(it.Ino)
		s.mu.Unlock()
		return replica.Entry{}, err
	}
	metaCopy := s.meta
	batch.meta = &metaCopy
	batch.putItems[it.Ino] = raw
	ent := s.entryLocked(it)
	inv = InvalidateEvent{Kind: InvalidateContent, ChildIno: it.Ino}
	s.stageBatchLocked(batch)
	s.mu.Unlock()

	if err := s.applyTxLocked(batch); err != nil {
		s.mu.Lock()
		if curIt, ok := s.getItemLocked(old.Ino); ok {
			*curIt = old
			s.unpinIfIdleLocked(old.Ino)
		}
		s.mu.Unlock()
		return replica.Entry{}, err
	}
	s.emitInvalidate(inv)
	return ent, nil
}

// SyncMetadataInSync updates a placeholder's metadata and marks it clean without altering materialized bytes.
func (s *LocalStore) SyncMetadataInSync(relPath string, expected replica.Entry, modTime time.Time, identity string) (replica.Entry, error) {
	s.commitMu.Lock()
	defer s.commitMu.Unlock()

	batch := newTxBatch()
	s.mu.Lock()
	it, ok := s.lookupByPathForWriteLocked(relPath)
	if !ok {
		s.mu.Unlock()
		return replica.Entry{}, os.ErrNotExist
	}
	if (expected.FileID != "" && it.FileID != expected.FileID) || (expected.USN != 0 && it.USN != expected.USN) {
		s.unpinIfIdleLocked(it.Ino)
		s.mu.Unlock()
		return replica.Entry{}, replica.ErrStale
	}
	if s.openWriters[it.Ino] > 0 {
		s.unpinIfIdleLocked(it.Ino)
		s.mu.Unlock()
		return replica.Entry{}, replica.ErrBusy
	}
	old := it.Clone()
	wasClean := isCleanPlaceholder(&old)
	if !modTime.IsZero() {
		it.ModTimeNS = modTime.UTC().UnixNano()
	}
	it.Identity = identity
	it.IsPlaceholder = true
	it.InSync = true
	it.Modified = 0
	it.USN = s.nextUSNLocked()
	if !wasClean && isCleanPlaceholder(it) {
		s.onDiskBytes += it.Ranges.Size()
	}
	raw, err := json.Marshal(it.toDisk())
	if err != nil {
		*it = old
		if !wasClean && isCleanPlaceholder(&old) == false {
			s.onDiskBytes = max(int64(0), s.onDiskBytes-old.Ranges.Size())
		}
		s.unpinIfIdleLocked(it.Ino)
		s.mu.Unlock()
		return replica.Entry{}, err
	}
	metaCopy := s.meta
	batch.meta = &metaCopy
	batch.putItems[it.Ino] = raw
	delete(s.dirtyItems, it.Ino)
	ent := s.entryLocked(it)
	s.stageBatchLocked(batch)
	s.mu.Unlock()

	if err := s.applyTxLocked(batch); err != nil {
		s.mu.Lock()
		if curIt, ok := s.getItemLocked(old.Ino); ok {
			if !wasClean && isCleanPlaceholder(curIt) {
				s.onDiskBytes = max(int64(0), s.onDiskBytes-curIt.Ranges.Size())
			}
			*curIt = old
			s.unpinIfIdleLocked(old.Ino)
		}
		s.mu.Unlock()
		return replica.Entry{}, err
	}
	return ent, nil
}

// MarkInSync marks an uploaded item as synchronized if its FileID and USN match expected.
func (s *LocalStore) MarkInSync(relPath string, expected replica.Entry, identity string) (replica.Entry, error) {
	return s.MarkInSyncWithStamp(relPath, expected, identity, nil)
}

// MarkInSyncWithStamp atomically marks an uploaded item synchronized and persists its SyncStamp
// in a single bbolt transaction, eliminating half-committed states on crash.
func (s *LocalStore) MarkInSyncWithStamp(relPath string, expected replica.Entry, identity string, stamp *replica.SyncStamp) (replica.Entry, error) {
	s.commitMu.Lock()
	defer s.commitMu.Unlock()

	batch := newTxBatch()
	s.mu.Lock()
	it, ok := s.lookupByPathForWriteLocked(relPath)
	if !ok {
		s.mu.Unlock()
		return replica.Entry{}, os.ErrNotExist
	}
	if !it.IsDir && !it.IsSymlink {
		if s.openWriters[it.Ino] > 0 && expected.FileID == it.FileID && expected.USN == it.USN {
			// If a snapshot was taken with allowOpenWriters and no further writes occurred (USN unchanged),
			// allow marking clean; otherwise check FileID/USN fence below.
		}
	}
	if (expected.FileID != "" && it.FileID != expected.FileID) || (expected.USN != 0 && it.USN != expected.USN) {
		s.unpinIfIdleLocked(it.Ino)
		s.mu.Unlock()
		return replica.Entry{}, replica.ErrStale
	}
	old := it.Clone()
	wasClean := isCleanPlaceholder(&old)
	it.IsPlaceholder = true
	it.InSync = true
	it.Identity = identity
	it.Modified = 0
	it.USN = s.nextUSNLocked()
	if !it.IsDir && !it.IsSymlink {
		if it.Size == 0 {
			it.Ranges = nil
		} else {
			it.Ranges = ranges.Ranges{{Pos: 0, Size: it.Size}}
		}
	}
	if stamp != nil {
		stCopy := *stamp
		stCopy.FileID = it.FileID
		stCopy.Size = it.Size
		stCopy.ModTimeNS = it.ModTimeNS
		it.Stamp = &stCopy
	}
	if !wasClean && isCleanPlaceholder(it) {
		s.onDiskBytes += it.Ranges.Size()
	}

	raw, err := json.Marshal(it.toDisk())
	if err != nil {
		*it = old
		s.unpinIfIdleLocked(it.Ino)
		s.mu.Unlock()
		return replica.Entry{}, err
	}
	metaCopy := s.meta
	batch.meta = &metaCopy
	batch.putItems[it.Ino] = raw
	if len(it.Ranges) > 0 {
		if rraw, rerr := json.Marshal(it.Ranges); rerr == nil {
			batch.putRanges[it.Ino] = rraw
		}
	} else {
		batch.delRanges = append(batch.delRanges, it.Ino)
	}
	delete(s.dirtyItems, it.Ino)
	delete(s.dirtyRanges, it.Ino)
	ent := s.entryLocked(it)
	s.stageBatchLocked(batch)
	s.mu.Unlock()

	if err := s.applyTxLocked(batch); err != nil {
		s.mu.Lock()
		if curIt, ok := s.getItemLocked(old.Ino); ok {
			if !wasClean && isCleanPlaceholder(curIt) {
				s.onDiskBytes = max(int64(0), s.onDiskBytes-curIt.Ranges.Size())
			}
			*curIt = old
			s.unpinIfIdleLocked(old.Ino)
		}
		s.mu.Unlock()
		return replica.Entry{}, err
	}
	return ent, nil
}

// ReadSyncStamp reads the persisted per-file SyncStamp if present.
func (s *LocalStore) ReadSyncStamp(relPath string) (replica.SyncStamp, bool, error) {
	s.mu.RLock()
	it, ok := s.lookupByPathLocked(relPath)
	if !ok || it.Stamp == nil {
		s.mu.RUnlock()
		return replica.SyncStamp{}, false, nil
	}
	st := *it.Stamp
	s.mu.RUnlock()
	return st, true, nil
}

// WriteSyncStamp persists a per-file SyncStamp without modifying file ModTime or USN.
func (s *LocalStore) WriteSyncStamp(relPath string, stamp replica.SyncStamp) error {
	s.commitMu.Lock()
	defer s.commitMu.Unlock()

	batch := newTxBatch()
	s.mu.Lock()
	it, ok := s.lookupByPathForWriteLocked(relPath)
	if !ok {
		s.mu.Unlock()
		return os.ErrNotExist
	}
	if !it.IsPlaceholder || !it.InSync || it.Modified != 0 ||
		(stamp.FileID != "" && it.FileID != stamp.FileID) ||
		(stamp.ModTimeNS != 0 && (it.ModTimeNS != stamp.ModTimeNS || it.Size != stamp.Size)) {
		s.unpinIfIdleLocked(it.Ino)
		s.mu.Unlock()
		return replica.ErrStale
	}
	old := it.Clone()
	stCopy := stamp
	it.Stamp = &stCopy
	raw, err := json.Marshal(it.toDisk())
	if err != nil {
		*it = old
		s.unpinIfIdleLocked(it.Ino)
		s.mu.Unlock()
		return err
	}
	batch.putItems[it.Ino] = raw
	s.stageBatchLocked(batch)
	s.mu.Unlock()

	if err := s.applyTxLocked(batch); err != nil {
		s.mu.Lock()
		if curIt, ok := s.getItemLocked(old.Ino); ok {
			*curIt = old
			s.unpinIfIdleLocked(old.Ino)
		}
		s.mu.Unlock()
		return err
	}
	return nil
}

// RemoveLocal removes a clean file, symlink, or empty directory after verifying its identity.
// Acquires FileLock(ino) before mutating so active hydrators or readers cannot race with removal.
func (s *LocalStore) RemoveLocal(relPath string, expected replica.Entry) error {
	rel := normalizeRelPath(relPath)
	if rel == "" {
		return errors.New("fuseplat: cannot remove root")
	}
	cur, ok := s.GetByPath(rel)
	if !ok {
		return nil
	}

	lk := s.FileLock(cur.Ino)
	lk.Lock()
	defer lk.Unlock()

	s.commitMu.Lock()
	defer s.commitMu.Unlock()

	var removePath string
	var inv InvalidateEvent
	batch := newTxBatch()

	s.mu.Lock()
	it, ok := s.lookupByPathLocked(rel)
	if !ok {
		s.mu.Unlock()
		return nil
	}
	if it.Ino != cur.Ino {
		s.mu.Unlock()
		return replica.ErrStale
	}
	if !it.IsDir {
		if (expected.FileID != "" && it.FileID != expected.FileID) || (expected.USN != 0 && it.USN != expected.USN) {
			s.mu.Unlock()
			return replica.ErrStale
		}
		if s.openWriters[it.Ino] > 0 || s.hydrating[it.Ino] > 0 {
			s.mu.Unlock()
			return replica.ErrBusy
		}
		if !it.IsPlaceholder || !it.InSync || it.Modified != 0 {
			s.mu.Unlock()
			return replica.ErrDirty
		}
	} else if s.hasChildrenLocked(it.Ino) {
		s.mu.Unlock()
		return errNotEmpty
	}

	parentIno := it.ParentIno
	base := it.Name
	oldOnDisk := it.Ranges.Size()
	wasClean := isCleanPlaceholder(it)

	s.unlinkChildLocked(parentIno, base, it.Ino)
	s.deleteItemLocked(it.Ino)
	delete(s.dirtyItems, it.Ino)
	delete(s.dirtyRanges, it.Ino)
	if wasClean {
		s.onDiskBytes = max(int64(0), s.onDiskBytes-oldOnDisk)
	}
	if !it.IsDir && !it.IsSymlink {
		if s.openHandles[it.Ino] > 0 {
			s.unlinked[it.Ino] = it
		} else {
			removePath = s.scheduleRemoveFileIDLocked(it.FileID)
		}
	}

	batch.delItems = append(batch.delItems, it.Ino)
	batch.delRanges = append(batch.delRanges, it.Ino)
	batch.delDirents = append(batch.delDirents, direntKey(parentIno, replica.NameKey(base, s.foldCase)))
	inv = InvalidateEvent{
		Kind:      InvalidateDelete,
		ParentIno: parentIno,
		ChildIno:  it.Ino,
		Name:      base,
	}
	s.stageBatchLocked(batch)
	s.mu.Unlock()

	if err := s.applyTxLocked(batch); err != nil {
		s.mu.Lock()
		delete(s.unlinked, it.Ino)
		s.pinItemLocked(it)
		s.unpinIfIdleLocked(it.Ino)
		if wasClean {
			s.onDiskBytes += oldOnDisk
		}
		s.mu.Unlock()
		return err
	}

	if removePath != "" {
		_ = os.Remove(removePath)
	}
	s.emitInvalidate(inv)
	return nil
}

// RenameLocal moves oldRel to newRel in O(1) time (even for directories with large subtrees).
func (s *LocalStore) RenameLocal(oldRel, newRel string, expected replica.Entry) error {
	oldNorm := normalizeRelPath(oldRel)
	newNorm := normalizeRelPath(newRel)
	if oldNorm == "" || newNorm == "" {
		return errors.New("fuseplat: cannot rename root")
	}
	if oldNorm == newNorm {
		return nil
	}

	s.commitMu.Lock()
	defer s.commitMu.Unlock()

	var invEvents []InvalidateEvent
	batch := newTxBatch()

	s.mu.Lock()
	it, ok := s.lookupByPathForWriteLocked(oldNorm)
	if !ok {
		s.mu.Unlock()
		return os.ErrNotExist
	}
	if (expected.FileID != "" && it.FileID != expected.FileID) || (expected.USN != 0 && it.USN != expected.USN) {
		s.unpinIfIdleLocked(it.Ino)
		s.mu.Unlock()
		return replica.ErrStale
	}
	if _, exists := s.lookupByPathLocked(newNorm); exists {
		s.unpinIfIdleLocked(it.Ino)
		s.mu.Unlock()
		return os.ErrExist
	}
	dstParentRel, dstBase := splitParentBase(newNorm)
	dstParent, ok := s.lookupByPathLocked(dstParentRel)
	if !ok || !dstParent.IsDir {
		s.unpinIfIdleLocked(it.Ino)
		s.mu.Unlock()
		return os.ErrNotExist
	}
	if it.IsDir && s.isDescendantLocked(it.Ino, dstParent.Ino) {
		s.unpinIfIdleLocked(it.Ino)
		s.mu.Unlock()
		return errInvalid
	}

	oldParentIno := it.ParentIno
	oldBase := it.Name
	oldSnap := it.Clone()

	s.unlinkChildLocked(oldParentIno, oldBase, it.Ino)
	it.ParentIno = dstParent.Ino
	it.Name = dstBase
	it.USN = s.nextUSNLocked()
	s.linkChildLocked(dstParent.Ino, dstBase, it.Ino)

	raw, err := json.Marshal(it.toDisk())
	if err != nil {
		clear(s.pendingDirents)
		*it = oldSnap
		s.unpinIfIdleLocked(it.Ino)
		s.mu.Unlock()
		return err
	}
	metaCopy := s.meta
	batch.meta = &metaCopy
	batch.putItems[it.Ino] = raw
	batch.delDirents = append(batch.delDirents, direntKey(oldParentIno, replica.NameKey(oldBase, s.foldCase)))
	batch.putDirents[string(direntKey(dstParent.Ino, replica.NameKey(dstBase, s.foldCase)))] = encodeUint64(it.Ino)

	invEvents = append(invEvents,
		InvalidateEvent{Kind: InvalidateEntry, ParentIno: oldParentIno, ChildIno: it.Ino, Name: oldBase},
		InvalidateEvent{Kind: InvalidateEntry, ParentIno: dstParent.Ino, ChildIno: it.Ino, Name: dstBase},
	)
	s.stageBatchLocked(batch)
	s.mu.Unlock()

	if err := s.applyTxLocked(batch); err != nil {
		s.mu.Lock()
		*it = oldSnap
		s.unpinIfIdleLocked(it.Ino)
		s.mu.Unlock()
		return err
	}
	for _, ev := range invEvents {
		s.emitInvalidate(ev)
	}
	return nil
}

// Dehydrate releases the on-disk backing file for a clean synchronized placeholder.
func (s *LocalStore) Dehydrate(relPath string) error {
	cur, ok := s.GetByPath(relPath)
	if !ok {
		return os.ErrNotExist
	}
	if cur.IsDir || cur.IsSymlink {
		return nil
	}
	return s.DehydrateByIno(cur.Ino)
}

// DehydrateByIno releases the on-disk backing file for inode ino if it is clean, idle, and unbusy.
func (s *LocalStore) DehydrateByIno(ino uint64) error {
	lk := s.FileLock(ino)
	lk.Lock()
	defer lk.Unlock()

	s.commitMu.Lock()
	defer s.commitMu.Unlock()

	var removePath string
	var inv InvalidateEvent
	batch := newTxBatch()

	s.mu.Lock()
	it, ok := s.getItemForWriteLocked(ino)
	if !ok {
		s.mu.Unlock()
		return os.ErrNotExist
	}
	if it.IsDir || it.IsSymlink {
		s.unpinIfIdleLocked(ino)
		s.mu.Unlock()
		return nil
	}
	if !it.IsPlaceholder || !it.InSync || it.Modified != 0 {
		s.unpinIfIdleLocked(ino)
		s.mu.Unlock()
		return replica.ErrDirty
	}
	if s.openHandles[it.Ino] > 0 || s.openWriters[it.Ino] > 0 || s.hydrating[it.Ino] > 0 {
		s.unpinIfIdleLocked(ino)
		s.mu.Unlock()
		return replica.ErrBusy
	}

	old := it.Clone()
	oldOnDisk := old.Ranges.Size()
	it.Ranges = nil
	if it.Pin == replica.PinUnpinned {
		it.Pin = replica.PinUnspecified
	}
	raw, err := json.Marshal(it.toDisk())
	if err != nil {
		*it = old
		s.unpinIfIdleLocked(ino)
		s.mu.Unlock()
		return err
	}
	batch.putItems[it.Ino] = raw
	batch.delRanges = append(batch.delRanges, it.Ino)
	delete(s.dirtyItems, it.Ino)
	delete(s.dirtyRanges, it.Ino)
	s.onDiskBytes = max(int64(0), s.onDiskBytes-oldOnDisk)
	it.BackingGen++
	removePath = s.scheduleRemoveFileIDLocked(it.FileID)
	inv = InvalidateEvent{Kind: InvalidateContent, ChildIno: it.Ino}
	s.stageBatchLocked(batch)
	s.mu.Unlock()

	if err := s.applyTxLocked(batch); err != nil {
		s.mu.Lock()
		if curIt, ok := s.getItemLocked(ino); ok {
			*curIt = old
			s.onDiskBytes += oldOnDisk
			s.unpinIfIdleLocked(ino)
		}
		s.mu.Unlock()
		return err
	}
	if removePath != "" {
		_ = os.Remove(removePath)
	}
	s.emitInvalidate(inv)
	return nil
}

// EvictLRU dehydrates the least-recently-used clean, unpinned, idle files until onDiskBytes
// fits within maxBytes and free filesystem space exceeds minFreeBytes (or at least one file when forceOne is true).
func (s *LocalStore) EvictLRU(maxBytes, minFreeBytes int64, forceOne bool) (freedFiles int, freedBytes int64) {
	return s.Evict(maxBytes, minFreeBytes, 0, forceOne)
}

// Evict dehydrates clean, unpinned, idle files that have exceeded maxAge since last access,
// and then continues LRU eviction until onDiskBytes fits within maxBytes and free filesystem
// space exceeds minFreeBytes (or at least one file when forceOne is true).
func (s *LocalStore) Evict(maxBytes, minFreeBytes int64, maxAge time.Duration, forceOne bool) (freedFiles int, freedBytes int64) {
	type candidate struct {
		ino          uint64
		onDisk       int64
		lastAccessNS int64
	}

	needEvict := func() bool {
		if forceOne && freedFiles == 0 {
			return true
		}
		if maxBytes > 0 && s.OnDiskBytes() > maxBytes {
			return true
		}
		if minFreeBytes > 0 {
			if du, err := diskusage.New(s.dataDir); err == nil && du.Available < uint64(minFreeBytes) {
				return true
			}
		}
		return false
	}

	if maxAge <= 0 && !needEvict() {
		return 0, 0
	}

	var ageCutoffNS int64
	if maxAge > 0 {
		ageCutoffNS = time.Now().Add(-maxAge).UnixNano()
	}

	s.mu.RLock()
	var cands []candidate
	seen := make(map[uint64]struct{})
	for _, it := range s.pinned {
		seen[it.Ino] = struct{}{}
		if !isCleanPlaceholder(it) || it.Pin == replica.PinPinned {
			continue
		}
		od := it.Ranges.Size()
		if od <= 0 {
			continue
		}
		if s.openHandles[it.Ino] > 0 || s.hydrating[it.Ino] > 0 {
			continue
		}
		cands = append(cands, candidate{
			ino:          it.Ino,
			onDisk:       od,
			lastAccessNS: it.LastAccessNS,
		})
	}
	if s.db != nil {
		_ = s.db.View(func(tx *bolt.Tx) error {
			rb := tx.Bucket(bucketLocalRanges)
			ib := tx.Bucket(bucketLocalItems)
			if rb == nil || ib == nil {
				return nil
			}
			return rb.ForEach(func(k, rRaw []byte) error {
				if len(k) != 8 {
					return nil
				}
				ino := binary.BigEndian.Uint64(k)
				if _, ok := seen[ino]; ok {
					return nil
				}
				if _, del := s.deletedInos[ino]; del {
					return nil
				}
				if s.openHandles[ino] > 0 || s.hydrating[ino] > 0 {
					return nil
				}
				var it *Item
				if cached, ok := s.itemCache.Peek(ino); ok {
					it = cached
				} else {
					raw := ib.Get(k)
					if len(raw) == 0 {
						return nil
					}
					var d itemDisk
					if err := json.Unmarshal(raw, &d); err != nil {
						return nil
					}
					it = itemFromDisk(d)
					if rs, err := unmarshalRanges(rRaw); err == nil {
						it.Ranges = rs
					}
				}
				if !isCleanPlaceholder(it) || it.Pin == replica.PinPinned {
					return nil
				}
				od := it.Ranges.Size()
				if od <= 0 {
					return nil
				}
				cands = append(cands, candidate{
					ino:          it.Ino,
					onDisk:       od,
					lastAccessNS: it.LastAccessNS,
				})
				return nil
			})
		})
	}
	s.mu.RUnlock()

	sort.Slice(cands, func(i, j int) bool {
		if cands[i].lastAccessNS != cands[j].lastAccessNS {
			return cands[i].lastAccessNS < cands[j].lastAccessNS
		}
		return cands[i].onDisk > cands[j].onDisk
	})

	for _, c := range cands {
		expired := maxAge > 0 && c.lastAccessNS > 0 && c.lastAccessNS <= ageCutoffNS
		if !expired && !needEvict() {
			break
		}
		if err := s.DehydrateByIno(c.ino); err == nil {
			freedFiles++
			freedBytes += c.onDisk
		}
	}
	return freedFiles, freedBytes
}

// ApplyDirPin propagates pin recursively to placeholder entries under relPath
// and resets transient PinUnpinned state on the directory itself.
func (s *LocalStore) ApplyDirPin(relPath string, pin replica.PinState) error {
	rel := normalizeRelPath(relPath)

	s.commitMu.Lock()
	defer s.commitMu.Unlock()

	batch := newTxBatch()
	var modified []*Item
	var backups []Item

	s.mu.Lock()
	dirItem, ok := s.lookupByPathLocked(rel)
	if !ok {
		s.mu.Unlock()
		return os.ErrNotExist
	}
	if !dirItem.IsDir {
		s.mu.Unlock()
		return errNotDir
	}

	var walk func(dIno uint64)
	walk = func(dIno uint64) {
		for _, cIno := range s.listChildInosLocked(dIno) {
			it, ok := s.getItemLocked(cIno)
			if !ok {
				continue
			}
			if it.IsDir {
				if it.Pin != pin {
					s.pinItemLocked(it)
					backups = append(backups, it.Clone())
					it.Pin = pin
					modified = append(modified, it)
				}
				walk(it.Ino)
				continue
			}
			if it.IsSymlink {
				continue
			}
			if pin == replica.PinUnpinned && (!it.IsPlaceholder || !it.InSync || it.Modified != 0) {
				continue
			}
			if it.Pin != pin {
				s.pinItemLocked(it)
				backups = append(backups, it.Clone())
				it.Pin = pin
				modified = append(modified, it)
			}
		}
	}
	walk(dirItem.Ino)

	if pin == replica.PinUnpinned && dirItem.Pin == replica.PinUnpinned {
		s.pinItemLocked(dirItem)
		backups = append(backups, dirItem.Clone())
		dirItem.Pin = replica.PinUnspecified
		modified = append(modified, dirItem)
	}
	for _, it := range modified {
		raw, err := json.Marshal(it.toDisk())
		if err != nil {
			for i, m := range modified {
				*m = backups[i]
				s.unpinIfIdleLocked(m.Ino)
			}
			s.mu.Unlock()
			return err
		}
		batch.putItems[it.Ino] = raw
	}
	if len(modified) > 0 {
		s.stageBatchLocked(batch)
	}
	s.mu.Unlock()

	if len(modified) > 0 {
		if err := s.applyTxLocked(batch); err != nil {
			s.mu.Lock()
			for i, m := range modified {
				*m = backups[i]
				s.unpinIfIdleLocked(m.Ino)
			}
			s.mu.Unlock()
			return err
		}
	}
	return nil
}

// SetPin updates the desired PinState of ino and returns its relative path.
func (s *LocalStore) SetPin(ino uint64, pin replica.PinState) (string, error) {
	s.commitMu.Lock()
	defer s.commitMu.Unlock()

	batch := newTxBatch()
	s.mu.Lock()
	it, ok := s.getItemForWriteLocked(ino)
	if !ok {
		s.mu.Unlock()
		return "", os.ErrNotExist
	}
	old := it.Clone()
	it.Pin = pin
	rel := s.relPathLocked(ino)
	raw, err := json.Marshal(it.toDisk())
	if err != nil {
		*it = old
		s.unpinIfIdleLocked(ino)
		s.mu.Unlock()
		return "", err
	}
	batch.putItems[ino] = raw
	s.stageBatchLocked(batch)
	s.mu.Unlock()

	if err := s.applyTxLocked(batch); err != nil {
		s.mu.Lock()
		if curIt, ok := s.getItemLocked(ino); ok {
			*curIt = old
			s.unpinIfIdleLocked(ino)
		}
		s.mu.Unlock()
		return "", err
	}
	return rel, nil
}

// RecordHydratedRange records in memory (and schedules batched persistence) that [offset, offset+length)
// is materialized on disk. Returns becameFull=true when this call completes all bytes of the file.
func (s *LocalStore) RecordHydratedRange(ino uint64, expectedUSN int64, offset, length int64) (itOut Item, becameFull bool, err error) {
	s.mu.Lock()
	it, ok := s.getItemForWriteLocked(ino)
	if !ok {
		s.mu.Unlock()
		return Item{}, false, os.ErrNotExist
	}
	if it.USN != expectedUSN {
		s.unpinIfIdleLocked(ino)
		s.mu.Unlock()
		return Item{}, false, replica.ErrStale
	}
	wasFull := rangesIsFull(it.Ranges, it.Size)
	oldBytes := it.Ranges.Size()
	if offset >= 0 && length > 0 {
		it.Ranges.Insert(ranges.Range{Pos: offset, Size: length})
	}
	it.Ranges = rangesTruncate(it.Ranges, it.Size)
	newBytes := it.Ranges.Size()
	if isCleanPlaceholder(it) && newBytes > oldBytes {
		s.onDiskBytes += newBytes - oldBytes
	}
	it.LastAccessNS = time.Now().UnixNano()
	s.dirtyRanges[ino] = struct{}{}
	becameFull = !wasFull && rangesIsFull(it.Ranges, it.Size)
	cp := s.cloneWithRelLocked(it)
	s.mu.Unlock()

	return cp, becameFull, nil
}

// CreateLocal creates a new local file or directory under parentIno and returns the created Item.
func (s *LocalStore) CreateLocal(parentIno uint64, name string, isDir bool, mode uint32) (Item, error) {
	return s.createLocalEntry(parentIno, name, isDir, false, "", mode)
}

// CreateSymlinkLocal creates a new local symbolic link under parentIno.
func (s *LocalStore) CreateSymlinkLocal(parentIno uint64, name, target string) (Item, error) {
	_, _, linkMode := s.defaultModes()
	return s.createLocalEntry(parentIno, name, false, true, target, linkMode)
}

func (s *LocalStore) createLocalEntry(parentIno uint64, name string, isDir, isSymlink bool, linkTarget string, mode uint32) (Item, error) {
	if name == "" || name == "." || name == ".." || strings.Contains(name, "/") {
		return Item{}, errInvalid
	}

	s.commitMu.Lock()
	defer s.commitMu.Unlock()

	batch := newTxBatch()
	nowNS := time.Now().UTC().UnixNano()

	s.mu.Lock()
	parent, ok := s.getItemLocked(parentIno)
	if !ok || !parent.IsDir {
		s.mu.Unlock()
		return Item{}, os.ErrNotExist
	}
	nk := replica.NameKey(name, s.foldCase)
	if _, exists := s.lookupChildInoLocked(parentIno, nk); exists {
		s.mu.Unlock()
		return Item{}, os.ErrExist
	}
	if mode == 0 {
		switch {
		case isDir:
			mode = s.dirMode
		case isSymlink:
			mode = s.linkMode
		default:
			mode = s.fileMode
		}
	}
	ino := s.nextInoLocked()
	usn := s.nextUSNLocked()
	sz := int64(0)
	if isSymlink {
		sz = int64(len(linkTarget))
	}
	it := &Item{
		Ino:           ino,
		ParentIno:     parentIno,
		Name:          name,
		FileID:        formatFileID(ino),
		IsDir:         isDir,
		IsSymlink:     isSymlink,
		LinkTarget:    linkTarget,
		Mode:          mode & 0o7777,
		Size:          sz,
		ModTimeNS:     nowNS,
		USN:           usn,
		LastWriteNS:   nowNS,
		IsPlaceholder: false,
		InSync:        false,
		Modified:      1,
		LastAccessNS:  nowNS,
	}
	if isDir {
		it.Modified = 0
	}
	s.pinItemLocked(it)
	s.linkChildLocked(parentIno, name, ino)
	rel := s.relPathLocked(ino)
	raw, err := json.Marshal(it.toDisk())
	if err != nil {
		clear(s.pendingDirents)
		delete(s.pinned, ino)
		s.mu.Unlock()
		return Item{}, err
	}
	metaCopy := s.meta
	batch.meta = &metaCopy
	batch.putItems[ino] = raw
	batch.putDirents[string(direntKey(parentIno, nk))] = encodeUint64(ino)
	batch.putUSN = append(batch.putUSN, replica.Change{USN: usn, RelPath: rel})
	cp := s.cloneWithRelLocked(it)
	s.stageBatchLocked(batch)
	s.mu.Unlock()

	if err := s.applyTxLocked(batch); err != nil {
		s.mu.Lock()
		delete(s.pinned, ino)
		s.itemCache.Remove(ino)
		s.mu.Unlock()
		return Item{}, err
	}
	return cp, nil
}

// UnlinkLocal removes a file, symlink, or empty directory under parentIno (FUSE-initiated).
// If open handles still reference the unlinked file, the item and its backing file remain
// accessible via GetByIno until the last handle closes (full POSIX open-unlinked support).
func (s *LocalStore) UnlinkLocal(parentIno uint64, name string, expectDir bool) (string, error) {
	s.commitMu.Lock()
	defer s.commitMu.Unlock()

	var removePath string
	var rel string
	batch := newTxBatch()

	s.mu.Lock()
	parent, ok := s.getItemLocked(parentIno)
	if !ok || !parent.IsDir {
		s.mu.Unlock()
		return "", os.ErrNotExist
	}
	nk := replica.NameKey(name, s.foldCase)
	childIno, ok := s.lookupChildInoLocked(parentIno, nk)
	if !ok {
		s.mu.Unlock()
		return "", os.ErrNotExist
	}
	child, ok := s.getItemLocked(childIno)
	if !ok {
		s.mu.Unlock()
		return "", os.ErrNotExist
	}
	if expectDir && !child.IsDir {
		s.mu.Unlock()
		return "", errNotDir
	}
	if !expectDir && child.IsDir {
		s.mu.Unlock()
		return "", errIsDir
	}
	if expectDir && s.hasChildrenLocked(child.Ino) {
		s.mu.Unlock()
		return "", errNotEmpty
	}

	rel = s.relPathLocked(child.Ino)
	usn := s.nextUSNLocked()
	oldOnDisk := child.Ranges.Size()
	wasClean := isCleanPlaceholder(child)

	s.unlinkChildLocked(parentIno, child.Name, child.Ino)
	s.deleteItemLocked(child.Ino)
	delete(s.dirtyItems, child.Ino)
	delete(s.dirtyRanges, child.Ino)
	if wasClean {
		s.onDiskBytes = max(int64(0), s.onDiskBytes-oldOnDisk)
	}
	if !child.IsDir && !child.IsSymlink {
		if s.openHandles[child.Ino] > 0 {
			s.unlinked[child.Ino] = child
		} else {
			removePath = s.scheduleRemoveFileIDLocked(child.FileID)
		}
	}

	metaCopy := s.meta
	batch.meta = &metaCopy
	batch.delItems = append(batch.delItems, child.Ino)
	batch.delRanges = append(batch.delRanges, child.Ino)
	batch.delDirents = append(batch.delDirents, direntKey(parentIno, nk))
	batch.putUSN = append(batch.putUSN, replica.Change{USN: usn, RelPath: rel, Deleted: true})
	s.stageBatchLocked(batch)
	s.mu.Unlock()

	if err := s.applyTxLocked(batch); err != nil {
		s.mu.Lock()
		delete(s.unlinked, child.Ino)
		s.pinItemLocked(child)
		s.unpinIfIdleLocked(child.Ino)
		if wasClean {
			s.onDiskBytes += oldOnDisk
		}
		s.mu.Unlock()
		return "", err
	}
	if removePath != "" {
		_ = os.Remove(removePath)
	}
	return rel, nil
}

// RenameFromFUSE renames (oldParentIno, oldName) to (newParentIno, newName) in O(1) time.
// Supports RENAME_NOREPLACE and rejects RENAME_EXCHANGE / RENAME_WHITEOUT with errInvalid.
func (s *LocalStore) RenameFromFUSE(oldParentIno uint64, oldName string, newParentIno uint64, newName string, flags uint32) (oldRel, newRel string, err error) {
	if flags&(renameExchange|renameWhiteout) != 0 {
		return "", "", errInvalid
	}
	if flags & ^(uint32(renameNoReplace)) != 0 {
		return "", "", errInvalid
	}
	if oldName == "" || newName == "" || newName == "." || newName == ".." || strings.Contains(newName, "/") {
		return "", "", errInvalid
	}

	s.commitMu.Lock()
	defer s.commitMu.Unlock()

	var removeReplaced string
	batch := newTxBatch()

	s.mu.Lock()
	oldParent, ok := s.getItemLocked(oldParentIno)
	if !ok || !oldParent.IsDir {
		s.mu.Unlock()
		return "", "", os.ErrNotExist
	}
	newParent, ok := s.getItemLocked(newParentIno)
	if !ok || !newParent.IsDir {
		s.mu.Unlock()
		return "", "", os.ErrNotExist
	}

	oldNK := replica.NameKey(oldName, s.foldCase)
	newNK := replica.NameKey(newName, s.foldCase)
	srcIno, ok := s.lookupChildInoLocked(oldParentIno, oldNK)
	if !ok {
		s.mu.Unlock()
		return "", "", os.ErrNotExist
	}
	src, ok := s.getItemForWriteLocked(srcIno)
	if !ok {
		s.mu.Unlock()
		return "", "", os.ErrNotExist
	}

	oldRel = s.relPathLocked(src.Ino)
	if oldParentIno == newParentIno && oldName == newName {
		s.unpinIfIdleLocked(src.Ino)
		s.mu.Unlock()
		return oldRel, oldRel, nil
	}

	// Case-only rename on a case-insensitive store (e.g. a.txt -> A.txt) refers to the same inode.
	var dst *Item
	sameInodeCaseRename := false
	if dstIno, exists := s.lookupChildInoLocked(newParentIno, newNK); exists {
		if dstIno == src.Ino {
			sameInodeCaseRename = true
		} else {
			if flags&renameNoReplace != 0 {
				s.unpinIfIdleLocked(src.Ino)
				s.mu.Unlock()
				return "", "", os.ErrExist
			}
			dst, _ = s.getItemLocked(dstIno)
		}
	}

	if src.IsDir && s.isDescendantLocked(src.Ino, newParentIno) {
		s.unpinIfIdleLocked(src.Ino)
		s.mu.Unlock()
		return "", "", errInvalid
	}
	if dst != nil {
		if src.IsDir && !dst.IsDir {
			s.unpinIfIdleLocked(src.Ino)
			s.mu.Unlock()
			return "", "", errNotDir
		}
		if !src.IsDir && dst.IsDir {
			s.unpinIfIdleLocked(src.Ino)
			s.mu.Unlock()
			return "", "", errIsDir
		}
		if dst.IsDir && s.hasChildrenLocked(dst.Ino) {
			s.unpinIfIdleLocked(src.Ino)
			s.mu.Unlock()
			return "", "", errNotEmpty
		}
	}

	oldSrcSnap := src.Clone()
	var dstOldOnDisk int64
	var dstWasClean bool
	if dst != nil {
		dstOldOnDisk = dst.Ranges.Size()
		dstWasClean = isCleanPlaceholder(dst)
		s.unlinkChildLocked(newParentIno, dst.Name, dst.Ino)
		s.deleteItemLocked(dst.Ino)
		delete(s.dirtyItems, dst.Ino)
		delete(s.dirtyRanges, dst.Ino)
		if dstWasClean {
			s.onDiskBytes = max(int64(0), s.onDiskBytes-dstOldOnDisk)
		}
		if !dst.IsDir && !dst.IsSymlink {
			if s.openHandles[dst.Ino] > 0 {
				s.unlinked[dst.Ino] = dst
			} else {
				removeReplaced = s.scheduleRemoveFileIDLocked(dst.FileID)
			}
		}
		batch.delItems = append(batch.delItems, dst.Ino)
		batch.delRanges = append(batch.delRanges, dst.Ino)
		batch.delDirents = append(batch.delDirents, direntKey(newParentIno, newNK))
	}

	s.unlinkChildLocked(oldParentIno, oldSrcSnap.Name, src.Ino)
	src.ParentIno = newParentIno
	src.Name = newName
	usn := s.nextUSNLocked()
	src.USN = usn
	s.linkChildLocked(newParentIno, newName, src.Ino)
	newRel = s.relPathLocked(src.Ino)

	raw, err := json.Marshal(src.toDisk())
	if err != nil {
		clear(s.pendingDirents)
		*src = oldSrcSnap
		s.unpinIfIdleLocked(src.Ino)
		if dst != nil {
			delete(s.unlinked, dst.Ino)
			s.pinItemLocked(dst)
			s.unpinIfIdleLocked(dst.Ino)
			if dstWasClean {
				s.onDiskBytes += dstOldOnDisk
			}
		}
		s.mu.Unlock()
		return "", "", err
	}

	metaCopy := s.meta
	batch.meta = &metaCopy
	batch.putItems[src.Ino] = raw
	if !sameInodeCaseRename {
		batch.delDirents = append(batch.delDirents, direntKey(oldParentIno, oldNK))
	}
	batch.putDirents[string(direntKey(newParentIno, newNK))] = encodeUint64(src.Ino)
	batch.putUSN = append(batch.putUSN, replica.Change{USN: usn, OldPath: oldRel, RelPath: newRel})
	s.stageBatchLocked(batch)
	s.mu.Unlock()

	if err := s.applyTxLocked(batch); err != nil {
		s.mu.Lock()
		*src = oldSrcSnap
		s.unpinIfIdleLocked(src.Ino)
		if dst != nil {
			delete(s.unlinked, dst.Ino)
			s.pinItemLocked(dst)
			s.unpinIfIdleLocked(dst.Ino)
			if dstWasClean {
				s.onDiskBytes += dstOldOnDisk
			}
		}
		s.mu.Unlock()
		return "", "", err
	}
	if removeReplaced != "" {
		_ = os.Remove(removeReplaced)
	}
	return oldRel, newRel, nil
}

// MarkWritten updates size, modtime, ranges, and dirty flags after FUSE writes bytes to ino.
// Only the first clean -> dirty transition performs a synchronous bbolt commit so a crash can
// never lose the dirty state; subsequent writes accumulate in memory and flush in batches.
// Caller must hold FileLock(ino).Lock().
func (s *LocalStore) MarkWritten(ino uint64, newSize int64, modTime time.Time) (Item, error) {
	nowNS := time.Now().UTC().UnixNano()

	// Fast path: check if open-unlinked or already dirty (no synchronous fsync required).
	s.mu.Lock()
	if u, ok := s.unlinked[ino]; ok {
		u.Size = newSize
		u.ModTimeNS = modTime.UTC().UnixNano()
		u.LastWriteNS = nowNS
		u.InSync = false
		u.Modified++
		if newSize == 0 {
			u.Ranges = nil
		} else {
			u.Ranges = ranges.Ranges{{Pos: 0, Size: newSize}}
		}
		cp := u.Clone()
		cp.RelPath = ""
		s.mu.Unlock()
		return cp, nil
	}
	it, ok := s.getItemForWriteLocked(ino)
	if !ok {
		s.mu.Unlock()
		return Item{}, os.ErrNotExist
	}
	alreadyDirty := !it.IsPlaceholder || !it.InSync || it.Modified > 0
	if alreadyDirty {
		it.Size = newSize
		it.ModTimeNS = modTime.UTC().UnixNano()
		it.LastWriteNS = nowNS
		it.InSync = false
		it.Modified++
		it.Stamp = nil
		usn := s.nextUSNLocked()
		it.USN = usn
		if newSize == 0 {
			it.Ranges = nil
		} else {
			it.Ranges = ranges.Ranges{{Pos: 0, Size: newSize}}
		}
		s.dirtyItems[ino] = struct{}{}
		s.dirtyRanges[ino] = struct{}{}
		rel := s.relPathLocked(ino)
		s.pendingUSN = append(s.pendingUSN, replica.Change{USN: usn, RelPath: rel})
		cp := s.cloneWithRelLocked(it)
		s.mu.Unlock()
		return cp, nil
	}
	s.unpinIfIdleLocked(ino)
	s.mu.Unlock()

	// Slow path: clean -> dirty transition commits synchronously to bbolt.
	s.commitMu.Lock()
	defer s.commitMu.Unlock()

	batch := newTxBatch()
	s.mu.Lock()
	it, ok = s.getItemForWriteLocked(ino)
	if !ok {
		s.mu.Unlock()
		return Item{}, os.ErrNotExist
	}
	old := it.Clone()
	wasClean := isCleanPlaceholder(&old)
	oldOnDisk := old.Ranges.Size()

	it.Size = newSize
	it.ModTimeNS = modTime.UTC().UnixNano()
	it.LastWriteNS = nowNS
	it.InSync = false
	it.Modified++
	it.Stamp = nil
	usn := s.nextUSNLocked()
	it.USN = usn
	if newSize == 0 {
		it.Ranges = nil
	} else {
		it.Ranges = ranges.Ranges{{Pos: 0, Size: newSize}}
	}
	if wasClean {
		s.onDiskBytes = max(int64(0), s.onDiskBytes-oldOnDisk)
	}
	raw, err := json.Marshal(it.toDisk())
	if err != nil {
		*it = old
		if wasClean {
			s.onDiskBytes += oldOnDisk
		}
		s.unpinIfIdleLocked(ino)
		s.mu.Unlock()
		return Item{}, err
	}
	metaCopy := s.meta
	batch.meta = &metaCopy
	batch.putItems[ino] = raw
	if len(it.Ranges) > 0 {
		if rraw, rerr := json.Marshal(it.Ranges); rerr == nil {
			batch.putRanges[ino] = rraw
		}
	} else {
		batch.delRanges = append(batch.delRanges, ino)
	}
	delete(s.dirtyItems, ino)
	delete(s.dirtyRanges, ino)
	rel := s.relPathLocked(ino)
	batch.putUSN = append(batch.putUSN, replica.Change{USN: usn, RelPath: rel})
	cp := s.cloneWithRelLocked(it)
	s.stageBatchLocked(batch)
	s.mu.Unlock()

	if err := s.applyTxLocked(batch); err != nil {
		s.mu.Lock()
		if curIt, ok := s.getItemLocked(ino); ok {
			*curIt = old
			if wasClean {
				s.onDiskBytes += oldOnDisk
			}
			s.unpinIfIdleLocked(ino)
		}
		s.mu.Unlock()
		return Item{}, err
	}
	return cp, nil
}

// UpdateMetaFromFUSE applies chmod and/or utimens changes to ino (including open-unlinked inodes).
func (s *LocalStore) UpdateMetaFromFUSE(ino uint64, mode *uint32, modTime *time.Time) (Item, bool, error) {
	s.commitMu.Lock()
	defer s.commitMu.Unlock()

	batch := newTxBatch()
	s.mu.Lock()
	if u, ok := s.unlinked[ino]; ok {
		if mode != nil {
			u.Mode = *mode & 0o7777
		}
		if modTime != nil {
			u.ModTimeNS = modTime.UTC().UnixNano()
		}
		cp := u.Clone()
		cp.RelPath = ""
		s.mu.Unlock()
		return cp, false, nil
	}
	it, ok := s.getItemForWriteLocked(ino)
	if !ok {
		s.mu.Unlock()
		return Item{}, false, os.ErrNotExist
	}
	old := it.Clone()
	wasClean := isCleanPlaceholder(&old)
	oldOnDisk := old.Ranges.Size()
	mtimeChanged := false
	if mode != nil {
		it.Mode = *mode & 0o7777
	}
	if modTime != nil {
		ns := modTime.UTC().UnixNano()
		if ns != it.ModTimeNS {
			it.ModTimeNS = ns
			mtimeChanged = true
			if !it.IsDir {
				it.InSync = false
				it.Stamp = nil
			}
		}
	}
	if mtimeChanged || mode != nil {
		usn := s.nextUSNLocked()
		it.USN = usn
		if wasClean && !isCleanPlaceholder(it) {
			s.onDiskBytes = max(int64(0), s.onDiskBytes-oldOnDisk)
		}
		raw, err := json.Marshal(it.toDisk())
		if err != nil {
			*it = old
			if wasClean {
				s.onDiskBytes += oldOnDisk
			}
			s.unpinIfIdleLocked(ino)
			s.mu.Unlock()
			return Item{}, false, err
		}
		metaCopy := s.meta
		batch.meta = &metaCopy
		batch.putItems[ino] = raw
		if mtimeChanged {
			batch.putUSN = append(batch.putUSN, replica.Change{USN: usn, RelPath: s.relPathLocked(ino)})
		}
		s.stageBatchLocked(batch)
	} else {
		s.unpinIfIdleLocked(ino)
	}
	cp := s.cloneWithRelLocked(it)
	s.mu.Unlock()

	if !batch.isEmpty() {
		if err := s.applyTxLocked(batch); err != nil {
			s.mu.Lock()
			if curIt, ok := s.getItemLocked(ino); ok {
				if wasClean && !isCleanPlaceholder(curIt) {
					s.onDiskBytes += oldOnDisk
				}
				*curIt = old
				s.unpinIfIdleLocked(ino)
			}
			s.mu.Unlock()
			return Item{}, false, err
		}
	}
	return cp, mtimeChanged, nil
}

// CopyBackingTo copies the full backing file of fileID (of length size) into dstFile.
// Caller must hold FileLock(ino).RLock() or Lock().
func (s *LocalStore) CopyBackingTo(fileID string, size int64, dstFile string) error {
	dst, err := os.OpenFile(dstFile, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if size == 0 {
		return dst.Close()
	}
	src, err := os.Open(s.DataPath(fileID))
	if err != nil {
		_ = dst.Close()
		return err
	}
	defer func() { _ = src.Close() }()

	if _, err := io.CopyN(dst, src, size); err != nil {
		_ = dst.Close()
		return err
	}
	return dst.Close()
}

// EnsureBackingFile opens or creates the sparse backing file for fileID, truncating it to size if needed.
// Caller must hold FileLock(ino).Lock() (or RLock when only extending/opening for disjoint chunk writes).
func (s *LocalStore) EnsureBackingFile(fileID string, size int64) (*os.File, error) {
	p := s.DataPath(fileID)
	f, err := os.OpenFile(p, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if info.Size() != size {
		if err := f.Truncate(size); err != nil {
			_ = f.Close()
			return nil, err
		}
	}
	return f, nil
}
