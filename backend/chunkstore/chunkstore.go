// Package chunkstore implements a split metadata and chunked data overlay backend
// backed by a pure-Go global Epoch index with Range-readable SSTables.
package chunkstore

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/cache"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/config/configstruct"
	"github.com/rclone/rclone/fs/fspath"
	"github.com/rclone/rclone/fs/hash"
	"github.com/rclone/rclone/fs/operations"
	"golang.org/x/sync/errgroup"
)

const (
	rootAnchor               = "0000000000000000"
	anchorClaimParent        = "~~~~~~~~~~~~~~~~"
	idxDir                   = "idx"
	extDir                   = "ext"
	formatFilePath           = "idx/_format"
	formatFileSize           = 64
	formatHeaderMagic        = "CSIDXFMT"
	formatTailMagic          = "CSRNGOK!"
	formatTailPattern        = uint32(0x524E4731)
	formatVersion            = uint32(2)
	anchorLen                = 16
	fileIDLen                = 16
	opIDLen                  = 8
	eventTimestampWidth      = 9
	randSuffixLen            = 6
	chunksPerDir             = 256
	purgeBatchSize           = 4096
	defaultChunkSize         = 4 * 1024 * 1024 // 4 MiB
	defaultIndexRefreshTime  = 30 * time.Second
	defaultIndexCacheSize    = 256 * 1024 * 1024
	defaultIndexMemCacheSize = 64 * 1024 * 1024
	defaultEpochAdvanceCount = 20
	defaultEpochAdvanceSize  = 10 * 1024 * 1024
	defaultEpochSettleTime   = 5 * time.Minute
	epochMinDuration         = 10 * time.Second
	rangeCompactThreshold    = 6
	tombstoneRetention       = 24 * time.Hour
	compactionGracePeriod    = 10 * time.Minute
	base36Alphabet           = "0123456789abcdefghijklmnopqrstuvwxyz"
	base36AnchorHalfMod      = uint64(2821109907456) // 36^8
	readBufStep              = 64 * 1024

	// SSTable format constants (CSST v1).
	sstHeaderMagic        = "CSSTHDR1"
	sstFooterMagic        = "CSSTFTR1"
	sstHeaderSize         = 16
	sstFooterSize         = 64
	sstVersion            = uint16(1)
	sstTargetBlockSize    = 64 * 1024
	sstSmallFileThreshold = 256 * 1024
	sstTailPrefetchSize   = 256 * 1024
	sstBloomBitsPerKey    = 10
	sstBloomK             = 7
	sstCompRaw            = byte(0)
	sstCompZstd           = byte(1)
)

var commandHelp = []fs.CommandHelp{{
	Name:  "compact",
	Short: "Advance epochs and compact settled index SSTables.",
	Long: `Runs L1 single-epoch and L2 range compaction on meta_remote/idx to keep
the active SSTable set small and cold start latency low.`,
	Opts: map[string]string{
		"force": "Advance the current epoch if non-empty and compact all settled epochs immediately (default false).",
	},
}, {
	Name:  "gc",
	Short: "Garbage collect superseded index blobs, orphan cold metadata, and orphan chunks.",
	Long: `Traverses the active directory tree from the root anchor and removes:

- Superseded index blobs in meta_remote/idx older than grace-period
- Orphan cold metadata blobs in meta_remote/ext not referenced by any active entry
- Orphan file_id chunk directories in chunk_remote not referenced by any active file

Only items older than grace-period are deleted to protect concurrent in-flight operations.
Bucket listing and cleanup concurrency is controlled by the global --checkers flag.`,
	Opts: map[string]string{
		"dry-run":      "Report what would be deleted without deleting anything (default false).",
		"grace-period": "Minimum age before an orphan or superseded item can be deleted, e.g. 24h or 10m (default 24h).",
		"skip-chunks":  "Skip scanning and deleting orphan chunks in chunk_remote (default false).",
	},
}}

func init() {
	fs.Register(&fs.RegInfo{
		Name:        "chunkstore",
		Description: "Split metadata (global Epoch SSTable index) and chunked data storage overlay",
		NewFs:       NewFs,
		CommandHelp: commandHelp,
		MetadataInfo: &fs.MetadataInfo{
			System: map[string]fs.MetadataHelp{
				"mtime": {
					Help:    "File and directory modification time stored in the index with millisecond precision.",
					Type:    "RFC 3339",
					Example: "2006-01-02T15:04:05.999Z",
				},
			},
			Help: "Chunkstore stores millisecond mtime inline in the SSTable index and arbitrary custom metadata lazily in meta_remote/ext.",
		},
		Options: []fs.Option{{
			Name: "remote",
			Help: `Base remote used when meta_remote or chunk_remote is not set.

Automatically splits into <remote>/meta and <remote>/chunks.`,
		}, {
			Name: "meta_remote",
			Help: `Remote path for metadata storage (must support absolute byte-range reads).

Takes precedence over remote and can point to a different backend than chunk_remote.`,
		}, {
			Name: "chunk_remote",
			Help: `Remote path for chunk data storage.

Takes precedence over remote and can point to a different backend than meta_remote.`,
		}, {
			Name:    "chunk_size",
			Default: fs.SizeSuffix(defaultChunkSize),
			Help:    `Maximum size of each physical chunk file stored in chunk_remote.`,
		}, {
			Name:     "upload_concurrency",
			Default:  4,
			Advanced: true,
			Help:     `Number of chunks to upload or copy concurrently for a single file.`,
		}, {
			Name:     "index_refresh_time",
			Default:  fs.Duration(defaultIndexRefreshTime),
			Advanced: true,
			Help:     `Interval before re-listing meta_remote/idx to pick up remote changes.`,
		}, {
			Name:     "index_cache_dir",
			Default:  "",
			Advanced: true,
			Help:     `Local directory for immutable SSTable block cache. Empty uses the default OS cache dir; "off" disables disk caching.`,
		}, {
			Name:     "index_cache_size",
			Default:  fs.SizeSuffix(defaultIndexCacheSize),
			Advanced: true,
			Help:     `Maximum size of the local disk cache for immutable SSTable blocks (0 disables disk caching).`,
		}, {
			Name:     "index_mem_cache_size",
			Default:  fs.SizeSuffix(defaultIndexMemCacheSize),
			Advanced: true,
			Help:     `Approximate in-memory LRU cache limit for SSTable indexes, bloom filters, and decoded data blocks.`,
		}, {
			Name:     "change_notify",
			Default:  true,
			Advanced: true,
			Help:     `Enable ChangeNotify polling driven directly by newly committed incremental index SSTables.`,
		}, {
			Name:     "auto_compact",
			Default:  true,
			Advanced: true,
			Help:     `Automatically advance epochs and run background compaction when incremental SSTables accumulate.`,
		}, {
			Name:     "epoch_advance_count",
			Default:  defaultEpochAdvanceCount,
			Advanced: true,
			Help:     `Number of uncompacted incremental SSTables in the current epoch that triggers advancing to the next epoch.`,
		}, {
			Name:     "epoch_advance_size",
			Default:  fs.SizeSuffix(defaultEpochAdvanceSize),
			Advanced: true,
			Help:     `Cumulative size of uncompacted incremental SSTables in the current epoch that triggers advancing to the next epoch.`,
		}, {
			Name:     "epoch_settle_time",
			Default:  fs.Duration(defaultEpochSettleTime),
			Advanced: true,
			Help:     `Minimum quiet duration before a closed epoch is considered settled and eligible for compaction.`,
		}, {
			Name:     "write_batch_window",
			Default:  fs.Duration(0),
			Advanced: true,
			Help:     `Optional micro-batch window for coalescing concurrent metadata commits into a single incremental SSTable (0 disables batching).`,
		}, {
			Name:     "eager_chunk_delete",
			Default:  false,
			Advanced: true,
			Help: `Immediately delete superseded or removed physical chunks in chunk_remote during write/remove/purge.

Defaults to false so concurrent readers, server-side copies, and clock-skewed multi-writer LWW
operations are never disrupted; run "rclone backend gc" to reclaim unreferenced chunks safely after grace-period.`,
		}},
	})
}

// Options defines the configuration for this backend.
type Options struct {
	Remote            string        `config:"remote"`
	MetaRemote        string        `config:"meta_remote"`
	ChunkRemote       string        `config:"chunk_remote"`
	ChunkSize         fs.SizeSuffix `config:"chunk_size"`
	UploadConcurrency int           `config:"upload_concurrency"`
	IndexRefreshTime  fs.Duration   `config:"index_refresh_time"`
	IndexCacheDir     string        `config:"index_cache_dir"`
	IndexCacheSize    fs.SizeSuffix `config:"index_cache_size"`
	IndexMemCacheSize fs.SizeSuffix `config:"index_mem_cache_size"`
	ChangeNotify      bool          `config:"change_notify"`
	AutoCompact       bool          `config:"auto_compact"`
	EpochAdvanceCount int           `config:"epoch_advance_count"`
	EpochAdvanceSize  fs.SizeSuffix `config:"epoch_advance_size"`
	EpochSettleTime   fs.Duration   `config:"epoch_settle_time"`
	WriteBatchWindow  fs.Duration   `config:"write_batch_window"`
	EagerChunkDelete  bool          `config:"eager_chunk_delete"`
}

// Fs represents a chunkstore filesystem backed by separate metadata and chunk remotes.
type Fs struct {
	name     string
	root     string
	opt      Options
	metaFs   fs.Fs
	chunkFs  fs.Fs
	store    *indexStore
	features *fs.Features
}

// Object describes a logical file in chunkstore.
type Object struct {
	fs           *Fs
	remote       string
	parentAnchor string
	baseName     string
	fileID       string
	size         int64
	chunkSize    int64
	modTime      time.Time
	extMetaID    string
}

// Directory describes a logical directory in chunkstore.
type Directory struct {
	fs           *Fs
	remote       string
	parentAnchor string
	baseName     string
	anchor       string
	modTime      time.Time
	extMetaID    string
}

func formatBase36Fixed(v uint64, width int) string {
	buf := make([]byte, width)
	for i := width - 1; i >= 0; i-- {
		buf[i] = base36Alphabet[v%36]
		v /= 36
	}
	return string(buf)
}

func isValidBase36(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'z')) {
			return false
		}
	}
	return true
}

func deterministicAnchor(parentAnchor, name string, dirGen uint32, salt int) string {
	input := parentAnchor + "\x00" + name
	if dirGen > 0 || salt > 0 {
		input += "\x00" + strconv.FormatUint(uint64(dirGen), 10) + "\x00" + strconv.Itoa(salt)
	}
	sum := sha256.Sum256([]byte(input))
	hi := binary.BigEndian.Uint64(sum[:8]) % base36AnchorHalfMod
	lo := binary.BigEndian.Uint64(sum[8:16]) % base36AnchorHalfMod
	return formatBase36Fixed(hi, 8) + formatBase36Fixed(lo, 8)
}

func newRandBase36(length int) (string, error) {
	out := make([]byte, length)
	var rnd [32]byte
	const maxValid = 252 // 7 * 36, eliminates modulo bias
	pos := 0
	for pos < length {
		if _, err := io.ReadFull(rand.Reader, rnd[:]); err != nil {
			return "", fmt.Errorf("failed to generate random id: %w", err)
		}
		for _, b := range rnd {
			if b >= maxValid {
				continue
			}
			out[pos] = base36Alphabet[b%36]
			pos++
			if pos == length {
				break
			}
		}
	}
	return string(out), nil
}

func newFileID() (string, error) {
	return newRandBase36(fileIDLen)
}

func newOpID() ([opIDLen]byte, error) {
	var id [opIDLen]byte
	if _, err := io.ReadFull(rand.Reader, id[:]); err != nil {
		return id, fmt.Errorf("failed to generate op id: %w", err)
	}
	return id, nil
}

func splitParent(p string) (parent, base string) {
	p = strings.Trim(p, "/")
	if p == "" {
		return "", ""
	}
	i := strings.LastIndexByte(p, '/')
	if i < 0 {
		return "", p
	}
	return p[:i], p[i+1:]
}

func joinLogical(dir, name string) string {
	dir = strings.Trim(dir, "/")
	if dir == "" {
		return name
	}
	if name == "" {
		return dir
	}
	return dir + "/" + name
}

func timeFromMillis(ms int64) time.Time {
	return time.UnixMilli(ms).UTC()
}

func millisFromTime(t time.Time) int64 {
	if t.IsZero() {
		return time.Now().UTC().UnixMilli()
	}
	return t.UTC().UnixMilli()
}

// ------------------------------------------------------------
// Configuration validation and Fs construction
// ------------------------------------------------------------

func resolveRemotes(name string, opt *Options) (metaRemote, chunkRemote string, err error) {
	metaRemote = opt.MetaRemote
	chunkRemote = opt.ChunkRemote

	if metaRemote == "" && chunkRemote == "" {
		if opt.Remote == "" {
			return "", "", errors.New("either remote or both meta_remote and chunk_remote must be set")
		}
		metaRemote = fspath.JoinRootPath(opt.Remote, "meta")
		chunkRemote = fspath.JoinRootPath(opt.Remote, "chunks")
	} else if metaRemote == "" {
		if opt.Remote == "" {
			return "", "", errors.New("meta_remote must be set when chunk_remote is set without remote")
		}
		metaRemote = fspath.JoinRootPath(opt.Remote, "meta")
	} else if chunkRemote == "" {
		if opt.Remote == "" {
			return "", "", errors.New("chunk_remote must be set when meta_remote is set without remote")
		}
		chunkRemote = fspath.JoinRootPath(opt.Remote, "chunks")
	}

	selfPrefix := name + ":"
	if strings.HasPrefix(metaRemote, selfPrefix) {
		return "", "", errors.New("can't point meta_remote at itself - check the configuration")
	}
	if strings.HasPrefix(chunkRemote, selfPrefix) {
		return "", "", errors.New("can't point chunk_remote at itself - check the configuration")
	}
	return metaRemote, chunkRemote, nil
}

func fsRootsOverlap(a, b fs.Fs) bool {
	if !operations.SameConfig(a, b) {
		return false
	}
	norm := func(f fs.Fs) string {
		r := strings.Trim(filepath.ToSlash(f.Root()), "/")
		if r != "" {
			r += "/"
		}
		if f.Features().CaseInsensitive {
			r = strings.ToLower(r)
		}
		return r
	}
	ra, rb := norm(a), norm(b)
	return ra == rb || strings.HasPrefix(ra, rb) || strings.HasPrefix(rb, ra)
}

// NewFs constructs a chunkstore Fs from the given config and root path.
func NewFs(ctx context.Context, name, rpath string, m configmap.Mapper) (fs.Fs, error) {
	opt := new(Options)
	if err := configstruct.Set(m, opt); err != nil {
		return nil, err
	}
	if opt.ChunkSize <= 0 {
		return nil, errors.New("chunk_size must be > 0")
	}
	if opt.UploadConcurrency <= 0 {
		return nil, errors.New("upload_concurrency must be > 0")
	}
	if opt.IndexRefreshTime < 0 {
		return nil, errors.New("index_refresh_time must be >= 0")
	}
	if opt.IndexCacheSize < 0 {
		return nil, errors.New("index_cache_size must be >= 0")
	}
	if opt.IndexMemCacheSize < 0 {
		return nil, errors.New("index_mem_cache_size must be >= 0")
	}
	if opt.EpochAdvanceCount <= 0 {
		return nil, errors.New("epoch_advance_count must be > 0")
	}
	if opt.EpochAdvanceSize <= 0 {
		return nil, errors.New("epoch_advance_size must be > 0")
	}
	if opt.EpochSettleTime < 0 {
		return nil, errors.New("epoch_settle_time must be >= 0")
	}
	if opt.WriteBatchWindow < 0 {
		return nil, errors.New("write_batch_window must be >= 0")
	}

	metaRemote, chunkRemote, err := resolveRemotes(name, opt)
	if err != nil {
		return nil, err
	}

	metaFs, err := cache.Get(ctx, metaRemote)
	if err != nil {
		return nil, fmt.Errorf("failed to open meta_remote %q: %w", metaRemote, err)
	}
	chunkFs, err := cache.Get(ctx, chunkRemote)
	if err != nil {
		return nil, fmt.Errorf("failed to open chunk_remote %q: %w", chunkRemote, err)
	}
	if fsRootsOverlap(metaFs, chunkFs) {
		return nil, fmt.Errorf("meta_remote %q and chunk_remote %q must not overlap", metaRemote, chunkRemote)
	}

	store := getSharedIndexStore(metaFs, *opt)
	if err := store.ensureRangeVerified(ctx); err != nil {
		return nil, err
	}

	cleanRoot := strings.Trim(rpath, "/")
	f := &Fs{
		name:    name,
		root:    cleanRoot,
		opt:     *opt,
		metaFs:  metaFs,
		chunkFs: chunkFs,
		store:   store,
	}
	cache.Pin(f.metaFs)
	cache.Pin(f.chunkFs)
	runtime.AddCleanup(f, func(pair [2]fs.Fs) {
		cache.Unpin(pair[0])
		cache.Unpin(pair[1])
	}, [2]fs.Fs{f.metaFs, f.chunkFs})

	f.features = (&fs.Features{
		CanHaveEmptyDirectories: true,
		ReadMetadata:            true,
		WriteMetadata:           true,
		UserMetadata:            true,
		ReadDirMetadata:         true,
		WriteDirMetadata:        true,
		WriteDirSetModTime:      true,
		UserDirMetadata:         true,
		ServerSideAcrossConfigs: true,
		SlowModTime:             false,
		NoMultiThreading:        chunkFs.Features().NoMultiThreading || metaFs.Features().NoMultiThreading,
		Overlay:                 true,
	}).Fill(ctx, f)

	if chunkFs.Features().About == nil && metaFs.Features().About == nil {
		f.features.About = nil
	}
	if chunkFs.Features().Copy == nil {
		f.features.Copy = nil
	}
	if !opt.ChangeNotify {
		f.features.ChangeNotify = nil
	}

	// If rpath points to an existing file, adjust root to its parent and return fs.ErrorIsFile.
	if cleanRoot != "" {
		parentPath, baseName := splitParent(cleanRoot)
		if parentAnchor, perr := f.resolveDirAnchor(ctx, parentPath); perr == nil {
			if rec, gerr := f.store.getRecord(ctx, parentAnchor, baseName); gerr == nil && rec != nil && rec.kind != kindDir {
				f.root = parentPath
				return f, fs.ErrorIsFile
			}
		}
	}

	return f, nil
}

// Name of the remote (as passed into NewFs).
func (f *Fs) Name() string {
	return f.name
}

// Root of the remote (as passed into NewFs).
func (f *Fs) Root() string {
	return f.root
}

// String returns a description of the Fs.
func (f *Fs) String() string {
	return fmt.Sprintf("chunkstore:%s", f.root)
}

// Precision returns the ModTime precision of the Fs (1ms stored natively in the SSTable index).
func (f *Fs) Precision() time.Duration {
	return time.Millisecond
}

// Hashes returns the supported hash types of the filesystem.
func (f *Fs) Hashes() hash.Set {
	return hash.Set(hash.None)
}

// Features returns the optional features of this Fs.
func (f *Fs) Features() *fs.Features {
	return f.features
}

func (f *Fs) absPath(rel string) string {
	return joinLogical(f.root, rel)
}

// ------------------------------------------------------------
// Anchor resolution and directory helpers
// ------------------------------------------------------------

func (f *Fs) resolveDirAnchor(ctx context.Context, absDir string) (string, error) {
	absDir = strings.Trim(absDir, "/")
	if absDir == "" {
		return rootAnchor, nil
	}
	curAnchor := rootAnchor
	for seg := range strings.SplitSeq(absDir, "/") {
		if seg == "" {
			continue
		}
		rec, err := f.store.getRecord(ctx, curAnchor, seg)
		if err != nil {
			return "", err
		}
		if rec == nil || rec.kind != kindDir {
			return "", fs.ErrorDirNotFound
		}
		curAnchor = rec.anchor
	}
	return curAnchor, nil
}

func (f *Fs) ensureDir(ctx context.Context, absDir string, leafModTime time.Time, leafMeta fs.Metadata) (string, *indexRecord, error) {
	absDir = strings.Trim(absDir, "/")
	if absDir == "" {
		return rootAnchor, nil, nil
	}
	segs := strings.Split(absDir, "/")
	curAnchor := rootAnchor
	var toCommit []*indexRecord
	var pendingAnchors map[string]struct{}
	var leafRec *indexRecord

	for i, seg := range segs {
		if seg == "" {
			continue
		}
		isLeaf := i == len(segs)-1
		rawExisting, err := f.store.getRawRecord(ctx, curAnchor, seg)
		if err != nil {
			return "", nil, err
		}
		var nextDirGen uint32
		if rawExisting != nil && rawExisting.kind != kindTombstone {
			existing := rawExisting
			if existing.kind != kindDir {
				return "", nil, fs.ErrorIsFile
			}
			if isLeaf && (!leafModTime.IsZero() || len(leafMeta) > 0) {
				updated := existing.clone()
				changed := false
				if !leafModTime.IsZero() {
					ms := millisFromTime(leafModTime)
					if updated.mtimeMs != ms {
						updated.mtimeMs = ms
						changed = true
					}
				}
				if len(leafMeta) > 0 {
					if mtimeStr, ok := leafMeta["mtime"]; ok && mtimeStr != "" {
						if t, perr := time.Parse(time.RFC3339Nano, mtimeStr); perr == nil {
							updated.mtimeMs = millisFromTime(t)
							changed = true
						}
					}
					if custom := extractCustomMetadata(leafMeta); len(custom) > 0 {
						extID, eerr := f.store.putExtMetadata(ctx, custom)
						if eerr != nil {
							return "", nil, eerr
						}
						updated.extMetaID = extID
						changed = true
					}
				}
				if changed {
					toCommit = append(toCommit, updated)
				}
				leafRec = updated
			} else if isLeaf {
				leafRec = existing
			}
			curAnchor = existing.anchor
			continue
		}
		if rawExisting != nil && rawExisting.kind == kindTombstone && rawExisting.wasDir {
			nextDirGen = rawExisting.dirGen + 1
		}

		// Allocate a globally unique anchor avoiding rootAnchor, in-batch anchors, and previously claimed anchors.
		var childAnchor string
		var adoptedExisting *indexRecord
		for salt := 0; ; salt++ {
			cand := deterministicAnchor(curAnchor, seg, nextDirGen, salt)
			if cand == rootAnchor {
				continue
			}
			if _, clash := pendingAnchors[cand]; clash {
				continue
			}
			claimed, cerr := f.store.isAnchorClaimed(ctx, cand)
			if cerr != nil {
				return "", nil, cerr
			}
			if claimed {
				// Re-check whether a concurrent writer just created this exact directory with cand.
				if curDir, gerr := f.store.getRecord(ctx, curAnchor, seg); gerr == nil && curDir != nil {
					if curDir.kind != kindDir {
						return "", nil, fs.ErrorIsFile
					}
					if curDir.anchor == cand {
						adoptedExisting = curDir
						break
					}
				}
				continue
			}
			childAnchor = cand
			break
		}
		if adoptedExisting != nil {
			curAnchor = adoptedExisting.anchor
			if isLeaf {
				leafRec = adoptedExisting
			}
			continue
		}
		if pendingAnchors == nil {
			pendingAnchors = make(map[string]struct{})
		}
		pendingAnchors[childAnchor] = struct{}{}

		mt := time.Now().UTC()
		var extID string
		if isLeaf {
			if !leafModTime.IsZero() {
				mt = leafModTime
			}
			if len(leafMeta) > 0 {
				if mtimeStr, ok := leafMeta["mtime"]; ok && mtimeStr != "" {
					if t, perr := time.Parse(time.RFC3339Nano, mtimeStr); perr == nil {
						mt = t
					}
				}
				if custom := extractCustomMetadata(leafMeta); len(custom) > 0 {
					var eerr error
					extID, eerr = f.store.putExtMetadata(ctx, custom)
					if eerr != nil {
						return "", nil, eerr
					}
				}
			}
		}
		rec := &indexRecord{
			parentAnchor: curAnchor,
			name:         seg,
			kind:         kindDir,
			dirGen:       nextDirGen,
			mtimeMs:      millisFromTime(mt),
			anchor:       childAnchor,
			extMetaID:    extID,
		}
		claim := &indexRecord{
			parentAnchor: anchorClaimParent,
			name:         childAnchor,
			kind:         kindAnchorClaim,
		}
		toCommit = append(toCommit, claim, rec)
		curAnchor = childAnchor
		if isLeaf {
			leafRec = rec
		}
	}

	if len(toCommit) > 0 {
		if err := f.store.commitRecords(ctx, toCommit); err != nil {
			return "", nil, err
		}
	}
	return curAnchor, leafRec, nil
}

func (f *Fs) recordToObject(relPath string, rec *indexRecord) *Object {
	return &Object{
		fs:           f,
		remote:       relPath,
		parentAnchor: rec.parentAnchor,
		baseName:     rec.name,
		fileID:       rec.fileID,
		size:         rec.size,
		chunkSize:    rec.chunkSize,
		modTime:      timeFromMillis(rec.mtimeMs),
		extMetaID:    rec.extMetaID,
	}
}

func (f *Fs) recordToDirectory(relPath string, rec *indexRecord) *Directory {
	return &Directory{
		fs:           f,
		remote:       relPath,
		parentAnchor: rec.parentAnchor,
		baseName:     rec.name,
		anchor:       rec.anchor,
		modTime:      timeFromMillis(rec.mtimeMs),
		extMetaID:    rec.extMetaID,
	}
}

func (f *Fs) recordToDirEntry(relPath string, rec *indexRecord) fs.DirEntry {
	if rec.kind == kindDir {
		return f.recordToDirectory(relPath, rec)
	}
	return f.recordToObject(relPath, rec)
}

// ------------------------------------------------------------
// Core Fs interface methods
// ------------------------------------------------------------

// List the objects and directories in dir into entries.
func (f *Fs) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	relDir := strings.Trim(dir, "/")
	absDir := f.absPath(relDir)
	anchor, err := f.resolveDirAnchor(ctx, absDir)
	if err != nil {
		return nil, err
	}
	recs, err := f.store.listAnchor(ctx, anchor)
	if err != nil {
		return nil, err
	}
	entries := make(fs.DirEntries, 0, len(recs))
	for name, rec := range recs {
		entries = append(entries, f.recordToDirEntry(joinLogical(relDir, name), rec))
	}
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Remote() < entries[j].Remote()
	})
	return entries, nil
}

// ListR lists the objects and directories of the Fs starting from dir recursively.
func (f *Fs) ListR(ctx context.Context, dir string, callback fs.ListRCallback) error {
	relDir := strings.Trim(dir, "/")
	absDir := f.absPath(relDir)
	startAnchor, err := f.resolveDirAnchor(ctx, absDir)
	if err != nil {
		return err
	}

	type queueItem struct {
		anchor string
		rel    string
	}
	queue := []queueItem{{anchor: startAnchor, rel: relDir}}
	visited := map[string]struct{}{startAnchor: {}}

	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]

		recs, err := f.store.listAnchor(ctx, cur.anchor)
		if err != nil {
			return err
		}
		if len(recs) == 0 {
			continue
		}
		batch := make(fs.DirEntries, 0, len(recs))
		for name, rec := range recs {
			childRel := joinLogical(cur.rel, name)
			batch = append(batch, f.recordToDirEntry(childRel, rec))
			if rec.kind == kindDir {
				if _, seen := visited[rec.anchor]; !seen {
					visited[rec.anchor] = struct{}{}
					queue = append(queue, queueItem{anchor: rec.anchor, rel: childRel})
				}
			}
		}
		sort.Slice(batch, func(i, j int) bool {
			return batch[i].Remote() < batch[j].Remote()
		})
		if err := callback(batch); err != nil {
			return err
		}
	}
	return nil
}

// NewObject finds the Object at remote.
func (f *Fs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	rel := strings.Trim(remote, "/")
	abs := f.absPath(rel)
	parentPath, baseName := splitParent(abs)
	if baseName == "" {
		return nil, fs.ErrorObjectNotFound
	}
	parentAnchor, err := f.resolveDirAnchor(ctx, parentPath)
	if err != nil {
		if errors.Is(err, fs.ErrorDirNotFound) {
			return nil, fs.ErrorObjectNotFound
		}
		return nil, err
	}
	rec, err := f.store.getRecord(ctx, parentAnchor, baseName)
	if err != nil {
		return nil, err
	}
	if rec == nil {
		return nil, fs.ErrorObjectNotFound
	}
	if rec.kind == kindDir {
		return nil, fs.ErrorIsDir
	}
	return f.recordToObject(rel, rec), nil
}

// Mkdir makes the directory (container, bucket) if it doesn't already exist.
func (f *Fs) Mkdir(ctx context.Context, dir string) error {
	abs := f.absPath(strings.Trim(dir, "/"))
	if abs == "" {
		return nil
	}
	_, _, err := f.ensureDir(ctx, abs, time.Time{}, nil)
	return err
}

// MkdirMetadata makes the directory and applies supported metadata (mtime and user metadata).
func (f *Fs) MkdirMetadata(ctx context.Context, dir string, metadata fs.Metadata) (fs.Directory, error) {
	rel := strings.Trim(dir, "/")
	abs := f.absPath(rel)
	if abs == "" {
		if len(metadata) > 0 {
			return nil, fs.ErrorNotImplemented
		}
		return &Directory{
			fs:      f,
			remote:  "",
			anchor:  rootAnchor,
			modTime: time.Now().UTC(),
		}, nil
	}
	var modTime time.Time
	if mtimeStr, ok := metadata["mtime"]; ok && mtimeStr != "" {
		t, err := time.Parse(time.RFC3339Nano, mtimeStr)
		if err != nil {
			return nil, fmt.Errorf("invalid mtime metadata %q: %w", mtimeStr, err)
		}
		modTime = t
	}
	_, leafRec, err := f.ensureDir(ctx, abs, modTime, metadata)
	if err != nil {
		return nil, err
	}
	return f.recordToDirectory(rel, leafRec), nil
}

// DirSetModTime sets the modification time of the specified directory.
func (f *Fs) DirSetModTime(ctx context.Context, dir string, modTime time.Time) error {
	rel := strings.Trim(dir, "/")
	abs := f.absPath(rel)
	if abs == "" {
		return nil
	}
	parentPath, baseName := splitParent(abs)
	parentAnchor, err := f.resolveDirAnchor(ctx, parentPath)
	if err != nil {
		return err
	}
	rec, err := f.store.getRecord(ctx, parentAnchor, baseName)
	if err != nil {
		return err
	}
	if rec == nil || rec.kind != kindDir {
		return fs.ErrorDirNotFound
	}
	updated := rec.clone()
	updated.mtimeMs = millisFromTime(modTime)
	return f.store.commitRecords(ctx, []*indexRecord{updated})
}

// Rmdir removes the directory if empty.
func (f *Fs) Rmdir(ctx context.Context, dir string) error {
	rel := strings.Trim(dir, "/")
	abs := f.absPath(rel)
	if abs == "" {
		recs, err := f.store.listAnchor(ctx, rootAnchor)
		if err != nil {
			return err
		}
		if len(recs) > 0 {
			return fs.ErrorDirectoryNotEmpty
		}
		return nil
	}
	parentPath, baseName := splitParent(abs)
	parentAnchor, err := f.resolveDirAnchor(ctx, parentPath)
	if err != nil {
		return err
	}
	rec, err := f.store.getRecord(ctx, parentAnchor, baseName)
	if err != nil {
		return err
	}
	if rec == nil || rec.kind != kindDir {
		return fs.ErrorDirNotFound
	}
	children, err := f.store.listAnchor(ctx, rec.anchor)
	if err != nil {
		return err
	}
	if len(children) > 0 {
		return fs.ErrorDirectoryNotEmpty
	}
	return f.store.commitRecords(ctx, []*indexRecord{{
		parentAnchor: parentAnchor,
		name:         baseName,
		kind:         kindTombstone,
		wasDir:       true,
		dirGen:       rec.dirGen,
	}})
}

// Put writes a new file with known size.
func (f *Fs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	return f.put(ctx, in, src.Remote(), src, false, options...)
}

// PutStream uploads a file of unknown size by streaming chunks sequentially.
func (f *Fs) PutStream(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	return f.put(ctx, in, src.Remote(), src, true, options...)
}

func (f *Fs) resolvePutMetadata(ctx context.Context, src fs.ObjectInfo, options []fs.OpenOption) (time.Time, string, error) {
	modTime := src.ModTime(ctx)
	meta, err := fs.GetMetadataOptions(ctx, f, src, options)
	if err != nil {
		return time.Time{}, "", err
	}
	if len(meta) == 0 {
		return modTime, "", nil
	}
	if mtimeStr, ok := meta["mtime"]; ok && mtimeStr != "" {
		if t, perr := time.Parse(time.RFC3339Nano, mtimeStr); perr == nil {
			modTime = t
		}
	}
	extID, err := f.store.putExtMetadata(ctx, meta)
	if err != nil {
		return time.Time{}, "", err
	}
	return modTime, extID, nil
}

func (f *Fs) put(ctx context.Context, in io.Reader, remote string, src fs.ObjectInfo, unknownSize bool, options ...fs.OpenOption) (*Object, error) {
	rel := strings.Trim(remote, "/")
	abs := f.absPath(rel)
	parentPath, baseName := splitParent(abs)
	if baseName == "" {
		return nil, fs.ErrorIsDir
	}

	parentAnchor, _, err := f.ensureDir(ctx, parentPath, time.Time{}, nil)
	if err != nil {
		return nil, err
	}
	oldRec, err := f.store.getRecord(ctx, parentAnchor, baseName)
	if err != nil {
		return nil, err
	}
	if oldRec != nil && oldRec.kind == kindDir {
		return nil, fs.ErrorIsDir
	}

	modTime, extMetaID, err := f.resolvePutMetadata(ctx, src, options)
	if err != nil {
		return nil, err
	}

	declaredSize := src.Size()
	if declaredSize < 0 {
		unknownSize = true
	}
	return f.putChunked(ctx, in, rel, parentAnchor, baseName, declaredSize, unknownSize, modTime, extMetaID, oldRec)
}

// ------------------------------------------------------------
// Server-side operations: Move, DirMove, Copy, Purge, About, Shutdown
// ------------------------------------------------------------

// Move moves src to this remote at remote atomically without moving physical chunks.
func (f *Fs) Move(ctx context.Context, src fs.Object, remote string) (fs.Object, error) {
	srcObj, ok := src.(*Object)
	if !ok {
		return nil, fs.ErrorCantMove
	}
	if !operations.Same(srcObj.fs.chunkFs, f.chunkFs) || !operations.Same(srcObj.fs.metaFs, f.metaFs) {
		return nil, fs.ErrorCantMove
	}

	srcAbs := srcObj.fs.absPath(srcObj.remote)
	dstRel := strings.Trim(remote, "/")
	dstAbs := f.absPath(dstRel)
	if srcAbs == dstAbs {
		return &Object{
			fs:           f,
			remote:       dstRel,
			parentAnchor: srcObj.parentAnchor,
			baseName:     srcObj.baseName,
			fileID:       srcObj.fileID,
			size:         srcObj.size,
			chunkSize:    srcObj.chunkSize,
			modTime:      srcObj.modTime,
			extMetaID:    srcObj.extMetaID,
		}, nil
	}

	dstParentPath, dstBase := splitParent(dstAbs)
	if dstBase == "" {
		return nil, fs.ErrorIsDir
	}
	dstParentAnchor, _, err := f.ensureDir(ctx, dstParentPath, time.Time{}, nil)
	if err != nil {
		return nil, err
	}

	oldDst, err := f.store.getRecord(ctx, dstParentAnchor, dstBase)
	if err != nil {
		return nil, err
	}
	if oldDst != nil && oldDst.kind == kindDir {
		return nil, fs.ErrorIsDir
	}

	// Re-read current source record to preserve latest metadata.
	srcRec, err := f.store.getRecord(ctx, srcObj.parentAnchor, srcObj.baseName)
	if err != nil {
		return nil, err
	}
	if srcRec == nil || srcRec.kind == kindDir {
		return nil, fs.ErrorObjectNotFound
	}

	dstRec := srcRec.clone()
	dstRec.parentAnchor = dstParentAnchor
	dstRec.name = dstBase
	if fs.GetConfig(ctx).Metadata {
		modTime, extID, merr := f.resolvePutMetadata(ctx, src, fs.MetadataAsOpenOptions(ctx))
		if merr != nil {
			return nil, merr
		}
		dstRec.mtimeMs = millisFromTime(modTime)
		dstRec.extMetaID = extID
	}

	tomb := &indexRecord{
		parentAnchor: srcObj.parentAnchor,
		name:         srcObj.baseName,
		kind:         kindTombstone,
		wasDir:       false,
	}

	if err := f.store.commitRecords(ctx, []*indexRecord{tomb, dstRec}); err != nil {
		return nil, err
	}
	f.cleanupSupersededPayload(ctx, oldDst, dstRec.fileID)
	return f.recordToObject(dstRel, dstRec), nil
}

// DirMove moves src, srcRemote to this remote at dstRemote in O(1) while preserving dir_anchor.
func (f *Fs) DirMove(ctx context.Context, src fs.Fs, srcRemote, dstRemote string) error {
	srcFs, ok := src.(*Fs)
	if !ok {
		return fs.ErrorCantDirMove
	}
	if !operations.Same(srcFs.chunkFs, f.chunkFs) || !operations.Same(srcFs.metaFs, f.metaFs) {
		return fs.ErrorCantDirMove
	}

	srcAbs := srcFs.absPath(strings.Trim(srcRemote, "/"))
	dstAbs := f.absPath(strings.Trim(dstRemote, "/"))
	if srcAbs == "" || dstAbs == "" {
		return fs.ErrorCantDirMove
	}
	if srcAbs == dstAbs {
		return fs.ErrorDirExists
	}
	if strings.HasPrefix(dstAbs, srcAbs+"/") {
		return fs.ErrorCantDirMove
	}

	srcParentPath, srcBase := splitParent(srcAbs)
	srcParentAnchor, err := f.resolveDirAnchor(ctx, srcParentPath)
	if err != nil {
		return err
	}
	srcRec, err := f.store.getRecord(ctx, srcParentAnchor, srcBase)
	if err != nil {
		return err
	}
	if srcRec == nil || srcRec.kind != kindDir {
		return fs.ErrorDirNotFound
	}

	dstParentPath, dstBase := splitParent(dstAbs)
	if dstParentAnchor, derr := f.resolveDirAnchor(ctx, dstParentPath); derr == nil {
		if existing, gerr := f.store.getRecord(ctx, dstParentAnchor, dstBase); gerr == nil && existing != nil {
			if existing.kind == kindDir {
				return fs.ErrorDirExists
			}
			return fs.ErrorIsFile
		}
	}

	dstParentAnchor, _, err := f.ensureDir(ctx, dstParentPath, time.Time{}, nil)
	if err != nil {
		return err
	}
	if dstSibs, serr := f.store.listAnchor(ctx, dstParentAnchor); serr == nil {
		for name, sib := range dstSibs {
			if name == dstBase {
				if sib.kind == kindDir {
					return fs.ErrorDirExists
				}
				return fs.ErrorIsFile
			}
			if sib.kind == kindDir && sib.anchor == srcRec.anchor && (dstParentAnchor != srcParentAnchor || name != srcBase) {
				return fs.ErrorCantDirMove
			}
		}
	}

	dstRec := srcRec.clone()
	dstRec.parentAnchor = dstParentAnchor
	dstRec.name = dstBase

	tomb := &indexRecord{
		parentAnchor: srcParentAnchor,
		name:         srcBase,
		kind:         kindTombstone,
		wasDir:       true,
		dirGen:       srcRec.dirGen,
	}

	return f.store.commitRecords(ctx, []*indexRecord{tomb, dstRec})
}

// Copy copies src to this remote at remote using server-side chunk copies with a fresh file_id.
func (f *Fs) Copy(ctx context.Context, src fs.Object, remote string) (fs.Object, error) {
	srcObj, ok := src.(*Object)
	if !ok {
		return nil, fs.ErrorCantCopy
	}
	if !operations.SameConfig(srcObj.fs.chunkFs, f.chunkFs) {
		return nil, fs.ErrorCantCopy
	}

	dstRel := strings.Trim(remote, "/")
	dstAbs := f.absPath(dstRel)
	dstParentPath, dstBase := splitParent(dstAbs)
	if dstBase == "" {
		return nil, fs.ErrorIsDir
	}
	dstParentAnchor, _, err := f.ensureDir(ctx, dstParentPath, time.Time{}, nil)
	if err != nil {
		return nil, err
	}
	oldDst, err := f.store.getRecord(ctx, dstParentAnchor, dstBase)
	if err != nil {
		return nil, err
	}
	if oldDst != nil && oldDst.kind == kindDir {
		return nil, fs.ErrorIsDir
	}

	newID, err := newFileID()
	if err != nil {
		return nil, err
	}

	// Apply metadata options when --metadata is active; otherwise preserve source mtime and extMetaID.
	modTime := srcObj.modTime
	extMetaID := srcObj.extMetaID
	if fs.GetConfig(ctx).Metadata {
		var merr error
		modTime, extMetaID, merr = f.resolvePutMetadata(ctx, src, fs.MetadataAsOpenOptions(ctx))
		if merr != nil {
			return nil, merr
		}
	} else if extMetaID != "" && !operations.Same(srcObj.fs.metaFs, f.metaFs) {
		meta, err := srcObj.fs.store.getExtMetadata(ctx, extMetaID)
		if err != nil {
			return nil, err
		}
		extMetaID, err = f.store.putExtMetadata(ctx, meta)
		if err != nil {
			return nil, err
		}
	}

	doChunkCopy := f.chunkFs.Features().Copy
	if doChunkCopy == nil {
		return nil, fs.ErrorCantCopy
	}
	totalChunks := numChunks(srcObj.size, srcObj.chunkSize)
	if totalChunks > 0 {
		g, gctx := errgroup.WithContext(ctx)
		sem := make(chan struct{}, f.opt.UploadConcurrency)
		for idx := range totalChunks {
			if idx%chunksPerDir == 0 {
				_ = f.chunkFs.Mkdir(gctx, chunkBucketDir(newID, idx))
			}
			select {
			case sem <- struct{}{}:
			case <-gctx.Done():
				_ = g.Wait()
				f.cleanupChunksBestEffort(ctx, newID)
				return nil, gctx.Err()
			}
			chunkIdx := idx
			g.Go(func() error {
				defer func() { <-sem }()
				srcChunk, err := srcObj.fs.chunkFs.NewObject(gctx, chunkObjectPath(srcObj.fileID, chunkIdx))
				if err != nil {
					return err
				}
				_, err = doChunkCopy(gctx, srcChunk, chunkObjectPath(newID, chunkIdx))
				return err
			})
		}
		if err := g.Wait(); err != nil {
			f.cleanupChunksBestEffort(ctx, newID)
			return nil, err
		}
	}

	// Re-read current source record to preserve extraTLV and latest metadata.
	var extraTLV []byte
	if srcRec, rerr := srcObj.fs.store.getRecord(ctx, srcObj.parentAnchor, srcObj.baseName); rerr == nil && srcRec != nil && len(srcRec.extraTLV) > 0 {
		extraTLV = append([]byte(nil), srcRec.extraTLV...)
	}

	rec := &indexRecord{
		parentAnchor: dstParentAnchor,
		name:         dstBase,
		kind:         kindChunkedFile,
		mtimeMs:      millisFromTime(modTime),
		fileID:       newID,
		size:         srcObj.size,
		chunkSize:    srcObj.chunkSize,
		extMetaID:    extMetaID,
		extraTLV:     extraTLV,
	}
	if err := f.store.commitRecords(ctx, []*indexRecord{rec}); err != nil {
		if totalChunks > 0 {
			f.cleanupChunksBestEffort(ctx, newID)
		}
		return nil, err
	}
	f.cleanupSupersededPayload(ctx, oldDst, newID)
	return f.recordToObject(dstRel, rec), nil
}

// Purge deletes dir and all its contents from the index in bounded batches,
// disconnecting the root entry first so visibility drops immediately.
func (f *Fs) Purge(ctx context.Context, dir string) error {
	rel := strings.Trim(dir, "/")
	abs := f.absPath(rel)

	var targetAnchor string
	if abs == "" {
		targetAnchor = rootAnchor
	} else {
		parentPath, baseName := splitParent(abs)
		parentAnchor, err := f.resolveDirAnchor(ctx, parentPath)
		if err != nil {
			return err
		}
		rec, err := f.store.getRecord(ctx, parentAnchor, baseName)
		if err != nil {
			return err
		}
		if rec == nil || rec.kind != kindDir {
			return fs.ErrorDirNotFound
		}
		targetAnchor = rec.anchor
		// Disconnect the purged directory entry immediately before walking large subtrees.
		entryTomb := &indexRecord{
			parentAnchor: parentAnchor,
			name:         baseName,
			kind:         kindTombstone,
			wasDir:       true,
			dirGen:       rec.dirGen,
		}
		if err := f.store.commitRecords(ctx, []*indexRecord{entryTomb}); err != nil {
			return err
		}
	}

	var batch []*indexRecord
	var chunkIDs []string
	flushBatch := func() error {
		if len(batch) == 0 {
			return nil
		}
		if err := f.store.commitRecords(ctx, batch); err != nil {
			return err
		}
		batch = batch[:0]
		return nil
	}

	queue := []string{targetAnchor}
	visited := map[string]struct{}{targetAnchor: {}}
	for len(queue) > 0 {
		a := queue[0]
		queue = queue[1:]
		recs, err := f.store.listAnchor(ctx, a)
		if err != nil {
			return err
		}
		for name, rec := range recs {
			batch = append(batch, &indexRecord{
				parentAnchor: a,
				name:         name,
				kind:         kindTombstone,
				wasDir:       rec.kind == kindDir,
				dirGen:       rec.dirGen,
			})
			switch rec.kind {
			case kindDir:
				if _, seen := visited[rec.anchor]; !seen {
					visited[rec.anchor] = struct{}{}
					queue = append(queue, rec.anchor)
				}
			case kindChunkedFile:
				if f.opt.EagerChunkDelete && rec.size > 0 && rec.fileID != "" {
					chunkIDs = append(chunkIDs, rec.fileID)
				}
			}
			if len(batch) >= purgeBatchSize {
				if err := flushBatch(); err != nil {
					return err
				}
			}
		}
	}

	if err := flushBatch(); err != nil {
		return err
	}

	if f.opt.EagerChunkDelete {
		for _, id := range chunkIDs {
			f.cleanupChunksBestEffort(ctx, id)
		}
	}
	return nil
}

// DirCacheFlush resets the index refresh timer so the next read re-lists meta_remote/idx.
func (f *Fs) DirCacheFlush() {
	f.store.flushCaches()
}

// About gets quota information from chunk_remote (or meta_remote as fallback).
func (f *Fs) About(ctx context.Context) (*fs.Usage, error) {
	if doAbout := f.chunkFs.Features().About; doAbout != nil {
		return doAbout(ctx)
	}
	if doAbout := f.metaFs.Features().About; doAbout != nil {
		return doAbout(ctx)
	}
	return nil, errors.New("not supported by underlying remote")
}

// Shutdown flushes any pending micro-batch and waits for background compaction to complete.
func (f *Fs) Shutdown(ctx context.Context) error {
	f.store.drainBatch()
	f.store.compactWG.Wait()
	return nil
}

// ------------------------------------------------------------
// Object interface methods
// ------------------------------------------------------------

// Fs returns the parent Fs.
func (o *Object) Fs() fs.Info {
	return o.fs
}

// String returns the remote path.
func (o *Object) String() string {
	if o == nil {
		return "<nil>"
	}
	return o.remote
}

// Remote returns the remote path.
func (o *Object) Remote() string {
	return o.remote
}

// ModTime returns the modification time of the object directly from the hot index record.
func (o *Object) ModTime(ctx context.Context) time.Time {
	return o.modTime
}

// Size returns the logical size of the object in bytes.
func (o *Object) Size() int64 {
	return o.size
}

// Storable reports whether this object can be stored.
func (o *Object) Storable() bool {
	return true
}

// Hash returns the selected checksum of the file (unsupported by chunkstore).
func (o *Object) Hash(ctx context.Context, ty hash.Type) (string, error) {
	return "", hash.ErrUnsupported
}

// ID returns the internal file_id of the object.
func (o *Object) ID() string {
	return o.fileID
}

// Metadata returns system (mtime) and lazily loaded custom metadata for this object.
func (o *Object) Metadata(ctx context.Context) (fs.Metadata, error) {
	meta := fs.Metadata{
		"mtime": o.modTime.UTC().Format(time.RFC3339Nano),
	}
	if o.extMetaID != "" {
		ext, err := o.fs.store.getExtMetadata(ctx, o.extMetaID)
		if err != nil {
			return nil, err
		}
		for k, v := range ext {
			if strings.ToLower(k) != "mtime" {
				meta[k] = v
			}
		}
	}
	return meta, nil
}

// resolveCurrentRecord re-resolves the object's current live record from its logical path
// so stale Object handles cannot resurrect moved/deleted files or roll back concurrent updates.
func (o *Object) resolveCurrentRecord(ctx context.Context) (*indexRecord, error) {
	abs := o.fs.absPath(strings.Trim(o.remote, "/"))
	parentPath, baseName := splitParent(abs)
	if baseName == "" {
		return nil, fs.ErrorObjectNotFound
	}
	parentAnchor, err := o.fs.resolveDirAnchor(ctx, parentPath)
	if err != nil {
		if errors.Is(err, fs.ErrorDirNotFound) {
			return nil, fs.ErrorObjectNotFound
		}
		return nil, err
	}
	cur, err := o.fs.store.getRecord(ctx, parentAnchor, baseName)
	if err != nil {
		return nil, err
	}
	if cur == nil || cur.kind != kindChunkedFile {
		return nil, fs.ErrorObjectNotFound
	}
	return cur, nil
}

// SetMetadata updates mtime and/or custom cold metadata for this object.
func (o *Object) SetMetadata(ctx context.Context, metadata fs.Metadata) error {
	cur, err := o.resolveCurrentRecord(ctx)
	if err != nil {
		return err
	}
	newModTime := timeFromMillis(cur.mtimeMs)
	if mtimeStr, ok := metadata["mtime"]; ok && mtimeStr != "" {
		t, err := time.Parse(time.RFC3339Nano, mtimeStr)
		if err != nil {
			return fmt.Errorf("invalid mtime metadata %q: %w", mtimeStr, err)
		}
		newModTime = t
	}
	extID, err := o.fs.store.putExtMetadata(ctx, metadata)
	if err != nil {
		return err
	}

	rec := cur.clone()
	rec.mtimeMs = millisFromTime(newModTime)
	rec.extMetaID = extID
	if err := o.fs.store.commitRecords(ctx, []*indexRecord{rec}); err != nil {
		return err
	}
	o.parentAnchor = rec.parentAnchor
	o.baseName = rec.name
	o.fileID = rec.fileID
	o.size = rec.size
	o.chunkSize = rec.chunkSize
	o.modTime = timeFromMillis(rec.mtimeMs)
	o.extMetaID = extID
	return nil
}

// SetModTime updates the object modification time without rewriting payload or cold metadata.
func (o *Object) SetModTime(ctx context.Context, t time.Time) error {
	cur, err := o.resolveCurrentRecord(ctx)
	if err != nil {
		return err
	}
	rec := cur.clone()
	rec.mtimeMs = millisFromTime(t)
	if err := o.fs.store.commitRecords(ctx, []*indexRecord{rec}); err != nil {
		return err
	}
	o.parentAnchor = rec.parentAnchor
	o.baseName = rec.name
	o.fileID = rec.fileID
	o.size = rec.size
	o.chunkSize = rec.chunkSize
	o.modTime = timeFromMillis(rec.mtimeMs)
	o.extMetaID = rec.extMetaID
	return nil
}

// Update replaces the contents of the object in place.
func (o *Object) Update(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) error {
	newObj, err := o.fs.put(ctx, in, o.remote, src, false, options...)
	if err != nil {
		return err
	}
	*o = *newObj
	return nil
}

// Remove deletes the object from the index, optionally cleaning up chunks if eager_chunk_delete is enabled.
func (o *Object) Remove(ctx context.Context) error {
	cur, err := o.resolveCurrentRecord(ctx)
	if err != nil {
		return err
	}
	tomb := &indexRecord{
		parentAnchor: cur.parentAnchor,
		name:         cur.name,
		kind:         kindTombstone,
		wasDir:       false,
	}
	if err := o.fs.store.commitRecords(ctx, []*indexRecord{tomb}); err != nil {
		return err
	}
	if o.fs.opt.EagerChunkDelete && cur.size > 0 && cur.fileID != "" {
		o.fs.cleanupChunksBestEffort(ctx, cur.fileID)
	}
	return nil
}

// Open opens the object for reading with O(1) random seek and sequential 1-chunk read-ahead.
func (o *Object) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	if o.size == 0 {
		return io.NopCloser(bytes.NewReader(nil)), nil
	}
	if o.chunkSize <= 0 {
		return nil, fmt.Errorf("corrupt object %q: invalid chunk_size %d", o.remote, o.chunkSize)
	}

	opts := make([]fs.OpenOption, len(options))
	copy(opts, options)
	fs.FixRangeOption(opts, o.size)

	start := int64(0)
	end := o.size - 1
	for _, option := range opts {
		switch x := option.(type) {
		case *fs.RangeOption:
			offset, limit := x.Decode(o.size)
			start = offset
			if limit >= 0 {
				end = start + limit - 1
			} else {
				end = o.size - 1
			}
		case *fs.SeekOption:
			start = x.Offset
			end = o.size - 1
		}
	}
	if end >= o.size {
		end = o.size - 1
	}
	if start < 0 {
		start = 0
	}
	if start >= o.size || start > end {
		return io.NopCloser(bytes.NewReader(nil)), nil
	}

	rctx, cancel := context.WithCancel(ctx)
	return &chunkReader{
		ctx:         rctx,
		cancel:      cancel,
		chunkFs:     o.fs.chunkFs,
		fileID:      o.fileID,
		fileSize:    o.size,
		chunkSize:   o.chunkSize,
		pos:         start,
		end:         end,
		curIdx:      -1,
		prefetchIdx: -1,
	}, nil
}

// ------------------------------------------------------------
// Directory interface methods
// ------------------------------------------------------------

// Fs returns the parent Fs.
func (d *Directory) Fs() fs.Info {
	return d.fs
}

// String returns the directory path.
func (d *Directory) String() string {
	if d == nil {
		return "<nil>"
	}
	return d.remote
}

// Remote returns the remote path of the directory.
func (d *Directory) Remote() string {
	return d.remote
}

// ModTime returns the directory modification time.
func (d *Directory) ModTime(ctx context.Context) time.Time {
	if !d.modTime.IsZero() {
		return d.modTime
	}
	return time.Time(fs.GetConfig(ctx).DefaultTime)
}

// Size returns -1 as directory size is unknown.
func (d *Directory) Size() int64 {
	return -1
}

// Items returns -1 as item count is not precomputed.
func (d *Directory) Items() int64 {
	return -1
}

// ID returns the directory anchor.
func (d *Directory) ID() string {
	return d.anchor
}

// Metadata returns system (mtime) and lazily loaded custom metadata for this directory.
func (d *Directory) Metadata(ctx context.Context) (fs.Metadata, error) {
	meta := fs.Metadata{
		"mtime": d.ModTime(ctx).UTC().Format(time.RFC3339Nano),
	}
	if d.extMetaID != "" {
		ext, err := d.fs.store.getExtMetadata(ctx, d.extMetaID)
		if err != nil {
			return nil, err
		}
		for k, v := range ext {
			if strings.ToLower(k) != "mtime" {
				meta[k] = v
			}
		}
	}
	return meta, nil
}

// resolveCurrentRecord re-resolves the directory's current live record from its logical path
// so stale Directory handles cannot resurrect moved or deleted directories.
func (d *Directory) resolveCurrentRecord(ctx context.Context) (*indexRecord, error) {
	absDir := d.fs.absPath(strings.Trim(d.remote, "/"))
	if absDir == "" {
		return nil, fs.ErrorDirNotFound
	}
	parentPath, baseName := splitParent(absDir)
	parentAnchor, err := d.fs.resolveDirAnchor(ctx, parentPath)
	if err != nil {
		return nil, err
	}
	cur, err := d.fs.store.getRecord(ctx, parentAnchor, baseName)
	if err != nil {
		return nil, err
	}
	if cur == nil || cur.kind != kindDir {
		return nil, fs.ErrorDirNotFound
	}
	return cur, nil
}

// SetMetadata applies mtime and custom cold metadata to this directory.
func (d *Directory) SetMetadata(ctx context.Context, metadata fs.Metadata) error {
	cur, err := d.resolveCurrentRecord(ctx)
	if err != nil {
		return err
	}
	newModTime := timeFromMillis(cur.mtimeMs)
	if mtimeStr, ok := metadata["mtime"]; ok && mtimeStr != "" {
		t, err := time.Parse(time.RFC3339Nano, mtimeStr)
		if err != nil {
			return fmt.Errorf("invalid mtime metadata %q: %w", mtimeStr, err)
		}
		newModTime = t
	}
	extID, err := d.fs.store.putExtMetadata(ctx, metadata)
	if err != nil {
		return err
	}
	rec := cur.clone()
	rec.mtimeMs = millisFromTime(newModTime)
	rec.extMetaID = extID
	if err := d.fs.store.commitRecords(ctx, []*indexRecord{rec}); err != nil {
		return err
	}
	d.parentAnchor = rec.parentAnchor
	d.baseName = rec.name
	d.anchor = rec.anchor
	d.modTime = timeFromMillis(rec.mtimeMs)
	d.extMetaID = extID
	return nil
}

// SetModTime updates the directory modification time in the index.
func (d *Directory) SetModTime(ctx context.Context, t time.Time) error {
	cur, err := d.resolveCurrentRecord(ctx)
	if err != nil {
		return err
	}
	rec := cur.clone()
	rec.mtimeMs = millisFromTime(t)
	if err := d.fs.store.commitRecords(ctx, []*indexRecord{rec}); err != nil {
		return err
	}
	d.parentAnchor = rec.parentAnchor
	d.baseName = rec.name
	d.anchor = rec.anchor
	d.modTime = timeFromMillis(rec.mtimeMs)
	d.extMetaID = rec.extMetaID
	return nil
}

// Check interfaces are satisfied.
var (
	_ fs.Fs              = (*Fs)(nil)
	_ fs.Purger          = (*Fs)(nil)
	_ fs.Copier          = (*Fs)(nil)
	_ fs.Mover           = (*Fs)(nil)
	_ fs.DirMover        = (*Fs)(nil)
	_ fs.MkdirMetadataer = (*Fs)(nil)
	_ fs.ChangeNotifier  = (*Fs)(nil)
	_ fs.DirSetModTimer  = (*Fs)(nil)
	_ fs.DirCacheFlusher = (*Fs)(nil)
	_ fs.PutStreamer     = (*Fs)(nil)
	_ fs.ListRer         = (*Fs)(nil)
	_ fs.Abouter         = (*Fs)(nil)
	_ fs.Commander       = (*Fs)(nil)
	_ fs.Shutdowner      = (*Fs)(nil)
	_ fs.Object          = (*Object)(nil)
	_ fs.IDer            = (*Object)(nil)
	_ fs.Metadataer      = (*Object)(nil)
	_ fs.SetMetadataer   = (*Object)(nil)
	_ fs.Directory       = (*Directory)(nil)
	_ fs.Metadataer      = (*Directory)(nil)
	_ fs.SetMetadataer   = (*Directory)(nil)
	_ fs.SetModTimer     = (*Directory)(nil)
	_ fs.RangeSeeker     = (*chunkReader)(nil)
)
