---
title: "Chunkstore"
description: "Split metadata and chunked data storage overlay"
versionIntroduced: "v1.76"
---

# Chunkstore

The `chunkstore` overlay backend separates filesystem metadata (`meta_remote`)
from chunked file payloads (`chunk_remote`), using a pure-Go (zero-CGO),
lock-free multi-writer Epoch index with range-readable SSTables.

Key capabilities include:

- **Split or single-remote storage**: store metadata and chunk data under two
  prefixes on one remote, or across different backends (for example, fast
  metadata on S3/R2/Local SSD and bulk chunks on high-capacity object or cloud
  storage).
- **No 255-byte filename limit**: logical filenames are stored inside indexed
  SSTables while all physical objects in `meta_remote` use ASCII names of at
  most 48 bytes. Layering `crypt` over `chunkstore` handles 255-byte original
  filenames (which encrypt to 342-410+ bytes) on any range-capable backend.
- **Lock-free concurrent writers**: requires no external database and no
  backend CAS/locking; concurrent writers commit immutable incremental SSTables
  and converge deterministically via Last-Write-Wins (LWW).
- **Fast cold start and subdirectory mounts**: mounting a subdirectory of a
  multi-million-file repository only fetches the SSTable footer, index/bloom
  metadata, and the targeted 64 KiB data blocks via HTTP byte-range reads.
- **Millisecond timestamps and lazy custom metadata**: file and directory
  modification times (`1ms` precision) are stored inline in the index
  (`SlowModTime = false`, zero per-object `HEAD` requests), while arbitrary
  custom `fs.Metadata` is stored lazily in `meta_remote/ext/`.
- **Fast server-side operations and `ChangeNotify`**: O(1) atomic `Move` and
  `DirMove`, concurrent chunk `Copy`, streaming `PutStream`, O(1) `RangeSeek`
  with 1-chunk read-ahead, and zero-double-write `ChangeNotify` driven directly
  by newly committed incremental index SSTables.

## Configuration

`chunkstore` supports two deployment modes:

- **Single-remote split**: set `remote = s3:bucket/vault`; rclone
  automatically maps metadata to `<remote>/meta` and chunks to
  `<remote>/chunks`.
- **Heterogeneous split**: set `meta_remote` and `chunk_remote` independently
  (these take precedence over `remote`).

`meta_remote` and `chunk_remote` must not refer to the chunkstore remote itself
and must not overlap or contain each other.

### Example configuration (with `crypt`)

Stacking `crypt` on top of `chunkstore` is the recommended way to encrypt
content and filenames while preserving range reads, `ChangeNotify`, and long
filenames:

```ini
[my-split]
type = chunkstore
meta_remote = r2-meta:my-meta-bucket/vault1
chunk_remote = s3-chunks:my-data-bucket/vault1
chunk_size = 4M

[my-vault]
type = crypt
remote = my-split:
filename_encryption = standard
password = ...
password2 = ...
```

### Backend requirements for `meta_remote`

`meta_remote` must support **absolute byte-range reads** (`fs.RangeOption` with
explicit `Start`/`End`) and **strong Read-After-Write / List-After-Write
consistency** (such as S3, Cloudflare R2, GCS, Azure Blob, MinIO, or Local).

To verify range-read support safely (including on read-only mounts, without
creating and deleting temporary probe files on every run), `chunkstore` uses a
static, immutable 64-byte format marker at `<meta_remote>/idx/_format`:

- On existing repositories, opening performs zero `PUT` and zero `DELETE` calls
  and issues a single absolute range read (`Start: 48, End: 63`), verifying the
  exact byte length (16 bytes), tail magic, pattern, and `CRC32C`.
- On a new empty repository, `idx/_format` is written idempotently with fixed
  deterministic bytes before running the same range check.
- Backends or proxies that reject `RangeOption` or silently return a full
  `200 OK` body fail immediately on startup.
- At runtime, every SSTable block read also enforces exact response length and
  block-level `CRC32C` verification.

## Storage layout

### `meta_remote` layout

All physical filenames under `meta_remote` are plain ASCII of at most 48 bytes.
`meta_remote` stores only index SSTables (`idx/`) and optional cold custom
metadata (`ext/`); no file payload data is stored here, and 0-byte files create
no chunks.

```text
<meta_remote>/
  idx/
    _format                                              # 64B static format header & range probe
    e~00000001~0n4x8k100~a7k9m2                          # 0-byte epoch boundary marker
    n~00000001~0n4x8k100~k9p2x4                          # immutable incremental SSTable
    xs~00000000~0n4x8k500~m3q8v1                         # single-epoch compacted SSTable
    xr~00000000~00000005~0n4x8ka00~p8w2z9                # range-compacted SSTable (<= 32 MiB)
    xr~00000000~00000005~0n4x8ka00~p8w2z9~0000~0004      # sharded range-compacted SSTable
  ext/                                                   # created only when custom metadata is set
    <meta_id[0:2]>/
      <meta_id:16>                                       # immutable zstd-compressed metadata blob
```

Every `idx/` filename embeds a 9-character base36 millisecond timestamp so
refreshing, `ChangeNotify`, and compaction parse `kind`, `epoch`, timestamp,
and size from a single `List("idx/")` with zero `HEAD` / `ModTime()` requests.

### `chunk_remote` layout

Physical file chunks are grouped by a random 16-character base36 `file_id`
using two-level bucketing (up to 256 chunks per bucket directory):

```text
<chunk_remote>/
  <file_id[0:2]>/                  # level-1 prefix bucket (1,296 buckets)
    <file_id:16>/                  # per-file directory
      <bucket:04x>/                # level-2 bucket: idx / 256 (<= 256 chunks)
        <idx:06d>                  # physical chunk (final chunk <= chunk_size)
```

## How it works

### Logical anchor tree and SSTable format (`CSST v1`)

Directories are decoupled from physical paths via 16-byte lowercase base36
anchors (the root directory uses `0000000000000000`). Non-root anchors are
derived with SHA-256 and recorded with global anchor claims plus per-directory
generation counters (`dir_gen`) on tombstones so recreating a moved or deleted
directory name never resurrects orphaned children.

SSTable keys are sorted lexicographically by:

```text
<parent_anchor:16B ASCII> + 0x00 + <name:UTF-8 bytes>
```

Direct children of a directory are therefore physically contiguous, so
`List(dir)` scans `[anchor + "\x00", anchor + "\x01")` and `NewObject` performs
a point lookup for `anchor + "\x00" + name`.

Each record includes a compact varint header (`write_ts_ms`, 8-byte `op_id`,
`kind`, `flags`) followed by hot payload fields (`mtime_ms`, `anchor`/`dir_gen`
or `file_id`/`size`/`chunk_size`, optional `ext_meta_id`, and forward-compatible
TLV). Conflicts are resolved deterministically by `(write_ts_ms, op_id)` using a
repository-level hybrid logical clock (`max(now, maxObserved + 1)`), decoupling
write ordering from user-modifiable file `mtime`.

Each immutable SSTable contains prefix-compressed, zstd-compressed ~64 KiB data
blocks, a Bloom filter (~10 bits/key, ~1% false positive rate), a
zstd-compressed block index, and a 64-byte footer with `CRC32C` checksums on
every section.

### Adaptive reads and local immutable caching

- **Small SSTables (`<= 256 KiB`, most `n~` deltas)**: fetched in a single full
  `GET` and cached locally.
- **Large SSTables (`> 256 KiB`, compacted `xs~` / `xr~`)**: opened with a
  single absolute tail range `GET` (`min(size, 256 KiB)`) that typically fetches
  the footer, block index, and Bloom filter in one round trip. Point lookups
  short-circuit via the Bloom filter (0 data block reads on miss); directory
  listings read only the intersecting 64 KiB data blocks on demand.
- **Two-tier local cache**: because `idx/` and `ext/` blobs are immutable, local
  caches never go stale. An in-process L1 memory LRU (`index_mem_cache_size`,
  default `64 MiB`, shared across sub-roots of the same `meta_remote` via
  `weak.Pointer`) sits above an L2 disk cache (`index_cache_dir`,
  `index_cache_size`, default `256 MiB`; set `index_cache_dir = "off"` or
  `index_cache_size = 0` to disable).

### Lock-free Epoch protocol and compaction

1. **Crash-safe commits**: uploads stream physical chunks to `chunk_remote`
   (and optional cold metadata to `meta_remote/ext/`) before atomically writing
   an immutable delta `n~<epoch>~<ts>~<rand6>`. On failure, newly created chunks
   are cleaned up best-effort and no `n~` is written. Optional micro-batching
   (`write_batch_window`) coalesces concurrent commits into a single `n~`.
2. **Epoch advancement and settling**: when uncompacted `n~` files in the
   current epoch reach `epoch_advance_count` (default `20`) or
   `epoch_advance_size` (default `10 MiB`) after at least `10s`, any client may
   idempotently write an `e~<epoch+1>` marker. An epoch `E` becomes settled for
   compaction only when `E <= currentEpoch - 2` and `e~(E+1)` is older than
   `epoch_settle_time` (default `5m`).
3. **Two-level streaming compaction**: when `auto_compact` is enabled (default
   `true`), L1 compaction merges a settled epoch's `n~` files into `xs~E` using
   bounded-memory k-way merge; L2 compaction merges `xs~` and prior `xr~` sets
   (once 6 or more accumulate) into 32 MiB-sharded `xr~00000000~<to>` sets.
   Tombstones are dropped only during full-history L2 compaction once older than
   24 hours. Superseded index blobs are removed only after their replacement has
   existed for at least 10 minutes (`compaction_grace_period`).
4. **Steady-state active view**: regardless of total file count, the active
   SSTable set stays compact (typically 1 `xr~` group + 0-5 `xs~` + 0-20 `n~`),
   and any late-arriving `n~` newer than a covering `xs~`/`xr~` remains included
   in LWW merges so slow writers are never silently hidden.

### File operations and `ChangeNotify`

- **Timestamps and metadata**: `Precision()` is `1ms` (`SlowModTime = false`)
  and `CanHaveEmptyDirectories`, `ReadMetadata`, `WriteMetadata`,
  `ReadDirMetadata`, `WriteDirMetadata`, and `WriteDirSetModTime` are
  supported. Updating only `mtime` writes a tiny hot record; custom metadata
  writes an immutable `ext/` blob and updates the pointer.
- **Reads**: 0-byte files return immediately with 0 chunk requests; chunked
  files support `RangeOption`, `SeekOption`, O(1) `fs.RangeSeeker`, and 1-chunk
  sequential read-ahead.
- **Server-side operations**: `Move` and `DirMove` within the same repository
  are single-delta O(1) atomic commits with zero chunk copying. `Copy`
  allocates a new `file_id` and copies chunks concurrently using
  `upload_concurrency` (reusing immutable `ext/` blobs where possible). `Purge`
  commits the target directory tombstone first, then tombstones descendants in
  batches of 4,096.
- **Zero-double-write `ChangeNotify`**: when `change_notify` is enabled
  (default `true`), polling lists `meta_remote/idx/` (0 `GET`s when idle),
  scans newly arrived `n~` deltas, filters changes to the mounted subtree, and
  falls back to a full refresh if epochs advanced past the cursor or a delta
  cannot be read.

## Management commands

`chunkstore` provides backend maintenance commands via `rclone backend`:

### Compact index (`compact`)

Advance the active epoch (with `force=true`) and run L1/L2 compaction on
settled epochs immediately:

```console
rclone backend compact my-split:
rclone backend compact my-split: -o force=true
```

Outputs a JSON summary of active SSTable counts and sizes before and after
compaction.

### Garbage collection (`gc`)

Reclaim superseded index blobs, unreferenced cold metadata blobs in `ext/`, and
orphan chunk directories in `chunk_remote` older than `grace-period` (default
`24h`):

```console
rclone backend gc my-split: -o dry-run=true
rclone backend gc my-split: -o grace-period=24h -o skip-chunks=true --checkers 16
```

`gc` walks the reachable tree from the root anchor, checks ages against
`grace-period` to protect concurrent in-flight operations, and returns a JSON
report (`dry_run`, `active_dirs`, `active_files`, `cleaned_index_blobs`,
`cleaned_orphan_ext_meta`, `cleaned_orphan_chunks`).

## Limitations

- `meta_remote` must support absolute byte-range reads and strong
  Read-After-Write / List-After-Write consistency.
- `chunkstore` does not provide built-in encryption; layer `crypt` on top of
  `chunkstore` when encryption is required.
- Chunks are keyed by per-file `file_id` rather than content hashes, so
  identical files are not deduplicated across files.
- `chunkstore` does not advertise file content hashes (each SSTable block is
  checksummed with `CRC32C`; wrap with `crypt` or `hasher` if end-to-end object
  hashes are needed).
- By default (`eager_chunk_delete = false`), overwritten or removed chunks are
  kept until `rclone backend gc` reclaims them after `grace-period`, protecting
  concurrent readers, copies, and multi-writer convergence. Enable
  `eager_chunk_delete = true` only in single-writer setups where immediate space
  reclamation is required.

<!-- autogenerated options start - DO NOT EDIT - instead edit fs.RegInfo in backend/chunkstore/chunkstore.go and run make backenddocs to verify --> <!-- markdownlint-disable-line line-length -->
<!-- autogenerated options stop -->
