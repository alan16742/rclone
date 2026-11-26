---
title: "Ondemand"
description: "Cross-platform on-demand bidirectional cloud sync in rclone"
versionIntroduced: "v1.76"
---

# Ondemand

`rclone ondemand` is an **experimental** command for cross-platform, on-demand
bidirectional synchronization with offline read and write support.

Instead of downloading an entire remote upfront (like `rclone bisync`) or
layering a VFS cache over a remote mount (like `rclone mount`),
`rclone ondemand` combines a platform-independent three-way sync engine with
native OS placeholder frontends:

- **Windows (amd64 / arm64)**: native Windows Cloud Filter API (CFAPI) over
  NTFS with file-level (`FULL`) on-demand hydration and Explorer integration.
- **Linux**: FUSE overlay (`hanwen/go-fuse/v2`) backed by an inode-based sparse
  local store, zero-copy CoW upload snapshots, and automatic LRU dehydration.
- **macOS (planned)**: reuses the same local store, CoW snapshots, NFC/NFD path
  keys, and `ctl.sock` control plane (evaluating macFUSE FSKit on macOS 15.4+
  first, with local stateless NFSv3 as a fallback).

It works with any standard rclone backend (OneDrive, Google Drive, S3, WebDAV,
Crypt, etc.) without backend-specific changes, and honors global flags such as
`--transfers`, `--bwlimit`, `--multi-thread-*`, and `--filter`.

## Getting started {#getting-started}

1. Configure your remote with `rclone config` and verify it works with
   `rclone ls`.
2. Choose a local sync root directory:
   - On **Windows**, use a directory on an NTFS volume.
   - On **Linux**, use an empty directory (or a path that does not yet exist;
     rclone creates it).
3. Start `rclone ondemand` in the foreground:

```console
rclone ondemand remote:path/to/files /path/to/local/syncroot
```

Press `Ctrl+C` (or send `SIGINT`/`SIGTERM`) to stop cleanly. Stopping
disconnects or unmounts the sync root while preserving the sync root
registration, placeholders, hydrated data, and state database on disk.

For automatic startup at login, run `rclone ondemand` under your platform's
service manager (such as systemd on Linux or Windows Task Scheduler on Windows).
On Linux, `rclone ondemand` sends `sd_notify` readiness and stopping signals
once the sync root is mounted and watching, so systemd `Type=notify` units can
track mount readiness directly.

### Offline-first startup and lazy reconnection

In continuous mode, startup makes zero network requests:

1. Rclone validates the remote configuration locally via `fs.ConfigFs` (and
   prompts immediately for a configuration password if `rclone.conf` is
   encrypted).
2. The sync root is registered and connected/mounted immediately, and the local
   control socket (`ctl.sock` on Unix) starts serving right away.
3. The remote backend is instantiated lazily on the first remote operation. If
   the host is offline, previously hydrated files and byte ranges remain
   readable, and new files, full-overwrite (`O_TRUNC`) writes, renames, and
   deletes work offline. Reading unhydrated holes fails fast instead of hanging.
4. When the initial reconciliation fails due to connectivity, rclone retries
   with exponential backoff (`2s` up to `5m`). Once connected, `ChangeNotify`
   and remote case-sensitivity detection attach automatically and offline
   changes are merged and uploaded.

### Single-pass mode (`--once`)

Pass `--once` to run a single online reconciliation pass and exit without
mounting FUSE or waiting for `--write-back`:

```console
rclone ondemand remote:path/to/files /path/to/local/syncroot --once
```

## Subcommands and control plane

| Command | Purpose | Behavior |
| :--- | :--- | :--- |
| `rclone ondemand <remote:path> <local-path>` | Run foreground on-demand sync | Offline-first startup and lazy reconnect; creates private `0600` `ctl.sock` on Unix; clean exit preserves local data and ledgers. |
| `rclone ondemand status <local-path>` | Show sync root status | Supports `--json`. On Unix, connects to `ctl.sock` for live status (no `--rc` needed) and falls back to read-only `state.db` when stopped. |
| `rclone ondemand free <local-path> [relative-file]` | Dehydrate clean files to free local space | On Unix, prefers `ctl.sock` for O(1) in-memory eviction, falling back to live xattr or offline `local.db`; on Windows, dehydrates via CFAPI. |
| `rclone ondemand hydrate <local-path> <relative-file>` | Download all missing bytes of a file | Connects to the running instance via `ctl.sock` (or use `rclone rc ondemand/hydrate`) to materialize the full file for offline use. |
| `rclone ondemand unregister <local-path>` | Safely detach a sync root | Refuses if unsynced dirty files or unhydrated placeholders exist unless `--force` is given. Never deletes remote data; unregisters the root and removes `<state-dir>`. |

### Local control socket and RC API

On Unix platforms, `rclone ondemand` listens on a private `0600` Unix domain
socket at `<state-dir>/ctl.sock` (removed on clean exit) exposing `/status`,
`/free`, `/hydrate`, and `/pin` for the current sync root only. Global RC is not
enabled by default.

When started with `--rc`, rclone also exposes the following [RC](/rc/)
endpoints:

- `ondemand/status` - live status snapshot (or offline summary from `state.db`)
- `ondemand/free` - dehydrate a clean synchronized file (`rel_path`)
- `ondemand/hydrate` - hydrate a placeholder file (`rel_path`)

## How it works

### Three-way synchronization and conflicts

The sync engine maintains a three-way planner comparing `Base` (last converged
state in `state.db`), `Local`, and `Remote`:

| Local vs `Base` | Remote vs `Base` | Action |
| :--- | :--- | :--- |
| Unchanged | Unchanged | No action |
| Unchanged | Added / Modified | Batch-create or refresh local placeholders (does not auto-download unless pinned) |
| Added / Modified | Unchanged | Upload (dehydrated mtime-only changes use `SetModTime`; symlinks map to `.rclonelink`), verify fence, mark `InSync`, update `Base` |
| Deleted | Unchanged | Re-check `RemoteRev` before removing remote object (directories only use `Rmdir` on empty dirs, never `Purge`), remove `Base` |
| Unchanged | Deleted | Remove local item if clean placeholder or clean file, remove `Base` |
| Modified | Modified | Run zero-download verification first; if contents differ, rename local copy to a deterministic conflict name (e.g. `report (conflict 20261205-120000).docx`) and project remote version at the original path |
| Deleted | Modified | **Modification wins**: preserve remote modification, re-project placeholder, update `Base` |
| Modified | Deleted | **Modification wins**: preserve local modification, re-upload, update `Base` |
| Renamed (same ID) | Unchanged | Propagate `Move` / `DirMove` to the other side (atomic `Base` subtree migration when `DirMove` is supported) |
| Independent create / rename collision | Both sides | Keep both copies; local item receives a deterministic conflict suffix |

### Incremental scheduling and concurrency

1. **Local changes**: filesystem events are debounced for `500ms`. On Linux,
   if the watch channel overflows, the engine drains the persistent `usnlog`
   cursor so no changed paths are lost. When 64 or fewer paths are dirty, the
   engine performs targeted remote `Lookup` calls (and `ListSubtree` for deleted
   directories) without a full remote listing; above 64 paths (or while
   `ResyncPending` is set), it falls back to a full `SyncOnce`.
2. **Remote notifications**: when the backend supports `ChangeNotify`, remote
   change notifications trigger targeted `Lookup` / `ListSubtree` updates and
   full reconciliation is relaxed to `max(--poll-interval, 1h)`.
3. **Periodic full reconciliation**: runs every `--poll-interval` (default
   `1m`; set `0` to disable periodic polling). If a full listing fails, the
   pass aborts immediately so deletions are never inferred from an incomplete
   listing.
4. **Concurrency and freshness**: placeholder creations are committed in
   batches. Uploads, moves, deletes, and hydrations share the `--transfers`
   concurrency limit and report through rclone's transfer statistics
   (`--bwlimit`). Recent remote writes record their prior revision (`prevRev`)
   for a `30s` grace period to ignore stale listings on eventually consistent
   backends without blocking newer updates from other clients.

### Zero-download reconciliation and `--resync`

When recovering from a corrupt `state.db` (automatically backed up as
`state.db.corrupt-<timestamp>`), rebinding a root, or running with `--resync`,
matching files converge without downloading cloud data through a four-tier
funnel:

1. **Tier 1 (O(1), zero disk read)**: compare the persisted `SyncStamp` (stored
   in NTFS ADS `file:rclone.ondemand` on Windows, or in `local.db` on Linux)
   checking `remote`, `remote_rev`, `file_id`, `size`, and `mtime_ns`.
2. **Tier 2 (O(1), zero disk read)**: same `size` and matching modification time
   within the backend's precision window.
3. **Tier 3 (same-size collisions only)**: verify local content hash against the
   remote hash (fetching a single-file hash on `SlowHash` backends, or a
   single-file `ModTime` when no standard hash is available and listings omit
   timestamps).
4. **Tier 4 (fallback)**: preserve both versions with a conflict copy, unless
   `--resync-size-only` is specified to treat same-path, same-size files as
   identical without hashing.

### Crash consistency and dual ledgers

`state.db` (three-way sync baseline) and `local.db` (Linux local filesystem
metadata) are stored separately so rebuilding or recovering `state.db` with
`--resync` never discards unsynced local modifications or hydrated data:

- **Upload convergence order**: `MarkInSyncWithStamp` is committed atomically in
  `local.db` before `PutBase` updates `state.db`. After a crash between the two
  writes, the next pass matches Tier 1 `SyncStamp` in O(1) and restores `Base`
  with zero downloads and zero conflict copies.
- **Local write durability**: the initial `clean -> dirty` transition commits
  synchronously; subsequent writes batch on `Flush`, `Fsync`, `Release`, or a
  1-second group-commit timer, and sizes reconcile from backing files on
  restart.
- **Delete and dehydrate guards**: local removal refuses files with active
  writers or in-flight hydrations; dehydration refuses dirty files and files
  with any open handle (including read-only opens and `mmap`).

### Path normalization and case sensitivity

Effective case folding is the union of local and remote behavior:

```text
foldCase = localCaseInsensitive || remoteCaseInsensitive
```

Once connected to the remote, `remoteCaseInsensitive` is persisted in `state.db`
and `local.db` so offline restarts preserve the same rules. Path keys apply
Unicode NFC normalization (for cross-platform compatibility with macOS APFS
NFD). On Linux, when syncing a case-insensitive remote (such as OneDrive,
Dropbox, or SMB), `Create` and `Rename` reject case-only collisions with
`EEXIST`.

## Platform details

### Windows (CFAPI)

- Registers a native Windows Cloud Filter sync root directly on an existing NTFS
  directory, with Explorer navigation pane integration (use `--volname` to set
  a custom display name, or pass `--no-shell` to skip shell registration).
- Uses `CF_HYDRATION_POLICY_FULL` (whole-file on-demand hydration with
  multi-threaded downloads) to avoid Windows progressive-streaming kernel edge
  cases.
- Watches local changes with `ReadDirectoryChangesW` and converges directory
  `InSync` state bottom-up so Explorer icons stay accurate.
- Takes an exclusive oplock snapshot into `<state-dir>/tmp` (bounded by
  `--transfer-buffer-max`), verifies `FileID` and `USN` after upload, marks the
  placeholder `InSync`, and writes the `SyncStamp` to NTFS alternate data stream
  `file:rclone.ondemand`.

### Linux (FUSE overlay)

#### State directory layout

By default, state is stored under rclone's cache directory at
`<cache-dir>/ondemand/<name>-<hash>` (override with `--state-dir`):

```text
<state-dir>/
  state.lock        # Per-root process flock preventing concurrent instances
  ctl.sock          # Private 0600 Unix control socket (present while running)
  state.db          # Sync engine three-way ledger (meta / base / index)
  local.db          # FUSE local filesystem ledger (meta / items / dirents / ranges / usnlog)
  data/             # Sparse backing files named by FileID (ino-<N> or ino-<N>-g<G>)
  tmp/              # Temporary full-file fetch staging (bounded by --transfer-buffer-max)
```

`local.db` separates `items`, `dirents`, `ranges`, and `usnlog` (capped at
50,000 entries), making file and directory renames O(1) regardless of subtree
size. Both `state.db` and `local.db` serve steady-state lookups through bounded
in-memory LRU caches backed by bbolt (keeping only open, dirty, or active items
pinned in RAM), and full syncs stream remote/local entries in bounded batches.
Each cache holds up to `--dir-cache-entries` items (default `8192`),
trading memory for fewer database lookups.
Open-unlinked files stay readable and writable until the last handle closes,
and orphan backing files are cleaned up on startup.

#### Chunked hydration and verification

- A 30-second short-TTL `fs.Object` cache (also bounded by
  `--dir-cache-entries`) avoids per-chunk `NewObject` round trips and
  invalidates automatically on writes, deletes, moves, and `ChangeNotify`
  events.
- Chunk fetches deduplicate per `(ino, usn, chunkIdx)` without holding the
  per-file write lock across network I/O, allowing concurrent reads of already
  hydrated regions and parallel downloads of distinct chunks.
- Sequential reads adaptively expand the readahead window from `--chunk-size`
  (default `1Mi`) up to `16Mi`, merging adjacent missing chunks into a single
  range request.
- Backends or proxies that ignore HTTP `Range` headers and return the full
  object are detected automatically and fall back seamlessly to whole-file
  hydration.
- Once chunked hydration completes every byte of a file, the engine verifies the
  assembled file against the remote hash (or re-checks `RemoteRev` and `Size`
  for hashless backends). A mismatch immediately dehydrates and schedules a
  refresh; a passing check records `SyncStamp`.

#### CoW upload snapshots and automatic LRU eviction

- Uploads pin the current backing file (`sealedRef`) and stream directly with
  zero copy. If the file is modified or truncated during upload, a new backing
  generation (`ino-<N>-g<G>`) is forked via `FICLONE` on CoW filesystems (btrfs,
  xfs) or copied otherwise; the newer version stays dirty while the sealed
  snapshot cleans up after upload.
- By default, uploads wait until write handles close (`openWriters == 0`). Set
  `--write-back-max` to a non-zero duration to snapshot and upload files kept
  open for writing after a quiet period.
- Automatic LRU dehydration runs asynchronously after hydration, periodically
  every `--cache-poll-interval` (default `1m`) when `--cache-max-age` or
  `--cache-min-free-space` is set, and synchronously on `ENOSPC`. It evicts
  clean, unpinned, idle files that exceed `--cache-max-age` (default `0`,
  disabled; access timestamps persist across restarts) or exceed
  `--cache-max-size` (default `10Gi`; `0` or `off` disables) and
  `--cache-min-free-space` (default `0`, disabled).

#### Extended attributes

| Extended attribute | Access | Description |
| :--- | :--- | :--- |
| `user.rclone.status` | Read-only | `placeholder`, `partial`, `hydrated`, `dirty`, or `synced` |
| `user.rclone.pin` | Read/write | `pinned`, `unpinned`, `unspecified`, or `excluded` |
| `user.rclone.ondisk` | Read-only | Bytes currently materialized on local disk |
| `user.rclone.hydrated` | Read-only | `true` or `false` |
| `user.rclone.action` | Write-only | `dehydrate` or `free` (synchronous); `hydrate` (queued asynchronously) |

#### POSIX coverage and permissions

The Linux FUSE frontend supports regular files, directories, `rename(2)` with
`RENAME_NOREPLACE`, `open-unlinked`, symlinks (`--links` mapped to
`.rclonelink`), `fsync`, `flush`, `utimens`, and `chmod`. It uses
`FOPEN_KEEP_CACHE` with 10-second entry/attribute timeouts and a bounded
invalidation queue (1,024 events) that self-heals on overflow by invalidating
all registered nodes.

Hard links (`link`), `mknod`, `fallocate`, and `copy_file_range` return
`ENOTSUP`; `RENAME_EXCHANGE` and `RENAME_WHITEOUT` return `EINVAL`. Enabling
`--allow-other` or `--allow-root` (mutually exclusive) automatically enables
`default_permissions`. Use `--uid`, `--gid`, `--dir-perms`, `--file-perms`,
`--link-perms`, and `--umask` to configure ownership and default permissions
for newly projected remote placeholders without overriding local `chmod`
changes. `--devname` overrides the FUSE device name (default `remote:path`),
and `--allow-idmap` enables Linux 6.12+ id-mapped mounts.

## Options overview

Run `rclone ondemand --help` (or see the
[command reference](/commands/rclone_ondemand/)) for the full list of flags.
Key command-specific options include:

- **Sync scheduling**: `--poll-interval` (default `1m`, `0` disables),
  `--write-back` (default `5s`), `--write-back-max` (default `0`), `--once`,
  `--resync`, `--resync-size-only`, `--links`.
- **Storage and cache**: `--state-dir`, `--cache-max-size` (default `10Gi`,
  `0`/`off` disables), `--cache-max-age` (default `0`, FUSE),
  `--cache-poll-interval` (default `1m`, FUSE), `--cache-min-free-space`
  (default `0`), `--dir-cache-entries` (default `8192`),
  `--transfer-buffer-max` (default `10Gi`), `--chunk-size` (default `1Mi`, Linux
  FUSE).
- **FUSE identity and permissions (Linux)**: `--devname` (default
  `remote:path`), `--allow-other`, `--allow-root`, `--allow-idmap`, `--uid`,
  `--gid`, `--dir-perms` (default `755`), `--file-perms` (default `644`),
  `--link-perms` (default `777`), `--umask` (default `000`), `--debug-fuse`.
- **Windows shell**: `--volname`, `--no-shell`.

Global rclone flags that apply directly include `--transfers`,
`--multi-thread-*`, `--bwlimit`, `--include`/`--exclude`/`--filter` (applied to
both remote listings and local uploads), and `--rc`.

## Limitations and non-goals {#limitations}

- **Full-tree placeholder projection**: steady-state RAM is bounded by fixed
  LRU caches over `state.db` and `local.db` and full syncs stream in batches,
  but `ondemand` still projects the entire remote tree without lazy directory
  loading. On-disk database size and full-scan duration therefore scale with
  total tracked entries, making `ondemand` best suited for active working trees
  rather than multi-million-file cold archives.
- **No offline partial modification of unhydrated files**: non-truncating
  partial `WriteAt` or non-zero `Truncate` on an unhydrated placeholder must
  materialize required bytes first and returns `EIO` while offline, preventing
  corrupt partial dirty states.
- **POSIX subset on Linux**: hard links, device nodes (`mknod`), `fallocate`,
  `copy_file_range`, POSIX byte-range locks, and syncing Unix permissions or
  ownership to remotes are not supported.
- **Mountpoint vs data separation on Linux**: unlike Windows CFAPI (which stores
  placeholders in place on NTFS), unmounting on Linux leaves the mountpoint
  directory empty while hydrated data and unsynced local changes remain safely
  stored inside `<state-dir>`.
- **No built-in daemon or autostart**: background execution and login startup
  are left to systemd, Windows Task Scheduler, or launchd.
- **No `--read-only` mode or interactive conflict resolver**: use
  `rclone mount --read-only` for read-only access. Conflicts always preserve
  both versions automatically.
- **No default global RC exposure**: remote control endpoints are only exposed
  when `--rc` is passed explicitly; local Unix subcommands use the private
  `0600` `ctl.sock`.
