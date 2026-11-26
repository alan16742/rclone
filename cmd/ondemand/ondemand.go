// Package ondemand provides the rclone ondemand command for cross-platform on-demand bidirectional sync.
package ondemand

import (
	"context"
	"fmt"
	"path/filepath"
	"time"

	"github.com/rclone/rclone/cmd"
	"github.com/rclone/rclone/cmd/ondemand/internal/engine"
	"github.com/rclone/rclone/cmd/ondemand/internal/fuseplat"
	"github.com/rclone/rclone/cmd/ondemand/internal/replica"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/cache"
	"github.com/rclone/rclone/fs/config/flags"
	"github.com/rclone/rclone/lib/atexit"
	"github.com/rclone/rclone/lib/systemd"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/spf13/cobra"
)

// OptionsInfo describes the options for the ondemand command.
var OptionsInfo = fs.Options{{
	Name:    "poll_interval",
	Default: fs.Duration(engine.DefaultPollInterval),
	Help:    "Interval between remote reconciliation passes (0 disables periodic polling)",
}, {
	Name:    "write_back",
	Default: fs.Duration(engine.DefaultWriteBack),
	Help:    "Time to wait after a file was last written before uploading it",
}, {
	Name:    "write_back_max",
	Default: fs.Duration(0),
	Help:    "Maximum quiet time before snapshotting a file kept open for writing (0 disables)",
}, {
	Name:    "resync",
	Default: false,
	Help:    "Rebuild the local state database by safely merging both sides",
}, {
	Name:    "resync_size_only",
	Default: false,
	Help:    "During initial sync or --resync, treat same-path same-size files as identical without hashing",
}, {
	Name:    "state_dir",
	Default: "",
	Help:    "Directory for the sync root ledger and temporary files",
}, {
	Name:    "volname",
	Default: "",
	Help:    "Set the display name for the sync root (Windows Explorer navigation pane)",
}, {
	Name:    "devname",
	Default: "",
	Help:    "Set the FUSE device name (default is remote:path)",
}, {
	Name:    "no_shell",
	Default: false,
	Help:    "Skip registering the Explorer navigation pane entry",
}, {
	Name:    "cache_max_size",
	Default: fs.SizeSuffix(engine.DefaultCacheMaxSize),
	Help:    "Maximum local disk space for hydrated clean files before LRU dehydration (0 or off disables)",
}, {
	Name:    "cache_max_age",
	Default: fs.Duration(0),
	Help:    "Max time since last access of clean hydrated files before automatic dehydration (0 disables, FUSE)",
}, {
	Name:    "cache_poll_interval",
	Default: fs.Duration(fuseplat.DefaultCachePollInterval),
	Help:    "Interval to poll the local cache for stale files (FUSE)",
}, {
	Name:    "cache_min_free_space",
	Default: fs.SizeSuffix(0),
	Help:    "Minimum free disk space on the cache volume before LRU dehydration triggers (0 disables)",
}, {
	Name:    "dir_cache_entries",
	Default: engine.DefaultCacheEntries,
	Help:    "Maximum number of entries in each in-memory metadata cache for the sync ledgers and remote objects",
}, {
	Name:    "transfer_buffer_max",
	Default: fs.SizeSuffix(engine.DefaultTransferBufferMax),
	Help:    "Maximum disk space for temporary download and upload transfer buffers",
}, {
	Name:    "chunk_size",
	Default: fs.SizeSuffix(fuseplat.DefaultChunkSize),
	Help:    "Chunk size for sparse on-demand hydration on FUSE platforms",
}, {
	Name:    "allow_other",
	Default: false,
	Help:    "Allow access to other users on FUSE mount (automatically enables default_permissions)",
}, {
	Name:    "allow_root",
	Default: false,
	Help:    "Allow access to root user on FUSE mount (automatically enables default_permissions)",
}, {
	Name:    "allow_idmap",
	Default: false,
	Help:    "Allow id-mapped mounts on FUSE (Linux 6.12+)",
}, {
	Name:    "uid",
	Default: defaultUID(),
	Help:    "Override the uid field set by the FUSE filesystem (not supported on Windows)",
}, {
	Name:    "gid",
	Default: defaultGID(),
	Help:    "Override the gid field set by the FUSE filesystem (not supported on Windows)",
}, {
	Name:    "dir_perms",
	Default: vfscommon.FileMode(0o755),
	Help:    "Default directory permissions for remote placeholders on FUSE (not supported on Windows)",
}, {
	Name:    "file_perms",
	Default: vfscommon.FileMode(0o644),
	Help:    "Default file permissions for remote placeholders on FUSE (not supported on Windows)",
}, {
	Name:    "link_perms",
	Default: vfscommon.FileMode(0o777),
	Help:    "Default symlink permissions on FUSE (not supported on Windows)",
}, {
	Name:    "umask",
	Default: vfscommon.FileMode(0),
	Help:    "Mask applied to --dir-perms, --file-perms, and --link-perms on FUSE (not supported on Windows)",
}, {
	Name:    "debug_fuse",
	Default: false,
	Help:    "Debug the FUSE internals",
}, {
	Name:    "links",
	Default: false,
	Help:    "Synchronize symbolic links as .rclonelink files on the remote",
}, {
	Name:    "once",
	Default: false,
	Help:    "Run a single reconciliation pass and exit",
}}

// Options contains options for the ondemand command.
type Options struct {
	PollInterval      fs.Duration        `config:"poll_interval"`
	WriteBack         fs.Duration        `config:"write_back"`
	WriteBackMax      fs.Duration        `config:"write_back_max"`
	Resync            bool               `config:"resync"`
	ResyncSizeOnly    bool               `config:"resync_size_only"`
	StateDir          string             `config:"state_dir"`
	VolName           string             `config:"volname"`
	DevName           string             `config:"devname"`
	NoShell           bool               `config:"no_shell"`
	CacheMaxSize      fs.SizeSuffix      `config:"cache_max_size"`
	CacheMaxAge       fs.Duration        `config:"cache_max_age"`
	CachePollInterval fs.Duration        `config:"cache_poll_interval"`
	CacheMinFreeSpace fs.SizeSuffix      `config:"cache_min_free_space"`
	DirCacheEntries   int                `config:"dir_cache_entries"`
	TransferBufferMax fs.SizeSuffix      `config:"transfer_buffer_max"`
	ChunkSize         fs.SizeSuffix      `config:"chunk_size"`
	AllowOther        bool               `config:"allow_other"`
	AllowRoot         bool               `config:"allow_root"`
	AllowIDMap        bool               `config:"allow_idmap"`
	UID               uint32             `config:"uid"`
	GID               uint32             `config:"gid"`
	DirPerms          vfscommon.FileMode `config:"dir_perms"`
	FilePerms         vfscommon.FileMode `config:"file_perms"`
	LinkPerms         vfscommon.FileMode `config:"link_perms"`
	Umask             vfscommon.FileMode `config:"umask"`
	DebugFUSE         bool               `config:"debug_fuse"`
	Links             bool               `config:"links"`
	Once              bool               `config:"once"`
}

// Opt holds the active ondemand command options.
var Opt Options

func init() {
	fs.RegisterGlobalOptions(fs.OptionsInfo{Name: "ondemand", Opt: &Opt, Options: OptionsInfo})
	flags.AddFlagsFromOptions(Command.Flags(), "", OptionsInfo)
	cmd.Root.AddCommand(Command)
	Command.AddCommand(unregisterCommand, freeCommand, statusCommand, hydrateCommand)
}

// Command is the root cobra command for rclone ondemand.
var Command = &cobra.Command{
	Use:   "ondemand <remote:path> <local-path>",
	Short: "Run on-demand bidirectional sync",
	Long: `Run cross-platform on-demand bidirectional synchronization with offline read and
write support (experimental).

On Windows (amd64/arm64) this uses the native Cloud Filter API (CFAPI) over NTFS;
on Linux it mounts a FUSE overlay backed by an inode-based sparse local store
with CoW upload snapshots and automatic LRU dehydration.

The command runs in the foreground, similar to "rclone mount". Startup makes no
network calls and reconnects lazily when offline. Press Ctrl+C to stop cleanly:
the sync root registration, placeholders, hydrated data, and state database are
preserved on disk. Use systemd, Windows Task Scheduler, or your preferred
service manager for automatic startup at login.

Filter flags apply to both remote listings and local uploads. Global flags such
as "--transfers", "--multi-thread-*", and "--bwlimit" are also honored.

On Unix platforms, subcommands ("status", "free", "hydrate") automatically
connect to the running process via a private 0600 socket at
"<state-dir>/ctl.sock". Start with "--rc" to also expose "ondemand/*" via
rclone's remote control API. Use "rclone ondemand unregister <local-path>" to
safely detach a sync root.

See [full ondemand documentation](https://rclone.org/ondemand/) for details.`,
	Annotations: map[string]string{
		"versionIntroduced": "v1.76",
		"groups":            "Important,Filter",
	},
	RunE: func(command *cobra.Command, args []string) error {
		cmd.CheckArgs(2, 2, command, args)
		if Opt.DirCacheEntries <= 0 {
			return fmt.Errorf("ondemand: --dir-cache-entries must be a positive number")
		}
		if err := preparePlatformProcess(); err != nil {
			return err
		}
		if Opt.AllowOther && Opt.AllowRoot {
			return fmt.Errorf("ondemand: --allow-other and --allow-root are mutually exclusive")
		}
		remoteSpec := args[0]
		localPath := args[1]

		var (
			fremote       fs.Fs
			remoteFactory func(context.Context) (fs.Fs, error)
		)
		if Opt.Once {
			fremote = cmd.NewFsSrc(args[:1])
		} else {
			// Validate config locally (and prompt for config password if encrypted)
			// without making network calls, so offline startup mounts immediately and
			// reconnects lazily once the remote becomes reachable.
			if _, _, _, _, err := fs.ConfigFs(remoteSpec); err != nil {
				return fmt.Errorf("failed to configure remote %q: %w", remoteSpec, err)
			}
			remoteFactory = func(ctx context.Context) (fs.Fs, error) {
				f, err := cache.Get(ctx, remoteSpec)
				if err != nil {
					return nil, err
				}
				cache.Pin(f)
				return f, nil
			}
		}

		writeBack := time.Duration(Opt.WriteBack)
		changeGrace := engine.DefaultChangeGrace
		if Opt.Once {
			writeBack = 0
			changeGrace = 0
		}

		cmd.Run(false, false, command, func() error {
			// Register cleanup inside cmd.Run because cmd.Run calls os.Exit via resolveExitCode
			// and never returns to outer defers. Close done last so atexit waits for full teardown.
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			fnHandle := atexit.Register(func() {
				cancel()
				<-done
			})
			defer func() {
				atexit.Unregister(fnHandle)
				cancel()
				close(done)
			}()

			cacheMaxSize := max(int64(Opt.CacheMaxSize), 0)
			cacheMinFree := max(int64(Opt.CacheMinFreeSpace), 0)
			devName := Opt.DevName
			if devName == "" {
				devName = remoteSpec
			}
			plat, closePlat := newPlatform(fuseplat.Options{
				StateDir:          Opt.StateDir,
				DeviceName:        devName,
				ChunkSize:         int64(Opt.ChunkSize),
				CacheMaxSize:      cacheMaxSize,
				CacheMinFreeSpace: cacheMinFree,
				CacheMaxAge:       time.Duration(Opt.CacheMaxAge),
				CachePollInterval: time.Duration(Opt.CachePollInterval),
				ItemCacheSize:     Opt.DirCacheEntries,
				AllowOther:        Opt.AllowOther,
				AllowRoot:         Opt.AllowRoot,
				AllowIDMap:        Opt.AllowIDMap,
				UID:               Opt.UID,
				UIDSet:            Opt.UID != ^uint32(0),
				GID:               Opt.GID,
				GIDSet:            Opt.GID != ^uint32(0),
				DirPerms:          uint32(Opt.DirPerms &^ Opt.Umask),
				FilePerms:         uint32(Opt.FilePerms &^ Opt.Umask),
				LinkPerms:         uint32(Opt.LinkPerms &^ Opt.Umask),
				DebugFUSE:         Opt.DebugFUSE,
			})
			defer func() { _ = closePlat() }()

			var stopSystemd func()
			defer func() {
				if stopSystemd != nil {
					stopSystemd()
				}
			}()

			eng, err := engine.NewEngine(engine.Config{
				RemoteSpec:        remoteSpec,
				LocalPath:         localPath,
				StateDir:          Opt.StateDir,
				PollInterval:      time.Duration(Opt.PollInterval),
				WriteBack:         writeBack,
				WriteBackMax:      time.Duration(Opt.WriteBackMax),
				ChangeGrace:       changeGrace,
				Resync:            Opt.Resync,
				ResyncSizeOnly:    Opt.ResyncSizeOnly,
				Links:             Opt.Links,
				NoShell:           Opt.NoShell,
				DisplayName:       Opt.VolName,
				CacheMaxSize:      cacheMaxSize,
				CacheEntries:      Opt.DirCacheEntries,
				TransferBufferMax: int64(Opt.TransferBufferMax),
				Version:           fs.Version,
				Platform:          plat,
				RemoteFactory:     remoteFactory,
				OnReady: func() {
					stopSystemd = systemd.Notify()
				},
			}, fremote)
			if err != nil {
				return err
			}

			registerActiveEngine(eng)
			defer func() {
				unregisterActiveEngine(eng)
				_ = eng.Close()
			}()

			if !Opt.Once {
				stopCtl := startCtlServer(eng)
				defer stopCtl()
			}

			stopProgress := startLiveProgress(eng)
			defer stopProgress()
			if Opt.Once {
				return runSinglePass(ctx, eng, plat)
			}
			return eng.Run(ctx)
		})
		return nil
	},
}

func runSinglePass(ctx context.Context, eng *engine.Engine, plat replica.Platform) error {
	meta, err := eng.Store().Meta()
	if err != nil {
		return err
	}
	displayName := Opt.VolName
	if displayName == "" {
		displayName = "rclone - " + filepath.Base(meta.LocalPath)
	}
	reg := replica.Registration{
		Path:        meta.LocalPath,
		RootID:      meta.RootID,
		DisplayName: displayName,
		Version:     fs.Version,
		NoShell:     Opt.NoShell,
	}
	wasRegistered, err := plat.IsRegistered(reg)
	if err != nil {
		return err
	}
	if !wasRegistered && !meta.ResyncPending {
		if err := eng.Store().ResetForResync(); err != nil {
			return err
		}
	}
	if err := plat.EnsureRegistered(ctx, reg); err != nil {
		return err
	}
	start := time.Now()
	if err := eng.SyncOnce(ctx); err != nil {
		return err
	}
	fmt.Printf("Synchronized %s in %s\n", meta.LocalPath, time.Since(start).Round(time.Millisecond))
	return nil
}
