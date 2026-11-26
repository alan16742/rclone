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
	"github.com/spf13/cobra"
)

// OptionsInfo describes the options for the ondemand command.
var OptionsInfo = fs.Options{{
	Name:    "poll_interval",
	Default: fs.Duration(engine.DefaultPollInterval),
	Help:    "Interval between remote reconciliation passes",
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
	Name:    "no_shell",
	Default: false,
	Help:    "Skip registering the Explorer navigation pane entry",
}, {
	Name:    "cache_max_size",
	Default: fs.SizeSuffix(engine.DefaultCacheMaxSize),
	Help:    "Maximum local disk space for hydrated clean files before LRU dehydration",
}, {
	Name:    "cache_min_free_space",
	Default: fs.SizeSuffix(0),
	Help:    "Minimum free disk space on the cache volume before LRU dehydration triggers (0 disables)",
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
	PollInterval      fs.Duration   `config:"poll_interval"`
	WriteBack         fs.Duration   `config:"write_back"`
	WriteBackMax      fs.Duration   `config:"write_back_max"`
	Resync            bool          `config:"resync"`
	ResyncSizeOnly    bool          `config:"resync_size_only"`
	StateDir          string        `config:"state_dir"`
	NoShell           bool          `config:"no_shell"`
	CacheMaxSize      fs.SizeSuffix `config:"cache_max_size"`
	CacheMinFreeSpace fs.SizeSuffix `config:"cache_min_free_space"`
	TransferBufferMax fs.SizeSuffix `config:"transfer_buffer_max"`
	ChunkSize         fs.SizeSuffix `config:"chunk_size"`
	AllowOther        bool          `config:"allow_other"`
	DebugFUSE         bool          `config:"debug_fuse"`
	Links             bool          `config:"links"`
	Once              bool          `config:"once"`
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
	Long: `The command runs in the foreground, similar to "rclone mount". Press Ctrl+C to
stop cleanly: the sync root registration, placeholders, and state database are
preserved on disk. Use Windows Task Scheduler or your preferred service manager
if you want automatic startup at login.

Filter flags apply to both remote listings and local uploads.

On Unix platforms, subcommands ("status", "free", "hydrate") automatically connect
to the running process via a private 0600 socket at <state-dir>/ctl.sock.
Start with "--rc" to also expose "ondemand/*" via rclone's remote control API.
Use "rclone ondemand unregister <local-path>" to safely detach a sync root.`,
	Annotations: map[string]string{
		"versionIntroduced": "v1.76",
		"groups":            "Important,Filter",
	},
	RunE: func(command *cobra.Command, args []string) error {
		cmd.CheckArgs(2, 2, command, args)
		if err := preparePlatformProcess(); err != nil {
			return err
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

		plat, closePlat := newPlatform(
			Opt.StateDir,
			int64(Opt.ChunkSize),
			int64(Opt.CacheMaxSize),
			int64(Opt.CacheMinFreeSpace),
			Opt.AllowOther,
			Opt.DebugFUSE,
		)
		defer func() { _ = closePlat() }()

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
			CacheMaxSize:      int64(Opt.CacheMaxSize),
			TransferBufferMax: int64(Opt.TransferBufferMax),
			Version:           fs.Version,
			Platform:          plat,
			RemoteFactory:     remoteFactory,
		}, fremote)
		if err != nil {
			return err
		}

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		fnHandle := atexit.Register(func() {
			cancel()
			<-done
		})
		defer func() {
			close(done)
			atexit.Unregister(fnHandle)
			cancel()
		}()

		registerActiveEngine(eng)
		defer func() {
			unregisterActiveEngine(eng)
			_ = eng.Close()
		}()

		var stopCtl func()
		if !Opt.Once {
			stopCtl = startCtlServer(eng)
			defer stopCtl()
		}

		cmd.Run(false, false, command, func() error {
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
	reg := replica.Registration{
		Path:        meta.LocalPath,
		RootID:      meta.RootID,
		DisplayName: "rclone - " + filepath.Base(meta.LocalPath),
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
