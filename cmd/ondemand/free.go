package ondemand

import (
	"context"
	"errors"
	"fmt"

	"github.com/rclone/rclone/cmd"
	"github.com/rclone/rclone/cmd/ondemand/internal/engine"
	"github.com/rclone/rclone/cmd/ondemand/internal/fuseplat"
	"github.com/rclone/rclone/cmd/ondemand/internal/replica"
	"github.com/rclone/rclone/fs/config/flags"
	"github.com/spf13/cobra"
)

var freeStateDir string

func init() {
	f := freeCommand.Flags()
	flags.StringVarP(f, &freeStateDir, "state-dir", "", "", "Directory for the sync root ledger", "")
}

var freeCommand = &cobra.Command{
	Use:   "free <local-path> [relative-file]",
	Short: "Release local disk space by dehydrating clean synchronized files",
	Long: `Dehydrate one clean synchronized file (or all clean unpinned files when
relative-file is omitted) to reclaim local disk space without deleting data
from the remote.

Dirty or busy files are skipped. On Unix platforms this prefers the running
instance's private "<state-dir>/ctl.sock" socket, falling back to extended
attributes or offline "local.db"; on Windows it dehydrates via CFAPI.`,
	RunE: func(command *cobra.Command, args []string) error {
		cmd.CheckArgs(1, 2, command, args)
		if err := preparePlatformProcess(); err != nil {
			return err
		}
		absRoot, err := engine.CanonicalLocalPath(args[0])
		if err != nil {
			return err
		}

		var rel string
		if len(args) == 2 {
			rel = engine.NormalizeRelPath(args[1])
		}

		stateDir := freeStateDir
		if stateDir == "" {
			stateDir, _ = engine.DefaultStateDir(absRoot)
		}
		// Prefer the private ctl.sock when the daemon is running (avoids O(N) FUSE xattr walks).
		if handled, freed, skipped, ctlErr := tryCtlFree(stateDir, rel); handled {
			if ctlErr != nil {
				return ctlErr
			}
			if rel != "" {
				fmt.Printf("Freed local bytes: %s\n", rel)
			} else {
				fmt.Printf("Freed %d file(s), skipped %d unsynchronized file(s)\n", freed, skipped)
			}
			return nil
		}

		if handled, freed, skipped, liveErr := tryLiveFree(absRoot, rel); handled {
			if liveErr != nil {
				return liveErr
			}
			if rel != "" {
				fmt.Printf("Freed local bytes: %s\n", rel)
			} else {
				fmt.Printf("Freed %d file(s), skipped %d unsynchronized file(s)\n", freed, skipped)
			}
			return nil
		}

		plat, closePlat := newPlatform(fuseplat.Options{StateDir: freeStateDir})
		defer func() { _ = closePlat() }()
		ctx := context.Background()

		if rel != "" {
			if err := plat.Dehydrate(ctx, absRoot, rel); err != nil {
				return err
			}
			fmt.Printf("Freed local bytes: %s\n", rel)
			return nil
		}

		entries, err := plat.Scan(ctx, absRoot)
		if err != nil {
			return err
		}
		var freed, skipped int
		for _, e := range entries {
			if e.IsDir || e.IsSymlink || !e.IsPlaceholder || e.OnDisk == 0 {
				continue
			}
			if !e.IsClean() {
				skipped++
				continue
			}
			if err := plat.Dehydrate(ctx, absRoot, e.RelPath); err != nil {
				if errors.Is(err, replica.ErrDirty) || errors.Is(err, replica.ErrBusy) {
					skipped++
					continue
				}
				return err
			}
			freed++
		}
		fmt.Printf("Freed %d file(s), skipped %d unsynchronized file(s)\n", freed, skipped)
		return nil
	},
}
