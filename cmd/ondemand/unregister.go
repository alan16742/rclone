package ondemand

import (
	"context"
	"fmt"

	"github.com/rclone/rclone/cmd"
	"github.com/rclone/rclone/cmd/ondemand/internal/engine"
	"github.com/rclone/rclone/cmd/ondemand/internal/fuseplat"
	"github.com/rclone/rclone/fs/config/flags"
	"github.com/spf13/cobra"
)

var (
	unregisterStateDir string
	unregisterNoShell  bool
	unregisterForce    bool
)

func init() {
	f := unregisterCommand.Flags()
	flags.StringVarP(f, &unregisterStateDir, "state-dir", "", "", "Directory for the sync root ledger", "")
	flags.BoolVarP(f, &unregisterNoShell, "no-shell", "", false, "Skip removing the Explorer navigation pane entry", "")
	flags.BoolVarP(f, &unregisterForce, "force", "", false, "Bypass safety check for unsynced or unhydrated files", "")
}

var unregisterCommand = &cobra.Command{
	Use:   "unregister <local-path>",
	Short: "Safely detach a sync root without deleting remote data",
	Long: `Unregister a sync root and remove its local state directory ("<state-dir>")
without deleting any files on the remote.

Refuses to proceed if unsynchronized local changes or unhydrated placeholders
exist unless "--force" is specified.`,
	RunE: func(command *cobra.Command, args []string) error {
		cmd.CheckArgs(1, 1, command, args)
		if err := preparePlatformProcess(); err != nil {
			return err
		}
		plat, closePlat := newPlatform(fuseplat.Options{StateDir: unregisterStateDir})
		defer func() { _ = closePlat() }()
		if err := engine.UnregisterRoot(context.Background(), args[0], unregisterStateDir, unregisterNoShell, unregisterForce, plat); err != nil {
			return err
		}
		fmt.Printf("Unregistered sync root: %s\n", args[0])
		return nil
	},
}
