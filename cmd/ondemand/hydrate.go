package ondemand

import (
	"errors"
	"fmt"

	"github.com/rclone/rclone/cmd"
	"github.com/rclone/rclone/cmd/ondemand/internal/engine"
	"github.com/rclone/rclone/fs/config/flags"
	"github.com/spf13/cobra"
)

var hydrateStateDir string

func init() {
	f := hydrateCommand.Flags()
	flags.StringVarP(f, &hydrateStateDir, "state-dir", "", "", "Directory for the sync root ledger", "")
}

var hydrateCommand = &cobra.Command{
	Use:   "hydrate <local-path> <relative-file>",
	Short: "Download all missing bytes of a placeholder file for offline access",
	Long: `Download all missing bytes of a placeholder file so that it is fully
materialized locally for offline reading.

Connects to the running "rclone ondemand" process via its private
"<state-dir>/ctl.sock" socket (or use "rclone rc ondemand/hydrate" when started
with "--rc").`,
	RunE: func(command *cobra.Command, args []string) error {
		cmd.CheckArgs(2, 2, command, args)
		dir := hydrateStateDir
		var err error
		if dir == "" {
			dir, err = engine.DefaultStateDir(args[0])
			if err != nil {
				return err
			}
		}
		rel := engine.NormalizeRelPath(args[1])
		handled, herr := tryCtlHydrate(dir, rel)
		if !handled {
			return errors.New("ondemand: sync root is not currently running (start \"rclone ondemand\" first, or use \"rclone rc ondemand/hydrate\")")
		}
		if herr != nil {
			return herr
		}
		fmt.Printf("Hydrated: %s\n", rel)
		return nil
	},
}
