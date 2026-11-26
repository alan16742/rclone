package ondemand

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/rclone/rclone/cmd"
	"github.com/rclone/rclone/cmd/ondemand/internal/engine"
	"github.com/rclone/rclone/fs/config/flags"
	"github.com/spf13/cobra"
)

var (
	statusStateDir string
	statusJSON     bool
)

func init() {
	f := statusCommand.Flags()
	flags.StringVarP(f, &statusStateDir, "state-dir", "", "", "Directory for the sync root ledger", "")
	flags.BoolVarP(f, &statusJSON, "json", "", false, "Output status as JSON", "")
}

var statusCommand = &cobra.Command{
	Use:   "status <local-path>",
	Short: "Show live or persisted state summary for a sync root",
	Long: `Show the status summary for an ondemand sync root.

On Unix platforms, this connects to the running process via its private 0600
"<state-dir>/ctl.sock" socket to return live status (active transfers, pending
paths, and recent errors) without requiring "--rc". When the sync root is
stopped, it falls back to reading the persisted summary from "state.db".

If "rclone ondemand" was started with "--rc", live status can also be queried
via:

    rclone rc ondemand/status
    rclone rc ondemand/status local_path=<local-path>`,
	RunE: func(command *cobra.Command, args []string) error {
		cmd.CheckArgs(1, 1, command, args)
		dir := statusStateDir
		var err error
		if dir == "" {
			dir, err = engine.DefaultStateDir(args[0])
			if err != nil {
				return err
			}
		}
		if live, handled, cerr := tryCtlStatus(dir); handled {
			if cerr != nil {
				return cerr
			}
			return writeStatusOnce(live, statusJSON)
		}
		out, err := engine.ReadStatus(dir)
		if err != nil {
			return err
		}
		return writeStatusOnce(out, statusJSON)
	},
}

func writeStatusOnce(out engine.StatusSnapshot, asJSON bool) error {
	if asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(out)
	}
	fmt.Println(strings.Join(formatStatusLines(out), "\n"))
	return nil
}

func formatStatusLines(out engine.StatusSnapshot) []string {
	lines := []string{
		fmt.Sprintf("Root ID:       %s", out.RootID),
		fmt.Sprintf("Remote:        %s", out.Remote),
		fmt.Sprintf("Local Path:    %s", out.LocalPath),
		fmt.Sprintf("State Dir:     %s", out.StateDir),
	}
	if out.Running {
		lines = append(lines, fmt.Sprintf("Running:       true (pid %d, phase %s)", out.PID, out.Phase))
	} else {
		lines = append(lines, "Running:       false")
	}
	lines = append(lines, fmt.Sprintf("Tracked:       %d files, %d directories", out.TrackedFiles, out.TrackedDirs))
	if !out.LastSync.IsZero() {
		lines = append(lines, fmt.Sprintf("Last Sync:     %s", out.LastSync.Format(time.RFC3339)))
	} else {
		lines = append(lines, "Last Sync:     never")
	}
	lines = append(lines, fmt.Sprintf("Resync Needed: %v", out.ResyncPending))

	if len(out.Active) > 0 {
		lines = append(lines, fmt.Sprintf("Active (%d):", len(out.Active)))
		for _, a := range out.Active {
			lines = append(lines, "  - "+formatActiveTransfer(a))
		}
	}
	if out.PendingCount > 0 {
		lines = append(lines, fmt.Sprintf("Pending (%d):", out.PendingCount))
		for _, p := range out.Pending {
			lines = append(lines, "  - "+p)
		}
		if out.PendingCount > len(out.Pending) {
			lines = append(lines, fmt.Sprintf("  ... and %d more", out.PendingCount-len(out.Pending)))
		}
	}
	if len(out.RecentErrors) > 0 {
		lines = append(lines, fmt.Sprintf("Recent Errors (%d):", len(out.RecentErrors)))
		for _, e := range out.RecentErrors {
			lines = append(lines, fmt.Sprintf("  - [%s] %s %s: %s", e.Time.Format(time.RFC3339), e.Operation, e.RelPath, e.Error))
		}
	}
	return lines
}
