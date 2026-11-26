package ondemand

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/mattn/go-runewidth"
	"github.com/rclone/rclone/cmd/ondemand/internal/engine"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/log"
	"github.com/rclone/rclone/lib/terminal"
)

const (
	liveProgressInterval = 250 * time.Millisecond
	liveMaxActiveLines   = 8
)

// formatActiveTransfer renders a single active transfer with percentage, bytes, and speed.
func formatActiveTransfer(a engine.ActiveTransfer) string {
	target := a.RelPath
	if a.OldRelPath != "" {
		target = a.OldRelPath + " -> " + a.RelPath
	}
	if a.Size <= 0 {
		return fmt.Sprintf("[%-7s] %s", a.Operation, target)
	}
	pct := float64(a.Bytes) * 100 / float64(a.Size)
	if pct < 0 {
		pct = 0
	} else if pct > 100 {
		pct = 100
	}
	if a.BytesPerSec > 0 {
		return fmt.Sprintf("[%-7s] %s  %5.1f%% (%s / %s, %s/s)",
			a.Operation, target, pct,
			fs.SizeSuffix(a.Bytes), fs.SizeSuffix(a.Size), fs.SizeSuffix(a.BytesPerSec))
	}
	return fmt.Sprintf("[%-7s] %s  %5.1f%% (%s / %s)",
		a.Operation, target, pct,
		fs.SizeSuffix(a.Bytes), fs.SizeSuffix(a.Size))
}

// formatLiveProgressLines formats the compact foreground progress block for rclone ondemand.
func formatLiveProgressLines(snap engine.StatusSnapshot, maxActive int) []string {
	state := snap.Phase
	if state == "" {
		state = "idle"
	}
	if state == "idle" && len(snap.Active) > 0 {
		state = "active"
	}

	var header strings.Builder
	fmt.Fprintf(&header, "ondemand: %s", state)
	if len(snap.Active) > 0 || snap.PendingCount > 0 {
		fmt.Fprintf(&header, " (%d active", len(snap.Active))
		if snap.PendingCount > 0 {
			fmt.Fprintf(&header, ", %d pending", snap.PendingCount)
		}
		header.WriteString(")")
	}
	fmt.Fprintf(&header, " | %d files, %d dirs", snap.TrackedFiles, snap.TrackedDirs)
	if !snap.LastSync.IsZero() {
		fmt.Fprintf(&header, " | last sync %s", snap.LastSync.Local().Format("15:04:05"))
	}

	lines := make([]string, 0, 1+min(len(snap.Active), maxActive)+1)
	lines = append(lines, header.String())
	if maxActive <= 0 {
		maxActive = liveMaxActiveLines
	}
	shown := min(len(snap.Active), maxActive)
	for i := range shown {
		lines = append(lines, "  "+formatActiveTransfer(snap.Active[i]))
	}
	if len(snap.Active) > shown {
		lines = append(lines, fmt.Sprintf("  ... and %d more active", len(snap.Active)-shown))
	}
	return lines
}

// terminalBlock redraws a multi-line status block in place on an interactive terminal.
type terminalBlock struct {
	mu     sync.Mutex
	nlines int
}

func (b *terminalBlock) draw(lines []string, logMessage string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	w, h := terminal.GetSize()
	if w <= 0 {
		w = 80
	}
	if h > 4 && len(lines) > h-1 {
		lines = append(lines[:h-2:h-2], fmt.Sprintf("... (%d lines truncated to fit terminal)", len(lines)-(h-2)))
	}

	var buf bytes.Buffer
	logMessage = strings.TrimSpace(logMessage)
	if logMessage != "" && b.nlines > 0 {
		buf.WriteString("\n")
		buf.WriteString(terminal.MoveUp)
	}
	for range max(b.nlines-1, 0) {
		buf.WriteString(terminal.EraseLine)
		buf.WriteString(terminal.MoveUp)
	}
	if b.nlines > 0 {
		buf.WriteString(terminal.EraseLine)
		buf.WriteString(terminal.MoveToStartOfLine)
	}
	if logMessage != "" {
		buf.WriteString(terminal.EraseLine)
		buf.WriteString(logMessage)
		buf.WriteString("\n")
	}

	maxWidth := max(w-1, 10)
	b.nlines = len(lines)
	for i, line := range lines {
		if runewidth.StringWidth(line) > maxWidth {
			line = runewidth.Truncate(line, maxWidth, "...")
		}
		buf.WriteString(line)
		if i != len(lines)-1 {
			buf.WriteString("\n")
		}
	}
	terminal.Write(buf.Bytes())
}

func (b *terminalBlock) finish() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.nlines > 0 {
		terminal.WriteString("\n")
		b.nlines = 0
	}
}

// startLiveProgress renders live transfer progress directly in the foreground console
// when stdout is an interactive terminal. It returns a stop function that restores log output.
func startLiveProgress(eng *engine.Engine) func() {
	ci := fs.GetConfig(context.Background())
	if ci.LogLevel <= fs.LogLevelError || !terminal.IsTerminal(int(os.Stdout.Fd())) {
		return func() {}
	}
	terminal.Start()

	block := &terminalBlock{}
	render := func(msg string) {
		lines := formatLiveProgressLines(eng.Status(), liveMaxActiveLines)
		block.draw(lines, msg)
	}

	intercepted := !log.Redirected()
	if intercepted {
		log.Handler.SetOutput(func(_ slog.Level, text string) {
			render(text)
		})
	}

	stopCh := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		render("")
		ticker := time.NewTicker(liveProgressInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				render("")
			case <-stopCh:
				render("")
				if intercepted {
					log.Handler.ResetOutput()
				}
				block.finish()
				return
			}
		}
	}()

	var once sync.Once
	return func() {
		once.Do(func() {
			close(stopCh)
			wg.Wait()
		})
	}
}
