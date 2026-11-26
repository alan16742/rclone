package ondemand

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "github.com/rclone/rclone/backend/local"
	"github.com/rclone/rclone/cmd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	e2eHelperEnv = "RCLONE_ONDEMAND_E2E_HELPER"
	e2eMountEnv  = "RCLONE_ONDEMAND_E2E_MOUNT"
	e2eLogEnv    = "RCLONE_ONDEMAND_E2E_LOG"
)

// TestOndemandE2EHelper acts as the real rclone CLI process when invoked by TestOndemandWorkflow.
func TestOndemandE2EHelper(t *testing.T) {
	if os.Getenv(e2eHelperEnv) != "1" {
		return
	}
	var cmdArgs []string
	for i, arg := range os.Args {
		if arg == "--" {
			cmdArgs = os.Args[i+1:]
			break
		}
	}
	os.Args = append([]string{"rclone"}, cmdArgs...)
	cmd.Main()
}

func newE2ECommand(ctx context.Context, args ...string) *exec.Cmd {
	fullArgs := append([]string{"-test.run=^TestOndemandE2EHelper$", "--"}, args...)
	c := exec.CommandContext(ctx, os.Args[0], fullArgs...)
	c.Env = append(os.Environ(), e2eHelperEnv+"=1", "RCLONE_CONFIG="+os.DevNull)
	return c
}

// TestOndemandWorkflow runs a single linear end-to-end lifecycle test on Linux and Windows:
// mount (using a copy of ./docs) -> hydrate/free/create/copy/rename/move/delete -> unmount -> cleanup.
//
// Optional environment variables for manual runs:
//   - RCLONE_ONDEMAND_E2E_MOUNT: custom mountpoint path (e.g. /tmp/rclonetest)
//   - RCLONE_ONDEMAND_E2E_LOG:   persistent path for the -vv sync log file
func TestOndemandWorkflow(t *testing.T) {
	requirePlatformE2E(t)

	workRoot := t.TempDir()
	remoteDir := filepath.Join(workRoot, "remote-docs")
	stateDir := filepath.Join(workRoot, "state")

	mountDir := os.Getenv(e2eMountEnv)
	if mountDir == "" {
		mountDir = filepath.Join(workRoot, "rclonetest")
	} else {
		mountDir = filepath.Clean(mountDir)
		// Refuse to run on a non-empty user directory to prevent accidental data loss.
		if entries, err := os.ReadDir(mountDir); err == nil && len(entries) > 0 {
			t.Fatalf("refusing to mount onto non-empty RCLONE_ONDEMAND_E2E_MOUNT %q", mountDir)
		}
	}

	syncLogPath := os.Getenv(e2eLogEnv)
	if syncLogPath == "" {
		syncLogPath = filepath.Join(workRoot, "ondemand-sync.log")
	}
	require.NoError(t, os.MkdirAll(filepath.Dir(syncLogPath), 0o755))

	// Copy repo ./docs into a temporary remote so bidirectional mutations never alter the repo.
	docsSource := filepath.Join("..", "..", "docs")
	if info, err := os.Stat(docsSource); err != nil || !info.IsDir() {
		t.Fatalf("expected ./docs directory at %q: %v", docsSource, err)
	}
	copyTree(t, docsSource, remoteDir)
	origTree := snapshotTree(t, remoteDir)
	require.NotEmpty(t, origTree.files, "source docs tree must contain files")
	sampleRel := pickSampleFile(t, origTree)
	sampleRemotePath := filepath.Join(remoteDir, filepath.FromSlash(sampleRel))
	sampleHash := sha256File(t, sampleRemotePath)
	t.Logf("[CP-0] Prepared remote copy of ./docs (%d files, %d dirs), sample=%s, mount=%s, log=%s",
		len(origTree.files), len(origTree.dirs), sampleRel, mountDir, syncLogPath)

	// Start the real rclone ondemand process with full verbose logging.
	daemonCtx, daemonCancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer daemonCancel()
	daemon := newE2ECommand(
		daemonCtx,
		"ondemand",
		"--state-dir", stateDir,
		"--write-back", "300ms",
		"--poll-interval", "1s",
		"--no-shell",
		"-vv",
		"--log-file", syncLogPath,
		remoteDir,
		mountDir,
	)
	configurePlatformDaemon(daemon)

	var daemonExited bool
	t.Cleanup(func() {
		if daemon.Process != nil && !daemonExited {
			_ = daemon.Process.Kill()
			_ = daemon.Wait()
		}
		platformSafetyCleanup(mountDir)
		if t.Failed() {
			dumpSyncLogTail(t, syncLogPath, 60)
		}
	})

	// 1. Mount & Initial Sync
	require.NoError(t, daemon.Start())

	require.Eventually(t, func() bool {
		return platformIsMounted(mountDir, stateDir)
	}, 15*time.Second, 50*time.Millisecond, "CP-1 failed: mountpoint did not become active")
	t.Logf("[CP-1] Mount active at %s", mountDir)

	require.Eventually(t, func() bool {
		got := snapshotTree(t, mountDir)
		return len(got.files) == len(origTree.files) && len(got.dirs) == len(origTree.dirs)
	}, 30*time.Second, 100*time.Millisecond, "CP-2 failed: initial sync did not project full ./docs tree")
	t.Logf("[CP-2] Initial sync projected %d files and %d dirs", len(origTree.files), len(origTree.dirs))

	sampleMountPath := filepath.Join(mountDir, filepath.FromSlash(sampleRel))
	platformAssertDehydrated(t, mountDir, sampleRel)
	t.Logf("[CP-3] Verified placeholder starts dehydrated: %s", sampleRel)

	// 2a. Hydrate (on-demand read)
	gotHash := sha256File(t, sampleMountPath)
	require.Equal(t, sampleHash, gotHash, "CP-4 failed: hydrated file content mismatch")
	platformAssertHydrated(t, mountDir, sampleRel)
	t.Logf("[CP-4] On-demand hydrate read verified (%s)", sampleRel)

	// 2b. Free (dehydrate back to placeholder)
	runSubcommand(t, "free", "--state-dir", stateDir, mountDir, sampleRel)
	platformAssertDehydrated(t, mountDir, sampleRel)
	t.Logf("[CP-5] Dehydrate via 'ondemand free' verified (%s)", sampleRel)

	// 2c. Create new directory and file
	workDirRel := "e2e_work"
	subARel := workDirRel + "/sub_a"
	subBRel := workDirRel + "/sub_b"
	require.NoError(t, os.MkdirAll(filepath.Join(mountDir, filepath.FromSlash(subARel)), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(mountDir, filepath.FromSlash(subBRel)), 0o755))

	noteRel := subARel + "/note.txt"
	noteContent := []byte("ondemand-e2e-note-v1\n")
	require.NoError(t, os.WriteFile(filepath.Join(mountDir, filepath.FromSlash(noteRel)), noteContent, 0o644))
	waitRemoteFileMatches(t, remoteDir, noteRel, sha256Bytes(noteContent))
	t.Logf("[CP-6] Create dir & file synced to remote (%s)", noteRel)

	// 2d. Copy (both existing remote placeholder and newly created file)
	copiedDocRel := subARel + "/copied_doc.md"
	copyFile(t, sampleMountPath, filepath.Join(mountDir, filepath.FromSlash(copiedDocRel)))
	waitRemoteFileMatches(t, remoteDir, copiedDocRel, sampleHash)

	noteCopyRel := subARel + "/note_copy.txt"
	copyFile(t, filepath.Join(mountDir, filepath.FromSlash(noteRel)), filepath.Join(mountDir, filepath.FromSlash(noteCopyRel)))
	waitRemoteFileMatches(t, remoteDir, noteCopyRel, sha256Bytes(noteContent))
	require.Equal(t, sampleHash, sha256File(t, sampleRemotePath), "copy must not alter original file")
	t.Logf("[CP-7] Copy placeholder & local file synced to remote")

	// 2e. Rename (file and directory within same parent)
	noteRenamedRel := subARel + "/note_renamed.txt"
	require.NoError(t, os.Rename(
		filepath.Join(mountDir, filepath.FromSlash(noteCopyRel)),
		filepath.Join(mountDir, filepath.FromSlash(noteRenamedRel)),
	))
	waitRemoteFileMatches(t, remoteDir, noteRenamedRel, sha256Bytes(noteContent))
	waitRemoteAbsent(t, remoteDir, noteCopyRel)

	dirOldRel := workDirRel + "/dir_old"
	dirOldFileRel := dirOldRel + "/inner.txt"
	innerContent := []byte("nested-directory-payload\n")
	require.NoError(t, os.MkdirAll(filepath.Join(mountDir, filepath.FromSlash(dirOldRel)), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(mountDir, filepath.FromSlash(dirOldFileRel)), innerContent, 0o644))
	waitRemoteFileMatches(t, remoteDir, dirOldFileRel, sha256Bytes(innerContent))

	dirRenamedRel := workDirRel + "/dir_renamed"
	require.NoError(t, os.Rename(
		filepath.Join(mountDir, filepath.FromSlash(dirOldRel)),
		filepath.Join(mountDir, filepath.FromSlash(dirRenamedRel)),
	))
	waitRemoteFileMatches(t, remoteDir, dirRenamedRel+"/inner.txt", sha256Bytes(innerContent))
	waitRemoteAbsent(t, remoteDir, dirOldRel)
	t.Logf("[CP-8] Rename file & directory synced to remote")

	// 2f. Move (file and directory across subdirectories)
	noteMovedRel := subBRel + "/note_moved.txt"
	require.NoError(t, os.Rename(
		filepath.Join(mountDir, filepath.FromSlash(noteRenamedRel)),
		filepath.Join(mountDir, filepath.FromSlash(noteMovedRel)),
	))
	waitRemoteFileMatches(t, remoteDir, noteMovedRel, sha256Bytes(noteContent))
	waitRemoteAbsent(t, remoteDir, noteRenamedRel)

	dirMovedRel := subBRel + "/dir_moved"
	require.NoError(t, os.Rename(
		filepath.Join(mountDir, filepath.FromSlash(dirRenamedRel)),
		filepath.Join(mountDir, filepath.FromSlash(dirMovedRel)),
	))
	waitRemoteFileMatches(t, remoteDir, dirMovedRel+"/inner.txt", sha256Bytes(innerContent))
	waitRemoteAbsent(t, remoteDir, dirRenamedRel)
	t.Logf("[CP-9] Cross-directory move of file & directory synced to remote")

	// 2g. Delete (single file then entire working directory)
	require.NoError(t, os.Remove(filepath.Join(mountDir, filepath.FromSlash(copiedDocRel))))
	waitRemoteAbsent(t, remoteDir, copiedDocRel)

	require.NoError(t, os.RemoveAll(filepath.Join(mountDir, filepath.FromSlash(workDirRel))))
	waitRemoteAbsent(t, remoteDir, workDirRel)

	// Hard checkpoint: full tree equality between mountDir, remoteDir, and original ./docs snapshot.
	require.Eventually(t, func() bool {
		return treesEqual(snapshotTree(t, mountDir), origTree) && treesEqual(snapshotTree(t, remoteDir), origTree)
	}, 15*time.Second, 100*time.Millisecond, "CP-10 failed: mount/remote tree diverged after deletes")
	t.Logf("[CP-10] Delete file & directory synced; full tree matches original %d files / %d dirs",
		len(origTree.files), len(origTree.dirs))

	// 3. Unmount (graceful signal shutdown)
	require.NoError(t, interruptPlatformDaemon(daemon.Process))
	waitCh := make(chan error, 1)
	go func() { waitCh <- daemon.Wait() }()
	select {
	case <-waitCh:
		daemonExited = true
	case <-time.After(15 * time.Second):
		_ = daemon.Process.Kill()
		t.Fatal("CP-11 failed: rclone ondemand hung on graceful shutdown")
	}
	platformAssertUnmounted(t, mountDir, stateDir)
	t.Logf("[CP-11] Graceful unmount completed cleanly without ENOTCONN or leftover mount")

	// 4. Cleanup mounted data & state
	runSubcommand(t, "unregister", "--force", "--no-shell", "--state-dir", stateDir, mountDir)
	require.NoError(t, os.RemoveAll(mountDir))
	_, err := os.Stat(stateDir)
	assert.ErrorIs(t, err, os.ErrNotExist, "CP-12 failed: state directory still exists after unregister")
	_, err = os.Stat(mountDir)
	assert.ErrorIs(t, err, os.ErrNotExist, "CP-12 failed: mount directory still exists after cleanup")
	t.Logf("[CP-12] Unregister and mount directory cleanup verified")

	// 5. Audit recorded sync log
	auditSyncLog(t, syncLogPath)
}

func runSubcommand(t *testing.T, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	full := append([]string{"ondemand"}, args...)
	out, err := newE2ECommand(ctx, full...).CombinedOutput()
	require.NoError(t, err, "rclone %s failed:\n%s", strings.Join(full, " "), string(out))
	return string(out)
}

type treeSnapshot struct {
	files map[string]int64
	dirs  map[string]struct{}
}

func snapshotTree(t *testing.T, root string) treeSnapshot {
	t.Helper()
	snap := treeSnapshot{
		files: make(map[string]int64),
		dirs:  make(map[string]struct{}),
	}
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, werr error) error {
		if werr != nil {
			return werr
		}
		if p == root {
			return nil
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			snap.dirs[rel] = struct{}{}
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		snap.files[rel] = info.Size()
		return nil
	})
	if err != nil {
		return treeSnapshot{}
	}
	return snap
}

func treesEqual(a, b treeSnapshot) bool {
	if len(a.files) != len(b.files) || len(a.dirs) != len(b.dirs) {
		return false
	}
	for d := range a.dirs {
		if _, ok := b.dirs[d]; !ok {
			return false
		}
	}
	for f, sz := range a.files {
		if bsz, ok := b.files[f]; !ok || bsz != sz {
			return false
		}
	}
	return true
}

func pickSampleFile(t *testing.T, snap treeSnapshot) string {
	t.Helper()
	var best string
	for rel, sz := range snap.files {
		if sz == 0 {
			continue
		}
		if best == "" || rel < best {
			best = rel
		}
	}
	require.NotEmpty(t, best, "no non-empty file found in ./docs")
	return best
}

func copyTree(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.WalkDir(src, func(p string, d fs.DirEntry, werr error) error {
		if werr != nil {
			return werr
		}
		rel, err := filepath.Rel(src, p)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		if !d.Type().IsRegular() {
			return nil
		}
		in, err := os.Open(p)
		if err != nil {
			return err
		}
		defer func() { _ = in.Close() }()
		out, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
		if err != nil {
			return err
		}
		if _, err := io.Copy(out, in); err != nil {
			_ = out.Close()
			return err
		}
		return out.Close()
	})
	require.NoError(t, err)
}

func copyFile(t *testing.T, src, dst string) {
	t.Helper()
	in, err := os.Open(src)
	require.NoError(t, err)
	defer func() { _ = in.Close() }()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	require.NoError(t, err)
	_, err = io.Copy(out, in)
	require.NoError(t, err)
	require.NoError(t, out.Close())
}

func sha256Bytes(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func sha256File(t *testing.T, path string) string {
	t.Helper()
	f, err := os.Open(path)
	require.NoError(t, err)
	defer func() { _ = f.Close() }()
	h := sha256.New()
	_, err = io.Copy(h, f)
	require.NoError(t, err)
	return hex.EncodeToString(h.Sum(nil))
}

func waitRemoteFileMatches(t *testing.T, remoteDir, rel, wantHash string) {
	t.Helper()
	target := filepath.Join(remoteDir, filepath.FromSlash(rel))
	require.Eventually(t, func() bool {
		f, err := os.Open(target)
		if err != nil {
			return false
		}
		defer func() { _ = f.Close() }()
		h := sha256.New()
		if _, err := io.Copy(h, f); err != nil {
			return false
		}
		return hex.EncodeToString(h.Sum(nil)) == wantHash
	}, 15*time.Second, 100*time.Millisecond, "remote file %q did not match expected sha256 %s", rel, wantHash)
}

func waitRemoteAbsent(t *testing.T, remoteDir, rel string) {
	t.Helper()
	target := filepath.Join(remoteDir, filepath.FromSlash(rel))
	require.Eventually(t, func() bool {
		_, err := os.Lstat(target)
		return os.IsNotExist(err)
	}, 15*time.Second, 100*time.Millisecond, "remote path %q still exists", rel)
}

func auditSyncLog(t *testing.T, logPath string) {
	t.Helper()
	raw, err := os.ReadFile(logPath)
	require.NoError(t, err, "CP-13 failed: sync log missing at %s", logPath)
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	require.NotEmpty(t, lines, "CP-13 failed: sync log is empty")

	var (
		hasPlaceholder bool
		hasUpload      bool
		hasDelete      bool
		errorLines     []string
	)
	for _, line := range lines {
		if strings.Contains(line, "placeholder_create") {
			hasPlaceholder = true
		}
		if strings.Contains(line, "ondemand: upload") {
			hasUpload = true
		}
		if strings.Contains(line, "delete_remote") {
			hasDelete = true
		}
		if strings.Contains(line, "ERROR :") {
			errorLines = append(errorLines, line)
		}
	}
	assert.True(t, hasPlaceholder, "CP-13 failed: sync log missing placeholder_create records")
	assert.True(t, hasUpload, "CP-13 failed: sync log missing upload records")
	assert.True(t, hasDelete, "CP-13 failed: sync log missing delete_remote records")
	assert.Empty(t, errorLines, "CP-13 failed: unexpected ERROR entries in sync log:\n%s", strings.Join(errorLines, "\n"))
	t.Logf("[CP-13] Sync log audited (%d lines, 0 errors): %s", len(lines), logPath)
}

func dumpSyncLogTail(t *testing.T, logPath string, maxLines int) {
	t.Helper()
	raw, err := os.ReadFile(logPath)
	if err != nil {
		t.Logf("sync log unavailable (%s): %v", logPath, err)
		return
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) > maxLines {
		lines = lines[len(lines)-maxLines:]
	}
	t.Logf("---- tail of %s ----\n%s", logPath, strings.Join(lines, "\n"))
}
