//go:build unix

package ondemand

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/rclone/rclone/cmd/ondemand/internal/engine"
	"github.com/rclone/rclone/cmd/ondemand/internal/fuseplat"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/object"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCtlSocketStatusFreeHydratePin(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	memFs, err := fs.NewFs(ctx, ":memory:ondemand-ctl-sock-test")
	require.NoError(t, err)
	payload := []byte("hello-ctl-socket")
	src := object.NewStaticObjectInfo("doc.txt", time.Now().UTC(), int64(len(payload)), true, nil, memFs)
	_, err = memFs.Put(ctx, bytes.NewReader(payload), src)
	require.NoError(t, err)

	root := t.TempDir()
	mountDir := filepath.Join(root, "mnt")
	stateDir := filepath.Join(root, "state")

	plat := fuseplat.New(fuseplat.Options{
		StateDir: stateDir,
		NoMount:  true,
	})
	defer func() { _ = plat.Close() }()

	eng, err := engine.NewEngine(engine.Config{
		RemoteSpec:   ":memory:ondemand-ctl-sock-test",
		LocalPath:    mountDir,
		StateDir:     stateDir,
		PollInterval: time.Hour,
		Platform:     plat,
	}, memFs)
	require.NoError(t, err)
	defer func() { _ = eng.Close() }()

	stopCtl := startCtlServer(eng)
	defer stopCtl()

	// Verify socket permissions are strictly 0600.
	info, err := os.Stat(ctlSocketPath(stateDir))
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())

	runDone := make(chan error, 1)
	go func() { runDone <- eng.Run(ctx) }()
	defer func() {
		cancel()
		assert.NoError(t, <-runDone)
	}()

	// Wait for initial sync to project doc.txt.
	require.Eventually(t, func() bool {
		st, handled, err := tryCtlStatus(stateDir)
		return handled && err == nil && st.Running && st.TrackedFiles == 1
	}, 5*time.Second, 20*time.Millisecond)

	// Hydrate via ctl.sock.
	handled, err := tryCtlHydrate(stateDir, "doc.txt")
	require.True(t, handled)
	require.NoError(t, err)
	ent, err := plat.Stat(eng.LocalPath(), "doc.txt")
	require.NoError(t, err)
	assert.True(t, ent.IsFullyHydrated())
	assert.Equal(t, int64(len(payload)), ent.OnDisk)

	// Free all via ctl.sock (no FUSE xattr walk needed).
	handled, freed, skipped, err := tryCtlFree(stateDir, "")
	require.True(t, handled)
	require.NoError(t, err)
	assert.Equal(t, 1, freed)
	assert.Equal(t, 0, skipped)
	ent, err = plat.Stat(eng.LocalPath(), "doc.txt")
	require.NoError(t, err)
	assert.Equal(t, int64(0), ent.OnDisk)

	// Pin via ctl.sock -> triggers engine hydration.
	handled, err = tryCtlPin(stateDir, "doc.txt", "pinned")
	require.True(t, handled)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		e, serr := plat.Stat(eng.LocalPath(), "doc.txt")
		return serr == nil && e.IsFullyHydrated()
	}, 5*time.Second, 50*time.Millisecond)

	// Shutdown removes ctl.sock cleanly.
	stopCtl()
	_, statErr := os.Stat(ctlSocketPath(stateDir))
	assert.ErrorIs(t, statErr, os.ErrNotExist)
}
