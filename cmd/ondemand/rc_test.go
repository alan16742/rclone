package ondemand

import (
	"context"
	"path/filepath"
	"testing"

	_ "github.com/rclone/rclone/backend/memory"
	"github.com/rclone/rclone/cmd/ondemand/internal/cfapi"
	"github.com/rclone/rclone/cmd/ondemand/internal/engine"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/rc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type noopPlatform struct {
	cfapi.LocalPlatform
	hydrated   []string
	dehydrated []string
}

func (noopPlatform) VolumeSerial(string) (uint64, error) { return 42, nil }

func (p *noopPlatform) Hydrate(_ context.Context, _, relPath string) error {
	p.hydrated = append(p.hydrated, relPath)
	return nil
}

func (p *noopPlatform) Dehydrate(_ context.Context, _, relPath string) error {
	p.dehydrated = append(p.dehydrated, relPath)
	return nil
}

func TestRCStatus(t *testing.T) {
	ctx := context.Background()
	f, err := fs.NewFs(ctx, ":memory:ondemand-rc-status")
	require.NoError(t, err)

	localDir := filepath.Join(t.TempDir(), "sync")
	stateDir := filepath.Join(t.TempDir(), "state")

	eng, err := engine.NewEngine(engine.Config{
		RemoteSpec: ":memory:ondemand-rc-status",
		LocalPath:  localDir,
		StateDir:   stateDir,
		Platform:   &noopPlatform{},
	}, f)
	require.NoError(t, err)
	registerActiveEngine(eng)
	defer func() {
		unregisterActiveEngine(eng)
		_ = eng.Close()
	}()

	call := rc.Calls.Get("ondemand/status")
	require.NotNil(t, call)

	// Query all active roots in this process.
	out, err := call.Fn(ctx, rc.Params{})
	require.NoError(t, err)
	roots, ok := out["roots"].([]engine.StatusSnapshot)
	require.True(t, ok)
	require.Len(t, roots, 1)
	assert.True(t, roots[0].Running)
	assert.Equal(t, ":memory:ondemand-rc-status", roots[0].Remote)

	// Query by local_path.
	out, err = call.Fn(ctx, rc.Params{"local_path": localDir})
	require.NoError(t, err)
	snap, ok := out["status"].(engine.StatusSnapshot)
	require.True(t, ok)
	assert.True(t, snap.Running)
	assert.Equal(t, stateDir, snap.StateDir)

	// Querying a root running outside this process's active registry returns ErrLocked.
	unregisterActiveEngine(eng)
	_, err = call.Fn(ctx, rc.Params{"state_dir": stateDir})
	require.ErrorIs(t, err, engine.ErrLocked)

	// Query after stopping via state_dir reads offline state.db.
	require.NoError(t, eng.Close())

	out, err = call.Fn(ctx, rc.Params{"state_dir": stateDir})
	require.NoError(t, err)
	snap, ok = out["status"].(engine.StatusSnapshot)
	require.True(t, ok)
	assert.False(t, snap.Running)
	assert.Equal(t, "stopped", snap.Phase)
}

func TestRCFreeAndHydrate(t *testing.T) {
	ctx := context.Background()
	f, err := fs.NewFs(ctx, ":memory:ondemand-rc-free")
	require.NoError(t, err)

	localDir := filepath.Join(t.TempDir(), "sync")
	stateDir := filepath.Join(t.TempDir(), "state")
	plat := &noopPlatform{}

	eng, err := engine.NewEngine(engine.Config{
		RemoteSpec: ":memory:ondemand-rc-free",
		LocalPath:  localDir,
		StateDir:   stateDir,
		Platform:   plat,
	}, f)
	require.NoError(t, err)
	registerActiveEngine(eng)
	defer func() {
		unregisterActiveEngine(eng)
		_ = eng.Close()
	}()

	hydrateCall := rc.Calls.Get("ondemand/hydrate")
	require.NotNil(t, hydrateCall)
	out, err := hydrateCall.Fn(ctx, rc.Params{"rel_path": "docs/a.txt"})
	require.NoError(t, err)
	assert.Equal(t, true, out["hydrated"])
	assert.Equal(t, []string{"docs/a.txt"}, plat.hydrated)

	freeCall := rc.Calls.Get("ondemand/free")
	require.NotNil(t, freeCall)
	out, err = freeCall.Fn(ctx, rc.Params{"rel_path": "docs/a.txt", "local_path": localDir})
	require.NoError(t, err)
	assert.Equal(t, true, out["freed"])
	assert.Equal(t, []string{"docs/a.txt"}, plat.dehydrated)
}
