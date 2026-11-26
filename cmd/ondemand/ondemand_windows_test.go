//go:build windows && (amd64 || arm64)

package ondemand

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	_ "github.com/rclone/rclone/backend/local"
	"github.com/rclone/rclone/cmd/ondemand/internal/cfapi"
	"github.com/rclone/rclone/cmd/ondemand/internal/engine"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/filter"
	"github.com/rclone/rclone/fs/walk"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/lib/random"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestMain drives the Windows integration tests via fstest.
func TestMain(m *testing.M) {
	_ = cfapi.PrepareProcess()
	fstest.TestMain(m)
}

var (
	itT1 = fstest.Time("2001-02-03T04:05:06.499999999Z")
	itT2 = fstest.Time("2011-12-25T12:59:59.123456789Z")
	itT3 = fstest.Time("2015-06-07T08:09:10Z")
)

type integrationRun struct {
	*fstest.Run
	t        *testing.T
	ctx      context.Context
	dir      string
	stateDir string
	cfg      engine.Config
	plat     cfapi.LocalPlatform

	eng    *engine.Engine
	cancel context.CancelFunc
	done   chan error
}

func newIntegrationRun(t *testing.T) *integrationRun {
	t.Helper()
	if err := cfapi.PrepareProcess(); err != nil {
		t.Skipf("CFAPI unavailable on this host: %v", err)
	}
	base, err := engine.CanonicalLocalPath(t.TempDir())
	require.NoError(t, err)
	dir := filepath.Join(base, "folder")
	stateDir := filepath.Join(base, "state")

	r := &integrationRun{
		Run:      fstest.NewRun(t),
		t:        t,
		ctx:      context.Background(),
		dir:      dir,
		stateDir: stateDir,
		plat:     cfapi.NewPlatform(),
		cfg: engine.Config{
			LocalPath:    dir,
			StateDir:     stateDir,
			PollInterval: time.Second,
			WriteBack:    100 * time.Millisecond,
			ChangeGrace:  2 * time.Second,
			NoShell:      true,
			Version:      fs.Version,
		},
	}
	r.cfg.RemoteSpec = fs.ConfigString(r.Fremote)
	t.Cleanup(func() {
		r.stop()
		_ = engine.UnregisterRoot(context.Background(), r.dir, r.stateDir, true, true, r.plat)
	})
	return r
}

func (r *integrationRun) start() {
	r.t.Helper()
	eng, err := engine.NewEngine(r.cfg, r.Fremote)
	require.NoError(r.t, err)
	runCtx, cancel := context.WithCancel(r.ctx)
	done := make(chan error, 1)
	go func() {
		done <- eng.Run(runCtx)
	}()
	r.eng = eng
	r.cancel = cancel
	r.done = done
	// Wait until the initial sync pass finishes and registration is active.
	r.wait("waiting for initial sync", func() error {
		snap := eng.Status()
		if snap.LastSync.IsZero() {
			return errors.New("initial sync not finished yet")
		}
		return nil
	})
}

func (r *integrationRun) stop() {
	if r.eng == nil {
		return
	}
	r.cancel()
	<-r.done
	_ = r.eng.Close()
	r.eng = nil
	r.cancel = nil
	r.done = nil
}

func (r *integrationRun) path(name string) string {
	return filepath.Join(r.dir, filepath.FromSlash(name))
}

// user runs a command line in an external process because Windows does not invoke
// CFAPI callbacks for file operations performed by the sync provider process itself.
func (r *integrationRun) user(format string, names ...string) (string, error) {
	paths := make([]any, len(names))
	for i, name := range names {
		if !filepath.IsAbs(name) {
			name = r.path(name)
		}
		paths[i] = `"` + name + `"`
	}
	c := exec.Command("cmd")
	c.SysProcAttr = &syscall.SysProcAttr{CmdLine: "cmd /c " + fmt.Sprintf(format, paths...)}
	out, err := c.CombinedOutput()
	return string(out), err
}

func (r *integrationRun) mustUser(format string, names ...string) string {
	r.t.Helper()
	out, err := r.user(format, names...)
	require.NoError(r.t, err, out)
	return out
}

func (r *integrationRun) list(dir string) []string {
	out, _ := r.user("dir /b %s", dir)
	names := strings.Fields(out)
	if strings.Contains(out, "File Not Found") {
		names = nil
	}
	slices.Sort(names)
	return names
}

func (r *integrationRun) wait(what string, check func() error) {
	r.t.Helper()
	var err error
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if err = check(); err == nil {
			return
		}
	}
	require.NoError(r.t, err, what)
}

func (r *integrationRun) check(name string, dehydrated bool) error {
	st, err := r.plat.Stat(r.dir, name)
	if err != nil {
		return err
	}
	if !st.IsPlaceholder {
		return fmt.Errorf("%s is not a placeholder", name)
	}
	if !st.InSync {
		return fmt.Errorf("%s is not in sync", name)
	}
	isDehydrated := !st.IsFullyHydrated()
	if isDehydrated != dehydrated {
		return fmt.Errorf("%s dehydrated=%v, want %v (onDisk=%d size=%d)", name, isDehydrated, dehydrated, st.OnDisk, st.Size)
	}
	return nil
}

func (r *integrationRun) waitInSync(name string, dehydrated bool) {
	r.t.Helper()
	r.wait("waiting for "+name, func() error {
		return r.check(name, dehydrated)
	})
}

func (r *integrationRun) item(name, content string) fstest.Item {
	r.t.Helper()
	info, err := os.Stat(r.path(name))
	require.NoError(r.t, err)
	return fstest.NewItem(name, content, info.ModTime())
}

func (r *integrationRun) waitRemote(dirs []string, items ...fstest.Item) {
	r.t.Helper()
	want := map[string]int64{}
	for _, dir := range dirs {
		want[dir] = -1
	}
	for _, item := range items {
		want[item.Path] = item.Size
	}
	r.wait("waiting for remote state", func() error {
		objs, gotDirs, err := walk.GetAll(context.Background(), r.Fremote, "", true, -1)
		if err != nil && !errors.Is(err, fs.ErrorDirNotFound) {
			return err
		}
		got := map[string]int64{}
		for _, dir := range gotDirs {
			got[dir.Remote()] = -1
		}
		for _, o := range objs {
			got[o.Remote()] = o.Size()
		}
		if !maps.Equal(got, want) {
			return fmt.Errorf("remote has %v, want %v", got, want)
		}
		return nil
	})
	if dirs == nil {
		dirs = []string{}
	}
	r.CheckRemoteListing(r.t, items, dirs)
}

func (r *integrationRun) read(name string) string {
	r.t.Helper()
	content, err := os.ReadFile(r.path(name))
	require.NoError(r.t, err)
	return string(content)
}

func TestIntegrationListAndHydrate(t *testing.T) {
	r := newIntegrationRun(t)
	content := random.String(3<<20 + 123)
	file1 := r.WriteObject(r.ctx, "big.bin", content, itT1)
	file2 := r.WriteObject(r.ctx, "sub/small.txt", "small", itT2)
	r.start()

	assert.Equal(t, []string{"big.bin", "sub"}, r.list(""))
	assert.Equal(t, []string{"small.txt"}, r.list("sub"))
	assert.NoError(t, r.check("big.bin", true))
	assert.NoError(t, r.check("sub/small.txt", true))

	out := filepath.Join(t.TempDir(), "copy.bin")
	r.mustUser("copy /b %s %s", "big.bin", out)
	got, err := os.ReadFile(out)
	require.NoError(t, err)
	assert.Equal(t, content, string(got))
	r.waitInSync("big.bin", false)

	assert.Equal(t, "small", r.mustUser("type %s", "sub/small.txt"))
	r.waitInSync("sub/small.txt", false)
	r.waitRemote([]string{"sub"}, file1, file2)
}

func TestIntegrationUploadAndModify(t *testing.T) {
	r := newIntegrationRun(t)
	fileTouch := r.WriteObject(r.ctx, "touched.txt", "touched", itT1)
	r.start()

	r.mustUser("echo new>%s", "new.txt")
	r.waitInSync("new.txt", false)
	r.mustUser("echo more>>%s", "new.txt")
	r.waitInSync("new.txt", false)
	file1 := r.item("new.txt", "new\r\nmore\r\n")

	r.mustUser("mkdir %s", "dir/sub")
	r.mustUser("echo deep>%s", "dir/sub/deep.txt")
	r.waitInSync("dir/sub/deep.txt", false)
	file2 := r.item("dir/sub/deep.txt", "deep\r\n")

	// Updating LastWriteTime on a dehydrated placeholder must sync metadata without hydrating.
	out, err := exec.Command("powershell", "-NoProfile", "-Command",
		"(Get-Item '"+r.path("touched.txt")+"').LastWriteTimeUtc = [DateTime]::new(2015,6,7,8,9,10,[DateTimeKind]::Utc)").CombinedOutput()
	require.NoError(t, err, string(out))
	r.waitInSync("touched.txt", true)
	fileTouch.ModTime = itT3

	r.waitRemote([]string{"dir", "dir/sub"}, fileTouch, file1, file2)
}

func TestIntegrationRenameAndDelete(t *testing.T) {
	r := newIntegrationRun(t)
	file1 := r.WriteObject(r.ctx, "one.txt", "one", itT1)
	file2 := r.WriteObject(r.ctx, "sub/two.txt", "two", itT2)
	fileKeep := r.WriteObject(r.ctx, "keep.txt", "keep", itT1)
	r.start()

	r.mustUser("ren %s renamed.txt", "one.txt")
	file1.Path = "renamed.txt"
	r.waitRemote([]string{"sub"}, file1, file2, fileKeep)

	r.mustUser("ren %s dir", "sub")
	file2.Path = "dir/two.txt"
	r.waitRemote([]string{"dir"}, file1, file2, fileKeep)

	r.mustUser("del %s", "renamed.txt")
	r.mustUser("rmdir /s /q %s", "dir")
	r.waitRemote(nil, fileKeep)
}

func TestIntegrationConflict(t *testing.T) {
	r := newIntegrationRun(t)
	r.WriteObject(r.ctx, "file.txt", "original", itT1)
	r.start()
	require.Equal(t, "original", r.mustUser("type %s", "file.txt"))
	r.waitInSync("file.txt", false)

	r.stop()
	fileRemote := r.WriteObject(r.ctx, "file.txt", "changed on remote", itT2)
	require.NoError(t, os.WriteFile(r.path("file.txt"), []byte("changed locally"), 0o666))
	r.start()

	var conflict string
	r.wait("waiting for conflict copy", func() error {
		matches, err := filepath.Glob(r.path("file (conflict *).txt"))
		if err != nil || len(matches) != 1 {
			return fmt.Errorf("found conflicts %v: %v", matches, err)
		}
		conflict = filepath.Base(matches[0])
		return r.check(conflict, false)
	})
	r.waitRemote(nil, fileRemote, r.item(conflict, "changed locally"))
	r.waitInSync("file.txt", true)
	assert.Equal(t, "changed on remote", r.mustUser("type %s", "file.txt"))
}

func TestIntegrationPinAndUnpin(t *testing.T) {
	r := newIntegrationRun(t)
	r.WriteObject(r.ctx, "file.txt", "content", itT1)
	r.WriteObject(r.ctx, "sub/deep/file.txt", "deep", itT1)
	r.start()

	// Single file pin, unpin, and verify re-read stays hydrated.
	r.mustUser("attrib +p %s", "file.txt")
	r.waitInSync("file.txt", false)
	r.mustUser("attrib -p +u %s", "file.txt")
	r.waitInSync("file.txt", true)
	assert.Equal(t, "content", r.mustUser("type %s", "file.txt"))
	r.waitInSync("file.txt", false)

	// Recursive directory pin and unpin.
	r.mustUser("attrib +p %s", "sub")
	r.waitInSync("sub/deep/file.txt", false)
	r.mustUser("attrib -p +u %s", "sub")
	r.waitInSync("sub/deep/file.txt", true)
}

func TestIntegrationFilter(t *testing.T) {
	r := newIntegrationRun(t)
	fi, err := filter.NewFilter(nil)
	require.NoError(t, err)
	require.NoError(t, fi.AddRule("- *.tmp"))
	r.ctx = filter.ReplaceConfig(r.ctx, fi)

	file1 := r.WriteObject(r.ctx, "one.txt", "one", itT1)
	fileTmp := r.WriteObject(r.ctx, "remote.tmp", "tmp", itT1)
	r.start()
	assert.Equal(t, []string{"one.txt"}, r.list(""))

	r.mustUser("echo tmp>%s", "local.tmp")
	r.mustUser("echo new>%s", "new.txt")
	r.waitInSync("new.txt", false)
	r.waitRemote(nil, file1, fileTmp, r.item("new.txt", "new\r\n"))
}

func TestIntegrationRestartAndUnregister(t *testing.T) {
	r := newIntegrationRun(t)
	r.WriteObject(r.ctx, "one.txt", "one", itT1)
	r.start()
	assert.Equal(t, "one", r.mustUser("type %s", "one.txt"))
	r.waitInSync("one.txt", false)
	r.stop()

	// Hydrated file remains readable while stopped.
	assert.Equal(t, "one", r.read("one.txt"))
	r.WriteObject(r.ctx, "one.txt", "one updated", itT2)
	r.WriteObject(r.ctx, "two.txt", "two", itT2)
	r.start()

	r.wait("waiting for remote updates after restart", func() error {
		if !slices.Equal(r.list(""), []string{"one.txt", "two.txt"}) {
			return errors.New("listing not yet updated")
		}
		return r.check("one.txt", true)
	})
	assert.Equal(t, "one updated", r.mustUser("type %s", "one.txt"))
	r.waitInSync("one.txt", false)
	r.stop()

	// Safe unregister refuses while unhydrated placeholder two.txt exists, succeeds with force.
	err := engine.UnregisterRoot(context.Background(), r.dir, r.stateDir, true, false, r.plat)
	require.Error(t, err)
	require.NoError(t, engine.UnregisterRoot(context.Background(), r.dir, r.stateDir, true, true, r.plat))
	assert.Equal(t, "one updated", r.read("one.txt"))
}

func TestIntegrationHydratePreservesModTime(t *testing.T) {
	r := newIntegrationRun(t)
	bigContent := random.String(3<<20 + 123)
	r.WriteObject(r.ctx, "big.bin", bigContent, itT1)
	r.WriteObject(r.ctx, "implicit.txt", "implicit hydrate body", itT1)
	r.WriteObject(r.ctx, "pinned.txt", "pinned hydrate body", itT2)
	r.start()

	statMT := func(name string) time.Time {
		st, err := r.plat.Stat(r.dir, name)
		require.NoError(t, err)
		return st.ModTime
	}
	waitStamp := func(name string) cfapi.SyncStamp {
		var got cfapi.SyncStamp
		r.wait("waiting for SyncStamp on "+name, func() error {
			st, ok, err := r.plat.ReadSyncStamp(r.dir, name)
			if err != nil {
				return err
			}
			if !ok {
				return errors.New("sync stamp not written yet")
			}
			got = st
			return nil
		})
		return got
	}

	wantT1 := itT1.UTC().Truncate(100 * time.Nanosecond)
	wantT2 := itT2.UTC().Truncate(100 * time.Nanosecond)
	wantT3 := itT3.UTC().Truncate(100 * time.Nanosecond)
	assert.Equal(t, wantT1, statMT("big.bin"), "placeholder mtime before multi-chunk hydrate")
	assert.Equal(t, wantT1, statMT("implicit.txt"), "placeholder mtime before implicit hydrate")
	assert.Equal(t, wantT2, statMT("pinned.txt"), "placeholder mtime before pin hydrate")

	// 1. Multi-chunk implicit hydration.
	out := filepath.Join(t.TempDir(), "big.bin")
	r.mustUser("copy /b %s %s", "big.bin", out)
	r.waitInSync("big.bin", false)
	waitStamp("big.bin")
	assert.Equal(t, wantT1, statMT("big.bin"), "mtime after multi-chunk hydrate and SyncStamp")

	// 2. Small file implicit hydration.
	assert.Equal(t, "implicit hydrate body", r.mustUser("type %s", "implicit.txt"))
	r.waitInSync("implicit.txt", false)
	waitStamp("implicit.txt")
	assert.Equal(t, wantT1, statMT("implicit.txt"), "mtime after implicit hydrate and SyncStamp")

	// 3. Explicit hydration via pin (+p).
	r.mustUser("attrib +p %s", "pinned.txt")
	r.waitInSync("pinned.txt", false)
	waitStamp("pinned.txt")
	assert.Equal(t, wantT2, statMT("pinned.txt"), "mtime after pin hydrate and SyncStamp")

	// 4. Remote mtime update on an already-stamped file followed by re-hydration
	// must overwrite the existing SyncStamp ADS without bumping LastWriteTime.
	r.WriteObject(r.ctx, "implicit.txt", "implicit hydrate body", itT3)
	r.wait("waiting for remote mtime refresh on implicit.txt", func() error {
		if err := r.check("implicit.txt", true); err != nil {
			return err
		}
		if got := statMT("implicit.txt"); !got.Equal(wantT3) {
			return fmt.Errorf("mtime=%v want=%v", got, wantT3)
		}
		return nil
	})
	assert.Equal(t, "implicit hydrate body", r.mustUser("type %s", "implicit.txt"))
	r.waitInSync("implicit.txt", false)
	r.wait("waiting for updated SyncStamp on implicit.txt", func() error {
		st, ok, err := r.plat.ReadSyncStamp(r.dir, "implicit.txt")
		if err != nil {
			return err
		}
		if !ok || st.ModTimeNS != wantT3.UnixNano() {
			return fmt.Errorf("stamp not refreshed yet: ok=%v mtime=%d", ok, st.ModTimeNS)
		}
		return nil
	})
	assert.Equal(t, wantT3, statMT("implicit.txt"), "mtime after re-hydrate and SyncStamp rewrite")

	// 5. Direct SyncStamp overwrite from longer payload to shorter payload must preserve mtime and truncate cleanly.
	st, err := r.plat.Stat(r.dir, "implicit.txt")
	require.NoError(t, err)
	longStamp := cfapi.SyncStamp{
		Remote:    r.cfg.RemoteSpec,
		RemoteRev: "very-long-remote-revision-string-0123456789",
		FileID:    st.FileID,
		Size:      st.Size,
		ModTimeNS: st.ModTime.UnixNano(),
	}
	require.NoError(t, r.plat.WriteSyncStamp(r.dir, "implicit.txt", longStamp))
	assert.Equal(t, wantT3, statMT("implicit.txt"), "mtime after long WriteSyncStamp")

	shortStamp := longStamp
	shortStamp.RemoteRev = "r2"
	require.NoError(t, r.plat.WriteSyncStamp(r.dir, "implicit.txt", shortStamp))
	assert.Equal(t, wantT3, statMT("implicit.txt"), "mtime after short WriteSyncStamp")
	readBack, ok, err := r.plat.ReadSyncStamp(r.dir, "implicit.txt")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, shortStamp, readBack)
}
