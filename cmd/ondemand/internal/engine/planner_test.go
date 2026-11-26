package engine

import (
	"testing"
	"time"

	"github.com/rclone/rclone/cmd/ondemand/internal/cfapi"
	"github.com/rclone/rclone/cmd/ondemand/internal/remote"
	"github.com/rclone/rclone/fs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPlanThreeWayCases(t *testing.T) {
	now := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	baseTime := now.Add(-time.Hour)
	newTime := now.Add(-time.Minute)

	t.Run("remote update refreshes clean local", func(t *testing.T) {
		b := BaseEntry{ItemID: "1", RelPath: "a.txt", LocalFileID: "fid1", Identity: "id1", Size: 10, RemoteRev: "10,v1"}
		l := cfapi.Entry{RelPath: "a.txt", FileID: "fid1", Identity: "id1", Size: 10, IsPlaceholder: true, InSync: true}
		r := remote.Entry{RelPath: "a.txt", Size: 20, Rev: "20,v2"}
		acts := Plan(map[string]BaseEntry{"a.txt": b}, map[string]cfapi.Entry{"a.txt": l}, map[string]remote.Entry{"a.txt": r}, PlanOptions{Precision: time.Second, Now: now})
		require.Len(t, acts, 1)
		assert.Equal(t, ActionUpdateLocalPlaceholder, acts[0].Kind)
	})

	t.Run("both modified preserves conflict copy", func(t *testing.T) {
		b := BaseEntry{ItemID: "1", RelPath: "docs/a.txt", LocalFileID: "fid1", Identity: "id1", Size: 10, RemoteRev: "10,v1"}
		l := cfapi.Entry{RelPath: "docs/a.txt", FileID: "fid1", Identity: "id1", Size: 15, IsPlaceholder: true, InSync: false, Modified: 15}
		r := remote.Entry{RelPath: "docs/a.txt", Size: 20, Rev: "20,v2"}
		acts := Plan(map[string]BaseEntry{"docs/a.txt": b}, map[string]cfapi.Entry{"docs/a.txt": l}, map[string]remote.Entry{"docs/a.txt": r}, PlanOptions{Precision: time.Second, Now: now})
		require.Len(t, acts, 1)
		assert.Equal(t, ActionConflictPreserve, acts[0].Kind)
		assert.Equal(t, "docs/a (conflict 20261124-120000).txt", acts[0].ConflictPath)
	})

	t.Run("local delete vs remote edit restores remote", func(t *testing.T) {
		b := BaseEntry{ItemID: "1", RelPath: "a.txt", LocalFileID: "fid1", Identity: "id1", Size: 10, RemoteRev: "10,v1"}
		r := remote.Entry{RelPath: "a.txt", Size: 20, Rev: "20,v2"}
		acts := Plan(map[string]BaseEntry{"a.txt": b}, map[string]cfapi.Entry{}, map[string]remote.Entry{"a.txt": r}, PlanOptions{Precision: time.Second, Now: now})
		require.Len(t, acts, 1)
		assert.Equal(t, ActionCreateLocalPlaceholder, acts[0].Kind)
	})

	t.Run("local dir delete vs remote new child keeps dir", func(t *testing.T) {
		base := map[string]BaseEntry{
			"dir": {ItemID: "d1", RelPath: "dir", IsDir: true},
		}
		rem := map[string]remote.Entry{
			"dir":           {RelPath: "dir", IsDir: true},
			"dir/fresh.txt": {RelPath: "dir/fresh.txt", Size: 5, Rev: "5,v1"},
		}
		acts := Plan(base, map[string]cfapi.Entry{}, rem, PlanOptions{Precision: time.Second, Now: now})
		require.Len(t, acts, 2)
		assert.Equal(t, ActionCreateLocalPlaceholder, acts[0].Kind)
		assert.Equal(t, "dir", acts[0].RelPath)
		assert.Equal(t, ActionCreateLocalPlaceholder, acts[1].Kind)
		assert.Equal(t, "dir/fresh.txt", acts[1].RelPath)
	})

	t.Run("local rename propagates as MoveRemote", func(t *testing.T) {
		base := map[string]BaseEntry{
			"old.txt": {ItemID: "1", RelPath: "old.txt", LocalFileID: "fid1", Identity: "id1", Size: 10, RemoteRev: "10,v1"},
		}
		loc := map[string]cfapi.Entry{
			"new.txt": {RelPath: "new.txt", FileID: "fid1", Identity: "id1", Size: 10, IsPlaceholder: true, InSync: true},
		}
		rem := map[string]remote.Entry{
			"old.txt": {RelPath: "old.txt", Size: 10, Rev: "10,v1"},
		}
		acts := Plan(base, loc, rem, PlanOptions{Precision: time.Second, Now: now})
		require.Len(t, acts, 1)
		assert.Equal(t, ActionMoveRemote, acts[0].Kind)
		assert.Equal(t, "old.txt", acts[0].OldRelPath)
		assert.Equal(t, "new.txt", acts[0].RelPath)
	})

	t.Run("resync merges equal files and preserves differing files", func(t *testing.T) {
		loc := map[string]cfapi.Entry{
			"same.txt": {RelPath: "same.txt", Size: 10, ModTime: baseTime},
			"diff.txt": {RelPath: "diff.txt", Size: 11, ModTime: newTime},
		}
		rem := map[string]remote.Entry{
			"same.txt": {RelPath: "same.txt", Size: 10, ModTime: baseTime, Rev: "10,same"},
			"diff.txt": {RelPath: "diff.txt", Size: 99, ModTime: baseTime, Rev: "99,diff"},
		}
		acts := Plan(nil, loc, rem, PlanOptions{Precision: time.Second, Resync: true, Now: now})
		require.Len(t, acts, 2)
		assert.Equal(t, ActionConvergeBase, acts[0].Kind)
		assert.Equal(t, "same.txt", acts[0].RelPath)
		assert.Equal(t, ActionConflictPreserve, acts[1].Kind)
		assert.Equal(t, "diff.txt", acts[1].RelPath)
	})

	t.Run("resync-size-only converges same-size files with different mtimes", func(t *testing.T) {
		loc := map[string]cfapi.Entry{
			"big.bin": {RelPath: "big.bin", Size: 1024, ModTime: newTime},
		}
		rem := map[string]remote.Entry{
			"big.bin": {RelPath: "big.bin", Size: 1024, Rev: "1024"},
		}
		acts := Plan(nil, loc, rem, PlanOptions{Precision: time.Second, Resync: true, ResyncSizeOnly: true, Now: now})
		require.Len(t, acts, 1)
		assert.Equal(t, ActionConvergeBase, acts[0].Kind)
		assert.Equal(t, "big.bin", acts[0].RelPath)
	})

	t.Run("directory deletes are ordered bottom-up", func(t *testing.T) {
		base := map[string]BaseEntry{
			"a":       {ItemID: "1", RelPath: "a", IsDir: true},
			"a/b":     {ItemID: "2", RelPath: "a/b", IsDir: true},
			"a/b/f.t": {ItemID: "3", RelPath: "a/b/f.t", Size: 1, RemoteRev: "1,v1"},
		}
		rem := map[string]remote.Entry{
			"a":       {RelPath: "a", IsDir: true},
			"a/b":     {RelPath: "a/b", IsDir: true},
			"a/b/f.t": {RelPath: "a/b/f.t", Size: 1, Rev: "1,v1"},
		}
		acts := Plan(base, map[string]cfapi.Entry{}, rem, PlanOptions{Precision: time.Second, Now: now})
		require.Len(t, acts, 3)
		assert.Equal(t, "a/b/f.t", acts[0].RelPath)
		assert.Equal(t, "a/b", acts[1].RelPath)
		assert.Equal(t, "a", acts[2].RelPath)
	})

	t.Run("zero remote modtime does not short-circuit equality on resync", func(t *testing.T) {
		loc := map[string]cfapi.Entry{
			"s3.bin":  {RelPath: "s3.bin", FileID: "f1", Size: 10, ModTime: baseTime, IsPlaceholder: true, InSync: true, OnDisk: 10},
			"ord.bin": {RelPath: "ord.bin", FileID: "f2", Size: 10, ModTime: baseTime, IsPlaceholder: false, OnDisk: 10},
		}
		rem := map[string]remote.Entry{
			"s3.bin":  {RelPath: "s3.bin", Size: 10},
			"ord.bin": {RelPath: "ord.bin", Size: 10},
		}
		acts := Plan(nil, loc, rem, PlanOptions{Precision: time.Second, Resync: true, Now: now})
		require.Len(t, acts, 2)
		byPath := map[string]ActionKind{}
		for _, a := range acts {
			byPath[a.RelPath] = a.Kind
		}
		assert.Equal(t, ActionUpdateLocalPlaceholder, byPath["s3.bin"])
		assert.Equal(t, ActionConflictPreserve, byPath["ord.bin"])
	})

	t.Run("file phases group same action kinds contiguously", func(t *testing.T) {
		loc := map[string]cfapi.Entry{
			"b.txt": {RelPath: "b.txt", FileID: "f1", Size: 1, ModTime: newTime},
			"d.txt": {RelPath: "d.txt", FileID: "f2", Size: 1, ModTime: newTime},
		}
		rem := map[string]remote.Entry{
			"a.txt": {RelPath: "a.txt", Size: 1, ModTime: newTime, Rev: "1,a"},
			"c.txt": {RelPath: "c.txt", Size: 1, ModTime: newTime, Rev: "1,c"},
		}
		acts := Plan(nil, loc, rem, PlanOptions{Precision: time.Second, Now: now})
		require.Len(t, acts, 4)
		assert.Equal(t, ActionCreateLocalPlaceholder, acts[0].Kind)
		assert.Equal(t, ActionCreateLocalPlaceholder, acts[1].Kind)
		assert.Equal(t, ActionUploadLocal, acts[2].Kind)
		assert.Equal(t, ActionUploadLocal, acts[3].Kind)
	})

	t.Run("ModTimeNotSupported does not assume same-size files are equal by modtime", func(t *testing.T) {
		loc := map[string]cfapi.Entry{
			"note.md": {RelPath: "note.md", FileID: "f1", Size: 10, ModTime: newTime, OnDisk: 10},
		}
		rem := map[string]remote.Entry{
			"note.md": {RelPath: "note.md", Size: 10, ModTime: baseTime, Rev: "10"},
		}
		acts := Plan(nil, loc, rem, PlanOptions{Precision: fs.ModTimeNotSupported, Now: now})
		require.Len(t, acts, 1)
		assert.Equal(t, ActionConflictPreserve, acts[0].Kind)
	})
}
