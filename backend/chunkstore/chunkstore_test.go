// Test the chunkstore filesystem interface.
package chunkstore_test

import (
	"bytes"
	"context"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/rclone/rclone/backend/all"
	"github.com/rclone/rclone/backend/chunkstore"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/config/obscure"
	"github.com/rclone/rclone/fs/object"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/fstest/fstests"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	unimplementableFsMethods = []string{
		"UnWrap",
		"WrapFs",
		"SetWrapper",
		"PublicLink",
		"PutUnchecked",
		"MergeDirs",
		"CleanUp",
		"ListP",
		"OpenWriterAt",
		"OpenChunkWriter",
		"UserInfo",
		"Disconnect",
	}
	unimplementableObjectMethods = []string{
		"MimeType",
		"UnWrap",
		"GetTier",
		"SetTier",
	}
)

func baseOpt(name string) *fstests.Opt {
	return &fstests.Opt{
		RemoteName:                   name + ":",
		NilObject:                    (*chunkstore.Object)(nil),
		UnimplementableFsMethods:     unimplementableFsMethods,
		UnimplementableObjectMethods: unimplementableObjectMethods,
		QuickTestOK:                  true,
	}
}

// TestIntegration runs standard integration tests against -remote if set, or against
// a local-backed chunkstore remote otherwise.
func TestIntegration(t *testing.T) {
	opt := &fstests.Opt{
		RemoteName:                   *fstest.RemoteName,
		NilObject:                    (*chunkstore.Object)(nil),
		UnimplementableFsMethods:     unimplementableFsMethods,
		UnimplementableObjectMethods: unimplementableObjectMethods,
	}
	if *fstest.RemoteName == "" {
		tmp := t.TempDir()
		name := "TestChunkstoreLocal"
		opt = baseOpt(name)
		opt.ExtraConfig = []fstests.ExtraConfigItem{
			{Name: name, Key: "type", Value: "chunkstore"},
			{Name: name, Key: "remote", Value: tmp},
			{Name: name, Key: "chunk_size", Value: "512B"},
			{Name: name, Key: "index_cache_dir", Value: filepath.Join(tmp, "cache")},
			{Name: name, Key: "index_refresh_time", Value: "0s"},
		}
	}
	fstests.Run(t, opt)
}

// TestIntegrationMemory tests chunkstore over the in-memory object-store backend.
func TestIntegrationMemory(t *testing.T) {
	if *fstest.RemoteName != "" {
		t.Skip("Skipping as -remote set")
	}
	name := "TestChunkstoreMemory"
	opt := baseOpt(name)
	opt.ExtraConfig = []fstests.ExtraConfigItem{
		{Name: name, Key: "type", Value: "chunkstore"},
		{Name: name, Key: "remote", Value: ":memory:chunkstore-int-mem"},
		{Name: name, Key: "chunk_size", Value: "512B"},
		{Name: name, Key: "index_cache_dir", Value: "off"},
		{Name: name, Key: "index_refresh_time", Value: "0s"},
	}
	fstests.Run(t, opt)
}

// TestIntegrationSplitMetaAndChunk tests heterogeneous meta_remote (:memory:) + chunk_remote (local).
func TestIntegrationSplitMetaAndChunk(t *testing.T) {
	if *fstest.RemoteName != "" {
		t.Skip("Skipping as -remote set")
	}
	tmp := t.TempDir()
	name := "TestChunkstoreSplit"
	opt := baseOpt(name)
	opt.ExtraConfig = []fstests.ExtraConfigItem{
		{Name: name, Key: "type", Value: "chunkstore"},
		{Name: name, Key: "meta_remote", Value: ":memory:chunkstore-int-split-meta"},
		{Name: name, Key: "chunk_remote", Value: filepath.Join(tmp, "chunks")},
		{Name: name, Key: "chunk_size", Value: "1024B"},
		{Name: name, Key: "index_cache_dir", Value: "off"},
		{Name: name, Key: "index_refresh_time", Value: "0s"},
	}
	fstests.Run(t, opt)
}

// TestChangeNotifyEndToEnd tests live ChangeNotify polling driven by incremental n~ SSTables
// through crypt -> chunkstore.
func TestChangeNotifyEndToEnd(t *testing.T) {
	if *fstest.RemoteName != "" {
		t.Skip("Skipping as -remote set")
	}
	ctx := context.Background()
	fstest.Initialise()

	tmp := t.TempDir()
	csName := "TestCNLiveCS"
	cryptName := "TestCNLiveCrypt"

	config.FileSetValue(csName, "type", "chunkstore")
	config.FileSetValue(csName, "meta_remote", ":memory:chunkstore-cn-live-meta")
	config.FileSetValue(csName, "chunk_remote", filepath.Join(tmp, "chunks"))
	config.FileSetValue(csName, "chunk_size", "512B")
	config.FileSetValue(csName, "index_cache_dir", "off")

	config.FileSetValue(cryptName, "type", "crypt")
	config.FileSetValue(cryptName, "remote", csName+":")
	config.FileSetValue(cryptName, "filename_encryption", "standard")
	config.FileSetValue(cryptName, "directory_name_encryption", "true")
	config.FileSetValue(cryptName, "password", obscure.MustObscure("cn-pass"))

	cryptFs, err := fs.NewFs(ctx, cryptName+":")
	require.NoError(t, err)
	doCN := cryptFs.Features().ChangeNotify
	require.NotNil(t, doCN, "crypt -> chunkstore must advertise ChangeNotify")

	var mu sync.Mutex
	seenFiles := map[string]struct{}{}
	seenDirs := map[string]struct{}{}

	pollCh := make(chan time.Duration, 1)
	doCN(ctx, func(p string, et fs.EntryType) {
		mu.Lock()
		if et == fs.EntryDirectory {
			seenDirs[p] = struct{}{}
		} else {
			seenFiles[p] = struct{}{}
		}
		mu.Unlock()
	}, pollCh)
	defer close(pollCh)
	pollCh <- 40 * time.Millisecond

	require.NoError(t, cryptFs.Mkdir(ctx, "docs"))
	_, err = cryptFs.Put(ctx, strings.NewReader("encrypted change notify"), object.NewStaticObjectInfo("docs/secret.txt", time.Now().UTC(), 23, true, nil, nil))
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		_, hasDir := seenDirs["docs"]
		_, hasFile := seenFiles["docs/secret.txt"]
		return hasDir && hasFile
	}, 3*time.Second, 25*time.Millisecond)
}

// TestCryptOverlayAnd255ByteChineseNames verifies crypt -> chunkstore -> (local meta + local chunks),
// including 255+ byte raw Chinese filenames that encrypt to 410+ bytes on a 255-byte-limit local meta backend.
func TestCryptOverlayAnd255ByteChineseNames(t *testing.T) {
	if *fstest.RemoteName != "" {
		t.Skip("Skipping as -remote set")
	}
	ctx := context.Background()
	fstest.Initialise()

	tmp := t.TempDir()
	csName := "TestCryptOverlayCS"
	cryptName := "TestCryptOverlay"

	config.FileSetValue(csName, "type", "chunkstore")
	config.FileSetValue(csName, "meta_remote", filepath.Join(tmp, "meta"))
	config.FileSetValue(csName, "chunk_remote", filepath.Join(tmp, "chunks"))
	config.FileSetValue(csName, "chunk_size", "4096B")
	config.FileSetValue(csName, "index_cache_dir", filepath.Join(tmp, "cache"))

	config.FileSetValue(cryptName, "type", "crypt")
	config.FileSetValue(cryptName, "remote", csName+":")
	config.FileSetValue(cryptName, "filename_encryption", "standard")
	config.FileSetValue(cryptName, "directory_name_encryption", "true")
	config.FileSetValue(cryptName, "password", obscure.MustObscure("super-secret-password"))
	config.FileSetValue(cryptName, "password2", obscure.MustObscure("super-secret-salt"))

	cryptFs, err := fs.NewFs(ctx, cryptName+":")
	require.NoError(t, err)

	// 1. Deeply nested path (12 levels) with a full 255-byte Chinese filename (83*3 + 4 = 253B -> >410B encrypted).
	deepDir := "层1/层2/层3/层4/层5/层6/层7/层8/层9/层10/层11/层12"
	cjkFile := strings.Repeat("测", 83) + ".dat"
	fullPath := deepDir + "/" + cjkFile

	// Payload spans multiple 64 KiB crypt blocks and multiple 4 KiB chunkstore chunks (~150 KiB).
	payload := bytes.Repeat([]byte("0123456789abcdef-chunkstore-crypt-payload!"), 3600)
	mt := time.Date(2026, 5, 6, 7, 8, 9, 500000000, time.UTC)
	obj, err := cryptFs.Put(ctx, bytes.NewReader(payload), object.NewStaticObjectInfo(fullPath, mt, int64(len(payload)), true, nil, nil))
	require.NoError(t, err)
	assert.Equal(t, int64(len(payload)), obj.Size())
	assert.Equal(t, mt, obj.ModTime(ctx))

	// 2. Verify full read matches byte-for-byte.
	rc, err := obj.Open(ctx)
	require.NoError(t, err)
	got, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.NoError(t, rc.Close())
	assert.Equal(t, payload, got)

	// 3. Verify Range read crossing crypt block (64 KiB) and chunkstore chunk (4 KiB) boundaries.
	start, end := int64(65000), int64(70500)
	rc, err = obj.Open(ctx, &fs.RangeOption{Start: start, End: end})
	require.NoError(t, err)
	gotRange, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.NoError(t, rc.Close())
	assert.Equal(t, payload[start:end+1], gotRange)

	// 4. Verify O(1) DirMove through crypt preserves the nested 255-byte file.
	require.NotNil(t, cryptFs.Features().DirMove)
	require.NoError(t, cryptFs.Features().DirMove(ctx, cryptFs, "层1", "已移动目录"))
	movedObj, err := cryptFs.NewObject(ctx, strings.Replace(fullPath, "层1/", "已移动目录/", 1))
	require.NoError(t, err)
	rc, err = movedObj.Open(ctx, &fs.SeekOption{Offset: 100000})
	require.NoError(t, err)
	tail, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.NoError(t, rc.Close())
	assert.Equal(t, payload[100000:], tail)

	// 5. Verify even a 274-byte Chinese filename (encrypts to ~450B) works on local 255-byte-limit meta_remote.
	extraLong := strings.Repeat("长", 90) + ".txt"
	longObj, err := cryptFs.Put(ctx, strings.NewReader("super-long-ok"), object.NewStaticObjectInfo(extraLong, mt, 13, true, nil, nil))
	require.NoError(t, err)
	rc, err = longObj.Open(ctx)
	require.NoError(t, err)
	longBody, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.NoError(t, rc.Close())
	assert.Equal(t, "super-long-ok", string(longBody))
}
