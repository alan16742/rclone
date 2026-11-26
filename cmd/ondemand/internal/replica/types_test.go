package replica

import (
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCancelOverlaps(t *testing.T) {
	assert.True(t, CancelOverlaps(0, 100, 50, 10))
	assert.True(t, CancelOverlaps(50, 100, 0, -1))
	assert.False(t, CancelOverlaps(0, 100, 100, 10))
	assert.False(t, CancelOverlaps(0, 100, 50, 0))
	assert.False(t, CancelOverlaps(0, 0, 0, 10))
}

func TestPathKeyWithFoldAndNFC(t *testing.T) {
	// NFD vs NFC of "café"
	nfd := "cafe\u0301/File.txt"
	nfc := "caf\u00e9/File.txt"
	assert.Equal(t, PathKeyWithFold(nfc, false), PathKeyWithFold(nfd, false))
	assert.Equal(t, "caf\u00e9/file.txt", PathKeyWithFold(nfd, true))
	assert.NotEqual(t, PathKeyWithFold("A.txt", false), PathKeyWithFold("a.txt", false))
	assert.Equal(t, PathKeyWithFold("A.txt", true), PathKeyWithFold("a.txt", true))
}

func TestDefaultStateDirCaseSensitivity(t *testing.T) {
	tmp := t.TempDir()
	dirA, err := DefaultStateDir(filepath.Join(tmp, "DirA"))
	require.NoError(t, err)
	dira, err := DefaultStateDir(filepath.Join(tmp, "dira"))
	require.NoError(t, err)
	if runtime.GOOS == "linux" {
		assert.NotEqual(t, dirA, dira)
	}
}
