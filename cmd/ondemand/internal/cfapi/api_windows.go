//go:build windows && (amd64 || arm64)

package cfapi

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"time"
	"unsafe"

	"github.com/rclone/rclone/lib/file"
	"golang.org/x/sys/windows"
)

const (
	// cfReparseTagCloudMask masks the sub-type nibble on IO_REPARSE_TAG_CLOUD_*.
	cfReparseTagCloudBase = 0x9000001a
	cfReparseTagCloudMask = ^uint32(0xf000)
)

type placeholderStandardInfo struct {
	onDisk   int64
	modified int64
	pin      CF_PIN_STATE
	inSync   bool
	identity string
}

type fileIDInfo struct {
	Volume uint64
	ID     [16]byte
}

// PrepareProcess exposes placeholder metadata to applications that are not
// cloud-aware. Without this, such programs see the placeholder reparse point
// instead of a regular file and may refuse to open it.
func PrepareProcess() error {
	ntdll := windows.NewLazySystemDLL("ntdll.dll")
	proc := ntdll.NewProc("RtlSetProcessPlaceholderCompatibilityMode")
	if err := proc.Find(); err != nil {
		return fmt.Errorf("cfapi: placeholder compatibility mode is unavailable: %w", err)
	}
	// Mode 2 (PHCM_EXPOSE_PLACEHOLDERS) returns the previous mode in the low byte,
	// or a negative value on failure.
	r, _, callErr := proc.Call(2)
	if previous := int8(byte(r)); previous < 0 {
		return fmt.Errorf("cfapi: set placeholder compatibility mode: %v (0x%02x)", callErr, byte(previous))
	}
	return nil
}

func isBusyError(err error) bool {
	return errors.Is(err, windows.ERROR_SHARING_VIOLATION) || errors.Is(err, windows.ERROR_CLOUD_FILE_IN_USE)
}

func wrapBusy(err error) error {
	if isBusyError(err) {
		return fmt.Errorf("%w: %v", ErrBusy, err)
	}
	return err
}

func attributeHandle(path string, access uint32) (windows.Handle, error) {
	p, err := windows.UTF16PtrFromString(file.UNCPath(path))
	if err != nil {
		return windows.InvalidHandle, err
	}
	h, err := windows.CreateFile(
		p,
		access,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil,
		windows.OPEN_EXISTING,
		windows.FILE_FLAG_OPEN_REPARSE_POINT|windows.FILE_FLAG_BACKUP_SEMANTICS,
		0,
	)
	if err != nil {
		return windows.InvalidHandle, wrapBusy(err)
	}
	return h, nil
}

func placeholderInfo(h windows.Handle) (placeholderStandardInfo, error) {
	var buf struct {
		CF_PLACEHOLDER_STANDARD_INFO
		identity [CF_PLACEHOLDER_MAX_FILE_IDENTITY_LENGTH]byte
	}
	var n uint32
	if err := CfGetPlaceholderInfo(h, CF_PLACEHOLDER_INFO_STANDARD, unsafe.Pointer(&buf), uint32(unsafe.Sizeof(buf)), &n); err != nil {
		return placeholderStandardInfo{}, err
	}
	if buf.FileIdentityLength > CF_PLACEHOLDER_MAX_FILE_IDENTITY_LENGTH {
		return placeholderStandardInfo{}, fmt.Errorf("cfapi: invalid placeholder identity length %d", buf.FileIdentityLength)
	}
	var id string
	if buf.FileIdentityLength > 0 {
		id = string(unsafe.Slice(&buf.FileIdentity[0], buf.FileIdentityLength))
	}
	return placeholderStandardInfo{
		onDisk:   buf.OnDiskDataSize,
		modified: buf.ModifiedDataSize,
		pin:      buf.PinState,
		inSync:   buf.InSyncState == CF_IN_SYNC_STATE_IN_SYNC,
		identity: id,
	}, nil
}

func fileUSN(h windows.Handle) (int64, error) {
	// NTFS requires the USN_RECORD buffer to be eight-byte aligned.
	var aligned [64]uint64
	out := unsafe.Slice((*byte)(unsafe.Pointer(&aligned[0])), int(unsafe.Sizeof(aligned)))
	var n uint32
	err := windows.DeviceIoControl(h, windows.FSCTL_READ_FILE_USN_DATA, nil, 0, &out[0], uint32(len(out)), &n, nil)
	if err != nil {
		return 0, err
	}
	if n < 32 || binary.LittleEndian.Uint16(out[4:]) != 2 {
		return 0, fmt.Errorf("cfapi: unexpected USN record: length=%d version=%d", n, binary.LittleEndian.Uint16(out[4:]))
	}
	return int64(binary.LittleEndian.Uint64(out[24:])), nil
}

func isNonCloudReparse(attrs, tag uint32) bool {
	return attrs&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 && tag&cfReparseTagCloudMask != cfReparseTagCloudBase
}

func observeHandle(h windows.Handle, relPath string) (Entry, error) {
	var basic windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(h, &basic); err != nil {
		return Entry{}, fmt.Errorf("cfapi: stat %s: %w", relPath, err)
	}
	var tag struct{ Attributes, Tag uint32 }
	if err := windows.GetFileInformationByHandleEx(h, windows.FileAttributeTagInfo, (*byte)(unsafe.Pointer(&tag)), uint32(unsafe.Sizeof(tag))); err != nil {
		return Entry{}, fmt.Errorf("cfapi: tag %s: %w", relPath, err)
	}
	if isNonCloudReparse(tag.Attributes, tag.Tag) {
		return Entry{}, fmt.Errorf("cfapi: unsupported reparse point %s", relPath)
	}
	var id fileIDInfo
	if err := windows.GetFileInformationByHandleEx(h, windows.FileIdInfo, (*byte)(unsafe.Pointer(&id)), uint32(unsafe.Sizeof(id))); err != nil {
		return Entry{}, fmt.Errorf("cfapi: file ID %s: %w", relPath, err)
	}
	isDir := basic.FileAttributes&windows.FILE_ATTRIBUTE_DIRECTORY != 0
	e := Entry{
		RelPath: relPath,
		IsDir:   isDir,
		FileID:  fmt.Sprintf("%016x:%s", id.Volume, hex.EncodeToString(id.ID[:])),
		Size:    int64(basic.FileSizeHigh)<<32 | int64(basic.FileSizeLow),
		ModTime: time.Unix(0, basic.LastWriteTime.Nanoseconds()).UTC(),
	}
	if isDir {
		e.Size = 0
	}
	state := CfGetPlaceholderStateFromAttributeTag(tag.Attributes, tag.Tag)
	if state != CF_PLACEHOLDER_STATE_INVALID && state&CF_PLACEHOLDER_STATE_PLACEHOLDER != 0 {
		info, err := placeholderInfo(h)
		if err != nil {
			return Entry{}, err
		}
		e.IsPlaceholder = true
		e.Identity = info.identity
		e.OnDisk = info.onDisk
		e.Modified = info.modified
		e.InSync = info.inSync
		e.Pin = PinState(info.pin)
	}
	if usn, err := fileUSN(h); err == nil {
		e.USN = usn
	}
	return e, nil
}

func observePath(fullPath, relPath string) (Entry, error) {
	h, err := attributeHandle(fullPath, windows.FILE_READ_ATTRIBUTES)
	if err != nil {
		return Entry{}, err
	}
	defer func() { _ = windows.CloseHandle(h) }()
	return observeHandle(h, relPath)
}

func joinUnderRoot(rootPath, relPath string) (string, error) {
	rel := strings.TrimPrefix(filepath.ToSlash(relPath), "/")
	if rel == "" || rel == "." {
		return filepath.Clean(rootPath), nil
	}
	clean := filepath.Clean(filepath.FromSlash(rel))
	if filepath.IsAbs(clean) || clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("cfapi: path escapes sync root: %q", relPath)
	}
	return filepath.Join(rootPath, clean), nil
}

// protectedFile holds an oplock-protected CFAPI handle and its referenced Win32 handle.
// Holding the reference defers oplock break acknowledgement while checking identity/USN and marking in-sync.
type protectedFile struct {
	protected windows.Handle
	h         windows.Handle
	event     windows.Handle
	offset    int64
}

func openProtected(path string, flags CF_OPEN_FILE_FLAGS) (*protectedFile, error) {
	p, err := windows.UTF16PtrFromString(file.UNCPath(path))
	if err != nil {
		return nil, err
	}
	var prot windows.Handle
	if err := CfOpenFileWithOplock(p, flags, &prot); err != nil {
		return nil, wrapBusy(err)
	}
	if CfReferenceProtectedHandle(prot) == 0 {
		CfCloseHandle(prot)
		return nil, fmt.Errorf("%w: oplock broken on %s", ErrBusy, path)
	}
	h := CfGetWin32HandleFromProtectedHandle(prot)
	ev, err := windows.CreateEvent(nil, 1, 0, nil)
	if err != nil {
		CfReleaseProtectedHandle(prot)
		CfCloseHandle(prot)
		return nil, err
	}
	return &protectedFile{protected: prot, h: h, event: ev}, nil
}

func (f *protectedFile) ReadContext(ctx context.Context, p []byte) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := windows.ResetEvent(f.event); err != nil {
		return 0, err
	}
	// CfOpenFileWithOplock returns an asynchronous handle even for ordinary files.
	ov := windows.Overlapped{
		Offset:     uint32(f.offset),
		OffsetHigh: uint32(f.offset >> 32),
		HEvent:     f.event,
	}
	var n uint32
	err := windows.ReadFile(f.h, p, &n, &ov)
	if errors.Is(err, windows.ERROR_IO_PENDING) {
		n, err = waitOverlapped(ctx, f.h, &ov)
	}
	f.offset += int64(n)
	if errors.Is(err, windows.ERROR_HANDLE_EOF) {
		return int(n), io.EOF
	}
	if err == nil && n == 0 && len(p) > 0 {
		return 0, io.EOF
	}
	return int(n), err
}

func (f *protectedFile) Close() error {
	var err error
	if f.event != 0 {
		err = windows.CloseHandle(f.event)
		f.event = 0
	}
	if f.protected != 0 {
		CfReleaseProtectedHandle(f.protected)
		CfCloseHandle(f.protected)
		f.protected = 0
		f.h = windows.InvalidHandle
	}
	return err
}

func waitOverlapped(ctx context.Context, h windows.Handle, ov *windows.Overlapped) (uint32, error) {
	for {
		status, err := windows.WaitForSingleObject(ov.HEvent, 100)
		if err != nil {
			return 0, err
		}
		if status == windows.WAIT_OBJECT_0 {
			var n uint32
			err = windows.GetOverlappedResult(h, ov, &n, false)
			return n, err
		}
		if ctx.Err() != nil {
			_ = windows.CancelIoEx(h, ov)
			var n uint32
			_ = windows.GetOverlappedResult(h, ov, &n, true)
			return 0, ctx.Err()
		}
	}
}
