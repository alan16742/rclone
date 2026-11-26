//go:build windows && (amd64 || arm64)

package cfapi

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"syscall"
	"time"
	"unsafe"

	ole "github.com/go-ole/go-ole"
	"golang.org/x/sys/windows"
	"golang.org/x/sys/windows/registry"
)

const (
	shellManagerClass = "Windows.Storage.Provider.StorageProviderSyncRootManager"
	shellInfoClass    = "Windows.Storage.Provider.StorageProviderSyncRootInfo"
)

var (
	shellManagerIID  = ole.NewGUID("{3e99fbbf-8fe3-4b40-abc7-f6fc3d74c98e}")
	shellInfoIID     = ole.NewGUID("{7c1305c4-99f9-41ac-8904-ab055d654926}")
	shellInfo2IID    = ole.NewGUID("{cf51b023-7cf1-5166-bdba-efd95f529e31}")
	storageFolderIID = ole.NewGUID("{08f327ff-85d5-48b9-aee9-28511e339f9f}")
	storageItemIID   = ole.NewGUID("{4207a996-ca2f-42f7-bde8-8b10457a7f30}")
	asyncInfoIID     = ole.NewGUID("{00000036-0000-0000-c000-000000000046}")
	cryptoBufferIID  = ole.NewGUID("{320b7e22-3cb0-4cdf-8663-1d28910065eb}")
	bufferAccessIID  = ole.NewGUID("{905a0fef-bc53-11df-8c49-001e4fc686da}")
	combase          = windows.NewLazySystemDLL("combase.dll")
)

// WinRT method slots follow Windows.Storage.Provider and Windows.Storage ABI.
const (
	shellRegister         = 6
	shellUnregister       = 7
	shellForFolder        = 8
	shellForID            = 9
	infoID                = 6
	infoContext           = 8
	infoPath              = 10
	infoDisplayName       = 12
	infoIcon              = 14
	infoHydration         = 16
	infoHydrationModifier = 18
	infoPopulation        = 20
	infoInSync            = 22
	infoHardlinks         = 24
	infoSiblings          = 26
	infoVersion           = 28
	infoPinning           = 32
)

//go:uintptrescapes
func shellCall(object *ole.IInspectable, slot int, args ...uintptr) error {
	method := *(*uintptr)(unsafe.Add(unsafe.Pointer(object.RawVTable), uintptr(slot)*unsafe.Sizeof(uintptr(0))))
	args = append([]uintptr{uintptr(unsafe.Pointer(object))}, args...)
	result, _, _ := syscall.SyscallN(method, args...)
	runtime.KeepAlive(object)
	if int32(result) < 0 {
		if uint32(result)&0xffff0000 == 0x80070000 {
			return fmt.Errorf("WinRT slot %d: HRESULT 0x%08x: %w", slot, uint32(result), syscall.Errno(uint32(result)&0xffff))
		}
		return fmt.Errorf("WinRT slot %d: HRESULT 0x%08x", slot, uint32(result))
	}
	return nil
}

func shellString(value string) (ole.HString, error) {
	units, err := windows.UTF16FromString(value)
	if err != nil {
		return 0, err
	}
	var result ole.HString
	hr, _, _ := combase.NewProc("WindowsCreateString").Call(
		uintptr(unsafe.Pointer(&units[0])),
		uintptr(len(units)-1),
		uintptr(unsafe.Pointer(&result)),
	)
	runtime.KeepAlive(units)
	if int32(hr) < 0 {
		return 0, ole.NewError(hr)
	}
	return result, nil
}

func shellSetString(object *ole.IInspectable, slot int, value string) error {
	text, err := shellString(value)
	if err != nil {
		return err
	}
	defer func() { _ = ole.DeleteHString(text) }()
	return shellCall(object, slot+1, uintptr(text))
}

func shellGetString(object *ole.IInspectable, slot int) (string, error) {
	var text ole.HString
	if err := shellCall(object, slot, uintptr(unsafe.Pointer(&text))); err != nil {
		return "", err
	}
	defer func() { _ = ole.DeleteHString(text) }()
	return text.String(), nil
}

//go:uintptrescapes
func shellObject(object *ole.IInspectable, slot int, args ...uintptr) (*ole.IInspectable, error) {
	var result *ole.IInspectable
	args = append(args, uintptr(unsafe.Pointer(&result)))
	err := shellCall(object, slot, args...)
	return result, err
}

func shellQuery(object *ole.IInspectable, iid *ole.GUID) (*ole.IInspectable, error) {
	return shellObject(object, 0, uintptr(unsafe.Pointer(iid)))
}

func withShell(ctx context.Context, reg Registration, fn func(*ole.IInspectable, string) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if reg.RootID == "" {
		return ErrRootMismatch
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	err := ole.RoInitialize(1)
	var oleErr *ole.OleError
	if err != nil && !(errors.As(err, &oleErr) && oleErr.Code() == 1) {
		return err
	}
	defer combase.NewProc("RoUninitialize").Call() //nolint:errcheck
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return err
	}
	id := "rclone!" + user.User.Sid.String() + "!" + reg.RootID
	manager, err := ole.RoGetActivationFactory(shellManagerClass, shellManagerIID)
	if err != nil {
		return err
	}
	defer manager.Release()
	return fn(manager, id)
}

func shellLookup(manager *ole.IInspectable, id string) (*ole.IInspectable, error) {
	text, err := shellString(id)
	if err != nil {
		return nil, err
	}
	defer func() { _ = ole.DeleteHString(text) }()
	result, err := shellObject(manager, shellForID, uintptr(text))
	if errors.Is(err, windows.ERROR_NOT_FOUND) || errors.Is(err, windows.ERROR_FILE_NOT_FOUND) {
		return nil, nil
	}
	return result, err
}

func shellFolder(ctx context.Context, path string) (*ole.IInspectable, error) {
	factory, err := ole.RoGetActivationFactory("Windows.Storage.StorageFolder", storageFolderIID)
	if err != nil {
		return nil, err
	}
	defer factory.Release()
	text, err := shellString(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = ole.DeleteHString(text) }()
	op, err := shellObject(factory, 6, uintptr(text))
	if err != nil {
		return nil, err
	}
	defer op.Release()
	info, err := shellQuery(op, asyncInfoIID)
	if err != nil {
		return nil, err
	}
	defer info.Release()
	timer := time.NewTicker(10 * time.Millisecond)
	defer timer.Stop()
	for {
		var status uint32
		if err := shellCall(info, 7, uintptr(unsafe.Pointer(&status))); err != nil {
			return nil, err
		}
		if status != 0 {
			return shellObject(op, 8)
		}
		select {
		case <-ctx.Done():
			_ = shellCall(info, 9)
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

func shellContextBytes(object *ole.IInspectable) ([]byte, error) {
	buffer, err := shellObject(object, infoContext)
	if err != nil || buffer == nil {
		return nil, err
	}
	defer buffer.Release()
	var length uint32
	if err := shellCall(buffer, 7, uintptr(unsafe.Pointer(&length))); err != nil {
		return nil, err
	}
	if length > 65536 {
		return nil, ErrRootMismatch
	}
	access, err := shellQuery(buffer, bufferAccessIID)
	if err != nil {
		return nil, err
	}
	defer access.Release()
	var data *byte
	if err := shellCall(access, 3, uintptr(unsafe.Pointer(&data))); err != nil {
		return nil, err
	}
	return bytes.Clone(unsafe.Slice(data, length)), nil
}

func shellInfoPath(info *ole.IInspectable) (string, error) {
	folder, err := shellObject(info, infoPath)
	if err != nil {
		return "", err
	}
	if folder == nil {
		return "", fmt.Errorf("%w: Explorer entry has no folder path", ErrRootMismatch)
	}
	defer folder.Release()
	item, err := shellQuery(folder, storageItemIID)
	if err != nil {
		return "", err
	}
	defer item.Release()
	return shellGetString(item, 12)
}

func shellCheckInfo(info *ole.IInspectable, reg Registration, id string) error {
	actualID, err := shellGetString(info, infoID)
	if err != nil {
		return err
	}
	if actualID != id {
		return fmt.Errorf("%w: Explorer entry ID %q does not match expected %q", ErrRootMismatch, actualID, id)
	}
	path, err := shellInfoPath(info)
	if err != nil {
		return err
	}
	if !strings.EqualFold(strings.TrimRight(path, `\`), strings.TrimRight(reg.Path, `\`)) {
		return fmt.Errorf("%w: Explorer entry path %q does not match %q", ErrRootMismatch, path, reg.Path)
	}
	ctxBytes, err := shellContextBytes(info)
	if err != nil {
		return err
	}
	if !bytes.Equal(ctxBytes, RootIdentityFor(reg.RootID)) {
		// Explorer reads Context from CFAPI, so it becomes empty once native unregistration completes.
		exists, err := nativeRegistrationExists(reg)
		if err != nil {
			return err
		}
		if exists || len(ctxBytes) != 0 {
			return fmt.Errorf("%w: Explorer context differs", ErrRootMismatch)
		}
	}
	return nil
}

func registerShell(ctx context.Context, reg Registration) error {
	return withShell(ctx, reg, func(manager *ole.IInspectable, id string) error {
		existing, err := shellLookup(manager, id)
		if err != nil {
			return err
		}
		if existing != nil {
			defer existing.Release()
			return shellCheckInfo(existing, reg, id)
		}
		folder, err := shellFolder(ctx, reg.Path)
		if err != nil {
			return err
		}
		defer folder.Release()
		owner, err := shellObject(manager, shellForFolder, uintptr(unsafe.Pointer(folder)))
		if err != nil && !errors.Is(err, windows.ERROR_NOT_FOUND) && !errors.Is(err, windows.ERROR_FILE_NOT_FOUND) {
			return err
		}
		if owner != nil {
			checkErr := shellCheckInfo(owner, reg, id)
			if checkErr == nil {
				owner.Release()
				return nil
			}
			// registerNative has already confirmed native CFAPI ownership for reg.RootID on reg.Path.
			// If WinRT still holds an orphaned rclone-owned Explorer entry for the exact same folder
			// (for example after deleting state.db or an interrupted unregister), replace it cleanly.
			actualID, idErr := shellGetString(owner, infoID)
			ownerPath, pathErr := shellInfoPath(owner)
			owner.Release()
			rclonePrefix := strings.TrimSuffix(id, reg.RootID)
			if idErr == nil && pathErr == nil &&
				strings.HasPrefix(actualID, rclonePrefix) &&
				strings.EqualFold(strings.TrimRight(ownerPath, `\`), strings.TrimRight(reg.Path, `\`)) {
				text, serr := shellString(actualID)
				if serr != nil {
					return serr
				}
				uerr := shellCall(manager, shellUnregister, uintptr(text))
				_ = ole.DeleteHString(text)
				if uerr != nil && !errors.Is(uerr, windows.ERROR_NOT_FOUND) && !errors.Is(uerr, windows.ERROR_FILE_NOT_FOUND) {
					return uerr
				}
				cleanOrphanedExplorerEntry(reg.Path, "")
			} else {
				return checkErr
			}
		}
		activation, err := ole.RoActivateInstance(shellInfoClass)
		if err != nil {
			return err
		}
		defer activation.Release()
		info, err := shellQuery(activation, shellInfoIID)
		if err != nil {
			return err
		}
		defer info.Release()
		displayName := reg.DisplayName
		if displayName == "" {
			displayName = "rclone"
		}
		version := reg.Version
		if version == "" {
			version = "1"
		}
		for _, prop := range []struct {
			slot int
			text string
		}{
			{infoID, id},
			{infoDisplayName, displayName},
			{infoIcon, `%SystemRoot%\system32\shell32.dll,3`},
			{infoVersion, version},
		} {
			if err := shellSetString(info, prop.slot, prop.text); err != nil {
				return err
			}
		}
		for _, prop := range []struct {
			slot  int
			value uintptr
		}{
			{infoHydration, uintptr(CF_HYDRATION_POLICY_FULL)},
			{infoHydrationModifier, uintptr(CF_HYDRATION_POLICY_MODIFIER_AUTO_DEHYDRATION_ALLOWED)},
			// WinRT StorageProviderPopulationPolicy.AlwaysFull is 2 (differs from CFAPI's 3).
			{infoPopulation, 2},
			{infoInSync, uintptr(CF_INSYNC_POLICY_TRACK_FILE_LAST_WRITE_TIME | CF_INSYNC_POLICY_PRESERVE_INSYNC_FOR_SYNC_ENGINE)},
			{infoHardlinks, uintptr(CF_HARDLINK_POLICY_NONE)},
			{infoSiblings, 0},
			{infoPinning, 1},
		} {
			if err := shellCall(info, prop.slot+1, prop.value); err != nil {
				return err
			}
		}
		if err := shellCall(info, infoPath+1, uintptr(unsafe.Pointer(folder))); err != nil {
			return err
		}
		crypto, err := ole.RoGetActivationFactory("Windows.Security.Cryptography.CryptographicBuffer", cryptoBufferIID)
		if err != nil {
			return err
		}
		defer crypto.Release()
		rootIDBytes := RootIdentityFor(reg.RootID)
		buffer, err := shellObject(crypto, 9, uintptr(len(rootIDBytes)), uintptr(unsafe.Pointer(&rootIDBytes[0])))
		runtime.KeepAlive(rootIDBytes)
		if err != nil {
			return err
		}
		defer buffer.Release()
		if err := shellCall(info, infoContext+1, uintptr(unsafe.Pointer(buffer))); err != nil {
			return err
		}
		info2, err := shellQuery(info, shellInfo2IID)
		if err != nil {
			return err
		}
		defer info2.Release()
		if err := shellCall(info2, 7, uintptr(unsafe.Pointer(&providerID))); err != nil {
			return err
		}
		return shellCall(manager, shellRegister, uintptr(unsafe.Pointer(info)))
	})
}

func unregisterShell(ctx context.Context, reg Registration) error {
	var found bool
	err := withShell(ctx, reg, func(manager *ole.IInspectable, id string) error {
		info, err := shellLookup(manager, id)
		if err != nil || info == nil {
			return err
		}
		found = true
		defer info.Release()
		if err := shellCheckInfo(info, reg, id); err != nil {
			return err
		}
		text, err := shellString(id)
		if err != nil {
			return err
		}
		defer func() { _ = ole.DeleteHString(text) }()
		return shellCall(manager, shellUnregister, uintptr(text))
	})
	if err != nil || found {
		return err
	}
	// If the ledger RootID has no matching Shell entry, clean up any stale rclone-owned entry for reg.Path.
	return unregisterShellByFolder(ctx, reg.Path)
}

// unregisterShellByFolder removes an rclone-owned Explorer entry for path when the ledger RootID is unavailable.
func unregisterShellByFolder(ctx context.Context, path string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	err := ole.RoInitialize(1)
	var oleErr *ole.OleError
	if err != nil && !(errors.As(err, &oleErr) && oleErr.Code() == 1) {
		return err
	}
	defer combase.NewProc("RoUninitialize").Call() //nolint:errcheck
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return err
	}
	prefix := "rclone!" + user.User.Sid.String() + "!"
	manager, err := ole.RoGetActivationFactory(shellManagerClass, shellManagerIID)
	if err != nil {
		return err
	}
	defer manager.Release()
	folder, err := shellFolder(ctx, path)
	if err != nil {
		if errors.Is(err, windows.ERROR_FILE_NOT_FOUND) || errors.Is(err, windows.ERROR_PATH_NOT_FOUND) {
			return nil
		}
		return err
	}
	defer folder.Release()
	info, err := shellObject(manager, shellForFolder, uintptr(unsafe.Pointer(folder)))
	if errors.Is(err, windows.ERROR_NOT_FOUND) || errors.Is(err, windows.ERROR_FILE_NOT_FOUND) || info == nil {
		return nil
	}
	if err != nil {
		return err
	}
	defer info.Release()
	actualID, err := shellGetString(info, infoID)
	if err != nil {
		return err
	}
	if !strings.HasPrefix(actualID, prefix) {
		return fmt.Errorf("%w: Explorer entry %q is not owned by rclone", ErrRootMismatch, actualID)
	}
	text, err := shellString(actualID)
	if err != nil {
		return err
	}
	defer func() { _ = ole.DeleteHString(text) }()
	return shellCall(manager, shellUnregister, uintptr(text))
}

// cleanOrphanedExplorerEntry removes a leftover rclone-owned Explorer navigation pane CLSID
// for path if Windows left it behind after an earlier partial unregistration.
func cleanOrphanedExplorerEntry(targetPath, rootID string) {
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return
	}
	prefix := "rclone!" + user.User.Sid.String() + "!"
	exactID := ""
	if rootID != "" {
		exactID = prefix + rootID
	}
	cleanTarget := strings.TrimRight(targetPath, `\`)

	const nsKeyPath = `Software\Microsoft\Windows\CurrentVersion\Explorer\Desktop\NameSpace`
	nsKey, err := registry.OpenKey(registry.CURRENT_USER, nsKeyPath, registry.ENUMERATE_SUB_KEYS|registry.QUERY_VALUE)
	if err != nil {
		return
	}
	defer func() { _ = nsKey.Close() }()

	clsids, err := nsKey.ReadSubKeyNames(-1)
	if err != nil {
		return
	}
	for _, clsid := range clsids {
		sub, err := registry.OpenKey(registry.CURRENT_USER, nsKeyPath+`\`+clsid, registry.QUERY_VALUE)
		if err != nil {
			continue
		}
		val, _, verr := sub.GetStringValue("")
		_ = sub.Close()
		if verr != nil || !strings.HasPrefix(val, prefix) {
			continue
		}
		matched := exactID != "" && val == exactID
		if !matched && cleanTarget != "" {
			bag, berr := registry.OpenKey(registry.CURRENT_USER, `Software\Classes\CLSID\`+clsid+`\Instance\InitPropertyBag`, registry.QUERY_VALUE)
			if berr == nil {
				folderPath, _, ferr := bag.GetStringValue("TargetFolderPath")
				_ = bag.Close()
				if ferr == nil && strings.EqualFold(strings.TrimRight(folderPath, `\`), cleanTarget) {
					matched = true
				}
			}
		}
		if !matched {
			continue
		}
		_ = registry.DeleteKey(registry.CURRENT_USER, nsKeyPath+`\`+clsid)
		deleteRegTree(registry.CURRENT_USER, `Software\Classes\CLSID\`+clsid)
	}
}

func deleteRegTree(root registry.Key, path string) {
	k, err := registry.OpenKey(root, path, registry.ENUMERATE_SUB_KEYS)
	if err == nil {
		subs, _ := k.ReadSubKeyNames(-1)
		_ = k.Close()
		for _, s := range subs {
			deleteRegTree(root, path+`\`+s)
		}
	}
	_ = registry.DeleteKey(root, path)
}
