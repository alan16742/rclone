//go:build windows && (amd64 || arm64)

package cfapi

import (
	"bytes"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"unsafe"

	"golang.org/x/sys/windows"
)

// providerID is the fixed GUID identifying rclone as the Windows sync provider.
var providerID = windows.GUID{
	Data1: 0x9d5a3f21, Data2: 0x4c76, Data3: 0x4f0e,
	Data4: [8]byte{0x8b, 0x2d, 0x71, 0x5c, 0x4a, 0x19, 0x3e, 0x60},
}

// RootIdentityFor returns the stable CFAPI root identity bytes for a root ID.
func RootIdentityFor(rootID string) []byte {
	return []byte("rclone-ondemand:" + strings.TrimSpace(rootID))
}

func isNotRegistered(err error) bool {
	return errors.Is(err, windows.ERROR_NOT_FOUND) ||
		errors.Is(err, windows.ERROR_FILE_NOT_FOUND) ||
		errors.Is(err, windows.ERROR_CLOUD_FILE_NOT_UNDER_SYNC_ROOT)
}

func desiredSyncPolicies() CF_SYNC_POLICIES {
	return CF_SYNC_POLICIES{
		StructSize: uint32(unsafe.Sizeof(CF_SYNC_POLICIES{})),
		Hydration: CF_HYDRATION_POLICY{
			Primary:  CF_HYDRATION_POLICY_FULL,
			Modifier: CF_HYDRATION_POLICY_MODIFIER_AUTO_DEHYDRATION_ALLOWED,
		},
		Population: CF_POPULATION_POLICY{
			Primary: CF_POPULATION_POLICY_ALWAYS_FULL,
		},
		InSync:   CF_INSYNC_POLICY_TRACK_FILE_LAST_WRITE_TIME | CF_INSYNC_POLICY_PRESERVE_INSYNC_FOR_SYNC_ENGINE,
		HardLink: CF_HARDLINK_POLICY_NONE,
	}
}

func registerNative(reg Registration) error {
	if reg.Path == "" || reg.RootID == "" {
		return errors.New("cfapi: registration requires path and root ID")
	}
	// Verify ownership before updating an existing sync root so CF_REGISTER_FLAG_UPDATE
	// can never overwrite another provider or a different rclone root.
	if _, err := inspectNativeRegistration(reg); err != nil && !isNotRegistered(err) {
		return err
	}

	pathPtr, err := windows.UTF16PtrFromString(reg.Path)
	if err != nil {
		return err
	}
	namePtr, err := windows.UTF16PtrFromString("rclone")
	if err != nil {
		return err
	}
	version := reg.Version
	if version == "" {
		version = "1"
	}
	verPtr, err := windows.UTF16PtrFromString(version)
	if err != nil {
		return err
	}
	identity := RootIdentityFor(reg.RootID)
	sr := CF_SYNC_REGISTRATION{
		StructSize:             uint32(unsafe.Sizeof(CF_SYNC_REGISTRATION{})),
		ProviderName:           namePtr,
		ProviderVersion:        verPtr,
		SyncRootIdentity:       unsafe.Pointer(&identity[0]),
		SyncRootIdentityLength: uint32(len(identity)),
		ProviderId:             providerID,
	}
	policies := desiredSyncPolicies()
	flags := CF_REGISTER_FLAG_UPDATE |
		CF_REGISTER_FLAG_DISABLE_ON_DEMAND_POPULATION_ON_ROOT |
		CF_REGISTER_FLAG_MARK_IN_SYNC_ON_ROOT

	err = CfRegisterSyncRoot(pathPtr, &sr, &policies, flags)
	runtime.KeepAlive(identity)
	runtime.KeepAlive(sr)
	if err == nil {
		return nil
	}
	if checkErr := checkNativeRegistration(reg); checkErr == nil {
		return nil
	} else {
		return errors.Join(err, checkErr)
	}
}

func inspectNativeRegistration(reg Registration) (CF_SYNC_ROOT_STANDARD_INFO, error) {
	p, err := windows.UTF16PtrFromString(reg.Path)
	if err != nil {
		return CF_SYNC_ROOT_STANDARD_INFO{}, err
	}
	var buf struct {
		CF_SYNC_ROOT_STANDARD_INFO
		identity [CF_PLACEHOLDER_MAX_FILE_IDENTITY_LENGTH]byte
	}
	var n uint32
	if err := CfGetSyncRootInfoByPath(p, CF_SYNC_ROOT_INFO_STANDARD, unsafe.Pointer(&buf), uint32(unsafe.Sizeof(buf)), &n); err != nil {
		return CF_SYNC_ROOT_STANDARD_INFO{}, err
	}
	if buf.SyncRootIdentityLength > CF_PLACEHOLDER_MAX_FILE_IDENTITY_LENGTH {
		return CF_SYNC_ROOT_STANDARD_INFO{}, errors.New("cfapi: invalid sync root information")
	}
	expectedID := RootIdentityFor(reg.RootID)
	var actualID []byte
	if buf.SyncRootIdentityLength > 0 {
		actualID = unsafe.Slice(&buf.SyncRootIdentity[0], buf.SyncRootIdentityLength)
	}
	if !bytes.Equal(expectedID, actualID) || windows.UTF16ToString(buf.ProviderName[:]) != "rclone" {
		return CF_SYNC_ROOT_STANDARD_INFO{}, fmt.Errorf("%w: path belongs to another sync root", ErrRootMismatch)
	}
	h, err := attributeHandle(reg.Path, windows.FILE_READ_ATTRIBUTES)
	if err != nil {
		return CF_SYNC_ROOT_STANDARD_INFO{}, err
	}
	defer func() { _ = windows.CloseHandle(h) }()
	var fi windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(h, &fi); err != nil {
		return CF_SYNC_ROOT_STANDARD_INFO{}, err
	}
	if uint64(buf.SyncRootFileId) != uint64(fi.FileIndexHigh)<<32|uint64(fi.FileIndexLow) {
		return CF_SYNC_ROOT_STANDARD_INFO{}, fmt.Errorf("%w: path is inside another sync root", ErrRootMismatch)
	}
	return buf.CF_SYNC_ROOT_STANDARD_INFO, nil
}

func checkNativeRegistration(reg Registration) error {
	info, err := inspectNativeRegistration(reg)
	if err != nil {
		return err
	}
	if info.HydrationPolicy.Primary != CF_HYDRATION_POLICY_FULL || info.PopulationPolicy.Primary != CF_POPULATION_POLICY_ALWAYS_FULL {
		return errors.New("cfapi: registered policies do not match FULL hydration and complete population")
	}
	return nil
}

func nativeRegistrationExists(reg Registration) (bool, error) {
	err := checkNativeRegistration(reg)
	if err == nil {
		return true, nil
	}
	if isNotRegistered(err) {
		return false, nil
	}
	return false, err
}

func unregisterNative(path string) error {
	p, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return err
	}
	err = CfUnregisterSyncRoot(p)
	if err != nil && isNotRegistered(err) {
		return nil
	}
	return err
}

func volumeSerial(path string) (uint64, error) {
	h, err := attributeHandle(path, windows.FILE_READ_ATTRIBUTES)
	if err != nil {
		return 0, err
	}
	defer func() { _ = windows.CloseHandle(h) }()
	var id fileIDInfo
	if err := windows.GetFileInformationByHandleEx(h, windows.FileIdInfo, (*byte)(unsafe.Pointer(&id)), uint32(unsafe.Sizeof(id))); err != nil {
		return 0, err
	}
	return id.Volume, nil
}
