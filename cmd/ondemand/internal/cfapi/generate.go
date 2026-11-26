package cfapi

//go:generate go -C internal/gen run github.com/microsoft/go-winmd/cmd/getwin32md -version 71.0.37-preview -output ../../Windows.Win32.winmd
//go:generate go -C internal/gen run . ../../Windows.Win32.winmd ../../zcfapi_windows.go
