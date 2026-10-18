// Package api defines the Baidu Netdisk API responses.
package api

import (
	"encoding/json"
	"fmt"
)

// Error describes an XPan or PCS API error.
type Error struct {
	// Code is the XPan error number.
	Code json.Number `json:"errno"`
	// PCSCode is the PCS error number.
	PCSCode json.Number `json:"error_code"`
	// Message is the XPan error description.
	Message string `json:"errmsg"`
	// PCSMessage is the PCS error description.
	PCSMessage string `json:"error_msg"`
}

// Number returns the nonzero API error number, or zero on success.
func (e *Error) Number() int64 {
	n, _ := e.Code.Int64()
	if n == 0 {
		n, _ = e.PCSCode.Int64()
	}
	return n
}

// Error returns the error number and description.
func (e *Error) Error() string {
	message := e.Message
	if message == "" {
		message = e.PCSMessage
	}
	return fmt.Sprintf("Baidu error %d: %s", e.Number(), message)
}

// Item describes a file or directory.
type Item struct {
	// ID is the persistent file identifier.
	ID uint64 `json:"fs_id"`
	// Path is the absolute path in Baidu's encoding.
	Path string `json:"path"`
	// Size is the file size in bytes.
	Size int64 `json:"size"`
	// IsDir is one for a directory and zero for a file.
	IsDir int `json:"isdir"`
	// LocalMtime is the modification time supplied on upload.
	LocalMtime int64 `json:"local_mtime"`
	// ServerMtime is the modification time returned by listings.
	ServerMtime int64 `json:"server_mtime"`
	// Mtime is the modification time returned by create.
	Mtime int64 `json:"mtime"`
	// Dlink is a temporary download URL.
	Dlink string `json:"dlink"`
}

// ItemResult describes the result of a metadata or file management request.
type ItemResult struct {
	// Error contains the result's error status.
	Error
	// Item contains the file metadata, when present.
	Item
}

// Response contains the fields returned by the metadata and upload APIs.
type Response struct {
	// Item contains the metadata returned by create.
	Item
	// List contains directory entries or metadata queried by ID.
	List []ItemResult `json:"list"`
	// Info contains metadata queried by path or file management results.
	Info []ItemResult `json:"info"`
	// UploadID identifies a multipart upload session.
	UploadID string `json:"uploadid"`
	// BlockList contains the indices of the required upload parts.
	BlockList []int `json:"block_list"`
	// ReturnType is two when precreate has already created the file.
	ReturnType int `json:"return_type"`
	// MD5 is the uploaded part checksum.
	MD5 string `json:"md5"`
	// Servers contains the available upload origins.
	Servers []struct {
		// Server is an upload origin, including its scheme.
		Server string `json:"server"`
	} `json:"servers"`
	// Total is the account's capacity in bytes.
	Total int64 `json:"total"`
	// Used is the account's occupied space in bytes.
	Used int64 `json:"used"`
	// TaskID identifies an asynchronous file management operation.
	TaskID uint64 `json:"taskid"`
}
