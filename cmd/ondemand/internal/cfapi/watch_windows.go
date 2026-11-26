//go:build windows && (amd64 || arm64)

package cfapi

import (
	"context"
	"encoding/binary"
	"errors"
	"path/filepath"
	"unicode/utf16"
	"unsafe"

	"github.com/rclone/rclone/lib/file"
	"golang.org/x/sys/windows"
)

type directoryWatch struct {
	handle     windows.Handle
	overlapped windows.Overlapped
	buffer     []uint32
	pending    bool
}

func decodeNotifications(data []byte) ([]string, error) {
	var paths []string
	for {
		if len(data) < 12 {
			return nil, errors.New("cfapi: truncated directory notification")
		}
		next := binary.LittleEndian.Uint32(data[0:4])
		nameLen := binary.LittleEndian.Uint32(data[8:12])
		if nameLen%2 != 0 || int(12+nameLen) > len(data) {
			return nil, errors.New("cfapi: invalid directory notification name length")
		}
		units := make([]uint16, nameLen/2)
		for i := range units {
			units[i] = binary.LittleEndian.Uint16(data[12+i*2:])
		}
		paths = append(paths, filepath.ToSlash(string(utf16.Decode(units))))
		if next == 0 {
			return paths, nil
		}
		if int(next) > len(data) {
			return nil, errors.New("cfapi: invalid directory notification offset")
		}
		data = data[next:]
	}
}

func startDirectoryWatch(root string, bufferBytes int) (*directoryWatch, error) {
	p, err := windows.UTF16PtrFromString(file.UNCPath(root))
	if err != nil {
		return nil, err
	}
	h, err := windows.CreateFile(
		p,
		windows.FILE_LIST_DIRECTORY|windows.FILE_READ_ATTRIBUTES,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil,
		windows.OPEN_EXISTING,
		windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT|windows.FILE_FLAG_OVERLAPPED,
		0,
	)
	if err != nil {
		return nil, err
	}
	w := &directoryWatch{
		handle: h,
		buffer: make([]uint32, bufferBytes/4),
	}
	w.overlapped.HEvent, err = windows.CreateEvent(nil, 1, 0, nil)
	if err != nil {
		_ = windows.CloseHandle(h)
		return nil, err
	}
	if err := w.arm(); err != nil {
		_ = w.close()
		return nil, err
	}
	return w, nil
}

func (w *directoryWatch) bytes() []byte {
	return unsafe.Slice((*byte)(unsafe.Pointer(&w.buffer[0])), len(w.buffer)*4)
}

func (w *directoryWatch) arm() error {
	if err := windows.ResetEvent(w.overlapped.HEvent); err != nil {
		return err
	}
	w.overlapped = windows.Overlapped{HEvent: w.overlapped.HEvent}
	err := windows.ReadDirectoryChanges(
		w.handle,
		&w.bytes()[0],
		uint32(len(w.bytes())),
		true,
		windows.FILE_NOTIFY_CHANGE_FILE_NAME|
			windows.FILE_NOTIFY_CHANGE_DIR_NAME|
			windows.FILE_NOTIFY_CHANGE_ATTRIBUTES|
			windows.FILE_NOTIFY_CHANGE_SIZE|
			windows.FILE_NOTIFY_CHANGE_LAST_WRITE|
			windows.FILE_NOTIFY_CHANGE_CREATION,
		nil,
		&w.overlapped,
		0,
	)
	if err != nil && !errors.Is(err, windows.ERROR_IO_PENDING) {
		return err
	}
	w.pending = true
	return nil
}

func (w *directoryWatch) drain() (WatchEvent, error) {
	var ev WatchEvent
	for range 32 {
		var n uint32
		err := windows.GetOverlappedResult(w.handle, &w.overlapped, &n, false)
		if errors.Is(err, windows.ERROR_IO_INCOMPLETE) {
			return ev, nil
		}
		w.pending = false
		if errors.Is(err, windows.ERROR_NOTIFY_ENUM_DIR) || (err == nil && n == 0) {
			ev.Overflow = true
		} else if err != nil {
			return ev, err
		} else {
			if n > uint32(len(w.bytes())) {
				return ev, errors.New("cfapi: directory notification exceeds buffer")
			}
			paths, err := decodeNotifications(w.bytes()[:n])
			if err != nil {
				return ev, err
			}
			ev.Paths = append(ev.Paths, paths...)
		}
		if err := w.arm(); err != nil {
			return ev, err
		}
	}
	ev.Overflow = true
	return ev, nil
}

func (w *directoryWatch) close() error {
	if w.handle == windows.InvalidHandle {
		return nil
	}
	var cancelErr, waitErr error
	if w.pending {
		cancelErr = windows.CancelIoEx(w.handle, &w.overlapped)
		if errors.Is(cancelErr, windows.ERROR_NOT_FOUND) {
			cancelErr = nil
		}
		// Wait until the kernel releases OVERLAPPED and the notification buffer.
		var n uint32
		waitErr = windows.GetOverlappedResult(w.handle, &w.overlapped, &n, true)
		if errors.Is(waitErr, windows.ERROR_OPERATION_ABORTED) || errors.Is(waitErr, windows.ERROR_NOTIFY_ENUM_DIR) {
			waitErr = nil
		}
	}
	err := errors.Join(cancelErr, waitErr, windows.CloseHandle(w.handle))
	if w.overlapped.HEvent != 0 {
		err = errors.Join(err, windows.CloseHandle(w.overlapped.HEvent))
	}
	w.handle = windows.InvalidHandle
	return err
}

func watchRoot(ctx context.Context, rootPath string) (<-chan WatchEvent, func() error, error) {
	w, err := startDirectoryWatch(rootPath, 65536)
	if err != nil {
		return nil, nil, err
	}
	wctx, cancel := context.WithCancel(ctx)
	events := make(chan WatchEvent, 8)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer close(events)
		for {
			if wctx.Err() != nil {
				return
			}
			status, err := windows.WaitForSingleObject(w.overlapped.HEvent, 250)
			if err != nil {
				return
			}
			if status != windows.WAIT_OBJECT_0 {
				continue
			}
			ev, err := w.drain()
			if err != nil {
				select {
				case events <- WatchEvent{Overflow: true}:
				case <-wctx.Done():
				}
				return
			}
			if len(ev.Paths) == 0 && !ev.Overflow {
				continue
			}
			select {
			case events <- ev:
			default:
				// Coalesce into an overflow signal if the consumer is busy.
				select {
				case <-events:
				default:
				}
				select {
				case events <- WatchEvent{Overflow: true}:
				default:
				}
			}
		}
	}()
	stop := func() error {
		cancel()
		<-done
		return w.close()
	}
	return events, stop, nil
}
