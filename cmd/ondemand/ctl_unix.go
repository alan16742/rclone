//go:build unix

package ondemand

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/rclone/rclone/cmd/ondemand/internal/engine"
	"github.com/rclone/rclone/fs"
)

// startCtlServer starts a strictly scoped 0600 Unix-socket control server at <stateDir>/ctl.sock
// exposing only /status, /free, /hydrate, and /pin for this sync root.
func startCtlServer(eng *engine.Engine) func() {
	sockPath := ctlSocketPath(eng.StateDir())
	_ = os.Remove(sockPath)

	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		fs.Debugf(nil, "ondemand ctl socket listen %s: %v", sockPath, err)
		return func() {}
	}
	if err := os.Chmod(sockPath, 0o600); err != nil {
		_ = ln.Close()
		_ = os.Remove(sockPath)
		fs.Debugf(nil, "ondemand ctl socket chmod %s: %v", sockPath, err)
		return func() {}
	}

	srv := &http.Server{
		Handler:           newCtlMux(eng),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			fs.Debugf(nil, "ondemand ctl server %s: %v", sockPath, err)
		}
	}()

	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = srv.Shutdown(ctx)
		cancel()
		_ = os.Remove(sockPath)
	}
}

func newCtlHTTPClient(stateDir string, timeout time.Duration) *http.Client {
	sockPath := ctlSocketPath(stateDir)
	return &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "unix", sockPath)
			},
		},
	}
}

func ctlSocketExists(stateDir string) bool {
	if stateDir == "" {
		return false
	}
	_, err := os.Stat(ctlSocketPath(stateDir))
	return err == nil
}

func tryCtlStatus(stateDir string) (engine.StatusSnapshot, bool, error) {
	if !ctlSocketExists(stateDir) {
		return engine.StatusSnapshot{}, false, nil
	}
	client := newCtlHTTPClient(stateDir, 3*time.Second)
	resp, err := client.Get("http://ondemand/status")
	if err != nil {
		return engine.StatusSnapshot{}, false, nil
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return engine.StatusSnapshot{}, true, decodeCtlError(resp)
	}
	var out engine.StatusSnapshot
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return engine.StatusSnapshot{}, true, err
	}
	return out, true, nil
}

func tryCtlFree(stateDir, relPath string) (handled bool, freed, skipped int, err error) {
	if !ctlSocketExists(stateDir) {
		return false, 0, 0, nil
	}
	body, _ := json.Marshal(ctlFreeRequest{RelPath: relPath})
	client := newCtlHTTPClient(stateDir, 5*time.Minute)
	resp, err := client.Post("http://ondemand/free", "application/json", bytes.NewReader(body))
	if err != nil {
		return false, 0, 0, nil
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return true, 0, 0, decodeCtlError(resp)
	}
	var out ctlFreeResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return true, 0, 0, err
	}
	return true, out.Freed, out.Skipped, nil
}

func tryCtlHydrate(stateDir, relPath string) (bool, error) {
	if !ctlSocketExists(stateDir) {
		return false, nil
	}
	body, _ := json.Marshal(ctlHydrateRequest{RelPath: relPath})
	client := newCtlHTTPClient(stateDir, 0) // hydration may stream large files
	resp, err := client.Post("http://ondemand/hydrate", "application/json", bytes.NewReader(body))
	if err != nil {
		return false, nil
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return true, decodeCtlError(resp)
	}
	return true, nil
}

func tryCtlPin(stateDir, relPath, pin string) (bool, error) {
	if !ctlSocketExists(stateDir) {
		return false, nil
	}
	body, _ := json.Marshal(ctlPinRequest{RelPath: relPath, Pin: pin})
	client := newCtlHTTPClient(stateDir, 10*time.Second)
	resp, err := client.Post("http://ondemand/pin", "application/json", bytes.NewReader(body))
	if err != nil {
		return false, nil
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return true, decodeCtlError(resp)
	}
	return true, nil
}
