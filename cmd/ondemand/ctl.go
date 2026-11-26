package ondemand

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"path/filepath"
	"strings"

	"github.com/rclone/rclone/cmd/ondemand/internal/engine"
	"github.com/rclone/rclone/cmd/ondemand/internal/fuseplat"
	"github.com/rclone/rclone/cmd/ondemand/internal/replica"
)

const ctlSocketName = "ctl.sock"

type ctlFreeRequest struct {
	RelPath string `json:"rel_path"`
}

type ctlFreeResponse struct {
	Freed   int `json:"freed"`
	Skipped int `json:"skipped"`
}

type ctlHydrateRequest struct {
	RelPath string `json:"rel_path"`
}

type ctlPinRequest struct {
	RelPath string `json:"rel_path"`
	Pin     string `json:"pin"`
}

type ctlErrorResponse struct {
	Error string `json:"error"`
	Code  string `json:"code,omitempty"`
}

func ctlSocketPath(stateDir string) string {
	return filepath.Join(stateDir, ctlSocketName)
}

func newCtlMux(eng *engine.Engine) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			writeCtlError(w, http.StatusMethodNotAllowed, "method not allowed", "")
			return
		}
		writeCtlJSON(w, http.StatusOK, eng.Status())
	})
	mux.HandleFunc("/free", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeCtlError(w, http.StatusMethodNotAllowed, "method not allowed", "")
			return
		}
		var req ctlFreeRequest
		if r.Body != nil {
			_ = json.NewDecoder(r.Body).Decode(&req)
		}
		rel := strings.TrimSpace(req.RelPath)
		if rel != "" {
			if err := eng.Dehydrate(r.Context(), rel); err != nil {
				writeCtlErrFromReplica(w, err)
				return
			}
			writeCtlJSON(w, http.StatusOK, ctlFreeResponse{Freed: 1})
			return
		}
		freed, skipped, err := eng.DehydrateAll(r.Context())
		if err != nil {
			writeCtlErrFromReplica(w, err)
			return
		}
		writeCtlJSON(w, http.StatusOK, ctlFreeResponse{Freed: freed, Skipped: skipped})
	})
	mux.HandleFunc("/hydrate", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeCtlError(w, http.StatusMethodNotAllowed, "method not allowed", "")
			return
		}
		var req ctlHydrateRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || strings.TrimSpace(req.RelPath) == "" {
			writeCtlError(w, http.StatusBadRequest, "rel_path is required", "")
			return
		}
		if err := eng.Hydrate(r.Context(), req.RelPath); err != nil {
			writeCtlErrFromReplica(w, err)
			return
		}
		writeCtlJSON(w, http.StatusOK, map[string]bool{"ok": true})
	})
	mux.HandleFunc("/pin", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeCtlError(w, http.StatusMethodNotAllowed, "method not allowed", "")
			return
		}
		var req ctlPinRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeCtlError(w, http.StatusBadRequest, "invalid request body", "")
			return
		}
		pin, err := fuseplat.ParsePinString(req.Pin)
		if err != nil {
			writeCtlError(w, http.StatusBadRequest, err.Error(), "")
			return
		}
		if err := eng.SetPin(r.Context(), req.RelPath, pin); err != nil {
			writeCtlErrFromReplica(w, err)
			return
		}
		writeCtlJSON(w, http.StatusOK, map[string]bool{"ok": true})
	})
	return mux
}

func writeCtlJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeCtlError(w http.ResponseWriter, status int, msg, code string) {
	writeCtlJSON(w, status, ctlErrorResponse{Error: msg, Code: code})
}

func writeCtlErrFromReplica(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, replica.ErrDirty):
		writeCtlError(w, http.StatusConflict, err.Error(), "dirty")
	case errors.Is(err, replica.ErrBusy):
		writeCtlError(w, http.StatusLocked, err.Error(), "busy")
	case errors.Is(err, context.Canceled):
		writeCtlError(w, http.StatusRequestTimeout, err.Error(), "canceled")
	default:
		writeCtlError(w, http.StatusInternalServerError, err.Error(), "")
	}
}

func decodeCtlError(resp *http.Response) error {
	var ce ctlErrorResponse
	if err := json.NewDecoder(resp.Body).Decode(&ce); err == nil && ce.Error != "" {
		switch ce.Code {
		case "dirty":
			return replica.ErrDirty
		case "busy":
			return replica.ErrBusy
		}
		return errors.New(ce.Error)
	}
	return errors.New(resp.Status)
}
