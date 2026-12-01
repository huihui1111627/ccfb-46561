// Package web serves the block-storage dashboard and JSON API.
package web

import (
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"errors"
	"log"
	"math/rand"
	"net/http"
	"strconv"
	"strings"
	"time"

	"blkstore/internal/selftest"
	"blkstore/internal/sim"
	"blkstore/internal/store"
)

//go:embed index.html
var indexHTML []byte

// Server wires the runner to HTTP.
type Server struct {
	runner *sim.Runner
	mux    *http.ServeMux
}

// New creates the HTTP server.
func New(runner *sim.Runner) *Server {
	s := &Server{runner: runner, mux: http.NewServeMux()}
	s.routes()
	return s
}

// Handler returns the root handler.
func (s *Server) Handler() http.Handler {
	return logRequests(s.mux)
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /", s.handleIndex)
	s.mux.HandleFunc("GET /api/health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]any{"ok": true, "time": time.Now().UnixMilli()})
	})
	s.mux.HandleFunc("GET /api/state", s.handleState)
	s.mux.HandleFunc("POST /api/config", s.handleConfig)
	s.mux.HandleFunc("POST /api/volumes", s.handleCreateVolume)
	s.mux.HandleFunc("POST /api/volumes/{id}/resize", s.handleResizeVolume)
	s.mux.HandleFunc("POST /api/volumes/{id}/delete", s.handleDeleteVolume)
	s.mux.HandleFunc("POST /api/volumes/{id}/write", s.handleWriteVolume)
	s.mux.HandleFunc("GET /api/volumes/{id}/read", s.handleReadVolume)
	s.mux.HandleFunc("POST /api/compare", s.handleCompare)
	s.mux.HandleFunc("POST /api/sim/control", s.handleSimControl)
	s.mux.HandleFunc("POST /api/selftest", s.handleSelftest)
}

func logRequests(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/") {
			start := time.Now()
			rec := &statusRecorder{ResponseWriter: w, status: 200}
			h.ServeHTTP(rec, r)
			log.Printf("%s %s -> %d (%s)", r.Method, r.URL.Path, rec.status, time.Since(start).Round(time.Millisecond))
			return
		}
		h.ServeHTTP(w, r)
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(indexHTML)
}

func (s *Server) handleState(w http.ResponseWriter, r *http.Request) {
	p := s.runner.Pool()
	writeJSON(w, 200, map[string]any{
		"snapshot": p.Snapshot(),
		"sim":      s.runner.Status(),
	})
}

func (s *Server) handleConfig(w http.ResponseWriter, r *http.Request) {
	var patch store.Patch
	if err := decodeJSON(w, r, &patch); err != nil {
		writeAPIError(w, err)
		return
	}
	cfg := s.runner.Pool().UpdateConfig(patch)
	writeJSON(w, 200, map[string]any{"ok": true, "config": cfg})
}

type createVolumeRequest struct {
	Name         string  `json:"name"`
	System       string  `json:"system"`
	ClaimedBytes int64   `json:"claimedBytes"`
	ClaimedMiB   float64 `json:"claimedMiB"`
	UnitBytes    int64   `json:"unitBytes"`
	UnitKiB      int64   `json:"unitKiB"`
	Guaranteed   bool    `json:"guaranteed"`
}

func (s *Server) handleCreateVolume(w http.ResponseWriter, r *http.Request) {
	var req createVolumeRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeAPIError(w, err)
		return
	}
	claimed := req.ClaimedBytes
	if claimed <= 0 && req.ClaimedMiB > 0 {
		claimed = int64(req.ClaimedMiB * (1 << 20))
	}
	unit := req.UnitBytes
	if unit <= 0 && req.UnitKiB > 0 {
		unit = req.UnitKiB << 10
	}
	vv, err := s.runner.Pool().CreateVolume(store.CreateVolumeReq{
		Name: req.Name, System: req.System, Claimed: claimed, Unit: unit, Guaranteed: req.Guaranteed,
	})
	if err != nil {
		writeAPIError(w, err)
		return
	}
	writeJSON(w, 201, map[string]any{"ok": true, "volume": vv})
}

type resizeRequest struct {
	ClaimedBytes int64   `json:"claimedBytes"`
	ClaimedMiB   float64 `json:"claimedMiB"`
}

func (s *Server) handleResizeVolume(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req resizeRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeAPIError(w, err)
		return
	}
	newClaim := req.ClaimedBytes
	if newClaim <= 0 && req.ClaimedMiB > 0 {
		newClaim = int64(req.ClaimedMiB * (1 << 20))
	}
	vv, err := s.runner.Pool().ResizeVolume(id, newClaim)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "volume": vv})
}

func (s *Server) handleDeleteVolume(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	job, err := s.runner.Pool().DeleteVolume(id)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	writeJSON(w, 202, map[string]any{"ok": true, "job": job})
}

type writeRequest struct {
	Offset int64 `json:"offset"`
	Size   int   `json:"size"`
	Seed   int64 `json:"seed"`
}

func (s *Server) handleWriteVolume(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req writeRequest
	// Body may be empty; tolerate decode failure and use defaults.
	_ = decodeJSON(w, r, &req)
	if req.Size <= 0 {
		req.Size = 64 << 10
	}
	if req.Size > 4<<20 {
		req.Size = 4 << 20
	}
	p := s.runner.Pool()
	vv, err := p.GetVolumeView(id)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	off := req.Offset
	if off < 0 || off+int64(req.Size) > vv.Claimed {
		rng := rand.New(rand.NewSource(time.Now().UnixNano()))
		off = rng.Int63n(vv.Claimed - int64(req.Size) + 1)
	}
	seed := req.Seed
	if seed == 0 {
		seed = time.Now().UnixNano()
	}
	payload := store.WritePattern(seed, req.Size)
	if err := p.WriteVolume(id, off, payload); err != nil {
		writeAPIError(w, err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "offset": off, "bytes": req.Size})
}

func (s *Server) handleReadVolume(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	off, _ := strconv.ParseInt(r.URL.Query().Get("offset"), 10, 64)
	n, _ := strconv.ParseInt(r.URL.Query().Get("len"), 10, 64)
	if n <= 0 || n > 1<<20 {
		n = 4096
	}
	data, err := s.runner.Pool().ReadVolume(id, off, n)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	writeJSON(w, 200, map[string]any{
		"offset": off, "len": len(data),
		"dataBase64": base64.StdEncoding.EncodeToString(data),
	})
}

type compareRequest struct {
	RangeMiB int   `json:"rangeMiB"`
	Writes   int   `json:"writes"`
	Seed     int64 `json:"seed"`
}

func (s *Server) handleCompare(w http.ResponseWriter, r *http.Request) {
	var req compareRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeAPIError(w, err)
		return
	}
	if req.RangeMiB <= 0 {
		req.RangeMiB = 32
	}
	if req.RangeMiB > 512 {
		req.RangeMiB = 512
	}
	if req.Writes <= 0 {
		req.Writes = 240
	}
	if req.Writes > 2000 {
		req.Writes = 2000
	}
	if req.Seed == 0 {
		req.Seed = 20261202
	}
	rep, err := store.CompareUnits(int64(req.RangeMiB)<<20, req.Writes, req.Seed,
		[]int64{4096, 16384, 65536, 262144, 1048576})
	if err != nil {
		writeAPIError(w, err)
		return
	}
	writeJSON(w, 200, rep)
}

type simControlRequest struct {
	Action string `json:"action"`
}

func (s *Server) handleSimControl(w http.ResponseWriter, r *http.Request) {
	var req simControlRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeAPIError(w, err)
		return
	}
	switch req.Action {
	case "start", "pause", "resume", "step", "reset":
	default:
		writeAPIError(w, store.ErrBadRequest)
		return
	}
	status := s.runner.Control(req.Action)
	writeJSON(w, 200, map[string]any{"ok": true, "sim": status})
}

func (s *Server) handleSelftest(w http.ResponseWriter, r *http.Request) {
	// The suite runs isolated pools and takes a few seconds; no mutation of
	// the live dashboard pool.
	rep := selftest.Run()
	writeJSON(w, 200, rep)
}

// ---- helpers ----

func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	if err := dec.Decode(dst); err != nil {
		if errors.Is(err, http.ErrBodyReadAfterClose) {
			return store.ErrBadRequest
		}
		return err
	}
	return nil
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeAPIError(w http.ResponseWriter, err error) {
	code := http.StatusInternalServerError
	codeStr := "internal"
	switch {
	case errors.Is(err, store.ErrOvercommit):
		code = http.StatusConflict
		codeStr = "overcommit"
	case errors.Is(err, store.ErrNotFound):
		code = http.StatusNotFound
		codeStr = "not-found"
	case errors.Is(err, store.ErrNameExists):
		code = http.StatusConflict
		codeStr = "name-exists"
	case errors.Is(err, store.ErrBadUnit), errors.Is(err, store.ErrBadRequest),
		errors.Is(err, store.ErrRange), errors.Is(err, store.ErrShrinkUnsafe):
		code = http.StatusBadRequest
		codeStr = "bad-request"
	case errors.Is(err, store.ErrPoolFull), errors.Is(err, store.ErrMetaFull),
		errors.Is(err, store.ErrGuaranteeDenied):
		code = http.StatusConflict
		codeStr = "space-denied"
	}
	writeJSON(w, code, map[string]any{"ok": false, "code": codeStr, "error": err.Error()})
}
