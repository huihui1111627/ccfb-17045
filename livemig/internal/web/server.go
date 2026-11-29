package web

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"

	"livemig/internal/migrate"
)

// Server exposes the orchestrator over HTTP and serves the dashboard.
type Server struct {
	orch *Orchestrator
	mux  *http.ServeMux
}

// NewServer wires routes. webDir is the directory holding index.html/app.js.
func NewServer(orch *Orchestrator, webDir string) *Server {
	s := &Server{orch: orch, mux: http.NewServeMux()}
	s.routes(webDir)
	return s
}

func (s *Server) routes(webDir string) {
	s.mux.Handle("/", http.FileServer(http.Dir(webDir)))
	s.mux.HandleFunc("/api/snapshot", s.handleSnapshot)
	s.mux.HandleFunc("/api/history", s.handleHistory)
	s.mux.HandleFunc("/api/migration", s.handleMigration)
	s.mux.HandleFunc("/api/enqueue", s.handleEnqueue)
	s.mux.HandleFunc("/api/queue", s.handleQueue)
	s.mux.HandleFunc("/api/events", s.handleEvents)
}

// Handler returns the root http.Handler.
func (s *Server) Handler() http.Handler { return s.mux }

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

func (s *Server) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, s.orch.Snapshot())
}

func (s *Server) handleHistory(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, s.orch.History())
}

func (s *Server) handleQueue(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, s.orch.QueueSnapshot())
}

// /api/migration?id=... returns one full record incl. rounds and events.
func (s *Server) handleMigration(w http.ResponseWriter, r *http.Request) {
	id := r.URL.Query().Get("id")
	if id == "" {
		writeErr(w, http.StatusBadRequest, "missing id")
		return
	}
	res := s.orch.ResultByID(id)
	if res == nil {
		writeErr(w, http.StatusNotFound, "migration not found")
		return
	}
	writeJSON(w, res)
}

// enqueue body: {"vmId":1,"target":"node-b","crashSource":"","crashTarget":""}
type enqueueReq struct {
	VMID        int    `json:"vmId"`
	Target      string `json:"target"`
	CrashSource string `json:"crashSource"`
	CrashTarget string `json:"crashTarget"`
}

func (s *Server) handleEnqueue(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeErr(w, http.StatusMethodNotAllowed, "POST only")
		return
	}
	var req enqueueReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "bad json: "+err.Error())
		return
	}
	crash := migrate.CrashPlan{
		CrashSourceAt: migrate.Phase(strings.TrimSpace(req.CrashSource)),
		CrashTargetAt: migrate.Phase(strings.TrimSpace(req.CrashTarget)),
	}
	id, err := s.orch.EnqueueMigration(req.VMID, req.Target, crash)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	// Process asynchronously so the HTTP call returns immediately and the
	// dashboard watches progress via the event feed.
	go s.orch.ProcessQueue()
	writeJSON(w, map[string]string{"migrationId": id, "status": "queued"})
}

// handleEvents is a long-poll feed: it holds the request open briefly and
// returns when an event arrives or after ~10s.
func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	ch, cancel := s.orch.Subscribe()
	defer cancel()
	timeout := r.URL.Query().Get("timeout")
	secs := 10
	if n, err := strconv.Atoi(timeout); err == nil && n > 0 && n <= 30 {
		secs = n
	}
	w.Header().Set("Content-Type", "application/json")
	select {
	case msg := <-ch:
		_ = json.NewEncoder(w).Encode(map[string]string{"event": msg})
	case <-r.Context().Done():
		_ = json.NewEncoder(w).Encode(map[string]string{"event": ""})
	case <-timeoutAfter(secs):
		_ = json.NewEncoder(w).Encode(map[string]string{"event": ""})
	}
}
