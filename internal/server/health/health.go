package health

import (
	"encoding/json"
	"net/http"
	"sync"
)

type ConfigStatus string

const (
	ConfigValid   ConfigStatus = "valid"
	ConfigMissing ConfigStatus = "missing"
	ConfigInvalid ConfigStatus = "invalid"
)

type LivenessStatus string

const (
	LivenessAlive    LivenessStatus = "alive"
	LivenessNotAlive LivenessStatus = "not_alive"
)

type DownstreamStatus string

const (
	DownstreamReady            DownstreamStatus = "ready"
	DownstreamFEHTTPDown       DownstreamStatus = "fe_http_down"
	DownstreamFEDraining       DownstreamStatus = "fe_draining"
	DownstreamMySQLUnreachable DownstreamStatus = "mysql_unreachable"
	DownstreamMySQLAuthFailed  DownstreamStatus = "mysql_auth_failed"
	DownstreamFENotReady       DownstreamStatus = "fe_not_ready"
	DownstreamNotChecked       DownstreamStatus = "not_checked"
)

type State struct {
	Liveness   LivenessStatus   `json:"liveness"`
	Config     ConfigStatus     `json:"config_readiness"`
	Downstream DownstreamStatus `json:"downstream_readiness"`
}

type Health struct {
	mu    sync.RWMutex
	state State
}

func NewHealth() *Health {
	return &Health{}
}

func (h *Health) SetLive(alive bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if alive {
		h.state.Liveness = LivenessAlive
	} else {
		h.state.Liveness = LivenessNotAlive
	}
}

func (h *Health) SetConfig(status ConfigStatus) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.state.Config = status
}

func (h *Health) SetDownstream(status DownstreamStatus) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.state.Downstream = status
}

func (h *Health) Status() State {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.state
}

func (h *Health) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz/live", h.handleLive)
	mux.HandleFunc("/healthz/ready/config", h.handleConfigReady)
	mux.HandleFunc("/healthz/ready/downstream", h.handleDownstreamReady)
	mux.HandleFunc("/healthz/status", h.handleStatus)
	return mux
}

func (h *Health) handleLive(w http.ResponseWriter, _ *http.Request) {
	state := h.Status()
	if state.Liveness == LivenessAlive {
		writeJSON(w, http.StatusOK, map[string]string{"status": "alive"})
		return
	}
	writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not_alive"})
}

func (h *Health) handleConfigReady(w http.ResponseWriter, _ *http.Request) {
	state := h.Status()
	if state.Config == ConfigValid {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ready", "config": string(state.Config)})
		return
	}
	writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not_ready", "config": string(state.Config)})
}

func (h *Health) handleDownstreamReady(w http.ResponseWriter, _ *http.Request) {
	state := h.Status()
	if state.Downstream == DownstreamReady {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ready", "downstream": string(state.Downstream)})
		return
	}
	writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not_ready", "downstream": string(state.Downstream)})
}

func (h *Health) handleStatus(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, h.Status())
}

func writeJSON(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}
