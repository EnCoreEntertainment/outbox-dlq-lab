package consumer

import (
	"encoding/json"
	"net/http"
)

// HTTPHandler exposes health, metrics and the demo failure-injection API on
// CONSUMER_ADMIN_ADDR.
func (c *Consumer) HTTPHandler() http.Handler {
	mux := http.NewServeMux()
	health := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "service": "consumer"})
	})
	mux.Handle("GET /healthz", health)

	if c.metrics != nil {
		mux.Handle("GET /metrics", c.metrics.Handler())
	}

	failNext := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		var req struct {
			Count *int64 `json:"count"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil || req.Count == nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "body must be {\"count\": N} (N<0 means always fail)"})
			return
		}
		c.SetFailNext(*req.Count)
		writeJSON(w, http.StatusOK, map[string]any{"fail_next": c.FailNext()})
	})
	status := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"fail_next":  c.FailNext(),
			"processed":  c.processed.Load(),
			"duplicates": c.duplicates.Load(),
			"failures":   c.failures.Load(),
		})
	})
	if c.metrics != nil {
		mux.Handle("POST /admin/fail-next", c.metrics.Instrument("POST /admin/fail-next", failNext))
		mux.Handle("GET /admin/status", c.metrics.Instrument("GET /admin/status", status))
	} else {
		mux.Handle("POST /admin/fail-next", failNext)
		mux.Handle("GET /admin/status", status)
	}
	return mux
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
