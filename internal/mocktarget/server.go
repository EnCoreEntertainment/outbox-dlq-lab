package mocktarget

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"outbox-dlq-lab/internal/domain"
	"outbox-dlq-lab/internal/metrics"
)

// Record is the per-event_id delivery counter kept in memory.
type Record struct {
	EventID         string          `json:"event_id"`
	EventType       string          `json:"event_type"`
	AggregateID     string          `json:"aggregate_id"`
	DeliveryCount   int             `json:"delivery_count"`
	FirstReceivedAt time.Time       `json:"first_received_at"`
	LastReceivedAt  time.Time       `json:"last_received_at"`
	LastBody        json.RawMessage `json:"last_body"`
}

// Server is the mock webhook target. It validates HMAC signatures, logs every
// accepted event, counts duplicate deliveries per event_id and can inject
// failures for demos/tests.
type Server struct {
	secret  string
	logger  *slog.Logger
	metrics *metrics.Registry

	mu      sync.Mutex
	records map[string]*Record

	failNext atomic.Int64
}

func New(secret string, failFirstN int64, logger *slog.Logger, m *metrics.Registry) *Server {
	s := &Server{
		secret:  secret,
		logger:  logger,
		metrics: m,
		records: make(map[string]*Record),
	}
	s.failNext.Store(failFirstN)
	return s
}

func (s *Server) SetFailNext(n int64) { s.failNext.Store(n) }
func (s *Server) FailNext() int64     { return s.failNext.Load() }

func (s *Server) takeFailure() bool {
	for {
		cur := s.failNext.Load()
		if cur == 0 {
			return false
		}
		if cur < 0 {
			return true
		}
		if s.failNext.CompareAndSwap(cur, cur-1) {
			return true
		}
	}
}

// Handler returns the HTTP mux for cmd/mock-target.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	wrap := func(route string, h http.HandlerFunc) http.Handler {
		if s.metrics == nil {
			return h
		}
		return s.metrics.Instrument(route, h)
	}

	mux.Handle("POST /events", wrap("POST /events", s.handleEvent))
	mux.Handle("GET /events", wrap("GET /events", s.handleListEvents))
	mux.Handle("GET /events/{event_id}", wrap("GET /events/{event_id}", s.handleGetEvent))
	mux.Handle("POST /admin/fail-next", wrap("POST /admin/fail-next", s.handleFailNext))
	mux.Handle("POST /admin/reset", wrap("POST /admin/reset", s.handleReset))
	mux.Handle("GET /admin/status", wrap("GET /admin/status", s.handleStatus))
	mux.Handle("GET /healthz", wrap("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "service": "mock-target"})
	}))
	if s.metrics != nil {
		mux.Handle("GET /metrics", s.metrics.Handler())
	}
	return mux
}

func (s *Server) handleEvent(w http.ResponseWriter, r *http.Request) {
	if s.metrics != nil {
		s.metrics.MockTargetRequests.Inc()
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "cannot read body"})
		return
	}
	signature := r.Header.Get("X-Signature")
	if !domain.VerifySignature(s.secret, body, signature) {
		if s.metrics != nil {
			s.metrics.MockTargetRejected.Inc()
		}
		s.logger.Warn("mock-target rejected event: invalid signature",
			"remote", r.RemoteAddr, "event_id", r.Header.Get("X-Event-Id"))
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid signature"})
		return
	}

	var env domain.Envelope
	if err := json.Unmarshal(body, &env); err != nil || env.EventID == uuid.Nil {
		if s.metrics != nil {
			s.metrics.MockTargetRejected.Inc()
		}
		s.logger.Warn("mock-target rejected event: invalid body", "error", err)
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid event body"})
		return
	}

	if s.takeFailure() {
		if s.metrics != nil {
			s.metrics.MockTargetInjected.Inc()
		}
		s.logger.Warn("mock-target injected failure", "event_id", env.EventID.String())
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "injected failure"})
		return
	}

	now := time.Now().UTC()
	eventID := env.EventID.String()
	s.mu.Lock()
	rec, ok := s.records[eventID]
	if !ok {
		rec = &Record{
			EventID:         eventID,
			EventType:       env.EventType,
			AggregateID:     env.AggregateID.String(),
			FirstReceivedAt: now,
		}
		s.records[eventID] = rec
	}
	rec.DeliveryCount++
	rec.LastReceivedAt = now
	rec.EventType = env.EventType
	rec.AggregateID = env.AggregateID.String()
	rec.LastBody = append(json.RawMessage(nil), body...)
	count := rec.DeliveryCount
	s.mu.Unlock()

	if s.metrics != nil {
		s.metrics.MockTargetReceived.Inc()
	}
	s.logger.Info("mock-target received event",
		"event_id", eventID,
		"event_type", env.EventType,
		"aggregate_id", env.AggregateID.String(),
		"delivery_count", count,
		"body", string(body),
	)
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":             true,
		"event_id":       eventID,
		"delivery_count": count,
	})
}

func (s *Server) handleListEvents(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	items := make([]Record, 0, len(s.records))
	for _, rec := range s.records {
		items = append(items, *rec)
	}
	s.mu.Unlock()
	sort.Slice(items, func(i, j int) bool {
		if items[i].FirstReceivedAt.Equal(items[j].FirstReceivedAt) {
			return items[i].EventID < items[j].EventID
		}
		return items[i].FirstReceivedAt.Before(items[j].FirstReceivedAt)
	})
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "total": len(items)})
}

func (s *Server) handleGetEvent(w http.ResponseWriter, r *http.Request) {
	eventID := strings.TrimSpace(r.PathValue("event_id"))
	s.mu.Lock()
	rec, ok := s.records[eventID]
	var copyRec Record
	if ok {
		copyRec = *rec
	}
	s.mu.Unlock()
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "event not found"})
		return
	}
	writeJSON(w, http.StatusOK, copyRec)
}

func (s *Server) handleFailNext(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Count *int64 `json:"count"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil || req.Count == nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "body must be {\"count\": N}"})
		return
	}
	s.SetFailNext(*req.Count)
	writeJSON(w, http.StatusOK, map[string]any{"fail_next": s.FailNext()})
}

func (s *Server) handleReset(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.records = make(map[string]*Record)
	s.mu.Unlock()
	s.SetFailNext(0)
	writeJSON(w, http.StatusOK, map[string]any{"reset": true})
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	events := len(s.records)
	deliveries := 0
	uniqueDuplicates := 0
	for _, rec := range s.records {
		deliveries += rec.DeliveryCount
		if rec.DeliveryCount > 1 {
			uniqueDuplicates++
		}
	}
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{
		"fail_next":         s.FailNext(),
		"total_events":      events,
		"total_deliveries":  deliveries,
		"duplicated_events": uniqueDuplicates,
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
