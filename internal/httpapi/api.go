package httpapi

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"outbox-dlq-lab/internal/domain"
	"outbox-dlq-lab/internal/metrics"
	"outbox-dlq-lab/internal/store"
)

// Options configures the HTTP API.
type Options struct {
	APIKeys []string
	Logger  *slog.Logger
	Metrics *metrics.Registry
}

// API is the cmd/api HTTP handler set.
type API struct {
	st      *store.Store
	keys    []string
	logger  *slog.Logger
	metrics *metrics.Registry
}

func New(st *store.Store, opts Options) *API {
	return &API{st: st, keys: opts.APIKeys, logger: opts.Logger, metrics: opts.Metrics}
}

// Handler builds the mux with auth, metrics and logging middleware.
func (a *API) Handler() http.Handler {
	mux := http.NewServeMux()

	register := func(pattern, route string, h http.HandlerFunc, requireAuth bool) {
		var handler http.Handler = h
		if requireAuth {
			handler = a.auth(handler)
		}
		if a.metrics != nil {
			handler = a.metrics.Instrument(route, handler)
		}
		mux.Handle(pattern, handler)
	}

	register("POST /v1/orders", "POST /v1/orders", a.handleCreateOrder, true)
	register("GET /v1/orders/{id}", "GET /v1/orders/{id}", a.handleGetOrder, true)
	register("GET /v1/outbox", "GET /v1/outbox", a.handleListOutbox, true)
	register("GET /v1/dlq", "GET /v1/dlq", a.handleListDLQ, true)
	register("POST /v1/dlq/{event_id}/redrive", "POST /v1/dlq/{event_id}/redrive", a.handleRedrive, true)
	register("GET /healthz", "GET /healthz", a.handleHealthz, false)
	register("GET /readyz", "GET /readyz", a.handleReadyz, false)
	if a.metrics != nil {
		mux.Handle("GET /metrics", a.metrics.Handler())
	}

	return a.recoverMW(a.logMW(mux))
}

func (a *API) auth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("X-Api-Key")
		if key == "" {
			writeError(w, http.StatusUnauthorized, "missing X-Api-Key header")
			return
		}
		valid := false
		for _, want := range a.keys {
			if subtle.ConstantTimeCompare([]byte(key), []byte(want)) == 1 {
				valid = true
			}
		}
		if !valid {
			writeError(w, http.StatusUnauthorized, "invalid API key")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (a *API) handleCreateOrder(w http.ResponseWriter, r *http.Request) {
	var req struct {
		CustomerID  string `json:"customer_id"`
		AmountMinor int64  `json:"amount_minor"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	customerID := strings.TrimSpace(req.CustomerID)
	if customerID == "" {
		writeError(w, http.StatusBadRequest, "customer_id is required")
		return
	}
	if len(customerID) > 200 {
		writeError(w, http.StatusBadRequest, "customer_id is too long (max 200 chars)")
		return
	}
	if req.AmountMinor <= 0 {
		writeError(w, http.StatusBadRequest, "amount_minor must be > 0")
		return
	}

	order, eventID, err := a.st.CreateOrder(r.Context(), customerID, req.AmountMinor)
	if err != nil {
		a.logger.Error("create order failed", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to create order")
		return
	}
	if a.metrics != nil {
		a.metrics.OrdersCreated.Inc()
	}
	a.logger.Info("order created",
		"order_id", order.ID.String(), "event_id", eventID.String(), "customer_id", order.CustomerID)
	writeJSON(w, http.StatusCreated, map[string]any{
		"order":    order,
		"event_id": eventID,
	})
}

func (a *API) handleGetOrder(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid order id")
		return
	}
	order, err := a.st.GetOrder(r.Context(), id)
	if errors.Is(err, domain.ErrNotFound) {
		writeError(w, http.StatusNotFound, "order not found")
		return
	}
	if err != nil {
		a.logger.Error("get order failed", "order_id", id.String(), "error", err)
		writeError(w, http.StatusInternalServerError, "failed to get order")
		return
	}
	writeJSON(w, http.StatusOK, order)
}

func (a *API) handleListOutbox(w http.ResponseWriter, r *http.Request) {
	limit, err := parseLimit(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	items, err := a.st.ListOutbox(r.Context(), limit)
	if err != nil {
		a.logger.Error("list outbox failed", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to list outbox")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "count": len(items)})
}

func (a *API) handleListDLQ(w http.ResponseWriter, r *http.Request) {
	limit, err := parseLimit(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	items, err := a.st.ListDLQ(r.Context(), limit)
	if err != nil {
		a.logger.Error("list dlq failed", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to list dlq")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "count": len(items)})
}

func (a *API) handleRedrive(w http.ResponseWriter, r *http.Request) {
	eventID, err := uuid.Parse(r.PathValue("event_id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid event_id")
		return
	}
	row, err := a.st.Redrive(r.Context(), eventID)
	if errors.Is(err, domain.ErrNotFound) {
		writeError(w, http.StatusNotFound, "dead event not found")
		return
	}
	if err != nil {
		a.logger.Error("redrive failed", "event_id", eventID.String(), "error", err)
		writeError(w, http.StatusInternalServerError, "failed to redrive event")
		return
	}
	a.logger.Info("event redriven", "event_id", eventID.String())
	writeJSON(w, http.StatusOK, map[string]any{"event": row})
}

func (a *API) handleHealthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (a *API) handleReadyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := a.st.Ping(ctx); err != nil {
		writeError(w, http.StatusServiceUnavailable, "database unavailable")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func parseLimit(r *http.Request) (int, error) {
	raw := strings.TrimSpace(r.URL.Query().Get("limit"))
	if raw == "" {
		return 50, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 || n > 500 {
		return 0, errors.New("limit must be an integer in 1..500")
	}
	return n, nil
}

func decodeJSON(r *http.Request, dst any) error {
	dec := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		if errors.Is(err, io.EOF) {
			return errors.New("request body is required")
		}
		return errors.New("invalid JSON body: " + err.Error())
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("request body must contain a single JSON object")
	}
	return nil
}

func (a *API) logMW(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		a.logger.Info("http request",
			"method", r.Method,
			"path", r.URL.Path,
			"status", rec.status,
			"duration_ms", time.Since(start).Milliseconds(),
		)
	})
}

func (a *API) recoverMW(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if v := recover(); v != nil {
				a.logger.Error("panic in HTTP handler", "panic", v, "path", r.URL.Path)
				writeError(w, http.StatusInternalServerError, "internal server error")
			}
		}()
		next.ServeHTTP(w, r)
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

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
