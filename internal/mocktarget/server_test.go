package mocktarget

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"outbox-dlq-lab/internal/domain"
)

func newTestServer(t *testing.T, secret string, failFirstN int64) *httptest.Server {
	t.Helper()
	logger := slog.New(slog.NewJSONHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelDebug}))
	srv := New(secret, failFirstN, logger, nil)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return ts
}

func eventBody(t *testing.T) []byte {
	t.Helper()
	orderID := uuid.New()
	body, err := json.Marshal(domain.Envelope{
		EventID:       uuid.New(),
		EventType:     domain.EventTypeOrderCreated,
		AggregateType: domain.AggregateTypeOrder,
		AggregateID:   orderID,
		Payload:       json.RawMessage(`{"order_id":"` + orderID.String() + `"}`),
	})
	require.NoError(t, err)
	return body
}

func postEvent(t *testing.T, baseURL, secret string, body []byte, signature string) (int, map[string]any) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, baseURL+"/events", bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	if signature != "" {
		req.Header.Set("X-Signature", signature)
	} else if secret != "" {
		req.Header.Set("X-Signature", domain.SignatureHeader(secret, body))
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func getJSON(t *testing.T, url string) (int, map[string]any) {
	t.Helper()
	resp, err := http.Get(url)
	require.NoError(t, err)
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func TestEventRejectsInvalidSignature(t *testing.T) {
	ts := newTestServer(t, "secret", 0)
	body := eventBody(t)

	status, out := postEvent(t, ts.URL, "", body, "")
	require.Equal(t, http.StatusUnauthorized, status)
	require.Contains(t, out["error"], "invalid signature")

	status, _ = postEvent(t, ts.URL, "wrong-secret", body, "")
	require.Equal(t, http.StatusUnauthorized, status)

	status, _ = postEvent(t, ts.URL, "", body, "sha256=deadbeef")
	require.Equal(t, http.StatusUnauthorized, status)

	status, out = getJSON(t, ts.URL+"/admin/status")
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, float64(0), out["total_events"])
	require.Equal(t, float64(0), out["total_deliveries"])
}

func TestEventRejectsInvalidBody(t *testing.T) {
	ts := newTestServer(t, "secret", 0)

	for _, body := range [][]byte{
		[]byte(`not-json`),
		[]byte(`{}`),
	} {
		status, _ := postEvent(t, ts.URL, "secret", body, "")
		require.Equal(t, http.StatusBadRequest, status)
	}
	_, out := getJSON(t, ts.URL+"/admin/status")
	require.Equal(t, float64(0), out["total_events"])
}

func TestEventRecordsDeliveriesAndReset(t *testing.T) {
	ts := newTestServer(t, "secret", 0)
	body := eventBody(t)
	var env domain.Envelope
	require.NoError(t, json.Unmarshal(body, &env))

	status, out := postEvent(t, ts.URL, "secret", body, "")
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, float64(1), out["delivery_count"])
	require.Equal(t, env.EventID.String(), out["event_id"])

	// Duplicate delivery is accepted and counted, not suppressed.
	status, out = postEvent(t, ts.URL, "secret", body, "")
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, float64(2), out["delivery_count"])

	status, out = getJSON(t, ts.URL+"/events/"+env.EventID.String())
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, float64(2), out["delivery_count"])
	require.Equal(t, env.EventType, out["event_type"])
	require.Equal(t, env.AggregateID.String(), out["aggregate_id"])

	_, list := getJSON(t, ts.URL+"/events")
	require.Equal(t, float64(1), list["total"])

	_, st := getJSON(t, ts.URL+"/admin/status")
	require.Equal(t, float64(1), st["total_events"])
	require.Equal(t, float64(2), st["total_deliveries"])
	require.Equal(t, float64(1), st["duplicated_events"])

	status, _ = getJSON(t, ts.URL+"/events/"+uuid.NewString())
	require.Equal(t, http.StatusNotFound, status)

	// Reset clears records and failure injection.
	req, err := http.NewRequest(http.MethodPost, ts.URL+"/admin/reset", nil)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	_, st = getJSON(t, ts.URL+"/admin/status")
	require.Equal(t, float64(0), st["total_events"])
	require.Equal(t, float64(0), st["total_deliveries"])
}

func TestFailNextReturns500ThenSucceeds(t *testing.T) {
	ts := newTestServer(t, "secret", 1)
	body := eventBody(t)

	// First delivery fails with injected 500 and must not be recorded.
	status, out := postEvent(t, ts.URL, "secret", body, "")
	require.Equal(t, http.StatusInternalServerError, status)
	require.Contains(t, out["error"], "injected failure")
	_, st := getJSON(t, ts.URL+"/admin/status")
	require.Equal(t, float64(0), st["total_events"])

	// Second delivery succeeds.
	status, out = postEvent(t, ts.URL, "secret", body, "")
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, float64(1), out["delivery_count"])

	// Configure two more injected failures through the admin endpoint.
	req, err := http.NewRequest(http.MethodPost, ts.URL+"/admin/fail-next",
		bytes.NewReader([]byte(`{"count":2}`)))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	var adminOut map[string]any
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&adminOut))
	resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, float64(2), adminOut["fail_next"])

	status, _ = postEvent(t, ts.URL, "secret", body, "")
	require.Equal(t, http.StatusInternalServerError, status)
	status, _ = postEvent(t, ts.URL, "secret", body, "")
	require.Equal(t, http.StatusInternalServerError, status)
	status, out = postEvent(t, ts.URL, "secret", body, "")
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, float64(2), out["delivery_count"])

	// Invalid admin payload is rejected.
	req, err = http.NewRequest(http.MethodPost, ts.URL+"/admin/fail-next", bytes.NewReader([]byte(`{}`)))
	require.NoError(t, err)
	resp, err = http.DefaultClient.Do(req)
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
}
