package integration

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"outbox-dlq-lab/internal/domain"
)

func TestCreateOrderWritesOutboxAtomically(t *testing.T) {
	truncateAll(t)
	srv := newAPIServer(t, "test-key")

	// Missing API key -> 401.
	status, _ := httpJSON(t, http.MethodPost, srv.URL+"/v1/orders",
		map[string]any{"customer_id": "alice", "amount_minor": 1000}, nil)
	require.Equal(t, http.StatusUnauthorized, status)

	// Wrong API key -> 401.
	status, _ = httpJSON(t, http.MethodGet, srv.URL+"/v1/orders/"+uuid.NewString(), nil, authHeaders("wrong-key"))
	require.Equal(t, http.StatusUnauthorized, status)
	status, _ = httpJSON(t, http.MethodPost, srv.URL+"/v1/orders",
		map[string]any{"customer_id": "alice", "amount_minor": 1000}, authHeaders("wrong-key"))
	require.Equal(t, http.StatusUnauthorized, status)

	// Validation -> 400.
	status, _ = httpJSON(t, http.MethodPost, srv.URL+"/v1/orders",
		map[string]any{"customer_id": "alice", "amount_minor": 0}, authHeaders("test-key"))
	require.Equal(t, http.StatusBadRequest, status)

	// Create -> 201 with order + event_id.
	status, raw := httpJSON(t, http.MethodPost, srv.URL+"/v1/orders",
		map[string]any{"customer_id": "alice", "amount_minor": 12345}, authHeaders("test-key"))
	require.Equal(t, http.StatusCreated, status, string(raw))
	var created struct {
		Order   domain.Order `json:"order"`
		EventID uuid.UUID    `json:"event_id"`
	}
	require.NoError(t, json.Unmarshal(raw, &created))
	require.NotEqual(t, uuid.Nil, created.Order.ID)
	require.NotEqual(t, uuid.Nil, created.EventID)
	require.Equal(t, "alice", created.Order.CustomerID)
	require.Equal(t, int64(12345), created.Order.AmountMinor)
	require.Equal(t, domain.OrderStatusPending, created.Order.Status)

	// Order and outbox row committed together.
	require.Equal(t, 1, countRows(t, `SELECT count(*) FROM orders WHERE id = $1`, created.Order.ID.String()))
	require.Equal(t, 1, countRows(t, `SELECT count(*) FROM outbox WHERE event_id = $1`, created.EventID.String()))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var (
		aggregateType, aggregateID, eventType string
		payload                               []byte
		publishedAt                           *time.Time
		attempts                              int
		dead                                  bool
	)
	err := sharedStore.Pool().QueryRow(ctx, `
		SELECT aggregate_type, aggregate_id::text, event_type, payload, published_at, attempts, dead
		FROM outbox WHERE event_id = $1`, created.EventID.String(),
	).Scan(&aggregateType, &aggregateID, &eventType, &payload, &publishedAt, &attempts, &dead)
	require.NoError(t, err)
	require.Equal(t, domain.AggregateTypeOrder, aggregateType)
	require.Equal(t, created.Order.ID.String(), aggregateID)
	require.Equal(t, domain.EventTypeOrderCreated, eventType)
	require.Nil(t, publishedAt)
	require.Equal(t, 0, attempts)
	require.False(t, dead)

	var p domain.OrderCreatedPayload
	require.NoError(t, json.Unmarshal(payload, &p))
	require.Equal(t, created.Order.ID, p.OrderID)
	require.Equal(t, "alice", p.CustomerID)
	require.Equal(t, int64(12345), p.AmountMinor)

	// GET order.
	status, raw = httpJSON(t, http.MethodGet, srv.URL+"/v1/orders/"+created.Order.ID.String(), nil, authHeaders("test-key"))
	require.Equal(t, http.StatusOK, status, string(raw))
	var got domain.Order
	require.NoError(t, json.Unmarshal(raw, &got))
	require.Equal(t, domain.OrderStatusPending, got.Status)

	// GET outbox tail.
	status, raw = httpJSON(t, http.MethodGet, srv.URL+"/v1/outbox?limit=10", nil, authHeaders("test-key"))
	require.Equal(t, http.StatusOK, status, string(raw))
	var list struct {
		Items []domain.OutboxRow `json:"items"`
		Count int                `json:"count"`
	}
	require.NoError(t, json.Unmarshal(raw, &list))
	require.Equal(t, 1, list.Count)
	require.Len(t, list.Items, 1)
	require.Equal(t, created.EventID, list.Items[0].EventID)
	require.False(t, list.Items[0].Dead)

	// GET DLQ is empty.
	status, raw = httpJSON(t, http.MethodGet, srv.URL+"/v1/dlq", nil, authHeaders("test-key"))
	require.Equal(t, http.StatusOK, status, string(raw))
	require.NoError(t, json.Unmarshal(raw, &list))
	require.Equal(t, 0, list.Count)

	// Unknown order -> 404; invalid id -> 400.
	status, _ = httpJSON(t, http.MethodGet, srv.URL+"/v1/orders/"+uuid.NewString(), nil, authHeaders("test-key"))
	require.Equal(t, http.StatusNotFound, status)
	status, _ = httpJSON(t, http.MethodGet, srv.URL+"/v1/orders/not-a-uuid", nil, authHeaders("test-key"))
	require.Equal(t, http.StatusBadRequest, status)

	// Service endpoints.
	status, _ = httpJSON(t, http.MethodGet, srv.URL+"/healthz", nil, nil)
	require.Equal(t, http.StatusOK, status)
	status, _ = httpJSON(t, http.MethodGet, srv.URL+"/readyz", nil, nil)
	require.Equal(t, http.StatusOK, status)
	status, _ = httpJSON(t, http.MethodGet, srv.URL+"/metrics", nil, nil)
	require.Equal(t, http.StatusOK, status)
}

func TestOutboxInsertFailureRollsBackOrder(t *testing.T) {
	truncateAll(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_, err := sharedStore.Pool().Exec(ctx, `
		CREATE OR REPLACE FUNCTION outbox_fail_rollback_test() RETURNS trigger AS $$
		BEGIN
			IF NEW.payload->>'customer_id' = 'rollback-me' THEN
				RAISE EXCEPTION 'forced outbox insert failure';
			END IF;
			RETURN NEW;
		END;
		$$ LANGUAGE plpgsql;
		DROP TRIGGER IF EXISTS outbox_fail_rollback_test_trigger ON outbox;
		CREATE TRIGGER outbox_fail_rollback_test_trigger
			BEFORE INSERT ON outbox
			FOR EACH ROW EXECUTE FUNCTION outbox_fail_rollback_test();
	`)
	require.NoError(t, err)
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = sharedStore.Pool().Exec(c, `DROP TRIGGER IF EXISTS outbox_fail_rollback_test_trigger ON outbox`)
		_, _ = sharedStore.Pool().Exec(c, `DROP FUNCTION IF EXISTS outbox_fail_rollback_test()`)
	})

	srv := newAPIServer(t, "test-key")
	status, raw := httpJSON(t, http.MethodPost, srv.URL+"/v1/orders",
		map[string]any{"customer_id": "rollback-me", "amount_minor": 500}, authHeaders("test-key"))
	require.Equal(t, http.StatusInternalServerError, status, string(raw))

	// The order insert must have been rolled back together with the failed outbox insert.
	require.Equal(t, 0, countRows(t, `SELECT count(*) FROM orders WHERE customer_id = 'rollback-me'`))
	require.Equal(t, 0, countRows(t, `SELECT count(*) FROM outbox`))

	// A healthy order still succeeds.
	status, raw = httpJSON(t, http.MethodPost, srv.URL+"/v1/orders",
		map[string]any{"customer_id": "healthy", "amount_minor": 700}, authHeaders("test-key"))
	require.Equal(t, http.StatusCreated, status, string(raw))
	require.Equal(t, 1, countRows(t, `SELECT count(*) FROM orders WHERE customer_id = 'healthy'`))
	require.Equal(t, 1, countRows(t, `SELECT count(*) FROM outbox`))
}
