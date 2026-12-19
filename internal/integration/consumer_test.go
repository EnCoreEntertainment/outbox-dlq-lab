package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"outbox-dlq-lab/internal/consumer"
	"outbox-dlq-lab/internal/domain"
)

func TestConsumerFailFirstNThreeRetriesWithGrowingIntervalsThenConfirms(t *testing.T) {
	truncateAll(t)
	ttls := []time.Duration{150 * time.Millisecond, 300 * time.Millisecond, 450 * time.Millisecond}
	env := newBrokerEnv(t, ttls, true)

	order, eventID := createOrder(t, "alice", 3300)
	require.Equal(t, 1, runRelayOnce(t, env.topo, relayOptions(ttls)))

	_, targetSrv, targetURL := newTargetServer(t, "test-secret", 0)
	var logBuf bytes.Buffer

	_, stopConsumer := startDirectConsumer(t, consumer.Options{
		Name:          "test-consumer",
		Topology:      env.topo,
		MaxAttempts:   5,
		TargetURL:     targetURL,
		WebhookSecret: "test-secret",
		FailFirstN:    3,
	}, bufferLogger(&logBuf))

	started := time.Now()
	waitFor(t, 10*time.Second, "order confirmed after 4th attempt", func() (bool, error) {
		confirmed := countRows(t, `SELECT count(*) FROM orders WHERE id = $1 AND status = $2`,
			order.ID.String(), domain.OrderStatusConfirmed) == 1
		delivered := targetDeliveryCount(t, targetSrv.URL, eventID.String()) == 1
		return confirmed && delivered, nil
	})
	elapsed := time.Since(started)
	stopConsumer()

	// 3 failures cause 150+300+450 ms of retry-queue TTL delays.
	require.GreaterOrEqual(t, elapsed, 800*time.Millisecond)
	require.Equal(t, 3, countRows(t, `SELECT attempts FROM outbox WHERE event_id = $1`, eventID.String()))
	require.Equal(t, 0, countRows(t, `SELECT count(*) FROM outbox WHERE event_id = $1 AND dead = true`, eventID.String()))
	require.Equal(t, 1, countRows(t, `SELECT count(*) FROM processed_events WHERE event_id = $1`, eventID.String()))
	require.Equal(t, 1, targetDeliveryCount(t, targetSrv.URL, eventID.String()))
	require.Equal(t, 0, queueMessageCount(t, env.ch, env.topo.DLQQueue()))

	// Verify from logs that retry intervals grow according to the queue TTLs.
	type logLine struct {
		Time    time.Time `json:"time"`
		Msg     string    `json:"msg"`
		Attempt int       `json:"attempt"`
	}
	failureAt := map[int]time.Time{}
	var processedAt time.Time
	for _, line := range strings.Split(strings.TrimSpace(logBuf.String()), "\n") {
		if line == "" {
			continue
		}
		var l logLine
		if err := json.Unmarshal([]byte(line), &l); err != nil {
			continue
		}
		switch l.Msg {
		case "event processing failed; scheduling retry":
			failureAt[l.Attempt] = l.Time
		case "event processed":
			processedAt = l.Time
		}
	}
	require.Contains(t, failureAt, 1)
	require.Contains(t, failureAt, 2)
	require.Contains(t, failureAt, 3)
	require.False(t, processedAt.IsZero())
	gap1 := failureAt[2].Sub(failureAt[1])
	gap2 := failureAt[3].Sub(failureAt[2])
	gap3 := processedAt.Sub(failureAt[3])
	require.GreaterOrEqual(t, gap1, 130*time.Millisecond, "retry 1 delay")
	require.GreaterOrEqual(t, gap2, 270*time.Millisecond, "retry 2 delay")
	require.GreaterOrEqual(t, gap3, 410*time.Millisecond, "retry 3 delay")
	require.Greater(t, gap2, gap1, "retry intervals must grow")
	require.Greater(t, gap3, gap2, "retry intervals must grow")
}

func TestConsumerMaxFailuresMovesToDLQAndRedriveSucceeds(t *testing.T) {
	truncateAll(t)
	ttls := []time.Duration{100 * time.Millisecond, 150 * time.Millisecond, 200 * time.Millisecond}
	env := newBrokerEnv(t, ttls, true)

	order, eventID := createOrder(t, "bob", 7700)
	require.Equal(t, 1, runRelayOnce(t, env.topo, relayOptions(ttls)))

	_, targetSrv, targetURL := newTargetServer(t, "test-secret", 0)
	_, stopFirstConsumer := startDirectConsumer(t, consumer.Options{
		Name:          "test-consumer",
		Topology:      env.topo,
		MaxAttempts:   5,
		TargetURL:     targetURL,
		WebhookSecret: "test-secret",
		FailFirstN:    -1, // fail every delivery
	}, quietLogger())

	waitFor(t, 10*time.Second, "event marked dead and published to DLQ", func() (bool, error) {
		dead := countRows(t, `SELECT count(*) FROM outbox WHERE event_id = $1 AND dead = true`, eventID.String()) == 1
		dlq := queueMessageCount(t, env.ch, env.topo.DLQQueue())
		return dead && dlq == 1, nil
	})
	stopFirstConsumer()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var (
		attempts  int
		dead      bool
		lastError string
		published bool
	)
	err := sharedStore.Pool().QueryRow(ctx, `
		SELECT attempts, dead, COALESCE(last_error, ''), published_at IS NOT NULL
		FROM outbox WHERE event_id = $1`, eventID.String(),
	).Scan(&attempts, &dead, &lastError, &published)
	require.NoError(t, err)
	require.Equal(t, 5, attempts)
	require.True(t, dead)
	require.Contains(t, lastError, "injected failure")
	require.True(t, published)
	require.Equal(t, 1, queueMessageCount(t, env.ch, env.topo.DLQQueue()))
	require.Equal(t, 0, countRows(t, `SELECT count(*) FROM processed_events`))
	require.Equal(t, 1, countRows(t, `SELECT count(*) FROM orders WHERE id = $1 AND status = $2`,
		order.ID.String(), domain.OrderStatusPending))
	require.Equal(t, 0, targetDeliveryCount(t, targetSrv.URL, eventID.String()))

	// GET /v1/dlq exposes the dead event.
	apiSrv := newAPIServer(t, "test-key")
	status, raw := httpJSON(t, http.MethodGet, apiSrv.URL+"/v1/dlq", nil, authHeaders("test-key"))
	require.Equal(t, http.StatusOK, status, string(raw))
	var dlqList struct {
		Items []domain.OutboxRow `json:"items"`
		Count int                `json:"count"`
	}
	require.NoError(t, json.Unmarshal(raw, &dlqList))
	require.Equal(t, 1, dlqList.Count)
	require.Len(t, dlqList.Items, 1)
	require.Equal(t, eventID, dlqList.Items[0].EventID)
	require.True(t, dlqList.Items[0].Dead)
	require.Equal(t, 5, dlqList.Items[0].Attempts)
	require.NotNil(t, dlqList.Items[0].LastError)

	// Redrive resets attempts/dead and returns event to publication.
	status, raw = httpJSON(t, http.MethodPost, apiSrv.URL+"/v1/dlq/"+eventID.String()+"/redrive", nil, authHeaders("test-key"))
	require.Equal(t, http.StatusOK, status, string(raw))
	var redriven struct {
		Event domain.OutboxRow `json:"event"`
	}
	require.NoError(t, json.Unmarshal(raw, &redriven))
	require.Equal(t, eventID, redriven.Event.EventID)
	require.False(t, redriven.Event.Dead)
	require.Equal(t, 0, redriven.Event.Attempts)
	require.Nil(t, redriven.Event.PublishedAt)
	require.Nil(t, redriven.Event.LastError)

	// Second redrive is 404 (no longer dead).
	status, _ = httpJSON(t, http.MethodPost, apiSrv.URL+"/v1/dlq/"+eventID.String()+"/redrive", nil, authHeaders("test-key"))
	require.Equal(t, http.StatusNotFound, status)
	status, _ = httpJSON(t, http.MethodPost, apiSrv.URL+"/v1/dlq/"+uuid.NewString()+"/redrive", nil, authHeaders("test-key"))
	require.Equal(t, http.StatusNotFound, status)

	// New relay publication + healthy consumer succeeds.
	require.Equal(t, 1, runRelayOnce(t, env.topo, relayOptions(ttls)))
	_, stopSecondConsumer := startDirectConsumer(t, consumer.Options{
		Name:          "test-consumer",
		Topology:      env.topo,
		MaxAttempts:   5,
		TargetURL:     targetURL,
		WebhookSecret: "test-secret",
		FailFirstN:    0,
	}, quietLogger())

	waitFor(t, 10*time.Second, "redriven event processed", func() (bool, error) {
		confirmed := countRows(t, `SELECT count(*) FROM orders WHERE id = $1 AND status = $2`,
			order.ID.String(), domain.OrderStatusConfirmed) == 1
		delivered := targetDeliveryCount(t, targetSrv.URL, eventID.String()) == 1
		return confirmed && delivered, nil
	})
	stopSecondConsumer()

	require.Equal(t, 1, countRows(t, `SELECT count(*) FROM processed_events WHERE event_id = $1`, eventID.String()))
	require.Equal(t, 0, countRows(t, `SELECT count(*) FROM outbox WHERE event_id = $1 AND dead = true`, eventID.String()))
	require.Equal(t, 1, targetDeliveryCount(t, targetSrv.URL, eventID.String()))

	// The DLQ queue retains the parking copy from the first failure cycle;
	// redrive is driven by the outbox, not by consuming events.dlq.
	require.Equal(t, 1, queueMessageCount(t, env.ch, env.topo.DLQQueue()))
}
