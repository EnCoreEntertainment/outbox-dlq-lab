package integration

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"outbox-dlq-lab/internal/broker"
	"outbox-dlq-lab/internal/consumer"
	"outbox-dlq-lab/internal/domain"
	"outbox-dlq-lab/internal/metrics"
	"outbox-dlq-lab/internal/relay"
)

func TestConcurrentRelaysPublishExactlyOnce(t *testing.T) {
	truncateAll(t)
	env := newBrokerEnv(t, []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 300 * time.Millisecond}, true)

	const n = 30
	ids := make([]uuid.UUID, 0, n)
	for i := 0; i < n; i++ {
		_, eventID := createOrder(t, "customer-"+uuid.NewString()[:8], int64(1000+i))
		ids = append(ids, eventID)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	opts := relay.Options{BatchSize: 5, MaxAttempts: 5, BackoffBase: 50 * time.Millisecond}
	stop := make(chan struct{})
	errCh := make(chan error, 2)
	start := make(chan struct{})
	var wg sync.WaitGroup

	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			conn, err := broker.Connect(testRabbitMQURL)
			if err != nil {
				errCh <- err
				return
			}
			defer conn.Close()
			pub, err := broker.NewPublisher(conn, env.topo.EventsExchange(), 5*time.Second)
			if err != nil {
				errCh <- err
				return
			}
			defer pub.Close()
			r := relay.New(sharedStore.Pool(), opts, quietLogger(), metrics.New("relay-concurrent-test"))
			<-start
			for {
				select {
				case <-stop:
					return
				case <-ctx.Done():
					return
				default:
				}
				processed, err := r.RunOnce(ctx, pub)
				if err != nil {
					errCh <- err
					return
				}
				if processed == 0 {
					time.Sleep(2 * time.Millisecond)
				}
			}
		}()
	}
	close(start)

	waitFor(t, 15*time.Second, "all outbox rows published", func() (bool, error) {
		pending := countRows(t, `SELECT count(*) FROM outbox WHERE published_at IS NULL`)
		return pending == 0, nil
	})
	close(stop)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		require.NoError(t, err)
	}

	require.Equal(t, n, countRows(t, `SELECT count(*) FROM outbox WHERE published_at IS NOT NULL AND dead = false AND attempts = 0`))

	// Deliver everything through the real consumer and verify each event
	// reached mock-target exactly once.
	_, targetSrv, targetURL := newTargetServer(t, "test-secret", 0)
	_, stopConsumer := startDirectConsumer(t, consumer.Options{
		Name:          "test-consumer",
		Topology:      env.topo,
		MaxAttempts:   5,
		TargetURL:     targetURL,
		WebhookSecret: "test-secret",
	}, quietLogger())

	waitFor(t, 15*time.Second, "all orders confirmed and events delivered once", func() (bool, error) {
		confirmed := countRows(t, `SELECT count(*) FROM orders WHERE status = $1`, domain.OrderStatusConfirmed)
		events, deliveries, duplicates := targetStatus(t, targetSrv.URL)
		return confirmed == n && events == n && deliveries == n && duplicates == 0, nil
	})
	stopConsumer()
	for _, id := range ids {
		require.Equal(t, 1, targetDeliveryCount(t, targetSrv.URL, id.String()), "event %s", id)
	}
}

func TestCrashBetweenPublishAndMarkDeliversDuplicateWithSingleEffect(t *testing.T) {
	truncateAll(t)
	env := newBrokerEnv(t, []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 300 * time.Millisecond}, true)

	order, eventID := createOrder(t, "alice", 4200)
	opts := relay.Options{BatchSize: 10, MaxAttempts: 5, BackoffBase: 50 * time.Millisecond}

	// First publication succeeds...
	require.Equal(t, 1, runRelayOnce(t, env.topo, opts))

	// ...but imagine the relay crashed before committing published_at.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := sharedStore.Pool().Exec(ctx, `UPDATE outbox SET published_at = NULL WHERE event_id = $1`, eventID.String())
	require.NoError(t, err)

	// The relay publishes the same event again (at-least-once).
	require.Equal(t, 1, runRelayOnce(t, env.topo, opts))
	require.Equal(t, 2, queueMessageCount(t, env.ch, env.topo.EventsQueue()))

	_, targetSrv, targetURL := newTargetServer(t, "test-secret", 0)
	cons, stopConsumer := startDirectConsumer(t, consumer.Options{
		Name:          "test-consumer",
		Topology:      env.topo,
		MaxAttempts:   5,
		TargetURL:     targetURL,
		WebhookSecret: "test-secret",
	}, quietLogger())

	waitFor(t, 15*time.Second, "both deliveries consumed and duplicate skipped", func() (bool, error) {
		st := cons.Stats()
		return st.Processed == 1 && st.Duplicates == 1, nil
	})
	stopConsumer()

	require.Equal(t, 1, countRows(t, `SELECT count(*) FROM processed_events WHERE event_id = $1`, eventID.String()))
	require.Equal(t, 1, countRows(t, `SELECT count(*) FROM orders WHERE id = $1 AND status = $2`, order.ID.String(), domain.OrderStatusConfirmed))
	require.Equal(t, 1, targetDeliveryCount(t, targetSrv.URL, eventID.String()))
	_, deliveries, _ := targetStatus(t, targetSrv.URL)
	require.Equal(t, 1, deliveries)
}

func TestRelayPublishFailureBackoffAndDead(t *testing.T) {
	truncateAll(t)
	env := newBrokerEnv(t, nil, false)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	// Declare only the exchange (no bound queue): mandatory publication is
	// returned by the real RabbitMQ broker, which the relay counts as a
	// failed publish attempt.
	require.NoError(t, env.ch.ExchangeDeclare(env.topo.EventsExchange(), "topic", true, false, false, false, nil))
	t.Cleanup(func() {
		_ = env.ch.ExchangeDelete(env.topo.EventsExchange(), false, false)
	})

	_, eventID := createOrder(t, "alice", 100)

	pub, err := broker.NewPublisher(env.conn, env.topo.EventsExchange(), 2*time.Second)
	require.NoError(t, err)
	defer pub.Close()

	opts := relay.Options{
		BatchSize:   10,
		MaxAttempts: 5,
		BackoffBase: time.Second,
		Rand:        func() float64 { return 0 },
	}
	r := relay.New(sharedStore.Pool(), opts, quietLogger(), metrics.New("relay-backoff-test"))

	for attempt := 1; attempt <= 5; attempt++ {
		if attempt > 1 {
			_, err := sharedStore.Pool().Exec(ctx, `UPDATE outbox SET next_attempt_at = now() WHERE event_id = $1`, eventID.String())
			require.NoError(t, err)
		}
		published, err := r.RunOnce(ctx, pub)
		require.NoError(t, err)
		require.Equal(t, 0, published)

		var (
			attempts  int
			dead      bool
			lastError string
			delaySec  float64
		)
		err = sharedStore.Pool().QueryRow(ctx, `
			SELECT attempts, dead, last_error,
			       EXTRACT(EPOCH FROM (next_attempt_at - now()))
			FROM outbox WHERE event_id = $1`, eventID.String(),
		).Scan(&attempts, &dead, &lastError, &delaySec)
		require.NoError(t, err)
		require.Equal(t, attempt, attempts, "attempt %d", attempt)
		require.Equal(t, attempt >= 5, dead, "dead flag at attempt %d", attempt)
		require.Contains(t, lastError, "unroutable")
		expected := float64(int(1) << (attempt - 1)) // 1, 2, 4, 8, 16 seconds
		require.InDelta(t, expected, delaySec, 0.75, "backoff delay at attempt %d", attempt)
	}
}
