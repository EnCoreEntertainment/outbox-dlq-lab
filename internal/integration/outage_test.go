package integration

import (
	"context"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"outbox-dlq-lab/internal/consumer"
	"outbox-dlq-lab/internal/domain"
	"outbox-dlq-lab/internal/relay"
)

func TestBrokerOutageOrdersAccumulateAndDeliverAfterRecovery(t *testing.T) {
	truncateAll(t)
	ttls := []time.Duration{100 * time.Millisecond, 150 * time.Millisecond, 200 * time.Millisecond}
	env := newBrokerEnv(t, ttls, true)

	u, err := url.Parse(testRabbitMQURL)
	require.NoError(t, err)
	targetAddr := u.Host
	if u.Port() == "" {
		targetAddr = u.Host + ":5672"
	}
	proxy := newTCPProxy(t, targetAddr)
	proxyURL := proxiedRabbitURL(t, proxy.Addr())

	_, targetSrv, targetURL := newTargetServer(t, "test-secret", 0)

	ctx, cancel := context.WithCancel(context.Background())
	relayDone := startRelayWorker(ctx, proxyURL, env.topo, ttls, relay.Options{
		BatchSize:   50,
		MaxAttempts: 5,
		BackoffBase: 50 * time.Millisecond,
	})
	consumerDone := startConsumerWorker(ctx, proxyURL, env.topo, ttls, consumer.Options{
		Name:          "outage-consumer",
		Topology:      env.topo,
		MaxAttempts:   5,
		Prefetch:      10,
		TargetURL:     targetURL,
		WebhookSecret: "test-secret",
		TargetTimeout: 2 * time.Second,
	})
	defer func() {
		cancel()
		select {
		case <-relayDone:
		case <-time.After(5 * time.Second):
			t.Errorf("relay worker did not stop")
		}
		select {
		case <-consumerDone:
		case <-time.After(5 * time.Second):
			t.Errorf("consumer worker did not stop")
		}
	}()

	// Baseline while the broker is reachable.
	order1, event1 := createOrder(t, "baseline", 1000)
	waitFor(t, 10*time.Second, "baseline order confirmed", func() (bool, error) {
		ok := countRows(t, `SELECT count(*) FROM orders WHERE id = $1 AND status = $2`,
			order1.ID.String(), domain.OrderStatusConfirmed) == 1
		return ok && targetDeliveryCount(t, targetSrv.URL, event1.String()) == 1, nil
	})

	// Simulate RabbitMQ outage at the TCP level.
	proxy.SetUp(false)
	time.Sleep(150 * time.Millisecond)

	const outageOrders = 5
	outageEventIDs := make([]string, 0, outageOrders)
	for i := 0; i < outageOrders; i++ {
		order, eventID := createOrder(t, "outage-"+string(rune('a'+i)), int64(2000+i))
		require.Equal(t, domain.OrderStatusPending, order.Status)
		outageEventIDs = append(outageEventIDs, eventID.String())
	}

	// Let the relay retry against the dead broker for a while. Its attempts
	// must NOT be burned and the rows must not become dead.
	time.Sleep(500 * time.Millisecond)
	require.Equal(t, outageOrders, countRows(t, `
		SELECT count(*) FROM outbox o
		JOIN orders ord ON ord.id = o.aggregate_id
		WHERE ord.customer_id LIKE 'outage-%'
		  AND o.published_at IS NULL AND o.dead = false AND o.attempts = 0`))
	require.Equal(t, 1, countRows(t, `SELECT count(*) FROM orders WHERE customer_id = 'baseline'`))

	// Broker is back.
	proxy.SetUp(true)

	waitFor(t, 15*time.Second, "all orders delivered after broker recovery", func() (bool, error) {
		confirmed := countRows(t, `SELECT count(*) FROM orders WHERE status = $1`, domain.OrderStatusConfirmed)
		events, deliveries, duplicates := targetStatus(t, targetSrv.URL)
		return confirmed == outageOrders+1 && events == outageOrders+1 &&
			deliveries == outageOrders+1 && duplicates == 0, nil
	})

	for _, id := range outageEventIDs {
		require.Equal(t, 1, targetDeliveryCount(t, targetSrv.URL, id))
	}
	require.Equal(t, outageOrders, countRows(t, `
		SELECT count(*) FROM outbox o
		JOIN orders ord ON ord.id = o.aggregate_id
		WHERE ord.customer_id LIKE 'outage-%'
		  AND o.published_at IS NOT NULL AND o.dead = false AND o.attempts = 0`))
}
