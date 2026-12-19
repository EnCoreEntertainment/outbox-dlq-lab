package integration

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"

	"outbox-dlq-lab/internal/broker"
	"outbox-dlq-lab/internal/consumer"
	"outbox-dlq-lab/internal/domain"
	"outbox-dlq-lab/internal/metrics"
	"outbox-dlq-lab/internal/migrate"
)

func TestMigrationsAreIdempotent(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for i := 0; i < 2; i++ {
		applied, err := migrate.Run(ctx, testDatabaseURL)
		require.NoError(t, err)
		require.Empty(t, applied, "run %d must not reapply migrations", i+1)
	}
	require.Equal(t, 1, countRows(t, `SELECT count(*) FROM schema_migrations WHERE version = '0001_init'`))
}

func TestConsumerDLQPublishFailureDoesNotMarkDead(t *testing.T) {
	truncateAll(t)
	ttls := []time.Duration{50 * time.Millisecond, 50 * time.Millisecond, 50 * time.Millisecond}
	env := newBrokerEnv(t, ttls, true)

	order, eventID := createOrder(t, "dlq-fail", 1000)
	body := envelopeBody(t, order, eventID)

	c := newTestConsumer(env.topo, "dlq-test", -1)
	pub := &recordingPublisher{err: errors.New("dlq publish failed")}

	outcome := c.Handle(context.Background(), deliveryFor(env.topo, eventID, body, 4), pub)
	require.Equal(t, consumer.OutcomeRequeue, outcome)
	require.Equal(t, 1, pub.calls)
	require.Equal(t, 1, countRows(t, `
		SELECT count(*) FROM outbox
		WHERE event_id = $1 AND dead = false AND attempts = 0 AND last_error IS NULL`,
		eventID.String()))
}

func TestConsumerMarkDeadFailureRequeuesThenCompletes(t *testing.T) {
	truncateAll(t)
	ttls := []time.Duration{50 * time.Millisecond, 50 * time.Millisecond, 50 * time.Millisecond}
	env := newBrokerEnv(t, ttls, true)

	order, eventID := createOrder(t, "markdead-fail", 1000)
	body := envelopeBody(t, order, eventID)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := sharedStore.Pool().Exec(ctx, `
		CREATE OR REPLACE FUNCTION mark_dead_fail_test() RETURNS trigger AS $$
		BEGIN
			IF NEW.dead THEN
				RAISE EXCEPTION 'forced mark dead failure';
			END IF;
			RETURN NEW;
		END;
		$$ LANGUAGE plpgsql;
		DROP TRIGGER IF EXISTS mark_dead_fail_test_trigger ON outbox;
		CREATE TRIGGER mark_dead_fail_test_trigger
			BEFORE UPDATE ON outbox
			FOR EACH ROW EXECUTE FUNCTION mark_dead_fail_test();
	`)
	require.NoError(t, err)
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = sharedStore.Pool().Exec(c, `DROP TRIGGER IF EXISTS mark_dead_fail_test_trigger ON outbox`)
		_, _ = sharedStore.Pool().Exec(c, `DROP FUNCTION IF EXISTS mark_dead_fail_test()`)
	})

	c := newTestConsumer(env.topo, "markdead-test", -1)
	pub := &recordingPublisher{}

	// DLQ publish succeeds, but MarkDead fails -> requeue, outbox untouched.
	outcome := c.Handle(ctx, deliveryFor(env.topo, eventID, body, 4), pub)
	require.Equal(t, consumer.OutcomeRequeue, outcome)
	require.Equal(t, 1, pub.calls)
	require.Equal(t, 1, countRows(t, `
		SELECT count(*) FROM outbox
		WHERE event_id = $1 AND dead = false AND attempts = 0`,
		eventID.String()))

	// Remove the fault: the next delivery completes the transition.
	_, err = sharedStore.Pool().Exec(ctx, `DROP TRIGGER mark_dead_fail_test_trigger ON outbox`)
	require.NoError(t, err)
	outcome = c.Handle(ctx, deliveryFor(env.topo, eventID, body, 4), pub)
	require.Equal(t, consumer.OutcomeAck, outcome)
	require.Equal(t, 2, pub.calls)
	require.Equal(t, 1, countRows(t, `
		SELECT count(*) FROM outbox
		WHERE event_id = $1 AND dead = true AND attempts = 1 AND last_error LIKE '%injected failure%'`,
		eventID.String()))
}

type recordingPublisher struct {
	err   error
	calls int
}

func (p *recordingPublisher) Publish(ctx context.Context, routingKey string, msg amqp.Publishing) error {
	p.calls++
	return p.err
}

func newTestConsumer(topo broker.Topology, name string, failFirstN int64) *consumer.Consumer {
	return consumer.New(sharedStore, consumer.Options{
		Name:          name,
		Topology:      topo,
		MaxAttempts:   5,
		Prefetch:      10,
		TargetURL:     "http://127.0.0.1:1/events",
		WebhookSecret: "test-secret",
		TargetTimeout: time.Second,
		FailFirstN:    failFirstN,
	}, quietLogger(), metrics.New("dlq-error-test"))
}

func deliveryFor(topo broker.Topology, eventID uuid.UUID, body []byte, rejectedCount int64) amqp.Delivery {
	return amqp.Delivery{
		MessageId: eventID.String(),
		Type:      domain.EventTypeOrderCreated,
		Body:      body,
		Headers: amqp.Table{
			"x-death": []any{
				map[string]any{
					"queue":  topo.EventsQueue(),
					"reason": "rejected",
					"count":  rejectedCount,
				},
			},
		},
	}
}

func envelopeBody(t *testing.T, order domain.Order, eventID uuid.UUID) []byte {
	t.Helper()
	payload, err := json.Marshal(domain.OrderCreatedPayload{
		OrderID:     order.ID,
		CustomerID:  order.CustomerID,
		AmountMinor: order.AmountMinor,
	})
	require.NoError(t, err)
	body, err := json.Marshal(domain.Envelope{
		EventID:       eventID,
		EventType:     domain.EventTypeOrderCreated,
		AggregateType: domain.AggregateTypeOrder,
		AggregateID:   order.ID,
		OccurredAt:    order.CreatedAt.UTC(),
		Payload:       payload,
	})
	require.NoError(t, err)
	return body
}
