package broker

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// ErrUnavailable indicates a connection/channel-level broker failure rather
// than a rejected publication. The relay treats it as an outage and does not
// burn outbox attempts, so events survive a long broker restart.
var ErrUnavailable = errors.New("broker unavailable")

// Topology renders queue/exchange names, optionally namespaced by Prefix.
type Topology struct {
	Prefix string
}

func (t Topology) EventsExchange() string { return t.Prefix + "events" }
func (t Topology) EventsQueue() string    { return t.Prefix + "events" }
func (t Topology) RetryExchange() string  { return t.Prefix + "events.retry" }
func (t Topology) RetryQueue(step int) string {
	return fmt.Sprintf("%sevents.retry.%d", t.Prefix, step)
}
func (t Topology) DLQQueue() string { return t.Prefix + "events.dlq" }
func (t Topology) RetryRoutingKey(step int) string {
	return fmt.Sprintf("retry.%d", step)
}

// Connect dials RabbitMQ with sane heartbeat and dial timeouts.
func Connect(url string) (*amqp.Connection, error) {
	cfg := amqp.Config{
		Heartbeat: 5 * time.Second,
		Dial:      amqp.DefaultDial(5 * time.Second),
	}
	return amqp.DialConfig(url, cfg)
}

// DeclareTopology creates the exchanges, main queue, retry TTL queues and DLQ.
//
// Retry flow:
//
//	events --nack(requeue=false)--> events.retry[order.created] --> events.retry.1 (TTL1)
//	events.retry.1 --TTL--> events[retry.2] --> ... --> events.retry.N (TTL, loops to itself)
//
// The last retry queue dead-letters back to the main queue with its own
// routing key, so each further rejection spends another TTL in the same queue
// until the consumer reaches max attempts and publishes to events.dlq.
func DeclareTopology(ch *amqp.Channel, topo Topology, retryTTLs []time.Duration) error {
	if len(retryTTLs) == 0 {
		return fmt.Errorf("retry TTL schedule is empty")
	}
	if err := ch.ExchangeDeclare(topo.EventsExchange(), "topic", true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare events exchange: %w", err)
	}
	if _, err := ch.QueueDeclare(topo.EventsQueue(), true, false, false, false, amqp.Table{
		"x-dead-letter-exchange": topo.RetryExchange(),
	}); err != nil {
		return fmt.Errorf("declare events queue: %w", err)
	}
	if err := ch.QueueBind(topo.EventsQueue(), "#", topo.EventsExchange(), false, nil); err != nil {
		return fmt.Errorf("bind events queue: %w", err)
	}

	if err := ch.ExchangeDeclare(topo.RetryExchange(), "direct", true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare retry exchange: %w", err)
	}
	for i, ttl := range retryTTLs {
		step := i + 1
		nextStep := step + 1
		if nextStep > len(retryTTLs) {
			nextStep = len(retryTTLs)
		}
		queue := topo.RetryQueue(step)
		if _, err := ch.QueueDeclare(queue, true, false, false, false, amqp.Table{
			"x-message-ttl":             int32(ttl / time.Millisecond),
			"x-dead-letter-exchange":    topo.EventsExchange(),
			"x-dead-letter-routing-key": topo.RetryRoutingKey(nextStep),
		}); err != nil {
			return fmt.Errorf("declare retry queue %d: %w", step, err)
		}
		keys := []string{topo.RetryRoutingKey(step)}
		if step == 1 {
			// Initial messages are routed by event_type; the only event type
			// in this lab is order.created.
			keys = append(keys, "order.created")
		}
		for _, key := range keys {
			if err := ch.QueueBind(queue, key, topo.RetryExchange(), false, nil); err != nil {
				return fmt.Errorf("bind retry queue %d with %q: %w", step, key, err)
			}
		}
	}

	if _, err := ch.QueueDeclare(topo.DLQQueue(), true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare dlq: %w", err)
	}
	return nil
}

// DeleteTopology removes all queues/exchanges of the topology. Used by tests
// with unique prefixes to keep RabbitMQ clean.
func DeleteTopology(ch *amqp.Channel, topo Topology, retryTTLs int) {
	for i := 1; i <= retryTTLs; i++ {
		_, _ = ch.QueueDelete(topo.RetryQueue(i), false, false, false)
	}
	_, _ = ch.QueueDelete(topo.DLQQueue(), false, false, false)
	_, _ = ch.QueueDelete(topo.EventsQueue(), false, false, false)
	_ = ch.ExchangeDelete(topo.RetryExchange(), false, false)
	_ = ch.ExchangeDelete(topo.EventsExchange(), false, false)
}

// Publisher publishes persistent messages with mandatory flag and publisher
// confirms. All methods are safe for concurrent use.
type Publisher struct {
	conn      *amqp.Connection
	ch        *amqp.Channel
	exchange  string
	timeout   time.Duration
	returns   chan amqp.Return
	mu        sync.Mutex
	closeOnce sync.Once
}

// NewPublisher opens a confirm-mode channel on the shared connection.
func NewPublisher(conn *amqp.Connection, exchange string, timeout time.Duration) (*Publisher, error) {
	ch, err := conn.Channel()
	if err != nil {
		return nil, fmt.Errorf("open publisher channel: %w", err)
	}
	if err := ch.Confirm(false); err != nil {
		_ = ch.Close()
		return nil, fmt.Errorf("enable confirms: %w", err)
	}
	return &Publisher{
		conn:     conn,
		ch:       ch,
		exchange: exchange,
		timeout:  timeout,
		returns:  ch.NotifyReturn(make(chan amqp.Return, 16)),
	}, nil
}

// Close closes the publisher channel (not the connection).
func (p *Publisher) Close() {
	if p == nil {
		return
	}
	p.closeOnce.Do(func() {
		if p.ch != nil {
			_ = p.ch.Close()
		}
	})
}

func (p *Publisher) Closed() bool {
	if p == nil || p.ch == nil || p.conn == nil {
		return true
	}
	return p.ch.IsClosed() || p.conn.IsClosed()
}

func classifyAMQPErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, amqp.ErrClosed) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, context.Canceled) {
		return fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	var amqpErr *amqp.Error
	if errors.As(err, &amqpErr) {
		// Only connection-level errors mean the broker is unavailable.
		// Channel errors (403 AccessRefused, 404 NotFound, 406
		// PreconditionFailed, ...) are permanent publication failures that
		// the relay must record as failed attempts instead of retrying
		// forever without burning attempts.
		switch amqpErr.Code {
		case amqp.ConnectionForced, amqp.InternalError:
			return fmt.Errorf("%w: %v", ErrUnavailable, err)
		}
	}
	return err
}

// Publish sends one message with mandatory=true and waits for the broker
// confirm. It returns ErrUnavailable for connection-level failures.
func (p *Publisher) Publish(ctx context.Context, routingKey string, msg amqp.Publishing) error {
	if p.Closed() {
		return fmt.Errorf("%w: publisher is closed", ErrUnavailable)
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	// Drop stale returns from earlier publications.
	p.drainReturnsLocked("")

	dctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()

	conf, err := p.ch.PublishWithDeferredConfirmWithContext(
		dctx, p.exchange, routingKey, true, false, msg,
	)
	if err != nil {
		return classifyAMQPErr(err)
	}
	acked, err := conf.WaitContext(dctx)
	if err != nil {
		return classifyAMQPErr(err)
	}
	if !acked {
		return fmt.Errorf("publish nacked by broker")
	}
	if p.returnedLocked(msg.MessageId) {
		return fmt.Errorf("message %s unroutable (mandatory return)", msg.MessageId)
	}
	return nil
}

func (p *Publisher) drainReturnsLocked(matchID string) bool {
	matched := false
	for {
		select {
		case ret, ok := <-p.returns:
			if !ok {
				return matched
			}
			if matchID != "" && ret.MessageId == matchID {
				matched = true
			}
		default:
			return matched
		}
	}
}

func (p *Publisher) returnedLocked(matchID string) bool {
	// The AMQP client dispatches the basic.return frame before the
	// subsequent publisher-confirm ack on the same channel, so a non-blocking
	// drain right after WaitContext is sufficient.
	return p.drainReturnsLocked(matchID)
}
