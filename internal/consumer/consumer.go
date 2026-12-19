package consumer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"

	"outbox-dlq-lab/internal/broker"
	"outbox-dlq-lab/internal/domain"
	"outbox-dlq-lab/internal/metrics"
	"outbox-dlq-lab/internal/store"
)

// DLQPublisher publishes exhausted messages to the DLQ queue.
type DLQPublisher interface {
	Publish(ctx context.Context, routingKey string, msg amqp.Publishing) error
}

// Outcome tells the delivery loop how to settle an AMQP delivery.
type Outcome int

const (
	OutcomeAck Outcome = iota
	OutcomeRetry
	OutcomeRequeue
)

// Options configures a Consumer.
type Options struct {
	Name          string
	Topology      broker.Topology
	MaxAttempts   int
	Prefetch      int
	TargetURL     string
	WebhookSecret string
	TargetTimeout time.Duration
	FailFirstN    int64
}

// Consumer handles order events idempotently and implements retry/DLQ logic.
type Consumer struct {
	st      *store.Store
	opts    Options
	logger  *slog.Logger
	metrics *metrics.Registry
	client  *http.Client

	failNext   atomic.Int64
	processed  atomic.Int64
	duplicates atomic.Int64
	failures   atomic.Int64
}

func New(st *store.Store, opts Options, logger *slog.Logger, m *metrics.Registry) *Consumer {
	if opts.TargetTimeout <= 0 {
		opts.TargetTimeout = 5 * time.Second
	}
	if opts.MaxAttempts <= 0 {
		opts.MaxAttempts = 5
	}
	if opts.Prefetch <= 0 {
		opts.Prefetch = 10
	}
	c := &Consumer{
		st:      st,
		opts:    opts,
		logger:  logger,
		metrics: m,
		client:  &http.Client{Timeout: opts.TargetTimeout},
	}
	c.failNext.Store(opts.FailFirstN)
	return c
}

// Stats is a snapshot of process counters exposed by the admin endpoint.
type Stats struct {
	FailNext   int64 `json:"fail_next"`
	Processed  int64 `json:"processed"`
	Duplicates int64 `json:"duplicates"`
	Failures   int64 `json:"failures"`
}

func (c *Consumer) Stats() Stats {
	return Stats{
		FailNext:   c.failNext.Load(),
		Processed:  c.processed.Load(),
		Duplicates: c.duplicates.Load(),
		Failures:   c.failures.Load(),
	}
}

// SetFailNext makes the next n deliveries fail before processing.
// n < 0 means "fail every delivery until reset"; n == 0 disables injection.
func (c *Consumer) SetFailNext(n int64) { c.failNext.Store(n) }

func (c *Consumer) FailNext() int64 { return c.failNext.Load() }

func (c *Consumer) takeFailure() bool {
	for {
		cur := c.failNext.Load()
		if cur == 0 {
			return false
		}
		if cur < 0 {
			return true
		}
		if c.failNext.CompareAndSwap(cur, cur-1) {
			return true
		}
	}
}

// Consume subscribes to the main queue and processes deliveries until ctx is
// cancelled or the broker connection/channel is lost. The caller owns the
// channel and connection and must recreate them after broker.ErrUnavailable.
func (c *Consumer) Consume(ctx context.Context, ch *amqp.Channel, dlqPub DLQPublisher) error {
	if err := ch.Qos(c.opts.Prefetch, 0, false); err != nil {
		return fmt.Errorf("qos: %w", err)
	}
	tag := fmt.Sprintf("%s-%s", c.opts.Name, uuid.NewString()[:8])
	deliveries, err := ch.Consume(
		c.opts.Topology.EventsQueue(), tag,
		false, // autoAck
		false, // exclusive
		false, // noLocal
		false, // noWait
		nil,
	)
	if err != nil {
		return fmt.Errorf("consume: %w", err)
	}

	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = ch.Cancel(tag, false)
		case <-done:
		}
	}()
	defer close(done)

	c.logger.Info("consumer subscribed",
		"queue", c.opts.Topology.EventsQueue(),
		"consumer", tag,
		"prefetch", c.opts.Prefetch,
		"max_attempts", c.opts.MaxAttempts,
		"fail_next", c.failNext.Load(),
	)

	for {
		select {
		case <-ctx.Done():
			return nil
		case d, ok := <-deliveries:
			if !ok {
				if ctx.Err() != nil {
					return nil
				}
				return broker.ErrUnavailable
			}
			outcome := c.Handle(ctx, d, dlqPub)
			var ackErr error
			switch outcome {
			case OutcomeAck:
				ackErr = d.Ack(false)
			case OutcomeRetry:
				ackErr = d.Nack(false, false)
			case OutcomeRequeue:
				ackErr = d.Nack(false, true)
			}
			if ackErr != nil {
				c.logger.Warn("failed to settle delivery",
					"event_id", d.MessageId, "outcome", int(outcome), "error", ackErr)
			}
		}
	}
}

// Handle processes one delivery and decides whether to ack, retry with TTL or
// requeue immediately (used when the DLQ publish itself failed).
func (c *Consumer) Handle(ctx context.Context, d amqp.Delivery, dlqPub DLQPublisher) Outcome {
	start := time.Now()
	defer func() {
		if c.metrics != nil {
			c.metrics.ConsumerDuration.Observe(time.Since(start).Seconds())
		}
	}()

	var env domain.Envelope
	parseErr := json.Unmarshal(d.Body, &env)
	if parseErr == nil {
		if env.EventID == uuid.Nil {
			parseErr = errors.New("envelope has empty event_id")
		} else if env.EventType == "" {
			parseErr = errors.New("envelope has empty event_type")
		}
	}

	var procErr error
	if parseErr != nil {
		procErr = fmt.Errorf("invalid message: %w", parseErr)
	} else if c.takeFailure() {
		procErr = errors.New("injected failure (FAIL_FIRST_N/fail-next)")
	} else {
		var duplicate bool
		duplicate, procErr = c.st.ProcessEvent(ctx, env, c.opts.Name, func(dctx context.Context) error {
			return c.sendToTarget(dctx, d.Body, env)
		})
		if procErr == nil {
			if duplicate {
				c.duplicates.Add(1)
				if c.metrics != nil {
					c.metrics.ConsumerDuplicates.Inc()
				}
				c.logger.Info("duplicate event skipped",
					"event_id", env.EventID.String(), "event_type", env.EventType)
			} else {
				c.processed.Add(1)
				if c.metrics != nil {
					c.metrics.ConsumerProcessed.Inc()
				}
				c.logger.Info("event processed",
					"event_id", env.EventID.String(),
					"event_type", env.EventType,
					"aggregate_id", env.AggregateID.String())
			}
			return OutcomeAck
		}
	}

	return c.handleFailure(ctx, d, env, procErr, dlqPub)
}

func (c *Consumer) handleFailure(ctx context.Context, d amqp.Delivery, env domain.Envelope, cause error, dlqPub DLQPublisher) Outcome {
	failureNo := DeathCount(d.Headers, c.opts.Topology.EventsQueue()) + 1
	c.failures.Add(1)
	if c.metrics != nil {
		c.metrics.ConsumerFailures.Inc()
	}
	errMsg := truncate(cause.Error(), 2000)
	eventID := env.EventID

	if failureNo >= c.opts.MaxAttempts {
		// Publish to the DLQ first: if that fails, requeue the original
		// delivery and leave the outbox row untouched (not dead) so a later
		// attempt can complete the transition.
		dlqMsg := buildDLQMessage(d, cause)
		if err := dlqPub.Publish(ctx, c.opts.Topology.DLQQueue(), dlqMsg); err != nil {
			c.logger.Error("failed to publish event to DLQ; requeueing",
				"event_id", eventID.String(), "error", err)
			return OutcomeRequeue
		}
		if eventID != uuid.Nil {
			if err := c.st.MarkDead(ctx, eventID, errMsg); err != nil {
				// The DLQ copy exists, but the outbox row is not dead yet.
				// Requeue so MarkDead can be retried; DLQ publication is
				// at-least-once, which is acceptable for a parking copy.
				c.logger.Error("failed to mark outbox event dead after DLQ publish; requeueing",
					"event_id", eventID.String(), "error", err)
				return OutcomeRequeue
			}
		}
		if c.metrics != nil {
			c.metrics.ConsumerDead.Inc()
		}
		c.logger.Error("event moved to DLQ",
			"event_id", eventID.String(),
			"queue", c.opts.Topology.DLQQueue(),
			"attempts", failureNo,
			"max_attempts", c.opts.MaxAttempts,
			"error", errMsg)
		return OutcomeAck
	}

	if eventID != uuid.Nil {
		if err := c.st.RecordFailure(ctx, eventID, errMsg); err != nil {
			c.logger.Warn("failed to record consumer failure in outbox",
				"event_id", eventID.String(), "error", err)
		}
	}
	if c.metrics != nil {
		c.metrics.ConsumerRetries.Inc()
	}
	c.logger.Warn("event processing failed; scheduling retry",
		"event_id", eventID.String(),
		"event_type", env.EventType,
		"attempt", failureNo,
		"max_attempts", c.opts.MaxAttempts,
		"error", errMsg)
	return OutcomeRetry
}

func (c *Consumer) sendToTarget(ctx context.Context, body []byte, env domain.Envelope) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.opts.TargetURL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "outbox-dlq-lab-consumer/1.0")
	req.Header.Set("X-Event-Id", env.EventID.String())
	req.Header.Set("X-Event-Type", env.EventType)
	req.Header.Set("X-Aggregate-Id", env.AggregateID.String())
	req.Header.Set("X-Signature", domain.SignatureHeader(c.opts.WebhookSecret, body))

	resp, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("mock-target returned HTTP %d: %s", resp.StatusCode, string(msg))
	}
	return nil
}

func buildDLQMessage(d amqp.Delivery, cause error) amqp.Publishing {
	headers := amqp.Table{}
	for k, v := range d.Headers {
		headers[k] = v
	}
	headers["x-dlq-reason"] = truncate(cause.Error(), 512)
	contentType := d.ContentType
	if contentType == "" {
		contentType = "application/json"
	}
	msgType := d.Type
	msgID := d.MessageId
	if msgID == "" {
		var env domain.Envelope
		if json.Unmarshal(d.Body, &env) == nil && env.EventID != uuid.Nil {
			msgID = env.EventID.String()
		}
	}
	return amqp.Publishing{
		ContentType:  contentType,
		DeliveryMode: amqp.Persistent,
		MessageId:    msgID,
		Type:         msgType,
		Timestamp:    d.Timestamp,
		Headers:      headers,
		Body:         append([]byte(nil), d.Body...),
	}
}

// DeathCount returns the number of rejected deliveries recorded in the AMQP
// x-death header for the given queue.
func DeathCount(headers amqp.Table, queue string) int {
	if headers == nil {
		return 0
	}
	raw, ok := headers["x-death"]
	if !ok {
		return 0
	}
	var entries []any
	switch v := raw.(type) {
	case []any:
		entries = v
	case []amqp.Table:
		entries = make([]any, len(v))
		for i := range v {
			entries[i] = v[i]
		}
	default:
		return 0
	}
	total := 0
	for _, item := range entries {
		var table amqp.Table
		switch v := item.(type) {
		case amqp.Table:
			table = v
		case map[string]any:
			table = amqp.Table(v)
		default:
			continue
		}
		q, _ := table["queue"].(string)
		reason, _ := table["reason"].(string)
		if q == queue && reason == "rejected" {
			total += toInt(table["count"])
		}
	}
	return total
}

func toInt(v any) int {
	switch n := v.(type) {
	case int:
		return n
	case int8:
		return int(n)
	case int16:
		return int(n)
	case int32:
		return int(n)
	case int64:
		return int(n)
	case uint:
		return int(n)
	case uint8:
		return int(n)
	case uint16:
		return int(n)
	case uint32:
		return int(n)
	case uint64:
		return int(n)
	case float32:
		return int(n)
	case float64:
		return int(n)
	case json.Number:
		i, _ := n.Int64()
		return int(i)
	case string:
		i, _ := strconv.Atoi(n)
		return i
	default:
		return 0
	}
}

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max]
}
