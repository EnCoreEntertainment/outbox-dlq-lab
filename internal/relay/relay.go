package relay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"

	"outbox-dlq-lab/internal/broker"
	"outbox-dlq-lab/internal/domain"
	"outbox-dlq-lab/internal/metrics"
)

// Publisher is the minimal publishing interface needed by the relay.
type Publisher interface {
	Publish(ctx context.Context, routingKey string, msg amqp.Publishing) error
}

// Options configures a Relay.
type Options struct {
	BatchSize   int
	MaxAttempts int
	BackoffBase time.Duration
	// Now and Rand are injectable for deterministic tests.
	Now  func() time.Time
	Rand func() float64
}

// Relay claims unpublished outbox rows and publishes them to RabbitMQ.
type Relay struct {
	pool    *pgxpool.Pool
	opts    Options
	logger  *slog.Logger
	metrics *metrics.Registry
}

func New(pool *pgxpool.Pool, opts Options, logger *slog.Logger, m *metrics.Registry) *Relay {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	return &Relay{pool: pool, opts: opts, logger: logger, metrics: m}
}

type claimedRow struct {
	id            int64
	eventID       uuid.UUID
	aggregateType string
	aggregateID   uuid.UUID
	eventType     string
	payload       json.RawMessage
	createdAt     time.Time
	attempts      int
}

// RunOnce processes at most one batch of due outbox rows. Candidate rows are
// read without locks in a single query, then each candidate gets its own short
// transaction: claim that single row with SELECT ... FOR UPDATE SKIP LOCKED,
// publish it, and commit the UPDATE (or the recorded failure). The row lock is
// held only while publishing one event, never across the whole batch.
// Multiple relay processes therefore never publish the same row concurrently,
// and earlier published rows stay committed even if the broker goes down in
// the middle of a batch.
// It returns the number of successfully published events. If the broker
// becomes unavailable (broker.ErrUnavailable) while publishing a row, that
// row's transaction is rolled back without burning an attempt and
// ErrUnavailable is returned; earlier rows remain committed. Permanent
// publication failures are recorded immediately with backoff/dead accounting.
func (r *Relay) RunOnce(ctx context.Context, pub Publisher) (int, error) {
	start := time.Now()
	rows, err := r.pool.Query(ctx, `
		SELECT id, event_id, aggregate_type, aggregate_id, event_type, payload, created_at
		FROM outbox
		WHERE published_at IS NULL AND dead = false AND next_attempt_at <= now()
		ORDER BY id
		LIMIT $1`, r.opts.BatchSize)
	if err != nil {
		return 0, fmt.Errorf("select outbox batch: %w", err)
	}

	batch, err := scanCandidates(rows)
	if err != nil {
		return 0, err
	}
	if r.metrics != nil {
		defer func() {
			r.metrics.OutboxBatchSize.Observe(float64(len(batch)))
			r.metrics.OutboxBatchSeconds.Observe(time.Since(start).Seconds())
		}()
	}

	published := 0
	for _, cand := range batch {
		ok, err := r.processCandidate(ctx, pub, cand)
		if err != nil {
			return published, err
		}
		if ok {
			published++
		}
	}
	return published, nil
}

func scanCandidates(rows pgx.Rows) ([]claimedRow, error) {
	batch := make([]claimedRow, 0)
	for rows.Next() {
		var (
			row                  claimedRow
			eventID, aggregateID string
			payload              []byte
		)
		if err := rows.Scan(&row.id, &eventID, &row.aggregateType, &aggregateID,
			&row.eventType, &payload, &row.createdAt); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan outbox row: %w", err)
		}
		var err error
		if row.eventID, err = uuid.Parse(eventID); err != nil {
			rows.Close()
			return nil, err
		}
		if row.aggregateID, err = uuid.Parse(aggregateID); err != nil {
			rows.Close()
			return nil, err
		}
		row.payload = json.RawMessage(payload)
		batch = append(batch, row)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate outbox batch: %w", err)
	}
	return batch, nil
}

func (r *Relay) processCandidate(ctx context.Context, pub Publisher, row claimedRow) (bool, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("begin relay tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Re-check under the row lock: another relay may have claimed, published
	// or failed the row since the unlocked candidate query.
	err = tx.QueryRow(ctx, `
		SELECT attempts
		FROM outbox
		WHERE id = $1 AND published_at IS NULL AND dead = false AND next_attempt_at <= now()
		FOR UPDATE SKIP LOCKED`, row.id).Scan(&row.attempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("claim outbox row %d: %w", row.id, err)
	}

	env := domain.Envelope{
		EventID:       row.eventID,
		EventType:     row.eventType,
		AggregateType: row.aggregateType,
		AggregateID:   row.aggregateID,
		OccurredAt:    row.createdAt.UTC(),
		Payload:       row.payload,
	}
	body, marshalErr := json.Marshal(env)
	if marshalErr != nil {
		if err := r.recordFailure(ctx, tx, row, fmt.Errorf("marshal envelope: %w", marshalErr)); err != nil {
			return false, err
		}
		if err := tx.Commit(ctx); err != nil {
			return false, fmt.Errorf("commit relay failure row %d: %w", row.id, err)
		}
		return false, nil
	}

	msg := amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		MessageId:    row.eventID.String(),
		Type:         row.eventType,
		Timestamp:    row.createdAt.UTC(),
		Headers: amqp.Table{
			"aggregate_type": row.aggregateType,
			"aggregate_id":   row.aggregateID.String(),
		},
		Body: body,
	}

	if pubErr := pub.Publish(ctx, row.eventType, msg); pubErr != nil {
		if errors.Is(pubErr, broker.ErrUnavailable) {
			// Roll back this row without touching attempts/dead; the caller
			// reconnects, while previously committed rows stay published.
			return false, fmt.Errorf("%w: %v", broker.ErrUnavailable, pubErr)
		}
		if err := r.recordFailure(ctx, tx, row, pubErr); err != nil {
			return false, err
		}
		if err := tx.Commit(ctx); err != nil {
			return false, fmt.Errorf("commit relay failure row %d: %w", row.id, err)
		}
		return false, nil
	}

	if _, err := tx.Exec(ctx, `
		UPDATE outbox SET published_at = now(), last_error = NULL WHERE id = $1`, row.id); err != nil {
		return false, fmt.Errorf("mark published: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit published row %d: %w", row.id, err)
	}
	if r.metrics != nil {
		r.metrics.OutboxPublished.Inc()
	}
	return true, nil
}

func (r *Relay) recordFailure(ctx context.Context, tx pgx.Tx, row claimedRow, cause error) error {
	newAttempts := row.attempts + 1
	delay := domain.BackoffDelay(newAttempts, r.opts.BackoffBase, r.opts.Rand)
	next := r.opts.Now().Add(delay)
	dead := newAttempts >= r.opts.MaxAttempts
	errMsg := truncate(cause.Error(), 2000)

	if _, err := tx.Exec(ctx, `
		UPDATE outbox
		SET attempts = attempts + 1,
		    last_error = $2,
		    next_attempt_at = $3,
		    dead = (attempts + 1 >= $4)
		WHERE id = $1`,
		row.id, errMsg, next, r.opts.MaxAttempts); err != nil {
		return fmt.Errorf("record publish failure: %w", err)
	}
	if r.metrics != nil {
		r.metrics.OutboxPublishFailed.Inc()
		if dead {
			r.metrics.OutboxDead.Inc()
		}
	}
	r.logger.Error("outbox publish failed",
		"event_id", row.eventID.String(),
		"event_type", row.eventType,
		"attempts", newAttempts,
		"max_attempts", r.opts.MaxAttempts,
		"next_attempt_at", next.UTC().Format(time.RFC3339Nano),
		"dead", dead,
		"error", errMsg,
	)
	return nil
}

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max]
}
