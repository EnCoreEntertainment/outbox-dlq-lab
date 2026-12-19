package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"outbox-dlq-lab/internal/domain"
)

// Store wraps the PostgreSQL pool and contains all SQL used by the service.
type Store struct {
	pool *pgxpool.Pool
}

// Connect opens a pool and verifies connectivity.
func Connect(ctx context.Context, databaseURL string) (*Store, error) {
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return &Store{pool: pool}, nil
}

// ConnectWithRetry retries Connect until timeout, which is handy in compose
// where the database container may still be starting.
func ConnectWithRetry(ctx context.Context, databaseURL string, timeout time.Duration) (*Store, error) {
	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		st, err := Connect(ctx, databaseURL)
		if err == nil {
			return st, nil
		}
		lastErr = err
		if time.Now().After(deadline) || ctx.Err() != nil {
			return nil, fmt.Errorf("connect failed after %s: %w", timeout, lastErr)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

func (s *Store) Pool() *pgxpool.Pool { return s.pool }
func (s *Store) Close()              { s.pool.Close() }

func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

// CreateOrder inserts the order and its order.created outbox event in one
// transaction. A failure of either insert rolls back the whole transaction.
func (s *Store) CreateOrder(ctx context.Context, customerID string, amountMinor int64) (domain.Order, uuid.UUID, error) {
	orderID := uuid.New()
	eventID := uuid.New()
	payload, err := json.Marshal(domain.OrderCreatedPayload{
		OrderID:     orderID,
		CustomerID:  customerID,
		AmountMinor: amountMinor,
	})
	if err != nil {
		return domain.Order{}, uuid.Nil, err
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return domain.Order{}, uuid.Nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var createdAt time.Time
	if err := tx.QueryRow(ctx, `
		INSERT INTO orders (id, customer_id, amount_minor, status)
		VALUES ($1, $2, $3, $4)
		RETURNING created_at`,
		orderID.String(), customerID, amountMinor, domain.OrderStatusPending,
	).Scan(&createdAt); err != nil {
		return domain.Order{}, uuid.Nil, fmt.Errorf("insert order: %w", err)
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO outbox (event_id, aggregate_type, aggregate_id, event_type, payload)
		VALUES ($1, $2, $3, $4, $5::jsonb)`,
		eventID.String(), domain.AggregateTypeOrder, orderID.String(), domain.EventTypeOrderCreated, string(payload),
	); err != nil {
		return domain.Order{}, uuid.Nil, fmt.Errorf("insert outbox: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return domain.Order{}, uuid.Nil, fmt.Errorf("commit order+outbox: %w", err)
	}

	return domain.Order{
		ID:          orderID,
		CustomerID:  customerID,
		AmountMinor: amountMinor,
		Status:      domain.OrderStatusPending,
		CreatedAt:   createdAt,
	}, eventID, nil
}

// GetOrder returns an order by id.
func (s *Store) GetOrder(ctx context.Context, id uuid.UUID) (domain.Order, error) {
	var (
		row   domain.Order
		idStr string
	)
	err := s.pool.QueryRow(ctx, `
		SELECT id, customer_id, amount_minor, status, created_at
		FROM orders WHERE id = $1`, id.String(),
	).Scan(&idStr, &row.CustomerID, &row.AmountMinor, &row.Status, &row.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Order{}, domain.ErrNotFound
	}
	if err != nil {
		return domain.Order{}, err
	}
	parsed, err := uuid.Parse(idStr)
	if err != nil {
		return domain.Order{}, err
	}
	row.ID = parsed
	return row, nil
}

const outboxColumns = `id, event_id, aggregate_type, aggregate_id, event_type, payload,
	created_at, published_at, attempts, last_error, next_attempt_at, dead`

func scanOutboxRow(scanner interface {
	Scan(dest ...any) error
}) (domain.OutboxRow, error) {
	var (
		row                  domain.OutboxRow
		eventID, aggregateID string
		payload              []byte
		lastError            *string
	)
	if err := scanner.Scan(
		&row.ID, &eventID, &row.AggregateType, &aggregateID, &row.EventType, &payload,
		&row.CreatedAt, &row.PublishedAt, &row.Attempts, &lastError, &row.NextAttemptAt, &row.Dead,
	); err != nil {
		return domain.OutboxRow{}, err
	}
	var err error
	if row.EventID, err = uuid.Parse(eventID); err != nil {
		return domain.OutboxRow{}, err
	}
	if row.AggregateID, err = uuid.Parse(aggregateID); err != nil {
		return domain.OutboxRow{}, err
	}
	row.Payload = json.RawMessage(payload)
	row.LastError = lastError
	return row, nil
}

// ListOutbox returns the newest outbox rows.
func (s *Store) ListOutbox(ctx context.Context, limit int) ([]domain.OutboxRow, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+outboxColumns+` FROM outbox ORDER BY id DESC LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]domain.OutboxRow, 0, limit)
	for rows.Next() {
		row, err := scanOutboxRow(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, row)
	}
	return items, rows.Err()
}

// ListDLQ returns outbox rows marked dead, newest first.
func (s *Store) ListDLQ(ctx context.Context, limit int) ([]domain.OutboxRow, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+outboxColumns+` FROM outbox
		WHERE dead = true ORDER BY id DESC LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]domain.OutboxRow, 0, limit)
	for rows.Next() {
		row, err := scanOutboxRow(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, row)
	}
	return items, rows.Err()
}

// Redrive resets a dead event so the relay publishes it again.
func (s *Store) Redrive(ctx context.Context, eventID uuid.UUID) (domain.OutboxRow, error) {
	row, err := scanOutboxRow(s.pool.QueryRow(ctx, `
		UPDATE outbox
		SET dead = false,
		    published_at = NULL,
		    attempts = 0,
		    last_error = NULL,
		    next_attempt_at = now()
		WHERE event_id = $1 AND dead = true
		RETURNING `+outboxColumns, eventID.String()))
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.OutboxRow{}, domain.ErrNotFound
	}
	if err != nil {
		return domain.OutboxRow{}, err
	}
	return row, nil
}

// RecordFailure is a best-effort observability update for an intermediate
// consumer processing failure.
func (s *Store) RecordFailure(ctx context.Context, eventID uuid.UUID, errMsg string) error {
	if eventID == uuid.Nil {
		return nil
	}
	_, err := s.pool.Exec(ctx, `
		UPDATE outbox
		SET attempts = attempts + 1,
		    last_error = $2
		WHERE event_id = $1`, eventID.String(), errMsg)
	return err
}

// MarkDead marks an event as dead after the consumer exhausted all attempts.
func (s *Store) MarkDead(ctx context.Context, eventID uuid.UUID, errMsg string) error {
	if eventID == uuid.Nil {
		return nil
	}
	_, err := s.pool.Exec(ctx, `
		UPDATE outbox
		SET dead = true,
		    attempts = attempts + CASE WHEN dead THEN 0 ELSE 1 END,
		    last_error = $2
		WHERE event_id = $1`, eventID.String(), errMsg)
	return err
}

// ProcessEvent implements the consumer's idempotent business transaction.
// It inserts the processed_events marker, confirms the order and invokes
// deliver (the HTTP call to mock-target) before committing. Any error rolls
// back every change, including the marker, so the message can be retried.
// The duplicate return value is true when the event was already processed by
// this consumer; then deliver is not called.
func (s *Store) ProcessEvent(
	ctx context.Context,
	env domain.Envelope,
	consumerName string,
	deliver func(context.Context) error,
) (duplicate bool, err error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	tag, err := tx.Exec(ctx, `
		INSERT INTO processed_events (event_id, consumer)
		VALUES ($1, $2)
		ON CONFLICT (event_id, consumer) DO NOTHING`,
		env.EventID.String(), consumerName)
	if err != nil {
		return false, fmt.Errorf("insert processed_events: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return true, nil
	}

	if env.EventType == domain.EventTypeOrderCreated {
		tag, err = tx.Exec(ctx, `UPDATE orders SET status = $2 WHERE id = $1`,
			env.AggregateID.String(), domain.OrderStatusConfirmed)
		if err != nil {
			return false, fmt.Errorf("update order: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return false, fmt.Errorf("order %s not found", env.AggregateID)
		}
	}

	if deliver != nil {
		if err := deliver(ctx); err != nil {
			return false, fmt.Errorf("deliver to target: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit processed event: %w", err)
	}
	return false, nil
}
