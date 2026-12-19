package domain

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/google/uuid"
)

const (
	EventTypeOrderCreated = "order.created"
	AggregateTypeOrder    = "order"

	OrderStatusPending   = "pending"
	OrderStatusConfirmed = "confirmed"

	// BackoffJitterFraction is the maximum extra delay added on top of the
	// deterministic exponential delay: +0..20%. With this bound the next
	// attempt's minimum delay always exceeds the previous attempt's maximum.
	BackoffJitterFraction = 0.2
)

var ErrNotFound = errors.New("not found")

// Order is a business entity stored in PostgreSQL.
type Order struct {
	ID          uuid.UUID `json:"id"`
	CustomerID  string    `json:"customer_id"`
	AmountMinor int64     `json:"amount_minor"`
	Status      string    `json:"status"`
	CreatedAt   time.Time `json:"created_at"`
}

// OrderCreatedPayload is stored in outbox.payload for order.created events.
type OrderCreatedPayload struct {
	OrderID     uuid.UUID `json:"order_id"`
	CustomerID  string    `json:"customer_id"`
	AmountMinor int64     `json:"amount_minor"`
}

// Envelope is the JSON document published to RabbitMQ and delivered to
// mock-target. Outbox columns are denormalized into it by the relay.
type Envelope struct {
	EventID       uuid.UUID       `json:"event_id"`
	EventType     string          `json:"event_type"`
	AggregateType string          `json:"aggregate_type"`
	AggregateID   uuid.UUID       `json:"aggregate_id"`
	OccurredAt    time.Time       `json:"occurred_at"`
	Payload       json.RawMessage `json:"payload"`
}

// OutboxRow is one row of the transactional outbox as exposed by the API.
type OutboxRow struct {
	ID            int64           `json:"id"`
	EventID       uuid.UUID       `json:"event_id"`
	AggregateType string          `json:"aggregate_type"`
	AggregateID   uuid.UUID       `json:"aggregate_id"`
	EventType     string          `json:"event_type"`
	Payload       json.RawMessage `json:"payload"`
	CreatedAt     time.Time       `json:"created_at"`
	PublishedAt   *time.Time      `json:"published_at"`
	Attempts      int             `json:"attempts"`
	LastError     *string         `json:"last_error"`
	NextAttemptAt time.Time       `json:"next_attempt_at"`
	Dead          bool            `json:"dead"`
}

// BackoffMin returns the deterministic lower bound for a failed publish
// attempt (1-based): base * 2^(attempt-1).
func BackoffMin(attempt int, base time.Duration) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	exp := attempt - 1
	if exp > 30 {
		exp = 30
	}
	return base * time.Duration(int64(1)<<exp)
}

// BackoffMax returns the upper bound including the maximum jitter.
func BackoffMax(attempt int, base time.Duration) time.Duration {
	min := BackoffMin(attempt, base)
	return min + time.Duration(float64(min)*BackoffJitterFraction)
}

// BackoffDelay computes delay for a failed publish attempt (1-based):
// base*2^(attempt-1) plus uniform jitter in [0, 20%]. rnd is injectable for
// deterministic unit tests; nil selects math/rand/v2.
func BackoffDelay(attempt int, base time.Duration, rnd func() float64) time.Duration {
	if rnd == nil {
		rnd = rand.Float64
	}
	min := BackoffMin(attempt, base)
	r := rnd()
	if r < 0 {
		r = 0
	}
	if r >= 1 {
		r = 0.999999
	}
	return min + time.Duration(float64(min)*BackoffJitterFraction*r)
}

// Sign returns the hex-encoded HMAC-SHA256 of body.
func Sign(secret string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

// SignatureHeader formats the signature the way it is sent over HTTP.
func SignatureHeader(secret string, body []byte) string {
	return "sha256=" + Sign(secret, body)
}

// VerifySignature validates the X-Signature header value.
func VerifySignature(secret string, body []byte, header string) bool {
	const prefix = "sha256="
	if !strings.HasPrefix(header, prefix) {
		return false
	}
	got, err := hex.DecodeString(strings.TrimPrefix(header, prefix))
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	want := mac.Sum(nil)
	return hmac.Equal(got, want)
}
