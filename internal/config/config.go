package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config contains all runtime settings. Every command reads the same set of
// environment variables; unused fields are simply ignored by that command.
type Config struct {
	DatabaseURL    string
	RabbitMQURL    string
	TopologyPrefix string

	APIAddr string
	APIKeys []string

	RelayMetricsAddr       string
	RelayReconnectInterval time.Duration
	OutboxBatchSize        int
	OutboxPollInterval     time.Duration
	OutboxMaxAttempts      int
	OutboxBackoffBase      time.Duration
	OutboxPublishTimeout   time.Duration

	ConsumerName        string
	ConsumerAdminAddr   string
	ConsumerMaxAttempts int
	ConsumerPrefetch    int
	RetryTTLs           []time.Duration
	FailFirstN          int
	MockTargetURL       string
	MockTargetTimeout   time.Duration
	WebhookSecret       string

	MockTargetAddr string

	LogLevel        string
	ShutdownTimeout time.Duration
}

// Load reads configuration from environment variables with demo-friendly
// defaults matching docker-compose.yml and .env.example.
func Load() (Config, error) {
	cfg := Config{
		DatabaseURL:       envOr("DATABASE_URL", "postgres://outbox:outbox@localhost:5432/outbox_lab?sslmode=disable"),
		RabbitMQURL:       envOr("RABBITMQ_URL", "amqp://outbox:outbox@localhost:5672/"),
		TopologyPrefix:    strings.TrimSpace(os.Getenv("RABBITMQ_TOPOLOGY_PREFIX")),
		APIAddr:           envOr("API_ADDR", ":8080"),
		APIKeys:           splitList(envOr("API_KEYS", "demo")),
		RelayMetricsAddr:  envOr("RELAY_METRICS_ADDR", ":9091"),
		ConsumerName:      envOr("CONSUMER_NAME", "orders-consumer"),
		ConsumerAdminAddr: envOr("CONSUMER_ADMIN_ADDR", ":9092"),
		MockTargetURL:     envOr("MOCK_TARGET_URL", "http://localhost:9000/events"),
		WebhookSecret:     envOr("WEBHOOK_SECRET", "demo-webhook-secret"),
		MockTargetAddr:    envOr("MOCK_TARGET_ADDR", ":9000"),
		LogLevel:          envOr("LOG_LEVEL", "info"),
	}

	var err error
	if cfg.RelayReconnectInterval, err = durationEnv("RELAY_RECONNECT_INTERVAL", time.Second); err != nil {
		return cfg, err
	}
	if cfg.OutboxBatchSize, err = intEnv("OUTBOX_BATCH_SIZE", 100); err != nil {
		return cfg, err
	}
	if cfg.OutboxPollInterval, err = durationEnv("OUTBOX_POLL_INTERVAL", 500*time.Millisecond); err != nil {
		return cfg, err
	}
	if cfg.OutboxMaxAttempts, err = intEnv("OUTBOX_MAX_ATTEMPTS", 5); err != nil {
		return cfg, err
	}
	if cfg.OutboxBackoffBase, err = durationEnv("OUTBOX_BACKOFF_BASE", time.Second); err != nil {
		return cfg, err
	}
	if cfg.OutboxPublishTimeout, err = durationEnv("OUTBOX_PUBLISH_TIMEOUT", 5*time.Second); err != nil {
		return cfg, err
	}
	if cfg.ConsumerMaxAttempts, err = intEnv("CONSUMER_MAX_ATTEMPTS", 5); err != nil {
		return cfg, err
	}
	if cfg.ConsumerPrefetch, err = intEnv("CONSUMER_PREFETCH", 10); err != nil {
		return cfg, err
	}
	if cfg.RetryTTLs, err = durationListEnv("RETRY_TTLS", "5s,15s,30s"); err != nil {
		return cfg, err
	}
	if cfg.FailFirstN, err = intEnv("FAIL_FIRST_N", 0); err != nil {
		return cfg, err
	}
	if cfg.MockTargetTimeout, err = durationEnv("MOCK_TARGET_TIMEOUT", 5*time.Second); err != nil {
		return cfg, err
	}
	if cfg.ShutdownTimeout, err = durationEnv("SHUTDOWN_TIMEOUT", 10*time.Second); err != nil {
		return cfg, err
	}

	if err := cfg.Validate(); err != nil {
		return cfg, err
	}
	return cfg, nil
}

// Validate checks invariants required by the workers.
func (c Config) Validate() error {
	if strings.TrimSpace(c.DatabaseURL) == "" {
		return fmt.Errorf("DATABASE_URL is empty")
	}
	if strings.TrimSpace(c.RabbitMQURL) == "" {
		return fmt.Errorf("RABBITMQ_URL is empty")
	}
	if len(c.APIKeys) == 0 {
		return fmt.Errorf("API_KEYS must contain at least one key")
	}
	if c.OutboxBatchSize <= 0 || c.OutboxBatchSize > 1000 {
		return fmt.Errorf("OUTBOX_BATCH_SIZE must be in 1..1000, got %d", c.OutboxBatchSize)
	}
	if c.OutboxMaxAttempts <= 0 {
		return fmt.Errorf("OUTBOX_MAX_ATTEMPTS must be > 0")
	}
	if c.OutboxBackoffBase <= 0 {
		return fmt.Errorf("OUTBOX_BACKOFF_BASE must be > 0")
	}
	if c.OutboxPollInterval <= 0 {
		return fmt.Errorf("OUTBOX_POLL_INTERVAL must be > 0")
	}
	if c.OutboxPublishTimeout <= 0 {
		return fmt.Errorf("OUTBOX_PUBLISH_TIMEOUT must be > 0")
	}
	if c.ConsumerMaxAttempts <= 0 {
		return fmt.Errorf("CONSUMER_MAX_ATTEMPTS must be > 0")
	}
	if c.ConsumerPrefetch <= 0 {
		return fmt.Errorf("CONSUMER_PREFETCH must be > 0")
	}
	if len(c.RetryTTLs) == 0 {
		return fmt.Errorf("RETRY_TTLS must contain at least one duration")
	}
	for _, ttl := range c.RetryTTLs {
		if ttl <= 0 {
			return fmt.Errorf("RETRY_TTLS durations must be > 0")
		}
	}
	if c.ShutdownTimeout <= 0 {
		return fmt.Errorf("SHUTDOWN_TIMEOUT must be > 0")
	}
	return nil
}

func envOr(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func splitList(v string) []string {
	var out []string
	for _, part := range strings.Split(v, ",") {
		if s := strings.TrimSpace(part); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func durationEnv(key string, def time.Duration) (time.Duration, error) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return def, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return d, nil
}

func durationListEnv(key, def string) ([]time.Duration, error) {
	raw := envOr(key, def)
	parts := splitList(raw)
	out := make([]time.Duration, 0, len(parts))
	for _, part := range parts {
		d, err := time.ParseDuration(part)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", key, err)
		}
		out = append(out, d)
	}
	return out, nil
}

func intEnv(key string, def int) (int, error) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return def, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return n, nil
}
